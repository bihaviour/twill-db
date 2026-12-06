//! #142 — the read-only storage open: [`open_storage_read_only`] serves the read
//! surface of a live database and rejects every mutating call, on both
//! backends, without touching the durable state.

use std::sync::atomic::{AtomicU64, Ordering};
use twill_storage::{
    block_on, open_storage, open_storage_read_only, BranchId, FenceToken, Lsn, PageId, Storage,
    StorageError, WalRecord, WriterId,
};

fn uniq() -> u64 {
    static N: AtomicU64 = AtomicU64::new(0);
    N.fetch_add(1, Ordering::Relaxed)
}

fn rec(s: &str) -> WalRecord {
    WalRecord::new(s.as_bytes().to_vec())
}

/// Seed `url` with a fenced writer, returning that writer's live handle + token.
fn seed(url: &str) -> (Box<dyn Storage>, FenceToken) {
    let w = open_storage(url).unwrap();
    let tok = block_on(w.acquire_fence(WriterId(7))).unwrap();
    block_on(w.append_wal(&tok, &[rec("a"), rec("b")])).unwrap();
    block_on(w.put_page(&tok, PageId(1), b"page-one")).unwrap();
    (w, tok)
}

fn assert_ro_rejected<T: std::fmt::Debug>(r: Result<T, StorageError>, op: &str) {
    match r {
        Err(StorageError::Invalid(m)) => assert!(m.contains("read-only"), "{op}: {m}"),
        other => panic!("{op}: expected a read-only rejection, got {other:?}"),
    }
}

fn exercise(url: &str) {
    let (w, tok) = seed(url);
    let r = open_storage_read_only(url).unwrap();

    // The read surface mirrors the writer's durable state.
    assert_eq!(block_on(r.scan_wal(Lsn::ZERO)).unwrap().len(), 2);
    assert_eq!(
        block_on(r.get_commit_lsn()).unwrap(),
        block_on(w.get_commit_lsn()).unwrap()
    );
    let page = block_on(r.get_page(PageId(1), Lsn(u64::MAX))).unwrap();
    assert_eq!(&page.bytes[..8], b"page-one");
    assert!(block_on(r.list_branches()).unwrap().is_empty());
    block_on(r.pitr_floor()).unwrap();
    block_on(r.durable_lsn()).unwrap();

    // Every mutating method is rejected.
    assert_ro_rejected(block_on(r.append_wal(&tok, &[rec("x")])), "append_wal");
    assert_ro_rejected(block_on(r.put_page(&tok, PageId(2), b"x")), "put_page");
    assert_ro_rejected(block_on(r.flush()), "flush");
    assert_ro_rejected(block_on(r.acquire_fence(WriterId(9))), "acquire_fence");
    assert_ro_rejected(block_on(r.renew_fence(&tok)), "renew_fence");
    assert_ro_rejected(block_on(r.release_fence(tok.clone())), "release_fence");
    assert_ro_rejected(block_on(r.create_branch("b", Lsn(1))), "create_branch");
    assert_ro_rejected(block_on(r.delete_branch(BranchId(1))), "delete_branch");
    assert_ro_rejected(block_on(r.set_retention_floor(Lsn(1))), "retention");
    drop(r);

    // The live writer was never fenced: its token still renews and appends.
    block_on(w.renew_fence(&tok)).unwrap();
    block_on(w.append_wal(&tok, &[rec("c")])).unwrap();
}

#[test]
fn file_read_only_storage() {
    let p = std::env::temp_dir().join(format!("twill-st-ro-{}-{}.db", std::process::id(), uniq()));
    let _ = std::fs::remove_file(&p);
    exercise(&format!("file://{}", p.display()));
}

#[test]
fn object_read_only_storage() {
    let root = std::env::temp_dir().join(format!("twill-st-ro-obj-{}", std::process::id()));
    std::env::set_var("TWILL_OBJECT_ROOT", &root);
    exercise(&format!("gs://ro/{}", uniq()));
    // A prefix nothing was ever written under is NotFound, not an empty DB.
    assert!(matches!(
        open_storage_read_only(&format!("gs://ro/missing-{}", uniq())),
        Err(StorageError::NotFound(_))
    ));
}

#[test]
fn file_read_only_storage_missing_is_not_created() {
    let p = std::env::temp_dir().join(format!("twill-st-ro-miss-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&p);
    assert!(matches!(
        open_storage_read_only(&format!("file://{}", p.display())),
        Err(StorageError::NotFound(_))
    ));
    assert!(!p.exists());
}
