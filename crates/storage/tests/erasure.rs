//! #139 — physical erasure & history retention at the storage seam, beyond the
//! backend-agnostic C9 conformance check: branches across a purge, the
//! retention clock, repeated purges, a crashed `file://` rewrite, and the
//! old-build guards.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use twill_storage::{
    block_on, open_branch, open_storage, BranchId, FenceToken, Lsn, MemObjectStore, ObjectConfig,
    ObjectStorage, ObjectStore, RetentionMark, Storage, StorageError, WalRecord, WriterId,
};

fn unique_db(tag: &str) -> std::path::PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("twill-erase-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("app.db")
}

fn w(s: &str) -> WalRecord {
    WalRecord::new(s.as_bytes().to_vec())
}

fn acquire(s: &dyn Storage) -> FenceToken {
    block_on(s.acquire_fence(WriterId(1))).unwrap()
}

fn stored(s: &dyn Storage, needle: &str) -> bool {
    !block_on(s.scan_for_bytes(needle.as_bytes()))
        .unwrap()
        .matches
        .is_empty()
}

fn mem_backend() -> (Arc<MemObjectStore>, impl Fn() -> Box<dyn Storage>) {
    let store = Arc::new(MemObjectStore::new());
    let s2 = store.clone();
    (store, move || {
        Box::new(ObjectStorage::with_store(s2.clone(), "db/e/", ObjectConfig::default()).unwrap())
            as Box<dyn Storage>
    })
}

/// Runs a scenario against `file://` and the in-memory object store.
fn both(scenario: impl Fn(&dyn Fn() -> Box<dyn Storage>)) {
    let path = unique_db("both");
    let url = format!("file://{}", path.display());
    scenario(&|| open_storage(&url).unwrap());
    let (_store, make) = mem_backend();
    scenario(&make);
}

#[test]
fn branch_below_horizon_blocks_purge_until_deleted() {
    both(|make| {
        let s = make();
        let t = acquire(&*s);
        let fork = block_on(s.append_wal(&t, &[w("forked-secret")])).unwrap();
        let b = block_on(s.create_branch("old", fork)).unwrap();
        let h = block_on(s.append_wal(&t, &[w("x")])).unwrap();
        let err = block_on(s.purge_history(&t, h, &[w("base")])).unwrap_err();
        assert!(
            matches!(&err, StorageError::Invalid(m) if m.contains("fork below purge horizon")),
            "{err}"
        );
        assert!(
            stored(&*s, "forked-secret"),
            "a refused purge erases nothing"
        );
        block_on(s.delete_branch(b)).unwrap();
        block_on(s.purge_history(&t, h, &[w("base")])).unwrap();
        assert!(!stored(&*s, "forked-secret"));
    });
}

#[test]
fn file_branch_at_or_above_horizon_survives_purge() {
    let path = unique_db("branch");
    let url = format!("file://{}", path.display());
    let s = open_storage(&url).unwrap();
    let t = acquire(&*s);
    block_on(s.append_wal(&t, &[w("gone-secret")])).unwrap();
    let h = block_on(s.append_wal(&t, &[w("h")])).unwrap();
    let after = block_on(s.append_wal(&t, &[w("shared-after")])).unwrap();
    let id = block_on(s.create_branch("fresh", after)).unwrap();
    {
        let br = open_branch(&url, id).unwrap();
        let bt = acquire(&*br);
        block_on(br.append_wal(&bt, &[w("branch-own")])).unwrap();
    }
    block_on(s.purge_history(&t, h, &[w("base")])).unwrap();
    assert!(!stored(&*s, "gone-secret"));
    assert!(
        stored(&*s, "branch-own"),
        "the base scan covers branch overlays"
    );

    // The branch replays the purged base image + shared suffix + its own log.
    let br = open_branch(&url, id).unwrap();
    let got: Vec<(u64, Vec<u8>)> = block_on(br.scan_wal(Lsn::ZERO))
        .unwrap()
        .into_iter()
        .map(|e| (e.lsn.0, e.record.bytes))
        .collect();
    assert_eq!(
        got,
        vec![
            (h.0, b"base".to_vec()),
            (after.0, b"shared-after".to_vec()),
            (after.0 + 1, b"branch-own".to_vec()),
        ]
    );
    // A branch never purges on its own; the base governs it.
    let bt = acquire(&*br);
    assert!(matches!(
        block_on(br.purge_history(&bt, Lsn(after.0 + 1), &[w("b")])),
        Err(StorageError::Invalid(_))
    ));
    assert_eq!(block_on(s.list_branches()).unwrap()[0].id, BranchId(id.0));
}

#[test]
fn retention_marks_are_durable_and_pruned_by_purge() {
    both(|make| {
        let (h, later) = {
            let s = make();
            let t = acquire(&*s);
            let a = block_on(s.append_wal(&t, &[w("a")])).unwrap();
            let h = block_on(s.append_wal(&t, &[w("b")])).unwrap();
            let later = block_on(s.append_wal(&t, &[w("c")])).unwrap();
            for (lsn, ms) in [(a, 1_000), (h, 2_000), (later, 3_000), (h, 2_000)] {
                block_on(s.record_retention_mark(&t, RetentionMark { lsn, unix_ms: ms })).unwrap();
            }
            (h, later)
        };
        let s = make();
        let marks = block_on(s.retention_marks()).unwrap();
        assert_eq!(
            marks.len(),
            3,
            "marks are durable and idempotent: {marks:?}"
        );
        let t = acquire(&*s);
        assert!(matches!(
            block_on(s.record_retention_mark(
                &FenceToken {
                    epoch: 0,
                    ..t.clone()
                },
                RetentionMark {
                    lsn: later,
                    unix_ms: 9
                }
            )),
            Err(StorageError::Fenced { .. })
        ));
        block_on(s.purge_history(&t, h, &[w("base")])).unwrap();
        let marks = block_on(make().retention_marks()).unwrap();
        assert_eq!(
            marks.iter().map(|m| m.lsn).collect::<Vec<_>>(),
            vec![h, later],
            "marks below the horizon are pruned with the history they described"
        );
    });
}

#[test]
fn repeated_purges_erase_previous_base_images() {
    both(|make| {
        let s = make();
        let t = acquire(&*s);
        block_on(s.append_wal(&t, &[w("v1-secret")])).unwrap();
        let h1 = block_on(s.append_wal(&t, &[w("c1")])).unwrap();
        block_on(s.purge_history(&t, h1, &[w("base1-secret")])).unwrap();
        block_on(s.append_wal(&t, &[w("v2-secret")])).unwrap();
        let h2 = block_on(s.append_wal(&t, &[w("c2")])).unwrap();
        let tail = block_on(s.append_wal(&t, &[w("tail")])).unwrap();
        block_on(s.purge_history(&t, h2, &[w("base2a"), w("base2b")])).unwrap();
        for gone in ["v1-secret", "base1-secret", "v2-secret"] {
            assert!(!stored(&*s, gone), "{gone} still stored");
        }
        drop(s);
        let s = make();
        let got: Vec<u64> = block_on(s.scan_wal(Lsn::ZERO))
            .unwrap()
            .iter()
            .map(|e| e.lsn.0)
            .collect();
        assert_eq!(got, vec![h2.0 - 1, h2.0, tail.0]);
    });
}

#[test]
fn file_crash_before_rename_leaves_original_and_is_scrubbed_next_run() {
    let path = unique_db("crash");
    let url = format!("file://{}", path.display());
    let h = {
        let s = open_storage(&url).unwrap();
        let t = acquire(&*s);
        block_on(s.append_wal(&t, &[w("pii-secret")])).unwrap();
        block_on(s.append_wal(&t, &[w("h")])).unwrap()
    };
    // A purge that crashed after staging but before the rename: the staged
    // image (a subset of the original's bytes) is all that exists of it.
    let tmp = format!("{}.purge-tmp", path.display());
    std::fs::write(&tmp, b"staged pii-secret bytes").unwrap();

    let s = open_storage(&url).unwrap();
    assert_eq!(
        block_on(s.scan_wal(Lsn::ZERO)).unwrap().len(),
        2,
        "original intact"
    );
    let scan = block_on(s.scan_for_bytes(b"pii-secret")).unwrap();
    assert_eq!(
        scan.matches.len(),
        2,
        "the stray temp file is reported: {scan:?}"
    );
    let t = acquire(&*s);
    let out = block_on(s.purge_history(&t, h, &[w("base")])).unwrap();
    assert_eq!(out.artifacts_deleted, 1, "the stray temp file is scrubbed");
    assert!(!std::path::Path::new(&tmp).exists());
    assert!(!stored(&*s, "pii-secret"));
}

#[test]
fn old_builds_refuse_purged_data_instead_of_misreading_it() {
    // file://: any erasure frame stamps the header format 2, which a pre-erasure
    // build rejects (it would otherwise truncate at the "unknown" frame).
    let path = unique_db("fmt");
    let url = format!("file://{}", path.display());
    let s = open_storage(&url).unwrap();
    let fmt = || u32::from_le_bytes(std::fs::read(&path).unwrap()[8..12].try_into().unwrap());
    assert_eq!(fmt(), 1, "untouched databases keep format 1");
    let t = acquire(&*s);
    let l = block_on(s.append_wal(&t, &[w("a")])).unwrap();
    block_on(s.record_retention_mark(&t, RetentionMark { lsn: l, unix_ms: 1 })).unwrap();
    assert_eq!(fmt(), 2);
    drop(s);
    assert_eq!(
        block_on(open_storage(&url).unwrap().retention_marks())
            .unwrap()
            .len(),
        1
    );

    // Object stores: the checkpoint lives under log/, where a pre-erasure build
    // decodes every object as a segment and fails on its magic.
    let (store, make) = mem_backend();
    let s = make();
    let t = acquire(&*s);
    let h = block_on(s.append_wal(&t, &[w("a"), w("b")])).unwrap();
    block_on(s.purge_history(&t, Lsn(h.0 - 1), &[w("base")])).unwrap();
    let log = block_on(store.list("db/e/log/")).unwrap();
    assert!(log.iter().any(|k| k.ends_with(".ckpt")), "{log:?}");
}
