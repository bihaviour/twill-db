//! #141 — writer-lease handoff at the storage seam, on BOTH backends.
//!
//! Two independent storage handles over the same durable data stand in for an
//! old and a new instance overlapping during a Cloud Run revision rollout (two
//! processes on one `file://` file, or two instances on one bucket prefix).
//! Proves, per backend:
//!
//! * the lease liveness record (`fence_status`) tracks acquire / renew /
//!   release / expiry;
//! * a later acquire fences the earlier holder — its next append fails
//!   `Fenced` and writes nothing;
//! * a new holder that opened *before* the old one's last writes catches up on
//!   them at acquire (gap-free LSNs, nothing missed by its replay);
//! * (object store) an append that passed its fence check just before a
//!   take-over and CASes afterwards is fenced, never lost or double-claimed.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use twill_storage::object::GetResult;
use twill_storage::{
    block_on, now_ms, LocalFileStorage, Lsn, MemObjectStore, ObjectConfig, ObjectError,
    ObjectStorage, ObjectStore, Storage, StorageError, WalRecord, WriterId,
};

const TTL: Duration = Duration::from_millis(300);

fn rec(s: &str) -> WalRecord {
    WalRecord::new(s.as_bytes().to_vec())
}

/// A factory for fresh, independent handles ("instances") over one database.
type Factory = Box<dyn Fn() -> Box<dyn Storage>>;

fn file_factory(tag: &str) -> Factory {
    let dir = std::env::temp_dir().join(format!(
        "twill-lease-{tag}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("file://{}", dir.join("db.db").display());
    Box::new(move || Box::new(LocalFileStorage::open(&url).unwrap().with_lease_ttl(TTL)))
}

fn mem_factory() -> Factory {
    let store: Arc<MemObjectStore> = Arc::new(MemObjectStore::new());
    Box::new(move || {
        Box::new(
            ObjectStorage::with_store(store.clone(), "db/h/", ObjectConfig::default())
                .unwrap()
                .with_lease_ttl(TTL),
        )
    })
}

fn both(tag: &str) -> Vec<(&'static str, Factory)> {
    vec![("file", file_factory(tag)), ("object", mem_factory())]
}

#[test]
fn lease_status_tracks_acquire_renew_release_and_expiry() {
    for (name, make) in both("status") {
        let a = make();
        let observer = make();
        assert_eq!(block_on(observer.fence_status()).unwrap(), None, "{name}");

        // Stamps are asserted against the wall clock read around each call,
        // never "live at some later instant" (which a stall could break).
        let ttl = TTL.as_millis() as u64;
        let before = now_ms();
        let t = block_on(a.acquire_fence(WriterId(0xA))).unwrap();
        let after = now_ms();
        let l = block_on(observer.fence_status()).unwrap().expect(name);
        assert_eq!((l.epoch, l.owner), (t.epoch, WriterId(0xA)), "{name}");
        assert!(
            (before + ttl..=after + ttl).contains(&l.expires_at_ms),
            "{name}: acquire stamps now + TTL"
        );

        // Without renewal the lease lapses exactly at its stamp (the crash
        // expiry bound: at most one TTL after the last stamp).
        std::thread::sleep(TTL + Duration::from_millis(50));
        let l2 = block_on(observer.fence_status()).unwrap().unwrap();
        assert_eq!(
            l2.expires_at_ms, l.expires_at_ms,
            "{name}: nothing re-stamped it"
        );
        assert!(!l2.is_live(now_ms()), "{name}: unrenewed lease expires");

        // Renewal re-stamps it under the same epoch.
        let before = now_ms();
        block_on(a.renew_fence(&t)).unwrap();
        let after = now_ms();
        let l = block_on(observer.fence_status()).unwrap().unwrap();
        assert!(
            l.epoch == t.epoch && (before + ttl..=after + ttl).contains(&l.expires_at_ms),
            "{name}: renewed"
        );

        // Release frees it immediately but keeps the epoch.
        block_on(a.release_fence(t.clone())).unwrap();
        let l = block_on(observer.fence_status()).unwrap().unwrap();
        assert_eq!(l.expires_at_ms, 0, "{name}: released");
        assert_eq!(l.epoch, t.epoch, "{name}: release keeps the epoch");
    }
}

#[test]
fn takeover_fences_old_holder_and_new_holder_catches_up() {
    for (name, make) in both("takeover") {
        let old = make();
        // The new instance opens *before* the old one's last writes.
        let new = make();

        let t_old = block_on(old.acquire_fence(WriterId(1))).unwrap();
        let mut acked = Vec::new();
        for i in 0..5 {
            acked.push(block_on(old.append_wal(&t_old, &[rec(&format!("old-{i}"))])).unwrap());
        }

        let t_new = block_on(new.acquire_fence(WriterId(2))).unwrap();
        assert!(t_new.epoch > t_old.epoch, "{name}");

        // The old holder is fenced and writes nothing.
        let stale = block_on(old.append_wal(&t_old, &[rec("old-late")]));
        assert!(
            matches!(stale, Err(StorageError::Fenced { .. })),
            "{name}: stale append must be fenced, got {stale:?}"
        );
        let stale_renew = block_on(old.renew_fence(&t_old));
        assert!(
            matches!(stale_renew, Err(StorageError::Fenced { .. })),
            "{name}"
        );

        // The new holder continues the LSN stream gap-free after the old tail.
        let lsn = block_on(new.append_wal(&t_new, &[rec("new-0")])).unwrap();
        assert_eq!(lsn.0, acked.last().unwrap().0 + 1, "{name}: gap-free LSNs");

        // Every acked record survives, the rejected one never appears.
        let fresh = make();
        let all: Vec<String> = block_on(fresh.scan_wal(Lsn::ZERO))
            .unwrap()
            .into_iter()
            .map(|e| String::from_utf8(e.record.bytes).unwrap())
            .collect();
        assert_eq!(
            all,
            vec!["old-0", "old-1", "old-2", "old-3", "old-4", "new-0"],
            "{name}"
        );
    }
}

/// An object store that runs a hook right before the first `put_if_absent` on
/// a log slot once `armed` — i.e. after a writer passed its fence check but
/// before its CAS lands. The hook simulates a take-over in that window.
struct RacingStore {
    inner: Arc<MemObjectStore>,
    armed: AtomicBool,
    #[allow(clippy::type_complexity)]
    hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[async_trait::async_trait]
impl ObjectStore for RacingStore {
    async fn get(&self, key: &str) -> Result<Option<GetResult>, ObjectError> {
        self.inner.get(key).await
    }
    async fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<String, ObjectError> {
        if key.contains("/log/") && self.armed.swap(false, Ordering::SeqCst) {
            if let Some(h) = self.hook.lock().unwrap().take() {
                h();
            }
        }
        self.inner.put_if_absent(key, bytes).await
    }
    async fn put_if_match(
        &self,
        key: &str,
        bytes: &[u8],
        etag: &String,
    ) -> Result<String, ObjectError> {
        self.inner.put_if_match(key, bytes, etag).await
    }
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<String, ObjectError> {
        self.inner.put(key, bytes).await
    }
    async fn delete(&self, key: &str) -> Result<(), ObjectError> {
        self.inner.delete(key).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectError> {
        self.inner.list(prefix).await
    }
}

#[test]
fn object_append_racing_a_takeover_is_fenced_not_lost() {
    let mem: Arc<MemObjectStore> = Arc::new(MemObjectStore::new());
    let racing = Arc::new(RacingStore {
        inner: mem.clone(),
        armed: AtomicBool::new(false),
        hook: Mutex::new(None),
    });
    let old = ObjectStorage::with_store(racing.clone(), "db/r/", ObjectConfig::default()).unwrap();
    let t_old = block_on(old.acquire_fence(WriterId(1))).unwrap();
    let l1 = block_on(old.append_wal(&t_old, &[rec("acked")])).unwrap();

    // Arm: the old writer's next append passes its fence check, then — before
    // its CAS — the new instance takes over (epoch bump + sealing barrier).
    let mem2 = mem.clone();
    let took_over = Arc::new(Mutex::new(None));
    let took_over2 = took_over.clone();
    *racing.hook.lock().unwrap() = Some(Box::new(move || {
        let new = ObjectStorage::with_store(mem2, "db/r/", ObjectConfig::default()).unwrap();
        let t = block_on(new.acquire_fence(WriterId(2))).unwrap();
        *took_over2.lock().unwrap() = Some((new, t));
    }));
    racing.armed.store(true, Ordering::SeqCst);

    let straggler = block_on(old.append_wal(&t_old, &[rec("straggler")]));
    assert!(
        matches!(straggler, Err(StorageError::Fenced { .. })),
        "the straggler loses the CAS to the barrier and is fenced: {straggler:?}"
    );

    let (new, t_new) = took_over.lock().unwrap().take().unwrap();
    let l2 = block_on(new.append_wal(&t_new, &[rec("new")])).unwrap();
    assert_eq!(l2.0, l1.0 + 1, "gap-free across the handoff");
    let all: Vec<Vec<u8>> = block_on(new.scan_wal(Lsn::ZERO))
        .unwrap()
        .into_iter()
        .map(|e| e.record.bytes)
        .collect();
    assert_eq!(all, vec![b"acked".to_vec(), b"new".to_vec()]);
}

#[test]
fn ttl_url_parameter_is_honoured_and_validated() {
    let dir = std::env::temp_dir().join(format!("twill-lease-ttl-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("file://{}?lease_ttl_ms=200", dir.join("t.db").display());
    let s = LocalFileStorage::open(&url).unwrap();
    let t = block_on(s.acquire_fence(WriterId(9))).unwrap();
    let l = block_on(s.fence_status()).unwrap().unwrap();
    let ttl = l.expires_at_ms.saturating_sub(now_ms());
    assert!(ttl <= 200, "stamped with the URL's TTL, got {ttl} ms");
    assert_eq!(t.epoch, l.epoch);
    let bad = format!("file://{}?lease_ttl_ms=5", dir.join("u.db").display());
    assert!(matches!(
        LocalFileStorage::open(&bad),
        Err(StorageError::Invalid(_))
    ));
}

#[test]
fn file_catch_up_heals_a_torn_tail_left_by_a_crashed_instance() {
    let dir = std::env::temp_dir().join(format!(
        "twill-lease-torn-{}-{}",
        std::process::id(),
        now_ms()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("torn.db");
    let url = format!("file://{}", path.display());
    let old = LocalFileStorage::open(&url).unwrap();
    let new = LocalFileStorage::open(&url).unwrap(); // opened before the crash
    let t_old = block_on(old.acquire_fence(WriterId(1))).unwrap();
    let l1 = block_on(old.append_wal(&t_old, &[rec("acked")])).unwrap();
    // The old instance dies mid-append: a torn (partial) frame at the tail.
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        f.write_all(&[200, 0, 0, 0, 1, 7, 7]).unwrap();
    }
    drop(old);
    let t_new = block_on(new.acquire_fence(WriterId(2))).unwrap();
    let l2 = block_on(new.append_wal(&t_new, &[rec("new")])).unwrap();
    assert_eq!(l2.0, l1.0 + 1);
    let reopened = LocalFileStorage::open(&url).unwrap();
    let all: Vec<Vec<u8>> = block_on(reopened.scan_wal(Lsn::ZERO))
        .unwrap()
        .into_iter()
        .map(|e| e.record.bytes)
        .collect();
    assert_eq!(all, vec![b"acked".to_vec(), b"new".to_vec()]);
}

#[test]
fn fs_object_store_cas_is_atomic_across_independent_handles() {
    // Two FsObjectStore handles over one root stand in for two processes (each
    // has its own in-process mutex). Racing put-if-absent on the same keys must
    // still yield exactly one winner per key.
    let root =
        std::env::temp_dir().join(format!("twill-fs-cas-{}-{}", std::process::id(), now_ms()));
    let a = Arc::new(twill_storage::FsObjectStore::open(&root).unwrap());
    let b = Arc::new(twill_storage::FsObjectStore::open(&root).unwrap());
    let wins = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut hs = Vec::new();
    for (i, s) in [a.clone(), b.clone(), a, b].into_iter().enumerate() {
        let wins = wins.clone();
        hs.push(std::thread::spawn(move || {
            for k in 0..200 {
                let key = format!("db/x/log/{k:05}");
                if block_on(s.put_if_absent(&key, format!("w{i}").as_bytes())).is_ok() {
                    wins.fetch_add(1, Ordering::SeqCst);
                }
            }
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    assert_eq!(
        wins.load(Ordering::SeqCst),
        200,
        "exactly one winner per slot"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn clean_release_cycles_never_grow_the_object_log() {
    // Scale-to-zero opens/closes a database many times a day. Only a take-over
    // of an unreleased lease seals the tail with a barrier segment; a clean
    // release → acquire cycle must add nothing to the log a cold start reads.
    let mem: Arc<MemObjectStore> = Arc::new(MemObjectStore::new());
    let open = || ObjectStorage::with_store(mem.clone(), "db/c/", ObjectConfig::default()).unwrap();
    for i in 0..10 {
        let s = open();
        let t = block_on(s.acquire_fence(WriterId(i))).unwrap();
        block_on(s.append_wal(&t, &[rec(&format!("w{i}"))])).unwrap();
        block_on(s.release_fence(t)).unwrap();
    }
    assert_eq!(
        block_on(mem.list("db/c/log/")).unwrap().len(),
        10,
        "data only"
    );
    // A crash (no release) followed by a take-over adds exactly one barrier.
    let s = open();
    let t = block_on(s.acquire_fence(WriterId(99))).unwrap();
    block_on(s.append_wal(&t, &[rec("before-crash")])).unwrap();
    drop(s);
    let s = open();
    block_on(s.acquire_fence(WriterId(100))).unwrap();
    assert_eq!(
        block_on(mem.list("db/c/log/")).unwrap().len(),
        12,
        "+1 data +1 barrier"
    );
}

// ---- #141 × #139: purge (file rewrite + rename) vs other handles ------------

fn file_url(tag: &str) -> String {
    let dir = std::env::temp_dir().join(format!(
        "twill-lease-purge-{tag}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    format!("file://{}", dir.join("p.db").display())
}

fn wal(s: &dyn Storage) -> Vec<(u64, Vec<u8>)> {
    block_on(s.scan_wal(Lsn::ZERO))
        .unwrap()
        .into_iter()
        .map(|e| (e.lsn.0, e.record.bytes))
        .collect()
}

#[test]
fn file_handles_follow_a_purge_that_replaced_the_file() {
    // The holder purges (rewrites the file, renames it over the path, zero-
    // fills the old inode) while a waiting new instance and a read-only
    // snapshot already hold the old inode open. The new instance must detect
    // the replacement and continue on the new file — never append into, or
    // read, the zero-filled old one.
    let url = file_url("follow");
    let old = LocalFileStorage::open(&url).unwrap();
    let new = LocalFileStorage::open(&url).unwrap(); // opened before the purge
    let t_old = block_on(old.acquire_fence(WriterId(1))).unwrap();
    for r in ["secret-1", "secret-2", "kept-1"] {
        block_on(old.append_wal(&t_old, &[rec(r)])).unwrap();
    }
    let ro_before = twill_storage::LocalFileStorage::open_read_only(&url).unwrap();
    block_on(old.purge_history(&t_old, Lsn(2), &[rec("base")])).unwrap();
    let l4 = block_on(old.append_wal(&t_old, &[rec("kept-2")])).unwrap();
    block_on(old.release_fence(t_old)).unwrap();

    // The new instance takes over and appends on the *new* file.
    let t_new = block_on(new.acquire_fence(WriterId(2))).unwrap();
    let l5 = block_on(new.append_wal(&t_new, &[rec("new-1")])).unwrap();
    assert_eq!(l5.0, l4.0 + 1, "LSNs continue across the purge + handoff");

    let fresh = LocalFileStorage::open(&url).unwrap();
    let expect: Vec<(u64, Vec<u8>)> = vec![
        (2, b"base".to_vec()),
        (3, b"kept-1".to_vec()),
        (4, b"kept-2".to_vec()),
        (5, b"new-1".to_vec()),
    ];
    assert_eq!(
        wal(&fresh),
        expect,
        "the new instance's commit is on the live file"
    );
    for needle in [&b"secret-1"[..], b"secret-2"] {
        assert!(block_on(fresh.scan_for_bytes(needle))
            .unwrap()
            .matches
            .is_empty());
    }
    // Read-only snapshots: one opened before the purge re-reads by path (never
    // the zero-filled inode); one opened after sees the purged history.
    assert_eq!(wal(&ro_before), expect);
    let ro_after = twill_storage::LocalFileStorage::open_read_only(&url).unwrap();
    assert_eq!(wal(&ro_after), expect);
}

#[test]
fn file_purge_by_a_fenced_out_instance_is_refused_and_changes_nothing() {
    let url = file_url("fenced");
    let old = LocalFileStorage::open(&url).unwrap();
    let t_old = block_on(old.acquire_fence(WriterId(1))).unwrap();
    for r in ["a", "b", "c"] {
        block_on(old.append_wal(&t_old, &[rec(r)])).unwrap();
    }
    let new = LocalFileStorage::open(&url).unwrap();
    let t_new = block_on(new.acquire_fence(WriterId(2))).unwrap();
    let before = wal(&new);

    let p = block_on(old.purge_history(&t_old, Lsn(2), &[rec("base")]));
    assert!(matches!(p, Err(StorageError::Fenced { .. })), "{p:?}");
    let m = block_on(old.record_retention_mark(
        &t_old,
        twill_storage::RetentionMark {
            lsn: Lsn(3),
            unix_ms: 1,
        },
    ));
    assert!(matches!(m, Err(StorageError::Fenced { .. })), "{m:?}");

    // The file is untouched and the new owner keeps writing on it.
    assert_eq!(wal(&LocalFileStorage::open(&url).unwrap()), before);
    let l = block_on(new.append_wal(&t_new, &[rec("d")])).unwrap();
    assert_eq!(l.0, 4);
    // And the new owner can purge.
    block_on(new.purge_history(&t_new, Lsn(2), &[rec("base")])).unwrap();
    assert_eq!(wal(&new).first().unwrap(), &(2, b"base".to_vec()));
}

#[test]
fn object_purge_by_a_fenced_out_instance_is_refused_and_publishes_nothing() {
    let mem: Arc<MemObjectStore> = Arc::new(MemObjectStore::new());
    let open =
        || ObjectStorage::with_store(mem.clone(), "db/pf/", ObjectConfig::default()).unwrap();
    let old = open();
    let t_old = block_on(old.acquire_fence(WriterId(1))).unwrap();
    for r in ["a", "b", "c"] {
        block_on(old.append_wal(&t_old, &[rec(r)])).unwrap();
    }
    let new = open();
    let t_new = block_on(new.acquire_fence(WriterId(2))).unwrap();
    let p = block_on(old.purge_history(&t_old, Lsn(2), &[rec("base")]));
    assert!(matches!(p, Err(StorageError::Fenced { .. })), "{p:?}");
    let keys = block_on(mem.list("db/pf/log/")).unwrap();
    assert!(
        keys.iter().all(|k| !k.ends_with(".ckpt")),
        "no checkpoint: {keys:?}"
    );
    let l = block_on(new.append_wal(&t_new, &[rec("d")])).unwrap();
    assert_eq!(l.0, 4);
}
