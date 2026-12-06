//! Experiment 4 — crash safety of the commit path, the hard durability gate
//! (spec 09 §Experiment 4; spec 14 R-02). This is the validation that runs *here*
//! (offline, deterministic) before any tool stores real data: it does not produce
//! a latency number, it produces a pass/fail.
//!
//! Method (spec 09): a deterministic, seeded [`FaultObjectStore`] fires at a
//! chosen CAS-append (`put_if_absent`) sequence number, the harness drives a
//! commit storm until the injected fault stops it (== the `kill -9`), then the
//! *same durable store* is reopened (== restart) and a recovery oracle asserts:
//!
//!   * **no acked-write loss** — every commit the client saw acked is recoverable
//!     (`durable_lsn` and `get_commit_lsn` are both >= the max acked LSN);
//!   * **no torn / half state** — each recovered record is byte-for-byte intact
//!     and the recovered LSNs are strictly increasing and gap-free.
//!
//! Both adversarial windows from spec 09 are attacked across both object backends
//! (in-memory and the durable filesystem floor), over a sweep of seeds so a
//! failing schedule is reproducible from its seed.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use twill_storage::{
    block_on, FaultKind, FaultMode, FaultObjectStore, FaultPlan, FsObjectStore, Lsn,
    MemObjectStore, ObjectConfig, ObjectStorage, ObjectStore, PageId, Storage, WalRecord, WriterId,
};

const PREFIX: &str = "db/crash/";

fn unique_root(tag: &str) -> std::path::PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-crash-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

/// One seeded crash + recovery cycle, asserting the durability oracle.
///
/// `open_crash` builds a fresh `Storage` over a durable underlying store together
/// with the `FaultObjectStore` wrapping it; `open_recover` reopens the *same*
/// durable store with no fault (the restart). The fault is armed only after the
/// fence is acquired, so `fire_at` counts commit-segment CAS appends exactly.
fn assert_crash_safe(
    label: &str,
    commits: usize,
    fire_at: u64,
    mode: FaultMode,
    open_crash: impl Fn() -> (ObjectStorage, Arc<FaultObjectStore>),
    open_recover: impl Fn() -> ObjectStorage,
) {
    // ---- Phase 1: the crash run -------------------------------------------
    let acked: Vec<(usize, u64)> = {
        let (s, fault) = open_crash();
        let tok = block_on(s.acquire_fence(WriterId(1))).expect("acquire fence");
        // Arm after setup writes so put-if-absent #1 is the first commit segment.
        fault.arm(FaultPlan {
            kind: FaultKind::PutIfAbsent,
            fire_at,
            mode,
        });

        let mut acked = Vec::new();
        for i in 0..commits {
            let payload = format!("commit-{i}");
            match block_on(s.append_wal(&tok, &[WalRecord::new(payload.into_bytes())])) {
                Ok(lsn) => acked.push((i, lsn.0)),
                // The injected fault IS the crash: stop issuing immediately.
                Err(_) => break,
            }
        }
        acked
        // `s` (and the fault-wrapped client) drop here == process death: all
        // in-memory commit/durable/memtable state is gone. Only the underlying
        // durable store survives into Phase 2.
    };

    // ---- Phase 2: recovery oracle over the same durable store --------------
    let s = open_recover();
    let durable = block_on(s.durable_lsn()).expect("durable_lsn").0;
    let commit_lsn = block_on(s.get_commit_lsn()).expect("get_commit_lsn").0;
    let entries = block_on(s.scan_wal(Lsn(0))).expect("scan_wal");

    let max_acked = acked.iter().map(|(_, l)| *l).max().unwrap_or(0);

    // No acked-write loss: the durable + committed marks cover every ack.
    assert!(
        durable >= max_acked,
        "{label} (fire_at={fire_at}, {mode:?}): acked-write loss — durable_lsn {durable} < max acked {max_acked}",
    );
    assert!(
        commit_lsn >= max_acked,
        "{label} (fire_at={fire_at}, {mode:?}): commit LSN {commit_lsn} < max acked {max_acked}",
    );

    // No torn / half state: each acked record is recoverable, byte-intact.
    let by_lsn: HashMap<u64, &[u8]> = entries
        .iter()
        .map(|e| (e.lsn.0, e.record.bytes.as_slice()))
        .collect();
    for (i, lsn) in &acked {
        let got = by_lsn.get(lsn).unwrap_or_else(|| {
            panic!("{label} (fire_at={fire_at}, {mode:?}): acked commit {i} (lsn {lsn}) missing after recovery")
        });
        let want = format!("commit-{i}");
        assert_eq!(
            *got,
            want.as_bytes(),
            "{label} (fire_at={fire_at}, {mode:?}): torn/half record recovered at lsn {lsn}",
        );
    }

    // Recovery is deterministic and ordered: strictly increasing, gap-free LSNs.
    let mut prev = 0u64;
    for e in &entries {
        assert!(
            e.lsn.0 == prev + 1,
            "{label} (fire_at={fire_at}, {mode:?}): non-monotone/gappy recovery LSN {} after {prev}",
            e.lsn.0,
        );
        prev = e.lsn.0;
    }
}

// ---- in-memory backend: a wide seed sweep over both adversarial modes -------

#[test]
fn exp4_crash_storm_mem() {
    const COMMITS: usize = 24;
    for seed in 1..=240u64 {
        // A shared in-memory store persists objects across the crash/restart pair.
        let store: Arc<MemObjectStore> = Arc::new(MemObjectStore::new());
        let fire_at = (seed % COMMITS as u64) + 1; // 1..=COMMITS
        let mode = if seed % 2 == 0 {
            FaultMode::AfterOp // (a) durable CAS-append, no ack
        } else {
            FaultMode::BeforeOp // never reached durability
        };

        let open_crash = {
            let store = store.clone();
            move || {
                let fault = FaultObjectStore::new(store.clone());
                let s = ObjectStorage::with_store(
                    fault.clone() as Arc<dyn ObjectStore>,
                    PREFIX,
                    ObjectConfig::default(),
                )
                .expect("open crash ObjectStorage");
                (s, fault)
            }
        };
        let open_recover = {
            let store = store.clone();
            move || {
                ObjectStorage::with_store(store.clone(), PREFIX, ObjectConfig::default())
                    .expect("reopen ObjectStorage")
            }
        };
        assert_crash_safe("mem", COMMITS, fire_at, mode, open_crash, open_recover);
    }
}

// ---- durable filesystem floor: the same sweep against real recovery ---------

#[test]
fn exp4_crash_storm_fs() {
    const COMMITS: usize = 16;
    for seed in 1..=80u64 {
        // A fresh durable root per seed: reopening it is a genuine restart that
        // recovers purely from the objects on disk.
        let root = unique_root("storm");
        let fire_at = (seed % COMMITS as u64) + 1;
        let mode = if seed % 2 == 0 {
            FaultMode::AfterOp
        } else {
            FaultMode::BeforeOp
        };

        let open_crash = {
            let root = root.clone();
            move || {
                let inner = Arc::new(FsObjectStore::open(&root).expect("open fs store"));
                let fault = FaultObjectStore::new(inner);
                let s = ObjectStorage::with_store(
                    fault.clone() as Arc<dyn ObjectStore>,
                    PREFIX,
                    ObjectConfig::default(),
                )
                .expect("open crash ObjectStorage");
                (s, fault)
            }
        };
        let open_recover = {
            let root = root.clone();
            move || {
                let inner = Arc::new(FsObjectStore::open(&root).expect("reopen fs store"));
                ObjectStorage::with_store(inner, PREFIX, ObjectConfig::default())
                    .expect("reopen ObjectStorage")
            }
        };
        assert_crash_safe("fs", COMMITS, fire_at, mode, open_crash, open_recover);
        let _ = std::fs::remove_dir_all(&root);
    }
}

// ---- the two named adversarial windows from spec 09, called out explicitly ---

#[test]
fn exp4a_durable_cas_append_without_ack_is_recoverable_not_torn() {
    // (a) Crash after the CAS-append is durable but before the client ack: the
    // unacked commit MAY appear on recovery, but the prior acked commits MUST all
    // survive intact and no torn state may exist.
    let store: Arc<MemObjectStore> = Arc::new(MemObjectStore::new());
    let open_crash = {
        let store = store.clone();
        move || {
            let fault = FaultObjectStore::new(store.clone());
            let s = ObjectStorage::with_store(
                fault.clone() as Arc<dyn ObjectStore>,
                PREFIX,
                ObjectConfig::default(),
            )
            .unwrap();
            (s, fault)
        }
    };
    let open_recover = {
        let store = store.clone();
        move || ObjectStorage::with_store(store.clone(), PREFIX, ObjectConfig::default()).unwrap()
    };
    assert_crash_safe("exp4a", 8, 5, FaultMode::AfterOp, open_crash, open_recover);
}

#[test]
fn exp4b_acked_commit_survives_crash_before_flush() {
    // (b) Clean acks (no fault), then "crash" by dropping the handle before any
    // flush — the pages live only in the durable log. Reopening must replay every
    // acked commit from the log alone (page materialization is derivable, not a
    // durability boundary).
    let store: Arc<MemObjectStore> = Arc::new(MemObjectStore::new());
    let acked: Vec<(usize, u64)> = {
        let s = ObjectStorage::with_store(store.clone(), PREFIX, ObjectConfig::default()).unwrap();
        let tok = block_on(s.acquire_fence(WriterId(7))).unwrap();
        let mut acked = Vec::new();
        for i in 0..12usize {
            let lsn =
                block_on(s.append_wal(&tok, &[WalRecord::new(format!("commit-{i}"))])).unwrap();
            acked.push((i, lsn.0));
        }
        acked
        // drop without flush() == crash before materialization
    };
    let s = ObjectStorage::with_store(store.clone(), PREFIX, ObjectConfig::default()).unwrap();
    let entries = block_on(s.scan_wal(Lsn(0))).unwrap();
    let by_lsn: HashMap<u64, &[u8]> = entries
        .iter()
        .map(|e| (e.lsn.0, e.record.bytes.as_slice()))
        .collect();
    for (i, lsn) in &acked {
        assert_eq!(
            by_lsn.get(lsn).copied(),
            Some(format!("commit-{i}").as_bytes()),
            "exp4b: acked commit {i} lost or torn after crash-before-flush",
        );
    }
    assert!(block_on(s.durable_lsn()).unwrap().0 >= acked.last().unwrap().1);
}

// ---- #141: crash during a writer-lease handoff -----------------------------

/// A seeded sweep over the rollout handoff: an old writer acks some commits; a
/// new writer takes over (its acquire seals the log tail with a barrier
/// segment) and acks more; a deterministic fault crashes the *new* writer at a
/// chosen CAS — the barrier itself or one of its commits, before or after
/// durability. The old writer's post-take-over append must be fenced. A third
/// instance then recovers the same durable store and the oracle requires: every
/// commit acked by either writer is present and byte-intact, no fenced write is
/// present, LSNs are gap-free, and the recovering writer continues the stream.
#[test]
fn exp4c_crash_during_lease_handoff_mem_and_fs() {
    for seed in 1..=120u64 {
        let fs_root = unique_root("handoff");
        let store: Arc<dyn ObjectStore> = if seed % 3 == 0 {
            Arc::new(FsObjectStore::open(&fs_root).expect("fs root"))
        } else {
            Arc::new(MemObjectStore::new())
        };
        let open = |s: Arc<dyn ObjectStore>| {
            ObjectStorage::with_store(s, PREFIX, ObjectConfig::default()).expect("open")
        };
        let mode = if seed % 2 == 0 {
            FaultMode::AfterOp
        } else {
            FaultMode::BeforeOp
        };
        let label = format!("handoff seed={seed} {mode:?}");
        let mut acked: Vec<(String, u64)> = Vec::new();

        // Old writer: acks 1..=4 commits.
        let old = open(store.clone());
        let t_old = block_on(old.acquire_fence(WriterId(1))).unwrap();
        for i in 0..(seed % 4 + 1) {
            let p = format!("old-{i}");
            let l = block_on(old.append_wal(&t_old, &[WalRecord::new(p.clone().into_bytes())]));
            acked.push((p, l.unwrap().0));
        }

        // New writer over a fault wrapper; the fault fires at its N-th
        // put-if-absent: #1 is the acquire barrier, #2.. are its commits.
        let fault = FaultObjectStore::new(store.clone());
        fault.arm(FaultPlan {
            kind: FaultKind::PutIfAbsent,
            fire_at: seed % 5 + 1,
            mode,
        });
        let new = open(fault.clone() as Arc<dyn ObjectStore>);
        if let Ok(t_new) = block_on(new.acquire_fence(WriterId(2))) {
            for i in 0..6 {
                let p = format!("new-{i}");
                match block_on(new.append_wal(&t_new, &[WalRecord::new(p.clone().into_bytes())])) {
                    Ok(l) => acked.push((p, l.0)),
                    Err(_) => break, // the crash
                }
            }
        }
        // The old writer, still running, must be fenced if the epoch moved.
        let late = block_on(old.append_wal(&t_old, &[WalRecord::new(b"old-late".to_vec())]));
        let epoch_moved = block_on(old.fence_status())
            .unwrap()
            .is_some_and(|l| l.epoch > t_old.epoch);
        if epoch_moved {
            assert!(late.is_err(), "{label}: fenced writer appended");
        } else if let Ok(l) = late {
            acked.push(("old-late".into(), l.0));
        }
        drop(new);
        drop(old);

        // Recovery: a third instance over the same durable store.
        let rec = open(store.clone());
        let t = block_on(rec.acquire_fence(WriterId(3))).unwrap();
        let entries = block_on(rec.scan_wal(Lsn(0))).unwrap();
        let by_lsn: HashMap<u64, &[u8]> = entries
            .iter()
            .map(|e| (e.lsn.0, e.record.bytes.as_slice()))
            .collect();
        for (p, lsn) in &acked {
            assert_eq!(
                by_lsn.get(lsn).copied(),
                Some(p.as_bytes()),
                "{label}: acked {p} (lsn {lsn}) lost or torn"
            );
        }
        if epoch_moved {
            assert!(
                entries.iter().all(|e| e.record.bytes != b"old-late"),
                "{label}: a fenced write became durable"
            );
        }
        let mut prev = 0;
        for e in &entries {
            assert_eq!(e.lsn.0, prev + 1, "{label}: gappy recovery");
            prev = e.lsn.0;
        }
        let next = block_on(rec.append_wal(&t, &[WalRecord::new(b"after".to_vec())])).unwrap();
        assert_eq!(
            next.0,
            prev + 1,
            "{label}: recovering writer continues the stream"
        );
        let _ = std::fs::remove_dir_all(&fs_root);
    }
}

// ---- #139: a crash anywhere inside an erasure purge -------------------------
//
// The purge rewrites durable history, so it gets the same gate as the commit
// path: a fault fires at the N-th occurrence of every object-client operation
// kind the purge issues (before or after the op takes effect), the handle is
// dropped (== kill -9), the same durable store is reopened, and the oracle
// asserts recovery sees EXACTLY the complete pre-purge history or EXACTLY the
// complete post-purge history (base image + every acked record above the
// horizon, byte-intact at its LSN) — never a mix, never an acked loss. A re-run
// purge must then finish the job: no purged byte left in any stored object.

const PURGE_BASE: [&[u8]; 2] = [b"purge-base-x", b"purge-base-y"];
const PURGED: [&[u8]; 4] = [
    b"secret-one@example.com",
    b"secret-two@example.com",
    b"page-secret@example.com",
    b"old-secret@example.com",
];

fn w(b: &[u8]) -> WalRecord {
    WalRecord::new(b.to_vec())
}

fn page(b: &[u8]) -> Vec<u8> {
    let mut v = vec![0u8; 64];
    v[..b.len()].copy_from_slice(b);
    v
}

type History = Vec<(u64, Vec<u8>)>;

fn history(s: &dyn Storage) -> History {
    block_on(s.scan_wal(Lsn(0)))
        .expect("scan_wal")
        .into_iter()
        .map(|e| (e.lsn.0, e.record.bytes))
        .collect()
}

/// Seed a history whose horizon straddles a batch and is surrounded by pages;
/// with `second_round`, an earlier purge already left a checkpoint behind.
/// Returns the purge horizon.
fn seed_purge_history(store: Arc<dyn ObjectStore>, second_round: bool) -> u64 {
    let s = ObjectStorage::with_store(store, PREFIX, ObjectConfig::default()).unwrap();
    let t = block_on(s.acquire_fence(WriterId(1))).unwrap();
    if second_round {
        block_on(s.append_wal(&t, &[w(PURGED[3]), w(b"old-c")])).unwrap();
        let h0 = block_on(s.append_wal(&t, &[w(b"old-h")])).unwrap();
        block_on(s.purge_history(&t, h0, &[w(b"purge-base-0")])).unwrap();
    }
    block_on(s.append_wal(&t, &[w(PURGED[0]), w(b"c1")])).unwrap();
    block_on(s.put_page(&t, PageId(7), &page(PURGED[2]))).unwrap();
    // The horizon is the middle record of this batch (a straddling slot).
    let l = block_on(s.append_wal(&t, &[w(PURGED[1]), w(b"h-commit"), w(b"kept-0")])).unwrap();
    block_on(s.append_wal(&t, &[w(b"kept-1")])).unwrap();
    block_on(s.put_page(&t, PageId(8), &page(b"page-kept"))).unwrap();
    block_on(s.append_wal(&t, &[w(b"kept-2")])).unwrap();
    l.0 - 1
}

/// One crash-inside-purge cycle. Returns whether the fault fired (false once
/// `fire_at` exceeds the number of `kind` operations the purge issues).
fn purge_crash_cycle(
    label: &str,
    second_round: bool,
    kind: FaultKind,
    fire_at: u64,
    mode: FaultMode,
    durable: impl Fn() -> Arc<dyn ObjectStore>,
) -> bool {
    let h = seed_purge_history(durable(), second_round);
    let reopen = || ObjectStorage::with_store(durable(), PREFIX, ObjectConfig::default()).unwrap();
    let pre = history(&reopen());
    let mut post: History = PURGE_BASE
        .iter()
        .enumerate()
        .map(|(i, b)| (h - 1 + i as u64, b.to_vec()))
        .collect();
    post.extend(pre.iter().filter(|(l, _)| *l > h).cloned());
    let head = pre.last().unwrap().0;
    let base: Vec<WalRecord> = PURGE_BASE.iter().map(|b| w(b)).collect();
    let ctx = format!("{label} round2={second_round} {kind:?}@{fire_at} {mode:?}");

    // ---- the crash run -----------------------------------------------------
    let (ok, fired) = {
        let fault = FaultObjectStore::new(durable());
        let s = ObjectStorage::with_store(
            fault.clone() as Arc<dyn ObjectStore>,
            PREFIX,
            ObjectConfig::default(),
        )
        .unwrap();
        let t = block_on(s.acquire_fence(WriterId(2))).unwrap();
        fault.arm(FaultPlan {
            kind,
            fire_at,
            mode,
        });
        let ok = block_on(s.purge_history(&t, Lsn(h), &base)).is_ok();
        (ok, fault.fired())
    };

    // ---- the recovery oracle -----------------------------------------------
    let s = reopen();
    let got = history(&s);
    assert!(
        got == pre || got == post,
        "{ctx}: recovered a half-purged history:\n got {got:?}\n pre {pre:?}\n post {post:?}"
    );
    if ok {
        assert_eq!(got, post, "{ctx}: an acked purge must be durable");
    }
    assert!(
        block_on(s.durable_lsn()).unwrap().0 >= head,
        "{ctx}: head lost"
    );
    assert!(
        block_on(s.get_commit_lsn()).unwrap().0 >= head,
        "{ctx}: commit lost"
    );

    // ---- a re-run finishes the job -----------------------------------------
    let t = block_on(s.acquire_fence(WriterId(3))).unwrap();
    block_on(s.purge_history(&t, Lsn(h), &base)).unwrap_or_else(|e| panic!("{ctx}: re-run: {e}"));
    assert_eq!(history(&s), post, "{ctx}: re-run result");
    for needle in PURGED {
        let scan = block_on(s.scan_for_bytes(needle)).unwrap();
        assert!(
            scan.matches.is_empty(),
            "{ctx}: {:?} still stored in {:?}",
            String::from_utf8_lossy(needle),
            scan.matches
        );
    }
    assert!(!block_on(s.scan_for_bytes(b"kept-2"))
        .unwrap()
        .matches
        .is_empty());
    let next = block_on(s.append_wal(&t, &[w(b"after")])).unwrap();
    assert_eq!(next.0, head + 1, "{ctx}: LSNs continue gap-free");
    drop(s);
    assert_eq!(history(&reopen()).last().unwrap().0, head + 1, "{ctx}");
    fired
}

const PURGE_FAULT_KINDS: [FaultKind; 5] = [
    FaultKind::Get,
    FaultKind::List,
    FaultKind::Put,
    FaultKind::PutIfAbsent,
    FaultKind::Delete,
];

#[test]
fn exp4_purge_crash_sweep_mem() {
    let mut cycles = 0;
    for second_round in [false, true] {
        for kind in PURGE_FAULT_KINDS {
            for mode in [FaultMode::BeforeOp, FaultMode::AfterOp] {
                for fire_at in 1..=200u64 {
                    let store: Arc<MemObjectStore> = Arc::new(MemObjectStore::new());
                    let durable = move || store.clone() as Arc<dyn ObjectStore>;
                    cycles += 1;
                    if !purge_crash_cycle("mem", second_round, kind, fire_at, mode, durable) {
                        break; // past the purge's last op of this kind
                    }
                }
            }
        }
    }
    assert!(
        cycles > 40,
        "the sweep must exercise the purge's op sequence"
    );
}

#[test]
fn exp4_purge_crash_sweep_fs() {
    // The durable floor, attacking the mutating ops (the commit point is a PUT,
    // the cleanup is PUTs + DELETEs) across the full op sequence.
    for second_round in [false, true] {
        for kind in [FaultKind::Put, FaultKind::Delete] {
            for mode in [FaultMode::BeforeOp, FaultMode::AfterOp] {
                for fire_at in 1..=64u64 {
                    let root = unique_root("purge");
                    let durable = {
                        let root = root.clone();
                        move || {
                            Arc::new(FsObjectStore::open(&root).expect("fs store"))
                                as Arc<dyn ObjectStore>
                        }
                    };
                    let fired = purge_crash_cycle("fs", second_round, kind, fire_at, mode, durable);
                    let _ = std::fs::remove_dir_all(&root);
                    if !fired {
                        break;
                    }
                }
            }
        }
    }
}

// ---- #141 × #139: a writer-lease take-over in the middle of a purge --------
//
// The purger (old instance) loses the lease to a new instance at its N-th
// mutating object operation — before the checkpoint (the commit point), right
// around it, or anywhere in the cleanup. The oracle: the old instance never
// completes the purge after the take-over (it fails `Fenced` at its next
// fenced write — at most the one write already in flight lands); the new owner continues the LSN stream gap-free; recovery sees
// exactly the pre-purge or exactly the post-purge history (plus the new
// owner's commit), never a mix; and a purge re-run by the new owner finishes
// the job with no purged byte left in any object.

struct TakeoverHook {
    inner: Arc<dyn ObjectStore>,
    n: AtomicU64,
    fire_at: AtomicU64,
    #[allow(clippy::type_complexity)]
    hook: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Writes issued after the take-over: `(op, key)`.
    after: std::sync::Mutex<Vec<(&'static str, String)>>,
}

impl TakeoverHook {
    fn tick(&self, op: &'static str, key: &str) {
        let n = self.n.fetch_add(1, Ordering::SeqCst) + 1;
        let fire_at = self.fire_at.load(Ordering::SeqCst);
        if n > fire_at {
            self.after.lock().unwrap().push((op, key.to_string()));
        }
        if n == fire_at {
            if let Some(h) = self.hook.lock().unwrap().take() {
                h();
            }
        }
    }
}

#[async_trait::async_trait]
impl ObjectStore for TakeoverHook {
    async fn get(
        &self,
        key: &str,
    ) -> Result<Option<twill_storage::object::GetResult>, twill_storage::ObjectError> {
        self.inner.get(key).await
    }
    async fn put_if_absent(
        &self,
        key: &str,
        bytes: &[u8],
    ) -> Result<String, twill_storage::ObjectError> {
        self.tick("put_if_absent", key);
        self.inner.put_if_absent(key, bytes).await
    }
    async fn put_if_match(
        &self,
        key: &str,
        bytes: &[u8],
        etag: &String,
    ) -> Result<String, twill_storage::ObjectError> {
        self.tick("put_if_match", key);
        self.inner.put_if_match(key, bytes, etag).await
    }
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<String, twill_storage::ObjectError> {
        self.tick("put", key);
        self.inner.put(key, bytes).await
    }
    async fn delete(&self, key: &str) -> Result<(), twill_storage::ObjectError> {
        self.tick("delete", key);
        self.inner.delete(key).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>, twill_storage::ObjectError> {
        self.inner.list(prefix).await
    }
}

/// One take-over-inside-purge cycle; returns whether the take-over happened
/// before the purge finished (false once `step` is past its last write).
fn takeover_in_purge_cycle(second_round: bool, step: u64) -> bool {
    let durable: Arc<dyn ObjectStore> = Arc::new(MemObjectStore::new());
    let h = seed_purge_history(durable.clone(), second_round);
    let open = |s: Arc<dyn ObjectStore>| {
        ObjectStorage::with_store(s, PREFIX, ObjectConfig::default()).unwrap()
    };
    let pre = history(&open(durable.clone()));
    let head = pre.last().unwrap().0;
    let mut post: History = PURGE_BASE
        .iter()
        .enumerate()
        .map(|(i, b)| (h - 1 + i as u64, b.to_vec()))
        .collect();
    post.extend(pre.iter().filter(|(l, _)| *l > h).cloned());
    let base: Vec<WalRecord> = PURGE_BASE.iter().map(|b| w(b)).collect();
    let ctx = format!("takeover round2={second_round} step={step}");

    let hook = Arc::new(TakeoverHook {
        inner: durable.clone(),
        n: AtomicU64::new(0),
        fire_at: AtomicU64::new(u64::MAX),
        hook: std::sync::Mutex::new(None),
        after: std::sync::Mutex::new(Vec::new()),
    });
    let old = open(hook.clone() as Arc<dyn ObjectStore>);
    let t_old = block_on(old.acquire_fence(WriterId(10))).unwrap();
    let new_side = Arc::new(std::sync::Mutex::new(None));
    {
        let durable = durable.clone();
        let new_side = new_side.clone();
        *hook.hook.lock().unwrap() = Some(Box::new(move || {
            let s = ObjectStorage::with_store(durable, PREFIX, ObjectConfig::default()).unwrap();
            let t = block_on(s.acquire_fence(WriterId(11))).unwrap();
            *new_side.lock().unwrap() = Some((s, t));
        }));
    }
    hook.n.store(0, Ordering::SeqCst);
    hook.fire_at.store(step, Ordering::SeqCst);
    let purged = block_on(old.purge_history(&t_old, Lsn(h), &base));
    let taken = new_side.lock().unwrap().take();
    let Some((new, t_new)) = taken else {
        assert!(purged.is_ok(), "{ctx}: untouched purge failed: {purged:?}");
        return false;
    };
    // The write in flight when the take-over landed had already passed its
    // fence check and may complete (the same one-straggler window as an
    // append); no write may be *issued* after it, so the purge either stops
    // `Fenced` or that write was its last.
    // The only write allowed after it is the withdrawal of a checkpoint the
    // old instance had just published (its post-PUT fence check failed).
    let after = hook.after.lock().unwrap().clone();
    assert!(
        after
            .iter()
            .all(|(op, k)| *op == "delete" && k.ends_with(".ckpt")),
        "{ctx}: the old instance kept writing after the take-over: {after:?} ({purged:?})"
    );
    assert!(
        purged.is_ok() || matches!(purged, Err(twill_storage::StorageError::Fenced { .. })),
        "{ctx}: {purged:?}"
    );
    // The old instance's next write is fenced too.
    assert!(
        block_on(old.append_wal(&t_old, &[w(b"old-late")])).is_err(),
        "{ctx}"
    );

    // The new owner continues the stream.
    let next = block_on(new.append_wal(&t_new, &[w(b"new-0")])).unwrap();
    assert_eq!(next.0, head + 1, "{ctx}: gap-free after the take-over");
    let with_new = |mut h: History| {
        h.push((head + 1, b"new-0".to_vec()));
        h
    };
    let got = history(&open(durable.clone()));
    assert!(
        got == with_new(pre.clone()) || got == with_new(post.clone()),
        "{ctx}: half-purged history after a take-over:\n got {got:?}"
    );

    // The new owner finishes the job.
    block_on(new.purge_history(&t_new, Lsn(h), &base))
        .unwrap_or_else(|e| panic!("{ctx}: new owner's purge: {e}"));
    assert_eq!(history(&new), with_new(post), "{ctx}: re-run result");
    for needle in PURGED {
        assert!(
            block_on(new.scan_for_bytes(needle))
                .unwrap()
                .matches
                .is_empty(),
            "{ctx}: {:?} still stored",
            String::from_utf8_lossy(needle)
        );
    }
    true
}

#[test]
fn exp4d_lease_takeover_during_purge_mem() {
    let mut fired = 0;
    for second_round in [false, true] {
        for step in 1..=200u64 {
            if !takeover_in_purge_cycle(second_round, step) {
                break;
            }
            fired += 1;
        }
    }
    assert!(
        fired >= 6,
        "the sweep must cover the purge's write sequence ({fired})"
    );
}
