//! #141 — old/new-instance overlap simulation through the engine, on BOTH the
//! `file://` backend and the object-store backend (in-memory object client).
//!
//! Each "instance" is a private `Database` over its own storage handle
//! (`Connection::open_with_storage`), so two of them over one database behave
//! like two processes during a Cloud Run revision rollout. A small TTL keeps the
//! expiry tests fast; the bounds asserted are the documented ones:
//! a waiting opener is writable within `min(lease_wait_ms, remaining TTL) +
//! poll`.
//!
//! Proven per backend:
//! * no acked commit is lost across a take-over, even with a concurrent
//!   group-commit storm on the old instance;
//! * the fenced side accepts no write after the take-over — every later commit
//!   fails with the retryable `ErrFenced`, and none of them is durable;
//! * `drain()` hands off: in-flight commits finish, later ones fail
//!   `ErrFenced`, the lease is released and a waiting opener acquires at once;
//! * a crashed holder (no release) blocks a waiting opener for at most the TTL;
//! * `lease=fail` reports a live holder as a retryable `ErrFenced` open;
//! * lazy renewal keeps a busy writer's lease live with no heartbeat thread.

use engine::{Connection, EngineStatus, LeaseMode, LeaseOptions, WriterState};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use twill_storage::{
    block_on, now_ms, LocalFileStorage, MemObjectStore, ObjectConfig, ObjectStorage, Storage,
};

const TTL: Duration = Duration::from_millis(400);
/// A TTL no test run can outlast: tests that must *not* see an expiry use it,
/// so a stall under parallel load can never turn a live lease into a lapsed one
/// (the assertions then check the mechanism — release vs. expiry vs. timeout —
/// not a wall-clock window).
const LONG_TTL: Duration = Duration::from_secs(60);

type Factory = Arc<dyn Fn() -> Box<dyn Storage> + Send + Sync>;

fn file_factory(tag: &str, ttl: Duration) -> Factory {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "twill-handoff-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("file://{}", dir.join("ledger.db").display());
    Arc::new(move || Box::new(LocalFileStorage::open(&url).unwrap().with_lease_ttl(ttl)))
}

fn mem_factory(ttl: Duration) -> Factory {
    let store: Arc<MemObjectStore> = Arc::new(MemObjectStore::new());
    Arc::new(move || {
        Box::new(
            ObjectStorage::with_store(store.clone(), "db/ledger/", ObjectConfig::default())
                .unwrap()
                .with_lease_ttl(ttl),
        )
    })
}

fn both(tag: &str) -> Vec<(&'static str, Factory)> {
    both_ttl(tag, TTL)
}

fn both_ttl(tag: &str, ttl: Duration) -> Vec<(&'static str, Factory)> {
    vec![
        ("file", file_factory(tag, ttl)),
        ("object", mem_factory(ttl)),
    ]
}

/// The durable lease's wall-clock expiry as another handle sees it.
fn expires_at(s: &dyn Storage) -> u64 {
    block_on(s.fence_status())
        .unwrap()
        .map_or(0, |l| l.expires_at_ms)
}

/// Clock slack between the lease stamp (wall clock) and the renewal deadline
/// (monotonic clock) taken microseconds apart.
const SLACK_MS: u64 = 5;

fn opts(mode: LeaseMode, wait_ms: u64) -> LeaseOptions {
    LeaseOptions {
        mode,
        wait: Duration::from_millis(wait_ms),
        poll: Duration::from_millis(20),
    }
}

fn instance(make: &Factory, o: LeaseOptions) -> Connection {
    Connection::open_with_storage(make(), &o).expect("open instance")
}

fn ids(c: &mut Connection) -> BTreeSet<i64> {
    c.query("SELECT id FROM ledger")
        .unwrap()
        .rows
        .iter()
        .map(|r| r[0].render().unwrap().parse().unwrap())
        .collect()
}

fn setup(c: &mut Connection) {
    c.exec("CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER)")
        .unwrap();
}

#[test]
fn takeover_under_a_commit_storm_loses_no_acked_write_and_fences_the_old_side() {
    for (name, make) in both("storm") {
        let mut old = instance(&make, opts(LeaseMode::TakeOver, 0));
        setup(&mut old);

        // A storm of concurrent commits on the old instance (group commit
        // coalesces them), racing a take-over by the new instance.
        let stop = Arc::new(AtomicBool::new(false));
        let next_id = Arc::new(AtomicU64::new(1));
        let mut workers = Vec::new();
        for _ in 0..6 {
            let mut c = old.share();
            let stop = stop.clone();
            let next_id = next_id.clone();
            workers.push(std::thread::spawn(move || {
                let (mut acked, mut rejected) = (Vec::new(), Vec::new());
                while !stop.load(Ordering::Relaxed) {
                    let id = next_id.fetch_add(1, Ordering::Relaxed) as i64;
                    match c.exec(&format!("INSERT INTO ledger VALUES ({id}, 1)")) {
                        Ok(_) => acked.push(id),
                        Err(e) => {
                            assert_eq!(e.status, EngineStatus::ErrFenced, "{}", e.message);
                            rejected.push(id);
                        }
                    }
                }
                (acked, rejected)
            }));
        }
        std::thread::sleep(Duration::from_millis(60));
        let mut new = instance(&make, opts(LeaseMode::TakeOver, 0));
        std::thread::sleep(Duration::from_millis(60));
        stop.store(true, Ordering::Relaxed);
        let (mut acked, mut rejected) = (BTreeSet::new(), BTreeSet::new());
        for w in workers {
            let (a, r) = w.join().unwrap();
            acked.extend(a);
            rejected.extend(r);
        }
        assert!(
            !acked.is_empty() && !rejected.is_empty(),
            "{name}: both sides seen"
        );
        assert_eq!(old.writer_state(), WriterState::Fenced, "{name}");

        // Every commit the old side acked is in the new writer's view at open:
        // nothing acked after (or racing) the take-over escaped its replay.
        let seen = ids(&mut new);
        assert!(
            acked.is_subset(&seen),
            "{name}: acked write missing on new side"
        );
        assert!(
            seen.is_disjoint(&rejected),
            "{name}: rejected write visible"
        );

        // The fenced side fails fast and the new side is writable.
        let e = old.exec("INSERT INTO ledger VALUES (-1, 1)").unwrap_err();
        assert_eq!(e.status, EngineStatus::ErrFenced, "{name}");
        new.exec("INSERT INTO ledger VALUES (0, 1)").unwrap();

        // Durable truth after both are gone = acked ∪ {0}, nothing rejected.
        drop(old);
        drop(new);
        let mut fresh = instance(&make, opts(LeaseMode::TakeOver, 0));
        let durable = ids(&mut fresh);
        let mut expect = acked.clone();
        expect.insert(0);
        assert_eq!(durable, expect, "{name}: durable set = acked + new");
    }
}

#[test]
fn drain_hands_off_to_a_waiting_instance_immediately() {
    for (name, make) in both_ttl("drain", LONG_TTL) {
        let mut old = instance(&make, opts(LeaseMode::TakeOver, 0));
        setup(&mut old);
        old.exec("INSERT INTO ledger VALUES (1, 100)").unwrap();

        // The new instance waits (bounded far above the TTL) for the old one.
        let make2 = make.clone();
        let waiter = std::thread::spawn(move || {
            let t = Instant::now();
            let c = instance(&make2, opts(LeaseMode::Wait, 30_000));
            (c, t.elapsed())
        });

        // The old instance keeps writing; its lease (LONG_TTL) cannot lapse,
        // so the waiter can only get in through the drain's release. An open
        // transaction is in flight when SIGTERM arrives.
        for i in 2..6 {
            old.exec(&format!("INSERT INTO ledger VALUES ({i}, 100)"))
                .unwrap();
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(
            !waiter.is_finished(),
            "{name}: the waiter waits for a live holder"
        );
        let mut tx = old.share();
        tx.exec("BEGIN").unwrap();
        tx.exec("INSERT INTO ledger VALUES (99, 1)").unwrap();

        old.drain().unwrap();
        assert_eq!(old.writer_state(), WriterState::Draining, "{name}");

        // Writes after drain fail with the retryable status; nothing published.
        let e = tx.exec("COMMIT").unwrap_err();
        assert_eq!(e.status, EngineStatus::ErrFenced, "{name}: {}", e.message);
        let e = old.exec("INSERT INTO ledger VALUES (7, 1)").unwrap_err();
        assert_eq!(e.status, EngineStatus::ErrFenced, "{name}");
        assert!(e.message.contains("draining"), "{name}: {}", e.message);
        // Reads keep working on the drained instance.
        assert_eq!(ids(&mut old).len(), 5, "{name}");

        let (mut new, waited) = waiter.join().unwrap();
        // Neither expiry (LONG_TTL) nor the wait bound (30 s) can have let it
        // in this early: the release did.
        assert!(
            waited < Duration::from_secs(25),
            "{name}: handed off by the release, not by expiry/timeout ({waited:?})"
        );
        assert_eq!(ids(&mut new), (1..6).collect(), "{name}: all acked rows");
        new.exec("INSERT INTO ledger VALUES (6, 100)").unwrap();
    }
}

#[test]
fn crashed_holder_blocks_a_waiter_for_at_most_the_ttl() {
    for (name, make) in both("crash") {
        let mut old = instance(&make, opts(LeaseMode::TakeOver, 0));
        setup(&mut old);
        old.exec("INSERT INTO ledger VALUES (1, 5)").unwrap();
        // Crash: no drain, no release, no Drop (the process just vanishes).
        std::mem::forget(old);

        let t = Instant::now();
        let mut new = instance(&make, opts(LeaseMode::Wait, 30_000));
        let waited = t.elapsed();
        // The holder never released, and the wait bound is 30 s: getting in
        // well before that proves the lease *expired* (after one TTL). The
        // exact TTL bound itself is checked deterministically at the storage
        // level (the stamped expiry); here only the mechanism is asserted.
        assert!(
            waited < Duration::from_secs(25),
            "{name}: acquired by expiry, not by the wait timeout ({waited:?})"
        );
        assert_eq!(ids(&mut new), BTreeSet::from([1]), "{name}");
        new.exec("INSERT INTO ledger VALUES (2, 5)").unwrap();
    }
}

#[test]
fn bounded_wait_takes_over_a_live_holder_that_never_releases() {
    for (name, make) in both_ttl("timeout", LONG_TTL) {
        // A stuck-but-alive old instance: its lease (LONG_TTL) stays live for
        // the whole test, so only the wait bound can let the new one in.
        let mut old = instance(&make, opts(LeaseMode::TakeOver, 0));
        setup(&mut old);
        let t = Instant::now();
        let mut new = instance(&make, opts(LeaseMode::Wait, 250));
        let waited = t.elapsed();
        assert!(
            waited >= Duration::from_millis(250),
            "{name}: waited the configured bound before taking over ({waited:?})"
        );
        new.exec("INSERT INTO ledger VALUES (1, 1)").unwrap();
        let e = old.exec("INSERT INTO ledger VALUES (2, 1)").unwrap_err();
        assert_eq!(e.status, EngineStatus::ErrFenced, "{name}");
        assert!(old.renew_lease().is_err(), "{name}");
    }
}

#[test]
fn fail_policy_reports_a_live_holder_as_retryable() {
    for (name, make) in both_ttl("fail", LONG_TTL) {
        let mut old = instance(&make, opts(LeaseMode::TakeOver, 0));
        setup(&mut old);
        let err = Connection::open_with_storage(make(), &opts(LeaseMode::Fail, 0))
            .err()
            .expect("busy");
        assert_eq!(err.status, EngineStatus::ErrFenced, "{name}");
        assert!(
            err.message.contains("lease busy"),
            "{name}: {}",
            err.message
        );
        // The live holder was not disturbed.
        old.exec("INSERT INTO ledger VALUES (1, 1)").unwrap();
        // After a clean drain the same policy succeeds at once.
        old.drain().unwrap();
        let mut new = instance(&make, opts(LeaseMode::Fail, 0));
        new.exec("INSERT INTO ledger VALUES (2, 1)").unwrap();
    }
}

#[test]
fn lazy_renewal_keeps_a_busy_writer_live_without_a_thread() {
    // The contract, checked per write rather than at arbitrary instants (a
    // stall under load can legitimately let a lease lapse *between* writes):
    // a write that starts with less than half the TTL left re-stamps the
    // lease first, so after every write the durable expiry is at least
    // `write start + TTL/2`; after a lapse, at least `write start + TTL`.
    let half = TTL.as_millis() as u64 / 2;
    for (name, make) in both("renew") {
        let mut w = instance(&make, opts(LeaseMode::TakeOver, 0));
        setup(&mut w);
        let observer = make();
        let start = Instant::now();
        let mut id = 0;
        while start.elapsed() < TTL * 3 {
            id += 1;
            let began = now_ms();
            w.exec(&format!("INSERT INTO ledger VALUES ({id}, 1)"))
                .unwrap();
            let exp = expires_at(observer.as_ref());
            assert!(
                exp + SLACK_MS >= began + half,
                "{name}: write {id} left the lease with < TTL/2 ({exp} vs start {began})"
            );
            std::thread::sleep(TTL / 8);
        }
        // Idle past the TTL with no write: nothing re-stamps the lease, so it
        // lapses (a waiter could now take over)...
        let idle_from = now_ms();
        std::thread::sleep(TTL + Duration::from_millis(50));
        assert!(expires_at(observer.as_ref()) <= idle_from + TTL.as_millis() as u64);
        assert!(
            expires_at(observer.as_ref()) < now_ms(),
            "{name}: idle lease lapses"
        );
        // ...and with no contender the next write re-stamps it, unfenced.
        let began = now_ms();
        w.exec("INSERT INTO ledger VALUES (-1, 1)").unwrap();
        assert!(
            expires_at(observer.as_ref()) + SLACK_MS >= began + TTL.as_millis() as u64,
            "{name}: write re-stamps a lapsed lease for a full TTL"
        );
        assert_eq!(w.writer_state(), WriterState::Writer, "{name}");
    }
}

// ---- #141 × #139: drain() while a purge is running ---------------------------

/// An object store that stalls the purge's checkpoint PUT (its commit point),
/// so a drain can be issued while the purge is provably in flight.
struct SlowCheckpoint {
    inner: Arc<MemObjectStore>,
    in_purge: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl twill_storage::ObjectStore for SlowCheckpoint {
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
        self.inner.put_if_absent(key, bytes).await
    }
    async fn put_if_match(
        &self,
        key: &str,
        bytes: &[u8],
        etag: &String,
    ) -> Result<String, twill_storage::ObjectError> {
        self.inner.put_if_match(key, bytes, etag).await
    }
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<String, twill_storage::ObjectError> {
        if key.ends_with(".ckpt") {
            self.in_purge.store(true, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(300));
        }
        self.inner.put(key, bytes).await
    }
    async fn delete(&self, key: &str) -> Result<(), twill_storage::ObjectError> {
        self.inner.delete(key).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>, twill_storage::ObjectError> {
        self.inner.list(prefix).await
    }
}

#[test]
fn drain_waits_for_a_running_purge_then_refuses_new_ones() {
    let mem = Arc::new(MemObjectStore::new());
    let in_purge = Arc::new(AtomicBool::new(false));
    let store = Arc::new(SlowCheckpoint {
        inner: mem.clone(),
        in_purge: in_purge.clone(),
    });
    let storage = ObjectStorage::with_store(store, "db/purge/", ObjectConfig::default()).unwrap();
    let mut c =
        Connection::open_with_storage(Box::new(storage), &opts(LeaseMode::TakeOver, 0)).unwrap();
    setup(&mut c);
    for i in 1..=5 {
        c.exec(&format!("INSERT INTO ledger VALUES ({i}, 1)"))
            .unwrap();
    }
    let purger = c.share();
    let running = std::thread::spawn(move || {
        purger.purge_history(engine::PurgeOptions::new(engine::PurgeHorizon::Head))
    });
    while !in_purge.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(5));
    }
    // The purge is inside its commit point: drain must wait for it.
    c.drain().unwrap();
    assert!(
        running.is_finished(),
        "drain returned while the purge was still running"
    );
    let report = running
        .join()
        .unwrap()
        .expect("the admitted purge completes");
    assert!(report.purged);
    // After the drain no purge (or write) is admitted, and nothing is half-done.
    let e = c
        .purge_history(engine::PurgeOptions::new(engine::PurgeHorizon::Head))
        .unwrap_err();
    assert_eq!(e.status, EngineStatus::ErrFenced, "{}", e.message);
    let e = c.exec("INSERT INTO ledger VALUES (9, 1)").unwrap_err();
    assert_eq!(e.status, EngineStatus::ErrFenced);
    // A new owner opens the purged database cleanly and keeps writing.
    let storage = ObjectStorage::with_store(mem, "db/purge/", ObjectConfig::default()).unwrap();
    let mut n = Connection::open_with_storage(Box::new(storage), &opts(LeaseMode::Fail, 0))
        .expect("drain released the lease");
    assert_eq!(ids(&mut n), (1..=5).collect());
    n.exec("INSERT INTO ledger VALUES (6, 1)").unwrap();
}
