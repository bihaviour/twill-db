//! Writer-lease handoff for the embedded profile (#141 — Cloud Run revision
//! rollouts): the **acquire policy** an opener applies when another instance
//! holds a live lease, and the **lease gate** that makes a fenced-out or
//! draining writer fail fast with a retryable error.
//!
//! ## Acquire policy (`lease=` URL parameter)
//!
//! Fencing is already *safe* without any of this — every acquire bumps the CAS
//! epoch and the previous holder's next append fails `Fenced`. The policy is
//! about *liveness*: what a new instance does while an old one may still be
//! draining. It reads the durable lease through
//! [`twill_storage::Storage::fence_status`] (backend-agnostic) and is chosen
//! per open, so the same binary serves `file://` and `gs://`:
//!
//! * `lease=wait` (**default**) — if a *different* owner holds a live lease,
//!   poll until it is released (a clean drain stamps it free at once) or
//!   expires, for at most `lease_wait_ms` (default 10 000 — the default lease
//!   TTL and Cloud Run's SIGTERM grace), then take over. So a new instance is
//!   writable within `min(lease_wait_ms, remaining TTL) + poll` — never stuck
//!   behind a crashed holder, and never fencing a live one that is about to
//!   release.
//! * `lease=takeover` — bump the epoch immediately (the pre-#141 behaviour).
//! * `lease=fail` — if a live lease is held, fail the open at once with
//!   [`EngineStatus::ErrFenced`] so the caller can retry asynchronously (the
//!   non-blocking shape for an event loop: see the Bun client's `openWithRetry`).
//!
//! A backend that publishes no liveness (`fence_status` → `None`) degrades
//! `wait`/`fail` to take-over.
//!
//! ## Lease gate
//!
//! [`LeaseGate`] wraps the database's storage (a [`Storage`] decorator, so every
//! durable write path — group commit, DDL, vector checkpoints — is covered
//! without touching them). Before each `append_wal`/`put_page` it:
//!
//! 1. rejects the write if the database is **draining** ([`Database::drain`]) or
//!    already known **fenced**, returning `StorageError::Fenced` — nothing is
//!    appended, so the group-commit batch rolls back every member and acks none;
//! 2. **lazily renews** the lease when less than half its TTL remains — the
//!    embedded heartbeat, with no thread in the engine core (a process that
//!    stays idle simply lets its lease lapse; it is re-stamped on the next
//!    write, or by an explicit `renew_lease()` / client-side timer);
//! 3. counts the write in flight, so `drain()` can wait for it.
//!
//! A `Fenced` result from the backend marks the gate fenced, so later writes
//! fail fast without a storage round-trip. Both cases surface as
//! [`EngineStatus::ErrFenced`] (SQLSTATE `57T01` in server mode): *retryable*,
//! nothing was committed, and this handle can no longer write — close it and
//! retry against the current writer.
//!
//! [`Database::drain`]: crate::Database::drain

use crate::error::{EngineError, EngineStatus, Result};
use async_trait::async_trait;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use twill_storage::{
    block_on, now_ms, query_param, BranchId, BranchRef, ErasureScan, FenceToken, LeaseInfo,
    LogEntry, Lsn, Page, PageId, PurgeOutcome, RetentionMark, Storage, StorageError, StorageStats,
    WalRecord, WriterId, DEFAULT_LEASE_TTL,
};

/// What an opener does when another instance holds a live lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseMode {
    /// Wait (bounded) for release/expiry, then take over. The default.
    Wait,
    /// Take over immediately (fence the current holder).
    TakeOver,
    /// Fail the open with [`EngineStatus::ErrFenced`] if a live lease is held.
    Fail,
}

/// The per-open acquire policy, parsed from the URL (`lease`, `lease_wait_ms`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseOptions {
    pub mode: LeaseMode,
    /// Upper bound on a `Wait` before taking over.
    pub wait: Duration,
    /// Poll interval while waiting.
    pub poll: Duration,
}

/// Default upper bound on a `lease=wait` open: the default lease TTL, so a
/// crashed holder has always expired by the time the wait ends.
pub const DEFAULT_LEASE_WAIT: Duration = DEFAULT_LEASE_TTL;
/// Poll interval while waiting for a live lease.
pub const LEASE_POLL: Duration = Duration::from_millis(100);
/// Largest accepted `lease_wait_ms`.
const MAX_LEASE_WAIT: Duration = Duration::from_secs(600);

impl Default for LeaseOptions {
    fn default() -> LeaseOptions {
        LeaseOptions {
            mode: LeaseMode::Wait,
            wait: DEFAULT_LEASE_WAIT,
            poll: LEASE_POLL,
        }
    }
}

impl LeaseOptions {
    /// Parse `lease=wait|takeover|fail` and `lease_wait_ms=N` from `url`.
    /// Malformed values are a misuse error, never silently defaulted.
    pub fn from_url(url: &str) -> Result<LeaseOptions> {
        let mut o = LeaseOptions::default();
        if let Some(m) = query_param(url, "lease") {
            o.mode = match m.to_ascii_lowercase().as_str() {
                "wait" => LeaseMode::Wait,
                "takeover" | "take-over" | "take_over" => LeaseMode::TakeOver,
                "fail" => LeaseMode::Fail,
                other => {
                    return Err(EngineError::misuse(format!(
                        "lease must be wait, takeover or fail, got {other:?}"
                    )))
                }
            };
        }
        if let Some(v) = query_param(url, "lease_wait_ms") {
            let ms: u64 = v.parse().map_err(|_| {
                EngineError::misuse(format!("lease_wait_ms must be an integer, got {v:?}"))
            })?;
            let wait = Duration::from_millis(ms);
            if wait > MAX_LEASE_WAIT {
                return Err(EngineError::misuse(format!(
                    "lease_wait_ms {ms} exceeds {}",
                    MAX_LEASE_WAIT.as_millis()
                )));
            }
            o.wait = wait;
        }
        Ok(o)
    }
}

/// Acquire the writer fence for `owner` under `opts` (see the module docs).
pub(crate) fn acquire(
    storage: &dyn Storage,
    owner: WriterId,
    opts: &LeaseOptions,
) -> Result<FenceToken> {
    if opts.mode == LeaseMode::TakeOver {
        return Ok(block_on(storage.acquire_fence(owner))?);
    }
    let start = Instant::now();
    loop {
        let held =
            block_on(storage.fence_status())?.filter(|l| l.owner != owner && l.is_live(now_ms()));
        let Some(lease) = held else {
            return Ok(block_on(storage.acquire_fence(owner))?);
        };
        if opts.mode == LeaseMode::Fail {
            return Err(busy(&lease));
        }
        let elapsed = start.elapsed();
        if elapsed >= opts.wait {
            // Bounded wait is over: take over. Safe — the epoch bump fences the
            // holder, whose next write fails `ErrFenced` (retryable).
            return Ok(block_on(storage.acquire_fence(owner))?);
        }
        let until_expiry = Duration::from_millis(lease.remaining_ms(now_ms()));
        let nap = opts
            .poll
            .min(opts.wait - elapsed)
            .min(until_expiry.max(Duration::from_millis(1)));
        std::thread::sleep(nap);
    }
}

fn busy(lease: &LeaseInfo) -> EngineError {
    EngineError::new(
        EngineStatus::ErrFenced,
        format!(
            "writer lease busy: another instance holds the lease (epoch {}, expires in {} ms); \
             retry the open (retryable)",
            lease.epoch,
            lease.remaining_ms(now_ms())
        ),
    )
}

/// The writer's role as seen through the gate (`engine_writer_state`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum WriterState {
    /// Holds the lease (as far as this process knows) and accepts writes.
    Writer = 0,
    /// `drain()` was called: writes are rejected, the lease is (being) released.
    Draining = 1,
    /// A newer writer took over: writes are rejected. Close and reopen.
    Fenced = 2,
    /// A read-only snapshot: never held a lease.
    ReadOnly = 3,
}

/// Shared lease state for one [`crate::Database`]: drain flag + in-flight
/// write count, the fenced mark, and the lazy-renewal deadline.
pub(crate) struct LeaseControl {
    gate: Mutex<GateState>,
    cv: Condvar,
    fenced: AtomicBool,
    /// The newer epoch that fenced us (for the error message).
    fenced_by: AtomicU64,
    epoch: u64,
    ttl: Duration,
    /// When the lease we last stamped expires (process-local monotonic clock).
    lease_until: Mutex<Instant>,
    read_only: bool,
}

#[derive(Default)]
struct GateState {
    draining: bool,
    inflight: u32,
}

impl LeaseControl {
    pub(crate) fn new(token: &FenceToken, acquired_at: Instant) -> LeaseControl {
        LeaseControl {
            gate: Mutex::new(GateState::default()),
            cv: Condvar::new(),
            fenced: AtomicBool::new(false),
            fenced_by: AtomicU64::new(0),
            epoch: token.epoch,
            ttl: token.lease_until.saturating_duration_since(acquired_at),
            lease_until: Mutex::new(token.lease_until),
            read_only: false,
        }
    }

    /// An inert control for a read-only snapshot (no lease, never writes).
    pub(crate) fn read_only() -> LeaseControl {
        LeaseControl {
            gate: Mutex::new(GateState::default()),
            cv: Condvar::new(),
            fenced: AtomicBool::new(false),
            fenced_by: AtomicU64::new(0),
            epoch: 0,
            ttl: Duration::ZERO,
            lease_until: Mutex::new(Instant::now()),
            read_only: true,
        }
    }

    pub(crate) fn state(&self) -> WriterState {
        if self.read_only {
            WriterState::ReadOnly
        } else if self.fenced.load(Ordering::SeqCst) {
            WriterState::Fenced
        } else if self.gate.lock().unwrap().draining {
            WriterState::Draining
        } else {
            WriterState::Writer
        }
    }

    pub(crate) fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::SeqCst)
    }

    /// Record that the backend reported us fenced by `current`.
    pub(crate) fn mark_fenced(&self, current: u64) {
        self.fenced_by.store(current, Ordering::SeqCst);
        self.fenced.store(true, Ordering::SeqCst);
    }

    /// Record a successful renewal's new expiry.
    pub(crate) fn renewed(&self, token: &FenceToken) {
        *self.lease_until.lock().unwrap() = token.lease_until;
    }

    /// The error a rejected write returns. `held == current` encodes "this
    /// instance stepped down voluntarily (draining)"; see [`crate::db::commit_error`].
    fn rejection(&self) -> StorageError {
        if self.is_fenced() {
            StorageError::Fenced {
                held: self.epoch,
                current: self.fenced_by.load(Ordering::SeqCst).max(self.epoch + 1),
            }
        } else {
            StorageError::Fenced {
                held: self.epoch,
                current: self.epoch,
            }
        }
    }

    /// Admit one durable write, or reject it if draining / fenced.
    fn enter(&self) -> std::result::Result<(), StorageError> {
        let mut g = self.gate.lock().unwrap();
        if g.draining || self.is_fenced() {
            return Err(self.rejection());
        }
        g.inflight += 1;
        Ok(())
    }

    fn exit(&self) {
        let mut g = self.gate.lock().unwrap();
        g.inflight -= 1;
        if g.inflight == 0 {
            self.cv.notify_all();
        }
    }

    /// Stop admitting writes and wait until every admitted one has finished
    /// (its durable append returned, success or failure). Idempotent.
    pub(crate) fn drain(&self) {
        let mut g = self.gate.lock().unwrap();
        g.draining = true;
        while g.inflight > 0 {
            g = self.cv.wait(g).unwrap();
        }
    }

    /// Whether the lease should be re-stamped before the next write: less than
    /// half its TTL remains.
    fn renewal_due(&self) -> bool {
        let until = *self.lease_until.lock().unwrap();
        Instant::now() + self.ttl / 2 >= until
    }
}

/// The [`Storage`] decorator every writable [`crate::Database`] talks through.
/// See the module docs.
pub(crate) struct LeaseGate {
    inner: Box<dyn Storage>,
    ctl: Arc<LeaseControl>,
}

impl LeaseGate {
    pub(crate) fn new(inner: Box<dyn Storage>, ctl: Arc<LeaseControl>) -> LeaseGate {
        LeaseGate { inner, ctl }
    }

    /// Run one durable write through the gate.
    async fn gated<T, F>(
        &self,
        token: &FenceToken,
        write: F,
    ) -> std::result::Result<T, StorageError>
    where
        F: std::future::Future<Output = std::result::Result<T, StorageError>>,
    {
        self.ctl.enter()?;
        let r = async {
            if self.ctl.renewal_due() {
                match self.inner.renew_fence(token).await {
                    Ok(t) => self.ctl.renewed(&t),
                    Err(e @ StorageError::Fenced { .. }) => return Err(e),
                    // A transient renewal failure is not fatal: the append
                    // itself re-checks the fence durably.
                    Err(_) => {}
                }
            }
            write.await
        }
        .await;
        if let Err(StorageError::Fenced { current, .. }) = &r {
            self.ctl.mark_fenced(*current);
        }
        self.ctl.exit();
        r
    }
}

#[async_trait]
impl Storage for LeaseGate {
    async fn get_page(&self, page_id: PageId, lsn: Lsn) -> std::result::Result<Page, StorageError> {
        self.inner.get_page(page_id, lsn).await
    }

    async fn get_pages(
        &self,
        ids: &[PageId],
        lsn: Lsn,
    ) -> std::result::Result<Vec<std::result::Result<Page, StorageError>>, StorageError> {
        self.inner.get_pages(ids, lsn).await
    }

    async fn append_wal(
        &self,
        token: &FenceToken,
        records: &[WalRecord],
    ) -> std::result::Result<Lsn, StorageError> {
        self.gated(token, self.inner.append_wal(token, records))
            .await
    }

    async fn put_page(
        &self,
        token: &FenceToken,
        page_id: PageId,
        image: &[u8],
    ) -> std::result::Result<Lsn, StorageError> {
        self.gated(token, self.inner.put_page(token, page_id, image))
            .await
    }

    async fn scan_wal(&self, after: Lsn) -> std::result::Result<Vec<LogEntry>, StorageError> {
        self.inner.scan_wal(after).await
    }

    async fn flush(&self) -> std::result::Result<(), StorageError> {
        self.inner.flush().await
    }

    async fn durable_lsn(&self) -> std::result::Result<Lsn, StorageError> {
        self.inner.durable_lsn().await
    }

    async fn get_commit_lsn(&self) -> std::result::Result<Lsn, StorageError> {
        self.inner.get_commit_lsn().await
    }

    async fn acquire_fence(
        &self,
        owner: WriterId,
    ) -> std::result::Result<FenceToken, StorageError> {
        self.inner.acquire_fence(owner).await
    }

    async fn renew_fence(
        &self,
        token: &FenceToken,
    ) -> std::result::Result<FenceToken, StorageError> {
        match self.inner.renew_fence(token).await {
            Ok(t) => {
                self.ctl.renewed(&t);
                Ok(t)
            }
            Err(e) => {
                if let StorageError::Fenced { current, .. } = &e {
                    self.ctl.mark_fenced(*current);
                }
                Err(e)
            }
        }
    }

    async fn release_fence(&self, token: FenceToken) -> std::result::Result<(), StorageError> {
        self.inner.release_fence(token).await
    }

    async fn fence_status(&self) -> std::result::Result<Option<LeaseInfo>, StorageError> {
        self.inner.fence_status().await
    }

    async fn create_branch(
        &self,
        name: &str,
        base_lsn: Lsn,
    ) -> std::result::Result<BranchId, StorageError> {
        self.inner.create_branch(name, base_lsn).await
    }

    async fn resolve_branch(
        &self,
        branch: BranchId,
    ) -> std::result::Result<BranchRef, StorageError> {
        self.inner.resolve_branch(branch).await
    }

    async fn list_branches(&self) -> std::result::Result<Vec<BranchRef>, StorageError> {
        self.inner.list_branches().await
    }

    async fn delete_branch(&self, branch: BranchId) -> std::result::Result<(), StorageError> {
        self.inner.delete_branch(branch).await
    }

    async fn set_retention_floor(&self, lsn: Lsn) -> std::result::Result<(), StorageError> {
        self.inner.set_retention_floor(lsn).await
    }

    async fn pitr_floor(&self) -> std::result::Result<Lsn, StorageError> {
        self.inner.pitr_floor().await
    }

    fn stats(&self) -> StorageStats {
        self.inner.stats()
    }

    // ---- #139 erasure: the purge and the retention clock are durable writes
    // under the fence, so they go through the gate like any append — a
    // draining or fenced writer cannot start one, and `drain()` waits for a
    // purge already running before it releases the lease.

    async fn purge_history(
        &self,
        token: &FenceToken,
        horizon: Lsn,
        base: &[WalRecord],
    ) -> std::result::Result<PurgeOutcome, StorageError> {
        self.gated(token, self.inner.purge_history(token, horizon, base))
            .await
    }

    async fn scan_for_bytes(
        &self,
        needle: &[u8],
    ) -> std::result::Result<ErasureScan, StorageError> {
        self.inner.scan_for_bytes(needle).await
    }

    async fn record_retention_mark(
        &self,
        token: &FenceToken,
        mark: RetentionMark,
    ) -> std::result::Result<(), StorageError> {
        self.gated(token, self.inner.record_retention_mark(token, mark))
            .await
    }

    async fn retention_marks(&self) -> std::result::Result<Vec<RetentionMark>, StorageError> {
        self.inner.retention_marks().await
    }
}

/// Acquire the fence for a fresh open under the URL's policy and wrap the
/// storage in a [`LeaseGate`]. Returns the gated storage, the token and the
/// shared control.
pub(crate) fn acquire_gated(
    storage: Box<dyn Storage>,
    owner: WriterId,
    opts: &LeaseOptions,
) -> Result<(Box<dyn Storage>, FenceToken, Arc<LeaseControl>)> {
    let token = acquire(storage.as_ref(), owner, opts)?;
    // Measured right after the acquire, so the derived TTL is only negligibly
    // shorter than the backend's.
    let ctl = Arc::new(LeaseControl::new(&token, Instant::now()));
    Ok((Box::new(LeaseGate::new(storage, ctl.clone())), token, ctl))
}

// ---- Connection entry points (#141) ------------------------------------------

impl crate::conn::Connection {
    /// A connection over a private database opened on an explicit storage
    /// backend (see [`crate::Database::open_with_storage`]).
    pub fn open_with_storage(
        storage: Box<dyn Storage>,
        opts: &LeaseOptions,
    ) -> Result<crate::conn::Connection> {
        Ok(Self::from_database(crate::Database::open_with_storage(
            storage, opts,
        )?))
    }

    /// Graceful step-down for a rollout / SIGTERM: see [`crate::Database::drain`].
    /// Rolls back this connection's own open transaction first (its commit
    /// could no longer succeed). Applies to every handle sharing the database.
    pub fn drain(&mut self) -> Result<()> {
        if self.in_transaction() {
            let _ = self.rollback();
        }
        self.database().drain()
    }

    /// Durably re-stamp the writer lease now (the explicit heartbeat; writes
    /// also renew lazily). [`EngineStatus::ErrFenced`] if a newer writer took
    /// over.
    pub fn renew_lease(&self) -> Result<()> {
        self.database().renew_lease()
    }

    /// The writer's lease role (writer / draining / fenced / read-only).
    pub fn writer_state(&self) -> WriterState {
        self.database().writer_state()
    }
}

impl crate::conn::Connection {
    /// Another connection on the *same* database (shares MVCC state, the write
    /// lane and the lease) — the in-process equivalent of opening the same URL
    /// twice, also for a private [`crate::Database::open_with_storage`] one.
    pub fn share(&self) -> crate::conn::Connection {
        Self::from_database(self.database().clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_parse() {
        let d = LeaseOptions::from_url("gs://b/db").unwrap();
        assert_eq!(d, LeaseOptions::default());
        let o = LeaseOptions::from_url("gs://b/db?lease=fail&lease_wait_ms=250").unwrap();
        assert_eq!(o.mode, LeaseMode::Fail);
        assert_eq!(o.wait, Duration::from_millis(250));
        assert_eq!(
            LeaseOptions::from_url("file:///x?lease=takeover")
                .unwrap()
                .mode,
            LeaseMode::TakeOver
        );
        assert!(LeaseOptions::from_url("gs://b/db?lease=maybe").is_err());
        assert!(LeaseOptions::from_url("gs://b/db?lease_wait_ms=x").is_err());
    }
}
