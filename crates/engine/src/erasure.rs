//! Physical erasure & history retention (#139) — the engine half.
//!
//! The engine is WAL-centric: every row it ever stored lives on durably as an
//! `Insert` record in the commit log, so a `DELETE` (or an `UPDATE` that
//! overwrites a personal field) removes nothing from storage on its own. A purge
//! rewrites history at a **horizon** `H` (a committed transaction boundary):
//!
//! 1. replay the durable log up to `H` into a scratch [`Store`];
//! 2. emit a **base image** — every catalog op `<= H` (DDL, indexes, views,
//!    policies, in order: they carry schema, not row data) replayed onto an empty
//!    store, then one `Insert` per row version *live* at `H` in its final shape
//!    (so a dropped column's values go too), then one `Commit`;
//! 3. hand it to [`Storage::purge_history`](twill_storage::Storage::purge_history),
//!    which atomically replaces every WAL record `<= H` with the base image,
//!    erases every page image, and moves the PITR floor to `H`.
//!
//! Replaying the purged log yields exactly the state the original log did at
//! every LSN `>= H` (row versions keep their ids; they are stamped created at
//! `H`), so nothing above the horizon changes. Every row version deleted or
//! overwritten at-or-below `H` is no longer stored anywhere.
//!
//! ## The retention clock
//!
//! LSNs carry no time. Each purge run first records a durable mark `(committed
//! head, now)`; a [`PurgeHorizon::Retention`] run then purges up to the newest
//! mark at least `keep_ms` old. Run every interval `I` (a scheduler or the
//! lifecycle controller), a value deleted at time `t` is erased from durable
//! storage by `t + keep + 2·I` at the latest.
//!
//! ## Branches & PITR
//!
//! A branch forked below `H` would read erased history through its parent, so
//! it is *expired*: the purge refuses ([`ExpiredBranches::Refuse`], the default)
//! or deletes it ([`ExpiredBranches::Drop`]). A branch forked at-or-above `H`
//! holds only history newer than the horizon and keeps working. Any branch or
//! restore target below the new floor is refused by the storage seam.
//!
//! The core stays thread-free: nothing here runs on its own. A purge is an
//! explicit call — the management CLI (`twilldb db purge`), the lifecycle
//! controller, or an embedder's scheduler drives it.

use crate::db::{apply_replay, commit_error, Database};
use crate::error::{EngineError, EngineStatus, Result};
use crate::store::{Store, PENDING};
use crate::wal::WalOp;
use std::sync::atomic::Ordering;
use twill_storage::{block_on, BranchId, ErasureScan, Lsn, RetentionMark, WalRecord};

/// How far back a purge erases history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PurgeHorizon {
    /// Erase all history: the horizon is the committed head ("erase now").
    Head,
    /// Erase history at-or-below this LSN (clamped to the committed head).
    Lsn(u64),
    /// Keep `keep_ms` of history: erase up to the newest retention mark at least
    /// that old. Nothing is erased until a mark has aged past the period.
    Retention { keep_ms: u64 },
}

/// What to do with branches forked below the horizon (they would read erased
/// history through their parent, so they cannot survive the purge).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpiredBranches {
    /// Refuse to purge while one exists (the safe default for interactive use).
    Refuse,
    /// Delete them as part of the purge (for unattended retention jobs).
    Drop,
}

/// A purge request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PurgeOptions {
    pub horizon: PurgeHorizon,
    pub expired_branches: ExpiredBranches,
    /// Wall clock for the retention clock (Unix ms); `None` = now. Tests and
    /// replayed schedules pin it.
    pub now_unix_ms: Option<u64>,
}

impl PurgeOptions {
    pub fn new(horizon: PurgeHorizon) -> PurgeOptions {
        PurgeOptions {
            horizon,
            expired_branches: ExpiredBranches::Refuse,
            now_unix_ms: None,
        }
    }
}

/// The outcome of [`Database::purge_history`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PurgeReport {
    /// Whether history was rewritten (false: nothing old enough yet).
    pub purged: bool,
    /// The horizon applied (the new history floor), or 0 when nothing purged.
    pub horizon_lsn: u64,
    /// The history floor before this run.
    pub previous_floor: u64,
    /// The committed head when the run started.
    pub committed_lsn: u64,
    /// The retention mark this run recorded, if any `(lsn, unix_ms)`.
    pub mark: Option<(u64, u64)>,
    pub base_records: u64,
    pub wal_records_erased: u64,
    pub pages_erased: u64,
    pub artifacts_rewritten: u64,
    pub artifacts_deleted: u64,
    /// Expired branches deleted by this run.
    pub branches_dropped: Vec<u64>,
    /// Why nothing was purged, when `purged` is false.
    pub note: String,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl Database {
    /// Physically erase history older than the requested horizon (#139). See the
    /// module docs for the guarantee; the purge runs under this handle's writer
    /// fence and concurrently with readers and writers (the storage rewrite is
    /// atomic under the backend's own lock; commits above the horizon are kept).
    pub fn purge_history(&self, opts: PurgeOptions) -> Result<PurgeReport> {
        if self.is_branch() {
            return Err(EngineError::misuse(
                "purge the base database; a branch is erased by expiring it",
            ));
        }
        if self.writer_state() != crate::lease::WriterState::Writer {
            // #141: fenced by a newer writer, or draining — retryable on the
            // current writer, never here.
            return Err(EngineError::new(
                EngineStatus::ErrFenced,
                "this writer is fenced or draining; it cannot purge (retryable on the current writer)",
            ));
        }
        let storage = &self.storage;
        let now = opts.now_unix_ms.unwrap_or_else(now_ms);
        let committed = self.committed_lsn();
        let mut report = PurgeReport {
            committed_lsn: committed,
            previous_floor: block_on(storage.pitr_floor()).map_err(commit_error)?.0,
            ..PurgeReport::default()
        };

        // Advance the retention clock first, so this run's head can become a
        // later run's horizon once it ages past the retention period.
        if committed > 0 {
            let mark = RetentionMark {
                lsn: Lsn(committed),
                unix_ms: now,
            };
            block_on(storage.record_retention_mark(&self.token, mark)).map_err(commit_error)?;
            report.mark = Some((committed, now));
        }

        let requested = match opts.horizon {
            PurgeHorizon::Head => committed,
            PurgeHorizon::Lsn(l) => l.min(committed),
            PurgeHorizon::Retention { keep_ms } => {
                let cutoff = now.saturating_sub(keep_ms);
                block_on(storage.retention_marks())
                    .map_err(commit_error)?
                    .iter()
                    .filter(|m| m.unix_ms <= cutoff)
                    .map(|m| m.lsn.0)
                    .max()
                    .unwrap_or(0)
                    .min(committed)
            }
        };

        let entries = block_on(storage.scan_wal(Lsn::ZERO)).map_err(commit_error)?;
        // The horizon must be a transaction boundary: the newest commit <= requested.
        let mut horizon = 0;
        for e in &entries {
            if e.lsn.0 > requested {
                break;
            }
            if matches!(WalOp::decode(&e.record.bytes)?, WalOp::Commit) {
                horizon = e.lsn.0;
            }
        }
        if horizon == 0 || horizon < report.previous_floor {
            report.note = if requested == 0 {
                "no history is older than the retention period yet".into()
            } else {
                "history at-or-below the horizon is already erased".into()
            };
            return Ok(report);
        }

        // Branches forked below the horizon are expired.
        let expired: Vec<BranchId> = block_on(storage.list_branches())
            .map_err(commit_error)?
            .into_iter()
            .filter(|b| b.base_lsn.0 < horizon)
            .map(|b| b.id)
            .collect();
        if !expired.is_empty() {
            let ids: Vec<String> = expired.iter().map(|b| b.0.to_string()).collect();
            if opts.expired_branches == ExpiredBranches::Refuse {
                return Err(EngineError::misuse(format!(
                    "branch(es) {} fork below purge horizon {horizon} and would read erased \
                     history; delete them or purge with expired branches dropped",
                    ids.join(", ")
                )));
            }
            if let Some(open) = expired.iter().find(|b| self.branch_is_open(**b)) {
                return Err(EngineError::txn(format!(
                    "expired branch {} is open in this process; close it before purging",
                    open.0
                )));
            }
            for b in &expired {
                block_on(storage.delete_branch(*b)).map_err(commit_error)?;
                report.branches_dropped.push(b.0);
            }
        }

        let base = build_base(&entries, horizon)?;
        let out = block_on(storage.purge_history(&self.token, Lsn(horizon), &base))
            .map_err(commit_error)?;
        self.purged.store(true, Ordering::SeqCst);

        report.purged = true;
        report.horizon_lsn = out.horizon.0;
        report.base_records = out.base_records;
        report.wal_records_erased = out.wal_records_erased;
        report.pages_erased = out.pages_erased;
        report.artifacts_rewritten = out.artifacts_rewritten;
        report.artifacts_deleted = out.artifacts_deleted;
        Ok(report)
    }

    /// Scan every durable artifact of this database (log, checkpoints, layers,
    /// branch overlays, stray temp files) for `needle` — the verify-purge proof.
    pub fn verify_erased(&self, needle: &[u8]) -> Result<ErasureScan> {
        block_on(self.storage.scan_for_bytes(needle)).map_err(commit_error)
    }

    /// The oldest LSN whose history is still stored (0 = never purged).
    pub fn history_floor(&self) -> Result<u64> {
        Ok(block_on(self.storage.pitr_floor()).map_err(commit_error)?.0)
    }
}

/// Build the base image standing in for the log prefix `<= horizon`: the
/// catalog ops in order, then every row version live at `horizon`, then a
/// `Commit`. Commit grouping mirrors recovery replay exactly, so replaying the
/// base reproduces the replayed state at `horizon`.
fn build_base(entries: &[twill_storage::LogEntry], horizon: u64) -> Result<Vec<WalRecord>> {
    let mut store = Store::default();
    let mut catalog: Vec<WalRecord> = Vec::new();
    let mut group: Vec<WalOp> = Vec::new();
    for e in entries {
        if e.lsn.0 > horizon {
            break;
        }
        match WalOp::decode(&e.record.bytes)? {
            WalOp::Commit => {
                for op in group.drain(..) {
                    if !matches!(op, WalOp::Insert { .. } | WalOp::Delete { .. }) {
                        catalog.push(op.encode());
                    }
                    apply_replay(&mut store, op, e.lsn.0);
                }
            }
            other => group.push(other),
        }
    }

    let mut out = catalog;
    let mut schemas = store.table_schemas();
    schemas.sort_by_key(|s| s.name.to_ascii_lowercase());
    for schema in schemas {
        let Some(t) = store.table(&schema.name) else {
            continue;
        };
        for r in &t.rows {
            if r.delete_lsn == 0 && r.create_lsn != PENDING {
                out.push(
                    WalOp::Insert {
                        table: schema.name.clone(),
                        vid: r.vid,
                        values: r.values.clone(),
                    }
                    .encode(),
                );
            }
        }
    }
    out.push(WalOp::Commit.encode());
    Ok(out)
}
