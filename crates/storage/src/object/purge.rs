//! Object-store erasure (#139): replace the commit-log prefix at a horizon with
//! an erasure checkpoint, then physically delete / rewrite every object that
//! still holds erased bytes.
//!
//! Crash-atomicity comes from ordering, not from a multi-object transaction:
//!
//! 1. **Checkpoint** — one atomic PUT of `log/<first_seq>.H<H>.ckpt` carrying the
//!    engine's base image, the first retained slot, the LSN just before it, and
//!    the page floor (= the durable head: every page stored so far is erased).
//!    This single write is the commit point. Before it, recovery sees the
//!    untouched pre-purge history; from it on, recovery starts at the checkpoint,
//!    ignores slots below `first_seq`, and treats retained items at-or-below `H`
//!    and pages at-or-below the floor as erased — logically complete purge.
//! 2. **Floor** — the retention object moves to `H` (recovery also takes the
//!    checkpoint horizon, so a crash before this write is harmless).
//! 3. **Physical cleanup**, each step an idempotent single-object PUT or DELETE:
//!    rewrite retained slots holding erased items in place (erased items become
//!    `Skip`, so later LSNs are unchanged), delete slots below `first_seq`,
//!    superseded checkpoints, every delta/image layer, and marks below `H`.
//!    A crash here strands erased bytes that recovery already ignores; the next
//!    purge (at the same or a later horizon) finishes the job, and the verify
//!    scan reports them meanwhile.
//!
//! The whole procedure runs under the backend lock and behind the writer fence,
//! so the database's own writer cannot interleave and a stale writer is fenced.
//! #141: the fence is re-checked around the checkpoint PUT (a checkpoint a
//! fenced-out holder managed to write is withdrawn before any cleanup) and
//! before every cleanup write, so an instance that lost the lease to a
//! take-over mid-purge stops instead of completing it.

use super::*;
use crate::erasure::validate_purge;

/// One commit-log slot as seen by the purge walk.
struct Slot {
    seq: u64,
    key: String,
    lo: u64,
    hi: u64,
    items: Vec<LogItem>,
}

pub(super) fn purge(
    s: &ObjectStorage,
    token: &FenceToken,
    horizon: u64,
    base: &[WalRecord],
) -> Result<PurgeOutcome, StorageError> {
    s.check_fence(token)?;
    let mut g = s.inner.lock().unwrap();
    validate_purge(
        horizon,
        g.retention_floor,
        g.commit_lsn,
        base.len(),
        g.branches.values().map(|b| (b.id.0, b.base_lsn.0)),
    )?;
    let mut out = PurgeOutcome {
        horizon: Lsn(horizon),
        base_records: base.len() as u64,
        ..PurgeOutcome::default()
    };

    // ---- walk the live log from the previous checkpoint ------------------
    let prev = s.load_checkpoint()?;
    let (lsn_start, prev_first, prev_horizon) = match &prev {
        Some((m, c)) => {
            out.wal_records_erased += c.base.len() as u64;
            (m.lsn_before, m.first_seq, m.horizon)
        }
        None => (0, 1, 0),
    };
    let (slots, stale, lsn) = walk_log(s, lsn_start, prev_first)?;
    if lsn != g.durable_lsn {
        return Err(StorageError::Corruption(format!(
            "purge: log walk ends at lsn {lsn}, live head is {}",
            g.durable_lsn
        )));
    }

    // First retained slot: the first one reaching above the horizon.
    let (first_seq, lsn_before) = match slots.iter().find(|sl| sl.hi > horizon) {
        Some(sl) => (sl.seq, sl.lo - 1),
        None => (g.next_seq.max(prev_first), lsn),
    };
    count_erased(&slots, horizon, prev_horizon, &mut out);

    // ---- 1. the checkpoint: the commit point -----------------------------
    let meta = CkptMeta {
        horizon,
        first_seq,
        lsn_before,
        page_floor: g.durable_lsn.max(g.page_floor()),
    };
    let key = commit_checkpoint(s, token, &mut g, meta, base)?;
    out.artifacts_rewritten += 1;

    // ---- 2. the PITR floor -------------------------------------------------
    s.fenced_put(token, &s.retention_key(), &horizon.to_le_bytes())?;
    g.retention_floor = horizon;

    // ---- 3. physical cleanup ----------------------------------------------
    scrub_slots(s, token, &slots, first_seq, horizon, &mut out)?;
    delete_superseded(s, token, &mut g, stale, &key, horizon, &mut out)?;
    Ok(out)
}

/// Decode every log slot from `prev_first` on, numbering items from
/// `lsn_start + 1`. Returns the slots, the stale slot keys below `prev_first`
/// (stranded by an earlier crashed purge), and the LSN the walk ends at.
fn walk_log(
    s: &ObjectStorage,
    lsn_start: u64,
    prev_first: u64,
) -> Result<(Vec<Slot>, Vec<String>, u64), StorageError> {
    let mut lsn = lsn_start;
    let mut stale: Vec<String> = Vec::new();
    let mut slots: Vec<Slot> = Vec::new();
    for (seq, key) in s.log_slots(0)? {
        if seq < prev_first {
            stale.push(key);
            continue;
        }
        let got = s
            .obj_get(&key)?
            .ok_or_else(|| StorageError::Corruption(format!("missing log segment {key}")))?;
        let items = codec::decode_segment(&got.bytes)?;
        let lo = lsn + 1;
        lsn += items.len() as u64;
        slots.push(Slot {
            seq,
            key,
            lo,
            hi: lsn,
            items,
        });
    }
    Ok((slots, stale, lsn))
}

/// Count the WAL records newly erased (above the previous checkpoint, at-or-
/// below `horizon`) and every page image still in the log.
fn count_erased(slots: &[Slot], horizon: u64, prev_horizon: u64, out: &mut PurgeOutcome) {
    for sl in slots {
        for (i, item) in sl.items.iter().enumerate() {
            let l = sl.lo + i as u64;
            match item {
                LogItem::Wal(_) if l <= horizon && l > prev_horizon => out.wal_records_erased += 1,
                LogItem::Page { .. } => out.pages_erased += 1,
                _ => {}
            }
        }
    }
}

/// PUT the erasure checkpoint — the purge's single commit point — and adopt it
/// in memory. Returns its key.
fn commit_checkpoint(
    s: &ObjectStorage,
    token: &FenceToken,
    g: &mut Inner,
    meta: CkptMeta,
    base: &[WalRecord],
) -> Result<String, StorageError> {
    let key = s.ckpt_key(meta.first_seq, meta.horizon);
    let ckpt = codec::Checkpoint {
        horizon: meta.horizon,
        first_seq: meta.first_seq,
        lsn_before: meta.lsn_before,
        page_floor: meta.page_floor,
        base: base.iter().map(|r| r.bytes.clone()).collect(),
    };
    // A plain PUT: the single fenced writer owns this key, and a re-run at an
    // unchanged horizon atomically replaces its own earlier checkpoint. #141:
    // fence-checked before and after, withdrawn if the lease moved between.
    s.publish_checkpoint(token, &key, &codec::encode_checkpoint(&ckpt))?;
    g.next_seq = g.next_seq.max(meta.first_seq);
    g.ckpt = Some(meta);
    Ok(key)
}

/// The erased-item rewrite of a retained slot (items at-or-below the horizon
/// and every page become `Skip`), or `None` if it holds nothing erased.
fn rewrite_slot(sl: &Slot, horizon: u64) -> Option<Vec<LogItem>> {
    let erased =
        |i: usize, it: &LogItem| matches!(it, LogItem::Page { .. }) || sl.lo + i as u64 <= horizon;
    let dirty = sl
        .items
        .iter()
        .enumerate()
        .any(|(i, it)| erased(i, it) && !matches!(it, LogItem::Skip));
    dirty.then(|| {
        sl.items
            .iter()
            .enumerate()
            .map(|(i, it)| {
                if erased(i, it) {
                    LogItem::Skip
                } else {
                    it.clone()
                }
            })
            .collect()
    })
}

/// Delete the slots below `first_seq`; rewrite retained slots in place.
fn scrub_slots(
    s: &ObjectStorage,
    token: &FenceToken,
    slots: &[Slot],
    first_seq: u64,
    horizon: u64,
    out: &mut PurgeOutcome,
) -> Result<(), StorageError> {
    for sl in slots {
        if sl.seq < first_seq {
            s.fenced_delete(token, &sl.key)?;
            out.artifacts_deleted += 1;
        } else if let Some(items) = rewrite_slot(sl, horizon) {
            s.fenced_put(token, &sl.key, &codec::encode_segment(&items))?;
            out.artifacts_rewritten += 1;
        }
    }
    Ok(())
}

/// Delete stale slots, superseded checkpoints, every delta/image layer (and
/// drop the in-memory page state they backed), and marks below the horizon.
fn delete_superseded(
    s: &ObjectStorage,
    token: &FenceToken,
    g: &mut Inner,
    stale: Vec<String>,
    key: &str,
    horizon: u64,
    out: &mut PurgeOutcome,
) -> Result<(), StorageError> {
    for k in stale {
        s.fenced_delete(token, &k)?;
        out.artifacts_deleted += 1;
    }
    for k in s.obj_list(&s.log_prefix())? {
        if k != key && parse_ckpt_name(&k).is_some() {
            s.fenced_delete(token, &k)?;
            out.artifacts_deleted += 1;
        }
    }
    for prefix in [format!("{}delta/", s.prefix), format!("{}image/", s.prefix)] {
        for k in s.obj_list(&prefix)? {
            s.fenced_delete(token, &k)?;
            s.cache.lock().unwrap().remove(&k);
            out.artifacts_deleted += 1;
        }
    }
    g.deltas.clear();
    g.image = None;
    g.memtable.clear();
    g.memtable_bytes = 0;
    for k in s.obj_list(&s.marks_prefix())? {
        if parse_mark_name(&k).is_some_and(|m| m.lsn.0 < horizon) {
            s.fenced_delete(token, &k)?;
            out.artifacts_deleted += 1;
        }
    }
    Ok(())
}
