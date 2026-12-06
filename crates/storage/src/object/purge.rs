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
    let (mut lsn, prev_first) = match &prev {
        Some((m, c)) => {
            out.wal_records_erased += c.base.len() as u64;
            (m.lsn_before, m.first_seq)
        }
        None => (0, 1),
    };
    let mut stale: Vec<String> = Vec::new();
    let mut slots: Vec<Slot> = Vec::new();
    for (seq, key) in s.log_slots(0)? {
        if seq < prev_first {
            stale.push(key); // stranded by an earlier crashed purge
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
    let page_floor = g.durable_lsn.max(g.page_floor());
    let prev_horizon = prev.as_ref().map_or(0, |(m, _)| m.horizon);
    for sl in &slots {
        for (i, item) in sl.items.iter().enumerate() {
            let l = sl.lo + i as u64;
            match item {
                LogItem::Wal(_) if l <= horizon && l > prev_horizon => out.wal_records_erased += 1,
                LogItem::Page { .. } => out.pages_erased += 1,
                _ => {}
            }
        }
    }

    // ---- 1. the checkpoint: the commit point -----------------------------
    let key = s.ckpt_key(first_seq, horizon);
    let ckpt = codec::Checkpoint {
        horizon,
        first_seq,
        lsn_before,
        page_floor,
        base: base.iter().map(|r| r.bytes.clone()).collect(),
    };
    // A plain PUT: the single fenced writer owns this key, and a re-run at an
    // unchanged horizon atomically replaces its own earlier checkpoint.
    s.publish_checkpoint(token, &key, &codec::encode_checkpoint(&ckpt))?;
    out.artifacts_rewritten += 1;
    g.ckpt = Some(CkptMeta {
        horizon,
        first_seq,
        lsn_before,
        page_floor,
    });
    g.next_seq = g.next_seq.max(first_seq);

    // ---- 2. the PITR floor -------------------------------------------------
    s.fenced_put(token, &s.retention_key(), &horizon.to_le_bytes())?;
    g.retention_floor = horizon;

    // ---- 3. physical cleanup ----------------------------------------------
    for sl in &slots {
        if sl.seq < first_seq {
            s.fenced_delete(token, &sl.key)?;
            out.artifacts_deleted += 1;
            continue;
        }
        let dirty = sl.items.iter().enumerate().any(|(i, it)| {
            let l = sl.lo + i as u64;
            matches!(it, LogItem::Page { .. }) || (l <= horizon && !matches!(it, LogItem::Skip))
        });
        if dirty {
            let items: Vec<LogItem> = sl
                .items
                .iter()
                .enumerate()
                .map(|(i, it)| {
                    let l = sl.lo + i as u64;
                    if l <= horizon || matches!(it, LogItem::Page { .. }) {
                        LogItem::Skip
                    } else {
                        it.clone()
                    }
                })
                .collect();
            s.fenced_put(token, &sl.key, &codec::encode_segment(&items))?;
            out.artifacts_rewritten += 1;
        }
    }
    for key in stale {
        s.fenced_delete(token, &key)?;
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
    Ok(out)
}
