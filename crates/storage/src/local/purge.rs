//! `file://` erasure (#139): rewrite the single `.db` file so history at-or-below
//! a horizon is no longer stored, then prove it with a raw byte scan.
//!
//! The local backend is one append-only file, so erasure is a whole-file rewrite
//! made crash-atomic by the classic temp + `rename` protocol:
//!
//! 1. build the new image in memory: a format-2 header, the current fence epoch
//!    (it must never regress — it is the split-brain guard), the checkpoint frame
//!    (the engine's base image, LSNs `H-n+1 ..= H`), the retention floor `H`,
//!    surviving branch pointers and retention marks, then every LSN-consuming
//!    frame above `H` verbatim — except page images, which become a skip frame
//!    so later LSNs are unchanged (pages are derived caches; see below);
//! 2. write it to `<db>.purge-tmp`, `fsync`, and re-recover it from disk as a
//!    self-check: its head LSN, commit LSN and epoch must equal the live file's;
//! 3. `rename` it over `<db>` and `fsync` the directory — the atomic commit point.
//!    A crash before the rename leaves the original untouched (the stray temp
//!    file holds only a subset of the original's bytes and is scrubbed by the
//!    next purge); a crash after it leaves the purged file;
//! 4. adopt the new file and scrub the old inode in place (overwrite with zeros +
//!    `fsync` through the still-open handle) — best effort against block-level
//!    remanence on overwrite-in-place filesystems.
//!
//! Every page image is erased, not only those at-or-below `H`: the engine's only
//! pages are vector-index checkpoints, which can embed vectors of rows deleted
//! long before the page was written. They are a cache the engine rebuilds from
//! rows, so dropping them never loses data.

use super::*;
use crate::erasure::validate_purge;
use std::path::Path;

/// `<db>.purge-tmp` — the rewrite staging file.
fn tmp_path(path: &Path) -> PathBuf {
    let mut p = path.as_os_str().to_owned();
    p.push(".purge-tmp");
    PathBuf::from(p)
}

/// Overwrite an open file's contents with zeros and `fsync` (best effort).
fn scrub(file: &mut File) {
    let Ok(len) = file.metadata().map(|m| m.len()) else {
        return;
    };
    if file.seek(SeekFrom::Start(0)).is_err() {
        return;
    }
    let zeros = vec![0u8; 64 * 1024];
    let mut left = len;
    while left > 0 {
        let n = left.min(zeros.len() as u64) as usize;
        if file.write_all(&zeros[..n]).is_err() {
            return;
        }
        left -= n as u64;
    }
    let _ = file.sync_all();
}

/// Scrub then unlink a stray file (a temp file a crashed purge left behind).
fn scrub_and_remove(path: &Path) -> bool {
    if let Ok(mut f) = OpenOptions::new().read(true).write(true).open(path) {
        scrub(&mut f);
    }
    std::fs::remove_file(path).is_ok()
}

fn sync_dir(path: &Path) {
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
}

/// Accumulates a run of erased LSNs above the horizon into one skip frame.
struct SkipRun(u64);

impl SkipRun {
    fn flush(&mut self, out: &mut Vec<u8>) {
        if self.0 > 0 {
            encode_frame(out, T_SKIP, &self.0.to_le_bytes());
            self.0 = 0;
        }
    }
}

pub(super) fn purge(
    path: &Path,
    g: &mut Inner,
    token: &FenceToken,
    horizon: u64,
    base: &[WalRecord],
) -> Result<PurgeOutcome, StorageError> {
    check_fence(g, token)?;
    validate_purge(
        horizon,
        g.retention_floor,
        g.commit_lsn,
        base.len(),
        g.branches.values().map(|b| (b.id.0, b.base_lsn.0)),
    )?;
    let mut outcome = PurgeOutcome {
        horizon: Lsn(horizon),
        base_records: base.len() as u64,
        ..PurgeOutcome::default()
    };

    // Bytes a previously crashed purge stranded are erased first.
    let tmp = tmp_path(path);
    if tmp.exists() && scrub_and_remove(&tmp) {
        outcome.artifacts_deleted += 1;
    }

    let (frames, _end, _next, _fmt) = read_log(&mut g.file)?;

    // ---- 1. the new image ------------------------------------------------
    let mut out = encode_prelude(g, horizon, base);
    encode_retained(frames, horizon, &mut out, &mut outcome);

    // ---- 2. stage + self-check ------------------------------------------
    let mut fresh = match stage(&tmp, &out, g, horizon) {
        Ok(f) => f,
        Err(e) => {
            scrub_and_remove(&tmp);
            return Err(e);
        }
    };

    // ---- 3. the atomic commit point -------------------------------------
    if let Err(e) = std::fs::rename(&tmp, path) {
        scrub_and_remove(&tmp);
        return Err(StorageError::Transient(format!("rename purge image: {e}")));
    }
    sync_dir(path);

    // ---- 4. adopt + scrub the old inode ---------------------------------
    fresh.stats = g.stats;
    fresh.stats.fsyncs += 2;
    let mut old = std::mem::replace(g, fresh);
    scrub(&mut old.file);
    outcome.artifacts_rewritten += 1;
    Ok(outcome)
}

/// The rewritten file up to the retained frames: a format-2 header, the current
/// fence epoch (it must never regress), the checkpoint frame (the base image),
/// the new floor, surviving branch pointers and retention marks.
fn encode_prelude(g: &Inner, horizon: u64, base: &[WalRecord]) -> Vec<u8> {
    let mut out = header_bytes(FORMAT_ERASURE).to_vec();
    encode_frame(&mut out, T_FENCE, &g.epoch.to_le_bytes());

    let mut ckpt = Vec::new();
    ckpt.extend_from_slice(&horizon.to_le_bytes());
    ckpt.extend_from_slice(&g.next_branch_id.to_le_bytes());
    ckpt.extend_from_slice(&(base.len() as u32).to_le_bytes());
    for r in base {
        ckpt.extend_from_slice(&(r.bytes.len() as u32).to_le_bytes());
        ckpt.extend_from_slice(&r.bytes);
    }
    encode_frame(&mut out, T_CHECKPOINT, &ckpt);
    encode_frame(&mut out, T_RETENTION, &horizon.to_le_bytes());

    let mut branches: Vec<&BranchRef> = g.branches.values().collect();
    branches.sort_by_key(|b| b.id.0);
    for b in branches {
        let mut p = Vec::with_capacity(24);
        p.extend_from_slice(&b.id.0.to_le_bytes());
        p.extend_from_slice(&b.base_lsn.0.to_le_bytes());
        p.extend_from_slice(&b.parent.0.to_le_bytes());
        encode_frame(&mut out, T_BRANCH, &p);
    }
    for m in g.marks.iter().filter(|m| m.lsn.0 >= horizon) {
        let mut p = Vec::with_capacity(16);
        p.extend_from_slice(&m.lsn.0.to_le_bytes());
        p.extend_from_slice(&m.unix_ms.to_le_bytes());
        encode_frame(&mut out, T_MARK, &p);
    }
    out
}

/// Append everything that consumes an LSN above the horizon, in order: WAL
/// records verbatim, page images (and earlier skips) as skip frames. Counts
/// what is erased into `outcome`.
fn encode_retained(
    frames: Vec<Frame>,
    horizon: u64,
    out: &mut Vec<u8>,
    outcome: &mut PurgeOutcome,
) {
    let mut skip = SkipRun(0);
    for f in frames {
        match f {
            Frame::Wal { records, .. } => {
                let (erased, kept): (Vec<_>, Vec<_>) =
                    records.into_iter().partition(|(l, _)| l.0 <= horizon);
                outcome.wal_records_erased += erased.len() as u64;
                if !kept.is_empty() {
                    skip.flush(out);
                    encode_wal_frame(out, &kept);
                }
            }
            // A previous checkpoint lies wholly below the (non-decreasing) floor.
            Frame::Checkpoint { records, .. } => {
                outcome.wal_records_erased += records.len() as u64;
            }
            Frame::Page { lsn, .. } => {
                outcome.pages_erased += 1;
                skip.0 += u64::from(lsn.0 > horizon);
            }
            Frame::Skip { first, last } => {
                let lo = first.max(horizon + 1);
                skip.0 += (last + 1).saturating_sub(lo);
            }
            // Metadata is already folded into the prelude.
            Frame::Fence { .. }
            | Frame::Retention { .. }
            | Frame::Branch { .. }
            | Frame::BranchDel { .. }
            | Frame::Mark(_) => {}
        }
    }
    skip.flush(out);
}

/// One `T_WAL` frame holding `records`.
fn encode_wal_frame(out: &mut Vec<u8>, records: &[(Lsn, WalRecord)]) {
    let mut p = Vec::new();
    p.extend_from_slice(&(records.len() as u32).to_le_bytes());
    for (_, r) in records {
        p.extend_from_slice(&(r.bytes.len() as u32).to_le_bytes());
        p.extend_from_slice(&r.bytes);
    }
    encode_frame(out, T_WAL, &p);
}

/// Write the new image to `tmp`, fsync it, and re-recover it from disk as a
/// self-check: its head, commit LSN and epoch must equal the live file's and
/// its floor must be the horizon. Returns the recovered state to adopt.
fn stage(tmp: &Path, out: &[u8], g: &Inner, horizon: u64) -> Result<Inner, StorageError> {
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(tmp)
        .map_err(|e| StorageError::Transient(format!("create {tmp:?}: {e}")))?;
    f.write_all(out)
        .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;
    f.sync_all()
        .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;
    let fresh = recover(f)?;
    let same = fresh.next_lsn == g.next_lsn
        && fresh.commit_lsn == g.commit_lsn
        && fresh.durable_lsn == g.durable_lsn
        && fresh.epoch == g.epoch
        && fresh.retention_floor == horizon;
    if !same {
        return Err(StorageError::Corruption(format!(
            "purge self-check failed: rewritten log head {}/{} (commit {}) != live {}/{} (commit {})",
            fresh.durable_lsn, fresh.next_lsn, fresh.commit_lsn, g.durable_lsn, g.next_lsn,
            g.commit_lsn
        )));
    }
    Ok(fresh)
}

/// Raw byte scan of the database file and every sibling it owns: branch overlay
/// files (`<db>.branch-N`) and stray purge temp files (`<db>.purge-tmp`).
pub(super) fn scan_files(path: &Path, needle: &[u8]) -> Result<ErasureScan, StorageError> {
    let mut scan = ErasureScan::default();
    let bytes = std::fs::read(path).map_err(|e| StorageError::Transient(e.to_string()))?;
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    scan.scan_artifact(&name, &bytes, needle);

    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    let sibling_prefix = format!("{name}.");
    let mut siblings: Vec<(String, PathBuf)> = std::fs::read_dir(dir)
        .map_err(|e| StorageError::Transient(e.to_string()))?
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n.starts_with(&sibling_prefix).then(|| (n, e.path()))
        })
        .collect();
    siblings.sort();
    for (n, p) in siblings {
        if let Ok(b) = std::fs::read(&p) {
            scan.scan_artifact(&n, &b, needle);
        }
    }
    Ok(scan)
}
