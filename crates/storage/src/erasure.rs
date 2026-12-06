//! Physical erasure & history retention (#139) — the backend-neutral types the
//! [`Storage`](crate::Storage) erasure surface speaks, plus the byte-scan helper
//! every backend's verify scan shares.
//!
//! ## The model (spec 04 §Erasure)
//!
//! Durable history is immutable and LSN-versioned, so a `DELETE` alone never
//! removes bytes: the row's `Insert` record stays in the commit log, and any
//! page image that captured it stays in the page store. Erasure therefore
//! **rewrites** history at a *horizon* LSN `H`:
//!
//! 1. the engine materializes a **base image** — the catalog facts plus every row
//!    version live at `H`, as ordinary WAL records — from the log prefix `<= H`;
//! 2. [`Storage::purge_history`](crate::Storage::purge_history) durably replaces
//!    every WAL record with LSN `<= H` by that base image (stamped `H-n+1 ..= H`),
//!    erases every page image written so far (pages are derived caches here),
//!    and moves the PITR floor to `H`;
//! 3. [`Storage::scan_for_bytes`](crate::Storage::scan_for_bytes) proves it: a raw
//!    byte scan of every artifact the backend stores (log, checkpoints, layers,
//!    branch overlays, leftover temp files) for a needle such as an e-mail address.
//!
//! A row version deleted or overwritten at LSN `<= H` is therefore no longer
//! stored anywhere once the purge returns; versions superseded after `H` are
//! erased by the first purge whose horizon passes them.

use crate::types::Lsn;

/// A retention-clock mark: `lsn` was the committed head at wall-clock `unix_ms`.
///
/// LSNs carry no time, so time-based retention ("erase history older than 30
/// days") needs a durable LSN↔time mapping. Each purge run records one mark; a
/// later run picks as its horizon the newest mark at least the retention period
/// old. Marks hold no row data (an LSN and a timestamp), and marks older than the
/// purge horizon are pruned with the history they described.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RetentionMark {
    pub lsn: Lsn,
    pub unix_ms: u64,
}

/// What one [`purge_history`](crate::Storage::purge_history) call erased.
/// Backend-neutral counts only (no keys, paths or offsets cross the seam).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct PurgeOutcome {
    /// The horizon the purge applied (the new PITR floor).
    pub horizon: Lsn,
    /// WAL records at-or-below the horizon that were replaced by the base image.
    pub wal_records_erased: u64,
    /// Page images erased (every page version stored when the purge ran).
    pub pages_erased: u64,
    /// Records in the base image that now stand in for the erased prefix.
    pub base_records: u64,
    /// Durable artifacts (files / objects) rewritten in place or replaced.
    pub artifacts_rewritten: u64,
    /// Durable artifacts (files / objects) physically deleted.
    pub artifacts_deleted: u64,
}

/// The result of a raw byte scan over every durable artifact a backend stores.
///
/// `matches` are opaque, human-readable labels naming the artifacts that still
/// contain the needle — diagnostics for an operator, never parsed by the engine.
/// An empty `matches` with a non-zero `artifacts_scanned` is the erasure proof.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct ErasureScan {
    pub artifacts_scanned: u64,
    pub bytes_scanned: u64,
    pub matches: Vec<String>,
}

impl ErasureScan {
    /// Fold one artifact's bytes into the scan.
    pub fn scan_artifact(&mut self, label: &str, bytes: &[u8], needle: &[u8]) {
        self.artifacts_scanned += 1;
        self.bytes_scanned += bytes.len() as u64;
        if contains(bytes, needle) {
            self.matches.push(label.to_string());
        }
    }

    /// Merge another scan (e.g. a branch overlay's) into this one.
    pub fn merge(&mut self, other: ErasureScan) {
        self.artifacts_scanned += other.artifacts_scanned;
        self.bytes_scanned += other.bytes_scanned;
        self.matches.extend(other.matches);
    }
}

/// Whether `needle` occurs anywhere in `hay`. An empty needle never matches (a
/// verify scan for nothing must not "prove" anything either way).
pub fn contains(hay: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() || needle.len() > hay.len() {
        return false;
    }
    let first = needle[0];
    let last_start = hay.len() - needle.len();
    let mut i = 0;
    while i <= last_start {
        match hay[i..=last_start].iter().position(|&b| b == first) {
            None => return false,
            Some(off) => {
                let at = i + off;
                if &hay[at..at + needle.len()] == needle {
                    return true;
                }
                i = at + 1;
            }
        }
    }
    false
}

/// Validate the arguments every backend's `purge_history` shares: a positive
/// horizon at or above the current floor and at or below the commit head, a
/// non-empty base image that fits in the erased LSN range, and no branch whose
/// fork point lies below the horizon (it would read through erased history).
pub(crate) fn validate_purge(
    horizon: u64,
    floor: u64,
    commit_lsn: u64,
    base_len: usize,
    branch_bases: impl Iterator<Item = (u64, u64)>,
) -> Result<(), crate::StorageError> {
    use crate::StorageError::Invalid;
    if horizon == 0 {
        return Err(Invalid("purge horizon must be > 0".into()));
    }
    if horizon < floor {
        return Err(Invalid(format!(
            "purge horizon {horizon} is below the current history floor {floor}"
        )));
    }
    if horizon > commit_lsn {
        return Err(Invalid(format!(
            "purge horizon {horizon} is above the committed head {commit_lsn}"
        )));
    }
    if base_len == 0 {
        return Err(Invalid("purge base image is empty".into()));
    }
    if base_len as u64 > horizon {
        return Err(Invalid(format!(
            "purge base image ({base_len} records) does not fit below horizon {horizon}"
        )));
    }
    let expired: Vec<String> = branch_bases
        .filter(|(_, base)| *base < horizon)
        .map(|(id, base)| format!("{id}@{base}"))
        .collect();
    if !expired.is_empty() {
        return Err(Invalid(format!(
            "branch(es) {} fork below purge horizon {horizon}; delete them first \
             (they would read through erased history)",
            expired.join(", ")
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::contains;

    #[test]
    fn contains_finds_needles() {
        assert!(contains(b"hello alice@example.com!", b"alice@example.com"));
        assert!(contains(b"aaab", b"aab"));
        assert!(contains(b"x", b"x"));
        assert!(!contains(b"alice@example.co", b"alice@example.com"));
        assert!(!contains(b"abc", b""));
        assert!(!contains(b"", b"a"));
    }
}
