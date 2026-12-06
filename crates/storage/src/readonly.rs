//! Read-only storage access to a live database (#142).
//!
//! Operators need ad-hoc SQL, exports and backups against a database whose
//! single writer (an embedded app, an `engine-server`) is running — without
//! stopping it or stealing its lease. [`open_storage_read_only`] opens the same
//! durable state a writer would replay, but through a path that performs **no
//! mutating storage call at all**:
//!
//! * `file://` — [`LocalFileStorage::open_read_only`] opens the file with a
//!   read-only OS handle, never creates it, never writes a header, and never
//!   heals (truncates) a torn trailing frame — that tail may be the live
//!   writer's in-flight append, and truncating it would destroy an acked commit.
//! * `s3://` / `r2://` / `gs://` — [`ObjectStorage`]'s recovery is already a pure
//!   read (list + get of the log, layers, lease and branch pointers); the
//!   read-only open simply never calls anything after it.
//!
//! The opened backend is wrapped in [`ReadOnlyStorage`], which forwards the read
//! surface and rejects every mutating method (`append_wal`, `put_page`, `flush`,
//! fence acquire/renew/release, branch create/delete, retention) with
//! [`StorageError::Invalid`] — defense in depth beneath the engine's own
//! statement-level rejection. No fence is ever acquired, so the live writer's
//! epoch, lease and appends are untouched.
//!
//! This is a constructor beside [`crate::open_storage`], not a trait change:
//! [`crate::STORAGE_TRAIT_VERSION`] is unchanged.

use crate::types::*;
use crate::{LocalFileStorage, ObjectStorage, Storage};
use async_trait::async_trait;

/// Open the database named by `url` for **reading only**: no fence acquisition,
/// no lease renewal, no WAL append, no page write, no compaction, no header
/// write or torn-tail heal. The returned backend reflects the durable state at
/// open time (a later [`Storage::scan_wal`] may observe newer durable records;
/// callers that need a fixed snapshot pin it themselves, as the engine does).
///
/// A database that does not exist is `NotFound` (never created): a read-only
/// open of a mistyped path or bucket must not silently show an empty database.
pub fn open_storage_read_only(url: &str) -> Result<Box<dyn Storage>, StorageError> {
    let scheme = url
        .split_once("://")
        .map(|(s, _)| s)
        .ok_or_else(|| StorageError::Invalid(format!("missing scheme in url: {url}")))?;
    let inner: Box<dyn Storage> = match scheme {
        "file" => Box::new(LocalFileStorage::open_read_only(url)?),
        "s3" | "r2" | "gs" => {
            let s = ObjectStorage::open(url)?;
            if s.is_uninitialized() {
                return Err(StorageError::NotFound(format!("no database at {url}")));
            }
            Box::new(s)
        }
        other => return Err(StorageError::Invalid(format!("unknown scheme: {other}"))),
    };
    Ok(Box::new(ReadOnlyStorage::new(inner)))
}

/// A [`Storage`] that forwards the read surface of an inner backend and rejects
/// every mutating call. See the module docs.
pub struct ReadOnlyStorage {
    inner: Box<dyn Storage>,
}

impl ReadOnlyStorage {
    /// Wrap `inner` so that only its read surface is reachable.
    pub fn new(inner: Box<dyn Storage>) -> ReadOnlyStorage {
        ReadOnlyStorage { inner }
    }
}

fn rejected(op: &str) -> StorageError {
    StorageError::Invalid(format!(
        "{op} rejected: storage was opened read-only (no writer fence is held)"
    ))
}

#[async_trait]
impl Storage for ReadOnlyStorage {
    async fn get_page(&self, page_id: PageId, lsn: Lsn) -> Result<Page, StorageError> {
        self.inner.get_page(page_id, lsn).await
    }

    async fn get_pages(
        &self,
        ids: &[PageId],
        lsn: Lsn,
    ) -> Result<Vec<Result<Page, StorageError>>, StorageError> {
        self.inner.get_pages(ids, lsn).await
    }

    async fn append_wal(&self, _: &FenceToken, _: &[WalRecord]) -> Result<Lsn, StorageError> {
        Err(rejected("append_wal"))
    }

    async fn put_page(&self, _: &FenceToken, _: PageId, _: &[u8]) -> Result<Lsn, StorageError> {
        Err(rejected("put_page"))
    }

    async fn scan_wal(&self, after: Lsn) -> Result<Vec<LogEntry>, StorageError> {
        self.inner.scan_wal(after).await
    }

    async fn flush(&self) -> Result<(), StorageError> {
        // `flush` may settle derived state into new objects (an LSM delta
        // layer for `ObjectStorage`): a write, so it is rejected too.
        Err(rejected("flush"))
    }

    async fn durable_lsn(&self) -> Result<Lsn, StorageError> {
        self.inner.durable_lsn().await
    }

    async fn get_commit_lsn(&self) -> Result<Lsn, StorageError> {
        self.inner.get_commit_lsn().await
    }

    async fn acquire_fence(&self, _: WriterId) -> Result<FenceToken, StorageError> {
        Err(rejected("acquire_fence"))
    }

    async fn renew_fence(&self, _: &FenceToken) -> Result<FenceToken, StorageError> {
        Err(rejected("renew_fence"))
    }

    async fn release_fence(&self, _: FenceToken) -> Result<(), StorageError> {
        Err(rejected("release_fence"))
    }

    async fn create_branch(&self, _: &str, _: Lsn) -> Result<BranchId, StorageError> {
        Err(rejected("create_branch"))
    }

    async fn resolve_branch(&self, branch: BranchId) -> Result<BranchRef, StorageError> {
        self.inner.resolve_branch(branch).await
    }

    async fn list_branches(&self) -> Result<Vec<BranchRef>, StorageError> {
        self.inner.list_branches().await
    }

    async fn delete_branch(&self, _: BranchId) -> Result<(), StorageError> {
        Err(rejected("delete_branch"))
    }

    async fn set_retention_floor(&self, _: Lsn) -> Result<(), StorageError> {
        Err(rejected("set_retention_floor"))
    }

    async fn pitr_floor(&self) -> Result<Lsn, StorageError> {
        self.inner.pitr_floor().await
    }

    fn stats(&self) -> StorageStats {
        self.inner.stats()
    }
}
