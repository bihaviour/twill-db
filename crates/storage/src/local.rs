//! `LocalFileStorage` — the pure-embedded backend: a single `.db` file, zero
//! network (spec 03). Durability bottoms out on `fsync`; there is no S3/CAS
//! round-trip, so commits are microseconds, not network latency.
//!
//! ## On-disk format
//!
//! A fixed 64-byte header followed by an append-only sequence of CRC-checked
//! frames:
//!
//! ```text
//! header: "BYDESIGN" | format:u32 | page_size:u32 | reserved...
//! frame:  len:u32 | type:u8 | payload[len-1] | crc32:u32   (crc over type+payload)
//! ```
//!
//! Each frame is written then `fsync`'d before the call returns, so an acked
//! mutation always survives a crash. A crash mid-write leaves a torn trailing
//! frame (short read or CRC mismatch); recovery stops at the last good frame and
//! truncates the tail — never replaying a half-written batch (the C1 guarantee).
//!
//! LSNs are assigned deterministically by replaying frames in order: a WAL batch
//! of N records consumes N consecutive LSNs (the last is the commit boundary); a
//! page image consumes one. Metadata frames (fence/retention/branch) consume
//! none, keeping the data LSN sequence gap-free.
//!
//! ## Several handles on one file (#141)
//!
//! Two processes (or two isolated handles in one process — an old and a new
//! instance overlapping during a rollout) may open the same `.db` file. Each
//! keeps a private append offset, so every mutating call runs under an OS-level
//! exclusive lock on the sidecar `<db>.lease` file and first *catches up* on any
//! frames another handle appended (re-reading the durable log, healing a torn
//! foreign tail). That makes the fence real across handles: a stale writer sees
//! the newer `Fence` frame and fails `Fenced` before writing a byte, and no two
//! handles ever write at the same offset. The same sidecar carries the advisory
//! lease liveness record (`epoch | owner | expires_at_ms`, see
//! [`crate::lease`]) that [`Storage::fence_status`] reports.
//!
//! ## Erasure (#139, format 2)
//!
//! [`Storage::purge_history`] rewrites the whole file (see [`purge`]): a
//! *checkpoint* frame carries the engine's base image with explicit LSNs
//! (`H-n+1 ..= H`), a *skip* frame stands in for erased page images above the
//! horizon so later LSNs are unchanged, and *mark* frames hold the retention
//! clock. A file containing any of them is stamped format 2 so an older build
//! refuses it loudly instead of truncating at the "unknown" frame.

use crate::erasure::{ErasureScan, PurgeOutcome, RetentionMark};
use crate::lease::now_ms;
use crate::types::*;
use crate::Storage;
use async_trait::async_trait;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

mod purge;

const MAGIC: &[u8; 8] = b"BYDESIGN";
const FORMAT_VERSION: u32 = 1;
/// Format stamped once a file holds an erasure frame (checkpoint/skip/mark).
const FORMAT_ERASURE: u32 = 2;
const HEADER_SIZE: u64 = 64;
const FENCE_LEASE: Duration = crate::lease::DEFAULT_LEASE_TTL;

/// A page's version chain: `(version_lsn, image)` entries in ascending LSN.
type PageChain = Vec<(u64, Box<[u8; PAGE_SIZE]>)>;

// Frame type tags.
const T_WAL: u8 = 1;
const T_PAGE: u8 = 2;
const T_FENCE: u8 = 3;
const T_RETENTION: u8 = 4;
const T_BRANCH: u8 = 5;
const T_BRANCH_DEL: u8 = 6;
/// Erasure checkpoint: the base image standing in for the purged prefix (#139).
const T_CHECKPOINT: u8 = 7;
/// Erased LSNs (page images dropped by a purge): consumes `count` LSNs.
const T_SKIP: u8 = 8;
/// Retention-clock mark `lsn | unix_ms` (#139); consumes no LSN.
const T_MARK: u8 = 9;

/// A parsed frame with its replay-assigned LSN(s).
enum Frame {
    Wal {
        records: Vec<(Lsn, WalRecord)>,
        commit_lsn: Lsn,
    },
    Page {
        lsn: Lsn,
        page_id: u64,
        image: Vec<u8>,
    },
    Fence {
        epoch: u64,
    },
    Retention {
        floor: u64,
    },
    Branch {
        id: u64,
        base_lsn: u64,
        parent: u64,
    },
    BranchDel {
        id: u64,
    },
    /// The base image of an erased prefix: `records` carry explicit LSNs ending
    /// at `horizon`; the next LSN after this frame is `horizon + 1`.
    Checkpoint {
        horizon: u64,
        next_branch_id: u64,
        records: Vec<(Lsn, WalRecord)>,
    },
    /// `first..=last` erased LSNs (page images dropped by a purge).
    Skip {
        first: u64,
        last: u64,
    },
    Mark(RetentionMark),
}

struct Inner {
    file: File,
    /// Append offset (end of the last good frame).
    end: u64,
    next_lsn: u64,
    durable_lsn: u64,
    commit_lsn: u64,
    epoch: u64,
    retention_floor: u64,
    /// page_id -> version chain ordered by LSN (ascending).
    pages: HashMap<u64, PageChain>,
    branches: HashMap<u64, BranchRef>,
    next_branch_id: u64,
    /// Read-only observability counters (#53). Backend-neutral cumulative
    /// totals; snapshotted by [`Storage::stats`]. Held under the same lock as
    /// the rest of `Inner` — `stats()` is sampled at scenario boundaries, never
    /// on a hot inner loop, so the brief lock is fine.
    stats: StorageStats,
    /// Retention-clock marks (#139), ascending by LSN.
    marks: Vec<RetentionMark>,
    /// The header's format version (1, or 2 once an erasure frame exists).
    format: u32,
}

/// Pure-embedded backend persisting all state in one `.db` file.
pub struct LocalFileStorage {
    path: PathBuf,
    inner: Mutex<Inner>,
    /// The `<db>.lease` sidecar (#141): the cross-handle append lock and the
    /// lease liveness record. `None` for a read-only open (which never writes).
    lease_file: Option<File>,
    /// Lease liveness TTL stamped by acquire/renew (URL `lease_ttl_ms`).
    lease_ttl: Duration,
}

impl LocalFileStorage {
    /// Open (creating if absent) the `.db` file named by a `file://` URL.
    pub fn open(url: &str) -> Result<LocalFileStorage, StorageError> {
        let path = parse_file_url(url)?;
        let lease_ttl = crate::lease::lease_ttl_from_url(url)?;
        let lease_path = lease_sidecar(&path);
        let lease_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lease_path)
            .map_err(|e| StorageError::Invalid(format!("cannot open {lease_path:?}: {e}")))?;
        // Header creation, recovery and torn-tail healing all run under the
        // cross-handle lock: healing must never truncate another live handle's
        // in-flight frame.
        lease_file
            .lock()
            .map_err(|e| StorageError::Transient(format!("lock {lease_path:?}: {e}")))?;
        let opened = Self::open_locked(&path);
        let _ = lease_file.unlock();
        let inner = opened?;
        Ok(LocalFileStorage {
            path,
            inner: Mutex::new(inner),
            lease_file: Some(lease_file),
            lease_ttl,
        })
    }

    /// Override the lease liveness TTL (#141; default
    /// [`crate::DEFAULT_LEASE_TTL`], or the URL's `lease_ttl_ms`).
    pub fn with_lease_ttl(mut self, ttl: Duration) -> LocalFileStorage {
        self.lease_ttl = ttl;
        self
    }

    /// The body of [`LocalFileStorage::open`], run under the sidecar lock.
    fn open_locked(path: &std::path::Path) -> Result<Inner, StorageError> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false) // never truncate: the file is our durable log
            .open(path)
            .map_err(|e| StorageError::Invalid(format!("cannot open {path:?}: {e}")))?;

        let file_len = file
            .metadata()
            .map_err(|e| StorageError::Transient(e.to_string()))?
            .len();

        let inner = if file_len == 0 {
            write_header(&mut file)?;
            Inner {
                file,
                end: HEADER_SIZE,
                next_lsn: 1,
                durable_lsn: 0,
                commit_lsn: 0,
                epoch: 0,
                retention_floor: 0,
                pages: HashMap::new(),
                branches: HashMap::new(),
                next_branch_id: 1,
                stats: StorageStats::default(),
                marks: Vec::new(),
                format: FORMAT_VERSION,
            }
        } else {
            recover(file)?
        };

        // Heal a torn trailing frame discovered during recovery.
        let actual_len = inner
            .file
            .metadata()
            .map_err(|e| StorageError::Transient(e.to_string()))?
            .len();
        if actual_len > inner.end {
            inner
                .file
                .set_len(inner.end)
                .map_err(|e| StorageError::Transient(e.to_string()))?;
            inner
                .file
                .sync_all()
                .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;
        }
        Ok(inner)
    }

    /// Open an **existing** `.db` file for reading only (#142). Unlike
    /// [`LocalFileStorage::open`] this never creates the file, never writes a
    /// header, and never heals (truncates) a torn trailing frame — the torn tail
    /// may be a live writer's in-flight append. The OS handle is read-only, so
    /// any write attempted through it would fail at the OS as well. Recovery
    /// stops at the last good frame exactly as a writer's would, so the view is
    /// the durable prefix at open time.
    pub fn open_read_only(url: &str) -> Result<LocalFileStorage, StorageError> {
        let path = parse_file_url(url)?;
        // #141 × #139: a purge by the live writer may rename a rewritten file
        // over the path and zero-fill the inode we opened while we read it.
        // Retry until the snapshot we recovered is the file the path names.
        let mut attempt = 0;
        let inner = loop {
            attempt += 1;
            match Self::read_only_inner(&path) {
                Ok(inner) if !replaced(&inner.file, &path) => break inner,
                Err(e) if attempt >= 3 => return Err(e),
                Ok(inner) if attempt >= 3 => break inner,
                _ => continue,
            }
        };
        Ok(LocalFileStorage {
            path,
            inner: Mutex::new(inner),
            lease_file: None,
            lease_ttl: FENCE_LEASE,
        })
    }

    /// One attempt of [`LocalFileStorage::open_read_only`]'s recovery.
    fn read_only_inner(path: &std::path::Path) -> Result<Inner, StorageError> {
        let file = OpenOptions::new().read(true).open(path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                StorageError::NotFound(format!("no database at {path:?}"))
            } else {
                StorageError::Invalid(format!("cannot open {path:?} read-only: {e}"))
            }
        })?;
        let file_len = file
            .metadata()
            .map_err(|e| StorageError::Transient(e.to_string()))?
            .len();
        let inner = if file_len < HEADER_SIZE {
            // A writer created the file but has not yet made its header durable:
            // an empty database (nothing is committed yet).
            Inner {
                file,
                end: HEADER_SIZE,
                next_lsn: 1,
                durable_lsn: 0,
                commit_lsn: 0,
                epoch: 0,
                retention_floor: 0,
                pages: HashMap::new(),
                branches: HashMap::new(),
                next_branch_id: 1,
                stats: StorageStats::default(),
                marks: Vec::new(),
                format: FORMAT_VERSION,
            }
        } else {
            recover(file)?
        };
        Ok(inner)
    }

    /// The backing file path (for diagnostics / branch sibling files).
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// Run a mutation under the cross-handle lock (#141), after catching up on
    /// any frames another handle appended. See the module docs.
    fn locked<T>(
        &self,
        f: impl FnOnce(&mut Inner) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let mut g = self.inner.lock().unwrap();
        let Some(lf) = &self.lease_file else {
            return Err(StorageError::Invalid(
                "storage was opened read-only (no writer fence is held)".into(),
            ));
        };
        lf.lock()
            .map_err(|e| StorageError::Transient(format!("lease lock: {e}")))?;
        let r = catch_up(&mut g, &self.path).and_then(|()| f(&mut g));
        let _ = lf.unlock();
        r
    }

    /// Overwrite the lease liveness record (caller holds the sidecar lock).
    /// Advisory, so it is not fsync'd: a lost stamp only shortens a wait.
    fn write_lease(&self, epoch: u64, owner: u128, expires_ms: u64) -> Result<(), StorageError> {
        let Some(mut lf) = self.lease_file.as_ref() else {
            return Ok(());
        };
        let bytes = crate::lease::encode_lease(epoch, owner, expires_ms);
        lf.seek(SeekFrom::Start(0))
            .and_then(|_| lf.write_all(&bytes))
            .map_err(|e| StorageError::Transient(format!("lease write: {e}")))
    }

    /// Read the lease liveness record (caller holds the sidecar lock).
    fn read_lease(&self) -> Option<crate::LeaseInfo> {
        let mut lf = self.lease_file.as_ref()?;
        let mut buf = [0u8; 32];
        lf.seek(SeekFrom::Start(0)).ok()?;
        let n = lf.read(&mut buf).ok()?;
        crate::lease::decode_lease(&buf[..n])
    }
}

/// The `<db>.lease` sidecar path for a database file.
fn lease_sidecar(path: &std::path::Path) -> PathBuf {
    let mut p = path.as_os_str().to_owned();
    p.push(".lease");
    PathBuf::from(p)
}

/// Bring `g` up to date with frames another handle appended to the shared
/// file since `g` last looked (#141). Cheap when nothing changed (one `fstat`);
/// otherwise re-reads the durable log and heals a torn foreign tail. Caller
/// holds the sidecar lock, so no other handle is mid-append.
fn catch_up(g: &mut Inner, path: &std::path::Path) -> Result<(), StorageError> {
    if replaced(&g.file, path) {
        // A purge (#139) by the lease holder renamed a rewritten file over the
        // path and zero-filled the inode we hold: never read or append to it —
        // reopen the path and rebuild from the new file.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|e| StorageError::Transient(format!("reopen {path:?}: {e}")))?;
        let stats = g.stats;
        *g = recover(file)?;
        g.stats = stats;
        return Ok(());
    }
    let len = g
        .file
        .metadata()
        .map_err(|e| StorageError::Transient(e.to_string()))?
        .len();
    if len == g.end {
        return Ok(());
    }
    let file = g
        .file
        .try_clone()
        .map_err(|e| StorageError::Transient(e.to_string()))?;
    let stats = g.stats;
    let mut fresh = recover(file)?;
    fresh.stats = stats;
    if len > fresh.end {
        // A torn trailing frame left by a crashed handle: heal it so the next
        // catch-up is a no-op and our next frame lands on a clean boundary.
        fresh
            .file
            .set_len(fresh.end)
            .map_err(|e| StorageError::Transient(e.to_string()))?;
        fresh
            .file
            .sync_all()
            .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;
    }
    *g = fresh;
    Ok(())
}

/// Whether `path` no longer names the file `file` has open (its inode was
/// replaced by a rename, e.g. a #139 purge). Unix compares `(dev, ino)`;
/// elsewhere a rename over an open file is refused by the OS, so `false`.
fn replaced(file: &File, path: &std::path::Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        match (file.metadata(), std::fs::metadata(path)) {
            (Ok(a), Ok(b)) => (a.dev(), a.ino()) != (b.dev(), b.ino()),
            _ => false,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (file, path);
        false
    }
}

impl Inner {
    /// Append one frame (type + payload), fsync, advance counters. Durable on Ok.
    fn append_frame(&mut self, tag: u8, payload: &[u8]) -> Result<(), StorageError> {
        let len = (payload.len() + 1) as u32; // type byte + payload
        let crc = crc32_pair(tag, payload);

        self.file
            .seek(SeekFrom::Start(self.end))
            .map_err(|e| StorageError::Transient(e.to_string()))?;
        let mut buf = Vec::with_capacity(4 + len as usize + 4);
        buf.extend_from_slice(&len.to_le_bytes());
        buf.push(tag);
        buf.extend_from_slice(payload);
        buf.extend_from_slice(&crc.to_le_bytes());
        self.file
            .write_all(&buf)
            .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;
        self.file
            .sync_all()
            .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;

        self.end += buf.len() as u64;
        self.stats.fsyncs += 1;
        Ok(())
    }

    /// Stamp the header format 2 before the first erasure frame is appended, so
    /// an older build refuses the file instead of truncating at the new frame.
    /// A single in-place 4-byte write + fsync of the header.
    fn ensure_erasure_format(&mut self) -> Result<(), StorageError> {
        if self.format >= FORMAT_ERASURE {
            return Ok(());
        }
        self.file
            .seek(SeekFrom::Start(8))
            .map_err(|e| StorageError::Transient(e.to_string()))?;
        self.file
            .write_all(&FORMAT_ERASURE.to_le_bytes())
            .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;
        self.file
            .sync_all()
            .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;
        self.format = FORMAT_ERASURE;
        Ok(())
    }
}

#[async_trait]
impl Storage for LocalFileStorage {
    async fn get_page(&self, page_id: PageId, lsn: Lsn) -> Result<Page, StorageError> {
        let mut g = self.inner.lock().unwrap();
        if lsn.0 < g.retention_floor {
            return Err(StorageError::NotFound(format!(
                "lsn {} below PITR floor {}",
                lsn.0, g.retention_floor
            )));
        }
        let chain = g
            .pages
            .get(&page_id.0)
            .ok_or_else(|| StorageError::NotFound(format!("page {}", page_id.0)))?;
        // Greatest version with version-LSN <= requested lsn.
        let best = chain.iter().rev().find(|(vlsn, _)| *vlsn <= lsn.0);
        match best {
            Some((vlsn, image)) => {
                let page = Page {
                    id: page_id,
                    lsn: Lsn(*vlsn),
                    bytes: image.clone(),
                };
                g.stats.page_reads += 1;
                g.stats.page_read_bytes += PAGE_SIZE as u64;
                Ok(page)
            }
            None => Err(StorageError::NotFound(format!(
                "page {} has no version at-or-before lsn {}",
                page_id.0, lsn.0
            ))),
        }
    }

    async fn append_wal(
        &self,
        token: &FenceToken,
        records: &[WalRecord],
    ) -> Result<Lsn, StorageError> {
        if records.is_empty() {
            return Err(StorageError::Invalid("append_wal: empty batch".into()));
        }
        // payload: count:u32 | (len:u32 | bytes)*
        let mut payload = Vec::new();
        payload.extend_from_slice(&(records.len() as u32).to_le_bytes());
        for r in records {
            payload.extend_from_slice(&(r.bytes.len() as u32).to_le_bytes());
            payload.extend_from_slice(&r.bytes);
        }
        let wal_bytes = payload.len() as u64;
        self.locked(|g| {
            check_fence(g, token)?;
            g.append_frame(T_WAL, &payload)?;

            let first = g.next_lsn;
            let last = first + records.len() as u64 - 1;
            g.next_lsn = last + 1;
            g.durable_lsn = last;
            g.commit_lsn = last;
            g.stats.wal_appends += 1;
            g.stats.wal_bytes += wal_bytes;
            Ok(Lsn(last))
        })
    }

    async fn put_page(
        &self,
        token: &FenceToken,
        page_id: PageId,
        image: &[u8],
    ) -> Result<Lsn, StorageError> {
        if image.len() > PAGE_SIZE {
            return Err(StorageError::Invalid(format!(
                "page image {} exceeds PAGE_SIZE {}",
                image.len(),
                PAGE_SIZE
            )));
        }
        let mut payload = Vec::with_capacity(8 + PAGE_SIZE);
        payload.extend_from_slice(&page_id.0.to_le_bytes());
        payload.extend_from_slice(image);
        self.locked(|g| {
            check_fence(g, token)?;
            g.append_frame(T_PAGE, &payload)?;

            let lsn = g.next_lsn;
            g.next_lsn = lsn + 1;
            g.durable_lsn = lsn;
            let mut boxed = Box::new([0u8; PAGE_SIZE]);
            boxed[..image.len()].copy_from_slice(image);
            g.pages.entry(page_id.0).or_default().push((lsn, boxed));
            Ok(Lsn(lsn))
        })
    }

    async fn scan_wal(&self, after: Lsn) -> Result<Vec<LogEntry>, StorageError> {
        // Recovery read: re-parse the durable log and return WAL records past
        // `after`. Called once at engine open; not on the hot path.
        let path = self.path.clone();
        let read = || -> Result<ParsedLog, StorageError> {
            let mut file = OpenOptions::new()
                .read(true)
                .open(&path)
                .map_err(|e| StorageError::Transient(e.to_string()))?;
            // A file whose header is not yet durable holds no records (only reachable
            // through a read-only open racing a brand-new writer; see `open_read_only`).
            if file.metadata().map(|m| m.len()).unwrap_or(0) < HEADER_SIZE {
                return Ok((Vec::new(), HEADER_SIZE, 1, 0));
            }
            read_log(&mut file)
        };
        // A purge (#139) by another handle can replace the file between our open
        // and read, zero-filling the inode we opened; the path then names the new
        // file, so one re-open settles it.
        let (frames, _end, _next, _fmt) = match read() {
            Err(StorageError::Corruption(_)) => read()?,
            other => other?,
        };
        let mut out = Vec::new();
        for f in frames {
            // A checkpoint's base image (#139) replays exactly like WAL records.
            let records = match f {
                Frame::Wal { records, .. } | Frame::Checkpoint { records, .. } => records,
                _ => continue,
            };
            for (lsn, rec) in records {
                if lsn.0 > after.0 {
                    out.push(LogEntry { lsn, record: rec });
                }
            }
        }
        Ok(out)
    }

    async fn flush(&self) -> Result<(), StorageError> {
        let mut g = self.inner.lock().unwrap();
        g.file
            .sync_all()
            .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;
        g.stats.fsyncs += 1;
        Ok(())
    }

    async fn durable_lsn(&self) -> Result<Lsn, StorageError> {
        Ok(Lsn(self.inner.lock().unwrap().durable_lsn))
    }

    async fn get_commit_lsn(&self) -> Result<Lsn, StorageError> {
        Ok(Lsn(self.inner.lock().unwrap().commit_lsn))
    }

    async fn acquire_fence(&self, owner: WriterId) -> Result<FenceToken, StorageError> {
        let ttl = self.lease_ttl;
        self.locked(|g| {
            // Caught up under the lock, so `g.epoch` is the durable epoch: the
            // bump fences every prior holder, in this process or another.
            let new_epoch = g.epoch + 1;
            g.append_frame(T_FENCE, &new_epoch.to_le_bytes())?;
            g.epoch = new_epoch;
            let _ = self.write_lease(new_epoch, owner.0, now_ms() + ttl.as_millis() as u64);
            Ok(FenceToken {
                epoch: new_epoch,
                owner,
                lease_until: Instant::now() + ttl,
            })
        })
    }

    async fn renew_fence(&self, token: &FenceToken) -> Result<FenceToken, StorageError> {
        let ttl = self.lease_ttl;
        self.locked(|g| {
            check_fence(g, token)?;
            self.write_lease(
                token.epoch,
                token.owner.0,
                now_ms() + ttl.as_millis() as u64,
            )?;
            Ok(FenceToken {
                epoch: token.epoch,
                owner: token.owner,
                lease_until: Instant::now() + ttl,
            })
        })
    }

    async fn release_fence(&self, token: FenceToken) -> Result<(), StorageError> {
        // Clean handoff: stamp the lease expired while KEEPING the epoch, so a
        // waiting peer sees the slot free immediately; the released token can
        // never re-pass the fence (a fresh acquire still bumps the epoch).
        // Best-effort and idempotent: if we've been fenced, nothing to do.
        if self.lease_file.is_none() {
            return Ok(());
        }
        self.locked(|g| {
            if token.epoch == g.epoch {
                let _ = self.write_lease(token.epoch, token.owner.0, 0);
            }
            Ok(())
        })
    }

    async fn fence_status(&self) -> Result<Option<crate::LeaseInfo>, StorageError> {
        if self.lease_file.is_none() {
            return Ok(None);
        }
        self.locked(|g| {
            if g.epoch == 0 {
                return Ok(None);
            }
            Ok(Some(match self.read_lease() {
                Some(l) if l.epoch == g.epoch => l,
                // No (or a stale) liveness stamp for the current epoch — e.g. a
                // file written before #141: liveness unknown, so not live.
                _ => crate::LeaseInfo {
                    epoch: g.epoch,
                    owner: WriterId(0),
                    expires_at_ms: 0,
                },
            }))
        })
    }

    async fn create_branch(&self, _name: &str, base_lsn: Lsn) -> Result<BranchId, StorageError> {
        self.locked(|g| {
            if base_lsn.0 < g.retention_floor {
                return Err(StorageError::NotFound(format!(
                    "base lsn {} below PITR floor {}",
                    base_lsn.0, g.retention_floor
                )));
            }
            let id = g.next_branch_id;
            // Pointer frame: id | base_lsn | parent (ROOT for branches off this line).
            let mut payload = Vec::with_capacity(24);
            payload.extend_from_slice(&id.to_le_bytes());
            payload.extend_from_slice(&base_lsn.0.to_le_bytes());
            payload.extend_from_slice(&BranchId::ROOT.0.to_le_bytes());
            g.append_frame(T_BRANCH, &payload)?;
            g.next_branch_id += 1;
            let bref = BranchRef {
                id: BranchId(id),
                parent: BranchId::ROOT,
                base_lsn,
                head_lsn: base_lsn,
            };
            g.branches.insert(id, bref);
            Ok(BranchId(id))
        })
    }

    async fn resolve_branch(&self, branch: BranchId) -> Result<BranchRef, StorageError> {
        self.inner
            .lock()
            .unwrap()
            .branches
            .get(&branch.0)
            .copied()
            .ok_or_else(|| StorageError::NotFound(format!("branch {}", branch.0)))
    }

    async fn list_branches(&self) -> Result<Vec<BranchRef>, StorageError> {
        let mut v: Vec<BranchRef> = self
            .inner
            .lock()
            .unwrap()
            .branches
            .values()
            .copied()
            .collect();
        v.sort_by_key(|b| b.id.0);
        Ok(v)
    }

    async fn delete_branch(&self, branch: BranchId) -> Result<(), StorageError> {
        self.locked(|g| {
            if !g.branches.contains_key(&branch.0) {
                return Err(StorageError::NotFound(format!("branch {}", branch.0)));
            }
            if g.branches.values().any(|b| b.parent == branch) {
                return Err(StorageError::Invalid(format!(
                    "branch {} has live children; delete them first",
                    branch.0
                )));
            }
            // Append a tombstone (the log is append-only) and drop from the map.
            g.append_frame(T_BRANCH_DEL, &branch.0.to_le_bytes())?;
            g.branches.remove(&branch.0);
            Ok(())
        })?;
        // Reclaim the branch's diverged data: its sibling overlay file (and the
        // overlay's lease sidecar, #141).
        let mut p = self.path.clone().into_os_string();
        p.push(format!(".branch-{}", branch.0));
        let overlay = std::path::PathBuf::from(p);
        let _ = std::fs::remove_file(lease_sidecar(&overlay));
        let _ = std::fs::remove_file(overlay);
        Ok(())
    }

    async fn set_retention_floor(&self, lsn: Lsn) -> Result<(), StorageError> {
        self.locked(|g| {
            if lsn.0 < g.retention_floor {
                return Err(StorageError::Invalid(format!(
                    "retention floor must move forward: {} < {}",
                    lsn.0, g.retention_floor
                )));
            }
            g.append_frame(T_RETENTION, &lsn.0.to_le_bytes())?;
            g.retention_floor = lsn.0;
            Ok(())
        })
    }

    async fn pitr_floor(&self) -> Result<Lsn, StorageError> {
        Ok(Lsn(self.inner.lock().unwrap().retention_floor))
    }

    fn stats(&self) -> StorageStats {
        self.inner.lock().unwrap().stats
    }

    async fn purge_history(
        &self,
        token: &FenceToken,
        horizon: Lsn,
        base: &[WalRecord],
    ) -> Result<PurgeOutcome, StorageError> {
        // Under the cross-handle lock (#141): no other handle can append to
        // (or acquire the fence in) the file this purge is about to replace,
        // and every other handle notices the replacement on its next call.
        self.locked(|g| purge::purge(&self.path, g, token, horizon.0, base))
    }

    async fn scan_for_bytes(&self, needle: &[u8]) -> Result<ErasureScan, StorageError> {
        purge::scan_files(&self.path, needle)
    }

    async fn record_retention_mark(
        &self,
        token: &FenceToken,
        mark: RetentionMark,
    ) -> Result<(), StorageError> {
        self.locked(|g| {
            check_fence(g, token)?;
            if g.marks.contains(&mark) {
                return Ok(());
            }
            g.ensure_erasure_format()?;
            let mut payload = Vec::with_capacity(16);
            payload.extend_from_slice(&mark.lsn.0.to_le_bytes());
            payload.extend_from_slice(&mark.unix_ms.to_le_bytes());
            g.append_frame(T_MARK, &payload)?;
            g.marks.push(mark);
            g.marks.sort_by_key(|m| m.lsn);
            Ok(())
        })
    }

    async fn retention_marks(&self) -> Result<Vec<RetentionMark>, StorageError> {
        Ok(self.inner.lock().unwrap().marks.clone())
    }
}

fn check_fence(g: &Inner, token: &FenceToken) -> Result<(), StorageError> {
    if token.epoch != g.epoch {
        return Err(StorageError::Fenced {
            held: token.epoch,
            current: g.epoch,
        });
    }
    Ok(())
}

fn parse_file_url(url: &str) -> Result<PathBuf, StorageError> {
    let rest = url
        .strip_prefix("file://")
        .ok_or_else(|| StorageError::Invalid(format!("not a file:// url: {url}")))?;
    // Drop any query string; LocalFileStorage takes no query params in Phase 1.
    let rest = rest.split('?').next().unwrap_or(rest);
    if rest.is_empty() {
        return Err(StorageError::Invalid("file:// url has empty path".into()));
    }
    Ok(PathBuf::from(rest))
}

fn write_header(file: &mut File) -> Result<(), StorageError> {
    let header = header_bytes(FORMAT_VERSION);
    file.seek(SeekFrom::Start(0))
        .map_err(|e| StorageError::Transient(e.to_string()))?;
    file.write_all(&header)
        .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;
    file.sync_all()
        .map_err(|e| StorageError::DurabilityUnconfirmed(e.to_string()))?;
    Ok(())
}

/// The 64-byte file header for format `version`.
fn header_bytes(version: u32) -> [u8; HEADER_SIZE as usize] {
    let mut header = [0u8; HEADER_SIZE as usize];
    header[0..8].copy_from_slice(MAGIC);
    header[8..12].copy_from_slice(&version.to_le_bytes());
    header[12..16].copy_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
    header
}

/// Encode one frame (`len | tag | payload | crc`) into `out`.
fn encode_frame(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    out.extend_from_slice(&((payload.len() + 1) as u32).to_le_bytes());
    out.push(tag);
    out.extend_from_slice(payload);
    out.extend_from_slice(&crc32_pair(tag, payload).to_le_bytes());
}

/// Read and validate the header + every good frame, returning the parsed frames,
/// the offset of the end of the last good frame, the next LSN to assign, and the
/// header's format version.
type ParsedLog = (Vec<Frame>, u64, u64, u32);
fn read_log(file: &mut File) -> Result<ParsedLog, StorageError> {
    file.seek(SeekFrom::Start(0))
        .map_err(|e| StorageError::Transient(e.to_string()))?;
    let mut all = Vec::new();
    file.read_to_end(&mut all)
        .map_err(|e| StorageError::Transient(e.to_string()))?;

    if all.len() < HEADER_SIZE as usize {
        return Err(StorageError::Corruption("file shorter than header".into()));
    }
    if &all[0..8] != MAGIC {
        return Err(StorageError::Corruption("bad magic".into()));
    }
    let fmt = u32::from_le_bytes(all[8..12].try_into().unwrap());
    if fmt != FORMAT_VERSION && fmt != FORMAT_ERASURE {
        return Err(StorageError::Invalid(format!(
            "unsupported format version {fmt} (expected {FORMAT_VERSION})"
        )));
    }
    let ps = u32::from_le_bytes(all[12..16].try_into().unwrap());
    if ps as usize != PAGE_SIZE {
        return Err(StorageError::Invalid(format!(
            "page size mismatch: file {ps} vs build {PAGE_SIZE}"
        )));
    }

    let mut frames = Vec::new();
    let mut pos = HEADER_SIZE as usize;
    let mut next_lsn: u64 = 1;
    let total = all.len();

    while pos + 4 <= total {
        let len = u32::from_le_bytes(all[pos..pos + 4].try_into().unwrap()) as usize;
        let frame_end = pos + 4 + len + 4;
        if len == 0 || frame_end > total {
            break; // torn / truncated trailing frame
        }
        let body = &all[pos + 4..pos + 4 + len];
        let crc_stored = u32::from_le_bytes(all[pos + 4 + len..frame_end].try_into().unwrap());
        if crc32(body) != crc_stored {
            break; // torn frame; stop here
        }
        let tag = body[0];
        let payload = &body[1..];
        match tag {
            T_WAL => {
                if payload.len() < 4 {
                    break;
                }
                let count = u32::from_le_bytes(payload[0..4].try_into().unwrap()) as usize;
                let mut p = 4;
                let mut records = Vec::with_capacity(count);
                let mut torn = false;
                for _ in 0..count {
                    if p + 4 > payload.len() {
                        torn = true;
                        break;
                    }
                    let rlen = u32::from_le_bytes(payload[p..p + 4].try_into().unwrap()) as usize;
                    p += 4;
                    if p + rlen > payload.len() {
                        torn = true;
                        break;
                    }
                    let lsn = Lsn(next_lsn);
                    next_lsn += 1;
                    records.push((lsn, WalRecord::new(payload[p..p + rlen].to_vec())));
                    p += rlen;
                }
                if torn || records.len() != count {
                    break;
                }
                let commit_lsn = records.last().map(|(l, _)| *l).unwrap_or(Lsn::ZERO);
                frames.push(Frame::Wal {
                    records,
                    commit_lsn,
                });
            }
            T_PAGE => {
                if payload.len() < 8 {
                    break;
                }
                let page_id = u64::from_le_bytes(payload[0..8].try_into().unwrap());
                let image = payload[8..].to_vec();
                let lsn = Lsn(next_lsn);
                next_lsn += 1;
                frames.push(Frame::Page {
                    lsn,
                    page_id,
                    image,
                });
            }
            T_FENCE => {
                if payload.len() < 8 {
                    break;
                }
                let epoch = u64::from_le_bytes(payload[0..8].try_into().unwrap());
                frames.push(Frame::Fence { epoch });
            }
            T_RETENTION => {
                if payload.len() < 8 {
                    break;
                }
                let floor = u64::from_le_bytes(payload[0..8].try_into().unwrap());
                frames.push(Frame::Retention { floor });
            }
            T_BRANCH => {
                if payload.len() < 24 {
                    break;
                }
                let id = u64::from_le_bytes(payload[0..8].try_into().unwrap());
                let base_lsn = u64::from_le_bytes(payload[8..16].try_into().unwrap());
                let parent = u64::from_le_bytes(payload[16..24].try_into().unwrap());
                frames.push(Frame::Branch {
                    id,
                    base_lsn,
                    parent,
                });
            }
            T_BRANCH_DEL => {
                if payload.len() < 8 {
                    break;
                }
                let id = u64::from_le_bytes(payload[0..8].try_into().unwrap());
                frames.push(Frame::BranchDel { id });
            }
            T_CHECKPOINT => {
                let Some(f) = parse_checkpoint(payload, next_lsn) else {
                    break;
                };
                if let Frame::Checkpoint { horizon, .. } = &f {
                    next_lsn = horizon + 1;
                }
                frames.push(f);
            }
            T_SKIP => {
                if payload.len() < 8 {
                    break;
                }
                let count = u64::from_le_bytes(payload[0..8].try_into().unwrap());
                if count == 0 {
                    break;
                }
                frames.push(Frame::Skip {
                    first: next_lsn,
                    last: next_lsn + count - 1,
                });
                next_lsn += count;
            }
            T_MARK => {
                if payload.len() < 16 {
                    break;
                }
                frames.push(Frame::Mark(RetentionMark {
                    lsn: Lsn(u64::from_le_bytes(payload[0..8].try_into().unwrap())),
                    unix_ms: u64::from_le_bytes(payload[8..16].try_into().unwrap()),
                }));
            }
            _ => break, // unknown tag: treat as torn boundary
        }
        pos = frame_end;
    }

    Ok((frames, pos as u64, next_lsn, fmt))
}

/// Parse a checkpoint payload `horizon | next_branch_id | count | (len | bytes)*`.
/// `None` on a malformed payload or one that would move the LSN stream backwards.
fn parse_checkpoint(payload: &[u8], next_lsn: u64) -> Option<Frame> {
    if payload.len() < 20 {
        return None;
    }
    let horizon = u64::from_le_bytes(payload[0..8].try_into().unwrap());
    let next_branch_id = u64::from_le_bytes(payload[8..16].try_into().unwrap());
    let count = u32::from_le_bytes(payload[16..20].try_into().unwrap()) as u64;
    if count == 0 || count > horizon || horizon + 1 < next_lsn {
        return None;
    }
    let mut p = 20;
    let mut records = Vec::with_capacity(count as usize);
    for i in 0..count {
        if p + 4 > payload.len() {
            return None;
        }
        let rlen = u32::from_le_bytes(payload[p..p + 4].try_into().unwrap()) as usize;
        p += 4;
        if p + rlen > payload.len() {
            return None;
        }
        let lsn = Lsn(horizon - count + 1 + i);
        records.push((lsn, WalRecord::new(payload[p..p + rlen].to_vec())));
        p += rlen;
    }
    Some(Frame::Checkpoint {
        horizon,
        next_branch_id,
        records,
    })
}

/// Rebuild [`Inner`] from a non-empty file.
fn recover(mut file: File) -> Result<Inner, StorageError> {
    let (frames, end, next_lsn, format) = read_log(&mut file)?;
    let mut durable_lsn = 0u64;
    let mut commit_lsn = 0u64;
    let mut epoch = 0u64;
    let mut retention_floor = 0u64;
    let mut pages: HashMap<u64, PageChain> = HashMap::new();
    let mut branches: HashMap<u64, BranchRef> = HashMap::new();
    let mut next_branch_id = 1u64;
    let mut marks: Vec<RetentionMark> = Vec::new();

    for f in frames {
        match f {
            Frame::Wal { commit_lsn: c, .. } => {
                durable_lsn = durable_lsn.max(c.0);
                commit_lsn = commit_lsn.max(c.0);
            }
            Frame::Page {
                lsn,
                page_id,
                image,
            } => {
                durable_lsn = durable_lsn.max(lsn.0);
                let mut boxed = Box::new([0u8; PAGE_SIZE]);
                let n = image.len().min(PAGE_SIZE);
                boxed[..n].copy_from_slice(&image[..n]);
                pages.entry(page_id).or_default().push((lsn.0, boxed));
            }
            Frame::Fence { epoch: e } => epoch = epoch.max(e),
            Frame::Retention { floor } => retention_floor = retention_floor.max(floor),
            Frame::Branch {
                id,
                base_lsn,
                parent,
            } => {
                branches.insert(
                    id,
                    BranchRef {
                        id: BranchId(id),
                        parent: BranchId(parent),
                        base_lsn: Lsn(base_lsn),
                        head_lsn: Lsn(base_lsn),
                    },
                );
                next_branch_id = next_branch_id.max(id + 1);
            }
            Frame::BranchDel { id } => {
                branches.remove(&id);
            }
            Frame::Checkpoint {
                horizon,
                next_branch_id: nb,
                ..
            } => {
                durable_lsn = durable_lsn.max(horizon);
                commit_lsn = commit_lsn.max(horizon);
                next_branch_id = next_branch_id.max(nb);
            }
            Frame::Skip { last, .. } => durable_lsn = durable_lsn.max(last),
            Frame::Mark(m) => {
                if !marks.contains(&m) {
                    marks.push(m);
                }
            }
        }
    }
    marks.sort_by_key(|m| m.lsn);

    Ok(Inner {
        file,
        end,
        next_lsn,
        durable_lsn,
        commit_lsn,
        epoch,
        retention_floor,
        pages,
        branches,
        next_branch_id,
        stats: StorageStats::default(),
        marks,
        format,
    })
}

// ---- CRC32 (IEEE 802.3), table-built on first use -------------------------

fn crc32_table() -> &'static [u32; 256] {
    use std::sync::OnceLock;
    static TABLE: OnceLock<[u32; 256]> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
                k += 1;
            }
            t[i] = c;
            i += 1;
        }
        t
    })
}

fn crc32(data: &[u8]) -> u32 {
    let table = crc32_table();
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc = table[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    crc ^ 0xFFFF_FFFF
}

/// CRC over a one-byte tag followed by a payload, without allocating.
fn crc32_pair(tag: u8, payload: &[u8]) -> u32 {
    let table = crc32_table();
    let mut crc = 0xFFFF_FFFFu32;
    crc = table[((crc ^ tag as u32) & 0xFF) as usize] ^ (crc >> 8);
    for &b in payload {
        crc = table[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    crc ^ 0xFFFF_FFFF
}
