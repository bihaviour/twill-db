//! The writer-lease **liveness** record (#141) — backend-neutral helpers shared
//! by [`crate::LocalFileStorage`] and [`crate::ObjectStorage`].
//!
//! Fencing correctness rests only on the monotonic CAS epoch: a fresh
//! [`crate::Storage::acquire_fence`] always fences every prior token, whatever
//! the clock says. The lease record answers a different, *liveness* question —
//! "is the current holder still alive, so a newcomer should wait for it to
//! drain and release instead of taking over?" — which is what a Cloud Run
//! revision rollout needs (old and new instance overlap; a crashed instance may
//! still appear to hold the lease). [`crate::Storage::fence_status`] exposes it
//! as a [`LeaseInfo`]; the engine's acquire policy (wait / take-over / fail)
//! reads it. Nothing about it is backend-specific: an expiry stamp in wall-clock
//! milliseconds plus the holder's epoch and owner.
//!
//! ## TTL
//!
//! Every acquire/renew stamps `expires_at = now + ttl`. The TTL defaults to
//! [`DEFAULT_LEASE_TTL`] (10 s — deliberately equal to Cloud Run's SIGTERM grace
//! period) and is configurable per open with the backend-neutral URL parameter
//! `lease_ttl_ms` (e.g. `gs://bucket/db?lease_ttl_ms=5000`), bounded to
//! [`MIN_LEASE_TTL`]..=[`MAX_LEASE_TTL`]. A release stamps `expires_at = 0` so a
//! waiting peer sees the slot free immediately.

use crate::types::{StorageError, WriterId};
use std::time::Duration;

/// Default lease TTL: how long an acquire/renew keeps the lease "live" without
/// another renewal. Equal to Cloud Run's 10 s SIGTERM grace period.
pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(10);
/// Smallest accepted `lease_ttl_ms` (keeps renewals from thrashing the backend).
pub const MIN_LEASE_TTL: Duration = Duration::from_millis(50);
/// Largest accepted `lease_ttl_ms` (bounds the crash-expiry window).
pub const MAX_LEASE_TTL: Duration = Duration::from_secs(600);

/// A snapshot of the durable writer lease, as returned by
/// [`crate::Storage::fence_status`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseInfo {
    /// The current fence epoch (the CAS key every append is checked against).
    pub epoch: u64,
    /// The writer that holds (or last held) `epoch`.
    pub owner: WriterId,
    /// Wall-clock expiry, milliseconds since the Unix epoch. `0` = released
    /// (or unknown liveness): the slot is free to take without waiting.
    pub expires_at_ms: u64,
}

impl LeaseInfo {
    /// Whether the lease is still live at wall-clock `now_ms`.
    pub fn is_live(&self, now_ms: u64) -> bool {
        self.expires_at_ms > now_ms
    }

    /// Milliseconds until the lease expires at `now_ms` (0 if already expired).
    pub fn remaining_ms(&self, now_ms: u64) -> u64 {
        self.expires_at_ms.saturating_sub(now_ms)
    }
}

/// Wall-clock milliseconds since the Unix epoch. Liveness is advisory, so clock
/// skew between instances only shifts *when* a waiter takes over, never whether
/// the fence holds.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Lease payload: `epoch:u64 | owner:u128 | expires_at_ms:u64` (32 bytes, LE).
/// The epoch stays first so an 8-byte reader of the object-store lease keeps
/// working.
pub(crate) fn encode_lease(epoch: u64, owner: u128, expires_ms: u64) -> Vec<u8> {
    let mut b = Vec::with_capacity(32);
    b.extend_from_slice(&epoch.to_le_bytes());
    b.extend_from_slice(&owner.to_le_bytes());
    b.extend_from_slice(&expires_ms.to_le_bytes());
    b
}

/// Decode a lease payload. A legacy 8-byte (epoch-only) record decodes with an
/// unknown owner and `expires_at_ms = 0` (liveness unknown → not live).
pub(crate) fn decode_lease(b: &[u8]) -> Option<LeaseInfo> {
    if b.len() < 8 {
        return None;
    }
    let epoch = u64::from_le_bytes(b[0..8].try_into().ok()?);
    if b.len() < 32 {
        return Some(LeaseInfo {
            epoch,
            owner: WriterId(0),
            expires_at_ms: 0,
        });
    }
    Some(LeaseInfo {
        epoch,
        owner: WriterId(u128::from_le_bytes(b[8..24].try_into().ok()?)),
        expires_at_ms: u64::from_le_bytes(b[24..32].try_into().ok()?),
    })
}

/// The lease TTL selected by a storage URL's `lease_ttl_ms` query parameter,
/// or [`DEFAULT_LEASE_TTL`] when absent. Out-of-range or malformed values are
/// rejected (`Invalid`) rather than silently clamped.
pub fn lease_ttl_from_url(url: &str) -> Result<Duration, StorageError> {
    match query_param(url, "lease_ttl_ms") {
        None => Ok(DEFAULT_LEASE_TTL),
        Some(v) => {
            let ms: u64 = v.parse().map_err(|_| {
                StorageError::Invalid(format!("lease_ttl_ms must be an integer, got {v:?}"))
            })?;
            let ttl = Duration::from_millis(ms);
            if ttl < MIN_LEASE_TTL || ttl > MAX_LEASE_TTL {
                return Err(StorageError::Invalid(format!(
                    "lease_ttl_ms {ms} out of range {}..={}",
                    MIN_LEASE_TTL.as_millis(),
                    MAX_LEASE_TTL.as_millis()
                )));
            }
            Ok(ttl)
        }
    }
}

/// The value of query parameter `key` in `url` (`…?a=1&key=v`), if present.
/// A `#fragment` (e.g. `#branch=`) ends the query.
pub fn query_param<'a>(url: &'a str, key: &str) -> Option<&'a str> {
    let q = url.split_once('?')?.1;
    let q = q.split('#').next().unwrap_or(q);
    q.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
        (k == key).then_some(v)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_roundtrip_and_legacy() {
        let b = encode_lease(7, 42, 1234);
        assert_eq!(
            decode_lease(&b),
            Some(LeaseInfo {
                epoch: 7,
                owner: WriterId(42),
                expires_at_ms: 1234
            })
        );
        let legacy = decode_lease(&9u64.to_le_bytes()).unwrap();
        assert_eq!(legacy.epoch, 9);
        assert!(!legacy.is_live(0));
        assert!(decode_lease(&[1, 2]).is_none());
    }

    #[test]
    fn ttl_param_parsing() {
        assert_eq!(lease_ttl_from_url("gs://b/db").unwrap(), DEFAULT_LEASE_TTL);
        assert_eq!(
            lease_ttl_from_url("file:///x.db?mode=rw&lease_ttl_ms=500").unwrap(),
            Duration::from_millis(500)
        );
        assert!(lease_ttl_from_url("gs://b/db?lease_ttl_ms=1").is_err());
        assert!(lease_ttl_from_url("gs://b/db?lease_ttl_ms=abc").is_err());
        assert_eq!(query_param("gs://b/d?x=1#branch=2", "x"), Some("1"));
        assert_eq!(query_param("gs://b/d?lease=wait", "lease"), Some("wait"));
        assert_eq!(query_param("gs://b/d", "lease"), None);
    }
}
