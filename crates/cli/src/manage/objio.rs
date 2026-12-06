//! Where a dump is written to / read from (#140): a local path (or `file://`
//! path), or an object-store URL (`s3://` / `r2://` / `gs://bucket/key`) through
//! the storage crate's object client seam — the same [`FsObjectStore`] floor the
//! `ObjectStorage` backend opens (`$TWILL_OBJECT_ROOT/<bucket>/<key>`), so a
//! backup lands beside, but in a separate bucket from, the database.
//!
//! Writes are atomic (temp → fsync → rename): a crashed backup job never leaves
//! a truncated dump under the final name. An object-store backup is created
//! with `put_if_absent`, so an existing backup is never overwritten.

use twill_storage::object::{FsObjectStore, ObjectError, ObjectStore};

fn object_root() -> std::path::PathBuf {
    std::env::var_os("TWILL_OBJECT_ROOT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("twill-object"))
}

/// `(bucket, key)` of an object-store URL, or `None` for a local path.
fn object_target(dest: &str) -> Option<Result<(String, String), String>> {
    let (scheme, rest) = dest.split_once("://")?;
    if !matches!(scheme, "s3" | "r2" | "gs") {
        return None;
    }
    Some(match rest.split_once('/') {
        Some((b, k)) if !b.is_empty() && !k.is_empty() && !k.ends_with('/') => {
            Ok((b.to_string(), k.to_string()))
        }
        _ => Err(format!(
            "'{dest}' needs a bucket and an object key ({scheme}://bucket/path/file.sql)"
        )),
    })
}

fn local_path(dest: &str) -> Result<&str, String> {
    if let Some(p) = dest.strip_prefix("file://") {
        return Ok(p);
    }
    if dest.contains("://") {
        return Err(format!(
            "unsupported destination '{dest}' (a path, file://, s3://, r2:// or gs://)"
        ));
    }
    Ok(dest)
}

/// Write `bytes` to a path or object URL.
pub fn write(dest: &str, bytes: &[u8]) -> Result<(), String> {
    if let Some(t) = object_target(dest) {
        let (bucket, key) = t?;
        let store = FsObjectStore::open(object_root().join(&bucket))
            .map_err(|e| format!("{dest}: {e:?}"))?;
        return match twill_storage::block_on(store.put_if_absent(&key, bytes)) {
            Ok(_) => Ok(()),
            Err(ObjectError::Precondition(_)) => Err(format!(
                "{dest} already exists; backups are never overwritten"
            )),
            Err(e) => Err(format!("writing {dest}: {e:?}")),
        };
    }
    let path = std::path::Path::new(local_path(dest)?);
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    let res = (|| -> std::io::Result<()> {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res.map_err(|e| format!("writing {dest}: {e}"))
}

/// Read a dump from a path or object URL.
pub fn read(src: &str) -> Result<Vec<u8>, String> {
    if let Some(t) = object_target(src) {
        let (bucket, key) = t?;
        let store = FsObjectStore::open(object_root().join(&bucket))
            .map_err(|e| format!("{src}: {e:?}"))?;
        return match twill_storage::block_on(store.get(&key)) {
            Ok(Some(r)) => Ok(r.bytes),
            Ok(None) => Err(format!("{src}: no such object")),
            Err(e) => Err(format!("reading {src}: {e:?}")),
        };
    }
    std::fs::read(local_path(src)?).map_err(|e| format!("reading {src}: {e}"))
}
