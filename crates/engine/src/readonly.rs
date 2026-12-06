//! Read-only snapshot access to a live database (#142).
//!
//! A connection string carrying `?mode=ro` (the SQLite URI convention) opens the
//! database **read-only**: the engine replays the durable WAL into a private,
//! unshared [`crate::Database`] over
//! [`twill_storage::open_storage_read_only`], acquiring **no** writer fence and
//! making **no** mutating storage call, so a live writer (an embedded app or an
//! `engine-server`) is neither fenced nor blocked. The view is a consistent
//! snapshot at the latest durable commit as of open time; reopen to refresh.
//!
//! Because the mode rides the connection string, every front end gets it with
//! no C-ABI change: `engine_open("gs://bucket/db?mode=ro")`, `@twilldb/bun`'s
//! `open(url, { readonly: true })`, and the CLI's `--read-only` all reach
//! [`crate::Connection::open`]. Writes (DML, DDL, branch create/delete) are
//! rejected with [`EngineStatus::ErrTxn`] — the closest existing code to
//! Postgres' `25006 read_only_sql_transaction` — and a clear message.

use crate::error::{EngineError, EngineStatus, Result};
use crate::sql::Stmt;

/// Split the open mode out of a connection string. Returns the URL with any
/// `mode=` query parameter removed (other parameters and a `#fragment` are kept
/// verbatim) and whether the mode is read-only. `mode=rw` (the default) is
/// accepted explicitly; any other `mode=` value is a misuse error rather than a
/// silent read-write open.
pub(crate) fn split_mode(url: &str) -> Result<(String, bool)> {
    let (before_frag, frag) = match url.split_once('#') {
        Some((b, f)) => (b, Some(f)),
        None => (url, None),
    };
    let Some((base, query)) = before_frag.split_once('?') else {
        return Ok((url.to_string(), false));
    };
    let mut read_only = false;
    let mut kept: Vec<&str> = Vec::new();
    for param in query.split('&').filter(|p| !p.is_empty()) {
        match param.split_once('=') {
            Some((k, v)) if k.eq_ignore_ascii_case("mode") => match v.to_ascii_lowercase().as_str()
            {
                "ro" => read_only = true,
                "rw" => read_only = false,
                other => {
                    return Err(EngineError::misuse(format!(
                        "unsupported connection mode '{other}' (use mode=ro or mode=rw)"
                    )))
                }
            },
            _ => kept.push(param),
        }
    }
    let mut out = base.to_string();
    if !kept.is_empty() {
        out.push('?');
        out.push_str(&kept.join("&"));
    }
    if let Some(f) = frag {
        out.push('#');
        out.push_str(f);
    }
    Ok((out, read_only))
}

/// The error a read-only connection returns for a write, mirroring Postgres'
/// "cannot execute INSERT in a read-only transaction".
pub(crate) fn write_rejected(what: &str) -> EngineError {
    EngineError::new(
        EngineStatus::ErrTxn,
        format!(
            "cannot execute {what} in a read-only connection \
             (opened with mode=ro; reopen without it to write)"
        ),
    )
}

/// The SQL verb a mutating statement reports in [`write_rejected`]; `None` for
/// statements a read-only connection may run (queries, transaction control,
/// session `SET`/`SHOW`, `EXPLAIN`).
pub(crate) fn write_verb(stmt: &Stmt) -> Option<&'static str> {
    Some(match stmt {
        Stmt::Insert { .. } => "INSERT",
        Stmt::Update { .. } => "UPDATE",
        Stmt::Delete { .. } => "DELETE",
        Stmt::CreateTable { .. } => "CREATE TABLE",
        Stmt::DropTable { .. } => "DROP TABLE",
        Stmt::CreateIndex { .. } | Stmt::CreateBtreeIndex { .. } => "CREATE INDEX",
        Stmt::DropIndex { .. } => "DROP INDEX",
        Stmt::AlterTable { .. } => "ALTER TABLE",
        Stmt::CreateView { .. } => "CREATE VIEW",
        Stmt::DropView { .. } => "DROP VIEW",
        Stmt::CreatePolicy(_) => "CREATE POLICY",
        Stmt::DropPolicy { .. } => "DROP POLICY",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::split_mode;

    #[test]
    fn split_mode_parses_and_strips() {
        assert_eq!(
            split_mode("file://a.db").unwrap(),
            ("file://a.db".into(), false)
        );
        assert_eq!(
            split_mode("file://a.db?mode=ro").unwrap(),
            ("file://a.db".into(), true)
        );
        assert_eq!(
            split_mode("gs://b/db?x=1&mode=RO&y=2").unwrap(),
            ("gs://b/db?x=1&y=2".into(), true)
        );
        assert_eq!(
            split_mode("file://a.db?mode=rw#branch=3").unwrap(),
            ("file://a.db#branch=3".into(), false)
        );
        assert_eq!(
            split_mode("file://a.db?mode=ro#branch=3").unwrap(),
            ("file://a.db#branch=3".into(), true)
        );
        assert!(split_mode("file://a.db?mode=rwc").is_err());
    }
}
