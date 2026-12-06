//! `twilldb restore <url> <dump>` (#140) — load a `twilldb dump` into a **fresh**
//! Twill database in **one transaction**, then verify it against the dump's
//! checksum trailer (row counts + per-table digests).
//!
//! The restore owns the transaction: the dump's own `BEGIN` / `COMMIT` lines are
//! skipped and every other statement runs inside a single `BEGIN … COMMIT`
//! (transactional DDL, #136). Any failing statement rolls the whole restore
//! back, so a failed restore leaves the target exactly as empty as it was.

use super::checksum::{self, checksum_conn};
use super::dump::{header_target, parse_trailer};
use super::{objio, positional, CmdError::Runtime, CmdError::Usage, CmdResult, Conn};

/// `twilldb restore <url> <dump-path|object-url>`.
pub fn cmd_restore(args: &[String]) -> CmdResult {
    let url = positional(args, 0, "<url>")?;
    let src = positional(
        args,
        1,
        "<dump> (a path, file://, s3://, r2:// or gs:// object)",
    )?;
    let bytes = objio::read(src).map_err(Runtime)?;
    let sql = String::from_utf8(bytes).map_err(|_| Runtime(format!("{src} is not UTF-8 text")))?;
    if header_target(&sql) == Some("postgres") {
        return Err(Usage(format!(
            "{src} was dumped with --target postgres; load it with psql \
             (psql -v ON_ERROR_STOP=1 -f {src}), or re-dump with --target twill"
        )));
    }
    restore_text(url, &sql, false).map_err(Runtime)
}

/// Restore `sql` into the database at `url` (embedded, or a Twill
/// `engine-server` over `postgres://`). Refuses a non-empty target unless
/// `allow_nonempty`. Returns a one-line report.
pub fn restore_text(url: &str, sql: &str, allow_nonempty: bool) -> Result<String, String> {
    let mut conn = super::open(url).map_err(|e| match e {
        super::CmdError::Usage(m) | super::CmdError::Runtime(m) => m,
    })?;
    if !allow_nonempty {
        let tables = conn.catalog()?;
        let views = match &conn {
            Conn::Embedded(c) => c.views().len(),
            Conn::Wire(_) => 0,
        };
        if !tables.is_empty() || views > 0 {
            return Err(format!(
                "refusing to restore into a non-empty database ({} table(s), {views} view(s)); \
                 restore into a fresh database",
                tables.len()
            ));
        }
    }
    let n = load(&mut conn, sql)?;
    let Some(expected) = parse_trailer(sql) else {
        return Ok(format!(
            "restored {n} statement(s) (no checksum trailer to verify)"
        ));
    };
    let actual = checksum_conn(&mut conn)?;
    checksum::compare(&expected, &actual)
        .map_err(|d| format!("restored, but verification FAILED: {d}"))?;
    let rows: u64 = actual.iter().map(|s| s.rows).sum();
    Ok(format!(
        "restored {n} statement(s); verified {} table(s), {rows} row(s) — checksum {}",
        actual.len(),
        checksum::database_digest(&actual)
    ))
}

/// Run every statement inside one transaction; on any error roll back.
fn load(conn: &mut Conn, sql: &str) -> Result<usize, String> {
    conn.exec("BEGIN")?;
    let mut n = 0usize;
    for stmt in statements(sql) {
        let head = stmt.trim_start().to_ascii_uppercase();
        let word = head
            .split(|c: char| !c.is_ascii_alphabetic())
            .next()
            .unwrap_or("");
        if matches!(word, "BEGIN" | "COMMIT" | "START" | "END") {
            continue;
        }
        n += 1;
        if let Err(e) = conn.exec(&stmt) {
            let _ = conn.exec("ROLLBACK");
            let preview: String = stmt.chars().take(120).collect();
            return Err(format!(
                "statement #{n} failed, restore rolled back (target left unchanged): {e}\n  {preview}"
            ));
        }
    }
    conn.exec("COMMIT")
        .map_err(|e| format!("commit failed, nothing restored: {e}"))?;
    Ok(n)
}

/// Split SQL into statements on `;` outside quotes and comments. Byte-level with
/// ASCII delimiters only, so multi-byte UTF-8 inside literals passes through
/// intact.
pub fn statements(sql: &str) -> Vec<String> {
    let b = sql.as_bytes();
    let mut out = Vec::new();
    let mut cur: Vec<u8> = Vec::new();
    let mut i = 0usize;
    let flush = |cur: &mut Vec<u8>, out: &mut Vec<String>| {
        let s = String::from_utf8_lossy(cur).trim().to_string();
        if !s.is_empty() {
            out.push(s);
        }
        cur.clear();
    };
    while i < b.len() {
        match b[i] {
            q @ (b'\'' | b'"') => {
                let mut j = i + 1;
                while j < b.len() && b[j] != q {
                    j += 1;
                }
                // A doubled quote just re-enters the scan on the next byte.
                cur.extend_from_slice(&b[i..(j + 1).min(b.len())]);
                i = j + 1;
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                i += 2;
            }
            b';' => {
                flush(&mut cur, &mut out);
                i += 1;
            }
            c => {
                cur.push(c);
                i += 1;
            }
        }
    }
    flush(&mut cur, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::statements;

    #[test]
    fn splits_outside_quotes_and_comments() {
        let s = statements(
            "-- head; comment\nSET a = on;\nINSERT INTO t VALUES ('a;b', 'it''s; ok', 'é;ü');\n\
             /* block; */ CREATE TABLE \"x;y\" (id bigint);\n",
        );
        assert_eq!(s.len(), 3, "{s:?}");
        assert_eq!(s[1], "INSERT INTO t VALUES ('a;b', 'it''s; ok', 'é;ü')");
        assert_eq!(s[2], "CREATE TABLE \"x;y\" (id bigint)");
    }
}
