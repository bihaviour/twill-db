//! Physical erasure & history retention (#139) — `twilldb db purge` and
//! `twilldb db verify-erased`. Thin drivers over the engine's
//! [`engine::Connection::purge_history`] / [`verify_erased`](engine::Connection::verify_erased).
//!
//! Both are embedded-only: a purge rewrites durable history, so it must run in
//! the process that holds the single-writer fence. Point them at a stopped
//! database (the CLI becomes the writer), or let the process that serves the
//! database run the purge in-process (the lifecycle controller's
//! `Controller::purge_history`). `verify-erased` exits non-zero when the needle
//! is still stored anywhere, so a scheduled job can alert on it.

use super::{flag_value, has_flag};
use super::{open_embedded, positional, CmdError::Runtime, CmdError::Usage, CmdResult};

/// Parse a retention period: `<n>d`, `<n>h`, `<n>m`, or `<n>s`.
pub fn parse_duration_ms(s: &str) -> Option<u64> {
    let (num, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit())?);
    let n: u64 = num.parse().ok()?;
    let per = match unit {
        "d" => 86_400_000,
        "h" => 3_600_000,
        "m" => 60_000,
        "s" => 1_000,
        _ => return None,
    };
    n.checked_mul(per)
}

fn embedded_base(url: &str, verb: &str) -> Result<(), super::CmdError> {
    if url.contains("#branch=") {
        return Err(Usage(format!(
            "{verb} runs on the base database; a branch is erased by expiring it"
        )));
    }
    if url.starts_with("postgres://") {
        return Err(Usage(format!(
            "{verb} is embedded-only: it must run in the process holding the writer \
             fence (a stopped database via file:// / s3://, or the serving process \
             via the lifecycle controller)"
        )));
    }
    Ok(())
}

/// `twilldb db purge <url> (--retention <dur> | --lsn <n> | --all-history)
/// [--drop-expired-branches]`.
pub fn purge(args: &[String]) -> CmdResult {
    let url = positional(args, 0, "<url>")?;
    embedded_base(url, "purge")?;
    let chosen = [
        flag_value(args, "--retention").map(|v| ("--retention", v)),
        flag_value(args, "--lsn").map(|v| ("--lsn", v)),
        has_flag(args, "--all-history").then_some(("--all-history", "")),
    ];
    let mut chosen = chosen.into_iter().flatten();
    let horizon = match (chosen.next(), chosen.next()) {
        (Some(("--retention", v)), None) => engine::PurgeHorizon::Retention {
            keep_ms: parse_duration_ms(v).ok_or_else(|| {
                Usage(format!(
                    "--retention takes <n>d|h|m|s (e.g. 30d), got '{v}'"
                ))
            })?,
        },
        (Some(("--lsn", v)), None) => engine::PurgeHorizon::Lsn(
            v.parse()
                .map_err(|_| Usage(format!("--lsn takes a number, got '{v}'")))?,
        ),
        (Some(_), None) => engine::PurgeHorizon::Head,
        (None, _) => {
            return Err(Usage(
                "say how much history to keep: --retention <dur> (e.g. 30d), --lsn <n>, \
                 or --all-history (erase every deleted/overwritten version now)"
                    .into(),
            ))
        }
        _ => {
            return Err(Usage(
                "--retention, --lsn and --all-history are mutually exclusive".into(),
            ))
        }
    };
    let mut opts = engine::PurgeOptions::new(horizon);
    if has_flag(args, "--drop-expired-branches") {
        opts.expired_branches = engine::ExpiredBranches::Drop;
    }
    let conn = open_embedded(url)?;
    let r = conn
        .purge_history(opts)
        .map_err(|e| Runtime(format!("purge: {e}")))?;
    if !r.purged {
        return Ok(format!(
            "nothing purged: {} (history floor {}, head {})",
            r.note, r.previous_floor, r.committed_lsn
        ));
    }
    let mut out = format!(
        "purged history at-or-below lsn {} (floor was {}, head {})\n\
         erased {} WAL record(s) and {} page image(s); base image: {} record(s)\n\
         rewrote {} and deleted {} stored artifact(s)",
        r.horizon_lsn,
        r.previous_floor,
        r.committed_lsn,
        r.wal_records_erased,
        r.pages_erased,
        r.base_records,
        r.artifacts_rewritten,
        r.artifacts_deleted
    );
    if !r.branches_dropped.is_empty() {
        let ids: Vec<String> = r.branches_dropped.iter().map(|b| b.to_string()).collect();
        out.push_str(&format!("\ndropped expired branch(es): {}", ids.join(", ")));
    }
    Ok(out)
}

/// `twilldb db verify-erased <url> (--text <s> | --hex <hex>)` — fail (non-zero
/// exit) if the value is still stored in any durable artifact.
pub fn verify(args: &[String]) -> CmdResult {
    let url = positional(args, 0, "<url>")?;
    embedded_base(url, "verify-erased")?;
    let (needle, shown) = match (flag_value(args, "--text"), flag_value(args, "--hex")) {
        (Some(t), None) => (t.as_bytes().to_vec(), format!("'{t}'")),
        (None, Some(h)) => (
            decode_hex(h).ok_or_else(|| Usage(format!("--hex takes hex bytes, got '{h}'")))?,
            format!("0x{h}"),
        ),
        _ => {
            return Err(Usage(
                "pass exactly one of --text <s> or --hex <hex>".into(),
            ))
        }
    };
    if needle.is_empty() {
        return Err(Usage("the value to verify must not be empty".into()));
    }
    let conn = open_embedded(url)?;
    let scan = conn
        .verify_erased(&needle)
        .map_err(|e| Runtime(format!("verify-erased: {e}")))?;
    if scan.matches.is_empty() {
        Ok(format!(
            "erased: {shown} is not stored in any of {} artifact(s) ({} bytes scanned)",
            scan.artifacts_scanned, scan.bytes_scanned
        ))
    } else {
        Err(Runtime(format!(
            "NOT erased: {shown} is still stored in {} of {} artifact(s): {}",
            scan.matches.len(),
            scan.artifacts_scanned,
            scan.matches.join(", ")
        )))
    }
}

fn decode_hex(h: &str) -> Option<Vec<u8>> {
    let h = h.strip_prefix("0x").unwrap_or(h);
    if h.len() % 2 != 0 {
        return None;
    }
    (0..h.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(h.get(i..i + 2)?, 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_and_hex_parse() {
        assert_eq!(parse_duration_ms("30d"), Some(30 * 86_400_000));
        assert_eq!(parse_duration_ms("12h"), Some(12 * 3_600_000));
        assert_eq!(parse_duration_ms("90s"), Some(90_000));
        assert_eq!(parse_duration_ms("30"), None);
        assert_eq!(parse_duration_ms("d"), None);
        assert_eq!(parse_duration_ms("3w"), None);
        assert_eq!(decode_hex("0x00ff10"), Some(vec![0, 255, 16]));
        assert_eq!(decode_hex("abc"), None);
    }
}
