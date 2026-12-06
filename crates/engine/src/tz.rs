//! Time zones for the native date/time types (#137).
//!
//! **Design (why an embedded table).** The engine never opens a file outside the
//! `Storage` seam (storage-seam rule), and production images (e.g. distroless
//! Cloud Run) usually ship without `/usr/share/zoneinfo`. So instead of a TZif
//! reader, zones are resolved from a compact table compiled into the binary:
//! each IANA name maps to a POSIX TZ rule string (`CET-1CEST,M3.5.0,M10.5.0/3`)
//! — the same footer string tzdata itself carries for the current rules — with
//! an optional earlier rule *era* where a rule change matters in practice (the
//! US/Canada 2007 DST change). Results are therefore deterministic on every host
//! and need no new crate (rust.md: keep dependencies minimal).
//!
//! Scope, documented in `pages/docs/sql-reference.html`: the current rules are
//! applied proleptically (pre-1970 history and one-off historical offsets are
//! not modelled). Any POSIX TZ string (`EST5EDT`, `<+07>-7`, `UTC+3`) is also
//! accepted directly, and — exactly as in Postgres — a bare `'+07'`/`'-05:30'`
//! zone *string* is a POSIX spec, i.e. its sign is **west-positive** (`'+07'` is
//! UTC−7). Use a named zone, `INTERVAL '+07:00'`, or a numeric `SET TIME ZONE 7`
//! for an ISO (east-positive) offset.

use std::sync::Arc;

use crate::datetime::days_from_civil;

/// A resolved time zone: a fixed UTC offset or a (possibly era-split) DST rule.
#[derive(Clone, Debug)]
pub enum Zone {
    /// Seconds east of UTC.
    Fixed(i32),
    /// `(from_year, rule)` eras, ascending; the last era whose `from_year` is
    /// ≤ the instant's year applies.
    Rules(Arc<Vec<(i64, Posix)>>),
}

impl Default for Zone {
    fn default() -> Self {
        Zone::Fixed(0)
    }
}

/// A parsed POSIX TZ rule: standard offset plus an optional DST rule.
#[derive(Clone, Debug)]
pub struct Posix {
    /// Standard-time offset, seconds east of UTC.
    std: i32,
    dst: Option<Dst>,
}

#[derive(Clone, Debug)]
struct Dst {
    /// DST offset, seconds east of UTC.
    off: i32,
    start: RuleDate,
    end: RuleDate,
}

/// `Mm.w.d[/time]`: day `d` (0 = Sunday) of week `w` (5 = last) of month `m`,
/// at local `time` seconds (may be negative or ≥ 24h, per the tzdata extension).
#[derive(Clone, Copy, Debug)]
struct RuleDate {
    month: i64,
    week: i64,
    wday: i64,
    time: i64,
}

impl RuleDate {
    /// Local seconds since the Unix epoch at which this rule fires in `year`.
    fn local_secs(&self, year: i64) -> i64 {
        let first = days_from_civil(year, self.month, 1);
        let first_wday = (first + 4).rem_euclid(7); // 1970-01-01 was a Thursday
        let mut day = first + (self.wday - first_wday).rem_euclid(7) + (self.week - 1) * 7;
        let next_month = if self.month == 12 {
            days_from_civil(year + 1, 1, 1)
        } else {
            days_from_civil(year, self.month + 1, 1)
        };
        while day >= next_month {
            day -= 7; // week 5 = the last such weekday
        }
        day * 86_400 + self.time
    }
}

impl Posix {
    /// Offset (seconds east) in effect at Unix-epoch second `utc`.
    fn offset_at(&self, utc: i64) -> i32 {
        let Some(d) = &self.dst else {
            return self.std;
        };
        let year = crate::datetime::parts(utc + self.std as i64).0;
        let start = d.start.local_secs(year) - self.std as i64;
        let end = d.end.local_secs(year) - d.off as i64;
        let in_dst = if start < end {
            utc >= start && utc < end
        } else {
            // Southern hemisphere: DST spans the year boundary.
            !(utc >= end && utc < start)
        };
        if in_dst {
            d.off
        } else {
            self.std
        }
    }
}

impl Zone {
    /// Offset (seconds east of UTC) at Unix-epoch second `utc`.
    pub fn offset_at(&self, utc: i64) -> i32 {
        match self {
            Zone::Fixed(o) => *o,
            Zone::Rules(eras) => {
                let year = crate::datetime::parts(utc).0;
                let rule = eras
                    .iter()
                    .rev()
                    .find(|(from, _)| *from <= year)
                    .or_else(|| eras.first())
                    .map(|(_, r)| r);
                rule.map_or(0, |r| r.offset_at(utc))
            }
        }
    }

    /// The UTC Unix second for local wall-clock second `local` in this zone.
    /// Postgres' rule for transition edges: a spring-forward gap uses the offset
    /// in effect *before* the transition; a fall-back overlap the one *after*.
    pub fn local_to_utc(&self, local: i64) -> i64 {
        if let Zone::Fixed(o) = self {
            return local - *o as i64;
        }
        // Candidate offsets: those in effect a day either side.
        let a = self.offset_at(local - 86_400) as i64;
        let b = self.offset_at(local + 86_400) as i64;
        let fits = |o: i64| self.offset_at(local - o) as i64 == o;
        match (fits(a), fits(b)) {
            (true, true) if a != b => local - a.min(b), // overlap: later instant
            (true, _) => local - a,
            (_, true) => local - b,
            // Gap: interpret with the pre-transition offset.
            _ => local - a,
        }
    }
}

/// Parse a `[+-]hh[:mm[:ss]]` (or `hh[mm]`) offset into seconds; `None` if malformed.
fn parse_hms(s: &str) -> Option<i64> {
    let (neg, body) = match s.as_bytes().first()? {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    if body.is_empty() {
        return None;
    }
    let mut parts = body.split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next().map_or(Some(0), |p| p.parse().ok())?;
    let sec: i64 = parts.next().map_or(Some(0), |p| p.parse().ok())?;
    if parts.next().is_some() || h > 167 || m > 59 || sec > 59 {
        return None;
    }
    let v = h * 3600 + m * 60 + sec;
    Some(if neg { -v } else { v })
}

/// Parse a POSIX TZ string (`STDoff[DST[off][,start[/t],end[/t]]]`). Only the
/// `Mm.w.d` date form is supported for the rule dates.
pub fn parse_posix(s: &str) -> Option<Posix> {
    let b = s.as_bytes();
    let mut i = 0;
    let name = |i: &mut usize| -> Option<()> {
        if b.get(*i) == Some(&b'<') {
            let close = s[*i..].find('>')? + *i;
            *i = close + 1;
        } else {
            let start = *i;
            while *i < b.len() && b[*i].is_ascii_alphabetic() {
                *i += 1;
            }
            if *i - start < 3 {
                return None;
            }
        }
        Some(())
    };
    let offset = |i: &mut usize| -> Option<i64> {
        let start = *i;
        while *i < b.len() && (b[*i].is_ascii_digit() || matches!(b[*i], b'+' | b'-' | b':')) {
            *i += 1;
        }
        parse_hms(&s[start..*i])
    };
    name(&mut i)?;
    let std = -(offset(&mut i)?) as i32; // POSIX offsets are west-positive
    if i == b.len() {
        return Some(Posix { std, dst: None });
    }
    name(&mut i)?;
    let dst_off = if i < b.len() && b[i] != b',' {
        -(offset(&mut i)?) as i32
    } else {
        std + 3600
    };
    let rest = s.get(i..)?.strip_prefix(',')?;
    let (start, end) = rest.split_once(',')?;
    Some(Posix {
        std,
        dst: Some(Dst {
            off: dst_off,
            start: parse_rule_date(start)?,
            end: parse_rule_date(end)?,
        }),
    })
}

fn parse_rule_date(s: &str) -> Option<RuleDate> {
    let (date, time) = match s.split_once('/') {
        Some((d, t)) => (d, parse_hms(t)?),
        None => (s, 7200),
    };
    let mut p = date.strip_prefix('M')?.split('.');
    let month = p.next()?.parse().ok()?;
    let week = p.next()?.parse().ok()?;
    let wday = p.next()?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=5).contains(&week) || !(0..=6).contains(&wday) {
        return None;
    }
    Some(RuleDate {
        month,
        week,
        wday,
        time,
    })
}

// ---- the embedded zone table ----------------------------------------------

const US_EAST: &str = "EST5EDT,M3.2.0,M11.1.0";
const US_CENTRAL: &str = "CST6CDT,M3.2.0,M11.1.0";
const US_MOUNTAIN: &str = "MST7MDT,M3.2.0,M11.1.0";
const US_PACIFIC: &str = "PST8PDT,M3.2.0,M11.1.0";
const EU_CENTRAL: &str = "CET-1CEST,M3.5.0,M10.5.0/3";
const EU_EAST: &str = "EET-2EEST,M3.5.0/3,M10.5.0/4";
const AU_EAST: &str = "AEST-10AEDT,M10.1.0,M4.1.0/3";

/// `(IANA name, current POSIX rule)` — a curated set of commonly used zones.
const ZONES: &[(&str, &str)] = &[
    ("UTC", "UTC0"),
    ("Etc/UTC", "UTC0"),
    ("Etc/UCT", "UTC0"),
    ("UCT", "UTC0"),
    ("Universal", "UTC0"),
    ("Zulu", "UTC0"),
    ("Z", "UTC0"),
    ("GMT", "GMT0"),
    ("Etc/GMT", "GMT0"),
    ("Greenwich", "GMT0"),
    // Americas
    ("America/New_York", US_EAST),
    ("US/Eastern", US_EAST),
    ("EST5EDT", US_EAST),
    ("America/Detroit", US_EAST),
    ("America/Toronto", US_EAST),
    ("America/Montreal", US_EAST),
    ("America/Chicago", US_CENTRAL),
    ("US/Central", US_CENTRAL),
    ("CST6CDT", US_CENTRAL),
    ("America/Winnipeg", US_CENTRAL),
    ("America/Denver", US_MOUNTAIN),
    ("US/Mountain", US_MOUNTAIN),
    ("MST7MDT", US_MOUNTAIN),
    ("America/Edmonton", US_MOUNTAIN),
    ("America/Phoenix", "MST7"),
    ("US/Arizona", "MST7"),
    ("America/Los_Angeles", US_PACIFIC),
    ("US/Pacific", US_PACIFIC),
    ("PST8PDT", US_PACIFIC),
    ("America/Vancouver", US_PACIFIC),
    ("America/Anchorage", "AKST9AKDT,M3.2.0,M11.1.0"),
    ("Pacific/Honolulu", "HST10"),
    ("US/Hawaii", "HST10"),
    ("America/Halifax", "AST4ADT,M3.2.0,M11.1.0"),
    ("America/St_Johns", "NST3:30NDT,M3.2.0,M11.1.0"),
    ("America/Mexico_City", "CST6"),
    ("America/Bogota", "<-05>5"),
    ("America/Lima", "<-05>5"),
    ("America/Caracas", "<-04>4"),
    ("America/Santiago", "<-04>4<-03>,M9.1.6/24,M4.1.6/24"),
    ("America/Sao_Paulo", "<-03>3"),
    ("America/Argentina/Buenos_Aires", "<-03>3"),
    ("America/Buenos_Aires", "<-03>3"),
    // Europe
    ("Europe/London", "GMT0BST,M3.5.0/1,M10.5.0"),
    ("Europe/Dublin", "GMT0IST,M3.5.0/1,M10.5.0"),
    ("Europe/Lisbon", "WET0WEST,M3.5.0/1,M10.5.0"),
    ("Europe/Amsterdam", EU_CENTRAL),
    ("Europe/Berlin", EU_CENTRAL),
    ("Europe/Paris", EU_CENTRAL),
    ("Europe/Madrid", EU_CENTRAL),
    ("Europe/Rome", EU_CENTRAL),
    ("Europe/Brussels", EU_CENTRAL),
    ("Europe/Vienna", EU_CENTRAL),
    ("Europe/Zurich", EU_CENTRAL),
    ("Europe/Stockholm", EU_CENTRAL),
    ("Europe/Oslo", EU_CENTRAL),
    ("Europe/Copenhagen", EU_CENTRAL),
    ("Europe/Warsaw", EU_CENTRAL),
    ("Europe/Prague", EU_CENTRAL),
    ("Europe/Budapest", EU_CENTRAL),
    ("Europe/Belgrade", EU_CENTRAL),
    ("Europe/Luxembourg", EU_CENTRAL),
    ("CET", EU_CENTRAL),
    ("Europe/Athens", EU_EAST),
    ("Europe/Helsinki", EU_EAST),
    ("Europe/Kiev", EU_EAST),
    ("Europe/Kyiv", EU_EAST),
    ("Europe/Bucharest", EU_EAST),
    ("Europe/Sofia", EU_EAST),
    ("Europe/Riga", EU_EAST),
    ("Europe/Vilnius", EU_EAST),
    ("Europe/Tallinn", EU_EAST),
    ("EET", EU_EAST),
    ("Europe/Istanbul", "<+03>-3"),
    ("Europe/Moscow", "MSK-3"),
    // Africa
    ("Africa/Cairo", "EET-2EEST,M4.5.5/0,M10.5.4/24"),
    ("Africa/Johannesburg", "SAST-2"),
    ("Africa/Lagos", "WAT-1"),
    ("Africa/Nairobi", "EAT-3"),
    ("Africa/Accra", "GMT0"),
    // Asia
    ("Asia/Jakarta", "WIB-7"),
    ("Asia/Pontianak", "WIB-7"),
    ("Asia/Makassar", "WITA-8"),
    ("Asia/Jayapura", "WIT-9"),
    ("Asia/Singapore", "<+08>-8"),
    ("Asia/Kuala_Lumpur", "<+08>-8"),
    ("Asia/Bangkok", "<+07>-7"),
    ("Asia/Ho_Chi_Minh", "<+07>-7"),
    ("Asia/Saigon", "<+07>-7"),
    ("Asia/Manila", "PST-8"),
    ("Asia/Hong_Kong", "HKT-8"),
    ("Asia/Shanghai", "CST-8"),
    ("Asia/Taipei", "CST-8"),
    ("Asia/Tokyo", "JST-9"),
    ("Asia/Seoul", "KST-9"),
    ("Asia/Kolkata", "IST-5:30"),
    ("Asia/Calcutta", "IST-5:30"),
    ("Asia/Karachi", "PKT-5"),
    ("Asia/Dhaka", "<+06>-6"),
    ("Asia/Kathmandu", "<+0545>-5:45"),
    ("Asia/Dubai", "<+04>-4"),
    ("Asia/Riyadh", "<+03>-3"),
    ("Asia/Tehran", "<+0330>-3:30"),
    ("Asia/Jerusalem", "IST-2IDT,M3.4.4/26,M10.5.0"),
    ("Asia/Tel_Aviv", "IST-2IDT,M3.4.4/26,M10.5.0"),
    ("Asia/Kabul", "<+0430>-4:30"),
    ("Asia/Yangon", "<+0630>-6:30"),
    ("Asia/Tashkent", "<+05>-5"),
    // Oceania
    ("Australia/Sydney", AU_EAST),
    ("Australia/Melbourne", AU_EAST),
    ("Australia/Canberra", AU_EAST),
    ("Australia/Hobart", AU_EAST),
    ("Australia/Brisbane", "AEST-10"),
    ("Australia/Adelaide", "ACST-9:30ACDT,M10.1.0,M4.1.0/3"),
    ("Australia/Darwin", "ACST-9:30"),
    ("Australia/Perth", "AWST-8"),
    ("Pacific/Auckland", "NZST-12NZDT,M9.5.0,M4.1.0/3"),
    ("Pacific/Fiji", "<+12>-12"),
];

/// Pre-2007 US/Canada DST rule (1987–2006): first Sunday of April → last Sunday
/// of October. Applied as an earlier era for the zones using the current rule.
fn us_1987_rule(current: &str) -> Option<&'static str> {
    Some(match current {
        US_EAST => "EST5EDT,M4.1.0,M10.5.0",
        US_CENTRAL => "CST6CDT,M4.1.0,M10.5.0",
        US_MOUNTAIN => "MST7MDT,M4.1.0,M10.5.0",
        US_PACIFIC => "PST8PDT,M4.1.0,M10.5.0",
        "AKST9AKDT,M3.2.0,M11.1.0" => "AKST9AKDT,M4.1.0,M10.5.0",
        "AST4ADT,M3.2.0,M11.1.0" => "AST4ADT,M4.1.0,M10.5.0",
        _ => return None,
    })
}

/// Fixed-offset abbreviations accepted as zone names (`AT TIME ZONE 'EST'`).
const ABBREVS: &[(&str, i32)] = &[
    ("EST", -5 * 3600),
    ("EDT", -4 * 3600),
    ("CST", -6 * 3600),
    ("CDT", -5 * 3600),
    ("MST", -7 * 3600),
    ("MDT", -6 * 3600),
    ("PST", -8 * 3600),
    ("PDT", -7 * 3600),
    ("CEST", 2 * 3600),
    ("EEST", 3 * 3600),
    ("BST", 3600),
    ("WIB", 7 * 3600),
    ("WITA", 8 * 3600),
    ("WIT", 9 * 3600),
    ("JST", 9 * 3600),
    ("KST", 9 * 3600),
    ("IST", 5 * 3600 + 1800),
    ("AEST", 10 * 3600),
    ("AEDT", 11 * 3600),
];

/// Resolve a zone specification: an IANA name from the embedded table, a
/// fixed-offset abbreviation, `Etc/GMT±N`, or any POSIX TZ string. Names are
/// case-insensitive (as in Postgres). `None` for an unknown zone.
pub fn resolve(spec: &str) -> Option<Zone> {
    let s = spec.trim();
    if let Some((_, rule)) = ZONES.iter().find(|(n, _)| n.eq_ignore_ascii_case(s)) {
        let current = parse_posix(rule)?;
        let eras = match us_1987_rule(rule).and_then(parse_posix) {
            Some(old) => vec![(i64::MIN, old), (2007, current)],
            None => vec![(i64::MIN, current)],
        };
        return Some(simplify(eras));
    }
    if let Some((_, off)) = ABBREVS.iter().find(|(n, _)| n.eq_ignore_ascii_case(s)) {
        return Some(Zone::Fixed(*off));
    }
    // `Etc/GMT+5` is UTC−5 (POSIX sign convention, as in tzdata).
    if let Some(rest) = strip_prefix_ci(s, "Etc/GMT") {
        let off = parse_hms(rest)?;
        return Some(Zone::Fixed(-off as i32));
    }
    // A bare numeric offset string is POSIX (west-positive), as in Postgres.
    if s.starts_with(['+', '-']) || s.as_bytes().first().is_some_and(u8::is_ascii_digit) {
        let off = parse_hms(s)?;
        return Some(Zone::Fixed(-off as i32));
    }
    parse_posix(s).map(|p| simplify(vec![(i64::MIN, p)]))
}

fn strip_prefix_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    let head = s.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| &s[prefix.len()..])
}

/// A DST-free single-era rule collapses to a fixed offset.
fn simplify(eras: Vec<(i64, Posix)>) -> Zone {
    if eras.len() == 1 && eras[0].1.dst.is_none() {
        return Zone::Fixed(eras[0].1.std);
    }
    Zone::Rules(Arc::new(eras))
}

/// The POSIX spelling of a fixed ISO (east-positive) offset — what
/// `SHOW timezone` reports after `SET TIME ZONE 7` (`<+07>-07`), as in Postgres.
pub fn posix_for_iso_offset(secs: i64) -> String {
    let sign = if secs < 0 { '-' } else { '+' };
    let inv = if secs < 0 { '+' } else { '-' };
    let a = secs.abs();
    let (h, m, s) = (a / 3600, (a % 3600) / 60, a % 60);
    let mut abbr = format!("{h:02}");
    let mut off = format!("{h:02}");
    if m != 0 || s != 0 {
        abbr.push_str(&format!("{m:02}"));
        off.push_str(&format!(":{m:02}"));
    }
    if s != 0 {
        abbr.push_str(&format!("{s:02}"));
        off.push_str(&format!(":{s:02}"));
    }
    format!("<{sign}{abbr}>{inv}{off}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datetime::parse_epoch_secs;

    fn at(s: &str) -> i64 {
        parse_epoch_secs(s).unwrap()
    }

    #[test]
    fn new_york_dst_and_2007_era() {
        let z = resolve("America/New_York").unwrap();
        assert_eq!(z.offset_at(at("2024-01-15 12:00:00")), -5 * 3600);
        assert_eq!(z.offset_at(at("2024-07-15 12:00:00")), -4 * 3600);
        // 2024 spring-forward: 2024-03-10 07:00 UTC.
        assert_eq!(z.offset_at(at("2024-03-10 06:59:59")), -5 * 3600);
        assert_eq!(z.offset_at(at("2024-03-10 07:00:00")), -4 * 3600);
        // Pre-2007 rule: DST had not started on 2006-03-20.
        assert_eq!(z.offset_at(at("2006-03-20 12:00:00")), -5 * 3600);
        assert_eq!(z.offset_at(at("2006-04-03 12:00:00")), -4 * 3600);
    }

    #[test]
    fn amsterdam_jakarta_sydney() {
        let ams = resolve("europe/amsterdam").unwrap();
        assert_eq!(ams.offset_at(at("2024-03-31 00:59:59")), 3600);
        assert_eq!(ams.offset_at(at("2024-03-31 01:00:00")), 7200);
        assert_eq!(ams.offset_at(at("2024-10-27 01:00:00")), 3600);
        let jkt = resolve("Asia/Jakarta").unwrap();
        assert!(matches!(jkt, Zone::Fixed(25200)));
        let syd = resolve("Australia/Sydney").unwrap();
        assert_eq!(syd.offset_at(at("2024-01-15 00:00:00")), 11 * 3600);
        assert_eq!(syd.offset_at(at("2024-07-15 00:00:00")), 10 * 3600);
    }

    #[test]
    fn local_to_utc_gap_and_overlap() {
        let z = resolve("America/New_York").unwrap();
        // Gap 02:30 on 2024-03-10 → pre-transition offset (EST) → 07:30 UTC.
        assert_eq!(
            z.local_to_utc(at("2024-03-10 02:30:00")),
            at("2024-03-10 07:30:00")
        );
        // Overlap 01:30 on 2024-11-03 → post-transition (EST) → 06:30 UTC.
        assert_eq!(
            z.local_to_utc(at("2024-11-03 01:30:00")),
            at("2024-11-03 06:30:00")
        );
        assert_eq!(
            z.local_to_utc(at("2024-07-01 12:00:00")),
            at("2024-07-01 16:00:00")
        );
    }

    #[test]
    fn posix_offsets_are_west_positive() {
        assert!(matches!(resolve("+07"), Some(Zone::Fixed(-25200))));
        assert!(matches!(resolve("UTC+3"), Some(Zone::Fixed(-10800))));
        assert!(matches!(resolve("Etc/GMT-7"), Some(Zone::Fixed(25200))));
        assert!(resolve("Mars/Olympus").is_none());
        assert_eq!(posix_for_iso_offset(7 * 3600), "<+07>-07");
        assert_eq!(posix_for_iso_offset(-(5 * 3600 + 1800)), "<-0530>+05:30");
    }
}
