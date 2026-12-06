//! Native date/time types (#137): `date`, `time`, `timestamp`, `timestamptz`
//! and `interval`, with Postgres representation and semantics.
//!
//! Representation (Postgres' own): timestamps are `i64` microseconds since
//! `2000-01-01 00:00:00` — a `timestamp` holds that *wall-clock* value, a
//! `timestamptz` the UTC instant; a `date` is `i32` days since `2000-01-01`; a
//! `time` is microseconds since midnight; an `interval` is the
//! `(months, days, microseconds)` triple, so `'2024-01-31' + interval '1 month'`
//! is `2024-02-29` (month arithmetic clamps the day, as in Postgres).
//!
//! Text input is ISO-8601 (offsets, `T`/space separators, fractional seconds,
//! named zones, `infinity`/`now`/`today` specials); text output is Postgres'
//! `DateStyle = ISO` / `IntervalStyle = postgres` form, so a logical dump
//! round-trips into stock Postgres. The session `TimeZone` (see [`install`])
//! governs `timestamptz` output, `AT TIME ZONE`, `date_trunc` and calendar
//! arithmetic on `timestamptz`; zones come from [`crate::tz`] (no file I/O).
//!
//! The text/epoch function library of stage 6C ([`crate::datetime`]) is
//! untouched: those functions keep working over `TEXT`/integer columns.

use std::cell::{Cell, RefCell};
use std::cmp::Ordering;

use crate::datetime::{civil_from_days, days_from_civil};
use crate::decimal::Decimal;
use crate::error::{EngineError, Result};
use crate::sql::BinOp;
use crate::tz::{self, Zone};
use crate::value::Value;

pub const USECS_PER_SEC: i64 = 1_000_000;
pub const USECS_PER_MIN: i64 = 60 * USECS_PER_SEC;
pub const USECS_PER_HOUR: i64 = 60 * USECS_PER_MIN;
pub const USECS_PER_DAY: i64 = 24 * USECS_PER_HOUR;
/// Days from the Unix epoch (1970-01-01) to the Postgres epoch (2000-01-01).
const PG_EPOCH_DAYS: i64 = 10_957;
const PG_EPOCH_SECS: i64 = PG_EPOCH_DAYS * 86_400;
/// `infinity` / `-infinity` sentinels (Postgres uses the same extremes).
pub const TS_INFINITY: i64 = i64::MAX;
pub const TS_NEG_INFINITY: i64 = i64::MIN;
pub const DATE_INFINITY: i32 = i32::MAX;
pub const DATE_NEG_INFINITY: i32 = i32::MIN;

/// Which temporal type a column / value has.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TemporalKind {
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Interval,
}

impl TemporalKind {
    /// WAL sub-tag (additive with #137).
    pub fn tag(self) -> u8 {
        match self {
            TemporalKind::Date => 0,
            TemporalKind::Time => 1,
            TemporalKind::Timestamp => 2,
            TemporalKind::TimestampTz => 3,
            TemporalKind::Interval => 4,
        }
    }

    pub fn from_tag(t: u8) -> Option<TemporalKind> {
        Some(match t {
            0 => TemporalKind::Date,
            1 => TemporalKind::Time,
            2 => TemporalKind::Timestamp,
            3 => TemporalKind::TimestampTz,
            4 => TemporalKind::Interval,
            _ => return None,
        })
    }

    /// The short SQL spelling (`schema dump`, catalogs): re-parseable by both
    /// this engine and Postgres.
    pub fn sql_name(self) -> &'static str {
        match self {
            TemporalKind::Date => "date",
            TemporalKind::Time => "time",
            TemporalKind::Timestamp => "timestamp",
            TemporalKind::TimestampTz => "timestamptz",
            TemporalKind::Interval => "interval",
        }
    }

    /// Postgres' `format_type` spelling (error messages, `information_schema`).
    pub fn pg_name(self) -> &'static str {
        match self {
            TemporalKind::Date => "date",
            TemporalKind::Time => "time without time zone",
            TemporalKind::Timestamp => "timestamp without time zone",
            TemporalKind::TimestampTz => "timestamp with time zone",
            TemporalKind::Interval => "interval",
        }
    }

    /// Map a SQL type name (already upper-cased, typmod stripped, internal
    /// whitespace collapsed) to a temporal kind. Exact spellings only, so
    /// `DATETIME` (SQLite text affinity) and `UPDATED_AT`-style words are not
    /// captured.
    pub fn from_type_name(n: &str) -> Option<TemporalKind> {
        Some(match n {
            "DATE" => TemporalKind::Date,
            "TIME" | "TIME WITHOUT TIME ZONE" => TemporalKind::Time,
            "TIMESTAMP" | "TIMESTAMP WITHOUT TIME ZONE" => TemporalKind::Timestamp,
            "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => TemporalKind::TimestampTz,
            "INTERVAL" => TemporalKind::Interval,
            _ => return None,
        })
    }
}

/// An interval: months, days and microseconds kept apart (Postgres semantics —
/// a month is not a fixed number of days, a day not always 24 hours).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Interval {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

impl Interval {
    /// The comparison key: months as 30 days, days as 24 hours (Postgres'
    /// `interval_cmp`), so `'1 mon' = '30 days'`.
    pub fn span(&self) -> i128 {
        (self.months as i128 * 30 + self.days as i128) * USECS_PER_DAY as i128 + self.micros as i128
    }

    fn neg(self) -> Result<Interval> {
        Ok(Interval {
            months: self.months.checked_neg().ok_or_else(interval_range)?,
            days: self.days.checked_neg().ok_or_else(interval_range)?,
            micros: self.micros.checked_neg().ok_or_else(interval_range)?,
        })
    }

    fn add(self, o: Interval) -> Result<Interval> {
        Ok(Interval {
            months: self
                .months
                .checked_add(o.months)
                .ok_or_else(interval_range)?,
            days: self.days.checked_add(o.days).ok_or_else(interval_range)?,
            micros: self
                .micros
                .checked_add(o.micros)
                .ok_or_else(interval_range)?,
        })
    }
}

/// A native date/time value. `TimestampTz` carries an optional *display*
/// offset stamped when a result leaves the engine (see [`stamp_result`]) so
/// rendering after the statement still honours the session `TimeZone`; it never
/// takes part in comparison, hashing or storage.
#[derive(Clone, Copy, Debug)]
pub enum Temporal {
    Date(i32),
    Time(i64),
    Timestamp(i64),
    TimestampTz(i64, Option<i32>),
    Interval(Interval),
}

impl Temporal {
    pub fn kind(&self) -> TemporalKind {
        match self {
            Temporal::Date(_) => TemporalKind::Date,
            Temporal::Time(_) => TemporalKind::Time,
            Temporal::Timestamp(_) => TemporalKind::Timestamp,
            Temporal::TimestampTz(..) => TemporalKind::TimestampTz,
            Temporal::Interval(_) => TemporalKind::Interval,
        }
    }

    /// `typeof()` / diagnostics name.
    pub fn type_name(&self) -> &'static str {
        match self.kind() {
            TemporalKind::Date => "DATE",
            TemporalKind::Time => "TIME",
            TemporalKind::Timestamp => "TIMESTAMP",
            TemporalKind::TimestampTz => "TIMESTAMPTZ",
            TemporalKind::Interval => "INTERVAL",
        }
    }

    /// Postgres text output. A `timestamptz` uses its stamped display offset,
    /// else the session zone installed on this thread (UTC by default).
    pub fn render(&self) -> String {
        match *self {
            Temporal::Date(d) => fmt_date(d),
            Temporal::Time(t) => fmt_time(t),
            Temporal::Timestamp(t) => fmt_timestamp(t),
            Temporal::TimestampTz(t, stamp) => {
                let off = stamp.unwrap_or_else(|| session_offset(t));
                fmt_timestamptz(t, off)
            }
            Temporal::Interval(i) => fmt_interval(i),
        }
    }

    /// Postgres' JSON rendering (`to_json`): ISO-8601 with a `T` separator and
    /// a `+HH:MM` offset for `timestamptz`.
    pub fn json_text(&self) -> String {
        match *self {
            Temporal::Timestamp(t) if is_finite_ts(t) => fmt_timestamp(t).replacen(' ', "T", 1),
            Temporal::TimestampTz(t, stamp) if is_finite_ts(t) => {
                let off = stamp.unwrap_or_else(|| session_offset(t));
                let mut s = fmt_timestamptz(t, off).replacen(' ', "T", 1);
                if !s.ends_with(" BC") && off % 3600 == 0 {
                    s.push_str(":00");
                }
                s
            }
            _ => self.render(),
        }
    }

    /// Truthiness: every non-NULL temporal is true (Postgres has no cast).
    pub fn is_zero(&self) -> bool {
        matches!(self, Temporal::Interval(i) if i.span() == 0)
    }

    /// A stable grouping / DISTINCT / uniqueness key consistent with equality.
    pub fn key(&self) -> String {
        match *self {
            Temporal::Date(d) => format!("Dd{d}"),
            Temporal::Time(t) => format!("Dt{t}"),
            Temporal::Timestamp(t) => format!("Ds{t}"),
            Temporal::TimestampTz(t, _) => format!("Dz{t}"),
            Temporal::Interval(i) => format!("Di{}", i.span()),
        }
    }

    /// Seconds since the Unix epoch (UTC), for the stage-6C text/epoch helpers
    /// (`datetime()`, `strftime()`, `unixepoch()`) applied to a native value. A
    /// `timestamp`/`date` is read as UTC wall time, matching that library.
    pub fn unix_secs(&self) -> Option<i64> {
        match *self {
            Temporal::Date(d) if is_finite_date(d) => Some((d as i64 + PG_EPOCH_DAYS) * 86_400),
            Temporal::Timestamp(t) | Temporal::TimestampTz(t, _) if is_finite_ts(t) => {
                Some(t.div_euclid(USECS_PER_SEC) + PG_EPOCH_SECS)
            }
            _ => None,
        }
    }
}

impl PartialEq for Temporal {
    fn eq(&self, other: &Self) -> bool {
        cmp_temporal(self, other) == Some(Ordering::Equal)
    }
}

// ---- session context (time zone + statement clock) -------------------------

thread_local! {
    /// The executing connection's `TimeZone`, installed per statement.
    static SESSION_ZONE: RefCell<Zone> = const { RefCell::new(Zone::Fixed(0)) };
    /// The statement's start time (`now()` is stable within a statement).
    static STMT_NOW: Cell<i64> = const { Cell::new(i64::MIN) };
}

/// Install the session zone for the statement about to run on this thread and
/// pin `now()` to the statement start (called from `exec::install_session`).
pub fn install(zone: &Zone) {
    SESSION_ZONE.with(|z| *z.borrow_mut() = zone.clone());
    STMT_NOW.with(|n| n.set(clock_now()));
}

fn session_zone() -> Zone {
    SESSION_ZONE.with(|z| z.borrow().clone())
}

fn session_offset(utc: i64) -> i32 {
    if !is_finite_ts(utc) {
        return 0;
    }
    SESSION_ZONE.with(|z| z.borrow().offset_at(unix_of(utc)))
}

/// Wall-clock now, Postgres microseconds (UTC).
fn clock_now() -> i64 {
    let d = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    d.as_micros() as i64 - PG_EPOCH_SECS * USECS_PER_SEC
}

/// `now()` — the current statement's start time.
fn stmt_now() -> i64 {
    let n = STMT_NOW.with(|n| n.get());
    if n == i64::MIN {
        clock_now()
    } else {
        n
    }
}

/// Stamp every `timestamptz` in a finished result with the session's display
/// offset, and refine a column reported as `TEXT` to the temporal kind every
/// one of its non-NULL values shares (so the wire layer advertises the right
/// OID for computed expressions like `now()` or `ts + interval '1 day'`).
pub fn stamp_result(types: &mut [crate::value::ColumnType], rows: &mut [Vec<Value>]) {
    use crate::value::ColumnType;
    let zone = session_zone();
    let mut kinds: Vec<Option<Option<TemporalKind>>> = vec![None; types.len()];
    for row in rows.iter_mut() {
        for (c, v) in row.iter_mut().enumerate() {
            if let Value::Temporal(Temporal::TimestampTz(t, stamp)) = v {
                if is_finite_ts(*t) {
                    *stamp = Some(zone.offset_at(unix_of(*t)));
                }
            }
            let Some(slot) = kinds.get_mut(c) else {
                continue;
            };
            match v {
                Value::Null => {}
                Value::Temporal(t) => match slot {
                    None => *slot = Some(Some(t.kind())),
                    Some(Some(k)) if *k == t.kind() => {}
                    _ => *slot = Some(None),
                },
                _ => *slot = Some(None),
            }
        }
    }
    for (ty, k) in types.iter_mut().zip(kinds) {
        if let (ColumnType::Text, Some(Some(kind))) = (*ty, k) {
            *ty = ColumnType::Temporal(kind);
        }
    }
}

// ---- conversions -------------------------------------------------------------

fn unix_of(pg_us: i64) -> i64 {
    pg_us.div_euclid(USECS_PER_SEC) + PG_EPOCH_SECS
}

pub fn is_finite_ts(t: i64) -> bool {
    t != TS_INFINITY && t != TS_NEG_INFINITY
}

pub fn is_finite_date(d: i32) -> bool {
    d != DATE_INFINITY && d != DATE_NEG_INFINITY
}

fn ts_range() -> EngineError {
    EngineError::sql("timestamp out of range")
}

fn interval_range() -> EngineError {
    EngineError::sql("interval out of range")
}

/// UTC instant → wall clock in `zone`.
fn to_local(zone: &Zone, utc: i64) -> i64 {
    if !is_finite_ts(utc) {
        return utc;
    }
    utc + zone.offset_at(unix_of(utc)) as i64 * USECS_PER_SEC
}

/// Wall clock in `zone` → UTC instant (Postgres' gap/overlap resolution).
fn to_utc(zone: &Zone, local: i64) -> i64 {
    if !is_finite_ts(local) {
        return local;
    }
    let secs = local.div_euclid(USECS_PER_SEC);
    let frac = local.rem_euclid(USECS_PER_SEC);
    (zone.local_to_utc(secs + PG_EPOCH_SECS) - PG_EPOCH_SECS) * USECS_PER_SEC + frac
}

fn date_to_ts(d: i32) -> i64 {
    match d {
        DATE_INFINITY => TS_INFINITY,
        DATE_NEG_INFINITY => TS_NEG_INFINITY,
        d => d as i64 * USECS_PER_DAY,
    }
}

fn ts_to_date(t: i64) -> Result<i32> {
    match t {
        TS_INFINITY => Ok(DATE_INFINITY),
        TS_NEG_INFINITY => Ok(DATE_NEG_INFINITY),
        t => i32::try_from(t.div_euclid(USECS_PER_DAY))
            .map_err(|_| EngineError::sql("date out of range")),
    }
}

/// Convert a temporal value to another temporal kind (explicit cast / column
/// assignment). Timestamp ⇄ timestamptz conversions use the session zone.
pub fn convert(t: Temporal, to: TemporalKind) -> Result<Temporal> {
    use TemporalKind as K;
    let zone = || session_zone();
    Ok(match (t, to) {
        (t, k) if t.kind() == k => match t {
            Temporal::TimestampTz(v, _) => Temporal::TimestampTz(v, None),
            other => other,
        },
        (Temporal::Date(d), K::Timestamp) => Temporal::Timestamp(date_to_ts(d)),
        (Temporal::Date(d), K::TimestampTz) => {
            Temporal::TimestampTz(to_utc(&zone(), date_to_ts(d)), None)
        }
        (Temporal::Timestamp(t), K::Date) => Temporal::Date(ts_to_date(t)?),
        (Temporal::Timestamp(t), K::TimestampTz) => Temporal::TimestampTz(to_utc(&zone(), t), None),
        (Temporal::Timestamp(t), K::Time) if is_finite_ts(t) => {
            Temporal::Time(t.rem_euclid(USECS_PER_DAY))
        }
        (Temporal::TimestampTz(t, _), K::Timestamp) => Temporal::Timestamp(to_local(&zone(), t)),
        (Temporal::TimestampTz(t, _), K::Date) => Temporal::Date(ts_to_date(to_local(&zone(), t))?),
        (Temporal::TimestampTz(t, _), K::Time) if is_finite_ts(t) => {
            Temporal::Time(to_local(&zone(), t).rem_euclid(USECS_PER_DAY))
        }
        (Temporal::Time(t), K::Interval) => Temporal::Interval(Interval {
            months: 0,
            days: 0,
            micros: t,
        }),
        (Temporal::Interval(i), K::Time) => Temporal::Time(i.micros.rem_euclid(USECS_PER_DAY)),
        (t, k) => {
            return Err(EngineError::sql(format!(
                "cannot cast type {} to {}",
                t.kind().pg_name(),
                k.pg_name()
            )))
        }
    })
}

/// Coerce a value to a temporal kind: text parses (ISO-8601), another temporal
/// converts, NULL stays NULL. Anything else is a type error.
pub fn coerce(kind: TemporalKind, v: Value) -> Result<Value> {
    match v {
        Value::Null => Ok(Value::Null),
        Value::Text(s) => parse_as(kind, &s).map(Value::Temporal),
        Value::Temporal(t) => convert(t, kind).map(Value::Temporal),
        other => Err(EngineError::sql(format!(
            "cannot cast type {} to {}",
            other.type_name().to_ascii_lowercase(),
            kind.pg_name()
        ))),
    }
}

/// Parse text as the given temporal kind.
pub fn parse_as(kind: TemporalKind, s: &str) -> Result<Temporal> {
    match kind {
        TemporalKind::Date => parse_date(s).map(Temporal::Date),
        TemporalKind::Time => parse_time(s).map(Temporal::Time),
        TemporalKind::Timestamp => parse_timestamp(s).map(Temporal::Timestamp),
        TemporalKind::TimestampTz => {
            parse_timestamptz(s, &session_zone()).map(|t| Temporal::TimestampTz(t, None))
        }
        TemporalKind::Interval => parse_interval(s).map(Temporal::Interval),
    }
}

// ---- parsing -------------------------------------------------------------------

fn bad_input(kind: TemporalKind, s: &str) -> EngineError {
    EngineError::sql(format!(
        "invalid input syntax for type {}: \"{s}\"",
        kind.pg_name()
    ))
}

fn out_of_range(s: &str) -> EngineError {
    EngineError::sql(format!("date/time field value out of range: \"{s}\""))
}

/// Broken-down datetime text.
#[derive(Default)]
struct DtParts {
    /// Unix days of the date part.
    days: Option<i64>,
    /// Microseconds since midnight.
    time: Option<i64>,
    /// Explicit offset, seconds east of UTC.
    offset: Option<i64>,
    /// An explicit named zone (`… America/New_York`).
    zone: Option<Zone>,
}

enum Special {
    Infinity,
    NegInfinity,
    /// A relative day: `today` (0), `tomorrow` (1), `yesterday` (-1), in the zone.
    Day(i64),
    Now,
    Epoch,
}

fn special(s: &str) -> Option<Special> {
    Some(match s.to_ascii_lowercase().as_str() {
        "infinity" | "+infinity" => Special::Infinity,
        "-infinity" => Special::NegInfinity,
        "today" => Special::Day(0),
        "tomorrow" => Special::Day(1),
        "yesterday" => Special::Day(-1),
        "now" => Special::Now,
        "epoch" => Special::Epoch,
        _ => return None,
    })
}

fn days_in_month(y: i64, m: i64) -> i64 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 => 29,
        _ => 28,
    }
}

/// `YYYY-MM-DD` (also `YYYY/MM/DD`) → unix days; `Ok(None)` if `s` is not
/// date-shaped, `Err` if it is but out of range.
fn parse_ymd(s: &str) -> std::result::Result<Option<i64>, ()> {
    let mut it = s.split(['-', '/']);
    let (Some(y), Some(m), Some(d), None) = (it.next(), it.next(), it.next(), it.next()) else {
        return Ok(None);
    };
    let digits = |t: &str| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit());
    if !digits(y) || !digits(m) || !digits(d) || y.len() < 3 {
        return Ok(None);
    }
    let (y, m, d): (i64, i64, i64) = (
        y.parse().map_err(|_| ())?,
        m.parse().map_err(|_| ())?,
        d.parse().map_err(|_| ())?,
    );
    if !(1..=12).contains(&m) || d < 1 || d > days_in_month(y, m) || y > 294_276 {
        return Err(());
    }
    Ok(Some(days_from_civil(y, m, d)))
}

/// `HH:MM[:SS[.ffffff]]` → microseconds since midnight. `Ok(None)` if not
/// time-shaped; `Err` if out of range.
fn parse_hms_us(s: &str) -> std::result::Result<Option<i64>, ()> {
    if !s.contains(':')
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b':' || b == b'.')
    {
        return Ok(None);
    }
    let (main, frac) = match s.split_once('.') {
        Some((m, f)) => (m, Some(f)),
        None => (s, None),
    };
    let mut it = main.split(':');
    let h: i64 = it.next().ok_or(())?.parse().map_err(|_| ())?;
    let m: i64 = it.next().ok_or(())?.parse().map_err(|_| ())?;
    let sec: i64 = match it.next() {
        Some(t) => t.parse().map_err(|_| ())?,
        None => 0,
    };
    if it.next().is_some() || m > 59 || sec > 60 || h > 24 {
        return Err(());
    }
    let us = frac.map_or(Ok(0), parse_frac_us)?;
    let total = ((h * 60 + m) * 60 + sec) * USECS_PER_SEC + us;
    if total > USECS_PER_DAY {
        return Err(());
    }
    Ok(Some(total))
}

/// Fractional-second digits → microseconds, rounded half up past 6 digits.
fn parse_frac_us(f: &str) -> std::result::Result<i64, ()> {
    if f.is_empty() {
        return Ok(0);
    }
    if !f.bytes().all(|b| b.is_ascii_digit()) {
        return Err(());
    }
    let mut digits: Vec<i64> = f.bytes().map(|b| (b - b'0') as i64).collect();
    digits.resize(7.max(digits.len()), 0);
    let mut us = digits[..6].iter().fold(0, |a, d| a * 10 + d);
    if digits[6] >= 5 {
        us += 1;
    }
    Ok(us)
}

/// An ISO offset `±HH[:MM[:SS]]` / `±HHMM` → seconds east of UTC.
fn parse_iso_offset(s: &str) -> Option<i64> {
    let (neg, body) = match s.as_bytes().first()? {
        b'+' => (false, &s[1..]),
        b'-' => (true, &s[1..]),
        _ => return None,
    };
    let (h, m, sec) = if body.contains(':') {
        let mut it = body.split(':');
        let h = it.next()?.parse::<i64>().ok()?;
        let m = it.next().map_or(Some(0), |t| t.parse().ok())?;
        let sec = it.next().map_or(Some(0), |t| t.parse().ok())?;
        (h, m, sec)
    } else if body.bytes().all(|b| b.is_ascii_digit()) {
        match body.len() {
            1 | 2 => (body.parse().ok()?, 0, 0),
            4 => (body[..2].parse().ok()?, body[2..].parse().ok()?, 0),
            6 => (
                body[..2].parse().ok()?,
                body[2..4].parse().ok()?,
                body[4..].parse().ok()?,
            ),
            _ => return None,
        }
    } else {
        return None;
    };
    if h > 15 || m > 59 || sec > 59 {
        return None;
    }
    let v = h * 3600 + m * 60 + sec;
    Some(if neg { -v } else { v })
}

/// Split `s` into date / time / zone parts. `Err(true)` = malformed syntax,
/// `Err(false)` = a field out of range.
fn parse_parts(s: &str) -> std::result::Result<DtParts, bool> {
    let mut out = DtParts::default();
    let s = s.trim();
    // Tokens: split on whitespace, and on a `T` between the date and the time.
    let mut toks: Vec<&str> = Vec::new();
    for t in s.split_whitespace() {
        match t.find(['T', 't']) {
            Some(i) if i >= 8 && parse_ymd(&t[..i]).ok().flatten().is_some() => {
                toks.push(&t[..i]);
                toks.push(&t[i + 1..]);
            }
            _ => toks.push(t),
        }
    }
    let mut i = 0;
    if let Some(t) = toks.first() {
        match parse_ymd(t) {
            Ok(Some(d)) => {
                out.days = Some(d);
                i = 1;
            }
            Ok(None) => {}
            Err(()) => return Err(false),
        }
    }
    while i < toks.len() {
        let t = toks[i];
        i += 1;
        if out.time.is_none() {
            // The time may carry a glued offset: `12:00:00+07`, `12:00Z`.
            let cut = t.find(['+', '-', 'Z', 'z']).unwrap_or(t.len());
            match parse_hms_us(&t[..cut]) {
                Ok(Some(us)) => {
                    out.time = Some(us);
                    let rest = &t[cut..];
                    if !rest.is_empty() {
                        out.offset = Some(zone_suffix(rest).ok_or(true)?);
                    }
                    continue;
                }
                Ok(None) => {}
                Err(()) => return Err(false),
            }
        }
        if out.offset.is_some() || out.zone.is_some() {
            return Err(true);
        }
        if let Some(o) = zone_suffix(t) {
            out.offset = Some(o);
        } else if t.eq_ignore_ascii_case("utc") || t.eq_ignore_ascii_case("gmt") {
            out.offset = Some(0);
        } else if let Some(z) = t
            .bytes()
            .next()
            .filter(u8::is_ascii_alphabetic)
            .and_then(|_| tz::resolve(t))
        {
            out.zone = Some(z);
        } else {
            return Err(true);
        }
    }
    if out.days.is_none() && out.time.is_none() {
        return Err(true);
    }
    Ok(out)
}

fn zone_suffix(t: &str) -> Option<i64> {
    if t.eq_ignore_ascii_case("z") {
        Some(0)
    } else {
        parse_iso_offset(t)
    }
}

pub fn parse_date(s: &str) -> Result<i32> {
    let k = TemporalKind::Date;
    if let Some(sp) = special(s.trim()) {
        return Ok(match sp {
            Special::Infinity => DATE_INFINITY,
            Special::NegInfinity => DATE_NEG_INFINITY,
            Special::Epoch => -(PG_EPOCH_DAYS as i32),
            Special::Now => ts_to_date(to_local(&session_zone(), stmt_now()))?,
            Special::Day(n) => ts_to_date(to_local(&session_zone(), stmt_now()))? + n as i32,
        });
    }
    let p = parse_parts(s).map_err(|syn| {
        if syn {
            bad_input(k, s)
        } else {
            out_of_range(s)
        }
    })?;
    let days = p.days.ok_or_else(|| bad_input(k, s))?;
    i32::try_from(days - PG_EPOCH_DAYS).map_err(|_| out_of_range(s))
}

pub fn parse_time(s: &str) -> Result<i64> {
    let k = TemporalKind::Time;
    let t = s.trim();
    if t.eq_ignore_ascii_case("allballs") {
        return Ok(0);
    }
    if let Some(Special::Now) = special(t) {
        return Ok(to_local(&session_zone(), stmt_now()).rem_euclid(USECS_PER_DAY));
    }
    let p = parse_parts(s).map_err(|syn| {
        if syn {
            bad_input(k, s)
        } else {
            out_of_range(s)
        }
    })?;
    p.time.ok_or_else(|| bad_input(k, s))
}

/// `timestamp` input: wall clock; an explicit offset/zone is ignored (Postgres).
pub fn parse_timestamp(s: &str) -> Result<i64> {
    let k = TemporalKind::Timestamp;
    if let Some(sp) = special(s.trim()) {
        return Ok(special_ts(sp, &session_zone(), true));
    }
    let p = parse_parts(s).map_err(|syn| {
        if syn {
            bad_input(k, s)
        } else {
            out_of_range(s)
        }
    })?;
    let days = p.days.ok_or_else(|| bad_input(k, s))?;
    Ok((days - PG_EPOCH_DAYS) * USECS_PER_DAY + p.time.unwrap_or(0))
}

/// `timestamptz` input: an explicit offset or zone wins, else `zone` (session).
pub fn parse_timestamptz(s: &str, zone: &Zone) -> Result<i64> {
    let k = TemporalKind::TimestampTz;
    if let Some(sp) = special(s.trim()) {
        return Ok(special_ts(sp, zone, false));
    }
    let p = parse_parts(s).map_err(|syn| {
        if syn {
            bad_input(k, s)
        } else {
            out_of_range(s)
        }
    })?;
    let days = p.days.ok_or_else(|| bad_input(k, s))?;
    let local = (days - PG_EPOCH_DAYS) * USECS_PER_DAY + p.time.unwrap_or(0);
    Ok(match (p.offset, p.zone) {
        (Some(off), _) => local - off * USECS_PER_SEC,
        (None, Some(z)) => to_utc(&z, local),
        (None, None) => to_utc(zone, local),
    })
}

/// A special timestamp word, as wall clock (`local`) or UTC instant.
fn special_ts(sp: Special, zone: &Zone, local: bool) -> i64 {
    let now = stmt_now();
    match sp {
        Special::Infinity => TS_INFINITY,
        Special::NegInfinity => TS_NEG_INFINITY,
        Special::Epoch => -PG_EPOCH_SECS * USECS_PER_SEC,
        Special::Now if local => to_local(zone, now),
        Special::Now => now,
        Special::Day(n) => {
            let midnight =
                to_local(zone, now).div_euclid(USECS_PER_DAY) * USECS_PER_DAY + n * USECS_PER_DAY;
            if local {
                midnight
            } else {
                to_utc(zone, midnight)
            }
        }
    }
}

/// Parse interval text: Postgres verbose (`1 year 2 mons 3 days 04:05:06`,
/// `30 days`, `-6 hours`, `1.5 hours`, `2 weeks ago`, `@ 1 day`), ISO-8601
/// (`P1Y2M3DT4H5M6S`), and SQL-standard (`1-2`, `3 04:05:06`) forms.
pub fn parse_interval(s: &str) -> Result<Interval> {
    let bad = || bad_input(TemporalKind::Interval, s);
    let t = s.trim();
    if let Some(iso) = t.strip_prefix(['P', 'p']) {
        return parse_iso_interval(iso).ok_or_else(bad);
    }
    let mut acc = IvAcc::default();
    let mut toks: Vec<String> = Vec::new();
    for raw in t.trim_start_matches('@').split_whitespace() {
        // Split a glued `30days` / `1h` into number + unit.
        let split = raw
            .char_indices()
            .find(|(i, c)| *i > 0 && c.is_ascii_alphabetic())
            .map(|(i, _)| i);
        match split {
            Some(i) if raw[..i].parse::<f64>().is_ok() => {
                toks.push(raw[..i].to_string());
                toks.push(raw[i..].to_string());
            }
            _ => toks.push(raw.to_string()),
        }
    }
    let mut ago = false;
    let mut i = 0;
    let mut any = false;
    while i < toks.len() {
        let tok = toks[i].as_str();
        i += 1;
        if tok.eq_ignore_ascii_case("ago") {
            ago = true;
            continue;
        }
        if tok.contains(':') {
            acc.micros += parse_signed_hms(tok).ok_or_else(bad)? as f64;
            any = true;
            continue;
        }
        if let Some((y, m)) = year_month(tok) {
            acc.months += (y * 12 + m) as f64;
            any = true;
            continue;
        }
        let n: f64 = tok.parse().map_err(|_| bad())?;
        any = true;
        match toks.get(i).map(|u| u.to_ascii_lowercase()) {
            Some(u) if unit_scale(&u).is_some() => {
                i += 1;
                acc.add(n, unit_scale(&u).unwrap());
            }
            // `3 04:05:06` — a number before a time is days.
            Some(u) if u.contains(':') => acc.add(n, Unit::Days(1.0)),
            // A bare number is seconds.
            _ => acc.add(n, Unit::Micros(USECS_PER_SEC as f64)),
        }
    }
    if !any {
        return Err(bad());
    }
    let ivl = acc.finish().ok_or_else(interval_range)?;
    if ago {
        ivl.neg()
    } else {
        Ok(ivl)
    }
}

#[derive(Clone, Copy)]
enum Unit {
    Months(f64),
    Days(f64),
    Micros(f64),
}

fn unit_scale(u: &str) -> Option<Unit> {
    Some(match u {
        "millennium" | "millennia" | "millenniums" | "mil" | "mils" => Unit::Months(12_000.0),
        "century" | "centuries" | "c" => Unit::Months(1_200.0),
        "decade" | "decades" | "dec" | "decs" => Unit::Months(120.0),
        "year" | "years" | "y" | "yr" | "yrs" => Unit::Months(12.0),
        "month" | "months" | "mon" | "mons" => Unit::Months(1.0),
        "week" | "weeks" | "w" => Unit::Days(7.0),
        "day" | "days" | "d" => Unit::Days(1.0),
        "hour" | "hours" | "h" | "hr" | "hrs" => Unit::Micros(USECS_PER_HOUR as f64),
        "minute" | "minutes" | "m" | "min" | "mins" => Unit::Micros(USECS_PER_MIN as f64),
        "second" | "seconds" | "s" | "sec" | "secs" => Unit::Micros(USECS_PER_SEC as f64),
        "millisecond" | "milliseconds" | "ms" | "msec" | "msecs" => Unit::Micros(1_000.0),
        "microsecond" | "microseconds" | "us" | "usec" | "usecs" => Unit::Micros(1.0),
        _ => return None,
    })
}

/// Interval field accumulator with Postgres' fractional cascade: a fractional
/// year rounds to months; a fractional month spills into days (30/month); a
/// fractional day spills into time.
#[derive(Default)]
struct IvAcc {
    months: f64,
    days: f64,
    micros: f64,
}

impl IvAcc {
    fn add(&mut self, n: f64, unit: Unit) {
        match unit {
            Unit::Months(k) if k >= 12.0 => self.months += (n * k).round(),
            Unit::Months(k) => {
                let m = n * k;
                self.months += m.trunc();
                self.add(m.fract() * 30.0, Unit::Days(1.0));
            }
            Unit::Days(k) => {
                let d = n * k;
                self.days += d.trunc();
                self.micros += (d.fract() * USECS_PER_DAY as f64).round();
            }
            Unit::Micros(k) => self.micros += (n * k).round(),
        }
    }

    fn finish(&self) -> Option<Interval> {
        let fits32 = |v: f64| v.abs() <= i32::MAX as f64;
        if !fits32(self.months) || !fits32(self.days) || self.micros.abs() >= 9.2e18 {
            return None;
        }
        Some(Interval {
            months: self.months as i32,
            days: self.days as i32,
            micros: self.micros as i64,
        })
    }
}

/// `[-+]H:M[:S[.f]]` → signed microseconds (hours unbounded).
fn parse_signed_hms(t: &str) -> Option<i64> {
    let (neg, body) = match t.as_bytes().first()? {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    let (main, frac) = match body.split_once('.') {
        Some((m, f)) => (m, f),
        None => (body, ""),
    };
    let mut it = main.split(':');
    let h: i64 = it.next()?.parse().ok()?;
    let m: i64 = it.next()?.parse().ok()?;
    let s: i64 = it.next().map_or(Some(0), |x| x.parse().ok())?;
    if it.next().is_some() || m > 59 || s > 59 {
        return None;
    }
    let us = parse_frac_us(frac).ok()?;
    let v = ((h * 60 + m) * 60 + s) * USECS_PER_SEC + us;
    Some(if neg { -v } else { v })
}

/// SQL-standard `Y-M` year-month interval.
fn year_month(t: &str) -> Option<(i64, i64)> {
    let (neg, body) = match t.as_bytes().first()? {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    let (y, m) = body.split_once('-')?;
    let y: i64 = y.parse().ok()?;
    let m: i64 = m.parse().ok()?;
    if m > 11 {
        return None;
    }
    Some(if neg { (-y, -m) } else { (y, m) })
}

/// ISO-8601 duration body after the `P`: `nYnMnWnD[TnHnMnS]`.
fn parse_iso_interval(s: &str) -> Option<Interval> {
    let mut acc = IvAcc::default();
    let mut in_time = false;
    let mut num = String::new();
    for c in s.chars() {
        match c {
            'T' | 't' => in_time = true,
            '0'..='9' | '.' | '-' | '+' => num.push(c),
            _ => {
                let n: f64 = num.parse().ok()?;
                num.clear();
                let unit = match (c.to_ascii_uppercase(), in_time) {
                    ('Y', false) => Unit::Months(12.0),
                    ('M', false) => Unit::Months(1.0),
                    ('W', false) => Unit::Days(7.0),
                    ('D', false) => Unit::Days(1.0),
                    ('H', true) => Unit::Micros(USECS_PER_HOUR as f64),
                    ('M', true) => Unit::Micros(USECS_PER_MIN as f64),
                    ('S', true) => Unit::Micros(USECS_PER_SEC as f64),
                    _ => return None,
                };
                acc.add(n, unit);
            }
        }
    }
    if !num.is_empty() {
        return None;
    }
    acc.finish()
}

// ---- formatting ----------------------------------------------------------------

/// Postgres-style year text: zero-padded, with ` BC` for years ≤ 0.
fn ymd_text(days_pg: i64) -> (String, bool) {
    let (y, m, d) = civil_from_days(days_pg + PG_EPOCH_DAYS);
    let bc = y <= 0;
    let y = if bc { 1 - y } else { y };
    (format!("{y:04}-{m:02}-{d:02}"), bc)
}

pub fn fmt_date(d: i32) -> String {
    match d {
        DATE_INFINITY => "infinity".into(),
        DATE_NEG_INFINITY => "-infinity".into(),
        d => {
            let (s, bc) = ymd_text(d as i64);
            if bc {
                format!("{s} BC")
            } else {
                s
            }
        }
    }
}

/// `HH:MM:SS[.ffffff]` with trailing fractional zeros trimmed.
pub fn fmt_time(us: i64) -> String {
    let secs = us / USECS_PER_SEC;
    let frac = us % USECS_PER_SEC;
    let mut out = format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        (secs / 60) % 60,
        secs % 60
    );
    push_frac(&mut out, frac);
    out
}

fn push_frac(out: &mut String, frac: i64) {
    if frac != 0 {
        let f = format!("{frac:06}");
        out.push('.');
        out.push_str(f.trim_end_matches('0'));
    }
}

pub fn fmt_timestamp(t: i64) -> String {
    match t {
        TS_INFINITY => "infinity".into(),
        TS_NEG_INFINITY => "-infinity".into(),
        t => {
            let (date, bc) = ymd_text(t.div_euclid(USECS_PER_DAY));
            let mut s = format!("{date} {}", fmt_time(t.rem_euclid(USECS_PER_DAY)));
            if bc {
                s.push_str(" BC");
            }
            s
        }
    }
}

/// `timestamptz` text at a display offset (seconds east): `…+07`, `…-03:30`.
pub fn fmt_timestamptz(t: i64, off: i32) -> String {
    if !is_finite_ts(t) {
        return fmt_timestamp(t);
    }
    let local = t + off as i64 * USECS_PER_SEC;
    let (date, bc) = ymd_text(local.div_euclid(USECS_PER_DAY));
    let mut s = format!("{date} {}", fmt_time(local.rem_euclid(USECS_PER_DAY)));
    s.push_str(&fmt_offset(off));
    if bc {
        s.push_str(" BC");
    }
    s
}

fn fmt_offset(off: i32) -> String {
    let sign = if off < 0 { '-' } else { '+' };
    let a = off.unsigned_abs();
    let mut s = format!("{sign}{:02}", a / 3600);
    if a % 3600 != 0 {
        s.push_str(&format!(":{:02}", (a / 60) % 60));
    }
    if a % 60 != 0 {
        s.push_str(&format!(":{:02}", a % 60));
    }
    s
}

/// `IntervalStyle = postgres` output (`1 year 2 mons 3 days 04:05:06`).
pub fn fmt_interval(ivl: Interval) -> String {
    let mut out = String::new();
    let mut is_zero = true;
    let mut is_before = false;
    let mut part = |v: i64, unit: &str, out: &mut String| {
        if v == 0 {
            return;
        }
        if !is_zero {
            out.push(' ');
        }
        if is_before && v > 0 {
            out.push('+');
        }
        out.push_str(&format!("{v} {unit}{}", if v != 1 { "s" } else { "" }));
        is_before = v < 0;
        is_zero = false;
    };
    let years = ivl.months as i64 / 12;
    let mons = ivl.months as i64 % 12;
    part(years, "year", &mut out);
    part(mons, "mon", &mut out);
    part(ivl.days as i64, "day", &mut out);
    if is_zero || ivl.micros != 0 {
        let neg = ivl.micros < 0;
        let a = ivl.micros.unsigned_abs() as i128;
        let secs = a / USECS_PER_SEC as i128;
        let frac = (a % USECS_PER_SEC as i128) as i64;
        if !is_zero {
            out.push(' ');
        }
        out.push_str(if neg {
            "-"
        } else if is_before {
            "+"
        } else {
            ""
        });
        out.push_str(&format!(
            "{:02}:{:02}:{:02}",
            secs / 3600,
            (secs / 60) % 60,
            secs % 60
        ));
        push_frac(&mut out, frac);
    }
    out
}

// ---- comparison ----------------------------------------------------------------

/// The total order within comparable temporal kinds; `None` across
/// incomparable kinds. `date`/`timestamp`/`timestamptz` inter-compare after
/// promotion (session zone for the zone-less side).
pub fn cmp_temporal(a: &Temporal, b: &Temporal) -> Option<Ordering> {
    use Temporal as T;
    match (*a, *b) {
        (T::Date(x), T::Date(y)) => Some(x.cmp(&y)),
        (T::Time(x), T::Time(y)) => Some(x.cmp(&y)),
        (T::Timestamp(x), T::Timestamp(y)) => Some(x.cmp(&y)),
        (T::TimestampTz(x, _), T::TimestampTz(y, _)) => Some(x.cmp(&y)),
        (T::Interval(x), T::Interval(y)) => Some(x.span().cmp(&y.span())),
        (T::Date(x), T::Timestamp(y)) => Some(date_to_ts(x).cmp(&y)),
        (T::Timestamp(x), T::Date(y)) => Some(x.cmp(&date_to_ts(y))),
        (T::Date(_) | T::Timestamp(_), T::TimestampTz(y, _)) => {
            let x = convert(*a, TemporalKind::TimestampTz).ok()?;
            cmp_temporal(&x, &T::TimestampTz(y, None))
        }
        (T::TimestampTz(..), T::Date(_) | T::Timestamp(_)) => {
            cmp_temporal(b, a).map(Ordering::reverse)
        }
        _ => None,
    }
}

/// `Value::sql_cmp` hook: `None` when neither side is temporal; otherwise the
/// comparison (a text side is parsed as the temporal side's type, like a
/// Postgres unknown-typed literal).
pub fn cmp_values(l: &Value, r: &Value) -> Option<Option<Ordering>> {
    match (l, r) {
        (Value::Temporal(a), Value::Temporal(b)) => Some(cmp_temporal(a, b)),
        (Value::Temporal(a), Value::Text(s)) => {
            Some(parse_as(a.kind(), s).ok().and_then(|b| cmp_temporal(a, &b)))
        }
        (Value::Text(s), Value::Temporal(b)) => {
            Some(parse_as(b.kind(), s).ok().and_then(|a| cmp_temporal(&a, b)))
        }
        (Value::Temporal(_), _) | (_, Value::Temporal(_)) => Some(None),
        _ => None,
    }
}

// ---- arithmetic ----------------------------------------------------------------

/// Add months to a wall-clock timestamp, clamping the day to the target month.
fn add_months(local: i64, months: i64) -> Result<i64> {
    let days = local.div_euclid(USECS_PER_DAY);
    let tod = local.rem_euclid(USECS_PER_DAY);
    let (y, m, d) = civil_from_days(days + PG_EPOCH_DAYS);
    let total = y * 12 + (m - 1) + months;
    let (ny, nm) = (total.div_euclid(12), total.rem_euclid(12) + 1);
    if !(-4713..=294_276).contains(&ny) {
        return Err(ts_range());
    }
    let nd = d.min(days_in_month(ny, nm));
    Ok((days_from_civil(ny, nm, nd) - PG_EPOCH_DAYS) * USECS_PER_DAY + tod)
}

/// Wall-clock timestamp + interval (Postgres `timestamp_pl_interval`).
fn ts_plus(local: i64, ivl: Interval) -> Result<i64> {
    if !is_finite_ts(local) {
        return Ok(local);
    }
    let mut t = local;
    if ivl.months != 0 {
        t = add_months(t, ivl.months as i64)?;
    }
    t = t
        .checked_add(ivl.days as i64 * USECS_PER_DAY)
        .and_then(|t| t.checked_add(ivl.micros))
        .ok_or_else(ts_range)?;
    Ok(t)
}

/// `timestamptz + interval`: months and days apply on the session-zone
/// calendar (so `+ '1 day'` across a DST change keeps the wall time), the time
/// part as absolute microseconds (Postgres `timestamptz_pl_interval`).
fn tz_plus(utc: i64, ivl: Interval) -> Result<i64> {
    if !is_finite_ts(utc) {
        return Ok(utc);
    }
    let mut t = utc;
    if ivl.months != 0 || ivl.days != 0 {
        let zone = session_zone();
        let local = ts_plus(to_local(&zone, t), Interval { micros: 0, ..ivl })?;
        t = to_utc(&zone, local);
    }
    t.checked_add(ivl.micros).ok_or_else(ts_range)
}

/// Postgres `interval_justify_hours`: whole 24h blocks of the time part become
/// days, with the signs of days and time made consistent.
fn justify_hours(ivl: Interval) -> Interval {
    let mut days = ivl.days as i64 + ivl.micros / USECS_PER_DAY;
    let mut micros = ivl.micros % USECS_PER_DAY;
    if days > 0 && micros < 0 {
        micros += USECS_PER_DAY;
        days -= 1;
    } else if days < 0 && micros > 0 {
        micros -= USECS_PER_DAY;
        days += 1;
    }
    Interval {
        months: ivl.months,
        days: days.clamp(i32::MIN as i64, i32::MAX as i64) as i32,
        micros,
    }
}

/// Postgres `interval_justify_days`: whole 30-day blocks become months.
fn justify_days(ivl: Interval) -> Interval {
    let mut months = ivl.months as i64 + ivl.days as i64 / 30;
    let mut days = ivl.days as i64 % 30;
    if months > 0 && days < 0 {
        days += 30;
        months -= 1;
    } else if months < 0 && days > 0 {
        days -= 30;
        months += 1;
    }
    Interval {
        months: months as i32,
        days: days as i32,
        micros: ivl.micros,
    }
}

/// `interval * factor` (Postgres `interval_mul`: fractional months cascade to
/// days at 30/month, fractional days to time).
fn iv_mul(ivl: Interval, f: f64) -> Result<Interval> {
    if !f.is_finite() {
        return Err(interval_range());
    }
    let m = ivl.months as f64 * f;
    let months = m.trunc();
    let d = ivl.days as f64 * f + m.fract() * 30.0;
    let days = d.trunc();
    let micros = (ivl.micros as f64 * f + d.fract() * USECS_PER_DAY as f64).round();
    IvAcc {
        months,
        days,
        micros,
    }
    .finish()
    .ok_or_else(interval_range)
}

fn num_of(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Real(r) => Some(*r),
        Value::Numeric(d) => Some(d.to_f64()),
        _ => None,
    }
}

fn tval(t: Temporal) -> Result<Value> {
    Ok(Value::Temporal(t))
}

/// The arithmetic hook for `+ - * /`: `None` when no temporal operand is
/// involved (the caller's numeric path runs). A text operand next to a
/// temporal one is read as an interval (or, for `ts - 'text'`, as the same type
/// when it is not an interval), mirroring Postgres' unknown-literal resolution.
pub fn arith(op: BinOp, l: &Value, r: &Value) -> Option<Result<Value>> {
    let (lt, rt) = (as_t(l), as_t(r));
    if lt.is_none() && rt.is_none() {
        return None;
    }
    let l = match (lt, r) {
        (None, Value::Temporal(rt)) => match resolve_text(l, rt.kind(), op, false) {
            Some(Ok(t)) => t,
            Some(Err(e)) => return Some(Err(e)),
            None => return Some(Err(op_err(op, l, r))),
        },
        _ => l.clone(),
    };
    let r = match (as_t(&l), rt) {
        (Some(lt), None) => match resolve_text(r, lt.kind(), op, true) {
            Some(Ok(t)) => t,
            Some(Err(e)) => return Some(Err(e)),
            None => r.clone(),
        },
        _ => r.clone(),
    };
    Some(arith_typed(op, &l, &r))
}

fn as_t(v: &Value) -> Option<Temporal> {
    match v {
        Value::Temporal(t) => Some(*t),
        _ => None,
    }
}

/// Resolve a text operand facing a temporal one (`other`). `None` when the
/// value is not text (left as is).
fn resolve_text(
    v: &Value,
    other: TemporalKind,
    op: BinOp,
    is_right: bool,
) -> Option<Result<Value>> {
    let Value::Text(s) = v else {
        return None;
    };
    let parsed = if other == TemporalKind::Interval && !is_right {
        // `'2024-01-01' + interval '1 day'` — the text is a timestamptz.
        parse_as(TemporalKind::TimestampTz, s)
    } else if op == BinOp::Sub && other != TemporalKind::Interval {
        // `ts - 'x'`: an interval if it parses as one, else the same type.
        parse_interval(s)
            .map(Temporal::Interval)
            .or_else(|_| parse_as(other, s))
    } else {
        parse_interval(s).map(Temporal::Interval)
    };
    Some(parsed.map(Value::Temporal))
}

fn op_err(op: BinOp, l: &Value, r: &Value) -> EngineError {
    let sym = match op {
        BinOp::Add => "+",
        BinOp::Sub => "-",
        BinOp::Mul => "*",
        BinOp::Div => "/",
        _ => "%",
    };
    let name = |v: &Value| match v {
        Value::Temporal(t) => t.kind().pg_name().to_string(),
        other => other.type_name().to_ascii_lowercase(),
    };
    EngineError::sql(format!(
        "operator does not exist: {} {sym} {}",
        name(l),
        name(r)
    ))
}

fn arith_typed(op: BinOp, l: &Value, r: &Value) -> Result<Value> {
    use Temporal as T;
    // Commutative forms put the date/time (non-interval) operand on the left.
    let swap = matches!(op, BinOp::Add | BinOp::Mul)
        && match (as_t(l), as_t(r)) {
            (None, Some(_)) => true,
            (Some(T::Interval(_)), Some(t)) => !matches!(t, T::Interval(_)),
            _ => false,
        };
    if swap {
        return arith_typed(op, r, l);
    }
    let res = match as_t(l) {
        Some(T::Date(d)) => date_ops(op, d, r),
        Some(T::Interval(ivl)) => interval_ops(op, ivl, r),
        Some(t) => clock_ops(op, t, r),
        None => None,
    };
    res.unwrap_or_else(|| Err(op_err(op, l, r)))
}

/// `date ± integer`, `date − date`, `date ± interval`, `date + time`,
/// `date − timestamp`. `None` = no such operator.
fn date_ops(op: BinOp, d: i32, r: &Value) -> Option<Result<Value>> {
    use Temporal as T;
    Some(match (op, as_t(r)) {
        (BinOp::Add, None) => date_plus_days(d, int_operand(r)?),
        (BinOp::Sub, None) => date_plus_days(d, int_operand(r)?.checked_neg()?),
        (BinOp::Sub, Some(T::Date(b))) => {
            if !is_finite_date(d) || !is_finite_date(b) {
                return Some(Err(EngineError::sql("cannot subtract infinite dates")));
            }
            Ok(Value::Int(d as i64 - b as i64))
        }
        (BinOp::Add, Some(T::Interval(ivl))) => {
            ts_plus(date_to_ts(d), ivl).and_then(|t| tval(T::Timestamp(t)))
        }
        (BinOp::Sub, Some(T::Interval(ivl))) => ivl
            .neg()
            .and_then(|n| ts_plus(date_to_ts(d), n))
            .and_then(|t| tval(T::Timestamp(t))),
        (BinOp::Add, Some(T::Time(t))) => date_to_ts(d)
            .checked_add(t)
            .ok_or_else(ts_range)
            .and_then(|v| tval(T::Timestamp(v))),
        (BinOp::Sub, Some(b @ (T::Timestamp(_) | T::TimestampTz(..)))) => ts_diff(T::Date(d), b),
        _ => return None,
    })
}

/// `timestamp[tz] ± interval`, `timestamp[tz] − timestamp[tz]/date`,
/// `time ± interval`, `time − time`, `time + date`.
fn clock_ops(op: BinOp, t: Temporal, r: &Value) -> Option<Result<Value>> {
    use Temporal as T;
    let ivl = match (op, as_t(r)) {
        (BinOp::Add, Some(T::Interval(ivl))) => Ok(ivl),
        (BinOp::Sub, Some(T::Interval(ivl))) => ivl.neg(),
        (BinOp::Sub, Some(b)) if !matches!(t, T::Time(_)) => {
            return matches!(b, T::Timestamp(_) | T::TimestampTz(..) | T::Date(_))
                .then(|| ts_diff(t, b));
        }
        (BinOp::Sub, Some(T::Time(b))) => {
            let T::Time(a) = t else { return None };
            return Some(tval(T::Interval(Interval {
                micros: a - b,
                ..Default::default()
            })));
        }
        (BinOp::Add, Some(T::Date(_))) if matches!(t, T::Time(_)) => {
            return Some(arith_typed(op, r, &Value::Temporal(t)));
        }
        _ => return None,
    };
    Some(ivl.and_then(|ivl| match t {
        T::Timestamp(v) => ts_plus(v, ivl).and_then(|v| tval(T::Timestamp(v))),
        T::TimestampTz(v, _) => tz_plus(v, ivl).and_then(|v| tval(T::TimestampTz(v, None))),
        T::Time(v) => tval(T::Time(
            (v + ivl.micros % USECS_PER_DAY).rem_euclid(USECS_PER_DAY),
        )),
        other => Err(op_err(op, &Value::Temporal(other), r)),
    }))
}

/// `interval ± interval`, `interval * number`, `interval / number`.
fn interval_ops(op: BinOp, ivl: Interval, r: &Value) -> Option<Result<Value>> {
    use Temporal as T;
    Some(match (op, as_t(r)) {
        (BinOp::Add, Some(T::Interval(b))) => ivl.add(b).and_then(|v| tval(T::Interval(v))),
        (BinOp::Sub, Some(T::Interval(b))) => b
            .neg()
            .and_then(|n| ivl.add(n))
            .and_then(|v| tval(T::Interval(v))),
        (BinOp::Mul, None) => iv_mul(ivl, num_of(r)?).and_then(|v| tval(T::Interval(v))),
        (BinOp::Div, None) => {
            let f = num_of(r)?;
            if f == 0.0 {
                Err(EngineError::sql("division by zero"))
            } else {
                iv_mul(ivl, 1.0 / f).and_then(|v| tval(T::Interval(v)))
            }
        }
        _ => return None,
    })
}

fn int_operand(v: &Value) -> Option<i64> {
    match v {
        Value::Int(i) => Some(*i),
        Value::Numeric(d) if d.is_integral() => d.to_i64(),
        _ => None,
    }
}

fn date_plus_days(d: i32, n: i64) -> Result<Value> {
    if !is_finite_date(d) {
        return tval(Temporal::Date(d));
    }
    let r = (d as i64)
        .checked_add(n)
        .filter(|v| i32::try_from(*v).is_ok() && is_finite_date(*v as i32));
    match r {
        Some(v) => tval(Temporal::Date(v as i32)),
        None => Err(EngineError::sql("date out of range")),
    }
}

/// `a - b` for timestamps (a date promotes to midnight): an interval of days +
/// time, justified as Postgres' `timestamp_mi` does.
fn ts_diff(a: Temporal, b: Temporal) -> Result<Value> {
    use Temporal as T;
    let tz = matches!(a, T::TimestampTz(..)) || matches!(b, T::TimestampTz(..));
    let kind = if tz {
        TemporalKind::TimestampTz
    } else {
        TemporalKind::Timestamp
    };
    let micros = |t: Temporal| -> Result<i64> {
        match convert(t, kind)? {
            T::Timestamp(v) | T::TimestampTz(v, _) => Ok(v),
            _ => Err(ts_range()),
        }
    };
    let (x, y) = (micros(a)?, micros(b)?);
    if !is_finite_ts(x) || !is_finite_ts(y) {
        return Err(EngineError::sql("cannot subtract infinite timestamps"));
    }
    let diff = x.checked_sub(y).ok_or_else(interval_range)?;
    tval(T::Interval(justify_hours(Interval {
        micros: diff,
        ..Default::default()
    })))
}

/// Unary minus on a temporal (only an interval negates).
pub fn negate(t: Temporal) -> Result<Value> {
    match t {
        Temporal::Interval(ivl) => tval(Temporal::Interval(ivl.neg()?)),
        other => Err(EngineError::sql(format!(
            "operator does not exist: - {}",
            other.kind().pg_name()
        ))),
    }
}

// ---- functions -------------------------------------------------------------------

/// Scalar functions over the native types. `None` when `name`/`args` is not a
/// native-temporal call, so the stage-6C text/epoch implementation keeps
/// serving text and integer arguments unchanged.
pub fn call(name: &str, args: &[Value]) -> Option<Result<Value>> {
    clock_func(name)
        .or_else(|| field_func(name, args))
        .or_else(|| ctor_func(name, args))
        .or_else(|| interval_func(name, args))
}

/// `now()` / `current_*` / `localtimestamp` / `clock_timestamp()`.
fn clock_func(name: &str) -> Option<Result<Value>> {
    Some(match name {
        "now" | "current_timestamp" | "transaction_timestamp" | "statement_timestamp" => {
            tval(Temporal::TimestampTz(stmt_now(), None))
        }
        "clock_timestamp" => tval(Temporal::TimestampTz(clock_now(), None)),
        "localtimestamp" => tval(Temporal::Timestamp(to_local(&session_zone(), stmt_now()))),
        "current_date" => ts_to_date(to_local(&session_zone(), stmt_now()))
            .map(|d| Value::Temporal(Temporal::Date(d))),
        "current_time" | "localtime" => tval(Temporal::Time(
            to_local(&session_zone(), stmt_now()).rem_euclid(USECS_PER_DAY),
        )),
        _ => return None,
    })
}

/// `timezone()` (AT TIME ZONE), `date_trunc`, `extract`, `date_part` on
/// native values (text/epoch arguments stay with the 6C library).
fn field_func(name: &str, args: &[Value]) -> Option<Result<Value>> {
    let second_t = args.get(1).and_then(as_t);
    Some(match (name, second_t) {
        ("timezone", _) => null_or(args, 2).unwrap_or_else(|| at_time_zone(&args[0], &args[1])),
        ("date_trunc", Some(t)) => {
            null_or(args, 2).unwrap_or_else(|| date_trunc(&args[0], t, args.get(2)))
        }
        ("extract", Some(t)) => null_or(args, 2).unwrap_or_else(|| extract(&args[0], t, true)),
        ("date_part", _) => null_or(args, 2).unwrap_or_else(|| {
            let t = match second_t {
                Some(t) => t,
                None => parse_as(TemporalKind::TimestampTz, &text(&args[1]))?,
            };
            extract(&args[0], t, false)
        }),
        _ => return None,
    })
}

/// `make_*` constructors and `to_timestamp(epoch)`.
fn ctor_func(name: &str, args: &[Value]) -> Option<Result<Value>> {
    Some(match name {
        "make_interval" => make_interval(args),
        "make_date" => null_or(args, 3).unwrap_or_else(|| make_date(args)),
        "make_time" => null_or(args, 3).unwrap_or_else(|| make_time(args)),
        "make_timestamp" => null_or(args, 6).unwrap_or_else(|| {
            make_timestamp(args).map(|t| Value::Temporal(Temporal::Timestamp(t)))
        }),
        "make_timestamptz" => null_or(args, 6).unwrap_or_else(|| make_timestamptz(args)),
        "to_timestamp" if args.len() == 1 => to_timestamp(&args[0]),
        _ => return None,
    })
}

fn make_timestamptz(args: &[Value]) -> Result<Value> {
    let local = make_timestamp(args)?;
    let zone = match args.get(6) {
        Some(Value::Null) => return Ok(Value::Null),
        Some(z) => zone_arg(z)?,
        None => session_zone(),
    };
    tval(Temporal::TimestampTz(to_utc(&zone, local), None))
}

fn to_timestamp(v: &Value) -> Result<Value> {
    if v.is_null() {
        return Ok(Value::Null);
    }
    let secs =
        num_of(v).ok_or_else(|| EngineError::sql("to_timestamp(text, format) is not supported"))?;
    let us = match secs {
        s if s.is_finite() => (s * 1e6).round() as i64 - PG_EPOCH_SECS * USECS_PER_SEC,
        s if s > 0.0 => TS_INFINITY,
        _ => TS_NEG_INFINITY,
    };
    tval(Temporal::TimestampTz(us, None))
}

/// `justify_*`, `age`, `isfinite`.
fn interval_func(name: &str, args: &[Value]) -> Option<Result<Value>> {
    let first_t = args.first().and_then(as_t);
    Some(match name {
        "justify_days" | "justify_hours" | "justify_interval" => match first_t {
            Some(Temporal::Interval(ivl)) => tval(Temporal::Interval(match name {
                "justify_days" => justify_days(ivl),
                "justify_hours" => justify_hours(ivl),
                _ => justify_days(justify_hours(ivl)),
            })),
            _ if args.first().is_some_and(Value::is_null) => Ok(Value::Null),
            _ => Err(EngineError::sql(format!("{name}() expects an interval"))),
        },
        "age" => null_or(args, args.len().max(1)).unwrap_or_else(|| age(args)),
        "isfinite" => Ok(Value::Int(match first_t? {
            Temporal::Date(d) => is_finite_date(d),
            Temporal::Timestamp(t) | Temporal::TimestampTz(t, _) => is_finite_ts(t),
            _ => true,
        } as i64)),
        _ => return None,
    })
}

/// `Some(Ok(NULL))` if any of the first `n` args is NULL; `Some(Err)` if fewer
/// than `n` args were given; `None` to proceed.
fn null_or(args: &[Value], n: usize) -> Option<Result<Value>> {
    if args.len() < n.min(2) {
        return Some(Err(EngineError::sql("wrong number of arguments")));
    }
    if args.iter().take(n).any(Value::is_null) {
        return Some(Ok(Value::Null));
    }
    None
}

fn text(v: &Value) -> String {
    v.render().unwrap_or_default()
}

/// A zone argument: a zone name / POSIX string (text), or an interval offset
/// (ISO sign, east-positive) as in `AT TIME ZONE INTERVAL '+07:00'`.
pub fn zone_arg(v: &Value) -> Result<Zone> {
    match v {
        Value::Temporal(Temporal::Interval(ivl)) => {
            if ivl.months != 0 || ivl.days != 0 {
                return Err(EngineError::sql(
                    "interval time zone must not include months or days",
                ));
            }
            Ok(Zone::Fixed((ivl.micros / USECS_PER_SEC) as i32))
        }
        // A bare integer is an ISO hour offset (`SET TIME ZONE 7`).
        Value::Int(h) => Ok(Zone::Fixed((*h * 3600) as i32)),
        other => {
            let name = text(other);
            tz::resolve(&name)
                .ok_or_else(|| EngineError::sql(format!("time zone \"{name}\" not recognized")))
        }
    }
}

/// `ts AT TIME ZONE zone` (Postgres `timezone(zone, ts)`): a `timestamptz`
/// becomes the zone's wall-clock `timestamp`; a `timestamp` (or `date`) is read
/// as wall clock in the zone and becomes a `timestamptz`.
fn at_time_zone(zone: &Value, v: &Value) -> Result<Value> {
    let z = zone_arg(zone)?;
    let t = match v {
        Value::Temporal(t) => *t,
        Value::Text(s) => parse_as(TemporalKind::TimestampTz, s)?,
        other => {
            return Err(EngineError::sql(format!(
                "function timezone(text, {}) does not exist",
                other.type_name().to_ascii_lowercase()
            )))
        }
    };
    match t {
        Temporal::TimestampTz(u, _) => tval(Temporal::Timestamp(to_local(&z, u))),
        Temporal::Timestamp(l) => tval(Temporal::TimestampTz(to_utc(&z, l), None)),
        Temporal::Date(d) => tval(Temporal::TimestampTz(to_utc(&z, date_to_ts(d)), None)),
        other => Err(EngineError::sql(format!(
            "AT TIME ZONE is not supported for type {}",
            other.kind().pg_name()
        ))),
    }
}

/// Broken-down wall clock: `(y, m, d, H, M, S, us, unix_days)`.
fn breakdown(local: i64) -> (i64, i64, i64, i64, i64, i64, i64, i64) {
    let days = local.div_euclid(USECS_PER_DAY) + PG_EPOCH_DAYS;
    let tod = local.rem_euclid(USECS_PER_DAY);
    let (y, m, d) = civil_from_days(days);
    let secs = tod / USECS_PER_SEC;
    (
        y,
        m,
        d,
        secs / 3600,
        (secs / 60) % 60,
        secs % 60,
        tod % USECS_PER_SEC,
        days,
    )
}

/// Truncate a wall-clock timestamp to `field`.
fn trunc_local(field: &str, local: i64) -> Result<i64> {
    let (y, m, d, hh, mi, ss, us, days) = breakdown(local);
    let at = |y: i64, m: i64, d: i64, us_of_day: i64| {
        (days_from_civil(y, m, d) - PG_EPOCH_DAYS) * USECS_PER_DAY + us_of_day
    };
    let hms = |h: i64, mi: i64, s: i64| ((h * 60 + mi) * 60 + s) * USECS_PER_SEC;
    Ok(match field {
        "microseconds" | "microsecond" | "us" => local,
        "milliseconds" | "millisecond" | "ms" => at(y, m, d, hms(hh, mi, ss) + us / 1000 * 1000),
        "second" | "seconds" => at(y, m, d, hms(hh, mi, ss)),
        "minute" | "minutes" => at(y, m, d, hms(hh, mi, 0)),
        "hour" | "hours" => at(y, m, d, hms(hh, 0, 0)),
        "day" | "days" => at(y, m, d, 0),
        "week" | "weeks" => {
            let monday = days - (days + 3).rem_euclid(7);
            (monday - PG_EPOCH_DAYS) * USECS_PER_DAY
        }
        "month" | "months" => at(y, m, 1, 0),
        "quarter" => at(y, (m - 1) / 3 * 3 + 1, 1, 0),
        "year" | "years" => at(y, 1, 1, 0),
        "decade" => at(y.div_euclid(10) * 10, 1, 1, 0),
        "century" => at(((y + 99).div_euclid(100) - 1) * 100 + 1, 1, 1, 0),
        "millennium" => at(((y + 999).div_euclid(1000) - 1) * 1000 + 1, 1, 1, 0),
        other => return Err(unit_err(other, "timestamp")),
    })
}

fn unit_err(field: &str, ty: &str) -> EngineError {
    EngineError::sql(format!("unit \"{field}\" not recognized for type {ty}"))
}

/// `date_trunc(field, source [, zone])`.
fn date_trunc(field: &Value, t: Temporal, zone: Option<&Value>) -> Result<Value> {
    let f = text(field).to_ascii_lowercase();
    match t {
        Temporal::Timestamp(l) if is_finite_ts(l) => tval(Temporal::Timestamp(trunc_local(&f, l)?)),
        Temporal::Timestamp(l) => tval(Temporal::Timestamp(l)),
        Temporal::TimestampTz(..) | Temporal::Date(_) => {
            let z = match zone {
                Some(Value::Null) => return Ok(Value::Null),
                Some(z) => zone_arg(z)?,
                None => session_zone(),
            };
            let u = match convert(t, TemporalKind::TimestampTz)? {
                Temporal::TimestampTz(u, _) => u,
                _ => unreachable!("converted to timestamptz"),
            };
            if !is_finite_ts(u) {
                return tval(Temporal::TimestampTz(u, None));
            }
            let local = trunc_local(&f, to_local(&z, u))?;
            tval(Temporal::TimestampTz(to_utc(&z, local), None))
        }
        Temporal::Interval(ivl) => tval(Temporal::Interval(trunc_interval(&f, ivl)?)),
        Temporal::Time(us) => {
            let t = trunc_local(&f, us).map_err(|_| unit_err(&f, "time"))?;
            if matches!(
                f.as_str(),
                "day" | "week" | "month" | "quarter" | "year" | "decade" | "century" | "millennium"
            ) {
                return Err(unit_err(&f, "time"));
            }
            tval(Temporal::Time(t))
        }
    }
}

fn trunc_interval(f: &str, ivl: Interval) -> Result<Interval> {
    let (m, d, us) = (ivl.months, ivl.days, ivl.micros);
    let keep_us = |unit: i64| us / unit * unit;
    Ok(match f {
        "millennium" => Interval {
            months: m / 12000 * 12000,
            ..Default::default()
        },
        "century" => Interval {
            months: m / 1200 * 1200,
            ..Default::default()
        },
        "decade" => Interval {
            months: m / 120 * 120,
            ..Default::default()
        },
        "year" | "years" => Interval {
            months: m / 12 * 12,
            ..Default::default()
        },
        "quarter" => Interval {
            months: m / 12 * 12 + (m % 12) / 3 * 3,
            ..Default::default()
        },
        "month" | "months" => Interval {
            months: m,
            ..Default::default()
        },
        "day" | "days" => Interval {
            months: m,
            days: d,
            micros: 0,
        },
        "hour" | "hours" => Interval {
            months: m,
            days: d,
            micros: keep_us(USECS_PER_HOUR),
        },
        "minute" | "minutes" => Interval {
            months: m,
            days: d,
            micros: keep_us(USECS_PER_MIN),
        },
        "second" | "seconds" => Interval {
            months: m,
            days: d,
            micros: keep_us(USECS_PER_SEC),
        },
        "milliseconds" | "millisecond" | "ms" => Interval {
            months: m,
            days: d,
            micros: keep_us(1000),
        },
        "microseconds" | "microsecond" | "us" => ivl,
        other => return Err(unit_err(other, "interval")),
    })
}

/// A NUMERIC (or REAL for `date_part`) from `units / 10^scale`.
fn scaled(units: i128, scale: u32, numeric: bool) -> Result<Value> {
    if !numeric {
        return Ok(Value::Real(units as f64 / 10f64.powi(scale as i32)));
    }
    let neg = units < 0;
    let a = units.unsigned_abs();
    let p = 10u128.pow(scale);
    let mut s = String::new();
    if neg {
        s.push('-');
    }
    s.push_str(&(a / p).to_string());
    if scale > 0 {
        s.push('.');
        s.push_str(&format!("{:0width$}", a % p, width = scale as usize));
    }
    Decimal::parse(&s)
        .map(Value::Numeric)
        .map_err(|_| EngineError::internal("extract: bad numeric"))
}

/// ISO-8601 `(isoyear, week)` of a Unix day.
fn iso_week(days: i64) -> (i64, i64) {
    let wday = (days + 3).rem_euclid(7); // Monday = 0
    let thursday = days - wday + 3;
    let (iy, ..) = civil_from_days(thursday);
    (iy, (thursday - days_from_civil(iy, 1, 1)) / 7 + 1)
}

/// `extract(field FROM v)` (NUMERIC, Postgres 14+) / `date_part` (REAL).
fn extract(field: &Value, t: Temporal, numeric: bool) -> Result<Value> {
    let f = text(field).to_ascii_lowercase();
    let int = |v: i64| scaled(v as i128, 0, numeric);
    let (local, ty, tz_off): (i64, &str, Option<i64>) = match t {
        Temporal::Interval(ivl) => return extract_interval(&f, ivl, numeric),
        Temporal::Time(us) => (us, "time", None),
        Temporal::Date(d) => (date_to_ts(d), "date", None),
        Temporal::Timestamp(l) => (l, "timestamp", None),
        Temporal::TimestampTz(u, _) => {
            let off = if is_finite_ts(u) {
                session_offset(u) as i64
            } else {
                0
            };
            (
                u.saturating_add(off * USECS_PER_SEC),
                "timestamp with time zone",
                Some(off),
            )
        }
    };
    if !is_finite_ts(local) {
        let inf = if local > 0 {
            f64::INFINITY
        } else {
            f64::NEG_INFINITY
        };
        return Ok(Value::Real(inf));
    }
    let (y, m, d, hh, mi, ss, us, days) = breakdown(local);
    let time_field = matches!(
        f.as_str(),
        "hour"
            | "minute"
            | "second"
            | "milliseconds"
            | "microseconds"
            | "timezone"
            | "timezone_hour"
            | "timezone_minute"
    );
    if ty == "date" && time_field {
        return Err(EngineError::sql(format!(
            "unit \"{f}\" not supported for type date"
        )));
    }
    let date_field = !time_field && f != "epoch";
    if ty == "time" && date_field {
        return Err(EngineError::sql(format!(
            "unit \"{f}\" not supported for type time without time zone"
        )));
    }
    let sec_us = ss as i128 * 1_000_000 + us as i128;
    match f.as_str() {
        "year" | "years" => int(if y <= 0 { y - 1 } else { y }),
        "month" | "months" | "mon" => int(m),
        "day" | "days" => int(d),
        "hour" | "hours" => int(hh),
        "minute" | "minutes" => int(mi),
        "second" | "seconds" => scaled(sec_us, 6, numeric),
        "milliseconds" | "millisecond" => scaled(sec_us, 3, numeric),
        "microseconds" | "microsecond" => scaled(sec_us, 0, numeric),
        "quarter" => int((m - 1) / 3 + 1),
        "dow" => int((days + 4).rem_euclid(7)),
        "isodow" => int((days + 3).rem_euclid(7) + 1),
        "doy" => int(days - days_from_civil(y, 1, 1) + 1),
        "week" => int(iso_week(days).1),
        "isoyear" => int(iso_week(days).0),
        "decade" => int(y.div_euclid(10)),
        "century" => int(if y > 0 {
            (y + 99) / 100
        } else {
            -((99 - (y - 1)) / 100)
        }),
        "millennium" => int(if y > 0 {
            (y + 999) / 1000
        } else {
            -((999 - (y - 1)) / 1000)
        }),
        "julian" => int(days + 2_440_588),
        "epoch" => {
            // timestamptz: the true UTC epoch; timestamp/date: nominal (as UTC).
            let base = local - tz_off.unwrap_or(0) * USECS_PER_SEC;
            let units = base as i128 + PG_EPOCH_SECS as i128 * 1_000_000;
            if ty == "date" {
                scaled(units / 1_000_000, 0, numeric)
            } else {
                scaled(units, 6, numeric)
            }
        }
        "timezone" if tz_off.is_some() => int(tz_off.unwrap()),
        "timezone_hour" if tz_off.is_some() => int(tz_off.unwrap() / 3600),
        "timezone_minute" if tz_off.is_some() => int((tz_off.unwrap() / 60) % 60),
        other => Err(EngineError::sql(format!(
            "unit \"{other}\" not supported for type {ty}"
        ))),
    }
}

fn extract_interval(f: &str, ivl: Interval, numeric: bool) -> Result<Value> {
    let int = |v: i64| scaled(v as i128, 0, numeric);
    let us = ivl.micros;
    let sec_us = (us % USECS_PER_MIN) as i128;
    match f {
        "millennium" => int(ivl.months as i64 / 12000),
        "century" => int(ivl.months as i64 / 1200),
        "decade" => int(ivl.months as i64 / 120),
        "year" | "years" => int(ivl.months as i64 / 12),
        "quarter" => int((ivl.months as i64 % 12) / 3 + 1),
        "month" | "months" | "mon" => int(ivl.months as i64 % 12),
        "day" | "days" => int(ivl.days as i64),
        "hour" | "hours" => int(us / USECS_PER_HOUR),
        "minute" | "minutes" => int((us / USECS_PER_MIN) % 60),
        "second" | "seconds" => scaled(sec_us, 6, numeric),
        "milliseconds" | "millisecond" => scaled(sec_us, 3, numeric),
        "microseconds" | "microsecond" => scaled(sec_us, 0, numeric),
        "epoch" => {
            // Postgres: a year is 365.25 days, a month 30 days.
            let years = ivl.months as i128 / 12;
            let mons = ivl.months as i128 % 12;
            let units = years * 36_525 * 864 * 1_000_000 // 365.25 days in µs
                + mons * 30 * USECS_PER_DAY as i128
                + ivl.days as i128 * USECS_PER_DAY as i128
                + us as i128;
            scaled(units, 6, numeric)
        }
        other => Err(unit_err(other, "interval")),
    }
}

fn f64_arg(args: &[Value], i: usize) -> Result<f64> {
    match args.get(i) {
        None => Ok(0.0),
        Some(v) => num_of(v).ok_or_else(|| EngineError::sql("expected a numeric argument")),
    }
}

/// `make_interval(years, months, weeks, days, hours, mins, secs)` (positional,
/// all optional; NULLs count as 0 only when omitted).
fn make_interval(args: &[Value]) -> Result<Value> {
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    let mut acc = IvAcc::default();
    let y = f64_arg(args, 0)?;
    let mo = f64_arg(args, 1)?;
    let w = f64_arg(args, 2)?;
    let d = f64_arg(args, 3)?;
    acc.months = y.trunc() * 12.0 + mo.trunc();
    acc.days = w.trunc() * 7.0 + d.trunc();
    let micros = f64_arg(args, 4)? * USECS_PER_HOUR as f64
        + f64_arg(args, 5)? * USECS_PER_MIN as f64
        + f64_arg(args, 6)? * USECS_PER_SEC as f64;
    acc.micros = micros.round();
    tval(Temporal::Interval(acc.finish().ok_or_else(interval_range)?))
}

fn ymd_args(args: &[Value]) -> Result<i64> {
    let y = f64_arg(args, 0)? as i64;
    let m = f64_arg(args, 1)? as i64;
    let d = f64_arg(args, 2)? as i64;
    let y = if y < 0 { y + 1 } else { y }; // negative years are BC
    if y == 0 && f64_arg(args, 0)? == 0.0 {
        return Err(EngineError::sql("date field value out of range: year 0"));
    }
    if !(1..=12).contains(&m) || d < 1 || d > days_in_month(y, m) {
        return Err(EngineError::sql(format!(
            "date field value out of range: {}-{m:02}-{d:02}",
            y
        )));
    }
    Ok(days_from_civil(y, m, d) - PG_EPOCH_DAYS)
}

fn make_date(args: &[Value]) -> Result<Value> {
    tval(Temporal::Date(
        i32::try_from(ymd_args(args)?).map_err(|_| EngineError::sql("date out of range"))?,
    ))
}

fn hms_args(args: &[Value], at: usize) -> Result<i64> {
    let h = f64_arg(args, at)?;
    let mi = f64_arg(args, at + 1)?;
    let s = f64_arg(args, at + 2)?;
    if !(0.0..=24.0).contains(&h) || !(0.0..60.0).contains(&mi) || !(0.0..=60.0).contains(&s) {
        return Err(EngineError::sql("time field value out of range"));
    }
    Ok((h as i64 * 3600 + mi as i64 * 60) * USECS_PER_SEC + (s * 1e6).round() as i64)
}

fn make_time(args: &[Value]) -> Result<Value> {
    tval(Temporal::Time(hms_args(args, 0)?))
}

fn make_timestamp(args: &[Value]) -> Result<i64> {
    Ok(ymd_args(args)? * USECS_PER_DAY + hms_args(args, 3)?)
}

/// `age(a, b)` / `age(a)` (from `current_date`): a symbolic
/// years-months-days + time difference, as Postgres computes it.
fn age(args: &[Value]) -> Result<Value> {
    let local = |v: &Value| -> Result<(i64, bool)> {
        let t = match v {
            Value::Temporal(t) => *t,
            other => parse_as(TemporalKind::TimestampTz, &text(other))?,
        };
        Ok(match t {
            Temporal::TimestampTz(u, _) => (to_local(&session_zone(), u), true),
            Temporal::Timestamp(l) => (l, false),
            Temporal::Date(d) => (date_to_ts(d), false),
            other => {
                return Err(EngineError::sql(format!(
                    "age() does not accept {}",
                    other.kind().pg_name()
                )))
            }
        })
    };
    let (a, b) = match args {
        [x] => {
            let today =
                to_local(&session_zone(), stmt_now()).div_euclid(USECS_PER_DAY) * USECS_PER_DAY;
            (today, local(x)?.0)
        }
        [x, y] => (local(x)?.0, local(y)?.0),
        _ => return Err(EngineError::sql("age() takes one or two arguments")),
    };
    if !is_finite_ts(a) || !is_finite_ts(b) {
        return Err(EngineError::sql(
            "cannot compute age of infinite timestamps",
        ));
    }
    let (hi, lo, neg) = if a >= b { (a, b, false) } else { (b, a, true) };
    let (y1, m1, d1, ..) = breakdown(hi);
    let (y0, m0, d0, ..) = breakdown(lo);
    let mut tod = hi.rem_euclid(USECS_PER_DAY) - lo.rem_euclid(USECS_PER_DAY);
    let mut days = d1 - d0;
    let mut months = (y1 - y0) * 12 + (m1 - m0);
    if tod < 0 {
        tod += USECS_PER_DAY;
        days -= 1;
    }
    if days < 0 {
        // Borrow the length of the month preceding `hi`'s month.
        let (py, pm) = if m1 == 1 { (y1 - 1, 12) } else { (y1, m1 - 1) };
        days += days_in_month(py, pm);
        months -= 1;
    }
    let ivl = Interval {
        months: months as i32,
        days: days as i32,
        micros: tod,
    };
    tval(Temporal::Interval(if neg { ivl.neg()? } else { ivl }))
}

/// Best-effort static result type of a native temporal function (wire OID for
/// an empty result; non-empty results are refined from values).
pub fn func_kind(name: &str) -> Option<TemporalKind> {
    Some(match name {
        "now"
        | "current_timestamp"
        | "transaction_timestamp"
        | "statement_timestamp"
        | "clock_timestamp"
        | "make_timestamptz"
        | "to_timestamp" => TemporalKind::TimestampTz,
        "localtimestamp" | "make_timestamp" => TemporalKind::Timestamp,
        "current_date" | "make_date" => TemporalKind::Date,
        "current_time" | "localtime" | "make_time" => TemporalKind::Time,
        "make_interval" | "justify_days" | "justify_hours" | "justify_interval" | "age" => {
            TemporalKind::Interval
        }
        _ => return None,
    })
}

/// Bind `name => value` named arguments for the date/time constructors into
/// positional order (Postgres named notation). Omitted `make_interval` fields
/// default to 0; other functions need every parameter.
pub fn bind_named_args(
    func: &str,
    positional: Vec<crate::sql::Expr>,
    named: Vec<(String, crate::sql::Expr)>,
) -> Result<Vec<crate::sql::Expr>> {
    use crate::sql::Expr;
    let f = func.to_ascii_lowercase();
    let params: &[&str] = match f.as_str() {
        "make_interval" => &["years", "months", "weeks", "days", "hours", "mins", "secs"],
        "make_timestamptz" => &["year", "month", "day", "hour", "min", "sec", "timezone"],
        "make_timestamp" => &["year", "month", "day", "hour", "min", "sec"],
        "make_date" => &["year", "month", "day"],
        "make_time" => &["hour", "min", "sec"],
        _ => {
            return Err(EngineError::sql(format!(
                "named arguments are not supported for {func}()"
            )))
        }
    };
    let mut slots: Vec<Option<Expr>> = positional.into_iter().map(Some).collect();
    slots.resize_with(params.len().max(slots.len()), || None);
    for (name, e) in named {
        let i = params.iter().position(|p| *p == name).ok_or_else(|| {
            EngineError::sql(format!("{func}() has no parameter named \"{name}\""))
        })?;
        if slots[i].is_some() {
            return Err(EngineError::sql(format!(
                "argument \"{name}\" specified more than once"
            )));
        }
        slots[i] = Some(e);
    }
    let defaulted = f == "make_interval";
    // Trailing unspecified optional parameters (make_timestamptz's zone) drop.
    while slots.last().is_some_and(Option::is_none) && (defaulted || slots.len() == 7) {
        slots.pop();
    }
    slots
        .into_iter()
        .enumerate()
        .map(|(i, s)| match s {
            Some(e) => Ok(e),
            None if defaulted => Ok(Expr::Int(0)),
            None => Err(EngineError::sql(format!(
                "{func}() requires argument \"{}\"",
                params[i]
            ))),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(s: &str) -> i64 {
        parse_timestamp(s).unwrap()
    }

    #[test]
    fn date_and_timestamp_roundtrip() {
        assert_eq!(fmt_date(parse_date("2024-02-29").unwrap()), "2024-02-29");
        assert_eq!(parse_date("2000-01-01").unwrap(), 0);
        assert!(parse_date("2023-02-29").is_err());
        assert_eq!(
            fmt_timestamp(ts("2024-01-31T03:04:05.5Z")),
            "2024-01-31 03:04:05.5"
        );
        assert_eq!(fmt_timestamp(ts("2024-01-31 03:04")), "2024-01-31 03:04:00");
        assert_eq!(
            fmt_time(parse_time("23:59:59.123456").unwrap()),
            "23:59:59.123456"
        );
        assert_eq!(fmt_date(parse_date("infinity").unwrap()), "infinity");
    }

    #[test]
    fn timestamptz_offsets_and_zones() {
        let utc = Zone::Fixed(0);
        let a = parse_timestamptz("2024-07-01 12:00:00+07", &utc).unwrap();
        let b = parse_timestamptz("2024-07-01T05:00:00Z", &utc).unwrap();
        assert_eq!(a, b);
        let c = parse_timestamptz("2024-07-01 01:00:00 America/New_York", &utc).unwrap();
        assert_eq!(c, b);
        assert_eq!(fmt_timestamptz(b, 0), "2024-07-01 05:00:00+00");
        assert_eq!(fmt_timestamptz(b, 19800), "2024-07-01 10:30:00+05:30");
    }

    #[test]
    fn interval_parse_and_format() {
        let p = |s| fmt_interval(parse_interval(s).unwrap());
        assert_eq!(p("30 days"), "30 days");
        assert_eq!(p("6 hours"), "06:00:00");
        assert_eq!(p("1 mon 2 days 03:04:05"), "1 mon 2 days 03:04:05");
        assert_eq!(p("1 year 2 months"), "1 year 2 mons");
        assert_eq!(p("1.5 hours"), "01:30:00");
        assert_eq!(p("1.5 months"), "1 mon 15 days");
        assert_eq!(p("2 weeks ago"), "-14 days");
        assert_eq!(p("-1 day +01:00:00"), "-1 days +01:00:00");
        assert_eq!(p("P1Y2M3DT4H5M6S"), "1 year 2 mons 3 days 04:05:06");
        assert_eq!(p("0"), "00:00:00");
        assert_eq!(p("1-2"), "1 year 2 mons");
        assert_eq!(p("3 04:05:06"), "3 days 04:05:06");
        assert!(parse_interval("banana").is_err());
    }

    #[test]
    fn month_arithmetic_clamps() {
        let ivl = parse_interval("1 month").unwrap();
        let t = ts_plus(ts("2024-01-31"), ivl).unwrap();
        assert_eq!(fmt_timestamp(t), "2024-02-29 00:00:00");
        let t = ts_plus(ts("2023-01-31"), ivl).unwrap();
        assert_eq!(fmt_timestamp(t), "2023-02-28 00:00:00");
    }

    #[test]
    fn justify_and_diff() {
        let d = ts_diff(
            Temporal::Timestamp(ts("2024-03-02 01:00")),
            Temporal::Timestamp(ts("2024-03-01 00:00")),
        )
        .unwrap();
        assert_eq!(d.render().as_deref(), Some("1 day 01:00:00"));
        let j = justify_days(parse_interval("65 days").unwrap());
        assert_eq!(fmt_interval(j), "2 mons 5 days");
    }
}
