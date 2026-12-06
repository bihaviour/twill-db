//! Mapping the engine's dynamic [`Value`] onto Postgres type OIDs and the wire
//! text/binary encodings (spec 07 — "SHOULD support binary parameter and result
//! formats").
//!
//! The engine is dynamically typed (SQLite-style storage classes), so a column's
//! OID is inferred from its values: a column whose values are all integers is
//! advertised as `int8`, all-real as `float8`, otherwise `text`. NULLs do not
//! constrain the inference. Exact decimals (`NUMERIC`, #135) are advertised as
//! `numeric` (OID 1700) and sent as their exact text, so Bun.sql and
//! node-postgres hand them back as strings, never lossy floats.

use engine::{ColumnType, Decimal, Interval, Temporal, TemporalKind, Value};

// Postgres built-in type OIDs (from pg_type).
pub const OID_BOOL: i32 = 16;
pub const OID_BYTEA: i32 = 17;
pub const OID_INT8: i32 = 20;
pub const OID_INT4: i32 = 23;
pub const OID_TEXT: i32 = 25;
pub const OID_FLOAT8: i32 = 701;
pub const OID_NUMERIC: i32 = 1700;
// Date/time (#137).
pub const OID_DATE: i32 = 1082;
pub const OID_TIME: i32 = 1083;
pub const OID_TIMESTAMP: i32 = 1114;
pub const OID_TIMESTAMPTZ: i32 = 1184;
pub const OID_INTERVAL: i32 = 1186;

/// The Postgres OID of a native date/time kind.
pub fn temporal_oid(k: TemporalKind) -> i32 {
    match k {
        TemporalKind::Date => OID_DATE,
        TemporalKind::Time => OID_TIME,
        TemporalKind::Timestamp => OID_TIMESTAMP,
        TemporalKind::TimestampTz => OID_TIMESTAMPTZ,
        TemporalKind::Interval => OID_INTERVAL,
    }
}

fn oid_temporal(oid: i32) -> Option<TemporalKind> {
    Some(match oid {
        OID_DATE => TemporalKind::Date,
        OID_TIME => TemporalKind::Time,
        OID_TIMESTAMP => TemporalKind::Timestamp,
        OID_TIMESTAMPTZ => TemporalKind::TimestampTz,
        OID_INTERVAL => TemporalKind::Interval,
        _ => return None,
    })
}

/// Map the engine's declared column type to a Postgres type OID. A vector has no
/// core Postgres OID, so it is advertised as text (its `[1,2,3]` literal form),
/// which is exactly how pg-wire clients without the pgvector extension see it.
pub fn column_type_oid(ct: ColumnType) -> i32 {
    match ct {
        ColumnType::Integer => OID_INT8,
        ColumnType::Real => OID_FLOAT8,
        ColumnType::Text => OID_TEXT,
        ColumnType::Blob => OID_BYTEA,
        ColumnType::Vector(_) => OID_TEXT,
        ColumnType::Numeric(_) => OID_NUMERIC,
        ColumnType::Temporal(k) => temporal_oid(k),
    }
}

/// Fixed wire length for a type, or `-1` for variable-length.
pub fn type_len(oid: i32) -> i16 {
    match oid {
        OID_BOOL => 1,
        OID_INT4 => 4,
        OID_INT8 | OID_FLOAT8 => 8,
        OID_DATE => 4,
        OID_TIME | OID_TIMESTAMP | OID_TIMESTAMPTZ => 8,
        OID_INTERVAL => 16,
        _ => -1,
    }
}

/// Infer the column OID for a result column from the values it actually holds.
pub fn infer_column_oid(rows: &[Vec<Value>], col: usize) -> i32 {
    let mut seen = false;
    let mut all_int = true;
    let mut all_real = true;
    let mut all_blob = true;
    // Every value is an integer or NUMERIC, and at least one is NUMERIC.
    let mut any_numeric = false;
    let mut all_exact = true;
    // A column whose non-NULL values all share one date/time kind (#137).
    let mut temporal: Option<Option<TemporalKind>> = None;
    for row in rows {
        if let Some(v) = row.get(col) {
            match (v, temporal) {
                (Value::Null, _) => {}
                (Value::Temporal(t), None) => temporal = Some(Some(t.kind())),
                (Value::Temporal(t), Some(Some(k))) if t.kind() == k => {}
                _ => temporal = Some(None),
            }
        }
        match row.get(col) {
            Some(Value::Null) | None => {}
            Some(Value::Int(_)) => {
                seen = true;
                all_real = false;
                all_blob = false;
            }
            Some(Value::Numeric(_)) => {
                seen = true;
                any_numeric = true;
                all_int = false;
                all_real = false;
                all_blob = false;
            }
            Some(Value::Real(_)) => {
                seen = true;
                all_int = false;
                all_blob = false;
                all_exact = false;
            }
            Some(Value::Blob(_)) => {
                seen = true;
                all_int = false;
                all_real = false;
                all_exact = false;
            }
            // A vector reports as text (its `[1,2,3]` literal).
            Some(Value::Text(_)) | Some(Value::Vector(_)) | Some(Value::Temporal(_)) => {
                seen = true;
                all_int = false;
                all_real = false;
                all_blob = false;
                all_exact = false;
            }
        }
    }
    if let Some(Some(k)) = temporal {
        temporal_oid(k)
    } else if !seen {
        OID_TEXT
    } else if all_int {
        OID_INT8
    } else if all_real {
        OID_FLOAT8
    } else if any_numeric && all_exact {
        OID_NUMERIC
    } else if all_blob {
        OID_BYTEA
    } else {
        OID_TEXT
    }
}

/// Encode a value in the requested format (`0` text, `1` binary). `None` => NULL.
pub fn encode_value(v: &Value, format: i16) -> Option<Vec<u8>> {
    if matches!(v, Value::Null) {
        return None;
    }
    if format == 1 {
        Some(encode_binary(v))
    } else {
        Some(encode_text(v))
    }
}

fn encode_text(v: &Value) -> Vec<u8> {
    match v {
        Value::Null => Vec::new(),
        Value::Int(i) => i.to_string().into_bytes(),
        Value::Real(r) => format_float(*r).into_bytes(),
        Value::Text(s) => s.clone().into_bytes(),
        Value::Blob(b) => hex_bytea(b).into_bytes(),
        Value::Vector(_) => v.render().unwrap_or_default().into_bytes(),
        Value::Numeric(d) => d.to_string().into_bytes(),
        // Postgres text output (DateStyle ISO, IntervalStyle postgres), already
        // rendered in the session zone by the engine.
        Value::Temporal(t) => t.render().into_bytes(),
    }
}

fn encode_binary(v: &Value) -> Vec<u8> {
    match v {
        Value::Null => Vec::new(),
        Value::Int(i) => i.to_be_bytes().to_vec(),
        Value::Real(r) => r.to_bits().to_be_bytes().to_vec(),
        Value::Text(s) => s.clone().into_bytes(),
        Value::Blob(b) => b.clone(),
        // No pg binary wire form for a vector; send its text literal.
        Value::Vector(_) => v.render().unwrap_or_default().into_bytes(),
        Value::Numeric(d) => numeric_binary(&d.to_string()),
        Value::Temporal(t) => temporal_binary(t),
    }
}

/// Postgres binary date/time (`date_send` / `time_send` / `timestamp_send` /
/// `interval_send`): the engine already uses Postgres' representation, so the
/// payload is the big-endian integers — days or microseconds since 2000-01-01
/// (UTC for timestamptz), and `(micros, days, months)` for an interval.
fn temporal_binary(t: &Temporal) -> Vec<u8> {
    match *t {
        Temporal::Date(d) => d.to_be_bytes().to_vec(),
        Temporal::Time(us) | Temporal::Timestamp(us) | Temporal::TimestampTz(us, _) => {
            us.to_be_bytes().to_vec()
        }
        Temporal::Interval(ivl) => {
            let mut b = Vec::with_capacity(16);
            b.extend_from_slice(&ivl.micros.to_be_bytes());
            b.extend_from_slice(&ivl.days.to_be_bytes());
            b.extend_from_slice(&ivl.months.to_be_bytes());
            b
        }
    }
}

/// Decode a bound parameter whose type the client declared in `Parse`: a
/// date/time OID keeps text as text (no numeric inference — `20240101` is a
/// date, not an integer) and decodes the binary wire form; any other OID
/// falls back to [`decode_param`].
pub fn decode_param_typed(bytes: &Option<Vec<u8>>, format: i16, oid: i32) -> Value {
    let (Some(kind), Some(b)) = (oid_temporal(oid), bytes) else {
        return decode_param(bytes, format);
    };
    if format != 1 {
        return Value::Text(String::from_utf8_lossy(b).into_owned());
    }
    let i64_at = |o: usize| {
        b.get(o..o + 8)
            .map(|s| i64::from_be_bytes(s.try_into().unwrap()))
    };
    let i32_at = |o: usize| {
        b.get(o..o + 4)
            .map(|s| i32::from_be_bytes(s.try_into().unwrap()))
    };
    let t = match kind {
        TemporalKind::Date => i32_at(0).map(Temporal::Date),
        TemporalKind::Time => i64_at(0).map(Temporal::Time),
        TemporalKind::Timestamp => i64_at(0).map(Temporal::Timestamp),
        TemporalKind::TimestampTz => i64_at(0).map(|us| Temporal::TimestampTz(us, None)),
        TemporalKind::Interval => match (i64_at(0), i32_at(8), i32_at(12)) {
            (Some(micros), Some(days), Some(months)) => Some(Temporal::Interval(Interval {
                months,
                days,
                micros,
            })),
            _ => None,
        },
    };
    t.map_or(Value::Null, Value::Temporal)
}

/// Postgres binary `numeric` (`numeric_send`): `ndigits`, `weight`, `sign`,
/// `dscale` (big-endian 16-bit), then `ndigits` base-10000 digits, aligned on the
/// decimal point with leading/trailing zero groups stripped.
fn numeric_binary(text: &str) -> Vec<u8> {
    let (neg, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (ip, fp) = body.split_once('.').unwrap_or((body, ""));
    let ip = ip.trim_start_matches('0');
    let group = |s: &str| -> i16 { s.parse().unwrap_or(0) };
    let mut digits: Vec<i16> = Vec::new();
    let ip_padded = format!("{}{ip}", "0".repeat((4 - ip.len() % 4) % 4));
    for i in (0..ip_padded.len()).step_by(4) {
        digits.push(group(&ip_padded[i..i + 4]));
    }
    let mut weight = digits.len() as i16 - 1;
    let fp_padded = format!("{fp}{}", "0".repeat((4 - fp.len() % 4) % 4));
    for i in (0..fp_padded.len()).step_by(4) {
        digits.push(group(&fp_padded[i..i + 4]));
    }
    while digits.first() == Some(&0) {
        digits.remove(0);
        weight -= 1;
    }
    while digits.last() == Some(&0) {
        digits.pop();
    }
    if digits.is_empty() {
        weight = 0;
    }
    let sign: u16 = if neg && !digits.is_empty() { 0x4000 } else { 0 };
    let mut out = Vec::with_capacity(8 + digits.len() * 2);
    out.extend_from_slice(&(digits.len() as i16).to_be_bytes());
    out.extend_from_slice(&weight.to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&(fp.len() as u16).to_be_bytes());
    for d in digits {
        out.extend_from_slice(&d.to_be_bytes());
    }
    out
}

/// Decode a bound parameter into a [`Value`]. Text params are type-inferred
/// (int → real → text) so `WHERE id = $1` matches an integer column; binary
/// params are decoded by their declared length.
pub fn decode_param(bytes: &Option<Vec<u8>>, format: i16) -> Value {
    let Some(bytes) = bytes else {
        return Value::Null;
    };
    if format == 1 {
        match bytes.len() {
            4 => Value::Int(i32::from_be_bytes(bytes[..4].try_into().unwrap()) as i64),
            8 => Value::Int(i64::from_be_bytes(bytes[..8].try_into().unwrap())),
            _ => Value::Text(String::from_utf8_lossy(bytes).into_owned()),
        }
    } else {
        let s = String::from_utf8_lossy(bytes).into_owned();
        if let Ok(i) = s.parse::<i64>() {
            Value::Int(i)
        } else if let Ok(r) = s.parse::<f64>() {
            // Keep the float unless it would lose digits the client sent: a
            // decimal like `12345678901234567890.12` stays exact (NUMERIC).
            match (Decimal::parse(&s), Decimal::from_f64(r)) {
                (Ok(exact), Ok(f)) if exact != f => Value::Numeric(exact),
                _ => Value::Real(r),
            }
        } else {
            Value::Text(s)
        }
    }
}

fn format_float(r: f64) -> String {
    if r.fract() == 0.0 && r.is_finite() && r.abs() < 1e15 {
        format!("{r:.1}")
    } else {
        format!("{r}")
    }
}

/// Postgres `bytea` hex output format: `\x` followed by lowercase hex.
fn hex_bytea(b: &[u8]) -> String {
    let mut s = String::with_capacity(2 + b.len() * 2);
    s.push_str("\\x");
    for byte in b {
        s.push_str(&format!("{byte:02x}"));
    }
    s
}

#[cfg(test)]
mod numeric_tests {
    use super::*;

    /// Decode `numeric_send` output back to (ndigits, weight, sign, dscale, digits).
    fn parts(b: &[u8]) -> (i16, i16, u16, u16, Vec<i16>) {
        let w = |i: usize| [b[i], b[i + 1]];
        let n = i16::from_be_bytes(w(0));
        let digits = (0..n as usize)
            .map(|k| i16::from_be_bytes(w(8 + 2 * k)))
            .collect();
        (
            n,
            i16::from_be_bytes(w(2)),
            u16::from_be_bytes(w(4)),
            u16::from_be_bytes(w(6)),
            digits,
        )
    }

    #[test]
    fn numeric_binary_matches_numeric_send() {
        assert_eq!(
            parts(&numeric_binary("1234.5678")),
            (2, 0, 0, 4, vec![1234, 5678])
        );
        assert_eq!(
            parts(&numeric_binary("-0.0012")),
            (1, -1, 0x4000, 4, vec![12])
        );
        assert_eq!(parts(&numeric_binary("10000")), (1, 1, 0, 0, vec![1]));
        assert_eq!(parts(&numeric_binary("0.00")), (0, 0, 0, 2, vec![]));
        assert_eq!(
            parts(&numeric_binary("12345.5")),
            (3, 1, 0, 1, vec![1, 2345, 5000])
        );
    }

    #[test]
    fn numeric_oid_and_exact_params() {
        let d = |s: &str| Value::Numeric(Decimal::parse(s).unwrap());
        assert_eq!(column_type_oid(ColumnType::Numeric(Some((10, 2)))), 1700);
        // Mixed int + numeric infers numeric; any real makes it text-ish/real.
        let rows = vec![vec![d("1.50")], vec![Value::Int(2)], vec![Value::Null]];
        assert_eq!(infer_column_oid(&rows, 0), OID_NUMERIC);
        let rows = vec![vec![d("1.50")], vec![Value::Real(2.0)]];
        assert_ne!(infer_column_oid(&rows, 0), OID_NUMERIC);
        assert_eq!(encode_value(&d("-0.10"), 0).unwrap(), b"-0.10".to_vec());
        // A text param that a float would truncate stays exact; a short one
        // keeps the pre-#135 float decoding.
        let p = |s: &str| decode_param(&Some(s.as_bytes().to_vec()), 0);
        assert!(matches!(p("12345678901234567890.12"), Value::Numeric(_)));
        assert_eq!(
            p("12345678901234567890.12").render().as_deref(),
            Some("12345678901234567890.12")
        );
        assert!(matches!(p("19.99"), Value::Real(_)));
    }
}
