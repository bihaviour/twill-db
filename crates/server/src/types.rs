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
//!
//! Binary results are encoded by the **advertised** OID, not the value's
//! runtime kind (#158): the engine is dynamically typed, so an integer can sit
//! in a `float8` column or a REAL can come out of an expression typed
//! `numeric`. [`encode_value`] converts the value to the advertised type (exactly
//! where the conversion is lossless) and refuses with a clear error rather than
//! ever sending bytes that disagree with the RowDescription. [`result_oid`] is
//! the one place an engine result column's OID is decided, for both the simple
//! and the extended protocol.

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

/// The advertised OID of an engine result column: its declared type, or `text`
/// when the engine has none. Every protocol path (simple query, portal
/// describe, statement describe) goes through this one function.
pub fn result_oid(ct: Option<ColumnType>) -> i32 {
    ct.map(column_type_oid).unwrap_or(OID_TEXT)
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

/// Encode a value of a column advertised as `oid` in the requested format
/// (`0` text, `1` binary). `Ok(None)` => NULL. Text is the value's own text
/// form (always valid input for the advertised type the engine chose); binary
/// is the advertised type's wire form after converting the value to it, or an
/// error when the value cannot be represented in that type.
pub fn encode_value(v: &Value, oid: i32, format: i16) -> Result<Option<Vec<u8>>, String> {
    if matches!(v, Value::Null) {
        return Ok(None);
    }
    if format == 1 {
        encode_binary(v, oid).map(Some)
    } else {
        Ok(Some(encode_text(v)))
    }
}

/// Encode one result row: column `c` is advertised as `oids[c]` in format
/// `fmt_at(formats, c)` (the protocol's 0/1/N format-code rule).
pub fn encode_row(
    row: &[Value],
    oids: &[i32],
    formats: &[i16],
) -> Result<Vec<Option<Vec<u8>>>, String> {
    row.iter()
        .enumerate()
        .map(|(c, v)| {
            let oid = oids.get(c).copied().unwrap_or(OID_TEXT);
            encode_value(v, oid, format_at(formats, c))
        })
        .collect()
}

/// The format code for column `c`: none → text, one → applies to all, else
/// per-column.
pub fn format_at(formats: &[i16], c: usize) -> i16 {
    match formats.len() {
        0 => 0,
        1 => formats[0],
        _ => formats.get(c).copied().unwrap_or(0),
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

/// The binary wire form of `v` as the type `oid` (see [`encode_value`]).
fn encode_binary(v: &Value, oid: i32) -> Result<Vec<u8>, String> {
    let refuse = |ty: &str| {
        Err(format!(
            "cannot send {} value {} in binary format as type {ty}; request text format for this column",
            v.type_name().to_ascii_lowercase(),
            v.render().map_or_else(|| "NULL".to_string(), |s| format!("{s:?}")),
        ))
    };
    if let Some(kind) = oid_temporal(oid) {
        return match v {
            Value::Temporal(t) if t.kind() == kind => Ok(temporal_binary(t)),
            _ => refuse(kind_name(kind)),
        };
    }
    match oid {
        OID_INT8 => as_i64(v).map_or_else(|| refuse("bigint"), |i| Ok(i.to_be_bytes().to_vec())),
        OID_INT4 => match as_i64(v).and_then(|i| i32::try_from(i).ok()) {
            Some(i) => Ok(i.to_be_bytes().to_vec()),
            None => refuse("integer"),
        },
        OID_FLOAT8 => as_f64(v).map_or_else(
            || refuse("double precision"),
            |f| Ok(f.to_bits().to_be_bytes().to_vec()),
        ),
        OID_NUMERIC => as_decimal(v).map_or_else(|| refuse("numeric"), |d| Ok(numeric_binary(&d))),
        OID_BOOL => match v {
            Value::Int(i) => Ok(vec![(*i != 0) as u8]),
            // Pre-encoded binary (reflected catalog cells, `reflect.rs`).
            Value::Blob(b) if b.len() == 1 => Ok(b.clone()),
            _ => match v.as_bool() {
                Some(b) => Ok(vec![b as u8]),
                None => refuse("boolean"),
            },
        },
        // bytea's binary form is the raw bytes; any other value sends the
        // bytes of its text form (what `convert_to(v::text)` would give).
        OID_BYTEA => match v {
            Value::Blob(b) => Ok(b.clone()),
            other => Ok(encode_text(other)),
        },
        // text's binary form is its UTF-8 — the same bytes as text format.
        OID_TEXT => Ok(encode_text(v)),
        // Any other OID only comes from a canned result whose cells are
        // already in that type's binary form (arrays/records, `reflect.rs`).
        _ => match v {
            Value::Blob(b) => Ok(b.clone()),
            Value::Text(s) => Ok(s.clone().into_bytes()),
            _ => refuse(&format!("oid {oid}")),
        },
    }
}

fn kind_name(k: TemporalKind) -> &'static str {
    match k {
        TemporalKind::Date => "date",
        TemporalKind::Time => "time",
        TemporalKind::Timestamp => "timestamp",
        TemporalKind::TimestampTz => "timestamptz",
        TemporalKind::Interval => "interval",
    }
}

/// `v` as an exact `bigint`: integers, integral finite REAL/NUMERIC within
/// range, and integer text. `None` when that would lose information.
fn as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Int(i) => Some(*i),
        Value::Real(r) if r.is_finite() && r.fract() == 0.0 && r.abs() < 9.2e18 => Some(*r as i64),
        Value::Numeric(d) if d.is_integral() => d.to_i64(),
        Value::Text(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// `v` as `double precision` (Postgres' own int8/numeric → float8 casts round
/// to the nearest double the same way).
fn as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Real(r) => Some(*r),
        Value::Numeric(d) => Some(d.to_f64()),
        Value::Text(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// `v` as an exact `numeric`: a REAL goes through its shortest round-trip
/// decimal text (`0.1` → `0.1`), non-finite REALs to NaN / ±Infinity.
fn as_decimal(v: &Value) -> Option<Decimal> {
    match v {
        Value::Real(r) => Decimal::from_f64(*r).ok(),
        Value::Text(s) => Decimal::parse(s).ok(),
        other => other.as_decimal(),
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
/// decimal point with leading/trailing zero groups stripped. NaN / ±Infinity
/// are the special sign words `0xC000` / `0xD000` / `0xF000` with no digits.
fn numeric_binary(d: &Decimal) -> Vec<u8> {
    if !d.is_finite() {
        let sign: u16 = if d.is_nan() {
            0xC000
        } else if d.is_negative() {
            0xF000
        } else {
            0xD000
        };
        let mut out = vec![0u8; 8];
        out[4..6].copy_from_slice(&sign.to_be_bytes());
        return out;
    }
    let text = d.to_string();
    let (neg, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.as_str()),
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

/// Float text output: integral values below 1e15 print with one fraction digit
/// (`2.0`), others in the shortest round-trip form; the non-finite values are
/// spelled as Postgres' `float8out` does (`NaN` / `Infinity` / `-Infinity`,
/// which drivers parse), never Rust's `inf`.
fn format_float(r: f64) -> String {
    if r.is_nan() {
        return "NaN".to_string();
    }
    if r.is_infinite() {
        return if r > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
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

    fn dec(s: &str) -> Decimal {
        Decimal::parse(s).unwrap()
    }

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
            parts(&numeric_binary(&dec("1234.5678"))),
            (2, 0, 0, 4, vec![1234, 5678])
        );
        assert_eq!(
            parts(&numeric_binary(&dec("-0.0012"))),
            (1, -1, 0x4000, 4, vec![12])
        );
        assert_eq!(parts(&numeric_binary(&dec("10000"))), (1, 1, 0, 0, vec![1]));
        assert_eq!(parts(&numeric_binary(&dec("0.00"))), (0, 0, 0, 2, vec![]));
        assert_eq!(
            parts(&numeric_binary(&dec("12345.5"))),
            (3, 1, 0, 1, vec![1, 2345, 5000])
        );
    }

    #[test]
    fn numeric_binary_special_sign_words() {
        // #155: NaN / +Infinity / -Infinity carry no digits, only the sign word.
        assert_eq!(
            parts(&numeric_binary(&dec("NaN"))),
            (0, 0, 0xC000, 0, vec![])
        );
        assert_eq!(
            parts(&numeric_binary(&dec("Infinity"))),
            (0, 0, 0xD000, 0, vec![])
        );
        assert_eq!(
            parts(&numeric_binary(&dec("-inf"))),
            (0, 0, 0xF000, 0, vec![])
        );
        assert_eq!(format_float(f64::INFINITY), "Infinity");
        assert_eq!(format_float(f64::NEG_INFINITY), "-Infinity");
        assert_eq!(format_float(f64::NAN), "NaN");
    }

    /// #158: binary results follow the advertised OID, not the runtime kind.
    #[test]
    fn binary_results_follow_the_advertised_oid() {
        let bin = |v: Value, oid: i32| encode_value(&v, oid, 1).map(Option::unwrap);
        // An integer in a float8 column is sent as float8 bytes.
        assert_eq!(
            bin(Value::Int(7), OID_FLOAT8).unwrap(),
            7f64.to_bits().to_be_bytes()
        );
        // A REAL under numeric is sent as the exact shortest decimal.
        assert_eq!(
            bin(Value::Real(0.1), OID_NUMERIC).unwrap(),
            numeric_binary(&dec("0.1"))
        );
        assert_eq!(
            bin(Value::Real(f64::NAN), OID_NUMERIC).unwrap(),
            numeric_binary(&Decimal::nan())
        );
        // An integer under numeric, a numeric under float8 / int8.
        assert_eq!(
            bin(Value::Int(3), OID_NUMERIC).unwrap(),
            numeric_binary(&dec("3"))
        );
        assert_eq!(
            bin(Value::Numeric(dec("2.5")), OID_FLOAT8).unwrap(),
            2.5f64.to_bits().to_be_bytes()
        );
        assert_eq!(
            bin(Value::Numeric(dec("4.00")), OID_INT8).unwrap(),
            4i64.to_be_bytes()
        );
        assert_eq!(bin(Value::Real(5.0), OID_INT8).unwrap(), 5i64.to_be_bytes());
        // Text columns carry UTF-8, whatever the runtime kind.
        assert_eq!(bin(Value::Int(42), OID_TEXT).unwrap(), b"42");
        // Lossy or impossible conversions are refused, never mis-encoded.
        for (v, oid) in [
            (Value::Real(1.5), OID_INT8),
            (Value::Numeric(dec("NaN")), OID_INT8),
            (Value::Text("abc".into()), OID_NUMERIC),
            (Value::Text("abc".into()), OID_FLOAT8),
            (Value::Int(i64::MAX), OID_INT4),
            (Value::Int(1), OID_DATE),
        ] {
            let err = bin(v.clone(), oid).unwrap_err();
            assert!(err.contains("binary format"), "{v:?} as {oid}: {err}");
        }
        // Pre-encoded reflected cells pass through under their explicit OIDs.
        assert_eq!(bin(Value::Blob(vec![1]), OID_BOOL).unwrap(), vec![1]);
        assert_eq!(bin(Value::Blob(vec![9, 9]), 2287).unwrap(), vec![9, 9]);
        // Text format is the value's own text form; NULL stays NULL.
        assert_eq!(
            encode_value(&Value::Int(7), OID_FLOAT8, 0),
            Ok(Some(b"7".to_vec()))
        );
        assert_eq!(encode_value(&Value::Null, OID_INT8, 1), Ok(None));
        // One row: per-column OIDs and the 0/1/N format-code rule.
        let row = [Value::Int(1), Value::Text("x".into())];
        let enc = encode_row(&row, &[OID_FLOAT8, OID_TEXT], &[1]).unwrap();
        assert_eq!(enc[0].as_deref(), Some(&1f64.to_bits().to_be_bytes()[..]));
        assert_eq!(enc[1].as_deref(), Some(&b"x"[..]));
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
        assert_eq!(
            encode_value(&d("-0.10"), OID_NUMERIC, 0).unwrap().unwrap(),
            b"-0.10".to_vec()
        );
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
