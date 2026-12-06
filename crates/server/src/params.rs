//! Decoding Bind parameters by the type the client declared in Parse (#157).
//!
//! A client may declare each parameter's type OID in its Parse message
//! (Bun.sql does for numbers and booleans, e.g. `int4`/`float8`/`bool`) and
//! may send the value in binary. A declared parameter is decoded *as that
//! type*, the way Postgres' `*_recv` / `*_in` functions do. A payload that
//! doesn't fit the type is an error, never a guess. Before this, binary
//! parameters were decoded by byte length alone, so an 8-byte `float8` came out
//! as the integer with the same bit pattern and a 1-byte `bool` as text.
//!
//! An undeclared parameter (OID 0) or the `unknown` pseudo-type keeps the
//! length/shape heuristic in [`crate::types::decode_param`]. That is what
//! clients like node-postgres send for every value.

use crate::types::{
    decode_param_typed, OID_BOOL, OID_BYTEA, OID_FLOAT8, OID_INT4, OID_INT8, OID_NUMERIC, OID_TEXT,
};
use engine::{ColumnType, Decimal, Value};

const OID_NAME: i32 = 19;
const OID_INT2: i32 = 21;
const OID_JSON: i32 = 114;
const OID_FLOAT4: i32 = 700;
const OID_BPCHAR: i32 = 1042;
const OID_VARCHAR: i32 = 1043;
const OID_UUID: i32 = 2950;
const OID_JSONB: i32 = 3802;

/// The `unknown` pseudo-type: an untyped literal / parameter, same as OID 0.
const OID_UNKNOWN: i32 = 705;

/// Whether a declared OID leaves the parameter's type to the server.
fn undeclared(oid: i32) -> bool {
    oid == 0 || oid == OID_UNKNOWN
}

/// The OID parameter `i` (0-based) is decoded as: the client's declared OID,
/// else the type the engine inferred from the statement (#132), else `0`
/// (the untyped heuristic).
pub fn effective_oid(declared: &[i32], inferred: &[i32], i: usize) -> i32 {
    let d = declared.get(i).copied().unwrap_or(0);
    if !undeclared(d) {
        return d;
    }
    match inferred.get(i).copied().unwrap_or(0) {
        0 => d,
        oid => oid,
    }
}

/// Fold the engine's per-placeholder inferred types (one per `?`, in text
/// order) onto the wire's `$n` numbering via `order` (the `$n` each `?` came
/// from), mapping each to its OID; `0` where nothing was inferred. A `$n`
/// used more than once takes the first resolved occurrence.
pub fn inferred_oids(engine: &[Option<ColumnType>], order: &[usize], nparams: usize) -> Vec<i32> {
    let mut out = vec![0; nparams];
    for (ty, &n) in engine.iter().zip(order) {
        if let (Some(slot), Some(oid)) = (
            n.checked_sub(1).and_then(|i| out.get_mut(i)),
            ty.and_then(param_type_oid),
        ) {
            if *slot == 0 {
                *slot = oid;
            }
        }
    }
    out
}

/// The OID an inferred column type decodes a parameter as. A vector has no
/// core Postgres type; its `[1,2,3]` text keeps the untyped path.
fn param_type_oid(ty: ColumnType) -> Option<i32> {
    match ty {
        ColumnType::Integer => Some(OID_INT8),
        ColumnType::Real => Some(OID_FLOAT8),
        ColumnType::Numeric(_) => Some(OID_NUMERIC),
        ColumnType::Text => Some(OID_TEXT),
        ColumnType::Blob => Some(OID_BYTEA),
        // A date/time column (#137): its OID routes through the temporal
        // decoder (`types::decode_param_typed`), text or binary.
        ColumnType::Temporal(_) => Some(crate::types::column_type_oid(ty)),
        ColumnType::Vector(_) => None,
    }
}

/// A parameter that does not decode as its declared type: `(SQLSTATE, message)`.
pub type ParamError = (&'static str, String);

/// Decode parameter `idx` (1-based, for messages) of `format` (`0` text, `1`
/// binary) as the declared type `oid`. SQL NULL is NULL whatever the type.
pub fn decode_typed(
    bytes: &Option<Vec<u8>>,
    format: i16,
    oid: i32,
    idx: usize,
) -> Result<Value, ParamError> {
    let Some(b) = bytes else {
        return Ok(Value::Null);
    };
    if !is_modelled(oid) {
        // Date/time OIDs (#137) decode in `types`; the rest fall back to the
        // untyped heuristic there.
        return Ok(decode_param_typed(bytes, format, oid));
    }
    if format == 1 {
        decode_binary(b, oid).ok_or_else(|| {
            (
                "22P03", // invalid_binary_representation
                format!("incorrect binary data format in bind parameter {idx}"),
            )
        })?
    } else {
        let s = std::str::from_utf8(b).map_err(|_| {
            (
                "22021", // character_not_in_repertoire
                "invalid byte sequence for encoding \"UTF8\"".to_string(),
            )
        })?;
        decode_text(s, oid)
    }
}

/// The OIDs decoded strictly; anything else (0, `unknown`, types the engine
/// does not model) falls back to the untyped heuristic.
fn is_modelled(oid: i32) -> bool {
    matches!(
        oid,
        OID_BOOL
            | OID_BYTEA
            | OID_NAME
            | OID_INT8
            | OID_INT2
            | OID_INT4
            | OID_TEXT
            | OID_JSON
            | OID_FLOAT4
            | OID_FLOAT8
            | OID_BPCHAR
            | OID_VARCHAR
            | OID_NUMERIC
            | OID_UUID
            | OID_JSONB
    )
}

/// Binary (`*_recv`) decoding. The outer `None` means the payload has the
/// wrong shape for the type (22P03). The inner `Err` is a well-formed value
/// the engine can't hold (numeric NaN/Infinity).
fn decode_binary(b: &[u8], oid: i32) -> Option<Result<Value, ParamError>> {
    let fixed = |n: usize| (b.len() == n).then_some(b);
    let text = |b: &[u8]| String::from_utf8(b.to_vec()).ok().map(Value::Text);
    let v = match oid {
        OID_BOOL => Value::Int((fixed(1)?[0] != 0) as i64),
        OID_INT2 => Value::Int(i16::from_be_bytes(fixed(2)?.try_into().ok()?) as i64),
        OID_INT4 => Value::Int(i32::from_be_bytes(fixed(4)?.try_into().ok()?) as i64),
        OID_INT8 => Value::Int(i64::from_be_bytes(fixed(8)?.try_into().ok()?)),
        OID_FLOAT4 => Value::Real(f32::from_be_bytes(fixed(4)?.try_into().ok()?) as f64),
        OID_FLOAT8 => Value::Real(f64::from_be_bytes(fixed(8)?.try_into().ok()?)),
        OID_NUMERIC => return numeric_recv(b),
        OID_BYTEA => Value::Blob(b.to_vec()),
        OID_UUID => Value::Text(format_uuid(fixed(16)?)),
        // jsonb_send prefixes a format-version byte (1) to the JSON text.
        OID_JSONB => text(b.strip_prefix(&[1u8])?)?,
        // text / varchar / bpchar / name / json: the UTF-8 bytes themselves.
        _ => text(b)?,
    };
    Some(Ok(v))
}

/// Text (`*_in`) decoding with Postgres' error codes and messages.
fn decode_text(s: &str, oid: i32) -> Result<Value, ParamError> {
    let invalid = |ty: &str| {
        (
            "22P02", // invalid_text_representation
            format!("invalid input syntax for type {ty}: \"{s}\""),
        )
    };
    let int = |ty: &'static str, lo: i64, hi: i64| -> Result<Value, ParamError> {
        let i: i64 = s.trim().parse().map_err(|_| invalid(ty))?;
        if !(lo..=hi).contains(&i) {
            return Err((
                "22003", // numeric_value_out_of_range
                format!("value \"{s}\" is out of range for type {ty}"),
            ));
        }
        Ok(Value::Int(i))
    };
    match oid {
        OID_INT2 => int("smallint", i16::MIN as i64, i16::MAX as i64),
        OID_INT4 => int("integer", i32::MIN as i64, i32::MAX as i64),
        OID_INT8 => int("bigint", i64::MIN, i64::MAX),
        OID_FLOAT4 | OID_FLOAT8 => s
            .trim()
            .parse::<f64>()
            .map(Value::Real)
            .map_err(|_| invalid("double precision")),
        OID_NUMERIC => Decimal::parse(s).map(Value::Numeric).map_err(|e| {
            let msg = e.to_string();
            let code = if msg.starts_with("value overflows") {
                "22003"
            } else {
                "22P02"
            };
            (code, msg)
        }),
        OID_BOOL => parse_bool(s)
            .map(|b| Value::Int(b as i64))
            .ok_or_else(|| invalid("boolean")),
        OID_BYTEA => Ok(Value::Blob(parse_bytea(s).ok_or_else(|| invalid("bytea"))?)),
        // text / varchar / bpchar / name / json / jsonb / uuid stay text: a
        // declared `text` "007" must not turn into the integer 7.
        _ => Ok(Value::Text(s.to_string())),
    }
}

/// Postgres `boolin`: case-insensitive, trimmed, and any unique prefix of
/// true/false/yes/no, plus on/off and 1/0.
fn parse_bool(s: &str) -> Option<bool> {
    let t = s.trim().to_ascii_lowercase();
    if t.is_empty() {
        return None;
    }
    let prefix_of = |word: &str| word.starts_with(t.as_str());
    match t.as_str() {
        "1" | "on" => Some(true),
        "0" | "of" | "off" => Some(false),
        _ if prefix_of("true") || prefix_of("yes") => Some(true),
        _ if prefix_of("false") || prefix_of("no") => Some(false),
        _ => None,
    }
}

/// Postgres `byteain` hex format (`\x0a1b…`). Anything else is taken as the
/// raw bytes (the escape format's plain-ASCII case).
fn parse_bytea(s: &str) -> Option<Vec<u8>> {
    let Some(hex) = s.strip_prefix("\\x") else {
        return Some(s.as_bytes().to_vec());
    };
    if hex.len() % 2 != 0 {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok())
        .collect()
}

fn format_uuid(b: &[u8]) -> String {
    let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

/// Postgres `numeric_recv`: `ndigits`, `weight`, `sign`, `dscale` (16-bit,
/// big-endian), then `ndigits` base-10000 digits. Rebuilt exactly at `dscale`.
fn numeric_recv(b: &[u8]) -> Option<Result<Value, ParamError>> {
    let word = |i: usize| -> Option<u16> { Some(u16::from_be_bytes([*b.get(i)?, *b.get(i + 1)?])) };
    let ndigits = word(0)? as i16;
    let weight = word(2)? as i16 as i64;
    let sign = word(4)?;
    let dscale = word(6)?;
    if ndigits < 0 || b.len() != 8 + 2 * ndigits as usize || dscale > 0x3FFF {
        return None;
    }
    // The sign word; NaN / ±Infinity are the special words (#155).
    let neg = match sign {
        0x0000 => false,
        0x4000 => true,
        0xC000 => return Some(Ok(Value::Numeric(Decimal::nan()))),
        0xD000 => return Some(Ok(Value::Numeric(Decimal::infinity(false)))),
        0xF000 => return Some(Ok(Value::Numeric(Decimal::infinity(true)))),
        _ => return None,
    };
    let mut digits = String::with_capacity(4 * ndigits as usize);
    for k in 0..ndigits as usize {
        let d = word(8 + 2 * k)?;
        if d > 9999 {
            return None;
        }
        digits.push_str(&format!("{d:04}"));
    }
    if digits.is_empty() {
        digits.push('0');
    }
    // `digits` is the value scaled by 10000^(ndigits - 1 - weight).
    let exp = (weight - (ndigits as i64 - 1)) * 4;
    let sign = if neg { "-" } else { "" };
    let d = Decimal::parse(&format!("{sign}{digits}e{exp}")).ok()?;
    Some(Ok(Value::Numeric(d.round(dscale as i64))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bin(oid: i32, b: &[u8]) -> Result<Value, ParamError> {
        decode_typed(&Some(b.to_vec()), 1, oid, 1)
    }

    fn txt(oid: i32, s: &str) -> Result<Value, ParamError> {
        decode_typed(&Some(s.as_bytes().to_vec()), 0, oid, 1)
    }

    fn numeric_send(ndigits: i16, weight: i16, sign: u16, dscale: u16, d: &[i16]) -> Vec<u8> {
        let mut v = Vec::new();
        for w in [ndigits as u16, weight as u16, sign, dscale] {
            v.extend_from_slice(&w.to_be_bytes());
        }
        for x in d {
            v.extend_from_slice(&x.to_be_bytes());
        }
        v
    }

    #[test]
    fn binary_scalars_decode_by_declared_type() {
        // The bug: an 8-byte float8 used to come out as an int8 bit pattern.
        assert_eq!(bin(OID_FLOAT8, &1.5f64.to_be_bytes()), Ok(Value::Real(1.5)));
        assert_eq!(bin(OID_FLOAT4, &0.5f32.to_be_bytes()), Ok(Value::Real(0.5)));
        assert_eq!(bin(OID_INT8, &(-7i64).to_be_bytes()), Ok(Value::Int(-7)));
        assert_eq!(bin(OID_INT4, &42i32.to_be_bytes()), Ok(Value::Int(42)));
        assert_eq!(bin(OID_INT2, &(-3i16).to_be_bytes()), Ok(Value::Int(-3)));
        assert_eq!(bin(OID_BOOL, &[1]), Ok(Value::Int(1)));
        assert_eq!(bin(OID_BOOL, &[0]), Ok(Value::Int(0)));
        assert_eq!(bin(OID_TEXT, b"007"), Ok(Value::Text("007".into())));
        assert_eq!(bin(OID_VARCHAR, b"hi"), Ok(Value::Text("hi".into())));
        assert_eq!(bin(OID_BYTEA, &[0, 255]), Ok(Value::Blob(vec![0, 255])));
        assert_eq!(
            bin(OID_JSONB, b"\x01{\"a\":1}"),
            Ok(Value::Text("{\"a\":1}".into()))
        );
        let uuid: Vec<u8> = (0u8..16).collect();
        assert_eq!(
            bin(OID_UUID, &uuid),
            Ok(Value::Text("00010203-0405-0607-0809-0a0b0c0d0e0f".into()))
        );
        // Undeclared keeps the length heuristic.
        assert_eq!(bin(0, &5i32.to_be_bytes()), Ok(Value::Int(5)));
    }

    #[test]
    fn malformed_binary_is_22p03_not_a_guess() {
        for (oid, b) in [
            (OID_INT4, vec![0u8; 8]),
            (OID_FLOAT8, vec![0u8; 4]),
            (OID_BOOL, vec![]),
            (OID_UUID, vec![0u8; 4]),
            (OID_JSONB, b"{}".to_vec()),
            (OID_TEXT, vec![0xff, 0xfe]),
            (OID_NUMERIC, vec![0, 1]),
            (OID_NUMERIC, numeric_send(1, 0, 0, 0, &[10000])),
            (OID_NUMERIC, numeric_send(1, 0, 0x1234, 0, &[1])),
        ] {
            let e = bin(oid, &b).unwrap_err();
            assert_eq!(e.0, "22P03", "oid {oid}: {e:?}");
            assert_eq!(e.1, "incorrect binary data format in bind parameter 1");
        }
    }

    #[test]
    fn binary_numeric_is_exact() {
        let n = |b: Vec<u8>| bin(OID_NUMERIC, &b).unwrap().render().unwrap();
        assert_eq!(n(numeric_send(2, 0, 0, 4, &[1234, 5678])), "1234.5678");
        assert_eq!(n(numeric_send(1, -1, 0x4000, 4, &[12])), "-0.0012");
        assert_eq!(n(numeric_send(1, 1, 0, 0, &[1])), "10000");
        assert_eq!(n(numeric_send(0, 0, 0, 2, &[])), "0.00");
        assert_eq!(n(numeric_send(3, 1, 0, 1, &[1, 2345, 5000])), "12345.5");
        // 22 significant digits: beyond any float.
        assert_eq!(
            n(numeric_send(
                6,
                4,
                0,
                2,
                &[1234, 5678, 9012, 3456, 7890, 9000]
            )),
            "12345678901234567890.90"
        );
        // #155: the special sign words decode to NaN / ±Infinity.
        assert_eq!(n(numeric_send(0, 0, 0xC000, 0, &[])), "NaN");
        assert_eq!(n(numeric_send(0, 0, 0xD000, 0, &[])), "Infinity");
        assert_eq!(n(numeric_send(0, 0, 0xF000, 0, &[])), "-Infinity");
        assert!(bin(OID_NUMERIC, &numeric_send(0, 0, 0x8000, 0, &[])).is_err());
    }

    #[test]
    fn text_params_parse_by_declared_type() {
        assert_eq!(txt(OID_TEXT, "007"), Ok(Value::Text("007".into())));
        assert_eq!(txt(OID_FLOAT8, "2"), Ok(Value::Real(2.0)));
        assert_eq!(txt(OID_INT8, " 12 "), Ok(Value::Int(12)));
        assert_eq!(
            txt(OID_NUMERIC, "12345678901234567890.125")
                .unwrap()
                .render()
                .as_deref(),
            Some("12345678901234567890.125")
        );
        assert_eq!(
            txt(OID_NUMERIC, "1.50").unwrap().render().as_deref(),
            Some("1.50")
        );
        assert_eq!(txt(OID_BOOL, "t"), Ok(Value::Int(1)));
        assert_eq!(txt(OID_BOOL, "Off"), Ok(Value::Int(0)));
        assert_eq!(txt(OID_BOOL, "ye"), Ok(Value::Int(1)));
        assert_eq!(txt(OID_BYTEA, "\\x00ff"), Ok(Value::Blob(vec![0, 255])));
        assert_eq!(
            txt(OID_UUID, "00000000-0000-0000-0000-000000000000")
                .unwrap()
                .render()
                .as_deref(),
            Some("00000000-0000-0000-0000-000000000000")
        );
        // Undeclared keeps inference.
        assert_eq!(txt(0, "7"), Ok(Value::Int(7)));
        assert_eq!(decode_typed(&None, 1, OID_INT4, 1), Ok(Value::Null));

        let e = txt(OID_INT4, "1.5").unwrap_err();
        assert_eq!(
            e,
            (
                "22P02",
                "invalid input syntax for type integer: \"1.5\"".into()
            )
        );
        let e = txt(OID_INT4, "3000000000").unwrap_err();
        assert_eq!(e.0, "22003");
        assert_eq!(txt(OID_INT2, "40000").unwrap_err().0, "22003");
        assert_eq!(txt(OID_FLOAT8, "abc").unwrap_err().0, "22P02");
        assert_eq!(txt(OID_NUMERIC, "1.2.3").unwrap_err().0, "22P02");
        assert_eq!(txt(OID_BOOL, "maybe").unwrap_err().0, "22P02");
        assert_eq!(txt(OID_BYTEA, "\\x0").unwrap_err().0, "22P02");
    }
}
