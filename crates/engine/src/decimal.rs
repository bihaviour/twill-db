//! Exact arbitrary-precision decimal arithmetic for `NUMERIC` / `DECIMAL`
//! (issue #135). Hand-rolled (no crate, per the dependency rule): a sign, an
//! unsigned magnitude in little-endian base-10⁹ limbs, and a decimal `scale`
//! (digits after the point), so the value is `±mag × 10^-scale`.
//!
//! Semantics follow PostgreSQL's `numeric`:
//! - `+`/`-` keep `max(scale)`, `*` keeps `scale₁ + scale₂`, `/` picks its
//!   result scale with Postgres' `select_div_scale` rule (≥ 16 significant
//!   digits) and rounds the last digit, `%` is the truncated remainder with the
//!   dividend's sign;
//! - every rounding (scale coercion, `round`, division) is **half away from
//!   zero**;
//! - a typmod `NUMERIC(p,s)` rounds to `s` digits then fails with
//!   `numeric field overflow` (SQLSTATE 22003) if more than `p - s` integer
//!   digits remain.
//!
//! Values are kept at their exact scale (`1.50` stays `1.50`); equality and
//! ordering are numeric (`1.5 = 1.50`).
//!
//! The Postgres 14+ special values `NaN`, `Infinity` and `-Infinity` (#155)
//! are modelled too: `NaN = NaN` and `NaN` sorts above every other value,
//! `Infinity - Infinity` and `0 * Infinity` are `NaN`, a finite value divided
//! by `±Infinity` is `0`, and a typmod column rejects infinities (but not
//! `NaN`) with `numeric field overflow`.

use std::cmp::Ordering;
use std::fmt;

use crate::error::{EngineError, Result};
use crate::value::Value;

const BASE: u64 = 1_000_000_000;
/// Largest declarable precision (`NUMERIC(p,s)`), as in Postgres.
pub const MAX_PRECISION: u32 = 1000;
/// Hard limits on a value's shape (Postgres: 131072 integer digits, 16383
/// fraction digits) — they also bound the work any one operation can do.
const MAX_INT_DIGITS: i64 = 131_072;
const MAX_SCALE: i64 = 16_383;
/// Postgres `NUMERIC_MIN_SIG_DIGITS` / `NUMERIC_MAX_DISPLAY_SCALE` (division).
const MIN_SIG_DIGITS: i64 = 16;
const MAX_DISPLAY_SCALE: i64 = 1000;

/// A numeric failure; renders to the Postgres error text (the server maps the
/// prefix onto the SQLSTATE).
#[derive(Clone, Debug, PartialEq)]
pub enum NumError {
    /// Typmod overflow — SQLSTATE 22003.
    FieldOverflow { precision: u32, scale: u32 },
    /// `±Infinity` into a typmod column — SQLSTATE 22003.
    InfiniteFieldOverflow { precision: u32, scale: u32 },
    /// Beyond the representable shape — SQLSTATE 22003.
    OutOfRange,
    /// SQLSTATE 22012.
    DivisionByZero,
    /// Unparseable text — SQLSTATE 22P02.
    InvalidSyntax(String),
}

impl fmt::Display for NumError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NumError::FieldOverflow { precision, scale } => {
                let digits = precision - scale;
                let bound = if digits == 0 {
                    "1".to_string()
                } else {
                    format!("10^{digits}")
                };
                write!(
                    f,
                    "numeric field overflow: a field with precision {precision}, scale {scale} \
                     must round to an absolute value less than {bound}"
                )
            }
            NumError::InfiniteFieldOverflow { precision, scale } => write!(
                f,
                "numeric field overflow: a field with precision {precision}, scale {scale} \
                 cannot hold an infinite value"
            ),
            NumError::OutOfRange => write!(f, "value overflows numeric format"),
            NumError::DivisionByZero => write!(f, "division by zero"),
            NumError::InvalidSyntax(s) => {
                write!(f, "invalid input syntax for type numeric: \"{s}\"")
            }
        }
    }
}

impl From<NumError> for EngineError {
    fn from(e: NumError) -> EngineError {
        EngineError::sql(e.to_string())
    }
}

// ---- Value-level glue (kept here so value.rs/exec.rs stay thin) -----------

/// An arithmetic operator routed to exact decimal math.
#[derive(Clone, Copy, Debug)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

/// The exact operand view for mixed arithmetic/comparison with a NUMERIC:
/// integers widen exactly, text parses (Postgres resolves an unknown literal to
/// numeric). `None` for REAL (numeric ⊕ real is real) and non-numeric kinds.
fn exact_operand(v: &Value) -> Option<std::result::Result<Decimal, NumError>> {
    match v {
        Value::Int(i) => Some(Ok(Decimal::from_i64(*i))),
        Value::Numeric(d) => Some(Ok(d.clone())),
        Value::Text(s) => Some(Decimal::parse(s)),
        _ => None,
    }
}

/// Exact `l op r` when either side is NUMERIC and the other is an integer,
/// numeric, or numeric text. `None` means "not a numeric operation" — the
/// caller's float/int path handles it (so `numeric ⊕ real` stays REAL, as in
/// Postgres). NULLs are the caller's concern.
pub fn numeric_arith(op: ArithOp, l: &Value, r: &Value) -> Option<Result<Value>> {
    if !matches!(l, Value::Numeric(_)) && !matches!(r, Value::Numeric(_)) {
        return None;
    }
    let (a, b) = (exact_operand(l)?, exact_operand(r)?);
    let go = || -> std::result::Result<Decimal, NumError> {
        let (a, b) = (a?, b?);
        match op {
            ArithOp::Add => a.add(&b),
            ArithOp::Sub => a.sub(&b),
            ArithOp::Mul => a.mul(&b),
            ArithOp::Div => a.div(&b),
            ArithOp::Mod => a.rem(&b),
        }
    };
    Some(go().map(Value::Numeric).map_err(EngineError::from))
}

/// Exact ordering when either side is NUMERIC and the other is an integer,
/// numeric, or parseable text; `None` otherwise (REAL compares as `f64`).
pub fn numeric_cmp(l: &Value, r: &Value) -> Option<Ordering> {
    if !matches!(l, Value::Numeric(_)) && !matches!(r, Value::Numeric(_)) {
        return None;
    }
    let a = exact_operand(l)?.ok()?;
    let b = exact_operand(r)?.ok()?;
    Some(a.cmp(&b))
}

/// Convert a value to NUMERIC (column coercion and `::numeric[(p,s)]`), then
/// apply the optional `(precision, scale)` typmod. NULL stays NULL.
pub fn to_numeric(v: Value, typmod: Option<(u16, u16)>) -> Result<Value> {
    let d = match v {
        Value::Null => return Ok(Value::Null),
        Value::Int(i) => Decimal::from_i64(i),
        Value::Real(r) => Decimal::from_f64(r)?,
        Value::Numeric(d) => d,
        Value::Text(s) => Decimal::parse(&s)?,
        other => {
            return Err(EngineError::sql(format!(
                "cannot cast {} to numeric",
                other.type_name()
            )))
        }
    };
    let d = match typmod {
        Some((p, s)) => d.apply_typmod(p as u32, s as u32)?,
        None => d,
    };
    Ok(Value::Numeric(d))
}

/// Validate a declared `NUMERIC(p[,s])` typmod (Postgres' limits and messages).
pub fn check_typmod(precision: i64, scale: i64) -> Result<(u16, u16)> {
    if !(1..=MAX_PRECISION as i64).contains(&precision) {
        return Err(EngineError::sql(format!(
            "NUMERIC precision {precision} must be between 1 and {MAX_PRECISION}"
        )));
    }
    if !(0..=precision).contains(&scale) {
        return Err(EngineError::sql(format!(
            "NUMERIC scale {scale} must be between 0 and precision {precision}"
        )));
    }
    Ok((precision as u16, scale as u16))
}

/// An exact decimal, or one of the special values. Invariant: `mag` has no
/// most-significant zero limbs (an empty `mag` is zero) and zero is never
/// negative. A special value has an empty `mag` and scale 0; `neg` carries the
/// sign of an infinity and is false for `NaN`.
#[derive(Clone, Debug)]
pub struct Decimal {
    kind: Kind,
    neg: bool,
    mag: Vec<u32>,
    scale: u32,
}

/// Finite, or one of Postgres' special numeric values (#155).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Finite,
    NaN,
    Inf,
}

/// How [`Decimal::rescale`] treats the dropped digits.
#[derive(Clone, Copy)]
enum Rounding {
    HalfAwayFromZero,
    Truncate,
    Ceil,
    Floor,
}

impl Decimal {
    fn from_parts(neg: bool, mut mag: Vec<u32>, scale: u32) -> Decimal {
        trim(&mut mag);
        let neg = neg && !mag.is_empty();
        Decimal {
            kind: Kind::Finite,
            neg,
            mag,
            scale,
        }
    }

    fn special(kind: Kind, neg: bool) -> Decimal {
        Decimal {
            kind,
            neg: neg && kind == Kind::Inf,
            mag: Vec::new(),
            scale: 0,
        }
    }

    /// `NaN`.
    pub fn nan() -> Decimal {
        Decimal::special(Kind::NaN, false)
    }

    /// `Infinity`, or `-Infinity` when `neg`.
    pub fn infinity(neg: bool) -> Decimal {
        Decimal::special(Kind::Inf, neg)
    }

    pub fn is_nan(&self) -> bool {
        self.kind == Kind::NaN
    }

    /// `Infinity` or `-Infinity`.
    pub fn is_infinite(&self) -> bool {
        self.kind == Kind::Inf
    }

    /// Neither `NaN` nor an infinity.
    pub fn is_finite(&self) -> bool {
        self.kind == Kind::Finite
    }

    pub fn zero() -> Decimal {
        Decimal::from_parts(false, Vec::new(), 0)
    }

    pub fn from_i64(i: i64) -> Decimal {
        let mut u = i.unsigned_abs();
        let mut mag = Vec::with_capacity(3);
        while u > 0 {
            mag.push((u % BASE) as u32);
            u /= BASE;
        }
        Decimal::from_parts(i < 0, mag, 0)
    }

    /// Digits after the decimal point.
    pub fn scale(&self) -> u32 {
        self.scale
    }

    pub fn is_zero(&self) -> bool {
        self.is_finite() && self.mag.is_empty()
    }

    pub fn is_negative(&self) -> bool {
        self.neg
    }

    /// `-1`, `0` or `1` (an infinity has its sign; `NaN` reports `0` — the
    /// SQL `sign()` maps it to `NaN` itself).
    pub fn signum(&self) -> i64 {
        if self.is_zero() || self.is_nan() {
            0
        } else if self.neg {
            -1
        } else {
            1
        }
    }

    /// Parse `[+-]digits[.digits][e[+-]digits]` (surrounding whitespace allowed).
    /// The scale is the literal's fraction length less the exponent, so `2.50`
    /// keeps scale 2 and `1.5e1` is `15` (scale 0). The special values are
    /// `NaN` and `[+-]Infinity` / `[+-]inf`, case-insensitive (Postgres 14+).
    pub fn parse(text: &str) -> std::result::Result<Decimal, NumError> {
        let bad = || NumError::InvalidSyntax(text.to_string());
        let s = text.trim();
        if let Some(d) = parse_special(s) {
            return Ok(d);
        }
        let (neg, body) = match s.as_bytes().first() {
            Some(b'-') => (true, &s[1..]),
            Some(b'+') => (false, &s[1..]),
            _ => (false, s),
        };
        let (mant, exp) = match body.find(['e', 'E']) {
            Some(i) => (&body[..i], Some(&body[i + 1..])),
            None => (body, None),
        };
        let (ip, fp) = match mant.find('.') {
            Some(i) => (&mant[..i], &mant[i + 1..]),
            None => (mant, ""),
        };
        let all_digits = |t: &str| t.bytes().all(|c| c.is_ascii_digit());
        if (ip.is_empty() && fp.is_empty()) || !all_digits(ip) || !all_digits(fp) {
            return Err(bad());
        }
        let exp: i64 = match exp {
            None => 0,
            Some(e) => {
                let digits = e.strip_prefix(['+', '-']).unwrap_or(e);
                if digits.is_empty() || !all_digits(digits) {
                    return Err(bad());
                }
                // Anything this large is out of range whatever the mantissa.
                if digits.len() > 9 {
                    return Err(NumError::OutOfRange);
                }
                e.parse().map_err(|_| bad())?
            }
        };
        let mut digits = String::with_capacity(ip.len() + fp.len());
        digits.push_str(ip);
        digits.push_str(fp);
        let mut scale = fp.len() as i64 - exp;
        let is_zero = digits.bytes().all(|c| c == b'0');
        if scale < 0 {
            if !is_zero {
                if digits.len() as i64 - scale > MAX_INT_DIGITS {
                    return Err(NumError::OutOfRange);
                }
                digits.push_str(&"0".repeat((-scale) as usize));
            }
            scale = 0;
        }
        if scale > MAX_SCALE {
            return Err(NumError::OutOfRange);
        }
        Decimal::from_parts(neg, mag_from_digits(&digits), scale as u32).checked()
    }

    /// Convert a float through its shortest round-tripping decimal text (the
    /// same digits Rust/JS print), so `0.1::numeric` is exactly `0.1`. A
    /// non-finite float becomes the matching special value.
    pub fn from_f64(x: f64) -> std::result::Result<Decimal, NumError> {
        if x.is_nan() {
            return Ok(Decimal::nan());
        }
        if x.is_infinite() {
            return Ok(Decimal::infinity(x < 0.0));
        }
        Decimal::parse(&format!("{x}"))
    }

    /// Nearest `f64` (correctly rounded from the exact decimal text).
    pub fn to_f64(&self) -> f64 {
        match self.kind {
            Kind::NaN => f64::NAN,
            Kind::Inf if self.neg => f64::NEG_INFINITY,
            Kind::Inf => f64::INFINITY,
            Kind::Finite => self.to_string().parse().unwrap_or(f64::NAN),
        }
    }

    /// Round half away from zero to an integer; `None` if outside `i64` or
    /// not finite.
    pub fn to_i64(&self) -> Option<i64> {
        if !self.is_finite() {
            return None;
        }
        let r = self.round(0);
        if r.mag.len() > 3 {
            return None;
        }
        let mut u: u128 = 0;
        for limb in r.mag.iter().rev() {
            u = u * BASE as u128 + *limb as u128;
        }
        if r.neg {
            if u <= i64::MAX as u128 + 1 {
                Some((u as i128).wrapping_neg() as i64)
            } else {
                None
            }
        } else {
            i64::try_from(u).ok()
        }
    }

    /// True when finite with no nonzero fraction digit.
    pub fn is_integral(&self) -> bool {
        self.is_finite() && self.trunc(0) == *self
    }

    pub fn neg(&self) -> Decimal {
        match self.kind {
            Kind::Finite => Decimal::from_parts(!self.neg, self.mag.clone(), self.scale),
            kind => Decimal::special(kind, !self.neg),
        }
    }

    pub fn abs(&self) -> Decimal {
        match self.kind {
            Kind::Finite => Decimal::from_parts(false, self.mag.clone(), self.scale),
            kind => Decimal::special(kind, false),
        }
    }

    /// Strip trailing fraction zeros (`1.500` → `1.5`, `2.00` → `2`): the
    /// canonical form for hashing/grouping keys, where `1.5 = 1.50`.
    pub fn normalized(&self) -> Decimal {
        if !self.is_finite() {
            return self.clone();
        }
        let digits = mag_to_digits(&self.mag);
        let zeros = digits.bytes().rev().take_while(|c| *c == b'0').count();
        let drop = zeros.min(self.scale as usize);
        if self.is_zero() {
            return Decimal::zero();
        }
        Decimal::from_parts(
            self.neg,
            mag_from_digits(&digits[..digits.len() - drop]),
            self.scale - drop as u32,
        )
    }

    pub fn add(&self, o: &Decimal) -> std::result::Result<Decimal, NumError> {
        match (self.kind, o.kind) {
            (Kind::NaN, _) | (_, Kind::NaN) => return Ok(Decimal::nan()),
            // Infinity + -Infinity is NaN; otherwise the infinity wins.
            (Kind::Inf, Kind::Inf) if self.neg != o.neg => return Ok(Decimal::nan()),
            (Kind::Inf, _) => return Ok(self.clone()),
            (_, Kind::Inf) => return Ok(o.clone()),
            (Kind::Finite, Kind::Finite) => {}
        }
        let s = self.scale.max(o.scale);
        add_signed(self.neg, &self.aligned(s), o.neg, &o.aligned(s), s).checked()
    }

    pub fn sub(&self, o: &Decimal) -> std::result::Result<Decimal, NumError> {
        self.add(&o.neg())
    }

    pub fn mul(&self, o: &Decimal) -> std::result::Result<Decimal, NumError> {
        if self.is_nan() || o.is_nan() {
            return Ok(Decimal::nan());
        }
        if self.is_infinite() || o.is_infinite() {
            // 0 * Infinity is NaN; otherwise the signs multiply.
            if self.is_zero() || o.is_zero() {
                return Ok(Decimal::nan());
            }
            return Ok(Decimal::infinity(self.is_negative() != o.is_negative()));
        }
        if self.scale as i64 + o.scale as i64 > MAX_SCALE {
            return Err(NumError::OutOfRange);
        }
        Decimal::from_parts(
            self.neg != o.neg,
            mag_mul(&self.mag, &o.mag),
            self.scale + o.scale,
        )
        .checked()
    }

    /// Postgres `numeric_div`: the result scale comes from [`div_scale`], the
    /// last digit rounded half away from zero.
    pub fn div(&self, o: &Decimal) -> std::result::Result<Decimal, NumError> {
        if self.is_nan() || o.is_nan() {
            return Ok(Decimal::nan());
        }
        if self.is_infinite() {
            if o.is_infinite() {
                return Ok(Decimal::nan()); // Infinity / Infinity
            }
            if o.is_zero() {
                return Err(NumError::DivisionByZero);
            }
            return Ok(Decimal::infinity(self.neg != o.neg));
        }
        if o.is_infinite() {
            return Ok(Decimal::zero()); // finite / Infinity
        }
        if o.is_zero() {
            return Err(NumError::DivisionByZero);
        }
        self.div_to_scale(o, div_scale(self, o))
    }

    /// `self / o` rounded (half away from zero) to exactly `rscale` digits.
    fn div_to_scale(&self, o: &Decimal, rscale: u32) -> std::result::Result<Decimal, NumError> {
        // q = (A·10^-sa) / (B·10^-sb) · 10^rscale, plus one guard digit.
        let exp = rscale as i64 + o.scale as i64 - self.scale as i64 + 1;
        if exp.abs() > MAX_INT_DIGITS + MAX_SCALE {
            return Err(NumError::OutOfRange);
        }
        let (num, den) = if exp >= 0 {
            (mul_pow10(&self.mag, exp as u32), o.mag.clone())
        } else {
            (self.mag.clone(), mul_pow10(&o.mag, (-exp) as u32))
        };
        let (q, _) = mag_divrem(&num, &den);
        let (q, guard) = divrem_small(&q, 10);
        let q = if guard >= 5 { add_small(&q, 1) } else { q };
        Decimal::from_parts(self.neg != o.neg, q, rscale).checked()
    }

    /// Truncated remainder (`x - trunc(x/y)·y`) at `max(scale)`, carrying the
    /// dividend's sign — Postgres `numeric_mod`.
    pub fn rem(&self, o: &Decimal) -> std::result::Result<Decimal, NumError> {
        if self.is_nan() || o.is_nan() {
            return Ok(Decimal::nan());
        }
        if o.is_zero() {
            return Err(NumError::DivisionByZero);
        }
        if self.is_infinite() {
            return Ok(Decimal::nan()); // Infinity % any nonzero
        }
        if o.is_infinite() {
            return Ok(self.clone()); // finite % Infinity is the dividend
        }
        let s = self.scale.max(o.scale);
        let (_, r) = mag_divrem(&self.aligned(s), &o.aligned(s));
        Ok(Decimal::from_parts(self.neg, r, s))
    }

    /// `round(x, s)`: half away from zero to `s` fraction digits (a negative `s`
    /// rounds left of the point: `round(1250, -2)` = `1300`).
    pub fn round(&self, s: i64) -> Decimal {
        self.rescale(s, Rounding::HalfAwayFromZero)
    }

    /// `trunc(x, s)`: toward zero at `s` fraction digits.
    pub fn trunc(&self, s: i64) -> Decimal {
        self.rescale(s, Rounding::Truncate)
    }

    pub fn ceil(&self) -> Decimal {
        self.rescale(0, Rounding::Ceil)
    }

    pub fn floor(&self) -> Decimal {
        self.rescale(0, Rounding::Floor)
    }

    /// Coerce to `NUMERIC(precision, scale)`: round to `scale` digits, then fail
    /// with `numeric field overflow` if more than `precision` digits remain.
    pub fn apply_typmod(
        &self,
        precision: u32,
        scale: u32,
    ) -> std::result::Result<Decimal, NumError> {
        match self.kind {
            Kind::NaN => return Ok(self.clone()),
            Kind::Inf => return Err(NumError::InfiniteFieldOverflow { precision, scale }),
            Kind::Finite => {}
        }
        let r = self.round(scale as i64);
        if ndigits(&r.mag) > precision {
            return Err(NumError::FieldOverflow { precision, scale });
        }
        Ok(r)
    }

    /// The magnitude scaled up to `s` (≥ `self.scale`) fraction digits.
    fn aligned(&self, s: u32) -> Vec<u32> {
        mul_pow10(&self.mag, s - self.scale)
    }

    fn rescale(&self, s: i64, mode: Rounding) -> Decimal {
        if !self.is_finite() {
            return self.clone(); // round/trunc/ceil/floor keep a special value
        }
        let s = s.clamp(-MAX_INT_DIGITS, MAX_SCALE);
        let cur = self.scale as i64;
        if s >= cur {
            return Decimal::from_parts(self.neg, mul_pow10(&self.mag, (s - cur) as u32), s as u32);
        }
        let drop = (cur - s) as usize;
        let digits = mag_to_digits(&self.mag);
        let (keep, dropped) = if digits.len() > drop {
            digits.split_at(digits.len() - drop)
        } else {
            ("", digits.as_str())
        };
        // The first dropped digit sits at position `drop` from the right; when
        // the value is shorter than that it is an implicit leading zero.
        let first = if digits.len() >= drop {
            dropped.as_bytes()[0]
        } else {
            b'0'
        };
        let any = dropped.bytes().any(|c| c != b'0');
        let bump = match mode {
            Rounding::HalfAwayFromZero => first >= b'5',
            Rounding::Truncate => false,
            Rounding::Ceil => any && !self.neg,
            Rounding::Floor => any && self.neg,
        };
        let mut q = mag_from_digits(keep);
        if bump {
            q = add_small(&q, 1);
        }
        if s < 0 {
            Decimal::from_parts(self.neg, mul_pow10(&q, (-s) as u32), 0)
        } else {
            Decimal::from_parts(self.neg, q, s as u32)
        }
    }

    /// Reject values outside the representable shape.
    fn checked(self) -> std::result::Result<Decimal, NumError> {
        let int_digits = ndigits(&self.mag) as i64 - self.scale as i64;
        if self.scale as i64 > MAX_SCALE || int_digits > MAX_INT_DIGITS {
            return Err(NumError::OutOfRange);
        }
        Ok(self)
    }

    /// Postgres' base-10000 weight of the leading digit group and that group's
    /// value (`(0, 0)` for zero) — the inputs to [`div_scale`].
    fn pg_lead(&self) -> (i64, u32) {
        if self.is_zero() {
            return (0, 0);
        }
        let digits = mag_to_digits(&self.mag);
        let e = digits.len() as i64 - 1 - self.scale as i64; // exponent of the lead digit
        let w = e.div_euclid(4);
        let count = (e - 4 * w + 1) as usize; // 1..=4 digits in the lead group
        let mut first = 0u32;
        for i in 0..count {
            let d = digits.as_bytes().get(i).map_or(0, |c| (c - b'0') as u32);
            first = first * 10 + d;
        }
        (w, first)
    }
}

/// Postgres `select_div_scale`: enough fraction digits for at least 16
/// significant digits, never fewer than either operand's scale.
fn div_scale(a: &Decimal, b: &Decimal) -> u32 {
    let (w1, f1) = a.pg_lead();
    let (w2, f2) = b.pg_lead();
    let mut qweight = w1 - w2;
    if f1 <= f2 {
        qweight -= 1;
    }
    (MIN_SIG_DIGITS - qweight * 4)
        .max(a.scale as i64)
        .max(b.scale as i64)
        .clamp(0, MAX_DISPLAY_SCALE) as u32
}

/// `NaN` / `[+-]Infinity` / `[+-]inf` (case-insensitive), as Postgres'
/// `numeric_in` accepts them; `None` for anything else.
fn parse_special(s: &str) -> Option<Decimal> {
    if s.eq_ignore_ascii_case("nan") {
        return Some(Decimal::nan());
    }
    let (neg, body) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    (body.eq_ignore_ascii_case("infinity") || body.eq_ignore_ascii_case("inf"))
        .then(|| Decimal::infinity(neg))
}

fn add_signed(a_neg: bool, a: &[u32], b_neg: bool, b: &[u32], scale: u32) -> Decimal {
    if a_neg == b_neg {
        return Decimal::from_parts(a_neg, mag_add(a, b), scale);
    }
    match mag_cmp(a, b) {
        Ordering::Less => Decimal::from_parts(b_neg, mag_sub(b, a), scale),
        _ => Decimal::from_parts(a_neg, mag_sub(a, b), scale),
    }
}

impl PartialEq for Decimal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Decimal {}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Decimal {
    /// Numeric order, with `-Infinity` below and `Infinity` then `NaN` above
    /// every finite value; `NaN = NaN` (Postgres' btree order).
    fn cmp(&self, o: &Self) -> Ordering {
        let rank = |d: &Decimal| match d.kind {
            Kind::Inf if d.neg => 0,
            Kind::Finite => 1,
            Kind::Inf => 2,
            Kind::NaN => 3,
        };
        let (ra, rb) = (rank(self), rank(o));
        if ra != 1 || rb != 1 {
            return ra.cmp(&rb);
        }
        match (self.neg, o.neg) {
            (false, true) => Ordering::Greater,
            (true, false) => Ordering::Less,
            _ => {
                let s = self.scale.max(o.scale);
                let c = mag_cmp(&self.aligned(s), &o.aligned(s));
                if self.neg {
                    c.reverse()
                } else {
                    c
                }
            }
        }
    }
}

/// Plain (never exponent) notation at the value's exact scale.
impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            Kind::NaN => return f.write_str("NaN"),
            Kind::Inf if self.neg => return f.write_str("-Infinity"),
            Kind::Inf => return f.write_str("Infinity"),
            Kind::Finite => {}
        }
        let mut d = mag_to_digits(&self.mag);
        let sc = self.scale as usize;
        if self.neg {
            f.write_str("-")?;
        }
        if sc == 0 {
            return f.write_str(&d);
        }
        if d.len() <= sc {
            d = format!("{}{d}", "0".repeat(sc + 1 - d.len()));
        }
        let (i, frac) = d.split_at(d.len() - sc);
        write!(f, "{i}.{frac}")
    }
}

// ---- magnitude helpers (little-endian base-10⁹, trimmed) ------------------

fn trim(m: &mut Vec<u32>) {
    while m.last() == Some(&0) {
        m.pop();
    }
}

fn mag_from_digits(s: &str) -> Vec<u32> {
    let b = s.trim_start_matches('0').as_bytes();
    let mut out = Vec::with_capacity(b.len() / 9 + 1);
    let mut end = b.len();
    while end > 0 {
        let start = end.saturating_sub(9);
        let limb = b[start..end]
            .iter()
            .fold(0u32, |acc, c| acc * 10 + (c - b'0') as u32);
        out.push(limb);
        end = start;
    }
    out
}

fn mag_to_digits(m: &[u32]) -> String {
    match m.split_last() {
        None => "0".to_string(),
        Some((top, rest)) => {
            let mut s = top.to_string();
            for limb in rest.iter().rev() {
                s.push_str(&format!("{limb:09}"));
            }
            s
        }
    }
}

/// Decimal digit count of a magnitude (0 for zero).
fn ndigits(m: &[u32]) -> u32 {
    match m.last() {
        None => 0,
        Some(top) => (m.len() as u32 - 1) * 9 + top.to_string().len() as u32,
    }
}

fn mag_cmp(a: &[u32], b: &[u32]) -> Ordering {
    a.len()
        .cmp(&b.len())
        .then_with(|| a.iter().rev().cmp(b.iter().rev()))
}

fn mag_add(a: &[u32], b: &[u32]) -> Vec<u32> {
    let n = a.len().max(b.len());
    let mut out = Vec::with_capacity(n + 1);
    let mut carry = 0u64;
    for i in 0..n {
        let t = *a.get(i).unwrap_or(&0) as u64 + *b.get(i).unwrap_or(&0) as u64 + carry;
        out.push((t % BASE) as u32);
        carry = t / BASE;
    }
    if carry > 0 {
        out.push(carry as u32);
    }
    out
}

/// `a - b`, requiring `a >= b`.
fn mag_sub(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(a.len());
    let mut borrow = 0i64;
    for (i, x) in a.iter().enumerate() {
        let mut t = *x as i64 - *b.get(i).unwrap_or(&0) as i64 - borrow;
        borrow = 0;
        if t < 0 {
            t += BASE as i64;
            borrow = 1;
        }
        out.push(t as u32);
    }
    trim(&mut out);
    out
}

fn mag_mul(a: &[u32], b: &[u32]) -> Vec<u32> {
    if a.is_empty() || b.is_empty() {
        return Vec::new();
    }
    let mut acc = vec![0u64; a.len() + b.len()];
    for (i, x) in a.iter().enumerate() {
        let mut carry = 0u64;
        for (j, y) in b.iter().enumerate() {
            let t = acc[i + j] + *x as u64 * *y as u64 + carry;
            acc[i + j] = t % BASE;
            carry = t / BASE;
        }
        acc[i + b.len()] = carry;
    }
    let mut out: Vec<u32> = acc.into_iter().map(|x| x as u32).collect();
    trim(&mut out);
    out
}

fn mul_small(m: &[u32], k: u32) -> Vec<u32> {
    let mut out = Vec::with_capacity(m.len() + 1);
    let mut carry = 0u64;
    for x in m {
        let t = *x as u64 * k as u64 + carry;
        out.push((t % BASE) as u32);
        carry = t / BASE;
    }
    if carry > 0 {
        out.push(carry as u32);
    }
    trim(&mut out);
    out
}

fn add_small(m: &[u32], k: u32) -> Vec<u32> {
    let mut out = mag_add(m, &[k]);
    trim(&mut out);
    out
}

/// `(m / d, m % d)` for a single-limb divisor `d > 0`.
fn divrem_small(m: &[u32], d: u32) -> (Vec<u32>, u32) {
    let mut q = vec![0u32; m.len()];
    let mut rem = 0u64;
    for i in (0..m.len()).rev() {
        let cur = rem * BASE + m[i] as u64;
        q[i] = (cur / d as u64) as u32;
        rem = cur % d as u64;
    }
    trim(&mut q);
    (q, rem as u32)
}

/// `m · 10^n`.
fn mul_pow10(m: &[u32], n: u32) -> Vec<u32> {
    if m.is_empty() || n == 0 {
        return m.to_vec();
    }
    let mut out = vec![0u32; (n / 9) as usize];
    out.extend_from_slice(m);
    match n % 9 {
        0 => out,
        r => mul_small(&out, 10u32.pow(r)),
    }
}

/// `(a / b, a % b)` for `b > 0`: single-limb fast path, else schoolbook long
/// division one decimal digit at a time (≤ 9 subtractions per digit) — simple
/// and exact; operand sizes are bounded by the typmod/shape limits.
fn mag_divrem(a: &[u32], b: &[u32]) -> (Vec<u32>, Vec<u32>) {
    if mag_cmp(a, b) == Ordering::Less {
        return (Vec::new(), a.to_vec());
    }
    if b.len() == 1 {
        let (q, r) = divrem_small(a, b[0]);
        let mut r = vec![r];
        trim(&mut r);
        return (q, r);
    }
    let digits = mag_to_digits(a);
    let mut r: Vec<u32> = Vec::new();
    let mut q = String::with_capacity(digits.len());
    for c in digits.bytes() {
        r = add_small(&mul_small(&r, 10), (c - b'0') as u32);
        let mut d = 0u8;
        while mag_cmp(&r, b) != Ordering::Less {
            r = mag_sub(&r, b);
            d += 1;
        }
        q.push((b'0' + d) as char);
    }
    (mag_from_digits(&q), r)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> Decimal {
        Decimal::parse(s).unwrap()
    }

    fn s(x: std::result::Result<Decimal, NumError>) -> String {
        x.unwrap().to_string()
    }

    #[test]
    fn parse_and_render_keep_scale() {
        for (input, out) in [
            ("0", "0"),
            ("1.50", "1.50"),
            ("-0.005", "-0.005"),
            ("+12", "12"),
            (".5", "0.5"),
            ("5.", "5"),
            ("1.5e1", "15"),
            ("1.25e-2", "0.0125"),
            ("1e3", "1000"),
            ("-0.00", "0.00"),
            ("  42.10 ", "42.10"),
            (
                "123456789012345678901234567890.123456789",
                "123456789012345678901234567890.123456789",
            ),
            ("0e-5", "0.00000"),
        ] {
            assert_eq!(d(input).to_string(), out, "{input}");
        }
        for bad in [
            "", ".", "abc", "1.2.3", "1e", "--1", "1e+", "-NaN", "+NaN", "infinit", "1 2",
        ] {
            assert!(
                matches!(Decimal::parse(bad), Err(NumError::InvalidSyntax(_))),
                "{bad}"
            );
        }
        assert_eq!(Decimal::parse("1e999999999"), Err(NumError::OutOfRange));
        assert_eq!(Decimal::parse("1e-20000"), Err(NumError::OutOfRange));
    }

    #[test]
    fn arithmetic_is_exact() {
        assert_eq!(s(d("0.1").add(&d("0.2"))), "0.3");
        assert_eq!(s(d("1.50").add(&d("2.5"))), "4.00");
        assert_eq!(s(d("1").sub(&d("1.000"))), "0.000");
        assert_eq!(s(d("-5.5").add(&d("2.25"))), "-3.25");
        assert_eq!(s(d("2.5").mul(&d("-0.25"))), "-0.625");
        assert_eq!(
            s(d("999999999.999999999").mul(&d("999999999.999999999"))),
            "999999999999999998.000000000000000001"
        );
        assert_eq!(
            s(d("99999999999999999999").add(&d("1"))),
            "100000000000000000000"
        );
        // 0.1 * 3 = 0.3 exactly (the float trap this type exists to avoid).
        assert_eq!(s(d("0.1").mul(&Decimal::from_i64(3))), "0.3");
    }

    #[test]
    fn division_follows_postgres_scale() {
        assert_eq!(s(d("1").div(&d("3"))), "0.33333333333333333333");
        assert_eq!(s(d("2").div(&d("3"))), "0.66666666666666666667");
        assert_eq!(s(d("10").div(&d("3"))), "3.3333333333333333");
        assert_eq!(s(d("3").div(&d("2"))), "1.5000000000000000");
        assert_eq!(s(d("1").div(&d("8"))), "0.12500000000000000000");
        assert_eq!(s(d("-7").div(&d("2"))), "-3.5000000000000000");
        assert_eq!(s(d("100.00").div(&d("3"))), "33.3333333333333333");
        assert_eq!(
            s(d("1.000000000000000000001").div(&d("1"))),
            "1.000000000000000000001"
        );
        assert_eq!(
            s(d("123456789012345678901234567890").div(&d("987654321987654321"))),
            "124999998748.43750115"
        );
        assert_eq!(d("1").div(&d("0")), Err(NumError::DivisionByZero));
        assert_eq!(d("1").div(&d("0.00")), Err(NumError::DivisionByZero));
    }

    #[test]
    fn remainder_is_truncated_with_dividend_sign() {
        assert_eq!(s(d("10").rem(&d("3"))), "1");
        assert_eq!(s(d("-10").rem(&d("3"))), "-1");
        assert_eq!(s(d("10").rem(&d("-3"))), "1");
        assert_eq!(s(d("5.5").rem(&d("2"))), "1.5");
        assert_eq!(s(d("7.25").rem(&d("0.5"))), "0.25");
        assert_eq!(d("1").rem(&d("0")), Err(NumError::DivisionByZero));
    }

    #[test]
    fn rounding_is_half_away_from_zero() {
        assert_eq!(d("2.5").round(0).to_string(), "3");
        assert_eq!(d("-2.5").round(0).to_string(), "-3");
        assert_eq!(d("2.45").round(1).to_string(), "2.5");
        assert_eq!(d("-2.45").round(1).to_string(), "-2.5");
        assert_eq!(d("2.449").round(1).to_string(), "2.4");
        assert_eq!(d("1.5").round(3).to_string(), "1.500");
        assert_eq!(d("1250").round(-2).to_string(), "1300");
        assert_eq!(d("1249.9").round(-2).to_string(), "1200");
        assert_eq!(d("0.004").round(2).to_string(), "0.00");
        assert_eq!(d("0.005").round(2).to_string(), "0.01");
        assert_eq!(d("49").round(-2).to_string(), "0");
        assert_eq!(d("50").round(-2).to_string(), "100");
        assert_eq!(d("9.99").round(1).to_string(), "10.0");
        assert_eq!(d("2.567").trunc(2).to_string(), "2.56");
        assert_eq!(d("-2.567").trunc(0).to_string(), "-2");
        assert_eq!(d("2.1").ceil().to_string(), "3");
        assert_eq!(d("-2.1").ceil().to_string(), "-2");
        assert_eq!(d("2.9").floor().to_string(), "2");
        assert_eq!(d("-2.1").floor().to_string(), "-3");
        assert_eq!(d("-0.1").ceil().to_string(), "0");
        assert_eq!(d("3.00").ceil().to_string(), "3");
    }

    #[test]
    fn typmod_rounds_then_checks_overflow() {
        assert_eq!(s(d("123.456").apply_typmod(5, 2)), "123.46");
        assert_eq!(s(d("999.994").apply_typmod(5, 2)), "999.99");
        assert_eq!(
            d("999.995").apply_typmod(5, 2),
            Err(NumError::FieldOverflow {
                precision: 5,
                scale: 2
            })
        );
        assert!(d("1000").apply_typmod(5, 2).is_err());
        assert_eq!(s(d("-999.99").apply_typmod(5, 2)), "-999.99");
        assert_eq!(s(d("0.001").apply_typmod(3, 3)), "0.001");
        assert!(d("1.0").apply_typmod(3, 3).is_err());
        assert_eq!(s(d("12.5").apply_typmod(2, 0)), "13");
        assert_eq!(s(d("7").apply_typmod(10, 2)), "7.00");
        assert_eq!(s(d("0").apply_typmod(1, 0)), "0");
        let msg = d("1000").apply_typmod(5, 2).unwrap_err().to_string();
        assert!(msg.starts_with("numeric field overflow"), "{msg}");
        assert!(msg.contains("less than 10^3"), "{msg}");
    }

    #[test]
    fn ordering_and_equality_are_numeric() {
        assert_eq!(d("1.5"), d("1.50"));
        assert!(d("-1") < d("0"));
        assert!(d("-2") < d("-1.5"));
        assert!(d("0.30000000000000000001") > d("0.3"));
        assert_eq!(d("0.00"), Decimal::zero());
        assert_eq!(d("100.500").normalized().to_string(), "100.5");
        assert_eq!(d("2.00").normalized().to_string(), "2");
        assert_eq!(d("100").normalized().to_string(), "100");
        assert_eq!(d("-0.0").normalized().to_string(), "0");
    }

    #[test]
    fn conversions() {
        assert_eq!(
            Decimal::from_i64(i64::MIN).to_string(),
            "-9223372036854775808"
        );
        assert_eq!(Decimal::from_i64(i64::MIN).to_i64(), Some(i64::MIN));
        assert_eq!(Decimal::from_i64(i64::MAX).to_i64(), Some(i64::MAX));
        assert_eq!(d("9223372036854775808").to_i64(), None);
        assert_eq!(d("2.5").to_i64(), Some(3));
        assert_eq!(d("-2.5").to_i64(), Some(-3));
        assert_eq!(Decimal::from_f64(0.1).unwrap().to_string(), "0.1");
        assert_eq!(Decimal::from_f64(-2.0).unwrap().to_string(), "-2");
        assert_eq!(
            Decimal::from_f64(1e20).unwrap().to_string(),
            "100000000000000000000"
        );
        assert!(Decimal::from_f64(f64::NAN).unwrap().is_nan());
        assert_eq!(
            Decimal::from_f64(f64::NEG_INFINITY).unwrap().to_string(),
            "-Infinity"
        );
        assert_eq!(d("0.1").to_f64(), 0.1);
        assert!(d("2.000").is_integral());
        assert!(!d("2.001").is_integral());
        assert_eq!(d("-3.2").signum(), -1);
        assert_eq!(d("-3.2").abs().to_string(), "3.2");
    }

    #[test]
    fn special_values_parse_and_render() {
        for (input, out) in [
            ("NaN", "NaN"),
            ("nan", "NaN"),
            (" NAN ", "NaN"),
            ("Infinity", "Infinity"),
            ("+infinity", "Infinity"),
            ("inf", "Infinity"),
            ("-Infinity", "-Infinity"),
            ("-INF", "-Infinity"),
        ] {
            assert_eq!(d(input).to_string(), out, "{input}");
        }
        assert!(d("NaN").is_nan() && !d("NaN").is_finite());
        assert!(d("-inf").is_infinite() && d("-inf").is_negative());
        assert!(!d("NaN").is_zero() && !d("inf").is_integral());
        assert!(d("NaN").to_f64().is_nan());
        assert_eq!(d("-inf").to_f64(), f64::NEG_INFINITY);
        assert_eq!(d("inf").to_i64(), None);
        assert_eq!(d("NaN").to_i64(), None);
    }

    #[test]
    fn special_values_arithmetic_follows_postgres() {
        let (nan, inf, ninf) = (d("NaN"), d("Infinity"), d("-Infinity"));
        assert_eq!(s(inf.sub(&inf)), "NaN");
        assert_eq!(s(inf.add(&ninf)), "NaN");
        assert_eq!(s(inf.add(&inf)), "Infinity");
        assert_eq!(s(inf.add(&d("-5"))), "Infinity");
        assert_eq!(s(d("5").sub(&inf)), "-Infinity");
        assert_eq!(s(nan.add(&d("1"))), "NaN");
        assert_eq!(s(d("0").mul(&inf)), "NaN");
        assert_eq!(s(d("-2").mul(&inf)), "-Infinity");
        assert_eq!(s(ninf.mul(&ninf)), "Infinity");
        assert_eq!(s(nan.mul(&d("0"))), "NaN");
        assert_eq!(s(inf.div(&d("-2"))), "-Infinity");
        assert_eq!(s(d("5").div(&inf)), "0");
        assert_eq!(s(inf.div(&inf)), "NaN");
        assert_eq!(s(nan.div(&d("0"))), "NaN");
        assert_eq!(inf.div(&d("0")), Err(NumError::DivisionByZero));
        assert_eq!(d("1").div(&d("0")), Err(NumError::DivisionByZero));
        assert_eq!(s(inf.rem(&d("3"))), "NaN");
        assert_eq!(s(d("7.5").rem(&ninf)), "7.5");
        assert_eq!(inf.rem(&d("0")), Err(NumError::DivisionByZero));
        assert_eq!(ninf.neg().to_string(), "Infinity");
        assert_eq!(nan.neg().to_string(), "NaN");
        assert_eq!(ninf.abs().to_string(), "Infinity");
        for f in [Decimal::ceil, Decimal::floor] {
            assert_eq!(f(&nan).to_string(), "NaN");
            assert_eq!(f(&ninf).to_string(), "-Infinity");
        }
        assert_eq!(inf.round(2).to_string(), "Infinity");
        assert_eq!(nan.trunc(0).to_string(), "NaN");
    }

    #[test]
    fn special_values_order_and_typmod() {
        let (nan, inf, ninf) = (d("NaN"), d("Infinity"), d("-Infinity"));
        assert_eq!(nan, d("nan"));
        assert!(nan > inf && inf > d("1e100") && d("-1e100") > ninf);
        assert!(nan > ninf && ninf < d("0"));
        assert_eq!(inf, d("inf"));
        assert_ne!(inf, ninf);
        assert_eq!(nan.normalized().to_string(), "NaN");
        assert_eq!(s(nan.apply_typmod(5, 2)), "NaN");
        let err = inf.apply_typmod(5, 2).unwrap_err();
        assert_eq!(
            err,
            NumError::InfiniteFieldOverflow {
                precision: 5,
                scale: 2
            }
        );
        assert!(err.to_string().starts_with("numeric field overflow"));
        assert!(ninf.apply_typmod(10, 0).is_err());
    }

    #[test]
    fn long_division_matches_reference() {
        // Cross-check the multi-limb long-division path against u128 math.
        let pairs: [(u128, u128); 5] = [
            (987_654_321_987_654_321_987, 1_234_567_891_011),
            (u64::MAX as u128 * 7, 4_000_000_001),
            (10u128.pow(30), 10u128.pow(12) + 3),
            (5, 1_000_000_000_000),
            (123_456_789_123_456_789, 123_456_789_123_456_789),
        ];
        for (a, b) in pairs {
            let (q, r) = mag_divrem(
                &mag_from_digits(&a.to_string()),
                &mag_from_digits(&b.to_string()),
            );
            assert_eq!(mag_to_digits(&q), (a / b).to_string());
            assert_eq!(mag_to_digits(&r), (a % b).to_string());
        }
    }
}
