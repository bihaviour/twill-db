//! Secondary B-tree indexes (#134): ordered indexes over one or more key
//! *expressions* — plain columns (`(project_id, created_at)`) or expressions
//! (`(lower(name))`) — optionally `UNIQUE` and/or partial (`WHERE …`).
//!
//! ## Shape
//!
//! A [`BtreeIndex`] is an ordered set of `(encoded key, vid)` pairs over **every
//! row version** of its table (live, deleted-but-still-visible, and in-flight
//! pending versions alike). It is a *derived* structure, exactly like the HNSW
//! index: its definition is a WAL catalog fact (`CreateBtreeIndex`, carrying the
//! statement text) and its entries are rebuilt from the rows on replay, so it
//! branches copy-on-write and survives scale-to-zero for free. Nothing here
//! touches the storage seam.
//!
//! MVCC visibility is **never** decided by the index: a lookup yields candidate
//! vids (a superset of the matching versions), and the caller applies the same
//! visibility + `WHERE` + RLS checks a full scan applies to each candidate. An
//! index lookup therefore returns exactly what a full scan would under the same
//! snapshot — the property `tests/btree.rs` checks against random DML.
//!
//! ## Key encoding
//!
//! Each key part is encoded so that a plain byte comparison of the concatenated
//! parts orders keys exactly as `ORDER BY` / `Value::sql_cmp` would:
//!
//! * NULL is one raw byte — `0x00` when the part sorts NULLs first, `0xFF` when
//!   last — so NULL placement is per part and survives a `DESC` flip.
//! * A non-NULL value is a raw `0x01` marker followed by a class tag and a
//!   payload (bitwise-complemented for a `DESC` part). Numbers — `INTEGER`,
//!   `REAL` and exact `NUMERIC` (#135) — share one class and encode as their
//!   **exact** decimal value (sign, exponent, digits; a `REAL` as its shortest
//!   round-trip decimal, the view `fk::key_of` takes), so `2 = 2.0 = 2.00`
//!   encode alike and distinct high-precision NUMERICs never collide. Text/blob
//!   payloads are byte-escaped and terminated (`C` collation).
//!
//! The engine itself compares some numbers as `f64` (INTEGER/REAL pairs, and
//! NUMERIC vs REAL), and NUMERIC equal to numeric TEXT. So per key part the
//! index tracks which kinds it has held, and the planner only issues an exact
//! point probe when every SQL-equal key must encode identically; otherwise it
//! probes the value's whole `f64` rounding interval, or leaves the conjunct to
//! the scan ([`probe_use`]). Index ordering is likewise only used for parts whose
//! kinds are totally ordered by the encoding ([`order_safe`]).
//!
//! Every encoding is self-delimiting, which lets the planner bound composite
//! prefixes (`WHERE a = ? AND b > ?`) with plain byte ranges.
//!
//! Date/time values (#137) get one fixed-width class per kind (sign-flipped
//! big-endian µs / days; an interval its comparison span). Kinds only
//! inter-compare through the session zone, and text compares with them by
//! parsing, so a text constant probing a single-kind part is parsed as that kind
//! first ([`fit_temporal`]) and any cross-kind / text-vs-temporal probe is left
//! to the scan.
//!
//! **Extending the encoding**: add a case to
//! [`encode_value`] (and [`seen_bit`]) that sorts consistently with
//! `Value::sql_cmp` against every value it compares with, and teach
//! [`part_len`] its length.

use crate::catalog::TableSchema;
use crate::error::{EngineError, EngineStatus, Result};
use crate::sql::{BinOp, CastTarget, Expr, OrderKey, UnOp};
use crate::store::{RowVersion, Store, Table, PENDING};
use crate::temporal::{Temporal, TemporalKind};
use crate::value::{ColumnType, Value};
use crate::wal::WalOp;
use std::collections::{BTreeSet, HashSet};
use std::ops::Bound;
use std::sync::Arc;

// ---- key encoding ---------------------------------------------------------

const NULL_LOW: u8 = 0x00;
const VALUE: u8 = 0x01;
const VALUE_END: u8 = 0x02;
const NULL_HIGH: u8 = 0xFF;

/// Comparison classes (the byte after the `VALUE` marker).
const CLASS_NUMERIC: u8 = 0x10;
const CLASS_TEXT: u8 = 0x20;
const CLASS_BLOB: u8 = 0x30;
const CLASS_VECTOR: u8 = 0x40;
/// Date/time (#137): one class per kind, each a fixed-width big-endian payload
/// with the sign bit flipped (so byte order is value order). Kinds never share
/// a class — `date`/`timestamp`/`timestamptz` inter-compare only through the
/// session zone, so the planner never mixes them (see [`probe_use`]).
const CLASS_DATE: u8 = 0x50;
const CLASS_TIME: u8 = 0x51;
const CLASS_TIMESTAMP: u8 = 0x52;
const CLASS_TIMESTAMPTZ: u8 = 0x53;
/// An interval encodes its comparison span (`'1 mon' = '30 days'`), 16 bytes.
const CLASS_INTERVAL: u8 = 0x54;

/// Numeric sub-tags (after `CLASS_NUMERIC`), in value order.
const NUM_NEG_INF: u8 = 0x20;
const NUM_NEG: u8 = 0x40;
const NUM_ZERO: u8 = 0x80;
const NUM_POS: u8 = 0xC0;
const NUM_POS_INF: u8 = 0xE0;
const NUM_NAN: u8 = 0xF0;

/// Per-part "seen" bits: which kinds of value a key part has ever held. They
/// never shrink (until a rebuild), so decisions based on them are conservative.
/// The planner uses them to know when a point probe is exact and when the index
/// may stand in for an `ORDER BY` (see [`point_safe`], [`order_safe`]).
const SEEN_NULL: u16 = 1;
/// INTEGER with `|i| < 2^53` (exactly representable as `f64`).
const SEEN_INT: u16 = 2;
const SEEN_TEXT: u16 = 4;
const SEEN_BLOB: u16 = 8;
const SEEN_VECTOR: u16 = 16;
const SEEN_NAN: u16 = 32;
/// An exact NUMERIC (#135).
const SEEN_DECIMAL: u16 = 64;
const SEEN_REAL: u16 = 128;
/// INTEGER with `|i| >= 2^53`: the engine compares integers as `f64`, so two
/// such values can compare equal while differing exactly.
const SEEN_BIGINT: u16 = 256;
const NUMERIC_FAMILY: u16 = SEEN_INT | SEEN_DECIMAL | SEEN_REAL | SEEN_BIGINT | SEEN_NAN;
/// Date/time kinds (#137), one bit each.
const SEEN_DATE: u16 = 512;
const SEEN_TIME: u16 = 1024;
const SEEN_TIMESTAMP: u16 = 2048;
const SEEN_TIMESTAMPTZ: u16 = 4096;
const SEEN_INTERVAL: u16 = 8192;
const TEMPORAL_FAMILY: u16 =
    SEEN_DATE | SEEN_TIME | SEEN_TIMESTAMP | SEEN_TIMESTAMPTZ | SEEN_INTERVAL;

fn temporal_seen(k: TemporalKind) -> u16 {
    match k {
        TemporalKind::Date => SEEN_DATE,
        TemporalKind::Time => SEEN_TIME,
        TemporalKind::Timestamp => SEEN_TIMESTAMP,
        TemporalKind::TimestampTz => SEEN_TIMESTAMPTZ,
        TemporalKind::Interval => SEEN_INTERVAL,
    }
}

/// The single temporal kind a key part holds (NULLs aside), if that is all it
/// holds.
fn sole_temporal(seen: u16) -> Option<TemporalKind> {
    let v = seen & !SEEN_NULL;
    [
        TemporalKind::Date,
        TemporalKind::Time,
        TemporalKind::Timestamp,
        TemporalKind::TimestampTz,
        TemporalKind::Interval,
    ]
    .into_iter()
    .find(|k| temporal_seen(*k) == v)
}

/// A text constant probing a part that holds one temporal kind is read as that
/// kind — exactly what `Value::sql_cmp` does with it — so it can use the index.
fn fit_temporal(v: Value, seen: u16) -> Value {
    match (&v, sole_temporal(seen)) {
        (Value::Text(s), Some(k)) => match crate::temporal::parse_as(k, s) {
            Ok(t) => Value::Temporal(t),
            Err(_) => v,
        },
        _ => v,
    }
}

/// Append a date/time payload (class + fixed-width, sign-flipped big-endian).
fn encode_temporal(out: &mut Vec<u8>, t: &Temporal) {
    let (class, bytes): (u8, Vec<u8>) = match *t {
        Temporal::Date(d) => (
            CLASS_DATE,
            ((d as u32) ^ 0x8000_0000).to_be_bytes().to_vec(),
        ),
        Temporal::Time(us) => (CLASS_TIME, flip64(us)),
        Temporal::Timestamp(us) => (CLASS_TIMESTAMP, flip64(us)),
        Temporal::TimestampTz(us, _) => (CLASS_TIMESTAMPTZ, flip64(us)),
        Temporal::Interval(ivl) => (
            CLASS_INTERVAL,
            ((ivl.span() as u128) ^ (1u128 << 127))
                .to_be_bytes()
                .to_vec(),
        ),
    };
    out.push(class);
    out.extend_from_slice(&bytes);
}

fn flip64(v: i64) -> Vec<u8> {
    ((v as u64) ^ (1u64 << 63)).to_be_bytes().to_vec()
}

/// Encoded length (class byte + payload) of a fixed-width temporal class.
fn temporal_len(class: u8) -> Option<usize> {
    match class {
        CLASS_DATE => Some(1 + 4),
        CLASS_TIME | CLASS_TIMESTAMP | CLASS_TIMESTAMPTZ => Some(1 + 8),
        CLASS_INTERVAL => Some(1 + 16),
        _ => None,
    }
}

/// The "seen" bit of a value.
fn seen_bit(v: &Value) -> u16 {
    match v {
        Value::Null => SEEN_NULL,
        Value::Int(i) if i.unsigned_abs() < (1u64 << 53) => SEEN_INT,
        Value::Int(_) => SEEN_BIGINT,
        Value::Real(r) if r.is_nan() => SEEN_NAN,
        Value::Real(_) => SEEN_REAL,
        Value::Numeric(_) => SEEN_DECIMAL,
        Value::Text(_) => SEEN_TEXT,
        Value::Blob(_) => SEEN_BLOB,
        Value::Vector(_) => SEEN_VECTOR,
        Value::Temporal(t) => temporal_seen(t.kind()),
    }
}

/// Append the ascending encoding of a non-NULL value (class tag + payload) and
/// return its "seen" bit. NULL is handled by [`encode_part`].
///
/// INTEGER, REAL and NUMERIC share one class, encoded as their **exact**
/// decimal value (a REAL as its shortest round-trip decimal — the same exact
/// view `fk::key_of` takes), so `2`, `2.0` and `2.00` encode alike and two
/// distinct NUMERICs never collide. A new variant that compares with numbers
/// (e.g. a date/time type, #137) needs its own class or a place in this one.
fn encode_value(out: &mut Vec<u8>, v: &Value) -> u16 {
    match v {
        Value::Int(i) => {
            let s = i.unsigned_abs().to_string();
            encode_decimal(out, *i < 0, &s);
        }
        Value::Real(r) if r.is_finite() => {
            // `{:e}` is the shortest round-trip form (no float noise digits).
            encode_decimal(out, *r < 0.0, &format!("{:e}", r.abs()));
        }
        Value::Real(r) => {
            out.push(CLASS_NUMERIC);
            out.push(if r.is_nan() {
                NUM_NAN
            } else if *r > 0.0 {
                NUM_POS_INF
            } else {
                NUM_NEG_INF
            });
        }
        // The special values share the REAL sub-tags, so `'NaN'::numeric` and
        // `'NaN'::real` key alike and sort above every number (#155).
        Value::Numeric(d) if !d.is_finite() => {
            out.push(CLASS_NUMERIC);
            out.push(if d.is_nan() {
                NUM_NAN
            } else if d.is_negative() {
                NUM_NEG_INF
            } else {
                NUM_POS_INF
            });
        }
        Value::Numeric(d) => {
            let s = d.to_string();
            match s.strip_prefix('-') {
                Some(m) => encode_decimal(out, true, m),
                None => encode_decimal(out, false, &s),
            }
        }
        Value::Text(s) => {
            out.push(CLASS_TEXT);
            escape(out, s.as_bytes());
        }
        Value::Blob(b) => {
            out.push(CLASS_BLOB);
            escape(out, b);
        }
        Value::Vector(x) => {
            out.push(CLASS_VECTOR);
            let bytes: Vec<u8> = x.iter().flat_map(|f| f.to_be_bytes()).collect();
            escape(out, &bytes);
        }
        Value::Temporal(t) => encode_temporal(out, t),
        Value::Null => {}
    }
    seen_bit(v)
}

/// Normalized significant digits and exponent of an unsigned decimal literal
/// (`123.45`, `0.0012`, `1.5e-7`): value = `0.d1d2… × 10^exp`, no leading or
/// trailing zero digits. Empty digits means zero.
fn decimal_digits(mag: &str) -> (Vec<u8>, i64) {
    let (mant, sci) = match mag.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().unwrap_or(0)),
        None => (mag, 0),
    };
    let (int, frac) = mant.split_once('.').unwrap_or((mant, ""));
    let all: Vec<u8> = int
        .bytes()
        .chain(frac.bytes())
        .filter(u8::is_ascii_digit)
        .map(|b| b - b'0')
        .collect();
    let lead = all.iter().take_while(|&&d| d == 0).count();
    let mut digits = all[lead..].to_vec();
    while digits.last() == Some(&0) {
        digits.pop();
    }
    (digits, int.len() as i64 - lead as i64 + sci)
}

/// Encode an exact decimal (`neg` + unsigned magnitude text) in the numeric
/// class: zero / positive / negative sub-tag, then a biased exponent and the
/// digits (`1..=10`) with a `0` terminator — complemented for negatives, so
/// byte order is value order.
fn encode_decimal(out: &mut Vec<u8>, neg: bool, mag: &str) {
    out.push(CLASS_NUMERIC);
    let (digits, exp) = decimal_digits(mag);
    if digits.is_empty() {
        out.push(NUM_ZERO);
        return;
    }
    let mut body = Vec::with_capacity(digits.len() + 5);
    let biased = (exp.clamp(i32::MIN as i64 + 1, i32::MAX as i64) + (1i64 << 31)) as u32;
    body.extend_from_slice(&biased.to_be_bytes());
    body.extend(digits.iter().map(|d| d + 1));
    body.push(0);
    if neg {
        out.push(NUM_NEG);
        out.extend(body.iter().map(|b| !b));
    } else {
        out.push(NUM_POS);
        out.extend(body);
    }
}

/// Byte-string escaping: `0x00` → `0x00 0xFF`, terminated by `0x00 0x01`, so the
/// encoding is prefix-free and orders like the raw bytes.
fn escape(out: &mut Vec<u8>, bytes: &[u8]) {
    for &b in bytes {
        if b == 0 {
            out.push(0);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0);
    out.push(1);
}

/// Encode one key part (NULL marker, or `VALUE` + possibly-complemented value).
fn encode_part(out: &mut Vec<u8>, v: &Value, desc: bool, nulls_first: bool) -> u16 {
    if v.is_null() {
        out.push(if nulls_first { NULL_LOW } else { NULL_HIGH });
        return SEEN_NULL;
    }
    out.push(VALUE);
    let start = out.len();
    let seen = encode_value(out, v);
    if desc {
        for b in &mut out[start..] {
            *b = !*b;
        }
    }
    seen
}

/// Length of the encoded part at the head of `bytes` (`None` if malformed).
fn part_len(bytes: &[u8], desc: bool) -> Option<usize> {
    let at = |i: usize| bytes.get(i).map(|&b| if desc { !b } else { b });
    match *bytes.first()? {
        NULL_LOW | NULL_HIGH => Some(1),
        VALUE if at(1)? == CLASS_NUMERIC => {
            let end = match at(2)? {
                NUM_POS => 0x00,
                NUM_NEG => 0xFF,
                _ => return Some(3),
            };
            // Sub-tag, 4 exponent bytes, then digits up to the terminator.
            let mut i = 7;
            while at(i)? != end {
                i += 1;
            }
            Some(i + 1)
        }
        VALUE if temporal_len(at(1)?).is_some() => {
            let n = 1 + temporal_len(at(1)?)?;
            (bytes.len() >= n).then_some(n)
        }
        VALUE => {
            // Escaped payload: find the terminator `0x00 0x01`.
            let mut i = 2;
            loop {
                if at(i)? == 0 {
                    if at(i + 1)? == 0xFF {
                        i += 2;
                        continue;
                    }
                    return Some(i + 2);
                }
                i += 1;
            }
        }
        _ => None,
    }
}

/// The smallest byte string greater than every string that starts with `p`
/// (`None` = unbounded).
fn prefix_end(p: &[u8]) -> Option<Vec<u8>> {
    let mut v = p.to_vec();
    while let Some(last) = v.pop() {
        if last < 0xFF {
            v.push(last + 1);
            return Some(v);
        }
    }
    None
}

// ---- definitions ------------------------------------------------------------

/// One key part: an expression plus its sort direction and NULL placement.
#[derive(Clone, Debug)]
pub struct KeyPart {
    pub expr: Expr,
    pub desc: bool,
    /// Default mirrors the engine's `ORDER BY` default (NULLs first on `ASC`,
    /// last on `DESC`) so a plain `ORDER BY col` can be served by the index.
    pub nulls_first: bool,
}

/// Where an index came from: a user `CREATE INDEX`, or derived from a table's
/// `PRIMARY KEY` / `UNIQUE` constraint (not WAL-logged on its own; rebuilt from
/// the schema, and not droppable with `DROP INDEX`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BtreeOrigin {
    User,
    PrimaryKey,
    Unique,
}

/// The definition of a B-tree index.
#[derive(Clone, Debug)]
pub struct BtreeDef {
    pub name: String,
    pub table: String,
    pub unique: bool,
    pub keys: Vec<KeyPart>,
    /// Partial-index predicate (`WHERE …`); rows failing it are not indexed.
    pub predicate: Option<Expr>,
    pub origin: BtreeOrigin,
    /// The original `CREATE INDEX` text (user indexes) — what the WAL carries and
    /// replay re-parses.
    pub sql: String,
}

/// A row's key under one index.
pub(crate) enum RowKey {
    /// Partial index whose predicate the row does not satisfy.
    Absent,
    /// The encoded key, whether any part is NULL, and the per-part seen bits.
    Key {
        bytes: Vec<u8>,
        has_null: bool,
        seen: Vec<u16>,
    },
    /// The key (or predicate) failed to evaluate; such a row is always a
    /// candidate so a lookup can never hide it.
    Unkeyed,
}

/// A B-tree index: the definition plus its ordered entries.
#[derive(Clone)]
pub struct BtreeIndex {
    pub def: BtreeDef,
    /// Column position per part when the part is a plain column (fast path).
    cols: Vec<Option<usize>>,
    entries: BTreeSet<(Vec<u8>, u64)>,
    unkeyed: BTreeSet<u64>,
    seen: Vec<u16>,
}

impl BtreeIndex {
    /// An empty index for `def` over a table with `schema`.
    pub fn new(def: BtreeDef, schema: &TableSchema) -> BtreeIndex {
        let cols = def
            .keys
            .iter()
            .map(|k| plain_column(&k.expr).and_then(|c| schema.column_index(c)))
            .collect();
        let seen = vec![0; def.keys.len()];
        BtreeIndex {
            def,
            cols,
            entries: BTreeSet::new(),
            unkeyed: BTreeSet::new(),
            seen,
        }
    }

    /// Build an index over every version of `table`.
    pub fn build(def: BtreeDef, table: &Table) -> BtreeIndex {
        let mut ix = BtreeIndex::new(def, &table.schema);
        for r in &table.rows {
            ix.insert(&table.schema, r.vid, &r.values);
        }
        ix
    }

    pub(crate) fn row_key(&self, schema: &TableSchema, values: &[Value]) -> RowKey {
        if let Some(p) = &self.def.predicate {
            match crate::exec::eval_row_expr(p, values, schema) {
                Ok(v) if v.as_bool() == Some(true) => {}
                Ok(_) => return RowKey::Absent,
                Err(_) => return RowKey::Unkeyed,
            }
        }
        let mut bytes = Vec::with_capacity(16 * self.def.keys.len());
        let mut seen = Vec::with_capacity(self.def.keys.len());
        let mut has_null = false;
        for (i, part) in self.def.keys.iter().enumerate() {
            let owned;
            let v = match self.cols[i] {
                Some(c) if c < values.len() => &values[c],
                _ => match crate::exec::eval_row_expr(&part.expr, values, schema) {
                    Ok(v) => {
                        owned = v;
                        &owned
                    }
                    Err(_) => return RowKey::Unkeyed,
                },
            };
            has_null |= v.is_null();
            seen.push(encode_part(&mut bytes, v, part.desc, part.nulls_first));
        }
        RowKey::Key {
            bytes,
            has_null,
            seen,
        }
    }

    pub fn insert(&mut self, schema: &TableSchema, vid: u64, values: &[Value]) {
        match self.row_key(schema, values) {
            RowKey::Absent => {}
            RowKey::Unkeyed => {
                self.unkeyed.insert(vid);
            }
            RowKey::Key { bytes, seen, .. } => {
                for (acc, s) in self.seen.iter_mut().zip(seen) {
                    *acc |= s;
                }
                self.entries.insert((bytes, vid));
            }
        }
    }

    pub fn remove(&mut self, schema: &TableSchema, vid: u64, values: &[Value]) {
        match self.row_key(schema, values) {
            RowKey::Absent => {}
            RowKey::Unkeyed => {
                self.unkeyed.remove(&vid);
            }
            RowKey::Key { bytes, .. } => {
                self.entries.remove(&(bytes, vid));
            }
        }
        // A row may have been unkeyed at insert time; never leave it behind.
        self.unkeyed.remove(&vid);
    }

    /// Vids whose key is exactly `key`, plus every unkeyed vid.
    pub(crate) fn exact(&self, key: &[u8]) -> Vec<u64> {
        let mut out: Vec<u64> = self
            .entries
            .range((
                Bound::Included((key.to_vec(), 0)),
                Bound::Included((key.to_vec(), u64::MAX)),
            ))
            .map(|(_, vid)| *vid)
            .collect();
        out.extend(self.unkeyed.iter().copied());
        out
    }

    fn range(
        &self,
        lo: &[u8],
        hi: &Option<Vec<u8>>,
    ) -> std::collections::btree_set::Range<'_, (Vec<u8>, u64)> {
        let hi = match hi {
            // An empty value range (`BETWEEN 5 AND 1`) has hi ≤ lo; clamp so the
            // set yields nothing instead of panicking on an inverted range.
            Some(h) if h.as_slice() <= lo => Bound::Excluded((lo.to_vec(), 0)),
            Some(h) => Bound::Excluded((h.clone(), 0)),
            None => Bound::Unbounded,
        };
        self.entries.range((Bound::Included((lo.to_vec(), 0)), hi))
    }

    /// Byte offset just past the first `n` parts of `key`.
    fn prefix_len(&self, key: &[u8], n: usize) -> usize {
        let mut off = 0;
        for part in self.def.keys.iter().take(n) {
            match part_len(&key[off..], part.desc) {
                Some(l) => off += l,
                None => return key.len(),
            }
        }
        off
    }

    /// Column positions of the key parts when every part is a plain column.
    pub(crate) fn plain_cols(&self) -> Option<Vec<usize>> {
        self.cols.iter().copied().collect()
    }

    /// `CREATE INDEX` text reconstructed from the (possibly renamed) definition,
    /// falling back to the original text if an expression cannot be rendered.
    pub fn ddl(&self) -> String {
        render_ddl(&self.def).unwrap_or_else(|| self.def.sql.clone())
    }
}

/// The column a key expression names, when it is a bare column reference.
fn plain_column(e: &Expr) -> Option<&str> {
    match e {
        Expr::Column(c) | Expr::Qualified(_, c) => Some(c),
        _ => None,
    }
}

/// Default name for an unnamed `CREATE INDEX ON t (…)` (Postgres style).
pub(crate) fn default_name(table: &str, keys: &[KeyPart]) -> String {
    let parts: Vec<String> = keys
        .iter()
        .map(|k| match &k.expr {
            Expr::Column(c) | Expr::Qualified(_, c) => c.clone(),
            Expr::Func { name, .. } => name.clone(),
            _ => "expr".to_string(),
        })
        .collect();
    format!("{table}_{}_idx", parts.join("_"))
}

// ---- DDL --------------------------------------------------------------------

/// Functions whose result is not a pure function of their arguments; they may
/// not appear in an index key or predicate (the key must be reproducible on
/// replay, like Postgres' IMMUTABLE requirement).
fn is_volatile(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    n.starts_with("random")
        || n.starts_with("current_")
        || n.starts_with("auth.")
        || n.starts_with("localtime")
        || matches!(
            n.as_str(),
            "now"
                | "clock_timestamp"
                | "statement_timestamp"
                | "transaction_timestamp"
                | "gen_random_uuid"
                | "uuid_generate_v4"
                | "uuid"
        )
}

/// A `'now'` string argument (the SQLite date functions' "current time").
fn is_now_literal(e: &Expr) -> bool {
    matches!(e, Expr::Str(s) if s.trim().eq_ignore_ascii_case("now"))
}

/// Validate an index key / predicate expression against the table schema.
fn validate_expr(e: &Expr, schema: &TableSchema, what: &str) -> Result<()> {
    let mut err: Option<EngineError> = None;
    walk(e, &mut |n| {
        if err.is_some() {
            return;
        }
        let bad = match n {
            Expr::Column(c) | Expr::Qualified(_, c) => schema
                .column_index(c)
                .is_none()
                .then(|| format!("no such column: {}.{c}", schema.name)),
            Expr::Func { name, .. } if is_volatile(name) => Some(format!(
                "functions in an index {what} must be immutable; {name}() is not"
            )),
            // SQLite-style `date('now')` / `datetime('now', …)` read the clock.
            Expr::Func { name, args } if args.iter().any(is_now_literal) => Some(format!(
                "functions in an index {what} must be immutable; {name}('now') reads the clock"
            )),
            Expr::Param(_) => Some(format!("an index {what} cannot contain a parameter")),
            Expr::Aggregate { .. }
            | Expr::Window(_)
            | Expr::ScalarSubquery(_)
            | Expr::Exists { .. }
            | Expr::InSubquery { .. }
            | Expr::Excluded(_)
            | Expr::Default => Some(format!(
                "unsupported expression in an index {what} (aggregates, window functions, subqueries are not allowed)"
            )),
            _ => None,
        };
        if let Some(m) = bad {
            err = Some(EngineError::sql(m));
        }
    });
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// `CREATE [UNIQUE] INDEX … [USING btree]` against the (overlay) store: validate,
/// build from every row version, enforce uniqueness over the live rows, register.
pub(crate) fn ddl_create(
    store: &mut Store,
    def: &BtreeDef,
    if_not_exists: bool,
) -> Result<Vec<WalOp>> {
    if store.has_index(&def.name) {
        if if_not_exists {
            return Ok(Vec::new());
        }
        return Err(EngineError::sql(format!(
            "index {} already exists",
            def.name
        )));
    }
    let table = store
        .table(&def.table)
        .ok_or_else(|| EngineError::sql(format!("no such table: {}", def.table)))?;
    let schema = &table.schema;
    for k in &def.keys {
        validate_expr(&k.expr, schema, "key")?;
        if let Some(c) = plain_column(&k.expr).and_then(|c| schema.column_index(c)) {
            if matches!(schema.columns[c].ty, ColumnType::Vector(_)) {
                return Err(EngineError::sql(format!(
                    "a btree index cannot key a vector column ({}.{}); use USING hnsw",
                    def.table, schema.columns[c].name
                )));
            }
        }
    }
    if let Some(p) = &def.predicate {
        validate_expr(p, schema, "predicate")?;
    }
    let ix = BtreeIndex::build(def.clone(), table);
    if def.unique {
        // Live = not deleted (a DDL transaction holds the write lane with the
        // group-commit pipeline drained, so any pending version is its own).
        check_build_unique(&ix, table)?;
    }
    store.insert_btree(ix);
    Ok(vec![WalOp::CreateBtreeIndex {
        name: def.name.clone(),
        table: def.table.clone(),
        sql: def.sql.clone(),
    }])
}

/// Refuse to build a `UNIQUE` index over rows that already collide.
fn check_build_unique(ix: &BtreeIndex, table: &Table) -> Result<()> {
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    for r in &table.rows {
        if r.delete_lsn != 0 {
            continue;
        }
        if let RowKey::Key {
            bytes,
            has_null: false,
            ..
        } = ix.row_key(&table.schema, &r.values)
        {
            if !seen.insert(bytes) {
                return Err(EngineError::constraint(format!(
                    "UNIQUE constraint failed: could not create unique index {} on {}: duplicate key",
                    ix.def.name, ix.def.table
                )));
            }
        }
    }
    Ok(())
}

/// Replay a `CreateBtreeIndex` WAL fact: re-parse the stored statement, then
/// build from the rows recovered so far (later rows are maintained as they
/// replay). A record that no longer parses is skipped, like a view.
pub(crate) fn replay_create(store: &mut Store, name: &str, table: &str, sql: &str) {
    let Ok((crate::sql::Stmt::CreateBtreeIndex { def, .. }, _)) = crate::sql::parse(sql) else {
        return;
    };
    let mut def = *def;
    def.name = name.to_string();
    def.table = table.to_string();
    if let Some(t) = store.table(table) {
        let ix = BtreeIndex::build(def, t);
        store.insert_btree(ix);
    }
}

// ---- Store integration ------------------------------------------------------

/// A schema change on a table that its B-tree indexes must follow.
pub(crate) enum SchemaChange<'a> {
    Columns,
    DropColumn(&'a str),
    RenameColumn(&'a str, &'a str),
    RenameTable(&'a str),
}

impl Store {
    fn btree_key(name: &str) -> String {
        name.to_ascii_lowercase()
    }

    /// The B-tree index named `name`, if any.
    pub fn btree(&self, name: &str) -> Option<&BtreeIndex> {
        self.btrees.get(&Self::btree_key(name)).map(|b| &**b)
    }

    /// Every B-tree index on `table`, sorted by name (deterministic planning).
    pub fn btrees_on(&self, table: &str) -> Vec<&BtreeIndex> {
        let mut v: Vec<&BtreeIndex> = self
            .btrees
            .values()
            .filter(|b| b.def.table.eq_ignore_ascii_case(table))
            .map(|b| &**b)
            .collect();
        v.sort_by(|a, b| a.def.name.cmp(&b.def.name));
        v
    }

    /// Every B-tree index, sorted by (table, name) — catalog reflection.
    pub fn all_btrees(&self) -> Vec<&BtreeIndex> {
        let mut v: Vec<&BtreeIndex> = self.btrees.values().map(|b| &**b).collect();
        v.sort_by(|a, b| (&a.def.table, &a.def.name).cmp(&(&b.def.table, &b.def.name)));
        v
    }

    pub fn insert_btree(&mut self, ix: BtreeIndex) {
        self.btrees
            .insert(Self::btree_key(&ix.def.name), Arc::new(ix));
    }

    pub(crate) fn remove_btree(&mut self, name: &str) -> bool {
        self.btrees.remove(&Self::btree_key(name)).is_some()
    }

    fn btree_names_on(&self, table: &str) -> Vec<String> {
        self.btrees
            .iter()
            .filter(|(_, b)| b.def.table.eq_ignore_ascii_case(table))
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// Maintain every B-tree on `table` after version `(vid, values)` is appended.
    pub fn btree_row_inserted(&mut self, table: &str, vid: u64, values: &[Value]) {
        let names = self.btree_names_on(table);
        if names.is_empty() {
            return;
        }
        let Some(t) = self.tables.get(&Self::btree_key(table)) else {
            return;
        };
        let t = Arc::clone(t);
        for n in names {
            if let Some(ix) = self.btrees.get_mut(&n) {
                Arc::make_mut(ix).insert(&t.schema, vid, values);
            }
        }
    }

    /// Remove discarded (rolled-back) versions from every B-tree on `table`.
    pub(crate) fn btree_rows_removed(&mut self, table: &str, rows: &[(u64, Vec<Value>)]) {
        if rows.is_empty() {
            return;
        }
        let Some(t) = self.tables.get(&Self::btree_key(table)) else {
            return;
        };
        let t = Arc::clone(t);
        for n in self.btree_names_on(table) {
            if let Some(ix) = self.btrees.get_mut(&n) {
                let ix = Arc::make_mut(ix);
                for (vid, values) in rows {
                    ix.remove(&t.schema, *vid, values);
                }
            }
        }
    }

    /// Drop rolled-back versions `(table, vid, values)` from the B-trees.
    pub(crate) fn btree_discard(&mut self, gone: Vec<(String, u64, Vec<Value>)>) {
        let mut by_table: std::collections::BTreeMap<String, Vec<(u64, Vec<Value>)>> =
            std::collections::BTreeMap::new();
        for (t, vid, values) in gone {
            by_table.entry(t).or_default().push((vid, values));
        }
        for (t, rows) in by_table {
            self.btree_rows_removed(&t, &rows);
        }
    }

    /// Restore ascending-vid row order after replay (commit order can differ
    /// from vid-allocation order under group commit), so vid lookups stay
    /// binary searches and scan order matches the live store's.
    pub(crate) fn sort_rows_by_vid(&mut self) {
        for t in self.tables.values_mut() {
            if t.rows.windows(2).any(|w| w[0].vid > w[1].vid) {
                Arc::make_mut(t).rows.sort_by_key(|r| r.vid);
            }
        }
    }

    /// Whether `table` has any B-tree index (lets replay skip key building).
    pub(crate) fn has_btree_on(&self, table: &str) -> bool {
        self.btrees
            .values()
            .any(|b| b.def.table.eq_ignore_ascii_case(table))
    }

    /// Bring `table`'s constraint-backed indexes in line with its schema: one per
    /// `PRIMARY KEY` / `UNIQUE` set (`<t>_pkey`, `<t>_<cols>_key`), built from the
    /// rows; indexes for sets that no longer exist are dropped.
    pub(crate) fn sync_constraint_btrees(&mut self, table: &str) {
        let Some(t) = self.tables.get(&Self::btree_key(table)) else {
            return;
        };
        let t = Arc::clone(t);
        let schema = &t.schema;
        let pk = schema.primary_key_indices();
        let wanted: Vec<(Vec<usize>, bool)> = schema
            .unique_sets()
            .into_iter()
            .map(|s| {
                let is_pk = !pk.is_empty() && s == pk;
                (s, is_pk)
            })
            .collect();
        // Existing constraint indexes, keyed by their column-position set.
        let mut have: Vec<(String, Vec<usize>, bool)> = Vec::new();
        for n in self.btree_names_on(table) {
            let b = &self.btrees[&n];
            if b.def.origin == BtreeOrigin::User {
                continue;
            }
            let cols: Option<Vec<usize>> = b.cols.iter().copied().collect();
            match cols {
                Some(c) => have.push((n, c, b.def.origin == BtreeOrigin::PrimaryKey)),
                None => {
                    self.btrees.remove(&n);
                }
            }
        }
        for (name, cols, is_pk) in &have {
            if !wanted.iter().any(|(w, p)| w == cols && p == is_pk) {
                self.btrees.remove(name);
            }
        }
        for (set, is_pk) in wanted {
            if have.iter().any(|(_, c, p)| *c == set && *p == is_pk) {
                continue;
            }
            let base = if is_pk {
                format!("{}_pkey", schema.name)
            } else {
                let names: Vec<&str> = set
                    .iter()
                    .map(|&i| schema.columns[i].name.as_str())
                    .collect();
                format!("{}_{}_key", schema.name, names.join("_"))
            };
            let mut name = base.clone();
            let mut n = 1;
            while self.has_index(&name) {
                name = format!("{base}{n}");
                n += 1;
            }
            let def = BtreeDef {
                name,
                table: schema.name.clone(),
                unique: true,
                keys: set
                    .iter()
                    .map(|&i| KeyPart {
                        expr: Expr::Column(schema.columns[i].name.clone()),
                        desc: false,
                        nulls_first: true,
                    })
                    .collect(),
                predicate: None,
                origin: if is_pk {
                    BtreeOrigin::PrimaryKey
                } else {
                    BtreeOrigin::Unique
                },
                sql: String::new(),
            };
            self.insert_btree(BtreeIndex::build(def, &t));
        }
    }

    /// Follow a schema change on `table` (live DDL and replay alike).
    pub(crate) fn btree_schema_changed(&mut self, table: &str, change: SchemaChange) {
        match change {
            SchemaChange::RenameTable(to) => {
                for n in self.btree_names_on(table) {
                    if let Some(ix) = self.btrees.get_mut(&n) {
                        Arc::make_mut(ix).def.table = to.to_string();
                    }
                }
                return;
            }
            SchemaChange::RenameColumn(from, to) => {
                for n in self.btree_names_on(table) {
                    if let Some(ix) = self.btrees.get_mut(&n) {
                        let ix = Arc::make_mut(ix);
                        for k in &mut ix.def.keys {
                            rename_column(&mut k.expr, from, to);
                        }
                        if let Some(p) = &mut ix.def.predicate {
                            rename_column(p, from, to);
                        }
                    }
                }
            }
            SchemaChange::DropColumn(col) => {
                // Postgres drops an index that depends on a dropped column.
                for n in self.btree_names_on(table) {
                    let b = &self.btrees[&n];
                    let uses = b.def.keys.iter().any(|k| references_column(&k.expr, col))
                        || b.def
                            .predicate
                            .as_ref()
                            .is_some_and(|p| references_column(p, col));
                    if uses {
                        self.btrees.remove(&n);
                    }
                }
            }
            SchemaChange::Columns => {}
        }
        // Column positions may have moved: rebuild what remains, then re-derive
        // the constraint indexes from the new schema.
        if let Some(t) = self.tables.get(&Self::btree_key(table)) {
            let t = Arc::clone(t);
            for n in self.btree_names_on(table) {
                let def = self.btrees[&n].def.clone();
                self.btrees.insert(n, Arc::new(BtreeIndex::build(def, &t)));
            }
        }
        self.sync_constraint_btrees(table);
    }
}

// ---- lookup helpers (constraint enforcement, FK #133) ------------------------

/// The index whose leading parts are exactly the plain columns `cols` (in any
/// order), with the permutation mapping index part → position in `cols`.
fn index_for_columns<'s>(
    store: &'s Store,
    table: &str,
    cols: &[usize],
) -> Option<(&'s BtreeIndex, Vec<usize>)> {
    let mut best: Option<(&BtreeIndex, Vec<usize>)> = None;
    for ix in store.btrees_on(table) {
        if ix.def.predicate.is_some() || ix.def.keys.len() < cols.len() || !ix.unkeyed.is_empty() {
            continue;
        }
        let mut perm = Vec::with_capacity(cols.len());
        for c in ix.cols.iter().take(cols.len()) {
            match c.and_then(|c| cols.iter().position(|&x| x == c)) {
                Some(p) if !perm.contains(&p) => perm.push(p),
                _ => break,
            }
        }
        if perm.len() != cols.len() {
            continue;
        }
        // Prefer an exact-width index (a constraint index) over a wider one.
        let better = match &best {
            None => true,
            Some((b, _)) => ix.def.keys.len() < b.def.keys.len(),
        };
        if better {
            best = Some((ix, perm));
        }
    }
    best
}

/// Whether some B-tree on `table` is led by exactly the columns `cols`.
pub(crate) fn covers(store: &Store, table: &str, cols: &[usize]) -> bool {
    index_for_columns(store, table, cols).is_some()
}

/// Candidate vids of versions of `table` whose columns `cols` may equal the
/// corresponding values of `row` — via the narrowest index led by those columns.
/// `None` when no such index exists (the caller falls back to a scan). The
/// candidates are a superset: the caller still checks equality and visibility.
pub(crate) fn key_candidates(
    store: &Store,
    table: &str,
    cols: &[usize],
    row: &[Value],
) -> Option<Vec<u64>> {
    let (ix, perm) = index_for_columns(store, table, cols)?;
    let mut prefix = Vec::new();
    for (part, &p) in ix.def.keys.iter().zip(&perm) {
        encode_part(&mut prefix, &row[cols[p]], part.desc, part.nulls_first);
    }
    if ix.def.keys.len() == cols.len() {
        return Some(ix.exact(&prefix));
    }
    let hi = prefix_end(&prefix);
    let mut out: Vec<u64> = ix.range(&prefix, &hi).map(|(_, v)| *v).collect();
    out.sort_unstable();
    Some(out)
}

/// [`key_candidates`] for a projected key (`key[i]` is the value of column
/// `cols[i]`): candidate vids, ascending and deduplicated, or `None` when no
/// index led by `cols` can serve the probe (the caller scans).
pub(crate) fn key_candidates_for(
    store: &Store,
    table: &str,
    cols: &[usize],
    key: &[Value],
) -> Option<Vec<u64>> {
    let width = cols.iter().copied().max().map_or(0, |m| m + 1);
    let mut row = vec![Value::Null; width];
    for (&c, k) in cols.iter().zip(key) {
        row[c] = k.clone();
    }
    let mut vids = key_candidates(store, table, cols, &row)?;
    vids.sort_unstable();
    vids.dedup();
    Some(vids)
}

/// Who already holds the unique key `bytes` in `ix` (versions in `exclude`
/// skipped): `live` — a version this writer sees in the latest committed state
/// or as its own pending insert (a violation); `pending` — another in-flight
/// writer's live pending insert (under group commit its append may still be in
/// flight), a retryable conflict rather than a missed duplicate.
fn key_holders(
    store: &Store,
    t: &Table,
    ix: &BtreeIndex,
    bytes: &[u8],
    exclude: &HashSet<u64>,
    owner: u64,
) -> (bool, bool) {
    let (mut live, mut pending) = (false, false);
    for vid in ix.exact(bytes) {
        let Some(v) = t.version(vid).filter(|_| !exclude.contains(&vid)) else {
            continue;
        };
        if !matches!(ix.row_key(&t.schema, &v.values), RowKey::Key { bytes: b, .. } if b == bytes) {
            continue;
        }
        if v.visible_to_writer(store.committed_lsn, owner) {
            live = true;
        } else if v.create_lsn == PENDING && v.owner != owner && v.delete_lsn == 0 {
            pending = true;
        }
    }
    (live, pending)
}

/// Every live version (visible to `owner`, not in `exclude`) holding one of
/// `row`'s keys in a user `CREATE UNIQUE INDEX` on `table`, as `(index name,
/// vid)` — the upsert arbiter lookup (#134). Another in-flight writer's pending
/// insert of such a key is a retryable conflict.
pub(crate) fn unique_index_holders(
    store: &Store,
    table: &str,
    row: &[Value],
    exclude: &HashSet<u64>,
    owner: u64,
) -> Result<Vec<(String, u64)>> {
    let mut out = Vec::new();
    let Some(t) = store.table(table) else {
        return Ok(out);
    };
    for ix in store.btrees_on(table) {
        if !ix.def.unique || ix.def.origin != BtreeOrigin::User {
            continue;
        }
        let bytes = match ix.row_key(&t.schema, row) {
            RowKey::Key {
                bytes,
                has_null: false,
                ..
            } => bytes,
            RowKey::Unkeyed => return Err(unkeyable(ix)),
            _ => continue,
        };
        for vid in ix.exact(&bytes) {
            let Some(v) = t.version(vid).filter(|_| !exclude.contains(&vid)) else {
                continue;
            };
            if !matches!(ix.row_key(&t.schema, &v.values), RowKey::Key { bytes: b, .. } if b == bytes)
            {
                continue;
            }
            if v.visible_to_writer(store.committed_lsn, owner) {
                out.push((ix.def.name.clone(), vid));
            } else if v.create_lsn == PENDING && v.owner != owner && v.delete_lsn == 0 {
                return Err(unique_race(table, &ix.def.name));
            }
        }
    }
    Ok(out)
}

/// A row whose unique-index key (or partial predicate) fails to evaluate cannot
/// be checked for uniqueness, so the write is refused (as Postgres errors).
fn unkeyable(ix: &BtreeIndex) -> EngineError {
    EngineError::sql(format!(
        "cannot evaluate the key of unique index {} on {} for this row",
        ix.def.name, ix.def.table
    ))
}

/// The retryable conflict for a unique key a concurrent writer is inserting.
pub(crate) fn unique_race(table: &str, what: &str) -> EngineError {
    EngineError::new(
        EngineStatus::ErrConflict,
        format!(
            "write conflict: {table} ({what}) key is being inserted by a concurrent transaction; retry the transaction"
        ),
    )
}

/// Enforce every user `CREATE UNIQUE INDEX` on `table` for rows being written:
/// a new row's key (NULL-containing keys are exempt, as in Postgres) must not
/// equal a live row's (other than the `exclude`d versions it replaces) or an
/// earlier new row's. Constraint-backed indexes are enforced by the PK/UNIQUE
/// paths in `exec.rs`.
pub(crate) fn check_unique_indexes(
    store: &Store,
    table: &str,
    new_rows: &[&[Value]],
    exclude: &HashSet<u64>,
    owner: u64,
) -> Result<()> {
    let Some(t) = store.table(table) else {
        return Ok(());
    };
    for ix in store.btrees_on(table) {
        if !ix.def.unique || ix.def.origin != BtreeOrigin::User {
            continue;
        }
        let mut batch: HashSet<Vec<u8>> = HashSet::new();
        for row in new_rows {
            let bytes = match ix.row_key(&t.schema, row) {
                RowKey::Key {
                    bytes,
                    has_null: false,
                    ..
                } => bytes,
                RowKey::Unkeyed => return Err(unkeyable(ix)),
                _ => continue,
            };
            let (live, pending) = key_holders(store, t, ix, &bytes, exclude, owner);
            if pending {
                return Err(unique_race(table, &ix.def.name));
            }
            if live || !batch.insert(bytes) {
                return Err(EngineError::constraint(format!(
                    "UNIQUE constraint failed: {table} (index {})",
                    ix.def.name
                )));
            }
        }
    }
    Ok(())
}

// ---- planner ----------------------------------------------------------------

/// A chosen index access path.
pub(crate) struct IndexScan {
    pub index: String,
    /// Half-open byte ranges `[lo, hi)` (`None` = unbounded above).
    ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// `Some` when the scan order satisfies the query's `ORDER BY`.
    order: Option<OrderedScan>,
    /// Human-readable condition, for `EXPLAIN`.
    pub cond: String,
}

struct OrderedScan {
    reverse: bool,
    /// Ties are broken by vid within groups equal on this many leading parts
    /// (matching the stable sort a full scan applies).
    group_parts: usize,
}

impl IndexScan {
    pub fn is_ordered(&self) -> bool {
        self.order.is_some()
    }
}

/// How one conjunct constrains a key part.
enum Constraint {
    /// Equality / `IN` list / `IS NULL` (`Value::Null`) probe values.
    Eq(Vec<Value>),
    Range(Option<Value>, Option<Value>),
}

/// How a constant may probe a key part that has held the kinds in `seen`.
#[derive(Clone, Copy, PartialEq)]
enum ProbeUse {
    /// Every key SQL considers equal to the value encodes exactly like it.
    Point,
    /// SQL may also equate keys with other encodings (the engine compares
    /// INTEGER/REAL as `f64`): probe the whole `f64` rounding interval instead.
    Widen,
    /// Keys of another class may compare equal (NUMERIC vs numeric TEXT, #135):
    /// leave this conjunct to the scan.
    No,
}

fn probe_use(seen: u16, v: &Value) -> ProbeUse {
    let numeric = |unsafe_kinds: u16| {
        if seen & unsafe_kinds == 0 {
            ProbeUse::Point
        } else {
            ProbeUse::Widen
        }
    };
    match v {
        Value::Null | Value::Blob(_) | Value::Vector(_) => ProbeUse::Point,
        // |i| < 2^53 equals another key only when exactly equal.
        Value::Int(_) if seen_bit(v) == SEEN_INT => ProbeUse::Point,
        Value::Int(_) => numeric(SEEN_BIGINT | SEEN_REAL),
        Value::Real(_) => numeric(SEEN_BIGINT | SEEN_DECIMAL),
        Value::Numeric(_) if seen & SEEN_TEXT != 0 => ProbeUse::No,
        Value::Numeric(_) => numeric(SEEN_REAL),
        Value::Text(_) if seen & (SEEN_DECIMAL | TEMPORAL_FAMILY) != 0 => ProbeUse::No,
        Value::Text(_) => ProbeUse::Point,
        // A date/time equals keys of another class only across kinds (via the
        // session zone) or against text: then leave it to the scan.
        Value::Temporal(t) => {
            let own = temporal_seen(t.kind());
            if seen & (TEMPORAL_FAMILY | SEEN_TEXT) & !own != 0 {
                ProbeUse::No
            } else {
                ProbeUse::Point
            }
        }
    }
}

/// The `f64` the engine compares a number as, if `v` is one.
fn f64_image(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Real(r) => Some(*r),
        Value::Numeric(d) => Some(d.to_f64()),
        _ => None,
    }
}

/// The adjacent `f64` above (`up`) or below `f` (saturating at ±infinity).
fn f64_step(f: f64, up: bool) -> f64 {
    if f.is_nan() || (f.is_infinite() && (f > 0.0) == up) {
        return f;
    }
    if f == 0.0 {
        let tiny = f64::from_bits(1);
        return if up { tiny } else { -tiny };
    }
    let b = f.to_bits();
    f64::from_bits(if (f > 0.0) == up { b + 1 } else { b - 1 })
}

/// A range bound widened to cover every key SQL could order on `v`'s side of
/// it: for a number, the neighbouring `f64` (its shortest decimal lies outside
/// the rounding interval of `v`'s image, so the bound is a strict superset under
/// both exact and `f64` comparison); `None` = unbounded. Other values as-is.
fn widen(v: &Value, up: bool) -> Option<Value> {
    match f64_image(v) {
        Some(f) if f.is_nan() => None,
        Some(f) => Some(Value::Real(f64_step(f, up))),
        None => Some(v.clone()),
    }
}

/// The kinds-seen bit of a value — hash-join callers fold these per key column
/// and check [`join_key_safe`].
pub(crate) fn value_bits(v: &Value) -> u16 {
    seen_bit(v)
}

/// Whether byte-equal [`equality_key`]s find every pair SQL considers equal
/// between key columns that have held kinds `a` and `b`. Not when NUMERIC meets
/// TEXT, when `f64`-compared numbers that differ exactly can meet (large
/// integers with large integers or REAL), or REAL meets NUMERIC.
pub(crate) fn join_key_safe(a: u16, b: u16) -> bool {
    let cross = |x: u16, y: u16| (a & x != 0 && b & y != 0) || (a & y != 0 && b & x != 0);
    let temporal = (a | b) & TEMPORAL_FAMILY;
    let temporal_mix = temporal != 0 && ((a | b) & SEEN_TEXT != 0 || temporal.count_ones() > 1);
    !(temporal_mix
        || cross(SEEN_TEXT, SEEN_DECIMAL)
        || cross(SEEN_BIGINT, SEEN_BIGINT | SEEN_REAL)
        || cross(SEEN_REAL, SEEN_DECIMAL))
}

/// Whether a key part holding kinds `seen` is totally ordered by its encoding
/// exactly as `ORDER BY` (`Value::sql_cmp`) orders it — ties included.
fn order_safe(seen: u16) -> bool {
    let v = seen & !SEEN_NULL;
    if v & NUMERIC_FAMILY == 0 {
        return v.count_ones() <= 1;
    }
    v & !NUMERIC_FAMILY == 0
        && v & (SEEN_NAN | SEEN_BIGINT) == 0
        && !(v & SEEN_REAL != 0 && v & SEEN_DECIMAL != 0)
}

/// Split a `WHERE` into its top-level `AND` conjuncts.
fn conjuncts<'e>(e: &'e Expr, out: &mut Vec<&'e Expr>) {
    match e {
        Expr::Binary {
            op: BinOp::And,
            l,
            r,
        } => {
            conjuncts(l, out);
            conjuncts(r, out);
        }
        other => out.push(other),
    }
}

/// Whether `e` is a statement-level constant (no row references, no volatile
/// functions) — safe to evaluate once and use as an index probe.
fn is_const(e: &Expr) -> bool {
    match e {
        Expr::Null
        | Expr::Int(_)
        | Expr::Numeric(_)
        | Expr::Str(_)
        | Expr::Lit(_)
        | Expr::Param(_)
        | Expr::Vector(_) => true,
        Expr::Unary { e, .. } | Expr::Cast { e, .. } => is_const(e),
        Expr::Binary { l, r, .. } => is_const(l) && is_const(r),
        Expr::Func { name, args } => !is_volatile(name) && args.iter().all(is_const),
        _ => false,
    }
}

fn const_value(e: &Expr, params: &[Value]) -> Option<Value> {
    if !is_const(e) {
        return None;
    }
    crate::exec::eval_const_expr(e, params).ok()
}

/// What `conj` says about key expression `key`, if anything.
fn constraint_on(
    conj: &Expr,
    key: &Expr,
    schema: &TableSchema,
    params: &[Value],
) -> Option<Constraint> {
    match conj {
        Expr::Binary { op, l, r } => {
            let (op, c) = if expr_eq(l, key, schema) {
                (*op, r)
            } else if expr_eq(r, key, schema) {
                (flip(*op)?, l)
            } else {
                return None;
            };
            let v = const_value(c, params)?;
            match op {
                BinOp::Eq => Some(Constraint::Eq(vec![v])),
                BinOp::Gt | BinOp::Ge => Some(Constraint::Range(Some(v), None)),
                BinOp::Lt | BinOp::Le => Some(Constraint::Range(None, Some(v))),
                _ => None,
            }
        }
        Expr::InList {
            e,
            list,
            negated: false,
        } if expr_eq(e, key, schema) => {
            let vals: Option<Vec<Value>> = list.iter().map(|x| const_value(x, params)).collect();
            // `x IN (…, NULL)` never matches through the NULL; drop it.
            Some(Constraint::Eq(
                vals?.into_iter().filter(|v| !v.is_null()).collect(),
            ))
        }
        Expr::Between {
            e,
            lo,
            hi,
            negated: false,
        } if expr_eq(e, key, schema) => Some(Constraint::Range(
            const_value(lo, params),
            const_value(hi, params),
        )),
        Expr::IsNull { e, negated: false } if expr_eq(e, key, schema) => {
            Some(Constraint::Eq(vec![Value::Null]))
        }
        _ => None,
    }
}

/// Adapt a constraint to what the key part has held (see [`ProbeUse`]): an
/// equality that is not an exact point becomes a (widened) one-value range; an
/// `IN` list with such a value, or any unusable value, drops the constraint.
fn usable(k: Constraint, seen: u16) -> Option<Constraint> {
    let fit = |v: Option<Value>| v.map(|v| fit_temporal(v, seen));
    let k = match k {
        Constraint::Eq(vs) => {
            Constraint::Eq(vs.into_iter().map(|v| fit_temporal(v, seen)).collect())
        }
        Constraint::Range(lo, hi) => Constraint::Range(fit(lo), fit(hi)),
    };
    match k {
        Constraint::Eq(vs) => {
            let uses: Vec<ProbeUse> = vs.iter().map(|v| probe_use(seen, v)).collect();
            if uses.iter().all(|u| *u == ProbeUse::Point) {
                Some(Constraint::Eq(vs))
            } else if vs.len() == 1 && uses[0] == ProbeUse::Widen {
                let v = vs.into_iter().next();
                Some(Constraint::Range(v.clone(), v))
            } else {
                None
            }
        }
        Constraint::Range(lo, hi) => {
            let ok = [&lo, &hi]
                .into_iter()
                .flatten()
                .all(|v| probe_use(seen, v) != ProbeUse::No);
            ok.then_some(Constraint::Range(lo, hi))
        }
    }
}

/// Mirror a comparison so the key is on the left (`5 < a` → `a > 5`).
fn flip(op: BinOp) -> Option<BinOp> {
    Some(match op {
        BinOp::Eq => BinOp::Eq,
        BinOp::Lt => BinOp::Gt,
        BinOp::Le => BinOp::Ge,
        BinOp::Gt => BinOp::Lt,
        BinOp::Ge => BinOp::Le,
        _ => return None,
    })
}

/// Most probe combinations an `IN`-list cartesian product may expand to.
const MAX_PROBES: usize = 256;

/// One index's candidate access path and its score.
struct Candidate {
    score: u32,
    scan: IndexScan,
}

/// Choose the best B-tree access path for a single-table query on `table`, or
/// `None` for a full scan. `order` is the query's resolved `ORDER BY` (empty
/// when ordering is not wanted, e.g. an aggregate); `has_limit` lets a pure
/// ordered scan (no usable predicate) be chosen for `ORDER BY … LIMIT`.
pub(crate) fn plan(
    store: &Store,
    table: &str,
    filter: Option<&Expr>,
    order: &[OrderKey],
    has_limit: bool,
    params: &[Value],
) -> Result<Option<IndexScan>> {
    let Some(t) = store.table(table) else {
        return Ok(None);
    };
    let mut conj = Vec::new();
    if let Some(f) = filter {
        conjuncts(f, &mut conj);
    }
    let mut best: Option<Candidate> = None;
    for ix in store.btrees_on(table) {
        if let Some(c) = plan_index(ix, &t.schema, &conj, order, has_limit, params) {
            if best.as_ref().map_or(true, |b| c.score > b.score) {
                best = Some(c);
            }
        }
    }
    Ok(best.map(|c| c.scan))
}

fn plan_index(
    ix: &BtreeIndex,
    schema: &TableSchema,
    conj: &[&Expr],
    order: &[OrderKey],
    has_limit: bool,
    params: &[Value],
) -> Option<Candidate> {
    // A partial index only covers rows satisfying its predicate, so the query
    // must assert that predicate verbatim.
    if let Some(p) = &ix.def.predicate {
        if !conj.iter().any(|c| expr_eq(c, p, schema)) {
            return None;
        }
    }
    let keys = &ix.def.keys;
    let Bindings { eqs, used, range } = bind_parts(ix, schema, conj, params);
    let combos = eqs
        .iter()
        .try_fold(1usize, |acc, v| acc.checked_mul(v.len().max(1)));
    let combos = combos.filter(|&n| n <= MAX_PROBES)?;
    let n_eq = eqs.len();

    let ordered = if order.is_empty() || combos > 1 || !ix.unkeyed.is_empty() {
        None
    } else {
        order_direction(ix, schema, order, n_eq)
    };
    let full_eq_unique = ix.def.unique && n_eq == keys.len() && combos == 1;
    let filter_driven = n_eq > 0 || range.is_some();
    if !(filter_driven || ordered.is_some() && has_limit) {
        return None;
    }
    let score = if full_eq_unique {
        1000
    } else {
        (n_eq as u32) * 10
            + if range.is_some() { 5 } else { 0 }
            + if ordered.is_some() { 3 } else { 0 }
    };

    let ranges = expand_ranges(keys, &eqs, &range);
    let mut cond = used.join(" AND ");
    if let Some(o) = &ordered {
        if !cond.is_empty() {
            cond.push_str("; ");
        }
        cond.push_str(if o.reverse {
            "index order (backward) satisfies ORDER BY"
        } else {
            "index order satisfies ORDER BY"
        });
    }
    Some(Candidate {
        score,
        scan: IndexScan {
            index: ix.def.name.clone(),
            ranges,
            order: ordered,
            cond,
        },
    })
}

/// What a query's conjuncts bind on an index: equality probe values for the
/// leading key parts, then at most one range on the next part.
struct Bindings {
    eqs: Vec<Vec<Value>>,
    used: Vec<String>,
    range: Option<(Option<Value>, Option<Value>)>,
}

fn bind_parts(ix: &BtreeIndex, schema: &TableSchema, conj: &[&Expr], params: &[Value]) -> Bindings {
    let keys = &ix.def.keys;
    let mut eqs: Vec<Vec<Value>> = Vec::new();
    let mut used: Vec<String> = Vec::new();
    let mut range: Option<(Option<Value>, Option<Value>)> = None;
    for (i, part) in keys.iter().enumerate() {
        let mut eq: Option<Vec<Value>> = None;
        let mut rng: Option<(Option<Value>, Option<Value>)> = None;
        for c in conj {
            let found =
                constraint_on(c, &part.expr, schema, params).and_then(|k| usable(k, ix.seen[i]));
            match found {
                Some(Constraint::Eq(v)) if eq.is_none() => {
                    eq = Some(v);
                    used.push(render(c).unwrap_or_else(|| "…".into()));
                }
                Some(Constraint::Range(lo, hi)) => {
                    let (plo, phi) = rng.get_or_insert((None, None));
                    if plo.is_none() {
                        *plo = lo;
                    }
                    if phi.is_none() {
                        *phi = hi;
                    }
                    used.push(render(c).unwrap_or_else(|| "…".into()));
                }
                _ => {}
            }
        }
        match (eq, rng) {
            (Some(v), _) => eqs.push(v),
            (None, Some(r)) => {
                range = Some(r);
                break;
            }
            (None, None) => break,
        }
    }
    Bindings { eqs, used, range }
}

/// Expand the equality probe combinations (and the trailing range) into the
/// byte ranges to scan.
fn expand_ranges(
    keys: &[KeyPart],
    eqs: &[Vec<Value>],
    range: &Option<(Option<Value>, Option<Value>)>,
) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let n_eq = eqs.len();
    let mut prefixes: Vec<Vec<u8>> = vec![Vec::new()];
    for (part, vals) in keys.iter().zip(eqs) {
        let mut next = Vec::with_capacity(prefixes.len() * vals.len());
        for p in &prefixes {
            for v in vals {
                let mut q = p.clone();
                encode_part(&mut q, v, part.desc, part.nulls_first);
                next.push(q);
            }
        }
        prefixes = next;
    }
    prefixes
        .into_iter()
        .map(|p| match (range, keys.get(n_eq)) {
            (Some((lo, hi)), Some(part)) => value_range(p, lo, hi, part.desc),
            _ => {
                let hi = prefix_end(&p);
                (p, hi)
            }
        })
        .collect()
}

/// The byte range covering prefix `p` followed by a value in `[lo, hi]` (either
/// side optional; NULL bounds are treated as unbounded — the recheck rejects).
fn value_range(
    p: Vec<u8>,
    lo: &Option<Value>,
    hi: &Option<Value>,
    desc: bool,
) -> (Vec<u8>, Option<Vec<u8>>) {
    let enc = |v: &Value| {
        let mut q = p.clone();
        encode_part(&mut q, v, desc, false);
        q
    };
    let lo = lo
        .as_ref()
        .filter(|v| !v.is_null())
        .and_then(|v| widen(v, false));
    let hi = hi
        .as_ref()
        .filter(|v| !v.is_null())
        .and_then(|v| widen(v, true));
    let (lo, hi) = (lo.as_ref(), hi.as_ref());
    // In byte order a DESC part's value range is reversed.
    let (first, last) = if desc { (hi, lo) } else { (lo, hi) };
    let start = match first {
        Some(v) => enc(v),
        None => {
            let mut q = p.clone();
            q.push(VALUE);
            q
        }
    };
    let end = match last {
        Some(v) => prefix_end(&enc(v)),
        None => {
            let mut q = p.clone();
            q.push(VALUE_END);
            Some(q)
        }
    };
    (start, end)
}

/// Whether the index order (after `n_eq` equality-bound parts) yields the
/// `ORDER BY` order — forward or backward — and the index is safe to order by.
fn order_direction(
    ix: &BtreeIndex,
    schema: &TableSchema,
    order: &[OrderKey],
    n_eq: usize,
) -> Option<OrderedScan> {
    let keys = &ix.def.keys;
    if n_eq + order.len() > keys.len() {
        return None;
    }
    let mut forward = true;
    let mut backward = true;
    for (j, ok) in order.iter().enumerate() {
        let i = n_eq + j;
        let part = &keys[i];
        if !expr_eq(&ok.expr, &part.expr, schema) {
            return None;
        }
        let seen = ix.seen[i];
        if !order_safe(seen) {
            return None;
        }
        let no_nulls = seen & SEEN_NULL == 0;
        forward &= ok.asc != part.desc && (no_nulls || ok.nulls_first == part.nulls_first);
        backward &= ok.asc == part.desc && (no_nulls || ok.nulls_first != part.nulls_first);
    }
    if !(forward || backward) {
        return None;
    }
    Some(OrderedScan {
        reverse: !forward,
        group_parts: n_eq + order.len(),
    })
}

/// Candidate vids of an unordered scan: ascending, deduplicated, plus unkeyed.
pub(crate) fn scan_vids(ix: &BtreeIndex, scan: &IndexScan) -> Vec<u64> {
    let mut out: Vec<u64> = Vec::new();
    for (lo, hi) in &scan.ranges {
        out.extend(ix.range(lo, hi).map(|(_, v)| *v));
    }
    out.extend(ix.unkeyed.iter().copied());
    out.sort_unstable();
    out.dedup();
    out
}

/// Visit an ordered scan's vids in `ORDER BY` order — within a group of equal
/// order keys, by ascending vid (the tie order a stable full-scan sort keeps) —
/// until `f` returns `false`.
pub(crate) fn for_each_ordered(
    ix: &BtreeIndex,
    scan: &IndexScan,
    mut f: impl FnMut(u64) -> Result<bool>,
) -> Result<()> {
    let Some(order) = &scan.order else {
        for vid in scan_vids(ix, scan) {
            if !f(vid)? {
                break;
            }
        }
        return Ok(());
    };
    let Some((lo, hi)) = scan.ranges.first() else {
        return Ok(());
    };
    let iter: Box<dyn Iterator<Item = &(Vec<u8>, u64)>> = if order.reverse {
        Box::new(ix.range(lo, hi).rev())
    } else {
        Box::new(ix.range(lo, hi))
    };
    let mut group: Vec<u64> = Vec::new();
    let mut group_key: &[u8] = &[];
    for (key, vid) in iter {
        let gk = &key[..ix.prefix_len(key, order.group_parts)];
        if gk != group_key && !group.is_empty() {
            group.sort_unstable();
            for v in group.drain(..) {
                if !f(v)? {
                    return Ok(());
                }
            }
        }
        group_key = gk;
        group.push(*vid);
    }
    group.sort_unstable();
    for v in group {
        if !f(v)? {
            break;
        }
    }
    Ok(())
}

/// Row versions for an unordered index scan of `table` driven by `filter` — the
/// UPDATE/DELETE access path. `None` → full scan.
pub(crate) fn candidate_rows<'t>(
    store: &'t Store,
    table: &str,
    filter: Option<&Expr>,
    params: &[Value],
) -> Result<Option<Vec<&'t RowVersion>>> {
    let Some(scan) = plan(store, table, filter, &[], false, params)? else {
        return Ok(None);
    };
    let (Some(ix), Some(t)) = (store.btree(&scan.index), store.table(table)) else {
        return Ok(None);
    };
    Ok(Some(
        scan_vids(ix, &scan)
            .into_iter()
            .filter_map(|v| t.version(v))
            .collect(),
    ))
}

/// The `EXPLAIN` line for a single-table access: index or sequential scan.
pub(crate) fn explain_access(
    store: &Store,
    table: &str,
    filter: Option<&Expr>,
    order: &[OrderKey],
    has_limit: bool,
    params: &[Value],
) -> String {
    match plan(store, table, filter, order, has_limit, params) {
        Ok(Some(s)) => format!("Index Scan using {} on {table} ({})", s.index, s.cond),
        _ => format!("Seq Scan on {table}"),
    }
}

// ---- expression utilities -----------------------------------------------------

/// Structural equality of two expressions over one table: column references
/// compare by resolved column (qualifier and case ignored), function names
/// case-insensitively.
pub(crate) fn expr_eq(a: &Expr, b: &Expr, schema: &TableSchema) -> bool {
    if let (Some(x), Some(y)) = (plain_column(a), plain_column(b)) {
        return match (schema.column_index(x), schema.column_index(y)) {
            (Some(i), Some(j)) => i == j,
            _ => x.eq_ignore_ascii_case(y),
        };
    }
    match (a, b) {
        (Expr::Null, Expr::Null) => true,
        (Expr::Int(x), Expr::Int(y)) => x == y,
        (Expr::Numeric(x), Expr::Numeric(y)) => x == y,
        (Expr::Str(x), Expr::Str(y)) => x == y,
        (Expr::Lit(x), Expr::Lit(y)) => x == y,
        (Expr::Func { name: n1, args: a1 }, Expr::Func { name: n2, args: a2 }) => {
            n1.eq_ignore_ascii_case(n2)
                && a1.len() == a2.len()
                && a1.iter().zip(a2).all(|(x, y)| expr_eq(x, y, schema))
        }
        (
            Expr::Binary {
                op: o1,
                l: l1,
                r: r1,
            },
            Expr::Binary {
                op: o2,
                l: l2,
                r: r2,
            },
        ) => o1 == o2 && expr_eq(l1, l2, schema) && expr_eq(r1, r2, schema),
        (Expr::Unary { op: o1, e: e1 }, Expr::Unary { op: o2, e: e2 }) => {
            std::mem::discriminant(o1) == std::mem::discriminant(o2) && expr_eq(e1, e2, schema)
        }
        (Expr::Cast { e: e1, target: t1 }, Expr::Cast { e: e2, target: t2 }) => {
            t1 == t2 && expr_eq(e1, e2, schema)
        }
        (Expr::IsNull { e: e1, negated: n1 }, Expr::IsNull { e: e2, negated: n2 }) => {
            n1 == n2 && expr_eq(e1, e2, schema)
        }
        _ => false,
    }
}

/// Visit every node of an expression (pre-order).
fn walk(e: &Expr, f: &mut dyn FnMut(&Expr)) {
    f(e);
    match e {
        Expr::Binary { l, r, .. } => {
            walk(l, f);
            walk(r, f);
        }
        Expr::Unary { e, .. } | Expr::IsNull { e, .. } | Expr::Cast { e, .. } => walk(e, f),
        Expr::Like {
            e, pattern, escape, ..
        } => {
            walk(e, f);
            walk(pattern, f);
            if let Some(x) = escape {
                walk(x, f);
            }
        }
        Expr::InList { e, list, .. } => {
            walk(e, f);
            for x in list {
                walk(x, f);
            }
        }
        Expr::Between { e, lo, hi, .. } => {
            walk(e, f);
            walk(lo, f);
            walk(hi, f);
        }
        Expr::Case {
            operand,
            whens,
            els,
        } => {
            if let Some(o) = operand {
                walk(o, f);
            }
            for (c, r) in whens {
                walk(c, f);
                walk(r, f);
            }
            if let Some(x) = els {
                walk(x, f);
            }
        }
        Expr::Func { args, .. } => {
            for a in args {
                walk(a, f);
            }
        }
        _ => {}
    }
}

/// Mutable twin of [`walk`], for column renames.
fn walk_mut(e: &mut Expr, f: &mut dyn FnMut(&mut Expr)) {
    f(e);
    match e {
        Expr::Binary { l, r, .. } => {
            walk_mut(l, f);
            walk_mut(r, f);
        }
        Expr::Unary { e, .. } | Expr::IsNull { e, .. } | Expr::Cast { e, .. } => walk_mut(e, f),
        Expr::Like {
            e, pattern, escape, ..
        } => {
            walk_mut(e, f);
            walk_mut(pattern, f);
            if let Some(x) = escape {
                walk_mut(x, f);
            }
        }
        Expr::InList { e, list, .. } => {
            walk_mut(e, f);
            for x in list {
                walk_mut(x, f);
            }
        }
        Expr::Between { e, lo, hi, .. } => {
            walk_mut(e, f);
            walk_mut(lo, f);
            walk_mut(hi, f);
        }
        Expr::Case {
            operand,
            whens,
            els,
        } => {
            if let Some(o) = operand {
                walk_mut(o, f);
            }
            for (c, r) in whens {
                walk_mut(c, f);
                walk_mut(r, f);
            }
            if let Some(x) = els {
                walk_mut(x, f);
            }
        }
        Expr::Func { args, .. } => {
            for a in args {
                walk_mut(a, f);
            }
        }
        _ => {}
    }
}

fn rename_column(e: &mut Expr, from: &str, to: &str) {
    walk_mut(e, &mut |n| match n {
        Expr::Column(c) | Expr::Qualified(_, c) if c.eq_ignore_ascii_case(from) => {
            *c = to.to_string();
        }
        _ => {}
    });
}

fn references_column(e: &Expr, col: &str) -> bool {
    let mut hit = false;
    walk(e, &mut |n| {
        if let Expr::Column(c) | Expr::Qualified(_, c) = n {
            hit |= c.eq_ignore_ascii_case(col);
        }
    });
    hit
}

/// Words the parser treats as keywords somewhere an identifier can appear; a
/// rendered name equal to one is quoted. Over-quoting is harmless.
fn is_keyword(s: &str) -> bool {
    const KW: &[&str] = &[
        "all",
        "and",
        "as",
        "asc",
        "between",
        "by",
        "case",
        "check",
        "constraint",
        "create",
        "cross",
        "default",
        "delete",
        "desc",
        "distinct",
        "do",
        "else",
        "end",
        "except",
        "exists",
        "false",
        "foreign",
        "from",
        "full",
        "group",
        "having",
        "ilike",
        "in",
        "index",
        "inner",
        "insert",
        "intersect",
        "into",
        "is",
        "join",
        "key",
        "left",
        "like",
        "limit",
        "not",
        "null",
        "nulls",
        "offset",
        "on",
        "or",
        "order",
        "outer",
        "primary",
        "references",
        "returning",
        "right",
        "select",
        "set",
        "table",
        "then",
        "true",
        "union",
        "unique",
        "update",
        "using",
        "values",
        "when",
        "where",
        "window",
        "with",
    ];
    KW.contains(&s)
}

/// Quote an identifier when it would not survive the lexer unquoted.
fn ident(s: &str) -> String {
    let plain = s
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if plain && !is_keyword(s) {
        s.to_string()
    } else {
        format!("\"{}\"", s.replace('"', "\"\""))
    }
}

/// Render an expression back to SQL (the subset index keys/predicates use);
/// `None` when a node has no rendering here.
pub(crate) fn render(e: &Expr) -> Option<String> {
    Some(match e {
        Expr::Null => "NULL".into(),
        Expr::Int(i) => i.to_string(),
        Expr::Numeric(d) => d.to_string(),
        Expr::Str(s) => format!("'{}'", s.replace('\'', "''")),
        Expr::Lit(v) => match v {
            Value::Null => "NULL".into(),
            Value::Int(i) => i.to_string(),
            Value::Real(r) => format!("{r:?}"),
            Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
            _ => return None,
        },
        Expr::Param(n) => format!("${n}"),
        Expr::Column(c) => ident(c),
        Expr::Qualified(t, c) => format!("{}.{}", ident(t), ident(c)),
        Expr::Func { name, args } => {
            let a: Option<Vec<String>> = args.iter().map(render).collect();
            format!("{}({})", name.to_ascii_lowercase(), a?.join(", "))
        }
        Expr::Binary { op, l, r } => {
            let o = match op {
                BinOp::Eq => "=",
                BinOp::Ne => "<>",
                BinOp::Lt => "<",
                BinOp::Le => "<=",
                BinOp::Gt => ">",
                BinOp::Ge => ">=",
                BinOp::And => "AND",
                BinOp::Or => "OR",
                BinOp::Add => "+",
                BinOp::Sub => "-",
                BinOp::Mul => "*",
                BinOp::Div => "/",
                BinOp::Mod => "%",
                BinOp::Concat => "||",
                BinOp::VecL2 => "<->",
                BinOp::VecCosine => "<=>",
                BinOp::VecIp => "<#>",
            };
            format!("({} {o} {})", render(l)?, render(r)?)
        }
        Expr::Unary { op, e } => match op {
            UnOp::Not => format!("(NOT {})", render(e)?),
            UnOp::Neg => format!("(-{})", render(e)?),
        },
        Expr::Cast { e, target } => {
            let t = match target {
                CastTarget::Int => "bigint".to_string(),
                CastTarget::Real => "double precision".to_string(),
                CastTarget::Text => "text".to_string(),
                CastTarget::Bool => "boolean".to_string(),
                CastTarget::Numeric(None) => "numeric".to_string(),
                CastTarget::Numeric(Some((p, s))) => format!("numeric({p},{s})"),
                CastTarget::Temporal(k) => k.sql_name().to_string(),
                CastTarget::Bytea => "bytea".to_string(),
                CastTarget::Passthrough => return None,
            };
            format!("({})::{t}", render(e)?)
        }
        Expr::IsNull { e, negated } => {
            format!(
                "({} IS {}NULL)",
                render(e)?,
                if *negated { "NOT " } else { "" }
            )
        }
        Expr::InList { e, list, negated } => {
            let l: Option<Vec<String>> = list.iter().map(render).collect();
            format!(
                "({} {}IN ({}))",
                render(e)?,
                if *negated { "NOT " } else { "" },
                l?.join(", ")
            )
        }
        Expr::Between { e, lo, hi, negated } => format!(
            "({} {}BETWEEN {} AND {})",
            render(e)?,
            if *negated { "NOT " } else { "" },
            render(lo)?,
            render(hi)?
        ),
        _ => return None,
    })
}

/// `CREATE [UNIQUE] INDEX name ON table USING btree (…) [WHERE …]`.
fn render_ddl(def: &BtreeDef) -> Option<String> {
    let mut parts = Vec::new();
    for k in &def.keys {
        let mut s = match plain_column(&k.expr) {
            Some(c) => ident(c),
            None => format!("({})", render(&k.expr)?),
        };
        if k.desc {
            s.push_str(" DESC");
        }
        // Defaults follow the engine's ORDER BY rule: NULLs first on ASC.
        if k.nulls_first == k.desc {
            s.push_str(if k.nulls_first {
                " NULLS FIRST"
            } else {
                " NULLS LAST"
            });
        }
        parts.push(s);
    }
    let mut out = format!(
        "CREATE {}INDEX {} ON {} USING btree ({})",
        if def.unique { "UNIQUE " } else { "" },
        ident(&def.name),
        ident(&def.table),
        parts.join(", ")
    );
    if let Some(p) = &def.predicate {
        out.push_str(" WHERE ");
        out.push_str(&render(p)?);
    }
    Some(out)
}

/// Equality key of a tuple of values for hash-probing an equi-join (#134):
/// equal under `Value::sql_eq` ⇒ equal bytes (a superset — callers recheck the
/// join condition). `None` when any value is NULL (`=` can never hold).
pub(crate) fn equality_key<'v>(vals: impl Iterator<Item = &'v Value>) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    for v in vals {
        if v.is_null() {
            return None;
        }
        encode_value(&mut out, v);
    }
    Some(out)
}
