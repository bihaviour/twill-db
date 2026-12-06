//! `twilldb db checksum` (#140) — a deterministic, **type-aware**, transport- and
//! engine-independent fingerprint of a database's data, so a backup job can
//! prove a restore matches its source: the same data yields the same checksum
//! whether it is read embedded from Twill, over pgwire from `engine-server`, or
//! from a **stock PostgreSQL** the dump was restored into.
//!
//! ## Definition (checksum format 1)
//!
//! Per table:
//!
//! 1. Each cell is reduced to a canonical byte string by its column's *kind*
//!    (from the declared type): integers as base-10 `i64`; floats as the
//!    shortest round-trip `f64` text (`NaN` / `Infinity` / `-Infinity` spelled
//!    out); `NUMERIC` as its exact decimal text at its stored scale; text as
//!    its UTF-8 bytes; `bytea` as lowercase hex; `vector(N)` as `[a,b,…]` with
//!    each component the shortest round-trip `f32` (integral components without
//!    a fraction — the pgvector / engine rendering). A wire transport returns
//!    text, which is parsed by kind first, so `1.50` and `1e300` canonicalize
//!    identically from Twill and Postgres.
//! 2. A row's hash is `SHA-256` over its cells, each encoded as `0x00` for NULL
//!    or `0x01 ‖ u64-LE length ‖ bytes`.
//! 3. The table digest is `SHA-256` over the header
//!    `twill-checksum/1\n<table>\n<col>,<col>,…\n` (names lowercased) followed by
//!    the row hashes **sorted** — so row order never matters, duplicates count.
//!
//! The database digest is `SHA-256` over the sorted `<table> <rows> <digest>\n`
//! lines. Date/time values (#137) are compared as their Postgres text form,
//! read with `TimeZone = UTC`, ISO `DateStyle` and `postgres` `IntervalStyle`
//! (set by the checksum read on either engine). Row-level security is bypassed for the read (`SET twill.rls.bypass =
//! on` — Twill's explicit, off-by-default bypass; a Postgres table owner already
//! bypasses RLS).

use super::{CmdError::Runtime, CmdError::Usage, CmdResult, Conn};
use engine::{ColumnType, Value};

/// How a column's cells canonicalize (see the module docs).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Int,
    Real,
    Numeric,
    Text,
    Blob,
    Vector,
}

impl Kind {
    /// The kind of a Twill storage class.
    pub fn of(ty: ColumnType) -> Kind {
        match ty {
            ColumnType::Integer => Kind::Int,
            ColumnType::Real => Kind::Real,
            ColumnType::Numeric(_) => Kind::Numeric,
            ColumnType::Text => Kind::Text,
            ColumnType::Blob => Kind::Blob,
            ColumnType::Vector(_) => Kind::Vector,
            // #137: compared as their Postgres-compatible text (read in UTC).
            ColumnType::Temporal(_) => Kind::Text,
        }
    }

    /// The kind of a Postgres `udt_name` (`information_schema.columns`).
    pub fn of_pg(udt: &str) -> Kind {
        match udt {
            "int2" | "int4" | "int8" | "oid" => Kind::Int,
            "float4" | "float8" => Kind::Real,
            "numeric" => Kind::Numeric,
            "bytea" => Kind::Blob,
            "vector" => Kind::Vector,
            _ => Kind::Text,
        }
    }
}

/// One table's checksum.
#[derive(Clone, Debug, PartialEq)]
pub struct TableSum {
    /// Lowercased table name.
    pub table: String,
    pub rows: u64,
    /// Lowercase hex SHA-256.
    pub digest: String,
}

/// Accumulates one table's row hashes.
pub struct TableHasher {
    table: String,
    columns: Vec<String>,
    kinds: Vec<Kind>,
    rows: Vec<[u8; 32]>,
}

impl TableHasher {
    pub fn new(table: &str, columns: &[(String, Kind)]) -> TableHasher {
        TableHasher {
            table: table.to_ascii_lowercase(),
            columns: columns
                .iter()
                .map(|(n, _)| n.to_ascii_lowercase())
                .collect(),
            kinds: columns.iter().map(|(_, k)| *k).collect(),
            rows: Vec::new(),
        }
    }

    /// Hash one row (cells in column order).
    pub fn add(&mut self, row: &[Value]) {
        let mut h = Sha256::new();
        for (i, v) in row.iter().enumerate() {
            let kind = self.kinds.get(i).copied().unwrap_or(Kind::Text);
            match canon(kind, v) {
                None => h.update(&[0]),
                Some(b) => {
                    h.update(&[1]);
                    h.update(&(b.len() as u64).to_le_bytes());
                    h.update(&b);
                }
            }
        }
        self.rows.push(h.finish());
    }

    pub fn finish(mut self) -> TableSum {
        self.rows.sort_unstable();
        let mut h = Sha256::new();
        h.update(
            format!(
                "twill-checksum/1\n{}\n{}\n",
                self.table,
                self.columns.join(",")
            )
            .as_bytes(),
        );
        for r in &self.rows {
            h.update(r);
        }
        TableSum {
            table: self.table,
            rows: self.rows.len() as u64,
            digest: hex(&h.finish()),
        }
    }
}

/// The whole-database digest over per-table sums.
pub fn database_digest(sums: &[TableSum]) -> String {
    let mut lines: Vec<String> = sums
        .iter()
        .map(|s| format!("{} {} {}\n", s.table, s.rows, s.digest))
        .collect();
    lines.sort();
    let mut h = Sha256::new();
    for l in &lines {
        h.update(l.as_bytes());
    }
    hex(&h.finish())
}

/// Render sums as `<table> <rows> <digest>` lines plus a `total` line.
pub fn render(sums: &[TableSum]) -> String {
    let mut out = String::new();
    for s in sums {
        out.push_str(&format!("{} {} {}\n", s.table, s.rows, s.digest));
    }
    let rows: u64 = sums.iter().map(|s| s.rows).sum();
    out.push_str(&format!("* {} {}", rows, database_digest(sums)));
    out
}

/// Canonical bytes of one cell, or `None` for NULL.
fn canon(kind: Kind, v: &Value) -> Option<Vec<u8>> {
    let s = match (kind, v) {
        (_, Value::Null) => return None,
        (Kind::Int, Value::Text(s)) => match s.trim().parse::<i64>() {
            Ok(i) => i.to_string(),
            Err(_) => s.clone(),
        },
        (Kind::Real, Value::Text(s)) => match s.trim().parse::<f64>() {
            Ok(f) => canon_f64(f),
            Err(_) => s.clone(),
        },
        (Kind::Real, Value::Int(i)) => canon_f64(*i as f64),
        (Kind::Numeric, Value::Text(s)) => s.trim().to_string(),
        (Kind::Blob, Value::Text(s)) => match s.strip_prefix("\\x") {
            Some(h) => h.to_ascii_lowercase(),
            None => s.clone(),
        },
        (Kind::Vector, Value::Text(s)) => {
            parse_vector(s).map_or_else(|| s.clone(), |v| canon_vector(&v))
        }
        (_, Value::Real(f)) => canon_f64(*f),
        (_, Value::Blob(b)) => hex(b),
        (_, Value::Vector(v)) => canon_vector(v),
        (_, other) => other.render().unwrap_or_default(),
    };
    Some(s.into_bytes())
}

fn canon_f64(f: f64) -> String {
    if f.is_nan() {
        "NaN".into()
    } else if f.is_infinite() {
        if f > 0.0 { "Infinity" } else { "-Infinity" }.into()
    } else {
        format!("{f:?}")
    }
}

fn canon_f32(x: f32) -> String {
    if x.fract() == 0.0 && x.is_finite() && x.abs() < 1e15 {
        format!("{x:.0}")
    } else {
        format!("{x}")
    }
}

fn canon_vector(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| canon_f32(*x)).collect();
    format!("[{}]", parts.join(","))
}

fn parse_vector(s: &str) -> Option<Vec<f32>> {
    let inner = s.trim().strip_prefix('[')?.strip_suffix(']')?;
    if inner.trim().is_empty() {
        return Some(Vec::new());
    }
    inner
        .split(',')
        .map(|p| p.trim().parse::<f32>().ok())
        .collect()
}

pub fn hex(b: &[u8]) -> String {
    const D: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        s.push(D[(x >> 4) as usize] as char);
        s.push(D[(x & 15) as usize] as char);
    }
    s
}

// ---- reading a database -------------------------------------------------

/// A table to checksum: its name and its `(column, kind)` list in order.
pub struct TableShape {
    pub name: String,
    pub columns: Vec<(String, Kind)>,
}

/// Quote an identifier for a `SELECT` (always quoted: names come from a catalog,
/// so case is preserved exactly on Postgres and ignored by Twill).
fn q(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The tables of `conn`: from the Twill catalog when the source is Twill
/// (embedded or `engine-server`), else from Postgres' `information_schema`.
fn shapes(conn: &mut Conn) -> Result<Vec<TableShape>, String> {
    if let Ok(cat) = conn.catalog() {
        return Ok(cat
            .into_iter()
            .map(|t| TableShape {
                columns: t
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), Kind::of(c.ty)))
                    .collect(),
                name: t.name,
            })
            .collect());
    }
    let rs = conn.query(
        "SELECT c.table_name, c.column_name, c.udt_name FROM information_schema.columns c \
         JOIN information_schema.tables t ON t.table_schema = c.table_schema \
         AND t.table_name = c.table_name \
         WHERE c.table_schema = current_schema() AND t.table_type = 'BASE TABLE' \
         ORDER BY c.table_name, c.ordinal_position",
    )?;
    let mut out: Vec<TableShape> = Vec::new();
    for row in &rs.rows {
        let cell = |i: usize| row.get(i).and_then(Value::render).unwrap_or_default();
        let (t, c, k) = (cell(0), cell(1), Kind::of_pg(&cell(2)));
        match out.last_mut() {
            Some(s) if s.name == t => s.columns.push((c, k)),
            _ => out.push(TableShape {
                name: t,
                columns: vec![(c, k)],
            }),
        }
    }
    Ok(out)
}

/// Checksum every table of an open connection. The read uses whatever snapshot
/// `conn` has — a read-only embedded open is one fixed snapshot across tables.
pub fn checksum_conn(conn: &mut Conn) -> Result<Vec<TableSum>, String> {
    // RLS must not hide rows from a verification read.
    // Session settings that fix the text form of date/time values (#137), so
    // Twill and Postgres render a `timestamptz` / `interval` identically.
    for set in [
        "SET twill.rls.bypass = on",
        "SET TIME ZONE 'UTC'",
        "SET datestyle = 'ISO, MDY'",
        "SET intervalstyle = 'postgres'",
    ] {
        conn.exec(set)?;
    }
    let mut sums = Vec::new();
    for shape in shapes(conn)? {
        let cols: Vec<String> = shape.columns.iter().map(|(n, _)| q(n)).collect();
        let rs = conn.query(&format!(
            "SELECT {} FROM {}",
            cols.join(", "),
            q(&shape.name)
        ))?;
        let mut h = TableHasher::new(&shape.name, &shape.columns);
        for row in &rs.rows {
            h.add(row);
        }
        sums.push(h.finish());
    }
    sums.sort_by(|a, b| a.table.cmp(&b.table));
    Ok(sums)
}

/// `twilldb db checksum <url>` — print per-table row counts + digests and the
/// database digest. Embedded URLs open a read-only snapshot (no writer lease);
/// `postgres://` reads a running `engine-server` **or a stock PostgreSQL**.
pub fn cmd_checksum(args: &[String]) -> CmdResult {
    let url = super::positional(args, 0, "<url>")?;
    let mut conn = if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        super::open(url)?
    } else if url.contains("://") {
        super::open_read_only(url).map_err(Runtime)?
    } else {
        return Err(Usage(format!("'{url}' is not a connection string")));
    };
    let sums = checksum_conn(&mut conn).map_err(Runtime)?;
    Ok(render(&sums))
}

/// Compare two checksum sets; `Err` lists every difference.
pub fn compare(expected: &[TableSum], actual: &[TableSum]) -> Result<(), String> {
    let mut diffs = Vec::new();
    for e in expected {
        match actual.iter().find(|a| a.table == e.table) {
            None => diffs.push(format!("table {} missing", e.table)),
            Some(a) if a.rows != e.rows => diffs.push(format!(
                "table {}: {} rows, expected {}",
                e.table, a.rows, e.rows
            )),
            Some(a) if a.digest != e.digest => {
                diffs.push(format!("table {}: checksum differs", e.table))
            }
            _ => {}
        }
    }
    for a in actual {
        if !expected.iter().any(|e| e.table == a.table) {
            diffs.push(format!("unexpected table {}", a.table));
        }
    }
    if diffs.is_empty() {
        Ok(())
    } else {
        Err(diffs.join("; "))
    }
}

// ---- SHA-256 (FIPS 180-4), dependency-free like the rest of the workspace ----

struct Sha256 {
    h: [u32; 8],
    buf: Vec<u8>,
    len: u64,
}

const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

impl Sha256 {
    fn new() -> Sha256 {
        Sha256 {
            h: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buf: Vec::with_capacity(64),
            len: 0,
        }
    }

    fn update(&mut self, mut data: &[u8]) {
        self.len += data.len() as u64;
        while !data.is_empty() {
            let take = (64 - self.buf.len()).min(data.len());
            self.buf.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.buf.len() == 64 {
                let block: [u8; 64] = self.buf[..]
                    .try_into()
                    .expect("buffer holds exactly 64 bytes");
                self.compress(&block);
                self.buf.clear();
            }
        }
    }

    fn finish(mut self) -> [u8; 32] {
        let bits = self.len.wrapping_mul(8);
        self.update(&[0x80]);
        while self.buf.len() != 56 {
            self.update(&[0]);
        }
        self.update(&bits.to_be_bytes());
        let mut out = [0u8; 32];
        for (i, w) in self.h.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&w.to_be_bytes());
        }
        out
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for (i, c) in block.chunks(4).enumerate() {
            w[i] = u32::from_be_bytes([c[0], c[1], c[2], c[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let mut s = self.h;
        for (k, wi) in K.iter().zip(w.iter()) {
            let s1 = s[4].rotate_right(6) ^ s[4].rotate_right(11) ^ s[4].rotate_right(25);
            let ch = (s[4] & s[5]) ^ (!s[4] & s[6]);
            let t1 = s[7]
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(*k)
                .wrapping_add(*wi);
            let s0 = s[0].rotate_right(2) ^ s[0].rotate_right(13) ^ s[0].rotate_right(22);
            let maj = (s[0] & s[1]) ^ (s[0] & s[2]) ^ (s[1] & s[2]);
            let t2 = s0.wrapping_add(maj);
            s = [
                t1.wrapping_add(t2),
                s[0],
                s[1],
                s[2],
                s[3].wrapping_add(t1),
                s[4],
                s[5],
                s[6],
            ];
        }
        for (h, x) in self.h.iter_mut().zip(s.iter()) {
            *h = h.wrapping_add(*x);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sha(b: &[u8]) -> String {
        let mut h = Sha256::new();
        h.update(b);
        hex(&h.finish())
    }

    #[test]
    fn sha256_known_vectors() {
        assert_eq!(
            sha(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let long = vec![b'a'; 1000];
        assert_eq!(
            sha(&long),
            "41edece42d63e8d9bf515a9ba6932e1c20cbc9f5a5d134645adb5db1b9737ea3"
        );
    }

    #[test]
    fn canonical_form_is_transport_independent() {
        let cases: Vec<(Kind, Value, Value)> = vec![
            (Kind::Real, Value::Real(1e300), Value::Text("1e+300".into())),
            (Kind::Real, Value::Real(0.1), Value::Text("0.1".into())),
            (Kind::Real, Value::Real(f64::NAN), Value::Text("NaN".into())),
            (
                Kind::Real,
                Value::Real(f64::NEG_INFINITY),
                Value::Text("-Infinity".into()),
            ),
            (Kind::Int, Value::Int(-7), Value::Text("-7".into())),
            (
                Kind::Blob,
                Value::Blob(vec![0x0a, 0xff]),
                Value::Text("\\x0AFF".into()),
            ),
            (
                Kind::Vector,
                Value::Vector(vec![1.0, 0.5]),
                Value::Text("[1,0.5]".into()),
            ),
        ];
        for (k, native, wire) in cases {
            assert_eq!(canon(k, &native), canon(k, &wire), "{k:?} {native:?}");
        }
    }

    #[test]
    fn row_order_does_not_matter_but_content_does() {
        let cols = vec![("id".to_string(), Kind::Int)];
        let sum = |rows: &[i64]| {
            let mut h = TableHasher::new("t", &cols);
            for r in rows {
                h.add(&[Value::Int(*r)]);
            }
            h.finish()
        };
        assert_eq!(sum(&[1, 2, 3]), sum(&[3, 1, 2]));
        assert_ne!(sum(&[1, 2, 3]), sum(&[1, 2, 4]));
        assert_ne!(sum(&[1, 1]), sum(&[1]));
    }
}
