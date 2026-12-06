//! Undeclared (OID 0) Bind parameters typed from their statement context
//! (#132), over the wire.
//!
//! Bun.sql sends JS strings, and node-postgres every value, with no declared
//! type. The server used to guess from the bytes, so `"007"` bound to a TEXT
//! column was stored as the integer 7. Postgres resolves such an `unknown`
//! parameter from the statement (target column, comparison operand, cast,
//! LIMIT); the engine now infers the same and the server decodes by it.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

fn unique_db() -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-untyped-wire-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&p);
    format!("file://{}", p.display())
}

fn start_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let db = unique_db();
    thread::spawn(move || {
        let _ = twill_server::serve_listener(listener, &db);
    });
    addr
}

// ---- a tiny pg client ------------------------------------------------------

type Msgs = Vec<(u8, Vec<u8>)>;

struct Client {
    stream: TcpStream,
}

impl Client {
    fn connect(addr: &str) -> Client {
        let stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut c = Client { stream };
        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        for (k, v) in [("user", "authenticator"), ("database", "app")] {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut msg = ((body.len() + 4) as i32).to_be_bytes().to_vec();
        msg.extend_from_slice(&body);
        c.stream.write_all(&msg).unwrap();
        c.read_until_ready();
        c
    }

    fn send(&mut self, tag: u8, payload: &[u8]) {
        let mut msg = vec![tag];
        msg.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        msg.extend_from_slice(payload);
        self.stream.write_all(&msg).unwrap();
    }

    fn read_until_ready(&mut self) -> Msgs {
        let mut msgs = Vec::new();
        loop {
            let mut tag = [0u8; 1];
            self.stream.read_exact(&mut tag).unwrap();
            let mut len = [0u8; 4];
            self.stream.read_exact(&mut len).unwrap();
            let mut body = vec![0u8; i32::from_be_bytes(len) as usize - 4];
            self.stream.read_exact(&mut body).unwrap();
            msgs.push((tag[0], body));
            if tag[0] == b'Z' {
                return msgs;
            }
        }
    }

    fn simple(&mut self, sql: &str) -> Msgs {
        let mut p = sql.as_bytes().to_vec();
        p.push(0);
        self.send(b'Q', &p);
        self.read_until_ready()
    }

    /// Parse (with declared OIDs) / Bind (per-parameter formats) / Execute /
    /// Sync on the unnamed statement, text results.
    fn typed(&mut self, sql: &str, oids: &[i32], params: &[Param]) -> Msgs {
        let mut p = vec![0];
        p.extend_from_slice(sql.as_bytes());
        p.push(0);
        p.extend_from_slice(&(oids.len() as i16).to_be_bytes());
        for o in oids {
            p.extend_from_slice(&o.to_be_bytes());
        }
        self.send(b'P', &p);

        let mut b = vec![0, 0];
        b.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for (fmt, _) in params {
            b.extend_from_slice(&fmt.to_be_bytes());
        }
        b.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for (_, v) in params {
            match v {
                Some(v) => {
                    b.extend_from_slice(&(v.len() as i32).to_be_bytes());
                    b.extend_from_slice(v);
                }
                None => b.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        b.extend_from_slice(&0i16.to_be_bytes()); // text results
        self.send(b'B', &b);
        let mut e = vec![0];
        e.extend_from_slice(&0i32.to_be_bytes());
        self.send(b'E', &e);
        self.send(b'S', &[]);
        self.read_until_ready()
    }
}

fn data_rows(msgs: &Msgs) -> Vec<Vec<Option<String>>> {
    let mut out = Vec::new();
    for (tag, body) in msgs {
        if *tag != b'D' {
            continue;
        }
        let ncols = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
        let mut pos = 2;
        let mut row = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if len < 0 {
                row.push(None);
            } else {
                let s = String::from_utf8_lossy(&body[pos..pos + len as usize]).into_owned();
                pos += len as usize;
                row.push(Some(s));
            }
        }
        out.push(row);
    }
    out
}

/// The SQLSTATE (field 'C') of every ErrorResponse in the stream.
fn error_codes(msgs: &Msgs) -> Vec<String> {
    let mut out = Vec::new();
    for (tag, body) in msgs {
        if *tag != b'E' {
            continue;
        }
        let mut pos = 0;
        while pos < body.len() && body[pos] != 0 {
            let field = body[pos];
            pos += 1;
            let start = pos;
            while pos < body.len() && body[pos] != 0 {
                pos += 1;
            }
            if field == b'C' {
                out.push(String::from_utf8_lossy(&body[start..pos]).into_owned());
            }
            pos += 1;
        }
    }
    out
}

fn ok(msgs: &Msgs) {
    assert!(error_codes(msgs).is_empty(), "unexpected error: {msgs:?}");
}

impl Client {
    /// Parse with every parameter undeclared (OID 0, what node-postgres and
    /// Bun.sql-for-strings send), all-text Bind, Execute, Sync.
    fn untyped(&mut self, sql: &str, params: &[&str]) -> Msgs {
        let oids = vec![0; params.len()];
        let ps: Vec<(i16, Option<Vec<u8>>)> = params
            .iter()
            .map(|s| (0, Some(s.as_bytes().to_vec())))
            .collect();
        self.typed(sql, &oids, &ps)
    }

    /// Parse with the given OIDs, then Describe the statement: the OIDs in the
    /// ParameterDescription ('t').
    fn describe_params(&mut self, sql: &str, oids: &[i32]) -> Vec<i32> {
        let mut p = vec![0];
        p.extend_from_slice(sql.as_bytes());
        p.push(0);
        p.extend_from_slice(&(oids.len() as i16).to_be_bytes());
        for o in oids {
            p.extend_from_slice(&o.to_be_bytes());
        }
        self.send(b'P', &p);
        self.send(b'D', b"S\0");
        self.send(b'S', &[]);
        let msgs = self.read_until_ready();
        ok(&msgs);
        let (_, body) = msgs
            .iter()
            .find(|(t, _)| *t == b't')
            .expect("ParameterDescription");
        let n = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
        (0..n)
            .map(|i| i32::from_be_bytes(body[2 + 4 * i..6 + 4 * i].try_into().unwrap()))
            .collect()
    }
}

fn one(msgs: &Msgs) -> Vec<Option<String>> {
    ok(msgs);
    let rows = data_rows(msgs);
    assert_eq!(rows.len(), 1, "{msgs:?}");
    rows.into_iter().next().unwrap()
}

/// A Bind parameter: its format code (0 text, 1 binary) and its bytes (None = NULL).
type Param = (i16, Option<Vec<u8>>);

const INT4: i32 = 23;
const INT8: i32 = 20;
const TEXT: i32 = 25;
const FLOAT8: i32 = 701;
const NUMERIC: i32 = 1700;

#[test]
fn untyped_text_into_text_column_keeps_leading_zeros() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE k (id INTEGER PRIMARY KEY, s TEXT)"));
    // The bug: "007" arrived as the integer 7 and read back "7".
    ok(&c.untyped("INSERT INTO k VALUES ($1, $2)", &["1", "007"]));
    ok(&c.untyped("INSERT INTO k (s, id) VALUES ($1, $2)", &["0123", "2"]));
    ok(&c.untyped("UPDATE k SET s = $1 WHERE id = $2", &["00042", "2"]));
    let rows = data_rows(&c.simple("SELECT id, s, typeof(s) FROM k ORDER BY id"));
    assert_eq!(
        rows,
        vec![
            vec![Some("1".into()), Some("007".into()), Some("text".into())],
            vec![Some("2".into()), Some("00042".into()), Some("text".into())],
        ]
    );
    // A text comparison against the TEXT column matches the exact string.
    assert_eq!(
        one(&c.untyped("SELECT id FROM k WHERE s = $1", &["007"])),
        vec![Some("1".into())]
    );
}

#[test]
fn untyped_numeric_stays_exact() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE m (id INTEGER PRIMARY KEY, amt NUMERIC(10,2))"));
    ok(&c.untyped("INSERT INTO m VALUES ($1, $2)", &["1", "12.50"]));
    ok(&c.untyped("INSERT INTO m VALUES ($1, $2)", &["2", "0.10"]));
    assert_eq!(
        one(&c.simple("SELECT amt FROM m WHERE id = 1")),
        vec![Some("12.50".into())]
    );
    assert_eq!(
        one(&c.simple("SELECT sum(amt) FROM m")),
        vec![Some("12.60".into())]
    );
}

#[test]
fn untyped_where_on_integer_column_still_matches() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)"));
    ok(&c.simple("INSERT INTO t VALUES (7, 'seven'), (8, 'eight'), (9, 'nine')"));
    assert_eq!(
        one(&c.untyped("SELECT name FROM t WHERE id = $1", &["7"])),
        vec![Some("seven".into())]
    );
    let rows = data_rows(&c.untyped(
        "SELECT name FROM t WHERE id IN ($1, $2) ORDER BY id LIMIT $3",
        &["8", "9", "1"],
    ));
    assert_eq!(rows, vec![vec![Some("eight".into())]]);
    assert_eq!(
        one(&c.untyped(
            "SELECT count(*) FROM t WHERE id BETWEEN $1 AND $2",
            &["7", "8"]
        )),
        vec![Some("2".into())]
    );
}

#[test]
fn bad_value_for_inferred_integer_is_22p02() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)"));
    let msgs = c.untyped("INSERT INTO t VALUES ($1, $2)", &["abc", "x"]);
    assert_eq!(error_codes(&msgs), vec!["22P02".to_string()], "{msgs:?}");
    let msgs = c.untyped("SELECT name FROM t WHERE id = $1", &["1.5"]);
    assert_eq!(error_codes(&msgs), vec!["22P02".to_string()], "{msgs:?}");
    let rows = data_rows(&c.simple("SELECT count(*) FROM t"));
    assert_eq!(rows, vec![vec![Some("0".into())]]);
}

#[test]
fn parameter_description_reports_inferred_oids() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple(
        "CREATE TABLE k (id INTEGER PRIMARY KEY, s TEXT, amt NUMERIC(10,2), r REAL, b BYTEA)",
    ));
    assert_eq!(
        c.describe_params(
            "INSERT INTO k VALUES ($1, $2, $3, $4, $5)",
            &[0, 0, 0, 0, 0]
        ),
        vec![INT8, TEXT, NUMERIC, FLOAT8, 17]
    );
    // A declared OID always wins over the inferred one.
    assert_eq!(
        c.describe_params("SELECT s FROM k WHERE id = $1 AND s = $2", &[INT4, 0]),
        vec![INT4, TEXT]
    );
    // Out-of-order and repeated `$n` map back to the right slot.
    assert_eq!(
        c.describe_params(
            "SELECT s FROM k WHERE s = $2 OR id = $1 OR id = $2",
            &[0, 0]
        ),
        vec![INT8, TEXT]
    );
    // Nothing in the statement types `$1`: the client's OID 0 stays.
    assert_eq!(c.describe_params("SELECT $1", &[0]), vec![0]);
}

#[test]
fn declared_oids_still_win_at_bind() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE k (id INTEGER PRIMARY KEY, s TEXT)"));
    // Bun.sql declares int4 for a JS number; binary int4 into the INTEGER id.
    ok(&c.typed(
        "INSERT INTO k VALUES ($1, $2)",
        &[INT4, 0],
        &[
            (1, Some(5i32.to_be_bytes().to_vec())),
            (0, Some(b"05".to_vec())),
        ],
    ));
    assert_eq!(
        one(&c.simple("SELECT id, s FROM k")),
        vec![Some("5".into()), Some("05".into())]
    );
}

#[test]
fn untyped_params_resolve_to_temporal_columns_and_casts() {
    // #161 x #137: a date/time column or cast types an OID-0 parameter as its
    // temporal OID, and the value decodes through the temporal path.
    const DATE: i32 = 1082;
    const TIMESTAMPTZ: i32 = 1184;
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE ev (id INTEGER PRIMARY KEY, at TIMESTAMP WITH TIME ZONE, d DATE)"));
    assert_eq!(
        c.describe_params("INSERT INTO ev VALUES ($1, $2, $3)", &[0, 0, 0]),
        vec![INT8, TIMESTAMPTZ, DATE]
    );
    assert_eq!(
        c.describe_params("SELECT $1::date, $2::bytea", &[0, 0]),
        vec![DATE, 17]
    );
    ok(&c.untyped(
        "INSERT INTO ev VALUES ($1, $2, $3)",
        &["1", "2021-07-04 12:30:45+00", "2021-07-04"],
    ));
    let r = c.simple("SELECT d FROM ev WHERE id = 1");
    assert_eq!(one(&r), vec![Some("2021-07-04".into())]);
    // A malformed date for an inferred date column is rejected, not stored.
    let r = c.untyped(
        "INSERT INTO ev (id, d) VALUES ($1, $2)",
        &["2", "not-a-date"],
    );
    assert!(!error_codes(&r).is_empty(), "{r:?}");
}
