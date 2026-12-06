//! Bind parameters decoded by their declared type (#157), over the wire.
//!
//! Before #157 a binary parameter was decoded by its byte length alone. Bun.sql
//! declares `float8`/`bool`/`int4` for JS numbers and booleans and sends some in
//! binary, so `1.5` was stored as the int8 bit pattern `4609434218613702700` and
//! `true` as the text "\u{1}". These tests send exactly those Parse/Bind shapes.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

fn unique_db() -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-params-wire-{}-{n}.db", std::process::id()));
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

/// The column count announced by the first RowDescription ('T').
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

const BOOL: i32 = 16;
const INT4: i32 = 23;
const TEXT: i32 = 25;
const FLOAT8: i32 = 701;
const NUMERIC: i32 = 1700;

/// A Bind parameter: its format code (0 text, 1 binary) and its bytes (None = NULL).
type Param = (i16, Option<Vec<u8>>);

fn bin(b: &[u8]) -> Param {
    (1, Some(b.to_vec()))
}

fn txt(s: &str) -> Param {
    (0, Some(s.as_bytes().to_vec()))
}

#[test]
fn declared_binary_and_text_params_keep_their_type() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple(
        "CREATE TABLE k (id INTEGER PRIMARY KEY, s TEXT, r REAL, b INTEGER, n NUMERIC(24,2))",
    ));
    // Bun.sql's shape: int4 + (undeclared text) + float8 + bool, binary scalars.
    // numeric_send of 12345678901234567890.125: ndigits 6, weight 4, sign +,
    // dscale 3, base-10000 groups 1234|5678|9012|3456|7890 . 1250.
    let mut fixed = Vec::new();
    for w in [6u16, 4, 0, 3, 1234, 5678, 9012, 3456, 7890, 1250] {
        fixed.extend_from_slice(&w.to_be_bytes());
    }
    ok(&c.typed(
        "INSERT INTO k VALUES ($1, $2, $3, $4, $5)",
        &[INT4, TEXT, FLOAT8, BOOL, NUMERIC],
        &[
            bin(&1i32.to_be_bytes()),
            txt("007"),
            bin(&1.5f64.to_be_bytes()),
            bin(&[1]),
            bin(&fixed),
        ],
    ));
    // Text-format params with declared types: float8 "2" is REAL, numeric exact.
    ok(&c.typed(
        "INSERT INTO k VALUES ($1, $2, $3, $4, $5)",
        &[INT4, TEXT, FLOAT8, BOOL, NUMERIC],
        &[
            txt("2"),
            txt("0042"),
            txt("2"),
            txt("false"),
            txt("98765432109876543.215"),
        ],
    ));
    let r = c.simple("SELECT id, s, r, b, n, typeof(r) FROM k ORDER BY id");
    ok(&r);
    let row = |v: [&str; 6]| v.iter().map(|s| Some(s.to_string())).collect::<Vec<_>>();
    assert_eq!(
        data_rows(&r),
        vec![
            row(["1", "007", "1.5", "1", "12345678901234567890.13", "real"]),
            row(["2", "0042", "2.0", "0", "98765432109876543.22", "real"]),
        ]
    );

    // A declared int4 parameter filters an integer column, in binary and text.
    let r = c.typed(
        "SELECT s FROM k WHERE id = $1",
        &[INT4],
        &[bin(&2i32.to_be_bytes())],
    );
    assert_eq!(data_rows(&r), vec![vec![Some("0042".into())]]);
    let r = c.typed("SELECT s FROM k WHERE id = $1", &[INT4], &[txt("1")]);
    assert_eq!(data_rows(&r), vec![vec![Some("007".into())]]);
    // SQL NULL is NULL whatever the declared type.
    ok(&c.typed(
        "INSERT INTO k (id, r) VALUES ($1, $2)",
        &[INT4, FLOAT8],
        &[txt("3"), (1, None)],
    ));
    let r = c.simple("SELECT r FROM k WHERE id = 3");
    assert_eq!(data_rows(&r), vec![vec![None]]);
}

#[test]
fn params_that_do_not_fit_their_type_are_rejected() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE t (id INTEGER, r REAL)"));
    let cases: [(&[i32], Param, &str); 5] = [
        // 8 bytes declared int4: the old code accepted any 8 bytes as int8.
        (&[INT4], bin(&1i64.to_be_bytes()), "22P03"),
        (&[FLOAT8], bin(&[0, 0, 0, 1]), "22P03"),
        (&[INT4], txt("1.5"), "22P02"),
        (&[INT4], txt("99999999999"), "22003"),
        (&[BOOL], txt("maybe"), "22P02"),
    ];
    for (oids, param, want) in cases {
        let r = c.typed("INSERT INTO t (id) VALUES ($1)", oids, &[param]);
        assert_eq!(error_codes(&r), vec![want.to_string()], "{oids:?}: {r:?}");
    }
    // Nothing was inserted, and the session still works after the errors.
    let r = c.simple("SELECT count(*) FROM t");
    assert_eq!(data_rows(&r), vec![vec![Some("0".into())]]);
}

#[test]
fn undeclared_params_keep_the_inference() {
    // node-postgres declares nothing (OID 0): behaviour is unchanged.
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE u (id INTEGER, v REAL)"));
    ok(&c.typed(
        "INSERT INTO u VALUES ($1, $2)",
        &[0, 0],
        &[txt("5"), txt("2.5")],
    ));
    let r = c.simple("SELECT id, v FROM u");
    assert_eq!(
        data_rows(&r),
        vec![vec![Some("5".into()), Some("2.5".into())]]
    );
}
