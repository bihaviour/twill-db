//! Exact NUMERIC over the wire (#135): the column is advertised as `numeric`
//! (OID 1700) — in RowDescription for both the simple and extended protocols —
//! and sent as its exact text, so Bun.sql / node-postgres hand back strings, not
//! lossy floats; the binary format is Postgres' `numeric_send` layout; and the
//! value errors carry their class-22 SQLSTATEs.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

fn unique_db() -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-numeric-wire-{}-{n}.db", std::process::id()));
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

    /// Parse/Bind/Describe/Execute/Sync an unnamed statement with text params —
    /// the shape PostgREST (hasql) sends every per-request statement in.
    fn extended(&mut self, sql: &str, params: &[&str], result_format: i16) -> Msgs {
        let mut p = vec![0]; // unnamed statement
        p.extend_from_slice(sql.as_bytes());
        p.push(0);
        p.extend_from_slice(&0i16.to_be_bytes()); // no declared param types
        self.send(b'P', &p);

        let mut b = vec![0, 0]; // unnamed portal, unnamed statement
        b.extend_from_slice(&0i16.to_be_bytes()); // all params text
        b.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for v in params {
            b.extend_from_slice(&(v.len() as i32).to_be_bytes());
            b.extend_from_slice(v.as_bytes());
        }
        b.extend_from_slice(&1i16.to_be_bytes()); // one result format code …
        b.extend_from_slice(&result_format.to_be_bytes()); // … for all columns
        self.send(b'B', &b);

        self.send(b'D', &[b'P', 0]);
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
/// The type OID of every field in the first RowDescription ('T').
fn row_oids(msgs: &Msgs) -> Vec<i32> {
    let Some((_, b)) = msgs.iter().find(|(t, _)| *t == b'T') else {
        return Vec::new();
    };
    let n = i16::from_be_bytes(b[0..2].try_into().unwrap()) as usize;
    let mut pos = 2;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        while b[pos] != 0 {
            pos += 1;
        }
        pos += 1; // name NUL
        pos += 4 + 2; // table oid, attnum
        out.push(i32::from_be_bytes(b[pos..pos + 4].try_into().unwrap()));
        pos += 4 + 2 + 4 + 2; // type oid, typlen, typmod, format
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

const NUMERIC: i32 = 1700;

#[test]
fn numeric_columns_report_oid_1700_and_exact_text() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c
        .simple("CREATE TABLE orders (id INTEGER PRIMARY KEY, total NUMERIC(12,2), rate NUMERIC)"));
    ok(&c.simple("INSERT INTO orders VALUES (1, 19.99, 0.0825), (2, 0.10, 0.1)"));
    // A driver binds the value as text: every digit survives, then the typmod
    // rounds half away from zero.
    ok(&c.extended(
        "INSERT INTO orders VALUES ($1, $2, $3)",
        &["3", "1234567890.125", "0.30000000000000000001"],
        0,
    ));

    let r = c.simple("SELECT total, rate FROM orders ORDER BY id");
    ok(&r);
    assert_eq!(row_oids(&r), vec![NUMERIC, NUMERIC]);
    assert_eq!(
        data_rows(&r),
        vec![
            vec![Some("19.99".into()), Some("0.0825".into())],
            vec![Some("0.10".into()), Some("0.1".into())],
            vec![
                Some("1234567890.13".into()),
                Some("0.30000000000000000001".into())
            ],
        ]
    );

    // Expressions, aggregates and literals are numeric too.
    let r =
        c.simple("SELECT sum(total), avg(total), total * 3, 0.1 + 0.2 FROM orders WHERE id = 2");
    ok(&r);
    assert_eq!(row_oids(&r), vec![NUMERIC, NUMERIC, NUMERIC, NUMERIC]);
    assert_eq!(
        data_rows(&r),
        vec![vec![
            Some("0.10".into()),
            Some("0.10000000000000000000".into()),
            Some("0.30".into()),
            Some("0.3".into())
        ]]
    );

    // The extended protocol (Describe → RowDescription) advertises it as well.
    let r = c.extended("SELECT total FROM orders WHERE id = $1", &["1"], 0);
    ok(&r);
    assert_eq!(row_oids(&r), vec![NUMERIC]);
    assert_eq!(data_rows(&r), vec![vec![Some("19.99".into())]]);
}

#[test]
fn numeric_binary_result_format() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE m (x NUMERIC(10,4))"));
    ok(&c.simple("INSERT INTO m VALUES (-1234.5678)"));
    let r = c.extended("SELECT x FROM m", &[], 1);
    ok(&r);
    let (_, body) = r.iter().find(|(t, _)| *t == b'D').expect("a DataRow");
    let len = i32::from_be_bytes(body[2..6].try_into().unwrap()) as usize;
    let v = &body[6..6 + len];
    let h = |i: usize| i16::from_be_bytes([v[i], v[i + 1]]);
    // ndigits 2, weight 0, sign negative (0x4000), dscale 4, digits 1234 5678.
    assert_eq!(
        (h(0), h(2), h(4) as u16, h(6), h(8), h(10)),
        (2, 0, 0x4000, 4, 1234, 5678)
    );
}

#[test]
fn numeric_value_errors_carry_class_22_sqlstates() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE p (amt NUMERIC(5,2))"));
    for (sql, want) in [
        ("INSERT INTO p VALUES (999.995)", "22003"),
        ("SELECT 123.4::numeric(3,1)", "22003"),
        ("SELECT 1.5 / 0", "22012"),
        ("INSERT INTO p VALUES ('twelve')", "22P02"),
    ] {
        let r = c.simple(sql);
        assert_eq!(error_codes(&r), vec![want.to_string()], "{sql}: {r:?}");
    }
    // Overflow over the extended protocol, as an ORM would hit it.
    let r = c.extended("INSERT INTO p VALUES ($1)", &["100000"], 0);
    assert_eq!(error_codes(&r), vec!["22003".to_string()], "{r:?}");
}

/// Every DataRow cell as raw bytes (`None` = NULL).
fn raw_rows(msgs: &Msgs) -> Vec<Vec<Option<Vec<u8>>>> {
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
                row.push(Some(body[pos..pos + len as usize].to_vec()));
                pos += len as usize;
            }
        }
        out.push(row);
    }
    out
}

/// Decode a binary cell *by the advertised OID* the way a binary-mode driver
/// does, to the number it denotes (text-like OIDs parse their UTF-8). A cell
/// whose bytes do not fit the OID panics.
fn decode_by_oid(oid: i32, b: &[u8]) -> f64 {
    match oid {
        20 => i64::from_be_bytes(b.try_into().expect("int8 is 8 bytes")) as f64,
        23 => i32::from_be_bytes(b.try_into().expect("int4 is 4 bytes")) as f64,
        701 => f64::from_bits(u64::from_be_bytes(b.try_into().expect("float8 is 8 bytes"))),
        NUMERIC => {
            let h = |i: usize| u16::from_be_bytes([b[i], b[i + 1]]);
            let (n, weight, sign) = (h(0) as usize, h(2) as i16 as i32, h(4));
            assert_eq!(b.len(), 8 + 2 * n, "numeric_send length");
            match sign {
                0xC000 => return f64::NAN,
                0xD000 => return f64::INFINITY,
                0xF000 => return f64::NEG_INFINITY,
                0x0000 | 0x4000 => {}
                other => panic!("bad numeric sign word {other:#x}"),
            }
            let mag: f64 = (0..n)
                .map(|k| h(8 + 2 * k) as f64 * 10000f64.powi(weight - k as i32))
                .sum();
            if sign == 0x4000 {
                -mag
            } else {
                mag
            }
        }
        _ => std::str::from_utf8(b)
            .expect("text-like OID carries UTF-8")
            .parse()
            .unwrap_or_else(|_| panic!("not a number under oid {oid}: {b:?}")),
    }
}

fn same(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a == b || (a - b).abs() <= 1e-9 * a.abs().max(1.0)
}

/// #158: binary results are encoded by the RowDescription OID, so a driver that
/// decodes by that OID reads exactly the value the text format shows — for an
/// integer in a REAL column, numeric expressions, a mixed CASE, aggregates
/// (incl. #156's NUMERIC sum/avg) and #155's special values.
#[test]
fn binary_results_match_the_advertised_oid() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE f (id INTEGER PRIMARY KEY, x REAL, n NUMERIC(8,2))"));
    ok(&c.simple("INSERT INTO f VALUES (1, 2, 1.25), (2, 0.5, 3), (3, NULL, NULL)"));
    for sql in [
        "SELECT x FROM f ORDER BY id",
        "SELECT x::numeric * 2, n * 2, n + x FROM f ORDER BY id",
        "SELECT CASE WHEN id = 1 THEN 1 ELSE 2.5 END FROM f ORDER BY id",
        "SELECT CASE WHEN id = 1 THEN x ELSE id END FROM f ORDER BY id",
        "SELECT sum(x), avg(x), sum(id), avg(id), count(*), sum(n), max(x) FROM f",
        "SELECT sum(coalesce(x, 0)), sum(CASE WHEN id > 1 THEN x END) FROM f",
        "SELECT id, sum(id) OVER (ORDER BY id), avg(n) OVER () FROM f ORDER BY id",
        "SELECT 'NaN'::numeric, '-inf'::numeric, 'Infinity'::numeric * 2, 'inf'::real",
    ] {
        let text = c.extended(sql, &[], 0);
        ok(&text);
        let bin = c.extended(sql, &[], 1);
        ok(&bin);
        let oids = row_oids(&bin);
        assert_eq!(oids, row_oids(&text), "{sql}: OIDs differ by format");
        let (t_rows, b_rows) = (data_rows(&text), raw_rows(&bin));
        assert_eq!(t_rows.len(), b_rows.len(), "{sql}");
        for (tr, br) in t_rows.iter().zip(&b_rows) {
            for (col, (t, b)) in tr.iter().zip(br).enumerate() {
                match (t, b) {
                    (None, None) => {}
                    (Some(t), Some(b)) => {
                        let want: f64 = t.parse().unwrap_or_else(|_| panic!("{sql}: {t}"));
                        let got = decode_by_oid(oids[col], b);
                        assert!(
                            same(want, got),
                            "{sql} col {col} (oid {}): text {t} but binary decodes to {got}",
                            oids[col]
                        );
                    }
                    _ => panic!("{sql} col {col}: NULL in one format only"),
                }
            }
        }
    }
    // #156 over the wire: integer sum/avg are advertised `numeric`.
    let r = c.extended("SELECT sum(id), avg(id) FROM f", &[], 0);
    assert_eq!(row_oids(&r), vec![NUMERIC, NUMERIC]);
    assert_eq!(
        data_rows(&r),
        vec![vec![Some("6".into()), Some("2.0000000000000000".into())]]
    );
    // The simple protocol advertises the same OIDs as the extended one.
    let r = c.simple("SELECT sum(id), avg(x), count(*) FROM f");
    assert_eq!(row_oids(&r), vec![NUMERIC, 701, 20]);
    // A special value travels as its text form in text format.
    let r = c.simple("SELECT 'nan'::numeric, '-inf'::numeric");
    assert_eq!(
        data_rows(&r),
        vec![vec![Some("NaN".into()), Some("-Infinity".into())]]
    );
}

/// #158: a value the advertised binary type cannot carry is a clean error,
/// never bytes that disagree with the RowDescription. Text format still works.
#[test]
fn unconvertible_binary_result_is_an_error_not_corrupt_bytes() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE z (i INTEGER)"));
    ok(&c.simple("INSERT INTO z VALUES (1), (2.5)"));
    // SQLite-style affinity keeps 2.5 as a REAL inside the INTEGER column.
    let text = c.extended("SELECT i FROM z ORDER BY i", &[], 0);
    ok(&text);
    assert_eq!(row_oids(&text), vec![20]);
    assert_eq!(
        data_rows(&text),
        vec![vec![Some("1".into())], vec![Some("2.5".into())]]
    );
    // Binary int8 cannot carry 2.5: datatype_mismatch, and no DataRow at all.
    let bin = c.extended("SELECT i FROM z ORDER BY i", &[], 1);
    assert_eq!(error_codes(&bin), vec!["42804".to_string()]);
    assert!(raw_rows(&bin).is_empty(), "no partial result");
    // The session recovers at Sync; an integral REAL converts exactly.
    let bin = c.extended("SELECT i FROM z WHERE i < 2", &[], 1);
    ok(&bin);
    assert_eq!(
        raw_rows(&bin),
        vec![vec![Some(1i64.to_be_bytes().to_vec())]]
    );
}
