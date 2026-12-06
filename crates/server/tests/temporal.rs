//! Native date/time over the wire (#137): columns and computed expressions are
//! advertised with the Postgres OIDs (date 1082, time 1083, timestamp 1114,
//! timestamptz 1184, interval 1186) so Bun.sql / node-postgres return `Date`
//! objects; values go out in Postgres text form (rendered in the session
//! `TimeZone`, which `SET TIME ZONE` sets in the engine) or the binary
//! `*_send` layouts; typed params decode by their declared OID; and value
//! errors carry their class-22 SQLSTATEs.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

fn unique_db() -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-temporal-wire-{}-{n}.db", std::process::id()));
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

/// Parse with declared param OIDs, then Bind with per-param formats — the
/// shape a driver uses when it sends a typed (possibly binary) date/time.
fn extended_typed(
    c: &mut Client,
    sql: &str,
    params: &[(i32, i16, Vec<u8>)],
    result_format: i16,
) -> Msgs {
    let mut p = vec![0];
    p.extend_from_slice(sql.as_bytes());
    p.push(0);
    p.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for (oid, _, _) in params {
        p.extend_from_slice(&oid.to_be_bytes());
    }
    c.send(b'P', &p);
    let mut b = vec![0, 0];
    b.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for (_, fmt, _) in params {
        b.extend_from_slice(&fmt.to_be_bytes());
    }
    b.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for (_, _, v) in params {
        b.extend_from_slice(&(v.len() as i32).to_be_bytes());
        b.extend_from_slice(v);
    }
    b.extend_from_slice(&1i16.to_be_bytes());
    b.extend_from_slice(&result_format.to_be_bytes());
    c.send(b'B', &b);
    c.send(b'D', &[b'P', 0]);
    let mut e = vec![0];
    e.extend_from_slice(&0i32.to_be_bytes());
    c.send(b'E', &e);
    c.send(b'S', &[]);
    c.read_until_ready()
}

/// The raw bytes of every cell in the first DataRow.
fn first_row_bytes(msgs: &Msgs) -> Vec<Vec<u8>> {
    let (_, body) = msgs.iter().find(|(t, _)| *t == b'D').expect("a DataRow");
    let n = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2;
    let mut out = Vec::new();
    for _ in 0..n {
        let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        out.push(body[pos..pos + len].to_vec());
        pos += len;
    }
    out
}

/// The `TimeZone` ParameterStatus announced at startup.
fn s(v: &str) -> Option<String> {
    Some(v.to_string())
}

const DATE: i32 = 1082;
const TIME: i32 = 1083;
const TIMESTAMP: i32 = 1114;
const TIMESTAMPTZ: i32 = 1184;
const INTERVAL: i32 = 1186;

#[test]
fn temporal_columns_report_postgres_oids_and_text() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple(
        "CREATE TABLE ev (id INTEGER PRIMARY KEY, day DATE, at TIMESTAMPTZ, \
         local_at TIMESTAMP, dur INTERVAL, t TIME)",
    ));
    ok(&c.simple(
        "INSERT INTO ev VALUES (1, '2024-01-31', '2024-01-31 10:00:00+07', \
         '2024-01-31 10:00', '1 mon 2 days 03:04:05', '08:30')",
    ));
    let r = c.simple("SELECT day, at, local_at, dur, t FROM ev");
    ok(&r);
    assert_eq!(
        row_oids(&r),
        vec![DATE, TIMESTAMPTZ, TIMESTAMP, INTERVAL, TIME]
    );
    assert_eq!(
        data_rows(&r),
        vec![vec![
            s("2024-01-31"),
            s("2024-01-31 03:00:00+00"),
            s("2024-01-31 10:00:00"),
            s("1 mon 2 days 03:04:05"),
            s("08:30:00"),
        ]]
    );
    // Computed expressions advertise their temporal type too.
    let r = c.simple(
        "SELECT day + INTERVAL '1 month', at - INTERVAL '6 hours', now(), current_date, \
         at - TIMESTAMPTZ '2024-01-01 00:00Z' FROM ev",
    );
    ok(&r);
    assert_eq!(
        row_oids(&r),
        vec![TIMESTAMP, TIMESTAMPTZ, TIMESTAMPTZ, DATE, INTERVAL]
    );
    let row = &data_rows(&r)[0];
    assert_eq!(row[0], s("2024-02-29 00:00:00"));
    assert_eq!(row[1], s("2024-01-30 21:00:00+00"));
    assert_eq!(row[4], s("30 days 03:00:00"));
    // The extended protocol (Describe → RowDescription) agrees.
    let r = c.extended("SELECT at FROM ev WHERE at > $1", &["2024-01-31"], 0);
    ok(&r);
    assert_eq!(row_oids(&r), vec![TIMESTAMPTZ]);
    assert_eq!(data_rows(&r), vec![vec![s("2024-01-31 03:00:00+00")]]);
}

#[test]
fn session_time_zone_is_forwarded_to_the_engine() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE m (at TIMESTAMPTZ)"));
    ok(&c.simple("INSERT INTO m VALUES ('2024-07-01 05:00:00Z')"));
    ok(&c.simple("SET TIME ZONE 'Asia/Jakarta'"));
    let r = c.simple("SHOW timezone");
    assert_eq!(data_rows(&r), vec![vec![s("Asia/Jakarta")]]);
    let r = c.simple("SELECT at, at AT TIME ZONE 'America/New_York' FROM m");
    assert_eq!(
        data_rows(&r),
        vec![vec![s("2024-07-01 12:00:00+07"), s("2024-07-01 01:00:00")]]
    );
    ok(&c.simple("SET timezone = 'Europe/Amsterdam'"));
    let r = c.simple("SELECT at FROM m");
    assert_eq!(data_rows(&r), vec![vec![s("2024-07-01 07:00:00+02")]]);
    ok(&c.simple("RESET timezone"));
    let r = c.simple("SELECT at FROM m");
    assert_eq!(data_rows(&r), vec![vec![s("2024-07-01 05:00:00+00")]]);
    // An unknown zone is a 22023, like Postgres.
    assert_eq!(
        error_codes(&c.simple("SET TIME ZONE 'Mars/Base'")),
        vec!["22023".to_string()]
    );
    // A second connection is unaffected by the first one's zone.
    ok(&c.simple("SET TIME ZONE 'Asia/Jakarta'"));
    let mut c2 = Client::connect(&addr);
    let r = c2.simple("SELECT at FROM m");
    assert_eq!(data_rows(&r), vec![vec![s("2024-07-01 05:00:00+00")]]);
}

#[test]
fn temporal_binary_results_and_typed_params() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE b (id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMPTZ, iv INTERVAL)"));
    // Typed params: a text date (no numeric inference) and a binary timestamptz.
    let ts_us: i64 = 774_362_400_000_000; // 2024-07-15 12:40:00 UTC since 2000-01-01
    let r = extended_typed(
        &mut c,
        "INSERT INTO b VALUES (1, $1, $2, $3)",
        &[
            (DATE, 0, b"2024-07-15".to_vec()),
            (TIMESTAMPTZ, 1, ts_us.to_be_bytes().to_vec()),
            (INTERVAL, 0, b"1 day 02:00:00".to_vec()),
        ],
        0,
    );
    ok(&r);
    let r = c.simple("SELECT d, ts, iv FROM b");
    assert_eq!(
        data_rows(&r),
        vec![vec![
            s("2024-07-15"),
            s("2024-07-15 12:40:00+00"),
            s("1 day 02:00:00")
        ]]
    );
    // Binary result format: Postgres' date_send / timestamp_send / interval_send.
    let r = c.extended("SELECT d, ts, iv FROM b", &[], 1);
    ok(&r);
    let cells = first_row_bytes(&r);
    assert_eq!(i32::from_be_bytes(cells[0][..].try_into().unwrap()), 8962); // days since 2000-01-01
    assert_eq!(i64::from_be_bytes(cells[1][..].try_into().unwrap()), ts_us);
    let ivl = &cells[2];
    assert_eq!(
        i64::from_be_bytes(ivl[0..8].try_into().unwrap()),
        2 * 3_600_000_000
    );
    assert_eq!(i32::from_be_bytes(ivl[8..12].try_into().unwrap()), 1);
    assert_eq!(i32::from_be_bytes(ivl[12..16].try_into().unwrap()), 0);
}

#[test]
fn temporal_value_errors_carry_class_22_sqlstates() {
    let addr = start_server();
    let mut c = Client::connect(&addr);
    ok(&c.simple("CREATE TABLE e (d DATE)"));
    for (sql, want) in [
        ("INSERT INTO e VALUES ('not a date')", "22007"),
        ("INSERT INTO e VALUES ('2024-02-30')", "22008"),
        ("SELECT now() AT TIME ZONE 'Nowhere/Land'", "22023"),
    ] {
        let r = c.simple(sql);
        assert_eq!(error_codes(&r), vec![want.to_string()], "{sql}: {r:?}");
    }
}
