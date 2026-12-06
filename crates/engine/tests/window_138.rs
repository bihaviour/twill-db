//! #138 — window functions (`row_number`/`rank`/`dense_rank`, aggregate windows
//! with the PostgreSQL default frame, explicit `ROWS` frames, `lag`/`lead`,
//! named windows) on the single-table and relational paths, plus `ILIKE` /
//! `NOT ILIKE` on both paths.

use engine::{Connection, ResultSet};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

fn open(tag: &str) -> (Connection, PathBuf) {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-win-{tag}-{}-{n}.db", std::process::id()));
    let _ = fs::remove_file(&p);
    let db = Connection::open(&format!("file://{}", p.display())).unwrap();
    (db, p)
}

fn col(rs: &ResultSet, c: usize) -> Vec<String> {
    rs.rows
        .iter()
        .map(|r| r[c].render().unwrap_or_else(|| "NULL".into()))
        .collect()
}

/// A ledger: two accounts, out-of-order inserts, a same-timestamp tie on `ts`.
fn ledger() -> (Connection, PathBuf) {
    let (mut db, p) = open("ledger");
    db.exec("CREATE TABLE tx (id INTEGER PRIMARY KEY, account TEXT, ts INTEGER, amount INTEGER)")
        .unwrap();
    db.exec(
        "INSERT INTO tx VALUES \
         (5,'a',3,-20),(1,'a',1,100),(2,'b',1,50),(3,'a',2,30),\
         (4,'b',2,-10),(6,'a',3,5),(7,'b',5,40)",
    )
    .unwrap();
    (db, p)
}

#[test]
fn running_balance_partitioned_by_account() {
    let (mut db, p) = ledger();
    let rs = db
        .query(
            "SELECT account, id, amount, \
                    sum(amount) OVER (PARTITION BY account ORDER BY ts, id) AS balance \
             FROM tx ORDER BY account, ts, id",
        )
        .unwrap();
    assert_eq!(rs.columns, vec!["account", "id", "amount", "balance"]);
    assert_eq!(col(&rs, 1), vec!["1", "3", "5", "6", "2", "4", "7"]);
    assert_eq!(
        col(&rs, 3),
        vec!["100", "130", "110", "115", "50", "40", "80"]
    );
    let _ = fs::remove_file(&p);
}

#[test]
fn default_range_frame_includes_peers() {
    let (mut db, p) = ledger();
    // ORDER BY ts alone: ids 5 and 6 share ts=3 in account a, so both see the
    // same (peer-inclusive) running sum 115.
    let rs = db
        .query(
            "SELECT id, sum(amount) OVER (PARTITION BY account ORDER BY ts) AS s, \
                    count(*) OVER (PARTITION BY account ORDER BY ts) AS c \
             FROM tx WHERE account = 'a' ORDER BY id",
        )
        .unwrap();
    assert_eq!(col(&rs, 0), vec!["1", "3", "5", "6"]);
    assert_eq!(col(&rs, 1), vec!["100", "130", "115", "115"]);
    assert_eq!(col(&rs, 2), vec!["1", "2", "4", "4"]);
    // An explicit ROWS frame does not include peers.
    let rs = db
        .query(
            "SELECT id, sum(amount) OVER (ORDER BY ts, id ROWS BETWEEN UNBOUNDED PRECEDING \
             AND CURRENT ROW) FROM tx WHERE account = 'a' ORDER BY id",
        )
        .unwrap();
    assert_eq!(col(&rs, 1), vec!["100", "130", "110", "115"]);
    let _ = fs::remove_file(&p);
}

#[test]
fn no_order_by_means_whole_partition() {
    let (mut db, p) = ledger();
    let rs = db
        .query(
            "SELECT id, sum(amount) OVER (PARTITION BY account), count(*) OVER (), \
                    avg(amount) OVER (PARTITION BY account), \
                    min(amount) OVER (PARTITION BY account), max(amount) OVER (PARTITION BY account) \
             FROM tx ORDER BY id",
        )
        .unwrap();
    assert_eq!(rs.columns, vec!["id", "sum", "count", "avg", "min", "max"]);
    assert_eq!(
        col(&rs, 1),
        vec!["115", "80", "115", "80", "115", "115", "80"]
    );
    assert_eq!(col(&rs, 2), vec!["7"; 7]);
    assert_eq!(col(&rs, 4)[0], "-20");
    assert_eq!(col(&rs, 5)[1], "50");
    let _ = fs::remove_file(&p);
}

#[test]
fn ranking_functions() {
    let (mut db, p) = open("rank");
    db.exec("CREATE TABLE s (name TEXT, score INTEGER)")
        .unwrap();
    db.exec("INSERT INTO s VALUES ('a',90),('b',80),('c',90),('d',70),('e',80)")
        .unwrap();
    let rs = db
        .query(
            "SELECT name, row_number() OVER (ORDER BY score DESC, name) AS rn, \
                    rank() OVER (ORDER BY score DESC), \
                    dense_rank() OVER (ORDER BY score DESC) \
             FROM s ORDER BY rn",
        )
        .unwrap();
    assert_eq!(rs.columns, vec!["name", "rn", "rank", "dense_rank"]);
    assert_eq!(col(&rs, 0), vec!["a", "c", "b", "e", "d"]);
    assert_eq!(col(&rs, 1), vec!["1", "2", "3", "4", "5"]);
    assert_eq!(col(&rs, 2), vec!["1", "1", "3", "3", "5"]);
    assert_eq!(col(&rs, 3), vec!["1", "1", "2", "2", "3"]);
    let _ = fs::remove_file(&p);
}

#[test]
fn outer_order_by_and_limit_apply_after_windows() {
    let (mut db, p) = ledger();
    // The window sees every row; LIMIT only trims the output.
    let rs = db
        .query(
            "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM tx \
             ORDER BY id DESC LIMIT 2",
        )
        .unwrap();
    assert_eq!(col(&rs, 0), vec!["7", "6"]);
    assert_eq!(col(&rs, 1), vec!["7", "6"]);
    // A window call directly in ORDER BY (not in the select list).
    let rs = db
        .query("SELECT id FROM tx ORDER BY row_number() OVER (ORDER BY amount) LIMIT 3")
        .unwrap();
    assert_eq!(col(&rs, 0), vec!["5", "4", "6"]);
    // ORDER BY a column that is not selected, plus OFFSET.
    let rs = db
        .query(
            "SELECT rank() OVER (ORDER BY account) AS r FROM tx ORDER BY amount LIMIT 2 OFFSET 1",
        )
        .unwrap();
    assert_eq!(col(&rs, 0), vec!["5", "1"]); // amounts -10 (b), 5 (a)
    let _ = fs::remove_file(&p);
}

#[test]
fn star_and_expressions_around_windows() {
    let (mut db, p) = ledger();
    let rs = db
        .query(
            "SELECT *, amount - sum(amount) OVER (PARTITION BY account) / 2 AS d \
             FROM tx WHERE id <= 2 ORDER BY id",
        )
        .unwrap();
    assert_eq!(rs.columns, vec!["id", "account", "ts", "amount", "d"]);
    assert_eq!(col(&rs, 3), vec!["100", "50"]);
    // `sum(integer)` is NUMERIC (#156), so the division is numeric too, as in
    // Postgres for a bigint column.
    assert_eq!(
        col(&rs, 4),
        vec!["50.0000000000000000", "25.0000000000000000"]
    );
    let _ = fs::remove_file(&p);
}

#[test]
fn windows_on_the_relational_path() {
    let (mut db, p) = ledger();
    db.exec("CREATE TABLE acct (code TEXT PRIMARY KEY, owner TEXT)")
        .unwrap();
    db.exec("INSERT INTO acct VALUES ('a','Ada'),('b','Bel')")
        .unwrap();
    // Join.
    let rs = db
        .query(
            "SELECT o.owner, t.id, sum(t.amount) OVER (PARTITION BY o.owner ORDER BY t.ts, t.id) \
             FROM tx t JOIN acct o ON o.code = t.account ORDER BY o.owner, t.ts, t.id",
        )
        .unwrap();
    assert_eq!(col(&rs, 0)[0], "Ada");
    assert_eq!(
        col(&rs, 2),
        vec!["100", "130", "110", "115", "50", "40", "80"]
    );
    // CTE + derived table: filter on a window result one level up.
    let rs = db
        .query(
            "WITH ranked AS (SELECT id, account, \
                 row_number() OVER (PARTITION BY account ORDER BY amount DESC) AS rn FROM tx) \
             SELECT account, id FROM ranked WHERE rn = 1 ORDER BY account",
        )
        .unwrap();
    assert_eq!(col(&rs, 1), vec!["1", "2"]);
    let rs = db
        .query(
            "SELECT d.id FROM (SELECT id, lag(id) OVER (ORDER BY id) AS prev FROM tx) d \
             WHERE d.prev IS NULL",
        )
        .unwrap();
    assert_eq!(col(&rs, 0), vec!["1"]);
    // DISTINCT applies after the window.
    let rs = db
        .query(
            "SELECT DISTINCT account, count(*) OVER (PARTITION BY account) FROM tx ORDER BY account",
        )
        .unwrap();
    assert_eq!(col(&rs, 1), vec!["4", "3"]);
    let _ = fs::remove_file(&p);
}

#[test]
fn windows_over_grouped_output() {
    let (mut db, p) = ledger();
    let rs = db
        .query(
            "SELECT account, sum(amount) AS total, \
                    rank() OVER (ORDER BY sum(amount) DESC) AS r, \
                    sum(sum(amount)) OVER () AS grand \
             FROM tx GROUP BY account ORDER BY account",
        )
        .unwrap();
    assert_eq!(col(&rs, 1), vec!["115", "80"]);
    assert_eq!(col(&rs, 2), vec!["1", "2"]);
    assert_eq!(col(&rs, 3), vec!["195", "195"]);
    let _ = fs::remove_file(&p);
}

#[test]
fn lag_lead_first_last_ntile_and_frames() {
    let (mut db, p) = open("offset");
    db.exec("CREATE TABLE v (i INTEGER)").unwrap();
    db.exec("INSERT INTO v VALUES (1),(2),(3),(4),(5)").unwrap();
    let rs = db
        .query(
            "SELECT i, lag(i) OVER w, lead(i, 2, 0) OVER w, first_value(i) OVER w, \
                    last_value(i) OVER w, ntile(2) OVER w, \
                    sum(i) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
                    last_value(i) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) \
             FROM v WINDOW w AS (ORDER BY i) ORDER BY i",
        )
        .unwrap();
    assert_eq!(col(&rs, 1), vec!["NULL", "1", "2", "3", "4"]);
    assert_eq!(col(&rs, 2), vec!["3", "4", "5", "0", "0"]);
    assert_eq!(col(&rs, 3), vec!["1"; 5]);
    assert_eq!(col(&rs, 4), vec!["1", "2", "3", "4", "5"]); // default frame ends at current row
    assert_eq!(col(&rs, 5), vec!["1", "1", "1", "2", "2"]);
    assert_eq!(col(&rs, 6), vec!["3", "6", "9", "12", "9"]);
    assert_eq!(col(&rs, 7), vec!["5"; 5]);
    let _ = fs::remove_file(&p);
}

#[test]
fn named_window_extension_and_errors() {
    let (mut db, p) = ledger();
    let rs = db
        .query(
            "SELECT id, sum(amount) OVER (w ORDER BY ts, id) FROM tx \
             WINDOW w AS (PARTITION BY account) ORDER BY id",
        )
        .unwrap();
    assert_eq!(
        col(&rs, 1),
        vec!["100", "50", "130", "40", "110", "115", "80"]
    );
    let e = db
        .query("SELECT row_number() OVER nope FROM tx")
        .unwrap_err();
    assert!(e.message.contains("window \"nope\" does not exist"), "{e}");
    let _ = fs::remove_file(&p);
}

#[test]
fn windows_rejected_outside_select_list_and_order_by() {
    let (mut db, p) = ledger();
    for (sql, clause) in [
        (
            "SELECT id FROM tx WHERE row_number() OVER (ORDER BY id) = 1",
            "WHERE",
        ),
        (
            "SELECT count(*) FROM tx GROUP BY row_number() OVER ()",
            "GROUP BY",
        ),
        (
            "SELECT account FROM tx GROUP BY account HAVING rank() OVER () > 0",
            "HAVING",
        ),
    ] {
        let e = db.query(sql).unwrap_err();
        assert_eq!(
            e.message,
            format!("window functions are not allowed in {clause}"),
            "{sql}"
        );
    }
    // On an empty table too (rejected at plan time, not per row).
    db.exec("CREATE TABLE empty (x INTEGER)").unwrap();
    assert!(db
        .query("SELECT x FROM empty WHERE rank() OVER () = 1")
        .is_err());
    let e = db
        .query("SELECT sum(row_number() OVER ()) FROM tx")
        .unwrap_err();
    assert!(e.message.contains("cannot contain window"), "{e}");
    let e = db
        .query("SELECT sum(rank() OVER ()) OVER () FROM tx")
        .unwrap_err();
    assert!(e.message.contains("cannot be nested"), "{e}");
    let e = db
        .query("SELECT count(DISTINCT id) OVER () FROM tx")
        .unwrap_err();
    assert!(e.message.contains("not supported"), "{e}");
    assert!(db
        .exec("UPDATE tx SET amount = row_number() OVER ()")
        .is_err());
    let _ = fs::remove_file(&p);
}

#[test]
fn window_with_no_from_and_with_params() {
    let (mut db, p) = ledger();
    let rs = db.query("SELECT row_number() OVER ()").unwrap();
    assert_eq!(col(&rs, 0), vec!["1"]);
    let mut st = db
        .prepare(
            "SELECT id, row_number() OVER (ORDER BY id) FROM tx WHERE account = $1 ORDER BY id",
        )
        .unwrap();
    st.bind(1, engine::Value::Text("b".into())).unwrap();
    let mut got = Vec::new();
    while st.step().unwrap() {
        let id = st.column_value(0).unwrap().render().unwrap();
        let rn = st.column_value(1).unwrap().render().unwrap();
        got.push((id, rn));
    }
    let want: Vec<(String, String)> = [("2", "1"), ("4", "2"), ("7", "3")]
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect();
    assert_eq!(got, want);
    drop(st);
    let _ = fs::remove_file(&p);
}

#[test]
fn ilike_and_not_ilike_on_both_paths() {
    let (mut db, p) = open("ilike");
    db.exec("CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    db.exec("CREATE TABLE q (pid INTEGER, tag TEXT)").unwrap();
    db.exec("INSERT INTO p VALUES (1,'Alice'),(2,'BOB'),(3,'carol')")
        .unwrap();
    db.exec("INSERT INTO q VALUES (1,'x'),(2,'y'),(3,'z')")
        .unwrap();
    // Single-table path.
    let rs = db
        .query("SELECT id FROM p WHERE name ILIKE '%o%' ORDER BY id")
        .unwrap();
    assert_eq!(col(&rs, 0), vec!["2", "3"]);
    let rs = db
        .query("SELECT id FROM p WHERE name NOT ILIKE 'a%' ORDER BY id")
        .unwrap();
    assert_eq!(col(&rs, 0), vec!["2", "3"]);
    // LIKE stays case-sensitive.
    let rs = db.query("SELECT id FROM p WHERE name LIKE '%o%'").unwrap();
    assert_eq!(col(&rs, 0), vec!["3"]);
    // Relational (join) path.
    let rs = db
        .query(
            "SELECT p.id, q.tag FROM p JOIN q ON q.pid = p.id \
             WHERE p.name ILIKE 'b%' OR p.name NOT ILIKE '%L%' ORDER BY p.id",
        )
        .unwrap();
    assert_eq!(col(&rs, 1), vec!["y"]);
    let rs = db
        .query(
            "SELECT p.id FROM p JOIN q ON q.pid = p.id WHERE p.name NOT ILIKE 'BOB' ORDER BY p.id",
        )
        .unwrap();
    assert_eq!(col(&rs, 0), vec!["1", "3"]);
    let _ = fs::remove_file(&p);
}

/// #135 × #138: a running balance over an exact `NUMERIC` money column stays
/// exact (no float drift, scale preserved), on both the incremental
/// (`UNBOUNDED PRECEDING`) and the sliding `ROWS` frame paths.
#[test]
fn running_balance_over_numeric_is_exact() {
    let (mut db, p) = open("numeric");
    db.exec("CREATE TABLE tx (id INTEGER PRIMARY KEY, account TEXT, amount NUMERIC(12,2))")
        .unwrap();
    db.exec(
        "INSERT INTO tx VALUES (1,'a',0.10),(2,'a',0.20),(3,'a',-0.05),(4,'b',19.99),(5,'b',0.01)",
    )
    .unwrap();
    let rs = db
        .query(
            "SELECT id, sum(amount) OVER (PARTITION BY account ORDER BY id) AS bal, \
                    avg(amount) OVER (PARTITION BY account) AS mean, \
                    sum(amount) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS pair \
             FROM tx ORDER BY id",
        )
        .unwrap();
    assert_eq!(col(&rs, 1), vec!["0.10", "0.30", "0.25", "19.99", "20.00"]);
    assert_eq!(
        col(&rs, 2),
        vec![
            "0.08333333333333333333",
            "0.08333333333333333333",
            "0.08333333333333333333",
            "10.0000000000000000",
            "10.0000000000000000"
        ]
    );
    assert_eq!(col(&rs, 3), vec!["0.10", "0.30", "0.15", "19.94", "20.00"]);
    let _ = fs::remove_file(&p);
}

/// RANGE frames with value offsets: integer, real and descending keys, NULL
/// keys framing only their peers, and a date key with an interval offset.
#[test]
fn range_offset_frames() {
    let (mut db, p) = open("range");
    db.exec("CREATE TABLE v (i INTEGER)").unwrap();
    db.exec("INSERT INTO v VALUES (6),(1),(2),(3),(5),(6),(10)")
        .unwrap();
    let rs = db
        .query(
            "SELECT i, sum(i) OVER (ORDER BY i RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
                    sum(i) OVER (ORDER BY i DESC RANGE BETWEEN 1 PRECEDING AND CURRENT ROW), \
                    sum(i) OVER (ORDER BY i RANGE 1.5 PRECEDING), \
                    count(*) OVER (ORDER BY i RANGE BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) \
             FROM v ORDER BY i",
        )
        .unwrap();
    assert_eq!(col(&rs, 0), vec!["1", "2", "3", "5", "6", "6", "10"]);
    assert_eq!(col(&rs, 1), vec!["3", "6", "5", "17", "17", "17", "10"]);
    assert_eq!(col(&rs, 2), vec!["3", "5", "3", "17", "12", "12", "10"]);
    assert_eq!(col(&rs, 3), vec!["1", "3", "5", "5", "17", "17", "10"]);
    assert_eq!(col(&rs, 4), vec!["5", "4", "4", "1", "1", "1", "0"]);

    // A NULL key frames only its NULL peers; non-NULL rows never reach NULLs.
    db.exec("CREATE TABLE w (k INTEGER, amt INTEGER)").unwrap();
    db.exec("INSERT INTO w VALUES (NULL, 100), (1, 1), (2, 2)")
        .unwrap();
    let rs = db
        .query(
            "SELECT amt, sum(amt) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) \
             FROM w ORDER BY amt",
        )
        .unwrap();
    assert_eq!(col(&rs, 1), vec!["1", "3", "100"]);

    // Date key, interval offset: a 3-day trailing window.
    db.exec("CREATE TABLE e (day DATE, n INTEGER)").unwrap();
    db.exec(
        "INSERT INTO e VALUES ('2026-01-01',1),('2026-01-02',2),('2026-01-05',3),('2026-01-08',4)",
    )
    .unwrap();
    let rs = db
        .query(
            "SELECT n, sum(n) OVER (ORDER BY day RANGE BETWEEN '3 days'::interval PRECEDING \
             AND CURRENT ROW) FROM e ORDER BY day",
        )
        .unwrap();
    assert_eq!(col(&rs, 1), vec!["1", "3", "5", "7"]);
    let _ = fs::remove_file(&p);
}

#[test]
fn frame_shape_and_offset_errors() {
    let (mut db, p) = ledger();
    for (sql, want) in [
        (
            "SELECT sum(amount) OVER (ORDER BY ts, id RANGE 1 PRECEDING) FROM tx",
            "requires exactly one ORDER BY column",
        ),
        (
            "SELECT sum(amount) OVER (RANGE 1 PRECEDING) FROM tx",
            "requires exactly one ORDER BY column",
        ),
        (
            "SELECT sum(amount) OVER (ORDER BY account RANGE 1 PRECEDING) FROM tx",
            "non-numeric",
        ),
        (
            "SELECT sum(amount) OVER (ORDER BY ts RANGE -1 PRECEDING) FROM tx",
            "invalid preceding or following size",
        ),
        (
            "SELECT sum(amount) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM tx",
            "cannot have preceding rows",
        ),
        (
            "SELECT sum(amount) OVER (ORDER BY ts ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW) FROM tx",
            "cannot have preceding rows",
        ),
        (
            "SELECT sum(amount) OVER (ORDER BY ts ROWS -1 PRECEDING) FROM tx",
            "must not be negative",
        ),
        (
            "SELECT nth_value(amount, 0) OVER (ORDER BY ts) FROM tx",
            "nth_value must be greater than zero",
        ),
    ] {
        let e = db.query(sql).unwrap_err();
        assert!(e.message.contains(want), "{sql}: {e}");
    }
    let _ = fs::remove_file(&p);
}

#[test]
fn nth_value_and_parameter_offsets() {
    let (mut db, p) = open("nth");
    db.exec("CREATE TABLE v (i INTEGER)").unwrap();
    db.exec("INSERT INTO v VALUES (1),(2),(3),(4),(5)").unwrap();
    let rs = db
        .query(
            "SELECT i, nth_value(i, 2) OVER (ORDER BY i), \
                    nth_value(i, 3) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING \
                                          AND UNBOUNDED FOLLOWING), \
                    nth_value(i, 9) OVER () \
             FROM v ORDER BY i",
        )
        .unwrap();
    assert_eq!(rs.columns[1], "nth_value");
    assert_eq!(col(&rs, 1), vec!["NULL", "2", "2", "2", "2"]);
    assert_eq!(col(&rs, 2), vec!["3"; 5]);
    assert_eq!(col(&rs, 3), vec!["NULL"; 5]);

    // Frame offsets may be bound parameters (ROWS and RANGE alike).
    let mut st = db
        .prepare(
            "SELECT sum(i) OVER (ORDER BY i ROWS BETWEEN $1 PRECEDING AND CURRENT ROW), \
                    sum(i) OVER (ORDER BY i RANGE BETWEEN CURRENT ROW AND $2 FOLLOWING) \
             FROM v ORDER BY i",
        )
        .unwrap();
    st.bind(1, engine::Value::Int(1)).unwrap();
    st.bind(2, engine::Value::Int(1)).unwrap();
    let mut got = Vec::new();
    while st.step().unwrap() {
        let a = st.column_value(0).unwrap().render().unwrap();
        let b = st.column_value(1).unwrap().render().unwrap();
        got.push(format!("{a}/{b}"));
    }
    assert_eq!(got, vec!["1/3", "3/5", "5/7", "7/9", "9/5"]);
    drop(st);
    let _ = fs::remove_file(&p);
}
