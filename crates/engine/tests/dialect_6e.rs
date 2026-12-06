//! Stage 6E — dialect shims: `$n` / `:name` placeholders, backtick identifier
//! quoting, the LIKE (case-sensitive) vs ILIKE (case-insensitive) split, and the
//! accept-and-no-op session statements (SET / PRAGMA / VACUUM), SHOW, EXPLAIN.
//! Spec 16 §6E.

use engine::{Connection, ResultSet, Value};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

fn db_path(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-6e-{tag}-{}-{n}.db", std::process::id()));
    let _ = fs::remove_file(&p);
    p
}

fn open(tag: &str) -> (Connection, PathBuf) {
    let p = db_path(tag);
    let db = Connection::open(&format!("file://{}", p.display())).unwrap();
    (db, p)
}

fn cell(rs: &ResultSet, row: usize, col: usize) -> Option<String> {
    rs.rows[row][col].render()
}

#[test]
fn numbered_and_named_placeholders() {
    let (mut db, p) = open("params");
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
        .unwrap();

    // Postgres `$n`: a repeated number reuses the same value.
    let mut ins = db
        .prepare("INSERT INTO t (id, a, b) VALUES ($1, $2, $2)")
        .unwrap();
    ins.bind(1, Value::Int(1)).unwrap();
    ins.bind(2, Value::Text("dup".into())).unwrap();
    let _ = ins.step().unwrap();
    drop(ins);
    let rs = db.query("SELECT a, b FROM t WHERE id = 1").unwrap();
    assert_eq!(cell(&rs, 0, 0).as_deref(), Some("dup"));
    assert_eq!(cell(&rs, 0, 1).as_deref(), Some("dup"));

    // SQLite `:name`: distinct names get sequential slots in first-seen order.
    let mut sel = db
        .prepare("SELECT id FROM t WHERE a = :val AND id = :n")
        .unwrap();
    sel.bind(1, Value::Text("dup".into())).unwrap(); // :val
    sel.bind(2, Value::Int(1)).unwrap(); // :n
    assert!(sel.step().unwrap());
    assert_eq!(
        sel.column_value(0).and_then(|v| v.render()).as_deref(),
        Some("1")
    );
    let _ = fs::remove_file(&p);
}

#[test]
fn backtick_identifiers() {
    let (mut db, p) = open("backtick");
    db.exec("CREATE TABLE `my table` (`id` INTEGER PRIMARY KEY, `select` TEXT)")
        .unwrap();
    db.exec("INSERT INTO `my table` (`id`, `select`) VALUES (1, 'kw')")
        .unwrap();
    let rs = db.query("SELECT `select` FROM `my table`").unwrap();
    assert_eq!(cell(&rs, 0, 0).as_deref(), Some("kw"));
    let _ = fs::remove_file(&p);
}

#[test]
fn like_is_case_sensitive_ilike_is_not() {
    let (mut db, p) = open("like");
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)")
        .unwrap();
    db.exec("INSERT INTO t VALUES (1, 'Hello'), (2, 'hello')")
        .unwrap();

    // LIKE matches case exactly.
    let rs = db.query("SELECT id FROM t WHERE s LIKE 'Hello'").unwrap();
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(cell(&rs, 0, 0).as_deref(), Some("1"));

    // ILIKE folds case.
    let rs = db
        .query("SELECT id FROM t WHERE s ILIKE 'hello' ORDER BY id")
        .unwrap();
    assert_eq!(rs.rows.len(), 2);
    let _ = fs::remove_file(&p);
}

#[test]
fn session_statements_are_accepted() {
    let (mut db, p) = open("session");
    // SET / PRAGMA / VACUUM / ANALYZE / SET TRANSACTION are accepted no-ops.
    db.exec("SET search_path TO public").unwrap();
    db.exec("SET TIME ZONE 'UTC'").unwrap();
    db.exec("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    db.exec("PRAGMA foreign_keys = ON").unwrap();
    db.exec("VACUUM").unwrap();
    db.exec("ANALYZE").unwrap();

    // SHOW returns a one-row result.
    let rs = db.query("SHOW transaction_isolation").unwrap();
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(cell(&rs, 0, 0).as_deref(), Some("repeatable read"));

    // The connection still works for real SQL afterwards.
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    db.exec("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(
        cell(&db.query("SELECT count(*) FROM t").unwrap(), 0, 0).as_deref(),
        Some("1")
    );
    let _ = fs::remove_file(&p);
}

#[test]
fn explain_returns_a_plan() {
    let (mut db, p) = open("explain");
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    let rs = db.query("EXPLAIN SELECT * FROM t").unwrap();
    assert_eq!(rs.columns, vec!["QUERY PLAN"]);
    assert_eq!(rs.rows.len(), 1);
    assert!(cell(&rs, 0, 0).unwrap().to_lowercase().contains("scan"));

    // EXPLAIN ANALYZE and EXPLAIN (options) parse too.
    assert!(db.query("EXPLAIN ANALYZE SELECT 1").is_ok());
    assert!(db.query("EXPLAIN (FORMAT TEXT) SELECT 1").is_ok());
    let _ = fs::remove_file(&p);
}

#[test]
fn multi_word_column_types_parse_in_ddl() {
    // Postgres' multi-word type names were accepted in `::` casts but not in a
    // column definition (`expected RParen, found Word("PRECISION")`).
    let (mut db, p) = open("multiword");
    db.exec(
        "CREATE TABLE m (id INTEGER PRIMARY KEY, d DOUBLE PRECISION NOT NULL, \
         name CHARACTER VARYING(40), at TIMESTAMP WITH TIME ZONE, \
         t TIME WITHOUT TIME ZONE)",
    )
    .unwrap();
    db.exec("ALTER TABLE m ADD COLUMN w double precision DEFAULT 1.5")
        .unwrap();
    db.exec("INSERT INTO m (id, d, name, at, t) VALUES (1, 2, 'ada', '2021-07-04 12:00:00+00', '12:00:00')")
        .unwrap();
    let rs = db.query("SELECT d, name, w FROM m").unwrap();
    // DOUBLE PRECISION has REAL affinity (the int 2 widens to 2.0).
    assert_eq!(rs.rows[0][0], Value::Real(2.0));
    assert_eq!(cell(&rs, 0, 1).as_deref(), Some("ada"));
    assert_eq!(rs.rows[0][2], Value::Real(1.5));
    // NOT NULL after the multi-word type still applies.
    assert!(db.exec("INSERT INTO m (id, d) VALUES (2, NULL)").is_err());
    // The zone words pick the type: `TIMESTAMP WITH TIME ZONE` is timestamptz,
    // `TIME WITHOUT TIME ZONE` stays time (they were consumed and dropped).
    let cat = db.catalog();
    let m = cat.iter().find(|t| t.name == "m").unwrap();
    let ty = |c: &str| m.columns.iter().find(|x| x.name == c).unwrap().pg_type;
    assert_eq!(ty("at"), "timestamp with time zone");
    assert_eq!(ty("t"), "time without time zone");
    db.exec("CREATE TABLE m2 (a timestamp(3) with time zone, b timestamp without time zone)")
        .unwrap();
    let cat = db.catalog();
    let m2 = cat.iter().find(|t| t.name == "m2").unwrap();
    assert_eq!(m2.columns[0].pg_type, "timestamp with time zone");
    assert_eq!(m2.columns[1].pg_type, "timestamp without time zone");
    let _ = fs::remove_file(&p);
}
