//! Transactional DDL (#136): `CREATE`/`ALTER`/`DROP TABLE`, `CREATE`/`DROP INDEX`
//! (incl. HNSW), views and policies run inside `BEGIN … COMMIT` and roll back
//! atomically with DML — on `ROLLBACK`, on error-abort, on a dropped connection,
//! and on `ROLLBACK TO SAVEPOINT`. Uncommitted catalog changes are private to the
//! transaction, commit as one WAL batch with one commit marker, and replay
//! identically. Concurrent schema changes follow first-committer-wins.

use engine::{Connection, EngineStatus, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

fn db_path(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-txnddl-{tag}-{}-{n}.db", std::process::id()));
    let _ = fs::remove_file(&p);
    p
}

fn open(p: &Path) -> Connection {
    Connection::open(&format!("file://{}", p.display())).unwrap()
}

fn rows(conn: &mut Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .unwrap()
        .rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| v.render().unwrap_or_else(|| "NULL".into()))
                .collect()
        })
        .collect()
}

fn tables(conn: &Connection) -> Vec<String> {
    conn.catalog().into_iter().map(|t| t.name).collect()
}

fn columns(conn: &Connection, table: &str) -> Vec<String> {
    conn.catalog()
        .into_iter()
        .find(|t| t.name == table)
        .map(|t| t.columns.into_iter().map(|c| c.name).collect())
        .unwrap_or_default()
}

/// DDL + DML inside one transaction are invisible to other connections until
/// `COMMIT`, then visible together, and survive a cold reopen (replay).
#[test]
fn ddl_is_private_until_commit_then_durable() {
    let p = db_path("private");
    let mut a = open(&p);
    let mut b = open(&p);
    a.exec("BEGIN").unwrap();
    a.exec("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER)")
        .unwrap();
    a.exec("INSERT INTO acct VALUES (1, 100), (2, 50)").unwrap();
    // The transaction sees its own table and rows.
    assert_eq!(rows(&mut a, "SELECT count(*) FROM acct"), [["2"]]);
    assert_eq!(tables(&a), ["acct"]);
    // Another connection sees neither the table nor the catalog entry.
    assert!(tables(&b).is_empty());
    let err = b.query("SELECT * FROM acct").unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrSql);

    a.exec("COMMIT").unwrap();
    assert_eq!(
        rows(&mut b, "SELECT id, bal FROM acct ORDER BY id"),
        [["1", "100"], ["2", "50"]]
    );
    drop(a);
    drop(b);
    let mut c = open(&p);
    assert_eq!(
        rows(&mut c, "SELECT id, bal FROM acct ORDER BY id"),
        [["1", "100"], ["2", "50"]]
    );
    let _ = fs::remove_file(&p);
}

/// `ROLLBACK` undoes every kind of DDL together with the transaction's DML,
/// including DML that ran before the first DDL.
#[test]
fn rollback_undoes_ddl_and_dml_atomically() {
    let p = db_path("rollback");
    let mut db = open(&p);
    db.exec("CREATE TABLE keep (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    db.exec("CREATE TABLE doomed (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.exec("CREATE TABLE docs (id INTEGER PRIMARY KEY, e VECTOR(2))")
        .unwrap();
    db.exec("INSERT INTO keep VALUES (1, 'a')").unwrap();
    db.exec("INSERT INTO docs VALUES (1, [0, 0]), (2, [1, 1])")
        .unwrap();
    db.exec("CREATE VIEW keep_v AS SELECT id FROM keep")
        .unwrap();

    db.exec("BEGIN").unwrap();
    db.exec("INSERT INTO keep VALUES (2, 'pre-ddl')").unwrap();
    db.exec("CREATE TABLE fresh (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.exec("INSERT INTO fresh VALUES (1)").unwrap();
    db.exec("ALTER TABLE keep ADD COLUMN extra INTEGER DEFAULT 7")
        .unwrap();
    db.exec("ALTER TABLE keep RENAME COLUMN v TO label")
        .unwrap();
    db.exec("UPDATE keep SET extra = 9 WHERE id = 1").unwrap();
    db.exec("DROP TABLE doomed").unwrap();
    db.exec("DROP VIEW keep_v").unwrap();
    db.exec("CREATE INDEX docs_e ON docs USING hnsw (e) WITH (metric = 'l2')")
        .unwrap();
    db.exec("INSERT INTO docs VALUES (3, [5, 5])").unwrap();
    db.exec("CREATE POLICY p ON keep FOR SELECT USING (id = 1)")
        .unwrap();
    db.exec("ROLLBACK").unwrap();

    assert_eq!(tables(&db), ["docs", "doomed", "keep"]);
    assert_eq!(columns(&db, "keep"), ["id", "v"]);
    assert_eq!(rows(&mut db, "SELECT id, v FROM keep"), [["1", "a"]]);
    assert_eq!(rows(&mut db, "SELECT count(*) FROM docs"), [["2"]]);
    assert_eq!(rows(&mut db, "SELECT id FROM keep_v"), [["1"]]);
    assert!(db.policies().is_empty());
    // The index never existed, so it can be created again.
    db.exec("CREATE INDEX docs_e ON docs USING hnsw (e) WITH (metric = 'l2')")
        .unwrap();

    // The write lane was released: another handle can write.
    let mut other = open(&p);
    other.exec("INSERT INTO keep VALUES (3, 'c')").unwrap();

    drop(db);
    drop(other);
    let mut db = open(&p);
    assert_eq!(tables(&db), ["docs", "doomed", "keep"]);
    assert_eq!(
        rows(&mut db, "SELECT id, v FROM keep ORDER BY id"),
        [["1", "a"], ["3", "c"]]
    );
    let _ = fs::remove_file(&p);
}

/// Error-abort: a failing statement (DDL or DML) inside the transaction leaves no
/// partial effect and the transaction usable; the caller's `ROLLBACK` then
/// discards everything — exactly what `migrate up` does on a failing file.
#[test]
fn error_abort_rolls_back_everything() {
    let p = db_path("errabort");
    let mut db = open(&p);
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    db.exec("BEGIN").unwrap();
    db.exec("CREATE TABLE u (id INTEGER PRIMARY KEY)").unwrap();
    db.exec("ALTER TABLE t ADD COLUMN w INTEGER").unwrap();
    // A failing DDL statement: duplicate column. No partial effect.
    let err = db.exec("ALTER TABLE t ADD COLUMN w INTEGER").unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrSql);
    assert_eq!(columns(&db, "t"), ["id", "v", "w"]);
    // A failing DML statement after DDL: PK violation.
    db.exec("INSERT INTO u VALUES (1)").unwrap();
    let err = db.exec("INSERT INTO u VALUES (1)").unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrConstraint);
    assert_eq!(rows(&mut db, "SELECT count(*) FROM u"), [["1"]]);
    db.exec("ROLLBACK").unwrap();
    assert_eq!(tables(&db), ["t"]);
    assert_eq!(columns(&db, "t"), ["id", "v"]);

    // Dropping the connection mid-transaction rolls back too.
    db.exec("BEGIN").unwrap();
    db.exec("DROP TABLE t").unwrap();
    drop(db);
    let mut db = open(&p);
    assert_eq!(tables(&db), ["t"]);
    db.exec("INSERT INTO t VALUES (1, 1)").unwrap();
    let _ = fs::remove_file(&p);
}

/// Savepoint semantics: `ROLLBACK TO` undoes DDL (and DML) issued after the
/// savepoint — whether the savepoint was set before the transaction's first DDL
/// or after it — and keeps everything before it.
#[test]
fn rollback_to_savepoint_undoes_later_ddl() {
    let p = db_path("savepoint");
    let mut db = open(&p);
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();

    // Savepoint before any DDL.
    db.exec("BEGIN").unwrap();
    db.exec("INSERT INTO t VALUES (1)").unwrap();
    db.exec("SAVEPOINT s0").unwrap();
    db.exec("INSERT INTO t VALUES (2)").unwrap();
    db.exec("CREATE TABLE gone (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.exec("ALTER TABLE t ADD COLUMN c TEXT").unwrap();
    db.exec("ROLLBACK TO SAVEPOINT s0").unwrap();
    assert_eq!(tables(&db), ["t"]);
    assert_eq!(columns(&db, "t"), ["id"]);
    assert_eq!(rows(&mut db, "SELECT id FROM t"), [["1"]]);

    // Savepoint after DDL: the earlier DDL survives, the later is undone.
    db.exec("CREATE TABLE a (id INTEGER PRIMARY KEY)").unwrap();
    db.exec("INSERT INTO a VALUES (10)").unwrap();
    db.exec("SAVEPOINT s1").unwrap();
    db.exec("CREATE TABLE b (id INTEGER PRIMARY KEY)").unwrap();
    db.exec("INSERT INTO a VALUES (11)").unwrap();
    db.exec("DROP TABLE t").unwrap();
    db.exec("ROLLBACK TO s1").unwrap();
    assert_eq!(tables(&db), ["a", "t"]);
    assert_eq!(rows(&mut db, "SELECT id FROM a"), [["10"]]);
    // The savepoint is kept (SQL semantics): roll back to it again after more work.
    db.exec("ALTER TABLE a ADD COLUMN z INTEGER").unwrap();
    db.exec("ROLLBACK TO s1").unwrap();
    assert_eq!(columns(&db, "a"), ["id"]);
    db.exec("RELEASE SAVEPOINT s1").unwrap();
    db.exec("COMMIT").unwrap();

    drop(db);
    let mut db = open(&p);
    assert_eq!(tables(&db), ["a", "t"]);
    assert_eq!(rows(&mut db, "SELECT id FROM t"), [["1"]]);
    assert_eq!(rows(&mut db, "SELECT id FROM a"), [["10"]]);
    let _ = fs::remove_file(&p);
}

/// A mixed transaction (rows written before and after column add/drop, table
/// recreated under the same name) replays to exactly the live state.
#[test]
fn mixed_ddl_dml_replays_identically() {
    let p = db_path("replay");
    let mut db = open(&p);
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
        .unwrap();
    db.exec("INSERT INTO t VALUES (1, 'a1', 'b1')").unwrap();
    db.exec("BEGIN").unwrap();
    db.exec("INSERT INTO t VALUES (2, 'a2', 'b2')").unwrap();
    db.exec("ALTER TABLE t ADD COLUMN c INTEGER DEFAULT 5")
        .unwrap();
    db.exec("INSERT INTO t VALUES (3, 'a3', 'b3', 33)").unwrap();
    db.exec("ALTER TABLE t DROP COLUMN a").unwrap();
    db.exec("UPDATE t SET c = 22 WHERE id = 2").unwrap();
    db.exec("DELETE FROM t WHERE id = 1").unwrap();
    db.exec("CREATE TABLE r (id INTEGER PRIMARY KEY)").unwrap();
    db.exec("INSERT INTO r VALUES (1)").unwrap();
    db.exec("DROP TABLE r").unwrap();
    db.exec("CREATE TABLE r (k TEXT PRIMARY KEY, n INTEGER)")
        .unwrap();
    db.exec("INSERT INTO r VALUES ('x', 1)").unwrap();
    db.exec("COMMIT").unwrap();
    let live_t = rows(&mut db, "SELECT * FROM t ORDER BY id");
    let live_r = rows(&mut db, "SELECT * FROM r");
    assert_eq!(live_t, [["2", "b2", "22"], ["3", "b3", "33"]]);
    assert_eq!(live_r, [["x", "1"]]);
    // A later autocommit write lands after the mixed commit.
    db.exec("INSERT INTO t VALUES (4, 'b4', 44)").unwrap();

    drop(db);
    let mut db = open(&p);
    assert_eq!(
        rows(&mut db, "SELECT * FROM t ORDER BY id"),
        [["2", "b2", "22"], ["3", "b3", "33"], ["4", "b4", "44"]]
    );
    assert_eq!(rows(&mut db, "SELECT * FROM r"), live_r);
    let _ = fs::remove_file(&p);
}

/// An HNSW index created inside a transaction indexes the transaction's own
/// rows, answers KNN inside it, and survives commit + reopen.
#[test]
fn hnsw_index_inside_transaction() {
    let p = db_path("hnsw");
    let mut db = open(&p);
    db.exec("BEGIN").unwrap();
    db.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, e VECTOR(3))")
        .unwrap();
    db.exec("INSERT INTO items VALUES (1, [1,0,0]), (2, [0,1,0]), (3, [0,0,1])")
        .unwrap();
    db.exec("CREATE INDEX items_e ON items USING hnsw (e) WITH (metric = 'l2')")
        .unwrap();
    db.exec("INSERT INTO items VALUES (4, [0.9,0.1,0])")
        .unwrap();
    let knn = "SELECT id FROM items ORDER BY e <-> [1,0,0] LIMIT 2";
    assert_eq!(rows(&mut db, knn), [["1"], ["4"]]);
    db.exec("COMMIT").unwrap();
    assert_eq!(rows(&mut db, knn), [["1"], ["4"]]);
    drop(db);
    let mut db = open(&p);
    assert_eq!(rows(&mut db, knn), [["1"], ["4"]]);
    // The index is registered (a duplicate create is rejected).
    assert!(db
        .exec("CREATE INDEX items_e ON items USING hnsw (e)")
        .is_err());
    let _ = fs::remove_file(&p);
}

/// First-committer-wins on schema: a transaction whose snapshot predates a
/// committed schema change cannot write that table (DML or DDL) — it gets a
/// retryable conflict — while tables the change did not touch stay writable.
#[test]
fn concurrent_schema_change_conflicts() {
    let p = db_path("conflict");
    let mut a = open(&p);
    let mut b = open(&p);
    a.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    a.exec("CREATE TABLE other (id INTEGER PRIMARY KEY)")
        .unwrap();

    // DDL (committed by B) vs DML (A, older snapshot).
    a.exec("BEGIN").unwrap();
    b.exec("ALTER TABLE t ADD COLUMN v INTEGER").unwrap();
    let err = a.exec("INSERT INTO t (id) VALUES (1)").unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrConflict);
    a.exec("INSERT INTO other VALUES (1)").unwrap();
    a.exec("COMMIT").unwrap();
    // Retried in a fresh transaction, it succeeds against the new schema.
    a.exec("INSERT INTO t VALUES (1, 10)").unwrap();

    // DDL vs DDL: both transactions alter t; the second committer loses.
    a.exec("BEGIN").unwrap();
    b.exec("BEGIN").unwrap();
    b.exec("ALTER TABLE t ADD COLUMN w INTEGER").unwrap();
    b.exec("COMMIT").unwrap();
    let err = a.exec("ALTER TABLE t ADD COLUMN x INTEGER").unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrConflict);
    a.exec("ROLLBACK").unwrap();
    assert_eq!(columns(&a, "t"), ["id", "v", "w"]);
    let _ = fs::remove_file(&p);
}

/// A DDL transaction serializes writers (they wait on the write lane until it
/// ends) but never blocks readers, who keep seeing the committed schema.
#[test]
fn ddl_transaction_blocks_writers_not_readers() {
    let p = db_path("lane");
    let mut ddl = open(&p);
    ddl.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    ddl.exec("INSERT INTO t VALUES (1)").unwrap();
    ddl.exec("BEGIN").unwrap();
    ddl.exec("ALTER TABLE t ADD COLUMN v INTEGER DEFAULT 0")
        .unwrap();

    // A reader is not blocked and sees the pre-transaction schema.
    let mut reader = open(&p);
    assert_eq!(rows(&mut reader, "SELECT * FROM t"), [["1"]]);

    // A writer waits for the DDL transaction, then runs against the new schema.
    let url = format!("file://{}", p.display());
    let (tx, rx) = mpsc::channel();
    let h = thread::spawn(move || {
        let mut w = Connection::open(&url).unwrap();
        w.exec("INSERT INTO t VALUES (2, 5)").unwrap();
        tx.send(()).unwrap();
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(200)).is_err(),
        "writer must wait for the DDL transaction"
    );
    ddl.exec("COMMIT").unwrap();
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
    h.join().unwrap();
    assert_eq!(
        rows(&mut reader, "SELECT id, v FROM t ORDER BY id"),
        [["1", "0"], ["2", "5"]]
    );
    let _ = fs::remove_file(&p);
}

/// `IF NOT EXISTS` / `IF EXISTS` no-ops inside a transaction commit cleanly, and
/// autocommit DDL keeps working exactly as before.
#[test]
fn noop_ddl_and_autocommit_unchanged() {
    let p = db_path("noop");
    let mut db = open(&p);
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    db.exec("BEGIN").unwrap();
    db.exec("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.exec("DROP TABLE IF EXISTS nope").unwrap();
    db.exec("COMMIT").unwrap();
    assert!(!db.in_transaction());
    let err = db.exec("CREATE TABLE t (id INTEGER)").unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrSql);
    db.exec("INSERT INTO t VALUES (1)").unwrap();
    let mut stmt = db.prepare("SELECT id FROM t WHERE id = ?").unwrap();
    stmt.bind(1, Value::Int(1)).unwrap();
    assert!(stmt.step().unwrap());
    let _ = fs::remove_file(&p);
}
