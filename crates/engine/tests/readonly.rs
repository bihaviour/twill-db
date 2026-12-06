//! #142 — read-only snapshot access to a live database.
//!
//! A `?mode=ro` open (or [`Connection::open_read_only`]) replays the durable WAL
//! without taking the writer fence or making any mutating storage call. These
//! tests pin the contract on both backends (`file://` and `gs://`): the live
//! writer is neither fenced nor blocked, the reader sees a consistent snapshot
//! at open time, writes are rejected with a clear error, and the durable bytes
//! are left exactly as they were.

use engine::{Connection, Database, EngineStatus, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

fn uniq() -> u64 {
    static N: AtomicU64 = AtomicU64::new(0);
    N.fetch_add(1, Ordering::Relaxed)
}

fn db_path() -> PathBuf {
    let mut p = std::env::temp_dir();
    p.push(format!("twill-ro-{}-{}.db", std::process::id(), uniq()));
    let _ = std::fs::remove_file(&p);
    p
}

/// One object-store floor for this test binary (set once, before any open).
fn object_root() -> &'static Path {
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    ROOT.get_or_init(|| {
        let root = std::env::temp_dir().join(format!("twill-ro-obj-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::env::set_var("TWILL_OBJECT_ROOT", &root);
        root
    })
}

/// Every file under `dir` → its bytes (the full durable state of a backend).
fn snapshot_tree(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                out.insert(p.clone(), std::fs::read(&p).unwrap());
            }
        }
    }
    out
}

fn count(c: &mut Connection, table: &str) -> i64 {
    let rs = c.query(&format!("SELECT COUNT(*) FROM {table}")).unwrap();
    match rs.rows[0][0] {
        Value::Int(n) => n,
        ref v => panic!("unexpected count {v:?}"),
    }
}

fn show_ro(c: &mut Connection) -> String {
    let rs = c.query("SHOW transaction_read_only").unwrap();
    match &rs.rows[0][0] {
        Value::Text(s) => s.clone(),
        v => panic!("unexpected {v:?}"),
    }
}

fn assert_rejected(c: &mut Connection, sql: &str, verb: &str) {
    let err = c.exec(sql).expect_err(sql);
    assert_eq!(err.status, EngineStatus::ErrTxn, "{sql}: {err}");
    assert!(
        err.message.contains("read-only") && err.message.contains(verb),
        "{sql}: unexpected message {}",
        err.message
    );
}

/// The shared live-writer scenario, run against any backend URL.
fn live_writer_scenario(url: &str) {
    let mut w = Connection::open(url).unwrap();
    w.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    w.exec("INSERT INTO t VALUES (1, 'a')").unwrap();
    w.exec("INSERT INTO t VALUES (2, 'b')").unwrap();

    // The writer holds an open write transaction (the write lane) with a pending
    // row while the reader opens and queries: a reader that took the lane or the
    // fence would deadlock here (same thread), and the pending row is invisible.
    w.exec("BEGIN").unwrap();
    w.exec("INSERT INTO t VALUES (3, 'pending')").unwrap();

    let ro_url = if url.contains('?') {
        format!("{url}&mode=ro")
    } else {
        format!("{url}?mode=ro")
    };
    let mut r = Connection::open(&ro_url).unwrap();
    assert!(r.is_read_only());
    assert!(!w.is_read_only());
    assert_eq!(show_ro(&mut r), "on");
    assert_eq!(show_ro(&mut w), "off");
    assert_eq!(count(&mut r, "t"), 2, "only durable commits are visible");
    let at_open = r.committed_lsn();

    // The writer is not fenced: its in-flight transaction commits, and later
    // autocommits succeed.
    w.exec("COMMIT").unwrap();
    w.exec("INSERT INTO t VALUES (4, 'd')").unwrap();
    // The writer's durable lease is intact (a fence take-over would fail this).
    Database::open(url).unwrap().renew_lease().unwrap();

    // The reader is a fixed snapshot at open time: post-open commits are not
    // visible, and its committed LSN never advances.
    assert_eq!(count(&mut r, "t"), 2);
    assert_eq!(r.committed_lsn(), at_open);
    // Reads work across the relational surface (catalog, filters, aggregates).
    assert_eq!(r.catalog().len(), 1);
    let rs = r.query("SELECT body FROM t WHERE id = 2").unwrap();
    assert_eq!(rs.rows, vec![vec![Value::Text("b".into())]]);
    // A read-only transaction is fine.
    r.exec("BEGIN").unwrap();
    assert_eq!(count(&mut r, "t"), 2);
    r.exec("COMMIT").unwrap();

    // Every write is rejected with a clear error.
    assert_rejected(&mut r, "INSERT INTO t VALUES (9, 'x')", "INSERT");
    assert_rejected(&mut r, "UPDATE t SET body = 'x'", "UPDATE");
    assert_rejected(&mut r, "DELETE FROM t", "DELETE");
    assert_rejected(&mut r, "CREATE TABLE u (id INTEGER)", "CREATE TABLE");
    assert_rejected(&mut r, "DROP TABLE t", "DROP TABLE");
    assert_rejected(&mut r, "ALTER TABLE t ADD COLUMN z TEXT", "ALTER TABLE");
    assert_rejected(
        &mut r,
        "CREATE INDEX t_id ON t USING hnsw (id)",
        "CREATE INDEX",
    );
    // ...including inside an explicit transaction and via prepared statements.
    r.exec("BEGIN").unwrap();
    assert_rejected(&mut r, "INSERT INTO t VALUES (9, 'x')", "INSERT");
    r.exec("ROLLBACK").unwrap();
    {
        let mut st = r.prepare("INSERT INTO t VALUES (?, 'x')").unwrap();
        st.bind(1, Value::Int(10)).unwrap();
        let err = st.execute().unwrap_err();
        assert_eq!(err.status, EngineStatus::ErrTxn);
    }
    let err = r.branch("nope").err().expect("branch create rejected");
    assert_eq!(err.status, EngineStatus::ErrTxn);
    assert!(err.message.contains("read-only"));
    assert!(r.create_branch("nope").is_err());
    assert!(r.list_branches().is_ok(), "reflection is a read");

    // A fresh read-only open (the refresh path) sees the newer commits.
    let mut r2 = Connection::open_read_only(url).unwrap();
    assert_eq!(count(&mut r2, "t"), 4);
    assert_eq!(count(&mut w, "t"), 4);
}

#[test]
fn file_read_only_beside_live_writer() {
    let p = db_path();
    live_writer_scenario(&format!("file://{}", p.display()));
}

#[test]
fn gs_read_only_beside_live_writer() {
    object_root();
    live_writer_scenario(&format!("gs://ro-bucket/live-{}", uniq()));
}

#[test]
fn file_read_only_open_leaves_durable_bytes_untouched() {
    let p = db_path();
    let url = format!("file://{}", p.display());
    {
        let mut w = Connection::open(&url).unwrap();
        w.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
        w.exec("INSERT INTO t VALUES (1)").unwrap();
    }
    // Simulate a live writer's in-flight (torn) trailing frame. A writable open
    // heals it by truncating; a read-only open must leave it exactly as is and
    // stop recovery at the last good frame.
    let mut bytes = std::fs::read(&p).unwrap();
    bytes.extend_from_slice(&[0x40, 0, 0, 0, 1, 2, 3]);
    std::fs::write(&p, &bytes).unwrap();

    {
        let mut r = Connection::open(&format!("{url}?mode=ro")).unwrap();
        assert_eq!(count(&mut r, "t"), 1);
        assert!(r.exec("INSERT INTO t VALUES (2)").is_err());
        assert_eq!(r.stats().storage.fsyncs, 0, "no durable write was issued");
    }
    assert_eq!(
        std::fs::read(&p).unwrap(),
        bytes,
        "no fence frame, no header write, no torn-tail heal"
    );
}

#[test]
fn gs_read_only_open_makes_no_object_writes() {
    let root = object_root();
    let db = format!("quiet-{}", uniq());
    let url = format!("gs://ro-quiet/{db}");
    let mut w = Connection::open(&url).unwrap();
    w.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    for i in 0..5 {
        w.exec(&format!("INSERT INTO t VALUES ({i}, 'v{i}')"))
            .unwrap();
    }
    let dir = root.join("ro-quiet");
    let before = snapshot_tree(&dir);
    {
        let mut r = Connection::open_read_only(&url).unwrap();
        assert_eq!(count(&mut r, "t"), 5);
        assert!(r.exec("DELETE FROM t").is_err());
    }
    assert_eq!(
        snapshot_tree(&dir),
        before,
        "a read-only open must not write the lease, log, layers, or pointers"
    );
    // And the writer keeps writing.
    w.exec("INSERT INTO t VALUES (99, 'after')").unwrap();
}

#[test]
fn read_only_open_of_a_missing_database_is_an_error_and_creates_nothing() {
    let p = db_path();
    let err = Connection::open(&format!("file://{}?mode=ro", p.display()))
        .err()
        .expect("missing file:// database rejected");
    assert!(err.message.contains("no database"), "{}", err.message);
    assert!(!p.exists(), "read-only open must not create the file");

    object_root();
    let err = Connection::open_read_only(&format!("gs://ro-missing/none-{}", uniq()))
        .err()
        .expect("missing gs:// database rejected");
    assert!(err.message.contains("no database"), "{}", err.message);
}

#[test]
fn read_only_does_not_alias_the_in_process_writer() {
    // In one process a writable open shares the registry `Database`; a read-only
    // open must get its own private snapshot that cannot write through it — and a
    // later writable open must still share the writer, not the snapshot.
    let p = db_path();
    let url = format!("file://{}", p.display());
    let mut w = Connection::open(&url).unwrap();
    w.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    let mut r = Connection::open(&format!("{url}?mode=ro")).unwrap();
    assert!(r.exec("INSERT INTO t VALUES (1)").is_err());
    let mut w2 = Connection::open(&url).unwrap();
    assert!(!w2.is_read_only());
    w2.exec("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(count(&mut w, "t"), 1, "w2 shares the writer database");
    assert_eq!(count(&mut r, "t"), 0, "the snapshot is private and fixed");
    // An explicit `mode=rw` is the default writable open.
    let w3 = Connection::open(&format!("{url}?mode=rw")).unwrap();
    assert!(!w3.is_read_only());
}

#[test]
fn bad_mode_and_read_only_branch_are_rejected() {
    let p = db_path();
    let url = format!("file://{}", p.display());
    let _w = Connection::open(&url).unwrap();
    let err = Connection::open(&format!("{url}?mode=rwc")).err().unwrap();
    assert_eq!(err.status, EngineStatus::ErrMisuse);
    let err = Connection::open_branch(&format!("{url}?mode=ro"), engine::BranchId(1))
        .err()
        .unwrap();
    assert!(err.message.contains("read-only"), "{}", err.message);
    let err = Connection::open_read_only(&format!("{url}#branch=1"))
        .err()
        .unwrap();
    assert!(err.message.contains("branch"), "{}", err.message);
}

#[test]
fn read_only_database_has_no_lease() {
    let p = db_path();
    let url = format!("file://{}", p.display());
    drop(Connection::open(&url).unwrap());
    let db = Database::open_read_only(&url).unwrap();
    assert!(db.is_read_only());
    assert!(db.renew_lease().is_err());
}

/// A writer on another thread commits two-row transactions continuously while
/// read-only snapshots open and query: every snapshot must see whole
/// transactions only (an even count), never a torn or half-replayed commit, and
/// the writer must never fail (it is never fenced).
fn concurrent_snapshot_consistency(url: &str) {
    let mut w = Connection::open(url).unwrap();
    w.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    drop(w);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let url = url.to_string();
        let stop = stop.clone();
        std::thread::spawn(move || {
            let mut w = Connection::open(&url).unwrap();
            let mut i = 0i64;
            while !stop.load(Ordering::Relaxed) && i < 400 {
                w.exec("BEGIN").unwrap();
                w.exec(&format!("INSERT INTO t VALUES ({})", 2 * i))
                    .unwrap();
                w.exec(&format!("INSERT INTO t VALUES ({})", 2 * i + 1))
                    .unwrap();
                w.exec("COMMIT").unwrap();
                i += 1;
            }
            i
        })
    };
    let mut last = 0;
    let mut reads = 0;
    // At least 25 snapshots, and keep going until one overlaps live commits.
    while reads < 25 || (last == 0 && reads < 100_000) {
        reads += 1;
        let mut r = Connection::open_read_only(url).unwrap();
        let n = count(&mut r, "t");
        assert_eq!(n % 2, 0, "snapshot saw a partial transaction ({n} rows)");
        assert!(n >= last, "snapshots never go backwards");
        last = n;
    }
    stop.store(true, Ordering::Relaxed);
    let commits = writer.join().expect("writer never fenced or failed");
    let mut r = Connection::open_read_only(url).unwrap();
    assert_eq!(count(&mut r, "t"), 2 * commits);
}

#[test]
fn file_concurrent_snapshots_are_consistent() {
    let p = db_path();
    concurrent_snapshot_consistency(&format!("file://{}", p.display()));
}

#[test]
fn gs_concurrent_snapshots_are_consistent() {
    object_root();
    concurrent_snapshot_consistency(&format!("gs://ro-conc/db-{}", uniq()));
}

#[test]
fn read_only_snapshot_serves_vector_search() {
    let p = db_path();
    let url = format!("file://{}", p.display());
    let mut w = Connection::open(&url).unwrap();
    w.exec("CREATE TABLE docs (id INTEGER PRIMARY KEY, emb vector(2))")
        .unwrap();
    w.exec("CREATE INDEX docs_emb ON docs USING hnsw (emb vector_l2_ops)")
        .unwrap();
    for (i, v) in [(1, "[0,0]"), (2, "[5,5]"), (3, "[1,1]")] {
        w.exec(&format!("INSERT INTO docs VALUES ({i}, '{v}')"))
            .unwrap();
    }
    let mut r = Connection::open_read_only(&url).unwrap();
    let rs = r
        .query("SELECT id FROM docs ORDER BY emb <-> '[0.9,0.9]' LIMIT 1")
        .unwrap();
    assert_eq!(rs.rows, vec![vec![Value::Int(3)]]);
}
