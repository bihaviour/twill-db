//! #139 — physical erasure & history retention, end to end through the engine:
//! a `DELETE`, an `UPDATE` overwriting a personal field, and a dropped column
//! all become unrecoverable from every stored artifact once a purge passes them;
//! live data, later history, reopen, branches and vector indexes stay correct.

use engine::{Connection, EngineStatus, ExpiredBranches, PurgeHorizon, PurgeOptions, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Once;

fn file_url(tag: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let dir: PathBuf =
        std::env::temp_dir().join(format!("twill-eng-erase-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    format!("file://{}", dir.join("app.db").display())
}

fn s3_url(tag: &str) -> String {
    static ROOT: Once = Once::new();
    ROOT.call_once(|| {
        let root = std::env::temp_dir().join(format!("twill-eng-erase-s3-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::env::set_var("TWILL_OBJECT_ROOT", &root);
    });
    static N: AtomicU64 = AtomicU64::new(0);
    format!("s3://erasure/{tag}-{}", N.fetch_add(1, Ordering::Relaxed))
}

fn stored(db: &Connection, needle: &str) -> bool {
    let scan = db.verify_erased(needle.as_bytes()).unwrap();
    assert!(
        scan.artifacts_scanned > 0,
        "the scan must look at something"
    );
    !scan.matches.is_empty()
}

fn rows(db: &mut Connection, sql: &str) -> Vec<Vec<String>> {
    db.query(sql)
        .unwrap()
        .rows
        .iter()
        .map(|r| r.iter().map(|v| v.render().unwrap_or_default()).collect())
        .collect()
}

fn head() -> PurgeOptions {
    PurgeOptions::new(PurgeHorizon::Head)
}

/// Seed personal data, then delete / overwrite / drop parts of it.
fn seed(db: &mut Connection) {
    db.exec("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, ssn TEXT)")
        .unwrap();
    db.exec(
        "INSERT INTO users VALUES (1,'alice@example.com','111-11-1111'), \
         (2,'bob@example.com','222-22-2222'), (3,'carol@example.com','333-33-3333')",
    )
    .unwrap();
    db.exec("DELETE FROM users WHERE id = 1").unwrap(); // erase request
    db.exec("UPDATE users SET email = 'bob@new.example' WHERE id = 2")
        .unwrap(); // overwritten personal field
    db.exec("ALTER TABLE users DROP COLUMN ssn").unwrap(); // dropped column
}

fn assert_erased_and_intact(db: &mut Connection) {
    for gone in [
        "alice@example.com",
        "bob@example.com",
        "111-11-1111",
        "222-22-2222",
        "333-33-3333",
    ] {
        assert!(!stored(db, gone), "{gone} is still stored after purge");
    }
    assert!(stored(db, "bob@new.example"));
    assert!(stored(db, "carol@example.com"));
    assert_eq!(
        rows(db, "SELECT id, email FROM users ORDER BY id"),
        vec![vec!["2", "bob@new.example"], vec!["3", "carol@example.com"]]
    );
}

fn erase_now_scenario(url: &str) {
    let mut db = Connection::open(url).unwrap();
    seed(&mut db);
    assert!(
        stored(&db, "alice@example.com"),
        "a DELETE alone erases nothing"
    );
    assert!(stored(&db, "111-11-1111"), "nor does DROP COLUMN");

    let report = db.purge_history(head()).unwrap();
    assert!(report.purged, "{report:?}");
    assert_eq!(report.horizon_lsn, report.committed_lsn);
    assert_eq!(db.history_floor().unwrap(), report.horizon_lsn);
    assert_erased_and_intact(&mut db);

    // Writes continue, and the purged database reopens to the same state.
    db.exec("INSERT INTO users VALUES (4,'dave@example.com')")
        .unwrap();
    db.exec("UPDATE users SET email = 'carol@new.example' WHERE id = 3")
        .unwrap();
    drop(db);
    let mut db = Connection::open(url).unwrap();
    assert_eq!(
        rows(&mut db, "SELECT id, email FROM users ORDER BY id"),
        vec![
            vec!["2", "bob@new.example"],
            vec!["3", "carol@new.example"],
            vec!["4", "dave@example.com"]
        ]
    );
    // The overwrite after the horizon is still in the retention window...
    assert!(stored(&db, "carol@example.com"));
    // ...until the next purge passes it.
    db.purge_history(head()).unwrap();
    assert!(!stored(&db, "carol@example.com"));
    assert!(!stored(&db, "alice@example.com"));
    // New rows keep unique ids and constraints still hold after the rewrite.
    db.exec("INSERT INTO users VALUES (5,'erin@example.com')")
        .unwrap();
    let dup = db
        .exec("INSERT INTO users VALUES (2,'x@example.com')")
        .unwrap_err();
    assert_eq!(dup.status, EngineStatus::ErrConstraint);
}

#[test]
fn erase_now_on_file() {
    erase_now_scenario(&file_url("now"));
}

#[test]
fn erase_now_on_object_storage() {
    erase_now_scenario(&s3_url("now"));
}

#[test]
fn retention_period_erases_only_aged_history() {
    for url in [file_url("ret"), s3_url("ret")] {
        let day = 24 * 3600 * 1000u64;
        let t0 = 1_700_000_000_000u64;
        let at = |ms: u64| PurgeOptions {
            horizon: PurgeHorizon::Retention { keep_ms: 30 * day },
            expired_branches: ExpiredBranches::Refuse,
            now_unix_ms: Some(ms),
        };
        let mut db = Connection::open(&url).unwrap();
        db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        db.exec("INSERT INTO t VALUES (1,'old-secret')").unwrap();
        db.exec("DELETE FROM t WHERE id = 1").unwrap();

        // Day 0: the first run only records the clock; nothing is 30 days old.
        let r = db.purge_history(at(t0)).unwrap();
        assert!(!r.purged && r.mark.is_some(), "{r:?}");
        db.exec("INSERT INTO t VALUES (2,'young-secret')").unwrap();
        db.exec("DELETE FROM t WHERE id = 2").unwrap();

        // Day 10: still nothing aged past 30 days.
        assert!(!db.purge_history(at(t0 + 10 * day)).unwrap().purged);
        assert!(stored(&db, "old-secret"));

        // Day 31: the day-0 mark aged out — history up to it is erased, the
        // deletion made after it (within the window) is still stored.
        let r = db.purge_history(at(t0 + 31 * day)).unwrap();
        assert!(r.purged, "{r:?}");
        assert!(!stored(&db, "old-secret"));
        assert!(stored(&db, "young-secret"));

        // Day 42: the day-10 mark aged out too.
        assert!(db.purge_history(at(t0 + 42 * day)).unwrap().purged);
        assert!(!stored(&db, "young-secret"));
        assert_eq!(rows(&mut db, "SELECT count(*) FROM t"), vec![vec!["0"]]);
    }
}

#[test]
fn expired_branches_are_refused_or_dropped_never_left_reading_erased_history() {
    let url = file_url("branch");
    let mut db = Connection::open(&url).unwrap();
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    db.exec("INSERT INTO t VALUES (1,'branch-era-secret')")
        .unwrap();
    let old = db.create_branch("old").unwrap();
    db.exec("DELETE FROM t WHERE id = 1").unwrap();

    let err = db.purge_history(head()).unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrMisuse, "{}", err.message);
    assert!(
        stored(&db, "branch-era-secret"),
        "a refused purge erases nothing"
    );

    // An open expired branch is never deleted from under its handle.
    let open = Connection::open_branch(&url, old).unwrap();
    let mut drop_opts = head();
    drop_opts.expired_branches = ExpiredBranches::Drop;
    assert!(db.purge_history(drop_opts).is_err());
    drop(open);

    let r = db.purge_history(drop_opts).unwrap();
    assert_eq!(r.branches_dropped, vec![old.0]);
    assert!(
        !stored(&db, "branch-era-secret"),
        "not even via the branch overlay"
    );
    assert!(
        Connection::open_branch(&url, old).is_err(),
        "the branch is gone"
    );
    assert!(db.list_branches().unwrap().is_empty());

    // A branch forked at-or-above the horizon survives and keeps working.
    db.exec("INSERT INTO t VALUES (2,'fresh')").unwrap();
    let fresh = db.create_branch("fresh").unwrap();
    db.exec("INSERT INTO t VALUES (3,'later')").unwrap();
    let mut opts = PurgeOptions::new(PurgeHorizon::Lsn(r.horizon_lsn));
    opts.expired_branches = ExpiredBranches::Refuse;
    db.purge_history(opts).unwrap();
    let mut br = Connection::open_branch(&url, fresh).unwrap();
    assert_eq!(
        rows(&mut br, "SELECT id FROM t ORDER BY id"),
        vec![vec!["2"]]
    );
    br.exec("INSERT INTO t VALUES (9,'branch-write')").unwrap();

    // Purging from a branch handle is refused: the base governs erasure.
    assert_eq!(
        br.purge_history(head()).unwrap_err().status,
        EngineStatus::ErrMisuse
    );
}

#[test]
fn purge_refused_inside_a_transaction() {
    let mut db = Connection::open(&file_url("txn")).unwrap();
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    db.exec("BEGIN").unwrap();
    assert_eq!(
        db.purge_history(head()).unwrap_err().status,
        EngineStatus::ErrTxn
    );
    db.exec("ROLLBACK").unwrap();
}

fn f32_bytes(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|f| f.to_le_bytes()).collect()
}

#[test]
fn vector_index_pages_cannot_resurrect_erased_embeddings() {
    let secret = [1234.5f32, -987.25, 42.125];
    let needle = f32_bytes(&secret);
    for url in [file_url("vec"), s3_url("vec")] {
        let mut db = Connection::open(&url).unwrap();
        db.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, e vector(3))")
            .unwrap();
        db.exec("CREATE TABLE more (id INTEGER PRIMARY KEY, e vector(3))")
            .unwrap();
        let mut st = db.prepare("INSERT INTO items VALUES (?, ?)").unwrap();
        for (id, v) in [(1, secret.to_vec()), (2, vec![1.0, 0.0, 0.0])] {
            st.reset();
            st.bind(1, Value::Int(id)).unwrap();
            st.bind(2, Value::Vector(v)).unwrap();
            while st.step().unwrap() {}
        }
        drop(st);
        db.exec("DELETE FROM items WHERE id = 1").unwrap();
        // The index checkpoint pages capture the dead node's vector too.
        db.exec("CREATE INDEX items_e ON items USING hnsw (e) WITH (metric = 'l2')")
            .unwrap();
        assert!(!db.verify_erased(&needle).unwrap().matches.is_empty());

        db.purge_history(head()).unwrap();
        assert!(
            db.verify_erased(&needle).unwrap().matches.is_empty(),
            "{url}"
        );
        // This process still holds the dead version in memory; a later index
        // checkpoint must not copy it back out to storage.
        db.exec("CREATE INDEX more_e ON more USING hnsw (e) WITH (metric = 'l2')")
            .unwrap();
        db.exec("DROP INDEX items_e").unwrap();
        db.exec("CREATE INDEX items_e2 ON items USING hnsw (e) WITH (metric = 'l2')")
            .unwrap();
        assert!(
            db.verify_erased(&needle).unwrap().matches.is_empty(),
            "{url}"
        );
        let rs = rows(
            &mut db,
            "SELECT id FROM items ORDER BY e <-> [1,0,0] LIMIT 5",
        );
        assert_eq!(rs, vec![vec!["2"]]);
        drop(db);
        let mut db = Connection::open(&url).unwrap();
        assert_eq!(
            rows(
                &mut db,
                "SELECT id FROM items ORDER BY e <-> [1,0,0] LIMIT 5"
            ),
            vec![vec!["2"]]
        );
    }
}

#[test]
fn catalog_survives_purge_views_policies_renames_autoincrement() {
    let url = file_url("catalog");
    let mut db = Connection::open(&url).unwrap();
    db.exec("CREATE TABLE a (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT DEFAULT 'd', n INTEGER CHECK (n > 0))")
        .unwrap();
    db.exec("INSERT INTO a (v, n) VALUES ('x', 1), ('gone-secret', 2), ('y', 3)")
        .unwrap();
    db.exec("DELETE FROM a WHERE v = 'gone-secret'").unwrap();
    db.exec("ALTER TABLE a RENAME TO b").unwrap();
    db.exec("ALTER TABLE b ADD COLUMN w TEXT DEFAULT 'z'")
        .unwrap();
    db.exec("CREATE VIEW bv AS SELECT id, v FROM b WHERE n > 1")
        .unwrap();
    db.exec("CREATE TABLE sec (owner TEXT)").unwrap();
    db.exec("ALTER TABLE sec ENABLE ROW LEVEL SECURITY")
        .unwrap();
    db.exec("CREATE POLICY p ON sec FOR SELECT TO authenticated USING (owner = auth.uid())")
        .unwrap();
    db.exec("CREATE TABLE dropped (s TEXT)").unwrap();
    db.exec("INSERT INTO dropped VALUES ('dropped-table-secret')")
        .unwrap();
    db.exec("DROP TABLE dropped").unwrap();

    db.purge_history(head()).unwrap();
    assert!(!stored(&db, "gone-secret"));
    assert!(!stored(&db, "dropped-table-secret"));
    drop(db);

    let mut db = Connection::open(&url).unwrap();
    assert_eq!(
        rows(&mut db, "SELECT id, v, n, w FROM b ORDER BY id"),
        vec![vec!["1", "x", "1", "z"], vec!["3", "y", "3", "z"]]
    );
    assert_eq!(rows(&mut db, "SELECT id FROM bv"), vec![vec!["3"]]);
    assert_eq!(db.policies().len(), 1);
    assert!(db.rls_enabled("sec"));
    db.exec("INSERT INTO b (n) VALUES (5)").unwrap();
    assert_eq!(
        rows(&mut db, "SELECT id, v FROM b WHERE n = 5"),
        vec![vec!["4", "d"]],
        "autoincrement continues past the surviving rows; defaults still apply"
    );
    assert_eq!(
        db.exec("INSERT INTO b (n) VALUES (0)").unwrap_err().status,
        EngineStatus::ErrConstraint
    );
}

/// #139 × #133/#135/#136: the purge's base image keeps every catalog fact
/// written by later features — FK actions (AddForeignKey ops included), exact
/// NUMERIC typmods, DDL committed inside a transaction — so after a purge and a
/// reopen the FKs are still enforced, NUMERIC is still exact, and rows removed
/// by a cascade are erased like any other delete.
#[test]
fn purge_keeps_fk_numeric_and_txn_ddl_schema() {
    let url = file_url("fk-numeric");
    {
        let mut db = Connection::open(&url).unwrap();
        db.exec("BEGIN").unwrap();
        db.exec("CREATE TABLE inv (id INTEGER PRIMARY KEY, total NUMERIC(12,2))")
            .unwrap();
        db.exec("CREATE TABLE pay (id INTEGER PRIMARY KEY, inv_id INTEGER, note TEXT)")
            .unwrap();
        db.exec("COMMIT").unwrap();
        db.exec(
            "ALTER TABLE pay ADD CONSTRAINT pay_inv FOREIGN KEY (inv_id) \
             REFERENCES inv(id) ON DELETE CASCADE",
        )
        .unwrap();
        db.exec("INSERT INTO inv VALUES (1, 10.10), (2, 20.20)")
            .unwrap();
        db.exec("INSERT INTO pay VALUES (10, 1, 'pii-cascaded'), (20, 2, 'kept')")
            .unwrap();
        db.exec("DELETE FROM inv WHERE id = 1").unwrap(); // cascades to pay 10
        assert!(stored(&db, "pii-cascaded"));
        db.purge_history(head()).unwrap();
        assert!(!stored(&db, "pii-cascaded"));
    }
    let mut db = Connection::open(&url).unwrap();
    assert!(!stored(&db, "pii-cascaded"));
    assert_eq!(
        rows(&mut db, "SELECT sum(total) FROM inv"),
        vec![vec!["20.20".to_string()]]
    );
    let err = db
        .exec("INSERT INTO pay VALUES (30, 9, 'orphan')")
        .unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrConstraint);
    db.exec("DELETE FROM inv WHERE id = 2").unwrap();
    assert!(
        rows(&mut db, "SELECT id FROM pay").is_empty(),
        "cascade still active"
    );
}

/// #139 × #142: a read-only snapshot open (`?mode=ro`) of a purged database
/// replays the base image on both backends, sees the live rows, and cannot
/// purge (it holds no fence).
#[test]
fn read_only_open_of_a_purged_database() {
    for url in [file_url("ro"), s3_url("ro")] {
        let mut db = Connection::open(&url).unwrap();
        seed(&mut db);
        db.purge_history(head()).unwrap();
        db.exec("INSERT INTO users VALUES (4, 'dave@example.com')")
            .unwrap();
        let mut ro = Connection::open(&format!("{url}?mode=ro")).unwrap();
        assert_eq!(
            rows(&mut ro, "SELECT id, email FROM users ORDER BY id"),
            vec![
                vec!["2".to_string(), "bob@new.example".to_string()],
                vec!["3".to_string(), "carol@example.com".to_string()],
                vec!["4".to_string(), "dave@example.com".to_string()],
            ],
            "{url}"
        );
        assert!(ro.purge_history(head()).is_err(), "{url}");
    }
}
