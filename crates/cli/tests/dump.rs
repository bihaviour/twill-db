//! Logical backup & restore (#140): `twilldb dump` / `twilldb restore` /
//! `twilldb db checksum`, driven through `manage::run` against temp `file://`
//! and object-store databases.
//!
//! Covered: a round trip over a schema exercising every storage class and
//! catalog feature (exact NUMERIC, floats incl. NaN/±Infinity, UTF-8 text,
//! bytea, vector + HNSW, composite PK / UNIQUE, CHECK, DEFAULT, AUTOINCREMENT,
//! FK actions + an FK cycle + a self-reference, views on views, RLS + policies,
//! a reserved-word table name); object-store dump + restore; a dump taken while
//! a writer keeps committing (one snapshot, the writer never fenced); a failed
//! restore leaving the target empty; autoincrement continuity; `--verify`.
//!
//! Real PostgreSQL: `pg_round_trip_into_stock_postgres` runs when
//! `TWILLDB_TEST_PG=postgres://user@host:port/db` (trust auth, a scratch db the
//! test may fill) and `psql` are available; it is skipped otherwise.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use twilldb_cli::manage;

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "twilldb-dump-{tag}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn url(dir: &Path, name: &str) -> String {
    format!("file://{}", dir.join(name).display())
}

fn args(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|s| s.to_string()).collect()
}

fn run(cmd: &str, parts: &[&str]) -> Result<String, String> {
    manage::run(cmd, &args(parts))
}

fn exec_all(url: &str, stmts: &[&str]) {
    let mut c = engine::Connection::open(url).unwrap();
    for s in stmts {
        c.exec(s).unwrap_or_else(|e| panic!("{s}: {e}"));
    }
}

/// A schema touching every storage class and catalog feature a dump carries.
const FULL_SCHEMA: &[&str] = &[
    "CREATE TABLE accounts (id integer PRIMARY KEY AUTOINCREMENT, owner text NOT NULL UNIQUE, \
     balance numeric(14,2) NOT NULL DEFAULT 0, ratio float8, CHECK (balance >= 0))",
    "CREATE TABLE ledger (account_id integer REFERENCES accounts(id) ON DELETE CASCADE, \
     seq integer, amount numeric, memo text, receipt bytea, PRIMARY KEY (account_id, seq), \
     UNIQUE (account_id, memo))",
    "CREATE TABLE \"order\" (id integer PRIMARY KEY, parent integer REFERENCES \"order\"(id) ON DELETE SET NULL)",
    // An FK cycle: a -> b and b -> a (b's FK is added after both exist).
    "CREATE TABLE cyc_a (id integer PRIMARY KEY, b_id integer)",
    "CREATE TABLE cyc_b (id integer PRIMARY KEY, a_id integer REFERENCES cyc_a(id))",
    "ALTER TABLE cyc_a ADD CONSTRAINT cyc_a_b FOREIGN KEY (b_id) REFERENCES cyc_b (id)",
    "CREATE TABLE docs (id integer PRIMARY KEY, emb vector(3), body text)",
    // #137 native date/time, incl. a non-UTC timestamptz input and a negative interval.
    "CREATE TABLE events (id integer PRIMARY KEY, d date, t time, ts timestamp, tz timestamptz, iv interval)",
    "INSERT INTO events VALUES (1, '2026-12-06', '23:59:59.999999', '2026-12-06 10:00:00.5', \
     '2026-12-06 10:00:00.123+05:30', '1 year 2 mons 3 days 04:05:06.7'), \
     (2, '1999-01-01', '00:00:00', '2000-02-29 00:00:00', '1970-01-01 00:00:00+00', '-3 days -00:00:01'), \
     (3, NULL, NULL, NULL, NULL, NULL), \
     (4, 'infinity', NULL, 'infinity', '-infinity', NULL), \
     (5, '-infinity', NULL, '-infinity', 'infinity', NULL)",
    // #134 B-tree indexes: plain, unique + partial, expression.
    "CREATE INDEX events_tz ON events (tz)",
    "CREATE UNIQUE INDEX accounts_owner_ratio ON accounts (owner, ratio) WHERE ratio IS NOT NULL",
    "CREATE INDEX ledger_memo_lower ON ledger (lower(memo))",
    "CREATE INDEX docs_emb ON docs USING hnsw (emb) WITH (m = 8, ef_construction = 64, metric = 'l2')",
    "INSERT INTO accounts (owner, balance, ratio) VALUES ('alice', 1234567890.12, 0.1), \
     ('bob''s', 0, 'NaN'::float8), ('carol', 5, 'Infinity'::float8), ('dave', 7, '-Infinity'::float8), \
     ('eve', 1, 1e300), ('frank', 2, NULL)",
    "INSERT INTO ledger VALUES (1, 1, 99999999999999999999.000001, 'héllo; ünïcode ✓', '\\x00ff10'::bytea), \
     (1, 2, -0.5, 'back\\slash', NULL), (2, 1, 0, NULL, '\\x'::bytea)",
    "INSERT INTO \"order\" VALUES (1, NULL), (2, 1), (3, 2)",
    "INSERT INTO cyc_a VALUES (1, NULL)",
    "INSERT INTO cyc_b VALUES (10, 1)",
    "UPDATE cyc_a SET b_id = 10 WHERE id = 1",
    "INSERT INTO docs VALUES (1, '[1,0.5,-2]', 'x'), (2, '[0.1,0.2,0.3]', NULL)",
    // A deleted top id: autoincrement continues from the restored max.
    "INSERT INTO accounts (owner) VALUES ('gone')",
    "DELETE FROM accounts WHERE owner = 'gone'",
    "CREATE VIEW rich AS SELECT owner, balance FROM accounts WHERE balance > 100",
    "CREATE VIEW rich_names AS SELECT owner FROM rich",
    "ALTER TABLE accounts ENABLE ROW LEVEL SECURITY",
    "CREATE POLICY own_read ON accounts FOR SELECT TO authenticated USING (owner = auth.uid())",
    "CREATE POLICY own_write ON accounts FOR UPDATE TO authenticated USING (owner = auth.uid()) \
     WITH CHECK (balance >= 0)",
];

fn checksum(url: &str) -> String {
    run("db", &["checksum", url]).unwrap()
}

#[test]
fn round_trip_restores_every_type_and_feature() {
    let dir = scratch("full");
    let (src, dst) = (url(&dir, "src.db"), url(&dir, "dst.db"));
    exec_all(&src, FULL_SCHEMA);

    let out = dir.join("app.sql");
    let msg = run("dump", &[&src, "--out", out.to_str().unwrap()]).unwrap();
    assert!(msg.contains("7 table(s)"), "{msg}");
    let sql = fs::read_to_string(&out).unwrap();
    assert!(
        sql.contains("snapshot_lsn="),
        "header carries the snapshot LSN"
    );
    assert!(
        sql.contains("99999999999999999999.000001"),
        "NUMERIC dumped exactly"
    );
    // timestamptz carries an explicit offset (UTC) so a restore is zone-independent.
    assert!(sql.contains("SET TIME ZONE 'UTC';"));
    assert!(
        sql.contains("'2026-12-06 04:30:00.123+00'::timestamptz"),
        "timestamptz dumped as a UTC instant"
    );
    assert!(sql.contains("'-3 days -00:00:01'::interval"));
    assert!(sql.contains("'-infinity'::timestamptz") && sql.contains("'infinity'::date"));

    let report = run("restore", &[&dst, out.to_str().unwrap()]).unwrap();
    assert!(
        report.contains("verified 7 table(s), 21 row(s)"),
        "{report}"
    );
    assert_eq!(checksum(&src), checksum(&dst));

    // Schema, views, indexes, policies and the RLS switch all came back.
    let s = engine::Connection::open_read_only(&src).unwrap();
    let mut d = engine::Connection::open(&dst).unwrap();
    assert_eq!(
        run("schema", &["dump", &src]).unwrap(),
        run("schema", &["dump", &dst]).unwrap()
    );
    let views = |c: &engine::Connection| c.views().into_iter().map(|v| v.sql).collect::<Vec<_>>();
    assert_eq!(views(&s), views(&d));
    let ix = d.vector_indexes();
    assert_eq!((ix.len(), ix[0].metric, ix[0].m), (1, "l2", 8));
    let defs = |c: &engine::Connection| {
        c.indexes()
            .into_iter()
            .map(|i| (i.name, i.definition))
            .collect::<Vec<_>>()
    };
    assert_eq!(defs(&s), defs(&d), "B-tree + HNSW index definitions");
    assert!(defs(&d).iter().any(|(n, _)| n == "ledger_memo_lower"));
    let pols = |c: &engine::Connection| {
        c.policies()
            .into_iter()
            .map(|p| (p.name, p.command, p.roles, p.using, p.check))
            .collect::<Vec<_>>()
    };
    assert_eq!(pols(&s), pols(&d));
    assert!(d.rls_enabled("accounts"));
    let cons = d.constraints();
    let acc = cons.iter().find(|c| c.table == "accounts").unwrap();
    assert_eq!(acc.autoincrement, vec!["id".to_string()]);
    assert_eq!(acc.checks.len(), 1);

    // Enforcement is live: the FK cycle, CHECK and composite UNIQUE hold.
    d.exec("SET twill.rls.bypass = on").unwrap();
    assert!(
        d.exec("DELETE FROM cyc_b WHERE id = 10").is_err(),
        "FK cycle enforced"
    );
    assert!(d
        .exec("INSERT INTO ledger VALUES (1, 9, 1, 'héllo; ünïcode ✓', NULL)")
        .is_err());
    // Autoincrement continuity: the next id follows the restored rows.
    let rs = d
        .query("INSERT INTO accounts (owner) VALUES ('zed') RETURNING id")
        .unwrap();
    assert_eq!(rs.rows[0][0], engine::Value::Int(7));
    // The KNN index answers over the restored vectors.
    let rs = d
        .query("SELECT id FROM docs ORDER BY emb <-> '[1,0.5,-2]' LIMIT 1")
        .unwrap();
    assert_eq!(rs.rows[0][0], engine::Value::Int(1));
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn object_store_dump_and_restore() {
    let dir = scratch("object");
    // Every object URL in this test binary resolves under one root.
    std::env::set_var("TWILL_OBJECT_ROOT", dir.join("objects"));
    let src = format!("gs://prod-{}/app", std::process::id());
    exec_all(&src, &FULL_SCHEMA[..2]);
    exec_all(&src, &["INSERT INTO accounts (owner) VALUES ('a'), ('b')"]);
    let backup = format!("gs://backups-{}/app/2026-12-06.sql", std::process::id());
    run("dump", &[&src, "--out", &backup]).unwrap();
    // Backups are immutable: a second dump to the same key is refused.
    let again = run("dump", &[&src, "--out", &backup]).unwrap_err();
    assert!(again.contains("already exists"), "{again}");
    let dst = format!("s3://restore-{}/drill", std::process::id());
    let report = run("restore", &[&dst, &backup]).unwrap();
    assert!(report.contains("verified 2 table(s), 2 row(s)"), "{report}");
    assert_eq!(checksum(&src), checksum(&dst));
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn dump_beside_a_live_writer_is_one_consistent_snapshot() {
    let dir = scratch("live");
    let db = url(&dir, "live.db");
    exec_all(
        &db,
        &[
            "CREATE TABLE entries (id integer PRIMARY KEY AUTOINCREMENT, amount integer)",
            "CREATE TABLE totals (k integer PRIMARY KEY, total integer, n integer)",
            "INSERT INTO totals VALUES (1, 0, 0)",
        ],
    );
    // The writer holds the lease for the whole test and keeps committing
    // transactions that touch BOTH tables; a torn dump would break the invariant.
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (db, stop) = (db.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut w = engine::Connection::open(&db).unwrap();
            let mut commits = 0u64;
            while !stop.load(Ordering::Relaxed) {
                w.exec("BEGIN").unwrap();
                w.exec("INSERT INTO entries (amount) VALUES (3)").unwrap();
                w.exec("UPDATE totals SET total = total + 3, n = n + 1 WHERE k = 1")
                    .unwrap();
                w.exec("COMMIT")
                    .expect("the writer is never fenced by a dump");
                commits += 1;
            }
            commits
        })
    };
    std::thread::sleep(std::time::Duration::from_millis(50));
    let mut lsns = Vec::new();
    for i in 0..3 {
        let out = dir.join(format!("d{i}.sql"));
        run("dump", &[&db, "--out", out.to_str().unwrap()]).unwrap();
        let sql = fs::read_to_string(&out).unwrap();
        lsns.push(
            sql.split("snapshot_lsn=")
                .nth(1)
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap()
                .to_string(),
        );
        // Restore and check the cross-table invariant at that snapshot.
        let target = url(&dir, &format!("r{i}.db"));
        run("restore", &[&target, out.to_str().unwrap()]).unwrap();
        let mut r = engine::Connection::open(&target).unwrap();
        let n = r
            .query("SELECT count(*), sum(amount) FROM entries")
            .unwrap();
        let t = r.query("SELECT n, total FROM totals").unwrap();
        assert_eq!(n.rows[0][0], t.rows[0][0], "row count matches the counter");
        if n.rows[0][0] != engine::Value::Int(0) {
            assert_eq!(n.rows[0][1], t.rows[0][1], "sum matches the running total");
        }
        std::thread::sleep(std::time::Duration::from_millis(30));
    }
    stop.store(true, Ordering::Relaxed);
    let commits = writer.join().unwrap();
    assert!(commits > 0);
    // The writer kept committing between dumps: later snapshots are newer.
    assert_ne!(lsns.first(), lsns.last(), "{lsns:?}");
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn failed_restore_leaves_the_target_empty() {
    let dir = scratch("fail");
    let (src, dst) = (url(&dir, "src.db"), url(&dir, "dst.db"));
    exec_all(&src, FULL_SCHEMA);
    let out = dir.join("d.sql");
    run("dump", &[&src, "--out", out.to_str().unwrap()]).unwrap();
    // Break the dump after the data loads: a duplicate primary key.
    let sql = fs::read_to_string(&out).unwrap();
    let broken = sql.replacen(
        "\nCOMMIT;",
        "\nINSERT INTO \"order\" (id, parent) VALUES (1, NULL);\nCOMMIT;",
        1,
    );
    let bad = dir.join("bad.sql");
    fs::write(&bad, broken).unwrap();
    let err = run("restore", &[&dst, bad.to_str().unwrap()]).unwrap_err();
    assert!(err.contains("rolled back"), "{err}");
    let c = engine::Connection::open(&dst).unwrap();
    assert!(c.catalog().is_empty(), "no table left behind");
    assert!(c.views().is_empty() && c.indexes().is_empty());
    // And once intact, the same target restores fine.
    run("restore", &[&dst, out.to_str().unwrap()]).unwrap();
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn restore_refuses_a_non_empty_target() {
    let dir = scratch("nonempty");
    let (src, dst) = (url(&dir, "src.db"), url(&dir, "dst.db"));
    exec_all(&src, &["CREATE TABLE t (id integer PRIMARY KEY)"]);
    exec_all(&dst, &["CREATE TABLE existing (id integer)"]);
    let out = dir.join("d.sql");
    run("dump", &[&src, "--out", out.to_str().unwrap()]).unwrap();
    let err = run("restore", &[&dst, out.to_str().unwrap()]).unwrap_err();
    assert!(err.contains("non-empty"), "{err}");
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn verify_flag_runs_a_restore_drill_and_stdout_is_plain_sql() {
    let dir = scratch("verify");
    let src = url(&dir, "src.db");
    exec_all(&src, FULL_SCHEMA);
    let out = dir.join("d.sql");
    let msg = run("dump", &[&src, "--out", out.to_str().unwrap(), "--verify"]).unwrap();
    assert!(msg.contains("verified: restored"), "{msg}");
    // Without --out the SQL itself is the output (pipe-able to gsutil / psql).
    let sql = run("dump", &[&src]).unwrap();
    assert!(sql.starts_with("-- Twill DB logical dump"));
    assert!(sql.trim_end().ends_with("-- end of dump"));
    // A postgres-target dump is refused by `restore` (it is psql's to load).
    let pg = dir.join("pg.sql");
    run(
        "dump",
        &[&src, "--target", "postgres", "--out", pg.to_str().unwrap()],
    )
    .unwrap();
    let err = run("restore", &[&url(&dir, "x.db"), pg.to_str().unwrap()]).unwrap_err();
    assert!(err.contains("psql"), "{err}");
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn dump_rejects_a_wire_url_and_unknown_target() {
    let e = run("dump", &["postgres://localhost:5433/app"]).unwrap_err();
    assert!(e.contains("read-only snapshot"), "{e}");
    let e = run("dump", &["file:///tmp/x.db", "--target", "oracle"]).unwrap_err();
    assert!(e.contains("--target"), "{e}");
}

/// The postgres-target dump loads into stock PostgreSQL via `psql`, and
/// `db checksum` computed over the wire from Postgres equals the source's.
/// Needs `TWILLDB_TEST_PG` (see the module docs); skipped otherwise.
#[test]
fn pg_round_trip_into_stock_postgres() {
    let Ok(pg) = std::env::var("TWILLDB_TEST_PG") else {
        eprintln!("skipped: set TWILLDB_TEST_PG=postgres://user@host:port/db to run");
        return;
    };
    let dir = scratch("pg");
    let src = url(&dir, "src.db");
    // pgvector is not assumed: everything but the vector table.
    let schema: Vec<&str> = FULL_SCHEMA
        .iter()
        .copied()
        .filter(|s| !s.contains("docs"))
        .collect();
    exec_all(&src, &schema);
    let out = dir.join("pg.sql");
    run(
        "dump",
        &[&src, "--target", "postgres", "--out", out.to_str().unwrap()],
    )
    .unwrap();
    let psql = std::process::Command::new("psql")
        .args([
            &pg,
            "-v",
            "ON_ERROR_STOP=1",
            "-q",
            "-f",
            out.to_str().unwrap(),
        ])
        .output()
        .expect("psql on PATH");
    assert!(
        psql.status.success(),
        "psql: {}",
        String::from_utf8_lossy(&psql.stderr)
    );
    assert_eq!(checksum(&src), checksum(&pg));
    // Identity continuity on Postgres.
    let next = std::process::Command::new("psql")
        .args([
            &pg,
            "-tAc",
            "INSERT INTO accounts (owner) VALUES ('zed') RETURNING id",
        ])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&next.stdout).lines().next(),
        Some("7")
    );
    fs::remove_dir_all(&dir).ok();
}
