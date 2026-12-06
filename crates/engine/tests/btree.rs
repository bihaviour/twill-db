//! #134 — secondary B-tree indexes: composite, unique, expression and partial
//! indexes; planner use for equality / range / IN / ORDER BY … LIMIT; index-
//! backed PRIMARY KEY / UNIQUE; WAL replay, copy-on-write branching and
//! transactional DDL; and the MVCC equivalence property (an index lookup returns
//! exactly what a full scan returns under the same snapshot).

use engine::{Connection, EngineStatus, ResultSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

fn db_path(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-btree-{tag}-{}-{n}.db", std::process::id()));
    let _ = fs::remove_file(&p);
    p
}

fn url(p: &Path) -> String {
    format!("file://{}", p.display())
}

fn open(p: &Path) -> Connection {
    Connection::open(&url(p)).unwrap()
}

fn rows(rs: &ResultSet) -> Vec<Vec<String>> {
    rs.rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| v.render().unwrap_or_else(|| "NULL".into()))
                .collect()
        })
        .collect()
}

fn q(db: &mut Connection, sql: &str) -> Vec<Vec<String>> {
    rows(&db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}")))
}

fn plan(db: &mut Connection, sql: &str) -> String {
    q(db, &format!("EXPLAIN {sql}"))[0][0].clone()
}

fn index_names(db: &Connection) -> Vec<String> {
    db.indexes().into_iter().map(|i| i.name).collect()
}

fn seed_people(db: &mut Connection, n: i64) {
    db.exec(
        "CREATE TABLE people (id INTEGER PRIMARY KEY, project_id INTEGER, name TEXT, age INTEGER)",
    )
    .unwrap();
    db.begin().unwrap();
    for i in 1..=n {
        db.exec(&format!(
            "INSERT INTO people VALUES ({i}, {}, 'Name{}', {})",
            i % 10,
            i % 37,
            i % 90
        ))
        .unwrap();
    }
    db.commit().unwrap();
}

#[test]
fn create_variants_and_drop() {
    let p = db_path("ddl");
    let mut db = open(&p);
    seed_people(&mut db, 50);
    db.exec("CREATE INDEX people_proj ON people (project_id)")
        .unwrap();
    db.exec("CREATE INDEX IF NOT EXISTS people_proj ON people (project_id)")
        .unwrap();
    let err = db
        .exec("CREATE INDEX people_proj ON people (age)")
        .unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrSql);
    db.exec("CREATE INDEX people_proj_age ON people USING btree (project_id, age DESC)")
        .unwrap();
    db.exec("CREATE UNIQUE INDEX people_lname ON people ((lower(name)), id)")
        .unwrap();
    // Unnamed (Postgres-style default name) and partial.
    db.exec("CREATE INDEX ON people (age) WHERE age > 18")
        .unwrap();
    let names = index_names(&db);
    assert_eq!(
        names,
        [
            "people_age_idx",
            "people_lname",
            "people_pkey",
            "people_proj",
            "people_proj_age"
        ]
    );
    let defs: Vec<String> = db.indexes().into_iter().map(|i| i.definition).collect();
    assert!(
        defs.contains(
            &"CREATE INDEX people_age_idx ON people USING btree (age) WHERE (age > 18)".to_string()
        ),
        "{defs:?}"
    );
    assert!(
        defs.contains(
            &"CREATE UNIQUE INDEX people_lname ON people USING btree ((lower(name)), id)"
                .to_string()
        ),
        "{defs:?}"
    );
    assert!(
        defs.contains(
            &"CREATE INDEX people_proj_age ON people USING btree (project_id, age DESC)"
                .to_string()
        ),
        "{defs:?}"
    );

    // Bad definitions.
    for bad in [
        "CREATE INDEX x ON people (nope)",
        "CREATE INDEX x ON nope (id)",
        "CREATE INDEX x ON people ((random()))",
        "CREATE INDEX x ON people USING gist (id)",
        "CREATE UNIQUE INDEX x ON people USING hnsw (id)",
    ] {
        assert_eq!(
            db.exec(bad).unwrap_err().status,
            EngineStatus::ErrSql,
            "{bad}"
        );
    }

    // The PK's backing index cannot be dropped on its own.
    let err = db.exec("DROP INDEX people_pkey").unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrSql);
    db.exec("DROP INDEX people_proj").unwrap();
    db.exec("DROP INDEX IF EXISTS people_proj").unwrap();
    assert_eq!(
        db.exec("DROP INDEX people_proj").unwrap_err().status,
        EngineStatus::ErrSql
    );
    assert!(!index_names(&db).contains(&"people_proj".to_string()));
    let _ = fs::remove_file(&p);
}

#[test]
fn planner_uses_indexes_and_explain_shows_it() {
    let p = db_path("plan");
    let mut db = open(&p);
    seed_people(&mut db, 400);
    db.exec("CREATE INDEX people_proj_age ON people (project_id, age)")
        .unwrap();
    db.exec("CREATE INDEX people_lname ON people ((lower(name)))")
        .unwrap();
    db.exec("CREATE INDEX people_age ON people (age) WHERE age >= 18")
        .unwrap();

    let cases = [
        ("SELECT id FROM people WHERE id = 7", "people_pkey"),
        (
            "SELECT id FROM people WHERE project_id = 3",
            "people_proj_age",
        ),
        (
            "SELECT id FROM people WHERE project_id = 3 AND age > 40",
            "people_proj_age",
        ),
        (
            "SELECT id FROM people WHERE project_id IN (1, 2)",
            "people_proj_age",
        ),
        (
            "SELECT id FROM people WHERE lower(name) = 'name5'",
            "people_lname",
        ),
        (
            "SELECT id FROM people WHERE id BETWEEN 10 AND 20",
            "people_pkey",
        ),
        (
            "SELECT id FROM people ORDER BY id DESC LIMIT 5",
            "people_pkey",
        ),
        (
            "SELECT id FROM people WHERE project_id = 2 ORDER BY age LIMIT 3",
            "people_proj_age",
        ),
        (
            "SELECT id FROM people WHERE age >= 18 AND age = 30",
            "people_age",
        ),
        (
            "UPDATE people SET name = 'x' WHERE project_id = 4",
            "people_proj_age",
        ),
        ("DELETE FROM people WHERE id = 9", "people_pkey"),
    ];
    for (sql, ix) in cases {
        let pl = plan(&mut db, sql);
        assert!(
            pl.contains(&format!("Index Scan using {ix}")),
            "{sql}: {pl}"
        );
    }
    // No usable index → sequential scan; partial index not used without its predicate.
    assert!(plan(&mut db, "SELECT id FROM people WHERE name = 'Name1'").contains("Seq Scan"));
    assert!(plan(&mut db, "SELECT id FROM people WHERE age = 30").contains("Seq Scan"));
    assert!(plan(&mut db, "SELECT id FROM people ORDER BY age LIMIT 3").contains("Seq Scan"));
    assert!(plan(&mut db, "SELECT id FROM people WHERE id = 7").contains("people_pkey"));

    // Results agree with the full-scan form.
    assert_eq!(
        q(
            &mut db,
            "SELECT id FROM people WHERE project_id = 2 ORDER BY age LIMIT 3"
        ),
        q(
            &mut db,
            "SELECT id FROM people WHERE NOT NOT (project_id = 2) ORDER BY age + 0 LIMIT 3"
        ),
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT id FROM people ORDER BY id DESC LIMIT 2 OFFSET 1"
        ),
        [["399"], ["398"]]
    );
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM people WHERE project_id = 3"),
        [["40"]]
    );
    let _ = fs::remove_file(&p);
}

#[test]
fn unique_indexes_enforce_including_expressions() {
    let p = db_path("unique");
    let mut db = open(&p);
    db.exec("CREATE TABLE tags (id INTEGER PRIMARY KEY, org INTEGER, name TEXT, archived INTEGER)")
        .unwrap();
    db.exec("INSERT INTO tags VALUES (1, 1, 'Red', 0), (2, 1, 'red', 0)")
        .unwrap();
    // Existing duplicates block the unique build (23505-class error).
    let err = db
        .exec("CREATE UNIQUE INDEX tags_org_lname ON tags (org, (lower(name)))")
        .unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrConstraint);
    assert!(err.message.starts_with("UNIQUE constraint failed"));
    db.exec("DELETE FROM tags WHERE id = 2").unwrap();
    db.exec("CREATE UNIQUE INDEX tags_org_lname ON tags (org, (lower(name))) WHERE archived = 0")
        .unwrap();

    let err = db
        .exec("INSERT INTO tags VALUES (3, 1, 'RED', 0)")
        .unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrConstraint);
    assert!(err.message.starts_with("UNIQUE constraint failed"));
    // Another org, an archived row (outside the partial index), and NULLs are fine.
    db.exec("INSERT INTO tags VALUES (3, 2, 'RED', 0)").unwrap();
    db.exec("INSERT INTO tags VALUES (4, 1, 'RED', 1)").unwrap();
    db.exec("INSERT INTO tags VALUES (5, 1, NULL, 0), (6, 1, NULL, 0)")
        .unwrap();
    // Within one statement, and via UPDATE.
    let err = db
        .exec("INSERT INTO tags VALUES (7, 3, 'a', 0), (8, 3, 'A', 0)")
        .unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrConstraint);
    let err = db
        .exec("UPDATE tags SET archived = 0 WHERE id = 4")
        .unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrConstraint);
    // Updating a row onto its own key is not a clash.
    db.exec("UPDATE tags SET name = 'Red' WHERE id = 1")
        .unwrap();
    // Deleting frees the key.
    db.exec("DELETE FROM tags WHERE id = 1").unwrap();
    db.exec("INSERT INTO tags VALUES (9, 1, 'rEd', 0)").unwrap();

    // Constraint UNIQUE (column + table-level) and the PK are index-backed.
    db.exec("CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT UNIQUE, a INTEGER, b INTEGER, UNIQUE (a, b))")
        .unwrap();
    let names = index_names(&db);
    for n in ["u_pkey", "u_email_key", "u_a_b_key"] {
        assert!(names.contains(&n.to_string()), "{names:?}");
    }
    db.exec("INSERT INTO u VALUES (1, 'x@y', 1, 1)").unwrap();
    for bad in [
        "INSERT INTO u VALUES (1, 'z@y', 2, 2)",
        "INSERT INTO u VALUES (2, 'x@y', 2, 2)",
        "INSERT INTO u VALUES (2, 'z@y', 1, 1)",
    ] {
        let e = db.exec(bad).unwrap_err();
        assert_eq!(e.status, EngineStatus::ErrConstraint, "{bad}");
        assert!(e.message.starts_with("UNIQUE constraint failed"));
    }
    db.exec("INSERT INTO u VALUES (2, 'z@y', 1, NULL), (3, 'w@y', 1, NULL)")
        .unwrap();
    db.exec("INSERT INTO u VALUES (1, 'q@y', 5, 5) ON CONFLICT (id) DO UPDATE SET a = 9")
        .unwrap();
    assert_eq!(q(&mut db, "SELECT a FROM u WHERE id = 1"), [["9"]]);

    // Survives replay.
    drop(db);
    let mut db = open(&p);
    let e = db
        .exec("INSERT INTO tags VALUES (10, 1, 'RED', 0)")
        .unwrap_err();
    assert_eq!(e.status, EngineStatus::ErrConstraint);
    let e = db
        .exec("INSERT INTO u VALUES (4, 'x@y', 7, 7)")
        .unwrap_err();
    assert_eq!(e.status, EngineStatus::ErrConstraint);
    let _ = fs::remove_file(&p);
}

#[test]
fn transactional_create_index_rolls_back_and_replays() {
    let p = db_path("txn");
    let mut db = open(&p);
    seed_people(&mut db, 100);

    db.begin().unwrap();
    db.exec("CREATE INDEX people_proj ON people (project_id)")
        .unwrap();
    db.exec("INSERT INTO people VALUES (1000, 3, 'late', 1)")
        .unwrap();
    // The transaction's own pending row is visible through its own new index.
    assert!(plan(&mut db, "SELECT id FROM people WHERE project_id = 3").contains("people_proj"));
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM people WHERE project_id = 3"),
        [["11"]]
    );
    db.rollback().unwrap();
    assert!(!index_names(&db).contains(&"people_proj".to_string()));
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM people WHERE project_id = 3"),
        [["10"]]
    );

    // Savepoint rollback discards an index created after it.
    db.begin().unwrap();
    db.exec("SAVEPOINT s").unwrap();
    db.exec("CREATE INDEX people_proj ON people (project_id)")
        .unwrap();
    db.exec("ROLLBACK TO SAVEPOINT s").unwrap();
    db.commit().unwrap();
    assert!(!index_names(&db).contains(&"people_proj".to_string()));

    db.begin().unwrap();
    db.exec("CREATE INDEX people_proj ON people (project_id)")
        .unwrap();
    db.exec("INSERT INTO people VALUES (1000, 3, 'late', 1)")
        .unwrap();
    db.commit().unwrap();
    db.exec("UPDATE people SET project_id = 4 WHERE id = 3")
        .unwrap();
    db.exec("DELETE FROM people WHERE id = 13").unwrap();

    drop(db);
    let mut db = open(&p);
    assert!(index_names(&db).contains(&"people_proj".to_string()));
    assert!(plan(&mut db, "SELECT id FROM people WHERE project_id = 3").contains("people_proj"));
    assert_eq!(
        q(&mut db, "SELECT id FROM people WHERE project_id = 3"),
        q(
            &mut db,
            "SELECT id FROM people WHERE NOT NOT (project_id = 3)"
        )
    );
    assert_eq!(
        q(&mut db, "SELECT count(*) FROM people WHERE project_id = 3"),
        [["9"]]
    );
    let _ = fs::remove_file(&p);
}

#[test]
fn indexes_branch_copy_on_write() {
    let p = db_path("branch");
    let mut main = open(&p);
    seed_people(&mut main, 60);
    main.exec("CREATE INDEX people_proj ON people (project_id)")
        .unwrap();
    let mut br = main.branch("b").unwrap();
    br.exec("INSERT INTO people VALUES (500, 7, 'branchy', 3)")
        .unwrap();
    br.exec("CREATE INDEX people_age ON people (age)").unwrap();
    assert!(plan(&mut br, "SELECT id FROM people WHERE project_id = 7").contains("people_proj"));
    assert_eq!(
        q(&mut br, "SELECT count(*) FROM people WHERE project_id = 7"),
        [["7"]]
    );
    assert_eq!(
        q(
            &mut main,
            "SELECT count(*) FROM people WHERE project_id = 7"
        ),
        [["6"]]
    );
    assert!(!index_names(&main).contains(&"people_age".to_string()));
    assert!(index_names(&br).contains(&"people_age".to_string()));
    let _ = fs::remove_file(&p);
}

#[test]
fn schema_changes_follow_indexes() {
    let p = db_path("alter");
    let mut db = open(&p);
    seed_people(&mut db, 30);
    db.exec("CREATE INDEX people_lname ON people ((lower(name)))")
        .unwrap();
    db.exec("CREATE INDEX people_age ON people (age)").unwrap();
    db.exec("ALTER TABLE people RENAME COLUMN name TO full_name")
        .unwrap();
    assert!(plan(
        &mut db,
        "SELECT id FROM people WHERE lower(full_name) = 'name3'"
    )
    .contains("people_lname"));
    assert_eq!(
        q(
            &mut db,
            "SELECT id FROM people WHERE lower(full_name) = 'name3'"
        ),
        [["3"]]
    );
    db.exec("ALTER TABLE people ADD COLUMN email TEXT UNIQUE")
        .unwrap();
    assert!(index_names(&db).contains(&"people_email_key".to_string()));
    db.exec("UPDATE people SET email = 'a' WHERE id = 1")
        .unwrap();
    assert_eq!(
        db.exec("UPDATE people SET email = 'a' WHERE id = 2")
            .unwrap_err()
            .status,
        EngineStatus::ErrConstraint
    );
    // Dropping a column drops the indexes over it; positions shift for the rest.
    db.exec("ALTER TABLE people DROP COLUMN project_id")
        .unwrap();
    db.exec("ALTER TABLE people DROP COLUMN full_name").unwrap();
    assert!(!index_names(&db).contains(&"people_lname".to_string()));
    assert_eq!(q(&mut db, "SELECT id FROM people WHERE age = 4"), [["4"]]);
    db.exec("ALTER TABLE people RENAME TO folk").unwrap();
    assert!(plan(&mut db, "SELECT id FROM folk WHERE age = 4").contains("people_age"));
    drop(db);
    let mut db = open(&p);
    assert_eq!(q(&mut db, "SELECT id FROM folk WHERE age = 4"), [["4"]]);
    assert!(plan(&mut db, "SELECT id FROM folk WHERE age = 4").contains("people_age"));
    let _ = fs::remove_file(&p);
}

#[test]
fn null_and_mixed_type_semantics_match_scan() {
    let p = db_path("nulls");
    let mut db = open(&p);
    db.exec("CREATE TABLE m (id INTEGER PRIMARY KEY, v)")
        .unwrap();
    db.exec("CREATE INDEX m_v ON m (v)").unwrap();
    db.exec("INSERT INTO m VALUES (1, NULL), (2, 1), (3, 1.0), (4, '1'), (5, 2.5), (6, NULL), (7, 'b'), (8, -0.0), (9, 0)")
        .unwrap();
    for pred in [
        "v = 1",
        "v = '1'",
        "v IS NULL",
        "v > 0",
        "v < 'c'",
        "v BETWEEN 0 AND 2",
        "v IN (1, 'b', NULL)",
        "v = 0",
        "v = NULL",
    ] {
        let a = q(&mut db, &format!("SELECT id FROM m WHERE {pred}"));
        let b = q(&mut db, &format!("SELECT id FROM m WHERE NOT NOT ({pred})"));
        assert_eq!(a, b, "{pred}");
        // `1.0` / `2.5` are NUMERIC literals (#135), and NUMERIC equals numeric
        // TEXT (`1.0 = '1'`), so a TEXT probe into this mixed column is left to
        // the scan; every other shape is index-served.
        if !pred.contains('\'') {
            assert!(
                plan(&mut db, &format!("SELECT id FROM m WHERE {pred}")).contains("m_v"),
                "{pred}"
            );
        }
    }
    assert_eq!(q(&mut db, "SELECT id FROM m WHERE v = '1'"), [["3"], ["4"]]);
    // Mixed classes in the key: the index is not used for ordering.
    assert!(plan(&mut db, "SELECT id FROM m ORDER BY v LIMIT 2").contains("Seq Scan"));
    let _ = fs::remove_file(&p);
}

/// Minimal deterministic PRNG (xorshift64*), so the property test needs no crate.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn rand_a(r: &mut Rng) -> String {
    if r.below(10) == 0 {
        "NULL".into()
    } else {
        r.below(12).to_string()
    }
}

fn rand_b(r: &mut Rng) -> String {
    ["'Ann'", "'ann'", "'BOB'", "'bob'", "'Cy'", "'dee'", "NULL"][r.below(7) as usize].into()
}

/// Mixed INTEGER / REAL / NUMERIC / numeric-TEXT literals, incl. values beyond
/// 2^53 and NUMERICs that share an f64 image (#135 interplay).
const NUMS: [&str; 18] = [
    "0",
    "1",
    "1.0",
    "2.50",
    "-3",
    "0.1",
    "0.1::float8",
    "9007199254740992",
    "9007199254740993",
    "9007199254740993::float8",
    "12345678901234567.01",
    "12345678901234567.02",
    "'2'",
    "NULL",
    "1e3",
    "-0.0::float8",
    "2::float8",
    "0.1000000000000000001",
];

fn rand_num(r: &mut Rng) -> String {
    NUMS[r.below(NUMS.len() as u64) as usize].to_string()
}

/// `timestamptz` literals (#137), incl. one instant spelled three ways (zone
/// offsets, a bare date read in the session zone) and the infinities.
const TSS: [&str; 9] = [
    "'2024-01-01 00:00:00+00'",
    "'2024-01-01 07:00:00+07'",
    "'2024-01-01'",
    "'2024-03-10 07:00Z'",
    "'2023-12-31 23:59:59.5Z'",
    "'2024-07-01 12:00 Asia/Jakarta'",
    "'infinity'",
    "'-infinity'",
    "NULL",
];

fn rand_ts(r: &mut Rng) -> String {
    TSS[r.below(TSS.len() as u64) as usize].to_string()
}

fn rand_c(r: &mut Rng) -> String {
    if r.below(12) == 0 {
        "NULL".into()
    } else {
        r.below(100).to_string()
    }
}

/// `(indexed form, full-scan reference form)` query pairs for one round.
fn query_pairs(r: &mut Rng) -> Vec<(String, String)> {
    let a = r.below(12);
    let a2 = r.below(12);
    let b = ["ann", "bob", "cy", "dee"][r.below(4) as usize];
    let c = r.below(100);
    let k = 1 + r.below(8);
    let cols = "id, a, b, c, d, e, ts";
    let mut v = Vec::new();
    let mut filt = |p: String| {
        v.push((
            format!("SELECT {cols} FROM t WHERE {p}"),
            format!("SELECT {cols} FROM t WHERE NOT NOT ({p})"),
        ))
    };
    filt(format!("a = {a}"));
    filt(format!("a = {a} AND b = 'Ann'"));
    filt(format!("a BETWEEN {} AND {}", a.min(a2), a.max(a2)));
    filt(format!("a > {a}"));
    filt(format!("a <= {a}"));
    filt(format!("a IN ({a}, {a2}, 99)"));
    filt("a IS NULL".to_string());
    filt(format!("lower(b) = '{b}'"));
    filt(format!("c > 50 AND a = {a}"));
    filt(format!("id = {}", 1 + r.below(60)));
    filt(format!("c < {c}"));
    let (n1, n2) = (rand_num(r), rand_num(r));
    filt(format!("d = {n1}"));
    filt(format!("d > {n1}"));
    filt(format!("d BETWEEN {n1} AND {n2}"));
    filt(format!("e = {n1}"));
    filt(format!("e <= {n2}"));
    filt(format!("e = {n1} AND d = {n2}"));
    filt(format!("e IN ({n1}, {n2})"));
    let (t1, t2) = (rand_ts(r), rand_ts(r));
    filt(format!("ts = {t1}"));
    filt(format!("ts > {t1}"));
    filt(format!("ts <= {t2}"));
    filt(format!("ts BETWEEN {t1} AND {t2}"));
    filt(format!("ts IN ({t1}, {t2})"));
    v.push((
        format!("SELECT count(*), sum(c) FROM t WHERE a >= {a}"),
        format!("SELECT count(*), sum(c) FROM t WHERE NOT NOT (a >= {a})"),
    ));
    for (ord, refo) in [
        ("a", "a + 0"),
        ("a DESC", "a + 0 DESC"),
        ("c DESC", "c + 0 DESC"),
        ("c", "c + 0"),
        ("id DESC", "id + 0 DESC"),
        ("d", "d + 0"),
        ("d DESC", "d + 0 DESC"),
        ("ts DESC", "ts + INTERVAL '0' DESC"),
        ("ts", "ts + INTERVAL '0'"),
    ] {
        v.push((
            format!("SELECT {cols} FROM t ORDER BY {ord} LIMIT {k}"),
            format!("SELECT {cols} FROM t ORDER BY {refo} LIMIT {k}"),
        ));
    }
    v.push((
        format!("SELECT {cols} FROM t WHERE a = {a} ORDER BY b LIMIT {k} OFFSET 1"),
        format!("SELECT {cols} FROM t WHERE NOT NOT (a = {a}) ORDER BY b || '' LIMIT {k} OFFSET 1"),
    ));
    v.push((
        format!("SELECT {cols} FROM t WHERE a = {a} ORDER BY b DESC LIMIT {k}"),
        format!("SELECT {cols} FROM t WHERE NOT NOT (a = {a}) ORDER BY b || '' DESC LIMIT {k}"),
    ));
    v
}

const SCHEMA: &str =
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c INTEGER, d NUMERIC, e, ts TIMESTAMPTZ)";
const INDEXES: [&str; 8] = [
    "CREATE INDEX t_ts ON t (ts DESC)",
    "CREATE INDEX t_d ON t (d)",
    "CREATE INDEX t_ed ON t (e, d DESC)",
    "CREATE INDEX t_a ON t (a)",
    "CREATE INDEX t_ab ON t (a, b)",
    "CREATE INDEX t_lb ON t ((lower(b)))",
    "CREATE INDEX t_c ON t (c DESC)",
    "CREATE INDEX t_a_part ON t (a) WHERE c > 50",
];

/// Compare every query pair on `db` (and its result against the unindexed
/// `mirror`, which received the identical statement stream).
fn check(db: &mut Connection, mirror: &mut Connection, r: &mut Rng, ctx: &str) -> usize {
    let mut used = 0;
    for (ix_sql, ref_sql) in query_pairs(r) {
        let got = q(db, &ix_sql);
        let want = q(db, &ref_sql);
        assert_eq!(got, want, "{ctx}: {ix_sql}");
        assert_eq!(got, q(mirror, &ref_sql), "{ctx} (mirror): {ix_sql}");
        if plan(db, &ix_sql).contains("Index Scan") {
            used += 1;
        }
    }
    used
}

/// The MVCC equivalence property: across random DML (inserts, key-moving
/// updates, deletes, rollbacks, savepoints) and pinned reader snapshots, every
/// index-planned query returns exactly what the full-scan form returns — for the
/// writer (seeing its own pending versions) and for an older-snapshot reader
/// (seeing deleted-but-visible versions) — and matches an unindexed mirror.
#[test]
fn index_scan_equals_full_scan_under_random_dml_and_snapshots() {
    for seed in [0x9E37_79B9_7F4A_7C15u64, 42, 7_777_777] {
        let (pa, pb) = (db_path("prop"), db_path("mirror"));
        let mut w = open(&pa);
        let mut m = open(&pb);
        w.exec(SCHEMA).unwrap();
        m.exec(SCHEMA).unwrap();
        for ix in INDEXES {
            w.exec(ix).unwrap();
        }
        let mut rd = open(&pa);
        let mut rdm = open(&pb);
        let mut r = Rng(seed);
        let (mut in_txn, mut reader_pinned, mut savepoint) = (false, false, false);
        let mut used = 0;
        for step in 0..400 {
            let stmt = match r.below(20) {
                0..=7 => format!(
                    "INSERT INTO t VALUES ({}, {}, {}, {}, {}, {}, {})",
                    1 + r.below(60),
                    rand_a(&mut r),
                    rand_b(&mut r),
                    rand_c(&mut r),
                    rand_num(&mut r),
                    rand_num(&mut r),
                    rand_ts(&mut r)
                ),
                8..=9 => format!(
                    "UPDATE t SET a = {} WHERE id = {}",
                    rand_a(&mut r),
                    1 + r.below(60)
                ),
                10 => format!(
                    "UPDATE t SET b = {}, c = {} WHERE a = {}",
                    rand_b(&mut r),
                    rand_c(&mut r),
                    r.below(12)
                ),
                11 => format!("UPDATE t SET id = id + 100 WHERE id = {}", 1 + r.below(60)),
                12..=13 => format!("DELETE FROM t WHERE id = {}", 1 + r.below(60)),
                14 => format!(
                    "DELETE FROM t WHERE a BETWEEN {} AND {}",
                    r.below(12),
                    r.below(12)
                ),
                15 if !in_txn => {
                    in_txn = true;
                    "BEGIN".into()
                }
                16 if in_txn => {
                    in_txn = false;
                    savepoint = false;
                    if r.below(3) == 0 {
                        "ROLLBACK"
                    } else {
                        "COMMIT"
                    }
                    .into()
                }
                17 if in_txn && !savepoint => {
                    savepoint = true;
                    "SAVEPOINT sp".into()
                }
                18 if savepoint => "ROLLBACK TO SAVEPOINT sp".into(),
                19 => {
                    // Pin / release an older reader snapshot.
                    let s = if reader_pinned { "COMMIT" } else { "BEGIN" };
                    reader_pinned = !reader_pinned;
                    rd.exec(s).unwrap();
                    rdm.exec(s).unwrap();
                    if reader_pinned {
                        // Taking the snapshot happens at the first read.
                        let _ = q(&mut rd, "SELECT count(*) FROM t");
                        let _ = q(&mut rdm, "SELECT count(*) FROM t");
                    }
                    continue;
                }
                _ => continue,
            };
            let a = w.exec(&stmt);
            let b = m.exec(&stmt);
            assert_eq!(
                a.is_ok(),
                b.is_ok(),
                "seed {seed} step {step}: {stmt}: {a:?} vs {b:?}"
            );
            if let (Err(e1), Err(e2)) = (&a, &b) {
                assert_eq!(e1.status, e2.status, "{stmt}");
            }
            let ctx = format!("seed {seed} step {step} after {stmt}");
            used += check(&mut w, &mut m, &mut r, &ctx);
            used += check(&mut rd, &mut rdm, &mut r, &format!("reader {ctx}"));
        }
        assert!(used > 1000, "index paths barely exercised: {used}");
        drop((w, m, rd, rdm));
        // And after replay, the rebuilt indexes still agree.
        let mut w = open(&pa);
        let mut m = open(&pb);
        let mut r = Rng(seed ^ 1);
        check(&mut w, &mut m, &mut r, "after reopen");
        let _ = fs::remove_file(&pa);
        let _ = fs::remove_file(&pb);
    }
}

/// Equi-joins are hash-probed (#134) — results, including order, NULL keys,
/// duplicates and mixed numeric types, must match the all-pairs nested loop
/// (forced here by hiding the equality behind `NOT NOT`).
#[test]
fn equi_join_probe_matches_nested_loop() {
    let p = db_path("join");
    let mut db = open(&p);
    db.exec("CREATE TABLE proj (id INTEGER PRIMARY KEY, name TEXT, k)")
        .unwrap();
    db.exec("CREATE TABLE task (id INTEGER PRIMARY KEY, proj_id INTEGER, title TEXT, k)")
        .unwrap();
    db.exec("INSERT INTO proj VALUES (1, 'a', 1), (2, 'b', 2.0), (3, 'c', NULL), (4, 'd', '1')")
        .unwrap();
    db.exec("INSERT INTO task VALUES (10, 1, 'x', 1.0), (11, 2, 'y', 2), (12, 1, 'z', NULL), (13, NULL, 'w', '1'), (14, 9, 'v', 1)")
        .unwrap();
    for (kind, on) in [
        ("JOIN", "proj.id = task.proj_id"),
        ("LEFT JOIN", "task.proj_id = proj.id"),
        ("RIGHT JOIN", "proj.id = task.proj_id"),
        ("JOIN", "proj.k = task.k"),
        ("LEFT JOIN", "proj.k = task.k AND task.title <> 'z'"),
        ("RIGHT JOIN", "proj.k = task.k"),
        ("FULL JOIN", "proj.id = task.proj_id"),
    ] {
        let fast = format!("SELECT proj.id, task.id FROM proj {kind} task ON {on}");
        let slow = format!("SELECT proj.id, task.id FROM proj {kind} task ON NOT NOT ({on})");
        assert_eq!(q(&mut db, &fast), q(&mut db, &slow), "{fast}");
    }
    assert_eq!(
        q(
            &mut db,
            "SELECT p.name, t.title FROM proj p JOIN task t USING (k) ORDER BY t.id"
        ),
        q(
            &mut db,
            "SELECT p.name, t.title FROM proj p JOIN task t ON NOT NOT (p.k = t.k) ORDER BY t.id"
        )
    );
    let _ = fs::remove_file(&p);
}

/// #135 interplay: NUMERIC keys and probes. Integer columns probed with NUMERIC
/// literals, NUMERIC columns probed with INTEGER/REAL/NUMERIC, ranges, and
/// NUMERIC-vs-TEXT equality must all match the full scan.
#[test]
fn numeric_keys_and_probes_match_scan() {
    let p = db_path("numeric");
    let mut db = open(&p);
    db.exec("CREATE TABLE n (id INTEGER PRIMARY KEY, i INTEGER, d NUMERIC(20,4), x)")
        .unwrap();
    db.exec("CREATE INDEX n_i ON n (i)").unwrap();
    db.exec("CREATE INDEX n_d ON n (d)").unwrap();
    db.exec("CREATE INDEX n_x ON n (x)").unwrap();
    db.exec(
        "INSERT INTO n VALUES (1, 1, 1.5, 1.0), (2, 2, 2, '2'), (3, 3, 0.1, 0.1), \
         (4, 9007199254740993, 9007199254740993, 2.50), (5, -1, -0.0001, 'abc'), \
         (6, NULL, NULL, 3), (7, 2, 2.0000, 2.0)",
    )
    .unwrap();
    for pred in [
        "i = 1.0",
        "i = 2",
        "i > 1.5",
        "i BETWEEN 0.5 AND 2.5",
        "i = 9007199254740993",
        "i IN (2.0, 3)",
        "d = 2",
        "d = 2.0",
        "d = 1.5",
        "d > 0",
        "d < 0.1",
        "d = 9007199254740993",
        "d BETWEEN 0.1 AND 2",
        "x = 2",
        "x = 2.5",
        "x = '2'",
        "x = 0.1",
        "x > 1",
    ] {
        let a = q(&mut db, &format!("SELECT id FROM n WHERE {pred}"));
        let b = q(&mut db, &format!("SELECT id FROM n WHERE NOT NOT ({pred})"));
        assert_eq!(a, b, "{pred}");
    }
    assert!(plan(&mut db, "SELECT id FROM n WHERE i = 1.0").contains("n_i"));
    assert!(plan(&mut db, "SELECT id FROM n WHERE d = 2").contains("n_d"));
    assert_eq!(q(&mut db, "SELECT id FROM n WHERE d = 2"), [["2"], ["7"]]);
    // NUMERIC keys are exact, so the index serves ORDER BY on a NUMERIC column…
    assert!(plan(&mut db, "SELECT id FROM n ORDER BY d LIMIT 3").contains("n_d"));
    for o in ["d", "d DESC"] {
        assert_eq!(
            q(&mut db, &format!("SELECT id FROM n ORDER BY {o} LIMIT 4")),
            q(
                &mut db,
                &format!("SELECT id FROM n ORDER BY d + 0{} LIMIT 4", &o[1..])
            )
        );
    }
    // …but not on integers ≥ 2^53, which the engine compares as f64.
    assert!(plan(&mut db, "SELECT id FROM n ORDER BY i LIMIT 3").contains("Seq Scan"));
    // High-precision NUMERICs that share an f64 image stay distinct keys.
    db.exec("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal NUMERIC(30,2) UNIQUE, rate NUMERIC)")
        .unwrap();
    db.exec("CREATE INDEX acct_rate ON acct (rate)").unwrap();
    db.exec(
        "INSERT INTO acct VALUES (1, 12345678901234567.01, 0.1000000000000000001), \
         (2, 12345678901234567.02, 0.1000000000000000002), (3, 9007199254740993, 0.1)",
    )
    .unwrap();
    assert_eq!(
        db.exec("INSERT INTO acct VALUES (4, 12345678901234567.020, 1)")
            .unwrap_err()
            .status,
        EngineStatus::ErrConstraint
    );
    for pred in [
        "bal = 12345678901234567.01",
        "bal = 12345678901234567.02",
        "bal > 12345678901234567.01",
        "bal = 9007199254740993",
        "bal = 9007199254740992",
        "rate = 0.1000000000000000001",
        "rate = 0.1",
        "rate < 0.1000000000000000002",
    ] {
        let a = q(&mut db, &format!("SELECT id FROM acct WHERE {pred}"));
        let b = q(
            &mut db,
            &format!("SELECT id FROM acct WHERE NOT NOT ({pred})"),
        );
        assert_eq!(a, b, "{pred}");
    }
    assert_eq!(
        q(
            &mut db,
            "SELECT id FROM acct WHERE bal = 12345678901234567.02"
        ),
        [["2"]]
    );
    assert!(plan(&mut db, "SELECT id FROM acct WHERE rate = 0.1").contains("acct_rate"));
    // A UNIQUE NUMERIC column: 2 and 2.00 collide.
    db.exec("CREATE TABLE price (sku INTEGER PRIMARY KEY, amt NUMERIC(10,2) UNIQUE)")
        .unwrap();
    db.exec("INSERT INTO price VALUES (1, 2)").unwrap();
    assert_eq!(
        db.exec("INSERT INTO price VALUES (2, 2.00)")
            .unwrap_err()
            .status,
        EngineStatus::ErrConstraint
    );
    // A join on a NUMERIC/TEXT pair falls back to the nested loop and still matches.
    assert_eq!(
        q(
            &mut db,
            "SELECT a.id, b.id FROM n a JOIN n b ON a.d = b.x ORDER BY a.id, b.id"
        ),
        q(
            &mut db,
            "SELECT a.id, b.id FROM n a JOIN n b ON NOT NOT (a.d = b.x) ORDER BY a.id, b.id"
        )
    );
    let _ = fs::remove_file(&p);
}

/// #139 interplay: a history purge rewrites the log as a base image (catalog
/// ops, then live rows); the index definition survives and is rebuilt on reopen.
#[test]
fn index_survives_purge_and_reopen() {
    let p = db_path("purge");
    let mut db = open(&p);
    seed_people(&mut db, 120);
    db.exec("CREATE UNIQUE INDEX people_lname ON people ((lower(name)), id)")
        .unwrap();
    db.exec("CREATE INDEX people_proj ON people (project_id) WHERE age > 10")
        .unwrap();
    db.exec("DELETE FROM people WHERE project_id = 5").unwrap();
    db.exec("UPDATE people SET project_id = 5 WHERE id = 1")
        .unwrap();
    let before = q(
        &mut db,
        "SELECT id FROM people WHERE project_id = 5 AND age > 10",
    );
    let report = db
        .purge_history(engine::PurgeOptions::new(engine::PurgeHorizon::Head))
        .unwrap();
    assert!(report.purged, "{report:?}");
    for _ in 0..2 {
        assert!(index_names(&db).contains(&"people_proj".to_string()));
        let sql = "SELECT id FROM people WHERE project_id = 5 AND age > 10";
        assert!(plan(&mut db, sql).contains("people_proj"));
        assert_eq!(q(&mut db, sql), before);
        assert_eq!(
            db.exec("INSERT INTO people VALUES (1, 0, 'x', 0)")
                .unwrap_err()
                .status,
            EngineStatus::ErrConstraint
        );
        drop(db);
        db = open(&p);
    }
    let _ = fs::remove_file(&p);
}

/// Upserts honour every unique key — column `UNIQUE`, composite `UNIQUE` and a
/// `CREATE UNIQUE INDEX` — with Postgres / SQLite semantics: a targeted `ON
/// CONFLICT` arbitrates only its target (another unique clash is 23505), an
/// untargeted `DO NOTHING` / `OR IGNORE` skips any unique clash, `OR REPLACE`
/// deletes every conflicting row. Enforcement survives a reopen (replay).
#[test]
fn upserts_resolve_every_unique_key() {
    // (unique DDL, arbiter clause for it, the clashing `a` value)
    let kinds = [
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT UNIQUE, b INTEGER, note TEXT)",
            vec!["(a)", "ON CONSTRAINT t_a_key"],
            "'k'",
        ),
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b INTEGER, note TEXT, UNIQUE (a, b))",
            vec!["(b, a)", "ON CONSTRAINT t_a_b_key"],
            "'k'",
        ),
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b INTEGER, note TEXT)",
            vec!["ON CONSTRAINT t_la"],
            "'K'",
        ),
    ];
    for (ddl, arbiters, clash) in kinds {
        let p = db_path("upsert");
        let mut db = open(&p);
        db.exec(ddl).unwrap();
        if !ddl.contains("UNIQUE") {
            db.exec("CREATE UNIQUE INDEX t_la ON t ((lower(a)))")
                .unwrap();
        }
        db.exec("INSERT INTO t VALUES (1, 'k', 1, 'n1'), (2, 'm', 2, 'n2')")
            .unwrap();
        let rows = |db: &mut Connection| q(db, "SELECT id, a, note FROM t ORDER BY id");
        let start = rows(&mut db);

        // Clashes on the unique key that the statement does not arbitrate.
        for bad in [
            format!("INSERT INTO t VALUES (3, {clash}, 1, 'x')"),
            format!("INSERT INTO t VALUES (3, {clash}, 1, 'x') ON CONFLICT (id) DO NOTHING"),
            format!("INSERT INTO t VALUES (3, {clash}, 1, 'x') ON CONFLICT (id) DO UPDATE SET note = 'u'"),
            format!("INSERT INTO t VALUES (2, 'z', 2, 'x') ON CONFLICT (id) DO UPDATE SET a = {clash}, b = 1"),
            "INSERT INTO t VALUES (3, 'q', 9, 'x'), (4, 'q', 9, 'y') ON CONFLICT (id) DO UPDATE SET note = 'u'".to_string(),
        ] {
            let e = db.exec(&bad).unwrap_err();
            assert_eq!(e.status, EngineStatus::ErrConstraint, "{ddl}: {bad}");
            assert!(e.message.starts_with("UNIQUE constraint failed"), "{ddl}: {bad}");
            assert_eq!(rows(&mut db), start, "{ddl}: {bad} must not write");
        }
        // Untargeted DO NOTHING / OR IGNORE skip any unique clash, keep the rest.
        db.exec(&format!(
            "INSERT INTO t VALUES (3, {clash}, 1, 'x'), (5, 'p', 5, 'n5') ON CONFLICT DO NOTHING"
        ))
        .unwrap();
        db.exec(&format!(
            "INSERT OR IGNORE INTO t VALUES (6, {clash}, 1, 'x')"
        ))
        .unwrap();
        // Arbitrating the unique key itself: skip, or update its holder.
        for arb in &arbiters {
            db.exec(&format!(
                "INSERT INTO t VALUES (7, {clash}, 1, 'x') ON CONFLICT {arb} DO NOTHING"
            ))
            .unwrap();
            db.exec(&format!(
                "INSERT INTO t VALUES (7, {clash}, 1, 'x') ON CONFLICT {arb} DO UPDATE SET note = 'upd'"
            ))
            .unwrap();
        }
        assert_eq!(
            rows(&mut db),
            [["1", "k", "upd"], ["2", "m", "n2"], ["5", "p", "n5"]],
            "{ddl}"
        );
        // A target that names no unique key is rejected.
        assert_eq!(
            db.exec("INSERT INTO t VALUES (8, 'w', 8, 'x') ON CONFLICT (note) DO NOTHING")
                .unwrap_err()
                .status,
            EngineStatus::ErrSql
        );
        // OR REPLACE deletes every conflicting row (row 2 by id, row 1 by key).
        db.exec(&format!(
            "INSERT OR REPLACE INTO t VALUES (2, {clash}, 1, 'r')"
        ))
        .unwrap();
        let after = rows(&mut db);
        assert_eq!(
            after.iter().map(|r| r[0].as_str()).collect::<Vec<_>>(),
            ["2", "5"],
            "{ddl}"
        );

        // Replay keeps both the data and the enforcement.
        drop(db);
        let mut db = open(&p);
        assert_eq!(rows(&mut db), after, "{ddl}");
        let e = db
            .exec(&format!(
                "INSERT INTO t VALUES (9, {clash}, 1, 'x') ON CONFLICT (id) DO NOTHING"
            ))
            .unwrap_err();
        assert_eq!(e.status, EngineStatus::ErrConstraint, "{ddl} after reopen");
        let _ = fs::remove_file(&p);
    }
}

/// Two writers race to insert rows with *distinct* primary keys but the same
/// unique key, through real group commit (the write lane is released before the
/// durable append, so the other writer's insert can still be pending). For each
/// unique kind — column `UNIQUE`, composite `UNIQUE`, `CREATE UNIQUE INDEX` —
/// and for plain and upsert inserts, at most one of each pair may commit; the
/// loser gets 23505 or a retryable conflict. Also checked after a reopen.
#[test]
fn concurrent_writers_never_commit_a_duplicate_unique_key() {
    use std::sync::Barrier;
    const KEYS: usize = 150;
    let kinds = [
        (
            "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER UNIQUE, j INTEGER)",
            "",
        ),
        (
            "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, j INTEGER, UNIQUE (k, j))",
            "",
        ),
        (
            "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, j INTEGER)",
            "CREATE UNIQUE INDEX u_kj ON u ((k + j))",
        ),
    ];
    for (ddl, ix) in kinds {
        for upsert in ["", " ON CONFLICT (id) DO NOTHING"] {
            let p = db_path("race");
            {
                let mut setup = open(&p);
                setup.exec(ddl).unwrap();
                if !ix.is_empty() {
                    setup.exec(ix).unwrap();
                }
            }
            let barrier = Barrier::new(2);
            std::thread::scope(|s| {
                for who in 0..2usize {
                    let (p, barrier) = (&p, &barrier);
                    s.spawn(move || {
                        let mut c = open(p);
                        barrier.wait();
                        for k in 0..KEYS {
                            let id = who * 100_000 + k;
                            let sql = format!("INSERT INTO u VALUES ({id}, {k}, 0){upsert}");
                            match c.exec(&sql) {
                                Ok(()) => {}
                                Err(e)
                                    if matches!(
                                        e.status,
                                        EngineStatus::ErrConstraint | EngineStatus::ErrConflict
                                    ) => {}
                                Err(e) => panic!("{ddl}: unexpected {e:?}"),
                            }
                        }
                    });
                }
            });
            for round in ["live", "reopened"] {
                let mut db = open(&p);
                let total = q(&mut db, "SELECT count(*) FROM u");
                let distinct = q(&mut db, "SELECT count(DISTINCT k) FROM u");
                assert_eq!(
                    total, distinct,
                    "{ddl}{upsert} ({round}): duplicate key committed"
                );
                assert_eq!(total, [[KEYS.to_string()]], "{ddl}{upsert} ({round})");
                drop(db);
            }
            let _ = fs::remove_file(&p);
        }
    }
}

/// Review follow-ups: clock-reading keys are rejected, a unique key that cannot
/// be evaluated refuses the write, EXPLAIN mirrors the executor's plan, and
/// rendered DDL quotes reserved words so it re-parses.
#[test]
fn index_edge_cases_from_review() {
    let p = db_path("edges");
    let mut db = open(&p);
    db.exec("CREATE TABLE ev (id INTEGER PRIMARY KEY, \"order\" INTEGER, code TEXT, at TEXT)")
        .unwrap();
    for bad in [
        "CREATE INDEX ev_d ON ev ((date('now')))",
        "CREATE INDEX ev_d ON ev (id) WHERE at > datetime('NOW', '-1 day')",
    ] {
        assert_eq!(
            db.exec(bad).unwrap_err().status,
            EngineStatus::ErrSql,
            "{bad}"
        );
    }

    db.exec("CREATE UNIQUE INDEX ev_code ON ev ((code::int))")
        .unwrap();
    db.exec("INSERT INTO ev VALUES (1, 1, '7', 'x')").unwrap();
    let e = db
        .exec("INSERT INTO ev VALUES (2, 2, 'abc', 'x')")
        .unwrap_err();
    assert_eq!(e.status, EngineStatus::ErrSql);
    assert!(e.message.contains("ev_code"));
    assert_eq!(
        db.exec("INSERT INTO ev VALUES (3, 3, '07', 'x')")
            .unwrap_err()
            .status,
        EngineStatus::ErrConstraint
    );

    // Aggregates and relational shapes do not use index order / index scans.
    db.exec("CREATE INDEX ev_order ON ev (\"order\")").unwrap();
    assert_eq!(
        plan(
            &mut db,
            "SELECT count(*) FROM ev ORDER BY \"order\" LIMIT 1"
        ),
        "Seq Scan on ev"
    );
    assert!(!plan(
        &mut db,
        "SELECT id FROM ev WHERE id = 1 AND id IN (SELECT id FROM ev)"
    )
    .contains("Index Scan"));
    assert!(
        plan(&mut db, "SELECT id FROM ev ORDER BY \"order\" DESC LIMIT 1").contains("ev_order")
    );

    // A reserved-word column renders quoted and the definition re-parses.
    let def = db
        .indexes()
        .into_iter()
        .find(|i| i.name == "ev_order")
        .unwrap()
        .definition;
    assert_eq!(def, "CREATE INDEX ev_order ON ev USING btree (\"order\")");
    db.exec("DROP INDEX ev_order").unwrap();
    db.exec(&def).unwrap();
    let _ = fs::remove_file(&p);
}

/// #137: date/time keys order and probe like `Value::sql_cmp` — the headline
/// `ORDER BY ts DESC LIMIT n` on an indexed timestamptz, text constants read as
/// the column's type, instants equal across offsets, and a date index.
#[test]
fn temporal_indexes_order_and_probe_like_a_scan() {
    let p = db_path("temporal");
    let mut db = open(&p);
    db.exec("CREATE TABLE ev (id INTEGER PRIMARY KEY, at TIMESTAMPTZ, day DATE, dur INTERVAL)")
        .unwrap();
    db.exec("CREATE INDEX ev_at ON ev (at)").unwrap();
    db.exec("CREATE INDEX ev_day ON ev (day DESC)").unwrap();
    db.exec("CREATE INDEX ev_dur ON ev (dur)").unwrap();
    for i in 0..40 {
        db.exec(&format!(
            "INSERT INTO ev VALUES ({i}, TIMESTAMPTZ '2024-01-01 00:00Z' + INTERVAL '{h} hours', \
             DATE '2024-01-01' + {d}, INTERVAL '{m} minutes')",
            h = (i * 7) % 40,
            d = i % 9,
            m = (i * 13) % 50
        ))
        .unwrap();
    }
    let headline = "SELECT id, at FROM ev ORDER BY at DESC LIMIT 5";
    assert!(
        plan(&mut db, headline).contains("Index Scan"),
        "{}",
        plan(&mut db, headline)
    );
    assert_eq!(
        q(&mut db, headline),
        q(
            &mut db,
            "SELECT id, at FROM ev ORDER BY at + INTERVAL '0' DESC LIMIT 5"
        )
    );
    for (ix, reference) in [
        (
            "SELECT id FROM ev WHERE at > '2024-01-02 06:00+07' ORDER BY id",
            "SELECT id FROM ev WHERE NOT NOT (at > '2024-01-02 06:00+07') ORDER BY id",
        ),
        (
            "SELECT id FROM ev WHERE at = '2024-01-01 14:00+07' ORDER BY id",
            "SELECT id FROM ev WHERE NOT NOT (at = '2024-01-01 07:00Z') ORDER BY id",
        ),
        (
            "SELECT id FROM ev WHERE day BETWEEN '2024-01-03' AND DATE '2024-01-05' ORDER BY id",
            "SELECT id FROM ev WHERE NOT NOT (day BETWEEN '2024-01-03' AND '2024-01-05') ORDER BY id",
        ),
        (
            "SELECT id FROM ev WHERE dur = INTERVAL '0.5 hours' ORDER BY id",
            "SELECT id FROM ev WHERE NOT NOT (dur = '30 minutes') ORDER BY id",
        ),
    ] {
        assert!(plan(&mut db, ix).contains("Index Scan"), "{ix}: {}", plan(&mut db, ix));
        let got = q(&mut db, ix);
        assert!(!got.is_empty(), "{ix}");
        assert_eq!(got, q(&mut db, reference), "{ix}");
    }
    // A cross-kind probe (timestamp vs a date column) is left to the scan.
    let x = "SELECT id FROM ev WHERE day = TIMESTAMP '2024-01-03 00:00' ORDER BY id";
    assert!(
        plan(&mut db, x).contains("Seq Scan"),
        "{}",
        plan(&mut db, x)
    );
    assert_eq!(
        q(&mut db, x),
        q(
            &mut db,
            "SELECT id FROM ev WHERE day = DATE '2024-01-03' ORDER BY id"
        )
    );
    // Replay rebuilds the index from the temporal rows.
    drop(db);
    let mut db = open(&p);
    assert_eq!(
        q(&mut db, headline),
        q(
            &mut db,
            "SELECT id, at FROM ev ORDER BY at + INTERVAL '0' DESC LIMIT 5"
        )
    );
    let _ = fs::remove_file(&p);
}
