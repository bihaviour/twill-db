//! Exact `NUMERIC` / `DECIMAL` (issue #135): storage at the declared scale with
//! Postgres rounding (half away from zero) and overflow (`numeric field
//! overflow`), exact arithmetic / comparisons / aggregates / casts / rounding
//! functions, Postgres' mixed-type rules (int ⊕ numeric = numeric, numeric ⊕
//! real = real), and durability of both the values and the typmod across a WAL
//! replay.

use engine::{ColumnType, Connection, ResultSet, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

fn db_path(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-numeric-{tag}-{}-{n}.db", std::process::id()));
    let _ = fs::remove_file(&p);
    p
}

fn url(p: &Path) -> String {
    format!("file://{}", p.display())
}

fn open(tag: &str) -> (Connection, PathBuf) {
    let p = db_path(tag);
    let db = Connection::open(&url(&p)).unwrap();
    (db, p)
}

fn cell(rs: &ResultSet, row: usize, col: usize) -> Option<String> {
    rs.rows[row][col].render()
}

fn scalar(db: &mut Connection, sql: &str) -> String {
    let rs = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    cell(&rs, 0, 0).unwrap_or_else(|| "NULL".to_string())
}

fn col(db: &mut Connection, sql: &str) -> Vec<String> {
    let rs = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    (0..rs.rows.len())
        .map(|r| cell(&rs, r, 0).unwrap_or_else(|| "NULL".to_string()))
        .collect()
}

fn err(db: &mut Connection, sql: &str) -> String {
    match db.exec(sql) {
        Ok(()) => panic!("expected an error from {sql}"),
        Err(e) => e.message,
    }
}

#[test]
fn declared_scale_rounds_half_away_from_zero() {
    let (mut db, p) = open("scale");
    db.exec(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, amt NUMERIC(10,2), rate DECIMAL(5,4), n NUMERIC)",
    )
    .unwrap();
    db.exec("INSERT INTO t VALUES (1, 19.99, 0.0825, 1.500)")
        .unwrap();
    db.exec("INSERT INTO t VALUES (2, 2.345, 0.12345, 7)")
        .unwrap();
    db.exec("INSERT INTO t VALUES (3, -2.345, -0.00005, '-0.10')")
        .unwrap();
    db.exec("INSERT INTO t VALUES (4, 7, 1, 123456789012345678901234567890.123456789)")
        .unwrap();
    let rs = db.query("SELECT amt, rate, n FROM t ORDER BY id").unwrap();
    let rows: Vec<Vec<String>> = rs
        .rows
        .iter()
        .map(|r| r.iter().map(|v| v.render().unwrap()).collect())
        .collect();
    assert_eq!(
        rows,
        vec![
            vec!["19.99", "0.0825", "1.500"],
            vec!["2.35", "0.1235", "7"],
            vec!["-2.35", "-0.0001", "-0.10"],
            vec!["7.00", "1.0000", "123456789012345678901234567890.123456789"],
        ]
    );
    // Every stored cell is an exact decimal, not a float.
    assert!(rs.rows[0].iter().all(|v| matches!(v, Value::Numeric(_))));
    // The declared typmod is reported to clients.
    assert_eq!(rs.types[0], ColumnType::Numeric(Some((10, 2))));
    assert_eq!(rs.types[2], ColumnType::Numeric(None));
    let _ = fs::remove_file(&p);
}

#[test]
fn overflow_and_bad_input_fail_like_postgres() {
    let (mut db, p) = open("overflow");
    db.exec("CREATE TABLE t (amt NUMERIC(5,2))").unwrap();
    db.exec("INSERT INTO t VALUES (999.99)").unwrap();
    // Rounds up to 1000.00, which needs 4 integer digits: overflow.
    let e = err(&mut db, "INSERT INTO t VALUES (999.995)");
    assert!(e.starts_with("numeric field overflow"), "{e}");
    assert!(e.contains("precision 5, scale 2"), "{e}");
    let e = err(&mut db, "INSERT INTO t VALUES (100000)");
    assert!(e.starts_with("numeric field overflow"), "{e}");
    let e = err(&mut db, "UPDATE t SET amt = amt * 10");
    assert!(e.starts_with("numeric field overflow"), "{e}");
    let e = err(&mut db, "INSERT INTO t VALUES ('abc')");
    assert!(
        e.starts_with("invalid input syntax for type numeric"),
        "{e}"
    );
    // The failed statements left nothing behind.
    assert_eq!(col(&mut db, "SELECT amt FROM t"), vec!["999.99"]);
    // Declaration limits.
    let e = err(&mut db, "CREATE TABLE bad (x NUMERIC(0))");
    assert!(e.contains("precision 0 must be between 1 and 1000"), "{e}");
    let e = err(&mut db, "CREATE TABLE bad (x NUMERIC(5,6))");
    assert!(
        e.contains("scale 6 must be between 0 and precision 5"),
        "{e}"
    );
    let e = err(&mut db, "CREATE TABLE bad (x NUMERIC(5,-1))");
    assert!(e.contains("scale -1"), "{e}");
    // NUMERIC(p) means scale 0.
    db.exec("CREATE TABLE whole (x NUMERIC(3))").unwrap();
    db.exec("INSERT INTO whole VALUES (12.5)").unwrap();
    assert_eq!(scalar(&mut db, "SELECT x FROM whole"), "13");
    let _ = fs::remove_file(&p);
}

#[test]
fn arithmetic_stays_exact() {
    let (mut db, p) = open("arith");
    // The float trap: 0.1 + 0.2 is exactly 0.3.
    assert_eq!(scalar(&mut db, "SELECT 0.1 + 0.2"), "0.3");
    assert_eq!(scalar(&mut db, "SELECT 0.1 + 0.2 = 0.3"), "1");
    assert_eq!(scalar(&mut db, "SELECT 1.50 + 2.5"), "4.00");
    assert_eq!(scalar(&mut db, "SELECT 1.10 * 3"), "3.30");
    assert_eq!(scalar(&mut db, "SELECT 2.5 * -0.25"), "-0.625");
    assert_eq!(scalar(&mut db, "SELECT 1 / 3.0"), "0.33333333333333333333");
    assert_eq!(scalar(&mut db, "SELECT 10.0 / 4"), "2.5000000000000000");
    assert_eq!(scalar(&mut db, "SELECT 10.5 % 3"), "1.5");
    assert_eq!(scalar(&mut db, "SELECT -(1.25)"), "-1.25");
    assert_eq!(
        scalar(&mut db, "SELECT 99999999999999999999 + 1"),
        "100000000000000000000"
    );
    // Mixed: int ⊕ numeric is numeric; numeric ⊕ real is real.
    assert_eq!(scalar(&mut db, "SELECT typeof(2 * 1.5)"), "numeric");
    assert_eq!(scalar(&mut db, "SELECT typeof(1.5 * 2::real)"), "real");
    // Integer arithmetic is unchanged.
    assert_eq!(scalar(&mut db, "SELECT typeof(7 / 2)"), "integer");
    assert_eq!(scalar(&mut db, "SELECT 7 / 2"), "3");

    db.exec("CREATE TABLE line (qty INTEGER, price NUMERIC(10,2), w REAL)")
        .unwrap();
    db.exec("INSERT INTO line VALUES (3, 19.99, 0.5), (7, 0.10, 2.0)")
        .unwrap();
    assert_eq!(
        col(&mut db, "SELECT qty * price FROM line"),
        vec!["59.97", "0.70"]
    );
    assert_eq!(
        col(&mut db, "SELECT price * 1.0825 FROM line"),
        vec!["21.639175", "0.108250"]
    );
    assert_eq!(
        col(&mut db, "SELECT typeof(price * w) FROM line"),
        vec!["real", "real"]
    );
    // Division by zero is an error for NUMERIC (Postgres 22012).
    let e = db.query("SELECT price / 0 FROM line").unwrap_err().message;
    assert_eq!(e, "division by zero");
    let e = db
        .query("SELECT price % 0.0 FROM line")
        .unwrap_err()
        .message;
    assert_eq!(e, "division by zero");
    let _ = fs::remove_file(&p);
}

#[test]
fn comparisons_order_and_grouping_are_numeric() {
    let (mut db, p) = open("cmp");
    db.exec("CREATE TABLE t (id INTEGER, x NUMERIC)").unwrap();
    db.exec(
        "INSERT INTO t VALUES (1, 1.5), (2, 1.50), (3, -2), (4, 10), (5, 0.30000000000000000001)",
    )
    .unwrap();
    assert_eq!(
        col(&mut db, "SELECT id FROM t WHERE x = 1.5 ORDER BY id"),
        vec!["1", "2"]
    );
    assert_eq!(
        col(&mut db, "SELECT id FROM t WHERE x > 0.3 ORDER BY x, id"),
        vec!["5", "1", "2", "4"]
    );
    assert_eq!(col(&mut db, "SELECT id FROM t WHERE x = 10"), vec!["4"]);
    assert_eq!(
        col(&mut db, "SELECT id FROM t WHERE x = '10.000'"),
        vec!["4"]
    );
    assert_eq!(
        col(
            &mut db,
            "SELECT id FROM t WHERE x BETWEEN -2 AND 1.5 ORDER BY id"
        ),
        vec!["1", "2", "3", "5"]
    );
    assert_eq!(
        col(&mut db, "SELECT id FROM t WHERE x IN (10, 99) "),
        vec!["4"]
    );
    // 1.5 and 1.50 are the same value for DISTINCT / GROUP BY.
    assert_eq!(scalar(&mut db, "SELECT count(DISTINCT x) FROM t"), "4");
    assert_eq!(
        col(&mut db, "SELECT count(*) FROM t GROUP BY x ORDER BY x"),
        vec!["1", "1", "2", "1"]
    );
    let _ = fs::remove_file(&p);
}

#[test]
fn aggregates_are_exact() {
    let (mut db, p) = open("agg");
    db.exec("CREATE TABLE t (g TEXT, x NUMERIC(12,2))").unwrap();
    // Ten cents ten times: a float sum would be 0.9999999999999999.
    for _ in 0..10 {
        db.exec("INSERT INTO t VALUES ('a', 0.10)").unwrap();
    }
    db.exec("INSERT INTO t VALUES ('b', 1), ('b', 2), ('b', NULL)")
        .unwrap();
    assert_eq!(
        scalar(&mut db, "SELECT sum(x) FROM t WHERE g = 'a'"),
        "1.00"
    );
    assert_eq!(
        scalar(&mut db, "SELECT avg(x) FROM t WHERE g = 'b'"),
        "1.5000000000000000"
    );
    assert_eq!(scalar(&mut db, "SELECT min(x) FROM t"), "0.10");
    assert_eq!(scalar(&mut db, "SELECT max(x) FROM t"), "2.00");
    assert_eq!(
        col(&mut db, "SELECT sum(x) FROM t GROUP BY g ORDER BY g"),
        vec!["1.00", "3.00"]
    );
    let rs = db.query("SELECT sum(x), avg(x) FROM t").unwrap();
    assert_eq!(rs.types[0], ColumnType::Numeric(None));
    assert_eq!(rs.types[1], ColumnType::Numeric(None));
    assert!(matches!(rs.rows[0][0], Value::Numeric(_)));
    // Relational path (join) folds exactly too.
    db.exec("CREATE TABLE g (name TEXT)").unwrap();
    db.exec("INSERT INTO g VALUES ('a')").unwrap();
    assert_eq!(
        scalar(&mut db, "SELECT sum(t.x) FROM t JOIN g ON t.g = g.name"),
        "1.00"
    );
    let _ = fs::remove_file(&p);
}

#[test]
fn casts_and_rounding_functions() {
    let (mut db, p) = open("cast");
    assert_eq!(scalar(&mut db, "SELECT 3.14159::numeric(5,2)"), "3.14");
    assert_eq!(scalar(&mut db, "SELECT CAST(2.5 AS DECIMAL(3,0))"), "3");
    assert_eq!(scalar(&mut db, "SELECT CAST(-2.5 AS NUMERIC(3,0))"), "-3");
    assert_eq!(scalar(&mut db, "SELECT '12.340'::numeric"), "12.340");
    assert_eq!(scalar(&mut db, "SELECT 7::numeric(6,3)"), "7.000");
    assert_eq!(scalar(&mut db, "SELECT 0.1::real::numeric"), "0.1");
    assert_eq!(scalar(&mut db, "SELECT 2.5::numeric::int"), "3");
    assert_eq!(scalar(&mut db, "SELECT (-2.5)::int"), "-3");
    assert_eq!(scalar(&mut db, "SELECT 1.25::numeric::text"), "1.25");
    assert_eq!(scalar(&mut db, "SELECT typeof(1.25::float8)"), "real");
    let e = db.query("SELECT 123.4::numeric(3,1)").unwrap_err().message;
    assert!(e.starts_with("numeric field overflow"), "{e}");
    let e = db.query("SELECT 'x1'::numeric").unwrap_err().message;
    assert!(
        e.starts_with("invalid input syntax for type numeric"),
        "{e}"
    );

    assert_eq!(scalar(&mut db, "SELECT round(2.345, 2)"), "2.35");
    assert_eq!(scalar(&mut db, "SELECT round(-2.345, 2)"), "-2.35");
    assert_eq!(scalar(&mut db, "SELECT round(2.5)"), "3");
    assert_eq!(scalar(&mut db, "SELECT round(1250.0, -2)"), "1300");
    assert_eq!(scalar(&mut db, "SELECT round(1.5, 3)"), "1.500");
    assert_eq!(scalar(&mut db, "SELECT trunc(2.789, 1)"), "2.7");
    assert_eq!(scalar(&mut db, "SELECT trunc(-2.789)"), "-2");
    assert_eq!(scalar(&mut db, "SELECT abs(-0.05)"), "0.05");
    assert_eq!(scalar(&mut db, "SELECT ceil(-2.1)"), "-2");
    assert_eq!(scalar(&mut db, "SELECT floor(-2.1)"), "-3");
    assert_eq!(scalar(&mut db, "SELECT sign(-0.5)"), "-1");
    assert_eq!(scalar(&mut db, "SELECT mod(10.5, 3)"), "1.5");
    assert_eq!(scalar(&mut db, "SELECT typeof(round(2.345, 2))"), "numeric");
    let _ = fs::remove_file(&p);
}

#[test]
fn bound_parameters_coerce_exactly() {
    let (mut db, p) = open("bind");
    db.exec("CREATE TABLE t (id INTEGER, amt NUMERIC(20,2))")
        .unwrap();
    let mut st = db.prepare("INSERT INTO t VALUES (?, ?)").unwrap();
    st.bind(1, Value::Int(1)).unwrap();
    // Text keeps every digit (beyond f64's 15-17).
    st.bind(2, Value::Text("123456789012345678.995".into()))
        .unwrap();
    st.execute().unwrap();
    st.reset();
    st.bind(1, Value::Int(2)).unwrap();
    // A float converts through its shortest round-trip text.
    st.bind(2, Value::Real(19.99)).unwrap();
    st.execute().unwrap();
    st.reset();
    st.bind(1, Value::Int(3)).unwrap();
    st.bind(2, Value::Int(5)).unwrap();
    st.execute().unwrap();
    drop(st);
    assert_eq!(
        col(&mut db, "SELECT amt FROM t ORDER BY id"),
        vec!["123456789012345679.00", "19.99", "5.00"]
    );
    let mut st = db.prepare("SELECT id FROM t WHERE amt = ?").unwrap();
    st.bind(1, Value::Text("19.990".into())).unwrap();
    assert!(st.step().unwrap());
    assert_eq!(st.column_value(0), Some(&Value::Int(2)));
    drop(st);
    let _ = fs::remove_file(&p);
}

#[test]
fn values_and_typmod_survive_replay() {
    let p = db_path("replay");
    {
        let mut db = Connection::open(&url(&p)).unwrap();
        db.exec("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal NUMERIC(8,3))")
            .unwrap();
        db.exec("INSERT INTO acct VALUES (1, 0.1), (2, 12345.6789)")
            .unwrap();
        db.exec("UPDATE acct SET bal = bal + 0.0005 WHERE id = 1")
            .unwrap();
        db.exec("ALTER TABLE acct ADD COLUMN fee NUMERIC(4,2) DEFAULT 1.5")
            .unwrap();
    }
    let mut db = Connection::open(&url(&p)).unwrap();
    assert_eq!(
        col(&mut db, "SELECT bal FROM acct ORDER BY id"),
        vec!["0.101", "12345.679"]
    );
    let cat = db.catalog();
    let acct = cat.iter().find(|t| t.name == "acct").unwrap();
    assert_eq!(acct.columns[1].ty, ColumnType::Numeric(Some((8, 3))));
    assert_eq!(acct.columns[1].pg_type, "numeric");
    assert_eq!(acct.columns[2].ty, ColumnType::Numeric(Some((4, 2))));
    // The typmod is still enforced after replay.
    db.exec("INSERT INTO acct (id, bal) VALUES (3, 2)").unwrap();
    assert_eq!(scalar(&mut db, "SELECT fee FROM acct WHERE id = 3"), "1.50");
    let e = err(&mut db, "INSERT INTO acct VALUES (4, 123456, 1)");
    assert!(e.starts_with("numeric field overflow"), "{e}");
    let _ = fs::remove_file(&p);
}

#[test]
fn real_and_integer_columns_keep_float_behaviour() {
    let (mut db, p) = open("compat");
    db.exec("CREATE TABLE t (r REAL, d DOUBLE PRECISION, i INTEGER)")
        .unwrap();
    db.exec("INSERT INTO t VALUES (1.5, 0.1, 2.0)").unwrap();
    let rs = db.query("SELECT r, d, i FROM t").unwrap();
    assert!(matches!(rs.rows[0][0], Value::Real(_)));
    assert!(matches!(rs.rows[0][1], Value::Real(_)));
    assert_eq!(rs.rows[0][2], Value::Int(2));
    assert_eq!(rs.types[0], ColumnType::Real);
    assert_eq!(scalar(&mut db, "SELECT r * 2 FROM t"), "3.0");
    let _ = fs::remove_file(&p);
}

/// #155: Postgres 14+ `NaN` / `Infinity` / `-Infinity` in NUMERIC.
#[test]
fn special_values_follow_postgres() {
    let (mut db, p) = open("special");
    // Parsing is case-insensitive and accepts `inf`; rendering is Postgres'.
    for (lit, out) in [
        ("'NaN'", "NaN"),
        ("'nan'", "NaN"),
        ("'Infinity'", "Infinity"),
        ("' +inf '", "Infinity"),
        ("'-INFINITY'", "-Infinity"),
    ] {
        assert_eq!(scalar(&mut db, &format!("SELECT {lit}::numeric")), out);
    }
    // Non-finite REALs cast to the matching special value.
    assert_eq!(scalar(&mut db, "SELECT 'inf'::real::numeric"), "Infinity");
    assert_eq!(scalar(&mut db, "SELECT '-inf'::real::numeric"), "-Infinity");
    assert_eq!(scalar(&mut db, "SELECT 'nan'::real::numeric"), "NaN");
    assert_eq!(scalar(&mut db, "SELECT 'Infinity'::numeric::real"), "inf");

    // Arithmetic.
    for (sql, out) in [
        ("'Infinity'::numeric - 'Infinity'::numeric", "NaN"),
        ("0 * 'Infinity'::numeric", "NaN"),
        ("'Infinity'::numeric * -2", "-Infinity"),
        ("'Infinity'::numeric + 1.5", "Infinity"),
        ("1.5 / 'Infinity'::numeric", "0"),
        ("'NaN'::numeric + 1", "NaN"),
        ("'NaN'::numeric / 0", "NaN"),
        ("'Infinity'::numeric % 3", "NaN"),
        ("7.5 % '-Infinity'::numeric", "7.5"),
        ("-'-Infinity'::numeric", "Infinity"),
    ] {
        assert_eq!(scalar(&mut db, &format!("SELECT {sql}")), out, "{sql}");
    }
    for sql in ["SELECT 1 / 0::numeric", "SELECT 'Infinity'::numeric / 0"] {
        let e = db.query(sql).unwrap_err().message;
        assert_eq!(e, "division by zero", "{sql}");
    }
    let e = db
        .query("SELECT 'NaN'::numeric::integer")
        .unwrap_err()
        .message;
    assert_eq!(e, "cannot convert NaN to bigint");
    let e = db
        .query("SELECT 'inf'::numeric::integer")
        .unwrap_err()
        .message;
    assert_eq!(e, "cannot convert infinity to bigint");

    // Rounding-family functions keep a special value; abs/sign follow Postgres.
    for (sql, out) in [
        ("round('NaN'::numeric, 2)", "NaN"),
        ("trunc('-Infinity'::numeric)", "-Infinity"),
        ("ceil('Infinity'::numeric)", "Infinity"),
        ("floor('NaN'::numeric)", "NaN"),
        ("abs('-Infinity'::numeric)", "Infinity"),
        ("sign('-Infinity'::numeric)", "-1"),
        ("sign('NaN'::numeric)", "NaN"),
    ] {
        assert_eq!(scalar(&mut db, &format!("SELECT {sql}")), out, "{sql}");
    }

    // Storage, comparison, ordering, grouping (also through a B-tree index).
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, n NUMERIC, m NUMERIC(5,2))")
        .unwrap();
    db.exec(
        "INSERT INTO t VALUES (1, 'NaN', 'NaN'), (2, 'Infinity', 1), (3, '-Infinity', 2), \
         (4, 1.5, 3), (5, 'nan', 4)",
    )
    .unwrap();
    let ordered = vec!["-Infinity", "1.5", "Infinity", "NaN", "NaN"];
    assert_eq!(col(&mut db, "SELECT n FROM t ORDER BY n"), ordered);
    assert_eq!(
        scalar(&mut db, "SELECT count(*) FROM t WHERE n = 'NaN'::numeric"),
        "2"
    );
    assert_eq!(
        scalar(&mut db, "SELECT count(*) FROM t WHERE n > 1e300"),
        "3"
    );
    assert_eq!(
        col(&mut db, "SELECT count(*) FROM t GROUP BY n ORDER BY n"),
        vec!["1", "1", "1", "2"]
    );
    db.exec("CREATE INDEX t_n ON t (n)").unwrap();
    assert_eq!(col(&mut db, "SELECT n FROM t ORDER BY n"), ordered);
    assert_eq!(
        col(
            &mut db,
            "SELECT id FROM t WHERE n = 'NaN'::numeric ORDER BY id"
        ),
        vec!["1", "5"]
    );
    assert_eq!(
        col(&mut db, "SELECT id FROM t WHERE n = '-inf'::numeric"),
        vec!["3"]
    );

    // A typmod column takes NaN but rejects an infinity (numeric field overflow).
    assert_eq!(scalar(&mut db, "SELECT m FROM t WHERE id = 1"), "NaN");
    let e = err(&mut db, "INSERT INTO t VALUES (9, 0, 'Infinity')");
    assert!(e.starts_with("numeric field overflow"), "{e}");
    assert!(e.contains("cannot hold an infinite value"), "{e}");
    let e = err(&mut db, "UPDATE t SET m = '-inf' WHERE id = 2");
    assert!(e.starts_with("numeric field overflow"), "{e}");

    // Aggregates.
    assert_eq!(scalar(&mut db, "SELECT sum(n) FROM t"), "NaN");
    assert_eq!(scalar(&mut db, "SELECT min(n) FROM t"), "-Infinity");
    assert_eq!(scalar(&mut db, "SELECT max(n) FROM t"), "NaN");
    assert_eq!(
        scalar(&mut db, "SELECT sum(n) FROM t WHERE id IN (2, 3)"),
        "NaN"
    );
    assert_eq!(
        scalar(&mut db, "SELECT avg(n) FROM t WHERE id IN (2, 4)"),
        "Infinity"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sum(n) OVER (ORDER BY id) FROM t WHERE id IN (2, 4) ORDER BY id DESC LIMIT 1"
        ),
        "Infinity"
    );

    // The values (text in the WAL) survive a replay.
    drop(db);
    let mut db = Connection::open(&url(&p)).unwrap();
    assert_eq!(col(&mut db, "SELECT n FROM t ORDER BY n"), ordered);
    assert_eq!(scalar(&mut db, "SELECT m FROM t WHERE id = 1"), "NaN");
    let _ = fs::remove_file(&p);
}

/// #156: `avg(integer)` and `sum(integer)` are exact NUMERIC, as Postgres'
/// `avg(int)` / `sum(bigint)` — the static type matches the runtime value.
#[test]
fn integer_sum_and_avg_are_numeric() {
    let (mut db, p) = open("intagg");
    db.exec("CREATE TABLE t (g TEXT, x INTEGER, r REAL)")
        .unwrap();
    db.exec("INSERT INTO t VALUES ('a', 1, 0.5), ('a', 2, 0.25), ('b', 9223372036854775807, 1.0)")
        .unwrap();
    db.exec("CREATE TABLE g (name TEXT)").unwrap();
    db.exec("INSERT INTO g VALUES ('a'), ('b')").unwrap();

    let rs = db
        .query("SELECT sum(x), avg(x), sum(r), avg(r) FROM t WHERE g = 'a'")
        .unwrap();
    assert_eq!(cell(&rs, 0, 0).as_deref(), Some("3"));
    assert_eq!(cell(&rs, 0, 1).as_deref(), Some("1.5000000000000000"));
    assert!(matches!(rs.rows[0][0], Value::Numeric(_)));
    assert!(matches!(rs.rows[0][1], Value::Numeric(_)));
    assert!(matches!(rs.rows[0][2], Value::Real(_)));
    assert!(matches!(rs.rows[0][3], Value::Real(_)));
    let numeric = ColumnType::Numeric(None);
    assert_eq!(
        rs.types,
        vec![numeric, numeric, ColumnType::Real, ColumnType::Real]
    );

    // sum never overflows bigint.
    assert_eq!(
        scalar(&mut db, "SELECT sum(x) FROM t"),
        "9223372036854775810"
    );
    assert_eq!(
        col(&mut db, "SELECT avg(x) FROM t GROUP BY g ORDER BY g"),
        // Postgres' division scale: ≥ 16 significant digits, so a 19-digit
        // quotient needs no fraction digits.
        vec!["1.5000000000000000", "9223372036854775807"]
    );
    // Empty input is NULL.
    assert_eq!(scalar(&mut db, "SELECT sum(x) FROM t WHERE x < 0"), "NULL");

    // The relational path and window aggregates type the same way.
    let rs = db
        .query("SELECT sum(t.x), avg(t.x), sum(t.r) FROM t JOIN g ON t.g = g.name")
        .unwrap();
    assert_eq!(rs.types, vec![numeric, numeric, ColumnType::Real]);
    assert_eq!(cell(&rs, 0, 0).as_deref(), Some("9223372036854775810"));
    let rs = db
        .query("SELECT sum(x) OVER (), avg(x) OVER (), sum(r) OVER () FROM t WHERE g = 'a'")
        .unwrap();
    assert_eq!(rs.types, vec![numeric, numeric, ColumnType::Real]);
    assert_eq!(cell(&rs, 0, 1).as_deref(), Some("1.5000000000000000"));
    assert!(matches!(rs.rows[0][0], Value::Numeric(_)));

    // A NUMERIC sum compares and casts back to an integer exactly.
    assert_eq!(
        scalar(&mut db, "SELECT sum(x)::integer FROM t WHERE g = 'a'"),
        "3"
    );
    assert_eq!(
        col(
            &mut db,
            "SELECT g FROM t GROUP BY g HAVING sum(x) > 2 ORDER BY g"
        ),
        vec!["a", "b"]
    );
    let _ = fs::remove_file(&p);
}
