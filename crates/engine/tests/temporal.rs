//! Native date/time types (issue #137): `date`, `time`, `timestamp`,
//! `timestamptz`, `interval` — Postgres text I/O, `+`/`-` arithmetic with
//! Postgres month/day semantics, comparisons / ORDER BY / GROUP BY / MIN/MAX,
//! window functions, `AT TIME ZONE` with named IANA zones (DST) and fixed
//! offsets, the session `TimeZone`, `date_trunc` / `extract` / `date_part`,
//! interval constructors, durability across WAL replay, and backward
//! compatibility of the stage-6C text/epoch library and pre-#137 columns.

use engine::{ColumnType, Connection, ResultSet, TemporalKind, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

fn db_path(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!(
        "twill-temporal-{tag}-{}-{n}.db",
        std::process::id()
    ));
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

fn cell(rs: &ResultSet, row: usize, col: usize) -> String {
    rs.rows[row][col]
        .render()
        .unwrap_or_else(|| "NULL".to_string())
}

fn scalar(db: &mut Connection, sql: &str) -> String {
    let rs = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    cell(&rs, 0, 0)
}

fn col(db: &mut Connection, sql: &str) -> Vec<String> {
    let rs = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    (0..rs.rows.len()).map(|r| cell(&rs, r, 0)).collect()
}

fn err(db: &mut Connection, sql: &str) -> String {
    match db.query(sql) {
        Ok(_) => panic!("expected an error from {sql}"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn literals_and_postgres_text_output() {
    let (mut db, p) = open("lit");
    assert_eq!(scalar(&mut db, "SELECT DATE '2024-02-29'"), "2024-02-29");
    assert_eq!(
        scalar(&mut db, "SELECT '2024-01-31T03:04:05.25Z'::timestamp"),
        "2024-01-31 03:04:05.25"
    );
    assert_eq!(
        scalar(&mut db, "SELECT TIMESTAMPTZ '2024-07-01 12:00:00+07'"),
        "2024-07-01 05:00:00+00"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT CAST('2024-07-01 12:00' AS TIMESTAMP WITH TIME ZONE)"
        ),
        "2024-07-01 12:00:00+00"
    );
    assert_eq!(scalar(&mut db, "SELECT TIME '23:59:59.5'"), "23:59:59.5");
    assert_eq!(scalar(&mut db, "SELECT INTERVAL '30 days'"), "30 days");
    assert_eq!(scalar(&mut db, "SELECT INTERVAL '6 hours'"), "06:00:00");
    assert_eq!(
        scalar(&mut db, "SELECT INTERVAL '1 mon 2 days 03:04:05'"),
        "1 mon 2 days 03:04:05"
    );
    assert_eq!(scalar(&mut db, "SELECT INTERVAL '30' DAY"), "30 days");
    assert_eq!(
        scalar(&mut db, "SELECT '1 year 14 months'::interval"),
        "2 years 2 mons"
    );
    assert_eq!(
        scalar(&mut db, "SELECT 'P1DT2H'::interval"),
        "1 day 02:00:00"
    );
    assert_eq!(
        scalar(&mut db, "SELECT 'infinity'::timestamptz"),
        "infinity"
    );
    assert!(err(&mut db, "SELECT '2024-13-01'::date").contains("out of range"));
    assert!(err(&mut db, "SELECT 'nope'::timestamptz")
        .contains("invalid input syntax for type timestamp with time zone"));
    // typeof() names the native types.
    assert_eq!(scalar(&mut db, "SELECT typeof(DATE '2024-01-01')"), "date");
    let _ = fs::remove_file(&p);
}

#[test]
fn arithmetic_follows_postgres_month_day_semantics() {
    let (mut db, p) = open("arith");
    // date ± integer days, date − date → integer
    assert_eq!(
        scalar(&mut db, "SELECT DATE '2024-02-28' + 2"),
        "2024-03-01"
    );
    assert_eq!(
        scalar(&mut db, "SELECT DATE '2024-03-01' - 1"),
        "2024-02-29"
    );
    assert_eq!(
        scalar(&mut db, "SELECT DATE '2024-03-01' - DATE '2024-01-01'"),
        "60"
    );
    // date ± interval → timestamp; month clamps to the end of the month
    assert_eq!(
        scalar(&mut db, "SELECT DATE '2024-01-31' + INTERVAL '1 month'"),
        "2024-02-29 00:00:00"
    );
    assert_eq!(
        scalar(&mut db, "SELECT DATE '2024-03-31' - INTERVAL '1 mon'"),
        "2024-02-29 00:00:00"
    );
    // timestamp ± interval
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMP '2024-05-10 09:00' - INTERVAL '30 days'"
        ),
        "2024-04-10 09:00:00"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMP '2024-05-10 09:00' - INTERVAL '6 hours'"
        ),
        "2024-05-10 03:00:00"
    );
    // an untyped string next to a timestamp is an interval
    assert_eq!(
        scalar(&mut db, "SELECT TIMESTAMPTZ '2024-05-10 09:00Z' + '1 day'"),
        "2024-05-11 09:00:00+00"
    );
    // timestamp − timestamp → interval (justified to days + time)
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMP '2024-03-02 01:30' - TIMESTAMP '2024-03-01 00:00'"
        ),
        "1 day 01:30:00"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMPTZ '2024-01-01 00:00Z' - TIMESTAMPTZ '2024-01-01 06:00+00'"
        ),
        "-06:00:00"
    );
    // interval algebra
    assert_eq!(
        scalar(&mut db, "SELECT INTERVAL '1 day' + INTERVAL '2 hours'"),
        "1 day 02:00:00"
    );
    assert_eq!(
        scalar(&mut db, "SELECT INTERVAL '1 hour' * 2.5"),
        "02:30:00"
    );
    assert_eq!(scalar(&mut db, "SELECT INTERVAL '1 mon' / 2"), "15 days");
    assert_eq!(scalar(&mut db, "SELECT -INTERVAL '1 day'"), "-1 days");
    // time ± interval wraps
    assert_eq!(
        scalar(&mut db, "SELECT TIME '23:00' + INTERVAL '2 hours'"),
        "01:00:00"
    );
    assert!(err(&mut db, "SELECT DATE '2024-01-01' * 2").contains("operator does not exist"));
    let _ = fs::remove_file(&p);
}

#[test]
fn columns_comparisons_order_group_minmax() {
    let (mut db, p) = open("cols");
    db.exec(
        "CREATE TABLE ev (id INTEGER PRIMARY KEY, day DATE, at TIMESTAMPTZ, \
         local_at TIMESTAMP WITHOUT TIME ZONE, dur INTERVAL, t TIME)",
    )
    .unwrap();
    db.exec("INSERT INTO ev VALUES (1, '2024-01-02', '2024-01-02 10:00:00+07', '2024-01-02 10:00', '1 day', '08:00')")
        .unwrap();
    db.exec("INSERT INTO ev VALUES (2, '2024-01-01', '2024-01-01T23:00:00Z', '2024-01-01 23:00', '25 hours', '09:30')")
        .unwrap();
    db.exec("INSERT INTO ev VALUES (3, '2024-01-02', '2024-01-03 00:00:00+00', '2024-01-03 00:00', '1 mon', '07:15')")
        .unwrap();
    // declared types
    let rs = db
        .query("SELECT day, at, local_at, dur, t FROM ev")
        .unwrap();
    assert_eq!(
        rs.types,
        vec![
            ColumnType::Temporal(TemporalKind::Date),
            ColumnType::Temporal(TemporalKind::TimestampTz),
            ColumnType::Temporal(TemporalKind::Timestamp),
            ColumnType::Temporal(TemporalKind::Interval),
            ColumnType::Temporal(TemporalKind::Time),
        ]
    );
    // comparison against string literals (parsed as the column's type)
    assert_eq!(
        col(
            &mut db,
            "SELECT id FROM ev WHERE at > '2024-01-02 00:00Z' ORDER BY id"
        ),
        ["1", "3"]
    );
    assert_eq!(
        col(
            &mut db,
            "SELECT id FROM ev WHERE day = '2024-01-02' ORDER BY id"
        ),
        ["1", "3"]
    );
    assert_eq!(
        col(
            &mut db,
            "SELECT id FROM ev WHERE at BETWEEN '2024-01-01' AND '2024-01-02 12:00Z' ORDER BY id"
        ),
        ["1", "2"]
    );
    // ORDER BY instants (10:00+07 = 03:00Z sorts after 23:00Z the day before)
    assert_eq!(
        col(&mut db, "SELECT id FROM ev ORDER BY at"),
        ["2", "1", "3"]
    );
    assert_eq!(
        col(&mut db, "SELECT id FROM ev ORDER BY t DESC"),
        ["2", "1", "3"]
    );
    // interval ordering compares spans: 1 day < 25 hours < 1 mon
    assert_eq!(
        col(&mut db, "SELECT id FROM ev ORDER BY dur"),
        ["1", "2", "3"]
    );
    // MIN / MAX keep the type
    let rs = db
        .query("SELECT min(at), max(day), max(dur) FROM ev")
        .unwrap();
    assert_eq!(cell(&rs, 0, 0), "2024-01-01 23:00:00+00");
    assert_eq!(cell(&rs, 0, 1), "2024-01-02");
    assert_eq!(cell(&rs, 0, 2), "1 mon");
    // GROUP BY a date
    assert_eq!(
        col(
            &mut db,
            "SELECT day || ':' || count(*) FROM ev GROUP BY day ORDER BY day"
        ),
        ["2024-01-01:1", "2024-01-02:2"]
    );
    // relative due dates: rows due within 30 days of a reference date
    assert_eq!(
        col(&mut db, "SELECT id FROM ev WHERE at + INTERVAL '6 hours' < TIMESTAMPTZ '2024-01-02 06:00Z' ORDER BY id"),
        ["2"]
    );
    // UPDATE with arithmetic, then a bad value is rejected
    db.exec("UPDATE ev SET day = day + 30 WHERE id = 2")
        .unwrap();
    assert_eq!(
        scalar(&mut db, "SELECT day FROM ev WHERE id = 2"),
        "2024-01-31"
    );
    assert!(db
        .exec("INSERT INTO ev (id, day) VALUES (9, 'not a date')")
        .is_err());
    assert!(db.exec("INSERT INTO ev (id, day) VALUES (9, 42)").is_err());
    let _ = fs::remove_file(&p);
}

#[test]
fn window_functions_over_temporal_values() {
    let (mut db, p) = open("win");
    db.exec("CREATE TABLE s (id INTEGER PRIMARY KEY, g TEXT, at TIMESTAMPTZ)")
        .unwrap();
    db.exec("INSERT INTO s VALUES (1, 'a', '2024-01-01 00:00Z'), (2, 'a', '2024-01-03 12:00Z'), (3, 'b', '2024-01-02 00:00Z')")
        .unwrap();
    let rs = db
        .query(
            "SELECT id, lag(at) OVER (PARTITION BY g ORDER BY at), \
             at - lag(at) OVER (PARTITION BY g ORDER BY at), \
             max(at) OVER (PARTITION BY g), \
             row_number() OVER (ORDER BY at DESC) FROM s ORDER BY id",
        )
        .unwrap();
    assert_eq!(cell(&rs, 0, 1), "NULL");
    assert_eq!(cell(&rs, 1, 1), "2024-01-01 00:00:00+00");
    assert_eq!(cell(&rs, 1, 2), "2 days 12:00:00");
    assert_eq!(cell(&rs, 0, 3), "2024-01-03 12:00:00+00");
    assert_eq!(cell(&rs, 2, 3), "2024-01-02 00:00:00+00");
    assert_eq!(cell(&rs, 1, 4), "1");
    let rs = db
        .query("SELECT id, lead(at) OVER (ORDER BY at) FROM s ORDER BY id")
        .unwrap();
    assert_eq!(cell(&rs, 0, 1), "2024-01-02 00:00:00+00");
    let _ = fs::remove_file(&p);
}

#[test]
fn session_time_zone_and_at_time_zone() {
    let (mut db, p) = open("tz");
    assert_eq!(scalar(&mut db, "SHOW timezone"), "UTC");
    db.exec("CREATE TABLE m (id INTEGER PRIMARY KEY, at TIMESTAMPTZ)")
        .unwrap();
    db.exec("INSERT INTO m VALUES (1, '2024-07-01 05:00:00Z')")
        .unwrap();
    // output follows the session zone (DST-aware)
    db.exec("SET TIME ZONE 'America/New_York'").unwrap();
    assert_eq!(scalar(&mut db, "SHOW TIME ZONE"), "America/New_York");
    assert_eq!(
        scalar(&mut db, "SELECT at FROM m"),
        "2024-07-01 01:00:00-04"
    );
    // input without an offset is read in the session zone (EST in winter)
    assert_eq!(
        scalar(
            &mut db,
            "SELECT '2024-01-15 09:00'::timestamptz AT TIME ZONE 'UTC'"
        ),
        "2024-01-15 14:00:00"
    );
    db.exec("SET timezone = 'Asia/Jakarta'").unwrap();
    assert_eq!(
        scalar(&mut db, "SELECT at FROM m"),
        "2024-07-01 12:00:00+07"
    );
    db.exec("SET timezone TO 'Europe/Amsterdam'").unwrap();
    assert_eq!(
        scalar(&mut db, "SELECT at FROM m"),
        "2024-07-01 07:00:00+02"
    );
    // a numeric SET TIME ZONE is an ISO (east-positive) offset
    db.exec("SET TIME ZONE 7").unwrap();
    assert_eq!(scalar(&mut db, "SHOW timezone"), "<+07>-07");
    assert_eq!(
        scalar(&mut db, "SELECT at FROM m"),
        "2024-07-01 12:00:00+07"
    );
    db.exec("RESET timezone").unwrap();
    assert_eq!(
        scalar(&mut db, "SELECT at FROM m"),
        "2024-07-01 05:00:00+00"
    );
    assert!(err(&mut db, "SET TIME ZONE 'Mars/Olympus'").contains("TimeZone"));

    // AT TIME ZONE: timestamptz → local timestamp, and back.
    assert_eq!(
        scalar(&mut db, "SELECT at AT TIME ZONE 'Asia/Jakarta' FROM m"),
        "2024-07-01 12:00:00"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMP '2024-03-10 12:00' AT TIME ZONE 'America/New_York'"
        ),
        "2024-03-10 16:00:00+00"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMP '2024-03-09 12:00' AT TIME ZONE 'America/New_York'"
        ),
        "2024-03-09 17:00:00+00"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMPTZ '2024-10-27 00:30Z' AT TIME ZONE 'Europe/Amsterdam'"
        ),
        "2024-10-27 02:30:00"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMPTZ '2024-10-27 01:30Z' AT TIME ZONE 'Europe/Amsterdam'"
        ),
        "2024-10-27 02:30:00"
    );
    // fixed offsets: an INTERVAL is ISO; a '+07' string is POSIX (as in Postgres)
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMPTZ '2024-01-01 00:00Z' AT TIME ZONE INTERVAL '+07:00'"
        ),
        "2024-01-01 07:00:00"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMPTZ '2024-01-01 00:00Z' AT TIME ZONE '+07'"
        ),
        "2023-12-31 17:00:00"
    );
    assert!(err(&mut db, "SELECT now() AT TIME ZONE 'Nowhere/Land'").contains("not recognized"));
    // a day added across the US spring-forward keeps the wall time
    db.exec("SET TIME ZONE 'America/New_York'").unwrap();
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMPTZ '2024-03-09 12:00' + INTERVAL '1 day'"
        ),
        "2024-03-10 12:00:00-04"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT TIMESTAMPTZ '2024-03-09 12:00' + INTERVAL '24 hours'"
        ),
        "2024-03-10 13:00:00-04"
    );
    // timezone setting is per connection
    let mut other = Connection::open(&url(&p)).unwrap();
    assert_eq!(
        scalar(&mut other, "SELECT at FROM m"),
        "2024-07-01 05:00:00+00"
    );
    let _ = fs::remove_file(&p);
}

#[test]
fn date_trunc_extract_date_part() {
    let (mut db, p) = open("trunc");
    let ts = "TIMESTAMP '2024-08-14 15:47:12.345678'";
    assert_eq!(
        scalar(&mut db, &format!("SELECT date_trunc('month', {ts})")),
        "2024-08-01 00:00:00"
    );
    assert_eq!(
        scalar(&mut db, &format!("SELECT date_trunc('week', {ts})")),
        "2024-08-12 00:00:00"
    );
    assert_eq!(
        scalar(&mut db, &format!("SELECT date_trunc('hour', {ts})")),
        "2024-08-14 15:00:00"
    );
    assert_eq!(
        scalar(&mut db, &format!("SELECT date_trunc('quarter', {ts})")),
        "2024-07-01 00:00:00"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT date_trunc('hour', INTERVAL '3 days 04:05:06')"
        ),
        "3 days 04:00:00"
    );
    // timestamptz truncation happens in the session / given zone
    assert_eq!(
        scalar(
            &mut db,
            "SELECT date_trunc('day', TIMESTAMPTZ '2024-07-01 20:00Z', 'Asia/Jakarta')"
        ),
        "2024-07-01 17:00:00+00"
    );
    db.exec("SET TIME ZONE 'Asia/Jakarta'").unwrap();
    assert_eq!(
        scalar(
            &mut db,
            "SELECT date_trunc('day', TIMESTAMPTZ '2024-07-01 20:00Z')"
        ),
        "2024-07-02 00:00:00+07"
    );
    db.exec("RESET TIME ZONE").unwrap();
    // extract → NUMERIC (Postgres 14+), date_part → double
    assert_eq!(
        scalar(&mut db, &format!("SELECT extract(year FROM {ts})")),
        "2024"
    );
    assert_eq!(
        scalar(&mut db, &format!("SELECT extract(second FROM {ts})")),
        "12.345678"
    );
    assert_eq!(
        scalar(&mut db, &format!("SELECT extract(dow FROM {ts})")),
        "3"
    );
    assert_eq!(
        scalar(&mut db, &format!("SELECT extract(week FROM {ts})")),
        "33"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT extract(epoch FROM TIMESTAMPTZ '2024-01-01 00:00Z')"
        ),
        "1704067200.000000"
    );
    assert_eq!(
        scalar(&mut db, "SELECT extract(epoch FROM DATE '2024-01-01')"),
        "1704067200"
    );
    assert_eq!(
        scalar(&mut db, "SELECT extract(day FROM INTERVAL '1 mon 2 days')"),
        "2"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT extract(epoch FROM INTERVAL '1 day 1 hour')"
        ),
        "90000.000000"
    );
    assert_eq!(
        scalar(&mut db, &format!("SELECT date_part('hour', {ts})")),
        "15.0"
    );
    assert!(matches!(
        db.query(&format!("SELECT extract(month FROM {ts})"))
            .unwrap()
            .rows[0][0],
        Value::Numeric(_)
    ));
    assert!(err(&mut db, "SELECT extract(hour FROM DATE '2024-01-01')")
        .contains("not supported for type date"));
    let _ = fs::remove_file(&p);
}

#[test]
fn constructors_now_and_justify() {
    let (mut db, p) = open("ctor");
    assert_eq!(
        scalar(&mut db, "SELECT make_interval(0, 1, 0, 2)"),
        "1 mon 2 days"
    );
    assert_eq!(
        scalar(&mut db, "SELECT make_interval(days => 30)"),
        "30 days"
    );
    assert_eq!(
        scalar(&mut db, "SELECT make_interval(hours => 6, mins => 30)"),
        "06:30:00"
    );
    assert_eq!(
        scalar(&mut db, "SELECT make_date(2024, 2, 29)"),
        "2024-02-29"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT make_timestamptz(2024, 7, 1, 9, 0, 0, 'Asia/Jakarta')"
        ),
        "2024-07-01 02:00:00+00"
    );
    assert_eq!(
        scalar(&mut db, "SELECT justify_days(INTERVAL '65 days')"),
        "2 mons 5 days"
    );
    assert_eq!(
        scalar(&mut db, "SELECT justify_hours(INTERVAL '50 hours')"),
        "2 days 02:00:00"
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT age(TIMESTAMP '2024-03-01', TIMESTAMP '2023-01-15')"
        ),
        "1 year 1 mon 15 days"
    );
    assert_eq!(
        scalar(&mut db, "SELECT to_timestamp(0)"),
        "1970-01-01 00:00:00+00"
    );
    // now() is a timestamptz, stable within a statement; current_date a date
    let rs = db
        .query("SELECT now(), current_date, CURRENT_TIMESTAMP, now() = now()")
        .unwrap();
    assert!(matches!(rs.rows[0][0], Value::Temporal(_)));
    assert_eq!(rs.types[0], ColumnType::Temporal(TemporalKind::TimestampTz));
    assert_eq!(rs.types[1], ColumnType::Temporal(TemporalKind::Date));
    assert_eq!(cell(&rs, 0, 3), "1");
    assert!(cell(&rs, 0, 0).ends_with("+00"));
    // DEFAULT now() on a timestamptz column
    db.exec("CREATE TABLE d (id INTEGER PRIMARY KEY, created TIMESTAMPTZ DEFAULT now(), due DATE DEFAULT CURRENT_DATE)")
        .unwrap();
    db.exec("INSERT INTO d (id) VALUES (1)").unwrap();
    let rs = db.query("SELECT created, due FROM d").unwrap();
    assert!(matches!(rs.rows[0][0], Value::Temporal(_)));
    assert!(matches!(rs.rows[0][1], Value::Temporal(_)));
    assert_eq!(
        scalar(
            &mut db,
            "SELECT count(*) FROM d WHERE created > now() - INTERVAL '1 minute'"
        ),
        "1"
    );
    let _ = fs::remove_file(&p);
}

#[test]
fn values_survive_wal_replay() {
    let p = db_path("replay");
    {
        let mut db = Connection::open(&url(&p)).unwrap();
        db.exec("CREATE TABLE r (id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMP, tz TIMESTAMPTZ, t TIME, iv INTERVAL)")
            .unwrap();
        db.exec("INSERT INTO r VALUES (1, '2024-02-29', '2024-02-29 13:14:15.5', '2024-02-29 13:14:15+05:30', '13:14:15', '1 year 2 mons -3 days 04:05:06.7')")
            .unwrap();
        db.exec(
            "INSERT INTO r VALUES (2, '-infinity', 'infinity', NULL, NULL, '-1 days +01:00:00')",
        )
        .unwrap();
    }
    let mut db = Connection::open(&url(&p)).unwrap();
    let rs = db
        .query("SELECT d, ts, tz, t, iv FROM r ORDER BY id")
        .unwrap();
    assert_eq!(rs.types[2], ColumnType::Temporal(TemporalKind::TimestampTz));
    assert_eq!(cell(&rs, 0, 0), "2024-02-29");
    assert_eq!(cell(&rs, 0, 1), "2024-02-29 13:14:15.5");
    assert_eq!(cell(&rs, 0, 2), "2024-02-29 07:44:15+00");
    assert_eq!(cell(&rs, 0, 3), "13:14:15");
    assert_eq!(cell(&rs, 0, 4), "1 year 2 mons -3 days +04:05:06.7");
    assert_eq!(cell(&rs, 1, 0), "-infinity");
    assert_eq!(cell(&rs, 1, 1), "infinity");
    assert_eq!(cell(&rs, 1, 4), "-1 days +01:00:00");
    let _ = fs::remove_file(&p);
}

#[test]
fn text_and_epoch_columns_keep_working() {
    let (mut db, p) = open("compat");
    // The 6C text/epoch library over TEXT and INTEGER columns is unchanged.
    db.exec("CREATE TABLE legacy (id INTEGER PRIMARY KEY, at TEXT, epoch INTEGER, made DATETIME)")
        .unwrap();
    db.exec(
        "INSERT INTO legacy VALUES (1, '2021-07-04 12:30:45', 1625401845, '2021-07-04 12:30:45')",
    )
    .unwrap();
    let rs = db.query("SELECT at, made FROM legacy").unwrap();
    assert_eq!(rs.types, vec![ColumnType::Text, ColumnType::Text]); // DATETIME stays TEXT
    assert_eq!(scalar(&mut db, "SELECT date(at) FROM legacy"), "2021-07-04");
    assert_eq!(
        scalar(&mut db, "SELECT datetime(epoch) FROM legacy"),
        "2021-07-04 12:30:45"
    );
    assert_eq!(
        scalar(&mut db, "SELECT date_trunc('month', at) FROM legacy"),
        "2021-07-01 00:00:00"
    );
    assert_eq!(
        scalar(&mut db, "SELECT extract(year FROM at) FROM legacy"),
        "2021"
    );
    assert_eq!(
        scalar(&mut db, "SELECT strftime('%Y', epoch) FROM legacy"),
        "2021"
    );
    // ...and those helpers accept native values too.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT unixepoch(TIMESTAMPTZ '2021-07-04 12:30:45Z')"
        ),
        "1625401845"
    );
    // Migration path: add a native column, backfill with a cast, then swap.
    db.exec("ALTER TABLE legacy ADD COLUMN at_tz TIMESTAMPTZ")
        .unwrap();
    db.exec("UPDATE legacy SET at_tz = at::timestamptz")
        .unwrap();
    db.exec("UPDATE legacy SET at_tz = to_timestamp(epoch) WHERE at_tz IS NULL")
        .unwrap();
    assert_eq!(
        scalar(&mut db, "SELECT at_tz + INTERVAL '30 days' FROM legacy"),
        "2021-08-03 12:30:45+00"
    );
    // a native value stored into a TEXT column keeps the Postgres text form
    db.exec("UPDATE legacy SET at = TIMESTAMPTZ '2022-01-01 00:00Z'")
        .unwrap();
    assert_eq!(
        scalar(&mut db, "SELECT at FROM legacy"),
        "2022-01-01 00:00:00+00"
    );
    // ...then drop the text column and rename the native one into its place.
    db.exec("ALTER TABLE legacy DROP COLUMN made").unwrap();
    db.exec("ALTER TABLE legacy RENAME COLUMN at_tz TO created_at")
        .unwrap();
    let rs = db.query("SELECT created_at FROM legacy").unwrap();
    assert_eq!(
        rs.types,
        vec![ColumnType::Temporal(TemporalKind::TimestampTz)]
    );
    // columns whose names contain type words keep their affinity
    db.exec("CREATE TABLE names (updated_at TEXT, interval_s INTEGER)")
        .unwrap();
    let rs = db
        .query("SELECT updated_at, interval_s FROM names")
        .unwrap();
    assert_eq!(rs.types, vec![ColumnType::Text, ColumnType::Integer]);
    let _ = fs::remove_file(&p);
}

#[test]
fn foreign_keys_and_purge_handle_temporal_values() {
    // #137 × #133: equal date/time values are equal FK keys (a timestamptz
    // given with a different offset is the same instant) and a violation
    // renders the key as SQL text.
    let p = db_path("fk");
    {
        let mut db = Connection::open(&url(&p)).unwrap();
        db.exec("CREATE TABLE slot (at TIMESTAMPTZ PRIMARY KEY, label TEXT)")
            .unwrap();
        db.exec("CREATE TABLE booking (id INTEGER PRIMARY KEY, at TIMESTAMPTZ REFERENCES slot(at), day DATE)")
            .unwrap();
        db.exec("INSERT INTO slot VALUES ('2024-07-01 12:00:00+07', 'noon WIB')")
            .unwrap();
        db.exec("INSERT INTO booking VALUES (1, '2024-07-01 05:00:00Z', '2024-07-01')")
            .unwrap();
        let e = db
            .exec("INSERT INTO booking VALUES (2, '2024-07-01 06:00:00Z', '2024-07-01')")
            .unwrap_err()
            .to_string();
        assert!(e.contains("2024-07-01 06:00:00+00"), "{e}");
        // #139: the purge base image replays live rows with the new WAL tags.
        db.exec("INSERT INTO booking VALUES (3, NULL, '2024-02-29')")
            .unwrap();
        db.exec("DELETE FROM booking WHERE id = 3").unwrap();
        db.purge_history(engine::PurgeOptions::new(engine::PurgeHorizon::Head))
            .unwrap();
    }
    let mut db = Connection::open(&url(&p)).unwrap();
    let rs = db.query("SELECT at, day FROM booking").unwrap();
    assert_eq!(cell(&rs, 0, 0), "2024-07-01 05:00:00+00");
    assert_eq!(cell(&rs, 0, 1), "2024-07-01");
    assert_eq!(rs.types[0], ColumnType::Temporal(TemporalKind::TimestampTz));
    assert!(db
        .exec("INSERT INTO booking VALUES (4, '2024-07-02 00:00Z', NULL)")
        .is_err());
    db.exec("INSERT INTO booking VALUES (4, '2024-07-01 14:00:00+09', NULL)")
        .unwrap();
    let _ = fs::remove_file(&p);
}

#[test]
fn read_only_open_reads_temporal_columns() {
    // #137 × #142: a `?mode=ro` snapshot replays and reads native date/time.
    let p = db_path("ro");
    {
        let mut db = Connection::open(&url(&p)).unwrap();
        db.exec("CREATE TABLE r (id INTEGER PRIMARY KEY, d DATE, at TIMESTAMPTZ, iv INTERVAL)")
            .unwrap();
        db.exec("INSERT INTO r VALUES (1, '2024-02-29', '2024-02-29 12:00+07', '1 day 02:00:00')")
            .unwrap();
    }
    let mut ro = Connection::open(&format!("{}?mode=ro", url(&p))).unwrap();
    let rs = ro
        .query("SELECT d + 1, at, iv * 2 FROM r WHERE at < now()")
        .unwrap();
    assert_eq!(cell(&rs, 0, 0), "2024-03-01");
    assert_eq!(cell(&rs, 0, 1), "2024-02-29 05:00:00+00");
    assert_eq!(cell(&rs, 0, 2), "2 days 04:00:00");
    ro.exec("SET TIME ZONE 'Asia/Jakarta'").unwrap();
    assert_eq!(
        scalar(&mut ro, "SELECT at FROM r"),
        "2024-02-29 12:00:00+07"
    );
    assert!(ro.exec("INSERT INTO r (id) VALUES (2)").is_err());
    let _ = fs::remove_file(&p);
}

#[test]
fn date_foreign_keys_match_and_zone_does_not_matter() {
    let (mut db, p) = open("fkdate");
    db.exec("CREATE TABLE cal (day DATE PRIMARY KEY)").unwrap();
    db.exec("CREATE TABLE shift (id INTEGER PRIMARY KEY, day DATE REFERENCES cal(day), at TIMESTAMPTZ REFERENCES slot2(at))")
        .unwrap_err(); // slot2 does not exist yet
    db.exec("CREATE TABLE slot2 (at TIMESTAMPTZ PRIMARY KEY)")
        .unwrap();
    db.exec("CREATE TABLE shift (id INTEGER PRIMARY KEY, day DATE REFERENCES cal(day), at TIMESTAMPTZ REFERENCES slot2(at))")
        .unwrap();
    db.exec("INSERT INTO cal VALUES ('2024-02-29')").unwrap();
    db.exec("INSERT INTO slot2 VALUES ('2024-02-29 09:00Z')")
        .unwrap();
    db.exec("SET TIME ZONE 'America/New_York'").unwrap();
    // Same instant, written in the session zone (EST = UTC-5).
    db.exec("INSERT INTO shift VALUES (1, DATE '2024-02-29', '2024-02-29 04:00')")
        .unwrap();
    let e = db
        .exec("INSERT INTO shift VALUES (2, '2024-03-01', NULL)")
        .unwrap_err()
        .to_string();
    assert!(e.contains("(day)=(2024-03-01)"), "{e}");
    let _ = fs::remove_file(&p);
}
