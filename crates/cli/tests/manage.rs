//! Behaviour tests for the `twilldb` management half (spec 19), built only with
//! the `manage` feature. Each command is driven through the test-facing
//! `manage::run` / `manage::shell_str` wrappers against a temp `file://`
//! database, so output is asserted without spawning a process or capturing
//! stdout. Migration apply / idempotency / drift are covered end-to-end.

use std::fs;
use std::path::PathBuf;

use twilldb_cli::manage;

/// A unique scratch directory under the OS temp dir for one test.
fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "twilldb-manage-{tag}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// A `file://` URL for a fresh database file under `dir`.
fn db_url(dir: &std::path::Path) -> String {
    format!("file://{}", dir.join("test.db").display())
}

fn args(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|s| s.to_string()).collect()
}

/// Run `migrate <sub> …`, returning its output.
fn migrate(parts: &[&str]) -> Result<String, String> {
    manage::run("migrate", &args(parts))
}

#[test]
fn sql_runs_ddl_dml_and_select() {
    let dir = scratch("sql");
    let url = db_url(&dir);

    manage::run("sql", &args(&[&url, "CREATE TABLE t (a integer, b text)"])).unwrap();
    let ins = manage::run("sql", &args(&[&url, "INSERT INTO t VALUES (1, 'x')"])).unwrap();
    assert!(ins.contains("1 row(s) affected"), "got: {ins}");

    let table = manage::run("sql", &args(&[&url, "SELECT a, b FROM t"])).unwrap();
    assert!(table.contains(" a "), "header missing: {table}");
    assert!(table.contains(" x "), "value missing: {table}");
    assert!(table.contains("(1 row(s))"), "footer missing: {table}");

    let json = manage::run("sql", &args(&[&url, "SELECT a, b FROM t", "--json"])).unwrap();
    assert_eq!(json, "[{\"a\":1,\"b\":\"x\"}]");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn tables_and_describe_reflect_schema() {
    let dir = scratch("describe");
    let url = db_url(&dir);
    manage::run(
        "sql",
        &args(&[
            &url,
            "CREATE TABLE books (id integer primary key, title text NOT NULL, author_id integer)",
        ]),
    )
    .unwrap();

    let tables = manage::run("tables", &args(&[&url])).unwrap();
    assert!(tables.contains("books"), "got: {tables}");

    let desc = manage::run("describe", &args(&[&url, "books"])).unwrap();
    assert!(desc.contains("title"), "columns missing: {desc}");
    assert!(desc.contains("NOT NULL"), "nullability missing: {desc}");
    assert!(desc.contains("PK"), "primary key missing: {desc}");

    // A missing table is a runtime error, not a panic.
    let err = manage::run("describe", &args(&[&url, "nope"])).unwrap_err();
    assert!(err.contains("no such table"), "got: {err}");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn gen_types_maps_storage_classes() {
    let dir = scratch("gentypes");
    let url = db_url(&dir);
    manage::run(
        "sql",
        &args(&[
            &url,
            "CREATE TABLE items (id integer NOT NULL, embedding vector(3), tag text NOT NULL)",
        ]),
    )
    .unwrap();

    let ts = manage::run("gen", &args(&["types", &url])).unwrap();
    assert!(ts.contains("export interface Items {"), "got: {ts}");
    assert!(ts.contains("id: number;"), "integer mapping: {ts}");
    assert!(
        ts.contains("embedding: number[] | null;"),
        "vector + nullable mapping: {ts}"
    );
    assert!(ts.contains("tag: string;"), "text NOT NULL mapping: {ts}");

    // `--out` writes the file and reports it.
    let out = dir.join("types.ts");
    let msg = manage::run(
        "gen",
        &args(&["types", &url, "--out", out.to_str().unwrap()]),
    )
    .unwrap();
    assert!(msg.contains("wrote"));
    let written = fs::read_to_string(&out).unwrap();
    assert!(written.contains("export interface Items"));

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn migrate_new_writes_timestamped_file() {
    let dir = scratch("mignew");
    let mdir = dir.join("migrations");
    let mdir_s = mdir.to_str().unwrap();

    let msg = migrate(&["new", "add users", "--dir", mdir_s]).unwrap();
    assert!(msg.contains("created"), "got: {msg}");

    let entries: Vec<_> = fs::read_dir(&mdir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(entries.len(), 1);
    let name = &entries[0];
    // <14-digit timestamp>_add_users.sql — spaces slugified to underscores.
    assert!(name.ends_with("_add_users.sql"), "got: {name}");
    let stamp = name.split('_').next().unwrap();
    assert_eq!(stamp.len(), 14, "timestamp prefix: {name}");
    assert!(stamp.chars().all(|c| c.is_ascii_digit()));

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn migrate_up_applies_pending_and_is_idempotent() {
    let dir = scratch("migup");
    let url = db_url(&dir);
    let mdir = dir.join("migrations");
    fs::create_dir_all(&mdir).unwrap();
    // 0001: DDL + DML. 0002: DML-only. Each file applies in one transaction.
    fs::write(
        mdir.join("0001_init.sql"),
        "CREATE TABLE t (id integer primary key, n integer);\nINSERT INTO t VALUES (1, 10);",
    )
    .unwrap();
    fs::write(
        mdir.join("0002_more.sql"),
        "INSERT INTO t VALUES (2, 20);\nINSERT INTO t VALUES (3, 30);",
    )
    .unwrap();
    let mdir_s = mdir.to_str().unwrap();

    let first = migrate(&["up", &url, "--dir", mdir_s]).unwrap();
    assert!(first.contains("applied 0001_init"), "got: {first}");
    assert!(first.contains("applied 0002_more"), "got: {first}");
    assert!(first.contains("2 migration(s) applied"), "got: {first}");

    // Data landed.
    let json = manage::run(
        "sql",
        &args(&[&url, "SELECT count(*) AS c FROM t", "--json"]),
    )
    .unwrap();
    assert_eq!(json, "[{\"c\":3}]");

    // Re-running is a no-op.
    let second = migrate(&["up", &url, "--dir", mdir_s]).unwrap();
    assert!(second.contains("up to date"), "got: {second}");

    // Status reports both applied.
    let status = migrate(&["status", &url, "--dir", mdir_s]).unwrap();
    assert!(status.contains("[applied] 0001_init"), "got: {status}");
    assert!(status.contains("[applied] 0002_more"), "got: {status}");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn migrate_preserves_non_ascii_text() {
    // The statement splitter walked bytes and pushed each as a `char`, so every
    // multi-byte UTF-8 sequence was re-encoded as Latin-1 mojibake ('café' was
    // stored as 'cafÃ©'). Migrations and seeds must round-trip text exactly.
    let dir = scratch("migutf8");
    let url = db_url(&dir);
    let mdir = dir.join("migrations");
    fs::create_dir_all(&mdir).unwrap();
    fs::write(
        mdir.join("0001_utf8.sql"),
        "-- naïve comment; with a semicolon\nCREATE TABLE \"città\" (id integer primary key, s text);\n\
         INSERT INTO \"città\" VALUES (1, 'café ☕ 日本; ok');",
    )
    .unwrap();
    let out = migrate(&["up", &url, "--dir", mdir.to_str().unwrap()]).unwrap();
    assert!(out.contains("applied 0001_utf8"), "got: {out}");
    let json = manage::run("sql", &args(&[&url, "SELECT s FROM \"città\"", "--json"])).unwrap();
    assert_eq!(json, "[{\"s\":\"café ☕ 日本; ok\"}]");
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn migrate_detects_checksum_drift() {
    let dir = scratch("migdrift");
    let url = db_url(&dir);
    let mdir = dir.join("migrations");
    fs::create_dir_all(&mdir).unwrap();
    let file = mdir.join("0001_init.sql");
    fs::write(&file, "CREATE TABLE t (id integer);").unwrap();
    let mdir_s = mdir.to_str().unwrap();

    migrate(&["up", &url, "--dir", mdir_s]).unwrap();

    // Edit the already-applied file — drift.
    fs::write(&file, "CREATE TABLE t (id integer, extra text);").unwrap();

    let status = migrate(&["status", &url, "--dir", mdir_s]).unwrap();
    assert!(
        status.contains("DRIFT"),
        "status should flag drift: {status}"
    );

    let up = migrate(&["up", &url, "--dir", mdir_s]).unwrap();
    assert!(up.contains("checksum drift"), "up should warn: {up}");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn migrate_up_stops_on_failure() {
    let dir = scratch("migfail");
    let url = db_url(&dir);
    let mdir = dir.join("migrations");
    fs::create_dir_all(&mdir).unwrap();
    fs::write(mdir.join("0001_ok.sql"), "CREATE TABLE t (id integer);").unwrap();
    // References a column that does not exist → the statement fails.
    fs::write(
        mdir.join("0002_bad.sql"),
        "INSERT INTO t (nope) VALUES (1);",
    )
    .unwrap();
    let mdir_s = mdir.to_str().unwrap();

    let err = migrate(&["up", &url, "--dir", mdir_s]).unwrap_err();
    assert!(
        err.contains("0002_bad"),
        "names the failing migration: {err}"
    );

    // 0001 stayed applied; 0002 is still pending.
    let status = migrate(&["status", &url, "--dir", mdir_s]).unwrap();
    assert!(status.contains("[applied] 0001_ok"), "got: {status}");
    assert!(status.contains("[pending] 0002_bad"), "got: {status}");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn seed_runs_a_script() {
    let dir = scratch("seed");
    let url = db_url(&dir);
    manage::run("sql", &args(&[&url, "CREATE TABLE t (a integer)"])).unwrap();
    let seedfile = dir.join("seed.sql");
    fs::write(
        &seedfile,
        "INSERT INTO t VALUES (1);\nINSERT INTO t VALUES (2);",
    )
    .unwrap();

    let msg = manage::run("seed", &args(&[&url, seedfile.to_str().unwrap()])).unwrap();
    assert!(msg.contains("2 statement"), "got: {msg}");

    let json = manage::run(
        "sql",
        &args(&[&url, "SELECT count(*) AS c FROM t", "--json"]),
    )
    .unwrap();
    assert_eq!(json, "[{\"c\":2}]");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn stats_reports_counters() {
    let dir = scratch("stats");
    let url = db_url(&dir);
    manage::run("sql", &args(&[&url, "CREATE TABLE t (a integer)"])).unwrap();
    manage::run("sql", &args(&[&url, "INSERT INTO t VALUES (1)"])).unwrap();

    let stats = manage::run("stats", &args(&[&url])).unwrap();
    assert!(stats.contains("committed_lsn"), "got: {stats}");
    assert!(stats.contains("storage.wal_appends"), "got: {stats}");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn shell_runs_statements_and_dot_commands() {
    let dir = scratch("shell");
    let url = db_url(&dir);
    manage::run("sql", &args(&[&url, "CREATE TABLE t (a integer, b text)"])).unwrap();

    let input = "INSERT INTO t VALUES (7, 'hi');\n\
                 SELECT a, b FROM t;\n\
                 .tables\n\
                 .quit\n";
    let out = manage::shell_str(&url, input).unwrap();
    assert!(out.contains("1 row(s) affected"), "insert echoed: {out}");
    assert!(out.contains(" hi "), "select rendered: {out}");
    assert!(out.contains("t"), ".tables listed: {out}");

    fs::remove_dir_all(&dir).ok();
}

// ---- Milestone 2: branches, db reset, schema dump, serve ----------------

#[test]
fn branch_create_list_delete() {
    let dir = scratch("branch");
    let url = db_url(&dir);
    manage::run("sql", &args(&[&url, "CREATE TABLE t (a integer)"])).unwrap();
    manage::run("sql", &args(&[&url, "INSERT INTO t VALUES (1)"])).unwrap();

    // No branches on a fresh database.
    let empty = manage::run("branch", &args(&["list", &url])).unwrap();
    assert!(empty.contains("no branches"), "got: {empty}");

    // Create one — reported with its id and a #branch= address.
    let created = manage::run("branch", &args(&["create", &url, "feature"])).unwrap();
    assert!(created.contains("created branch 1"), "got: {created}");
    assert!(created.contains("#branch=1"), "got: {created}");

    // List shows it.
    let list = manage::run("branch", &args(&["list", &url])).unwrap();
    assert!(list.contains("#branch=1"), "got: {list}");

    // Delete it; the namespace is empty again.
    let del = manage::run("branch", &args(&["delete", &url, "1"])).unwrap();
    assert!(del.contains("deleted branch 1"), "got: {del}");
    let after = manage::run("branch", &args(&["list", &url])).unwrap();
    assert!(after.contains("no branches"), "got: {after}");

    // A non-numeric branch id is a usage error, not a panic.
    let bad = manage::run("branch", &args(&["delete", &url, "nope"])).unwrap_err();
    assert!(bad.contains("must be a number"), "got: {bad}");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn branch_writes_are_isolated_from_base() {
    let dir = scratch("branchiso");
    let url = db_url(&dir);
    manage::run("sql", &args(&[&url, "CREATE TABLE t (a integer)"])).unwrap();
    manage::run("sql", &args(&[&url, "INSERT INTO t VALUES (1)"])).unwrap();
    manage::run("branch", &args(&["create", &url, "b"])).unwrap();

    // Write through the branch address; the base must not see it.
    let branch_url = format!("{url}#branch=1");
    manage::run("sql", &args(&[&branch_url, "INSERT INTO t VALUES (2)"])).unwrap();

    let on_branch = manage::run(
        "sql",
        &args(&[&branch_url, "SELECT count(*) AS c FROM t", "--json"]),
    )
    .unwrap();
    assert_eq!(on_branch, "[{\"c\":2}]");
    let on_base = manage::run(
        "sql",
        &args(&[&url, "SELECT count(*) AS c FROM t", "--json"]),
    )
    .unwrap();
    assert_eq!(on_base, "[{\"c\":1}]", "base must be untouched");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn migrate_up_branch_previews_without_touching_base() {
    let dir = scratch("migbranch");
    let url = db_url(&dir);
    let mdir = dir.join("migrations");
    fs::create_dir_all(&mdir).unwrap();
    fs::write(
        mdir.join("0001_init.sql"),
        "CREATE TABLE t (id integer primary key);",
    )
    .unwrap();
    let mdir_s = mdir.to_str().unwrap();

    let out = manage::run(
        "migrate",
        &args(&["up", &url, "--dir", mdir_s, "--branch", "preview"]),
    )
    .unwrap();
    assert!(out.contains("applied 0001_init"), "got: {out}");
    assert!(out.contains("previewed on branch 1"), "got: {out}");

    // The base is untouched — the migration applied only to the branch.
    let base_tables = manage::run("tables", &args(&[&url])).unwrap();
    assert!(
        base_tables.contains("no tables"),
        "base must be untouched: {base_tables}"
    );
    let branch_tables = manage::run("tables", &args(&[&format!("{url}#branch=1")])).unwrap();
    assert!(
        branch_tables.contains("t ("),
        "branch has it: {branch_tables}"
    );

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn db_reset_is_safe_by_default_and_rebuilds() {
    let dir = scratch("dbreset");
    let url = db_url(&dir);
    let mdir = dir.join("migrations");
    fs::create_dir_all(&mdir).unwrap();
    fs::write(
        mdir.join("0001_init.sql"),
        "CREATE TABLE t (id integer primary key, n integer);",
    )
    .unwrap();
    let mdir_s = mdir.to_str().unwrap();

    manage::run("migrate", &args(&["up", &url, "--dir", mdir_s])).unwrap();
    manage::run("sql", &args(&[&url, "CREATE TABLE stray (x integer)"])).unwrap();

    // A non-empty database refuses to reset without --force.
    let refused = manage::run("db", &args(&["reset", &url, "--dir", mdir_s])).unwrap_err();
    assert!(refused.contains("--force"), "got: {refused}");

    // With --force + --seed: drop everything, re-migrate, re-seed.
    let seed = dir.join("seed.sql");
    fs::write(&seed, "INSERT INTO t VALUES (1, 10);").unwrap();
    let out = manage::run(
        "db",
        &args(&[
            "reset",
            &url,
            "--dir",
            mdir_s,
            "--seed",
            seed.to_str().unwrap(),
            "--force",
        ]),
    )
    .unwrap();
    assert!(out.contains("dropped"), "got: {out}");
    assert!(out.contains("1 migration(s) applied"), "got: {out}");
    assert!(out.contains("seeded"), "got: {out}");

    // The stray table is gone; t exists with exactly the seeded row.
    let tables = manage::run("tables", &args(&[&url])).unwrap();
    assert!(!tables.contains("stray"), "stray dropped: {tables}");
    let json = manage::run("sql", &args(&[&url, "SELECT n FROM t", "--json"])).unwrap();
    assert_eq!(json, "[{\"n\":10}]");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn date_time_columns_in_gen_types_and_schema_dump() {
    // #137: native date/time columns map to TS strings (the embedded ABI hands
    // back Postgres text) and dump as re-parseable Postgres type names.
    let dir = scratch("temporal");
    let url = db_url(&dir);
    manage::run(
        "sql",
        &args(&[
            &url,
            "CREATE TABLE ev (id integer primary key, day date NOT NULL, \
             at timestamp with time zone DEFAULT now(), local_at timestamp, \
             dur interval, t time)",
        ]),
    )
    .unwrap();
    let ts = manage::run("gen", &args(&["types", &url])).unwrap();
    assert!(ts.contains("day: string;"), "date mapping: {ts}");
    assert!(
        ts.contains("at: string | null;"),
        "timestamptz mapping: {ts}"
    );
    assert!(ts.contains("dur: string | null;"), "interval mapping: {ts}");

    let dump = manage::run("schema", &args(&["dump", &url])).unwrap();
    for want in [
        "day date NOT NULL",
        "at timestamptz DEFAULT",
        "local_at timestamp",
        "dur interval",
        "t time",
    ] {
        assert!(dump.contains(want), "{want}: {dump}");
    }
    // The dump re-parses into the same native types.
    let dir2 = scratch("temporal2");
    let url2 = db_url(&dir2);
    for stmt in dump.split(';') {
        let s = stmt.trim();
        if !s.is_empty() {
            manage::run("sql", &args(&[&url2, s])).unwrap();
        }
    }
    let d = manage::run("describe", &args(&[&url2, "ev"])).unwrap();
    assert!(
        d.contains("timestamptz") && d.contains("interval"),
        "got: {d}"
    );
    // Values render in Postgres text form.
    manage::run(
        "sql",
        &args(&[
            &url,
            "INSERT INTO ev (id, day, at) VALUES (1, '2024-01-31', '2024-01-31 10:00+07')",
        ]),
    )
    .unwrap();
    let out = manage::run(
        "sql",
        &args(&[&url, "SELECT day + INTERVAL '1 month', at FROM ev"]),
    )
    .unwrap();
    assert!(out.contains("2024-02-29 00:00:00"), "got: {out}");
    assert!(out.contains("2024-01-31 03:00:00+00"), "got: {out}");

    fs::remove_dir_all(&dir).ok();
    fs::remove_dir_all(&dir2).ok();
}

#[test]
fn schema_dump_reconstructs_reparseable_ddl() {
    let dir = scratch("schemadump");
    let url = db_url(&dir);
    manage::run(
        "sql",
        &args(&[
            &url,
            "CREATE TABLE authors (id integer primary key, name text NOT NULL, \
             email text UNIQUE, country text DEFAULT 'US')",
        ]),
    )
    .unwrap();
    manage::run(
        "sql",
        &args(&[
            &url,
            "CREATE TABLE books (id integer primary key, title text NOT NULL, \
             author_id integer REFERENCES authors(id), embedding vector(3))",
        ]),
    )
    .unwrap();

    // User indexes (#134) follow the tables; constraint-backed ones do not.
    for ix in [
        "CREATE INDEX books_author ON books (author_id)",
        "CREATE UNIQUE INDEX authors_lname ON authors ((lower(name))) WHERE country <> 'XX'",
        "CREATE INDEX books_emb ON books USING hnsw (embedding)",
    ] {
        manage::run("sql", &args(&[&url, ix])).unwrap();
    }

    let dump = manage::run("schema", &args(&["dump", &url])).unwrap();
    assert!(
        dump.contains("CREATE INDEX books_author ON books USING btree (author_id);"),
        "btree index: {dump}"
    );
    assert!(
        dump.contains("CREATE UNIQUE INDEX authors_lname ON authors USING btree ((lower(name))) WHERE (country <> 'XX');"),
        "expression/partial index: {dump}"
    );
    assert!(
        dump.contains("CREATE INDEX books_emb ON books USING hnsw (embedding)"),
        "hnsw: {dump}"
    );
    assert!(
        !dump.contains("authors_pkey"),
        "constraint index re-emitted: {dump}"
    );
    assert!(dump.contains("CREATE TABLE authors ("), "got: {dump}");
    assert!(dump.contains("id integer PRIMARY KEY"), "pk inline: {dump}");
    assert!(dump.contains("name text NOT NULL"), "not null: {dump}");
    assert!(dump.contains("email text UNIQUE"), "unique: {dump}");
    assert!(
        dump.contains("country text DEFAULT 'US'"),
        "default: {dump}"
    );
    assert!(dump.contains("embedding vector(3)"), "vector type: {dump}");
    assert!(
        dump.contains("FOREIGN KEY (author_id) REFERENCES authors (id)"),
        "fk: {dump}"
    );

    // The dump re-parses: replaying it into a fresh database reproduces the shape.
    let dir2 = scratch("schemadump2");
    let url2 = db_url(&dir2);
    for stmt in dump.split(';') {
        let s = stmt.trim();
        if !s.is_empty() {
            manage::run("sql", &args(&[&url2, s])).unwrap();
        }
    }
    let tables = manage::run("tables", &args(&[&url2])).unwrap();
    assert!(tables.contains("authors"), "got: {tables}");
    assert!(tables.contains("books"), "got: {tables}");
    let plan = manage::run(
        "sql",
        &args(&[&url2, "EXPLAIN SELECT id FROM books WHERE author_id = 1"]),
    )
    .unwrap();
    assert!(
        plan.contains("books_author"),
        "replayed index unused: {plan}"
    );

    fs::remove_dir_all(&dir).ok();
    fs::remove_dir_all(&dir2).ok();
}

/// #133: `db reset` drops tables linked by enforced foreign keys in any order.
#[test]
fn db_reset_drops_fk_linked_tables() {
    let dir = scratch("resetfk");
    let url = db_url(&dir);
    for stmt in [
        "CREATE TABLE a (id integer PRIMARY KEY)",
        "CREATE TABLE b (id integer PRIMARY KEY, a integer REFERENCES a(id))",
        "INSERT INTO a VALUES (1)",
        "INSERT INTO b VALUES (1, 1)",
    ] {
        manage::run("sql", &args(&[&url, stmt])).unwrap();
    }
    let mig = dir.join("migrations");
    fs::create_dir_all(&mig).unwrap();
    let out = manage::run(
        "db",
        &args(&["reset", &url, "--force", "--dir", mig.to_str().unwrap()]),
    )
    .unwrap();
    assert!(out.contains("dropped 2 table(s)"), "got: {out}");
    fs::remove_dir_all(&dir).ok();
}

/// #133: `schema dump` round-trips foreign-key actions and constraint names,
/// orders tables so references resolve on replay (not alphabetically), and
/// emits a reference cycle as a trailing `ALTER TABLE … ADD CONSTRAINT` — over
/// both the embedded and `postgres://` transports.
#[test]
fn schema_dump_round_trips_fk_actions() {
    let dir = scratch("fkdump");
    let url = db_url(&dir);
    for stmt in [
        "CREATE TABLE zeta (id integer PRIMARY KEY)",
        "CREATE TABLE alpha (id integer PRIMARY KEY, z integer REFERENCES zeta(id) \
         ON DELETE CASCADE ON UPDATE SET NULL)",
        "CREATE TABLE node (id integer PRIMARY KEY, parent integer REFERENCES node(id) ON DELETE CASCADE)",
        "CREATE TABLE a1 (id integer PRIMARY KEY, b integer)",
        "CREATE TABLE b1 (id integer PRIMARY KEY, a integer REFERENCES a1(id) ON DELETE RESTRICT)",
        "ALTER TABLE a1 ADD CONSTRAINT a1_b FOREIGN KEY (b) REFERENCES b1(id) ON DELETE SET NULL",
    ] {
        manage::run("sql", &args(&[&url, stmt])).unwrap();
    }
    let dump = manage::run("schema", &args(&["dump", &url])).unwrap();
    assert!(
        dump.contains(
            "CONSTRAINT alpha_z_fkey FOREIGN KEY (z) REFERENCES zeta (id) ON DELETE CASCADE ON UPDATE SET NULL"
        ),
        "actions: {dump}"
    );
    assert!(
        dump.find("CREATE TABLE zeta").unwrap() < dump.find("CREATE TABLE alpha").unwrap(),
        "dependency order: {dump}"
    );
    assert!(
        dump.contains("ALTER TABLE a1 ADD CONSTRAINT a1_b FOREIGN KEY (b) REFERENCES b1 (id) ON DELETE SET NULL;")
            || dump.contains("ALTER TABLE b1 ADD CONSTRAINT b1_a_fkey"),
        "cycle deferred: {dump}"
    );
    let desc = manage::run("describe", &args(&[&url, "alpha"])).unwrap();
    assert!(desc.contains("ON DELETE CASCADE"), "describe: {desc}");

    // Replaying the dump reproduces the same dump (actions and names included).
    let dir2 = scratch("fkdump2");
    let url2 = db_url(&dir2);
    for stmt in dump.split(';') {
        let s = stmt.trim();
        if !s.is_empty() {
            manage::run("sql", &args(&[&url2, s])).unwrap();
        }
    }
    let dump2 = manage::run("schema", &args(&["dump", &url2])).unwrap();
    assert_eq!(dump, dump2);

    // The replayed database enforces the actions.
    manage::run("sql", &args(&[&url2, "INSERT INTO zeta VALUES (1)"])).unwrap();
    manage::run("sql", &args(&[&url2, "INSERT INTO alpha VALUES (1, 1)"])).unwrap();
    manage::run("sql", &args(&[&url2, "DELETE FROM zeta"])).unwrap();
    let left = manage::run("sql", &args(&[&url2, "SELECT count(*) FROM alpha"])).unwrap();
    assert!(left.contains('0'), "cascade: {left}");
    assert!(manage::run("sql", &args(&[&url2, "INSERT INTO alpha VALUES (2, 9)"])).is_err());

    // Over the wire, the actions ride the `twill.relationships` surface.
    let pg = start_pg_server(&url2);
    let wire = manage::run("schema", &args(&["dump", &pg])).unwrap();
    assert_eq!(wire, dump);

    fs::remove_dir_all(&dir).ok();
    fs::remove_dir_all(&dir2).ok();
}

#[test]
fn serve_validates_transport_without_binding() {
    // An embedded url + an explicit listen resolve cleanly.
    let (listen, url) =
        manage::serve_check(&args(&["file://./x.db", "--listen", "127.0.0.1:6000"])).unwrap();
    assert_eq!(listen, "127.0.0.1:6000");
    assert_eq!(url, "file://./x.db");

    // The listen address defaults when omitted.
    let (listen, _) = manage::serve_check(&args(&["file://./x.db"])).unwrap();
    assert_eq!(listen, "127.0.0.1:5433");

    // postgres:// and #branch= addresses are rejected before any bind.
    let pg = manage::serve_check(&args(&["postgres://h/db"])).unwrap_err();
    assert!(pg.contains("embedded"), "got: {pg}");
    let br = manage::serve_check(&args(&["file://./x.db#branch=1"])).unwrap_err();
    assert!(br.contains("#branch="), "got: {br}");
}

#[test]
fn transport_rejects_unknown_schemes() {
    // An unknown scheme is rejected outright (never silently defaulted).
    let bad = manage::run("tables", &args(&["mysql://x"])).unwrap_err();
    assert!(bad.contains("scheme"), "got: {bad}");

    // Branching is an embedded/storage-seam operation with no wire form, so a
    // live postgres:// deployment is refused with guidance (Milestone 3).
    let pg = manage::run("branch", &args(&["create", "postgres://localhost/db"])).unwrap_err();
    assert!(
        pg.contains("postgres://") && pg.contains("embedded"),
        "got: {pg}"
    );
}

// ---- Milestone 3: the postgres:// (pgwire) transport ----------------------

/// Spin up an in-process `engine-server` over the `file://` database at `url` and
/// return the `postgres://` address the management commands connect to. The
/// server is the sole writer; the CLI is just a wire client (the single-writer-
/// safe path the spec mandates for a live deployment).
fn start_pg_server(url: &str) -> String {
    use std::net::TcpListener;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let backend = url.to_string();
    std::thread::spawn(move || {
        let _ = twill_server::serve_listener(listener, &backend);
    });
    format!("postgres://twilldb@127.0.0.1:{}/app", addr.port())
}

#[test]
fn postgres_transport_runs_sql_and_reflects_catalog() {
    let dir = scratch("pg-sql");
    let pg = start_pg_server(&db_url(&dir));

    // DDL + DML over the wire, against the server's database.
    manage::run(
        "sql",
        &args(&[
            &pg,
            "CREATE TABLE authors (id integer PRIMARY KEY, name text NOT NULL, \
             email text UNIQUE, country text DEFAULT 'US')",
        ]),
    )
    .unwrap();
    manage::run(
        "sql",
        &args(&[
            &pg,
            "CREATE TABLE books (id integer PRIMARY KEY, author_id integer REFERENCES authors(id))",
        ]),
    )
    .unwrap();
    let ins = manage::run(
        "sql",
        &args(&[&pg, "INSERT INTO authors (id, name) VALUES (1, 'Ada')"]),
    )
    .unwrap();
    assert!(ins.contains("1 row(s) affected"), "got: {ins}");

    let sel = manage::run("sql", &args(&[&pg, "SELECT name FROM authors"])).unwrap();
    assert!(
        sel.contains("Ada") && sel.contains("(1 row(s))"),
        "got: {sel}"
    );

    // Inspect commands reflect the catalog over the `twill.catalog` surface.
    let tables = manage::run("tables", &args(&[&pg])).unwrap();
    assert!(
        tables.contains("authors") && tables.contains("books"),
        "got: {tables}"
    );

    let desc = manage::run("describe", &args(&[&pg, "books"])).unwrap();
    assert!(desc.contains("author_id"), "columns missing: {desc}");
    assert!(
        desc.contains("authors") && desc.contains("Foreign keys"),
        "FK missing: {desc}"
    );

    manage::run(
        "sql",
        &args(&[&pg, "CREATE INDEX books_author ON books (author_id)"]),
    )
    .unwrap();

    // `schema dump` reconstructs reparseable DDL purely from the wire reflection.
    let dump = manage::run("schema", &args(&["dump", &pg])).unwrap();
    assert!(
        dump.contains("CREATE INDEX books_author ON books USING btree (author_id);"),
        "wire index (twill.indexes): {dump}"
    );
    assert!(dump.contains("CREATE TABLE authors"), "got: {dump}");
    assert!(dump.contains("name text NOT NULL"), "got: {dump}");
    // UNIQUE / DEFAULT round-trip over the wire reflection too (twill.catalog).
    assert!(dump.contains("email text UNIQUE"), "wire unique: {dump}");
    assert!(
        dump.contains("country text DEFAULT 'US'"),
        "wire default: {dump}"
    );
    assert!(
        dump.contains("FOREIGN KEY (author_id) REFERENCES authors (id)"),
        "got: {dump}"
    );

    // `gen types` reflects the same catalog into TypeScript.
    let ts = manage::run("gen", &args(&["types", &pg])).unwrap();
    assert!(ts.contains("export interface Authors"), "got: {ts}");
    assert!(ts.contains("name: string;"), "got: {ts}");

    // `stats` parses the `twill.stats` rows back into the same rendered block.
    let stats = manage::run("stats", &args(&[&pg])).unwrap();
    assert!(stats.contains("commits"), "got: {stats}");
    assert!(stats.contains("storage.wal_appends"), "got: {stats}");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn postgres_transport_applies_migrations() {
    let dir = scratch("pg-migrate");
    let mig_dir = dir.join("migrations");
    fs::create_dir_all(&mig_dir).unwrap();
    fs::write(
        mig_dir.join("20260101000000_init.sql"),
        "CREATE TABLE widgets (id integer PRIMARY KEY, label text);",
    )
    .unwrap();
    let mig = mig_dir.to_str().unwrap();
    let pg = start_pg_server(&db_url(&dir));

    // Apply pending migrations over the wire, then confirm idempotency + status.
    let up = migrate(&["up", &pg, "--dir", mig]).unwrap();
    assert!(up.contains("applied 20260101000000_init"), "got: {up}");
    let again = migrate(&["up", &pg, "--dir", mig]).unwrap();
    assert!(again.contains("up to date"), "got: {again}");
    let status = migrate(&["status", &pg, "--dir", mig]).unwrap();
    assert!(
        status.contains("[applied] 20260101000000_init"),
        "got: {status}"
    );

    // The migrated table is visible over the same wire transport.
    let tables = manage::run("tables", &args(&[&pg])).unwrap();
    assert!(tables.contains("widgets"), "got: {tables}");

    fs::remove_dir_all(&dir).ok();
}

#[test]
fn read_only_inspects_a_live_database_without_its_lease() {
    // #142: a live writer holds the database (here, in-process); `--read-only`
    // (or `?mode=ro`) inspects it as a snapshot without taking the lease, and
    // rejects writes with a clear error.
    let dir = scratch("readonly");
    let url = db_url(&dir);
    let mut writer = engine::Connection::open(&url).unwrap();
    writer
        .exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    writer.exec("INSERT INTO notes VALUES (1, 'hi')").unwrap();

    let out = manage::run(
        "sql",
        &args(&[&url, "SELECT body FROM notes", "--read-only", "--json"]),
    )
    .unwrap();
    assert_eq!(out, "[{\"body\":\"hi\"}]");
    let tables = manage::run("tables", &args(&[&url, "--read-only"])).unwrap();
    assert!(tables.contains("notes"), "got: {tables}");
    let dump = manage::run("schema", &args(&["dump", &url, "--read-only"])).unwrap();
    assert!(dump.contains("CREATE TABLE notes"), "got: {dump}");
    let ro_url = format!("{url}?mode=ro");
    let out = manage::run("sql", &args(&[&ro_url, "SELECT COUNT(*) FROM notes"])).unwrap();
    assert!(out.contains('1'), "got: {out}");

    let err = manage::run(
        "sql",
        &args(&[&url, "INSERT INTO notes VALUES (2, 'x')", "--read-only"]),
    )
    .unwrap_err();
    assert!(err.contains("read-only"), "got: {err}");

    // Write commands refuse the flag up front; postgres:// is not embedded.
    let err = manage::run("migrate", &args(&["up", &url, "--read-only"])).unwrap_err();
    assert!(err.contains("--read-only"), "got: {err}");
    let err = manage::run(
        "sql",
        &args(&["postgres://u@127.0.0.1:1/x", "SELECT 1", "--read-only"]),
    )
    .unwrap_err();
    assert!(err.contains("embedded"), "got: {err}");

    // The reusable transport entry point (#140 builds on it).
    let mut conn = manage::open_read_only(&url).unwrap();
    assert_eq!(conn.query("SELECT id FROM notes").unwrap().rows.len(), 1);
    assert!(conn.exec("DELETE FROM notes").is_err());

    // The writer was never fenced or blocked.
    writer
        .exec("INSERT INTO notes VALUES (2, 'still')")
        .unwrap();
    assert_eq!(manage::read_only_url("file://a.db"), "file://a.db?mode=ro");
    assert_eq!(
        manage::read_only_url("gs://b/d?x=1#branch=2"),
        "gs://b/d?x=1&mode=ro#branch=2"
    );
    fs::remove_dir_all(&dir).ok();
}

// ---- #136: each migration file is one transaction --------------------------

/// Apply a good file, then a file that runs DDL + DML before failing: the failing
/// file must leave no trace (no table, no column, no row, no tracking record),
/// and once fixed it applies cleanly. Shared by both transports.
fn assert_failing_migration_rolls_back(url: &str, dir: &std::path::Path) {
    let mdir = dir.join("migrations");
    fs::create_dir_all(&mdir).unwrap();
    fs::write(
        mdir.join("0001_init.sql"),
        "CREATE TABLE t (id integer primary key, n integer);\nINSERT INTO t VALUES (1, 10);",
    )
    .unwrap();
    let bad = mdir.join("0002_half.sql");
    fs::write(
        &bad,
        "CREATE TABLE side (id integer primary key);\n\
         ALTER TABLE t ADD COLUMN extra text;\n\
         INSERT INTO t VALUES (2, 20, 'x');\n\
         DROP TABLE t;\n\
         INSERT INTO missing VALUES (1);",
    )
    .unwrap();
    let mdir_s = mdir.to_str().unwrap();

    let err = migrate(&["up", url, "--dir", mdir_s]).unwrap_err();
    assert!(err.contains("0002_half"), "names the failing file: {err}");
    assert!(err.contains("rolled back"), "says it rolled back: {err}");

    // Nothing from 0002 is visible: t intact (one row, two columns), no side.
    // (Quotes stripped: the wire transport renders cells as text.)
    let json = manage::run("sql", &args(&[url, "SELECT * FROM t", "--json"])).unwrap();
    assert_eq!(json.replace('"', ""), "[{id:1,n:10}]");
    let tables = manage::run("tables", &args(&[url])).unwrap();
    assert!(!tables.contains("side"), "half-applied table: {tables}");
    let status = migrate(&["status", url, "--dir", mdir_s]).unwrap();
    assert!(status.contains("[applied] 0001_init"), "got: {status}");
    assert!(status.contains("[pending] 0002_half"), "got: {status}");

    // Fix the file; the re-run applies it atomically and records it.
    fs::write(
        &bad,
        "CREATE TABLE side (id integer primary key);\n\
         ALTER TABLE t ADD COLUMN extra text;\n\
         INSERT INTO t VALUES (2, 20, 'x');",
    )
    .unwrap();
    let ok = migrate(&["up", url, "--dir", mdir_s]).unwrap();
    assert!(ok.contains("applied 0002_half"), "got: {ok}");
    let json = manage::run(
        "sql",
        &args(&[
            url,
            "SELECT count(*) AS c FROM t WHERE extra = 'x'",
            "--json",
        ]),
    )
    .unwrap();
    assert_eq!(json.replace('"', ""), "[{c:1}]");
    let status = migrate(&["status", url, "--dir", mdir_s]).unwrap();
    assert!(status.contains("[applied] 0002_half"), "got: {status}");
}

#[test]
fn migrate_file_is_atomic_embedded() {
    let dir = scratch("migatomic");
    let url = db_url(&dir);
    assert_failing_migration_rolls_back(&url, &dir);
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn migrate_file_is_atomic_over_postgres() {
    let dir = scratch("migatomic-pg");
    let pg = start_pg_server(&db_url(&dir));
    assert_failing_migration_rolls_back(&pg, &dir);
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn migrate_rejects_transaction_control_in_a_file() {
    let dir = scratch("migtxnctl");
    let url = db_url(&dir);
    let mdir = dir.join("migrations");
    fs::create_dir_all(&mdir).unwrap();
    fs::write(
        mdir.join("0001_own_txn.sql"),
        "BEGIN;\nCREATE TABLE t (id integer);\nCOMMIT;",
    )
    .unwrap();
    let err = migrate(&["up", &url, "--dir", mdir.to_str().unwrap()]).unwrap_err();
    assert!(err.contains("must not manage transactions"), "got: {err}");
    let tables = manage::run("tables", &args(&[&url])).unwrap();
    assert!(!tables.contains(" t"), "nothing applied: {tables}");
    fs::remove_dir_all(&dir).ok();
}

// ---- #139: physical erasure & history retention ----------------------------

#[test]
fn db_purge_erases_deleted_values_and_verify_proves_it() {
    let dir = scratch("purge");
    let url = db_url(&dir);
    let sql = |q: &str| manage::run("sql", &args(&[&url, q])).unwrap();
    let db = |parts: &[&str]| manage::run("db", &args(parts));
    sql("CREATE TABLE users (id integer primary key, email text)");
    sql("INSERT INTO users VALUES (1, 'erase-me@example.com'), (2, 'keep@example.com')");
    sql("DELETE FROM users WHERE id = 1");

    // A DELETE alone leaves the value stored: verify-erased fails loudly.
    let err = db(&["verify-erased", &url, "--text", "erase-me@example.com"]).unwrap_err();
    assert!(err.contains("NOT erased"), "got: {err}");

    // The horizon must be explicit; a branch below it blocks by default.
    assert!(db(&["purge", &url]).unwrap_err().contains("--retention"));
    let b = manage::run("branch", &args(&["create", &url, "old"])).unwrap();
    assert!(b.contains("created branch 1"), "got: {b}");
    sql("INSERT INTO users VALUES (3, 'later@example.com')");
    let err = db(&["purge", &url, "--all-history"]).unwrap_err();
    assert!(err.contains("fork below purge horizon"), "got: {err}");

    // Nothing is 30 days old yet: the run only starts the retention clock.
    let out = db(&["purge", &url, "--retention", "30d"]).unwrap();
    assert!(out.starts_with("nothing purged"), "got: {out}");

    let out = db(&["purge", &url, "--all-history", "--drop-expired-branches"]).unwrap();
    assert!(out.contains("purged history at-or-below lsn"), "got: {out}");
    assert!(out.contains("dropped expired branch(es): 1"), "got: {out}");

    let ok = db(&["verify-erased", &url, "--text", "erase-me@example.com"]).unwrap();
    assert!(ok.starts_with("erased:"), "got: {ok}");
    let hex: String = "keep@".bytes().map(|b| format!("{b:02x}")).collect();
    assert!(
        db(&["verify-erased", &url, "--hex", &hex]).is_err(),
        "live data stays stored"
    );
    let json = manage::run(
        "sql",
        &args(&[&url, "SELECT id FROM users ORDER BY id", "--json"]),
    )
    .unwrap();
    assert_eq!(json, "[{\"id\":2},{\"id\":3}]");

    // Wire / branch addresses are refused: purge needs the writer fence.
    assert!(db(&["purge", "postgres://u@h/db", "--all-history"]).is_err());
    assert!(db(&["purge", &format!("{url}#branch=1"), "--all-history"]).is_err());
    fs::remove_dir_all(&dir).ok();
}
