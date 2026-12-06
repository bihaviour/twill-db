//! Foreign-key enforcement (#133): inserts/updates that orphan a row fail with a
//! constraint error (inside and outside explicit transactions, statement-atomic);
//! `ON DELETE` / `ON UPDATE` `NO ACTION` / `RESTRICT` / `CASCADE` / `SET NULL` /
//! `SET DEFAULT`, multi-level and self-referencing cascades, composite keys with
//! MATCH SIMPLE; correctness under snapshot isolation (write skew), WAL replay
//! (actions persist, cascades are not re-run), branches; and the DDL surface
//! (`DROP TABLE … CASCADE`, `ALTER TABLE … ADD/DROP CONSTRAINT`, renames).

use engine::{Connection, EngineStatus};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

fn db_path(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut p = std::env::temp_dir();
    p.push(format!("twill-fk-{tag}-{}-{n}.db", std::process::id()));
    let _ = fs::remove_file(&p);
    p
}

fn open(p: &Path) -> Connection {
    Connection::open(&format!("file://{}", p.display())).unwrap()
}

fn fresh(tag: &str) -> (PathBuf, Connection) {
    let p = db_path(tag);
    let c = open(&p);
    (p, c)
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

fn count(conn: &mut Connection, table: &str) -> i64 {
    rows(conn, &format!("SELECT count(*) FROM {table}"))[0][0]
        .parse()
        .unwrap()
}

fn err(conn: &mut Connection, sql: &str) -> engine::EngineError {
    conn.exec(sql)
        .expect_err(&format!("expected `{sql}` to fail"))
}

fn ledger(c: &mut Connection, on_delete: &str) {
    c.exec("CREATE TABLE invoice (id INTEGER PRIMARY KEY, total INTEGER)")
        .unwrap();
    c.exec(&format!(
        "CREATE TABLE payment (id INTEGER PRIMARY KEY, invoice_id INTEGER REFERENCES invoice(id) {on_delete}, amount INTEGER)"
    ))
    .unwrap();
    c.exec("INSERT INTO invoice VALUES (1, 100), (2, 200)")
        .unwrap();
    c.exec("INSERT INTO payment VALUES (10, 1, 60), (11, 1, 40), (12, 2, 200)")
        .unwrap();
}

/// An insert or update whose key has no parent fails with a constraint error and
/// a Postgres-style message, in autocommit and inside an explicit transaction —
/// where the failing statement is undone whole and the transaction stays usable.
#[test]
fn orphan_insert_and_update_rejected() {
    let (_p, mut c) = fresh("orphan");
    ledger(&mut c, "");

    let e = err(&mut c, "INSERT INTO payment VALUES (13, 99, 1)");
    assert_eq!(e.status, EngineStatus::ErrConstraint);
    assert!(
        e.message.starts_with(
            "insert or update on table \"payment\" violates foreign key constraint \"payment_invoice_id_fkey\""
        ),
        "{}",
        e.message
    );
    assert!(e
        .message
        .contains("Key (invoice_id)=(99) is not present in table \"invoice\""));

    // Multi-row insert: the valid first row is undone with the failing second.
    err(&mut c, "INSERT INTO payment VALUES (13, 1, 1), (14, 99, 1)");
    assert_eq!(count(&mut c, "payment"), 3);

    // Update to a missing parent.
    let e = err(&mut c, "UPDATE payment SET invoice_id = 7 WHERE id = 10");
    assert_eq!(e.status, EngineStatus::ErrConstraint);
    // Updating other columns of a referencing row is fine.
    c.exec("UPDATE payment SET amount = 61 WHERE id = 10")
        .unwrap();

    // Inside a transaction: the failing statement is atomic, earlier work stays.
    c.exec("BEGIN").unwrap();
    c.exec("INSERT INTO payment VALUES (20, 2, 5)").unwrap();
    let e = err(&mut c, "INSERT INTO payment VALUES (21, 2, 5), (22, 42, 5)");
    assert_eq!(e.status, EngineStatus::ErrConstraint);
    c.exec("INSERT INTO payment VALUES (23, 1, 5)").unwrap();
    c.exec("COMMIT").unwrap();
    assert_eq!(
        rows(&mut c, "SELECT id FROM payment WHERE id >= 20 ORDER BY id"),
        vec![vec!["20".to_string()], vec!["23".to_string()]]
    );

    // A parent and its child in the same statement / transaction are fine.
    c.exec("BEGIN").unwrap();
    c.exec("INSERT INTO invoice VALUES (3, 5)").unwrap();
    c.exec("INSERT INTO payment VALUES (30, 3, 5)").unwrap();
    c.exec("COMMIT").unwrap();
    // INSERT … SELECT is checked too.
    let e = err(
        &mut c,
        "INSERT INTO payment SELECT id + 100, id + 100, 0 FROM invoice",
    );
    assert_eq!(e.status, EngineStatus::ErrConstraint);
}

/// `NO ACTION` (default) and `RESTRICT`: deleting or re-keying a referenced
/// parent fails; an unreferenced parent and non-key updates are unaffected.
#[test]
fn no_action_and_restrict_block_referenced_parent() {
    for action in [
        "",
        "ON DELETE NO ACTION ON UPDATE NO ACTION",
        "ON DELETE RESTRICT ON UPDATE RESTRICT",
    ] {
        let (_p, mut c) = fresh("restrict");
        ledger(&mut c, action);
        let e = err(&mut c, "DELETE FROM invoice WHERE id = 1");
        assert_eq!(e.status, EngineStatus::ErrConstraint, "{action}");
        assert!(
            e.message.starts_with(
                "update or delete on table \"invoice\" violates foreign key constraint \"payment_invoice_id_fkey\" on table \"payment\""
            ),
            "{}",
            e.message
        );
        assert!(e.message.contains("Key (id)=(1) is still referenced"));
        let e = err(&mut c, "UPDATE invoice SET id = 5 WHERE id = 2");
        assert_eq!(e.status, EngineStatus::ErrConstraint);
        // Non-key update of a referenced parent: allowed.
        c.exec("UPDATE invoice SET total = 101 WHERE id = 1")
            .unwrap();
        // Unreferenced parent: deletable once its children are gone.
        c.exec("DELETE FROM payment WHERE invoice_id = 2").unwrap();
        c.exec("DELETE FROM invoice WHERE id = 2").unwrap();
        assert_eq!(count(&mut c, "invoice"), 1);
        assert_eq!(count(&mut c, "payment"), 2);
    }
}

/// Multi-level `ON DELETE CASCADE` (invoice → payment → allocation → payout).
#[test]
fn cascade_delete_multi_level() {
    let (_p, mut c) = fresh("cascade");
    ledger(&mut c, "ON DELETE CASCADE");
    c.exec(
        "CREATE TABLE allocation (id INTEGER PRIMARY KEY, payment_id INTEGER NOT NULL, \
         FOREIGN KEY (payment_id) REFERENCES payment (id) ON DELETE CASCADE)",
    )
    .unwrap();
    c.exec(
        "CREATE TABLE payout (id INTEGER PRIMARY KEY, allocation_id INTEGER \
         REFERENCES allocation ON DELETE CASCADE)",
    )
    .unwrap();
    c.exec("INSERT INTO allocation VALUES (100, 10), (101, 11), (102, 12)")
        .unwrap();
    c.exec("INSERT INTO payout VALUES (1000, 100), (1001, 101), (1002, 102)")
        .unwrap();

    let n = c.query("DELETE FROM invoice WHERE id = 1").unwrap();
    drop(n);
    assert_eq!(c.last_changes, 1, "changes count only the target table");
    assert_eq!(
        rows(&mut c, "SELECT id FROM payment"),
        vec![vec!["12".to_string()]]
    );
    assert_eq!(
        rows(&mut c, "SELECT id FROM allocation"),
        vec![vec!["102".to_string()]]
    );
    assert_eq!(
        rows(&mut c, "SELECT id FROM payout"),
        vec![vec!["1002".to_string()]]
    );

    // Cascades roll back with the transaction.
    c.exec("BEGIN").unwrap();
    c.exec("DELETE FROM invoice").unwrap();
    assert_eq!(count(&mut c, "payout"), 0);
    c.exec("ROLLBACK").unwrap();
    assert_eq!(count(&mut c, "payout"), 1);

    // A cascade that hits a RESTRICT further down fails as a whole.
    c.exec("CREATE TABLE audit (payout_id INTEGER REFERENCES payout(id))")
        .unwrap();
    c.exec("INSERT INTO audit VALUES (1002)").unwrap();
    let e = err(&mut c, "DELETE FROM invoice WHERE id = 2");
    assert_eq!(e.status, EngineStatus::ErrConstraint);
    assert!(e.message.contains("on table \"audit\""), "{}", e.message);
    assert_eq!(count(&mut c, "invoice"), 1);
    assert_eq!(count(&mut c, "payment"), 1);
    assert_eq!(count(&mut c, "allocation"), 1);
    assert_eq!(count(&mut c, "payout"), 1);
}

/// `ON DELETE SET NULL` / `SET DEFAULT`, and `SET NULL` into a NOT NULL column
/// failing (statement undone).
#[test]
fn set_null_and_set_default() {
    let (_p, mut c) = fresh("setnull");
    ledger(&mut c, "ON DELETE SET NULL");
    c.exec("DELETE FROM invoice WHERE id = 1").unwrap();
    assert_eq!(
        rows(&mut c, "SELECT id, invoice_id FROM payment ORDER BY id"),
        vec![
            vec!["10".to_string(), "NULL".to_string()],
            vec!["11".to_string(), "NULL".to_string()],
            vec!["12".to_string(), "2".to_string()],
        ]
    );

    c.exec("CREATE TABLE bucket (id INTEGER PRIMARY KEY)")
        .unwrap();
    c.exec("INSERT INTO bucket VALUES (0), (1)").unwrap();
    c.exec(
        "CREATE TABLE item (id INTEGER PRIMARY KEY, bucket INTEGER DEFAULT 0 \
         REFERENCES bucket ON DELETE SET DEFAULT)",
    )
    .unwrap();
    c.exec("INSERT INTO item VALUES (1, 1), (2, 1)").unwrap();
    c.exec("DELETE FROM bucket WHERE id = 1").unwrap();
    assert_eq!(
        rows(&mut c, "SELECT bucket FROM item"),
        vec![vec!["0".to_string()], vec!["0".to_string()]]
    );
    // SET DEFAULT to a default that is itself missing → violation.
    let e = err(&mut c, "DELETE FROM bucket WHERE id = 0");
    assert_eq!(e.status, EngineStatus::ErrConstraint);
    assert_eq!(count(&mut c, "bucket"), 1);

    c.exec("CREATE TABLE strict_parent (id INTEGER PRIMARY KEY)")
        .unwrap();
    c.exec(
        "CREATE TABLE strict_child (id INTEGER PRIMARY KEY, p INTEGER NOT NULL \
         REFERENCES strict_parent ON DELETE SET NULL)",
    )
    .unwrap();
    c.exec("INSERT INTO strict_parent VALUES (1)").unwrap();
    c.exec("INSERT INTO strict_child VALUES (1, 1)").unwrap();
    let e = err(&mut c, "DELETE FROM strict_parent");
    assert_eq!(e.status, EngineStatus::ErrConstraint);
    assert!(
        e.message.starts_with("NOT NULL constraint failed"),
        "{}",
        e.message
    );
    assert_eq!(count(&mut c, "strict_parent"), 1);
    assert_eq!(
        rows(&mut c, "SELECT p FROM strict_child"),
        vec![vec!["1".to_string()]]
    );
}

/// Composite keys with `ON UPDATE CASCADE`, and MATCH SIMPLE: any NULL in the
/// referencing columns means the row is not checked.
#[test]
fn composite_keys_update_cascade_and_match_simple() {
    let (_p, mut c) = fresh("composite");
    c.exec("CREATE TABLE account (org INTEGER, num INTEGER, name TEXT, PRIMARY KEY (org, num))")
        .unwrap();
    c.exec(
        "CREATE TABLE entry (id INTEGER PRIMARY KEY, org INTEGER, num INTEGER, \
         CONSTRAINT entry_account_fk FOREIGN KEY (org, num) REFERENCES account (org, num) \
         MATCH SIMPLE ON UPDATE CASCADE ON DELETE RESTRICT NOT DEFERRABLE)",
    )
    .unwrap();
    c.exec("INSERT INTO account VALUES (1, 1, 'cash'), (1, 2, 'bank')")
        .unwrap();
    c.exec("INSERT INTO entry VALUES (1, 1, 1), (2, 1, 2)")
        .unwrap();
    // (1, 3) has no parent.
    let e = err(&mut c, "INSERT INTO entry VALUES (3, 1, 3)");
    assert!(e.message.contains("Key (org, num)=(1, 3)"), "{}", e.message);
    // MATCH SIMPLE: a partial NULL key is not checked.
    c.exec("INSERT INTO entry VALUES (4, NULL, 99), (5, 77, NULL)")
        .unwrap();
    // ON UPDATE CASCADE re-keys the children.
    c.exec("UPDATE account SET num = 20 WHERE org = 1 AND num = 2")
        .unwrap();
    assert_eq!(
        rows(&mut c, "SELECT org, num FROM entry WHERE id = 2"),
        vec![vec!["1".to_string(), "20".to_string()]]
    );
    // ON DELETE RESTRICT still guards the re-keyed parent.
    assert_eq!(
        err(&mut c, "DELETE FROM account WHERE num = 20").status,
        EngineStatus::ErrConstraint
    );
    // The catalog carries the actions.
    let cat = c.catalog();
    let fk = &cat.iter().find(|t| t.name == "entry").unwrap().foreign_keys[0];
    assert_eq!(fk.name, "entry_account_fk");
    assert_eq!(fk.on_update, "CASCADE");
    assert_eq!(fk.on_delete, "RESTRICT");
}

/// Self-referencing table: a parent and child inserted in one statement, a
/// cascading subtree delete, and NO ACTION on a self-reference.
#[test]
fn self_referencing_tree() {
    let (_p, mut c) = fresh("selfref");
    c.exec(
        "CREATE TABLE node (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES node(id) ON DELETE CASCADE)",
    )
    .unwrap();
    // Child before parent within one statement: checked at end of statement.
    c.exec("INSERT INTO node VALUES (2, 1), (1, NULL), (3, 2), (4, 3), (5, 1), (6, NULL)")
        .unwrap();
    assert_eq!(
        err(&mut c, "INSERT INTO node VALUES (7, 70)").status,
        EngineStatus::ErrConstraint
    );
    c.exec("DELETE FROM node WHERE id = 2").unwrap();
    assert_eq!(
        rows(&mut c, "SELECT id FROM node ORDER BY id"),
        vec![
            vec!["1".to_string()],
            vec!["5".to_string()],
            vec!["6".to_string()]
        ]
    );

    c.exec("CREATE TABLE emp (id INTEGER PRIMARY KEY, boss INTEGER REFERENCES emp)")
        .unwrap();
    c.exec("INSERT INTO emp VALUES (1, NULL), (2, 1)").unwrap();
    assert_eq!(
        err(&mut c, "DELETE FROM emp WHERE id = 1").status,
        EngineStatus::ErrConstraint
    );
    // Deleting the whole chain in one statement is fine (checked at the end).
    c.exec("DELETE FROM emp").unwrap();
    assert_eq!(count(&mut c, "emp"), 0);
}

/// Write skew under snapshot isolation: a child inserted by one transaction and
/// its parent deleted by another (with overlapping snapshots) never both commit.
#[test]
fn write_skew_child_insert_vs_parent_delete() {
    // A: snapshot taken, B inserts a child of 1 and commits, A deletes parent 1.
    let p = db_path("skew1");
    let mut a = open(&p);
    let mut b = open(&p);
    ledger(&mut a, "");
    a.exec("BEGIN").unwrap();
    let _ = rows(&mut a, "SELECT count(*) FROM payment WHERE invoice_id = 2");
    b.exec("INSERT INTO payment VALUES (50, 2, 1)").unwrap();
    // A's snapshot says invoice 2 has payment 12 only; it deletes that payment
    // and the invoice. The child B committed must stop it.
    a.exec("DELETE FROM payment WHERE id = 12").unwrap();
    let e = err(&mut a, "DELETE FROM invoice WHERE id = 2");
    assert!(
        matches!(
            e.status,
            EngineStatus::ErrConstraint | EngineStatus::ErrConflict
        ),
        "{e:?}"
    );
    a.exec("ROLLBACK").unwrap();
    assert_eq!(count(&mut a, "invoice"), 2);

    // Reverse order: A's snapshot sees invoice 1; B deletes it (after removing
    // its children) and commits; A's child insert must fail.
    a.exec("BEGIN").unwrap();
    let _ = rows(&mut a, "SELECT count(*) FROM invoice");
    b.exec("DELETE FROM payment WHERE invoice_id = 1").unwrap();
    b.exec("DELETE FROM invoice WHERE id = 1").unwrap();
    let e = err(&mut a, "INSERT INTO payment VALUES (60, 1, 1)");
    assert!(
        matches!(
            e.status,
            EngineStatus::ErrConstraint | EngineStatus::ErrConflict
        ),
        "{e:?}"
    );
    a.exec("COMMIT").unwrap();
    assert_eq!(count(&mut a, "payment WHERE invoice_id = 1"), 0);

    // Cascade onto a child committed after the snapshot is a retryable conflict.
    let p = db_path("skew2");
    let mut a = open(&p);
    let mut b = open(&p);
    ledger(&mut a, "ON DELETE CASCADE");
    a.exec("BEGIN").unwrap();
    let _ = rows(&mut a, "SELECT count(*) FROM invoice");
    b.exec("INSERT INTO payment VALUES (51, 2, 1)").unwrap();
    let e = err(&mut a, "DELETE FROM invoice WHERE id = 2");
    assert_eq!(e.status, EngineStatus::ErrConflict, "{}", e.message);
    a.exec("ROLLBACK").unwrap();
    assert_eq!(count(&mut a, "payment WHERE invoice_id = 2"), 2);
}

/// Concurrent stress: writers insert children of random parents while others
/// delete parents (each retrying on conflict). Whatever interleaving group
/// commit produces, no orphan may survive.
#[test]
fn concurrent_writers_never_orphan() {
    let p = db_path("stress");
    {
        let mut c = open(&p);
        c.exec("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
            .unwrap();
        c.exec("CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent)")
            .unwrap();
        let vals: Vec<String> = (0..40).map(|i| format!("({i})")).collect();
        c.exec(&format!("INSERT INTO parent VALUES {}", vals.join(",")))
            .unwrap();
    }
    let mut handles = Vec::new();
    for w in 0..6u64 {
        let p = p.clone();
        handles.push(thread::spawn(move || {
            let mut c = open(&p);
            for i in 0..60u64 {
                let k = (w * 7 + i * 13) % 40;
                let sql = if w % 2 == 0 {
                    format!("INSERT INTO child VALUES ({}, {k})", w * 1000 + i)
                } else {
                    format!("DELETE FROM parent WHERE id = {k}")
                };
                for _ in 0..50 {
                    match c.exec(&sql) {
                        Ok(()) => break,
                        Err(e) if e.status == EngineStatus::ErrConflict => continue,
                        Err(e) if e.status == EngineStatus::ErrConstraint => break,
                        Err(e) => panic!("unexpected: {e:?}"),
                    }
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let check = |c: &mut Connection| {
        let parents: std::collections::HashSet<String> = rows(c, "SELECT id FROM parent")
            .into_iter()
            .map(|r| r[0].clone())
            .collect();
        for r in rows(c, "SELECT pid FROM child") {
            assert!(parents.contains(&r[0]), "orphan child referencing {}", r[0]);
        }
    };
    check(&mut open(&p));
}

/// The actions are durable catalog facts: after a cold reopen (WAL replay) the
/// constraint still enforces with its actions, and replay reproduces cascaded
/// effects without re-running them.
#[test]
fn survives_replay() {
    let p = db_path("replay");
    {
        let mut c = open(&p);
        ledger(&mut c, "ON DELETE CASCADE ON UPDATE CASCADE");
        c.exec("DELETE FROM invoice WHERE id = 1").unwrap();
        c.exec("UPDATE invoice SET id = 3 WHERE id = 2").unwrap();
    }
    let mut c = open(&p);
    assert_eq!(
        rows(&mut c, "SELECT id, invoice_id FROM payment"),
        vec![vec!["12".to_string(), "3".to_string()]]
    );
    let cat = c.catalog();
    let fk = &cat
        .iter()
        .find(|t| t.name == "payment")
        .unwrap()
        .foreign_keys[0];
    assert_eq!(
        (fk.on_delete.as_str(), fk.on_update.as_str()),
        ("CASCADE", "CASCADE")
    );
    assert_eq!(
        err(&mut c, "INSERT INTO payment VALUES (1, 1, 1)").status,
        EngineStatus::ErrConstraint
    );
    c.exec("DELETE FROM invoice").unwrap();
    assert_eq!(count(&mut c, "payment"), 0);
}

/// A branch enforces the same constraints, and its cascades stay on the branch.
#[test]
fn works_on_branches() {
    let p = db_path("branch");
    let mut main = open(&p);
    ledger(&mut main, "ON DELETE CASCADE");
    let mut br = main.branch("fk").unwrap();
    assert_eq!(
        err(&mut br, "INSERT INTO payment VALUES (99, 42, 1)").status,
        EngineStatus::ErrConstraint
    );
    br.exec("DELETE FROM invoice WHERE id = 1").unwrap();
    assert_eq!(count(&mut br, "payment"), 1);
    assert_eq!(count(&mut main, "payment"), 3);
}

/// DDL: `DROP TABLE` of a referenced table needs `CASCADE` (which drops the
/// referencing constraints); `ALTER TABLE … ADD FOREIGN KEY` validates existing
/// rows; `DROP CONSTRAINT`; renames keep constraints pointing at the right place;
/// column drops respect dependencies; bad references are rejected at CREATE.
#[test]
fn ddl_surface() {
    let (p, mut c) = fresh("ddl");
    ledger(&mut c, "");
    let e = err(&mut c, "DROP TABLE invoice");
    assert!(
        e.message
            .starts_with("cannot drop table invoice because other objects depend on it"),
        "{}",
        e.message
    );
    // Renames carry the constraint along.
    c.exec("ALTER TABLE invoice RENAME TO bill").unwrap();
    c.exec("ALTER TABLE bill RENAME COLUMN id TO bill_id")
        .unwrap();
    c.exec("ALTER TABLE payment RENAME COLUMN invoice_id TO bill")
        .unwrap();
    assert_eq!(
        err(&mut c, "INSERT INTO payment VALUES (77, 9, 1)").status,
        EngineStatus::ErrConstraint
    );
    c.exec("INSERT INTO payment VALUES (77, 2, 1)").unwrap();
    assert_eq!(
        err(&mut c, "DELETE FROM bill WHERE bill_id = 2").status,
        EngineStatus::ErrConstraint
    );
    // A referenced column cannot be dropped; a referencing one drops its FK.
    assert!(err(&mut c, "ALTER TABLE bill DROP COLUMN bill_id")
        .message
        .starts_with("cannot drop column"));
    // DROP CONSTRAINT, then ADD it back (validated against existing rows).
    c.exec("ALTER TABLE payment DROP CONSTRAINT payment_invoice_id_fkey")
        .unwrap();
    c.exec("INSERT INTO payment VALUES (78, 500, 1)").unwrap();
    let e = err(
        &mut c,
        "ALTER TABLE payment ADD CONSTRAINT pay_fk FOREIGN KEY (bill) REFERENCES bill (bill_id) ON DELETE CASCADE",
    );
    assert_eq!(e.status, EngineStatus::ErrConstraint, "{}", e.message);
    c.exec("DELETE FROM payment WHERE id = 78").unwrap();
    c.exec(
        "ALTER TABLE payment ADD CONSTRAINT pay_fk FOREIGN KEY (bill) REFERENCES bill (bill_id) ON DELETE CASCADE",
    )
    .unwrap();
    c.exec("DELETE FROM bill WHERE bill_id = 2").unwrap();
    assert_eq!(count(&mut c, "payment"), 2);
    // DROP TABLE … CASCADE drops the constraint, not the referencing table.
    c.exec("DROP TABLE bill CASCADE").unwrap();
    c.exec("INSERT INTO payment VALUES (79, 12345, 1)").unwrap();
    assert!(c
        .catalog()
        .iter()
        .find(|t| t.name == "payment")
        .unwrap()
        .foreign_keys
        .is_empty());
    // ADD COLUMN … REFERENCES adds the constraint too.
    c.exec("CREATE TABLE cur (code TEXT PRIMARY KEY)").unwrap();
    c.exec("INSERT INTO cur VALUES ('USD')").unwrap();
    c.exec("ALTER TABLE payment ADD COLUMN cur TEXT REFERENCES cur(code)")
        .unwrap();
    c.exec("UPDATE payment SET cur = 'USD'").unwrap();
    assert_eq!(
        err(&mut c, "UPDATE payment SET cur = 'EUR'").status,
        EngineStatus::ErrConstraint
    );
    // Dropping the referencing column drops its constraint.
    c.exec("ALTER TABLE payment DROP COLUMN cur").unwrap();
    c.exec("DROP TABLE cur").unwrap();

    // CREATE-time validation.
    assert!(
        err(&mut c, "CREATE TABLE x (a INTEGER REFERENCES nope(id))")
            .message
            .contains("does not exist")
    );
    c.exec("CREATE TABLE plain (id INTEGER PRIMARY KEY, label TEXT)")
        .unwrap();
    assert!(
        err(&mut c, "CREATE TABLE x (a TEXT REFERENCES plain(label))")
            .message
            .starts_with("there is no unique constraint matching given keys")
    );
    assert!(err(
        &mut c,
        "CREATE TABLE x (a INTEGER REFERENCES plain(id) DEFERRABLE)"
    )
    .message
    .contains("not supported"));
    assert!(err(
        &mut c,
        "CREATE TABLE x (a INTEGER, FOREIGN KEY (a) REFERENCES plain MATCH FULL)"
    )
    .message
    .contains("not supported"));

    // Everything above replays.
    drop(c);
    let c = open(&p);
    assert!(c
        .catalog()
        .iter()
        .find(|t| t.name == "payment")
        .unwrap()
        .foreign_keys
        .is_empty());
    assert!(!c.catalog().iter().any(|t| t.name == "bill"));
}

/// The rename-overwrite bug: `ALTER TABLE … RENAME TO <existing>` must fail
/// (Postgres 42P07) instead of silently replacing the target table.
#[test]
fn rename_to_existing_table_is_rejected() {
    let (p, mut c) = fresh("rename");
    c.exec("CREATE TABLE a (x INTEGER)").unwrap();
    c.exec("CREATE TABLE b (y INTEGER)").unwrap();
    c.exec("INSERT INTO b VALUES (1)").unwrap();
    let e = err(&mut c, "ALTER TABLE a RENAME TO b");
    assert_eq!(e.status, EngineStatus::ErrSql);
    assert_eq!(e.message, "relation \"b\" already exists");
    c.exec("CREATE VIEW v AS SELECT y FROM b").unwrap();
    assert!(err(&mut c, "ALTER TABLE a RENAME TO v")
        .message
        .contains("already exists"));
    assert_eq!(rows(&mut c, "SELECT y FROM b"), vec![vec!["1".to_string()]]);
    drop(c);
    let mut c = open(&p);
    assert_eq!(rows(&mut c, "SELECT y FROM b"), vec![vec!["1".to_string()]]);
    assert_eq!(count(&mut c, "a"), 0);
}

/// FK enforcement inside a transactional-DDL transaction (#136 overlay): DML
/// after DDL runs on the overlay, and cascades are just more DML there.
#[test]
fn inside_ddl_transaction() {
    let (p, mut c) = fresh("ddltxn");
    c.exec("BEGIN").unwrap();
    ledger(&mut c, "ON DELETE CASCADE");
    assert_eq!(
        err(&mut c, "INSERT INTO payment VALUES (13, 99, 1)").status,
        EngineStatus::ErrConstraint
    );
    c.exec("DELETE FROM invoice WHERE id = 1").unwrap();
    assert_eq!(count(&mut c, "payment"), 1);
    c.exec("COMMIT").unwrap();
    drop(c);
    let mut c = open(&p);
    assert_eq!(count(&mut c, "payment"), 1);
    assert_eq!(count(&mut c, "invoice"), 1);
}

/// Statement atomicity composes with savepoints.
#[test]
fn savepoint_interplay() {
    let (_p, mut c) = fresh("savepoint");
    ledger(&mut c, "ON DELETE CASCADE");
    c.exec("BEGIN").unwrap();
    c.exec("SAVEPOINT s").unwrap();
    c.exec("DELETE FROM invoice WHERE id = 1").unwrap();
    assert_eq!(count(&mut c, "payment"), 1);
    c.exec("ROLLBACK TO SAVEPOINT s").unwrap();
    assert_eq!(count(&mut c, "payment"), 3);
    c.exec("COMMIT").unwrap();
    assert_eq!(count(&mut c, "payment"), 3);
}

/// #133 × #135: FK keys compare by value across INTEGER and exact NUMERIC (a
/// `NUMERIC(10,0)` column referencing an `INTEGER` key, and `1.5` = `1.50`), as
/// Postgres equality does; violations render the key as SQL text.
#[test]
fn fk_keys_match_across_integer_and_numeric() {
    let (p, mut db) = fresh("numeric");
    db.exec("CREATE TABLE inv (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.exec("INSERT INTO inv VALUES (1), (2)").unwrap();
    db.exec(
        "CREATE TABLE pay (id INTEGER PRIMARY KEY, \
         inv_id NUMERIC(10,0) REFERENCES inv(id) ON DELETE CASCADE)",
    )
    .unwrap();
    db.exec("INSERT INTO pay VALUES (10, 1), (11, 2.0)")
        .unwrap();
    let err = db.exec("INSERT INTO pay VALUES (12, 3)").unwrap_err();
    assert_eq!(err.status, EngineStatus::ErrConstraint);
    assert!(
        err.message.contains("Key (inv_id)=(3)"),
        "got: {}",
        err.message
    );
    db.exec("DELETE FROM inv WHERE id = 1").unwrap();
    assert_eq!(
        rows(&mut db, "SELECT id FROM pay"),
        vec![vec!["11".to_string()]]
    );

    db.exec("CREATE TABLE code (c NUMERIC(6,2) PRIMARY KEY)")
        .unwrap();
    db.exec("INSERT INTO code VALUES (1.5)").unwrap();
    db.exec("CREATE TABLE ref (id INTEGER PRIMARY KEY, c NUMERIC(6,1) REFERENCES code(c))")
        .unwrap();
    db.exec("INSERT INTO ref VALUES (1, 1.50)").unwrap();
    let err = db.exec("INSERT INTO ref VALUES (2, 2.5)").unwrap_err();
    assert!(
        err.message.contains("Key (c)=(2.5)"),
        "got: {}",
        err.message
    );
    let _ = fs::remove_file(&p);
}

/// #135 interplay: FK keys compare by numeric value across INTEGER / NUMERIC /
/// REAL, as Postgres does — a NUMERIC(10,0) column referencing an INTEGER PK,
/// and a NUMERIC PK referenced by an INTEGER column.
#[test]
fn numeric_and_integer_keys_match_by_value() {
    let (_p, mut c) = fresh("numeric");
    c.exec("CREATE TABLE inv (id INTEGER PRIMARY KEY)").unwrap();
    c.exec("INSERT INTO inv VALUES (1), (2)").unwrap();
    c.exec(
        "CREATE TABLE pay (id INTEGER PRIMARY KEY, inv_id NUMERIC(10,0) \
         REFERENCES inv(id) ON DELETE CASCADE ON UPDATE CASCADE)",
    )
    .unwrap();
    c.exec("INSERT INTO pay VALUES (10, 1), (11, 2.0)").unwrap();
    assert_eq!(
        err(&mut c, "INSERT INTO pay VALUES (12, 3)").status,
        EngineStatus::ErrConstraint
    );
    c.exec("UPDATE inv SET id = 5 WHERE id = 2").unwrap();
    assert_eq!(
        rows(&mut c, "SELECT inv_id FROM pay WHERE id = 11"),
        vec![vec!["5".to_string()]]
    );
    c.exec("DELETE FROM inv WHERE id = 1").unwrap();
    assert_eq!(count(&mut c, "pay"), 1);

    c.exec("CREATE TABLE acct (code NUMERIC(6,2) PRIMARY KEY)")
        .unwrap();
    c.exec("INSERT INTO acct VALUES (7.50), (8)").unwrap();
    c.exec("CREATE TABLE line (id INTEGER PRIMARY KEY, code INTEGER REFERENCES acct(code))")
        .unwrap();
    c.exec("INSERT INTO line VALUES (1, 8)").unwrap();
    let e = err(&mut c, "INSERT INTO line VALUES (2, 9)");
    assert!(e.message.contains("Key (code)=(9)"), "{}", e.message);
    assert_eq!(
        err(&mut c, "DELETE FROM acct WHERE code = 8.00").status,
        EngineStatus::ErrConstraint
    );
    c.exec("DELETE FROM acct WHERE code = 7.5").unwrap();
}
