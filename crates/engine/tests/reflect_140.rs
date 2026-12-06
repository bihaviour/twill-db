//! #140 logical-backup support in the engine: the reflection surface a dump
//! re-emits (`constraints` / `views` / `indexes`, durable across a WAL replay
//! and visible inside a DDL transaction) and the Postgres hex `bytea` literal
//! (`'\x…'::bytea`) a dump's blob values restore through.

use engine::{Connection, Value};

fn temp_url(tag: &str) -> String {
    let p = std::env::temp_dir().join(format!("twill-reflect140-{tag}-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&p);
    format!("file://{}", p.display())
}

#[test]
fn bytea_hex_literal_decodes_to_a_blob() {
    let mut c = Connection::open(&temp_url("bytea")).unwrap();
    c.exec("CREATE TABLE b (id integer PRIMARY KEY, data bytea)")
        .unwrap();
    c.exec("INSERT INTO b VALUES (1, '\\x00FF10'::bytea), (2, '\\x'::bytea)")
        .unwrap();
    let rs = c.query("SELECT data FROM b ORDER BY id").unwrap();
    assert_eq!(rs.rows[0][0], Value::Blob(vec![0x00, 0xff, 0x10]));
    assert_eq!(rs.rows[1][0], Value::Blob(Vec::new()));
    // Not hex format: stays text (the pre-#140 pass-through).
    let rs = c.query("SELECT 'plain'::bytea, '\\xzz'::bytea").unwrap();
    assert_eq!(rs.rows[0][0], Value::Text("plain".into()));
    assert_eq!(rs.rows[0][1], Value::Text("\\xzz".into()));
}

#[test]
fn constraints_views_and_indexes_reflect_and_survive_replay() {
    let url = temp_url("reflect");
    {
        let mut c = Connection::open(&url).unwrap();
        for s in [
            "CREATE TABLE t (id integer PRIMARY KEY AUTOINCREMENT, a text, b text, v vector(2), \
             CHECK (length(a) > 0), UNIQUE (a, b))",
            "CREATE INDEX t_v ON t USING hnsw (v vector_ip_ops) WITH (m = 12)",
            "CREATE VIEW va AS SELECT a FROM t",
            "CREATE VIEW vb AS SELECT a FROM va",
            "CREATE VIEW gone AS SELECT 1",
            "DROP VIEW gone",
            "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
        ] {
            c.exec(s).unwrap();
        }
    }
    let c = Connection::open(&url).unwrap(); // reopen: everything from the WAL
    let cons = c.constraints();
    assert_eq!(cons.len(), 1);
    assert_eq!(cons[0].autoincrement, vec!["id".to_string()]);
    assert_eq!(
        cons[0].uniques,
        vec![vec!["a".to_string(), "b".to_string()]]
    );
    assert_eq!(cons[0].checks.len(), 1);
    assert!(cons[0].rls_enabled);
    let views: Vec<(String, String)> = c.views().into_iter().map(|v| (v.name, v.sql)).collect();
    assert_eq!(
        views,
        vec![
            (
                "va".to_string(),
                "CREATE VIEW va AS SELECT a FROM t".to_string()
            ),
            (
                "vb".to_string(),
                "CREATE VIEW vb AS SELECT a FROM va".to_string()
            ),
        ]
    );
    let ix = c.indexes();
    assert_eq!(ix.len(), 1);
    assert_eq!(
        (
            ix[0].name.as_str(),
            ix[0].table.as_str(),
            ix[0].column.as_str()
        ),
        ("t_v", "t", "v")
    );
    assert_eq!(
        (ix[0].method, ix[0].metric, ix[0].m),
        ("hnsw", "inner_product", 12)
    );
}

#[test]
fn reflection_sees_the_ddl_transaction_overlay() {
    let mut c = Connection::open(&temp_url("overlay")).unwrap();
    c.exec("CREATE TABLE t (id integer PRIMARY KEY)").unwrap();
    c.exec("BEGIN").unwrap();
    c.exec("CREATE VIEW v AS SELECT id FROM t").unwrap();
    assert_eq!(c.views().len(), 1);
    c.exec("ROLLBACK").unwrap();
    assert!(c.views().is_empty());
}
