//! `schema dump` (spec 19, Milestone 2) — reconstruct `CREATE TABLE` DDL from the
//! live catalog ([`engine::Connection::catalog`], the same `TableSchema` the
//! pgwire server reflects for PostgREST). The output is the schema a fresh
//! database would need to match this one's shape: one `CREATE TABLE` per table
//! with column types, nullability, primary key, and foreign keys.
//!
//! It is *reconstructed*, not a byte-exact replay: the catalog carries column
//! type / nullability / key flags, single-column `UNIQUE` and `DEFAULT`, and FK
//! relationships with their `ON DELETE` / `ON UPDATE` actions (#133), so those
//! round-trip (over both the embedded and `postgres://` transports). Tables are
//! emitted in foreign-key dependency order so the dump replays. Table-level / composite `UNIQUE` and `CHECK` constraints are not
//! part of the reflected catalog and so are not emitted (noted in the docs).
//! User-created indexes (B-tree and HNSW, #134) follow the tables as `CREATE
//! INDEX` statements; the indexes backing PRIMARY KEY / UNIQUE are implied by
//! the table DDL and not repeated.

use super::{open, positional, CmdError::Runtime, CmdError::Usage, CmdResult};
use engine::{CatalogForeignKey, CatalogTable, ColumnType};
use std::collections::HashSet;

/// `twilldb schema dump <url>`.
pub fn cmd_schema(args: &[String]) -> CmdResult {
    match positional(args, 0, "a `schema` subcommand (only `dump` is supported)")? {
        "dump" => {
            let url = positional(args, 1, "<url>")?;
            let mut conn = open(url)?;
            let tables = conn.catalog().map_err(Runtime)?;
            if tables.is_empty() {
                return Ok("-- (no tables)".to_string());
            }
            let mut ddl = dump_ddl(&tables);
            // User indexes (#134) follow the tables; constraint-backed ones are
            // implied by the table DDL.
            for ix in conn.indexes().map_err(Runtime)? {
                if !ix.constraint {
                    ddl.push_str(&format!("\n\n{};", ix.definition));
                }
            }
            Ok(ddl)
        }
        other => Err(Usage(format!(
            "unknown `schema` subcommand '{other}' (only `dump` is supported)"
        ))),
    }
}

/// The whole dump: `CREATE TABLE`s in foreign-key dependency order (a table
/// after the tables it references), since the engine validates a referenced
/// table at `CREATE` time (#133). A reference that cannot be ordered (a cycle
/// between tables) is emitted as a trailing `ALTER TABLE … ADD CONSTRAINT`.
fn dump_ddl(tables: &[CatalogTable]) -> String {
    let key = |n: &str| n.to_ascii_lowercase();
    let mut remaining: Vec<&CatalogTable> = tables.iter().collect();
    let mut created: HashSet<String> = HashSet::new();
    let mut out: Vec<String> = Vec::new();
    let mut deferred: Vec<String> = Vec::new();
    while !remaining.is_empty() {
        // The first (by name) table whose references are all satisfied; if none
        // is (a cycle), take the first remaining and defer its forward refs.
        let ready = |t: &CatalogTable| {
            t.foreign_keys.iter().all(|fk| {
                fk.foreign_table.eq_ignore_ascii_case(&t.name)
                    || created.contains(&key(&fk.foreign_table))
                    || !tables
                        .iter()
                        .any(|o| o.name.eq_ignore_ascii_case(&fk.foreign_table))
            })
        };
        let i = remaining.iter().position(|t| ready(t)).unwrap_or(0);
        let t = remaining.remove(i);
        let (ddl, later) = create_table_ddl(t, &created);
        out.push(ddl);
        deferred.extend(later);
        created.insert(key(&t.name));
    }
    out.extend(deferred);
    out.join("\n\n")
}

/// A foreign key's constraint clause: `CONSTRAINT n FOREIGN KEY (…) REFERENCES
/// t (…)` plus any non-default `ON DELETE` / `ON UPDATE` action (#133).
fn fk_clause(fk: &CatalogForeignKey) -> String {
    let mut s = format!(
        "CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({})",
        fk.name,
        fk.columns.join(", "),
        fk.foreign_table,
        fk.foreign_columns.join(", "),
    );
    if fk.on_delete != "NO ACTION" {
        s.push_str(&format!(" ON DELETE {}", fk.on_delete));
    }
    if fk.on_update != "NO ACTION" {
        s.push_str(&format!(" ON UPDATE {}", fk.on_update));
    }
    s
}

/// One table's `CREATE TABLE` statement, reconstructed from its catalog entry,
/// plus the `ALTER TABLE … ADD CONSTRAINT` statements for foreign keys that
/// reference a table not yet `created` (emitted after every table).
fn create_table_ddl(t: &CatalogTable, created: &HashSet<String>) -> (String, Vec<String>) {
    let mut lines: Vec<String> = Vec::new();
    // How many columns are primary key: a single PK is inlined on the column; a
    // composite PK becomes a table-level `PRIMARY KEY (…)` constraint.
    let pk_cols: Vec<&str> = t
        .columns
        .iter()
        .filter(|c| c.primary_key)
        .map(|c| c.name.as_str())
        .collect();
    let inline_pk = pk_cols.len() == 1;

    for c in &t.columns {
        let mut col = format!("  {} {}", c.name, sql_type(c.ty));
        if c.primary_key && inline_pk {
            col.push_str(" PRIMARY KEY");
        } else if c.not_null {
            // An inlined PRIMARY KEY already implies NOT NULL.
            col.push_str(" NOT NULL");
        }
        // `unique` is reflected only for non-PK columns (a PK is already unique).
        if c.unique {
            col.push_str(" UNIQUE");
        }
        if let Some(default) = &c.default_sql {
            col.push_str(&format!(" DEFAULT {default}"));
        }
        lines.push(col);
    }
    if pk_cols.len() > 1 {
        lines.push(format!("  PRIMARY KEY ({})", pk_cols.join(", ")));
    }
    let mut later = Vec::new();
    for fk in &t.foreign_keys {
        let inline = fk.foreign_table.eq_ignore_ascii_case(&t.name)
            || created.contains(&fk.foreign_table.to_ascii_lowercase());
        if inline {
            lines.push(format!("  {}", fk_clause(fk)));
        } else {
            later.push(format!("ALTER TABLE {} ADD {};", t.name, fk_clause(fk)));
        }
    }
    (
        format!("CREATE TABLE {} (\n{}\n);", t.name, lines.join(",\n")),
        later,
    )
}

/// The SQL type keyword for an engine storage class (the inverse of the parser's
/// type mapping, so the dump re-parses).
fn sql_type(ty: ColumnType) -> String {
    match ty {
        ColumnType::Integer => "integer".to_string(),
        ColumnType::Real => "real".to_string(),
        ColumnType::Text => "text".to_string(),
        ColumnType::Blob => "blob".to_string(),
        ColumnType::Vector(n) => format!("vector({n})"),
        ColumnType::Numeric(Some((p, s))) => format!("numeric({p},{s})"),
        ColumnType::Numeric(None) => "numeric".to_string(),
        ColumnType::Temporal(k) => k.sql_name().to_string(),
    }
}
