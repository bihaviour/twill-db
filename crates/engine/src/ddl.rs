//! Transactional DDL (#136): `CREATE`/`ALTER`/`DROP TABLE`, `CREATE`/`DROP
//! INDEX` (incl. HNSW), views and RLS policies run inside `BEGIN … COMMIT` and
//! roll back atomically with the transaction's DML.
//!
//! ## Mechanism: a per-transaction copy-on-write overlay
//!
//! The first DDL statement in a transaction takes the write lane (single writer
//! per database), drains the group-commit pipeline, and clones the shared
//! [`Store`] into a [`DdlOverlay`]. The clone is O(catalog) — tables and indexes
//! sit behind `Arc` and are deep-copied only when the overlay first mutates them.
//! From then on *every* statement of that transaction (DDL, DML and reads) runs
//! against the overlay, so:
//!
//! * **Isolation** — other connections keep reading the shared store; they never
//!   see an uncommitted table, column, index, view or policy.
//! * **Atomic commit** — the transaction's buffered WAL ops (catalog facts and row
//!   ops interleaved in statement order) are appended as **one** batch with
//!   **one** `Commit` marker; only once that is durable is the overlay swapped in
//!   as the shared store. Replay already applies a commit group's ops in order
//!   ([`crate::db`]), so the WAL change is nil: no new op, old logs replay as-is.
//! * **Rollback** — `ROLLBACK`, a failed commit, or dropping the connection just
//!   discards the overlay (plus the owner's pre-overlay pending rows in the shared
//!   store). `ROLLBACK TO SAVEPOINT` restores the overlay as it was when the
//!   savepoint was set (another cheap clone), or discards it entirely when the
//!   savepoint predates the transaction's first DDL.
//!
//! New DDL kinds (FK enforcement, B-tree indexes) plug in by adding an arm to
//! [`execute`] that validates against the overlay store, mutates it, and returns
//! the WAL ops to buffer — nothing else in the commit path changes.
//!
//! ## Concurrency rule (first-committer-wins on schema)
//!
//! A transaction holding an overlay holds the write lane until it ends, so DDL
//! serializes against every other writer (like Postgres' `ACCESS EXCLUSIVE`, but
//! database-wide — the engine is single-writer anyway). Each table records the
//! commit LSN of the last DDL that changed it ([`crate::store::Table::schema_lsn`]).
//! A transaction whose snapshot predates that LSN may not write the table — DML
//! or DDL — and gets `ENGINE_ERR_CONFLICT` (retryable), mirroring the existing
//! row-level first-committer-wins rule.

use crate::catalog::{Column, ForeignKey, Policy, TableSchema};
use crate::error::{EngineError, EngineStatus, Result};
use crate::sql::{self, AlterAction, ForeignKeySpec, PolicyDef, SelectStmt, Stmt};
use crate::store::Store;
use crate::vector::IndexDef;
use crate::wal::WalOp;
use std::collections::HashSet;

/// A transaction's private copy of the store, created by its first DDL.
#[derive(Clone)]
pub(crate) struct DdlOverlay {
    /// Copy-on-write clone of the shared store; the transaction's whole view.
    pub store: Store,
    /// Lowercased names of tables whose schema this transaction changed; their
    /// `schema_lsn` is stamped with the commit LSN.
    pub touched: HashSet<String>,
    /// Vector indexes created by this transaction, checkpointed to pages after
    /// commit (VH-1) so a cold open need not rebuild them.
    pub created_indexes: Vec<String>,
}

impl DdlOverlay {
    pub fn new(base: &Store) -> DdlOverlay {
        DdlOverlay {
            store: base.clone(),
            touched: HashSet::new(),
            created_indexes: Vec::new(),
        }
    }
}

/// First-committer-wins on schema: refuse a write to `table` by a transaction
/// whose snapshot predates the table's last committed schema change.
pub(crate) fn check_schema_conflict(store: &Store, table: &str, snapshot: u64) -> Result<()> {
    if let Some(t) = store.table(table) {
        if t.schema_lsn > snapshot {
            return Err(EngineError::new(
                EngineStatus::ErrConflict,
                format!(
                    "table {table} was altered by a concurrent transaction; retry the transaction"
                ),
            ));
        }
    }
    Ok(())
}

/// The existing tables a DDL statement changes (conflict check + `touched`).
fn target_tables(store: &Store, stmt: &Stmt) -> Vec<String> {
    match stmt {
        Stmt::CreateTable { name, .. } => vec![name.clone()],
        Stmt::DropTable { name, cascade, .. } => {
            let mut v = vec![name.clone()];
            if *cascade {
                // `CASCADE` also drops the referencing tables' constraints.
                v.extend(
                    crate::fk::referencing(store, name)
                        .into_iter()
                        .map(|(t, _)| t),
                );
            }
            v
        }
        Stmt::AlterTable { table, action } => match action {
            AlterAction::RenameTable { to } => vec![table.clone(), to.clone()],
            _ => vec![table.clone()],
        },
        Stmt::CreateIndex { table, .. } => vec![table.clone()],
        Stmt::CreateBtreeIndex { def, .. } => vec![def.table.clone()],
        Stmt::DropIndex { name, .. } => store
            .index_def(name)
            .map(|d| d.table)
            .or_else(|| store.btree(name).map(|b| b.def.table.clone()))
            .map(|t| vec![t])
            .unwrap_or_default(),
        Stmt::CreatePolicy(def) => vec![def.table.clone()],
        Stmt::DropPolicy { table, .. } => vec![table.clone()],
        _ => Vec::new(),
    }
}

/// Execute one DDL statement against the overlay, returning the WAL ops to
/// buffer in the transaction. Statement-atomic: every check runs before the
/// overlay is mutated, so a failing statement leaves the transaction as it was
/// (the transaction stays open and usable, like a failing DML statement).
pub(crate) fn execute(ov: &mut DdlOverlay, stmt: &Stmt, snapshot: u64) -> Result<Vec<WalOp>> {
    let targets = target_tables(&ov.store, stmt);
    for t in &targets {
        check_schema_conflict(&ov.store, t, snapshot)?;
    }
    let ops = dispatch(ov, stmt)?;
    if !ops.is_empty() {
        ov.touched
            .extend(targets.iter().map(|t| t.to_ascii_lowercase()));
    }
    Ok(ops)
}

fn dispatch(ov: &mut DdlOverlay, stmt: &Stmt) -> Result<Vec<WalOp>> {
    let store = &mut ov.store;
    match stmt {
        Stmt::CreateTable { .. } => create_table(store, stmt),
        Stmt::AlterTable { table, action } => alter(store, table, action),
        Stmt::DropTable {
            name,
            if_exists,
            cascade,
        } => drop_table(store, name, *if_exists, *cascade),
        Stmt::CreateIndex {
            name,
            table,
            column,
            params,
            if_not_exists,
        } => {
            if store.has_index(name) {
                if *if_not_exists {
                    return Ok(Vec::new());
                }
                return Err(EngineError::sql(format!("index {name} already exists")));
            }
            let t = store
                .table(table)
                .ok_or_else(|| EngineError::sql(format!("no such table: {table}")))?;
            let col = t
                .schema
                .column_index(column)
                .ok_or_else(|| EngineError::sql(format!("no such column: {table}.{column}")))?;
            if !t.schema.columns[col].ty.is_vector() {
                return Err(EngineError::sql(format!(
                    "HNSW index requires a vector column; {table}.{column} is not a vector"
                )));
            }
            let def = IndexDef {
                name: name.to_string(),
                table: table.to_string(),
                column: column.to_string(),
                params: *params,
            };
            // Built from every row version the overlay holds, including this
            // transaction's own pending rows (visibility is resolved at query time).
            store.create_index(def.clone());
            ov.created_indexes.push(name.clone());
            Ok(vec![WalOp::CreateIndex { def }])
        }
        // B-tree secondary index (#134): see `btree.rs`.
        Stmt::CreateBtreeIndex { def, if_not_exists } => {
            crate::btree::ddl_create(store, def, *if_not_exists)
        }
        Stmt::DropIndex { name, if_exists } => {
            if store
                .btree(name)
                .is_some_and(|b| b.def.origin != crate::btree::BtreeOrigin::User)
            {
                return Err(EngineError::sql(format!(
                    "cannot drop index {name} because a PRIMARY KEY / UNIQUE constraint requires it"
                )));
            }
            if !store.has_index(name) {
                if *if_exists {
                    return Ok(Vec::new());
                }
                return Err(EngineError::sql(format!("no such index: {name}")));
            }
            store.drop_index(name);
            Ok(vec![WalOp::DropIndex { name: name.clone() }])
        }
        Stmt::CreateView {
            name,
            query,
            sql,
            or_replace,
            if_not_exists,
        } => {
            if store.has_table(name) {
                return Err(EngineError::sql(format!(
                    "cannot create view {name}: a table with that name already exists"
                )));
            }
            if store.has_view(name) && !or_replace {
                if *if_not_exists {
                    return Ok(Vec::new());
                }
                return Err(EngineError::sql(format!("view {name} already exists")));
            }
            if view_would_cycle(store, name, query) {
                return Err(EngineError::sql(format!(
                    "cannot create view {name}: the definition is recursive (unsupported)"
                )));
            }
            store.insert_view(name.clone(), (**query).clone());
            store.set_view_sql(name, sql);
            Ok(vec![WalOp::CreateView {
                name: name.clone(),
                sql: sql.clone(),
            }])
        }
        Stmt::DropView { name, if_exists } => {
            if !store.has_view(name) {
                if *if_exists {
                    return Ok(Vec::new());
                }
                return Err(EngineError::sql(format!("no such view: {name}")));
            }
            store.drop_view(name);
            Ok(vec![WalOp::DropView { name: name.clone() }])
        }
        Stmt::CreatePolicy(def) => create_policy(store, def),
        Stmt::DropPolicy {
            name,
            table,
            if_exists,
        } => {
            let has = store.table(table).is_some_and(|t| {
                t.schema
                    .policies
                    .iter()
                    .any(|p| p.name.eq_ignore_ascii_case(name))
            });
            if !has {
                if *if_exists {
                    return Ok(Vec::new());
                }
                return Err(EngineError::sql(format!(
                    "no such policy: {name} on {table}"
                )));
            }
            store.drop_policy(table, name);
            Ok(vec![WalOp::DropPolicy {
                table: table.clone(),
                name: name.clone(),
            }])
        }
        _ => Err(EngineError::internal("not a DDL statement")),
    }
}

/// `CREATE TABLE`: build the schema (folding a table-level PRIMARY KEY into
/// the columns), resolve and validate its foreign keys (#133), register it.
fn create_table(store: &mut Store, stmt: &Stmt) -> Result<Vec<WalOp>> {
    let Stmt::CreateTable {
        name,
        columns,
        foreign_keys,
        primary_key,
        uniques,
        checks,
        if_not_exists,
    } = stmt
    else {
        return Err(EngineError::internal("not CREATE TABLE"));
    };
    if store.has_table(name) {
        if *if_not_exists {
            return Ok(Vec::new());
        }
        return Err(EngineError::sql(format!("table {name} already exists")));
    }
    let mut cols: Vec<Column> = columns
        .iter()
        .map(|c| Column {
            name: c.name.clone(),
            ty: c.ty,
            primary_key: c.primary_key,
            not_null: c.not_null,
            unique: c.unique,
            autoincrement: c.autoincrement,
            default_sql: c.default_sql.clone(),
        })
        .collect();
    // Fold a table-level PRIMARY KEY (cols) into the columns (a column
    // listed there is primary-key and implicitly NOT NULL).
    for pk in primary_key {
        let idx = cols
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(pk))
            .ok_or_else(|| {
                EngineError::sql(format!("PRIMARY KEY references unknown column {pk}"))
            })?;
        cols[idx].primary_key = true;
        cols[idx].not_null = true;
    }
    let fks = resolve_foreign_keys(store, name, &cols, foreign_keys)?;
    let schema = TableSchema {
        name: name.clone(),
        columns: cols,
        foreign_keys: fks,
        checks: checks.clone(),
        uniques: uniques.clone(),
        rls_enabled: false,
        policies: Vec::new(),
    };
    store.insert_table(schema.clone());
    Ok(vec![WalOp::CreateTable { schema }])
}

/// `DROP TABLE [IF EXISTS] … [CASCADE]`: a table other tables reference needs
/// `CASCADE`, which drops those foreign-key constraints (#133, Postgres).
fn drop_table(store: &mut Store, name: &str, if_exists: bool, cascade: bool) -> Result<Vec<WalOp>> {
    if !store.has_table(name) {
        if if_exists {
            return Ok(Vec::new());
        }
        return Err(EngineError::sql(format!("no such table: {name}")));
    }
    // #133: a table other tables reference cannot be dropped unless
    // `CASCADE`, which drops those foreign-key constraints (Postgres).
    let mut ops = crate::fk::drop_table_dependents(store, name, cascade)?;
    store.drop_table(name);
    ops.push(WalOp::DropTable {
        name: name.to_string(),
    });
    Ok(ops)
}

/// `CREATE POLICY` (Phase 7 RLS): validate the target table and that the
/// predicate texts parse, then register the policy.
fn create_policy(store: &mut Store, def: &PolicyDef) -> Result<Vec<WalOp>> {
    let t = store
        .table(&def.table)
        .ok_or_else(|| EngineError::sql(format!("no such table: {}", def.table)))?;
    if t.schema
        .policies
        .iter()
        .any(|p| p.name.eq_ignore_ascii_case(&def.name))
    {
        return Err(EngineError::sql(format!(
            "policy {} already exists on {}",
            def.name, def.table
        )));
    }
    // Fail fast on a malformed predicate so a bad policy never becomes a
    // durable fact that would later break every query on the table.
    if let Some(u) = &def.using {
        sql::parse_expr(u)?;
    }
    if let Some(c) = &def.check {
        sql::parse_expr(c)?;
    }
    let policy = Policy {
        name: def.name.clone(),
        command: def.command,
        roles: def.roles.clone(),
        using: def.using.clone(),
        check: def.check.clone(),
    };
    store.add_policy(&def.table, policy.clone());
    Ok(vec![WalOp::CreatePolicy {
        table: def.table.clone(),
        policy,
    }])
}

/// `ALTER TABLE` (stage 6D): validate, then apply the schema mutation to the
/// overlay (reshaping row versions for column add/drop) via the same
/// [`crate::db::apply_alter`] replay uses, so live and recovered state agree.
fn alter(store: &mut Store, table: &str, action: &AlterAction) -> Result<Vec<WalOp>> {
    let Some(t) = store.table(table) else {
        return Err(EngineError::sql(format!("no such table: {table}")));
    };
    // Foreign-key actions (#133) and the column add/drop interplay with them.
    let mut ops: Vec<WalOp> = Vec::new();
    match action {
        AlterAction::AddForeignKey(spec) => {
            let schema = t.schema.clone();
            let fk = resolve_one_fk(store, table, &schema.columns, &schema.foreign_keys, spec)?;
            crate::fk::validate_existing(store, table, &fk)?;
            let op = WalOp::AddForeignKey {
                table: table.to_string(),
                fk,
            };
            crate::db::apply_alter(store, &op);
            return Ok(vec![op]);
        }
        AlterAction::DropConstraint { name, if_exists } => {
            let has = t
                .schema
                .foreign_keys
                .iter()
                .any(|f| f.name.eq_ignore_ascii_case(name));
            if !has {
                if *if_exists {
                    return Ok(Vec::new());
                }
                return Err(EngineError::sql(format!(
                    "constraint \"{name}\" of relation \"{table}\" does not exist"
                )));
            }
            let op = WalOp::DropConstraint {
                table: table.to_string(),
                name: name.clone(),
            };
            crate::db::apply_alter(store, &op);
            return Ok(vec![op]);
        }
        AlterAction::DropColumn { name, .. } if t.schema.column_index(name).is_some() => {
            ops = crate::fk::drop_column_dependents(store, table, name)?;
        }
        AlterAction::RenameTable { to } if store.has_table(to) || store.has_view(to) => {
            return Err(EngineError::sql(format!(
                "relation \"{to}\" already exists"
            )));
        }
        _ => {}
    }
    let t = store.table(table).expect("table checked above");
    let op = match action {
        AlterAction::AddColumn(spec) => {
            if t.schema.column_index(&spec.name).is_some() {
                return Err(EngineError::sql(format!(
                    "column {} already exists in {table}",
                    spec.name
                )));
            }
            WalOp::AlterAddColumn {
                table: table.to_string(),
                column: Column {
                    name: spec.name.clone(),
                    ty: spec.ty,
                    // A freshly added column cannot be the primary key.
                    primary_key: false,
                    not_null: spec.not_null,
                    unique: spec.unique,
                    autoincrement: spec.autoincrement,
                    default_sql: spec.default_sql.clone(),
                },
            }
        }
        AlterAction::DropColumn { name, if_exists } => {
            if t.schema.column_index(name).is_none() {
                if *if_exists {
                    return Ok(Vec::new());
                }
                return Err(EngineError::sql(format!("no such column: {table}.{name}")));
            }
            WalOp::AlterDropColumn {
                table: table.to_string(),
                column: name.clone(),
            }
        }
        AlterAction::RenameColumn { from, to } => {
            if t.schema.column_index(from).is_none() {
                return Err(EngineError::sql(format!("no such column: {table}.{from}")));
            }
            if !from.eq_ignore_ascii_case(to) && t.schema.column_index(to).is_some() {
                return Err(EngineError::sql(format!(
                    "column {to} already exists in {table}"
                )));
            }
            WalOp::AlterRenameColumn {
                table: table.to_string(),
                from: from.clone(),
                to: to.clone(),
            }
        }
        AlterAction::RenameTable { to } => WalOp::AlterRenameTable {
            table: table.to_string(),
            to: to.clone(),
        },
        AlterAction::SetRls(enabled) => WalOp::SetRls {
            table: table.to_string(),
            enabled: *enabled,
        },
        AlterAction::AddForeignKey(_) | AlterAction::DropConstraint { .. } => {
            unreachable!("handled above")
        }
    };
    for o in &ops {
        crate::db::apply_alter(store, o);
    }
    crate::db::apply_alter(store, &op);
    ops.push(op);
    // `ADD COLUMN c … REFERENCES p` also adds the constraint (the new column
    // holds only its default, which is validated like any existing row).
    if let AlterAction::AddColumn(spec) = action {
        if let Some((ft, fc)) = &spec.references {
            let fspec = ForeignKeySpec {
                name: None,
                columns: vec![spec.name.clone()],
                foreign_table: ft.clone(),
                foreign_columns: fc.iter().cloned().collect(),
                on_delete: spec.ref_actions.0,
                on_update: spec.ref_actions.1,
            };
            let schema = store.table(table).expect("table exists").schema.clone();
            let fk = resolve_one_fk(store, table, &schema.columns, &schema.foreign_keys, &fspec)?;
            crate::fk::validate_existing(store, table, &fk)?;
            let op = WalOp::AddForeignKey {
                table: table.to_string(),
                fk,
            };
            crate::db::apply_alter(store, &op);
            ops.push(op);
        }
    }
    Ok(ops)
}

/// Resolve parsed foreign keys into catalog form: default the referenced
/// columns to the referenced table's primary key, validate the columns exist on
/// both sides, that the referenced columns form a primary key / `UNIQUE` set
/// (Postgres 42830), and synthesize a `<table>_<cols>_fkey` name when none was
/// declared.
fn resolve_foreign_keys(
    store: &Store,
    table: &str,
    local_columns: &[Column],
    specs: &[ForeignKeySpec],
) -> Result<Vec<ForeignKey>> {
    let mut out: Vec<ForeignKey> = Vec::with_capacity(specs.len());
    for fk in specs {
        let resolved = resolve_one_fk(store, table, local_columns, &out, fk)?;
        out.push(resolved);
    }
    Ok(out)
}

/// Resolve and validate one foreign key of `table` (whose columns are
/// `local_columns`; `existing` are its already-declared FKs, for name clashes).
/// A self-reference resolves against `local_columns` (the table may not exist yet).
fn resolve_one_fk(
    store: &Store,
    table: &str,
    local_columns: &[Column],
    existing: &[ForeignKey],
    fk: &ForeignKeySpec,
) -> Result<ForeignKey> {
    let self_ref = fk.foreign_table.eq_ignore_ascii_case(table);
    // The referenced table's (columns, unique key sets).
    let (ref_cols, ref_uniques): (Vec<Column>, Vec<Vec<String>>) = if self_ref {
        let mut sets: Vec<Vec<String>> = Vec::new();
        let pk: Vec<String> = local_columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect();
        if !pk.is_empty() {
            sets.push(pk);
        }
        sets.extend(
            local_columns
                .iter()
                .filter(|c| c.unique)
                .map(|c| vec![c.name.clone()]),
        );
        if let Some(t) = store.table(table) {
            sets.extend(t.schema.uniques.iter().cloned());
        }
        (local_columns.to_vec(), sets)
    } else {
        let t = store.table(&fk.foreign_table).ok_or_else(|| {
            EngineError::sql(format!(
                "foreign key on {table} references relation \"{}\" which does not exist",
                fk.foreign_table
            ))
        })?;
        let sets = t
            .schema
            .unique_sets()
            .into_iter()
            .map(|s| {
                s.into_iter()
                    .map(|i| t.schema.columns[i].name.clone())
                    .collect()
            })
            .collect();
        (t.schema.columns.clone(), sets)
    };
    let foreign_columns = if fk.foreign_columns.is_empty() {
        let pk: Vec<String> = ref_cols
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect();
        if pk.is_empty() {
            return Err(EngineError::sql(format!(
                "foreign key on {table} references {} which has no known primary key",
                fk.foreign_table
            )));
        }
        pk
    } else {
        fk.foreign_columns.clone()
    };
    if foreign_columns.len() != fk.columns.len() {
        return Err(EngineError::sql(format!(
            "foreign key on {table}: {} local column(s) reference {} column(s)",
            fk.columns.len(),
            foreign_columns.len()
        )));
    }
    let has = |cols: &[Column], n: &str| cols.iter().any(|c| c.name.eq_ignore_ascii_case(n));
    for c in &fk.columns {
        if !has(local_columns, c) {
            return Err(EngineError::sql(format!(
                "foreign key on {table} names unknown column {c}"
            )));
        }
    }
    for c in &foreign_columns {
        if !has(&ref_cols, c) {
            return Err(EngineError::sql(format!(
                "foreign key on {table} references unknown column {}.{c}",
                fk.foreign_table
            )));
        }
    }
    // Postgres 42830: the referenced columns must be a PRIMARY KEY or UNIQUE set.
    let same_set = |set: &[String]| {
        set.len() == foreign_columns.len()
            && set
                .iter()
                .all(|a| foreign_columns.iter().any(|b| a.eq_ignore_ascii_case(b)))
    };
    if !ref_uniques.iter().any(|s| same_set(s)) {
        return Err(EngineError::sql(format!(
            "there is no unique constraint matching given keys for referenced table \"{}\"",
            fk.foreign_table
        )));
    }
    let taken = |n: &str| existing.iter().any(|f| f.name.eq_ignore_ascii_case(n));
    let name = match &fk.name {
        Some(n) if taken(n) => {
            return Err(EngineError::sql(format!(
                "constraint \"{n}\" for relation \"{table}\" already exists"
            )));
        }
        Some(n) => n.clone(),
        None => {
            // Synthesize `<table>_<cols>_fkey`, suffixing a counter on a clash
            // (two FKs over the same columns), like Postgres.
            let base = format!("{table}_{}_fkey", fk.columns.join("_"));
            let mut n = base.clone();
            let mut i = 1;
            while taken(&n) {
                n = format!("{base}{i}");
                i += 1;
            }
            n
        }
    };
    Ok(ForeignKey {
        name,
        columns: fk.columns.clone(),
        foreign_table: fk.foreign_table.clone(),
        foreign_columns,
        on_delete: fk.on_delete,
        on_update: fk.on_update,
    })
}

/// Whether registering view `new_name` with body `query` would create a cycle in
/// the view-dependency graph (direct or transitive self-reference). Every stored
/// view is acyclic by this check, so query-time view expansion always terminates.
fn view_would_cycle(store: &Store, new_name: &str, query: &SelectStmt) -> bool {
    let mut stack = sql::referenced_relations(query);
    let mut seen: HashSet<String> = HashSet::new();
    while let Some(n) = stack.pop() {
        if n.eq_ignore_ascii_case(new_name) {
            return true;
        }
        if !seen.insert(n.to_ascii_lowercase()) {
            continue;
        }
        if let Some(view_query) = store.view(&n) {
            stack.extend(sql::referenced_relations(view_query));
        }
    }
    false
}
