//! Foreign-key enforcement (#133): referential integrity with `ON DELETE` /
//! `ON UPDATE` actions (`NO ACTION`, `RESTRICT`, `CASCADE`, `SET NULL`,
//! `SET DEFAULT`), MATCH SIMPLE semantics, composite keys and self-references.
//!
//! ## Where it runs
//!
//! FK enforcement is a **post-statement phase**. A DML statement first runs as
//! before ([`crate::exec`] validates, then applies, emitting its row ops); then
//! [`enforce`] reads that statement's own WAL ops to learn which row versions
//! appeared and disappeared, and:
//!
//! 1. **Referential actions** — for every referenced key the statement removed
//!    (a deleted parent row, or an update that changed the key), the referencing
//!    rows are cascaded / nulled / defaulted *as more row ops of the same
//!    statement*, iterated to a fixpoint (multi-level `a → b → c` and
//!    self-referencing chains). Cascaded effects are ordinary `Insert`/`Delete`
//!    WAL ops, so **replay never re-runs an action** — it just replays rows.
//! 2. **`NO ACTION` / `RESTRICT`** — checked at the end of the statement: a key
//!    that no longer exists in the parent must have no live referencing row.
//!    Constraints are never deferrable, so the two behave the same (Postgres
//!    differs only for deferred checks).
//! 3. **Child-side check** — every new row version still live at the end of the
//!    statement must reference an existing parent key (a NULL in any referencing
//!    column skips the check: MATCH SIMPLE). A row whose key did not change
//!    (an UPDATE of other columns) is not re-checked, so rows that predate
//!    enforcement are never retro-validated by unrelated writes.
//!
//! If any step fails, every op of the statement (its own and the cascaded ones)
//! is undone in the store ([`undo`]) and the error surfaces — the statement is
//! atomic, inside or outside an explicit transaction.
//!
//! ## Snapshot isolation (write skew)
//!
//! All lookups read the **latest committed state plus this writer's own pending
//! versions** (like the unique-key checks), and treat another in-flight writer's
//! pending version that could change the answer as a retryable conflict
//! (`ENGINE_ERR_CONFLICT`, SQLSTATE 40001):
//!
//! * inserting a child whose parent carries another writer's pending delete;
//! * inserting a child whose parent exists only as another writer's pending insert;
//! * removing a parent key that another writer's pending insert references;
//! * cascading onto a referencing row committed after this snapshot, or one
//!   carrying another writer's pending change.
//!
//! The checks are symmetric, so txn A inserting a child of `P` while txn B
//! deletes `P` can never both commit, whichever statement runs first.
//!
//! Parent / child lookups go through [`KeyProbe`]: a B-tree probe when an index
//! (#134 — incl. the PK / UNIQUE constraint indexes) is led by the key columns,
//! else a per-statement hash of the table's key columns. Referential actions
//! find their child rows through the same index ([`action_rows`]).

use crate::catalog::{FkAction, ForeignKey};
use crate::decimal::Decimal;
use crate::error::{EngineError, EngineStatus, Result};
use crate::exec::WriteCtx;
use crate::store::{RowVersion, Store, PENDING};
use crate::value::Value;
use crate::wal::WalOp;
use std::collections::{HashMap, HashSet};

/// Upper bound on cascade rounds — a guard against a pathological `ON UPDATE
/// CASCADE` cycle that never converges (each round is one cascade level).
const MAX_ROUNDS: usize = 100_000;

// ---- catalog helpers (DDL + replay) -----------------------------------------

/// Every foreign key that references `table` (including self-references), as
/// `(referencing table, constraint)`.
pub(crate) fn incoming(store: &Store, table: &str) -> Vec<(String, ForeignKey)> {
    let mut out = Vec::new();
    for t in store.tables() {
        for fk in &t.schema.foreign_keys {
            if fk.foreign_table.eq_ignore_ascii_case(table) {
                out.push((t.schema.name.clone(), fk.clone()));
            }
        }
    }
    out.sort_by(|a, b| (&a.0, &a.1.name).cmp(&(&b.0, &b.1.name)));
    out
}

/// Foreign keys of *other* tables that reference `table` (what blocks a drop).
pub(crate) fn referencing(store: &Store, table: &str) -> Vec<(String, ForeignKey)> {
    incoming(store, table)
        .into_iter()
        .filter(|(t, _)| !t.eq_ignore_ascii_case(table))
        .collect()
}

/// `DROP TABLE` dependents (#133): without `CASCADE`, refuse to drop a table
/// other tables reference (SQLSTATE 2BP01); with it, drop those constraints
/// (applied to `store`) and return their ops.
pub(crate) fn drop_table_dependents(
    store: &mut Store,
    table: &str,
    cascade: bool,
) -> Result<Vec<WalOp>> {
    let deps = referencing(store, table);
    if deps.is_empty() {
        return Ok(Vec::new());
    }
    if !cascade {
        let (child, fk) = &deps[0];
        return Err(EngineError::sql(format!(
            "cannot drop table {table} because other objects depend on it: constraint {} on table {child} depends on table {table} (use DROP … CASCADE to drop the constraint too)",
            fk.name
        )));
    }
    let mut ops = Vec::with_capacity(deps.len());
    for (child, fk) in deps {
        let op = WalOp::DropConstraint {
            table: child,
            name: fk.name,
        };
        crate::db::apply_alter(store, &op);
        ops.push(op);
    }
    Ok(ops)
}

/// `ALTER TABLE … DROP COLUMN` dependents (#133): a column a foreign key
/// *references* cannot be dropped (SQLSTATE 2BP01); the table's own foreign keys
/// over the column are dropped with it (Postgres). Returns the `DropConstraint`
/// ops to apply before the column drop.
pub(crate) fn drop_column_dependents(store: &Store, table: &str, col: &str) -> Result<Vec<WalOp>> {
    for (child, fk) in incoming(store, table) {
        if fk
            .foreign_columns
            .iter()
            .any(|c| c.eq_ignore_ascii_case(col))
        {
            return Err(EngineError::sql(format!(
                "cannot drop column {col} of table {table} because other objects depend on it: constraint {} on table {child} references it",
                fk.name
            )));
        }
    }
    let Some(t) = store.table(table) else {
        return Ok(Vec::new());
    };
    Ok(t.schema
        .foreign_keys
        .iter()
        .filter(|fk| fk.columns.iter().any(|c| c.eq_ignore_ascii_case(col)))
        .map(|fk| WalOp::DropConstraint {
            table: table.to_string(),
            name: fk.name.clone(),
        })
        .collect())
}

/// Register a foreign key on `table` (live `ADD CONSTRAINT` + replay).
pub(crate) fn add_constraint(store: &mut Store, table: &str, fk: ForeignKey) {
    if let Some(t) = store.table_mut(table) {
        t.schema
            .foreign_keys
            .retain(|f| !f.name.eq_ignore_ascii_case(&fk.name));
        t.schema.foreign_keys.push(fk);
    }
}

/// Drop a foreign key by name from `table`; returns whether one was removed.
pub(crate) fn drop_constraint(store: &mut Store, table: &str, name: &str) -> bool {
    match store.table_mut(table) {
        Some(t) => {
            let before = t.schema.foreign_keys.len();
            t.schema
                .foreign_keys
                .retain(|f| !f.name.eq_ignore_ascii_case(name));
            t.schema.foreign_keys.len() != before
        }
        None => false,
    }
}

/// After `ALTER TABLE from RENAME TO to`: repoint every foreign key that
/// referenced `from` (live + replay, so both agree).
pub(crate) fn rename_table_refs(store: &mut Store, from: &str, to: &str) {
    let affected: Vec<String> = store
        .tables()
        .filter(|t| {
            t.schema
                .foreign_keys
                .iter()
                .any(|f| f.foreign_table.eq_ignore_ascii_case(from))
        })
        .map(|t| t.schema.name.clone())
        .collect();
    for name in affected {
        if let Some(t) = store.table_mut(&name) {
            for f in &mut t.schema.foreign_keys {
                if f.foreign_table.eq_ignore_ascii_case(from) {
                    f.foreign_table = to.to_string();
                }
            }
        }
    }
}

/// After `ALTER TABLE table RENAME COLUMN from TO to`: rename the column in the
/// table's own foreign keys and in every foreign key that references it.
pub(crate) fn rename_column_refs(store: &mut Store, table: &str, from: &str, to: &str) {
    let rename = |cols: &mut Vec<String>| {
        for c in cols.iter_mut() {
            if c.eq_ignore_ascii_case(from) {
                *c = to.to_string();
            }
        }
    };
    let affected: Vec<String> = store
        .tables()
        .filter(|t| {
            t.schema.name.eq_ignore_ascii_case(table)
                || t.schema
                    .foreign_keys
                    .iter()
                    .any(|f| f.foreign_table.eq_ignore_ascii_case(table))
        })
        .map(|t| t.schema.name.clone())
        .collect();
    for name in affected {
        let own = name.eq_ignore_ascii_case(table);
        if let Some(t) = store.table_mut(&name) {
            for f in &mut t.schema.foreign_keys {
                if own {
                    rename(&mut f.columns);
                }
                if f.foreign_table.eq_ignore_ascii_case(table) {
                    rename(&mut f.foreign_columns);
                }
            }
        }
    }
}

/// `ALTER TABLE … ADD FOREIGN KEY` (#133): every existing live row of `table`
/// must reference an existing parent key (MATCH SIMPLE). Runs under the DDL
/// overlay, where the write lane is held: the only pending versions are this
/// transaction's own, so a version is live iff it carries no delete stamp.
pub(crate) fn validate_existing(store: &Store, table: &str, fk: &ForeignKey) -> Result<()> {
    let Some(child) = store.table(table) else {
        return Ok(());
    };
    let Some(cidx) = col_indices(&child.schema, &fk.columns) else {
        return Ok(());
    };
    let Some(parent) = store.table(&fk.foreign_table) else {
        return Ok(());
    };
    let Some(pidx) = col_indices(&parent.schema, &fk.foreign_columns) else {
        return Ok(());
    };
    let parents: HashSet<String> = parent
        .rows
        .iter()
        .filter(|r| r.delete_lsn == 0)
        .filter_map(|r| key_of(&r.values, &pidx))
        .collect();
    for r in child.rows.iter().filter(|r| r.delete_lsn == 0) {
        if let Some(k) = key_of(&r.values, &cidx) {
            if !parents.contains(&k) {
                return Err(child_violation(table, fk, &r.values, &cidx));
            }
        }
    }
    Ok(())
}

// ---- statement enforcement --------------------------------------------------

/// A referenced key a statement removed: `(old key, new key if the row was
/// updated, the action that applies)`.
type Removed = (Vec<Value>, Option<Vec<Value>>, FkAction);

/// One row-level effect of the statement: a version that disappeared (`old`)
/// and/or one that appeared (`new`, with its vid). An UPDATE is both.
struct Change {
    table: String,
    old: Option<Vec<Value>>,
    new: Option<(u64, Vec<Value>)>,
    /// Rewritten by a referential action: always re-check the new key, even if
    /// equal to the old one (`SET DEFAULT` back to the very key being removed).
    action: bool,
}

/// A deferred `NO ACTION` / `RESTRICT` check: a key removed from `parent` that
/// `child`'s `fk` must no longer reference at the end of the statement.
struct Deferred {
    child: String,
    fk: ForeignKey,
    keys: Vec<Vec<Value>>,
}

/// Enforce every foreign key touched by a statement whose row ops are `wal`
/// (already applied to `store`). On success `wal` is extended with the cascaded
/// row ops; on failure the whole statement is undone in `store`, `wal` is
/// cleared, and the error is returned.
pub(crate) fn enforce(store: &mut Store, wal: &mut Vec<WalOp>, wc: &WriteCtx) -> Result<()> {
    if wal.is_empty() || !store.tables().any(|t| !t.schema.foreign_keys.is_empty()) {
        return Ok(());
    }
    let res = run(store, wal, wc);
    if res.is_err() {
        undo(store, wc.owner, wal);
        wal.clear();
    }
    res
}

/// Reverse a statement's row ops in the store (newest first).
fn undo(store: &mut Store, owner: u64, wal: &[WalOp]) {
    for op in wal.iter().rev() {
        match op {
            WalOp::Insert { table, vid, .. } => store.undo_pending(table, *vid, owner, true),
            WalOp::Delete { table, vid } => store.undo_pending(table, *vid, owner, false),
            _ => {}
        }
    }
}

fn run(store: &mut Store, wal: &mut Vec<WalOp>, wc: &WriteCtx) -> Result<()> {
    let mut changes = initial_changes(store, wal);
    let mut deferred: Vec<Deferred> = Vec::new();
    let mut cursor = 0;
    let mut rounds = 0;
    while cursor < changes.len() {
        rounds += 1;
        if rounds > MAX_ROUNDS {
            return Err(EngineError::constraint(
                "foreign key referential actions did not converge",
            ));
        }
        let round = cursor..changes.len();
        cursor = changes.len();
        let parents: Vec<String> =
            dedup_tables(changes[round.clone()].iter().filter(|c| c.old.is_some()));
        for parent in parents {
            for (child, fk) in incoming(store, &parent) {
                let removed = removed_keys(store, &parent, &fk, &changes[round.clone()]);
                if removed.is_empty() {
                    continue;
                }
                let mut actioned: Vec<Removed> = Vec::new();
                let mut restricted: Vec<Vec<Value>> = Vec::new();
                for (old, new, action) in removed {
                    match action {
                        FkAction::NoAction | FkAction::Restrict => restricted.push(old),
                        _ => actioned.push((old, new, action)),
                    }
                }
                if !restricted.is_empty() {
                    deferred.push(Deferred {
                        child: child.clone(),
                        fk: fk.clone(),
                        keys: restricted,
                    });
                }
                if !actioned.is_empty() {
                    let produced = apply_action(store, &child, &fk, &actioned, wc, wal)?;
                    changes.extend(produced);
                }
            }
        }
    }
    check_deferred(store, &deferred, wc)?;
    check_children(store, &changes, wc)
}

/// Pair the statement's own ops into [`Change`]s: a `Delete` immediately
/// followed by an `Insert` on the same table is one UPDATE (the shape every
/// update / upsert / replace path emits); anything else stands alone.
fn initial_changes(store: &Store, wal: &[WalOp]) -> Vec<Change> {
    // vid → values for the versions the statement superseded, per table.
    let mut old_vals: HashMap<String, HashMap<u64, Vec<Value>>> = HashMap::new();
    for op in wal {
        if let WalOp::Delete { table, vid } = op {
            old_vals
                .entry(table.to_ascii_lowercase())
                .or_default()
                .insert(*vid, Vec::new());
        }
    }
    for (tname, vids) in old_vals.iter_mut() {
        if let Some(t) = store.table(tname) {
            for r in &t.rows {
                if let Some(slot) = vids.get_mut(&r.vid) {
                    *slot = r.values.clone();
                }
            }
        }
    }
    let mut out = Vec::new();
    let mut i = 0;
    while i < wal.len() {
        match &wal[i] {
            WalOp::Delete { table, vid } => {
                let old = old_vals
                    .get(&table.to_ascii_lowercase())
                    .and_then(|m| m.get(vid))
                    .cloned();
                let paired = match wal.get(i + 1) {
                    Some(WalOp::Insert {
                        table: t2,
                        vid: v2,
                        values,
                    }) if t2.eq_ignore_ascii_case(table) => Some((*v2, values.clone())),
                    _ => None,
                };
                if paired.is_some() {
                    i += 1;
                }
                out.push(Change {
                    table: table.clone(),
                    old,
                    new: paired,
                    action: false,
                });
            }
            WalOp::Insert { table, vid, values } => out.push(Change {
                table: table.clone(),
                old: None,
                new: Some((*vid, values.clone())),
                action: false,
            }),
            _ => {}
        }
        i += 1;
    }
    out
}

fn dedup_tables<'a>(it: impl Iterator<Item = &'a Change>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for c in it {
        if seen.insert(c.table.to_ascii_lowercase()) {
            out.push(c.table.clone());
        }
    }
    out
}

/// The referenced keys of `fk` (on `parent`) that this round's changes removed:
/// `(old key, new key if the row was updated, the action that applies)`. A key
/// an UPDATE left unchanged is not removed; a key with a NULL references nothing.
fn removed_keys(store: &Store, parent: &str, fk: &ForeignKey, round: &[Change]) -> Vec<Removed> {
    let Some(pidx) = store
        .table(parent)
        .and_then(|t| col_indices(&t.schema, &fk.foreign_columns))
    else {
        return Vec::new();
    };
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for c in round
        .iter()
        .filter(|c| c.table.eq_ignore_ascii_case(parent))
    {
        let Some(old) = &c.old else { continue };
        let Some(okey) = key_of(old, &pidx) else {
            continue;
        };
        let new_key = c.new.as_ref().map(|(_, nv)| pick(nv, &pidx));
        if let Some(nk) = &new_key {
            if full_key(nk).as_ref() == Some(&okey) {
                continue; // key unchanged by this UPDATE
            }
        }
        if !seen.insert(okey) {
            continue;
        }
        let action = if c.new.is_some() {
            fk.on_update
        } else {
            fk.on_delete
        };
        out.push((pick(old, &pidx), new_key, action));
    }
    out
}

/// Apply a `CASCADE` / `SET NULL` / `SET DEFAULT` action to the rows of `child`
/// referencing the removed keys, returning the resulting changes.
fn apply_action(
    store: &mut Store,
    child: &str,
    fk: &ForeignKey,
    removed: &[Removed],
    wc: &WriteCtx,
    wal: &mut Vec<WalOp>,
) -> Result<Vec<Change>> {
    let Some(t) = store.table(child) else {
        return Ok(Vec::new());
    };
    let schema = t.schema.clone();
    let Some(cidx) = col_indices(&schema, &fk.columns) else {
        return Ok(Vec::new());
    };
    let by_key: HashMap<String, usize> = removed
        .iter()
        .enumerate()
        .filter_map(|(i, (old, _, _))| full_key(old).map(|k| (k, i)))
        .collect();
    let mut deletes: Vec<(u64, Vec<Value>)> = Vec::new();
    let mut updates: Vec<(u64, Vec<Value>)> = Vec::new();
    for r in action_rows(store, child, &t.rows, &cidx, removed) {
        let Some(k) = key_of(&r.values, &cidx) else {
            continue;
        };
        let Some(&i) = by_key.get(&k) else { continue };
        if pending_other_insert(r, wc.owner) {
            return Err(concurrent_conflict(child));
        }
        if !r.visible_to_writer(store.committed_lsn, wc.owner) {
            continue;
        }
        check_actionable(r, wc, child)?;
        let (_, new_key, action) = &removed[i];
        match action {
            FkAction::Cascade => match new_key {
                None => deletes.push((r.vid, r.values.clone())),
                Some(nk) => {
                    let mut nv = r.values.clone();
                    for (j, &ci) in cidx.iter().enumerate() {
                        nv[ci] = schema.columns[ci].ty.coerce(nk[j].clone());
                    }
                    updates.push((r.vid, nv));
                }
            },
            FkAction::SetNull => {
                let mut nv = r.values.clone();
                for &ci in &cidx {
                    nv[ci] = Value::Null;
                }
                updates.push((r.vid, nv));
            }
            FkAction::SetDefault => {
                let mut nv = r.values.clone();
                for &ci in &cidx {
                    let c = &schema.columns[ci];
                    nv[ci] = match &c.default_sql {
                        Some(d) => c.ty.coerce(crate::exec::eval_const_sql(d)?),
                        None => Value::Null,
                    };
                }
                updates.push((r.vid, nv));
            }
            FkAction::NoAction | FkAction::Restrict => {}
        }
    }
    let mut out = Vec::with_capacity(deletes.len() + updates.len());
    for (vid, old) in deletes {
        if let Some(v) = store.table_mut(child).and_then(|t| t.version_mut(vid)) {
            v.delete_lsn = PENDING;
            v.owner = wc.owner;
        }
        wal.push(WalOp::Delete {
            table: child.to_string(),
            vid,
        });
        out.push(Change {
            table: child.to_string(),
            old: Some(old),
            new: None,
            action: true,
        });
    }
    if !updates.is_empty() {
        let olds: HashMap<u64, Vec<Value>> = {
            let ids: HashSet<u64> = updates.iter().map(|(v, _)| *v).collect();
            store
                .table(child)
                .map(|t| {
                    t.rows
                        .iter()
                        .filter(|r| ids.contains(&r.vid))
                        .map(|r| (r.vid, r.values.clone()))
                        .collect()
                })
                .unwrap_or_default()
        };
        let order: Vec<u64> = updates.iter().map(|(v, _)| *v).collect();
        let ops = crate::exec::apply_fk_updates(store, child, updates, wc)?;
        // `apply_fk_updates` emits a (Delete old, Insert new) pair per row, in order.
        for (pair, old_vid) in ops.chunks(2).zip(order) {
            if let [WalOp::Delete { .. }, WalOp::Insert { vid, values, .. }] = pair {
                out.push(Change {
                    table: child.to_string(),
                    old: olds.get(&old_vid).cloned(),
                    new: Some((*vid, values.clone())),
                    action: true,
                });
            }
        }
        wal.extend(ops);
    }
    Ok(out)
}

/// The child versions a referential action must examine: the B-tree candidates
/// for the removed keys when an index is led by the FK columns (#134), else
/// every version. A superset in vid order — the caller still matches `key_of`.
fn action_rows<'t>(
    store: &'t Store,
    child: &str,
    rows: &'t [RowVersion],
    cidx: &[usize],
    removed: &[Removed],
) -> Vec<&'t RowVersion> {
    let mut vids: Vec<u64> = Vec::new();
    for (old, _, _) in removed {
        if old.iter().any(Value::is_null) {
            continue; // a NULL key references nothing
        }
        match crate::btree::key_candidates_for(store, child, cidx, old) {
            Some(v) => vids.extend(v),
            None => return rows.iter().collect(),
        }
    }
    vids.sort_unstable();
    vids.dedup();
    let Some(t) = store.table(child) else {
        return Vec::new();
    };
    vids.into_iter().filter_map(|v| t.version(v)).collect()
}

/// A referencing row an action is about to rewrite must be one this snapshot
/// could see and that no concurrent writer holds (first-committer-wins).
fn check_actionable(r: &RowVersion, wc: &WriteCtx, table: &str) -> Result<()> {
    let created_after = r.create_lsn != PENDING && r.create_lsn > wc.snapshot;
    let held = r.delete_lsn == PENDING && r.owner != wc.owner;
    if created_after || held {
        return Err(concurrent_conflict(table));
    }
    Ok(())
}

fn pending_other_insert(r: &RowVersion, me: u64) -> bool {
    r.create_lsn == PENDING && r.owner != me && r.delete_lsn == 0
}

fn concurrent_conflict(table: &str) -> EngineError {
    EngineError::new(
        EngineStatus::ErrConflict,
        format!(
            "write conflict: foreign key check on {table} races a concurrent transaction; retry the transaction"
        ),
    )
}

/// End-of-statement `NO ACTION` / `RESTRICT`: each removed key that is still
/// gone from the parent must have no live referencing row.
fn check_deferred(store: &Store, deferred: &[Deferred], wc: &WriteCtx) -> Result<()> {
    let mut probes = Probes::default();
    for d in deferred {
        for key in &d.keys {
            let parent = probes.get(store, &d.fk.foreign_table, &d.fk.foreign_columns, wc);
            if parent.state(store, key).live {
                continue; // the key survived the statement (e.g. re-inserted)
            }
            let children = probes.get(store, &d.child, &d.fk.columns, wc);
            let st = children.state(store, key);
            if st.live {
                return Err(EngineError::constraint(format!(
                    "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\": Key ({})=({}) is still referenced from table \"{}\".",
                    d.fk.foreign_table,
                    d.fk.name,
                    d.child,
                    d.fk.foreign_columns.join(", "),
                    render_key(key),
                    d.child
                )));
            }
            if st.pending_insert_other || st.pending_delete_other {
                return Err(concurrent_conflict(&d.child));
            }
        }
    }
    Ok(())
}

/// Child-side check: every new version still live at the end of the statement
/// references an existing parent key (unless a referencing column is NULL or
/// the key is unchanged from the version it replaced).
fn check_children(store: &Store, changes: &[Change], wc: &WriteCtx) -> Result<()> {
    let mut probes = Probes::default();
    let mut live: HashMap<String, HashSet<u64>> = HashMap::new();
    for c in changes {
        let Some((vid, vals)) = &c.new else { continue };
        let Some(t) = store.table(&c.table) else {
            continue;
        };
        if t.schema.foreign_keys.is_empty() {
            continue;
        }
        let lt = live.entry(c.table.to_ascii_lowercase()).or_insert_with(|| {
            t.rows
                .iter()
                .filter(|r| r.create_lsn == PENDING && r.owner == wc.owner && r.delete_lsn == 0)
                .map(|r| r.vid)
                .collect()
        });
        if !lt.contains(vid) {
            continue; // superseded later in the same statement
        }
        for fk in &t.schema.foreign_keys {
            let Some(cidx) = col_indices(&t.schema, &fk.columns) else {
                continue;
            };
            let Some(k) = key_of(vals, &cidx) else {
                continue; // MATCH SIMPLE: a NULL references nothing
            };
            if let (Some(old), false) = (&c.old, c.action) {
                if key_of(old, &cidx).as_ref() == Some(&k) {
                    continue; // key unchanged: not re-validated
                }
            }
            if store.table(&fk.foreign_table).is_none() {
                continue; // dangling legacy constraint (parent dropped pre-#133)
            }
            let st = probes
                .get(store, &fk.foreign_table, &fk.foreign_columns, wc)
                .state(store, &pick(vals, &cidx));
            // Another writer updating the parent row *without* changing its key
            // (pending delete + pending re-insert of the same key) leaves the key
            // in place whether it commits or aborts — no conflict (the analogue
            // of Postgres' FOR KEY SHARE vs FOR NO KEY UPDATE).
            let kept_by_other = st.pending_delete_other && st.pending_insert_other;
            if !st.live && !kept_by_other {
                if st.pending_delete_other || st.pending_insert_other {
                    return Err(concurrent_conflict(&fk.foreign_table));
                }
                return Err(child_violation(&c.table, fk, vals, &cidx));
            }
        }
    }
    Ok(())
}

fn child_violation(table: &str, fk: &ForeignKey, vals: &[Value], cidx: &[usize]) -> EngineError {
    EngineError::constraint(format!(
        "insert or update on table \"{table}\" violates foreign key constraint \"{}\": Key ({})=({}) is not present in table \"{}\".",
        fk.name,
        fk.columns.join(", "),
        render_key(&pick(vals, cidx)),
        fk.foreign_table
    ))
}

// ---- key lookup ---------------------------------------------------------------

/// What the latest committed state (plus this writer's pending versions) and
/// concurrent writers hold for one key value.
#[derive(Default, Clone, Copy)]
struct KeyState {
    /// A version visible to this writer and not held by another writer.
    live: bool,
    /// A visible version another in-flight writer is deleting.
    pending_delete_other: bool,
    /// A version another in-flight writer is inserting.
    pending_insert_other: bool,
}

/// A table's key-column values → [`KeyState`], built by one scan. The single
/// seam for key lookups: a B-tree secondary index (#134) can replace the scan
/// here without touching the enforcement logic.
enum KeyProbe {
    /// One scan, hashed by key (no index covers the columns).
    Hash(HashMap<String, KeyState>),
    /// Per-key B-tree probes (#134) over `table`'s columns `idx`.
    Indexed {
        table: String,
        idx: Vec<usize>,
        owner: u64,
    },
}

/// Fold one version of key `k` into its [`KeyState`] for writer `owner`.
fn note_version(e: &mut KeyState, r: &RowVersion, committed_lsn: u64, owner: u64) -> bool {
    if r.visible_to_writer(committed_lsn, owner) {
        if r.delete_lsn == PENDING && r.owner != owner {
            e.pending_delete_other = true;
        } else {
            e.live = true;
        }
        true
    } else if pending_other_insert(r, owner) {
        e.pending_insert_other = true;
        true
    } else {
        false
    }
}

impl KeyProbe {
    fn build(store: &Store, table: &str, cols: &[String], wc: &WriteCtx) -> KeyProbe {
        let mut keys: HashMap<String, KeyState> = HashMap::new();
        let Some(t) = store.table(table) else {
            return KeyProbe::Hash(keys);
        };
        let Some(idx) = col_indices(&t.schema, cols) else {
            return KeyProbe::Hash(keys);
        };
        if crate::btree::covers(store, table, &idx) {
            return KeyProbe::Indexed {
                table: table.to_string(),
                idx,
                owner: wc.owner,
            };
        }
        for r in &t.rows {
            let Some(k) = key_of(&r.values, &idx) else {
                continue;
            };
            let mut st = keys.get(&k).copied().unwrap_or_default();
            if note_version(&mut st, r, store.committed_lsn, wc.owner) {
                keys.insert(k, st);
            }
        }
        KeyProbe::Hash(keys)
    }

    /// The state of the projected key `key` (one value per probed column).
    fn state(&self, store: &Store, key: &[Value]) -> KeyState {
        let Some(k) = full_key(key) else {
            return KeyState::default();
        };
        match self {
            KeyProbe::Hash(keys) => keys.get(&k).copied().unwrap_or_default(),
            KeyProbe::Indexed { table, idx, owner } => {
                let mut st = KeyState::default();
                let Some(t) = store.table(table) else {
                    return st;
                };
                let rows: Vec<&RowVersion> =
                    match crate::btree::key_candidates_for(store, table, idx, key) {
                        Some(vids) => vids.into_iter().filter_map(|v| t.version(v)).collect(),
                        None => t.rows.iter().collect(),
                    };
                for r in rows {
                    if key_of(&r.values, idx).as_deref() == Some(k.as_str()) {
                        note_version(&mut st, r, store.committed_lsn, *owner);
                    }
                }
                st
            }
        }
    }
}

/// Lazily built [`KeyProbe`]s, keyed by `(table, columns)`. Valid only while
/// the store is not mutated (the deferred and child-side checks run after all
/// referential actions are applied).
#[derive(Default)]
struct Probes {
    built: HashMap<String, KeyProbe>,
}

impl Probes {
    fn get(&mut self, store: &Store, table: &str, cols: &[String], wc: &WriteCtx) -> &KeyProbe {
        let id = format!(
            "{}\0{}",
            table.to_ascii_lowercase(),
            cols.join("\0").to_ascii_lowercase()
        );
        self.built
            .entry(id)
            .or_insert_with(|| KeyProbe::build(store, table, cols, wc))
    }
}

/// Positions of `cols` in a schema, or `None` if any is missing.
fn col_indices(schema: &crate::catalog::TableSchema, cols: &[String]) -> Option<Vec<usize>> {
    cols.iter().map(|c| schema.column_index(c)).collect()
}

fn pick(vals: &[Value], idx: &[usize]) -> Vec<Value> {
    idx.iter()
        .map(|&i| vals.get(i).cloned().unwrap_or(Value::Null))
        .collect()
}

/// A hashable key for the values at `idx`, or `None` if any is NULL (MATCH
/// SIMPLE: such a row references nothing). Numbers compare by value the way
/// Postgres compares them across `INTEGER` / `NUMERIC` / `REAL`: every finite
/// number is keyed by its normalized exact decimal, so `5`, `5.00::numeric`
/// and `5.0::real` are the same key (a `NUMERIC(10,0)` column referencing an
/// `INTEGER` primary key matches).
fn key_of(vals: &[Value], idx: &[usize]) -> Option<String> {
    let mut k = String::new();
    for &i in idx {
        let v = vals.get(i)?;
        if v.is_null() {
            return None;
        }
        let exact = match v {
            Value::Real(r) => Decimal::from_f64(*r).ok(),
            other => other.as_decimal(),
        };
        let part = match (exact, v) {
            (Some(d), _) => format!("#{}", d.normalized()),
            // Date/time (#137): the equality-consistent key (ignores the
            // timestamptz display stamp; intervals key by span).
            (None, Value::Temporal(t)) => t.key(),
            (None, _) => format!("{v:?}"),
        };
        k.push_str(&part);
        k.push('\u{1}');
    }
    Some(k)
}

/// [`key_of`] over every value (an already-projected key).
fn full_key(vals: &[Value]) -> Option<String> {
    key_of(vals, &(0..vals.len()).collect::<Vec<_>>())
}

fn render_key(vals: &[Value]) -> String {
    vals.iter()
        .map(|v| match v {
            Value::Text(s) => s.clone(),
            Value::Int(n) => n.to_string(),
            Value::Real(r) => r.to_string(),
            Value::Numeric(d) => d.to_string(),
            Value::Null => "null".to_string(),
            other => other.render().unwrap_or_else(|| format!("{other:?}")),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    //! Deterministic coverage of the concurrent-writer paths (another writer's
    //! pending versions are hard to freeze from an integration test, since they
    //! only exist inside a group-commit window) and of the WAL compatibility of
    //! the #133 catalog additions.
    use super::*;
    use crate::catalog::{Column, TableSchema};
    use crate::value::ColumnType;

    const ME: u64 = 9;
    const OTHER: u64 = 7;

    fn col(name: &str, pk: bool) -> Column {
        Column {
            name: name.into(),
            ty: ColumnType::Integer,
            primary_key: pk,
            not_null: pk,
            unique: false,
            autoincrement: false,
            default_sql: None,
        }
    }

    fn schema(name: &str, cols: Vec<Column>, fks: Vec<ForeignKey>) -> TableSchema {
        TableSchema {
            name: name.into(),
            columns: cols,
            foreign_keys: fks,
            checks: Vec::new(),
            uniques: Vec::new(),
            rls_enabled: false,
            policies: Vec::new(),
        }
    }

    fn fk(on_delete: FkAction) -> ForeignKey {
        ForeignKey {
            name: "c_pid_fkey".into(),
            columns: vec!["pid".into()],
            foreign_table: "p".into(),
            foreign_columns: vec!["id".into()],
            on_delete,
            on_update: FkAction::NoAction,
        }
    }

    /// Parent `p(id)` and child `c(id, pid → p)`, committed at LSN 1.
    fn store(on_delete: FkAction) -> Store {
        let mut s = Store::default();
        s.insert_table(schema("p", vec![col("id", true)], Vec::new()));
        s.insert_table(schema(
            "c",
            vec![col("id", true), col("pid", false)],
            vec![fk(on_delete)],
        ));
        s.committed_lsn = 1;
        s
    }

    fn push(
        s: &mut Store,
        t: &str,
        values: Vec<Value>,
        create: u64,
        delete: u64,
        owner: u64,
    ) -> u64 {
        let name = t;
        let t = s.table_mut(name).unwrap();
        let vid = t.alloc_vid();
        t.rows.push(RowVersion {
            vid,
            values: values.clone(),
            create_lsn: create,
            delete_lsn: delete,
            owner,
        });
        // Keep the B-tree indexes (#134: the PK index here) in step, as every
        // real write path does.
        s.btree_row_inserted(name, vid, &values);
        vid
    }

    fn wc() -> WriteCtx<'static> {
        WriteCtx {
            snapshot: 1,
            owner: ME,
            params: &[],
        }
    }

    /// My statement inserts child `(1, pid)`; returns its WAL.
    fn my_child_insert(s: &mut Store, pid: i64) -> Vec<WalOp> {
        let values = vec![Value::Int(1), Value::Int(pid)];
        let vid = push(s, "c", values.clone(), PENDING, 0, ME);
        vec![WalOp::Insert {
            table: "c".into(),
            vid,
            values,
        }]
    }

    /// My statement deletes parent version `vid`.
    fn my_parent_delete(s: &mut Store, vid: u64) -> Vec<WalOp> {
        let v = s.table_mut("p").unwrap().version_mut(vid).unwrap();
        v.delete_lsn = PENDING;
        v.owner = ME;
        vec![WalOp::Delete {
            table: "p".into(),
            vid,
        }]
    }

    #[test]
    fn child_insert_vs_parent_pending_delete_conflicts_and_undoes() {
        let mut s = store(FkAction::NoAction);
        push(&mut s, "p", vec![Value::Int(1)], 1, PENDING, OTHER);
        let mut wal = my_child_insert(&mut s, 1);
        let e = enforce(&mut s, &mut wal, &wc()).unwrap_err();
        assert_eq!(e.status, EngineStatus::ErrConflict);
        assert!(wal.is_empty());
        assert!(s.table("c").unwrap().rows.is_empty(), "statement undone");
    }

    #[test]
    fn child_insert_vs_parent_pending_insert_conflicts() {
        let mut s = store(FkAction::NoAction);
        push(&mut s, "p", vec![Value::Int(1)], PENDING, 0, OTHER);
        let mut wal = my_child_insert(&mut s, 1);
        let e = enforce(&mut s, &mut wal, &wc()).unwrap_err();
        assert_eq!(e.status, EngineStatus::ErrConflict);
    }

    #[test]
    fn child_insert_vs_parent_non_key_update_is_fine() {
        let mut s = store(FkAction::NoAction);
        // OTHER updates parent 1 without changing its key.
        push(&mut s, "p", vec![Value::Int(1)], 1, PENDING, OTHER);
        push(&mut s, "p", vec![Value::Int(1)], PENDING, 0, OTHER);
        let mut wal = my_child_insert(&mut s, 1);
        enforce(&mut s, &mut wal, &wc()).unwrap();
        assert_eq!(wal.len(), 1);
    }

    #[test]
    fn child_insert_with_missing_parent_violates() {
        let mut s = store(FkAction::NoAction);
        push(&mut s, "p", vec![Value::Int(1)], 1, 0, 0);
        let mut wal = my_child_insert(&mut s, 2);
        let e = enforce(&mut s, &mut wal, &wc()).unwrap_err();
        assert_eq!(e.status, EngineStatus::ErrConstraint);
        // MATCH SIMPLE: a NULL key is never checked.
        let mut s = store(FkAction::NoAction);
        let values = vec![Value::Int(1), Value::Null];
        let vid = push(&mut s, "c", values.clone(), PENDING, 0, ME);
        let mut wal = vec![WalOp::Insert {
            table: "c".into(),
            vid,
            values,
        }];
        enforce(&mut s, &mut wal, &wc()).unwrap();
    }

    #[test]
    fn parent_delete_vs_child_pending_insert_conflicts() {
        for action in [FkAction::NoAction, FkAction::Cascade, FkAction::SetNull] {
            let mut s = store(action);
            let p = push(&mut s, "p", vec![Value::Int(1)], 1, 0, 0);
            push(
                &mut s,
                "c",
                vec![Value::Int(5), Value::Int(1)],
                PENDING,
                0,
                OTHER,
            );
            let mut wal = my_parent_delete(&mut s, p);
            let e = enforce(&mut s, &mut wal, &wc()).unwrap_err();
            assert_eq!(e.status, EngineStatus::ErrConflict, "{action:?}");
            let pv = s.table("p").unwrap().version(p).unwrap();
            assert_eq!((pv.delete_lsn, pv.owner), (0, 0), "parent delete undone");
        }
    }

    #[test]
    fn cascade_emits_row_ops_and_undo_restores_them() {
        let mut s = store(FkAction::Cascade);
        let p = push(&mut s, "p", vec![Value::Int(1)], 1, 0, 0);
        let c = push(&mut s, "c", vec![Value::Int(5), Value::Int(1)], 1, 0, 0);
        let mut wal = my_parent_delete(&mut s, p);
        enforce(&mut s, &mut wal, &wc()).unwrap();
        assert!(matches!(&wal[1], WalOp::Delete { table, vid } if table == "c" && *vid == c));
        undo(&mut s, ME, &wal);
        let cv = s.table("c").unwrap().version(c).unwrap();
        assert_eq!((cv.delete_lsn, cv.owner), (0, 0));
    }

    /// A `CreateTable` record written before #133 (no trailing action section)
    /// decodes with every FK at `NO ACTION`; a current one round-trips actions;
    /// the new `AddForeignKey` / `DropConstraint` ops round-trip.
    #[test]
    fn wal_actions_are_backward_compatible() {
        let mut f = fk(FkAction::Cascade);
        f.on_update = FkAction::SetNull;
        let sch = schema(
            "c",
            vec![col("id", true), col("pid", false)],
            vec![f.clone()],
        );
        let rec = WalOp::CreateTable { schema: sch }.encode();
        let decoded = |bytes: &[u8]| match WalOp::decode(bytes).unwrap() {
            WalOp::CreateTable { schema } => schema.foreign_keys[0].clone(),
            other => panic!("{other:?}"),
        };
        let now = decoded(&rec.bytes);
        assert_eq!(
            (now.on_delete, now.on_update),
            (FkAction::Cascade, FkAction::SetNull)
        );
        // Strip the trailing section: u32 count + 2 bytes per FK.
        let old = &rec.bytes[..rec.bytes.len() - 6];
        let legacy = decoded(old);
        assert_eq!(
            (legacy.on_delete, legacy.on_update),
            (FkAction::NoAction, FkAction::NoAction)
        );
        assert_eq!(legacy.columns, vec!["pid".to_string()]);

        let add = WalOp::AddForeignKey {
            table: "c".into(),
            fk: f,
        }
        .encode();
        match WalOp::decode(&add.bytes).unwrap() {
            WalOp::AddForeignKey { table, fk } => {
                assert_eq!(table, "c");
                assert_eq!(
                    (fk.on_delete, fk.on_update),
                    (FkAction::Cascade, FkAction::SetNull)
                );
            }
            other => panic!("{other:?}"),
        }
        let drop = WalOp::DropConstraint {
            table: "c".into(),
            name: "x".into(),
        }
        .encode();
        assert!(matches!(
            WalOp::decode(&drop.bytes).unwrap(),
            WalOp::DropConstraint { name, .. } if name == "x"
        ));
    }
}
