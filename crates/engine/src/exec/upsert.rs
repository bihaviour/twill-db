//! Upsert conflict resolution (#134): `INSERT … ON CONFLICT [target] DO
//! NOTHING | DO UPDATE` and SQLite's `INSERT OR IGNORE | REPLACE`.
//!
//! Each proposed row is probed against **every** unique key of the table — the
//! primary key, column / table `UNIQUE` constraints, and user `CREATE UNIQUE
//! INDEX`es — through their B-tree indexes ([`unique_holders`]). Then, as in
//! Postgres:
//!
//! * `ON CONFLICT (cols) | ON CONSTRAINT name` arbitrates only that unique key: a
//!   clash on it is resolved (`DO NOTHING` skips, `DO UPDATE` updates the holder);
//!   a clash on any other unique key raises 23505.
//! * `ON CONFLICT DO NOTHING` with no target (and `INSERT OR IGNORE`) skips a row
//!   that clashes on any unique key. `DO UPDATE` with no target keys on the
//!   primary key (the engine's historical rule).
//! * `INSERT OR REPLACE` deletes every row the new one clashes with, then inserts.
//!
//! A key another in-flight writer is inserting is a retryable conflict, never a
//! silent duplicate. Rows the same statement already wrote are indexed eagerly,
//! so they count as holders too.

use super::*;
use crate::sql::ConflictTarget;
use std::collections::BTreeSet;

/// A live version holding one of the proposed row's unique keys.
pub(super) struct Holder {
    /// Which unique key: `pk`, `u:<sorted column positions>` (a `UNIQUE`
    /// constraint) or `i:<index name>` (a user unique index).
    id: String,
    vid: u64,
    /// The 23505 message for a clash on this key.
    msg: String,
}

impl Holder {
    pub(super) fn violation(&self) -> EngineError {
        EngineError::constraint(self.msg.clone())
    }
}

/// The holder id of a constraint key set.
fn set_id(set: &[usize], is_pk: bool) -> String {
    if is_pk {
        return "pk".into();
    }
    let mut s = set.to_vec();
    s.sort_unstable();
    let parts: Vec<String> = s.iter().map(usize::to_string).collect();
    format!("u:{}", parts.join(","))
}

fn index_id(name: &str) -> String {
    format!("i:{}", name.to_ascii_lowercase())
}

/// Every live version holding one of `row`'s unique keys (versions in
/// `exclude` skipped), or a retryable conflict when a concurrent in-flight
/// writer is inserting one of them. Key equality is each path's own: the
/// constraint keys compare like the PRIMARY KEY / UNIQUE checks
/// (`composite_key`), user indexes by their encoded key.
pub(super) fn unique_holders(
    store: &Store,
    actx: &ApplyCtx,
    row: &[Value],
    exclude: &HashSet<u64>,
) -> Result<Vec<Holder>> {
    let (schema, table, me) = (actx.schema, actx.table, actx.wc.owner);
    let pk = schema.primary_key_indices();
    let mut out = Vec::new();
    for set in schema.unique_sets() {
        let is_pk = !pk.is_empty() && set == pk;
        // NULLs are distinct for UNIQUE (the primary key keeps its old rule).
        if !is_pk && set.iter().any(|&i| row[i].is_null()) {
            continue;
        }
        let key = composite_key(row, &set);
        let names = pk_names(schema, &set);
        for v in key_rows(store, table, &set, row) {
            if exclude.contains(&v.vid) || composite_key(&v.values, &set) != key {
                continue;
            }
            if v.visible_to_writer(store.committed_lsn, me) {
                out.push(Holder {
                    id: set_id(&set, is_pk),
                    vid: v.vid,
                    msg: format!("UNIQUE constraint failed: {table}.{names}"),
                });
            } else if v.create_lsn == PENDING && v.owner != me && v.delete_lsn == 0 {
                return Err(crate::btree::unique_race(table, &names));
            }
        }
    }
    for (name, vid) in crate::btree::unique_index_holders(store, table, row, exclude, me)? {
        out.push(Holder {
            id: index_id(&name),
            msg: format!("UNIQUE constraint failed: {table} (index {name})"),
            vid,
        });
    }
    Ok(out)
}

fn no_arbiter() -> EngineError {
    EngineError::sql(
        "there is no unique or exclusion constraint matching the ON CONFLICT specification",
    )
}

/// The holder ids an `ON CONFLICT` target arbitrates; `None` = every unique key.
fn arbiters(
    store: &Store,
    actx: &ApplyCtx,
    target: &ConflictTarget,
    update: bool,
) -> Result<Option<HashSet<String>>> {
    let schema = actx.schema;
    let pk = schema.primary_key_indices();
    match target {
        ConflictTarget::Any if !update => Ok(None),
        ConflictTarget::Any => Ok(Some(if pk.is_empty() {
            HashSet::new()
        } else {
            HashSet::from(["pk".to_string()])
        })),
        ConflictTarget::Columns(cols) => {
            let mut want: Vec<usize> = cols
                .iter()
                .map(|c| {
                    schema
                        .column_index(c)
                        .ok_or_else(|| EngineError::sql(format!("no such column: {c}")))
                })
                .collect::<Result<_>>()?;
            want.sort_unstable();
            want.dedup();
            let mut ids = HashSet::new();
            for set in schema.unique_sets() {
                let mut s = set.clone();
                s.sort_unstable();
                if s == want {
                    ids.insert(set_id(&set, !pk.is_empty() && set == pk));
                }
            }
            for ix in store.btrees_on(actx.table) {
                let user = ix.def.unique
                    && ix.def.origin == crate::btree::BtreeOrigin::User
                    && ix.def.predicate.is_none();
                if let Some(mut c) = ix.plain_cols().filter(|_| user) {
                    c.sort_unstable();
                    c.dedup();
                    if c == want {
                        ids.insert(index_id(&ix.def.name));
                    }
                }
            }
            if ids.is_empty() {
                return Err(no_arbiter());
            }
            Ok(Some(ids))
        }
        ConflictTarget::Constraint(name) => {
            let ix = store
                .btree(name)
                .filter(|b| b.def.unique && b.def.table.eq_ignore_ascii_case(actx.table))
                .ok_or_else(no_arbiter)?;
            let id = match ix.def.origin {
                crate::btree::BtreeOrigin::User => index_id(&ix.def.name),
                crate::btree::BtreeOrigin::PrimaryKey => "pk".into(),
                crate::btree::BtreeOrigin::Unique => {
                    set_id(&ix.plain_cols().ok_or_else(no_arbiter)?, false)
                }
            };
            Ok(Some(HashSet::from([id])))
        }
    }
}

/// Resolve one proposed row of an upsert. Returns the row written, or `None`
/// when it was skipped (`DO NOTHING` / `OR IGNORE`, or a `DO UPDATE … WHERE`
/// that did not match).
pub(super) fn upsert_row(
    store: &mut Store,
    actx: &ApplyCtx,
    vals: Vec<Value>,
    on_conflict: &OnConflict,
    wal: &mut Vec<WalOp>,
) -> Result<Option<Vec<Value>>> {
    let owner = actx.wc.owner;
    let holders = unique_holders(store, actx, &vals, &HashSet::new())?;
    match on_conflict {
        OnConflict::Nothing { target } => {
            // Resolved before looking at clashes: an unmatched target is an
            // error even when this row clashes with nothing (as in Postgres).
            let arb = arbiters(store, actx, target, false)?;
            if let Some(h) = holders.first() {
                return match arb {
                    Some(a) if !holders.iter().any(|h| a.contains(&h.id)) => Err(h.violation()),
                    _ => Ok(None),
                };
            }
        }
        OnConflict::Update {
            target,
            sets,
            filter,
        } => {
            let arb = arbiters(store, actx, target, true)?.unwrap_or_default();
            if let Some(h) = holders.iter().find(|h| arb.contains(&h.id)) {
                let vid = h.vid;
                return upsert_update(store, actx, vid, &vals, sets, filter, wal);
            }
            if let Some(h) = holders.first() {
                return Err(h.violation());
            }
        }
        OnConflict::Replace => {
            let doomed: BTreeSet<u64> = holders.iter().map(|h| h.vid).collect();
            for vid in doomed {
                supersede(store, actx.table, vid, owner, wal);
            }
        }
        OnConflict::Error => {
            if let Some(h) = holders.first() {
                return Err(h.violation());
            }
        }
    }
    append_version(store, actx.table, &vals, owner, wal);
    Ok(Some(vals))
}
