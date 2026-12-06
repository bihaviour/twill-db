//! A connection (engine handle): the transaction state machine plus exec /
//! query / prepared-statement entry points. One connection is single-threaded
//! (spec 02 — one handle, one thread of execution at a time); parallelism comes
//! from opening multiple handles to the shared [`Database`].

use crate::db::{commit_error, Database};
use crate::ddl::DdlOverlay;
use crate::error::{EngineError, Result};
use crate::exec::{run_delete, run_insert, run_select_tuned, run_update, ResultSet, WriteCtx};
use crate::session::SessionContext;
use crate::sql::{self, SessionSet, Stmt};
use crate::value::{ColumnType, Value};
use crate::wal::WalOp;
use std::ffi::CString;
use std::os::raw::c_char;
use std::sync::Arc;
use twill_storage::{block_on, BranchId, BranchRef, Lsn, WalRecord};

struct Txn {
    /// MVCC snapshot LSN captured at transaction start.
    snapshot: u64,
    /// Whether this connection currently holds the write lane.
    writer: bool,
    /// Buffered WAL ops, flushed durably as one batch at commit.
    wal_ops: Vec<WalOp>,
    /// In-flight writer id tagging this transaction's pending store versions, so
    /// group commit can publish/discard exactly this transaction's changes even
    /// while another commit is in flight (see [`crate::group_commit`]).
    owner: u64,
    /// Savepoint stack (stage 6D): each entry records the writer's pending state
    /// (inserted / deleted vids) when the savepoint was set, so `ROLLBACK TO`
    /// can restore it.
    savepoints: Vec<Savepoint>,
    /// The transaction's private copy-on-write store, created by its first DDL
    /// statement (#136). While set, every statement of this transaction runs
    /// against it instead of the shared store; `COMMIT` swaps it in.
    ddl: Option<Box<DdlOverlay>>,
}

struct Savepoint {
    name: String,
    inserted: std::collections::HashSet<u64>,
    deleted: std::collections::HashSet<u64>,
    /// Length of the buffered WAL op list at savepoint time — `ROLLBACK TO`
    /// truncates back to it so rolled-back ops never reach the durable commit.
    wal_len: usize,
    /// The transaction's DDL overlay as it stood at the savepoint (a cheap
    /// copy-on-write clone), or `None` if the savepoint predates the first DDL —
    /// `ROLLBACK TO` then discards the overlay entirely (#136).
    overlay: Option<Box<DdlOverlay>>,
}

pub struct Connection {
    db: Arc<Database>,
    txn: Option<Txn>,
    /// Last error message as a stable NUL-terminated string for the C ABI.
    last_error: CString,
    pub last_changes: i64,
    pub last_lsn: i64,
    /// VH-3: per-session HNSW `ef_search` override (`SET twill.vector_ef_search`).
    /// `None` means each index uses its configured default. Pure parameter
    /// binding — no durable or shared state, so it never affects branching or
    /// scale-to-zero.
    vector_ef_search: Option<usize>,
    /// The authorization principal for this connection (Phase 7 RLS): the role
    /// and trusted claims policies are evaluated against. Per-connection, so two
    /// handles on the same `Database` never see each other's principal.
    session: SessionContext,
}

/// A reflected row-level-security policy, for wire-protocol introspection
/// (`pg_policies`) — the read side of [`Connection::policies`].
pub struct CatalogPolicy {
    pub table: String,
    pub name: String,
    /// `ALL`/`SELECT`/`INSERT`/`UPDATE`/`DELETE`.
    pub command: &'static str,
    /// Roles the policy applies to; empty means `PUBLIC`.
    pub roles: Vec<String>,
    pub using: Option<String>,
    pub check: Option<String>,
}

/// A reflected index ([`Connection::indexes`], #134): user B-tree and HNSW
/// indexes plus the B-tree indexes backing `PRIMARY KEY` / `UNIQUE`.
pub struct CatalogIndex {
    pub table: String,
    pub name: String,
    /// Access method: `btree` or `hnsw`.
    pub method: &'static str,
    pub unique: bool,
    pub primary: bool,
    /// Derived from a `PRIMARY KEY` / `UNIQUE` constraint (already implied by the
    /// table DDL; `schema dump` does not re-emit these).
    pub constraint: bool,
    /// A re-runnable `CREATE INDEX` statement (Postgres `pg_indexes.indexdef`).
    pub definition: String,
}

/// A reflected table, for wire-protocol catalog introspection ([`Connection::catalog`]).
pub struct CatalogTable {
    pub name: String,
    pub columns: Vec<CatalogColumn>,
    pub foreign_keys: Vec<CatalogForeignKey>,
}

/// A reflected foreign-key relationship: the local columns and the table +
/// columns they reference. The pgwire server reflects these into PostgREST's
/// relationship cache to enable resource embedding.
pub struct CatalogForeignKey {
    pub name: String,
    pub columns: Vec<String>,
    pub foreign_table: String,
    pub foreign_columns: Vec<String>,
    /// `ON DELETE` action as SQL (`NO ACTION`, `RESTRICT`, `CASCADE`,
    /// `SET NULL`, `SET DEFAULT`) — enforced since #133.
    pub on_delete: String,
    /// `ON UPDATE` action as SQL (same spellings as `on_delete`).
    pub on_update: String,
}

/// A reflected column: its Postgres type name plus key / nullability flags.
pub struct CatalogColumn {
    pub name: String,
    /// The Postgres type name a client expects (`integer`, `text`, …).
    pub pg_type: &'static str,
    /// The engine's storage class for this column. Carries the `vector(N)`
    /// dimension that `pg_type` flattens to `text`, so a consumer (e.g. the
    /// management CLI's `gen types`) can map a vector to `number[]` rather than
    /// `string`. The pgwire reflection path keys off `pg_type` and ignores this.
    pub ty: ColumnType,
    pub not_null: bool,
    pub primary_key: bool,
    /// A single-column `UNIQUE` constraint (stage 6D). Reflected so `schema dump`
    /// can reconstruct it; the PK already implies uniqueness, so a PK column does
    /// not also set this.
    pub unique: bool,
    /// The column's `DEFAULT <expr>` clause as original SQL text, if any (stage
    /// 6D) — reflected so `schema dump` re-emits it.
    pub default_sql: Option<String>,
    /// 1-based ordinal position in the table.
    pub position: i32,
}

/// Build the one-row result a `SHOW <name>` returns (stage 6E). The column is
/// named after the setting; the value is a best-effort default (the snapshot-
/// isolation level for the isolation GUCs, otherwise empty).
fn show_result(name: &str) -> ResultSet {
    let key = name.to_ascii_lowercase();
    let value = match key.as_str() {
        "transaction_isolation" | "default_transaction_isolation" => "repeatable read",
        "transaction isolation level" => "repeatable read",
        _ => "",
    };
    ResultSet {
        columns: vec![if key.is_empty() {
            "setting".to_string()
        } else {
            name.to_string()
        }],
        types: vec![ColumnType::Text],
        rows: vec![vec![Value::Text(value.to_string())]],
    }
}

/// Build the one-row plan text an `EXPLAIN` returns (stage 6E). For a
/// single-table `SELECT`/`UPDATE`/`DELETE` it names the access path — an
/// `Index Scan using <index>` when a B-tree applies (#134), else `Seq Scan`.
fn explain_result(stmt: &Stmt, access: Option<String>) -> ResultSet {
    let plan = match (stmt, access) {
        (Stmt::Select(_), Some(a)) => a,
        (Stmt::Update { .. }, Some(a)) => format!("Update (supersede) on {a}"),
        (Stmt::Delete { .. }, Some(a)) => format!("Delete (supersede) on {a}"),
        (Stmt::Select(_), None) => {
            "Query plan: scan / nested-loop join over the MVCC snapshot".to_string()
        }
        (Stmt::Insert { .. }, _) => "Insert".to_string(),
        (Stmt::Update { .. }, None) => "Update (scan + supersede)".to_string(),
        (Stmt::Delete { .. }, None) => "Delete (scan + supersede)".to_string(),
        _ => "Utility statement".to_string(),
    };
    ResultSet {
        columns: vec!["QUERY PLAN".to_string()],
        types: vec![ColumnType::Text],
        rows: vec![vec![Value::Text(plan)]],
    }
}

/// The single-table access path line for `EXPLAIN` (`None` for other shapes).
fn explain_access(store: &crate::store::Store, stmt: &Stmt, params: &[Value]) -> Option<String> {
    use crate::sql::FromClause;
    let (table, filter, order, has_limit) = match stmt {
        Stmt::Select(sel) => match &sel.from {
            Some(FromClause::Table { name, .. })
                if store.table(name).is_some()
                    && sel.set_ops.is_empty()
                    && sel.with.is_empty()
                    && !sel.distinct =>
            {
                let aggregated = !sel.group_by.is_empty() || sel.having.is_some();
                let order = if aggregated {
                    Vec::new()
                } else {
                    sel.order_by.clone()
                };
                (
                    name.as_str(),
                    sel.filter.as_ref(),
                    order,
                    sel.limit.is_some(),
                )
            }
            _ => return None,
        },
        Stmt::Update {
            table,
            filter,
            from: None,
            ..
        }
        | Stmt::Delete {
            table,
            filter,
            using: None,
            ..
        } if store.table(table).is_some() => (table.as_str(), filter.as_ref(), Vec::new(), false),
        _ => return None,
    };
    Some(crate::btree::explain_access(
        store, table, filter, &order, has_limit, params,
    ))
}

/// Map an engine storage class to the Postgres type name clients introspect.
fn pg_type_name(ty: ColumnType) -> &'static str {
    match ty {
        ColumnType::Integer => "bigint",
        ColumnType::Real => "double precision",
        ColumnType::Text => "text",
        ColumnType::Blob => "bytea",
        ColumnType::Vector(_) => "text",
        ColumnType::Numeric(_) => "numeric",
        ColumnType::Temporal(k) => k.pg_name(),
    }
}

impl Connection {
    /// Open the database named by `url`. A `?mode=ro` parameter opens a
    /// read-only snapshot instead (see [`Connection::open_read_only`]); the rest
    /// of the URL selects the backend as usual.
    pub fn open(url: &str) -> Result<Connection> {
        let (base, read_only) = crate::readonly::split_mode(url)?;
        if read_only {
            return Connection::open_read_only(&base);
        }
        Ok(Connection {
            db: Database::open(&base)?,
            txn: None,
            last_error: CString::default(),
            last_changes: 0,
            last_lsn: 0,
            vector_ef_search: None,
            session: SessionContext::default(),
        })
    }

    /// Wrap an already-open database (used by [`crate::lease`]'s entry points).
    pub(crate) fn from_database(db: Arc<Database>) -> Connection {
        Connection {
            db,
            txn: None,
            last_error: CString::default(),
            last_changes: 0,
            last_lsn: 0,
            vector_ef_search: None,
            session: SessionContext::default(),
        }
    }

    /// The shared database behind this connection.
    pub(crate) fn database(&self) -> &Arc<Database> {
        &self.db
    }

    /// Open `url` as a **read-only snapshot** (#142) — the reusable entry point
    /// for operator tooling (ad-hoc SQL, `twilldb dump`, backups) against a live
    /// database. No writer fence is acquired and no mutating storage call is
    /// made, so the live writer is neither fenced nor blocked. Reads see the
    /// latest durable commit as of open time (a fixed snapshot; reopen to
    /// refresh). DML, DDL and branch create/delete are rejected with
    /// [`crate::EngineStatus::ErrTxn`]. Equivalent to [`Connection::open`] with
    /// `?mode=ro`. Branch addresses (`#branch=`) are not supported read-only.
    pub fn open_read_only(url: &str) -> Result<Connection> {
        let (base, _) = crate::readonly::split_mode(url)?;
        if base.contains("#branch=") {
            return Err(EngineError::misuse(
                "read-only opens of a branch are not supported; open the base database",
            ));
        }
        Ok(Connection {
            db: Database::open_read_only(&base)?,
            txn: None,
            last_error: CString::default(),
            last_changes: 0,
            last_lsn: 0,
            vector_ef_search: None,
            session: SessionContext::default(),
        })
    }

    /// Whether this connection is a read-only snapshot (see
    /// [`Connection::open_read_only`]).
    pub fn is_read_only(&self) -> bool {
        self.db.is_read_only()
    }

    /// The committed LSN this connection's database reflects — for a read-only
    /// snapshot, the fixed LSN it was opened at.
    pub fn committed_lsn(&self) -> u64 {
        self.db.committed_lsn()
    }

    pub fn in_transaction(&self) -> bool {
        self.txn.is_some()
    }

    /// VH-1 observability: how many vector indexes this connection's database
    /// warmed from a page checkpoint on cold open (rather than rebuilding from the
    /// rows). Equivalent result either way; this confirms the page path engaged.
    pub fn vector_pages_loaded(&self) -> u64 {
        self.db.index_pages_loaded()
    }

    /// Apply a parsed session-context mutation to this connection's principal
    /// (Phase 7 RLS). Identity is supplied by the boundary; the engine only
    /// records it (the claims blob is never verified here).
    fn apply_session_set(&mut self, set: &SessionSet) {
        match set {
            SessionSet::Role(r) => self.session.set_role(r.clone()),
            SessionSet::Claims(c) => self.session.set_claims(c.clone()),
            SessionSet::Bypass(on) => self.session.set_bypass(*on),
            SessionSet::TimeZone(tz) => self.session.set_time_zone(tz.clone()),
        }
    }

    /// A read-only [`EngineStats`](crate::EngineStats) snapshot of the shared
    /// database — the engine + storage observability surface (#53 / spec 15),
    /// surfaced over pgwire by the server's `SHOW twill.stats`.
    pub fn stats(&self) -> crate::EngineStats {
        self.db.stats()
    }

    /// Every table schema this connection can see: its own uncommitted DDL
    /// overlay inside a DDL transaction (#136), else the shared catalog.
    pub(crate) fn schemas(&self) -> Vec<crate::catalog::TableSchema> {
        match self.txn.as_ref().and_then(|t| t.ddl.as_ref()) {
            Some(ov) => ov.store.table_schemas(),
            None => self.db.catalog(),
        }
    }

    /// Reflect the catalog (tables + columns) for wire-protocol introspection
    /// (e.g. the pgwire server answering a PostgREST schema-cache query). Returns
    /// tables sorted by name, each column carrying its Postgres type name and
    /// key/nullability flags.
    pub fn catalog(&self) -> Vec<CatalogTable> {
        self.schemas()
            .into_iter()
            .map(|s| CatalogTable {
                name: s.name,
                columns: s
                    .columns
                    .into_iter()
                    .enumerate()
                    .map(|(i, c)| CatalogColumn {
                        name: c.name,
                        pg_type: pg_type_name(c.ty),
                        ty: c.ty,
                        not_null: c.not_null,
                        primary_key: c.primary_key,
                        // The PK already implies uniqueness; don't double-emit.
                        unique: c.unique && !c.primary_key,
                        default_sql: c.default_sql,
                        position: (i + 1) as i32,
                    })
                    .collect(),
                foreign_keys: s
                    .foreign_keys
                    .into_iter()
                    .map(|fk| CatalogForeignKey {
                        name: fk.name,
                        columns: fk.columns,
                        foreign_table: fk.foreign_table,
                        foreign_columns: fk.foreign_columns,
                        on_delete: fk.on_delete.as_sql().to_string(),
                        on_update: fk.on_update.as_sql().to_string(),
                    })
                    .collect(),
            })
            .collect()
    }

    /// Reflect row-level-security policies (Phase 7) for wire-protocol
    /// introspection (`pg_policies`), sorted by table then policy name. Mirrors
    /// [`Connection::catalog`]; the pgwire server answers PostgREST's policy
    /// reflection from this.
    pub fn policies(&self) -> Vec<CatalogPolicy> {
        let mut out: Vec<CatalogPolicy> = Vec::new();
        for s in self.schemas() {
            for p in &s.policies {
                out.push(CatalogPolicy {
                    table: s.name.clone(),
                    name: p.name.clone(),
                    command: p.command.as_str(),
                    roles: p.roles.clone(),
                    using: p.using.clone(),
                    check: p.check.clone(),
                });
            }
        }
        out.sort_by(|a, b| a.table.cmp(&b.table).then(a.name.cmp(&b.name)));
        out
    }

    /// Every index, sorted by (table, name) — `pg_indexes`-style reflection
    /// (#134). Sees this connection's own uncommitted DDL inside a transaction.
    pub fn indexes(&self) -> Vec<CatalogIndex> {
        self.with_store(|store| {
            let mut out: Vec<CatalogIndex> = store
                .all_btrees()
                .into_iter()
                .map(|b| CatalogIndex {
                    table: b.def.table.clone(),
                    name: b.def.name.clone(),
                    method: "btree",
                    unique: b.def.unique,
                    primary: b.def.origin == crate::btree::BtreeOrigin::PrimaryKey,
                    constraint: b.def.origin != crate::btree::BtreeOrigin::User,
                    definition: b.ddl(),
                })
                .collect();
            for n in store.index_names() {
                if let Some(d) = store.index_def(&n) {
                    out.push(CatalogIndex {
                        definition: format!(
                            "CREATE INDEX {} ON {} USING hnsw ({}) WITH (m = {}, ef_construction = {}, ef_search = {}, metric = '{}')",
                            d.name,
                            d.table,
                            d.column,
                            d.params.m,
                            d.params.ef_construction,
                            d.params.ef_search,
                            d.params.metric.as_name()
                        ),
                        table: d.table,
                        name: d.name,
                        method: "hnsw",
                        unique: false,
                        primary: false,
                        constraint: false,
                    });
                }
            }
            out.sort_by(|a, b| (&a.table, &a.name).cmp(&(&b.table, &b.name)));
            out
        })
    }

    /// Run `f` over the store this connection reads: its own DDL overlay inside
    /// a DDL transaction (#136), else the shared store.
    pub(crate) fn with_store<R>(&self, f: impl FnOnce(&crate::store::Store) -> R) -> R {
        match self.txn.as_ref().and_then(|t| t.ddl.as_ref()) {
            Some(ov) => f(&ov.store),
            None => f(&self.db.store.read().unwrap()),
        }
    }

    /// Whether row-level security is enabled on `table` (Phase 7 reflection).
    pub fn rls_enabled(&self, table: &str) -> bool {
        self.schemas()
            .iter()
            .find(|s| s.name.eq_ignore_ascii_case(table))
            .map(|s| s.rls_enabled)
            .unwrap_or(false)
    }

    /// Create a copy-on-write branch off this connection's database at its
    /// current committed LSN, returning a new connection bound to the branch.
    /// The branch forks from committed state (not this connection's uncommitted
    /// changes), so it must not be called inside an active transaction. Writes
    /// to the returned connection are isolated from the base and any siblings.
    pub fn branch(&self, name: &str) -> Result<Connection> {
        if self.db.is_read_only() {
            return Err(crate::readonly::write_rejected("CREATE BRANCH"));
        }
        if self.txn.is_some() {
            return Err(EngineError::txn(
                "cannot branch inside an active transaction",
            ));
        }
        if self.db.is_branch() {
            return Err(EngineError::misuse(
                "branch-of-branch is not supported yet; branch from the base database",
            ));
        }
        let base = self.db.committed_lsn();
        let id = block_on(self.db.storage.create_branch(name, Lsn(base))).map_err(commit_error)?;
        let db = Database::open_branch(self.db.url(), id)?;
        Ok(Connection {
            db,
            txn: None,
            last_error: CString::default(),
            last_changes: 0,
            last_lsn: 0,
            vector_ef_search: None,
            // A fresh branch handle starts with an empty principal — a debug
            // branch does not inherit the parent connection's session, so RLS
            // still enforces against the branch's own (default) role.
            session: SessionContext::default(),
        })
    }

    /// Open an existing copy-on-write branch of the database at `url` as a new
    /// connection (cf. [`Connection::branch`], which *creates* a branch off this
    /// handle). The branch must already exist (created via [`Connection::branch`]
    /// or [`Connection::create_branch`]); an unknown branch is an error. Used by
    /// the management CLI to address a branch (`<url>#branch=<id>`).
    pub fn open_branch(url: &str, branch: BranchId) -> Result<Connection> {
        if crate::readonly::split_mode(url)?.1 {
            return Err(EngineError::misuse(
                "read-only opens of a branch are not supported; open the base database",
            ));
        }
        Ok(Connection {
            db: Database::open_branch(url, branch)?,
            txn: None,
            last_error: CString::default(),
            last_changes: 0,
            last_lsn: 0,
            vector_ef_search: None,
            session: SessionContext::default(),
        })
    }

    /// Create a copy-on-write branch off this connection's database at its
    /// committed LSN, returning the new branch's id *without* opening a handle on
    /// it — the read side of [`Connection::branch`], for callers (the management
    /// CLI's `branch create`) that only need the identifier. Same rules as
    /// [`Connection::branch`]: not inside a transaction, not a branch-of-branch.
    pub fn create_branch(&self, name: &str) -> Result<BranchId> {
        if self.db.is_read_only() {
            return Err(crate::readonly::write_rejected("CREATE BRANCH"));
        }
        if self.txn.is_some() {
            return Err(EngineError::txn(
                "cannot branch inside an active transaction",
            ));
        }
        if self.db.is_branch() {
            return Err(EngineError::misuse(
                "branch-of-branch is not supported yet; branch from the base database",
            ));
        }
        let base = self.db.committed_lsn();
        block_on(self.db.storage.create_branch(name, Lsn(base))).map_err(commit_error)
    }

    /// List every copy-on-write branch forked off this database (id / parent /
    /// fork point / head), in ascending id order. A read-through to the storage
    /// seam's branch namespace ([`twill_storage::Storage::list_branches`]) — the
    /// management CLI's `branch list`.
    pub fn list_branches(&self) -> Result<Vec<BranchRef>> {
        block_on(self.db.storage.list_branches()).map_err(commit_error)
    }

    /// Delete a branch pointer and reclaim only its diverged (branch-private)
    /// data; the shared base is never touched. Refuses a branch with live
    /// children. A read-through to [`twill_storage::Storage::delete_branch`] —
    /// the management CLI's `branch delete`.
    pub fn delete_branch(&self, branch: BranchId) -> Result<()> {
        if self.db.is_read_only() {
            return Err(crate::readonly::write_rejected("DELETE BRANCH"));
        }
        block_on(self.db.storage.delete_branch(branch)).map_err(commit_error)
    }

    /// Physically erase history older than the requested horizon (#139) — see
    /// [`Database::purge_history`]. Not inside a transaction: the purge reads
    /// the committed log, not this connection's uncommitted changes.
    pub fn purge_history(&self, opts: crate::PurgeOptions) -> Result<crate::PurgeReport> {
        if self.txn.is_some() {
            return Err(EngineError::txn(
                "cannot purge history inside an active transaction",
            ));
        }
        self.db.purge_history(opts)
    }

    /// The oldest LSN whose history is still stored (`0` = never purged);
    /// branch and restore targets below it are refused (#139).
    pub fn history_floor(&self) -> Result<u64> {
        self.db.history_floor()
    }

    /// Scan every durable artifact of this database for `needle` — the
    /// verify-purge proof (#139). An empty `matches` means it is stored nowhere.
    pub fn verify_erased(&self, needle: &[u8]) -> Result<crate::ErasureScan> {
        self.db.verify_erased(needle)
    }

    /// Record the last error for retrieval via `engine_last_error`.
    pub fn set_last_error(&mut self, msg: &str) {
        self.last_error = CString::new(msg).unwrap_or_default();
    }

    /// Borrowed pointer to the last error string (valid until the next call).
    pub fn last_error_ptr(&self) -> *const c_char {
        self.last_error.as_ptr()
    }

    /// Snapshot LSN and, when reading inside our own write transaction, the
    /// owner id so the read sees this transaction's own pending changes. A
    /// read-only transaction or autocommit read sees only committed rows.
    fn read_snapshot(&self) -> (u64, Option<u64>) {
        match &self.txn {
            Some(t) if t.writer => (t.snapshot, Some(t.owner)),
            Some(t) => (t.snapshot, None),
            None => (self.db.committed_lsn(), None),
        }
    }

    // ---- one-shot entry points ------------------------------------------

    pub fn exec(&mut self, sql: &str) -> Result<()> {
        let (stmt, _n) = sql::parse(sql)?;
        self.run(&stmt, &[])?;
        Ok(())
    }

    pub fn query(&mut self, sql: &str) -> Result<ResultSet> {
        let (stmt, _n) = sql::parse(sql)?;
        self.run(&stmt, &[])
    }

    /// Execute a (possibly parameterized) statement, returning rows for SELECT.
    pub fn run(&mut self, stmt: &Stmt, params: &[Value]) -> Result<ResultSet> {
        let mut rs = self.run_stmt(stmt, params)?;
        // Render `timestamptz` cells in this session's zone and report the
        // temporal type of computed columns (#137).
        crate::temporal::stamp_result(&mut rs.types, &mut rs.rows);
        Ok(rs)
    }

    fn run_stmt(&mut self, stmt: &Stmt, params: &[Value]) -> Result<ResultSet> {
        // Install this connection's principal into the executor for the duration
        // of the statement (Phase 7 RLS). Per-connection isolation: one handle's
        // SETs never reach another's statements (the executor reads only what is
        // installed here, synchronously, before it runs).
        crate::exec::install_session(&self.session);
        if self.db.is_read_only() {
            if let Some(verb) = crate::readonly::write_verb(stmt) {
                return Err(crate::readonly::write_rejected(verb));
            }
        }
        match stmt {
            // Session-context mutations apply to *subsequent* statements.
            Stmt::SetSession(set) => {
                self.apply_session_set(set);
                Ok(ResultSet::default())
            }
            Stmt::Begin => {
                self.begin()?;
                Ok(ResultSet::default())
            }
            Stmt::Commit => {
                self.commit()?;
                Ok(ResultSet::default())
            }
            Stmt::Rollback => {
                self.rollback()?;
                Ok(ResultSet::default())
            }
            Stmt::Savepoint(name) => {
                self.savepoint(name)?;
                Ok(ResultSet::default())
            }
            Stmt::ReleaseSavepoint(name) => {
                self.release_savepoint(name)?;
                Ok(ResultSet::default())
            }
            Stmt::RollbackTo(name) => {
                self.rollback_to(name)?;
                Ok(ResultSet::default())
            }
            Stmt::Select(sel) => {
                let (snapshot, writer) = self.read_snapshot();
                let ef = self.vector_ef_search;
                let rs = match self.txn.as_ref().and_then(|t| t.ddl.as_ref()) {
                    // Inside a DDL transaction, read its own overlay (#136).
                    Some(ov) => run_select_tuned(&ov.store, sel, snapshot, writer, params, ef)?,
                    None => {
                        let store = self.db.store.read().unwrap();
                        run_select_tuned(&store, sel, snapshot, writer, params, ef)?
                    }
                };
                self.last_changes = 0;
                Ok(rs)
            }
            Stmt::CreateTable { .. }
            | Stmt::DropTable { .. }
            | Stmt::CreateIndex { .. }
            | Stmt::CreateBtreeIndex { .. }
            | Stmt::DropIndex { .. }
            | Stmt::AlterTable { .. }
            | Stmt::CreateView { .. }
            | Stmt::DropView { .. }
            | Stmt::CreatePolicy(_)
            | Stmt::DropPolicy { .. } => {
                self.exec_ddl(stmt)?;
                Ok(ResultSet::default())
            }
            Stmt::Insert { .. } | Stmt::Update { .. } | Stmt::Delete { .. } => {
                self.exec_dml(stmt, params)
            }
            // Accepted-and-ignored session statements (stage 6E).
            Stmt::Noop => Ok(ResultSet::default()),
            // VH-3: the per-session HNSW recall knob.
            Stmt::SetVectorEf(value) => {
                self.vector_ef_search = *value;
                self.last_changes = 0;
                Ok(ResultSet::default())
            }
            Stmt::Show(name) if name.eq_ignore_ascii_case(sql::VECTOR_EF_SEARCH_GUC) => {
                let value = match self.vector_ef_search {
                    Some(n) => n.to_string(),
                    None => String::new(),
                };
                Ok(ResultSet {
                    columns: vec![sql::VECTOR_EF_SEARCH_GUC.to_string()],
                    types: vec![ColumnType::Text],
                    rows: vec![vec![Value::Text(value)]],
                })
            }
            Stmt::Show(name) if name.eq_ignore_ascii_case("transaction_read_only") => {
                // Postgres' GUC: lets a binding confirm a `mode=ro` open took
                // effect (an engine predating #142 answers "" here).
                let on = if self.db.is_read_only() { "on" } else { "off" };
                Ok(ResultSet {
                    columns: vec![name.to_string()],
                    types: vec![ColumnType::Text],
                    rows: vec![vec![Value::Text(on.to_string())]],
                })
            }
            Stmt::Show(name)
                if name.eq_ignore_ascii_case("timezone")
                    || name.eq_ignore_ascii_case("time zone") =>
            {
                Ok(ResultSet {
                    columns: vec!["TimeZone".to_string()],
                    types: vec![ColumnType::Text],
                    rows: vec![vec![Value::Text(self.session.time_zone_name().to_string())]],
                })
            }
            Stmt::Show(name) => Ok(show_result(name)),
            Stmt::Explain(inner) => {
                let access = self.with_store(|s| explain_access(s, inner, params));
                Ok(explain_result(inner, access))
            }
        }
    }

    // ---- transaction control --------------------------------------------

    pub fn begin(&mut self) -> Result<()> {
        if self.txn.is_some() {
            return Err(EngineError::txn("a transaction is already active"));
        }
        self.txn = Some(self.new_txn());
        Ok(())
    }

    fn new_txn(&self) -> Txn {
        Txn {
            snapshot: self.db.committed_lsn(),
            writer: false,
            wal_ops: Vec::new(),
            owner: crate::db::next_owner(),
            savepoints: Vec::new(),
            ddl: None,
        }
    }

    /// Discard a transaction's effects: its DDL overlay (if any) and its pending
    /// versions in the shared store, then free the write lane.
    fn abort_txn(&mut self, txn: Txn) {
        if txn.writer {
            drop(txn.ddl);
            self.db.store.write().unwrap().rollback_owner(txn.owner);
            self.db.lane.release();
        }
    }

    pub fn commit(&mut self) -> Result<()> {
        let txn = self
            .txn
            .take()
            .ok_or_else(|| EngineError::txn("no active transaction to commit"))?;
        self.finish_commit(txn)
    }

    pub fn rollback(&mut self) -> Result<()> {
        let txn = self
            .txn
            .take()
            .ok_or_else(|| EngineError::txn("no active transaction to roll back"))?;
        self.abort_txn(txn);
        Ok(())
    }

    /// `SAVEPOINT name` (stage 6D): record the writer's current pending state so
    /// a later `ROLLBACK TO` can restore it. A redefined name shadows the old one.
    pub fn savepoint(&mut self, name: &str) -> Result<()> {
        let txn = self
            .txn
            .as_mut()
            .ok_or_else(|| EngineError::txn("SAVEPOINT requires an active transaction"))?;
        let (inserted, deleted, overlay) = match &txn.ddl {
            // The overlay clone captures the pending rows too.
            Some(ov) => (Default::default(), Default::default(), Some(ov.clone())),
            None => {
                let (i, d) = self.db.store.read().unwrap().pending_snapshot(txn.owner);
                (i, d, None)
            }
        };
        let wal_len = txn.wal_ops.len();
        txn.savepoints.push(Savepoint {
            name: name.to_string(),
            inserted,
            deleted,
            wal_len,
            overlay,
        });
        Ok(())
    }

    /// `RELEASE [SAVEPOINT] name`: drop the named savepoint and any set after it
    /// (their effects remain part of the transaction).
    pub fn release_savepoint(&mut self, name: &str) -> Result<()> {
        let txn = self
            .txn
            .as_mut()
            .ok_or_else(|| EngineError::txn("RELEASE requires an active transaction"))?;
        let at = txn
            .savepoints
            .iter()
            .rposition(|s| s.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| EngineError::txn(format!("no such savepoint: {name}")))?;
        txn.savepoints.truncate(at);
        Ok(())
    }

    /// `ROLLBACK TO [SAVEPOINT] name`: undo pending changes since the savepoint
    /// (keeping the savepoint itself, per SQL), discarding any later savepoints.
    pub fn rollback_to(&mut self, name: &str) -> Result<()> {
        let txn = self
            .txn
            .as_mut()
            .ok_or_else(|| EngineError::txn("ROLLBACK TO requires an active transaction"))?;
        let at = txn
            .savepoints
            .iter()
            .rposition(|s| s.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| EngineError::txn(format!("no such savepoint: {name}")))?;
        let sp = &txn.savepoints[at];
        if let Some(ov) = &sp.overlay {
            // Savepoint set after the first DDL: restore the overlay as it was.
            txn.ddl = Some(ov.clone());
        } else if txn.writer {
            // Savepoint predates any DDL: drop the overlay (undoing every DDL and
            // post-DDL write), then trim the pre-DDL pending rows in the shared
            // store, which the overlay never touched.
            txn.ddl = None;
            self.db.store.write().unwrap().rollback_to_savepoint(
                txn.owner,
                &sp.inserted,
                &sp.deleted,
            );
        }
        let wal_len = txn.savepoints[at].wal_len;
        txn.wal_ops.truncate(wal_len);
        txn.savepoints.truncate(at + 1);
        Ok(())
    }

    /// Committing → Committed: hand the WAL batch to the group-commit coordinator,
    /// which coalesces it with concurrent commits into one durable append and
    /// returns the commit LSN once durable. Never acks before durable. The
    /// coordinator takes over the write lane (releasing it after enqueue) and, on
    /// failure, discards this transaction's pending versions.
    fn finish_commit(&mut self, txn: Txn) -> Result<()> {
        if txn.ddl.is_some() {
            return self.finish_ddl_commit(txn);
        }
        if txn.writer {
            if !txn.wal_ops.is_empty() {
                let mut records: Vec<WalRecord> =
                    txn.wal_ops.iter().map(|op| op.encode()).collect();
                records.push(WalOp::Commit.encode());
                let commit_lsn = self.db.group_commit.commit(&self.db, txn.owner, records)?;
                self.last_lsn = commit_lsn as i64;
            } else {
                // No durable work to do; just release the lane we hold.
                self.db.lane.release();
            }
        }
        Ok(())
    }

    /// Commit a transaction that ran DDL (#136). It holds the write lane and the
    /// group-commit pipeline is quiesced (since its first DDL), so it appends its
    /// mixed catalog + row ops directly as one batch with one `Commit` marker,
    /// then — only once durable — swaps its overlay in as the shared store.
    fn finish_ddl_commit(&mut self, mut txn: Txn) -> Result<()> {
        let ov = *txn.ddl.take().unwrap();
        // Release savepoint clones so the overlay's tables are uniquely owned
        // once the old shared store is dropped (no copy-on-write at publish).
        txn.savepoints.clear();
        if txn.wal_ops.is_empty() {
            // Only no-op DDL (e.g. IF NOT EXISTS hits): nothing to publish.
            self.abort_txn(txn);
            return Ok(());
        }
        let mut records: Vec<WalRecord> = txn.wal_ops.iter().map(|op| op.encode()).collect();
        records.push(WalOp::Commit.encode());
        let appended = block_on(self.db.storage.append_wal(&self.db.token, &records));
        let commit_lsn = match appended {
            Ok(l) => l.0,
            Err(e) => {
                drop(ov);
                self.abort_txn(txn);
                return Err(commit_error(e));
            }
        };
        {
            let mut store = self.db.store.write().unwrap();
            let old = std::mem::replace(&mut *store, ov.store);
            drop(old);
            store.finalize_owner(txn.owner, commit_lsn);
            for name in &ov.touched {
                if let Some(t) = store.table_mut(name) {
                    t.schema_lsn = commit_lsn;
                }
            }
            store.committed_lsn = store.committed_lsn.max(commit_lsn);
        }
        // VH-1: checkpoint freshly built vector indexes as pages while the lane
        // is still held (an exclusive, consistent point at the committed head).
        for name in &ov.created_indexes {
            self.db.checkpoint_vector_index(name, commit_lsn);
        }
        self.db.lane.release();
        self.last_lsn = commit_lsn as i64;
        Ok(())
    }

    fn ensure_writer(&mut self) {
        if !self.txn.as_ref().unwrap().writer {
            self.db.lane.acquire();
            self.txn.as_mut().unwrap().writer = true;
        }
    }

    // ---- DML ------------------------------------------------------------

    fn exec_dml(&mut self, stmt: &Stmt, params: &[Value]) -> Result<ResultSet> {
        let implicit = self.txn.is_none();
        if implicit {
            self.txn = Some(self.new_txn());
        }
        self.ensure_writer();
        let wc = WriteCtx {
            snapshot: self.txn.as_ref().unwrap().snapshot,
            owner: self.txn.as_ref().unwrap().owner,
            params,
        };

        let table = match stmt {
            Stmt::Insert { table, .. }
            | Stmt::Update { table, .. }
            | Stmt::Delete { table, .. } => table.as_str(),
            _ => unreachable!(),
        };
        // Run against the transaction's DDL overlay when it has one (#136), else
        // the shared store; the guard is scoped so it drops before any commit.
        let result = {
            let mut shared;
            let store: &mut crate::store::Store = match self.txn.as_mut().unwrap().ddl.as_mut() {
                Some(ov) => &mut ov.store,
                None => {
                    shared = self.db.store.write().unwrap();
                    &mut shared
                }
            };
            // An autocommit statement resolves the schema when it runs (after
            // the lane), so only an explicit transaction can hold a stale one.
            let schema_check = if implicit {
                Ok(())
            } else {
                crate::ddl::check_schema_conflict(store, table, wc.snapshot)
            };
            match schema_check {
                Err(e) => Err(e),
                Ok(()) => match stmt {
                    Stmt::Insert {
                        table,
                        columns,
                        source,
                        on_conflict,
                        returning,
                    } => run_insert(
                        store,
                        table,
                        columns,
                        source,
                        on_conflict,
                        returning.as_deref(),
                        &wc,
                    ),
                    Stmt::Update {
                        table,
                        sets,
                        from,
                        filter,
                        returning,
                    } => run_update(
                        store,
                        table,
                        sets,
                        from.as_ref(),
                        filter,
                        returning.as_deref(),
                        &wc,
                    ),
                    Stmt::Delete {
                        table,
                        using,
                        filter,
                        returning,
                    } => run_delete(
                        store,
                        table,
                        using.as_ref(),
                        filter,
                        returning.as_deref(),
                        &wc,
                    ),
                    _ => unreachable!(),
                }
                // Foreign keys (#133): referential actions + checks run after the
                // statement applied; on failure the statement is undone in place.
                .and_then(|mut m| crate::fk::enforce(store, &mut m.wal, &wc).map(|()| m)),
            }
        };

        match result {
            Ok(mutation) => {
                self.txn.as_mut().unwrap().wal_ops.extend(mutation.wal);
                self.last_changes = mutation.changes;
                if implicit {
                    let txn = self.txn.take().unwrap();
                    self.finish_commit(txn)?;
                }
                Ok(mutation.result.unwrap_or_default())
            }
            Err(e) => {
                // The statement is atomic (store untouched on failure). For an
                // implicit (autocommit) txn, tear it down; for an explicit txn,
                // keep prior pending changes and surface the error.
                if implicit {
                    let txn = self.txn.take().unwrap();
                    if txn.writer {
                        self.db.store.write().unwrap().rollback_owner(txn.owner);
                        self.db.lane.release();
                    }
                }
                Err(e)
            }
        }
    }

    // ---- DDL (transactional, #136) ---------------------------------------

    /// Run a DDL statement. Inside an explicit transaction it joins that
    /// transaction (private until `COMMIT`, undone by `ROLLBACK`); in autocommit
    /// it runs as its own one-statement transaction. See [`crate::ddl`].
    fn exec_ddl(&mut self, stmt: &Stmt) -> Result<()> {
        let implicit = self.txn.is_none();
        if implicit {
            self.txn = Some(self.new_txn());
        }
        let res = self.ddl_in_txn(stmt, implicit);
        self.last_changes = 0;
        if implicit {
            let txn = self.txn.take().unwrap();
            match res {
                Ok(()) => self.finish_commit(txn)?,
                Err(e) => {
                    self.abort_txn(txn);
                    return Err(e);
                }
            }
        }
        res
    }

    fn ddl_in_txn(&mut self, stmt: &Stmt, implicit: bool) -> Result<()> {
        self.ensure_writer();
        let txn = self.txn.as_mut().unwrap();
        if txn.ddl.is_none() {
            // Holding the lane blocks new commits from starting; quiesce waits for
            // those already queued so every other transaction's pending versions
            // are finalized in the shared store before we take our private copy.
            self.db.group_commit.quiesce();
            txn.ddl = Some(Box::new(DdlOverlay::new(&self.db.store.read().unwrap())));
        }
        let ov = txn.ddl.as_mut().unwrap();
        // Autocommit DDL is exempt from the schema-conflict check (see exec_dml).
        let snapshot = if implicit { u64::MAX } else { txn.snapshot };
        let ops = crate::ddl::execute(ov, stmt, snapshot)?;
        txn.wal_ops.extend(ops);
        Ok(())
    }

    // ---- prepared statements --------------------------------------------

    pub fn prepare(&mut self, sql: &str) -> Result<Statement> {
        let (stmt, nparams) = sql::parse(sql)?;
        Ok(Statement {
            conn: self as *mut Connection,
            stmt,
            params: vec![Value::Null; nparams],
            nparams,
            result: None,
            row_idx: 0,
            cur: None,
            executed: false,
        })
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Some(txn) = self.txn.take() {
            if txn.writer {
                if let Ok(mut s) = self.db.store.write() {
                    s.rollback_owner(txn.owner);
                }
                self.db.lane.release();
            }
        }
    }
}

/// A prepared statement bound to its owning connection. Re-executable via
/// [`Statement::reset`]; column values are borrowed until the next step/reset.
pub struct Statement {
    conn: *mut Connection,
    stmt: Stmt,
    params: Vec<Value>,
    nparams: usize,
    result: Option<ResultSet>,
    row_idx: usize,
    cur: Option<usize>,
    executed: bool,
}

impl Statement {
    /// Record an error on the owning connection (for `engine_last_error`).
    pub fn record_error(&self, msg: &str) {
        // Safety: the owning handle outlives the statement (caller contract).
        unsafe { (*self.conn).set_last_error(msg) }
    }

    /// Number of `?`/`$n` parameters this statement expects. Used by the
    /// pgwire server to answer `Describe` (ParameterDescription).
    pub fn param_count(&self) -> usize {
        self.nparams
    }

    /// The type each parameter (`$1` first) resolves to from its context in
    /// the statement — an `INSERT`/`UPDATE` target column, the other side of a
    /// comparison / `IN` / `BETWEEN`, a `::type` cast, `LIMIT`/`OFFSET` — the
    /// way Postgres types an `unknown` parameter (#132). `None` where nothing
    /// in the statement determines it. Read-only: binding and execution are
    /// unchanged. Used by the pgwire server for undeclared (OID 0) parameters.
    pub fn param_types(&self) -> Vec<Option<crate::value::ColumnType>> {
        // Safety: the owning handle outlives the statement (caller contract).
        let conn = unsafe { &*self.conn };
        crate::params_infer::infer(&self.stmt, self.nparams, &conn.db.catalog())
    }

    /// Force execution (idempotent), so column metadata is available before the
    /// first `step` — the pgwire server needs it to emit `RowDescription`.
    pub fn execute(&mut self) -> Result<()> {
        self.ensure_executed()
    }

    pub fn bind(&mut self, idx: usize, value: Value) -> Result<()> {
        if idx < 1 || idx > self.nparams {
            return Err(EngineError::misuse(format!(
                "bind index {idx} out of range (statement has {} parameters)",
                self.nparams
            )));
        }
        self.params[idx - 1] = value;
        Ok(())
    }

    fn ensure_executed(&mut self) -> Result<()> {
        if !self.executed {
            // Safety: the caller keeps the owning handle alive for the lifetime
            // of the statement (spec 02 ownership rules; one thread per handle).
            let conn = unsafe { &mut *self.conn };
            let rs = conn.run(&self.stmt, &self.params)?;
            self.result = Some(rs);
            self.row_idx = 0;
            self.cur = None;
            self.executed = true;
        }
        Ok(())
    }

    /// Advance the cursor. Returns `true` if a row is now current.
    pub fn step(&mut self) -> Result<bool> {
        self.ensure_executed()?;
        let rs = self.result.as_ref().unwrap();
        if self.row_idx < rs.rows.len() {
            self.cur = Some(self.row_idx);
            self.row_idx += 1;
            Ok(true)
        } else {
            self.cur = None;
            Ok(false)
        }
    }

    /// Rows affected by the last execution (for DML statements).
    pub fn changes(&self) -> i64 {
        let conn = unsafe { &*self.conn };
        conn.last_changes
    }

    pub fn reset(&mut self) {
        self.executed = false;
        self.result = None;
        self.row_idx = 0;
        self.cur = None;
    }

    pub fn column_count(&self) -> usize {
        self.result.as_ref().map(|r| r.columns.len()).unwrap_or(0)
    }

    pub fn column_name(&self, col: usize) -> Option<&str> {
        self.result
            .as_ref()
            .and_then(|r| r.columns.get(col))
            .map(|s| s.as_str())
    }

    /// Best-effort declared type of result column `col` (for the pgwire server's
    /// `RowDescription` type OIDs). Available after [`Statement::execute`].
    pub fn column_type(&self, col: usize) -> Option<crate::value::ColumnType> {
        self.result.as_ref().and_then(|r| r.types.get(col).copied())
    }

    pub fn column_value(&self, col: usize) -> Option<&Value> {
        let rs = self.result.as_ref()?;
        let cur = self.cur?;
        rs.rows.get(cur).and_then(|row| row.get(col))
    }
}
