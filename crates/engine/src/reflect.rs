//! Catalog reflection for logical backup (#140): the schema facts a dump must
//! re-emit that [`Connection::catalog`] (the PostgREST-shaped surface) does not
//! carry — `CHECK` predicates, composite `UNIQUE` constraints, `AUTOINCREMENT`
//! columns, the RLS switch, views (their original `CREATE VIEW` text) and
//! secondary indexes. Read-only and additive: no WAL, storage-seam or C ABI
//! change. Like `catalog()`, every method reflects the connection's own DDL
//! overlay inside a DDL transaction (#136), else the shared catalog.

use crate::Connection;

/// Table-level constraints and switches of one table, beyond [`crate::CatalogTable`].
pub struct CatalogConstraints {
    pub table: String,
    /// `CHECK (expr)` predicates (column- and table-level) as SQL text, in
    /// declaration order.
    pub checks: Vec<String>,
    /// Composite / table-level `UNIQUE (cols)` constraints. A single inline
    /// `UNIQUE` is [`crate::CatalogColumn::unique`] instead.
    pub uniques: Vec<Vec<String>>,
    /// Columns declared `AUTOINCREMENT` / `SERIAL`.
    pub autoincrement: Vec<String>,
    /// Whether `ENABLE ROW LEVEL SECURITY` is in force (Phase 7).
    pub rls_enabled: bool,
}

/// A view: its name and the original `CREATE VIEW …` statement text.
pub struct CatalogView {
    pub name: String,
    pub sql: String,
}

/// A secondary index. Only the HNSW vector access method exists today; `method`
/// names it so a future access method (B-tree, #134) reflects through the same
/// shape.
pub struct CatalogIndex {
    pub name: String,
    pub table: String,
    pub column: String,
    /// Access method (`hnsw`).
    pub method: &'static str,
    /// Distance metric (`cosine` / `l2` / `inner_product`).
    pub metric: &'static str,
    pub m: usize,
    pub ef_construction: usize,
    pub ef_search: usize,
}

impl Connection {
    /// Per-table constraints and the RLS switch, sorted by table name.
    pub fn constraints(&self) -> Vec<CatalogConstraints> {
        let mut out: Vec<CatalogConstraints> = self
            .schemas()
            .into_iter()
            .map(|s| CatalogConstraints {
                autoincrement: s
                    .columns
                    .iter()
                    .filter(|c| c.autoincrement)
                    .map(|c| c.name.clone())
                    .collect(),
                table: s.name,
                checks: s.checks,
                uniques: s.uniques,
                rls_enabled: s.rls_enabled,
            })
            .collect();
        out.sort_by_key(|c| c.table.to_ascii_lowercase());
        out
    }

    /// Every view with its original definition, sorted by name.
    pub fn views(&self) -> Vec<CatalogView> {
        self.with_visible_store(|st| {
            st.view_defs()
                .into_iter()
                .map(|(name, sql)| CatalogView { name, sql })
                .collect()
        })
    }

    /// Every secondary index, sorted by name.
    pub fn indexes(&self) -> Vec<CatalogIndex> {
        let mut out: Vec<CatalogIndex> = self.with_visible_store(|st| {
            st.index_names()
                .iter()
                .filter_map(|n| st.index_def(n))
                .map(|d| CatalogIndex {
                    name: d.name,
                    table: d.table,
                    column: d.column,
                    method: "hnsw",
                    metric: d.params.metric.as_name(),
                    m: d.params.m,
                    ef_construction: d.params.ef_construction,
                    ef_search: d.params.ef_search,
                })
                .collect()
        });
        out.sort_by_key(|i| i.name.to_ascii_lowercase());
        out
    }
}
