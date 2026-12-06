//! Parameter type inference (#132): resolve the type of each `?`/`$n`
//! placeholder from the statement it sits in, the way Postgres resolves an
//! `unknown`-typed parameter from its context.
//!
//! A wire client that leaves a parameter's type undeclared (Parse OID 0, what
//! node-postgres sends for every value and Bun.sql for strings) relies on the
//! server to type it. Postgres does that from the statement: the target column
//! of `INSERT … VALUES ($n)` / `UPDATE … SET col = $n`, the other operand of a
//! comparison / `IN` / `BETWEEN`, an explicit `$n::type`, `LIMIT $n`. Without
//! it the server could only guess from the bytes, so `'007'` bound to a TEXT
//! column came out as the integer `7`.
//!
//! This is a read-only pass over the parsed [`Stmt`] plus the catalog. It
//! never changes how a statement executes; it only answers "what type is
//! parameter `n`?". Anything it cannot resolve stays `None` and the caller
//! keeps its own fallback. The first context that types a parameter wins.

use crate::catalog::TableSchema;
use crate::sql::{
    BinOp, CastTarget, Expr, FromClause, InsertSource, OnConflict, SelItem, SelectStmt, Stmt,
};
use crate::value::ColumnType;

/// The inferred type of each parameter `1..=nparams` (index 0 is `$1`).
pub(crate) fn infer(
    stmt: &Stmt,
    nparams: usize,
    schemas: &[TableSchema],
) -> Vec<Option<ColumnType>> {
    let mut cx = Infer {
        schemas,
        out: vec![None; nparams],
    };
    cx.stmt(stmt);
    cx.out
}

/// A table visible to column references: the name it is addressed by (its
/// alias, else its own name) and its schema.
type Scope<'a> = Vec<(String, &'a TableSchema)>;

struct Infer<'a> {
    schemas: &'a [TableSchema],
    out: Vec<Option<ColumnType>>,
}

impl<'a> Infer<'a> {
    fn table(&self, name: &str) -> Option<&'a TableSchema> {
        // `public.users` addresses `users`; the engine has one schema.
        let bare = name.rsplit('.').next().unwrap_or(name);
        self.schemas
            .iter()
            .find(|s| s.name.eq_ignore_ascii_case(bare))
    }

    fn col_type(schema: &TableSchema, col: &str) -> Option<ColumnType> {
        schema.column_index(col).map(|i| schema.columns[i].ty)
    }

    /// Record `ty` for parameter `n` unless an earlier context already typed it.
    fn set(&mut self, n: usize, ty: Option<ColumnType>) {
        if let (Some(slot), Some(ty)) = (n.checked_sub(1).and_then(|i| self.out.get_mut(i)), ty) {
            slot.get_or_insert(ty);
        }
    }

    /// If `e` is a bare parameter, type it as `ty`; otherwise walk it.
    fn target(&mut self, e: &Expr, ty: Option<ColumnType>, scope: &Scope<'a>) {
        match e {
            Expr::Param(n) => self.set(*n, ty),
            _ => self.expr(e, scope),
        }
    }

    fn stmt(&mut self, stmt: &Stmt) {
        match stmt {
            Stmt::Insert {
                table,
                columns,
                source,
                on_conflict,
                returning,
            } => self.insert(table, columns.as_deref(), source, on_conflict, returning),
            Stmt::Update {
                table,
                sets,
                from,
                filter,
                returning,
            } => {
                let mut scope = self.base_scope(table);
                if let Some(f) = from {
                    self.from(f, &mut scope);
                }
                self.assignments(table, sets, &scope);
                self.opt(filter.as_ref(), &scope);
                self.items(returning.as_deref(), &scope);
            }
            Stmt::Delete {
                table,
                using,
                filter,
                returning,
            } => {
                let mut scope = self.base_scope(table);
                if let Some(f) = using {
                    self.from(f, &mut scope);
                }
                self.opt(filter.as_ref(), &scope);
                self.items(returning.as_deref(), &scope);
            }
            Stmt::Select(sel) => {
                self.select(sel, &Vec::new());
            }
            Stmt::Explain(inner) => self.stmt(inner),
            _ => {}
        }
    }

    fn base_scope(&self, table: &str) -> Scope<'a> {
        self.table(table)
            .map(|s| vec![(table.to_string(), s)])
            .unwrap_or_default()
    }

    fn insert(
        &mut self,
        table: &str,
        columns: Option<&[String]>,
        source: &InsertSource,
        on_conflict: &OnConflict,
        returning: &Option<Vec<SelItem>>,
    ) {
        let scope = self.base_scope(table);
        let schema = scope.first().map(|(_, s)| *s);
        // The type of the i-th inserted value: the i-th listed column, or the
        // i-th table column when the list is omitted.
        let target = |i: usize| -> Option<ColumnType> {
            let schema = schema?;
            match columns {
                Some(cols) => Self::col_type(schema, cols.get(i)?),
                None => schema.columns.get(i).map(|c| c.ty),
            }
        };
        match source {
            InsertSource::Values(rows) => {
                for row in rows {
                    for (i, cell) in row.iter().enumerate() {
                        self.target(cell, target(i), &scope);
                    }
                }
            }
            InsertSource::Select(sel) => {
                let inner = self.select(sel, &Vec::new());
                for (i, item) in sel.items.iter().enumerate() {
                    if let SelItem::Expr { expr, .. } = item {
                        self.target(expr, target(i), &inner);
                    }
                }
            }
        }
        if let OnConflict::Update { sets, filter, .. } = on_conflict {
            self.assignments(table, sets, &scope);
            self.opt(filter.as_ref(), &scope);
        }
        self.items(returning.as_deref(), &scope);
    }

    fn assignments(&mut self, table: &str, sets: &[(String, Expr)], scope: &Scope<'a>) {
        let schema = self.table(table);
        for (col, e) in sets {
            let ty = schema.and_then(|s| Self::col_type(s, col));
            self.target(e, ty, scope);
        }
    }

    /// Walk a `SELECT`, returning the scope its `FROM` built (so an
    /// `INSERT … SELECT` can type its projection against it).
    fn select(&mut self, sel: &SelectStmt, outer: &Scope<'a>) -> Scope<'a> {
        for cte in &sel.with {
            self.select(&cte.query, outer);
        }
        let mut scope: Scope<'a> = Vec::new();
        if let Some(f) = &sel.from {
            self.from(f, &mut scope);
        }
        // A subquery can see the enclosing query's tables after its own.
        scope.extend(outer.iter().cloned());
        self.items(Some(&sel.items), &scope);
        self.opt(sel.filter.as_ref(), &scope);
        for g in &sel.group_by {
            self.expr(g, &scope);
        }
        self.opt(sel.having.as_ref(), &scope);
        for part in &sel.set_ops {
            self.select(&part.query, outer);
        }
        for k in &sel.order_by {
            self.expr(&k.expr, &scope);
        }
        for e in [&sel.limit, &sel.offset].into_iter().flatten() {
            self.target(e, Some(ColumnType::Integer), &scope);
        }
        scope
    }

    fn from(&mut self, f: &FromClause, scope: &mut Scope<'a>) {
        match f {
            FromClause::Table { name, alias } => {
                if let Some(s) = self.table(name) {
                    scope.push((alias.clone().unwrap_or_else(|| name.clone()), s));
                }
            }
            FromClause::Derived { query, .. } => {
                self.select(query, &Vec::new());
            }
            FromClause::Join {
                left, right, on, ..
            } => {
                self.from(left, scope);
                self.from(right, scope);
                if let Some(on) = on {
                    self.expr(on, scope);
                }
            }
        }
    }

    fn items(&mut self, items: Option<&[SelItem]>, scope: &Scope<'a>) {
        for item in items.unwrap_or_default() {
            if let SelItem::Expr { expr, .. } = item {
                self.expr(expr, scope);
            }
        }
    }

    fn opt(&mut self, e: Option<&Expr>, scope: &Scope<'a>) {
        if let Some(e) = e {
            self.expr(e, scope);
        }
    }

    /// The statically known type of an expression, if any: a column, a cast, or
    /// a literal.
    fn type_of(&self, e: &Expr, scope: &Scope<'a>) -> Option<ColumnType> {
        match e {
            Expr::Column(c) => {
                let mut hits = scope.iter().filter_map(|(_, s)| Self::col_type(s, c));
                let ty = hits.next()?;
                // An ambiguous unqualified name types nothing.
                hits.next().is_none().then_some(ty)
            }
            Expr::Qualified(q, c) => scope
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(q))
                .and_then(|(_, s)| Self::col_type(s, c)),
            Expr::Cast { target, .. } => cast_type(*target),
            Expr::Int(_) => Some(ColumnType::Integer),
            Expr::Numeric(_) => Some(ColumnType::Numeric(None)),
            Expr::Str(_) => Some(ColumnType::Text),
            _ => None,
        }
    }

    /// Type a parameter on one side of a binary operator from the other side.
    fn pair(&mut self, a: &Expr, b: &Expr, scope: &Scope<'a>) {
        if let Expr::Param(n) = a {
            let ty = self.type_of(b, scope);
            self.set(*n, ty);
        }
    }

    fn expr(&mut self, e: &Expr, scope: &Scope<'a>) {
        match e {
            Expr::Binary { op, l, r } => {
                match op {
                    BinOp::Concat => {
                        for side in [l, r] {
                            self.target(side, Some(ColumnType::Text), scope);
                        }
                    }
                    BinOp::Eq
                    | BinOp::Ne
                    | BinOp::Lt
                    | BinOp::Le
                    | BinOp::Gt
                    | BinOp::Ge
                    | BinOp::Add
                    | BinOp::Sub
                    | BinOp::Mul
                    | BinOp::Div
                    | BinOp::Mod => {
                        self.pair(l, r, scope);
                        self.pair(r, l, scope);
                    }
                    _ => {}
                }
                self.expr(l, scope);
                self.expr(r, scope);
            }
            Expr::Unary { e, .. } | Expr::IsNull { e, .. } => self.expr(e, scope),
            Expr::Like {
                e, pattern, escape, ..
            } => {
                for side in [Some(e), Some(pattern), escape.as_ref()]
                    .into_iter()
                    .flatten()
                {
                    self.target(side, Some(ColumnType::Text), scope);
                }
            }
            Expr::InList { e, list, .. } => {
                let ty = self.type_of(e, scope);
                let ty = ty.or_else(|| list.iter().find_map(|x| self.type_of(x, scope)));
                self.target(e, ty, scope);
                for x in list {
                    self.target(x, ty, scope);
                }
            }
            Expr::Between { e, lo, hi, .. } => {
                let ty = [e, lo, hi].iter().find_map(|x| self.type_of(x, scope));
                for x in [e, lo, hi] {
                    self.target(x, ty, scope);
                }
            }
            Expr::Case {
                operand,
                whens,
                els,
            } => {
                let op_ty = operand.as_ref().and_then(|o| self.type_of(o, scope));
                if let Some(o) = operand {
                    self.expr(o, scope);
                }
                for (w, t) in whens {
                    match operand {
                        Some(_) => self.target(w, op_ty, scope),
                        None => self.expr(w, scope),
                    }
                    self.expr(t, scope);
                }
                if let Some(x) = els {
                    self.expr(x, scope);
                }
            }
            Expr::Cast { e, target } => self.target(e, cast_type(*target), scope),
            Expr::Func { args, .. } => {
                for a in args {
                    self.expr(a, scope);
                }
            }
            Expr::Aggregate { arg, sep, .. } => {
                if let crate::sql::AggArg::Expr(a) = arg {
                    self.expr(a, scope);
                }
                if let Some(s) = sep {
                    self.expr(s, scope);
                }
            }
            Expr::ScalarSubquery(q) | Expr::Exists { query: q, .. } => {
                self.select(q, scope);
            }
            Expr::InSubquery { e, query, .. } => {
                self.expr(e, scope);
                self.select(query, scope);
            }
            _ => {}
        }
    }
}

/// The column type a `::type` / `CAST(… AS type)` target resolves a parameter
/// to. `bool` and the types the engine passes through untyped stay unresolved.
fn cast_type(t: CastTarget) -> Option<ColumnType> {
    match t {
        CastTarget::Int => Some(ColumnType::Integer),
        CastTarget::Real => Some(ColumnType::Real),
        CastTarget::Text => Some(ColumnType::Text),
        CastTarget::Numeric(m) => Some(ColumnType::Numeric(m)),
        CastTarget::Bytea => Some(ColumnType::Blob),
        CastTarget::Temporal(kind) => Some(ColumnType::Temporal(kind)),
        CastTarget::Bool | CastTarget::Passthrough => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Column;

    fn col(name: &str, ty: ColumnType) -> Column {
        Column {
            name: name.into(),
            ty,
            primary_key: false,
            not_null: false,
            unique: false,
            autoincrement: false,
            default_sql: None,
        }
    }

    fn table(name: &str, cols: Vec<Column>) -> TableSchema {
        TableSchema {
            name: name.into(),
            columns: cols,
            foreign_keys: vec![],
            checks: vec![],
            uniques: vec![],
            rls_enabled: false,
            policies: vec![],
        }
    }

    fn schemas() -> Vec<TableSchema> {
        use ColumnType::*;
        vec![
            table(
                "k",
                vec![
                    col("id", Integer),
                    col("s", Text),
                    col("amt", Numeric(Some((10, 2)))),
                    col("r", Real),
                    col("b", Blob),
                ],
            ),
            table(
                "o",
                vec![col("id", Integer), col("k_id", Integer), col("note", Text)],
            ),
        ]
    }

    fn types(sql: &str) -> Vec<Option<ColumnType>> {
        let (stmt, n) = crate::sql::parse(sql).unwrap();
        infer(&stmt, n, &schemas())
    }

    use ColumnType::{Blob, Integer, Numeric, Real, Text};

    #[test]
    fn insert_values_take_the_target_column_type() {
        assert_eq!(
            types("INSERT INTO k VALUES (?, ?, ?, ?, ?)"),
            vec![
                Some(Integer),
                Some(Text),
                Some(Numeric(Some((10, 2)))),
                Some(Real),
                Some(Blob)
            ]
        );
        assert_eq!(
            types("INSERT INTO k (s, id) VALUES ($1, $2), ($3, $4)"),
            vec![Some(Text), Some(Integer), Some(Text), Some(Integer)]
        );
        // A parameter inside an expression is not the column's value.
        assert_eq!(types("INSERT INTO k (s) VALUES (lower(?))"), vec![None]);
        // An unknown table types nothing.
        assert_eq!(types("INSERT INTO nope VALUES (?)"), vec![None]);
        assert_eq!(
            types("INSERT INTO k (id) VALUES (?) ON CONFLICT (id) DO UPDATE SET s = ?"),
            vec![Some(Integer), Some(Text)]
        );
    }

    #[test]
    fn insert_select_projection_takes_the_target_column_type() {
        assert_eq!(
            types("INSERT INTO k (s, id) SELECT ?, id FROM o WHERE note = ?"),
            vec![Some(Text), Some(Text)]
        );
    }

    #[test]
    fn update_set_and_where() {
        assert_eq!(
            types("UPDATE k SET s = ?, amt = ? WHERE id = ?"),
            vec![Some(Text), Some(Numeric(Some((10, 2)))), Some(Integer)]
        );
        assert_eq!(
            types("DELETE FROM k WHERE s = $1 RETURNING id"),
            vec![Some(Text)]
        );
    }

    #[test]
    fn comparisons_in_and_between() {
        assert_eq!(
            types("SELECT * FROM k WHERE ? = id AND s <> ? AND r < ?"),
            vec![Some(Integer), Some(Text), Some(Real)]
        );
        assert_eq!(
            types("SELECT * FROM k WHERE s IN (?, ?) OR id BETWEEN ? AND ?"),
            vec![Some(Text), Some(Text), Some(Integer), Some(Integer)]
        );
        assert_eq!(types("SELECT * FROM k WHERE s LIKE ?"), vec![Some(Text)]);
        assert_eq!(
            types("SELECT * FROM k WHERE id = ? + 1"),
            vec![Some(Integer)]
        );
    }

    #[test]
    fn qualified_columns_in_joins() {
        assert_eq!(
            types("SELECT k.s FROM k JOIN o AS x ON x.k_id = k.id WHERE x.note = ? AND k.id = ?"),
            vec![Some(Text), Some(Integer)]
        );
        // `id` exists in both tables: ambiguous unqualified names type nothing.
        assert_eq!(types("SELECT 1 FROM k, o WHERE id = ?"), vec![None]);
        assert_eq!(
            types("SELECT 1 FROM k WHERE id IN (SELECT k_id FROM o WHERE note = ?)"),
            vec![Some(Text)]
        );
    }

    #[test]
    fn casts_limit_and_offset() {
        assert_eq!(
            types("SELECT $1::text, CAST($2 AS integer), $3::numeric(5,1), $4::bool"),
            vec![Some(Text), Some(Integer), Some(Numeric(Some((5, 1)))), None]
        );
        assert_eq!(
            types("SELECT * FROM k LIMIT ? OFFSET ?"),
            vec![Some(Integer), Some(Integer)]
        );
        // Unresolvable stays None.
        assert_eq!(types("SELECT ?"), vec![None]);
    }

    #[test]
    fn first_context_wins_and_repeats_share_a_type() {
        assert_eq!(
            types("SELECT * FROM k WHERE s = $1 OR id = $1"),
            vec![Some(Text)]
        );
    }
}
