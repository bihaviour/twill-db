//! Window functions (#138): `fn(args) OVER ([PARTITION BY …] [ORDER BY …]
//! [frame])` in the select list and the query's `ORDER BY`.
//!
//! Evaluation is a three-step rewrite of one select core, so the existing
//! executor does all the heavy lifting (joins, CTEs, RLS, grouping) and this
//! module only adds the window pass:
//!
//! 1. **Inner** — the core with every window call removed: its non-window
//!    select items pass through, and every expression a window needs (arguments,
//!    `PARTITION BY`/`ORDER BY` keys) plus every window-free sub-expression of a
//!    windowed item becomes a hidden *helper* column. It runs through the normal
//!    relational path (so `GROUP BY` output can be windowed — `sum(sum(x)) OVER
//!    ()` — exactly as in Postgres, where windows run after grouping).
//! 2. **Window pass** — each window is computed over the inner rows: sort by
//!    partition + order keys, split partitions and peer groups, then evaluate the
//!    ranking / offset / aggregate function over its frame.
//! 3. **Outer** — a plain select over the extended rows restores the original
//!    projection order, then applies `DISTINCT` / `ORDER BY` / `LIMIT`.
//!
//! Frames follow PostgreSQL: the default is `RANGE BETWEEN UNBOUNDED PRECEDING
//! AND CURRENT ROW` (peers of the current row included; with no `ORDER BY` every
//! row is a peer, so the frame is the whole partition). Explicit `ROWS BETWEEN …`
//! frames take row-count offsets; `RANGE BETWEEN v PRECEDING AND v FOLLOWING`
//! takes value offsets over a single numeric or date/time ORDER BY key (bounds
//! found by binary search over the sorted partition). Offsets are expressions,
//! evaluated as helper columns, so bound parameters work.

use crate::decimal::Decimal;
use crate::error::{EngineError, Result};
use crate::exec::{column_name, ResultSet};
use crate::sql::{AggArg, AggFunc, BinOp, Expr, FromClause, OrderKey, SelItem, SelectStmt};
use crate::value::{ColumnType, Value};
use std::cmp::Ordering;

/// The synthetic relation name the outer select reads the windowed rows from.
pub(crate) const REL: &str = "__twill_window";
const PFX: &str = "__twill_w_";

/// A window function call: `func(args) OVER spec`.
#[derive(Debug, Clone)]
pub struct WindowCall {
    pub func: WinFunc,
    pub args: Vec<Expr>,
    pub spec: WindowSpec,
}

/// `( [base] [PARTITION BY …] [ORDER BY …] [frame] )`, or a bare `OVER name`.
#[derive(Debug, Clone, Default)]
pub struct WindowSpec {
    /// A named window this spec refers to / extends (resolved at parse time).
    pub base: Option<String>,
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<OrderKey>,
    pub frame: Option<Frame>,
}

/// An explicit frame clause. `rows == false` means `RANGE`.
#[derive(Debug, Clone)]
pub struct Frame {
    pub rows: bool,
    pub start: Bound,
    pub end: Bound,
}

/// A frame bound. Offsets are expressions: a non-negative integer for `ROWS`;
/// for `RANGE`, a value of the ORDER BY key's type (`5`, `2.5`, or an interval
/// such as `'7 days'::interval` over a date/time key).
#[derive(Debug, Clone)]
pub enum Bound {
    UnboundedPreceding,
    Preceding(Box<Expr>),
    CurrentRow,
    Following(Box<Expr>),
    UnboundedFollowing,
}

/// A planned frame bound: offsets become helper-column indices.
#[derive(Debug, Clone, Copy, PartialEq)]
enum RtBound {
    UnboundedPreceding,
    Preceding(usize),
    CurrentRow,
    Following(usize),
    UnboundedFollowing,
}

/// A planned frame (see [`Frame`]).
#[derive(Debug, Clone, Copy)]
struct RtFrame {
    rows: bool,
    start: RtBound,
    end: RtBound,
}

/// The functions usable with `OVER`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WinFunc {
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    CumeDist,
    Ntile,
    Lag,
    Lead,
    FirstValue,
    LastValue,
    NthValue,
    /// An aggregate used as a window (`count`/`sum`/`avg`/`min`/`max`).
    Agg(AggFunc),
}

impl WinFunc {
    /// A ranking/offset function by (case-insensitive) name.
    pub fn from_name(name: &str) -> Option<WinFunc> {
        Some(match name.to_ascii_lowercase().as_str() {
            "row_number" => WinFunc::RowNumber,
            "rank" => WinFunc::Rank,
            "dense_rank" => WinFunc::DenseRank,
            "percent_rank" => WinFunc::PercentRank,
            "cume_dist" => WinFunc::CumeDist,
            "ntile" => WinFunc::Ntile,
            "lag" => WinFunc::Lag,
            "lead" => WinFunc::Lead,
            "first_value" => WinFunc::FirstValue,
            "last_value" => WinFunc::LastValue,
            "nth_value" => WinFunc::NthValue,
            _ => return None,
        })
    }

    /// The default output column name (Postgres names it after the function).
    pub fn name(self) -> &'static str {
        match self {
            WinFunc::RowNumber => "row_number",
            WinFunc::Rank => "rank",
            WinFunc::DenseRank => "dense_rank",
            WinFunc::PercentRank => "percent_rank",
            WinFunc::CumeDist => "cume_dist",
            WinFunc::Ntile => "ntile",
            WinFunc::Lag => "lag",
            WinFunc::Lead => "lead",
            WinFunc::FirstValue => "first_value",
            WinFunc::LastValue => "last_value",
            WinFunc::NthValue => "nth_value",
            WinFunc::Agg(AggFunc::Count) => "count",
            WinFunc::Agg(AggFunc::Sum) => "sum",
            WinFunc::Agg(AggFunc::Avg) => "avg",
            WinFunc::Agg(AggFunc::Min) => "min",
            WinFunc::Agg(AggFunc::Max) => "max",
            WinFunc::Agg(_) => "agg",
        }
    }

    /// Accepted argument counts `(min, max)`.
    fn arity(self) -> (usize, usize) {
        match self {
            WinFunc::Ntile => (1, 1),
            WinFunc::Lag | WinFunc::Lead => (1, 3),
            WinFunc::NthValue => (2, 2),
            WinFunc::FirstValue | WinFunc::LastValue | WinFunc::Agg(_) => (1, 1),
            _ => (0, 0),
        }
    }
}

/// Build a window call from a parsed function/aggregate call and its spec.
pub(crate) fn make_call(call: Expr, spec: WindowSpec) -> Result<Expr> {
    let (func, args) = match call {
        Expr::Aggregate {
            func,
            arg,
            distinct,
            ..
        } => {
            if distinct {
                return Err(EngineError::sql(
                    "DISTINCT is not supported for window functions",
                ));
            }
            if !matches!(
                func,
                AggFunc::Count | AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max
            ) {
                return Err(EngineError::sql(
                    "this aggregate is not supported as a window function",
                ));
            }
            let args = match arg {
                AggArg::Star => Vec::new(), // count(*)
                AggArg::Expr(e) => vec![*e],
            };
            (WinFunc::Agg(func), args)
        }
        Expr::Func { name, args } => {
            let f = WinFunc::from_name(&name).ok_or_else(|| {
                EngineError::sql(format!("{name} is not supported as a window function"))
            })?;
            (f, args)
        }
        _ => return Err(EngineError::sql("OVER requires a function call")),
    };
    let (lo, hi) = func.arity();
    let star_count = func == WinFunc::Agg(AggFunc::Count) && args.is_empty();
    if !star_count && (args.len() < lo || args.len() > hi) {
        return Err(EngineError::sql(format!(
            "wrong number of arguments to window function {}",
            func.name()
        )));
    }
    Ok(Expr::Window(Box::new(WindowCall { func, args, spec })))
}

// ---------------------------------------------------------------------------
// Expression walking
// ---------------------------------------------------------------------------

/// Visit the direct expression children of `e` (subqueries are a separate
/// scope and are not entered).
fn children_mut(e: &mut Expr, f: &mut dyn FnMut(&mut Expr) -> Result<()>) -> Result<()> {
    match e {
        Expr::Binary { l, r, .. } => {
            f(l)?;
            f(r)
        }
        Expr::Unary { e, .. } | Expr::IsNull { e, .. } | Expr::Cast { e, .. } => f(e),
        Expr::Like {
            e, pattern, escape, ..
        } => {
            f(e)?;
            f(pattern)?;
            if let Some(x) = escape {
                f(x)?;
            }
            Ok(())
        }
        Expr::InList { e, list, .. } => {
            f(e)?;
            list.iter_mut().try_for_each(&mut *f)
        }
        Expr::Between { e, lo, hi, .. } => {
            f(e)?;
            f(lo)?;
            f(hi)
        }
        Expr::Case {
            operand,
            whens,
            els,
        } => {
            if let Some(o) = operand {
                f(o)?;
            }
            for (w, t) in whens {
                f(w)?;
                f(t)?;
            }
            if let Some(x) = els {
                f(x)?;
            }
            Ok(())
        }
        Expr::Func { args, .. } => args.iter_mut().try_for_each(&mut *f),
        Expr::Aggregate { arg, sep, .. } => {
            if let AggArg::Expr(x) = arg {
                f(x)?;
            }
            if let Some(x) = sep {
                f(x)?;
            }
            Ok(())
        }
        Expr::InSubquery { e, .. } => f(e),
        Expr::Window(w) => {
            w.args.iter_mut().try_for_each(&mut *f)?;
            w.spec.partition_by.iter_mut().try_for_each(&mut *f)?;
            w.spec.order_by.iter_mut().try_for_each(|k| f(&mut k.expr))
        }
        _ => Ok(()),
    }
}

/// Whether `e` contains a window call (outside nested subqueries).
pub(crate) fn expr_has_window(e: &Expr) -> bool {
    let any = |xs: &[Expr]| xs.iter().any(expr_has_window);
    let opt = |x: &Option<Box<Expr>>| x.as_deref().is_some_and(expr_has_window);
    match e {
        Expr::Window(_) => true,
        Expr::Binary { l, r, .. } => expr_has_window(l) || expr_has_window(r),
        Expr::Unary { e, .. } | Expr::IsNull { e, .. } | Expr::Cast { e, .. } => expr_has_window(e),
        Expr::InSubquery { e, .. } => expr_has_window(e),
        Expr::Like {
            e, pattern, escape, ..
        } => expr_has_window(e) || expr_has_window(pattern) || opt(escape),
        Expr::InList { e, list, .. } => expr_has_window(e) || any(list),
        Expr::Between { e, lo, hi, .. } => {
            expr_has_window(e) || expr_has_window(lo) || expr_has_window(hi)
        }
        Expr::Case {
            operand,
            whens,
            els,
        } => {
            opt(operand)
                || whens
                    .iter()
                    .any(|(w, t)| expr_has_window(w) || expr_has_window(t))
                || opt(els)
        }
        Expr::Func { args, .. } => any(args),
        Expr::Aggregate { arg, sep, .. } => {
            matches!(arg, AggArg::Expr(x) if expr_has_window(x)) || opt(sep)
        }
        _ => false,
    }
}

/// Whether a select core involves windows: in its select list, its own `ORDER
/// BY` (when that applies), or — misplaced, so planning rejects it up front —
/// its WHERE / GROUP BY / HAVING.
pub(crate) fn has_window(sel: &SelectStmt, apply_tail: bool) -> bool {
    sel.items
        .iter()
        .any(|i| matches!(i, SelItem::Expr { expr, .. } if expr_has_window(expr)))
        || (apply_tail && sel.order_by.iter().any(|k| expr_has_window(&k.expr)))
        || sel.filter.as_ref().is_some_and(expr_has_window)
        || sel.group_by.iter().any(expr_has_window)
        || sel.having.as_ref().is_some_and(expr_has_window)
}

/// The error for a window call outside the select list / ORDER BY (SQLSTATE
/// 42P20 `windowing_error` on the wire).
pub(crate) fn misplaced(clause: &str) -> EngineError {
    EngineError::sql(format!("window functions are not allowed in {clause}"))
}

// ---------------------------------------------------------------------------
// Named windows (`WINDOW w AS (…)`), resolved at parse time
// ---------------------------------------------------------------------------

/// Merge a referencing spec onto the named window it extends (Postgres rules:
/// the base supplies `PARTITION BY`; `ORDER BY` may be added only if the base
/// has none; the frame comes from the referencing spec, else the base).
fn merge_spec(spec: &WindowSpec, defs: &[(String, WindowSpec)]) -> Result<WindowSpec> {
    let Some(name) = &spec.base else {
        return Ok(spec.clone());
    };
    let base = defs
        .iter()
        .rev()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, s)| s)
        .ok_or_else(|| EngineError::sql(format!("window \"{name}\" does not exist")))?;
    if !spec.partition_by.is_empty() {
        return Err(EngineError::sql(format!(
            "cannot override PARTITION BY clause of window \"{name}\""
        )));
    }
    if !spec.order_by.is_empty() && !base.order_by.is_empty() {
        return Err(EngineError::sql(format!(
            "cannot override ORDER BY clause of window \"{name}\""
        )));
    }
    Ok(WindowSpec {
        base: None,
        partition_by: base.partition_by.clone(),
        order_by: if spec.order_by.is_empty() {
            base.order_by.clone()
        } else {
            spec.order_by.clone()
        },
        frame: spec.frame.clone().or_else(|| base.frame.clone()),
    })
}

/// Resolve a `WINDOW` definition against the definitions before it.
pub(crate) fn resolve_def(spec: WindowSpec, defs: &[(String, WindowSpec)]) -> Result<WindowSpec> {
    merge_spec(&spec, defs)
}

fn resolve_expr(e: &mut Expr, defs: &[(String, WindowSpec)]) -> Result<()> {
    if let Expr::Window(w) = e {
        w.spec = merge_spec(&w.spec, defs)?;
    }
    children_mut(e, &mut |c| resolve_expr(c, defs))
}

/// Resolve every `OVER name` reference in a select list.
pub(crate) fn resolve_named_items(
    items: &mut [SelItem],
    defs: &[(String, WindowSpec)],
) -> Result<()> {
    for item in items {
        if let SelItem::Expr { expr, .. } = item {
            resolve_expr(expr, defs)?;
        }
    }
    Ok(())
}

/// Resolve every `OVER name` reference in an `ORDER BY` list.
pub(crate) fn resolve_named_keys(
    keys: &mut [OrderKey],
    defs: &[(String, WindowSpec)],
) -> Result<()> {
    keys.iter_mut()
        .try_for_each(|k| resolve_expr(&mut k.expr, defs))
}

// ---------------------------------------------------------------------------
// Planning: split a windowed core into inner / window pass / outer
// ---------------------------------------------------------------------------

/// One window to compute: its function, helper-column indices for the
/// arguments / partition keys / order keys, and its frame.
struct Spec {
    func: WinFunc,
    args: Vec<usize>,
    partition: Vec<usize>,
    order: Vec<(usize, bool, bool)>,
    frame: RtFrame,
}

/// An output slot of the original select list.
enum Slot {
    /// A window-free item: its column(s) pass through from the inner result.
    Pass,
    /// A windowed item, rewritten over helper / window columns.
    Win { expr: Expr, name: String },
}

/// A planned windowed core (see the module docs).
pub(crate) struct Plan {
    /// The window-free core the existing executor runs.
    pub inner: SelectStmt,
    slots: Vec<Slot>,
    helpers: usize,
    specs: Vec<Spec>,
    order_by: Vec<OrderKey>,
    distinct: bool,
    limit: Option<Expr>,
    offset: Option<Expr>,
}

fn helper_name(i: usize) -> String {
    format!("{PFX}h{i}")
}
fn window_name(j: usize) -> String {
    format!("{PFX}w{j}")
}
fn mark_name(k: usize) -> String {
    format!("{PFX}m{k}")
}

struct Rewriter {
    helpers: Vec<Expr>,
    specs: Vec<Spec>,
}

impl Rewriter {
    fn helper(&mut self, e: &Expr) -> usize {
        self.helpers.push(e.clone());
        self.helpers.len() - 1
    }

    /// A window input (argument / key): must itself be window-free.
    fn input(&mut self, e: &Expr) -> Result<usize> {
        if expr_has_window(e) {
            return Err(EngineError::sql("window function calls cannot be nested"));
        }
        Ok(self.helper(e))
    }

    /// Rewrite `e` so window calls read window columns and every maximal
    /// window-free sub-expression reads a helper column.
    fn rewrite(&mut self, e: &Expr) -> Result<Expr> {
        match e {
            Expr::Null
            | Expr::Int(_)
            | Expr::Numeric(_)
            | Expr::Str(_)
            | Expr::Lit(_)
            | Expr::Param(_) => return Ok(e.clone()),
            _ if !expr_has_window(e) => {
                let h = self.helper(e);
                return Ok(Expr::Column(helper_name(h)));
            }
            Expr::Window(w) => return self.window(w),
            Expr::Aggregate { .. } => {
                return Err(EngineError::sql(
                    "aggregate function calls cannot contain window function calls",
                ))
            }
            _ => {}
        }
        let mut out = e.clone();
        children_mut(&mut out, &mut |c| {
            *c = self.rewrite(c)?;
            Ok(())
        })?;
        Ok(out)
    }

    fn window(&mut self, w: &WindowCall) -> Result<Expr> {
        if w.spec.base.is_some() {
            return Err(EngineError::internal("unresolved named window"));
        }
        let frame = w.spec.frame.clone().unwrap_or(Frame {
            rows: false,
            start: Bound::UnboundedPreceding,
            end: Bound::CurrentRow,
        });
        validate_frame(&frame, w.spec.order_by.len())?;
        let frame = RtFrame {
            rows: frame.rows,
            start: self.bound(&frame.start)?,
            end: self.bound(&frame.end)?,
        };
        let args = w
            .args
            .iter()
            .map(|a| self.input(a))
            .collect::<Result<Vec<_>>>()?;
        let partition = w
            .spec
            .partition_by
            .iter()
            .map(|a| self.input(a))
            .collect::<Result<Vec<_>>>()?;
        let order = w
            .spec
            .order_by
            .iter()
            .map(|k| Ok((self.input(&k.expr)?, k.asc, k.nulls_first)))
            .collect::<Result<Vec<_>>>()?;
        self.specs.push(Spec {
            func: w.func,
            args,
            partition,
            order,
            frame,
        });
        Ok(Expr::Column(window_name(self.specs.len() - 1)))
    }

    /// Plan a frame bound; an offset expression becomes a helper column.
    fn bound(&mut self, b: &Bound) -> Result<RtBound> {
        Ok(match b {
            Bound::UnboundedPreceding => RtBound::UnboundedPreceding,
            Bound::Preceding(e) => RtBound::Preceding(self.input(e)?),
            Bound::CurrentRow => RtBound::CurrentRow,
            Bound::Following(e) => RtBound::Following(self.input(e)?),
            Bound::UnboundedFollowing => RtBound::UnboundedFollowing,
        })
    }
}

/// Postgres' frame-shape rules (all `windowing_error`, 42P20).
fn validate_frame(f: &Frame, order_keys: usize) -> Result<()> {
    use Bound::*;
    let err = |m: &str| Err(EngineError::sql(m.to_string()));
    match (&f.start, &f.end) {
        (UnboundedFollowing, _) => return err("frame start cannot be UNBOUNDED FOLLOWING"),
        (_, UnboundedPreceding) => return err("frame end cannot be UNBOUNDED PRECEDING"),
        (CurrentRow, Preceding(_)) => {
            return err("frame starting from current row cannot have preceding rows")
        }
        (Following(_), Preceding(_) | CurrentRow) => {
            return err("frame starting from following row cannot have preceding rows")
        }
        _ => {}
    }
    let offset = |b: &Bound| matches!(b, Preceding(_) | Following(_));
    if !f.rows && (offset(&f.start) || offset(&f.end)) && order_keys != 1 {
        return err("RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column");
    }
    Ok(())
}

/// Plan a windowed select core. `apply_tail` mirrors the executor's flag: when
/// false (the leading arm of a set-op chain) the core's ORDER BY/LIMIT belong to
/// the combined result and are left alone.
pub(crate) fn plan(sel: &SelectStmt, apply_tail: bool) -> Result<Plan> {
    if sel.filter.as_ref().is_some_and(expr_has_window) {
        return Err(misplaced("WHERE"));
    }
    if sel.group_by.iter().any(expr_has_window) {
        return Err(misplaced("GROUP BY"));
    }
    if sel.having.as_ref().is_some_and(expr_has_window) {
        return Err(misplaced("HAVING"));
    }

    let mut rw = Rewriter {
        helpers: Vec::new(),
        specs: Vec::new(),
    };
    let mut inner_items = Vec::new();
    let mut slots = Vec::new();
    for (idx, item) in sel.items.iter().enumerate() {
        match item {
            SelItem::Expr { expr, alias } if expr_has_window(expr) => {
                let name = column_name(expr, alias, idx);
                slots.push(Slot::Win {
                    expr: rw.rewrite(expr)?,
                    name,
                });
            }
            other => {
                // Pass-through item, followed by a marker so star expansions
                // can be split back into slots after the inner query runs.
                inner_items.push(other.clone());
                inner_items.push(SelItem::Expr {
                    expr: Expr::Int(0),
                    alias: Some(mark_name(slots.len())),
                });
                slots.push(Slot::Pass);
            }
        }
    }

    let mut order_by = Vec::new();
    if apply_tail {
        for k in &sel.order_by {
            let keep = match &k.expr {
                Expr::Column(n) => sel.items.iter().any(|i| {
                    matches!(i, SelItem::Expr { alias: Some(a), .. } if a.eq_ignore_ascii_case(n))
                }),
                _ => false,
            };
            let expr = if keep {
                k.expr.clone()
            } else {
                rw.rewrite(&k.expr)?
            };
            order_by.push(OrderKey {
                expr,
                asc: k.asc,
                nulls_first: k.nulls_first,
            });
        }
    }

    let helpers = rw.helpers.len();
    inner_items.extend(rw.helpers.into_iter().map(|e| SelItem::Expr {
        expr: e,
        alias: None,
    }));
    if inner_items.is_empty() {
        inner_items.push(SelItem::Expr {
            expr: Expr::Int(0),
            alias: None,
        });
    }
    let inner = SelectStmt {
        with: Vec::new(),
        distinct: false,
        items: inner_items,
        from: sel.from.clone(),
        filter: sel.filter.clone(),
        group_by: sel.group_by.clone(),
        having: sel.having.clone(),
        set_ops: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    };
    Ok(Plan {
        inner,
        slots,
        helpers,
        specs: rw.specs,
        order_by,
        distinct: sel.distinct,
        limit: if apply_tail { sel.limit.clone() } else { None },
        offset: if apply_tail { sel.offset.clone() } else { None },
    })
}

/// Compute the windows over the inner result and build the outer select. The
/// returned result set is the relation [`REL`] the outer select reads.
pub(crate) fn finish(plan: Plan, mut inner: ResultSet) -> Result<(ResultSet, SelectStmt)> {
    let width = inner.columns.len();
    let hb = width - plan.helpers;

    let mut win_cols = Vec::with_capacity(plan.specs.len());
    let mut win_types = Vec::with_capacity(plan.specs.len());
    for spec in &plan.specs {
        win_cols.push(compute(&inner.rows, spec, hb)?);
        win_types.push(result_type(spec, &inner.types, hb));
    }

    // Rebuild the outer projection, splitting pass-through columns by marker.
    let mut items = Vec::new();
    let mut col = 0usize;
    for (k, slot) in plan.slots.iter().enumerate() {
        match slot {
            Slot::Pass => {
                let mark = mark_name(k);
                while col < hb && inner.columns[col] != mark {
                    items.push(SelItem::Expr {
                        expr: Expr::Column(format!("{PFX}c{col}")),
                        alias: Some(inner.columns[col].clone()),
                    });
                    col += 1;
                }
                col += 1; // the marker itself
            }
            Slot::Win { expr, name } => items.push(SelItem::Expr {
                expr: expr.clone(),
                alias: Some(name.clone()),
            }),
        }
    }

    // Rename every inner column into the private namespace and append the
    // computed window columns.
    for (i, c) in inner.columns.iter_mut().enumerate() {
        *c = if i >= hb {
            helper_name(i - hb)
        } else {
            format!("{PFX}c{i}")
        };
    }
    for (j, (vals, ty)) in win_cols.into_iter().zip(win_types).enumerate() {
        inner.columns.push(window_name(j));
        inner.types.push(ty);
        for (row, v) in inner.rows.iter_mut().zip(vals) {
            row.push(v);
        }
    }

    let outer = SelectStmt {
        with: Vec::new(),
        distinct: plan.distinct,
        items,
        from: Some(FromClause::Table {
            name: REL.to_string(),
            alias: None,
        }),
        filter: None,
        group_by: Vec::new(),
        having: None,
        set_ops: Vec::new(),
        order_by: plan.order_by,
        limit: plan.limit,
        offset: plan.offset,
    };
    Ok((inner, outer))
}

fn result_type(spec: &Spec, types: &[ColumnType], hb: usize) -> ColumnType {
    let arg = spec.args.first().map(|&a| types[hb + a]);
    match spec.func {
        WinFunc::RowNumber | WinFunc::Rank | WinFunc::DenseRank | WinFunc::Ntile => {
            ColumnType::Integer
        }
        WinFunc::Agg(AggFunc::Count) => ColumnType::Integer,
        WinFunc::PercentRank | WinFunc::CumeDist => ColumnType::Real,
        WinFunc::Agg(AggFunc::Sum | AggFunc::Avg) => crate::exec::sum_avg_type(arg),
        _ => arg.unwrap_or(ColumnType::Text),
    }
}

// ---------------------------------------------------------------------------
// The window pass
// ---------------------------------------------------------------------------

/// `ORDER BY`-style comparison: direction on non-NULLs, independent NULL
/// placement; two NULLs are peers.
fn key_cmp(a: &Value, b: &Value, asc: bool, nulls_first: bool) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) if nulls_first => Ordering::Less,
        (true, false) => Ordering::Greater,
        (false, true) if nulls_first => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => {
            let o = a.sql_cmp(b).unwrap_or(Ordering::Equal);
            if asc {
                o
            } else {
                o.reverse()
            }
        }
    }
}

/// Compute one window column, in inner-row order.
fn compute(rows: &[Vec<Value>], spec: &Spec, hb: usize) -> Result<Vec<Value>> {
    let n = rows.len();
    let at = |r: usize, h: usize| &rows[r][hb + h];
    let same_partition = |a: usize, b: usize| {
        spec.partition
            .iter()
            .all(|&p| key_cmp(at(a, p), at(b, p), true, false) == Ordering::Equal)
    };
    let peers = |a: usize, b: usize| {
        spec.order
            .iter()
            .all(|&(o, asc, nf)| key_cmp(at(a, o), at(b, o), asc, nf) == Ordering::Equal)
    };

    // Stable sort by (partition keys, order keys); ties keep input order.
    let mut idx: Vec<usize> = (0..n).collect();
    idx.sort_by(|&a, &b| {
        for &p in &spec.partition {
            let o = key_cmp(at(a, p), at(b, p), true, false);
            if o != Ordering::Equal {
                return o;
            }
        }
        for &(o, asc, nf) in &spec.order {
            let c = key_cmp(at(a, o), at(b, o), asc, nf);
            if c != Ordering::Equal {
                return c;
            }
        }
        Ordering::Equal
    });

    let mut out = vec![Value::Null; n];
    let mut start = 0;
    while start < n {
        let mut end = start + 1;
        while end < n && same_partition(idx[start], idx[end]) {
            end += 1;
        }
        let part = &idx[start..end];
        // Peer-group bounds [gs, ge) per partition position.
        let len = part.len();
        let mut gs = vec![0usize; len];
        let mut ge = vec![0usize; len];
        let mut g = 0;
        while g < len {
            let mut h = g + 1;
            while h < len && peers(part[g], part[h]) {
                h += 1;
            }
            for i in g..h {
                gs[i] = g;
                ge[i] = h;
            }
            g = h;
        }
        let ctx = Part {
            part,
            gs: &gs,
            ge: &ge,
            rows,
            hb,
        };
        for (i, v) in eval_partition(spec, &ctx)?.into_iter().enumerate() {
            out[part[i]] = v;
        }
        start = end;
    }
    Ok(out)
}

/// One partition, in window order, with its peer-group bounds.
struct Part<'a> {
    part: &'a [usize],
    gs: &'a [usize],
    ge: &'a [usize],
    rows: &'a [Vec<Value>],
    hb: usize,
}

impl Part<'_> {
    fn arg(&self, pos: usize, spec: &Spec, a: usize) -> &Value {
        match spec.args.get(a) {
            Some(&h) => &self.rows[self.part[pos]][self.hb + h],
            None => &Value::Null,
        }
    }

    fn value(&self, pos: usize, h: usize) -> &Value {
        &self.rows[self.part[pos]][self.hb + h]
    }

    /// The frame `[s, e)` for partition position `i`.
    fn frame(&self, spec: &Spec, i: usize) -> Result<(usize, usize)> {
        let f = &spec.frame;
        let len = self.part.len();
        let s = match f.start {
            RtBound::UnboundedPreceding => 0,
            RtBound::CurrentRow if f.rows => i,
            RtBound::CurrentRow => self.gs[i],
            RtBound::UnboundedFollowing => len,
            RtBound::Preceding(h) if f.rows => i.saturating_sub(self.row_offset(i, h)?),
            RtBound::Following(h) if f.rows => i.saturating_add(self.row_offset(i, h)?).min(len),
            RtBound::Preceding(h) => self.range_bound(spec, i, h, true, true)?,
            RtBound::Following(h) => self.range_bound(spec, i, h, false, true)?,
        };
        let e = match f.end {
            RtBound::UnboundedPreceding => 0,
            RtBound::CurrentRow if f.rows => i + 1,
            RtBound::CurrentRow => self.ge[i],
            RtBound::UnboundedFollowing => len,
            RtBound::Preceding(h) if f.rows => (i + 1).saturating_sub(self.row_offset(i, h)?),
            RtBound::Following(h) if f.rows => i
                .saturating_add(self.row_offset(i, h)?)
                .saturating_add(1)
                .min(len),
            RtBound::Preceding(h) => self.range_bound(spec, i, h, true, false)?,
            RtBound::Following(h) => self.range_bound(spec, i, h, false, false)?,
        };
        Ok((s, e.max(s)))
    }

    /// A `ROWS` offset: a non-NULL, non-negative integer.
    fn row_offset(&self, i: usize, h: usize) -> Result<usize> {
        match self.value(i, h) {
            Value::Null => Err(EngineError::sql("frame offset must not be null")),
            v => {
                let k = int_of(v)?;
                if k < 0 {
                    return Err(EngineError::sql("frame offset must not be negative"));
                }
                Ok(k as usize)
            }
        }
    }

    /// A `RANGE` offset bound for position `i`: the partition position where
    /// rows whose (single) ORDER BY key lies within `offset` of the current
    /// row's key begin (`is_start`) or end. The partition is sorted on that key,
    /// so this is a binary search. A NULL current key frames its NULL peers.
    fn range_bound(
        &self,
        spec: &Spec,
        i: usize,
        h: usize,
        preceding: bool,
        is_start: bool,
    ) -> Result<usize> {
        let (o, asc, nf) = spec.order[0];
        let cur = self.value(i, o);
        if cur.is_null() {
            return Ok(if is_start { self.gs[i] } else { self.ge[i] });
        }
        if matches!(cur, Value::Text(_) | Value::Blob(_) | Value::Vector(_)) {
            return Err(EngineError::sql(
                "RANGE with offset PRECEDING/FOLLOWING is not supported for a non-numeric, \
                 non-date/time ORDER BY column",
            ));
        }
        let off = self.value(i, h);
        if off.is_null() {
            return Err(EngineError::sql("frame offset must not be null"));
        }
        if off.sql_cmp(&Value::Int(0)) == Some(Ordering::Less) {
            return Err(EngineError::sql(
                "invalid preceding or following size in window function",
            ));
        }
        // "Preceding" moves against the sort direction.
        let op = if preceding == asc {
            BinOp::Sub
        } else {
            BinOp::Add
        };
        let bound = crate::exec::eval_binary(op, cur.clone(), off.clone())?;
        if bound.is_null() {
            return Err(EngineError::sql("frame offset must not be null"));
        }
        let key = |pos: usize| key_cmp(self.value(pos, o), &bound, asc, nf);
        // First position not before the bound (start) / after it (end).
        let (mut lo, mut hi) = (0, self.part.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            let before = if is_start {
                key(mid) == Ordering::Less
            } else {
                key(mid) != Ordering::Greater
            };
            if before {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }
}

fn eval_partition(spec: &Spec, p: &Part) -> Result<Vec<Value>> {
    let len = p.part.len();
    let mut out = Vec::with_capacity(len);
    match spec.func {
        WinFunc::RowNumber => out.extend((1..=len).map(|i| Value::Int(i as i64))),
        WinFunc::Rank => out.extend(p.gs.iter().map(|&g| Value::Int(g as i64 + 1))),
        WinFunc::DenseRank => {
            let mut rank = 0i64;
            for (i, &g) in p.gs.iter().enumerate().take(len) {
                if i == 0 || g == i {
                    rank += 1;
                }
                out.push(Value::Int(rank));
            }
        }
        WinFunc::PercentRank => out.extend(p.gs.iter().map(|&g| {
            Value::Real(if len <= 1 {
                0.0
            } else {
                g as f64 / (len - 1) as f64
            })
        })),
        WinFunc::CumeDist => out.extend(p.ge.iter().map(|&e| Value::Real(e as f64 / len as f64))),
        WinFunc::Ntile => {
            for i in 0..len {
                out.push(match p.arg(i, spec, 0) {
                    Value::Null => Value::Null,
                    v => {
                        let b = int_of(v)?;
                        if b <= 0 {
                            return Err(EngineError::sql(
                                "argument of ntile must be greater than zero",
                            ));
                        }
                        Value::Int(ntile(i, len, b as usize))
                    }
                });
            }
        }
        WinFunc::Lag | WinFunc::Lead => offset_values(spec, p, &mut out)?,
        WinFunc::FirstValue | WinFunc::LastValue | WinFunc::NthValue => {
            frame_values(spec, p, &mut out)?
        }
        WinFunc::Agg(func) => aggregate(func, spec, p, &mut out)?,
    }
    Ok(out)
}

/// `lag` / `lead`: the argument `offset` rows before / after, else the default.
fn offset_values(spec: &Spec, p: &Part, out: &mut Vec<Value>) -> Result<()> {
    let len = p.part.len();
    for i in 0..len {
        let off = match spec.args.get(1) {
            None => Some(1),
            Some(_) => match p.arg(i, spec, 1) {
                Value::Null => None,
                v => Some(int_of(v)?),
            },
        };
        let Some(off) = off else {
            out.push(Value::Null);
            continue;
        };
        let target = if spec.func == WinFunc::Lag {
            i as i64 - off
        } else {
            i as i64 + off
        };
        out.push(if (0..len as i64).contains(&target) {
            p.arg(target as usize, spec, 0).clone()
        } else {
            p.arg(i, spec, 2).clone()
        });
    }
    Ok(())
}

/// `first_value` / `last_value` / `nth_value`: a row picked from the frame.
fn frame_values(spec: &Spec, p: &Part, out: &mut Vec<Value>) -> Result<()> {
    let len = p.part.len();
    if spec.func == WinFunc::NthValue {
        for i in 0..len {
            let (s, e) = p.frame(spec, i)?;
            let v = match p.arg(i, spec, 1) {
                Value::Null => Value::Null,
                n => {
                    let n = int_of(n)?;
                    if n <= 0 {
                        return Err(EngineError::sql(
                            "argument of nth_value must be greater than zero",
                        ));
                    }
                    match s.checked_add(n as usize - 1) {
                        Some(pos) if pos < e => p.arg(pos, spec, 0).clone(),
                        _ => Value::Null,
                    }
                }
            };
            out.push(v);
        }
        return Ok(());
    }
    for i in 0..len {
        let (s, e) = p.frame(spec, i)?;
        out.push(if s >= e {
            Value::Null
        } else if spec.func == WinFunc::FirstValue {
            p.arg(s, spec, 0).clone()
        } else {
            p.arg(e - 1, spec, 0).clone()
        });
    }
    Ok(())
}

/// The 1-based `ntile(buckets)` bucket for partition position `i`: the first
/// `len % buckets` buckets hold one extra row (Postgres' distribution).
fn ntile(i: usize, len: usize, buckets: usize) -> i64 {
    let base = len / buckets;
    let extra = len % buckets;
    let big = extra * (base + 1);
    let b = if i < big {
        i / (base + 1)
    } else {
        extra + (i - big) / base.max(1)
    };
    b as i64 + 1
}

fn int_of(v: &Value) -> Result<i64> {
    match v {
        Value::Int(i) => Ok(*i),
        Value::Real(r) => Ok(*r as i64),
        Value::Text(s) => s
            .trim()
            .parse()
            .map_err(|_| EngineError::sql(format!("invalid integer: {s}"))),
        _ => Err(EngineError::sql("window argument must be an integer")),
    }
}

/// Evaluate an aggregate window. Frames starting at `UNBOUNDED PRECEDING` (the
/// default, and the running-total shape) accumulate incrementally — the frame
/// end only moves forward — so a running balance is linear, not quadratic.
fn aggregate(func: AggFunc, spec: &Spec, p: &Part, out: &mut Vec<Value>) -> Result<()> {
    let len = p.part.len();
    let star = spec.args.is_empty();
    if spec.frame.start == RtBound::UnboundedPreceding {
        let mut acc = Acc::new(func, star);
        let mut upto = 0;
        for i in 0..len {
            let (_, e) = p.frame(spec, i)?;
            if e < upto {
                // A per-row offset moved the end backwards: restart.
                acc = Acc::new(func, star);
                upto = 0;
            }
            while upto < e {
                acc.add(p.arg(upto, spec, 0))?;
                upto += 1;
            }
            out.push(acc.result()?);
        }
    } else {
        for i in 0..len {
            let (s, e) = p.frame(spec, i)?;
            let mut acc = Acc::new(func, star);
            for pos in s..e {
                acc.add(p.arg(pos, spec, 0))?;
            }
            out.push(acc.result()?);
        }
    }
    Ok(())
}

/// A running aggregate state (`count`/`sum`/`avg`/`min`/`max`), matching the
/// grouped aggregates' semantics: NULLs ignored, all-integer `sum` stays an
/// integer, an empty frame yields NULL (0 for `count`).
struct Acc {
    func: AggFunc,
    star: bool,
    n: i64,
    fsum: f64,
    /// Exact running sum over the Int/NUMERIC inputs (#135): `sum`/`avg` fold
    /// exactly to NUMERIC unless a REAL or text value was seen (#156), matching
    /// the grouped aggregates (`exec.rs::exact_numeric_fold`).
    dsum: Decimal,
    has_inexact: bool,
    ext: Option<Value>,
}

impl Acc {
    fn new(func: AggFunc, star: bool) -> Acc {
        Acc {
            func,
            star,
            n: 0,
            fsum: 0.0,
            dsum: Decimal::zero(),
            has_inexact: false,
            ext: None,
        }
    }

    fn add(&mut self, v: &Value) -> Result<()> {
        if self.star {
            self.n += 1;
            return Ok(());
        }
        if v.is_null() {
            return Ok(());
        }
        self.n += 1;
        match self.func {
            AggFunc::Sum | AggFunc::Avg => {
                let f = match v {
                    Value::Int(i) => {
                        if !self.has_inexact {
                            self.dsum = self.dsum.add(&Decimal::from_i64(*i))?;
                        }
                        *i as f64
                    }
                    Value::Numeric(d) => {
                        if !self.has_inexact {
                            self.dsum = self.dsum.add(d)?;
                        }
                        d.to_f64()
                    }
                    Value::Real(r) => {
                        self.has_inexact = true;
                        *r
                    }
                    Value::Text(s) => {
                        self.has_inexact = true;
                        s.trim().parse::<f64>().map_err(|_| {
                            EngineError::sql(format!("invalid numeric input for sum/avg: {s}"))
                        })?
                    }
                    _ => return Err(EngineError::sql("sum/avg requires a numeric argument")),
                };
                self.fsum += f;
            }
            AggFunc::Min | AggFunc::Max => {
                let want = if self.func == AggFunc::Min {
                    Ordering::Less
                } else {
                    Ordering::Greater
                };
                let better = match &self.ext {
                    None => true,
                    Some(cur) => v.sql_cmp(cur) == Some(want),
                };
                if better {
                    self.ext = Some(v.clone());
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn result(&self) -> Result<Value> {
        let exact = !self.has_inexact;
        Ok(match self.func {
            AggFunc::Count => Value::Int(self.n),
            _ if self.n == 0 => Value::Null,
            AggFunc::Sum if exact => Value::Numeric(self.dsum.clone()),
            AggFunc::Avg if exact => Value::Numeric(self.dsum.div(&Decimal::from_i64(self.n))?),
            AggFunc::Sum => Value::Real(self.fsum),
            AggFunc::Avg => Value::Real(self.fsum / self.n as f64),
            _ => self.ext.clone().unwrap_or(Value::Null),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::ntile;

    #[test]
    fn ntile_distributes_like_postgres() {
        // 10 rows into 3 buckets: 4,3,3.
        let b: Vec<i64> = (0..10).map(|i| ntile(i, 10, 3)).collect();
        assert_eq!(b, vec![1, 1, 1, 1, 2, 2, 2, 3, 3, 3]);
        // More buckets than rows: one row each.
        let b: Vec<i64> = (0..3).map(|i| ntile(i, 3, 5)).collect();
        assert_eq!(b, vec![1, 2, 3]);
    }
}
