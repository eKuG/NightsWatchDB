//! Rewrites of the parsed statement, so that SQL the clients send plans on the SQL library and its output
//! is named as PostgreSQL names it.
//!
//! The planner wants unique output names, PostgreSQL does not. Where a rewrite needs a name of its own it
//! uses [`HIDDEN`] to keep it unique: the name shown to the client is the text before that character, and a
//! column whose name starts with it is helper data and is not shown.
//!
//! A rewrite that can change what a statement means (a scalar subquery made one row, `ARRAY(SELECT ...)`
//! made an aggregate, a condition hoisted out of a subquery, `COLLATE` dropped, an `ORDER BY` subquery moved
//! into the select list) runs only when every table the statement reads is a catalog table. Any other
//! statement gets the rewrites that keep its meaning (names, casts, operators, functions in `FROM`); what the
//! library cannot plan of it is the library's own error.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    ArrayElemTypeDef, BinaryOperator, DataType, Expr, FunctionArguments, Ident, ObjectName,
    ObjectNamePart, OrderByKind, Query, Select, SelectItem, SelectItemQualifiedWildcardKind,
    SetExpr, Statement as Sql, TableFactor, VisitMut, Visitor, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;

/// Separates the shown part of an internal output name from the part that only keeps it unique.
pub(crate) const HIDDEN: char = '\u{1}';

fn internal(shown: &str, unique: impl std::fmt::Display) -> Ident {
    Ident::with_quote('"', format!("{shown}{HIDDEN}{unique}"))
}

fn last_only(name: &mut ObjectName) {
    if name.0.len() > 1 {
        let last = name.0.pop().unwrap();
        name.0.clear();
        name.0.push(last);
    }
}

fn norm_type(dt: &mut DataType) {
    match dt {
        DataType::Custom(name, _) => {
            let last = match name.0.last() {
                Some(ObjectNamePart::Identifier(i)) => i.value.to_lowercase(),
                _ => return,
            };
            *dt = match last.as_str() {
                "text" | "name" | "varchar" | "bpchar" => DataType::Text,
                "int2" => DataType::SmallInt(None),
                "int4" => DataType::Int(None),
                "int8" => DataType::BigInt(None),
                "bool" => DataType::Boolean,
                "float8" => DataType::DoublePrecision,
                _ => {
                    last_only(name);
                    return;
                }
            };
        }
        DataType::Array(ArrayElemTypeDef::SquareBracket(inner, _)) => norm_type(inner),
        _ => {}
    }
}

fn parse_expr(text: &str) -> Option<Expr> {
    Parser::new(&PostgreSqlDialect {})
        .try_with_sql(text)
        .ok()?
        .parse_expr()
        .ok()
}

fn parse_from(text: &str) -> Option<TableFactor> {
    match Parser::parse_sql(&PostgreSqlDialect {}, text).ok()?.pop()? {
        Sql::Query(q) => match *q.body {
            SetExpr::Select(s) => s.from.into_iter().next().map(|f| f.relation),
            _ => None,
        },
        _ => None,
    }
}

const AGGS: [&str; 7] = [
    "count(",
    "sum(",
    "min(",
    "max(",
    "avg(",
    "string_agg(",
    "array_agg(",
];

/// Apply `wrap` to the single output expression of a plain SELECT.
fn wrap_single_projection(q: &mut Query, wrap: &str) -> bool {
    let SetExpr::Select(sel) = &mut *q.body else {
        return false;
    };
    if sel.projection.len() != 1 {
        return false;
    }
    let slot = match &mut sel.projection[0] {
        SelectItem::UnnamedExpr(e) => e,
        SelectItem::ExprWithAlias { expr, .. } => expr,
        _ => return false,
    };
    let text = slot.to_string();
    if AGGS.iter().any(|a| text.to_lowercase().contains(a)) {
        return false;
    }
    match parse_expr(&format!("{wrap}({text})")) {
        Some(e) => {
            *slot = e;
            true
        }
        None => false,
    }
}

struct Quals(Vec<String>);

impl VisitorMut for Quals {
    type Break = ();
    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Expr::CompoundIdentifier(p) = e {
            self.0.push(p[0].value.clone());
        }
        ControlFlow::Continue(())
    }
}

fn conjuncts(e: &Expr, out: &mut Vec<Expr>) {
    if let Expr::BinaryOp {
        left,
        op: BinaryOperator::And,
        right,
    } = e
    {
        conjuncts(left, out);
        conjuncts(right, out);
    } else {
        out.push(e.clone());
    }
}

/// The name a table factor goes by in its select: its alias, else the last part of its name.
fn factor_names(t: &TableFactor, out: &mut Vec<String>) {
    match t {
        TableFactor::Table { name, alias, .. } => out.push(alias.as_ref().map_or_else(
            || name.0.last().map(|p| p.to_string()).unwrap_or_default(),
            |a| a.name.value.clone(),
        )),
        TableFactor::NestedJoin {
            table_with_joins,
            alias: None,
        } => {
            factor_names(&table_with_joins.relation, out);
            for j in &table_with_joins.joins {
                factor_names(&j.relation, out);
            }
        }
        TableFactor::Derived { alias, .. }
        | TableFactor::NestedJoin { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::TableFunction { alias, .. }
        | TableFactor::UNNEST { alias, .. } => {
            out.extend(alias.iter().map(|a| a.name.value.clone()))
        }
        _ => {}
    }
}

fn inner_aliases(sel: &Select) -> Vec<String> {
    let mut v = vec![];
    for f in &sel.from {
        factor_names(&f.relation, &mut v);
        for j in &f.joins {
            factor_names(&j.relation, &mut v);
        }
    }
    v
}

/// Whether every table a statement reads is a catalog table. Only then may a rewrite that can change
/// what a statement means run: those exist for the statements of client tools, which read the catalog.
/// A statement with a storage table, an unknown table or no table at all is not one of them.
struct CatalogOnly {
    ctes: Vec<String>,
    catalog: bool,
    storage: bool,
}

impl Visitor for CatalogOnly {
    type Break = ();
    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        if let Some(w) = &q.with {
            self.ctes.extend(
                w.cte_tables
                    .iter()
                    .map(|c| c.alias.name.value.to_lowercase()),
            );
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<()> {
        // A table function reads no table; a non-table factor has its tables visited on their own.
        let TableFactor::Table {
            name, args: None, ..
        } = t
        else {
            return ControlFlow::Continue(());
        };
        let part = |i: usize| match name.0.get(i) {
            Some(ObjectNamePart::Identifier(i)) => i.value.to_lowercase(),
            _ => String::new(),
        };
        let last = name.0.len().wrapping_sub(1);
        let is_catalog = match name.0.len() {
            1 => part(0).starts_with("pg_"),
            n if n >= 2 => ["pg_catalog", "information_schema"].contains(&part(last - 1).as_str()),
            _ => false,
        };
        if is_catalog {
            self.catalog = true;
        } else if !(name.0.len() == 1 && self.ctes.contains(&part(0))) {
            self.storage = true;
        }
        ControlFlow::Continue(())
    }
}

fn reads_only_catalog(s: &Sql) -> bool {
    let mut v = CatalogOnly {
        ctes: vec![],
        catalog: false,
        storage: false,
    };
    let _ = ast::Visit::visit(s, &mut v);
    v.catalog && !v.storage
}

/// Whether an expression holds a subquery.
struct HasQuery;

impl Visitor for HasQuery {
    type Break = ();
    fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        ControlFlow::Break(())
    }
}

/// Conditions of a scalar subquery that mention only outer tables are moved out as `CASE WHEN cond THEN (subquery) END`,
/// because the engine can only decorrelate equalities between inner and outer columns.
fn hoist_outer_conditions(q: &mut Query) -> Option<Expr> {
    let SetExpr::Select(sel) = &mut *q.body else {
        return None;
    };
    // An aggregate over no rows is a value (`count` is 0), a `CASE` without a match is NULL.
    if sel
        .projection
        .iter()
        .any(|i| i.to_string().to_lowercase().contains("count("))
    {
        return None;
    }
    let inner = inner_aliases(sel);
    let sel_expr = sel.selection.take()?;
    let mut all = vec![];
    conjuncts(&sel_expr, &mut all);
    let (mut outer, mut keep) = (vec![], vec![]);
    for c in all {
        let mut quals = Quals(vec![]);
        let _ = c.clone().visit(&mut quals);
        if !quals.0.is_empty() && quals.0.iter().all(|q| !inner.contains(q)) {
            outer.push(c)
        } else {
            keep.push(c)
        }
    }
    let join = |v: Vec<Expr>| {
        v.iter()
            .map(|e| format!("({e})"))
            .collect::<Vec<_>>()
            .join(" AND ")
    };
    sel.selection = if keep.is_empty() {
        None
    } else {
        parse_expr(&join(keep))
    };
    if outer.is_empty() {
        None
    } else {
        parse_expr(&join(outer))
    }
}

/// The oid of a catalog table, as `pg_class` of the real server has it; `None` for any other name.
fn catalog_oid(name: &str) -> Option<i64> {
    match name.trim_start_matches("pg_catalog.") {
        "pg_class" => Some(1259),
        "pg_namespace" => Some(2615),
        "pg_constraint" => Some(2606),
        "pg_type" => Some(1247),
        "pg_attribute" => Some(1249),
        "pg_proc" => Some(1255),
        "pg_database" => Some(1262),
        "pg_index" => Some(2610),
        "pg_description" => Some(2609),
        n => n.parse().ok(),
    }
}

/// `'name'::regclass` gives the oid of the table: a constant for a catalog table or a number, else the
/// `regclass_oid` function, which knows the tables of the statement and fails for an unknown name.
fn regclass_expr(name: &str) -> Option<Expr> {
    if let Some(oid) = catalog_oid(name) {
        return parse_expr(&oid.to_string());
    }
    let name = name.trim();
    let name = match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(quoted) => quoted.to_string(),
        None => name.to_lowercase(),
    };
    let name = name.strip_prefix("public.").unwrap_or(&name);
    parse_expr(&format!("regclass_oid('{}')", name.replace('\'', "''")))
}

fn is_regclass(dt: &DataType) -> bool {
    matches!(dt, DataType::Regclass)
        || matches!(dt, DataType::Custom(n, _) if n.to_string().to_lowercase().ends_with("regclass"))
}

struct Pg {
    /// The statement reads catalog tables only: see [`CatalogOnly`].
    catalog: bool,
}

impl VisitorMut for Pg {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        match e {
            Expr::Function(f) => {
                last_only(&mut f.name);
                // ARRAY(SELECT x ...) -> (SELECT array_agg(x) ...)
                if self.catalog
                    && f.name.to_string().eq_ignore_ascii_case("array")
                    && let FunctionArguments::Subquery(q) = &mut f.args
                    && q.limit_clause.is_none()
                    && q.fetch.is_none()
                {
                    let mut q = q.clone();
                    q.order_by = None;
                    if wrap_single_projection(&mut q, "array_agg") {
                        *e = Expr::Subquery(q);
                    }
                }
            }
            Expr::Subquery(q) if self.catalog => {
                // A scalar subquery must be provably one row for the engine: aggregate the single output.
                wrap_single_projection(q, "min");
                if let Some(cond) = hoist_outer_conditions(q)
                    && let Some(new) = parse_expr(&format!("CASE WHEN {cond} THEN ({q}) END"))
                {
                    *e = new;
                }
            }
            Expr::Collate { expr, .. } if self.catalog => {
                let inner = std::mem::replace(&mut **expr, Expr::Identifier(Ident::new("x")));
                *e = inner;
            }
            Expr::Cast {
                expr, data_type, ..
            } => {
                if is_regclass(data_type)
                    && let Expr::Value(v) = &**expr
                    && let Some(name) = v.value.clone().into_string()
                    && let Some(lit) = regclass_expr(&name)
                {
                    **expr = lit;
                }
                norm_type(data_type)
            }
            Expr::BinaryOp { op, .. } => {
                if let BinaryOperator::PGCustomBinaryOperator(parts) = op {
                    let last = parts.last().cloned().unwrap_or_default();
                    *op = match last.as_str() {
                        "~" => BinaryOperator::PGRegexMatch,
                        "~*" => BinaryOperator::PGRegexIMatch,
                        "!~" => BinaryOperator::PGRegexNotMatch,
                        "!~*" => BinaryOperator::PGRegexNotIMatch,
                        "=" => BinaryOperator::Eq,
                        "<>" => BinaryOperator::NotEq,
                        _ => return ControlFlow::Continue(()),
                    };
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<()> {
        let TableFactor::Table {
            name,
            args: Some(args),
            alias,
            ..
        } = t
        else {
            return ControlFlow::Continue(());
        };
        last_only(name);
        let fname = name.to_string().to_lowercase();
        if ["pg_get_keywords"].contains(&fname.as_str()) {
            return ControlFlow::Continue(());
        }
        let call = format!(
            "{fname}({})",
            args.args
                .iter()
                .map(|a| a.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );
        let alias_name = alias.as_ref().map_or(fname.clone(), |a| a.name.to_string());
        let has_cols = alias.as_ref().is_some_and(|a| !a.columns.is_empty());
        let text = if fname == "generate_series" || fname == "range" {
            if has_cols {
                return ControlFlow::Continue(());
            }
            // PostgreSQL names the single output column after the alias.
            format!("SELECT * FROM {call} AS {alias_name}({alias_name})")
        } else {
            // A scalar function used as a table: one row, one column named after the alias.
            format!("SELECT * FROM (SELECT {call} AS {alias_name}) AS {alias_name}")
        };
        if let Some(new) = parse_from(&text) {
            *t = new;
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        if self.catalog {
            hide_order_subqueries(q);
        }
        fix_set_expr(&mut q.body);
        ControlFlow::Continue(())
    }
}

/// `SELECT x.oid, x.*` and `SELECT NULL, NULL` are legal in PostgreSQL (duplicate output names); the engine wants unique names.
fn hide_order_subqueries(q: &mut Query) {
    let (SetExpr::Select(sel), Some(ob)) = (&mut *q.body, &mut q.order_by) else {
        return;
    };
    let OrderByKind::Expressions(list) = &mut ob.kind else {
        return;
    };
    for (i, o) in list.iter_mut().enumerate() {
        if ast::Visit::visit(&o.expr, &mut HasQuery).is_break() {
            let alias = internal("", format!("ord{i}"));
            let expr = std::mem::replace(&mut o.expr, Expr::Identifier(alias.clone()));
            sel.projection
                .push(SelectItem::ExprWithAlias { expr, alias });
        }
    }
}

fn fix_set_expr(body: &mut SetExpr) {
    match body {
        SetExpr::Select(sel) => {
            let quals: Vec<String> = sel
                .projection
                .iter()
                .filter_map(|i| match i {
                    SelectItem::QualifiedWildcard(
                        SelectItemQualifiedWildcardKind::ObjectName(n),
                        _,
                    ) => Some(n.to_string()),
                    _ => None,
                })
                .collect();
            let mut seen: Vec<String> = vec![];
            for (idx, item) in sel.projection.iter_mut().enumerate() {
                if let SelectItem::UnnamedExpr(expr) = item {
                    if let Expr::CompoundIdentifier(parts) = expr
                        && parts.len() == 2
                        && quals.contains(&parts[0].value)
                    {
                        let alias = internal(&parts[1].value, "dup");
                        let expr = expr.clone();
                        *item = SelectItem::ExprWithAlias { expr, alias };
                        continue;
                    }
                    let key = expr.to_string();
                    if seen.contains(&key) {
                        let alias = internal(&shown_name(expr), idx);
                        let expr = expr.clone();
                        *item = SelectItem::ExprWithAlias { expr, alias };
                    } else {
                        seen.push(key);
                    }
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            fix_set_expr(left);
            fix_set_expr(right);
        }
        _ => {}
    }
}

/// Rewrite client-specific syntax in place.
pub(crate) fn statement(stmt: &mut Statement) {
    match stmt {
        Statement::Statement(s) => {
            let catalog = reads_only_catalog(s);
            let _ = s.visit(&mut Pg { catalog });
            if let Sql::Query(q) = &mut **s {
                name_outputs(&mut q.body);
            }
        }
        Statement::Explain(e) => statement(&mut e.statement),
        _ => {}
    }
}

/// The name PostgreSQL gives an unnamed output: `?column?` for a constant or an operator, the function
/// name for a function call (`count` for `count(*)`).
fn pg_name(e: &Expr) -> Option<String> {
    match e {
        Expr::Value(_) | Expr::UnaryOp { .. } | Expr::BinaryOp { .. } | Expr::Nested(_) => {
            Some("?column?".into())
        }
        Expr::Function(f) => match f.name.0.as_slice() {
            [ObjectNamePart::Identifier(i)] => Some(i.value.to_lowercase()),
            _ => None,
        },
        _ => None,
    }
}

/// The name of an output that has none of its own: a column keeps its name, else as [`pg_name`].
fn shown_name(e: &Expr) -> String {
    match e {
        Expr::Identifier(i) => i.value.clone(),
        Expr::CompoundIdentifier(p) => p.last().map(|i| i.value.clone()).unwrap_or_default(),
        _ => pg_name(e).unwrap_or_else(|| "?column?".into()),
    }
}

fn name_outputs(body: &mut SetExpr) {
    match body {
        SetExpr::Select(sel) => {
            // Wildcards expand to names we do not know here, so they always get the unique form.
            let wild = sel.projection.iter().any(|i| {
                matches!(
                    i,
                    SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
                )
            });
            let mut taken: Vec<String> = sel
                .projection
                .iter()
                .filter_map(|i| match i {
                    SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
                    SelectItem::UnnamedExpr(Expr::Identifier(i)) => Some(i.value.clone()),
                    SelectItem::UnnamedExpr(Expr::CompoundIdentifier(p)) => {
                        p.last().map(|i| i.value.clone())
                    }
                    _ => None,
                })
                .collect();
            for (idx, item) in sel.projection.iter_mut().enumerate() {
                let SelectItem::UnnamedExpr(expr) = item else {
                    continue;
                };
                let Some(name) = pg_name(expr) else { continue };
                let alias = if wild || taken.contains(&name) {
                    internal(&name, idx)
                } else {
                    taken.push(name.clone());
                    Ident::with_quote('"', name)
                };
                let expr = expr.clone();
                *item = SelectItem::ExprWithAlias { expr, alias };
            }
        }
        SetExpr::SetOperation { left, .. } => name_outputs(left),
        _ => {}
    }
}
