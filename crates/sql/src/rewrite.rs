//! Statement rewrites applied to the parsed statement before planning, and wire-level statement classes.

use std::ops::ControlFlow;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    ArrayElemTypeDef, BinaryOperator, DataType, Expr, FunctionArguments, Ident, ObjectName,
    ObjectNamePart, OrderByKind, Query, Select, SelectItem, SelectItemQualifiedWildcardKind,
    SetExpr, Statement as Sql, TableFactor, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;

/// What the wire layer answers itself without asking the engine.
#[derive(Debug, PartialEq, Eq)]
pub enum Control {
    /// Comment-only or empty text: EmptyQueryResponse.
    Empty,
    /// `SET ...`, `RESET`, `DISCARD`: acknowledged, no effect.
    Set,
    /// `BEGIN` / `START TRANSACTION`.
    Begin,
    /// `COMMIT` / `END`.
    Commit,
    /// `ROLLBACK`.
    Rollback,
}

/// Classify statements that never reach the engine.
pub fn control(sql: &str) -> Option<Control> {
    let stmts = Parser::parse_sql(&PostgreSqlDialect {}, sql).ok()?;
    match stmts.as_slice() {
        [] => Some(Control::Empty),
        [Sql::Set(_)] | [Sql::Reset(_)] | [Sql::Discard { .. }] => Some(Control::Set),
        [Sql::StartTransaction { .. }] => Some(Control::Begin),
        [Sql::Commit { .. }] => Some(Control::Commit),
        [Sql::Rollback { .. }] => Some(Control::Rollback),
        _ => None,
    }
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

fn inner_aliases(sel: &Select) -> Vec<String> {
    let mut v = vec![];
    for f in &sel.from {
        for t in std::iter::once(&f.relation).chain(f.joins.iter().map(|j| &j.relation)) {
            if let TableFactor::Table { name, alias, .. } = t {
                v.push(alias.as_ref().map_or_else(
                    || name.0.last().map(|p| p.to_string()).unwrap_or_default(),
                    |a| a.name.value.clone(),
                ));
            }
        }
    }
    v
}

/// Conditions of a scalar subquery that mention only outer tables are moved out as `CASE WHEN cond THEN (subquery) END`,
/// because the engine can only decorrelate equalities between inner and outer columns.
fn hoist_outer_conditions(q: &mut Query) -> Option<Expr> {
    let SetExpr::Select(sel) = &mut *q.body else {
        return None;
    };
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

fn regclass_oid(name: &str) -> i64 {
    match name.trim_start_matches("pg_catalog.") {
        "pg_class" => 1259,
        "pg_namespace" => 2615,
        "pg_constraint" => 2606,
        "pg_type" => 1247,
        "pg_attribute" => 1249,
        "pg_proc" => 1255,
        "pg_database" => 1262,
        "pg_index" => 2610,
        "pg_description" => 2609,
        n => n.parse().unwrap_or(0),
    }
}

fn is_regclass(dt: &DataType) -> bool {
    matches!(dt, DataType::Regclass)
        || matches!(dt, DataType::Custom(n, _) if n.to_string().to_lowercase().ends_with("regclass"))
}

/// Text-level replacements for statements the engine cannot express (correlated lateral functions, correlated
/// non-equality subqueries). Keyed on psql 17 text; every other statement passes through unchanged.
pub fn text(sql: &str) -> String {
    let t = sql.trim_start();
    // SHOW <setting> for the settings clients ask about: served by current_setting().
    let words: Vec<&str> = t.trim_end_matches(';').split_whitespace().collect();
    if let [show, name] = words.as_slice()
        && show.eq_ignore_ascii_case("show")
        && !["all", "tables", "columns"].contains(&name.to_lowercase().as_str())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return format!("SELECT current_setting('{name}') AS {name}");
    }
    let oid_of = |marker: &str| {
        t.split(marker).nth(1).map(|r| {
            r.trim_start_matches(|c| c == '\'' || c == ' ')
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
        })
    };
    if t.starts_with("SELECT pol.polname") {
        let oid = oid_of("pol.polrelid =").unwrap_or_default();
        return format!(
            "SELECT polname, polpermissive, NULL AS roles, NULL AS qual, NULL AS check_expr, 'SELECT' AS cmd FROM pg_catalog.pg_policy WHERE polrelid = {oid}"
        );
    }
    if t.starts_with("SELECT pubname") {
        return "SELECT pubname, NULL AS a, NULL AS b FROM pg_catalog.pg_publication WHERE false"
            .to_string();
    }
    let mut out = sql.to_string();
    if let (Some(a), Some(b)) = (
        out.find("(SELECT c.collname FROM pg_catalog.pg_collation c"),
        out.find(") AS attcollation"),
    ) {
        out.replace_range(a..b + 1, "NULL");
    }
    out.replace(
        " || array(select 'toast.' || x from pg_catalog.unnest(tc.reloptions) x)",
        "",
    )
}

struct Pg;

impl VisitorMut for Pg {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        match e {
            Expr::Function(f) => {
                last_only(&mut f.name);
                // ARRAY(SELECT x ...) -> (SELECT array_agg(x) ...)
                if f.name.to_string().eq_ignore_ascii_case("array")
                    && let FunctionArguments::Subquery(q) = &mut f.args
                {
                    let mut q = q.clone();
                    q.order_by = None;
                    if wrap_single_projection(&mut q, "array_agg") {
                        *e = Expr::Subquery(q);
                    }
                }
            }
            Expr::Subquery(q) => {
                // A scalar subquery must be provably one row for the engine: aggregate the single output.
                wrap_single_projection(q, "min");
                if let Some(cond) = hoist_outer_conditions(q)
                    && let Some(new) = parse_expr(&format!("CASE WHEN {cond} THEN ({q}) END"))
                {
                    *e = new;
                }
            }
            Expr::Collate { expr, .. } => {
                let inner = std::mem::replace(&mut **expr, Expr::Identifier(Ident::new("x")));
                *e = inner;
            }
            Expr::Cast {
                expr, data_type, ..
            } => {
                if is_regclass(data_type)
                    && let Expr::Value(v) = &**expr
                    && let Some(name) = v.value.clone().into_string()
                {
                    if let Some(lit) = parse_expr(&regclass_oid(&name).to_string()) {
                        **expr = lit;
                    }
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
        hide_order_subqueries(q);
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
        if o.expr.to_string().to_lowercase().contains("select") {
            let alias = Ident::new(format!("__ord{i}"));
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
                        let mut alias = parts[1].clone();
                        alias.value = format!("{}_dup", alias.value);
                        let expr = expr.clone();
                        *item = SelectItem::ExprWithAlias { expr, alias };
                        continue;
                    }
                    let key = expr.to_string();
                    if seen.contains(&key) {
                        let alias = Ident::with_quote('"', format!("?column?{idx}"));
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
pub fn statement(stmt: &mut Statement) {
    match stmt {
        Statement::Statement(s) => {
            let _ = s.visit(&mut Pg);
        }
        Statement::Explain(e) => statement(&mut e.statement),
        _ => {}
    }
}
