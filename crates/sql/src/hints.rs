//! Scan hints derived from the filters the SQL library hands to a scan.
//!
//! A hint only ever widens: a row the filter accepts is never outside the hinted range, and a filter that
//! is not understood gives no hint. Strict bounds become inclusive (`< x` hints up to `x`, `> x` from `x`).

use arrow_schema::{Schema, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Between, Expr, Operator};

use crate::table::TableHints;

/// What was found in the filters of one scan.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Extracted {
    /// Inclusive nanoseconds.
    pub time: Option<(i64, i64)>,
    /// Key column and the text it equals.
    pub equals: Vec<(usize, String)>,
}

/// Derive the hints from `filters` (each of which must hold) for a table with `schema` and `hints`.
pub(crate) fn extract(filters: &[Expr], schema: &Schema, hints: &TableHints) -> Extracted {
    let mut out = Extracted::default();
    for f in filters {
        visit(f, schema, hints, &mut out);
    }
    out
}

fn visit(e: &Expr, schema: &Schema, hints: &TableHints, out: &mut Extracted) {
    match e {
        Expr::BinaryExpr(b) if b.op == Operator::And => {
            visit(&b.left, schema, hints, out);
            visit(&b.right, schema, hints, out);
        }
        Expr::BinaryExpr(b) => {
            let (col, op, lit) =
                if let (Some(c), Some(l)) = (column(&b.left, schema), literal(&b.right)) {
                    (c, b.op, l)
                } else if let (Some(c), Some(l)) = (column(&b.right, schema), literal(&b.left)) {
                    (c, flip(b.op), l)
                } else {
                    return;
                };
            if let Some(unit) = time_unit(hints, col) {
                let Some(ns) = to_nanos(&lit, unit) else {
                    return;
                };
                let range = match op {
                    Operator::Eq => (ns, ns),
                    Operator::Lt | Operator::LtEq => (i64::MIN, ns),
                    Operator::Gt | Operator::GtEq => (ns, i64::MAX),
                    _ => return,
                };
                intersect(out, range);
            } else if op == Operator::Eq
                && hints.keys.contains(&col)
                && let Some(s) = text(&lit)
            {
                out.equals.push((col, s));
            }
        }
        Expr::Between(Between {
            expr,
            negated: false,
            low,
            high,
        }) => {
            let Some(col) = column(expr, schema) else {
                return;
            };
            let Some(unit) = time_unit(hints, col) else {
                return;
            };
            let (Some(lo), Some(hi)) = (literal(low), literal(high)) else {
                return;
            };
            if let (Some(lo), Some(hi)) = (to_nanos(&lo, unit), to_nanos(&hi, unit)) {
                intersect(out, (lo, hi));
            }
        }
        // OR, NOT, comparisons between columns, functions, anything else: no hint.
        _ => {}
    }
}

fn intersect(out: &mut Extracted, (lo, hi): (i64, i64)) {
    out.time = Some(match out.time {
        None => (lo, hi),
        Some((a, b)) => (a.max(lo), b.min(hi)),
    });
}

fn flip(op: Operator) -> Operator {
    match op {
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        o => o,
    }
}

fn column(e: &Expr, schema: &Schema) -> Option<usize> {
    match e {
        Expr::Column(c) => schema.index_of(&c.name).ok(),
        _ => None,
    }
}

/// A constant: a literal, or a cast of one (a text literal compared with a timestamp column arrives as
/// `CAST('...' AS TIMESTAMP)` unless the optimizer has folded it already).
fn literal(e: &Expr) -> Option<ScalarValue> {
    match e {
        Expr::Literal(v, _) => Some(v.clone()),
        Expr::Cast(c) => match c.expr.as_ref() {
            Expr::Literal(v, _) => v.cast_to(c.field.data_type()).ok(),
            _ => None,
        },
        _ => None,
    }
}

fn time_unit(hints: &TableHints, col: usize) -> Option<TimeUnit> {
    hints.time.iter().find(|t| t.column == col).map(|t| t.unit)
}

fn nanos_per(unit: &TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

/// Saturating: an overflow only moves a bound outward, where no row can be.
fn to_nanos(v: &ScalarValue, column_unit: TimeUnit) -> Option<i64> {
    let (n, unit) = match v {
        ScalarValue::Int64(Some(n)) => (*n, column_unit),
        ScalarValue::TimestampSecond(Some(n), _) => (*n, TimeUnit::Second),
        ScalarValue::TimestampMillisecond(Some(n), _) => (*n, TimeUnit::Millisecond),
        ScalarValue::TimestampMicrosecond(Some(n), _) => (*n, TimeUnit::Microsecond),
        ScalarValue::TimestampNanosecond(Some(n), _) => (*n, TimeUnit::Nanosecond),
        _ => return None,
    };
    Some(n.saturating_mul(nanos_per(&unit)))
}

fn text(v: &ScalarValue) -> Option<String> {
    match v {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.clone()),
        _ => None,
    }
}
