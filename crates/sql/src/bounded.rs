//! The registry of scalar functions of a session, with the built-in functions whose result size or
//! running time the library does not bound.
//!
//! A few built-in functions build a value whose size is set by the value of an argument (`repeat`, `lpad`,
//! `generate_series`), or take time that grows faster than their input (`levenshtein`, `btrim` with a
//! character set). The library neither counts these values in the memory pool nor can stop a call that
//! has begun, so a statement could hold gigabytes or keep a thread for minutes inside one call. Each such
//! function is registered again under its own name, wrapped: before it runs, the wrapper computes the
//! size or the work the call would take from its arguments and refuses a call over the limit with
//! `ResourceLimit`, before anything is allocated. Functions that give access to types the tables never
//! produce (`arrow_cast` and its relatives) are not registered. The README lists them all.

use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::kernels::concat_elements::concat_elements_dyn;
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Documentation, Expr, Operator, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;

use crate::catalog;
use crate::{ErrorClass, Limits, SqlError};

/// The most bytes one call of a value-building function may build, when the memory limit of the
/// statement is larger. A lower memory limit lowers it.
pub(crate) const VALUE_BYTES: usize = 16 << 20;

/// The most work one call of a function that is slower than linear may do: comparisons of a pair of
/// characters. About 0.2 s in a debug build.
pub(crate) const WORK_STEPS: u128 = 16_000_000;

/// What a check measures against.
#[derive(Clone, Copy)]
enum Cap {
    /// Bytes of the value one call builds, against `VALUE_BYTES` and the memory limit.
    Value,
    /// Steps one call takes, against `WORK_STEPS`.
    Work,
}

type Check = fn(&[ColumnarValue], usize) -> Result<(Cap, &'static str, u128)>;

/// Every function that is wrapped, with what is measured. Names here are the names of the registry.
const CHECKS: &[(&str, Check)] = &[
    ("repeat", repeat),
    ("lpad", pad),
    ("rpad", pad),
    ("array_repeat", array_repeat),
    ("array_resize", array_resize),
    ("range", series),
    ("generate_series", series),
    ("replace", replace),
    ("regexp_replace", regexp_replace),
    ("array_to_string", array_to_string),
    ("concat_ws", concat_ws),
    ("array_replace", array_replace),
    ("array_replace_n", array_replace),
    ("array_replace_all", array_replace),
    ("concat", joined),
    ("array_concat", joined),
    ("array_append", joined),
    ("array_prepend", joined),
    ("levenshtein", levenshtein),
    ("btrim", trim),
    ("ltrim", trim),
    ("rtrim", trim),
];

/// Functions that are not registered: they reach types the tables never produce (large strings and
/// lists, views) and so every value that is built from them is unbounded for the checks above.
pub(crate) const ABSENT: &[&str] = &[
    "arrow_cast",
    "arrow_try_cast",
    "cast_to_type",
    "try_cast_to_type",
];

/// The name of every scalar and higher-order function a statement can call (aliases included), sorted.
/// A test compares it with the list of functions that were classified, so a library upgrade cannot add an
/// unbounded builder without that test failing.
#[doc(hidden)]
pub fn registered_functions() -> Vec<String> {
    let ctx = crate::engine::session(&Limits::default()).expect("session");
    catalog::install(&ctx, &[], Arc::new(AtomicUsize::new(0)), 0);
    let state = ctx.state();
    let mut names: Vec<String> = state
        .scalar_functions()
        .keys()
        .chain(state.higher_order_functions().keys())
        .cloned()
        .collect();
    names.sort();
    names.dedup();
    names
}

/// The planners that write an operator as a function call (their debug names, in order). A planner can
/// write it as a call of a library function that builds a value, bypassing the registry: a test compares
/// this list with the planners it has looked at.
#[doc(hidden)]
pub fn expression_planners() -> Vec<String> {
    let ctx = crate::engine::session(&Limits::default()).expect("session");
    let state = ctx.state();
    state
        .expr_planners()
        .iter()
        .map(|p| format!("{p:?}"))
        .collect()
}

/// The functions whose results or running time are bounded, and the ones that are not registered.
#[doc(hidden)]
pub fn bounded_functions() -> (Vec<&'static str>, Vec<&'static str>) {
    (CHECKS.iter().map(|(n, _)| *n).collect(), ABSENT.to_vec())
}

/// Wrap the functions of [`CHECKS`] and drop the ones of [`ABSENT`] on a session with the memory limit
/// `memory_bytes`.
pub(crate) fn install(ctx: &SessionContext, memory_bytes: usize) {
    let value_cap = VALUE_BYTES.min(memory_bytes) as u128;
    let mut wrapped = vec![];
    for (name, check) in CHECKS {
        let Some(inner) = ctx.state().scalar_functions().get(*name).cloned() else {
            continue;
        };
        ctx.register_udf(ScalarUDF::new_from_impl(Guard {
            inner: inner.inner().clone(),
            check: *check,
            value_cap,
        }));
        wrapped.extend(ctx.state().scalar_functions().get(*name).cloned());
    }
    for name in ABSENT {
        ctx.deregister_udf(name);
    }
    let concat = Arc::new(ScalarUDF::new_from_impl(Guard {
        inner: Arc::new(Concat(Signature::user_defined(Volatility::Immutable))),
        check: joined,
        value_cap,
    }));
    let _ = ctx
        .state_ref()
        .write()
        .register_function_rewrite(Arc::new(Capped { concat, wrapped }));
}

/// Puts every `||` and every call of a wrapped function through its capped form before the plan is
/// typed and optimized (so constant folding is capped too). `||` is an operator, which the library
/// computes outside any function, and its planner writes `||` of lists as calls of its own
/// `array_concat`, `array_append` and `array_prepend`, not of the ones the session registers.
#[derive(Debug)]
struct Capped {
    concat: Arc<ScalarUDF>,
    wrapped: Vec<Arc<ScalarUDF>>,
}

impl FunctionRewrite for Capped {
    fn name(&self) -> &str {
        "capped values"
    }

    fn rewrite(&self, expr: Expr, _: &DFSchema, _: &ConfigOptions) -> Result<Transformed<Expr>> {
        Ok(match expr {
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::StringConcat,
                right,
            }) => Transformed::yes(self.concat.call(vec![*left, *right])),
            Expr::ScalarFunction(mut f) => {
                match self.wrapped.iter().find(|w| w.name() == f.func.name()) {
                    Some(w) if !Arc::ptr_eq(w, &f.func) => {
                        f.func = w.clone();
                        Transformed::yes(Expr::ScalarFunction(f))
                    }
                    _ => Transformed::no(Expr::ScalarFunction(f)),
                }
            }
            e => Transformed::no(e),
        })
    }
}

/// The library's `||` of texts and bytes as a function: the operand types, the result type and the
/// kernel are the operator's own, and its output is named as the operator's.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Concat(Signature);

impl ScalarUDFImpl for Concat {
    fn name(&self) -> &str {
        "||"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn coerce_types(&self, t: &[DataType]) -> Result<Vec<DataType>> {
        let (l, r) =
            BinaryTypeCoercer::new(&t[0], &Operator::StringConcat, &t[1]).get_input_types()?;
        Ok(vec![l, r])
    }

    fn return_type(&self, t: &[DataType]) -> Result<DataType> {
        BinaryTypeCoercer::new(&t[0], &Operator::StringConcat, &t[1]).get_result_type()
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let t: Vec<DataType> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&t)?,
            nullable,
        )))
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        Ok(format!(
            "{} || {}",
            args[0].schema_name(),
            args[1].schema_name()
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let a = ColumnarValue::values_to_arrays(&args.args)?;
        let out = concat_elements_dyn(a[0].as_ref(), a[1].as_ref())?;
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?)
        } else {
            ColumnarValue::Array(out)
        })
    }
}

/// A built-in function that checks its arguments first.
struct Guard {
    inner: Arc<dyn ScalarUDFImpl>,
    check: Check,
    value_cap: u128,
}

impl std::fmt::Debug for Guard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Guard({})", self.inner.name())
    }
}

impl PartialEq for Guard {
    fn eq(&self, o: &Self) -> bool {
        self.inner.name() == o.inner.name() && self.value_cap == o.value_cap
    }
}
impl Eq for Guard {}
impl Hash for Guard {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.inner.name().hash(h);
        self.value_cap.hash(h);
    }
}

impl ScalarUDFImpl for Guard {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.inner.schema_name(args)
    }

    fn is_strict(&self) -> bool {
        self.inner.is_strict()
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (cap, what, size) = (self.check)(&args.args, args.number_rows)?;
        let limit = match cap {
            Cap::Value => self.value_cap,
            Cap::Work => WORK_STEPS,
        };
        if size > limit {
            let (name, unit) = match cap {
                Cap::Value => ("a value", "bytes"),
                Cap::Work => ("work", "steps"),
            };
            return Err(DataFusionError::External(Box::new(SqlError::new(
                ErrorClass::ResourceLimit,
                format!(
                    "{what} would take {name} of {} {unit}, over the limit of {limit} {unit}",
                    size.min(u64::MAX as u128)
                ),
            ))));
        }
        self.inner.invoke_with_args(args)
    }
}

// ---- measures of the arguments of one call ----

/// A number for each row of a call: an argument that is one value for all rows is not expanded (it could
/// be a large string).
enum Per {
    One(u128),
    Many(Vec<u128>),
}

impl Per {
    fn at(&self, i: usize) -> u128 {
        match self {
            Per::One(v) => *v,
            Per::Many(v) => v.get(i).copied().unwrap_or(0),
        }
    }
}

/// A number that cannot be told or is out of range counts as this: over every limit.
const HUGE: u128 = 1 << 100;

/// The value of a numeric argument, 0 for NULL and below 0.
fn ints(a: &ColumnarValue) -> Per {
    match a {
        ColumnarValue::Scalar(s) => Per::One(match s.cast_to(&DataType::Int64) {
            Ok(ScalarValue::Int64(v)) => v.map_or(0, |v| v.max(0) as u128),
            Ok(_) => 0,
            Err(_) => HUGE,
        }),
        ColumnarValue::Array(arr) => {
            let strict = CastOptions {
                safe: false,
                ..Default::default()
            };
            match cast_with_options(arr, &DataType::Int64, &strict) {
                Ok(x) => Per::Many(
                    x.as_primitive::<Int64Type>()
                        .iter()
                        .map(|v| v.map_or(0, |v| v.max(0) as u128))
                        .collect(),
                ),
                Err(_) => Per::One(HUGE),
            }
        }
    }
}

/// The bytes of each value: the length of a text, the size of the elements of a list, the width of a
/// number.
fn bytes(a: &ColumnarValue) -> Per {
    match a {
        ColumnarValue::Scalar(ScalarValue::Utf8(v))
        | ColumnarValue::Scalar(ScalarValue::LargeUtf8(v))
        | ColumnarValue::Scalar(ScalarValue::Utf8View(v)) => {
            Per::One(v.as_ref().map_or(0, |s| s.len() as u128))
        }
        ColumnarValue::Scalar(s) => Per::One(
            s.to_array_of_size(1)
                .map_or(HUGE, |a| array_bytes(&a).first().copied().unwrap_or(0)),
        ),
        ColumnarValue::Array(arr) => Per::Many(array_bytes(arr)),
    }
}

fn array_bytes(arr: &ArrayRef) -> Vec<u128> {
    match arr.data_type() {
        DataType::Utf8 => arr
            .as_string::<i32>()
            .iter()
            .map(|v| v.map_or(0, |s| s.len() as u128))
            .collect(),
        DataType::LargeUtf8 => arr
            .as_string::<i64>()
            .iter()
            .map(|v| v.map_or(0, |s| s.len() as u128))
            .collect(),
        DataType::Utf8View => arr
            .as_string_view()
            .iter()
            .map(|v| v.map_or(0, |s| s.len() as u128))
            .collect(),
        DataType::Binary => arr
            .as_binary::<i32>()
            .iter()
            .map(|v| v.map_or(0, |s| s.len() as u128))
            .collect(),
        DataType::LargeBinary => arr
            .as_binary::<i64>()
            .iter()
            .map(|v| v.map_or(0, |s| s.len() as u128))
            .collect(),
        DataType::BinaryView => arr
            .as_binary_view()
            .iter()
            .map(|v| v.map_or(0, |s| s.len() as u128))
            .collect(),
        DataType::FixedSizeBinary(w) => vec![*w as u128; arr.len()],
        // The values a dictionary stands for, as the kernels unpack them.
        DataType::Dictionary(_, v) => cast_with_options(arr, v, &CastOptions::default())
            .map_or(vec![HUGE; arr.len()], |a| array_bytes(&a)),
        DataType::List(_) => {
            let l = arr.as_list::<i32>();
            (0..l.len())
                .map(|i| {
                    if l.is_null(i) {
                        0
                    } else {
                        array_bytes(&l.value(i)).iter().sum()
                    }
                })
                .collect()
        }
        DataType::LargeList(_) => {
            let l = arr.as_list::<i64>();
            (0..l.len())
                .map(|i| {
                    if l.is_null(i) {
                        0
                    } else {
                        array_bytes(&l.value(i)).iter().sum()
                    }
                })
                .collect()
        }
        t => vec![t.primitive_width().unwrap_or(16) as u128; arr.len()],
    }
}

/// The number of elements of each list.
fn elems(a: &ColumnarValue) -> Per {
    fn lens(arr: &ArrayRef) -> Vec<u128> {
        match arr.data_type() {
            DataType::List(_) => {
                let l = arr.as_list::<i32>();
                (0..l.len())
                    .map(|i| {
                        if l.is_null(i) {
                            0
                        } else {
                            l.value_length(i) as u128
                        }
                    })
                    .collect()
            }
            DataType::LargeList(_) => {
                let l = arr.as_list::<i64>();
                (0..l.len())
                    .map(|i| {
                        if l.is_null(i) {
                            0
                        } else {
                            l.value_length(i) as u128
                        }
                    })
                    .collect()
            }
            _ => vec![0; arr.len()],
        }
    }
    match a {
        ColumnarValue::Scalar(s) => Per::One(
            s.to_array_of_size(1)
                .map_or(HUGE, |a| lens(&a).first().copied().unwrap_or(0)),
        ),
        ColumnarValue::Array(arr) => Per::Many(lens(arr)),
    }
}

/// The sum of `f(row)` over the rows of the call.
fn total(rows: usize, f: impl Fn(usize) -> u128) -> u128 {
    (0..rows).fold(0u128, |t, i| t.saturating_add(f(i)))
}

fn value(what: &'static str, size: u128) -> Result<(Cap, &'static str, u128)> {
    Ok((Cap::Value, what, size))
}

// ---- value size set by the value of an argument ----

fn repeat(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let (s, k) = (bytes(&a[0]), ints(&a[1]));
    value("repeat", total(n, |i| s.at(i).saturating_mul(k.at(i))))
}

/// The padded length is in characters; a pad of multi-byte characters is up to 4 times as many bytes.
fn pad(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let k = ints(&a[1]);
    value("lpad or rpad", total(n, |i| k.at(i)))
}

fn array_repeat(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let (e, k) = (bytes(&a[0]), ints(&a[1]));
    value(
        "array_repeat",
        total(n, |i| e.at(i).max(8).saturating_mul(k.at(i))),
    )
}

fn array_resize(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let k = ints(&a[1]);
    let fill = a.get(2).map(bytes);
    value(
        "array_resize",
        total(n, |i| {
            let width = 8 + fill.as_ref().map_or(0, |f| f.at(i));
            k.at(i).saturating_mul(width)
        }),
    )
}

/// The list forms of `range` and `generate_series`: one 8-byte element for each step. The forms over
/// dates and timestamps are not available as functions (the table forms are).
fn series(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let integer = a.iter().all(|c| {
        matches!(
            c.data_type(),
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Null
        )
    });
    if !integer {
        return Err(DataFusionError::NotImplemented(
            "range and generate_series as a function over dates or timestamps; use them in FROM"
                .to_string(),
        ));
    }
    let num = |c: &ColumnarValue| -> Result<Vec<Option<i128>>> {
        let all = c.to_array(n)?;
        let all = cast_with_options(&all, &DataType::Int64, &CastOptions::default())?;
        Ok(all
            .as_primitive::<Int64Type>()
            .iter()
            .map(|v| v.map(i128::from))
            .collect())
    };
    let (start, stop) = if a.len() == 1 {
        (vec![Some(0); n], num(&a[0])?)
    } else {
        (num(&a[0])?, num(&a[1])?)
    };
    let step = if a.len() == 3 {
        Some(num(&a[2])?)
    } else {
        None
    };
    let size = total(n, |i| {
        let (Some(Some(s)), Some(Some(e))) = (start.get(i), stop.get(i)) else {
            return 0;
        };
        let by = step.as_ref().map_or(1, |v| v[i].unwrap_or(0));
        if by == 0 || (by > 0 && s > e) || (by < 0 && s < e) {
            return 0;
        }
        (((e - s).abs() / by.abs()) as u128 + 1).saturating_mul(8)
    });
    value("range or generate_series", size)
}

// ---- value size set by the length of an argument, multiplied ----

fn replace(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let (s, from, to) = (bytes(&a[0]), bytes(&a[1]), bytes(&a[2]));
    value(
        "replace",
        total(n, |i| {
            let (s, from, to) = (s.at(i), from.at(i), to.at(i));
            match s.checked_div(from) {
                None => (s + 1).saturating_mul(to).saturating_add(s),
                Some(matches) => matches.saturating_mul(to).max(s),
            }
        }),
    )
}

/// Every match is replaced when the flags may say so; a back reference copies up to the whole text.
fn regexp_replace(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let (s, to) = (bytes(&a[0]), bytes(&a[2]));
    let many = a.len() > 3;
    value(
        "regexp_replace",
        total(n, |i| {
            let (s, to) = (s.at(i), to.at(i));
            let matches = if many { s + 1 } else { 1 };
            matches
                .saturating_mul(to)
                .saturating_mul(2)
                .saturating_add(s)
        }),
    )
}

fn array_to_string(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let (list, count, delimiter) = (bytes(&a[0]), elems(&a[0]), bytes(&a[1]));
    let null = a.get(2).map(bytes);
    value(
        "array_to_string",
        total(n, |i| {
            let each = delimiter.at(i) + null.as_ref().map_or(0, |v| v.at(i));
            list.at(i).saturating_add(count.at(i).saturating_mul(each))
        }),
    )
}

fn concat_ws(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let all: Vec<Per> = a.iter().map(bytes).collect();
    value(
        "concat_ws",
        total(n, |i| {
            let separators = (all.len() as u128).saturating_sub(2);
            all[1..]
                .iter()
                .fold(all[0].at(i).saturating_mul(separators), |t, p| {
                    t.saturating_add(p.at(i))
                })
        }),
    )
}

/// `||`, `concat` and the list concatenations: the result holds each argument once. Arguments that are
/// all one value make one value.
fn joined(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let n = if a.iter().all(|c| matches!(c, ColumnarValue::Scalar(_))) {
        1
    } else {
        n
    };
    let all: Vec<Per> = a.iter().map(bytes).collect();
    value(
        "concatenation",
        total(n, |i| {
            all.iter().fold(0u128, |t, p| t.saturating_add(p.at(i)))
        }),
    )
}

/// A replacement is copied into every element that matches; the elements count as all matching.
fn array_replace(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let (list, count, to) = (bytes(&a[0]), elems(&a[0]), bytes(&a[2]));
    value(
        "array_replace",
        total(n, |i| {
            list.at(i)
                .saturating_add(count.at(i).saturating_mul(to.at(i).max(8)))
        }),
    )
}

// ---- time that grows faster than the input ----

fn levenshtein(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let (s, t) = (bytes(&a[0]), bytes(&a[1]));
    Ok((
        Cap::Work,
        "levenshtein",
        total(n, |i| s.at(i).saturating_mul(t.at(i))),
    ))
}

/// Trimming a set of characters looks up each character of the text in the set.
fn trim(a: &[ColumnarValue], n: usize) -> Result<(Cap, &'static str, u128)> {
    let Some(set) = a.get(1).map(bytes) else {
        return Ok((Cap::Work, "trim", 0));
    };
    let s = bytes(&a[0]);
    Ok((
        Cap::Work,
        "trim",
        total(n, |i| s.at(i).saturating_mul(set.at(i))),
    ))
}
