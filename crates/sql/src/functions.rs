//! SQL functions: `attr` and the `pg_catalog` functions clients call, with the type and setting tables
//! they share with the catalog.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, ListBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use serde_json::value::RawValue;

use crate::{ErrorClass, SqlError};

/// The server version this crate reports, and the one the recorded client statements were taken against.
/// `psql` picks its catalog queries by this value, so it is one constant.
pub const SERVER_VERSION: &str = "17.12";

/// `SERVER_VERSION` as `server_version_num`.
pub(crate) const SERVER_VERSION_NUM: &str = "170012";

/// Session settings clients read (`current_setting`, `pg_settings`); all fixed, `SET` changes nothing.
pub(crate) const SETTINGS: &[(&str, &str)] = &[
    ("search_path", "public"),
    ("standard_conforming_strings", "on"),
    ("server_version", SERVER_VERSION),
    ("server_version_num", SERVER_VERSION_NUM),
    ("TimeZone", "UTC"),
    ("client_encoding", "UTF8"),
    ("DateStyle", "ISO, MDY"),
    ("integer_datetimes", "on"),
];

/// A PostgreSQL type the catalog describes: the row of the real `pg_type` (PostgreSQL 17) in the columns
/// clients read. Not stored, because the same for all of them: `typtype` is `b`, `typisdefined` true,
/// `typdelim` `,`, `typrelid`, `typbasetype`, `typndims` 0, `typtypmod` -1, `typnotnull` false,
/// `typdefault` NULL, `typowner` 10, `typnamespace` 11; `typbyval` follows from the length.
pub(crate) struct PgType {
    pub oid: i64,
    pub name: &'static str,
    /// The name `format_type` and `information_schema.columns.data_type` print.
    pub sql_name: &'static str,
    pub len: i64,
    pub category: char,
    pub preferred: bool,
    /// For an array type, the element type.
    pub elem: i64,
    /// For an element type, the array type.
    pub array: i64,
    pub align: char,
    pub storage: char,
    pub collation: i64,
    /// The input, output, receive and send functions are this plus `in`, `out`, `recv`, `send`.
    pub funcs: &'static str,
}

impl PgType {
    pub fn by_val(&self) -> bool {
        (1..=8).contains(&self.len)
    }

    /// `typinput`, `typoutput`, `typreceive` or `typsend`, by its suffix. `aclitem` has no binary form.
    pub fn func(&self, suffix: &str) -> String {
        if self.funcs == "aclitem" && suffix.len() > 3 {
            return "-".into();
        }
        format!("{}{suffix}", self.funcs)
    }
}

#[allow(clippy::too_many_arguments)]
const fn ty(
    oid: i64,
    name: &'static str,
    sql_name: &'static str,
    len: i64,
    category: char,
    preferred: bool,
    elem: i64,
    array: i64,
    align: char,
    storage: char,
    collation: i64,
    funcs: &'static str,
) -> PgType {
    PgType {
        oid,
        name,
        sql_name,
        len,
        category,
        preferred,
        elem,
        array,
        align,
        storage,
        collation,
        funcs,
    }
}

/// Rows of `pg_type` of PostgreSQL 17.12, taken from a real server.
pub(crate) const TYPES: &[PgType] = &[
    ty(
        16, "bool", "boolean", 1, 'B', true, 0, 1000, 'c', 'p', 0, "bool",
    ),
    ty(
        17, "bytea", "bytea", -1, 'U', false, 0, 1001, 'i', 'x', 0, "bytea",
    ),
    ty(
        18, "char", "\"char\"", 1, 'Z', false, 0, 1002, 'c', 'p', 0, "char",
    ),
    ty(
        19, "name", "name", 64, 'S', false, 18, 1003, 'c', 'p', 950, "name",
    ),
    ty(
        20, "int8", "bigint", 8, 'N', false, 0, 1016, 'd', 'p', 0, "int8",
    ),
    ty(
        21, "int2", "smallint", 2, 'N', false, 0, 1005, 's', 'p', 0, "int2",
    ),
    ty(
        23, "int4", "integer", 4, 'N', false, 0, 1007, 'i', 'p', 0, "int4",
    ),
    ty(
        25, "text", "text", -1, 'S', true, 0, 1009, 'i', 'x', 100, "text",
    ),
    ty(26, "oid", "oid", 4, 'N', true, 0, 1028, 'i', 'p', 0, "oid"),
    ty(
        700, "float4", "real", 4, 'N', false, 0, 1021, 'i', 'p', 0, "float4",
    ),
    ty(
        701,
        "float8",
        "double precision",
        8,
        'N',
        true,
        0,
        1022,
        'd',
        'p',
        0,
        "float8",
    ),
    ty(
        1000,
        "_bool",
        "boolean[]",
        -1,
        'A',
        false,
        16,
        0,
        'i',
        'x',
        0,
        "array_",
    ),
    ty(
        1001, "_bytea", "bytea[]", -1, 'A', false, 17, 0, 'i', 'x', 0, "array_",
    ),
    ty(
        1002,
        "_char",
        "\"char\"[]",
        -1,
        'A',
        false,
        18,
        0,
        'i',
        'x',
        0,
        "array_",
    ),
    ty(
        1003, "_name", "name[]", -1, 'A', false, 19, 0, 'i', 'x', 950, "array_",
    ),
    ty(
        1005,
        "_int2",
        "smallint[]",
        -1,
        'A',
        false,
        21,
        0,
        'i',
        'x',
        0,
        "array_",
    ),
    ty(
        1007,
        "_int4",
        "integer[]",
        -1,
        'A',
        false,
        23,
        0,
        'i',
        'x',
        0,
        "array_",
    ),
    ty(
        1009, "_text", "text[]", -1, 'A', false, 25, 0, 'i', 'x', 100, "array_",
    ),
    ty(
        1014, "_bpchar", "bpchar[]", -1, 'A', false, 1042, 0, 'i', 'x', 100, "array_",
    ),
    ty(
        1015,
        "_varchar",
        "character varying[]",
        -1,
        'A',
        false,
        1043,
        0,
        'i',
        'x',
        100,
        "array_",
    ),
    ty(
        1016, "_int8", "bigint[]", -1, 'A', false, 20, 0, 'd', 'x', 0, "array_",
    ),
    ty(
        1021, "_float4", "real[]", -1, 'A', false, 700, 0, 'i', 'x', 0, "array_",
    ),
    ty(
        1022,
        "_float8",
        "double precision[]",
        -1,
        'A',
        false,
        701,
        0,
        'd',
        'x',
        0,
        "array_",
    ),
    ty(
        1028, "_oid", "oid[]", -1, 'A', false, 26, 0, 'i', 'x', 0, "array_",
    ),
    ty(
        1033, "aclitem", "aclitem", 16, 'U', false, 0, 1034, 'd', 'p', 0, "aclitem",
    ),
    ty(
        1034,
        "_aclitem",
        "aclitem[]",
        -1,
        'A',
        false,
        1033,
        0,
        'd',
        'x',
        0,
        "array_",
    ),
    ty(
        1042, "bpchar", "bpchar", -1, 'S', false, 0, 1014, 'i', 'x', 100, "bpchar",
    ),
    ty(
        1043,
        "varchar",
        "character varying",
        -1,
        'S',
        false,
        0,
        1015,
        'i',
        'x',
        100,
        "varchar",
    ),
    ty(
        1082, "date", "date", 4, 'D', false, 0, 1182, 'i', 'p', 0, "date_",
    ),
    ty(
        1114,
        "timestamp",
        "timestamp without time zone",
        8,
        'D',
        false,
        0,
        1115,
        'd',
        'p',
        0,
        "timestamp_",
    ),
    ty(
        1115,
        "_timestamp",
        "timestamp without time zone[]",
        -1,
        'A',
        false,
        1114,
        0,
        'd',
        'x',
        0,
        "array_",
    ),
    ty(
        1182, "_date", "date[]", -1, 'A', false, 1082, 0, 'i', 'x', 0, "array_",
    ),
    ty(
        1184,
        "timestamptz",
        "timestamp with time zone",
        8,
        'D',
        true,
        0,
        1185,
        'd',
        'p',
        0,
        "timestamptz_",
    ),
    ty(
        1185,
        "_timestamptz",
        "timestamp with time zone[]",
        -1,
        'A',
        false,
        1184,
        0,
        'd',
        'x',
        0,
        "array_",
    ),
    ty(
        1231,
        "_numeric",
        "numeric[]",
        -1,
        'A',
        false,
        1700,
        0,
        'i',
        'x',
        0,
        "array_",
    ),
    ty(
        1700, "numeric", "numeric", -1, 'N', false, 0, 1231, 'i', 'm', 0, "numeric_",
    ),
];

/// The PostgreSQL type oid of an Arrow type; text for what has no better match.
pub(crate) fn pg_type_oid(dt: &DataType) -> i64 {
    match dt {
        DataType::Boolean => 16,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => 17,
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => 21,
        DataType::Int32 | DataType::UInt16 => 23,
        DataType::Int64 | DataType::UInt32 => 20,
        DataType::UInt64 | DataType::Decimal128(..) | DataType::Decimal256(..) => 1700,
        DataType::Float32 | DataType::Float16 => 700,
        DataType::Float64 => 701,
        DataType::Date32 | DataType::Date64 => 1082,
        DataType::Timestamp(_, Some(_)) => 1184,
        DataType::Timestamp(_, None) => 1114,
        DataType::List(f) | DataType::LargeList(f) => {
            let elem = pg_type_oid(f.data_type());
            TYPES
                .iter()
                .find(|t| t.elem == elem)
                .map_or(1009, |t| t.oid)
        }
        _ => 25,
    }
}

/// The value of top-level `key` in a JSON object given as text, as text: a string without its quotes,
/// anything else as the JSON text it has. `None` when the text is not a JSON object or has no such key;
/// of a key that occurs more than once the last occurrence wins. Only the key asked is looked up.
pub(crate) fn attr_exact(json: &str, key: &str) -> Option<String> {
    lookup(json, key, false)
}

/// Like [`attr_exact`], but when the object has no top-level `key`, the other names the semantic-convention
/// table gives for it are tried in table order (the object is parsed once). It applies the table to any JSON
/// object it is given, whatever column it came from. A key the table does not know behaves as in `attr_exact`.
pub(crate) fn attr(json: &str, key: &str) -> Option<String> {
    lookup(json, key, true)
}

fn lookup(json: &str, key: &str, names: bool) -> Option<String> {
    // Collecting into a map keeps the last of equal keys.
    let map: HashMap<String, &RawValue> = serde_json::from_str(json).ok()?;
    let found = map.get(key).or_else(|| {
        if !names {
            return None;
        }
        nwdb_semconv::attr_names(key)?
            .iter()
            .find_map(|n| map.get(*n))
    });
    let raw = found?.get();
    if raw.starts_with('"') {
        serde_json::from_str::<String>(raw).ok()
    } else {
        Some(raw.to_string())
    }
}

/// `f` over the rows of a JSON-text column and a key column, NULL when either is NULL.
fn attr_rows(a: &[ArrayRef], f: fn(&str, &str) -> Option<String>) -> Result<ArrayRef> {
    let (json, key) = (strs(&a[0])?, strs(&a[1])?);
    Ok(Arc::new(StringArray::from_iter(
        json.iter()
            .zip(key.iter())
            .map(|(j, k)| j.zip(k).and_then(|(j, k)| f(j, k))),
    )))
}

/// The current name of each text of a column, NULL for NULL. This is the end
/// of the chain of renames, so several earlier names can share one current
/// name, also across a one-way rename: grouping by it puts them together, where
/// `attr` would not find one by the other.
fn canonical_rows(a: &[ArrayRef], current: fn(&str) -> &str) -> Result<ArrayRef> {
    let text = strs(&a[0])?;
    Ok(Arc::new(StringArray::from_iter(
        text.iter().map(|x| x.map(current)),
    )))
}

// ---- scalar function stubs ----

type Imp = fn(&[ArrayRef], usize) -> Result<ArrayRef>;

#[derive(Debug)]
struct Stub {
    name: &'static str,
    ret: DataType,
    sig: Signature,
    imp: Imp,
}

impl PartialEq for Stub {
    fn eq(&self, o: &Self) -> bool {
        self.name == o.name
    }
}
impl Eq for Stub {}
impl Hash for Stub {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.name.hash(h)
    }
}

impl ScalarUDFImpl for Stub {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.ret.clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        Ok(ColumnarValue::Array((self.imp)(&arrays, args.number_rows)?))
    }
}

fn udf(name: &'static str, ret: DataType, sig: Signature, imp: Imp) -> ScalarUDF {
    ScalarUDF::new_from_impl(Stub {
        name,
        ret,
        sig,
        imp,
    })
}

/// A catalog function of the given numbers of arguments, of any type; another count is a planning error.
fn stub(name: &'static str, ret: DataType, arities: &[usize], imp: Imp) -> ScalarUDF {
    let sig = Signature::one_of(
        arities
            .iter()
            .map(|&n| match n {
                0 => TypeSignature::Nullary,
                n => TypeSignature::Any(n),
            })
            .collect(),
        Volatility::Stable,
    );
    udf(name, ret, sig, imp)
}

fn strs(a: &ArrayRef) -> Result<StringArray> {
    Ok(cast(a, &DataType::Utf8)?.as_string::<i32>().clone())
}
fn ints(a: &ArrayRef) -> Int64Array {
    cast(a, &DataType::Int64)
        .map(|x| x.as_primitive::<Int64Type>().clone())
        .unwrap_or_else(|_| Int64Array::new_null(a.len()))
}
fn const_str(n: usize, s: &str) -> Result<ArrayRef> {
    Ok(Arc::new(StringArray::from_iter_values(
        std::iter::repeat_n(s, n),
    )))
}

fn type_name(oid: i64) -> &'static str {
    TYPES
        .iter()
        .find(|t| t.oid == oid)
        .map_or("unknown", |t| t.sql_name)
}

fn quote_ident(s: &str) -> String {
    let plain = !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !s.starts_with(|c: char| c.is_ascii_digit());
    if plain {
        s.to_string()
    } else {
        format!("\"{}\"", s.replace('"', "\"\""))
    }
}

fn str_list(rows: Vec<Option<Vec<String>>>) -> ArrayRef {
    let mut b = ListBuilder::new(StringBuilder::new());
    for r in rows {
        match r {
            Some(v) => {
                v.iter().for_each(|s| b.values().append_value(s));
                b.append(true)
            }
            None => b.append_null(),
        }
    }
    Arc::new(b.finish())
}

fn list_len(a: &ArrayRef, i: usize) -> Option<i64> {
    let l = a.as_list_opt::<i32>()?;
    if l.is_null(i) {
        None
    } else {
        Some(l.value_length(i) as i64)
    }
}

/// `regclass_oid(name)`: the oid of a table of the statement, which the rewrite of `'name'::regclass`
/// calls; a name that is no table is an `UndefinedTable` error, as in PostgreSQL.
#[derive(Debug)]
struct RegclassOid {
    tables: Vec<(String, i64)>,
    sig: Signature,
}

impl PartialEq for RegclassOid {
    fn eq(&self, o: &Self) -> bool {
        self.tables == o.tables
    }
}
impl Eq for RegclassOid {}
impl Hash for RegclassOid {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.tables.hash(h)
    }
}

impl ScalarUDFImpl for RegclassOid {
    fn name(&self) -> &str {
        "regclass_oid"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let names = strs(&arrays[0])?;
        let mut out = Vec::with_capacity(names.len());
        for n in names.iter() {
            out.push(match n {
                None => None,
                Some(n) => match self.tables.iter().find(|(t, _)| t == n) {
                    Some((_, oid)) => Some(*oid),
                    None => {
                        return Err(datafusion::error::DataFusionError::External(Box::new(
                            SqlError::new(
                                ErrorClass::UndefinedTable,
                                format!("relation \"{n}\" does not exist"),
                            ),
                        )));
                    }
                },
            });
        }
        Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
    }
}

/// The function for the tables (name and oid) of one statement.
pub(crate) fn regclass_udf(tables: Vec<(String, i64)>) -> ScalarUDF {
    ScalarUDF::new_from_impl(RegclassOid {
        tables,
        sig: Signature::exact(vec![DataType::Utf8], Volatility::Stable),
    })
}

pub(crate) fn udfs() -> Vec<ScalarUDF> {
    let t = DataType::Utf8;
    vec![
        udf(
            "attr",
            t.clone(),
            Signature::exact(vec![t.clone(), t.clone()], Volatility::Immutable),
            |a, _| attr_rows(a, attr),
        ),
        udf(
            "attr_exact",
            t.clone(),
            Signature::exact(vec![t.clone(), t.clone()], Volatility::Immutable),
            |a, _| attr_rows(a, attr_exact),
        ),
        udf(
            "canonical_attr",
            t.clone(),
            Signature::exact(vec![t.clone()], Volatility::Immutable),
            |a, _| canonical_rows(a, nwdb_semconv::current_attr),
        ),
        udf(
            "canonical_metric",
            t.clone(),
            Signature::exact(vec![t.clone()], Volatility::Immutable),
            |a, _| canonical_rows(a, nwdb_semconv::current_metric),
        ),
        stub("pg_get_userbyid", t.clone(), &[1], |_, n| {
            const_str(n, "nwdb")
        }),
        stub("pg_encoding_to_char", t.clone(), &[1], |_, n| {
            const_str(n, "UTF8")
        }),
        stub("pg_table_is_visible", DataType::Boolean, &[1], |_, n| {
            Ok(Arc::new(BooleanArray::from(vec![true; n])))
        }),
        stub("pg_type_is_visible", DataType::Boolean, &[1], |_, n| {
            Ok(Arc::new(BooleanArray::from(vec![true; n])))
        }),
        stub("pg_function_is_visible", DataType::Boolean, &[1], |_, n| {
            Ok(Arc::new(BooleanArray::from(vec![true; n])))
        }),
        stub(
            "pg_relation_is_publishable",
            DataType::Boolean,
            &[1],
            |_, n| Ok(Arc::new(BooleanArray::from(vec![false; n]))),
        ),
        stub("pg_get_expr", t.clone(), &[2, 3], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_function_result", t.clone(), &[1], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_function_arguments", t.clone(), &[1], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_partkeydef", t.clone(), &[1], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_constraintdef", t.clone(), &[1, 2], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub(
            "pg_get_statisticsobjdef_columns",
            t.clone(),
            &[1],
            |_, n| Ok(Arc::new(StringArray::new_null(n))),
        ),
        stub("col_description", t.clone(), &[2], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("obj_description", t.clone(), &[1, 2], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_relation_size", DataType::Int64, &[1, 2], |_, n| {
            Ok(Arc::new(Int64Array::from(vec![0; n])))
        }),
        // The size of a table is not known to the catalog; the sizes are 0, the definitions NULL.
        stub("pg_total_relation_size", DataType::Int64, &[1], |_, n| {
            Ok(Arc::new(Int64Array::from(vec![0; n])))
        }),
        stub("pg_table_size", DataType::Int64, &[1], |_, n| {
            Ok(Arc::new(Int64Array::from(vec![0; n])))
        }),
        stub("pg_indexes_size", DataType::Int64, &[1], |_, n| {
            Ok(Arc::new(Int64Array::from(vec![0; n])))
        }),
        stub("pg_database_size", DataType::Int64, &[1], |_, n| {
            Ok(Arc::new(Int64Array::from(vec![0; n])))
        }),
        stub("pg_tablespace_location", t.clone(), &[1], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_ruledef", t.clone(), &[1, 2], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_triggerdef", t.clone(), &[1, 2], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_viewdef", t.clone(), &[1, 2], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_indexdef", t.clone(), &[1, 3], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_functiondef", t.clone(), &[1], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("shobj_description", t.clone(), &[2], |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        // The name of the type of the argument as this endpoint sends it.
        stub("pg_typeof", t.clone(), &[1], |a, n| {
            let name = match a[0].data_type() {
                DataType::Null => "unknown",
                dt => type_name(pg_type_oid(dt)),
            };
            const_str(n, name)
        }),
        stub("pg_stat_get_numscans", DataType::Int64, &[1], |_, n| {
            Ok(Arc::new(Int64Array::from(vec![0; n])))
        }),
        stub("format_type", t.clone(), &[2], |a, _| {
            Ok(Arc::new(StringArray::from_iter(
                ints(&a[0]).iter().map(|o| o.map(type_name)),
            )))
        }),
        stub("current_database", t.clone(), &[0], |_, n| {
            const_str(n, "nwdb")
        }),
        stub("current_schema", t.clone(), &[0], |_, n| {
            const_str(n, "public")
        }),
        stub("session_user", t.clone(), &[0], |_, n| const_str(n, "nwdb")),
        stub("current_user", t.clone(), &[0], |_, n| const_str(n, "nwdb")),
        stub("user", t.clone(), &[0], |_, n| const_str(n, "nwdb")),
        stub("version", t.clone(), &[0], |_, n| {
            const_str(n, &format!("PostgreSQL {SERVER_VERSION} (nwdb)"))
        }),
        stub(
            "current_schemas",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            &[1],
            |a, n| {
                let with_sys = a
                    .first()
                    .and_then(|x| x.as_boolean_opt())
                    .is_some_and(|b| !b.is_empty() && b.value(0));
                let v = if with_sys {
                    vec!["pg_catalog".to_string(), "public".to_string()]
                } else {
                    vec!["public".to_string()]
                };
                Ok(str_list((0..n).map(|_| Some(v.clone())).collect()))
            },
        ),
        stub("current_setting", t.clone(), &[1, 2], |a, _| {
            let names = strs(&a[0])?;
            Ok(Arc::new(StringArray::from_iter(names.iter().map(|n| {
                n.and_then(|n| {
                    SETTINGS
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case(n))
                        .map(|(_, v)| *v)
                })
            }))))
        }),
        stub("quote_ident", t.clone(), &[1], |a, _| {
            Ok(Arc::new(StringArray::from_iter(
                strs(&a[0])?.iter().map(|s| s.map(quote_ident)),
            )))
        }),
        stub(
            "parse_ident",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            &[1, 2],
            |a, _| {
                Ok(str_list(
                    strs(&a[0])?.iter().map(|s| s.map(ident_parts)).collect(),
                ))
            },
        ),
        stub("array_lower", DataType::Int64, &[2], |a, n| {
            Ok(Arc::new(Int64Array::from_iter((0..n).map(|i| {
                list_len(&a[0], i).filter(|l| *l > 0).map(|_| 1)
            }))))
        }),
        stub("array_upper", DataType::Int64, &[2], |a, n| {
            Ok(Arc::new(Int64Array::from_iter(
                (0..n).map(|i| list_len(&a[0], i)),
            )))
        }),
    ]
}

/// The parts of a qualified name: split at the dots outside double quotes, the quotes removed (a doubled
/// quote inside quotes is one quote).
fn ident_parts(s: &str) -> Vec<String> {
    let (mut parts, mut cur, mut quoted) = (vec![], String::new(), false);
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                chars.next();
                cur.push('"');
            }
            '"' => quoted = !quoted,
            '.' if !quoted => parts.push(std::mem::take(&mut cur)),
            c => cur.push(c),
        }
    }
    parts.push(cur);
    parts
}
