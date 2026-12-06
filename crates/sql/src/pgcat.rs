//! Stub `pg_catalog` for client introspection: tables, scalar functions, type names.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float32Array, Int16Array, Int16Builder, Int32Array,
    Int64Array, ListBuilder, RecordBatch, StringArray, StringBuilder, UInt32Array, UInt32Builder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, Schema};
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider, TableFunctionImpl, TableProvider};
use datafusion::common::{Result, ScalarValue};
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::planner::TypePlanner;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::DataType as SqlType;

/// Column kinds of the stub catalog.
#[allow(dead_code)]
#[derive(Clone, Copy)]
enum T {
    Oid,
    Text,
    Char,
    Int2,
    Int4,
    Int8,
    F4,
    Bool,
    TextArr,
    OidArr,
    Int2Arr,
}

impl T {
    fn dt(self) -> DataType {
        let list = |t| DataType::List(Arc::new(Field::new("item", t, true)));
        match self {
            T::Oid => DataType::UInt32,
            T::Text | T::Char => DataType::Utf8,
            T::Int2 => DataType::Int16,
            T::Int4 => DataType::Int32,
            T::Int8 => DataType::Int64,
            T::F4 => DataType::Float32,
            T::Bool => DataType::Boolean,
            T::TextArr => list(DataType::Utf8),
            T::OidArr => list(DataType::UInt32),
            T::Int2Arr => list(DataType::Int16),
        }
    }
}

/// A cell value of a stub row.
#[derive(Clone, Copy)]
pub enum C {
    /// An integer (any integer or oid column).
    I(i64),
    /// Text.
    S(&'static str),
    /// Boolean.
    B(bool),
}

use C::{B, I, S};
use T::*;

type Row = Vec<(&'static str, C)>;

fn array(t: T, cells: Vec<Option<C>>) -> ArrayRef {
    let int = |c: &Option<C>| match c {
        Some(I(v)) => Some(*v),
        Some(B(b)) => Some(*b as i64),
        _ => Some(0),
    };
    match t {
        Oid => Arc::new(UInt32Array::from_iter(
            cells.iter().map(|c| int(c).map(|v| v as u32)),
        )),
        Int2 => Arc::new(Int16Array::from_iter(
            cells.iter().map(|c| int(c).map(|v| v as i16)),
        )),
        Int4 => Arc::new(Int32Array::from_iter(
            cells.iter().map(|c| int(c).map(|v| v as i32)),
        )),
        Int8 => Arc::new(Int64Array::from_iter(cells.iter().map(int))),
        F4 => Arc::new(Float32Array::from_iter(
            cells.iter().map(|c| int(c).map(|v| v as f32)),
        )),
        Bool => Arc::new(BooleanArray::from_iter(cells.iter().map(|c| match c {
            Some(B(b)) => Some(*b),
            _ => Some(false),
        }))),
        Text => Arc::new(StringArray::from_iter(cells.iter().map(|c| match c {
            Some(S(s)) => Some(*s),
            _ => None,
        }))),
        Char => Arc::new(StringArray::from_iter(cells.iter().map(|c| match c {
            Some(S(s)) => Some(*s),
            _ => Some(""),
        }))),
        TextArr => {
            let mut b = ListBuilder::new(StringBuilder::new());
            cells.iter().for_each(|_| b.append_null());
            Arc::new(b.finish())
        }
        OidArr => {
            let mut b = ListBuilder::new(UInt32Builder::new());
            cells.iter().for_each(|_| b.append_null());
            Arc::new(b.finish())
        }
        Int2Arr => {
            let mut b = ListBuilder::new(Int16Builder::new());
            cells.iter().for_each(|_| b.append_null());
            Arc::new(b.finish())
        }
    }
}

fn table(cols: &[(&'static str, T)], rows: Vec<Row>) -> Arc<dyn TableProvider> {
    let schema = Arc::new(Schema::new(
        cols.iter()
            .map(|(n, t)| Field::new(*n, t.dt(), true))
            .collect::<Vec<_>>(),
    ));
    let arrays: Vec<ArrayRef> = cols
        .iter()
        .map(|(n, t)| {
            array(
                *t,
                rows.iter()
                    .map(|r| r.iter().find(|(k, _)| k == n).map(|(_, c)| *c))
                    .collect(),
            )
        })
        .collect();
    let batch = RecordBatch::try_new_with_options(
        schema.clone(),
        arrays,
        &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )
    .expect("stub batch");
    Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("stub table"))
}

// ---- the stub data: tables spans, logs, metric_points in schema public ----

const SPANS: &[(&str, i64)] = &[
    ("trace_id", 25),
    ("span_id", 25),
    ("parent_span_id", 25),
    ("name", 25),
    ("kind", 23),
    ("service_name", 25),
    ("start_time", 1184),
    ("end_time", 1184),
    ("duration_ns", 20),
    ("status_code", 23),
];
const LOGS: &[(&str, i64)] = &[
    ("time", 1184),
    ("severity_text", 25),
    ("body", 25),
    ("service_name", 25),
    ("trace_id", 25),
];
const METRICS: &[(&str, i64)] = &[
    ("time", 1184),
    ("name", 25),
    ("double_value", 701),
    ("service_name", 25),
];
const USER_TABLES: &[(&str, i64, &[(&str, i64)])] = &[
    ("spans", 16385, SPANS),
    ("logs", 16390, LOGS),
    ("metric_points", 16395, METRICS),
];

fn user_row(n: &'static str, oid: i64) -> Row {
    vec![
        ("oid", I(oid)),
        ("relname", S(n)),
        ("relnamespace", I(2200)),
        ("relowner", I(10)),
        ("relkind", S("r")),
        ("relpersistence", S("p")),
        ("relreplident", S("d")),
    ]
}

fn catalog_tables() -> Vec<(&'static str, Arc<dyn TableProvider>)> {
    let mut attrs: Vec<Row> = vec![];
    for (_, oid, cols) in USER_TABLES {
        for (i, (n, ty)) in cols.iter().enumerate() {
            attrs.push(vec![
                ("attrelid", I(*oid)),
                ("attstattarget", I(-1)),
                ("attname", S(n)),
                ("atttypid", I(*ty)),
                ("attnum", I(i as i64 + 1)),
                ("atttypmod", I(-1)),
                ("attnotnull", B(false)),
                ("attstorage", S("p")),
                ("attidentity", S("")),
                ("attgenerated", S("")),
            ]);
        }
    }
    let types: Vec<Row> = [
        (16, "bool", 1),
        (19, "name", 64),
        (20, "int8", 8),
        (21, "int2", 2),
        (23, "int4", 4),
        (25, "text", -1),
        (26, "oid", 4),
        (701, "float8", 8),
        (1043, "varchar", -1),
        (1184, "timestamptz", 8),
    ]
    .iter()
    .map(|(o, n, l)| {
        vec![
            ("oid", I(*o)),
            ("typname", S(n)),
            ("typnamespace", I(11)),
            ("typlen", I(*l)),
            ("typtype", S("b")),
            ("typcategory", S("U")),
            ("typinput", S("-")),
        ]
    })
    .chain([vec![
        ("oid", I(1034)),
        ("typname", S("_aclitem")),
        ("typnamespace", I(11)),
        ("typtype", S("b")),
        ("typcategory", S("A")),
        ("typelem", I(1033)),
        ("typinput", S("array_in")),
    ]])
    .collect();
    vec![
        (
            "pg_namespace",
            table(
                &[
                    ("oid", Oid),
                    ("nspname", Text),
                    ("nspowner", Oid),
                    ("nspacl", TextArr),
                ],
                vec![
                    vec![
                        ("oid", I(11)),
                        ("nspname", S("pg_catalog")),
                        ("nspowner", I(10)),
                    ],
                    vec![
                        ("oid", I(2200)),
                        ("nspname", S("public")),
                        ("nspowner", I(10)),
                    ],
                    vec![
                        ("oid", I(13000)),
                        ("nspname", S("information_schema")),
                        ("nspowner", I(10)),
                    ],
                ],
            ),
        ),
        (
            "pg_class",
            table(
                &[
                    ("oid", Oid),
                    ("relname", Text),
                    ("relnamespace", Oid),
                    ("reltype", Oid),
                    ("reloftype", Oid),
                    ("relowner", Oid),
                    ("relam", Oid),
                    ("relfilenode", Oid),
                    ("reltablespace", Oid),
                    ("relpages", Int4),
                    ("reltuples", F4),
                    ("relallvisible", Int4),
                    ("reltoastrelid", Oid),
                    ("relhasindex", Bool),
                    ("relisshared", Bool),
                    ("relpersistence", Char),
                    ("relkind", Char),
                    ("relnatts", Int2),
                    ("relchecks", Int2),
                    ("relhasrules", Bool),
                    ("relhastriggers", Bool),
                    ("relhassubclass", Bool),
                    ("relrowsecurity", Bool),
                    ("relforcerowsecurity", Bool),
                    ("relispopulated", Bool),
                    ("relreplident", Char),
                    ("relispartition", Bool),
                    ("relrewrite", Oid),
                    ("relacl", TextArr),
                    ("reloptions", TextArr),
                    ("relpartbound", Text),
                ],
                USER_TABLES
                    .iter()
                    .map(|(n, o, _)| user_row(n, *o))
                    .collect(),
            ),
        ),
        (
            "pg_attribute",
            table(
                &[
                    ("attrelid", Oid),
                    ("attname", Text),
                    ("atttypid", Oid),
                    ("attstattarget", Int4),
                    ("attlen", Int2),
                    ("attnum", Int2),
                    ("attndims", Int4),
                    ("atttypmod", Int4),
                    ("attbyval", Bool),
                    ("attalign", Char),
                    ("attstorage", Char),
                    ("attcompression", Char),
                    ("attnotnull", Bool),
                    ("atthasdef", Bool),
                    ("atthasmissing", Bool),
                    ("attidentity", Char),
                    ("attgenerated", Char),
                    ("attisdropped", Bool),
                    ("attislocal", Bool),
                    ("attinhcount", Int4),
                    ("attcollation", Oid),
                    ("attacl", TextArr),
                ],
                attrs,
            ),
        ),
        (
            "pg_type",
            table(
                &[
                    ("oid", Oid),
                    ("typname", Text),
                    ("typnamespace", Oid),
                    ("typowner", Oid),
                    ("typlen", Int2),
                    ("typbyval", Bool),
                    ("typtype", Char),
                    ("typcategory", Char),
                    ("typispreferred", Bool),
                    ("typisdefined", Bool),
                    ("typdelim", Char),
                    ("typrelid", Oid),
                    ("typelem", Oid),
                    ("typarray", Oid),
                    ("typinput", Text),
                    ("typbasetype", Oid),
                    ("typtypmod", Int4),
                    ("typnotnull", Bool),
                    ("typcollation", Oid),
                    ("typndims", Int4),
                    ("typdefault", Text),
                ],
                types,
            ),
        ),
        (
            "pg_description",
            table(
                &[
                    ("objoid", Oid),
                    ("classoid", Oid),
                    ("objsubid", Int4),
                    ("description", Text),
                ],
                vec![],
            ),
        ),
        (
            "pg_database",
            table(
                &[
                    ("oid", Oid),
                    ("datname", Text),
                    ("datdba", Oid),
                    ("encoding", Int4),
                    ("datlocprovider", Char),
                    ("datistemplate", Bool),
                    ("datallowconn", Bool),
                    ("datconnlimit", Int4),
                    ("dattablespace", Oid),
                    ("datcollate", Text),
                    ("datctype", Text),
                    ("datlocale", Text),
                    ("daticulocale", Text),
                    ("daticurules", Text),
                    ("datacl", TextArr),
                ],
                vec![vec![
                    ("oid", I(16384)),
                    ("datname", S("nwdb")),
                    ("datdba", I(10)),
                    ("encoding", I(6)),
                    ("datlocprovider", S("c")),
                    ("datallowconn", B(true)),
                    ("datconnlimit", I(-1)),
                    ("datcollate", S("C")),
                    ("datctype", S("C")),
                ]],
            ),
        ),
        (
            "pg_settings",
            table(
                &[
                    ("name", Text),
                    ("setting", Text),
                    ("unit", Text),
                    ("category", Text),
                    ("short_desc", Text),
                    ("extra_desc", Text),
                    ("context", Text),
                    ("vartype", Text),
                    ("source", Text),
                    ("min_val", Text),
                    ("max_val", Text),
                    ("enumvals", TextArr),
                    ("boot_val", Text),
                    ("reset_val", Text),
                    ("sourcefile", Text),
                    ("sourceline", Int4),
                    ("pending_restart", Bool),
                ],
                vec![
                    vec![
                        ("name", S("search_path")),
                        ("setting", S("public")),
                        ("reset_val", S("public")),
                        ("boot_val", S("public")),
                        ("vartype", S("string")),
                        ("context", S("user")),
                    ],
                    vec![
                        ("name", S("standard_conforming_strings")),
                        ("setting", S("on")),
                        ("reset_val", S("on")),
                        ("boot_val", S("on")),
                        ("vartype", S("bool")),
                        ("context", S("user")),
                    ],
                    vec![
                        ("name", S("server_version")),
                        ("setting", S("16.0")),
                        ("reset_val", S("16.0")),
                        ("boot_val", S("16.0")),
                        ("vartype", S("string")),
                        ("context", S("internal")),
                    ],
                ],
            ),
        ),
        (
            "pg_enum",
            table(
                &[
                    ("oid", Oid),
                    ("enumtypid", Oid),
                    ("enumsortorder", F4),
                    ("enumlabel", Text),
                ],
                vec![],
            ),
        ),
        (
            "pg_attrdef",
            table(
                &[
                    ("oid", Oid),
                    ("adrelid", Oid),
                    ("adnum", Int2),
                    ("adbin", Text),
                ],
                vec![],
            ),
        ),
        (
            "pg_depend",
            table(
                &[
                    ("classid", Oid),
                    ("objid", Oid),
                    ("objsubid", Int4),
                    ("refclassid", Oid),
                    ("refobjid", Oid),
                    ("refobjsubid", Int4),
                    ("deptype", Char),
                ],
                vec![],
            ),
        ),
        (
            "pg_constraint",
            table(
                &[
                    ("oid", Oid),
                    ("conname", Text),
                    ("connamespace", Oid),
                    ("contype", Char),
                    ("condeferrable", Bool),
                    ("condeferred", Bool),
                    ("convalidated", Bool),
                    ("conrelid", Oid),
                    ("contypid", Oid),
                    ("conindid", Oid),
                    ("conparentid", Oid),
                    ("confrelid", Oid),
                    ("confupdtype", Char),
                    ("confdeltype", Char),
                    ("confmatchtype", Char),
                    ("conislocal", Bool),
                    ("coninhcount", Int4),
                    ("connoinherit", Bool),
                    ("conkey", Int2Arr),
                    ("confkey", Int2Arr),
                ],
                vec![],
            ),
        ),
        (
            "pg_index",
            table(
                &[
                    ("indexrelid", Oid),
                    ("indrelid", Oid),
                    ("indnatts", Int2),
                    ("indnkeyatts", Int2),
                    ("indisunique", Bool),
                    ("indisprimary", Bool),
                    ("indisexclusion", Bool),
                    ("indimmediate", Bool),
                    ("indisclustered", Bool),
                    ("indisvalid", Bool),
                    ("indcheckxmin", Bool),
                    ("indisready", Bool),
                    ("indislive", Bool),
                    ("indisreplident", Bool),
                    ("indkey", Int2Arr),
                    ("indpred", Text),
                    ("indexprs", Text),
                ],
                vec![],
            ),
        ),
        (
            "pg_inherits",
            table(
                &[
                    ("inhrelid", Oid),
                    ("inhparent", Oid),
                    ("inhseqno", Int4),
                    ("inhdetachpending", Bool),
                ],
                vec![],
            ),
        ),
        (
            "pg_am",
            table(
                &[
                    ("oid", Oid),
                    ("amname", Text),
                    ("amhandler", Text),
                    ("amtype", Char),
                ],
                vec![vec![
                    ("oid", I(2)),
                    ("amname", S("heap")),
                    ("amtype", S("t")),
                ]],
            ),
        ),
        (
            "pg_roles",
            table(
                &[
                    ("oid", Oid),
                    ("rolname", Text),
                    ("rolsuper", Bool),
                    ("rolinherit", Bool),
                    ("rolcreaterole", Bool),
                    ("rolcreatedb", Bool),
                    ("rolcanlogin", Bool),
                ],
                vec![vec![
                    ("oid", I(10)),
                    ("rolname", S("nwdb")),
                    ("rolsuper", B(false)),
                    ("rolcanlogin", B(true)),
                ]],
            ),
        ),
        (
            "pg_collation",
            table(
                &[
                    ("oid", Oid),
                    ("collname", Text),
                    ("collnamespace", Oid),
                    ("collowner", Oid),
                ],
                vec![],
            ),
        ),
        (
            "pg_proc",
            table(
                &[
                    ("oid", Oid),
                    ("proname", Text),
                    ("pronamespace", Oid),
                    ("proowner", Oid),
                    ("prokind", Char),
                ],
                vec![],
            ),
        ),
        (
            "pg_policy",
            table(
                &[
                    ("oid", Oid),
                    ("polname", Text),
                    ("polrelid", Oid),
                    ("polcmd", Char),
                    ("polpermissive", Bool),
                    ("polroles", Text),
                    ("polqual", Text),
                    ("polwithcheck", Text),
                ],
                vec![],
            ),
        ),
        (
            "pg_statistic_ext",
            table(
                &[
                    ("oid", Oid),
                    ("stxrelid", Oid),
                    ("stxname", Text),
                    ("stxnamespace", Oid),
                    ("stxkind", TextArr),
                    ("stxstattarget", Int4),
                ],
                vec![],
            ),
        ),
        (
            "pg_publication",
            table(
                &[("oid", Oid), ("pubname", Text), ("puballtables", Bool)],
                vec![],
            ),
        ),
        (
            "pg_publication_namespace",
            table(&[("oid", Oid), ("pnpubid", Oid), ("pnnspid", Oid)], vec![]),
        ),
        (
            "pg_publication_rel",
            table(
                &[
                    ("oid", Oid),
                    ("prpubid", Oid),
                    ("prrelid", Oid),
                    ("prqual", Text),
                    ("prattrs", Int2Arr),
                ],
                vec![],
            ),
        ),
        (
            "pg_extension",
            table(
                &[("oid", Oid), ("extname", Text), ("extversion", Text)],
                vec![],
            ),
        ),
    ]
}

fn user_data_tables() -> Vec<(&'static str, Arc<dyn TableProvider>)> {
    let ts = |s: &str| {
        ScalarValue::TimestampMicrosecond(Some(s.parse::<i64>().unwrap()), Some("UTC".into()))
    };
    let mk = |cols: &[(&str, i64)], rows: Vec<Vec<ScalarValue>>| -> Arc<dyn TableProvider> {
        let dt = |t: i64| match t {
            1184 => DataType::Timestamp(
                datafusion::arrow::datatypes::TimeUnit::Microsecond,
                Some("UTC".into()),
            ),
            701 => DataType::Float64,
            23 => DataType::Int32,
            20 => DataType::Int64,
            _ => DataType::Utf8,
        };
        let schema = Arc::new(Schema::new(
            cols.iter()
                .map(|(n, t)| Field::new(*n, dt(*t), true))
                .collect::<Vec<_>>(),
        ));
        let arrays: Vec<ArrayRef> = (0..cols.len())
            .map(|c| ScalarValue::iter_to_array(rows.iter().map(|r| r[c].clone())).unwrap())
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap())
    };
    let s = |v: &str| ScalarValue::Utf8(Some(v.into()));
    vec![
        (
            "spans",
            mk(
                SPANS,
                vec![
                    vec![
                        s("t1"),
                        s("s1"),
                        ScalarValue::Utf8(None),
                        s("GET /"),
                        ScalarValue::Int32(Some(1)),
                        s("svc"),
                        ts("1700000000000000"),
                        ts("1700000000500000"),
                        ScalarValue::Int64(Some(500000)),
                        ScalarValue::Int32(Some(0)),
                    ],
                    vec![
                        s("t1"),
                        s("s2"),
                        s("s1"),
                        s("db"),
                        ScalarValue::Int32(Some(3)),
                        s("svc"),
                        ts("1700000000100000"),
                        ts("1700000000200000"),
                        ScalarValue::Int64(Some(100000)),
                        ScalarValue::Int32(Some(0)),
                    ],
                ],
            ),
        ),
        (
            "logs",
            mk(
                LOGS,
                vec![vec![
                    ts("1700000000000000"),
                    s("INFO"),
                    s("hello"),
                    s("svc"),
                    s("t1"),
                ]],
            ),
        ),
        (
            "metric_points",
            mk(
                METRICS,
                vec![
                    vec![
                        ts("1700000000000000"),
                        s("cpu"),
                        ScalarValue::Float64(Some(0.5)),
                        s("svc"),
                    ],
                    vec![
                        ts("1700000060000000"),
                        s("cpu"),
                        ScalarValue::Float64(Some(0.7)),
                        s("svc"),
                    ],
                ],
            ),
        ),
    ]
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

fn stub(name: &'static str, ret: DataType, imp: Imp) -> ScalarUDF {
    ScalarUDF::new_from_impl(Stub {
        name,
        ret,
        sig: Signature::one_of(
            vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
            Volatility::Stable,
        ),
        imp,
    })
}

fn strs(a: &ArrayRef) -> StringArray {
    cast(a, &DataType::Utf8)
        .expect("cast")
        .as_string::<i32>()
        .clone()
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
    match oid {
        16 => "boolean",
        19 => "name",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        25 => "text",
        26 => "oid",
        701 => "double precision",
        1043 => "character varying",
        1184 => "timestamp with time zone",
        _ => "unknown",
    }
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

fn udfs() -> Vec<ScalarUDF> {
    let t = DataType::Utf8;
    vec![
        stub("pg_get_userbyid", t.clone(), |_, n| const_str(n, "nwdb")),
        stub("pg_encoding_to_char", t.clone(), |_, n| {
            const_str(n, "UTF8")
        }),
        stub("pg_table_is_visible", DataType::Boolean, |_, n| {
            Ok(Arc::new(BooleanArray::from(vec![true; n])))
        }),
        stub("pg_function_is_visible", DataType::Boolean, |_, n| {
            Ok(Arc::new(BooleanArray::from(vec![true; n])))
        }),
        stub("pg_relation_is_publishable", DataType::Boolean, |_, n| {
            Ok(Arc::new(BooleanArray::from(vec![false; n])))
        }),
        stub("pg_get_expr", t.clone(), |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_function_result", t.clone(), |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_function_arguments", t.clone(), |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_partkeydef", t.clone(), |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_constraintdef", t.clone(), |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_get_statisticsobjdef_columns", t.clone(), |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("col_description", t.clone(), |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("obj_description", t.clone(), |_, n| {
            Ok(Arc::new(StringArray::new_null(n)))
        }),
        stub("pg_relation_size", DataType::Int64, |_, n| {
            Ok(Arc::new(Int64Array::from(vec![0; n])))
        }),
        stub("pg_stat_get_numscans", DataType::Int64, |_, n| {
            Ok(Arc::new(Int64Array::from(vec![0; n])))
        }),
        stub("format_type", t.clone(), |a, _| {
            Ok(Arc::new(StringArray::from_iter(
                ints(&a[0]).iter().map(|o| o.map(type_name)),
            )))
        }),
        stub("current_schema", t.clone(), |_, n| const_str(n, "public")),
        stub("session_user", t.clone(), |_, n| const_str(n, "nwdb")),
        stub("current_user", t.clone(), |_, n| const_str(n, "nwdb")),
        stub("user", t.clone(), |_, n| const_str(n, "nwdb")),
        stub("version", t.clone(), |_, n| {
            const_str(n, "PostgreSQL 16.0 (nwdb spike)")
        }),
        stub(
            "current_schemas",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            |a, n| {
                let with_sys = a
                    .first()
                    .and_then(|x| x.as_boolean_opt())
                    .is_some_and(|b| b.len() > 0 && b.value(0));
                let v = if with_sys {
                    vec!["pg_catalog".to_string(), "public".to_string()]
                } else {
                    vec!["public".to_string()]
                };
                Ok(str_list((0..n).map(|_| Some(v.clone())).collect()))
            },
        ),
        stub("current_setting", t.clone(), |a, _| {
            let names = strs(&a[0]);
            Ok(Arc::new(StringArray::from_iter(names.iter().map(
                |n| match n {
                    Some("server_version_num") => Some("160000"),
                    Some("search_path") => Some("public"),
                    Some("server_version") => Some("16.0"),
                    Some("standard_conforming_strings") => Some("on"),
                    _ => None,
                },
            ))))
        }),
        stub("quote_ident", t.clone(), |a, _| {
            Ok(Arc::new(StringArray::from_iter(
                strs(&a[0]).iter().map(|s| s.map(quote_ident)),
            )))
        }),
        stub(
            "parse_ident",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            |a, _| {
                Ok(str_list(
                    strs(&a[0])
                        .iter()
                        .map(|s| {
                            s.map(|s| {
                                s.split('.')
                                    .map(|p| p.trim_matches('"').to_string())
                                    .collect()
                            })
                        })
                        .collect(),
                ))
            },
        ),
        stub("array_lower", DataType::Int64, |a, n| {
            Ok(Arc::new(Int64Array::from_iter((0..n).map(|i| {
                list_len(&a[0], i).filter(|l| *l > 0).map(|_| 1)
            }))))
        }),
        stub("array_upper", DataType::Int64, |a, n| {
            Ok(Arc::new(Int64Array::from_iter(
                (0..n).map(|i| list_len(&a[0], i)),
            )))
        }),
    ]
}

// ---- table function pg_get_keywords() ----

#[derive(Debug)]
struct Keywords;

impl TableFunctionImpl for Keywords {
    fn call_with_args(
        &self,
        _args: datafusion::catalog::TableFunctionArgs,
    ) -> Result<Arc<dyn TableProvider>> {
        let rows: Vec<Row> = [
            ("select", "R"),
            ("from", "R"),
            ("where", "R"),
            ("table", "R"),
            ("name", "U"),
        ]
        .iter()
        .map(|(w, c)| {
            vec![
                ("word", S(w)),
                ("catcode", S(c)),
                ("catdesc", S("reserved")),
            ]
        })
        .collect();
        Ok(table(
            &[("word", Text), ("catcode", Char), ("catdesc", Text)],
            rows,
        ))
    }
}

// ---- type names: regclass and friends ----

#[derive(Debug)]
struct PgTypes;

impl TypePlanner for PgTypes {
    fn plan_type_field(&self, sql_type: &SqlType) -> Result<Option<FieldRef>> {
        if let SqlType::Regclass = sql_type {
            return Ok(Some(Arc::new(Field::new("item", DataType::UInt32, true))));
        }
        if let SqlType::Custom(name, _) = sql_type {
            let n = name.to_string().to_lowercase();
            let n = n.rsplit('.').next().unwrap_or("");
            let dt = match n {
                "regclass" | "regtype" | "regnamespace" | "oid" => Some(DataType::UInt32),
                "regproc" | "regprocedure" => Some(DataType::Utf8),
                _ => None,
            };
            return Ok(dt.map(|d| Arc::new(Field::new("item", d, true))));
        }
        Ok(None)
    }
}

/// A schema `public` that also answers the unqualified catalog names (`pg_class` without `pg_catalog.`).
#[derive(Debug)]
struct PublicWithCatalog {
    own: Arc<MemorySchemaProvider>,
    catalog: Arc<MemorySchemaProvider>,
}

#[async_trait]
impl SchemaProvider for PublicWithCatalog {
    fn table_names(&self) -> Vec<String> {
        self.own.table_names()
    }
    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        if let Some(t) = self.own.table(name).await? {
            return Ok(Some(t));
        }
        self.catalog.table(name).await
    }
    fn table_exist(&self, name: &str) -> bool {
        self.own.table_exist(name) || self.catalog.table_exist(name)
    }
    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        self.own.register_table(name, table)
    }
}

/// A session with the stub catalog installed.
pub fn new_session(mem_limit: Option<usize>) -> SessionContext {
    let (config, rt) = crate::engine::base(mem_limit);
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(rt)
        .with_default_features()
        .with_type_planner(Arc::new(PgTypes))
        .build();
    let ctx = SessionContext::new_with_state(state);
    install(&ctx);
    ctx
}

/// Register the stub tables, functions and table function on a session.
pub fn install(ctx: &SessionContext) {
    for u in udfs() {
        ctx.register_udf(u);
    }
    ctx.register_udtf("pg_get_keywords", Arc::new(Keywords));
    let cat = Arc::new(MemorySchemaProvider::new());
    for (n, t) in catalog_tables() {
        cat.register_table(n.to_string(), t).expect("register");
    }
    let public = Arc::new(MemorySchemaProvider::new());
    for (n, t) in user_data_tables() {
        public.register_table(n.to_string(), t).expect("register");
    }
    let catalog = ctx.catalog("nwdb").expect("default catalog");
    catalog
        .register_schema("pg_catalog", cat.clone())
        .expect("schema");
    catalog
        .register_schema(
            "public",
            Arc::new(PublicWithCatalog {
                own: public,
                catalog: cat,
            }),
        )
        .expect("schema");
}
