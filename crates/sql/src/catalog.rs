//! The catalog clients introspect: `pg_catalog` and `information_schema`, generated from the tables of
//! one statement, with PostgreSQL type names.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Float32Array, Int16Array, Int16Builder, Int32Array, ListBuilder,
    RecordBatch, StringArray, StringBuilder, TimestampMicrosecondArray, UInt32Array, UInt32Builder,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, TimeUnit};
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider, TableFunctionImpl, TableProvider};
use datafusion::common::Result;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::planner::TypePlanner;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::DataType as SqlType;

mod columns;

use crate::bounded;
use crate::functions::{self, SETTINGS, TYPES, pg_type_oid};
use crate::scan::Provider;
use crate::table::Table;

/// Column kinds of the catalog tables.
#[derive(Clone, Copy)]
enum T {
    Oid,
    Text,
    Char,
    Int2,
    Int4,
    F4,
    Bool,
    TextArr,
    Int2Arr,
    OidArr,
    Tstz,
}

impl T {
    fn dt(self) -> DataType {
        let list = |t| DataType::List(Arc::new(Field::new("item", t, true)));
        match self {
            T::Oid => DataType::UInt32,
            T::Text | T::Char => DataType::Utf8,
            T::Int2 => DataType::Int16,
            T::Int4 => DataType::Int32,
            T::F4 => DataType::Float32,
            T::Bool => DataType::Boolean,
            T::TextArr => list(DataType::Utf8),
            T::Int2Arr => list(DataType::Int16),
            T::OidArr => list(DataType::UInt32),
            T::Tstz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        }
    }
}

/// A cell value of a catalog row.
#[derive(Clone)]
enum C {
    /// An integer (any integer or oid column).
    I(i64),
    /// Text.
    S(&'static str),
    /// Owned text.
    O(String),
    /// Boolean.
    B(bool),
}

use C::{B, I, O, S};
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
        F4 => Arc::new(Float32Array::from_iter(
            cells.iter().map(|c| int(c).map(|v| v as f32)),
        )),
        Bool => Arc::new(BooleanArray::from_iter(cells.iter().map(|c| match c {
            Some(B(b)) => Some(*b),
            _ => Some(false),
        }))),
        Text => Arc::new(StringArray::from_iter(cells.iter().map(|c| match c {
            Some(S(s)) => Some(s.to_string()),
            Some(O(s)) => Some(s.clone()),
            _ => None,
        }))),
        Char => Arc::new(StringArray::from_iter(cells.iter().map(|c| match c {
            Some(S(s)) => Some(s.to_string()),
            Some(O(s)) => Some(s.clone()),
            _ => Some(String::new()),
        }))),
        TextArr => {
            let mut b = ListBuilder::new(StringBuilder::new());
            cells.iter().for_each(|_| b.append_null());
            Arc::new(b.finish())
        }
        Int2Arr => {
            let mut b = ListBuilder::new(Int16Builder::new());
            cells.iter().for_each(|_| b.append_null());
            Arc::new(b.finish())
        }
        OidArr => {
            let mut b = ListBuilder::new(UInt32Builder::new());
            cells.iter().for_each(|_| b.append_null());
            Arc::new(b.finish())
        }
        Tstz => Arc::new(TimestampMicrosecondArray::new_null(cells.len()).with_timezone("UTC")),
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
                    .map(|r| r.iter().find(|(k, _)| k == n).map(|(_, c)| c.clone()))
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

/// The tables of one statement as the catalog sees them. A table's oid is its position plus
/// [`TABLE_OID_BASE`]; a column's `attnum` is its position plus one; so both are stable while the source
/// lists its tables in the same order.
pub(crate) struct Info {
    name: String,
    oid: i64,
    schema: SchemaRef,
}

/// The oid of the first table.
pub(crate) const TABLE_OID_BASE: i64 = 16385;

pub(crate) fn infos(tables: &[Arc<dyn Table>]) -> Vec<Info> {
    tables
        .iter()
        .enumerate()
        .map(|(i, t)| Info {
            name: t.name().to_string(),
            oid: TABLE_OID_BASE + i as i64,
            schema: t.schema(),
        })
        .collect()
}

fn catalog_tables(infos: &[Info]) -> Vec<(&'static str, Arc<dyn TableProvider>)> {
    let attrs: Vec<Row> = infos
        .iter()
        .flat_map(|t| {
            t.schema.fields().iter().enumerate().map(|(i, f)| {
                let oid = pg_type_oid(f.data_type());
                let ty = TYPES.iter().find(|t| t.oid == oid).expect("a listed type");
                vec![
                    ("attrelid", I(t.oid)),
                    ("attstattarget", I(-1)),
                    ("attname", O(f.name().clone())),
                    ("atttypid", I(oid)),
                    ("attlen", I(ty.len)),
                    ("attnum", I(i as i64 + 1)),
                    ("attndims", I((ty.elem != 0) as i64)),
                    ("atttypmod", I(-1)),
                    ("attbyval", B(ty.by_val())),
                    ("attalign", O(ty.align.to_string())),
                    ("attnotnull", B(!f.is_nullable())),
                    ("attstorage", O(ty.storage.to_string())),
                    ("attidentity", S("")),
                    ("attgenerated", S("")),
                    ("attislocal", B(true)),
                ]
            })
        })
        .collect();
    let types: Vec<Row> = TYPES
        .iter()
        .map(|t| {
            vec![
                ("oid", I(t.oid)),
                ("typname", S(t.name)),
                ("typnamespace", I(11)),
                ("typowner", I(10)),
                ("typlen", I(t.len)),
                ("typbyval", B(t.by_val())),
                ("typtype", S("b")),
                ("typcategory", O(t.category.to_string())),
                ("typispreferred", B(t.preferred)),
                ("typisdefined", B(true)),
                ("typdelim", S(",")),
                ("typelem", I(t.elem)),
                ("typarray", I(t.array)),
                ("typinput", O(t.func("in"))),
                ("typoutput", O(t.func("out"))),
                ("typreceive", O(t.func("recv"))),
                ("typsend", O(t.func("send"))),
                ("typalign", O(t.align.to_string())),
                ("typstorage", O(t.storage.to_string())),
                ("typtypmod", I(-1)),
                ("typcollation", I(t.collation)),
            ]
        })
        .collect();
    let class_rows: Vec<Row> = infos
        .iter()
        .map(|t| {
            vec![
                ("oid", I(t.oid)),
                ("relname", O(t.name.clone())),
                ("relnamespace", I(2200)),
                ("relowner", I(10)),
                ("relkind", S("r")),
                ("relpersistence", S("p")),
                ("relreplident", S("d")),
                ("relnatts", I(t.schema.fields().len() as i64)),
            ]
        })
        .collect();
    let setting_rows: Vec<Row> = SETTINGS
        .iter()
        .map(|(k, v)| {
            vec![
                ("name", S(k)),
                ("setting", S(v)),
                ("reset_val", S(v)),
                ("boot_val", S(v)),
                ("vartype", S("string")),
                ("context", S("user")),
            ]
        })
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
                class_rows,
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
                    ("typoutput", Text),
                    ("typreceive", Text),
                    ("typsend", Text),
                    ("typalign", Char),
                    ("typstorage", Char),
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
                setting_rows,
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
                columns::PG_ROLES,
                vec![vec![
                    ("oid", I(10)),
                    ("rolname", S("nwdb")),
                    ("rolsuper", B(false)),
                    ("rolinherit", B(true)),
                    ("rolcanlogin", B(true)),
                    ("rolconnlimit", I(-1)),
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
        ("pg_proc", table(columns::PG_PROC, vec![])),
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
        ("pg_extension", table(columns::PG_EXTENSION, vec![])),
        ("pg_trigger", table(columns::PG_TRIGGER, vec![])),
        ("pg_policies", table(columns::PG_POLICIES, vec![])),
        ("pg_aggregate", table(columns::PG_AGGREGATE, vec![])),
        ("pg_tablespace", table(columns::PG_TABLESPACE, vec![])),
        ("pg_rewrite", table(columns::PG_REWRITE, vec![])),
        ("pg_event_trigger", table(columns::PG_EVENT_TRIGGER, vec![])),
        ("pg_subscription", table(columns::PG_SUBSCRIPTION, vec![])),
        (
            "pg_available_extensions",
            table(columns::PG_AVAILABLE_EXTENSIONS, vec![]),
        ),
        (
            "pg_foreign_data_wrapper",
            table(columns::PG_FOREIGN_DATA_WRAPPER, vec![]),
        ),
        (
            "pg_foreign_server",
            table(columns::PG_FOREIGN_SERVER, vec![]),
        ),
        ("pg_shdescription", table(columns::PG_SHDESCRIPTION, vec![])),
        ("pg_auth_members", table(columns::PG_AUTH_MEMBERS, vec![])),
        ("pg_conversion", table(columns::PG_CONVERSION, vec![])),
        ("pg_language", table(columns::PG_LANGUAGE, vec![])),
        ("pg_opclass", table(columns::PG_OPCLASS, vec![])),
        ("pg_opfamily", table(columns::PG_OPFAMILY, vec![])),
    ]
}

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

#[derive(Debug)]
pub(crate) struct PgTypes;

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

/// `information_schema` for clients that list tables and columns (Grafana, JDBC drivers): PostgreSQL
/// type names, one-based positions, the tables of the statement only.
fn information_schema(infos: &[Info]) -> Vec<(&'static str, Arc<dyn TableProvider>)> {
    let tables: Vec<Row> = infos
        .iter()
        .map(|t| {
            vec![
                ("table_catalog", S("nwdb")),
                ("table_schema", S("public")),
                ("table_name", O(t.name.clone())),
                ("table_type", S("BASE TABLE")),
                ("is_insertable_into", S("NO")),
                ("is_typed", S("NO")),
            ]
        })
        .collect();
    let columns: Vec<Row> = infos
        .iter()
        .flat_map(|t| {
            t.schema.fields().iter().enumerate().map(|(i, f)| {
                let oid = pg_type_oid(f.data_type());
                let ty = TYPES.iter().find(|t| t.oid == oid);
                vec![
                    ("table_catalog", S("nwdb")),
                    ("table_schema", S("public")),
                    ("table_name", O(t.name.clone())),
                    ("column_name", O(f.name().clone())),
                    ("ordinal_position", I(i as i64 + 1)),
                    ("is_nullable", S(if f.is_nullable() { "YES" } else { "NO" })),
                    ("data_type", S(ty.map_or("text", |t| t.sql_name))),
                    ("udt_catalog", S("nwdb")),
                    ("udt_schema", S("pg_catalog")),
                    ("udt_name", S(ty.map_or("text", |t| t.name))),
                ]
            })
        })
        .collect();
    vec![
        (
            "tables",
            table(
                &[
                    ("table_catalog", Text),
                    ("table_schema", Text),
                    ("table_name", Text),
                    ("table_type", Text),
                    ("is_insertable_into", Text),
                    ("is_typed", Text),
                ],
                tables,
            ),
        ),
        (
            "columns",
            table(
                &[
                    ("table_catalog", Text),
                    ("table_schema", Text),
                    ("table_name", Text),
                    ("column_name", Text),
                    ("ordinal_position", Int4),
                    ("column_default", Text),
                    ("is_nullable", Text),
                    ("data_type", Text),
                    ("character_maximum_length", Int4),
                    ("udt_catalog", Text),
                    ("udt_schema", Text),
                    ("udt_name", Text),
                ],
                columns,
            ),
        ),
        (
            "schemata",
            table(
                &[
                    ("catalog_name", Text),
                    ("schema_name", Text),
                    ("schema_owner", Text),
                ],
                ["pg_catalog", "information_schema", "public"]
                    .iter()
                    .map(|s| {
                        vec![
                            ("catalog_name", S("nwdb")),
                            ("schema_name", S(s)),
                            ("schema_owner", S("nwdb")),
                        ]
                    })
                    .collect(),
            ),
        ),
    ]
}

/// Register the tables of one statement, the catalogs and the catalog functions on a fresh session.
pub(crate) fn install(
    ctx: &SessionContext,
    tables: &[Arc<dyn Table>],
    state_bytes: Arc<AtomicUsize>,
    memory_bytes: usize,
) {
    for u in functions::udfs() {
        ctx.register_udf(u);
    }
    bounded::install(ctx, memory_bytes);
    ctx.register_udtf("pg_get_keywords", Arc::new(Keywords));
    let infos = infos(tables);
    ctx.register_udf(functions::regclass_udf(
        infos.iter().map(|i| (i.name.clone(), i.oid)).collect(),
    ));
    let pg = Arc::new(MemorySchemaProvider::new());
    for (n, t) in catalog_tables(&infos) {
        pg.register_table(n.to_string(), t).expect("register");
    }
    let info = Arc::new(MemorySchemaProvider::new());
    for (n, t) in information_schema(&infos) {
        info.register_table(n.to_string(), t).expect("register");
    }
    let public = Arc::new(MemorySchemaProvider::new());
    for t in tables {
        public
            .register_table(
                t.name().to_string(),
                Arc::new(Provider::new(t.clone(), state_bytes.clone())),
            )
            .expect("register");
    }
    let catalog = ctx.catalog("nwdb").expect("default catalog");
    catalog
        .register_schema("pg_catalog", pg.clone())
        .expect("schema");
    catalog
        .register_schema("information_schema", info)
        .expect("schema");
    catalog
        .register_schema(
            "public",
            Arc::new(PublicWithCatalog {
                own: public,
                catalog: pg,
            }),
        )
        .expect("schema");
}
