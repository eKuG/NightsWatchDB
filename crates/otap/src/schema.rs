//! What the data model allows in each payload type, and the check of a sender's
//! schema against it before any buffer of the body is decoded.
//!
//! Columns are found by name, as the reference consumer does: a column the
//! model knows must have one of its allowed types; a flat column it does not
//! know is ignored without being decoded; anything nested or exotic that is not
//! in the model is refused.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::error::{Error, invalid};

/// The value type of a column.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Ty {
    U8,
    U16,
    U32,
    U64,
    /// An id column read at any unsigned width (parent ids of attributes).
    UAny,
    I32,
    I64,
    F64,
    Bool,
    Utf8,
    Bin,
    Fixed(i32),
    /// Nanoseconds since the epoch, with no zone or UTC.
    Ts,
    /// A duration in nanoseconds.
    Dur,
}

/// Which values the `encoding` field metadata of an id column may take.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Enc {
    None,
    /// `plain` or `delta`.
    Id,
    /// `plain` or `quasidelta`.
    Parent,
}

pub(crate) enum Kind {
    Leaf(Ty, Enc),
    /// A struct whose children are leaves or lists.
    Struct(&'static [Spec]),
    /// A list of `U64` or `F64` values, never dictionary-encoded.
    List(Ty),
    /// A list of structs whose children are leaves of plain types.
    ListOfStruct(&'static [Spec]),
}

pub(crate) struct Spec {
    pub name: &'static str,
    pub kind: Kind,
}

const fn leaf(name: &'static str, ty: Ty) -> Spec {
    Spec {
        name,
        kind: Kind::Leaf(ty, Enc::None),
    }
}
const fn id(name: &'static str, ty: Ty) -> Spec {
    Spec {
        name,
        kind: Kind::Leaf(ty, Enc::Id),
    }
}
const fn parent(name: &'static str, ty: Ty) -> Spec {
    Spec {
        name,
        kind: Kind::Leaf(ty, Enc::Parent),
    }
}
const fn list(name: &'static str, ty: Ty) -> Spec {
    Spec {
        name,
        kind: Kind::List(ty),
    }
}
const fn list_of(name: &'static str, fields: &'static [Spec]) -> Spec {
    Spec {
        name,
        kind: Kind::ListOfStruct(fields),
    }
}
const fn nested(name: &'static str, fields: &'static [Spec]) -> Spec {
    Spec {
        name,
        kind: Kind::Struct(fields),
    }
}

const RESOURCE: &[Spec] = &[
    id("id", Ty::U16),
    leaf("schema_url", Ty::Utf8),
    leaf("dropped_attributes_count", Ty::U32),
];
const SCOPE: &[Spec] = &[
    id("id", Ty::U16),
    leaf("name", Ty::Utf8),
    leaf("version", Ty::Utf8),
    leaf("dropped_attributes_count", Ty::U32),
];
const STATUS: &[Spec] = &[leaf("code", Ty::I32), leaf("status_message", Ty::Utf8)];
const BODY: &[Spec] = &[
    leaf("type", Ty::U8),
    leaf("str", Ty::Utf8),
    leaf("int", Ty::I64),
    leaf("double", Ty::F64),
    leaf("bool", Ty::Bool),
    leaf("bytes", Ty::Bin),
    leaf("ser", Ty::Bin),
];

pub(crate) const SPANS: &[Spec] = &[
    id("id", Ty::U16),
    nested("resource", RESOURCE),
    nested("scope", SCOPE),
    leaf("schema_url", Ty::Utf8),
    leaf("start_time_unix_nano", Ty::Ts),
    leaf("duration_time_unix_nano", Ty::Dur),
    leaf("trace_id", Ty::Fixed(16)),
    leaf("span_id", Ty::Fixed(8)),
    leaf("trace_state", Ty::Utf8),
    leaf("parent_span_id", Ty::Fixed(8)),
    leaf("flags", Ty::U32),
    leaf("name", Ty::Utf8),
    leaf("kind", Ty::I32),
    leaf("dropped_attributes_count", Ty::U32),
    leaf("dropped_events_count", Ty::U32),
    leaf("dropped_links_count", Ty::U32),
    nested("status", STATUS),
];

pub(crate) const LOGS: &[Spec] = &[
    id("id", Ty::U16),
    nested("resource", RESOURCE),
    nested("scope", SCOPE),
    leaf("schema_url", Ty::Utf8),
    leaf("time_unix_nano", Ty::Ts),
    leaf("observed_time_unix_nano", Ty::Ts),
    leaf("trace_id", Ty::Fixed(16)),
    leaf("span_id", Ty::Fixed(8)),
    leaf("severity_number", Ty::I32),
    leaf("severity_text", Ty::Utf8),
    nested("body", BODY),
    leaf("dropped_attributes_count", Ty::U32),
    leaf("flags", Ty::U32),
    leaf("event_name", Ty::Utf8),
];

pub(crate) const METRICS: &[Spec] = &[
    id("id", Ty::U16),
    nested("resource", RESOURCE),
    nested("scope", SCOPE),
    leaf("schema_url", Ty::Utf8),
    leaf("metric_type", Ty::U8),
    leaf("name", Ty::Utf8),
    leaf("description", Ty::Utf8),
    leaf("unit", Ty::Utf8),
    leaf("aggregation_temporality", Ty::I32),
    leaf("is_monotonic", Ty::Bool),
];

const BUCKETS: &[Spec] = &[leaf("offset", Ty::I32), list("bucket_counts", Ty::U64)];
const QUANTILE: &[Spec] = &[leaf("quantile", Ty::F64), leaf("value", Ty::F64)];

pub(crate) const NUMBER_POINTS: &[Spec] = &[
    id("id", Ty::U32),
    id("parent_id", Ty::U16),
    leaf("start_time_unix_nano", Ty::Ts),
    leaf("time_unix_nano", Ty::Ts),
    leaf("int_value", Ty::I64),
    leaf("double_value", Ty::F64),
    leaf("flags", Ty::U32),
];

pub(crate) const HISTOGRAM_POINTS: &[Spec] = &[
    id("id", Ty::U32),
    id("parent_id", Ty::U16),
    leaf("start_time_unix_nano", Ty::Ts),
    leaf("time_unix_nano", Ty::Ts),
    leaf("count", Ty::U64),
    leaf("sum", Ty::F64),
    list("bucket_counts", Ty::U64),
    list("explicit_bounds", Ty::F64),
    leaf("flags", Ty::U32),
    leaf("min", Ty::F64),
    leaf("max", Ty::F64),
];

pub(crate) const EXP_HISTOGRAM_POINTS: &[Spec] = &[
    id("id", Ty::U32),
    id("parent_id", Ty::U16),
    leaf("start_time_unix_nano", Ty::Ts),
    leaf("time_unix_nano", Ty::Ts),
    leaf("count", Ty::U64),
    leaf("sum", Ty::F64),
    leaf("scale", Ty::I32),
    leaf("zero_count", Ty::U64),
    nested("positive", BUCKETS),
    nested("negative", BUCKETS),
    leaf("flags", Ty::U32),
    leaf("min", Ty::F64),
    leaf("max", Ty::F64),
    leaf("zero_threshold", Ty::F64),
];

pub(crate) const SUMMARY_POINTS: &[Spec] = &[
    id("id", Ty::U32),
    id("parent_id", Ty::U16),
    leaf("start_time_unix_nano", Ty::Ts),
    leaf("time_unix_nano", Ty::Ts),
    leaf("count", Ty::U64),
    leaf("sum", Ty::F64),
    list_of("quantile", QUANTILE),
    leaf("flags", Ty::U32),
];

pub(crate) const EXEMPLARS: &[Spec] = &[
    id("id", Ty::U32),
    parent("parent_id", Ty::U32),
    leaf("time_unix_nano", Ty::Ts),
    leaf("int_value", Ty::I64),
    leaf("double_value", Ty::F64),
    leaf("span_id", Ty::Fixed(8)),
    leaf("trace_id", Ty::Fixed(16)),
];

pub(crate) const ATTRS: &[Spec] = &[
    parent("parent_id", Ty::UAny),
    leaf("key", Ty::Utf8),
    leaf("type", Ty::U8),
    leaf("str", Ty::Utf8),
    leaf("int", Ty::I64),
    leaf("double", Ty::F64),
    leaf("bool", Ty::Bool),
    leaf("bytes", Ty::Bin),
    leaf("ser", Ty::Bin),
];

pub(crate) const EVENTS: &[Spec] = &[
    id("id", Ty::U32),
    parent("parent_id", Ty::U16),
    leaf("time_unix_nano", Ty::Ts),
    leaf("name", Ty::Utf8),
    leaf("dropped_attributes_count", Ty::U32),
];

pub(crate) const LINKS: &[Spec] = &[
    id("id", Ty::U32),
    parent("parent_id", Ty::U16),
    leaf("trace_id", Ty::Fixed(16)),
    leaf("span_id", Ty::Fixed(8)),
    leaf("trace_state", Ty::Utf8),
    leaf("dropped_attributes_count", Ty::U32),
    leaf("flags", Ty::U32),
];

/// The arrow type a leaf has when it is not dictionary-encoded.
fn native(ty: Ty) -> Option<DataType> {
    Some(match ty {
        Ty::U8 => DataType::UInt8,
        Ty::U16 => DataType::UInt16,
        Ty::U32 => DataType::UInt32,
        Ty::U64 => DataType::UInt64,
        Ty::UAny => return None,
        Ty::I32 => DataType::Int32,
        Ty::I64 => DataType::Int64,
        Ty::F64 => DataType::Float64,
        Ty::Bool => DataType::Boolean,
        Ty::Utf8 => DataType::Utf8,
        Ty::Bin => DataType::Binary,
        Ty::Fixed(n) => DataType::FixedSizeBinary(n),
        Ty::Ts => return None,
        Ty::Dur => DataType::Duration(TimeUnit::Nanosecond),
    })
}

/// Whether `dt` is an allowed plain type for `ty`.
fn plain_ok(ty: Ty, dt: &DataType) -> bool {
    match ty {
        Ty::UAny => matches!(
            dt,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        ),
        // The reference consumer accepts an unset zone, UTC and +00:00.
        Ty::Ts => matches!(
            dt,
            DataType::Timestamp(TimeUnit::Nanosecond, tz)
                if tz.as_deref().is_none_or(|z| matches!(z, "" | "UTC" | "+00:00"))
        ),
        _ => native(ty).as_ref() == Some(dt),
    }
}

/// The value type of a dictionary-encoded column of type `ty`, for the types
/// the reference consumer reads through a dictionary.
fn dict_value(ty: Ty) -> Option<DataType> {
    match ty {
        Ty::UAny => Some(DataType::UInt32),
        Ty::U32 | Ty::I32 | Ty::I64 | Ty::Utf8 | Ty::Bin | Ty::Fixed(_) | Ty::Dur => native(ty),
        _ => None,
    }
}

fn key_ok(dt: &DataType) -> bool {
    matches!(dt, DataType::UInt8 | DataType::UInt16 | DataType::UInt32)
}

/// Types of a column the model does not know that can be skipped.
fn flat(dt: &DataType) -> bool {
    use DataType::*;
    match dt {
        Dictionary(k, v) => k.is_integer() && !matches!(**v, Dictionary(..)) && flat(v),
        Boolean | Float16 | Float32 | Float64 | Utf8 | LargeUtf8 | Binary | LargeBinary
        | FixedSizeBinary(_) | Timestamp(..) | Duration(_) | Date32 | Date64 => true,
        t => t.is_integer(),
    }
}

/// What converting one flatbuffer field to Arrow's form holds besides its
/// name, metadata and children: the shared field, its type and its place in
/// its parent's list of fields, and the copies that [`compile`] makes.
const FIELD_BYTES: u64 = 128;
/// What one metadata entry holds besides its key and value: its slot in a
/// hash table that may be half empty, and two string handles.
const ENTRY_BYTES: u64 = 128;
/// What a dictionary-encoded field holds besides: its key and value types.
const DICT_BYTES: u64 = 64;

fn metadata<'a>(kvs: impl IntoIterator<Item = arrow_ipc::KeyValue<'a>>) -> u64 {
    kvs.into_iter()
        .map(|kv| {
            let len = |s: Option<&str>| s.map_or(0, |s| s.len() as u64);
            ENTRY_BYTES + len(kv.key()) + len(kv.value())
        })
        .sum()
}

fn field_cost(f: arrow_ipc::Field<'_>) -> u64 {
    let mut n = FIELD_BYTES
        + f.name().map_or(0, |s| s.len() as u64)
        + metadata(f.custom_metadata().into_iter().flatten());
    if f.dictionary().is_some() {
        n += DICT_BYTES;
    }
    if let Some(z) = f.type_as_timestamp().and_then(|t| t.timezone()) {
        n += z.len() as u64;
    }
    n.saturating_add(f.children().into_iter().flatten().map(field_cost).sum())
}

/// An upper bound of what the Arrow form of a schema holds once converted,
/// read from the flatbuffer alone. The conversion copies a field each time
/// the flatbuffer refers to it, so a field that many parents share is counted
/// once per parent; the flatbuffer verifier bounds how many there are.
pub(crate) fn cost(fb: &arrow_ipc::Schema<'_>) -> u64 {
    let fields: u64 = fb.fields().into_iter().flatten().map(field_cost).sum();
    fields.saturating_add(metadata(fb.custom_metadata().into_iter().flatten()))
}

/// Where the map and slice values (CBOR) of a table are.
#[derive(Clone, Copy)]
pub(crate) enum Ser {
    /// In the record batch buffer with this index.
    Buffer(usize),
    /// In this dictionary.
    Dict(i64),
}

/// What decoding a table of a schema costs besides its rows, read from the
/// flatbuffer schema.
#[derive(Clone, Default)]
pub(crate) struct Layout {
    /// Columns the model reads, struct children included.
    pub columns: u64,
    /// The dictionary of each of those that comes through one.
    pub dicts: Vec<i64>,
    /// The map and slice values; `None` when the table has none, or when a
    /// field before them has a layout this crate does not decode.
    pub ser: Option<Ser>,
}

/// The buffers of a field in a record batch body, without its children's;
/// `None` for a layout this crate does not decode.
fn buffers(f: &arrow_ipc::Field<'_>) -> Option<usize> {
    use arrow_ipc::Type;
    if f.dictionary().is_some() {
        return Some(2);
    }
    Some(match f.type_type() {
        Type::Null => 0,
        Type::Struct_ | Type::FixedSizeList => 1,
        Type::Utf8 | Type::Binary | Type::LargeUtf8 | Type::LargeBinary => 3,
        Type::Union
        | Type::BinaryView
        | Type::Utf8View
        | Type::ListView
        | Type::LargeListView
        | Type::RunEndEncoded => return None,
        _ => 2,
    })
}

fn visit(f: arrow_ipc::Field<'_>, spec: Option<&Spec>, at: &mut Option<usize>, l: &mut Layout) {
    let first = *at;
    *at = at.zip(buffers(&f)).map(|(a, n)| a + n);
    if let Some(s) = spec {
        l.columns += 1;
        l.dicts.extend(f.dictionary().map(|d| d.id()));
        if s.name == "ser" {
            l.ser = match f.dictionary() {
                Some(d) => Some(Ser::Dict(d.id())),
                // Validity, offsets, values.
                None => first.map(|a| Ser::Buffer(a + 2)),
            };
        }
    }
    let children: &[Spec] = match spec.map(|s| &s.kind) {
        Some(Kind::Struct(c)) => c,
        _ => &[],
    };
    for c in f.children().into_iter().flatten() {
        let cs = c.name().and_then(|n| children.iter().find(|s| s.name == n));
        visit(c, cs, at, l);
    }
}

/// The layout of `table` in schema `fb`.
pub(crate) fn layout(table: &[Spec], fb: &arrow_ipc::Schema<'_>) -> Layout {
    let mut l = Layout::default();
    let mut at = Some(0);
    for f in fb.fields().into_iter().flatten() {
        let spec = f.name().and_then(|n| table.iter().find(|s| s.name == n));
        visit(f, spec, &mut at, &mut l);
    }
    l
}

/// Where a dictionary-encoded column gets its values.
#[derive(Clone, Copy)]
pub(crate) struct DictRef {
    pub id: i64,
}

/// The outcome of checking one schema: how to decode and read bodies.
pub(crate) struct Plan {
    /// The schema the bodies are decoded with: every dictionary-typed field
    /// replaced by its key type.
    pub schema: SchemaRef,
    /// Indices of the top-level columns to decode; the others are skipped.
    pub proj: Vec<usize>,
    /// Dictionary columns by path (`name` or `struct.child`).
    pub dict_of: HashMap<String, DictRef>,
    /// Dictionaries to keep, with the type of their values.
    pub keep: HashMap<i64, DataType>,
    /// Dictionaries only ignored columns use: their batches are accepted and dropped.
    pub skip: HashSet<i64>,
    /// Paths of id columns whose `encoding` metadata says `plain`.
    pub plain: HashSet<String>,
    pub layout: Layout,
}

fn replace_dict(f: &Field) -> Field {
    let dt = match f.data_type() {
        DataType::Dictionary(k, _) => (**k).clone(),
        DataType::Struct(children) => DataType::Struct(
            children
                .iter()
                .map(|c| Arc::new(replace_dict(c)))
                .collect::<Vec<_>>()
                .into(),
        ),
        t => t.clone(),
    };
    // The reference consumer reads a null as the default whatever the field says.
    f.clone().with_data_type(dt).with_nullable(true)
}

/// The dictionary id of field `i` of a flatbuffer field list.
fn fb_dict_id(fb: &arrow_ipc::Field<'_>) -> Result<i64, Error> {
    fb.dictionary()
        .map(|d| d.id())
        .ok_or_else(|| invalid("schema: a dictionary field has no dictionary id"))
}

struct Checker<'a> {
    plan: &'a mut Plan,
}

impl Checker<'_> {
    fn leaf(
        &mut self,
        path: &str,
        f: &Field,
        fb: &arrow_ipc::Field<'_>,
        ty: Ty,
        enc: Enc,
    ) -> Result<(), Error> {
        match f.data_type() {
            DataType::Dictionary(k, v) => {
                if !key_ok(k) || dict_value(ty).as_ref() != Some(&**v) {
                    return Err(invalid(format!(
                        "schema: column {path} has a type the model does not allow"
                    )));
                }
                let id = fb_dict_id(fb)?;
                if let Some(old) = self.plan.keep.insert(id, (**v).clone())
                    && old != **v
                {
                    return Err(invalid(format!(
                        "schema: dictionary {id} is used with two value types"
                    )));
                }
                self.plan.dict_of.insert(path.to_string(), DictRef { id });
            }
            dt if plain_ok(ty, dt) => {}
            _ => {
                return Err(invalid(format!(
                    "schema: column {path} has a type the model does not allow"
                )));
            }
        }
        if enc == Enc::None {
            return Ok(());
        }
        match (enc, f.metadata().get("encoding").map(String::as_str)) {
            (_, None) => {}
            (Enc::Id, Some("plain" | "delta")) | (Enc::Parent, Some("plain" | "quasidelta")) => {}
            _ => {
                return Err(invalid(format!(
                    "schema: column {path} has an encoding the model does not allow"
                )));
            }
        }
        if f.metadata().get("encoding").map(String::as_str) == Some("plain") {
            self.plan.plain.insert(path.to_string());
        }
        Ok(())
    }

    fn bad(path: &str) -> Error {
        invalid(format!(
            "schema: column {path} has a type the model does not allow"
        ))
    }

    /// A list of plain values of `ty`.
    fn list(path: &str, f: &Field, ty: Ty) -> Result<(), Error> {
        match f.data_type() {
            DataType::List(item) if native(ty).as_ref() == Some(item.data_type()) => Ok(()),
            _ => Err(Self::bad(path)),
        }
    }

    /// A list of structs whose children are plain values the model knows.
    fn list_of(path: &str, f: &Field, children: &[Spec]) -> Result<(), Error> {
        let DataType::List(item) = f.data_type() else {
            return Err(Self::bad(path));
        };
        let DataType::Struct(fields) = item.data_type() else {
            return Err(Self::bad(path));
        };
        no_duplicates(fields.iter().map(|c| c.name().as_str()))?;
        for c in fields {
            let ty = children
                .iter()
                .find(|s| s.name == c.name())
                .and_then(|s| match s.kind {
                    Kind::Leaf(ty, _) => Some(ty),
                    _ => None,
                })
                .ok_or_else(|| Self::bad(&format!("{path}.{}", c.name())))?;
            if !plain_ok(ty, c.data_type()) {
                return Err(Self::bad(&format!("{path}.{}", c.name())));
            }
        }
        Ok(())
    }
}

fn no_duplicates<'a>(names: impl Iterator<Item = &'a str>) -> Result<(), Error> {
    let mut seen = HashSet::new();
    for n in names {
        if !seen.insert(n) {
            return Err(invalid(format!("schema: column {n} appears twice")));
        }
    }
    Ok(())
}

/// Checks `schema` (and its flatbuffer form, which carries the dictionary
/// ids) against `table`.
pub(crate) fn compile(
    table: &'static [Spec],
    schema: &Schema,
    fb: &arrow_ipc::Schema<'_>,
) -> Result<Plan, Error> {
    let fb_fields = fb.fields().ok_or_else(|| invalid("schema: no fields"))?;
    if fb_fields.len() != schema.fields().len() {
        return Err(invalid("schema: field count mismatch"));
    }
    no_duplicates(schema.fields().iter().map(|f| f.name().as_str()))?;
    let mut plan = Plan {
        schema: Arc::new(Schema::new(
            schema
                .fields()
                .iter()
                .map(|f| replace_dict(f))
                .collect::<Vec<_>>(),
        )),
        proj: Vec::new(),
        dict_of: HashMap::new(),
        keep: HashMap::new(),
        skip: HashSet::new(),
        plain: HashSet::new(),
        layout: layout(table, fb),
    };
    let mut skipped = Vec::new();
    let mut ck = Checker { plan: &mut plan };
    for (i, f) in schema.fields().iter().enumerate() {
        let ffb = fb_fields.get(i);
        let Some(spec) = table.iter().find(|s| s.name == f.name()) else {
            if !flat(f.data_type()) {
                return Err(invalid(format!(
                    "schema: unknown column {} is not flat",
                    f.name()
                )));
            }
            if matches!(f.data_type(), DataType::Dictionary(..)) {
                skipped.push(fb_dict_id(&ffb)?);
            }
            continue;
        };
        ck.plan.proj.push(i);
        match &spec.kind {
            Kind::Leaf(ty, enc) => ck.leaf(spec.name, f, &ffb, *ty, *enc)?,
            Kind::Struct(children) => {
                let DataType::Struct(fields) = f.data_type() else {
                    return Err(invalid(format!(
                        "schema: column {} is not a struct",
                        spec.name
                    )));
                };
                let fb_children = ffb
                    .children()
                    .filter(|c| c.len() == fields.len())
                    .ok_or_else(|| invalid("schema: struct children mismatch"))?;
                no_duplicates(fields.iter().map(|c| c.name().as_str()))?;
                for (j, c) in fields.iter().enumerate() {
                    let Some(cs) = children.iter().find(|s| s.name == c.name()) else {
                        return Err(invalid(format!(
                            "schema: unknown column {}.{}",
                            spec.name,
                            c.name()
                        )));
                    };
                    let path = format!("{}.{}", spec.name, cs.name);
                    match &cs.kind {
                        Kind::Leaf(ty, enc) => {
                            ck.leaf(&path, c, &fb_children.get(j), *ty, *enc)?;
                        }
                        Kind::List(ty) => Checker::list(&path, c, *ty)?,
                        _ => unreachable!("the model has no struct inside a struct"),
                    }
                }
            }
            Kind::List(ty) => Checker::list(spec.name, f, *ty)?,
            Kind::ListOfStruct(children) => Checker::list_of(spec.name, f, children)?,
        }
    }
    for id in skipped {
        if !plan.keep.contains_key(&id) {
            plan.skip.insert(id);
        }
    }
    Ok(plan)
}
