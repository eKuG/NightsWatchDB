//! The conversions from the engine's column types to the SQL-facing ones. Every table uses these and
//! nothing else; the rules are listed in the README.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::builder::StringBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt8Type, UInt32Type, UInt64Type};
use arrow_array::{
    Array, ArrayRef, Int16Array, Int64Array, ListArray, StringArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, TimeUnit};
use nwdb_otlp::{
    write_any_value, write_attrs, write_events, write_exemplars, write_links, write_resource,
    write_scope_attrs,
};

use crate::{ErrorClass, SqlError};

/// How a SQL column is made from its engine column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Conv {
    /// The same values and type.
    Copy,
    /// Fixed-size binary id to lower-case hex text.
    Hex,
    /// Nanoseconds to a timestamp in UTC; an unset time (0) and a value that is not a time after the
    /// epoch (below 0) are NULL.
    Time,
    /// A dictionary of text to plain text.
    Dict,
    /// An unsigned integer (or a list of them) to the next signed type that holds it.
    Unsigned,
    /// A value in the engine's binary encoding to JSON text.
    Json(Render),
}

/// Which renderer of `nwdb-otlp` turns a stored value into JSON text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Render {
    /// `write_attrs`: length-prefixed key-value messages, as an object.
    Attrs,
    /// `write_any_value`: one value.
    Any,
    /// `write_resource`.
    Resource,
    /// `write_scope_attrs`.
    Scope,
    /// `write_events`.
    Events,
    /// `write_links`.
    Links,
    /// `write_exemplars`.
    Exemplars,
}

/// The SQL type of a column whose engine column has type `src`.
pub(crate) fn sql_type(src: &DataType, conv: Conv) -> DataType {
    match conv {
        Conv::Copy => src.clone(),
        Conv::Hex | Conv::Json(_) => DataType::Utf8,
        Conv::Time => DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        Conv::Dict => match src {
            DataType::Dictionary(_, value) => (**value).clone(),
            other => other.clone(),
        },
        Conv::Unsigned => signed(src),
    }
}

fn signed(t: &DataType) -> DataType {
    match t {
        DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt32 | DataType::UInt64 => DataType::Int64,
        DataType::List(f) => DataType::List(Arc::new(Field::new(
            f.name(),
            signed(f.data_type()),
            f.is_nullable(),
        ))),
        other => other.clone(),
    }
}

fn internal(message: String) -> SqlError {
    SqlError::new(ErrorClass::Internal, message)
}

fn wrong_type(name: &str, array: &ArrayRef) -> SqlError {
    internal(format!(
        "column `{name}` has the unexpected engine type {}",
        array.data_type()
    ))
}

/// Converts the engine's column `array` for the SQL column `name`. `rendered` counts the values passed to
/// a JSON renderer.
pub(crate) fn convert(
    conv: Conv,
    name: &str,
    array: &ArrayRef,
    rendered: &AtomicU64,
) -> Result<ArrayRef, SqlError> {
    match conv {
        Conv::Copy => Ok(array.clone()),
        Conv::Hex => hex(name, array),
        Conv::Time => time(name, array),
        Conv::Dict => dict(name, array),
        Conv::Unsigned => unsigned(name, array),
        Conv::Json(kind) => json(kind, name, array, rendered),
    }
}

const DIGITS: &[u8; 16] = b"0123456789abcdef";

fn hex(name: &str, array: &ArrayRef) -> Result<ArrayRef, SqlError> {
    let ids = array
        .as_fixed_size_binary_opt()
        .ok_or_else(|| wrong_type(name, array))?;
    let width = ids.value_length() as usize;
    let mut out = StringBuilder::with_capacity(ids.len(), ids.len() * width * 2);
    let mut text = String::with_capacity(width * 2);
    for id in ids.iter() {
        match id {
            None => out.append_null(),
            Some(bytes) => {
                text.clear();
                for b in bytes {
                    text.push(DIGITS[usize::from(b >> 4)] as char);
                    text.push(DIGITS[usize::from(b & 15)] as char);
                }
                out.append_value(&text);
            }
        }
    }
    Ok(Arc::new(out.finish()))
}

fn time(name: &str, array: &ArrayRef) -> Result<ArrayRef, SqlError> {
    let ns = array
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| wrong_type(name, array))?;
    let out: TimestampNanosecondArray = ns.iter().map(|v| v.filter(|&v| v > 0)).collect();
    Ok(Arc::new(out.with_timezone("UTC")))
}

fn dict(name: &str, array: &ArrayRef) -> Result<ArrayRef, SqlError> {
    let Some(d) = array.as_any_dictionary_opt() else {
        // Already plain text.
        return Ok(array.clone());
    };
    let keys = d
        .keys()
        .as_primitive_opt::<Int32Type>()
        .ok_or_else(|| wrong_type(name, array))?;
    let values = d
        .values()
        .as_string_opt::<i32>()
        .ok_or_else(|| wrong_type(name, array))?;
    let out: StringArray = keys
        .iter()
        .map(|k| {
            k.map(|k| k as usize)
                .filter(|&k| !values.is_null(k))
                .map(|k| values.value(k))
        })
        .collect();
    Ok(Arc::new(out))
}

fn unsigned(name: &str, array: &ArrayRef) -> Result<ArrayRef, SqlError> {
    match array.data_type() {
        DataType::UInt8 => {
            let a = array.as_primitive::<UInt8Type>();
            let out: Int16Array = a.iter().map(|v| v.map(i16::from)).collect();
            Ok(Arc::new(out))
        }
        DataType::UInt32 => {
            let a = array.as_primitive::<UInt32Type>();
            let out: Int64Array = a.iter().map(|v| v.map(i64::from)).collect();
            Ok(Arc::new(out))
        }
        DataType::UInt64 => {
            let a = array.as_primitive::<UInt64Type>();
            let mut out = Vec::with_capacity(a.len());
            for v in a.iter() {
                out.push(match v {
                    None => None,
                    Some(v) => Some(i64::try_from(v).map_err(|_| {
                        internal(format!(
                            "column `{name}` holds {v}, which is more than the largest BIGINT ({})",
                            i64::MAX
                        ))
                    })?),
                });
            }
            Ok(Arc::new(Int64Array::from(out)))
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let values = unsigned(name, list.values())?;
            let field = Arc::new(Field::new(
                "item",
                values.data_type().clone(),
                match list.data_type() {
                    DataType::List(f) => f.is_nullable(),
                    _ => true,
                },
            ));
            let out =
                ListArray::try_new(field, list.offsets().clone(), values, list.nulls().cloned())
                    .map_err(|e| internal(format!("column `{name}`: {e}")))?;
            Ok(Arc::new(out))
        }
        _ => Ok(array.clone()),
    }
}

fn render(kind: Render, bytes: &[u8], out: &mut Vec<u8>) {
    // Writing to a vector cannot fail.
    let _ = match kind {
        Render::Attrs => write_attrs(out, bytes),
        Render::Any => write_any_value(out, bytes),
        Render::Resource => write_resource(out, bytes),
        Render::Scope => write_scope_attrs(out, bytes),
        Render::Events => write_events(out, bytes),
        Render::Links => write_links(out, bytes),
        Render::Exemplars => write_exemplars(out, bytes),
    };
}

fn json(
    kind: Render,
    name: &str,
    array: &ArrayRef,
    rendered: &AtomicU64,
) -> Result<ArrayRef, SqlError> {
    let mut buf = Vec::new();
    let mut text = |bytes: &[u8]| -> Result<String, SqlError> {
        buf.clear();
        render(kind, bytes, &mut buf);
        rendered.fetch_add(1, Ordering::Relaxed);
        String::from_utf8(std::mem::take(&mut buf))
            .map_err(|_| internal(format!("column `{name}`: the renderer wrote invalid text")))
    };
    if let Some(d) = array.as_any_dictionary_opt() {
        // Each distinct value is rendered once, however many rows use it.
        let keys = d
            .keys()
            .as_primitive_opt::<Int32Type>()
            .ok_or_else(|| wrong_type(name, array))?;
        let values = d
            .values()
            .as_binary_opt::<i64>()
            .ok_or_else(|| wrong_type(name, array))?;
        let mut done: Vec<Option<String>> = vec![None; values.len()];
        let mut out = StringBuilder::with_capacity(keys.len(), 0);
        for k in keys.iter() {
            match k.map(|k| k as usize).filter(|&k| !values.is_null(k)) {
                None => out.append_null(),
                Some(k) => {
                    if done[k].is_none() {
                        done[k] = Some(text(values.value(k))?);
                    }
                    out.append_value(done[k].as_deref().unwrap_or_default());
                }
            }
        }
        return Ok(Arc::new(out.finish()));
    }
    let values = array
        .as_binary_opt::<i64>()
        .ok_or_else(|| wrong_type(name, array))?;
    let mut out = StringBuilder::with_capacity(values.len(), 0);
    for v in values.iter() {
        match v {
            None => out.append_null(),
            Some(bytes) => out.append_value(text(bytes)?),
        }
    }
    Ok(Arc::new(out.finish()))
}
