//! Arrow values to PostgreSQL values and back: text and binary, for the types the wire supports.

use std::fmt::{self, Write as _};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::{Buf, BufMut, BytesMut};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

/// Microseconds from 1970-01-01 to 2000-01-01, the epoch of binary timestamps.
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;
/// The wire carries timestamps from 0001-01-01 to 9999-12-31 23:59:59.999999.
const MIN_MICROS: i64 = -62_135_596_800_000_000;
const MAX_MICROS: i64 = 253_402_300_799_999_999;

/// A value type the wire knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Scalar {
    Bool,
    I16,
    I32,
    I64,
    Oid,
    F32,
    F64,
    Text,
    /// A timestamp; true when it has a time zone (always UTC).
    Ts(bool),
}

/// How a column or parameter travels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    /// The Arrow Null type: text, every value NULL.
    Null,
    Plain(Scalar),
    Array(Scalar),
    /// A type the wire does not know: sent as text, text format only.
    Other,
}

/// A failure while converting one value.
#[derive(Debug)]
pub(super) struct CellError {
    pub code: &'static str,
    pub message: String,
}

fn cell_error(code: &'static str, message: impl Into<String>) -> CellError {
    CellError {
        code,
        message: message.into(),
    }
}

impl Scalar {
    fn oid(self) -> u32 {
        match self {
            Scalar::Bool => 16,
            Scalar::I16 => 21,
            Scalar::I32 => 23,
            Scalar::I64 => 20,
            Scalar::Oid => 26,
            Scalar::F32 => 700,
            Scalar::F64 => 701,
            Scalar::Text => 25,
            Scalar::Ts(true) => 1184,
            Scalar::Ts(false) => 1114,
        }
    }

    fn array_oid(self) -> u32 {
        match self {
            Scalar::Bool => 1000,
            Scalar::I16 => 1005,
            Scalar::I32 => 1007,
            Scalar::I64 => 1016,
            Scalar::Oid => 1028,
            Scalar::F32 => 1021,
            Scalar::F64 => 1022,
            Scalar::Text => 1009,
            Scalar::Ts(true) => 1185,
            Scalar::Ts(false) => 1115,
        }
    }

    fn size(self) -> i16 {
        match self {
            Scalar::Bool => 1,
            Scalar::I16 => 2,
            Scalar::I32 | Scalar::Oid | Scalar::F32 => 4,
            Scalar::I64 | Scalar::F64 | Scalar::Ts(_) => 8,
            Scalar::Text => -1,
        }
    }

    const ALL: [Scalar; 10] = [
        Scalar::Bool,
        Scalar::I16,
        Scalar::I32,
        Scalar::I64,
        Scalar::Oid,
        Scalar::F32,
        Scalar::F64,
        Scalar::Text,
        Scalar::Ts(true),
        Scalar::Ts(false),
    ];
}

impl Kind {
    /// The type oid announced for the column.
    pub fn oid(self) -> u32 {
        match self {
            Kind::Plain(s) => s.oid(),
            Kind::Array(s) => s.array_oid(),
            Kind::Null | Kind::Other => 25,
        }
    }

    /// `pg_type.typlen`: -1 for everything that is not fixed width.
    pub fn size(self) -> i16 {
        match self {
            Kind::Plain(s) => s.size(),
            _ => -1,
        }
    }

    /// Whether a client may ask for the binary format.
    pub fn binary_ok(self) -> bool {
        !matches!(self, Kind::Other)
    }

    /// The kind a type oid names (a declared parameter type). `varchar` is text; an oid the wire does
    /// not know is `Other`; 0 means unspecified.
    pub fn from_oid(oid: u32) -> Option<Kind> {
        if oid == 0 {
            return None;
        }
        if oid == 1043 {
            return Some(Kind::Plain(Scalar::Text));
        }
        Some(
            Scalar::ALL
                .iter()
                .find_map(|s| {
                    if s.oid() == oid {
                        Some(Kind::Plain(*s))
                    } else if s.array_oid() == oid {
                        Some(Kind::Array(*s))
                    } else {
                        None
                    }
                })
                .unwrap_or(Kind::Other),
        )
    }

    /// The Arrow type the planner is told for a parameter declared with this kind.
    pub fn hint(self) -> Option<DataType> {
        let one = |s: Scalar| match s {
            Scalar::Bool => DataType::Boolean,
            Scalar::I16 => DataType::Int16,
            Scalar::I32 => DataType::Int32,
            Scalar::I64 => DataType::Int64,
            Scalar::Oid => DataType::UInt32,
            Scalar::F32 => DataType::Float32,
            Scalar::F64 => DataType::Float64,
            Scalar::Text => DataType::Utf8,
            Scalar::Ts(true) => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Scalar::Ts(false) => DataType::Timestamp(TimeUnit::Microsecond, None),
        };
        match self {
            Kind::Plain(s) => Some(one(s)),
            Kind::Array(s) => Some(DataType::List(Field::new("item", one(s), true).into())),
            _ => None,
        }
    }
}

fn scalar_of(dt: &DataType) -> Option<Scalar> {
    Some(match dt {
        DataType::Boolean => Scalar::Bool,
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => Scalar::I16,
        DataType::Int32 | DataType::UInt16 => Scalar::I32,
        DataType::Int64 | DataType::UInt64 => Scalar::I64,
        DataType::UInt32 => Scalar::Oid,
        DataType::Float32 => Scalar::F32,
        DataType::Float64 => Scalar::F64,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Scalar::Text,
        DataType::Timestamp(_, None) => Scalar::Ts(false),
        DataType::Timestamp(_, Some(tz)) if matches!(&**tz, "UTC" | "+00:00" | "Z") => {
            Scalar::Ts(true)
        }
        _ => return None,
    })
}

/// How a column of this Arrow type is sent.
pub(super) fn kind_of(dt: &DataType) -> Kind {
    match dt {
        DataType::Null => Kind::Null,
        DataType::List(f) | DataType::LargeList(f) => {
            scalar_of(f.data_type()).map_or(Kind::Other, Kind::Array)
        }
        other => scalar_of(other).map_or(Kind::Other, Kind::Plain),
    }
}

/// One result column as the client is told about it.
pub(super) struct Col {
    pub name: String,
    pub kind: Kind,
}

pub(super) fn columns(schema: &Schema) -> Vec<Col> {
    schema
        .fields()
        .iter()
        .map(|f| Col {
            name: f.name().clone(),
            kind: kind_of(f.data_type()),
        })
        .collect()
}

enum V<'a> {
    B(bool),
    I(i64),
    U(u64),
    F32(f32),
    F64(f64),
    S(&'a str),
    /// A raw timestamp, its unit, and whether it carries a zone.
    T(i64, TimeUnit, bool),
}

fn value(a: &dyn Array, i: usize) -> Result<V<'_>, CellError> {
    Ok(match a.data_type() {
        DataType::Boolean => V::B(a.as_boolean().value(i)),
        DataType::Int8 => V::I(a.as_primitive::<Int8Type>().value(i).into()),
        DataType::Int16 => V::I(a.as_primitive::<Int16Type>().value(i).into()),
        DataType::Int32 => V::I(a.as_primitive::<Int32Type>().value(i).into()),
        DataType::Int64 => V::I(a.as_primitive::<Int64Type>().value(i)),
        DataType::UInt8 => V::I(a.as_primitive::<UInt8Type>().value(i).into()),
        DataType::UInt16 => V::I(a.as_primitive::<UInt16Type>().value(i).into()),
        DataType::UInt32 => V::U(a.as_primitive::<UInt32Type>().value(i).into()),
        DataType::UInt64 => V::U(a.as_primitive::<UInt64Type>().value(i)),
        DataType::Float32 => V::F32(a.as_primitive::<Float32Type>().value(i)),
        DataType::Float64 => V::F64(a.as_primitive::<Float64Type>().value(i)),
        DataType::Utf8 => V::S(a.as_string::<i32>().value(i)),
        DataType::LargeUtf8 => V::S(a.as_string::<i64>().value(i)),
        DataType::Utf8View => V::S(a.as_string_view().value(i)),
        DataType::Timestamp(unit, tz) => {
            let raw = match unit {
                TimeUnit::Second => a.as_primitive::<TimestampSecondType>().value(i),
                TimeUnit::Millisecond => a.as_primitive::<TimestampMillisecondType>().value(i),
                TimeUnit::Microsecond => a.as_primitive::<TimestampMicrosecondType>().value(i),
                TimeUnit::Nanosecond => a.as_primitive::<TimestampNanosecondType>().value(i),
            };
            V::T(raw, *unit, tz.is_some())
        }
        other => {
            return Err(cell_error(
                "XX000",
                format!("a column of type {other} reached the wire encoder"),
            ));
        }
    })
}

/// Microseconds since 1970 of a timestamp, rounded down, if the wire can carry it.
fn micros_of(raw: i64, unit: TimeUnit) -> Result<i64, CellError> {
    let m = match unit {
        TimeUnit::Second => raw.checked_mul(1_000_000),
        TimeUnit::Millisecond => raw.checked_mul(1_000),
        TimeUnit::Microsecond => Some(raw),
        TimeUnit::Nanosecond => Some(raw.div_euclid(1_000)),
    };
    match m {
        Some(m) if (MIN_MICROS..=MAX_MICROS).contains(&m) => Ok(m),
        _ => Err(cell_error("22008", "timestamp out of range")),
    }
}

/// Days since 1970-01-01 to (year, month, day), proleptic Gregorian.
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

/// `YYYY-MM-DD HH:MM:SS.ffffff`, and `+00` for a timestamp with a zone.
fn timestamp_text(out: &mut BytesMut, micros: i64, zone: bool) {
    let day = 86_400_000_000i64;
    let (y, mo, d) = civil(micros.div_euclid(day));
    let rest = micros.rem_euclid(day);
    let (s, us) = (rest / 1_000_000, rest % 1_000_000);
    let _ = write!(
        out,
        "{y:04}-{mo:02}-{d:02} {:02}:{:02}:{:02}.{us:06}",
        s / 3600,
        s / 60 % 60,
        s % 60
    );
    if zone {
        out.put_slice(b"+00");
    }
}

/// A float as PostgreSQL prints it: the shortest text that reads back the same, in scientific form
/// below 1e-4 and from 1e15.
fn float_text<T: fmt::Display + fmt::LowerExp>(
    out: &mut BytesMut,
    nan: bool,
    inf: bool,
    neg: bool,
    v: T,
) {
    if nan {
        out.put_slice(b"NaN");
    } else if inf {
        out.put_slice(if neg { b"-Infinity" } else { b"Infinity" });
    } else {
        let sci = format!("{v:e}");
        let (mantissa, exp) = sci.split_once('e').unwrap_or((&sci, "0"));
        let exp: i32 = exp.parse().unwrap_or(0);
        if (-4..15).contains(&exp) {
            let _ = write!(out, "{v}");
        } else {
            let _ = write!(
                out,
                "{mantissa}e{}{:02}",
                if exp < 0 { '-' } else { '+' },
                exp.abs()
            );
        }
    }
}

fn no_nul(s: &str) -> Result<(), CellError> {
    if s.as_bytes().contains(&0) {
        Err(cell_error(
            "22021",
            "a text value contains a NUL byte, which PostgreSQL text cannot hold",
        ))
    } else {
        Ok(())
    }
}

fn value_into(out: &mut BytesMut, v: &V, scalar: Scalar, binary: bool) -> Result<(), CellError> {
    match v {
        V::B(b) => out.put_u8(if binary {
            u8::from(*b)
        } else if *b {
            b't'
        } else {
            b'f'
        }),
        V::I(i) => match (binary, scalar) {
            (false, _) => {
                let _ = write!(out, "{i}");
            }
            (true, Scalar::I16) => out.put_i16(*i as i16),
            (true, Scalar::I32) => out.put_i32(*i as i32),
            (true, _) => out.put_i64(*i),
        },
        V::U(u) => match scalar {
            Scalar::Oid => {
                if binary {
                    out.put_u32(*u as u32);
                } else {
                    let _ = write!(out, "{u}");
                }
            }
            _ => {
                let i =
                    i64::try_from(*u).map_err(|_| cell_error("22003", "bigint out of range"))?;
                if binary {
                    out.put_i64(i);
                } else {
                    let _ = write!(out, "{i}");
                }
            }
        },
        V::F32(f) => {
            if binary {
                out.put_f32(*f);
            } else {
                float_text(out, f.is_nan(), f.is_infinite(), f.is_sign_negative(), *f);
            }
        }
        V::F64(f) => {
            if binary {
                out.put_f64(*f);
            } else {
                float_text(out, f.is_nan(), f.is_infinite(), f.is_sign_negative(), *f);
            }
        }
        V::S(s) => {
            no_nul(s)?;
            out.put_slice(s.as_bytes());
        }
        V::T(raw, unit, zone) => {
            let micros = micros_of(*raw, *unit)?;
            if binary {
                out.put_i64(micros - PG_EPOCH_MICROS);
            } else {
                timestamp_text(out, micros, *zone);
            }
        }
    }
    Ok(())
}

/// Whether an array element must be quoted in the text form.
fn needs_quotes(e: &[u8]) -> bool {
    e.is_empty()
        || e.eq_ignore_ascii_case(b"null")
        || e.iter().any(|b| {
            matches!(b, b'{' | b'}' | b',' | b'"' | b'\\') || b.is_ascii_whitespace() || *b == 0x0b
        })
}

fn quote_from(out: &mut BytesMut, at: usize) {
    if needs_quotes(&out[at..]) {
        let raw = out.split_off(at);
        out.put_u8(b'"');
        for b in raw.iter() {
            if matches!(b, b'"' | b'\\') {
                out.put_u8(b'\\');
            }
            out.put_u8(*b);
        }
        out.put_u8(b'"');
    }
}

fn array_into(
    out: &mut BytesMut,
    a: &dyn Array,
    row: usize,
    s: Scalar,
    binary: bool,
) -> Result<(), CellError> {
    let items = match a.data_type() {
        DataType::List(_) => a.as_list::<i32>().value(row),
        DataType::LargeList(_) => a.as_list::<i64>().value(row),
        other => return Err(cell_error("XX000", format!("{other} is not a list"))),
    };
    let n = items.len();
    if binary {
        if n == 0 {
            out.put_i32(0);
            out.put_i32(0);
            out.put_u32(s.oid());
            return Ok(());
        }
        out.put_i32(1);
        out.put_i32(i32::from(items.null_count() > 0));
        out.put_u32(s.oid());
        out.put_i32(n as i32);
        out.put_i32(1);
        for j in 0..n {
            if items.is_null(j) {
                out.put_i32(-1);
                continue;
            }
            let at = out.len();
            out.put_i32(0);
            value_into(out, &value(items.as_ref(), j)?, s, true)?;
            let len = (out.len() - at - 4) as i32;
            out[at..at + 4].copy_from_slice(&len.to_be_bytes());
        }
    } else {
        out.put_u8(b'{');
        for j in 0..n {
            if j > 0 {
                out.put_u8(b',');
            }
            if items.is_null(j) {
                out.put_slice(b"NULL");
            } else {
                let at = out.len();
                value_into(out, &value(items.as_ref(), j)?, s, false)?;
                quote_from(out, at);
            }
        }
        out.put_u8(b'}');
    }
    Ok(())
}

/// Formatters for the columns the wire sends as text through Arrow's own display.
pub(super) fn formatters<'a>(
    batch: &'a RecordBatch,
    cols: &[Col],
) -> Result<Vec<Option<ArrayFormatter<'a>>>, CellError> {
    let options = FormatOptions::default()
        .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.6f%:z"))
        .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.6f"));
    cols.iter()
        .zip(batch.columns())
        .map(|(c, a)| {
            if c.kind == Kind::Other {
                ArrayFormatter::try_new(a.as_ref(), &options)
                    .map(Some)
                    .map_err(|e| cell_error("XX000", e.to_string()))
            } else {
                Ok(None)
            }
        })
        .collect()
}

fn write_cell(
    out: &mut BytesMut,
    a: &dyn Array,
    row: usize,
    kind: Kind,
    binary: bool,
    fmt: Option<&ArrayFormatter>,
) -> Result<(), CellError> {
    if kind == Kind::Null || a.is_null(row) {
        out.put_i32(-1);
        return Ok(());
    }
    let at = out.len();
    out.put_i32(0);
    match kind {
        Kind::Plain(s) => value_into(out, &value(a, row)?, s, binary)?,
        Kind::Array(s) => array_into(out, a, row, s, binary)?,
        Kind::Other | Kind::Null => {
            if let Some(f) = fmt {
                let _ = write!(out, "{}", f.value(row));
            }
            no_nul(std::str::from_utf8(&out[at + 4..]).unwrap_or(""))?;
        }
    }
    let len = (out.len() - at - 4) as i32;
    out[at..at + 4].copy_from_slice(&len.to_be_bytes());
    Ok(())
}

/// Append DataRow messages for rows `from..to` of `batch`, stopping early once `out` holds `stop_at`
/// bytes. Returns the next row to encode. A row that fails leaves no trace in `out`.
pub(super) fn encode_rows(
    out: &mut BytesMut,
    batch: &RecordBatch,
    (from, to): (usize, usize),
    cols: &[Col],
    binary: &[bool],
    fmts: &[Option<ArrayFormatter>],
    stop_at: usize,
) -> Result<usize, CellError> {
    let mut row = from;
    while row < to && out.len() < stop_at {
        let start = out.len();
        out.put_u8(b'D');
        out.put_i32(0);
        out.put_i16(cols.len() as i16);
        for (i, c) in cols.iter().enumerate() {
            if let Err(e) = write_cell(
                out,
                batch.column(i).as_ref(),
                row,
                c.kind,
                binary[i],
                fmts[i].as_ref(),
            ) {
                out.truncate(start);
                return Err(e);
            }
        }
        let len = (out.len() - start - 1) as i32;
        out[start + 1..start + 5].copy_from_slice(&len.to_be_bytes());
        row += 1;
    }
    Ok(row)
}

// ---- parameters: what the client sent to the text the SQL core converts ----

fn bad_binary(what: &str) -> CellError {
    cell_error("22P03", format!("incorrect binary data format for {what}"))
}

fn fixed<const N: usize>(b: &[u8], what: &str) -> Result<[u8; N], CellError> {
    b.try_into().map_err(|_| bad_binary(what))
}

fn scalar_text(b: &[u8], s: Scalar) -> Result<String, CellError> {
    Ok(match s {
        Scalar::Bool => match fixed::<1>(b, "boolean")?[0] {
            0 => "false".into(),
            _ => "true".into(),
        },
        Scalar::I16 => i16::from_be_bytes(fixed(b, "smallint")?).to_string(),
        Scalar::I32 => i32::from_be_bytes(fixed(b, "integer")?).to_string(),
        Scalar::I64 => i64::from_be_bytes(fixed(b, "bigint")?).to_string(),
        Scalar::Oid => u32::from_be_bytes(fixed(b, "oid")?).to_string(),
        // The exact value of the float4 as a double, so it reads back as the same float4.
        Scalar::F32 => {
            let f = f32::from_be_bytes(fixed(b, "real")?);
            float_param(f64::from(f))
        }
        Scalar::F64 => float_param(f64::from_be_bytes(fixed(b, "double precision")?)),
        Scalar::Text => {
            let t = std::str::from_utf8(b)
                .map_err(|_| cell_error("22021", "invalid byte sequence for encoding \"UTF8\""))?;
            no_nul(t)?;
            t.to_string()
        }
        Scalar::Ts(zone) => {
            let micros = i64::from_be_bytes(fixed(b, "timestamp")?)
                .checked_add(PG_EPOCH_MICROS)
                .filter(|m| (MIN_MICROS..=MAX_MICROS).contains(m))
                .ok_or_else(|| cell_error("22008", "timestamp out of range"))?;
            let mut out = BytesMut::new();
            timestamp_text(&mut out, micros, false);
            if zone {
                out.put_slice(b"+00:00");
            }
            String::from_utf8_lossy(&out).into_owned()
        }
    })
}

fn float_param(f: f64) -> String {
    if f.is_nan() {
        "NaN".into()
    } else if f.is_infinite() {
        if f < 0.0 { "-Infinity" } else { "Infinity" }.into()
    } else {
        format!("{f:e}")
    }
}

fn array_text(mut b: &[u8], s: Scalar) -> Result<String, CellError> {
    let what = "array";
    if b.remaining() < 12 {
        return Err(bad_binary(what));
    }
    let (ndim, _flags, elem) = (b.get_i32(), b.get_i32(), b.get_u32());
    if elem != s.oid() {
        return Err(bad_binary("array element type"));
    }
    if ndim == 0 {
        return Ok("{}".into());
    }
    if ndim != 1 {
        return Err(cell_error(
            "0A000",
            "multi-dimensional array parameters are not supported",
        ));
    }
    if b.remaining() < 8 {
        return Err(bad_binary(what));
    }
    let n = usize::try_from(b.get_i32()).map_err(|_| bad_binary(what))?;
    let _lower = b.get_i32();
    // Every element takes at least its 4 length bytes: a count beyond that cannot be real.
    if n > b.remaining() / 4 {
        return Err(bad_binary(what));
    }
    let mut out = BytesMut::from(&b"{"[..]);
    for j in 0..n {
        if j > 0 {
            out.put_u8(b',');
        }
        if b.remaining() < 4 {
            return Err(bad_binary(what));
        }
        let len = b.get_i32();
        if len < 0 {
            out.put_slice(b"NULL");
            continue;
        }
        let len = len as usize;
        if b.remaining() < len {
            return Err(bad_binary(what));
        }
        let at = out.len();
        out.put_slice(scalar_text(&b[..len], s)?.as_bytes());
        quote_from(&mut out, at);
        b.advance(len);
    }
    if b.has_remaining() {
        return Err(bad_binary(what));
    }
    out.put_u8(b'}');
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// The text of a parameter the client sent in `kind`, in text or binary format.
pub(super) fn parameter_text(b: &[u8], kind: Kind, binary: bool) -> Result<String, CellError> {
    if !binary {
        let t = std::str::from_utf8(b)
            .map_err(|_| cell_error("22021", "invalid byte sequence for encoding \"UTF8\""))?;
        no_nul(t)?;
        return Ok(t.to_string());
    }
    match kind {
        Kind::Plain(s) => scalar_text(b, s),
        Kind::Array(s) => array_text(b, s),
        Kind::Null | Kind::Other => Err(cell_error(
            "0A000",
            "binary format is not supported for this parameter type",
        )),
    }
}
