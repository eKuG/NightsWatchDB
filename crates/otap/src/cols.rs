//! Typed access to the columns of a decoded record batch, with dictionary
//! columns resolved lazily: a row of a dictionary column holds an index into
//! the dictionary's chunks, and the value is read from the chunk on demand. No
//! dictionary value is ever copied.

use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, DurationNanosecondType, Float64Type, Int32Type, Int64Type,
    TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float64Array, ListArray,
    PrimitiveArray, RecordBatch, StringArray,
};
use arrow_buffer::NullBuffer;

use crate::error::{Error, invalid};
use crate::ipc::Checked;
use crate::schema::Plan;

/// An array type whose element a row can read.
pub(crate) trait Access: Array + Clone + 'static {
    type Item<'a>: Copy
    where
        Self: 'a;
    fn at(&self, i: usize) -> Self::Item<'_>;
}

impl Access for StringArray {
    type Item<'a> = &'a str;
    fn at(&self, i: usize) -> &str {
        self.value(i)
    }
}
impl Access for BinaryArray {
    type Item<'a> = &'a [u8];
    fn at(&self, i: usize) -> &[u8] {
        self.value(i)
    }
}
impl Access for FixedSizeBinaryArray {
    type Item<'a> = &'a [u8];
    fn at(&self, i: usize) -> &[u8] {
        self.value(i)
    }
}
impl Access for BooleanArray {
    type Item<'a> = bool;
    fn at(&self, i: usize) -> bool {
        self.value(i)
    }
}
impl<T: ArrowPrimitiveType> Access for PrimitiveArray<T> {
    type Item<'a> = T::Native;
    fn at(&self, i: usize) -> T::Native {
        self.value(i)
    }
}

/// String and binary arrays, read as bytes.
pub(crate) trait Bytes: Access {
    fn bytes(&self, i: usize) -> &[u8];
}
impl Bytes for StringArray {
    fn bytes(&self, i: usize) -> &[u8] {
        self.value(i).as_bytes()
    }
}
impl Bytes for BinaryArray {
    fn bytes(&self, i: usize) -> &[u8] {
        self.value(i)
    }
}

pub(crate) type Str = Col<StringArray>;
pub(crate) type Bin = Col<BinaryArray>;
pub(crate) type Fixed = Col<FixedSizeBinaryArray>;
pub(crate) type U8c = Col<PrimitiveArray<UInt8Type>>;
pub(crate) type U32c = Col<PrimitiveArray<UInt32Type>>;
pub(crate) type U64c = Col<PrimitiveArray<UInt64Type>>;
pub(crate) type I32c = Col<PrimitiveArray<Int32Type>>;
pub(crate) type I64c = Col<PrimitiveArray<Int64Type>>;
pub(crate) type F64c = Col<PrimitiveArray<Float64Type>>;
pub(crate) type Boolc = Col<BooleanArray>;
pub(crate) type Ts = Col<PrimitiveArray<TimestampNanosecondType>>;
pub(crate) type Dur = Col<PrimitiveArray<DurationNanosecondType>>;

/// The chunks of one dictionary and the index of the first value of each.
struct Chunks<A> {
    arrs: Vec<A>,
    /// `starts[c]` is the index of the first value of chunk `c`; one more entry
    /// holds the total.
    starts: Vec<u32>,
}

impl<A: Access> Chunks<A> {
    /// The chunk that holds value `g`, and the index of the value in it.
    fn find(&self, g: usize) -> (usize, usize) {
        if self.arrs.len() == 1 {
            return (0, g);
        }
        let c = self.starts.partition_point(|&s| s as usize <= g) - 1;
        (c, g - self.starts[c] as usize)
    }

    fn at(&self, g: usize) -> A::Item<'_> {
        let (c, j) = self.find(g);
        self.arrs[c].at(j)
    }
}

enum Src<A> {
    Plain(A),
    Dict { keys: Vec<u32>, chunks: Chunks<A> },
}

/// One column: values or dictionary indices, and which rows are null.
pub(crate) struct Col<A> {
    nulls: Option<NullBuffer>,
    src: Src<A>,
}

impl<A: Access> Col<A> {
    /// The value of row `i`, or `None` when it is null.
    pub(crate) fn get(&self, i: usize) -> Option<A::Item<'_>> {
        if self.nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            return None;
        }
        Some(match &self.src {
            Src::Plain(a) => a.at(i),
            Src::Dict { keys, chunks } => chunks.at(keys[i] as usize),
        })
    }

    /// The dictionary entry row `i` reads, if the column is dictionary-coded
    /// and the row is not null: rows with the same entry have the same value.
    pub(crate) fn key(&self, i: usize) -> Option<u32> {
        match &self.src {
            Src::Dict { keys, .. } if self.nulls.as_ref().is_none_or(|n| n.is_valid(i)) => {
                Some(keys[i])
            }
            _ => None,
        }
    }
}

/// Values up to this length are compared byte by byte.
pub(crate) const SHORT: usize = 256;

/// Which entries of one dictionary hold equal values, learned while one
/// table is read. Each long entry that a comparison meets is hashed once,
/// with a key chosen per process, and compared by bytes with at most the
/// first entry of equal hash; entries with equal bytes share a class. So rows
/// that alternate between long entries cost the entries once, not once per
/// row. It holds about 100 bytes per long entry met.
#[derive(Default)]
pub(crate) struct Same {
    /// Entry: its hash and its class (the first entry with equal bytes).
    class: HashMap<u32, (u64, u32)>,
    /// The first entry met with each hash.
    first: HashMap<u64, u32>,
    keys: RandomState,
}

impl Same {
    fn class<'v>(&mut self, e: u32, v: &[u8], entry: impl Fn(u32) -> &'v [u8]) -> (u64, u32) {
        if let Some(c) = self.class.get(&e) {
            return *c;
        }
        let h = self.keys.hash_one(v);
        let c = match self.first.get(&h) {
            Some(&f) if entry(f) == v => f,
            Some(_) => e,
            None => {
                self.first.insert(h, e);
                e
            }
        };
        self.class.insert(e, (h, c));
        (h, c)
    }
}

impl<A: Bytes> Col<A> {
    /// The bytes of row `i`; a null is empty.
    fn bytes(&self, i: usize) -> &[u8] {
        match &self.src {
            _ if self.nulls.as_ref().is_some_and(|n| n.is_null(i)) => &[],
            Src::Plain(a) => a.bytes(i),
            Src::Dict { keys, .. } => self.entry(keys[i]),
        }
    }

    fn entry(&self, e: u32) -> &[u8] {
        match &self.src {
            Src::Dict { chunks, .. } => {
                let (c, j) = chunks.find(e as usize);
                chunks.arrs[c].bytes(j)
            }
            Src::Plain(_) => &[],
        }
    }

    /// Whether rows `a` and `b` hold equal bytes, a null being empty. Rows
    /// that read one dictionary entry are equal at once, and two long entries
    /// are compared through `same`, so the cost per row does not grow with
    /// the length of a shared value.
    pub(crate) fn same_bytes(&self, a: usize, b: usize, same: &mut Same) -> bool {
        let (x, y) = (self.bytes(a), self.bytes(b));
        if x.len() != y.len() {
            return false;
        }
        match (self.key(a), self.key(b)) {
            (Some(p), Some(q)) if p == q => true,
            (Some(p), Some(q)) if x.len() > SHORT => {
                let entry = |e| self.entry(e);
                let (hp, cp) = same.class(p, x, entry);
                let (hq, cq) = same.class(q, y, entry);
                cp == cq || (hp == hq && x == y)
            }
            _ => x == y,
        }
    }
}

/// Unsigned values read at whatever width the sender used, nulls kept.
pub(crate) struct Uints {
    vals: Vec<u32>,
    nulls: Option<NullBuffer>,
}

impl Uints {
    pub(crate) fn get(&self, i: usize) -> Option<u32> {
        if self.nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            return None;
        }
        Some(self.vals[i])
    }
}

/// A list column of plain values. A null list is an empty one, and a null
/// element reads as the default value, as the reference consumer does.
pub(crate) struct Lists<T: ArrowPrimitiveType> {
    list: ListArray,
    vals: PrimitiveArray<T>,
    nulls: Option<NullBuffer>,
}

/// The first and one past the last element of the list in a row.
fn list_range(
    list: &ListArray,
    nulls: Option<&NullBuffer>,
    i: usize,
) -> Result<(usize, usize), Error> {
    if nulls.is_some_and(|n| n.is_null(i)) {
        return Ok((0, 0));
    }
    let o = list.value_offsets();
    let (Some(&a), Some(&b)) = (o.get(i), o.get(i + 1)) else {
        return Err(invalid("a list column is shorter than its batch"));
    };
    match (usize::try_from(a), usize::try_from(b)) {
        (Ok(a), Ok(b)) if a <= b && b <= list.values().len() => Ok((a, b)),
        _ => Err(invalid("a list offset is out of range")),
    }
}

impl<T: ArrowPrimitiveType> Lists<T> {
    /// The range of element indices of row `i`.
    pub(crate) fn range(&self, i: usize) -> Result<(usize, usize), Error> {
        list_range(&self.list, self.nulls.as_ref(), i)
    }

    /// Element `j`; a null element is the default value.
    pub(crate) fn get(&self, j: usize) -> T::Native {
        if self.vals.is_null(j) {
            T::Native::default()
        } else {
            self.vals.value(j)
        }
    }
}

/// A list of `{quantile, value}` structs.
pub(crate) struct Quantiles {
    list: ListArray,
    nulls: Option<NullBuffer>,
    items: arrow_array::StructArray,
    quantile: Option<Float64Array>,
    value: Option<Float64Array>,
}

impl Quantiles {
    pub(crate) fn range(&self, i: usize) -> Result<(usize, usize), Error> {
        list_range(&self.list, self.nulls.as_ref(), i)
    }

    /// The quantile and value of element `j`. A null element, like a null
    /// field, is a zero.
    pub(crate) fn get(&self, j: usize) -> (f64, f64) {
        let f = |a: &Option<Float64Array>| {
            a.as_ref()
                .filter(|a| !self.items.is_null(j) && a.is_valid(j))
                .map_or(0.0, |a| a.value(j))
        };
        (f(&self.quantile), f(&self.value))
    }
}

/// Reads the columns of one decoded payload.
pub(crate) struct Reader<'a> {
    pub batch: &'a RecordBatch,
    pub plan: &'a Plan,
    pub dicts: &'a HashMap<i64, Vec<ArrayRef>>,
    pub checked: &'a HashMap<i64, Checked>,
}

fn union(a: Option<&NullBuffer>, b: Option<&NullBuffer>) -> Option<NullBuffer> {
    NullBuffer::union(a, b)
}

impl Reader<'_> {
    /// What earlier messages learned of the dictionary of the column at
    /// `path`, if it comes through one.
    pub(crate) fn checked(&self, path: &str) -> Option<Checked> {
        let r = self.plan.dict_of.get(path)?;
        self.checked.get(&r.id).cloned()
    }

    fn find(&self, path: &str) -> Result<Option<(ArrayRef, Option<NullBuffer>)>, Error> {
        let Some((outer, inner)) = path.split_once('.') else {
            return Ok(self.batch.column_by_name(path).map(|c| (c.clone(), None)));
        };
        let Some(s) = self.batch.column_by_name(outer) else {
            return Ok(None);
        };
        let s = s
            .as_struct_opt()
            .ok_or_else(|| invalid(format!("column {outer} is not a struct")))?;
        Ok(s.column_by_name(inner)
            .map(|c| (c.clone(), s.nulls().cloned())))
    }

    /// The column at `path` (`name` or `struct.child`), or `None` if the
    /// schema does not have it.
    pub(crate) fn col<A: Access>(&self, path: &str) -> Result<Option<Col<A>>, Error> {
        let Some((arr, outer)) = self.find(path)? else {
            return Ok(None);
        };
        let nulls = union(arr.nulls(), outer.as_ref());
        let wrong = || invalid(format!("column {path} has an unexpected type"));
        let Some(dict) = self.plan.dict_of.get(path) else {
            let a = arr.as_any().downcast_ref::<A>().ok_or_else(wrong)?;
            return Ok(Some(Col {
                nulls,
                src: Src::Plain(a.clone()),
            }));
        };
        let chunk_arrs = self.dicts.get(&dict.id).map(Vec::as_slice).unwrap_or(&[]);
        let mut arrs = Vec::with_capacity(chunk_arrs.len());
        let mut starts = Vec::with_capacity(chunk_arrs.len() + 1);
        let mut total = 0usize;
        for c in chunk_arrs {
            starts.push(u32::try_from(total).map_err(|_| invalid("dictionary is too long"))?);
            arrs.push(c.as_any().downcast_ref::<A>().ok_or_else(wrong)?.clone());
            total += c.len();
        }
        starts.push(u32::try_from(total).map_err(|_| invalid("dictionary is too long"))?);
        let keys = dictionary_keys(&arr, nulls.as_ref(), total, path)?;
        Ok(Some(Col {
            nulls,
            src: Src::Dict {
                keys,
                chunks: Chunks { arrs, starts },
            },
        }))
    }

    /// A list column whose elements are `T`, or `None` if the schema does not
    /// have it. Lists are never dictionary-encoded.
    pub(crate) fn list<T: ArrowPrimitiveType>(
        &self,
        path: &str,
    ) -> Result<Option<Lists<T>>, Error> {
        let Some((arr, outer)) = self.find(path)? else {
            return Ok(None);
        };
        let wrong = || invalid(format!("column {path} has an unexpected type"));
        let list = arr.as_list_opt::<i32>().ok_or_else(wrong)?.clone();
        let vals = list
            .values()
            .as_primitive_opt::<T>()
            .ok_or_else(wrong)?
            .clone();
        let nulls = union(list.nulls(), outer.as_ref());
        Ok(Some(Lists { list, vals, nulls }))
    }

    /// A list of `{quantile, value}` structs, or `None` if the schema does not have it.
    pub(crate) fn quantiles(&self, path: &str) -> Result<Option<Quantiles>, Error> {
        let Some((arr, outer)) = self.find(path)? else {
            return Ok(None);
        };
        let wrong = || invalid(format!("column {path} has an unexpected type"));
        let list = arr.as_list_opt::<i32>().ok_or_else(wrong)?.clone();
        let items = list.values().as_struct_opt().ok_or_else(wrong)?.clone();
        let child = |n: &str| -> Result<Option<Float64Array>, Error> {
            items
                .column_by_name(n)
                .map(|c| {
                    c.as_primitive_opt::<Float64Type>()
                        .cloned()
                        .ok_or_else(wrong)
                })
                .transpose()
        };
        Ok(Some(Quantiles {
            nulls: union(list.nulls(), outer.as_ref()),
            quantile: child("quantile")?,
            value: child("value")?,
            list,
            items,
        }))
    }

    /// An unsigned column of any width, as `u32`; a value past `u32` is refused.
    pub(crate) fn uints(&self, path: &str) -> Result<Option<Uints>, Error> {
        if self.plan.dict_of.contains_key(path) {
            let Some(c) = self.col::<PrimitiveArray<UInt32Type>>(path)? else {
                return Ok(None);
            };
            let n = self.batch.num_rows();
            let vals = (0..n).map(|i| c.get(i).unwrap_or(0)).collect();
            return Ok(Some(Uints {
                vals,
                nulls: c.nulls,
            }));
        }
        let Some((arr, outer)) = self.find(path)? else {
            return Ok(None);
        };
        let nulls = union(arr.nulls(), outer.as_ref());
        let big = || {
            invalid(format!(
                "column {path} has a value that does not fit 32 bits"
            ))
        };
        let vals: Vec<u32> = match arr.data_type() {
            arrow_schema::DataType::UInt8 => arr
                .as_primitive::<UInt8Type>()
                .values()
                .iter()
                .map(|v| u32::from(*v))
                .collect(),
            arrow_schema::DataType::UInt16 => arr
                .as_primitive::<UInt16Type>()
                .values()
                .iter()
                .map(|v| u32::from(*v))
                .collect(),
            arrow_schema::DataType::UInt32 => arr.as_primitive::<UInt32Type>().values().to_vec(),
            arrow_schema::DataType::UInt64 => {
                let a = arr.as_primitive::<arrow_array::types::UInt64Type>();
                let mut v = Vec::with_capacity(a.len());
                for (i, x) in a.values().iter().enumerate() {
                    let valid = nulls.as_ref().is_none_or(|n| n.is_valid(i));
                    v.push(if valid {
                        u32::try_from(*x).map_err(|_| big())?
                    } else {
                        0
                    });
                }
                v
            }
            _ => return Err(invalid(format!("column {path} has an unexpected type"))),
        };
        Ok(Some(Uints { vals, nulls }))
    }
}

/// The dictionary indices of a key column, every valid one checked against the
/// dictionary's size.
fn dictionary_keys(
    arr: &ArrayRef,
    nulls: Option<&NullBuffer>,
    total: usize,
    path: &str,
) -> Result<Vec<u32>, Error> {
    let valid = |i: usize| nulls.is_none_or(|n| n.is_valid(i));
    let bad = || invalid(format!("column {path} has a dictionary index out of range"));
    let mut out = Vec::with_capacity(arr.len());
    macro_rules! keys {
        ($t:ty) => {
            for (i, k) in arr.as_primitive::<$t>().values().iter().enumerate() {
                if !valid(i) {
                    out.push(0);
                } else if (*k as usize) < total {
                    out.push(*k as u32);
                } else {
                    return Err(bad());
                }
            }
        };
    }
    match arr.data_type() {
        arrow_schema::DataType::UInt8 => keys!(UInt8Type),
        arrow_schema::DataType::UInt16 => keys!(UInt16Type),
        arrow_schema::DataType::UInt32 => keys!(UInt32Type),
        _ => return Err(invalid(format!("column {path} has an unexpected key type"))),
    }
    Ok(out)
}
