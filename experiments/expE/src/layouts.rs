//! The three layouts, their writer properties, the read-back guard and the read timings.

use crate::data::*;
use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, UInt64Type};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BooleanArray, DictionaryArray, Float64Array, Int32Array, Int64Array,
    LargeBinaryArray, ListArray, PrimitiveArray, RecordBatch, StringArray, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector};
use parquet::arrow::{ArrowSchemaConverter, ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use parquet::file::properties::{DeltaBinaryPackedEncoderOptions, EnabledStatistics, WriterProperties};
use parquet::file::statistics::Statistics;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

// ---------------------------------------------------------------- configuration

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Enc {
    Plain,
    Dict,
    Bss,
    Delta(usize),
    Alp,
}
impl Enc {
    fn parse(s: &str) -> Enc {
        match s {
            "plain" => Enc::Plain,
            "dict" => Enc::Dict,
            "bss" => Enc::Bss,
            "delta128" => Enc::Delta(128),
            "delta256" => Enc::Delta(256),
            "alp" => Enc::Alp,
            _ => panic!("encoding {s}"),
        }
    }
    fn name(self) -> String {
        match self {
            Enc::Plain => "plain".into(),
            Enc::Dict => "dict".into(),
            Enc::Bss => "bss".into(),
            Enc::Delta(b) => format!("delta{b}"),
            Enc::Alp => "alp".into(),
        }
    }
}

/// counts: 0 List<u64> plain, 1 List<u64> delta, 2 one varint blob per point.
#[derive(Clone, Debug)]
pub struct Cfg {
    pub time: Enc,
    pub start: Enc,
    pub dbl: Enc,
    pub int: Enc,
    pub bounds_bin: bool,
    pub counts: u8,
    pub rg: usize,
    pub page: usize,
    /// L3 only: count row groups and pages in points, not in series rows.
    pub l3eq: bool,
    /// time_ns and start_ns: dictionary with BYTE_STREAM_SPLIT as the fallback encoding.
    pub fb: bool,
    /// Dictionary page size limit in bytes.
    pub dlimit: usize,
}
impl Cfg {
    /// The defaults of section C.
    pub fn base() -> Cfg {
        Cfg { time: Enc::Dict, start: Enc::Dict, dbl: Enc::Bss, int: Enc::Bss, bounds_bin: false, counts: 0, rg: 1 << 20, page: 65536, l3eq: false, fb: false, dlimit: 4 << 20 }
    }
    pub fn parse(s: &str) -> Cfg {
        let mut c = Cfg::base();
        for kv in s.split(',').filter(|x| !x.is_empty()) {
            let (k, v) = kv.split_once('=').unwrap();
            match k {
                "time" => c.time = Enc::parse(v),
                "start" => c.start = Enc::parse(v),
                "dbl" => c.dbl = Enc::parse(v),
                "int" => c.int = Enc::parse(v),
                "bounds" => c.bounds_bin = v == "bin",
                "counts" => c.counts = match v { "plain" => 0, "delta" => 1, "varint" => 2, _ => panic!() },
                "rg" => c.rg = v.parse().unwrap(),
                "page" => c.page = v.parse().unwrap(),
                "l3eq" => c.l3eq = v == "1",
                "fb" => c.fb = v == "1",
                "dlimit" => c.dlimit = v.parse().unwrap(),
                _ => panic!("key {k}"),
            }
        }
        c
    }
    pub fn show(&self) -> String {
        format!(
            "time={},start={},dbl={},int={},bounds={},counts={},rg={},page={}{}{}{}",
            self.time.name(),
            self.start.name(),
            self.dbl.name(),
            self.int.name(),
            if self.bounds_bin { "bin" } else { "list" },
            ["plain", "delta", "varint"][self.counts as usize],
            self.rg,
            self.page,
            if self.l3eq { ",l3eq=1" } else { "" },
            if self.fb { ",fb=1" } else { "" },
            if self.dlimit != 4 << 20 { format!(",dlimit={}", self.dlimit) } else { String::new() }
        )
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Layout {
    L1,
    L2,
    L3,
}
#[derive(Clone, Copy, PartialEq)]
enum Codec {
    Zstd,
    None,
}
#[derive(Clone, Copy, PartialEq)]
enum Tbl {
    Series,
    Points,
    Wide,
    Lists,
}

struct Rule {
    enc: Enc,
    stats: bool,
    zstd6: bool,
}

fn rule(tbl: Tbl, c: &Cfg, name: &str) -> Rule {
    let r = |enc, stats, zstd6| Rule { enc, stats, zstd6 };
    let wide = tbl == Tbl::Wide;
    match name {
        "time_ns" => r(c.time, true, false),
        "start_ns" => r(c.start, true, false),
        "flags" | "scale" | "zero_threshold" | "positive_offset" | "negative_offset" => r(Enc::Dict, true, false),
        "int_value" => r(c.int, true, false),
        "double_value" => r(c.dbl, true, false),
        "count" | "zero_count" => r(Enc::Plain, true, false),
        "sum" | "min" | "max" => r(Enc::Bss, true, false),
        "bounds" => r(Enc::Dict, true, false),
        "bucket_counts" | "positive_counts" | "negative_counts" => match c.counts {
            1 => r(Enc::Delta(256), true, false),
            _ => r(Enc::Plain, c.counts != 2, false),
        },
        "exemplars" => r(Enc::Plain, false, false),
        "name" | "unit" | "description" | "service_name" | "resource_schema_url" | "scope_name" | "scope_version"
        | "scope_schema_url" | "kind" | "temporality" => r(Enc::Dict, true, false),
        "resource" | "scope" => r(Enc::Dict, false, false),
        "metadata" => r(if wide { Enc::Dict } else { Enc::Plain }, false, false),
        "attrs" => r(if wide { Enc::Dict } else { Enc::Plain }, false, true),
        "monotonic" => r(Enc::Plain, true, false),
        "series_id" => r(if wide { Enc::Dict } else { Enc::Plain }, true, false),
        "first_point" => r(Enc::Delta(256), true, false),
        "points" => r(Enc::Dict, true, false),
        _ => panic!("column {name}"),
    }
}

fn props(c: &Cfg, codec: Codec, tbl: Tbl, schema: &Schema) -> WriterProperties {
    let pq = ArrowSchemaConverter::new().convert(schema).unwrap();
    let comp = match codec {
        Codec::Zstd => Compression::ZSTD(ZstdLevel::try_new(3).unwrap()),
        Codec::None => Compression::UNCOMPRESSED,
    };
    let mut b = WriterProperties::builder()
        .set_compression(comp)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(false)
        .set_bloom_filter_enabled(false)
        .set_max_row_group_row_count(Some(c.rg))
        .set_data_page_size_limit(1 << 20)
        .set_dictionary_page_size_limit(c.dlimit)
        .set_data_page_row_count_limit(c.page)
        .set_write_batch_size(1024);
    for col in pq.columns() {
        let p = col.path().clone();
        let top = p.parts()[0].clone();
        let r = rule(tbl, c, &top);
        match r.enc {
            Enc::Plain => {}
            Enc::Dict => {
                b = b.set_column_dictionary_enabled(p.clone(), true);
                if c.fb && matches!(top.as_str(), "time_ns" | "start_ns") {
                    b = b.set_column_encoding(p.clone(), Encoding::BYTE_STREAM_SPLIT);
                }
            }
            Enc::Bss => b = b.set_column_encoding(p.clone(), Encoding::BYTE_STREAM_SPLIT),
            Enc::Alp => b = b.set_column_encoding(p.clone(), Encoding::ALP),
            Enc::Delta(n) => {
                b = b
                    .set_column_encoding(p.clone(), Encoding::DELTA_BINARY_PACKED)
                    .set_column_delta_binary_packed_encoder_options(p.clone(), DeltaBinaryPackedEncoderOptions::try_new(n, 4).unwrap())
            }
        }
        if !r.stats {
            b = b.set_column_statistics_enabled(p.clone(), EnabledStatistics::None);
        }
        if r.zstd6 && codec == Codec::Zstd {
            b = b.set_column_compression(p, Compression::ZSTD(ZstdLevel::try_new(6).unwrap()));
        }
    }
    b.build()
}

// ---------------------------------------------------------------- building batches

type Range3 = (usize, usize, usize); // series, lo, hi

fn parts(d: &Data, win: i64) -> BTreeMap<i64, Vec<Range3>> {
    let mut m: BTreeMap<i64, Vec<Range3>> = BTreeMap::new();
    for s in 0..d.series.len() {
        let (mut i, e) = (d.off[s], d.off[s + 1]);
        while i < e {
            let w = d.time[i].div_euclid(win);
            let mut j = i + 1;
            while j < e && d.time[j].div_euclid(win) == w {
                j += 1;
            }
            m.entry(w).or_default().push((s, i, j));
            i = j;
        }
    }
    m
}

fn opt_s(s: &str) -> Option<&str> {
    if s.is_empty() { None } else { Some(s) }
}
fn opt_b(b: &[u8]) -> Option<&[u8]> {
    if b.is_empty() { None } else { Some(b) }
}

/// Identity columns of the series table (one row per range).
fn identity(d: &Data, rs: &[Range3]) -> Vec<(&'static str, ArrayRef)> {
    let m = |i: usize| &d.series[rs[i].0];
    let n = rs.len();
    let sids = {
        let mut b = FixedSizeBinaryBuilder::new(16);
        for i in 0..n {
            b.append_value(m(i).id).unwrap();
        }
        b.finish()
    };
    fn sa<'a>(n: usize, f: impl Fn(usize) -> Option<&'a str>) -> ArrayRef {
        Arc::new(StringArray::from((0..n).map(f).collect::<Vec<_>>()))
    }
    fn ba<'a>(n: usize, f: impl Fn(usize) -> Option<&'a [u8]>) -> ArrayRef {
        Arc::new(LargeBinaryArray::from_opt_vec((0..n).map(f).collect()))
    }
    vec![
        ("name", Arc::new(StringArray::from((0..n).map(|i| m(i).name.as_str()).collect::<Vec<_>>())) as ArrayRef),
        ("kind", Arc::new(UInt8Array::from((0..n).map(|i| m(i).kind).collect::<Vec<_>>()))),
        ("temporality", Arc::new(UInt8Array::from((0..n).map(|i| m(i).temp).collect::<Vec<_>>()))),
        ("monotonic", Arc::new(BooleanArray::from((0..n).map(|i| m(i).mono).collect::<Vec<_>>()))),
        ("unit", Arc::new(StringArray::from((0..n).map(|i| m(i).unit.as_str()).collect::<Vec<_>>()))),
        ("series_id", Arc::new(sids)),
        ("description", sa(n, |i| opt_s(&m(i).desc))),
        ("metadata", ba(n, |i| m(i).metadata.as_deref())),
        ("resource", ba(n, |i| opt_b(&m(i).resource))),
        ("service_name", sa(n, |i| m(i).service.as_deref())),
        ("resource_schema_url", sa(n, |i| opt_s(&m(i).res_url))),
        ("scope", ba(n, |i| opt_b(&m(i).scope))),
        ("scope_name", sa(n, |i| opt_s(&m(i).scope_name))),
        ("scope_version", sa(n, |i| opt_s(&m(i).scope_ver))),
        ("scope_schema_url", sa(n, |i| opt_s(&m(i).scope_url))),
        ("attrs", ba(n, |i| Some(&m(i).attrs[..]))),
    ]
}

fn batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let fields: Vec<Field> = cols
        .iter()
        .map(|(n, a)| Field::new(*n, a.data_type().clone(), !matches!(*n, "time_ns" | "start_ns" | "flags" | "name" | "kind" | "temporality" | "monotonic" | "unit" | "series_id" | "attrs" | "first_point" | "points") && true))
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols.into_iter().map(|c| c.1).collect()).unwrap()
}

fn prim_sparse<T: ArrowPrimitiveType>(n: usize, hits: &[(usize, &Hist)], f: impl Fn(&Hist) -> Option<T::Native>) -> ArrayRef {
    let mut v = vec![T::Native::default(); n];
    let mut ok = vec![false; n];
    for &(r, h) in hits {
        if let Some(x) = f(h) {
            v[r] = x;
            ok[r] = true;
        }
    }
    Arc::new(PrimitiveArray::<T>::new(ScalarBuffer::from(v), Some(NullBuffer::from(ok))))
}

fn list_sparse<T: ArrowPrimitiveType>(n: usize, hits: &[(usize, &Hist)], f: impl Fn(&Hist) -> Option<&Vec<T::Native>>) -> ArrayRef {
    let mut offs: Vec<i32> = Vec::with_capacity(n + 1);
    offs.push(0);
    let mut vals: Vec<T::Native> = Vec::new();
    let mut ok = vec![false; n];
    let mut next = 0usize;
    for &(r, h) in hits {
        while next < r {
            offs.push(vals.len() as i32);
            next += 1;
        }
        if let Some(sl) = f(h) {
            vals.extend_from_slice(sl);
            ok[r] = true;
        }
        offs.push(vals.len() as i32);
        next = r + 1;
    }
    while next < n {
        offs.push(vals.len() as i32);
        next += 1;
    }
    Arc::new(ListArray::new(
        Arc::new(Field::new("element", T::DATA_TYPE, true)),
        OffsetBuffer::new(ScalarBuffer::from(offs)),
        Arc::new(PrimitiveArray::<T>::new(ScalarBuffer::from(vals), None)),
        Some(NullBuffer::from(ok)),
    ))
}

fn bin_sparse(n: usize, hits: &[(usize, &Hist)], f: impl Fn(&Hist) -> Option<Vec<u8>>) -> ArrayRef {
    let mut offs: Vec<i64> = Vec::with_capacity(n + 1);
    offs.push(0);
    let mut bytes: Vec<u8> = Vec::new();
    let mut ok = vec![false; n];
    let mut next = 0usize;
    for &(r, h) in hits {
        while next < r {
            offs.push(bytes.len() as i64);
            next += 1;
        }
        if let Some(b) = f(h) {
            bytes.extend_from_slice(&b);
            ok[r] = true;
        }
        offs.push(bytes.len() as i64);
        next = r + 1;
    }
    while next < n {
        offs.push(bytes.len() as i64);
        next += 1;
    }
    Arc::new(LargeBinaryArray::new(OffsetBuffer::new(ScalarBuffer::from(offs)), Buffer::from_vec(bytes), Some(NullBuffer::from(ok))))
}

fn varints(v: &[u64]) -> Vec<u8> {
    let mut o = Vec::new();
    for &x in v {
        let mut x = x;
        while x >= 0x80 {
            o.push((x as u8) | 0x80);
            x >>= 7;
        }
        o.push(x as u8);
    }
    o
}
fn unvarints(b: &[u8]) -> Vec<u64> {
    let (mut o, mut cur, mut sh) = (Vec::new(), 0u64, 0);
    for &x in b {
        cur |= ((x & 0x7f) as u64) << sh;
        if x & 0x80 == 0 {
            o.push(cur);
            cur = 0;
            sh = 0;
        } else {
            sh += 7;
        }
    }
    o
}
fn f64s(v: &[f64]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn points_cols(d: &Data, rs: &[Range3], c: &Cfg) -> Vec<(&'static str, ArrayRef)> {
    let n: usize = rs.iter().map(|r| r.2 - r.1).sum();
    let (mut time, mut start, mut flags) = (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
    let (mut iv, mut dv) = (vec![0i64; n], vec![0f64; n]);
    let (mut iok, mut dok) = (vec![false; n], vec![false; n]);
    let mut hits: Vec<(usize, &Hist)> = Vec::new();
    let mut row = 0usize;
    for &(_, lo, hi) in rs {
        time.extend_from_slice(&d.time[lo..hi]);
        start.extend_from_slice(&d.start[lo..hi]);
        flags.extend_from_slice(&d.flags[lo..hi]);
        for i in lo..hi {
            match d.vk[i] {
                0 => {
                    iv[row] = d.val[i] as i64;
                    iok[row] = true;
                }
                1 => {
                    dv[row] = f64::from_bits(d.val[i]);
                    dok[row] = true;
                }
                _ => hits.push((row, &d.hist[d.val[i] as usize])),
            }
            row += 1;
        }
    }
    let nb = |v: Vec<bool>| Some(NullBuffer::from(v));
    let counts = |f: fn(&Hist) -> Option<&Vec<u64>>, hits: &[(usize, &Hist)]| -> ArrayRef {
        if c.counts == 2 {
            bin_sparse(n, hits, |h| f(h).map(|v| varints(v)))
        } else {
            list_sparse::<UInt64Type>(n, hits, f)
        }
    };
    let bounds: ArrayRef = if c.bounds_bin {
        bin_sparse(n, &hits, |h| h.bounds.as_ref().map(|v| f64s(v)))
    } else {
        list_sparse::<Float64Type>(n, &hits, |h| h.bounds.as_ref())
    };
    vec![
        ("time_ns", Arc::new(Int64Array::from(time)) as ArrayRef),
        ("start_ns", Arc::new(Int64Array::from(start))),
        ("flags", Arc::new(UInt32Array::from(flags))),
        ("int_value", Arc::new(PrimitiveArray::<arrow_array::types::Int64Type>::new(ScalarBuffer::from(iv), nb(iok)))),
        ("double_value", Arc::new(PrimitiveArray::<Float64Type>::new(ScalarBuffer::from(dv), nb(dok)))),
        ("count", prim_sparse::<UInt64Type>(n, &hits, |h| Some(h.count))),
        ("sum", prim_sparse::<Float64Type>(n, &hits, |h| h.sum)),
        ("min", prim_sparse::<Float64Type>(n, &hits, |h| h.min)),
        ("max", prim_sparse::<Float64Type>(n, &hits, |h| h.max)),
        ("bounds", bounds),
        ("bucket_counts", counts(|h| h.buckets.as_ref(), &hits)),
        ("scale", prim_sparse::<Int32Type>(n, &hits, |h| h.scale)),
        ("zero_count", prim_sparse::<UInt64Type>(n, &hits, |h| h.zc)),
        ("zero_threshold", prim_sparse::<Float64Type>(n, &hits, |h| h.zt)),
        ("positive_offset", prim_sparse::<Int32Type>(n, &hits, |h| h.po)),
        ("negative_offset", prim_sparse::<Int32Type>(n, &hits, |h| h.no)),
        ("positive_counts", counts(|h| h.pos.as_ref(), &hits)),
        ("negative_counts", counts(|h| h.neg.as_ref(), &hits)),
        ("exemplars", bin_sparse(n, &hits, |h| h.ex.clone())),
    ]
}

fn l2_batches(d: &Data, rs: &[Range3], c: &Cfg) -> (RecordBatch, RecordBatch) {
    let mut cols = identity(d, rs);
    let mut fp = 0u64;
    let (mut first, mut cnt) = (vec![], vec![]);
    for r in rs {
        first.push(fp);
        cnt.push((r.2 - r.1) as u64);
        fp += (r.2 - r.1) as u64;
    }
    cols.push(("first_point", Arc::new(UInt64Array::from(first))));
    cols.push(("points", Arc::new(UInt64Array::from(cnt))));
    (batch(cols), batch(points_cols(d, rs, c)))
}

/// One row per point, identity columns as Arrow dictionaries over the part's series.
fn l1_batch(d: &Data, rs: &[Range3], c: &Cfg) -> RecordBatch {
    let ident = identity(d, rs);
    let keys_of = |a: &ArrayRef| -> Int32Array {
        let mut k = Vec::new();
        for (si, r) in rs.iter().enumerate() {
            let v = if a.is_null(si) { None } else { Some(si as i32) };
            k.extend(std::iter::repeat(v).take(r.2 - r.1));
        }
        Int32Array::from(k)
    };
    let n: usize = rs.iter().map(|r| r.2 - r.1).sum();
    let mut cols: Vec<(&str, ArrayRef)> = Vec::new();
    for (name, a) in &ident {
        let col: ArrayRef = match *name {
            "name" | "unit" | "description" | "service_name" | "resource_schema_url" | "scope_name" | "scope_version" | "scope_schema_url" => {
                let v: StringArray = a.as_string::<i32>().iter().map(|o| Some(o.unwrap_or(""))).collect();
                Arc::new(DictionaryArray::<Int32Type>::try_new(keys_of(a), Arc::new(v)).unwrap())
            }
            "metadata" | "resource" | "scope" | "attrs" => {
                let v: LargeBinaryArray = LargeBinaryArray::from_iter_values(a.as_binary::<i64>().iter().map(|o| o.unwrap_or(&[])));
                Arc::new(DictionaryArray::<Int32Type>::try_new(keys_of(a), Arc::new(v)).unwrap())
            }
            "kind" | "temporality" => {
                let v = a.as_primitive::<arrow_array::types::UInt8Type>();
                let mut o = Vec::with_capacity(n);
                for (si, r) in rs.iter().enumerate() {
                    o.extend(std::iter::repeat(v.value(si)).take(r.2 - r.1));
                }
                Arc::new(UInt8Array::from(o))
            }
            "monotonic" => {
                let v = a.as_boolean();
                let mut o = Vec::with_capacity(n);
                for (si, r) in rs.iter().enumerate() {
                    o.extend(std::iter::repeat(v.value(si)).take(r.2 - r.1));
                }
                Arc::new(BooleanArray::from(o))
            }
            "series_id" => {
                let mut b = FixedSizeBinaryBuilder::with_capacity(n, 16);
                for r in rs {
                    for _ in r.1..r.2 {
                        b.append_value(d.series[r.0].id).unwrap();
                    }
                }
                Arc::new(b.finish())
            }
            _ => unreachable!(),
        };
        cols.push((name, col));
    }
    cols.extend(points_cols(d, rs, c));
    batch(cols)
}

/// One row per series, every point column wrapped in a list over the series' points.
fn l3_batch(d: &Data, rs: &[Range3], c: &Cfg) -> RecordBatch {
    let mut cols: Vec<(&str, ArrayRef)> = identity(d, rs);
    let offs = OffsetBuffer::<i32>::from_lengths(rs.iter().map(|r| r.2 - r.1));
    for (name, a) in points_cols(d, rs, c) {
        let l = ListArray::new(Arc::new(Field::new("element", a.data_type().clone(), true)), offs.clone(), a, None);
        cols.push((name, Arc::new(l)));
    }
    batch(cols)
}

// ---------------------------------------------------------------- writing and sizes

#[derive(Default)]
struct Stats {
    cols: BTreeMap<(String, String), (u64, u64)>,
    encs: BTreeMap<(String, String), BTreeSet<String>>,
    file_bytes: BTreeMap<String, u64>,
    chunk_bytes: BTreeMap<String, u64>,
}

fn write(path: &Path, b: &RecordBatch, p: WriterProperties, st: &mut Stats, tag: &str) -> f64 {
    let t = Instant::now();
    let f = File::create(path).unwrap();
    let mut w = ArrowWriter::try_new(f, b.schema(), Some(p)).unwrap();
    w.write(b).unwrap();
    let meta: ParquetMetaData = w.close().unwrap();
    let secs = t.elapsed().as_secs_f64();
    *st.file_bytes.entry(tag.into()).or_default() += std::fs::metadata(path).unwrap().len();
    for rg in meta.row_groups() {
        for c in rg.columns() {
            let top = c.column_path().parts()[0].clone();
            let e = st.cols.entry((tag.into(), top.clone())).or_default();
            e.0 += c.compressed_size() as u64;
            e.1 += c.uncompressed_size() as u64;
            *st.chunk_bytes.entry(tag.into()).or_default() += c.compressed_size() as u64;
            let s = st.encs.entry((tag.into(), top)).or_default();
            for en in c.encodings() {
                s.insert(format!("{en}"));
            }
        }
    }
    secs
}

// ---------------------------------------------------------------- read-back guard

struct PC {
    time: Int64Array,
    start: Int64Array,
    flags: UInt32Array,
    int: Int64Array,
    dbl: Float64Array,
    count: UInt64Array,
    sum: Float64Array,
    min: Float64Array,
    max: Float64Array,
    bounds: ArrayRef,
    buckets: ArrayRef,
    scale: Int32Array,
    zc: UInt64Array,
    zt: Float64Array,
    po: Int32Array,
    no: Int32Array,
    pos: ArrayRef,
    neg: ArrayRef,
    ex: LargeBinaryArray,
}
impl PC {
    fn new(g: &dyn Fn(&str) -> ArrayRef) -> PC {
        PC {
            time: g("time_ns").as_primitive().clone(),
            start: g("start_ns").as_primitive().clone(),
            flags: g("flags").as_primitive().clone(),
            int: g("int_value").as_primitive().clone(),
            dbl: g("double_value").as_primitive().clone(),
            count: g("count").as_primitive().clone(),
            sum: g("sum").as_primitive().clone(),
            min: g("min").as_primitive().clone(),
            max: g("max").as_primitive().clone(),
            bounds: g("bounds"),
            buckets: g("bucket_counts"),
            scale: g("scale").as_primitive().clone(),
            zc: g("zero_count").as_primitive().clone(),
            zt: g("zero_threshold").as_primitive().clone(),
            po: g("positive_offset").as_primitive().clone(),
            no: g("negative_offset").as_primitive().clone(),
            pos: g("positive_counts"),
            neg: g("negative_counts"),
            ex: g("exemplars").as_binary::<i64>().clone(),
        }
    }
}
fn of<T: ArrowPrimitiveType>(a: &PrimitiveArray<T>, i: usize) -> Option<T::Native> {
    a.is_valid(i).then(|| a.value(i))
}
fn flist(a: &ArrayRef, i: usize) -> Option<Vec<f64>> {
    if a.is_null(i) {
        return None;
    }
    Some(match a.data_type() {
        DataType::List(_) => {
            let l = a.as_list::<i32>();
            let o = l.value_offsets();
            l.values().as_primitive::<Float64Type>().values()[o[i] as usize..o[i + 1] as usize].to_vec()
        }
        _ => a.as_binary::<i64>().value(i).chunks(8).map(|c| f64::from_le_bytes(c.try_into().unwrap())).collect(),
    })
}
fn ulist(a: &ArrayRef, i: usize) -> Option<Vec<u64>> {
    if a.is_null(i) {
        return None;
    }
    Some(match a.data_type() {
        DataType::List(_) => {
            let l = a.as_list::<i32>();
            let o = l.value_offsets();
            l.values().as_primitive::<UInt64Type>().values()[o[i] as usize..o[i + 1] as usize].to_vec()
        }
        _ => unvarints(a.as_binary::<i64>().value(i)),
    })
}

/// Rows lo..hi of `c` all belong to one series. Returns the sum of their hashes.
fn hash_range(c: &PC, lo: usize, hi: usize, sid: &[u8; 16], prev: &mut i64) -> u64 {
    let mut s = 0u64;
    for i in lo..hi {
        let t = c.time.value(i);
        assert!(t > *prev, "times not increasing in a series");
        *prev = t;
        let mut r = RowF::default();
        if c.int.is_valid(i) {
            r.int = Some(c.int.value(i));
        } else if c.dbl.is_valid(i) {
            r.dbl = Some(c.dbl.value(i));
        } else {
            r.h = Hist {
                count: c.count.value(i),
                sum: of(&c.sum, i),
                min: of(&c.min, i),
                max: of(&c.max, i),
                bounds: flist(&c.bounds, i),
                buckets: ulist(&c.buckets, i),
                scale: of(&c.scale, i),
                zc: of(&c.zc, i),
                zt: of(&c.zt, i),
                po: of(&c.po, i),
                no: of(&c.no, i),
                pos: ulist(&c.pos, i),
                neg: ulist(&c.neg, i),
                ex: c.ex.is_valid(i).then(|| c.ex.value(i).to_vec()),
            };
        }
        s = s.wrapping_add(hash_point(sid, t, c.start.value(i), c.flags.value(i), &r));
    }
    s
}

fn reader(path: &Path, cols: Option<&[&str]>) -> parquet::arrow::arrow_reader::ParquetRecordBatchReader {
    let b = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    let b = match cols {
        None => b,
        Some(cs) => {
            let idx: Vec<usize> = cs.iter().map(|c| b.schema().index_of(c).unwrap()).collect();
            let m = ProjectionMask::roots(b.parquet_schema(), idx);
            b.with_projection(m)
        }
    };
    b.with_batch_size(65536).build().unwrap()
}

fn sid_at(a: &arrow_array::FixedSizeBinaryArray, i: usize) -> [u8; 16] {
    a.value(i).try_into().unwrap()
}

const POINT_NAMES: [&str; 19] = [
    "time_ns", "start_ns", "flags", "int_value", "double_value", "count", "sum", "min", "max", "bounds", "bucket_counts", "scale", "zero_count",
    "zero_threshold", "positive_offset", "negative_offset", "positive_counts", "negative_counts", "exemplars",
];

/// Reads every file back; returns (rows, checksum).
fn check(layout: Layout, dirs: &[PathBuf]) -> (u64, u64) {
    let (mut rows, mut sum) = (0u64, 0u64);
    for dir in dirs {
        match layout {
            Layout::L2 => {
                let mut ids: Vec<([u8; 16], u64)> = Vec::new();
                for b in reader(&dir.join("series.parquet"), Some(&["series_id", "points"])) {
                    let b = b.unwrap();
                    let s = b.column_by_name("series_id").unwrap().as_fixed_size_binary();
                    let p = b.column_by_name("points").unwrap().as_primitive::<UInt64Type>();
                    for i in 0..b.num_rows() {
                        ids.push((sid_at(s, i), p.value(i)));
                    }
                }
                let (mut si, mut left, mut prev) = (0usize, 0u64, i64::MIN);
                let mut started = false;
                for b in reader(&dir.join("points.parquet"), None) {
                    let b = b.unwrap();
                    let pc = PC::new(&|n| b.column_by_name(n).unwrap().clone());
                    let mut r = 0;
                    while r < b.num_rows() {
                        while left == 0 {
                            if started {
                                si += 1;
                            }
                            started = true;
                            left = ids[si].1;
                            prev = i64::MIN;
                        }
                        let take = (left as usize).min(b.num_rows() - r);
                        sum = sum.wrapping_add(hash_range(&pc, r, r + take, &ids[si].0, &mut prev));
                        r += take;
                        left -= take as u64;
                        rows += take as u64;
                    }
                }
            }
            Layout::L1 => {
                let mut cur = [0u8; 16];
                let mut prev = i64::MIN;
                let mut cols = vec!["series_id"];
                cols.extend(POINT_NAMES);
                for b in reader(&dir.join("wide.parquet"), Some(&cols)) {
                    let b = b.unwrap();
                    let pc = PC::new(&|n| b.column_by_name(n).unwrap().clone());
                    let s = b.column_by_name("series_id").unwrap().as_fixed_size_binary();
                    let mut r = 0;
                    while r < b.num_rows() {
                        let id = sid_at(s, r);
                        if id != cur {
                            cur = id;
                            prev = i64::MIN;
                        }
                        let mut e = r + 1;
                        while e < b.num_rows() && sid_at(s, e) == cur {
                            e += 1;
                        }
                        sum = sum.wrapping_add(hash_range(&pc, r, e, &cur, &mut prev));
                        rows += (e - r) as u64;
                        r = e;
                    }
                }
            }
            Layout::L3 => {
                let mut cols = vec!["series_id"];
                cols.extend(POINT_NAMES);
                for b in reader(&dir.join("lists.parquet"), Some(&cols)) {
                    let b = b.unwrap();
                    let lists = b.column_by_name("time_ns").unwrap().as_list::<i32>().clone();
                    let pc = PC::new(&|n| b.column_by_name(n).unwrap().as_list::<i32>().values().clone());
                    let s = b.column_by_name("series_id").unwrap().as_fixed_size_binary();
                    let o = lists.value_offsets();
                    for r in 0..b.num_rows() {
                        let mut prev = i64::MIN;
                        sum = sum.wrapping_add(hash_range(&pc, o[r] as usize, o[r + 1] as usize, &sid_at(s, r), &mut prev));
                        rows += (o[r + 1] - o[r]) as u64;
                    }
                }
            }
        }
    }
    (rows, sum)
}

// ---------------------------------------------------------------- stream reads

const STREAM_COLS: [&str; 5] = ["time_ns", "start_ns", "flags", "int_value", "double_value"];

fn selection(ranges: &[(u64, u64)]) -> RowSelection {
    let mut v = Vec::new();
    let mut cur = 0u64;
    for &(f, n) in ranges {
        if f > cur {
            v.push(RowSelector::skip((f - cur) as usize));
        }
        v.push(RowSelector::select(n as usize));
        cur = f + n;
    }
    RowSelection::from(v)
}

fn read_selected(path: &Path, cols: &[&str], sel: RowSelection) -> u64 {
    let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
    let b = ParquetRecordBatchReaderBuilder::try_new_with_options(File::open(path).unwrap(), opts).unwrap();
    let idx: Vec<usize> = cols.iter().map(|c| b.schema().index_of(c).unwrap()).collect();
    let m = ProjectionMask::roots(b.parquet_schema(), idx);
    let r = b.with_projection(m).with_row_selection(sel).with_batch_size(65536).build().unwrap();
    let mut n = 0u64;
    for x in r {
        let x = x.unwrap();
        // list columns of a series-major table: count the points, not the rows
        n += match x.column(0).data_type() {
            DataType::List(_) => {
                let l = x.column(0).as_list::<i32>();
                (l.value_offsets()[l.len()] - l.value_offsets()[0]) as u64
            }
            _ => x.num_rows() as u64,
        };
    }
    n
}

/// Reads the target stream (one host's series, or all hosts) back from every part.
fn read_stream(layout: Layout, dirs: &[PathBuf], d: &Data, host: bool) -> (f64, u64) {
    let t = Instant::now();
    let mut rows = 0u64;
    let sel = if host { &d.sel_host } else { &d.sel_all };
    let host_ids: HashSet<[u8; 16]> = (0..d.series.len()).filter(|&s| sel[s]).map(|s| d.series[s].id).collect();
    for dir in dirs {
        match layout {
            Layout::L2 => {
                let mut ranges = Vec::new();
                for b in reader(&dir.join("series.parquet"), None) {
                    let b = b.unwrap();
                    let name = b.column_by_name("name").unwrap().as_string::<i32>();
                    let res = b.column_by_name("resource").unwrap().as_binary::<i64>();
                    let fp = b.column_by_name("first_point").unwrap().as_primitive::<UInt64Type>();
                    let np = b.column_by_name("points").unwrap().as_primitive::<UInt64Type>();
                    for i in 0..b.num_rows() {
                        if name.value(i) == TARGET && (!host || contains(res.value(i), HOST.as_bytes())) {
                            match ranges.last_mut() {
                                Some((f, n)) if *f + *n == fp.value(i) => *n += np.value(i),
                                _ => ranges.push((fp.value(i), np.value(i))),
                            }
                        }
                    }
                }
                if !ranges.is_empty() {
                    rows += read_selected(&dir.join("points.parquet"), &STREAM_COLS, selection(&ranges));
                }
            }
            Layout::L1 => {
                let path = dir.join("wide.parquet");
                let b = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
                let ni = b.schema().index_of("name").unwrap();
                let keep: Vec<usize> = b
                    .metadata()
                    .row_groups()
                    .iter()
                    .enumerate()
                    .filter(|(_, rg)| match rg.column(ni).statistics() {
                        Some(Statistics::ByteArray(s)) => match (s.min_bytes_opt(), s.max_bytes_opt()) {
                            (Some(lo), Some(hi)) => lo <= TARGET.as_bytes() && TARGET.as_bytes() <= hi,
                            _ => true,
                        },
                        _ => true,
                    })
                    .map(|(i, _)| i)
                    .collect();
                if keep.is_empty() {
                    continue;
                }
                let mut cols = vec!["name", "series_id"];
                cols.extend(STREAM_COLS);
                let idx: Vec<usize> = cols.iter().map(|c| b.schema().index_of(c).unwrap()).collect();
                let m = ProjectionMask::roots(b.parquet_schema(), idx);
                let r = b.with_row_groups(keep).with_projection(m).with_batch_size(65536).build().unwrap();
                for x in r {
                    let x = x.unwrap();
                    let nm = x.column_by_name("name").unwrap().as_dictionary::<Int32Type>();
                    let vals = nm.values().as_string::<i32>();
                    let ok: Vec<bool> = (0..vals.len()).map(|k| vals.value(k) == TARGET).collect();
                    let s = x.column_by_name("series_id").unwrap().as_fixed_size_binary();
                    for i in 0..x.num_rows() {
                        if ok[nm.keys().value(i) as usize] && (!host || host_ids.contains(&sid_at(s, i))) {
                            rows += 1;
                        }
                    }
                }
            }
            Layout::L3 => {
                let path = dir.join("lists.parquet");
                let mut sels: Vec<(u64, u64)> = Vec::new();
                let mut row = 0u64;
                for b in reader(&path, Some(&["name", "resource"])) {
                    let b = b.unwrap();
                    let name = b.column_by_name("name").unwrap().as_string::<i32>();
                    let res = b.column_by_name("resource").unwrap().as_binary::<i64>();
                    for i in 0..b.num_rows() {
                        if name.value(i) == TARGET && (!host || contains(res.value(i), HOST.as_bytes())) {
                            match sels.last_mut() {
                                Some((f, n)) if *f + *n == row => *n += 1,
                                _ => sels.push((row, 1)),
                            }
                        }
                        row += 1;
                    }
                }
                if !sels.is_empty() {
                    rows += read_selected(&path, &STREAM_COLS, selection(&sels));
                }
            }
        }
    }
    (t.elapsed().as_secs_f64(), rows)
}

// ---------------------------------------------------------------- jobs

struct Job {
    layout: Layout,
    win: &'static str,
    codec: Codec,
    cfg: Cfg,
    vary: String,
}

fn run_job(d: &Data, ds: &str, j: &Job, out: &Path) -> serde_json::Value {
    let win_ns: i64 = if j.win == "2h" { 7_200_000_000_000 } else { 900_000_000_000 };
    let ps = parts(d, win_ns);
    let mut st = Stats::default();
    let (mut build_s, mut write_s) = (0f64, 0f64);
    let mut dirs = Vec::new();
    let mut series_rows = 0u64;
    for (w, rs) in &ps {
        let dir = out.join(format!("p{w}"));
        std::fs::create_dir_all(&dir).unwrap();
        series_rows += rs.len() as u64;
        let t = Instant::now();
        match j.layout {
            Layout::L2 => {
                let (sb, pb) = l2_batches(d, rs, &j.cfg);
                build_s += t.elapsed().as_secs_f64();
                let standalone = std::env::var("PROPS").is_ok_and(|v| v == "final");
                let (sp, pp) = if standalone {
                    use crate::props::{metric_parquet_props as mp, MetricTable as MT};
                    (mp(MT::Series, &sb.schema()), mp(MT::Points, &pb.schema()))
                } else {
                    (props(&j.cfg, j.codec, Tbl::Series, &sb.schema()), props(&j.cfg, j.codec, Tbl::Points, &pb.schema()))
                };
                write_s += write(&dir.join("series.parquet"), &sb, sp, &mut st, "series.parquet");
                write_s += write(&dir.join("points.parquet"), &pb, pp, &mut st, "points.parquet");
            }
            Layout::L1 => {
                let b = l1_batch(d, rs, &j.cfg);
                build_s += t.elapsed().as_secs_f64();
                write_s += write(&dir.join("wide.parquet"), &b, props(&j.cfg, j.codec, Tbl::Wide, &b.schema()), &mut st, "wide.parquet");
            }
            Layout::L3 => {
                let b = l3_batch(d, rs, &j.cfg);
                build_s += t.elapsed().as_secs_f64();
                let mut c = j.cfg.clone();
                if c.l3eq {
                    let pps = (b.num_rows().max(1) as f64).recip() * rs.iter().map(|r| r.2 - r.1).sum::<usize>() as f64;
                    c.rg = ((c.rg as f64 / pps) as usize).max(1);
                    c.page = ((c.page as f64 / pps) as usize).max(1);
                }
                write_s += write(&dir.join("lists.parquet"), &b, props(&c, j.codec, Tbl::Lists, &b.schema()), &mut st, "lists.parquet");
            }
        }
        dirs.push(dir);
    }
    let (rh_s, rh_n) = read_stream(j.layout, &dirs, d, true);
    let (ra_s, ra_n) = read_stream(j.layout, &dirs, d, false);
    let (rows, sum) = check(j.layout, &dirs);
    let ok = rows == d.points() as u64 && sum == d.checksum && rh_n == d.expected(true) && ra_n == d.expected(false);
    if !ok {
        eprintln!("MISMATCH {ds} rows {rows}/{} sum {sum:x}/{:x} host {rh_n}/{} all {ra_n}/{}", d.points(), d.checksum, d.expected(true), d.expected(false));
    }
    std::fs::remove_dir_all(out).ok();
    let total: u64 = st.file_bytes.values().sum();
    let mut cols = serde_json::Map::new();
    for ((f, c), (a, b)) in &st.cols {
        cols.entry(f.clone()).or_insert_with(|| serde_json::json!({})).as_object_mut().unwrap().insert(c.clone(), serde_json::json!([a, b]));
    }
    let mut encs = serde_json::Map::new();
    for ((f, c), s) in &st.encs {
        let v = s.iter().cloned().collect::<Vec<_>>().join("+");
        encs.entry(f.clone()).or_insert_with(|| serde_json::json!({})).as_object_mut().unwrap().insert(c.clone(), serde_json::json!(v));
    }
    let overhead: BTreeMap<_, _> = st.file_bytes.iter().map(|(k, v)| (k.clone(), v - st.chunk_bytes[k])).collect();
    serde_json::json!({"type":"layout","dataset":ds,
        "layout":match j.layout {Layout::L1=>"l1",Layout::L2=>"l2",Layout::L3=>"l3"},
        "window":j.win,"codec":match j.codec {Codec::Zstd=>"zstd3",Codec::None=>"none"},
        "cfg":j.cfg.show(),"vary":j.vary,"parts":ps.len(),"points":d.points(),"series_rows":series_rows,
        "bytes":{"files":st.file_bytes,"total":total},"bytes_per_point":total as f64/d.points() as f64,
        "footer_overhead":overhead,"columns":cols,"encodings":encs,
        "build_s":build_s,"write_s":write_s,"read_host_s":rh_s,"read_all_s":ra_s,"read_host_rows":rh_n,"read_all_rows":ra_n,
        "check":{"ok":ok,"rows":rows,"checksum":format!("{sum:016x}")}})
}

fn variants() -> Vec<(String, Cfg)> {
    let mut v = vec![("base".to_string(), Cfg::base())];
    let opts = [
        "time=delta256", "time=delta128", "time=bss", "time=plain", "start=delta128", "dbl=alp", "dbl=plain", "dbl=dict", "int=delta128", "int=dict",
        "bounds=bin", "counts=delta", "counts=varint", "rg=16384", "page=4096",
    ];
    for o in opts {
        v.push((o.to_string(), Cfg::parse(o)));
    }
    v
}

pub fn run(file: &str, name: &str, plan: &str, cfg: Option<&str>) {
    let t = Instant::now();
    let d = load(file);
    let mut f = d.facts(name);
    f["load_s"] = serde_json::json!(t.elapsed().as_secs_f64());
    println!("{f}");
    let out = PathBuf::from(std::env::var("OUT").unwrap_or("/data/out".into())).join(name);
    let mut jobs: Vec<Job> = Vec::new();
    let mk = |layout, win, codec, cfg: &Cfg, vary: &str| Job { layout, win, codec, cfg: cfg.clone(), vary: vary.to_string() };
    for (win, codec) in [("2h", Codec::Zstd), ("2h", Codec::None), ("15m", Codec::Zstd), ("15m", Codec::None)] {
        match plan {
            "variants" => {
                for (vary, c) in variants() {
                    jobs.push(mk(Layout::L2, win, codec, &c, &vary));
                }
                jobs.push(mk(Layout::L1, win, codec, &Cfg::base(), "base"));
                jobs.push(mk(Layout::L3, win, codec, &Cfg::base(), "base"));
            }
            "final" => {
                let c = Cfg::parse(cfg.unwrap());
                for l in if c.l3eq { vec![Layout::L3] } else { vec![Layout::L2, Layout::L1, Layout::L3] } {
                    jobs.push(mk(l, win, codec, &c, "final"));
                }
            }
            "list" => {
                if win == "2h" && matches!(codec, Codec::Zstd) {
                    for c in cfg.unwrap().split(';') {
                        jobs.push(mk(Layout::L2, win, codec, &Cfg::parse(c), c));
                    }
                }
            }
            _ => panic!("plan"),
        }
    }
    for j in &jobs {
        println!("{}", run_job(&d, name, j, &out));
        use std::io::Write;
        std::io::stdout().flush().ok();
    }
}
