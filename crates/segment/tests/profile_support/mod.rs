//! Helpers for the profile part tests, as a module of each test file that uses
//! them: a model of samples with their stacks spelled out, a generator of
//! them, the buffered batches that hold them, a writer of parts and the
//! read-back of a part to compare with the model.
#![allow(dead_code)]

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt32Type};
use arrow_array::{Array, RecordBatch};
use nwdb_core::{
    BatchLimits, Frame, Link, Origin, PartMeta, ProfileBatchBuilder, ProfileColumns, ProfileRecord,
    ProfileRow, SpanId, TraceId, part_dir_name,
};
use nwdb_segment::{
    ProfileEntry, ProfilePartReader, ProfilePartWriter, ProfileRowRef, ServiceFilter,
    WriterOptions, profile_col as p, profile_cuts, profile_frame_at, sorted_profile_rows,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::path::{Path, PathBuf};

pub const WINDOW_START: i64 = 1_699_999_200_000_000_000;
pub const WINDOW_NS: i64 = 7_200_000_000_000;

/// A frame with owned strings. The fields outside the identity follow from the
/// address, so that two equal identities are equal frames.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct F {
    pub function: String,
    pub system: String,
    pub file: String,
    pub line: i64,
    pub inlined: bool,
    pub mapping: String,
    pub mapping_attrs: Vec<u8>,
    pub address: u64,
    pub location_attrs: Vec<u8>,
    /// Where the mapping was loaded: outside the identity.
    pub load: u64,
}

impl F {
    pub fn named(name: &str) -> Self {
        F {
            function: name.to_string(),
            ..F::default()
        }
    }

    pub fn get(&self) -> Frame<'_> {
        Frame {
            function_name: &self.function,
            system_name: &self.system,
            file_name: &self.file,
            start_line: self.line / 2,
            line: self.line,
            column: self.line % 7,
            inlined: self.inlined,
            mapping_file_name: &self.mapping,
            mapping_attrs: &self.mapping_attrs,
            address_is_normalised: self.address.is_multiple_of(2),
            address: self.address,
            location_attrs: &self.location_attrs,
            raw_address: self.address.wrapping_add((1 << 40) + self.load),
            memory_start: (self.address & !0xfff) + self.load,
            memory_limit: u64::MAX,
            file_offset: self.address % 4096,
        }
    }

    fn owned(f: Frame<'_>) -> Self {
        let out = F {
            function: f.function_name.to_string(),
            system: f.system_name.to_string(),
            file: f.file_name.to_string(),
            line: f.line,
            inlined: f.inlined,
            mapping: f.mapping_file_name.to_string(),
            mapping_attrs: f.mapping_attrs.to_vec(),
            address: f.address,
            location_attrs: f.location_attrs.to_vec(),
            load: f.raw_address.wrapping_sub(f.address).wrapping_sub(1 << 40),
        };
        assert_eq!(out.get(), f, "every column of the frame came back");
        out
    }
}

/// One sample with everything it refers to.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Row {
    pub service: Option<String>,
    pub sample_type: String,
    pub sample_unit: String,
    pub period_type: String,
    pub period_unit: String,
    pub period: i64,
    pub time_ns: i64,
    pub value: i64,
    pub values: Vec<i64>,
    pub timestamps: Vec<i64>,
    pub stack: Vec<F>,
    pub attrs: Vec<u8>,
    pub profile_id: Option<[u8; 16]>,
    pub start_ns: i64,
    pub duration_ns: i64,
    pub profile_attrs: Vec<u8>,
    pub dropped: u32,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub resource: Option<Vec<u8>>,
    pub scope_name: Option<String>,
    pub scope_version: Option<String>,
    pub scope: Option<Vec<u8>>,
    pub resource_url: Option<String>,
    pub scope_url: Option<String>,
}

impl Row {
    /// The order of the samples of a part.
    pub fn key(&self) -> (Option<&str>, &str, &str, &str, &str, i64, i64) {
        (
            self.service.as_deref(),
            &self.sample_type,
            &self.sample_unit,
            &self.period_type,
            &self.period_unit,
            self.period,
            self.time_ns,
        )
    }

    /// A plain sample of `stack` at `k` milliseconds into the window.
    pub fn at(k: i64, stack: Vec<F>) -> Self {
        Row {
            service: Some("api".to_string()),
            sample_type: "cpu".to_string(),
            sample_unit: "nanoseconds".to_string(),
            period_type: "cpu".to_string(),
            period_unit: "nanoseconds".to_string(),
            period: 10_000_000,
            time_ns: WINDOW_START + k * 1_000_000,
            value: 1,
            values: vec![1],
            start_ns: WINDOW_START + k * 1_000_000 - 500,
            duration_ns: 500,
            stack,
            ..Row::default()
        }
    }
}

/// What a generator draws from: the frames and stacks samples share.
pub struct Pool {
    pub frames: Vec<F>,
    pub stacks: Vec<Vec<F>>,
}

pub fn pool(seed: u64, frames: usize, stacks: usize, depth: usize) -> Pool {
    let mut rng = StdRng::seed_from_u64(seed);
    let frames: Vec<F> = (0..frames)
        .map(|i| F {
            function: format!("pkg/module{}.function_{i}", i % 13),
            system: if i % 3 == 0 {
                format!("_ZN{i}E")
            } else {
                String::new()
            },
            file: format!("/src/module{}/file{}.go", i % 13, i % 29),
            line: rng.random_range(1..2000),
            inlined: i % 5 == 0,
            mapping: format!("/usr/lib/lib{}.so", i % 4),
            mapping_attrs: vec![3, 1, 2, (i % 4) as u8],
            address: 0x40_0000 + (i as u64) * 24,
            location_attrs: vec![1, (i % 2) as u8],
            load: 0,
        })
        .collect();
    let mut out = vec![Vec::new()];
    while out.len() < stacks {
        let n = rng.random_range(1..=depth);
        out.push(
            (0..n)
                .map(|_| frames[rng.random_range(0..frames.len())].clone())
                .collect(),
        );
    }
    Pool {
        frames,
        stacks: out,
    }
}

/// `n` samples of `pool`, in no particular order: three services (one absent),
/// two sample types, two periods, the three shapes of values, links, ids.
pub fn rows(seed: u64, n: usize, pool: &Pool) -> Vec<Row> {
    let mut rng = StdRng::seed_from_u64(seed);
    (0..n)
        .map(|_| {
            let k = rng.random_range(0..7_000_000i64);
            let mut r = Row::at(
                k,
                pool.stacks[rng.random_range(0..pool.stacks.len())].clone(),
            );
            r.service = [None, Some("api".to_string()), Some("worker".to_string())]
                [rng.random_range(0..3)]
            .clone();
            if rng.random_bool(0.3) {
                r.sample_type = "alloc_space".to_string();
                r.sample_unit = "bytes".to_string();
                r.period = 524_288;
            }
            r.time_ns = WINDOW_START + rng.random_range(0..40) * 100_000_000_000;
            r.start_ns = r.time_ns - rng.random_range(0..10_000_000_000);
            r.duration_ns = r.time_ns - r.start_ns;
            match rng.random_range(0..3) {
                0 => r.values = vec![rng.random_range(-50..1_000_000)],
                1 => {
                    let m = rng.random_range(1..4);
                    r.values = (0..m).map(|i| i64::from(i) - 1).collect();
                    r.timestamps = (0..m).map(|i| r.start_ns + i64::from(i)).collect();
                }
                _ => {
                    r.values = Vec::new();
                    r.timestamps = vec![r.start_ns, r.start_ns + 7, r.start_ns + 7];
                }
            }
            r.value = if r.values.is_empty() {
                r.timestamps.len() as i64
            } else {
                r.values.iter().sum()
            };
            r.attrs = vec![2, 0x0a, rng.random_range(0..5)];
            if rng.random_bool(0.5) {
                r.trace_id = Some([rng.random_range(1..4); 16]);
                r.span_id = rng.random_bool(0.7).then(|| [rng.random_range(1..9); 8]);
            }
            r.profile_id = rng.random_bool(0.5).then(|| [rng.random_range(0..3); 16]);
            r.profile_attrs = vec![1, rng.random_range(0..2)];
            r.dropped = rng.random_range(0..3);
            r.resource = r.service.as_ref().map(|s| s.clone().into_bytes());
            r.scope_name = rng.random_bool(0.5).then(|| "profiler".to_string());
            r
        })
        .collect()
}

/// The buffered batches of `rows`, `per_batch` rows each.
pub fn batches(rows: &[Row], per_batch: usize) -> Vec<RecordBatch> {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    let mut out = Vec::new();
    for chunk in rows.chunks(per_batch) {
        for r in chunk {
            let origin = b.intern_origin(&Origin {
                service_name: r.service.as_deref(),
                resource: r.resource.as_deref(),
                scope_name: r.scope_name.as_deref(),
                scope_version: r.scope_version.as_deref(),
                scope: r.scope.as_deref(),
                resource_schema_url: r.resource_url.as_deref(),
                scope_schema_url: r.scope_url.as_deref(),
            });
            let frames: Vec<_> = r
                .stack
                .iter()
                .map(|f| {
                    let mut encoded = Vec::new();
                    f.get().encode(&mut encoded);
                    b.intern_frame(&encoded).unwrap().0
                })
                .collect();
            let stack = b.intern_stack(&frames);
            let mut record = Vec::new();
            ProfileRecord {
                profile_id: r.profile_id,
                profile_start_ns: r.start_ns,
                duration_ns: r.duration_ns,
                sample_type: &r.sample_type,
                sample_unit: &r.sample_unit,
                period_type: &r.period_type,
                period_unit: &r.period_unit,
                period: r.period,
                attrs: &r.profile_attrs,
                dropped_attributes_count: r.dropped,
            }
            .encode(&mut record);
            let profile = b.intern_profile(&record).unwrap();
            let attrs = b.intern_attrs(&r.attrs);
            let link = b.intern_link(Link {
                trace_id: r.trace_id.map(TraceId),
                span_id: r.span_id.map(SpanId),
            });
            b.append(&ProfileRow {
                origin,
                profile,
                attrs,
                link,
                stack,
                time_ns: r.time_ns,
                value: r.value,
                values: &r.values,
                timestamps: &r.timestamps,
            });
        }
        out.push(b.finish());
    }
    out
}

pub fn columns(batches: &[RecordBatch]) -> Vec<ProfileColumns<'_>> {
    batches
        .iter()
        .map(|b| ProfileColumns::try_new(b).unwrap())
        .collect()
}

pub fn part_dir(root: &Path, id: u64) -> PathBuf {
    root.join(part_dir_name(id))
}

/// Writes `rows`, all of one window, as part `id`, from batches of
/// `per_batch` rows.
pub fn write_part(
    root: &Path,
    id: u64,
    rows: &[Row],
    per_batch: usize,
    options: WriterOptions,
) -> PartMeta {
    let batches = batches(rows, per_batch);
    let cols = columns(&batches);
    let refs = sorted_profile_rows(&cols, WINDOW_NS);
    let cuts = profile_cuts(&cols, &refs, WINDOW_NS);
    assert_eq!(cuts.len(), 1);
    let mut w = ProfilePartWriter::create(root, id, cuts[0].0, WINDOW_NS, options).unwrap();
    for chunk in refs.chunks(1000) {
        w.write(&cols, chunk).unwrap();
    }
    w.finish(0).unwrap()
}

pub fn open(root: &Path, meta: &PartMeta) -> ProfilePartReader {
    ProfilePartReader::open(part_dir(root, meta.part_id), meta).unwrap()
}

/// The rows of the model as a part keeps them: in sort order, equal keys in
/// the order given.
pub fn sorted(rows: &[Row]) -> Vec<Row> {
    let mut out = rows.to_vec();
    out.sort_by(|a, b| a.key().cmp(&b.key()));
    out
}

/// The `u32` values of a list column at `row`.
pub fn u32_list(batch: &RecordBatch, column: usize, row: usize) -> Vec<u32> {
    batch
        .column(column)
        .as_list::<i32>()
        .value(row)
        .as_primitive::<UInt32Type>()
        .values()
        .to_vec()
}

/// Every stack of the part as the frames of its rows.
pub fn stacks_of(r: &ProfilePartReader) -> Vec<Vec<F>> {
    let frame_rows: Vec<u32> = (0..r.frame_count() as u32).collect();
    let mut frames = Vec::new();
    for b in r.frames(&frame_rows, None).unwrap() {
        frames.extend((0..b.num_rows()).map(|i| F::owned(profile_frame_at(&b, i))));
    }
    let stack_rows: Vec<u32> = (0..r.stack_count() as u32).collect();
    let mut stacks = Vec::new();
    for b in r.stacks(&stack_rows, None).unwrap() {
        for i in 0..b.num_rows() {
            stacks.push(
                u32_list(&b, 1, i)
                    .into_iter()
                    .map(|f| frames[f as usize].clone())
                    .collect(),
            );
        }
    }
    stacks
}

/// Every sample of the part, resolved, in row order.
pub fn read_back(r: &ProfilePartReader) -> Vec<Row> {
    let stacks = stacks_of(r);
    let mut out = Vec::new();
    for b in r.samples(0, r.sample_count(), None).unwrap() {
        let col = |name: &str| b.column_by_name(name).unwrap().clone();
        let text = |name: &str, i: usize| {
            let c = col(name);
            let d = c.as_dictionary::<Int32Type>();
            d.key(i)
                .map(|k| d.values().as_string::<i32>().value(k).to_string())
        };
        let bin = |name: &str, i: usize| {
            let c = col(name);
            let d = c.as_dictionary::<Int32Type>();
            d.key(i)
                .map(|k| d.values().as_binary::<i64>().value(k).to_vec())
        };
        let int = |name: &str, i: usize| col(name).as_primitive::<Int64Type>().value(i);
        let ints = |name: &str, i: usize| {
            col(name)
                .as_list::<i32>()
                .value(i)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        };
        let fixed = |name: &str, i: usize| {
            let c = col(name);
            let a = c.as_fixed_size_binary();
            a.is_valid(i).then(|| a.value(i).to_vec())
        };
        for i in 0..b.num_rows() {
            let stack = col("stack").as_primitive::<UInt32Type>().value(i);
            out.push(Row {
                service: text("service_name", i),
                sample_type: text(p::SAMPLE_TYPE, i).unwrap(),
                sample_unit: text(p::SAMPLE_UNIT, i).unwrap(),
                period_type: text(p::PERIOD_TYPE, i).unwrap(),
                period_unit: text(p::PERIOD_UNIT, i).unwrap(),
                period: int(p::PERIOD, i),
                time_ns: int("time_ns", i),
                value: int("value", i),
                values: ints("values", i),
                timestamps: ints("timestamps", i),
                stack: stacks[stack as usize].clone(),
                attrs: bin("attrs", i).unwrap(),
                profile_id: fixed(p::PROFILE_ID, i).map(|v| v.try_into().unwrap()),
                start_ns: int(p::PROFILE_START_NS, i),
                duration_ns: int(p::DURATION_NS, i),
                profile_attrs: bin(p::PROFILE_ATTRS, i).unwrap(),
                dropped: col("dropped_attributes_count")
                    .as_primitive::<UInt32Type>()
                    .value(i),
                trace_id: fixed("trace_id", i).map(|v| v.try_into().unwrap()),
                span_id: fixed("span_id", i).map(|v| v.try_into().unwrap()),
                resource: bin("resource", i),
                scope_name: text("scope_name", i),
                scope_version: text("scope_version", i),
                scope: bin("scope", i),
                resource_url: text("resource_schema_url", i),
                scope_url: text("scope_schema_url", i),
            });
        }
    }
    out
}

pub fn refs(n: usize) -> Vec<ProfileRowRef> {
    (0..n as u32)
        .map(|row| ProfileRowRef { batch: 0, row })
        .collect()
}

/// Every entry of the directory.
pub fn entries(r: &ProfilePartReader) -> Vec<ProfileEntry> {
    r.entries(ServiceFilter::All).map(Result::unwrap).collect()
}
