//! Helpers for the metric part tests, as a module of each test file that uses
//! them: a model of the series and points of a part, a generator of them in
//! the order a part needs, a writer of the model and the read-back of a part
//! to compare with it.
#![allow(dead_code)]

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, RecordBatch};
use arrow_select::concat::concat_batches;
use nwdb_core::{
    BatchLimits, MetricBatchBuilder, MetricRecord, Origin, PartMeta, Result, col, part_dir_name,
    points_schema,
};
use nwdb_segment::{MetricPartReader, MetricPartWriter, SeriesRow, StreamEntry, WriterOptions};
use rand::rngs::StdRng;
use rand::{Rng, RngCore};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

pub const WINDOW_START: i64 = 1_700_000_000_000_000_000;
pub const WINDOW_NS: i64 = 7_200_000_000_000;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Stream {
    pub name: String,
    pub kind: u8,
    pub temporality: u8,
    pub monotonic: bool,
    pub unit: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct OriginOwned {
    pub resource: Option<Vec<u8>>,
    pub service_name: Option<String>,
    pub resource_schema_url: Option<String>,
    pub scope: Option<Vec<u8>>,
    pub scope_name: Option<String>,
    pub scope_version: Option<String>,
    pub scope_schema_url: Option<String>,
}

impl OriginOwned {
    pub fn get(&self) -> Origin<'_> {
        Origin {
            resource: self.resource.as_deref(),
            service_name: self.service_name.as_deref(),
            resource_schema_url: self.resource_schema_url.as_deref(),
            scope: self.scope.as_deref(),
            scope_name: self.scope_name.as_deref(),
            scope_version: self.scope_version.as_deref(),
            scope_schema_url: self.scope_schema_url.as_deref(),
        }
    }
}

/// One point, with every column of the points table.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Pt {
    pub time_ns: i64,
    pub start_ns: i64,
    pub flags: u32,
    pub int_value: Option<i64>,
    pub double_value: Option<f64>,
    pub count: Option<u64>,
    pub sum: Option<f64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub bounds: Option<Vec<f64>>,
    pub bucket_counts: Option<Vec<u64>>,
    pub scale: Option<i32>,
    pub zero_count: Option<u64>,
    pub zero_threshold: Option<f64>,
    pub positive_offset: Option<i32>,
    pub negative_offset: Option<i32>,
    pub positive_counts: Option<Vec<u64>>,
    pub negative_counts: Option<Vec<u64>>,
    pub quantiles: Option<Vec<f64>>,
    pub quantile_values: Option<Vec<f64>>,
    pub exemplars: Option<Vec<u8>>,
}

impl Pt {
    pub fn record(&self) -> MetricRecord<'_> {
        MetricRecord {
            time_ns: self.time_ns,
            start_ns: self.start_ns,
            flags: self.flags,
            int_value: self.int_value,
            double_value: self.double_value,
            count: self.count,
            sum: self.sum,
            min: self.min,
            max: self.max,
            bounds: self.bounds.as_deref(),
            bucket_counts: self.bucket_counts.as_deref(),
            scale: self.scale,
            zero_count: self.zero_count,
            zero_threshold: self.zero_threshold,
            positive_offset: self.positive_offset,
            negative_offset: self.negative_offset,
            positive_counts: self.positive_counts.as_deref(),
            negative_counts: self.negative_counts.as_deref(),
            quantiles: self.quantiles.as_deref(),
            quantile_values: self.quantile_values.as_deref(),
            exemplars: self.exemplars.as_deref(),
            ..MetricRecord::default()
        }
    }

    /// A point of a stream of `kind`, with values drawn from `rng`.
    pub fn random(rng: &mut StdRng, kind: u8, time_ns: i64) -> Self {
        let mut p = Pt {
            time_ns,
            start_ns: if rng.random_bool(0.5) {
                WINDOW_START
            } else {
                WINDOW_START + rng.random_range(0..1_000_000)
            },
            ..Pt::default()
        };
        match kind {
            5 | 7 => {
                if rng.random_bool(0.5) {
                    p.int_value = Some(rng.random_range(-1000..1_000_000));
                } else {
                    p.double_value = Some(rng.random_range(0..1000) as f64 / 8.0);
                }
                if rng.random_bool(0.1) {
                    p.exemplars = Some(vec![3, 0x0a, 1, 7]);
                }
            }
            9 => {
                let n = rng.random_range(0..6);
                p.count = Some(rng.random_range(0..1000));
                p.sum = Some(rng.random_range(0..5000) as f64);
                p.min = rng.random_bool(0.5).then_some(0.5);
                p.max = rng.random_bool(0.5).then_some(99.0);
                p.bounds = Some((0..n).map(|i| f64::from(i) * 10.0).collect());
                p.bucket_counts = Some((0..=n).map(|_| rng.random_range(0..50)).collect());
            }
            10 => {
                p.count = Some(rng.random_range(0..1000));
                p.sum = Some(1.5);
                p.scale = Some(rng.random_range(-3..8));
                p.zero_count = Some(rng.random_range(0..3));
                p.zero_threshold = Some(0.0);
                p.positive_offset = Some(rng.random_range(-4..4));
                p.negative_offset = Some(0);
                p.positive_counts = Some(
                    (0..rng.random_range(0..9))
                        .map(|_| rng.random_range(0..9))
                        .collect(),
                );
                p.negative_counts = Some(Vec::new());
            }
            _ => {
                p.count = Some(rng.random_range(0..100));
                p.sum = Some(2.5);
                p.quantiles = Some(vec![0.5, 0.99]);
                p.quantile_values = Some(vec![1.0, 9.0]);
            }
        }
        p
    }
}

/// A series: the identity of its stream, its id, and its points.
#[derive(Clone, Debug)]
pub struct SeriesModel {
    pub stream: Stream,
    pub id: [u8; 16],
    pub description: Option<String>,
    pub metadata: Option<Vec<u8>>,
    pub origin: OriginOwned,
    pub attrs: Vec<u8>,
    pub pts: Vec<Pt>,
}

impl SeriesModel {
    pub fn row(&self) -> SeriesRow<'_> {
        SeriesRow {
            name: &self.stream.name,
            kind: self.stream.kind,
            temporality: self.stream.temporality,
            monotonic: self.stream.monotonic,
            unit: &self.stream.unit,
            series_id: self.id,
            description: self.description.as_deref(),
            metadata: self.metadata.as_deref(),
            origin: self.origin.get(),
            attrs: &self.attrs,
        }
    }
}

/// A series row as read back, with `first_point` and `points`.
#[derive(Clone, Debug, PartialEq)]
pub struct SeriesObs {
    pub stream: Stream,
    pub id: [u8; 16],
    pub description: Option<String>,
    pub metadata: Option<Vec<u8>>,
    pub origin: OriginOwned,
    pub attrs: Vec<u8>,
    pub first_point: u64,
    pub points: u64,
}

pub fn expected_series(model: &[SeriesModel]) -> Vec<SeriesObs> {
    let mut first = 0;
    model
        .iter()
        .map(|s| {
            let o = SeriesObs {
                stream: s.stream.clone(),
                id: s.id,
                description: s.description.clone(),
                metadata: s.metadata.clone(),
                origin: s.origin.clone(),
                attrs: s.attrs.clone(),
                first_point: first,
                points: s.pts.len() as u64,
            };
            first += o.points;
            o
        })
        .collect()
}

fn dstr(c: &dyn Array, row: usize) -> Option<String> {
    let d = c.as_dictionary::<Int32Type>();
    d.key(row)
        .map(|k| d.values().as_string::<i32>().value(k).to_string())
}

fn dbin(c: &dyn Array, row: usize) -> Option<Vec<u8>> {
    let d = c.as_dictionary::<Int32Type>();
    d.key(row)
        .map(|k| d.values().as_binary::<i64>().value(k).to_vec())
}

/// The series rows of `batches`, which have every column of the series schema.
pub fn observe(batches: &[RecordBatch]) -> Vec<SeriesObs> {
    let mut out = Vec::new();
    for b in batches {
        let c = |n: &str| b.column(b.schema().index_of(n).unwrap()).clone();
        for r in 0..b.num_rows() {
            out.push(SeriesObs {
                stream: Stream {
                    name: dstr(&*c(col::NAME), r).unwrap(),
                    kind: c(col::KIND)
                        .as_primitive::<arrow_array::types::UInt8Type>()
                        .value(r),
                    temporality: c(col::TEMPORALITY)
                        .as_primitive::<arrow_array::types::UInt8Type>()
                        .value(r),
                    monotonic: c(col::MONOTONIC).as_boolean().value(r),
                    unit: dstr(&*c(col::UNIT), r).unwrap(),
                },
                id: c(col::SERIES_ID)
                    .as_fixed_size_binary()
                    .value(r)
                    .try_into()
                    .unwrap(),
                description: dstr(&*c(col::DESCRIPTION), r),
                metadata: {
                    let m = c(col::METADATA);
                    let m = m.as_binary::<i64>();
                    m.is_valid(r).then(|| m.value(r).to_vec())
                },
                origin: OriginOwned {
                    resource: dbin(&*c(col::RESOURCE), r),
                    service_name: dstr(&*c(col::SERVICE_NAME), r),
                    resource_schema_url: dstr(&*c(col::RESOURCE_SCHEMA_URL), r),
                    scope: dbin(&*c(col::SCOPE), r),
                    scope_name: dstr(&*c(col::SCOPE_NAME), r),
                    scope_version: dstr(&*c(col::SCOPE_VERSION), r),
                    scope_schema_url: dstr(&*c(col::SCOPE_SCHEMA_URL), r),
                },
                attrs: c(col::ATTRS).as_binary::<i64>().value(r).to_vec(),
                first_point: c(col::FIRST_POINT)
                    .as_primitive::<arrow_array::types::UInt64Type>()
                    .value(r),
                points: c(col::POINTS)
                    .as_primitive::<arrow_array::types::UInt64Type>()
                    .value(r),
            });
        }
    }
    out
}

/// The points table batch of `pts`.
pub fn batch(pts: &[Pt]) -> RecordBatch {
    let mut b = MetricBatchBuilder::new(BatchLimits::DEFAULT);
    for p in pts {
        b.append(&p.record(), &Origin::default());
    }
    let full = b.finish();
    RecordBatch::try_new(points_schema(), full.columns()[16..].to_vec()).unwrap()
}

/// The points of the model, as one batch, in part order.
pub fn expected_points(model: &[SeriesModel]) -> RecordBatch {
    let batches: Vec<_> = model
        .iter()
        .flat_map(|s| s.pts.chunks(512).map(batch))
        .collect();
    concat_batches(&points_schema(), &batches).unwrap()
}

pub fn part_dir(parts: &Path, id: u64) -> PathBuf {
    parts.join(part_dir_name(id))
}

/// Writes the model as part `id`, `batch_rows` points at a time.
pub fn write_part(
    parts: &Path,
    id: u64,
    model: &[SeriesModel],
    batch_rows: usize,
    options: WriterOptions,
) -> PartMeta {
    try_write_part(parts, id, model, batch_rows, options).unwrap()
}

pub fn try_write_part(
    parts: &Path,
    id: u64,
    model: &[SeriesModel],
    batch_rows: usize,
    options: WriterOptions,
) -> Result<PartMeta> {
    let mut w = MetricPartWriter::create(parts, id, WINDOW_START, WINDOW_NS, options)?;
    for s in model {
        w.series(&s.row())?;
        for chunk in s.pts.chunks(batch_rows) {
            w.points(&batch(chunk))?;
        }
    }
    w.finish(0)
}

/// Every point of the part, as one batch.
pub fn read_points(r: &MetricPartReader) -> RecordBatch {
    let n = r.meta().rows;
    let batches = r.point_rows(0, n, None).unwrap();
    concat_batches(&points_schema(), &batches).unwrap()
}

/// Every series row of the part.
pub fn read_series(r: &MetricPartReader) -> Vec<SeriesObs> {
    observe(&r.series_rows(0, r.meta().traces, None).unwrap())
}

/// Every stream of the part, in order.
pub fn all_streams(r: &MetricPartReader) -> Vec<StreamEntry> {
    let mut out = Vec::new();
    r.streams(None, &mut |e| {
        out.push(e);
        Ok(true)
    })
    .unwrap();
    out
}

/// Series ids that look like the real ones: groups of series share their
/// first four bytes, and some ids are fully random. Sorted and distinct.
pub fn ids(rng: &mut StdRng, n: usize, prefixes: &[[u8; 4]]) -> Vec<[u8; 16]> {
    let mut set = BTreeSet::new();
    while set.len() < n {
        let mut id = [0u8; 16];
        rng.fill_bytes(&mut id);
        if rng.random_bool(0.7) && !prefixes.is_empty() {
            id[..4].copy_from_slice(&prefixes[rng.random_range(0..prefixes.len())]);
        }
        set.insert(id);
    }
    set.into_iter().collect()
}

/// A time inside the window, on the grid of 60 seconds that most series
/// share, or now and then off it.
pub fn time_in_window(rng: &mut StdRng) -> i64 {
    let grid = rng.random_range(0..119) * 60_000_000_000;
    WINDOW_START
        + grid
        + if rng.random_bool(0.05) {
            rng.random_range(0..1_000)
        } else {
            0
        }
}

/// A model of `streams` streams with up to `series` series each and up to
/// `points` points each, in the order of a part.
pub fn generate(
    rng: &mut StdRng,
    streams: usize,
    series: usize,
    points: usize,
) -> Vec<SeriesModel> {
    let prefixes: Vec<[u8; 4]> = (0..4)
        .map(|_| {
            let mut p = [0u8; 4];
            rng.fill_bytes(&mut p);
            p
        })
        .collect();
    let names = [
        "http.server.duration",
        "system.cpu.time",
        "process.runtime.go.gc",
        "gen_ai.client.token.usage",
        "a",
        "queue.length",
    ];
    let mut set = BTreeSet::new();
    while set.len() < streams {
        let name = format!(
            "{}{}",
            names[rng.random_range(0..names.len())],
            rng.random_range(0..streams)
        );
        let kind = [5u8, 7, 9, 10, 11][rng.random_range(0..5)];
        let temporality = match kind {
            5 | 11 => 0,
            _ => rng.random_range(1..3),
        };
        let monotonic = kind == 7 && rng.random_bool(0.5);
        let unit = ["", "s", "By", "{request}"][rng.random_range(0..4)].to_string();
        set.insert(Stream {
            name,
            kind,
            temporality,
            monotonic,
            unit,
        });
    }
    let mut model = Vec::new();
    for stream in set {
        let n = rng.random_range(1..=series);
        for id in ids(rng, n, &prefixes) {
            let times: BTreeSet<i64> = (0..rng.random_range(1..=points))
                .map(|_| time_in_window(rng))
                .collect();
            let pts = times
                .into_iter()
                .map(|t| Pt::random(rng, stream.kind, t))
                .collect();
            let text = |rng: &mut StdRng, v: &str| rng.random_bool(0.7).then(|| v.to_string());
            model.push(SeriesModel {
                stream: stream.clone(),
                id,
                description: text(rng, "a description"),
                metadata: rng.random_bool(0.2).then(|| vec![1, 2, 3]),
                origin: OriginOwned {
                    resource: Some(vec![0x0a, rng.random_range(0..4)]),
                    service_name: text(rng, "svc"),
                    resource_schema_url: None,
                    scope: text(rng, "x").map(|_| vec![0x0a, 1, 9]),
                    scope_name: text(rng, "scope"),
                    scope_version: text(rng, "1.0"),
                    scope_schema_url: text(rng, "https://schema"),
                },
                attrs: vec![0x0a, 2, rng.random_range(0..255), 7],
                pts,
            });
        }
    }
    model
}

/// The message of the error of opening, or of `verify` after it, or `None`
/// for a part that opens and verifies.
pub fn open_and_verify(dir: &Path, meta: &PartMeta) -> Option<String> {
    let message = |e: nwdb_core::Error| match e {
        nwdb_core::Error::Corrupt(m) => m,
        other => panic!("expected Corrupt, got {other:?}"),
    };
    match MetricPartReader::open(dir, meta) {
        Err(e) => Some(message(e)),
        Ok(r) => r.verify().err().map(message),
    }
}
