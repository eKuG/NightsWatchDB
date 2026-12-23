//! Profile samples for the engine's tests: a small model of a sample, a log
//! encoding of it with a decoder, the buffer batches that hold it, and the
//! read-back from the buffer and from the parts. A test file includes
//! `common` as well.
#![allow(dead_code)]

use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt32Type};
use nwdb_core::{
    BatchLimits, Frame, Origin, PROFILE_WINDOW_NS, ProfileBatchBuilder, ProfileColumns,
    ProfileRecord, ProfileRow, RecordDecoder, Result,
};
use nwdb_engine::{Engine, EngineOptions, Snapshot};
use nwdb_segment::{ProfilePartReader, profile_frame_at};

use super::common::decoders;

/// The log tag of the test profile encoding.
pub const PROFILE_TAG: u8 = 7;

/// The width of a profile window.
pub const PW: i64 = PROFILE_WINDOW_NS;

/// One sample: its service, time, value, the function names of its stack,
/// leaf first, and the start of its profile.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Sample {
    pub service: String,
    pub time_ns: i64,
    pub value: i64,
    pub stack: Vec<String>,
    pub start_ns: i64,
}

const HOUR: i64 = 3_600_000_000_000;

/// A sample whose profile started well before it: hours, a day or weeks, by
/// its value, so that no window or expiry can be taken from the start by
/// mistake and pass.
pub fn sample(service: &str, time_ns: i64, value: i64, stack: &[&str]) -> Sample {
    let lead = [3 * HOUR, 30 * HOUR, 3 * 7 * 24 * HOUR][value.rem_euclid(3) as usize];
    Sample {
        start_ns: time_ns - lead,
        service: service.to_string(),
        time_ns,
        value,
        stack: stack.iter().map(|s| s.to_string()).collect(),
    }
}

/// `n` samples from time `from`, over a few stacks that share frames.
pub fn samples(from: i64, n: i64) -> Vec<Sample> {
    let stacks: [&[&str]; 3] = [&["read", "main"], &["write", "main"], &[]];
    (0..n)
        .map(|k| {
            sample(
                ["api", "worker"][k as usize % 2],
                from + k,
                k + 1,
                stacks[k as usize % 3],
            )
        })
        .collect()
}

/// The two samples of the profile record `id` of the crash tests, in one of
/// three windows by the id. The value is the id.
pub fn crash_samples(id: u64) -> Vec<Sample> {
    let at = (id % 3) as i64 * PW + id as i64 * 10;
    let own = format!("f{}", id % 5);
    vec![
        sample("api", at + 1, id as i64, &["read", "main"]),
        sample("api", at + 2, id as i64, &[&own, "main"]),
    ]
}

/// One sample a line: service, time, value, frames and start, separated by
/// tabs.
pub fn encode_samples(rows: &[Sample]) -> Vec<u8> {
    let mut out = String::new();
    for r in rows {
        out += &format!(
            "{}\t{}\t{}\t{}\t{}\n",
            r.service,
            r.time_ns,
            r.value,
            r.stack.join(","),
            r.start_ns
        );
    }
    out.into_bytes()
}

/// The buffer batch of `rows`.
pub fn to_profile_batches(rows: &[Sample]) -> Vec<RecordBatch> {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    for r in rows {
        let origin = b.intern_origin(&Origin {
            service_name: Some(&r.service),
            ..Origin::default()
        });
        let frames: Vec<_> = r
            .stack
            .iter()
            .map(|name| {
                let mut encoded = Vec::new();
                Frame {
                    function_name: name,
                    ..Frame::default()
                }
                .encode(&mut encoded);
                b.intern_frame(&encoded).expect("a frame").0
            })
            .collect();
        let stack = b.intern_stack(&frames);
        let mut record = Vec::new();
        ProfileRecord {
            profile_id: None,
            profile_start_ns: r.start_ns,
            duration_ns: r.time_ns - r.start_ns,
            sample_type: "cpu",
            sample_unit: "nanoseconds",
            period_type: "cpu",
            period_unit: "nanoseconds",
            period: 10,
            attrs: &[],
            dropped_attributes_count: 0,
        }
        .encode(&mut record);
        let profile = b.intern_profile(&record).expect("a profile record");
        let attrs = b.intern_attrs(&[]);
        b.append(&ProfileRow {
            origin,
            profile,
            attrs,
            link: None,
            stack,
            time_ns: r.time_ns,
            value: r.value,
            values: &[r.value],
            timestamps: &[],
        });
    }
    vec![b.finish()]
}

/// The decoder of the test profile encoding.
pub struct ProfileTestDecoder;

impl RecordDecoder for ProfileTestDecoder {
    fn decode(&self, record: &[u8]) -> Result<Vec<RecordBatch>> {
        let text = std::str::from_utf8(record).expect("test records are text");
        let rows: Vec<Sample> = text
            .lines()
            .map(|line| {
                let mut f = line.split('\t');
                let mut next = || f.next().expect("five fields");
                Sample {
                    service: next().to_string(),
                    time_ns: next().parse().expect("time"),
                    value: next().parse().expect("value"),
                    stack: next()
                        .split(',')
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                        .collect(),
                    start_ns: next().parse().expect("start"),
                }
            })
            .collect();
        Ok(to_profile_batches(&rows))
    }
}

/// An engine that replays profile records as well as the common ones.
pub fn open_profiles(o: EngineOptions) -> Engine {
    let mut d = decoders();
    d.push((PROFILE_TAG, Arc::new(ProfileTestDecoder)));
    Engine::open(o, d).expect("open")
}

/// Ingests samples as one record and waits for the acknowledgement.
pub fn ingest_profiles(e: &Engine, rows: &[Sample]) -> Result<()> {
    let (tx, rx) = mpsc::channel();
    e.ingest(
        PROFILE_TAG,
        encode_samples(rows),
        to_profile_batches(rows),
        move |r| {
            let _ = tx.send(r);
        },
    )?;
    rx.recv_timeout(Duration::from_secs(60))
        .expect("callback was not called")
}

/// The samples in the buffer, in buffer order.
pub fn buffered(s: &Snapshot) -> Vec<Sample> {
    let mut out = Vec::new();
    for b in s.buffered_profile_batches() {
        let c = ProfileColumns::try_new(&b).expect("profile schema");
        for row in 0..c.len() {
            assert_eq!(c.values(row), [c.value(row)]);
            out.push(Sample {
                service: c.origin(row).service_name.expect("a service").to_string(),
                time_ns: c.time_ns(row),
                value: c.value(row),
                stack: c
                    .stack_frames(c.stack_key(row))
                    .iter()
                    .map(|&f| c.frame(f as usize).function_name.to_string())
                    .collect(),
                start_ns: c.profile(c.profile_key(row)).profile_start_ns,
            });
        }
    }
    out
}

/// Every sample of a part, its stack resolved to function names.
pub fn part_samples(r: &ProfilePartReader) -> Vec<Sample> {
    let frame_rows: Vec<u32> = (0..r.frame_count() as u32).collect();
    let mut names = Vec::new();
    for b in r.frames(&frame_rows, None).expect("frames") {
        names.extend((0..b.num_rows()).map(|i| profile_frame_at(&b, i).function_name.to_string()));
    }
    let stack_rows: Vec<u32> = (0..r.stack_count() as u32).collect();
    let mut stacks: Vec<Vec<String>> = Vec::new();
    for b in r.stacks(&stack_rows, None).expect("stacks") {
        let lists = b.column(1).as_list::<i32>();
        for i in 0..b.num_rows() {
            let frames = lists.value(i);
            let frames = frames.as_primitive::<UInt32Type>().values();
            stacks.push(frames.iter().map(|&f| names[f as usize].clone()).collect());
        }
    }
    let mut out = Vec::new();
    for b in r.samples(0, r.sample_count(), None).expect("samples") {
        let column = |name: &str| b.column_by_name(name).expect("a column").clone();
        let service = column("service_name");
        let service = service.as_dictionary::<Int32Type>();
        let service_values = service.values().as_string::<i32>();
        let time = column("time_ns");
        let value = column("value");
        let stack = column("stack");
        let start = column("profile_start_ns");
        for i in 0..b.num_rows() {
            out.push(Sample {
                service: service_values
                    .value(service.key(i).expect("a service"))
                    .to_string(),
                time_ns: time.as_primitive::<Int64Type>().value(i),
                value: value.as_primitive::<Int64Type>().value(i),
                stack: stacks[stack.as_primitive::<UInt32Type>().value(i) as usize].clone(),
                start_ns: start.as_primitive::<Int64Type>().value(i),
            });
        }
    }
    out
}

/// The window start and samples of each live profile part, by part id.
pub fn parts(s: &Snapshot) -> Vec<(i64, Vec<Sample>)> {
    s.profile_parts()
        .map(|(meta, r)| {
            r.verify().expect("the part verifies");
            (meta.window_start_ns, part_samples(r))
        })
        .collect()
}

/// Every sample wherever it is, sorted.
pub fn everywhere(e: &Engine) -> Vec<Sample> {
    let s = e.snapshot();
    let mut out = buffered(&s);
    out.extend(parts(&s).into_iter().flat_map(|p| p.1));
    out.sort();
    out
}

pub fn sorted(rows: &[Sample]) -> Vec<Sample> {
    let mut out = rows.to_vec();
    out.sort();
    out
}
