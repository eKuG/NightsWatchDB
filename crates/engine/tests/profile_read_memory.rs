//! Frames that are small in a part and large when read: one mapping with 60
//! KiB of attributes and 20,000 frames known only by their address. A query
//! holds a few of them at a time, whatever its limit. One test only: the
//! allocator counts the whole process.

mod common;
mod profile_read_support;

use std::sync::mpsc;

use arrow_array::RecordBatch;
use common::opts;
use nwdb_core::{
    BatchLimits, Error, Frame, Origin, ProfileBatchBuilder, ProfileRecord, ProfileRow,
};
use nwdb_engine::{Engine, ProfileError, ProfileLimits};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use profile_read_support::*;

#[global_allocator]
static ALLOC: Counting = Counting;

const MIB: usize = 1 << 20;

fn used<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = live();
    reset_peak();
    let out = f();
    (out, peak().saturating_sub(before).max(0) as usize)
}

/// One row for each stack of 100 of the frames `count` makes.
fn batch(first: u64, stacks: u64, attrs: &[u8], name: &str) -> RecordBatch {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    let origin = b.intern_origin(&Origin::default());
    let mut record = Vec::new();
    ProfileRecord {
        sample_type: "cpu",
        sample_unit: "nanoseconds",
        period_type: "cpu",
        period_unit: "nanoseconds",
        profile_start_ns: 1,
        ..ProfileRecord::default()
    }
    .encode(&mut record);
    let profile = b.intern_profile(&record).unwrap();
    let none = b.intern_attrs(&[]);
    for k in first..first + stacks {
        let frames: Vec<_> = (k * 100..k * 100 + 100)
            .map(|n| {
                let mut encoded = Vec::new();
                // With a name, one node at each depth: the line tells the
                // frames apart.
                Frame {
                    function_name: name,
                    line: n as i64,
                    mapping_file_name: "/usr/lib/a.so",
                    mapping_attrs: attrs,
                    address_is_normalised: true,
                    address: 0x1000 + n * 16,
                    ..Frame::default()
                }
                .encode(&mut encoded);
                b.intern_frame(&encoded).unwrap().0
            })
            .collect();
        let stack = b.intern_stack(&frames);
        b.append(&ProfileRow {
            origin,
            profile,
            attrs: none,
            link: None,
            stack,
            time_ns: k as i64 + 1,
            value: 1,
            values: &[1],
            timestamps: &[],
        });
    }
    b.finish()
}

/// An engine with `stacks` stacks of 100 frames in one part.
fn part(dir: &std::path::Path, stacks: u64, name: &str) -> Engine {
    let attrs = attribute("process.executable.build_id.gnu", &"b".repeat(60 << 10));
    let e = open_profiles(opts(dir));
    for first in (0..stacks).step_by(20) {
        let (tx, rx) = mpsc::channel();
        e.ingest(
            PROFILE_TAG,
            b"0".to_vec(),
            vec![batch(first, 20.min(stacks - first), &attrs, name)],
            move |r| {
                let _ = tx.send(r);
            },
        )
        .unwrap();
        rx.recv().unwrap().unwrap();
    }
    e.flush().unwrap();
    assert_eq!(e.stats().profile_parts, 1);
    e
}

/// The flame graph and the scan of `column` under `limit`: the rows of each,
/// or `None` for the state error, and the peak heap of each.
fn run(e: &Engine, limit: usize, column: &str) -> [(Option<u64>, usize); 2] {
    let s = e.snapshot();
    let graph =
        used(
            || match s.flamegraph(&cpu(), &ProfileLimits::new(scan_limits(limit), None)) {
                Ok(g) => Some(g.rows),
                Err(ProfileError::StateLimit { .. }) => None,
                Err(other) => panic!("{other}"),
            },
        );
    let scan = used(|| {
        let scan = s
            .clone()
            .scan_profile_samples(0, i64::MAX, None, None, &[column], scan_limits(limit))
            .unwrap();
        let mut rows = 0;
        for b in scan {
            match b {
                Ok(b) => rows += b.num_rows() as u64,
                Err(Error::InvalidArgument(_)) => return None,
                Err(other) => panic!("{other}"),
            }
        }
        Some(rows)
    });
    [graph, scan]
}

#[test]
fn large_frames_are_held_a_few_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let e = part(dir.path(), 200, "");
    let [graph, scan] = run(&e, 64 * MIB, "function");
    eprintln!("address frames, 64 MiB: flame graph {graph:?}, scan {scan:?}");
    assert_eq!((graph.0, scan.0), (Some(200), Some(200)));
    assert!(graph.1 < 128 * MIB && scan.1 < 128 * MIB);
    e.shutdown().unwrap();

    // A tree and names of almost nothing: only the slice in hand is over the
    // limit.
    let dir = tempfile::tempdir().unwrap();
    let e = part(dir.path(), 20, "x");
    let [graph, scan] = run(&e, MIB, "functions");
    eprintln!("named frames, 1 MiB: flame graph {graph:?}, scan {scan:?}");
    assert_eq!((graph.0, scan.0), (None, None));
    assert!(graph.1 < 32 * MIB && scan.1 < 32 * MIB);
    e.shutdown().unwrap();
}
