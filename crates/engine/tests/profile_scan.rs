//! The scan of the profile samples: every column against the model, what is
//! read, the pushdown, the state limit and the size of the batches.

mod common;
mod profile_read_support;

use std::sync::atomic::Ordering;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use common::opts;
use nwdb_core::{BatchLimits, Error, stack_id};
use nwdb_engine::{Engine, ProfileScan, ProfileScanReads, profile_scan_empty};
use profile_read_support::*;
use tempfile::TempDir;

/// The text of one cell, `-` for a null.
fn cell(a: &dyn Array, row: usize) -> String {
    if a.is_null(row) {
        return "-".into();
    }
    match a.data_type() {
        DataType::Int64 => a.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Utf8 => a.as_string::<i32>().value(row).to_string(),
        DataType::LargeBinary => format!("{:?}", a.as_binary::<i64>().value(row)),
        DataType::FixedSizeBinary(_) => format!("{:?}", a.as_fixed_size_binary().value(row)),
        DataType::List(_) => {
            let list = a.as_list::<i32>().value(row);
            let items: Vec<_> = (0..list.len()).map(|i| cell(&list, i)).collect();
            format!("[{}]", items.join(","))
        }
        DataType::Dictionary(..) => {
            let d = a.as_dictionary::<Int32Type>();
            cell(d.values(), d.key(row).unwrap())
        }
        other => panic!("unexpected type {other}"),
    }
}

/// The text the model expects in a column.
fn want(r: &S, column: &str) -> String {
    let list = |f: &dyn Fn(&F) -> String| {
        format!("[{}]", r.stack.iter().map(f).collect::<Vec<_>>().join(","))
    };
    let ints = |v: &[i64]| {
        format!(
            "[{}]",
            v.iter().map(i64::to_string).collect::<Vec<_>>().join(",")
        )
    };
    let ids: Vec<[u8; 16]> = {
        let b = batch(std::slice::from_ref(r));
        let cols = nwdb_core::ProfileColumns::try_new(&b).unwrap();
        cols.stack_frames(0)
            .iter()
            .map(|&k| nwdb_core::frame_id(&cols.frame(k as usize)))
            .collect()
    };
    match column {
        "time_ns" => r.time.to_string(),
        "value" => r.value.to_string(),
        "value_kind" => if r.ty == "cpu" { "additive" } else { "unknown" }.into(),
        "sample_type" => r.ty.clone(),
        "sample_unit" => r.unit.clone(),
        "period_type" => r.period_type.clone(),
        "period_unit" => r.period_unit.clone(),
        "period" => r.period.to_string(),
        "profile_id" if r.trace == 0 => "-".into(),
        "profile_id" | "trace_id" if r.trace > 0 => format!("{:?}", [r.trace; 16]),
        "trace_id" => "-".into(),
        "span_id" if r.span == 0 => "-".into(),
        "span_id" => format!("{:?}", [r.span; 8]),
        "profile_start_ns" => r.start.to_string(),
        "duration_ns" => (r.time - r.start).to_string(),
        "service_name" if r.service.is_empty() => "-".into(),
        "service_name" => r.service.clone(),
        "resource" | "scope" => "-".into(),
        "attrs" => format!("{:?}", r.attrs),
        "profile_attrs" => "[]".into(),
        "stack_id" => format!("{:?}", stack_id(&ids)),
        "timestamps" => ints(&r.timestamps),
        "values" => ints(&r.values),
        "function" => r.stack.first().map_or("-".into(), F::label),
        "functions" => list(&F::label),
        "system_names" => list(&|f| f.system.clone()),
        "files" => list(&|f| f.file.clone()),
        "lines" => list(&|f| f.line.to_string()),
        // Without an address (0 as sent, not normalised) there is none.
        "addresses" => list(&|f| {
            let normalised = !f.mapping.is_empty() && f.load > 0 && f.load + f.offset > 0;
            if f.address() == 0 && !normalised {
                String::new()
            } else {
                format!("0x{:x}", f.address())
            }
        }),
        "mapping_files" => list(&|f| f.mapping.clone()),
        "build_ids" => list(&F::shown_build_id),
        "frame_types" => list(&|f| f.frame_type.clone()),
        other => panic!("no model for {other}"),
    }
}

fn names() -> Vec<String> {
    profile_scan_empty()
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

fn rows_of(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for b in batches {
        for row in 0..b.num_rows() {
            out.push(b.columns().iter().map(|c| cell(c, row)).collect());
        }
    }
    out
}

fn model_rows(rows: &[S], columns: &[&str]) -> Vec<Vec<String>> {
    let mut out: Vec<Vec<String>> = rows
        .iter()
        .map(|r| columns.iter().map(|c| want(r, c)).collect())
        .collect();
    out.sort();
    out
}

fn scan(e: &Engine, columns: &[&str], state: usize) -> ProfileScan {
    e.snapshot()
        .scan_profile_samples(i64::MIN, i64::MAX, None, None, columns, scan_limits(state))
        .unwrap()
}

fn read(mut scan: ProfileScan) -> (Vec<RecordBatch>, ProfileScanReads) {
    let batches = scan.by_ref().map(Result::unwrap).collect();
    (batches, scan.reads())
}

fn rows() -> Vec<S> {
    let mut rows = mixed(100, 80);
    let mut native = place("/usr/bin/app", 0x40, 0x5000);
    native.build_id = "abc".into();
    native.frame_type = "native".into();
    native.system = "_Z4main".into();
    // An address above what a signed 64-bit integer holds.
    let kernel = F {
        offset: 0xffff_ffff_8100_0000,
        frame_type: "kernel".into(),
        ..F::default()
    };
    let mut r = s(500, 3, vec![native, kernel]);
    r.attrs = attribute("thread", "worker-1");
    rows.push(r);
    rows
}

/// A part with the first half and the buffer with the rest.
fn engine(rows: &[S]) -> (Engine, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    let (part, buffered) = rows.split_at(rows.len() / 2);
    put(&e, part);
    e.flush().unwrap();
    put(&e, buffered);
    (e, dir)
}

#[test]
fn every_column_is_that_of_the_sample() {
    let rows = rows();
    let (e, _dir) = engine(&rows);
    let names = names();
    let columns: Vec<&str> = names.iter().map(String::as_str).collect();
    let (batches, _) = read(scan(&e, &columns, 1 << 20));
    for b in &batches {
        let schema = profile_scan_empty().schema();
        assert_eq!(b.schema().fields(), schema.fields());
    }
    let mut got = rows_of(&batches);
    got.sort();
    assert_eq!(got, model_rows(&rows, &columns));
    // Each column alone, so that none depends on another being read.
    for column in &columns {
        let (batches, _) = read(scan(&e, &[column], 1 << 20));
        let mut got = rows_of(&batches);
        got.sort();
        assert_eq!(got, model_rows(&rows, &[column]), "{column}");
    }
    let (batches, _) = read(scan(&e, &[], 1 << 20));
    let n: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(n, rows.len());
}

#[test]
fn stacks_and_frames_are_read_only_when_a_column_needs_them() {
    let rows = rows();
    let (e, _dir) = engine(&rows);
    // Room for the names of the entry in hand and for no stack.
    let (_, reads) = read(scan(&e, &["time_ns", "value", "service_name", "attrs"], 64));
    assert_eq!(reads, ProfileScanReads::default());
    let (_, reads) = read(scan(&e, &["stack_id"], 1 << 20));
    assert!(reads.stacks > 0 && reads.frames == 0, "{reads:?}");
    let (_, reads) = read(scan(&e, &["function"], 1 << 20));
    assert!(reads.stacks > 0 && reads.frames > 0, "{reads:?}");
}

#[test]
fn pushdown_returns_every_row_that_matches() {
    let rows = rows();
    let (e, _dir) = engine(&rows);
    let columns = ["time_ns", "value", "service_name", "sample_type"];
    for (from, to, service, ty) in [
        (110, 150, None, None),
        (100, 100, Some("api"), None),
        (130, 600, None, Some("cpu")),
        (0, 600, Some("worker"), Some("inuse_space")),
    ] {
        let batches: Vec<_> = e
            .snapshot()
            .scan_profile_samples(from, to, service, ty, &columns, scan_limits(1 << 20))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let got = rows_of(&batches);
        let matching: Vec<S> = rows
            .iter()
            .filter(|r| {
                (from..=to).contains(&r.time)
                    && service.is_none_or(|s| r.service == s)
                    && ty.is_none_or(|t| r.ty == t)
            })
            .cloned()
            .collect();
        assert!(!matching.is_empty());
        for row in model_rows(&matching, &columns) {
            assert!(got.contains(&row), "{row:?}");
        }
        assert!(got.len() < rows.len(), "something was left out");
    }
}

#[test]
fn state_is_charged_and_what_is_passed_is_released() {
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    // 3,000 distinct stacks of one long name each: far more than one stretch
    // of rows holds.
    let rows: Vec<S> = (0..3_000)
        .map(|k| s(k + 1, 1, vec![f(&format!("{k:0>200}"))]))
        .collect();
    put(&e, &rows);
    e.flush().unwrap();
    put(&e, &rows);
    let limit = 900_000;
    let (batches, reads) = read(scan(&e, &["function"], limit));
    let n: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(n, 6_000);
    // A stretch dropped in the middle of a chunk is read again.
    assert!(reads.stacks >= 3_000 && reads.frames >= 3_000, "{reads:?}");
    let mut small = scan(&e, &["function"], 10_000);
    assert!(matches!(small.next(), Some(Err(Error::InvalidArgument(_)))));
    assert!(small.next().is_none());
}

#[test]
fn batches_are_cut_by_rows_and_by_the_bytes_the_frames_resolve_to() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.batch_limits = BatchLimits {
        max_rows: 50,
        max_bytes: 20_000,
    };
    let e = open_profiles(o);
    // One stack of 100 frames of 50 bytes, shared by every row.
    let deep: Vec<F> = (0..100).map(|k| f(&format!("{k:0>50}"))).collect();
    let rows: Vec<S> = (1..=40).map(|t| s(t, 1, deep.clone())).collect();
    put(&e, &rows);
    e.flush().unwrap();
    put(&e, &rows);
    let (batches, _) = read(scan(&e, &["functions"], 1 << 20));
    let sizes: Vec<_> = batches.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes.iter().sum::<usize>(), 80);
    assert!(sizes.iter().all(|&n| n <= 4), "{sizes:?}");
    let (batches, _) = read(scan(&e, &["value"], 1 << 20));
    let sizes: Vec<_> = batches.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, [50, 30]);
}

#[test]
fn a_stopped_scan_is_unavailable() {
    let rows = rows();
    let (e, _dir) = engine(&rows);
    let limits = scan_limits(1 << 20);
    let stop = limits.stop.clone();
    let mut scan = e
        .snapshot()
        .scan_profile_samples(0, 1_000, None, None, &["value"], limits)
        .unwrap();
    stop.store(true, Ordering::SeqCst);
    assert!(matches!(scan.next(), Some(Err(Error::Unavailable(_)))));
    assert!(scan.next().is_none());
}

#[test]
fn a_stop_during_a_scan_ends_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.batch_limits.max_rows = 10;
    let e = open_profiles(o);
    put(&e, &rows());
    e.flush().unwrap();
    put(&e, &rows());
    let limits = scan_limits(1 << 20);
    let stop = limits.stop.clone();
    let mut scan = e
        .snapshot()
        .scan_profile_samples(0, 1_000, None, None, &["functions"], limits)
        .unwrap();
    assert_eq!(scan.next().unwrap().unwrap().num_rows(), 10);
    stop.store(true, Ordering::SeqCst);
    assert!(matches!(scan.next(), Some(Err(Error::Unavailable(_)))));
    assert!(scan.next().is_none());
}

/// An address of 0 that was not normalised is none; a normalised 0 is a place.
#[test]
fn an_absent_address_is_empty_and_a_place_at_0_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    let stack = vec![f("named"), place("/usr/bin/app", 0, 0x5000)];
    put(&e, &[s(1, 1, stack)]);
    let (batches, _) = read(scan(&e, &["addresses"], 1 << 20));
    assert_eq!(rows_of(&batches), [["[,0x0]"]]);
}
