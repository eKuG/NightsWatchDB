//! A part with a large directory: 200,000 entries of one service and 2,000
//! of a service with a name of 1,000 bytes. A query takes the entries as it
//! reads them, reads only the blocks of the service it names, charges every
//! text of its reply, and fails whole on a damaged block. One test only: the
//! allocator counts the whole process.

mod common;
mod profile_read_support;

use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc;

use common::opts;
use nwdb_core::{
    BatchLimits, Error, Origin, ProfileBatchBuilder, ProfileRecord, ProfileRow, Result,
};
use nwdb_engine::{
    Engine, FlameQuery, ProfileError, ProfileLimits, ProfileType, ProfileTypesQuery,
};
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

/// One sample of each period in `periods`, so one directory entry each.
fn put_periods(e: &Engine, service: &str, periods: std::ops::Range<i64>) {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    let origin = b.intern_origin(&Origin {
        service_name: Some(service),
        ..Origin::default()
    });
    let stack = b.intern_stack(&[]);
    let none = b.intern_attrs(&[]);
    for period in periods {
        let mut record = Vec::new();
        ProfileRecord {
            sample_type: "cpu",
            sample_unit: "nanoseconds",
            period_type: "cpu",
            period_unit: "nanoseconds",
            period,
            profile_start_ns: 1,
            ..ProfileRecord::default()
        }
        .encode(&mut record);
        let profile = b.intern_profile(&record).unwrap();
        b.append(&ProfileRow {
            origin,
            profile,
            attrs: none,
            link: None,
            stack,
            time_ns: 5,
            value: 1,
            values: &[1],
            timestamps: &[],
        });
    }
    let (tx, rx) = mpsc::channel();
    e.ingest(PROFILE_TAG, b"0".to_vec(), vec![b.finish()], move |r| {
        let _ = tx.send(r);
    })
    .unwrap();
    rx.recv().unwrap().unwrap();
}

fn find(dir: &Path, name: &str) -> Option<PathBuf> {
    std::fs::read_dir(dir).unwrap().find_map(|e| {
        let path = e.unwrap().path();
        if path.is_dir() {
            find(&path, name)
        } else {
            (path.file_name()? == name).then_some(path)
        }
    })
}

type Listed = std::result::Result<Vec<ProfileType>, ProfileError>;

fn list(e: &Engine, service: Option<&str>, state: usize) -> (Listed, usize) {
    let q = ProfileTypesQuery {
        service: service.map(String::from),
        ..all_types()
    };
    let limits = ProfileLimits::new(scan_limits(state), None);
    used(|| e.snapshot().profile_types(&q, &limits))
}

fn graph(
    e: &Engine,
    service: &str,
    period: i64,
) -> (std::result::Result<u64, ProfileError>, usize) {
    let q = FlameQuery {
        service: Some(service.into()),
        period: Some(period),
        ..cpu()
    };
    let s = e.snapshot();
    used(|| {
        let limits = ProfileLimits::new(scan_limits(16 * MIB), None);
        s.flamegraph(&q, &limits).map(|g| g.rows)
    })
}

/// The rows of a scan of the values, with a service hint.
fn scan(e: &Engine, service: &str) -> (Result<usize>, usize) {
    let s = e.snapshot();
    used(|| {
        s.scan_profile_samples(
            0,
            i64::MAX,
            Some(service),
            None,
            &["value"],
            scan_limits(16 * MIB),
        )?
        .try_fold(0, |n, b| Ok(n + b?.num_rows()))
    })
}

#[test]
fn a_large_directory_is_read_as_it_goes() {
    const MANY: i64 = 200_000;
    const LONG: i64 = 2_000;
    let long = "z".repeat(1_000);
    let dir = tempfile::tempdir().unwrap();
    let e = open_profiles(opts(dir.path()));
    for from in (0..MANY).step_by(8_000) {
        put_periods(&e, "api", from..from + 8_000);
    }
    put_periods(&e, &long, 0..LONG);
    e.flush().unwrap();
    assert_eq!(e.stats().profile_parts, 1);

    // Too many rows for the state.
    for service in [None, Some("api")] {
        let (out, peak) = list(&e, service, 16 * MIB);
        eprintln!("types of the many, 16 MiB: peak {peak}");
        assert!(matches!(out, Err(ProfileError::StateLimit { .. })));
        assert!(peak < 32 * MIB, "{peak}");
    }
    let (out, peak) = list(&e, Some(&long), 16 * MIB);
    eprintln!("types of the long name, 16 MiB: peak {peak}");
    let out = out.unwrap();
    assert_eq!(out.len(), LONG as usize);
    assert!(peak < 32 * MIB, "{peak}");
    // One copy of the name for all the rows.
    let first = out[0].service.as_ref().unwrap();
    assert!(
        out.iter()
            .all(|t| std::sync::Arc::ptr_eq(t.service.as_ref().unwrap(), first))
    );
    // Each row is charged its texts: without the names these would fit.
    let (out, _) = list(&e, Some(&long), 2 * MIB);
    assert!(matches!(out, Err(ProfileError::StateLimit { .. })));

    for (service, period) in [("api", 1_234), (long.as_str(), 1_234)] {
        let (rows, peak) = graph(&e, service, period);
        eprintln!("flame graph of one period: peak {peak}");
        assert_eq!(rows.unwrap(), 1);
        assert!(peak < 8 * MIB, "{peak}");
    }
    let (rows, peak) = scan(&e, &long);
    eprintln!("scan of the long name: peak {peak}");
    assert_eq!(rows.unwrap(), LONG as usize);
    assert!(peak < 16 * MIB, "{peak}");

    // A damaged block a third into the directory, among those of "api".
    let path = find(dir.path(), "profiles.idx").expect("the directory file");
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let at = file.metadata().unwrap().len() / 3;
    let mut bytes = [0u8; 64];
    file.seek(SeekFrom::Start(at)).unwrap();
    file.read_exact(&mut bytes).unwrap();
    file.seek(SeekFrom::Start(at)).unwrap();
    file.write_all(&bytes.map(|b| !b)).unwrap();

    // What reads the block fails, with no part of an answer; the entries
    // before it do not reach the state limit given here.
    for service in [None, Some("api")] {
        let (out, _) = list(&e, service, 256 * MIB);
        assert!(matches!(out, Err(ProfileError::Read(_))));
    }
    assert!(matches!(
        graph(&e, "api", 1_234).0,
        Err(ProfileError::Read(_))
    ));
    assert!(matches!(scan(&e, "api").0, Err(Error::Corrupt(_))));
    // What names another service never reads it.
    assert_eq!(scan(&e, &long).0.unwrap(), LONG as usize);
    assert_eq!(
        list(&e, Some(&long), 16 * MIB).0.unwrap().len(),
        LONG as usize
    );
    assert_eq!(graph(&e, &long, 1_234).0.unwrap(), 1);
    e.shutdown().unwrap();
}
