//! The read of another holder's piece of a trace, in slices of rows, against
//! what it holds: a dictionary value that the rows of a piece share, and the
//! memory a piece that does not fit takes before it is let go.
//!
//! The allocator counters are global, so the tests of this file run one at a
//! time.

mod common;

use std::collections::BTreeSet;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use common::*;
use nwdb_core::col;
use nwdb_engine::{ScanLimits, WholeLimits};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};

#[global_allocator]
static ALLOC: Counting = Counting;

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// `len` bytes that do not repeat, so that the part stores them as they are
/// (a column of equal values is stored as a dictionary of one).
fn noise(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn limits(state_bytes: usize) -> WholeLimits {
    WholeLimits {
        scan: ScanLimits {
            stop: Arc::new(AtomicBool::new(false)),
            state_bytes,
        },
        max_spans: u64::MAX,
        max_split_reads: u64::MAX,
        max_evicted_reads: u64::MAX,
        max_trace_spans: u32::MAX,
    }
}

/// The bytes of the rows read count a dictionary value once, as the rows
/// hold it, not once in every row.
///
/// Trace 1 has its root in one part and 256 spans in another, all of one
/// service whose name is 8 KiB long. The rows read from the second part hold
/// that name once, about 20 KB in all with the keys and the identity columns,
/// under a state limit of 1 MiB, so the trace is handed out whole.
#[test]
fn a_piece_that_shares_one_long_service_name_is_read_when_it_fits() {
    let _s = serial();
    let dir = tempfile::tempdir().unwrap();
    let e = open(opts(dir.path()));
    let mut root = TSpan::new(1, 1, 50);
    root.parent = None;
    ingest(&e, &[root]).unwrap();
    e.flush().unwrap();
    let name = "s".repeat(8 << 10);
    let spans: Vec<TSpan> = (0..256u64)
        .map(|k| {
            let mut s = TSpan::new(1, k + 2, 100 + k as i64);
            s.service = Some(name.clone());
            s
        })
        .collect();
    ingest(&e, &spans).unwrap();
    e.flush().unwrap();
    assert_eq!(e.stats().parts, 2, "the trace is in two parts");
    let mut rows = 0;
    let st = e
        .snapshot()
        .whole_traces(0, 10_000, &[col::SERVICE_NAME], &limits(1 << 20), |t| {
            if u128::from_be_bytes(t.trace_id.0) == 1 {
                rows = t.rows.len();
            }
            Ok(())
        })
        .unwrap();
    eprintln!("trace 1 handed out with {rows} spans: {st:?}");
    assert_eq!((rows, st.traces_over_cap), (257, 0), "{st:?}");
    e.shutdown().unwrap();
}

/// A piece that does not fit is not held whole.
///
/// Trace 1 has 4,096 spans of 8 KiB (32 MiB) in a part and its root in the
/// buffer. Under a state limit of 1 MiB the piece is read in slices, the
/// first of 64 rows (512 KiB), then 256 (the most it grows by), found over the
/// limit and let go: the read is counted, the trace is dropped, and the walk
/// holds the limit and one slice, well under the piece, so the bound here is
/// 16 MiB. The range ends where the part starts, so that the walk does not
/// scan the part itself (a scan holds up to two batches of 32 MiB, besides
/// what is charged) and what is measured is the read of the piece. The rows
/// are small enough that a page of the part (256 rows, the
/// writer's batch) is 2 MiB: the part's own decoding is at least a page, so
/// rows of 128 KiB would put a whole piece in one page.
#[test]
fn a_piece_that_does_not_fit_is_not_held_whole() {
    let _s = serial();
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.splitter = None;
    let e = open(o);
    for chunk in 0..32u64 {
        let spans: Vec<TSpan> = (0..128u64)
            .map(|k| {
                let n = chunk * 128 + k;
                let mut s = TSpan::new(1, n + 2, 100 + n as i64);
                s.attrs = noise(n, 8 << 10);
                s
            })
            .collect();
        ingest(&e, &spans).unwrap();
    }
    e.flush().unwrap();
    let mut root = TSpan::new(1, 1, 50);
    root.parent = None;
    ingest(&e, &[root]).unwrap();
    ingest(&e, &[TSpan::new(2, 1, 60)]).unwrap();
    let snap = e.snapshot();
    let mut seen = BTreeSet::new();
    let before = live();
    reset_peak();
    let st = snap
        .whole_traces(0, 100, &[col::ATTRS], &limits(1 << 20), |t| {
            seen.insert(u128::from_be_bytes(t.trace_id.0));
            Ok(())
        })
        .unwrap();
    let held = peak() - before;
    eprintln!("the walk held at most {held} bytes beyond what was live: {st:?}");
    assert_eq!(seen, BTreeSet::from([2]), "{st:?}");
    assert_eq!((st.traces_over_cap, st.split_reads), (1, 1), "{st:?}");
    assert!(
        held < 16 << 20,
        "{held} bytes held to drop a piece of 32 MiB under a limit of 1 MiB"
    );
    e.shutdown().unwrap();
}
