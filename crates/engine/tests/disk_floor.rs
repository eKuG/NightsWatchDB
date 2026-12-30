//! The floor of free space: what is refused, what waits and what goes on while
//! the disk has less free than the floor, with a measurement the test sets.

mod common;

use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use common::*;
use nwdb_core::{Error, operator_lines};
use nwdb_engine::{Engine, EngineOptions, Stage};
use rand::distr::Alphanumeric;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const FLOOR: u64 = 1_000_000;
/// Enough for the floor and for whatever a test has in the buffer.
const ROOM: u64 = 1 << 40;

/// The free bytes as the test sets them, and how often the engine asked.
#[derive(Clone)]
struct Disk {
    free: Arc<AtomicU64>,
    calls: Arc<AtomicU64>,
}

impl Disk {
    fn new(free: u64) -> Self {
        Disk {
            free: Arc::new(AtomicU64::new(free)),
            calls: Arc::default(),
        }
    }

    /// Sets the number and waits until the engine no longer uses the old one:
    /// a reading is kept for 100 ms.
    fn set(&self, free: u64) {
        self.free.store(free, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(150));
    }

    fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }

    /// `o` with the check on: this disk and `floor`.
    fn on(&self, mut o: EngineOptions, floor: u64) -> EngineOptions {
        let disk = self.clone();
        o.min_free_bytes = floor;
        o.free_bytes = Some(Arc::new(move || {
            disk.calls.fetch_add(1, Ordering::SeqCst);
            Ok(disk.free.load(Ordering::SeqCst))
        }));
        o
    }
}

/// What a flush meets once it has frozen the buffer, and how many came there.
#[derive(Clone, Default)]
struct Flushes {
    /// It waits while this is true, for a minute at most, so that a test that
    /// fails meanwhile ends too.
    held: Arc<AtomicBool>,
    /// Then it fails if this is true.
    fail: Arc<AtomicBool>,
    began: Arc<AtomicU64>,
}

impl Flushes {
    fn of(o: &mut EngineOptions) -> Self {
        let flushes = Flushes::default();
        let f = flushes.clone();
        o.stage_hook = Some(Arc::new(move |stage| {
            if stage != Stage::FlushFrozen {
                return Ok(());
            }
            f.began.fetch_add(1, Ordering::SeqCst);
            let end = Instant::now() + Duration::from_secs(60);
            while f.held.load(Ordering::SeqCst) && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(5));
            }
            if f.fail.load(Ordering::SeqCst) {
                return Err(Error::other("injected failure"));
            }
            Ok(())
        }));
        flushes
    }
}

/// The text of the `Unavailable` that `r` must be.
#[track_caller]
fn unavailable<T: std::fmt::Debug>(r: nwdb_core::Result<T>) -> String {
    match r {
        Err(Error::Unavailable(m)) => m,
        other => panic!("not refused: {other:?}"),
    }
}

/// Bytes of the files of the log.
fn wal_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir.join("wal"))
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().len())
        .sum()
}

/// The lines the engine writes to standard error while `run` uses the directory
/// it is given, which is `DIR` in them. Those of a process cannot be told apart
/// by test, so the test, whose name is `name`, is started again in a process of
/// its own and calls `run` there.
#[track_caller]
fn lines(name: &str, run: impl FnOnce(&Path)) -> Vec<String> {
    const DIR: &str = "NWDB_TEST_LINES_DIR";
    if let Some(dir) = std::env::var_os(DIR) {
        run(Path::new(&dir));
        assert!(operator_lines().flush(Duration::from_secs(60)));
        std::process::exit(0);
    }
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name])
        .env(DIR, dir.path())
        .output()
        .unwrap();
    let said = String::from_utf8(out.stderr).unwrap();
    let report = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{report}\n{said}");
    let dir = dir.path().to_str().unwrap();
    said.lines().map(|l| l.replace(dir, "DIR")).collect()
}

/// `len` letters and digits at random, which hardly compress.
fn noise(seed: u64, len: usize) -> Vec<u8> {
    let random = StdRng::seed_from_u64(seed).sample_iter(Alphanumeric);
    random.take(len).collect()
}

/// Bytes of the files under `dir`. A file that goes meanwhile counts for none.
fn tree_bytes(dir: &Path) -> u64 {
    let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
    let bytes = entries.map(|e| match e.metadata() {
        Ok(m) if m.is_dir() => tree_bytes(&e.path()),
        Ok(m) => m.len(),
        Err(_) => 0,
    });
    bytes.sum()
}

/// Waits until the pass that the start asks for is over.
fn first_pass(e: &Engine) {
    nwdb_testkit::wait_for("the first pass", Duration::from_secs(60), || {
        e.stats().maintenance_passes > 0
    });
}

#[test]
fn below_the_floor_a_request_and_an_annotation_are_refused_and_change_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(FLOOR);
    let mut o = disk.on(opts(dir.path()), FLOOR);
    // The first refusal starts a flush. What a request needs stays the same
    // until the flush is over.
    let flushes = Flushes::of(&mut o);
    flushes.held.store(true, Ordering::SeqCst);
    let e = open(o);
    ingest(&e, &one(1)).unwrap();
    let before = e.stats();
    let buffered = before.buffered_bytes as u64;
    let needed = FLOOR + 2 * buffered;
    assert_eq!(before.min_free_bytes, Some(needed));
    assert_eq!(before.ingest_refused_disk, 0);
    let log = wal_bytes(dir.path());

    disk.set(needed - 1);
    let text = format!(
        "{} bytes are free in the data directory, {needed} are needed: the floor of 1000000 and \
         2 times the {buffered} that are buffered",
        needed - 1
    );
    let (tx, rx) = mpsc::channel();
    let to = tx.clone();
    let spans = one(2);
    let refused = e.ingest(TAG, encode(&spans), to_batches(&spans), move |r| {
        let _ = to.send(r);
    });
    assert_eq!(unavailable(refused), text);
    let refused = e.annotate(vec![score(1, None, "a", "s", 1.0)], move |r| {
        let _ = tx.send(r);
    });
    assert_eq!(unavailable(refused), text);
    // Both callbacks were dropped uncalled: nobody holds a sender any more.
    assert_eq!(rx.recv().unwrap_err(), mpsc::RecvError);

    let after = e.stats();
    assert_eq!(after.ingest_refused_disk, 2);
    assert_eq!(after.disk_free_bytes, Some(needed - 1));
    assert_eq!(after.min_free_bytes, Some(needed));
    assert_eq!(after.records_ingested, before.records_ingested);
    assert_eq!(after.bytes_ingested, before.bytes_ingested);
    assert_eq!(after.acked_lsn, before.acked_lsn);
    assert_eq!(after.buffered_bytes, before.buffered_bytes);
    assert_eq!(after.last_error, None);
    assert_eq!(wal_bytes(dir.path()), log);

    disk.set(needed);
    ingest(&e, &one(2)).unwrap();
    flushes.held.store(false, Ordering::SeqCst);
    e.shutdown().unwrap();
}

/// The number does not change and nothing else would flush for an hour: the
/// refused request does, and the next one needs less.
#[test]
fn a_request_refused_for_what_is_buffered_starts_its_flush() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(FLOOR);
    let e = open(disk.on(opts(dir.path()), FLOOR));
    ingest(&e, &one(1)).unwrap();
    disk.set(e.stats().min_free_bytes.unwrap() - 1);
    assert_eq!(e.stats().flushes, 0);
    unavailable(ingest(&e, &one(2)));
    nwdb_testkit::wait_for("the flush", Duration::from_secs(20), || {
        e.stats().flushes == 1
    });
    ingest(&e, &one(2)).unwrap();
    e.shutdown().unwrap();
}

/// Refusals in a row ask for one flush. While it runs they ask for no other,
/// also when there is new data, and when every flush fails there is one attempt
/// a second.
#[test]
fn many_refusals_make_few_attempts_to_flush() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(FLOOR);
    let mut o = disk.on(opts(dir.path()), FLOOR);
    let flushes = Flushes::of(&mut o);
    let began = || flushes.began.load(Ordering::SeqCst);
    let e = open(o);
    let refuse = || unavailable(ingest(&e, &one(9)));

    flushes.held.store(true, Ordering::SeqCst);
    ingest(&e, &one(1)).unwrap();
    refuse();
    nwdb_testkit::wait_for("a flush", Duration::from_secs(20), || began() == 1);
    disk.set(ROOM);
    ingest(&e, &one(2)).unwrap();
    disk.set(FLOOR);
    for _ in 0..1_000 {
        refuse();
    }
    flushes.held.store(false, Ordering::SeqCst);
    nwdb_testkit::wait_for("its end", Duration::from_secs(20), || {
        e.stats().flushes == 1
    });
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(began(), 1);
    assert!(e.stats().buffered_bytes > 0);

    flushes.fail.store(true, Ordering::SeqCst);
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(3_500) {
        refuse();
        std::thread::sleep(Duration::from_millis(1));
    }
    let attempts = began() - 1;
    let most = start.elapsed().as_secs() + 1;
    assert!(
        (2..=most).contains(&attempts),
        "{attempts} attempts, at most {most}"
    );

    flushes.fail.store(false, Ordering::SeqCst);
    nwdb_testkit::wait_for("room", Duration::from_secs(20), || {
        ingest(&e, &one(3)).is_ok()
    });
    e.shutdown().unwrap();
}

/// A request counts from the moment it is accepted until its part is live: in
/// the log's queue, in the buffer and while it is being flushed.
#[test]
fn a_request_needs_twice_its_bytes_until_it_is_in_a_part() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = Disk::new(ROOM).on(opts(dir.path()), FLOOR);
    let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
    let seen: Arc<Mutex<Vec<(&str, u64)>>> = Arc::default();
    let look = {
        let (engine, seen) = (engine.clone(), seen.clone());
        move |at| {
            if let Some(e) = &*engine.lock().unwrap() {
                let needed = e.stats().min_free_bytes.unwrap();
                seen.lock().unwrap().push((at, needed));
            }
        }
    };
    let at_sync = look.clone();
    o.wal.sync_hook = Some(Arc::new(move || {
        at_sync("synced");
        Ok(())
    }));
    let at_stage = look.clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        if stage == Stage::Committed {
            at_stage("committed");
        }
        Ok(())
    }));
    let e = open(o);
    *engine.lock().unwrap() = Some(e.clone());
    ingest(&e, &one(1)).unwrap();
    look("buffered");
    let needed = FLOOR + 2 * e.stats().buffered_bytes as u64;
    assert!(needed > FLOOR);
    e.flush().unwrap();
    look("flushed");
    engine.lock().unwrap().take();
    let mut seen = std::mem::take(&mut *seen.lock().unwrap());
    seen.dedup();
    let want = [
        ("synced", needed),
        ("buffered", needed),
        ("committed", needed),
        // The log starts a new file after the flush.
        ("synced", FLOOR),
        ("flushed", FLOOR),
    ];
    assert_eq!(seen, want);
    e.shutdown().unwrap();
}

/// A disk with a little more than the floor, which only the data directory
/// fills, with text whose parts are larger than what it takes in the buffer.
/// Requests are taken while the buffer is small. The first that is refused
/// starts the flush, whose parts are written while the log still has the same
/// data: the floor stays free. Then requests are taken again.
#[test]
fn a_flush_of_what_was_taken_leaves_the_floor_free() {
    const SIZE: u64 = 15 * FLOOR;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_owned();
    let free = move || SIZE.saturating_sub(tree_bytes(&data));
    let mut o = opts(dir.path());
    o.min_free_bytes = FLOOR;
    let measure = free.clone();
    o.free_bytes = Some(Arc::new(move || Ok(measure())));
    let at_commit = Arc::new(AtomicU64::new(u64::MAX));
    let (lowest, now) = (at_commit.clone(), free.clone());
    o.stage_hook = Some(Arc::new(move |stage| {
        if stage == Stage::Committed {
            lowest.store(now(), Ordering::SeqCst);
        }
        Ok(())
    }));
    let e = open(o);
    // One request at a time, each with a reading of its own: how many were
    // taken, and what they are in the buffer.
    let mut sent = 0;
    let mut taken_until_refused = || {
        for taken in 0..100 {
            std::thread::sleep(Duration::from_millis(110));
            sent += 1;
            let mut span = one(sent);
            span[0].attrs = noise(sent as u64, 200_000);
            let buffered = e.stats().buffered_bytes as u64;
            match ingest(&e, &span) {
                Ok(()) => {}
                Err(Error::Unavailable(_)) => return (taken, buffered),
                Err(other) => panic!("{other}"),
            }
        }
        panic!("nothing was refused");
    };
    let (first, buffered) = taken_until_refused();
    assert!(first >= 10, "{first} requests were taken");
    nwdb_testkit::wait_for("their flush", Duration::from_secs(20), || {
        e.stats().flushes == 1
    });
    // Or a reserve of the buffer's own size would be enough here too.
    let parts = parts_bytes(dir.path());
    assert!(4 * parts > 5 * buffered, "{parts} bytes for {buffered}");
    let left = at_commit.load(Ordering::SeqCst);
    assert!(left >= FLOOR, "{left} bytes were free");
    let (second, _) = taken_until_refused();
    assert!(second >= 1 && second < first, "{second} after {first}");
    let s = e.stats();
    assert_eq!((s.ingest_refused_disk, s.flush_failures), (2, 0));
    e.shutdown().unwrap();
}

#[test]
fn at_the_floor_requests_are_taken_again_without_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(FLOOR - 1);
    let e = open(disk.on(opts(dir.path()), FLOOR));
    unavailable(ingest(&e, &one(1)));
    disk.set(FLOOR);
    ingest(&e, &one(1)).unwrap();
    assert!(e.get_trace(tid(1)).unwrap().is_some());
    e.shutdown().unwrap();
}

#[test]
fn below_the_floor_reads_a_flush_and_the_shutdown_work() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(FLOOR);
    let e = open(disk.on(opts(dir.path()), FLOOR));
    ingest(&e, &one(1)).unwrap();

    disk.set(0);
    let mut m = Model::default();
    m.add(&one(1));
    m.check(&e, "from the buffer");
    unavailable(ingest(&e, &one(9)));
    e.flush().unwrap();
    assert_eq!((e.stats().parts, e.stats().buffered_bytes), (1, 0));
    assert_eq!(wal_bytes(dir.path()), 20, "the log holds only a header");
    m.check(&e, "from the part");

    // The shutdown writes out what was taken before the number fell again.
    disk.set(FLOOR);
    ingest(&e, &one(2)).unwrap();
    m.add(&one(2));
    disk.set(0);
    e.shutdown().unwrap();
    assert_eq!(wal_bytes(dir.path()), 20);

    let e = open(opts(dir.path()));
    assert_eq!((e.stats().parts, e.stats().buffered_bytes), (2, 0));
    m.check(&e, "after a restart");
    e.shutdown().unwrap();
}

#[test]
fn refusals_ask_for_the_free_space_ten_times_a_second_and_leave_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(0);
    let e = open(disk.on(opts(dir.path()), FLOOR));
    let (record, batches) = (encode(&one(1)), to_batches(&one(1)));
    let calls = disk.calls();
    let start = Instant::now();
    for _ in 0..10_000 {
        unavailable(e.ingest(TAG, record.clone(), batches.clone(), |_| {}));
    }
    let most = start.elapsed().as_millis() as u64 / 100 + 2;
    let asked = disk.calls() - calls;
    assert!(asked <= most, "asked {asked} times, at most {most}");
    assert_eq!(e.stats().ingest_refused_disk, 10_000);
    // It would wait for ever for a refused request that counts as in flight.
    e.shutdown().unwrap();
}

#[test]
fn a_merge_waits_for_the_floor_and_the_bytes_of_its_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(u64::MAX);
    let e = open(disk.on(compact_opts(dir.path()), FLOOR));
    first_pass(&e);
    for t in [1, 2] {
        ingest(&e, &one(t)).unwrap();
        e.flush().unwrap();
    }
    let parts = part_dir_names(dir.path());
    assert_eq!(parts.len(), 2);
    let input = parts_bytes(dir.path());
    let needed = FLOOR + input;

    disk.set(needed - 1);
    // Room enough for requests all the same.
    ingest(&e, &one(3)).unwrap();
    let text = format!(
        "{} bytes are free in the data directory; merging {input} bytes of parts waits for {needed}",
        needed - 1
    );
    assert_eq!(unavailable(e.run_maintenance()), text);
    let s = e.stats();
    assert_eq!((s.merges_done, s.parts, s.merging), (0, 2, false));
    assert!(s.last_compaction_error.unwrap().contains(&text));
    assert!(s.last_maintenance_error.unwrap().contains(&text));
    assert_eq!(part_dir_names(dir.path()), parts);

    disk.set(needed);
    e.run_maintenance().unwrap();
    let s = e.stats();
    assert_eq!((s.merges_done, s.parts), (1, 1));
    // The merge that waited took no part id: this one has the next.
    let merged: Vec<u64> = part_dir_names(dir.path())
        .iter()
        .map(|n| n.parse().unwrap())
        .collect();
    let newest: u64 = parts[1].parse().unwrap();
    assert_eq!(merged, [newest + 1]);
    e.shutdown().unwrap();
}

#[test]
fn a_merge_of_metric_parts_that_has_to_wait_does_not_wait_for_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(FLOOR);
    let mut o = disk.on(compact_opts(dir.path()), FLOOR);
    // While `held` is true a flush stops once it has frozen the buffer.
    let held = Arc::new((Mutex::new(false), Condvar::new()));
    let (reached, at_the_stop) = mpsc::channel();
    let gate = held.clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        let mut stop = gate.0.lock().unwrap();
        if stage == Stage::FlushFrozen && *stop {
            reached.send(()).unwrap();
            while *stop {
                stop = gate.1.wait(stop).unwrap();
            }
        }
        Ok(())
    }));
    let e = open(o);
    first_pass(&e);
    for t in [1, 2, 3] {
        ingest_points(&e, &[TPoint::new("m", t, 1)], 0).unwrap();
        if t < 3 {
            e.flush().unwrap();
        }
    }
    assert_eq!(e.stats().metric_parts, 2);

    *held.0.lock().unwrap() = true;
    let flusher = e.clone();
    let flush = std::thread::spawn(move || flusher.flush());
    at_the_stop.recv().unwrap();
    // On a thread, so that a pass that waits fails the test and not hangs it.
    let (tx, pass) = mpsc::channel();
    let merger = e.clone();
    let merge = std::thread::spawn(move || tx.send(merger.run_maintenance()).unwrap());
    let waited = pass.recv_timeout(Duration::from_secs(60));
    *held.0.lock().unwrap() = false;
    held.1.notify_all();
    flush.join().unwrap().unwrap();
    merge.join().unwrap();
    unavailable(waited.expect("the pass waited for the flush"));
    e.shutdown().unwrap();
}

#[test]
fn retention_works_below_the_floor() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(FLOOR);
    let now = Arc::new(AtomicU64::new(0));
    let mut o = disk.on(opts(dir.path()), FLOOR);
    o.retention = Some(Duration::from_nanos(1_000));
    let clock = now.clone();
    o.clock = Some(Arc::new(move || clock.load(Ordering::SeqCst) as i64));
    let e = open(o);
    ingest(&e, &one(1)).unwrap();
    e.flush().unwrap();
    assert_eq!(part_dir_names(dir.path()).len(), 1);

    disk.set(0);
    now.store(1_000_000, Ordering::SeqCst);
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().retention_parts_removed, 1);
    assert_eq!(part_dir_names(dir.path()).len(), 0);
    e.shutdown().unwrap();
}

#[test]
fn without_a_floor_or_a_function_nothing_is_measured_and_nothing_is_refused() {
    let no_floor = Disk::new(0);
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let mut no_function = compact_opts(dirs[1].path());
    no_function.min_free_bytes = 1;
    for o in [no_floor.on(compact_opts(dirs[0].path()), 0), no_function] {
        let e = open(o);
        for t in [1, 2] {
            ingest(&e, &one(t)).unwrap();
            e.flush().unwrap();
        }
        e.run_maintenance().unwrap();
        let s = e.stats();
        assert_eq!((s.merges_done, s.parts), (1, 1));
        assert_eq!((s.disk_free_bytes, s.min_free_bytes), (None, None));
        assert_eq!(s.ingest_refused_disk, 0);
        e.shutdown().unwrap();
    }
    assert_eq!(no_floor.calls(), 0);
}

#[test]
fn a_number_that_cannot_be_read_holds_nothing_back() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(0);
    // 0: a number, 1: an error, 2: a panic.
    let mode = Arc::new(AtomicU64::new(0));
    let mut o = disk.on(compact_opts(dir.path()), FLOOR);
    let (number, how) = (o.free_bytes.take().unwrap(), mode.clone());
    o.free_bytes = Some(Arc::new(move || match how.load(Ordering::SeqCst) {
        0 => number(),
        1 => Err(std::io::Error::other("injected failure")),
        _ => panic!("injected panic"),
    }));
    let e = open(o);
    for (bad, t) in [(1, 1), (2, 3)] {
        unavailable(ingest(&e, &one(t)));
        mode.store(bad, Ordering::SeqCst);
        disk.set(0);
        for t in [t, t + 1] {
            ingest(&e, &one(t)).unwrap();
            e.flush().unwrap();
        }
        e.run_maintenance().unwrap();
        let s = e.stats();
        assert_eq!((s.parts, s.disk_free_bytes, s.fatal), (1, None, false));
        assert_eq!(s.last_error, None);

        // The check is back with the number.
        mode.store(0, Ordering::SeqCst);
        disk.set(0);
        unavailable(ingest(&e, &one(9)));
        assert_eq!(e.stats().disk_free_bytes, Some(0));
    }
    e.shutdown().unwrap();
}

#[test]
fn the_statistics_do_not_measure() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(FLOOR);
    let mut o = disk.on(opts(dir.path()), FLOOR);
    o.maintenance_interval = Duration::from_secs(3600);
    let e = open(o);
    first_pass(&e);
    disk.set(7);
    let calls = disk.calls();
    for _ in 0..1_000 {
        assert_eq!(e.stats().disk_free_bytes, Some(FLOOR));
    }
    assert_eq!(disk.calls(), calls);
    e.shutdown().unwrap();
}

#[test]
fn a_slow_measurement_holds_up_one_request_and_not_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.min_free_bytes = FLOOR;
    o.maintenance_interval = Duration::from_secs(3600);
    // While `slow` is true the function does not return, for a minute at most,
    // so that a test in which everybody waits for it ends too.
    let slow = Arc::new((Mutex::new(false), Condvar::new()));
    let (reached, inside) = mpsc::channel();
    let gate = slow.clone();
    o.free_bytes = Some(Arc::new(move || {
        let wait = gate.0.lock().unwrap();
        if !*wait {
            return Ok(ROOM);
        }
        reached.send(()).unwrap();
        let minute = Duration::from_secs(60);
        drop(gate.1.wait_timeout_while(wait, minute, |wait| *wait));
        Ok(0)
    }));
    let e = open(o);
    first_pass(&e);
    *slow.0.lock().unwrap() = true;
    std::thread::sleep(Duration::from_millis(150));
    let held = e.clone();
    let held = std::thread::spawn(move || ingest(&held, &one(1)));
    inside.recv().unwrap();
    // The old number says there is room.
    for t in 2..100 {
        ingest(&e, &one(t)).unwrap();
    }
    assert_eq!(e.stats().disk_free_bytes, Some(ROOM));
    assert!(!held.is_finished());

    *slow.0.lock().unwrap() = false;
    slow.1.notify_all();
    unavailable(held.join().unwrap());
    assert_eq!(e.stats().disk_free_bytes, Some(0));
    e.shutdown().unwrap();
}

#[test]
fn the_largest_floor_is_a_floor() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(u64::MAX);
    let e = open(disk.on(compact_opts(dir.path()), u64::MAX));
    for t in [1, 2] {
        ingest(&e, &one(t)).unwrap();
        e.flush().unwrap();
    }
    disk.set(u64::MAX - 1);
    unavailable(ingest(&e, &one(3)));
    unavailable(e.run_maintenance());
    // The floor and the inputs add up to more than a number holds.
    disk.set(u64::MAX);
    e.run_maintenance().unwrap();
    assert_eq!(e.stats().merges_done, 1);
    e.shutdown().unwrap();
}

#[test]
fn failed_flushes_are_counted() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    let left = Arc::new(AtomicU64::new(3));
    let n = left.clone();
    o.stage_hook = Some(Arc::new(move |stage| {
        let failing = stage == Stage::PartWritten
            && n.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
        if failing {
            return Err(Error::other("injected failure"));
        }
        Ok(())
    }));
    let e = open(o);
    ingest(&e, &one(1)).unwrap();
    for n in 1..=3 {
        e.flush().unwrap_err();
        assert_eq!(e.stats().flush_failures, n);
        assert_eq!(part_dir_names(dir.path()).len(), 0);
    }
    e.flush().unwrap();
    let s = e.stats();
    assert_eq!((s.flush_failures, s.flushes, s.parts), (3, 1, 1));
    e.shutdown().unwrap();
}

/// Retention that removes parts while a flush places annotations makes the
/// flush start over. That is no failure: it is not counted and not told, also
/// not between two flushes that did fail.
#[test]
fn a_flush_that_starts_over_is_no_failed_flush() {
    const FAILURE: u64 = 1;
    let told = lines("a_flush_that_starts_over_is_no_failed_flush", |dir| {
        // What the next flush meets once its parts are written: a failure, or a
        // retention pass at this time.
        let next = Arc::new(AtomicU64::new(0));
        let now = Arc::new(AtomicU64::new(0));
        let engine: Arc<Mutex<Option<Engine>>> = Arc::default();
        let mut o = opts(dir);
        o.retention = Some(Duration::from_nanos(1_000));
        let clock = now.clone();
        o.clock = Some(Arc::new(move || clock.load(Ordering::SeqCst) as i64));
        let (meets, slot) = (next.clone(), engine.clone());
        o.stage_hook = Some(Arc::new(move |stage| {
            if stage != Stage::AllPartsWritten {
                return Ok(());
            }
            match meets.swap(0, Ordering::SeqCst) {
                0 => {}
                FAILURE => return Err(Error::other("injected failure")),
                time => {
                    let e = slot.lock().unwrap().clone().unwrap();
                    now.store(time, Ordering::SeqCst);
                    e.run_maintenance().unwrap();
                    now.store(0, Ordering::SeqCst);
                }
            }
            Ok(())
        }));
        let e = open(o);
        *engine.lock().unwrap() = Some(e.clone());
        // Two parts, whose windows end at 1,000 and at 6,000.
        ingest(&e, &[TSpan::new(1, 1, 100).root()]).unwrap();
        ingest(&e, &[TSpan::new(2, 1, 5_010).root()]).unwrap();
        e.flush().unwrap();
        ingest(&e, &[TSpan::new(3, 1, 20_010).root()]).unwrap();
        annotate(&e, vec![score(3, None, "a", "s", 1.0)]);
        for (meets, failures) in [(2_000, 0), (FAILURE, 1), (7_000, 1), (FAILURE, 2)] {
            next.store(meets, Ordering::SeqCst);
            let error = e.flush().unwrap_err();
            let starts_over = matches!(&error, Error::Unavailable(m) if m.contains("retried"));
            assert_eq!(starts_over, meets != FAILURE, "{error}");
            assert_eq!(e.stats().flush_failures, failures);
        }
        assert_eq!(e.stats().retention_parts_removed, 2);
        e.flush().unwrap();
        engine.lock().unwrap().take();
        e.shutdown().unwrap();
    });
    let want = [
        "a flush failed; the data stays in memory and in the log, and the flush is tried again: \
         injected failure",
        "a flush succeeded after 2 failed attempts",
    ];
    assert_eq!(told, want);
}

/// The new log file after a flush cannot be made. Then the old one, whose
/// records are all in parts, stays, and below the floor no request comes that
/// would lead to another flush: the engine tries by itself until it can, and
/// says so once.
#[test]
fn a_log_that_was_not_trimmed_after_a_flush_is_trimmed_without_a_request() {
    let name = "a_log_that_was_not_trimmed_after_a_flush_is_trimmed_without_a_request";
    let told = lines(name, |dir| {
        let e = open(opts(dir));
        for n in 1..=2 {
            ingest(&e, &one(n)).unwrap();
            // The new file starts at the next record and is made under this
            // name first.
            let blocker = dir.join(format!("wal/wal-{:020}.log.tmp", n + 1));
            std::fs::create_dir(&blocker).unwrap();
            e.flush().unwrap_err();
            let s = e.stats();
            assert_eq!((s.parts as u128, s.buffered_bytes), (n, 0));
            assert_eq!((s.flush_failures, s.fatal), (0, false));
            // Long enough for two more attempts.
            std::thread::sleep(Duration::from_millis(2_500));
            let log = wal_bytes(dir);
            assert!(log > 20, "{log} bytes in the log");
            std::fs::remove_dir(&blocker).unwrap();
            nwdb_testkit::wait_for("the trim", Duration::from_secs(60), || wal_bytes(dir) == 20);
        }
        e.shutdown().unwrap();
    });
    assert_eq!(told.len(), 2, "{told:?}");
    for line in told {
        let want = "a new log file could not be made after a flush; the old one keeps its disk \
                    space until it can, which is tried again: ";
        assert!(line.starts_with(want), "{line}");
    }
}

#[test]
fn the_lines_name_a_crossing_once_and_outlast_a_reading_that_fails() {
    const FAILS: u64 = u64::MAX;
    const BACK: u64 = FLOOR + FLOOR / 16;
    let name = "the_lines_name_a_crossing_once_and_outlast_a_reading_that_fails";
    let told = lines(name, |dir| {
        let disk = Disk::new(FLOOR - 1);
        let mut o = disk.on(opts(dir), FLOOR);
        let number = o.free_bytes.take().unwrap();
        o.free_bytes = Some(Arc::new(move || match number() {
            Ok(FAILS) => Err(std::io::Error::other("injected failure")),
            other => other,
        }));
        // Nothing is said of the start: that is for whoever opens the engine.
        let e = open(o);
        first_pass(&e);
        for free in [
            // Back, but only just, and then for good.
            FLOOR,
            BACK - 1,
            BACK,
            FLOOR,
            // Near the floor, on both sides of it.
            FLOOR - 1,
            FLOOR,
            FLOOR - 1,
            BACK - 1,
            FLOOR - 1,
            // Low, unknown twice, back.
            FAILS,
            FAILS,
            BACK,
            // Unknown and then still room.
            FAILS,
            FLOOR,
        ] {
            disk.set(free);
            e.run_maintenance().unwrap();
        }
        e.shutdown().unwrap();
    });
    let back = "disk space is back: 1062500 bytes are free in DIR, the floor is 1000000; new data \
                is accepted again";
    let low = "low on disk space: 999999 bytes are free in DIR, the floor is 1000000; new data is \
               refused while less than the floor is free";
    let unknown = "the free space of DIR cannot be read (injected failure); the check is off \
                   until it can";
    assert_eq!(told, [back, low, unknown, back, unknown]);
}

/// The floor keeps the engine away from a failed write of the log. It does not
/// change what one does.
#[test]
fn a_failed_sync_of_the_log_is_fatal_above_the_floor_and_below_it() {
    for low in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::new(ROOM);
        let mut o = disk.on(opts(dir.path()), FLOOR);
        let fail = Arc::new(AtomicBool::new(false));
        let (failing, d) = (fail.clone(), disk.clone());
        o.wal.sync_hook = Some(Arc::new(move || {
            if !failing.load(Ordering::SeqCst) {
                return Ok(());
            }
            // Below the floor nothing is taken, so no group would be synced:
            // the number falls when the request is already in the log.
            if low {
                d.free.store(0, Ordering::SeqCst);
            }
            Err(std::io::Error::other("injected sync failure"))
        }));
        let e = open(o);
        ingest(&e, &one(1)).unwrap();
        fail.store(true, Ordering::SeqCst);
        assert!(matches!(ingest(&e, &one(2)), Err(Error::Fatal(_))));
        std::thread::sleep(Duration::from_millis(150));
        assert!(matches!(ingest(&e, &one(3)), Err(Error::Fatal(_))));
        let s = e.stats();
        assert!(s.fatal);
        assert_eq!(s.ingest_refused_disk, 0);
        assert!(s.last_error.unwrap().contains("injected sync failure"));
        assert!(e.get_trace(tid(1)).unwrap().is_some());
        drop(e);

        let e = open(opts(dir.path()));
        assert!(e.get_trace(tid(1)).unwrap().is_some());
        e.shutdown().unwrap();
    }
}

#[test]
fn every_request_is_taken_or_refused_while_the_number_crosses_the_floor() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Disk::new(ROOM);
    let mut o = disk.on(opts(dir.path()), FLOOR);
    // Flushes go on meanwhile.
    o.buffer_bytes = 8 << 20;
    let e = open(o);
    let stop = AtomicBool::new(false);
    let [sent, taken, refused, acknowledged] = std::array::from_fn(|_| Arc::new(AtomicU64::new(0)));
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                let (record, batches) = (encode(&one(1)), to_batches(&one(1)));
                while !stop.load(Ordering::SeqCst) {
                    sent.fetch_add(1, Ordering::SeqCst);
                    let (tx, rx) = mpsc::channel();
                    let acknowledged = acknowledged.clone();
                    match e.ingest(TAG, record.clone(), batches.clone(), move |r| {
                        r.unwrap();
                        acknowledged.fetch_add(1, Ordering::SeqCst);
                        let _ = tx.send(());
                    }) {
                        Ok(()) => {
                            taken.fetch_add(1, Ordering::SeqCst);
                            rx.recv_timeout(Duration::from_secs(60)).unwrap();
                        }
                        Err(Error::Unavailable(_)) => {
                            refused.fetch_add(1, Ordering::SeqCst);
                        }
                        Err(other) => panic!("{other}"),
                    }
                }
            });
        }
        // 1,000 times, and on until the engine has seen both sides.
        let end = Instant::now() + Duration::from_secs(60);
        let both = || taken.load(Ordering::SeqCst) > 0 && refused.load(Ordering::SeqCst) > 0;
        let mut moves = 0;
        while moves < 1_000 || !both() && Instant::now() < end {
            let low = moves % 2 == 0;
            let free = if low { FLOOR - 1 } else { ROOM };
            disk.free.store(free, Ordering::SeqCst);
            moves += 1;
            std::thread::sleep(Duration::from_millis(1));
        }
        stop.store(true, Ordering::SeqCst);
    });
    let [sent, taken, refused, acknowledged] =
        [sent, taken, refused, acknowledged].map(|n| n.load(Ordering::SeqCst));
    assert!(taken > 0 && refused > 0, "{taken} taken, {refused} refused");
    assert_eq!(taken + refused, sent);
    assert_eq!(acknowledged, taken);
    let s = e.stats();
    assert_eq!(
        (s.records_ingested, s.ingest_refused_disk),
        (taken, refused)
    );
    e.shutdown().unwrap();
}
