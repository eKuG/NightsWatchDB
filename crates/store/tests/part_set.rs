//! The read side of a part in a bucket, proved with the real writers and
//! readers of the segment crate.

#[path = "../../segment/tests/log_support/mod.rs"]
mod log_support;
#[path = "../../segment/tests/metric_support/mod.rs"]
mod metric_support;
#[path = "../../segment/tests/support/mod.rs"]
mod support;

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use nwdb_core::{
    BatchLimits, Error, PartFiles, PartMeta, ReadAt, Result, SpanBatchBuilder, SpanId, SpanRecord,
    TraceId, is_unavailable, part_dir_name,
};
use nwdb_segment::{
    AnnotationReader, LogPartReader, MetricPartReader, PartReader, PartWriter, ScanOptions,
    WriterOptions,
};
use nwdb_store::testing::{Call, Faulty};
use nwdb_store::{
    BLOCK_SIZE, BlockCache, BlockKey, Counted, DeleteQueue, ObjectRemote, PartSet, Remote,
    delete_part, part_key,
};
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};

const SPAN_WINDOW_NS: i64 = 900_000_000_000;

fn memory() -> Arc<ObjectRemote> {
    Arc::new(ObjectRemote::new("memory://", std::iter::empty::<(&str, &str)>()).unwrap())
}

enum Kind {
    Spans,
    Logs(PartMeta),
    Metrics(PartMeta),
    Annotations(PartMeta),
}

/// A part written by the normal writers.
struct Part {
    id: u64,
    dir: PathBuf,
    kind: Kind,
}

enum Opened {
    Spans(PartReader),
    Logs(LogPartReader),
    Metrics(MetricPartReader),
    Annotations(AnnotationReader),
}

fn hash_batches(h: &mut DefaultHasher, batches: &[RecordBatch]) {
    for b in batches {
        format!("{b:?}").hash(h);
    }
}

impl Part {
    fn name(&self) -> &'static str {
        match self.kind {
            Kind::Spans => "spans",
            Kind::Logs(_) => "logs",
            Kind::Metrics(_) => "metrics",
            Kind::Annotations(_) => "annotations",
        }
    }

    fn open(&self) -> Result<Opened> {
        Ok(match &self.kind {
            Kind::Spans => Opened::Spans(PartReader::open(&self.dir)?),
            Kind::Logs(m) => Opened::Logs(LogPartReader::open(&self.dir, m)?),
            Kind::Metrics(m) => Opened::Metrics(MetricPartReader::open(&self.dir, m)?),
            Kind::Annotations(m) => Opened::Annotations(AnnotationReader::open(&self.dir, m)?),
        })
    }

    fn open_from(&self, files: &dyn PartFiles) -> Result<Opened> {
        Ok(match &self.kind {
            Kind::Spans => Opened::Spans(PartReader::open_from(files)?),
            Kind::Logs(m) => Opened::Logs(LogPartReader::open_from(files, m)?),
            Kind::Metrics(m) => Opened::Metrics(MetricPartReader::open_from(files, m)?),
            Kind::Annotations(m) => Opened::Annotations(AnnotationReader::open_from(files, m)?),
        })
    }

    /// The part's files as the manifest records them.
    fn files(&self) -> Vec<(String, u64)> {
        let mut v: Vec<_> = std::fs::read_dir(&self.dir)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (
                    e.file_name().into_string().unwrap(),
                    e.metadata().unwrap().len(),
                )
            })
            .collect();
        v.sort();
        v
    }

    fn upload(&self, remote: &dyn Remote) {
        for (name, _) in self.files() {
            remote
                .put_file(&part_key(self.id, &name), &self.dir.join(&name))
                .unwrap();
        }
    }

    fn set(&self, fx: &Fixture, local: bool) -> PartSet {
        PartSet::new(
            fx.remote.clone(),
            fx.cache.clone(),
            fx.queue.clone(),
            self.id,
            self.files(),
            local.then(|| self.dir.clone()),
        )
    }
}

impl Opened {
    /// A hash of everything the reader returns for every row.
    fn answer(&self) -> Result<u64> {
        let mut h = DefaultHasher::new();
        match self {
            Opened::Spans(r) => {
                for b in r.scan(ScanOptions::default())? {
                    hash_batches(&mut h, &[b?]);
                }
                hash_batches(&mut h, &r.read_summary_rows(0, r.trace_count())?);
                for e in r.trace_entries() {
                    hash_batches(&mut h, &r.read_trace(e.trace_id, None)?.unwrap());
                }
            }
            Opened::Logs(r) => hash_batches(&mut h, &r.read_rows(0, r.row_count(), None)?),
            Opened::Metrics(r) => {
                let m = r.meta();
                hash_batches(&mut h, &r.series_rows(0, m.traces, None)?);
                hash_batches(&mut h, &r.point_rows(0, m.rows, None)?);
            }
            Opened::Annotations(r) => {
                let mut c = r.cursor(None);
                while let Some(a) = c.next()? {
                    format!("{a:?}").hash(&mut h);
                }
            }
        }
        Ok(h.finish())
    }

    fn verify(&self) -> Result<()> {
        match self {
            Opened::Spans(r) => r.verify(),
            Opened::Logs(r) => r.verify(),
            Opened::Metrics(r) => r.verify(),
            Opened::Annotations(r) => r.verify(),
        }
    }
}

/// `traces` traces of `per_trace` spans, each with `attrs_len` random bytes
/// of attributes.
fn write_spans(parts: &Path, id: u64, traces: usize, per_trace: usize, attrs_len: usize) -> Part {
    let mut rng = StdRng::seed_from_u64(id);
    let mut w = PartWriter::create(
        parts,
        id,
        0,
        SPAN_WINDOW_NS,
        WriterOptions {
            row_group_rows: 500,
            ..WriterOptions::default()
        },
    )
    .unwrap();
    for t in 0..traces {
        let mut tid = [0u8; 16];
        rng.fill_bytes(&mut tid);
        tid[..4].copy_from_slice(&(t as u32).to_be_bytes());
        let mut b = SpanBatchBuilder::new(BatchLimits {
            max_rows: 1 << 30,
            max_bytes: 1 << 40,
        });
        for j in 0..per_trace {
            let mut attrs = vec![0u8; attrs_len];
            rng.fill_bytes(&mut attrs);
            b.append(&SpanRecord {
                trace_id: TraceId(tid),
                span_id: SpanId((j as u64 + 1).to_be_bytes()),
                name: "chat",
                start_ns: 1_000 + (t * per_trace + j) as i64,
                end_ns: 2_000 + (t * per_trace + j) as i64,
                service_name: Some("agent"),
                attrs: &attrs,
                ..SpanRecord::default()
            });
        }
        w.write(&b.finish()).unwrap();
    }
    w.finish().unwrap();
    Part {
        id,
        dir: parts.join(part_dir_name(id)),
        kind: Kind::Spans,
    }
}

fn all_parts(parts: &Path) -> Vec<Part> {
    let mut rng = StdRng::seed_from_u64(7);
    let spans = write_spans(parts, 1, 12, 40, 2_000);

    let w = log_support::world(&mut rng);
    let rows = log_support::rows(&mut rng, &w, 600, 30);
    let (log_meta, _) = log_support::write_part(parts, 2, &rows, 100, log_support::options());

    let model = metric_support::generate(&mut rng, 6, 10, 20);
    let metric_meta = metric_support::write_part(parts, 3, &model, 10, WriterOptions::default());

    let records: Vec<_> = (1..2_001u64)
        .map(|n| support::ann::score(u128::from(n), n))
        .collect();
    let ann_meta = support::ann::write_part(parts, 4, &records);

    vec![
        spans,
        Part {
            id: 2,
            dir: log_support::part_dir(parts, 2),
            kind: Kind::Logs(log_meta),
        },
        Part {
            id: 3,
            dir: metric_support::part_dir(parts, 3),
            kind: Kind::Metrics(metric_meta),
        },
        Part {
            id: 4,
            dir: support::ann::part_dir(parts, 4),
            kind: Kind::Annotations(ann_meta),
        },
    ]
}

/// A bucket that counts, a cache, and a delete queue.
struct Fixture {
    remote: Arc<Counted>,
    cache: Arc<BlockCache>,
    queue: Arc<DeleteQueue>,
}

impl Fixture {
    fn new(cache_bytes: u64) -> Self {
        Self::over(memory(), cache_bytes)
    }

    fn over(remote: Arc<dyn Remote>, cache_bytes: u64) -> Self {
        Self {
            remote: Arc::new(Counted::new(remote)),
            cache: Arc::new(BlockCache::new(cache_bytes)),
            queue: Arc::new(DeleteQueue::new()),
        }
    }
}

fn err_of<T>(r: Result<T>) -> Error {
    match r {
        Ok(_) => panic!("expected an error"),
        Err(e) => e,
    }
}

fn is_unavailable_io(e: &Error) -> bool {
    matches!(e, Error::Io(io) if is_unavailable(io))
}

#[test]
fn a_part_in_the_bucket_answers_as_the_part_on_disk() {
    let tmp = tempfile::tempdir().unwrap();
    let fx = Fixture::new(64 << 20);
    for part in all_parts(tmp.path()) {
        part.upload(&*fx.remote);
        let set = part.set(&fx, false);
        let remote = part.open_from(&set).unwrap();
        let disk = part.open().unwrap();
        assert_eq!(
            remote.answer().unwrap(),
            disk.answer().unwrap(),
            "{}",
            part.name()
        );
        remote.verify().unwrap();
        disk.verify().unwrap();
    }
}

#[test]
fn opening_a_part_makes_exact_requests_and_caches_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    for part in all_parts(tmp.path()) {
        let fx = Fixture::new(64 << 20);
        part.upload(&*fx.remote);
        let before = fx.remote.snapshot();
        let set = part.set(&fx, false);
        let _open = part.open_from(&set).unwrap();
        let cost = fx.remote.snapshot() - before;
        eprintln!("open {}: {cost}", part.name());
        assert!(cost.range_gets > 0, "{}", part.name());
        assert_eq!(cost.requests(), cost.range_gets, "{}: {cost}", part.name());
        assert_eq!(fx.cache.bytes(), 0, "{}", part.name());
        assert_eq!(fx.cache.hits() + fx.cache.misses(), 0, "{}", part.name());
    }
}

#[test]
fn a_row_group_read_is_one_batch_and_then_costs_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    // Several pages per column chunk, so that a selection skips some.
    let part = write_spans(tmp.path(), 1, 100, 20, 8_000);
    let fx = Fixture::new(256 << 20);
    part.upload(&*fx.remote);
    let set = part.set(&fx, false);
    let Opened::Spans(r) = part.open_from(&set).unwrap() else {
        unreachable!()
    };
    let wanted = r.trace_entries()[57].trace_id;

    let before = fx.remote.snapshot();
    let cold = r.read_trace(wanted, None).unwrap().unwrap();
    let cost = fx.remote.snapshot() - before;
    eprintln!("trace by id, cold: {cost}");
    assert_eq!(cold.iter().map(|b| b.num_rows()).sum::<usize>(), 20);
    assert_eq!(cost.multi_gets, 1, "{cost}");
    assert_eq!(cost.range_gets + cost.gets + cost.lists, 0, "{cost}");

    let before = fx.remote.snapshot();
    let warm = r.read_trace(wanted, None).unwrap().unwrap();
    let cost = fx.remote.snapshot() - before;
    eprintln!("trace by id, warm: {cost}");
    assert_eq!(cost.requests(), 0, "{cost}");
    assert_eq!(format!("{cold:?}"), format!("{warm:?}"));
}

fn file_of(fx: &Fixture, size: usize, seed: u64) -> (Arc<dyn ReadAt>, Vec<u8>, PartSet) {
    let mut bytes = vec![0u8; size];
    StdRng::seed_from_u64(seed).fill_bytes(&mut bytes);
    fx.remote.put_if_absent(&part_key(9, "f"), &bytes).unwrap();
    let set = PartSet::new(
        fx.remote.clone(),
        fx.cache.clone(),
        fx.queue.clone(),
        9,
        vec![("f".into(), size as u64)],
        None,
    );
    (set.open("f").unwrap(), bytes, set)
}

#[test]
fn the_cache_stays_inside_its_bound_and_drops_the_oldest() {
    let b = BLOCK_SIZE as usize;
    let fx = Fixture::new(3 * BLOCK_SIZE);
    let (f, bytes, _set) = file_of(&fx, 10 * b + 5, 1);
    let read = |block: usize| {
        let mut buf = vec![0u8; 100];
        f.read_exact_at(&mut buf, (block * b + 10) as u64).unwrap();
        assert_eq!(buf, bytes[block * b + 10..block * b + 110]);
        assert!(fx.cache.bytes() <= 3 * BLOCK_SIZE);
    };
    let requests = || fx.remote.snapshot().range_gets;

    (0..3).for_each(read);
    assert_eq!(requests(), 3);
    read(0); // block 0 is now the most recently used
    assert_eq!(requests(), 3);
    read(3); // pushes out block 1, the least recently used
    assert_eq!(requests(), 4);
    read(0);
    read(2);
    assert_eq!(requests(), 4, "blocks 0 and 2 must still be held");
    read(1);
    assert_eq!(requests(), 5, "block 1 must have gone");

    // A read of the whole file, three times the cache, is still right.
    let mut all = vec![0u8; bytes.len()];
    f.read_exact_at(&mut all, 0).unwrap();
    assert_eq!(all, bytes);
    assert!(fx.cache.bytes() <= 3 * BLOCK_SIZE);
    assert!(fx.cache.hits() > 0 && fx.cache.misses() > 0);

    // The cache on its own: a block over the bound is not kept at all.
    let small = BlockCache::new(10);
    let key = BlockKey {
        part: 1,
        file: 0,
        block: 0,
    };
    small.insert(key, vec![0u8; 11].into());
    assert!(small.get(&key).is_none());
    assert_eq!(small.bytes(), 0);
}

#[test]
fn a_missing_run_of_blocks_is_one_request_and_a_read_past_the_end_fails() {
    let b = BLOCK_SIZE as usize;
    let fx = Fixture::new(64 << 20);
    let (f, bytes, _set) = file_of(&fx, 6 * b + 7, 2);
    let before = fx.remote.snapshot();
    let mut buf = vec![0u8; 4 * b];
    f.read_exact_at(&mut buf, (b / 2) as u64).unwrap();
    assert_eq!(buf, bytes[b / 2..b / 2 + 4 * b]);
    let cost = fx.remote.snapshot() - before;
    assert_eq!(cost.range_gets, 1, "{cost}");
    // The short last block.
    let mut tail = vec![0u8; 7];
    f.read_exact_at(&mut tail, (6 * b) as u64).unwrap();
    assert_eq!(tail, bytes[6 * b..]);
    let e = f.read_exact_at(&mut [0u8; 8], (6 * b) as u64).unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::UnexpectedEof);
    assert_eq!(f.size().unwrap(), (6 * b + 7) as u64);
}

#[test]
fn local_and_remote_sources_return_the_same_bytes() {
    let b = BLOCK_SIZE as usize;
    let tmp = tempfile::tempdir().unwrap();
    let fx = Fixture::new(2 * BLOCK_SIZE);
    let (remote_only, bytes, _set) = file_of(&fx, 5 * b + 1234, 3);
    let dir = tmp.path().join(part_dir_name(9));
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("f"), &bytes).unwrap();
    let local_set = PartSet::new(
        fx.remote.clone(),
        fx.cache.clone(),
        fx.queue.clone(),
        9,
        vec![("f".into(), bytes.len() as u64)],
        Some(dir),
    );
    let local = local_set.open("f").unwrap();
    let before = fx.remote.snapshot();
    let mut rng = StdRng::seed_from_u64(99);
    for i in 0..400u64 {
        let len = match i % 4 {
            0 => 1 + rng.next_u64() % 100,
            1 => 1 + rng.next_u64() % (2 * BLOCK_SIZE),
            2 => BLOCK_SIZE,
            _ => 1 + rng.next_u64() % (3 * BLOCK_SIZE),
        } as usize;
        let offset = if i % 7 == 0 {
            (bytes.len() - len.min(bytes.len())) as u64 // ends at the end of the file
        } else {
            rng.next_u64() % (bytes.len() - len.min(bytes.len()) + 1) as u64
        };
        let (mut a, mut c, mut d) = (vec![0u8; len], vec![0u8; len], vec![0u8; len]);
        let wanted = &bytes[offset as usize..offset as usize + len.min(bytes.len())];
        if len > bytes.len() {
            continue;
        }
        local.read_exact_at(&mut a, offset).unwrap();
        remote_only.read_exact_at(&mut c, offset).unwrap();
        remote_only.read_once(&mut d, offset).unwrap();
        assert_eq!(a, wanted, "local {offset}+{len}");
        assert_eq!(c, wanted, "remote {offset}+{len}");
        assert_eq!(d, wanted, "once {offset}+{len}");
    }
    // The local source never touched the bucket for its own reads: every
    // request counted came from the remote-only source.
    assert!(fx.remote.snapshot().requests() > before.requests());
    let before = fx.remote.snapshot();
    let mut x = [0u8; 10];
    local.read_exact_at(&mut x, 5).unwrap();
    local.read_once(&mut x, 5).unwrap();
    local
        .prefetch(std::slice::from_ref(&(0..bytes.len() as u64)))
        .unwrap();
    assert_eq!(fx.remote.snapshot().requests(), before.requests());
}

#[test]
fn evicting_the_local_copy_changes_no_answer_and_frees_the_disk() {
    let tmp = tempfile::tempdir().unwrap();
    let part = write_spans(tmp.path(), 1, 60, 20, 4_000);
    let fx = Fixture::new(64 << 20);
    part.upload(&*fx.remote);
    let set = Arc::new(part.set(&fx, true));
    let Opened::Spans(reader) = part.open_from(&*set).unwrap() else {
        unreachable!()
    };
    let reader = Arc::new(reader);
    let ids: Vec<TraceId> = reader.trace_entries().iter().map(|e| e.trace_id).collect();
    let digest = |r: &PartReader, i: usize| {
        let mut h = DefaultHasher::new();
        hash_batches(&mut h, &r.read_trace(ids[i], None).unwrap().unwrap());
        h.finish()
    };
    let expected: Vec<u64> = (0..ids.len()).map(|i| digest(&reader, i)).collect();
    let on_disk: u64 = part.files().iter().map(|(_, s)| s).sum();
    let before = fx.remote.snapshot();

    let stop = Arc::new(AtomicBool::new(false));
    let wrong = Arc::new(Mutex::new(Vec::new()));
    let threads: Vec<_> = (0..4)
        .map(|t| {
            let (reader, stop, wrong, expected) = (
                reader.clone(),
                stop.clone(),
                wrong.clone(),
                expected.clone(),
            );
            let ids_len = ids.len();
            let ids = ids.clone();
            std::thread::spawn(move || {
                let mut i = t;
                while !stop.load(Ordering::Relaxed) {
                    i = (i + 7) % ids_len;
                    match reader.read_trace(ids[i], None) {
                        Ok(Some(b)) => {
                            let mut h = DefaultHasher::new();
                            hash_batches(&mut h, &b);
                            if h.finish() != expected[i] {
                                wrong
                                    .lock()
                                    .unwrap()
                                    .push(format!("trace {i}: wrong bytes"));
                            }
                        }
                        other => wrong.lock().unwrap().push(format!("trace {i}: {other:?}")),
                    }
                }
            })
        })
        .collect();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let freed = set.evict_local().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    stop.store(true, Ordering::Relaxed);
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(*wrong.lock().unwrap(), Vec::<String>::new());
    assert_eq!(freed, on_disk);
    assert!(!part.dir.exists());
    assert!(
        !part
            .dir
            .with_file_name(format!("{}.tmp", part_dir_name(1)))
            .exists()
    );
    // After it, reads come from the bucket and are the same.
    let mid = fx.remote.snapshot();
    assert!(mid.requests() > before.requests(), "nothing went remote");
    for (i, want) in expected.iter().enumerate() {
        assert_eq!(digest(&reader, i), *want);
    }
    // A second call has nothing to do.
    assert_eq!(set.evict_local().unwrap(), 0);
    open_files_of(tmp.path());
}

/// On Linux, no descriptor of this process may point into `under`.
fn open_files_of(under: &Path) {
    let Ok(fds) = std::fs::read_dir("/proc/self/fd") else {
        return;
    };
    for fd in fds.flatten() {
        if let Ok(target) = std::fs::read_link(fd.path()) {
            assert!(
                !target.starts_with(under),
                "a descriptor still points at {}",
                target.display()
            );
        }
    }
}

#[test]
fn eviction_of_a_part_with_no_local_files_does_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let part = write_spans(tmp.path(), 1, 4, 5, 100);
    let fx = Fixture::new(1 << 20);
    part.upload(&*fx.remote);
    let set = part.set(&fx, false);
    assert_eq!(set.evict_local().unwrap(), 0);
    assert!(
        part.dir.exists(),
        "the directory of another owner is not ours to touch"
    );
}

#[test]
fn the_last_holder_of_a_doomed_part_queues_its_delete_once() {
    let tmp = tempfile::tempdir().unwrap();
    let part = write_spans(tmp.path(), 1, 4, 5, 100);
    let fx = Fixture::new(1 << 20);
    part.upload(&*fx.remote);

    // (a) the set itself.
    let set = part.set(&fx, false);
    set.doom();
    set.doom();
    assert!(fx.queue.drain().is_empty());
    drop(set);
    assert_eq!(fx.queue.drain(), vec![1]);

    // (b) a part reader built from it.
    let set = part.set(&fx, false);
    let reader = part.open_from(&set).unwrap();
    set.doom();
    drop(set);
    assert!(fx.queue.drain().is_empty(), "a reader is still open");
    drop(reader);
    assert_eq!(fx.queue.drain(), vec![1]);

    // (c) one file's source taken out of the set.
    let set = part.set(&fx, false);
    let one = set
        .open("traces.idx")
        .or_else(|_| set.open(&part.files()[0].0))
        .unwrap();
    set.doom();
    drop(set);
    assert!(fx.queue.drain().is_empty(), "a source is still held");
    let mut b = [0u8; 4];
    one.read_once(&mut b, 0).unwrap();
    drop(one);
    assert_eq!(fx.queue.drain(), vec![1]);

    // A part that was never doomed queues nothing.
    let set = part.set(&fx, false);
    let reader = part.open_from(&set).unwrap();
    drop((set, reader));
    assert!(fx.queue.drain().is_empty());
}

#[test]
fn delete_part_removes_the_objects_and_can_be_repeated() {
    let tmp = tempfile::tempdir().unwrap();
    let parts = all_parts(tmp.path());
    let fx = Fixture::new(1 << 20);
    for p in &parts {
        p.upload(&*fx.remote);
    }
    let names: Vec<String> = parts[0].files().into_iter().map(|f| f.0).collect();
    delete_part(&*fx.remote, 1, &names).unwrap();
    delete_part(&*fx.remote, 1, &names).unwrap();
    let left = fx.remote.list("parts/").unwrap();
    assert!(left.iter().all(|l| !l.key.contains(&part_dir_name(1))));
    assert!(left.iter().any(|l| l.key.contains(&part_dir_name(2))));
}

#[test]
fn a_failed_fetch_is_an_io_failure_not_damage() {
    let tmp = tempfile::tempdir().unwrap();
    for part in all_parts(tmp.path()) {
        let name = part.name();
        let store = memory();
        part.upload(&*store);
        let faulty = Arc::new(Faulty::new(store));
        let fx = Fixture::over(faulty.clone(), 64 << 20);
        let set = part.set(&fx, false);
        let open = part.open_from(&set).unwrap();
        // Every fetch from here on fails: a single range or a batch.
        for call in [Call::GetRange, Call::GetRanges] {
            let n = faulty.calls(call);
            for i in 1..=500 {
                faulty.fail_nth(call, n + i, nwdb_store::testing::Fault::Before);
            }
        }
        let e = err_of(open.answer());
        assert!(is_unavailable_io(&e), "{name}: {e:?}");
    }

    // A failed prefetch, on its own.
    let part = write_spans(tmp.path(), 9, 20, 10, 3_000);
    let store = memory();
    part.upload(&*store);
    let faulty = Arc::new(Faulty::new(store));
    let fx = Fixture::over(faulty.clone(), 64 << 20);
    let set = part.set(&fx, false);
    let Opened::Spans(r) = part.open_from(&set).unwrap() else {
        unreachable!()
    };
    faulty.fail_next(Call::GetRanges, nwdb_store::testing::Fault::Before);
    let e = err_of(r.read_trace(r.trace_entries()[3].trace_id, None));
    assert!(is_unavailable_io(&e), "{e:?}");
    // The part is not damaged: the same read works afterwards.
    assert!(
        r.read_trace(r.trace_entries()[3].trace_id, None)
            .unwrap()
            .is_some()
    );
}

#[test]
fn a_missing_object_and_an_unknown_file_are_told_apart() {
    let fx = Fixture::new(1 << 20);
    let set = PartSet::new(
        fx.remote.clone(),
        fx.cache.clone(),
        fx.queue.clone(),
        5,
        vec![("gone".into(), 100)],
        None,
    );
    assert_eq!(
        set.open("nope").err().unwrap().kind(),
        std::io::ErrorKind::NotFound
    );
    let f = set.open("gone").unwrap();
    assert!(Arc::ptr_eq(&f, &set.open("gone").unwrap()));
    // The object is not there: damage, not a request to try again, and the
    // message names the part and the file.
    let mut errors = vec![
        f.read_exact_at(&mut [0u8; 4], 0).unwrap_err(),
        f.read_once(&mut [0u8; 4], 0).unwrap_err(),
        f.prefetch(std::slice::from_ref(&(0..10))).unwrap_err(),
    ];
    for e in errors.drain(..) {
        assert!(!is_unavailable(&e), "{e:?}");
        assert_eq!(e.kind(), std::io::ErrorKind::UnexpectedEof, "{e:?}");
        assert!(e.to_string().contains("missing"), "{e}");
        assert!(e.to_string().contains(&part_key(5, "gone")), "{e}");
    }
}

/// An answer of the wrong length, either way, is damage too.
struct WrongLength {
    inner: Arc<dyn Remote>,
    delta: i64,
}

impl Remote for WrongLength {
    fn put_file(&self, key: &str, file: &Path) -> std::io::Result<()> {
        self.inner.put_file(key, file)
    }
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> std::io::Result<nwdb_store::Created> {
        self.inner.put_if_absent(key, bytes)
    }
    fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, range: std::ops::Range<u64>) -> std::io::Result<bytes::Bytes> {
        let got = self.inner.get_range(key, range)?;
        Ok(self.bend(got))
    }
    fn get_ranges(
        &self,
        key: &str,
        ranges: &[std::ops::Range<u64>],
    ) -> std::io::Result<Vec<bytes::Bytes>> {
        let got = self.inner.get_ranges(key, ranges)?;
        Ok(got.into_iter().map(|b| self.bend(b)).collect())
    }
    fn list(&self, prefix: &str) -> std::io::Result<Vec<nwdb_store::Listed>> {
        self.inner.list(prefix)
    }
    fn delete(&self, keys: &[String]) -> std::io::Result<()> {
        self.inner.delete(keys)
    }
}

impl WrongLength {
    fn bend(&self, b: bytes::Bytes) -> bytes::Bytes {
        if self.delta < 0 {
            b.slice(..b.len() - 1)
        } else {
            let mut v = b.to_vec();
            v.push(0);
            v.into()
        }
    }
}

#[test]
fn an_answer_of_the_wrong_length_is_damage_not_a_request_to_try_again() {
    for delta in [-1, 1] {
        let store = memory();
        let data: Vec<u8> = (0..300_000u32).map(|n| n as u8).collect();
        store.put_if_absent(&part_key(5, "x"), &data).unwrap();
        let fx = Fixture::over(
            Arc::new(WrongLength {
                inner: store,
                delta,
            }),
            1 << 20,
        );
        let set = PartSet::new(
            fx.remote.clone(),
            fx.cache.clone(),
            fx.queue.clone(),
            5,
            vec![("x".into(), data.len() as u64)],
            None,
        );
        let f = set.open("x").unwrap();
        for e in [
            f.read_exact_at(&mut [0u8; 4], 0).unwrap_err(),
            f.read_once(&mut [0u8; 4], 0).unwrap_err(),
            f.prefetch(std::slice::from_ref(&(0..10))).unwrap_err(),
        ] {
            assert!(!is_unavailable(&e), "{delta}: {e:?}");
            assert_eq!(e.kind(), std::io::ErrorKind::UnexpectedEof, "{e:?}");
            assert!(e.to_string().contains(&part_key(5, "x")), "{e}");
        }
    }
}

#[test]
fn a_part_with_one_object_gone_reads_as_damaged_through_the_readers() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut at_open, mut at_read, mut corrupt) = (0, 0, 0);
    for part in all_parts(tmp.path()) {
        let name = part.name();
        for (file, size) in part.files() {
            if size == 0 {
                // Nothing is ever requested of an empty object.
                continue;
            }
            let store = memory();
            part.upload(&*store);
            store.delete(&[part_key(part.id, &file)]).unwrap();
            let fx = Fixture::over(store, 64 << 20);
            let set = part.set(&fx, false);
            let (e, opened) = match part.open_from(&set) {
                Err(e) => {
                    at_open += 1;
                    (e, false)
                }
                Ok(o) => {
                    let e = err_of(o.answer().and_then(|_| o.verify().map(|_| 0)));
                    at_read += 1;
                    (e, true)
                }
            };
            assert!(
                matches!(e, Error::Corrupt(_)),
                "{name}/{file} (open succeeded: {opened}): {e:?}"
            );
            corrupt += 1;
        }
    }
    assert!(at_open > 0 && at_read > 0, "{at_open} {at_read}");
    assert!(corrupt > 0, "no reader reported damage");
}

#[test]
fn a_source_is_remote_only_while_it_has_no_local_file() {
    let tmp = tempfile::tempdir().unwrap();
    let part = write_spans(tmp.path(), 1, 100, 20, 8_000);
    let fx = Fixture::new(256 << 20);
    part.upload(&*fx.remote);
    let set = part.set(&fx, true);
    let file = set.open("spans.parquet").unwrap();
    assert!(!file.is_remote());

    // A reader opened while the part is local announces its reads once the
    // part has gone: one batch, no single ranged request.
    let Opened::Spans(r) = part.open_from(&set).unwrap() else {
        unreachable!()
    };
    let wanted = r.trace_entries()[57].trace_id;
    set.evict_local().unwrap();
    assert!(file.is_remote());
    let before = fx.remote.snapshot();
    let got = r.read_trace(wanted, None).unwrap().unwrap();
    let cost = fx.remote.snapshot() - before;
    assert_eq!(got.iter().map(|b| b.num_rows()).sum::<usize>(), 20);
    assert_eq!(cost.multi_gets, 1, "{cost}");
    assert_eq!(cost.range_gets + cost.gets + cost.lists, 0, "{cost}");
}
