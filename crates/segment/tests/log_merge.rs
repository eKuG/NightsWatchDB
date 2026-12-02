//! The merge of log parts against a model: its output has the rows of its
//! inputs in key order and answers lookups and searches as a part written
//! from those rows does; bad inputs and bad arguments are refused before
//! anything is written, and damage is an error that leaves nothing behind.

mod log_support;

use log_support::*;
use nwdb_core::{Error, PartMeta, TraceId};
use nwdb_segment::{
    LOG_INDEX_FILE, LOGS_FILE, LogPartReader, MergeOptions, MergeStats, PIECES_BLK, PieceObserver,
    SearchLimits, WriterOptions, merge_log_parts,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const GROUP_ROWS: usize = 64;

#[derive(Clone, Copy, PartialEq)]
enum Split {
    /// Every row to a random part: keys interleave, times repeat across parts.
    Random,
    /// Consecutive runs of rows: the parts do not overlap in time.
    Runs,
    /// Random, and part 0 has no body and no trace id in any row.
    FirstBare,
}

/// The string body `AnyValue` of `text`.
fn string_body(text: &str) -> Vec<u8> {
    let mut v = vec![0x0a];
    varint(&mut v, text.len());
    v.extend_from_slice(text.as_bytes());
    v
}

/// A model of `n` rows and the parts it is split into, each in key order.
fn case(seed: u64, n: usize, k: usize, split: Split) -> (World, Vec<Rec>, Vec<Vec<Rec>>) {
    let mut rng = StdRng::seed_from_u64(seed);
    let w = world(&mut rng);
    let mut model = rows(&mut rng, &w, n, 15);
    let shared = "shared text of the logs of every part ".repeat(100);
    let mut part_of: Vec<usize> = match split {
        Split::Runs => (0..n).map(|i| i * k / n).collect(),
        _ => (0..n)
            .map(|i| if i < k { i } else { rng.random_range(0..k) })
            .collect(),
    };
    if split == Split::Runs {
        part_of.sort_unstable();
    }
    for (i, m) in model.iter_mut().enumerate() {
        match i % 20 {
            // One large text that every part holds, and one only its part has.
            3 => m.body = Some(string_body(&shared)),
            7 => {
                m.body = Some(string_body(
                    &format!("only in part {} row {i} ", part_of[i]).repeat(150),
                ));
            }
            _ => {}
        }
        if split == Split::FirstBare && part_of[i] == 0 {
            m.body = None;
            m.trace = None;
        }
    }
    let mut parts = vec![Vec::new(); k];
    for (m, &p) in model.iter().zip(&part_of) {
        parts[p].push(m.clone());
    }
    (w, model, parts)
}

fn write_inputs(dir: &Path, parts: &[Vec<Rec>]) -> Vec<LogPartReader> {
    parts
        .iter()
        .enumerate()
        .map(|(i, rows)| {
            let options = WriterOptions {
                row_group_rows: 37 + 11 * i,
                ..options()
            };
            write_part(dir, i as u64 + 1, rows, 50, options).1
        })
        .collect()
}

fn merge_options(chunk_bytes: usize) -> MergeOptions {
    MergeOptions {
        writer: WriterOptions {
            row_group_rows: GROUP_ROWS,
            ..options()
        },
        chunk_bytes,
        ..MergeOptions::default()
    }
}

fn merge(
    readers: &[&LogPartReader],
    dir: &Path,
    id: u64,
    options: MergeOptions,
) -> Result<(PartMeta, MergeStats), Error> {
    merge_log_parts(readers, dir, id, WINDOW_START, WINDOW_NS, options)
}

fn refs(readers: &[LogPartReader]) -> Vec<&LogPartReader> {
    readers.iter().collect()
}

fn merged(
    readers: &[LogPartReader],
    dir: &Path,
    id: u64,
    options: MergeOptions,
) -> (PartMeta, MergeStats, LogPartReader) {
    let (meta, stats) = merge(&refs(readers), dir, id, options).unwrap();
    let reader = LogPartReader::open(part_dir(dir, id), &meta).unwrap();
    reader.verify().unwrap();
    (meta, stats, reader)
}

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|f| f.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// What a read of `r` answers, compared with the model: the rows, the rows of
/// each trace, the groups of a time range, the size of rows and searches.
fn assert_holds(r: &LogPartReader, model: &[Rec], w: &World, seed: u64, what: &str) {
    assert_eq!(r.row_count(), model.len() as u64, "{what}");
    assert_eq!(read_all(r), model, "{what}");

    let mut traces: Vec<Option<TraceId>> = model.iter().map(|m| m.trace).collect();
    traces.sort();
    traces.dedup();
    traces.push(Some(trace_of(9_999)));
    for t in traces.into_iter().flatten() {
        for last in [1, 7, usize::MAX] {
            let all: Vec<u32> = (0..model.len() as u32)
                .filter(|&i| model[i as usize].trace == Some(t))
                .collect();
            let want = all[all.len().saturating_sub(last)..].to_vec();
            assert_eq!(r.trace_rows(t, last).unwrap(), want, "{what}: {t} {last}");
        }
    }

    let times: Vec<i64> = model.iter().map(|m| m.time_ns).collect();
    let (lo, hi) = (times[0], *times.last().unwrap());
    let mut rng = StdRng::seed_from_u64(seed);
    for _ in 0..40 {
        let a = rng.random_range(lo - 10..=hi + 10);
        let b = a + rng.random_range(0..=(hi - lo) / 3);
        let want: Vec<(Range<u64>, i64)> = (0..model.len().div_ceil(GROUP_ROWS))
            .rev()
            .filter_map(|g| {
                let rows = g * GROUP_ROWS..((g + 1) * GROUP_ROWS).min(model.len());
                (times[rows.end - 1] >= a && times[rows.start] <= b)
                    .then(|| (rows.start as u64..rows.end as u64, times[rows.end - 1]))
            })
            .collect();
        assert_eq!(r.groups_rev(a, b).unwrap(), want, "{what}: {a}..={b}");
    }

    let o = origins();
    let apart: Vec<u32> = (0..model.len() as u32).step_by(3).collect();
    let want: Vec<u64> = apart
        .iter()
        .map(|&i| model[i as usize].value_bytes(&o))
        .collect();
    assert_eq!(r.value_bytes(&apart).unwrap(), want, "{what}");

    for i in 0..60 {
        let q = query(&mut rng, w, 3);
        let (got, _) = r.search_counted(&q, &SearchLimits::default()).unwrap();
        assert_eq!(got, brute(&q, model), "{what}: query {i}: {q:?}");
    }
}

#[test]
fn the_merge_equals_the_model_and_the_part_written_from_its_rows() {
    for (seed, split) in [
        (1u64, Split::Random),
        (2, Split::Random),
        (3, Split::Runs),
        (4, Split::FirstBare),
        (5, Split::Random),
        (6, Split::Runs),
    ] {
        let k = 2 + seed as usize % 5;
        let (w, model, parts) = case(seed, 700, k, split);
        let tmp = tempfile::tempdir().unwrap();
        let readers = write_inputs(tmp.path(), &parts);
        let what = format!("seed {seed}, {k} inputs");

        let (meta, stats, out) = merged(&readers, tmp.path(), 50, merge_options(64 << 10));
        assert_holds(&out, &model, &w, seed, &what);
        assert_eq!((meta.rows, stats.rows_in, stats.rows_out), (700, 700, 700));
        assert_eq!(stats.inputs, k);
        assert_eq!(stats.duplicates_dropped, 0);
        assert_eq!((meta.level, meta.kind), (1, nwdb_core::PartKind::Logs));
        let (first, last) = (model[0].time_ns, model.last().unwrap().time_ns);
        assert_eq!((meta.min_start_ns, meta.max_end_ns), (first, last));
        assert_eq!(
            (meta.window_start_ns, meta.window_ns),
            (WINDOW_START, WINDOW_NS)
        );

        // The part written directly from the rows is the same through the
        // reader, and the shared texts are stored once.
        let (direct_meta, direct) = write_part(
            tmp.path(),
            60,
            &model,
            100,
            WriterOptions {
                row_group_rows: GROUP_ROWS,
                ..options()
            },
        );
        assert_eq!(read_all(&out), read_all(&direct), "{what}");
        assert_eq!(meta.traces, direct_meta.traces, "{what}");
        let sum: u64 = readers
            .iter()
            .map(|r| r.piece_store().totals().pieces)
            .sum();
        if split != Split::Runs {
            assert!(
                meta.payload.pieces < sum,
                "{what}: {} of {sum}",
                meta.payload.pieces
            );
        }
        assert_eq!(stats.payload_in.pieces, sum);
        assert_eq!(stats.payload_out, meta.payload);
        // Only the output and the temporary names the test made are there.
        assert!(!entries(tmp.path()).iter().any(|n| n.ends_with(".tmp")));
    }
}

#[test]
fn a_tiny_chunk_gives_the_same_content_as_the_default() {
    let (w, model, parts) = case(11, 500, 4, Split::Random);
    let tmp = tempfile::tempdir().unwrap();
    let readers = write_inputs(tmp.path(), &parts);
    let (_, _, tiny) = merged(&readers, tmp.path(), 50, merge_options(1));
    let (_, _, plain) = merged(
        &readers,
        tmp.path(),
        51,
        MergeOptions {
            chunk_bytes: nwdb_segment::DEFAULT_MERGE_CHUNK_BYTES,
            ..merge_options(1)
        },
    );
    assert_holds(&tiny, &model, &w, 11, "tiny chunk");
    assert_holds(&plain, &model, &w, 11, "default chunk");
    assert_eq!(tiny.meta().payload.pieces, plain.meta().payload.pieces);
}

#[test]
fn merging_the_merged_part_again_gives_what_merging_all_at_once_gives() {
    let (w, model, parts) = case(21, 600, 3, Split::Random);
    let tmp = tempfile::tempdir().unwrap();
    let readers = write_inputs(tmp.path(), &parts);
    let (_, _, ab) = merged(&readers[..2], tmp.path(), 10, merge_options(32 << 10));
    let (_, _, twice) = merged(
        &[ab, write_part(tmp.path(), 4, &parts[2], 50, options()).1],
        tmp.path(),
        11,
        merge_options(32 << 10),
    );
    let (_, _, once) = merged(&readers, tmp.path(), 12, merge_options(32 << 10));
    assert_holds(&twice, &model, &w, 21, "twice");
    assert_holds(&once, &model, &w, 21, "once");
    assert_eq!(read_all(&twice), read_all(&once));
    assert_eq!(twice.meta().traces, once.meta().traces);
}

#[test]
fn a_single_input_is_reproduced() {
    let (w, model, parts) = case(31, 300, 1, Split::Random);
    let tmp = tempfile::tempdir().unwrap();
    let readers = write_inputs(tmp.path(), &parts);
    let (_, _, out) = merged(&readers, tmp.path(), 5, merge_options(1 << 20));
    assert_holds(&out, &model, &w, 31, "one input");
}

#[test]
fn two_inputs_with_a_row_of_the_same_key_fail_and_leave_nothing() {
    let (_, model, _) = case(41, 60, 2, Split::Runs);
    let tmp = tempfile::tempdir().unwrap();
    let a = write_part(tmp.path(), 1, &model[..40], 10, options()).1;
    let b = write_part(tmp.path(), 2, &model[30..], 10, options()).1;
    let before = entries(tmp.path());
    for chunk in [1, 1 << 20] {
        let err = merge(&[&a, &b], tmp.path(), 3, merge_options(chunk)).unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
        assert_eq!(entries(tmp.path()), before);
    }
}

#[test]
fn what_would_leave_text_out_of_the_index_or_the_window_is_refused_before_writing() {
    let (_, _, parts) = case(51, 300, 2, Split::Random);
    let tmp = tempfile::tempdir().unwrap();
    let readers = write_inputs(tmp.path(), &parts);
    let before = entries(tmp.path());
    let sum: usize = readers
        .iter()
        .map(|r| r.piece_store().totals().pieces as usize)
        .sum();
    assert!(sum > 10);

    let mut options = merge_options(1 << 20);
    options.writer.max_pieces = sum - 1;
    let err = merge(&refs(&readers), tmp.path(), 3, options.clone()).unwrap_err();
    assert!(
        matches!(&err, Error::InvalidArgument(m) if m.contains("pieces")),
        "{err}"
    );
    assert_eq!(entries(tmp.path()), before);
    options.writer.max_pieces = sum;
    merge(&refs(&readers), tmp.path(), 3, options).unwrap();
    std::fs::remove_dir_all(part_dir(tmp.path(), 3)).unwrap();

    // An input must lie inside the output's window.
    for (start, len) in [
        (WINDOW_START + 1, WINDOW_NS),
        (WINDOW_START, WINDOW_NS - 1),
        (WINDOW_START - WINDOW_NS, WINDOW_NS),
    ] {
        let err = merge_log_parts(
            &refs(&readers),
            tmp.path(),
            3,
            start,
            len,
            merge_options(1 << 20),
        )
        .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidArgument(m) if m.contains("window")),
            "{err}"
        );
        assert_eq!(entries(tmp.path()), before);
    }
    // A larger window holds them and is recorded.
    let (meta, _) = merge_log_parts(
        &refs(&readers),
        tmp.path(),
        3,
        WINDOW_START - WINDOW_NS,
        3 * WINDOW_NS,
        merge_options(1 << 20),
    )
    .unwrap();
    assert_eq!(
        (meta.window_start_ns, meta.window_ns),
        (WINDOW_START - WINDOW_NS, 3 * WINDOW_NS)
    );

    // Bad arguments.
    let none: [&LogPartReader; 0] = [];
    for (inputs, options) in [
        (&none[..], merge_options(1)),
        (&refs(&readers)[..], merge_options(0)),
    ] {
        let err = merge(inputs, tmp.path(), 4, options).unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    }
    assert!(!part_dir(tmp.path(), 4).exists());
}

/// Sets the flag when the first piece of the output is stored.
struct StopAtFirstPiece(Arc<AtomicBool>);

impl PieceObserver for StopAtFirstPiece {
    fn piece_stored(&self, _: u32, _: &[u8]) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[test]
fn a_stopped_merge_is_unavailable_and_leaves_nothing() {
    let (_, _, parts) = case(61, 300, 3, Split::Random);
    let tmp = tempfile::tempdir().unwrap();
    let readers = write_inputs(tmp.path(), &parts);
    let before = entries(tmp.path());

    // Before it starts, though the first input is damaged: the flag is read
    // before any input is verified.
    {
        use std::os::unix::fs::FileExt;
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(part_dir(tmp.path(), 1).join(LOGS_FILE))
            .unwrap();
        f.write_all_at(&[0x55], 0).unwrap();
    }
    let mut options = merge_options(1);
    options.stop = Some(Arc::new(AtomicBool::new(true)));
    let err = merge(&refs(&readers), tmp.path(), 9, options).unwrap_err();
    assert!(
        matches!(&err, Error::Unavailable(m) if m == "the merge was stopped"),
        "{err}"
    );
    assert_eq!(entries(tmp.path()), before);

    // In the middle: one row to a run, and the flag set by the first piece.
    let tmp = tempfile::tempdir().unwrap();
    let readers = write_inputs(tmp.path(), &parts);
    let before = entries(tmp.path());
    let stop = Arc::new(AtomicBool::new(false));
    let mut options = merge_options(1);
    options.writer.piece_observer = Some(Arc::new(StopAtFirstPiece(stop.clone())));
    options.stop = Some(stop);
    let err = merge(&refs(&readers), tmp.path(), 9, options).unwrap_err();
    assert!(
        matches!(&err, Error::Unavailable(m) if m == "the merge was stopped"),
        "{err}"
    );
    assert_eq!(entries(tmp.path()), before);
    for r in &readers {
        r.verify().unwrap();
    }
}

fn snapshot(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    entries(dir)
        .into_iter()
        .map(|n| {
            let bytes = std::fs::read(dir.join(&n)).unwrap();
            (n, bytes)
        })
        .collect()
}

/// Flips one bit of `path` in place, so that readers that have it open see
/// the damage.
fn flip_in_place(path: &Path, at: u64) {
    use std::os::unix::fs::FileExt;
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut b = [0u8; 1];
    f.read_exact_at(&mut b, at).unwrap();
    b[0] ^= 0x10;
    f.write_all_at(&b, at).unwrap();
}

#[test]
fn damage_to_an_input_is_corrupt_naming_it_and_leaves_nothing() {
    let (_, _, parts) = case(71, 400, 3, Split::Random);
    for victim in 0..parts.len() {
        for file in [LOGS_FILE, PIECES_BLK, LOG_INDEX_FILE] {
            for place in [0.0, 0.5, 1.0] {
                let tmp = tempfile::tempdir().unwrap();
                let readers = write_inputs(tmp.path(), &parts);
                let dir = part_dir(tmp.path(), victim as u64 + 1);
                let len = std::fs::metadata(dir.join(file)).unwrap().len();
                // Of `logs.idx` the blocks: the footer and the table are read
                // when the part is opened.
                let area = if file == LOG_INDEX_FILE {
                    let bytes = std::fs::read(dir.join(file)).unwrap();
                    let blocks = u64::from_le_bytes(
                        bytes[bytes.len() - 156 + 56..][..8].try_into().unwrap(),
                    );
                    len - 156 - 36 * blocks
                } else {
                    len
                };
                assert!(area > 0);
                let at = ((area - 1) as f64 * place) as u64;
                flip_in_place(&dir.join(file), at);

                let before = entries(tmp.path());
                let inputs_before: Vec<_> = (1..=parts.len() as u64)
                    .map(|i| snapshot(&part_dir(tmp.path(), i)))
                    .collect();
                let err = merge(&refs(&readers), tmp.path(), 60, merge_options(5_000)).unwrap_err();
                let Error::Corrupt(m) = err else {
                    panic!("{file} at {at}/{len}: expected Corrupt, got {err:?}");
                };
                assert!(
                    m.contains(&format!("merge input {victim}")) && m.contains(file),
                    "{file} at {at}/{len}: {m}"
                );
                assert!(!part_dir(tmp.path(), 60).exists());
                assert_eq!(entries(tmp.path()), before);
                let inputs_after: Vec<_> = (1..=parts.len() as u64)
                    .map(|i| snapshot(&part_dir(tmp.path(), i)))
                    .collect();
                assert_eq!(inputs_before, inputs_after, "the inputs were changed");
            }
        }
    }
}

#[test]
fn the_cases_hold_what_they_say() {
    let (_, model, parts) = case(1, 700, 4, Split::Random);
    assert!(parts.iter().all(|p| !p.is_empty()));
    let mut keys: Vec<_> = model.iter().map(Rec::key).collect();
    keys.dedup();
    assert_eq!(keys.len(), model.len());
    let equal_time = model
        .windows(2)
        .filter(|w| w[0].time_ns == w[1].time_ns)
        .count();
    assert!(equal_time > 20, "{equal_time}");
    let (_, _, bare) = case(4, 700, 3, Split::FirstBare);
    assert!(
        bare[0]
            .iter()
            .all(|m| m.body.is_none() && m.trace.is_none())
    );
}
