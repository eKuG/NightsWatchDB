//! Merging several log parts into one: a k-way merge of their rows on
//! `(time_ns, arrival, seq)`. Rows are read in stored form, in runs sized so
//! that all inputs together hold about `chunk_bytes`; the pieces they refer to
//! are carried into the output's piece store and their ropes translated, as
//! the merge of span parts does it (`carry.rs`).

use super::writer::row_cap;
use super::{LOGS_FILE, LogPartReader, LogPartWriter};
use crate::carry::{self, Carrier};
use crate::merge::{MergeOptions, MergeStats};
use arrow_array::RecordBatch;
use nwdb_core::{BatchLimits, Error, LogBatchBuilder, LogColumns, PartMeta, PayloadTotals, Result};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::path::Path;
use std::sync::atomic::Ordering;

/// The output goes to the writer in batches of at most this many rows, and at
/// most the chunk size in bytes (between 1 MiB and this many).
const OUTPUT_BATCH_ROWS: usize = 8_192;
const OUTPUT_BATCH_MAX_BYTES: usize = 16 << 20;

fn named(inputs: &[&LogPartReader], i: usize, e: Error) -> Error {
    carry::named(inputs[i].dir(), i, e)
}

/// Merges `inputs` into one new log part, `<parts_dir>/<part_id>`.
///
/// The output is the part that writing every row of every input at once would
/// give: rows in increasing order of `(time_ns, arrival, seq)`, and the trace
/// index, text index and piece store of any log part. Every value reads back
/// byte for byte as the input returns it. Text is not rebuilt: a rope keeps
/// its checksum and has its piece references translated, each piece is copied
/// from an input's store at most once, and text that several inputs hold is
/// stored once as far as the output's dedup window reaches.
///
/// A merge never de-duplicates, drops or moves a row across windows:
/// `(arrival, seq)` is unique by construction, so two rows with the same key
/// are an error, which the writer refuses ([`Error::InvalidArgument`]) and
/// nothing is written. The window of every input must lie inside
/// `window_start_ns + window_ns`, so every row does.
///
/// Memory: about [`MergeOptions::chunk_bytes`] of stored rows in all, the
/// output batch, 4 bytes per piece of every input for the translation tables,
/// and what the log part writer holds. It does not grow with the size of the
/// inputs. `MergeStats::duplicates_dropped` is always 0, and
/// `MergeStats::traces_stitched` is not computed and is 0.
///
/// The inputs are never modified. Any error removes the temporary directory
/// and leaves nothing behind (after [`Error::Fatal`] the part may exist, as for
/// [`LogPartWriter::finish`]). Damage found in an input is [`Error::Corrupt`]
/// naming the input by its position and directory. The stop flag of
/// `options` is checked before each input is verified and before each run is
/// read; when it is set the merge returns [`Error::Unavailable`] and may be
/// run again.
///
/// Fails with [`Error::InvalidArgument`], before anything is written, if
/// `inputs` is empty or has more than 65,535 parts, `chunk_bytes` is 0, an
/// input's window is not inside the output's, the inputs' rows add up to more
/// than a log part holds, or their pieces add up to more than
/// `options.writer.max_pieces` (the sum is an upper bound of the output's
/// pieces, and a part past the ceiling would leave text out of the text
/// index).
pub fn merge_log_parts(
    inputs: &[&LogPartReader],
    parts_dir: &Path,
    part_id: u64,
    window_start_ns: i64,
    window_ns: i64,
    options: MergeOptions,
) -> Result<(PartMeta, MergeStats)> {
    if inputs.is_empty() {
        return Err(Error::invalid_argument("a merge needs at least one input"));
    }
    if inputs.len() > usize::from(u16::MAX) {
        return Err(Error::invalid_argument(
            "a merge takes at most 65535 inputs",
        ));
    }
    if options.chunk_bytes == 0 {
        return Err(Error::invalid_argument(
            "chunk_bytes must be greater than 0",
        ));
    }
    let window_end = window_start_ns.saturating_add(window_ns);
    for input in inputs {
        let m = input.meta();
        if m.window_start_ns < window_start_ns
            || m.window_start_ns.saturating_add(m.window_ns) > window_end
        {
            return Err(Error::invalid_argument(format!(
                "part {} is of window {} + {}, not inside {window_start_ns} + {window_ns}",
                m.part_id, m.window_start_ns, m.window_ns
            )));
        }
    }
    let rows_in: u64 = inputs.iter().map(|r| r.row_count()).sum();
    if rows_in > row_cap() {
        return Err(Error::invalid_argument(format!(
            "the inputs hold {rows_in} rows together, more than the {} a log part may hold",
            row_cap()
        )));
    }
    let pieces: u64 = inputs.iter().map(|r| r.piece_store().totals().pieces).sum();
    if pieces > options.writer.max_pieces as u64 {
        return Err(Error::invalid_argument(format!(
            "the inputs hold {pieces} pieces together, more than the {} a part may hold; \
             merging them would leave text out of the text index",
            options.writer.max_pieces
        )));
    }
    let stopped = || {
        options
            .stop
            .as_ref()
            .is_some_and(|s| s.load(Ordering::Relaxed))
    };
    if options.verify_inputs {
        for (i, input) in inputs.iter().enumerate() {
            // Verifying one input cannot be interrupted, so look before each.
            if stopped() {
                return Err(Error::unavailable("the merge was stopped"));
            }
            input.verify_files().map_err(|e| named(inputs, i, e))?;
        }
    }

    let writer = LogPartWriter::create(
        parts_dir,
        part_id,
        window_start_ns,
        window_ns,
        options.writer,
    )?;
    let k = inputs.len();
    let mut merger = Merger {
        inputs,
        writer,
        carrier: Carrier::new(inputs.iter().map(|r| (r.piece_store(), r.dir())), LOGS_FILE),
        builder: LogBatchBuilder::new(BatchLimits {
            max_rows: OUTPUT_BATCH_ROWS,
            max_bytes: options.chunk_bytes.clamp(1 << 20, OUTPUT_BATCH_MAX_BYTES),
        }),
        ropes: [Vec::new(), Vec::new()],
        run_bytes: (options.chunk_bytes / k).max(1) as u64,
        batches: vec![Vec::new(); k],
        sources: vec![Vec::new(); k],
        pos: vec![(0, 0); k],
        next_row: vec![0; k],
        next_source: 0,
    };
    loop {
        let mut live = false;
        for i in 0..k {
            if merger.pos[i].0 < merger.batches[i].len() {
                live = true;
            } else if merger.next_row[i] < inputs[i].row_count() {
                if stopped() {
                    return Err(Error::unavailable("the merge was stopped"));
                }
                merger.load_run(i)?;
                live = true;
            }
        }
        if !live {
            break;
        }
        merger.round()?;
    }
    if !merger.builder.is_empty() {
        let batch = merger.builder.finish();
        merger.writer.write_stored(&batch)?;
    }
    let meta = merger.writer.finish(options.level)?;

    let mut payload_in = PayloadTotals::default();
    for input in inputs {
        let t = input.piece_store().totals();
        payload_in.pieces += t.pieces;
        payload_in.logical_bytes += t.logical_bytes;
        payload_in.unique_bytes += t.unique_bytes;
        payload_in.stored_bytes += t.stored_bytes;
    }
    let stats = MergeStats {
        inputs: k,
        rows_in,
        rows_out: meta.rows,
        duplicates_dropped: 0,
        traces: meta.traces,
        traces_stitched: 0,
        payload_in,
        payload_out: meta.payload,
    };
    Ok((meta, stats))
}

struct Merger<'a> {
    inputs: &'a [&'a LogPartReader],
    writer: LogPartWriter,
    carrier: Carrier<'a>,
    builder: LogBatchBuilder,
    /// The translated `body` and `attrs` of the row in hand.
    ropes: [Vec<u8>; 2],
    /// About how many bytes of stored rows one input's run holds.
    run_bytes: u64,
    /// For each input, the batches of its current run, the number each was
    /// given for the builder's origin cache, and the position of the next row
    /// to merge (batch, row in batch). An input is read again only when all of
    /// its run has been merged.
    batches: Vec<Vec<RecordBatch>>,
    sources: Vec<Vec<usize>>,
    pos: Vec<(usize, usize)>,
    /// For each input, the next row of its table that no run has read.
    next_row: Vec<u64>,
    next_source: usize,
}

impl Merger<'_> {
    /// Reads the next run of input `i` and carries its pieces over.
    fn load_run(&mut self, i: usize) -> Result<()> {
        let input = self.inputs[i];
        let first = self.next_row[i];
        let left = input.row_count() - first;
        let count = (self.run_bytes / input.estimated_row_bytes(first)).clamp(1, left);
        let mut batches = input
            .read_rows_stored(first, count, None)
            .map_err(|e| named(self.inputs, i, e))?;
        batches.retain(|b| b.num_rows() > 0);
        if batches.iter().map(|b| b.num_rows() as u64).sum::<u64>() != count {
            return Err(named(
                self.inputs,
                i,
                Error::corrupt(format!("{LOGS_FILE}: fewer rows than the footer lists")),
            ));
        }
        let columns = batches
            .iter()
            .map(|b| {
                LogColumns::try_new(b)
                    .map_err(|e| named(self.inputs, i, Error::corrupt(format!("{LOGS_FILE}: {e}"))))
            })
            .collect::<Result<Vec<_>>>()?;
        let writer = &mut self.writer;
        self.carrier.carry_pieces(
            columns.iter().flat_map(|c| {
                (0..c.len()).map(move |r| {
                    let record = c.record(r);
                    (i as u16, [record.body, Some(record.attrs)])
                })
            }),
            |bytes| writer.intern_piece(bytes),
        )?;
        drop(columns);
        self.sources[i] = (self.next_source..self.next_source + batches.len()).collect();
        self.next_source += batches.len();
        self.batches[i] = batches;
        self.pos[i] = (0, 0);
        self.next_row[i] += count;
        Ok(())
    }

    /// Merges rows, smallest key first, until an input has used up its run
    /// and has more to read, or every run is used up.
    fn round(&mut self) -> Result<()> {
        let inputs = self.inputs;
        let columns = self
            .batches
            .iter()
            .enumerate()
            .map(|(i, batches)| {
                batches
                    .iter()
                    .map(|b| {
                        LogColumns::try_new(b).map_err(|e| {
                            named(inputs, i, Error::corrupt(format!("{LOGS_FILE}: {e}")))
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let mut heap = BinaryHeap::new();
        for (i, cols) in columns.iter().enumerate() {
            let (b, r) = self.pos[i];
            if let Some(c) = cols.get(b) {
                let rec = c.record(r);
                heap.push(Reverse(((rec.time_ns, rec.arrival, rec.seq), i)));
            }
        }
        while let Some(Reverse((_, i))) = heap.pop() {
            let (b, r) = self.pos[i];
            let c = &columns[i][b];
            let record = c.record(r);
            let writer = &mut self.writer;
            self.carrier.translate_ropes(
                i as u16,
                [record.body, Some(record.attrs)],
                &mut self.ropes,
                |bytes| writer.add_references(bytes),
            )?;
            self.builder.append_from_with_raw(
                c,
                self.sources[i][b],
                r,
                record.body.map(|_| &self.ropes[0][..]),
                &self.ropes[1],
            );
            if self.builder.is_full() {
                let batch = self.builder.finish();
                self.writer.write_stored(&batch)?;
            }
            let next = if r + 1 < c.len() {
                (b, r + 1)
            } else {
                (b + 1, 0)
            };
            self.pos[i] = next;
            if let Some(c) = columns[i].get(next.0) {
                let rec = c.record(next.1);
                heap.push(Reverse(((rec.time_ns, rec.arrival, rec.seq), i)));
            } else if self.next_row[i] < inputs[i].row_count() {
                break;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::writer::ROW_CAP;
    use super::*;
    use crate::writer::WriterOptions;
    use nwdb_core::{LogRecord, Origin, part_dir_name};

    fn part(dir: &Path, id: u64, rows: u64) -> LogPartReader {
        let mut w = LogPartWriter::create(dir, id, 0, 100, WriterOptions::default()).unwrap();
        let mut b = LogBatchBuilder::new(BatchLimits::DEFAULT);
        for i in 0..rows {
            b.append(
                &LogRecord {
                    time_ns: 5,
                    arrival: id * 100 + i,
                    ..LogRecord::default()
                },
                &Origin::default(),
            );
        }
        w.write(&b.finish()).unwrap();
        let meta = w.finish(0).unwrap();
        LogPartReader::open(dir.join(part_dir_name(id)), &meta).unwrap()
    }

    #[test]
    fn the_row_cap_is_refused_before_anything_is_written() {
        ROW_CAP.with(|c| c.set(10));
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = (part(tmp.path(), 1, 6), part(tmp.path(), 2, 6));
        let err =
            merge_log_parts(&[&a, &b], tmp.path(), 3, 0, 100, MergeOptions::default()).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidArgument(m) if m.contains("rows together")),
            "{err}"
        );
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 2);
        // Up to the cap is taken.
        let c = part(tmp.path(), 4, 4);
        let (meta, _) =
            merge_log_parts(&[&a, &c], tmp.path(), 5, 0, 100, MergeOptions::default()).unwrap();
        assert_eq!(meta.rows, 10);
        ROW_CAP.with(|c| c.set(super::super::MAX_LOG_PART_ROWS));
    }
}
