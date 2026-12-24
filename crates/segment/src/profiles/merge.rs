//! Merging several profile parts into one: a k-way merge of their samples in
//! sort order, joining their stacks and frames by id.
//!
//! Each input is read once, front to back, table by table. An input numbers
//! its stacks in the order its samples first use them and its frames in the
//! order its stacks do, so the next stack a sample can name that has not been
//! met is always the next row of the stack table, and the same holds for
//! frames. What is kept of a stack or frame once read is its number in the
//! output.

use super::reader::SampleArrays;
use super::{
    PROFILE_SAMPLES_FILE, PROFILE_STACKS_FILE, ProfilePartReader, ProfilePartWriter,
    ProfileSortKey, profile_frame_at,
};
use crate::carry;
use crate::merge::{MergeOptions, MergeStats};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use arrow_array::{RecordBatch, UInt32Array};
use arrow_select::take::take_record_batch;
use nwdb_core::{
    Error, MAX_PROFILE_PART_FRAMES, MAX_PROFILE_PART_SAMPLES, MAX_PROFILE_PART_STACKS, PartMeta,
    Result,
};
use std::path::Path;
use std::sync::atomic::Ordering;

/// The fewest bytes a row is taken to hold when a range is sized: Parquet
/// stores repeated values in a few bits, but in memory every column of a row
/// takes its width.
const SAMPLE_ROW_BYTES: u64 = 192;
const STACK_ROW_BYTES: u64 = 64;
/// The most rows of one range.
const RANGE_ROWS: u64 = 8_192;

/// A front-to-back read of one table of one input.
struct Cursor<'a> {
    /// The frames, decoded a few rows at a time.
    frames: Option<Box<dyn Iterator<Item = Result<RecordBatch>> + 'a>>,
    table: usize,
    least_row_bytes: u64,
    next_row: u64,
    batch: Option<RecordBatch>,
    queued: std::vec::IntoIter<RecordBatch>,
    at: usize,
}

impl<'a> Cursor<'a> {
    fn new(table: usize, least_row_bytes: u64) -> Self {
        Self {
            frames: None,
            table,
            least_row_bytes,
            next_row: 0,
            batch: None,
            queued: Vec::new().into_iter(),
            at: 0,
        }
    }

    /// Moves to the next row and returns its batch and position in it, `None`
    /// at the end of the table. `fresh` is told of every batch taken up.
    fn next(
        &mut self,
        reader: &'a ProfilePartReader,
        run_bytes: u64,
        stopped: &dyn Fn() -> bool,
        fresh: &mut dyn FnMut(&RecordBatch) -> Result<()>,
    ) -> Result<Option<(&RecordBatch, usize)>> {
        while self.batch.as_ref().is_none_or(|b| self.at >= b.num_rows()) {
            self.batch = None;
            if let Some(b) = self.queued.next() {
                fresh(&b)?;
                self.batch = Some(b);
                self.at = 0;
                continue;
            }
            let total = [
                reader.sample_count(),
                reader.stack_count(),
                reader.frame_count(),
            ][self.table];
            if self.next_row >= total {
                return Ok(None);
            }
            if stopped() {
                return Err(Error::unavailable("the merge was stopped"));
            }
            if self.table == 2 {
                // A row can be far larger than the file says, so the rows
                // are not asked for by an estimate of their bytes.
                let slices = self
                    .frames
                    .get_or_insert_with(|| Box::new(reader.all_frames()));
                let Some(b) = slices.next().transpose()? else {
                    return Ok(None);
                };
                self.next_row += b.num_rows() as u64;
                self.queued = vec![b].into_iter();
                continue;
            }
            let est = reader
                .estimated_row_bytes(self.table, self.next_row)
                .max(self.least_row_bytes);
            let n = (run_bytes / est)
                .clamp(1, RANGE_ROWS)
                .min(total - self.next_row);
            let batches = if self.table == 0 {
                reader.samples(self.next_row, n, None)?
            } else {
                let first = u32::try_from(self.next_row).map_err(Error::other)?;
                let rows: Vec<u32> = (first..first + n as u32).collect();
                reader.stacks(&rows, None)?
            };
            // A batch the Parquet reader returns holds buffers sized for its
            // own batch size, so each is copied to exact size.
            let mut exact = Vec::with_capacity(batches.len());
            for b in batches {
                let all = UInt32Array::from_iter_values(0..b.num_rows() as u32);
                exact.push(take_record_batch(&b, &all)?);
            }
            self.next_row += n;
            self.queued = exact.into_iter();
        }
        let at = self.at;
        self.at += 1;
        Ok(self.batch.as_ref().map(|b| (b, at)))
    }
}

struct Input<'a> {
    reader: &'a ProfilePartReader,
    index: usize,
    samples: Cursor<'a>,
    /// The typed columns of the batch of samples in hand, and the row in it
    /// that goes out next. `None` when the samples have ended.
    head: Option<(SampleArrays, usize)>,
    stacks: Cursor<'a>,
    frames: Cursor<'a>,
    /// The output row of each input stack and frame met so far.
    stack_map: Vec<u32>,
    frame_map: Vec<u32>,
}

impl Input<'_> {
    fn named(&self, e: Error) -> Error {
        carry::named(self.reader.dir(), self.index, e)
    }

    fn damaged(&self, file: &str, what: &str) -> Error {
        self.named(Error::corrupt_in(file, what))
    }

    /// Takes the next sample row as the head.
    fn advance(&mut self, run_bytes: u64, stopped: &dyn Fn() -> bool) -> Result<()> {
        let mut fresh = None;
        let next = self
            .samples
            .next(self.reader, run_bytes, stopped, &mut |b| {
                fresh = Some(SampleArrays::new(b)?);
                Ok(())
            });
        let at = next
            .map(|n| n.map(|(_, at)| at))
            .map_err(|e| carry::named(self.reader.dir(), self.index, e))?;
        self.head = at.and_then(|at| {
            fresh
                .take()
                .or_else(|| self.head.take().map(|h| h.0))
                .map(|arrays| (arrays, at))
        });
        Ok(())
    }

    /// The output row of input stack `stack`, which the sample in hand names.
    fn stack(
        &mut self,
        stack: u32,
        writer: &mut ProfilePartWriter,
        run_bytes: u64,
        stopped: &dyn Fn() -> bool,
    ) -> Result<u32> {
        let stack = stack as usize;
        if let Some(&out) = self.stack_map.get(stack) {
            return Ok(out);
        }
        if stack != self.stack_map.len() {
            return Err(self.damaged(PROFILE_SAMPLES_FILE, "stacks are not in order of first use"));
        }
        let reader = self.reader;
        let row = self
            .stacks
            .next(reader, run_bytes, stopped, &mut |_| Ok(()))
            .map_err(|e| carry::named(reader.dir(), self.index, e))?;
        let Some((batch, at)) = row else {
            return Err(self.damaged(PROFILE_SAMPLES_FILE, "a stack number past the stacks"));
        };
        let id: [u8; 16] = batch
            .column(0)
            .as_fixed_size_binary()
            .value(at)
            .try_into()
            .map_err(Error::other)?;
        let list = batch.column(1).as_list::<i32>().value(at);
        let mut members = Vec::with_capacity(list.len());
        for &frame in list.as_primitive::<UInt32Type>().values() {
            let frame = frame as usize;
            if frame == self.frame_map.len() {
                let row = self
                    .frames
                    .next(reader, run_bytes, stopped, &mut |_| Ok(()))
                    .map_err(|e| carry::named(reader.dir(), self.index, e))?;
                let Some((batch, at)) = row else {
                    return Err(self.damaged(PROFILE_STACKS_FILE, "a frame number past the frames"));
                };
                let id = batch
                    .column(0)
                    .as_fixed_size_binary()
                    .value(at)
                    .try_into()
                    .map_err(Error::other)?;
                let out = writer.intern_frame(id, &profile_frame_at(batch, at))?;
                self.frame_map.push(out);
            }
            let out = self.frame_map.get(frame).ok_or_else(|| {
                self.damaged(PROFILE_STACKS_FILE, "frames are not in order of first use")
            })?;
            members.push(*out);
        }
        let out = writer.intern_stack(id, &members)?;
        self.stack_map.push(out);
        Ok(out)
    }
}

/// Merges `inputs` into one new profile part, `<parts_dir>/<part_id>`.
///
/// The output holds exactly the samples of the inputs (none is de-duplicated),
/// in the order of [`ProfileSortKey`]; samples with equal keys come in the
/// order of the inputs, then of their rows. Each sample resolves to the same
/// stack and frames as before: stacks are joined by `stack_id` and frames by
/// `frame_id`, numbered again in the order of first use, and the directory is
/// built anew. Of a frame that several inputs hold, the fields outside its
/// identity are those of the copy met first. `MergeStats::traces` is the
/// number of stacks of the output.
///
/// Memory: for each input one range of rows of each table, of about
/// `chunk_bytes` divided by the number of inputs (at most 8,192 rows; a row
/// larger than that is a range alone), except that the frames of an input are
/// held 64 rows at a time, whatever their size; and 4 bytes for each of its stacks and
/// frames; and what [`ProfilePartWriter`] holds, which includes about 50 bytes
/// for each distinct stack and frame of the output. At the caps of 4,000,000
/// stacks and 4,000,000 frames the join is at most about 200 MB for the stacks
/// and as much for the frames, and the maps 4 bytes for each row of an input.
///
/// The inputs are never modified. Any error removes the temporary directory
/// and leaves nothing behind (after [`Error::Fatal`] the part may exist, as
/// for [`ProfilePartWriter::finish`]). Damage found in an input is
/// [`Error::Corrupt`] naming the input by its position and directory. The stop
/// flag of `options` is checked before each input is verified and before each
/// range is read; when it is set the merge returns [`Error::Unavailable`].
///
/// Fails with [`Error::InvalidArgument`] if `inputs` is empty or has more than
/// 65,535 parts, `chunk_bytes` is 0, an input's window is not inside the
/// output's, or the output would pass a cap: the samples are counted before
/// anything is written, the distinct stacks and frames as they are joined.
pub fn merge_profile_parts(
    inputs: &[&ProfilePartReader],
    parts_dir: &Path,
    part_id: u64,
    window_start_ns: i64,
    window_ns: i64,
    options: MergeOptions,
) -> Result<(PartMeta, MergeStats)> {
    merge_profile_parts_capped(
        inputs,
        parts_dir,
        part_id,
        window_start_ns,
        window_ns,
        options,
        (
            MAX_PROFILE_PART_SAMPLES,
            MAX_PROFILE_PART_STACKS,
            MAX_PROFILE_PART_FRAMES,
        ),
    )
}

/// [`merge_profile_parts`] with lower caps (samples, stacks, frames), for
/// tests.
#[doc(hidden)]
pub fn merge_profile_parts_capped(
    inputs: &[&ProfilePartReader],
    parts_dir: &Path,
    part_id: u64,
    window_start_ns: i64,
    window_ns: i64,
    options: MergeOptions,
    (max_samples, max_stacks, max_frames): (u64, u64, u64),
) -> Result<(PartMeta, MergeStats)> {
    if inputs.is_empty() || inputs.len() > usize::from(u16::MAX) {
        return Err(Error::invalid_argument("a merge takes 1 to 65535 inputs"));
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
    let rows_in: u64 = inputs.iter().map(|r| r.sample_count()).sum();
    if rows_in > max_samples {
        return Err(Error::invalid_argument(format!(
            "a profile part holds at most {max_samples} samples: the inputs have {rows_in}"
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
            input
                .verify()
                .map_err(|e| carry::named(input.dir(), i, e))?;
        }
    }

    let mut writer = ProfilePartWriter::create(
        parts_dir,
        part_id,
        window_start_ns,
        window_ns,
        options.writer,
    )?;
    writer.set_caps(max_samples, max_stacks, max_frames);
    let run_bytes = (options.chunk_bytes / inputs.len()) as u64;
    let mut ins: Vec<Input> = inputs
        .iter()
        .enumerate()
        .map(|(index, &reader)| Input {
            reader,
            index,
            samples: Cursor::new(0, SAMPLE_ROW_BYTES),
            head: None,
            stacks: Cursor::new(1, STACK_ROW_BYTES),
            frames: Cursor::new(2, 0),
            stack_map: Vec::new(),
            frame_map: Vec::new(),
        })
        .collect();
    for input in &mut ins {
        input.advance(run_bytes, &stopped)?;
    }
    loop {
        // A plain scan over the inputs for the smallest key, the first input
        // winning a tie; a merge has a handful of inputs.
        let mut best: Option<(ProfileSortKey<'_>, usize, u32)> = None;
        for (i, input) in ins.iter().enumerate() {
            let Some((arrays, row)) = &input.head else {
                continue;
            };
            let key = arrays.sample(*row).map_err(|e| input.named(e))?.key;
            if best.is_none_or(|(k, ..)| key < k) {
                best = Some((key, i, arrays.stack(*row)));
            }
        }
        let Some((_, i, stack)) = best else { break };
        let input = &mut ins[i];
        let out = input.stack(stack, &mut writer, run_bytes, &stopped)?;
        if let Some((arrays, row)) = &input.head {
            let sample = arrays.sample(*row).map_err(|e| input.named(e))?;
            // The writer refuses only a key that goes back or leaves the
            // window, which says the input is damaged; the caps were looked
            // at before.
            writer.push(&sample, out).map_err(|e| match e {
                Error::InvalidArgument(why) => input.damaged(PROFILE_SAMPLES_FILE, &why),
                e => e,
            })?;
        }
        input.advance(run_bytes, &stopped)?;
    }
    let meta = writer.finish(options.level)?;
    let stats = MergeStats {
        inputs: inputs.len(),
        rows_in,
        rows_out: meta.rows,
        traces: meta.traces,
        ..MergeStats::default()
    };
    Ok((meta, stats))
}
