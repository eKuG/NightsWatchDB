//! Merging several metric parts into one: a k-way merge of their series on
//! `(name, kind, temporality, monotonic, unit, series_id)`, and for a series
//! that several inputs hold, a k-way merge of their points on `time_ns`.
//!
//! Each input is read once, front to back, in ranges of its two tables whose
//! size follows `chunk_bytes` divided by the number of inputs, in bytes as the
//! rows already read from that input measured in memory (never fewer than a
//! fixed minimum per row): its series rows in order, and its points in order,
//! which is the order of its series rows. The first range of a table, and of
//! each stream of points, is a small probe, sized by the row group's average
//! row if that is smaller; no range of points crosses the end of its stream.
//! No series is ever looked up on its own.

use super::{MetricPartReader, MetricPartWriter, POINTS_FILE, SERIES_FILE, SeriesRow};
use crate::carry;
use crate::merge::{MergeOptions, MergeStats};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt8Type, UInt64Type};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use nwdb_core::{Error, Origin, PartMeta, Result, col, points_schema};
use std::path::Path;
use std::sync::atomic::Ordering;

/// The fewest bytes a series row is taken to hold when a range is sized, and
/// the same for a point: Parquet stores a column of nearly equal values in a
/// few bits, but in memory every column of a row takes its width.
const SERIES_ROW_BYTES: u64 = 256;
const POINT_ROW_BYTES: u64 = 64;
/// The most rows of the first range of a table, or of a stream of points: its
/// rows are not known to be like the average of their row group until read.
const PROBE_ROWS: u64 = 16;
/// Points go to the writer in batches of about this many rows ...
const OUTPUT_BATCH_ROWS: usize = 8_192;
/// ... and in batches of at most this many runs of points: where inputs
/// alternate point by point a run is one row, and a slice of a batch costs
/// kilobytes of its own, and of about `chunk_bytes` by the size of the rows.
const OUTPUT_BATCH_RUNS: usize = 64;

/// What orders series: the identity of the stream, then the id.
type Key<'a> = (&'a [u8], u8, u8, bool, &'a [u8], &'a [u8]);

fn column<'a>(b: &'a RecordBatch, name: &str) -> &'a ArrayRef {
    b.column_by_name(name)
        .expect("the schema was checked at open")
}

fn bad_key() -> Error {
    Error::corrupt("series.parquet: a dictionary key is null or outside its dictionary")
}

fn dict_str<'a>(b: &'a RecordBatch, name: &str, row: usize) -> Result<Option<&'a str>> {
    let d = column(b, name).as_dictionary::<Int32Type>();
    let values = d.values().as_string::<i32>();
    match d.key(row) {
        None if d.is_null(row) => Ok(None),
        Some(k) if k < values.len() => Ok(Some(values.value(k))),
        _ => Err(bad_key()),
    }
}

fn dict_bin<'a>(b: &'a RecordBatch, name: &str, row: usize) -> Result<Option<&'a [u8]>> {
    let d = column(b, name).as_dictionary::<Int32Type>();
    let values = d.values().as_binary::<i64>();
    match d.key(row) {
        None if d.is_null(row) => Ok(None),
        Some(k) if k < values.len() => Ok(Some(values.value(k))),
        _ => Err(bad_key()),
    }
}

fn required<T>(v: Option<T>) -> Result<T> {
    v.ok_or_else(bad_key)
}

/// The bytes the batches hold in memory.
fn memory(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .map(|b| b.get_array_memory_size() as u64)
        .sum()
}

/// One input: where its front-to-back read of each table has got to.
struct Input<'a> {
    reader: &'a MetricPartReader,
    index: usize,
    /// Bytes of one range of `series.parquet` and of `points.parquet`.
    run_bytes: u64,
    /// Bytes of a point of the range of points in hand, as measured when it
    /// was read.
    point_row_bytes: u64,
    /// Bytes of a series row of the last range of series rows, as measured; 0
    /// before the first.
    series_row_bytes: u64,
    /// The stream the points being read belong to (see `find_stream_end`),
    /// where it ends in the rows of the points table as far as the series
    /// rows read show it, and the bytes and rows read of it so far.
    stream: Vec<u8>,
    stream_end: u64,
    stream_bytes: u64,
    stream_rows: u64,
    /// The batches of the current range of series rows, and the series in
    /// hand (batch, row). The batch is past the end when a range is used up.
    series: Vec<RecordBatch>,
    series_at: (usize, usize),
    next_series_row: u64,
    /// The same for points.
    points: Vec<RecordBatch>,
    points_at: (usize, usize),
    next_point_row: u64,
    /// Points that the series taken so far own, and the points of the series in
    /// hand that have not been merged yet.
    claimed: u64,
    left: u64,
}

impl<'a> Input<'a> {
    fn new(reader: &'a MetricPartReader, index: usize, run_bytes: usize) -> Self {
        Self {
            reader,
            index,
            run_bytes: run_bytes as u64,
            point_row_bytes: POINT_ROW_BYTES,
            series_row_bytes: 0,
            stream: Vec::new(),
            stream_end: 0,
            stream_bytes: 0,
            stream_rows: 0,
            series: Vec::new(),
            series_at: (0, 0),
            next_series_row: 0,
            points: Vec::new(),
            points_at: (0, 0),
            next_point_row: 0,
            claimed: 0,
            left: 0,
        }
    }

    fn named(&self, e: Error) -> Error {
        carry::named(self.reader.dir(), self.index, e)
    }

    fn damaged(&self, what: impl std::fmt::Display) -> Error {
        self.named(Error::corrupt(what))
    }

    /// Reads rows of a table as one range, drops empty batches and checks that
    /// the rows asked for came back. A batch the Parquet reader returns holds
    /// buffers sized for its own batch size, nearly a megabyte for a few rows,
    /// so each is copied to exact size: what an input keeps between ranges is
    /// then its rows and no more.
    fn read(
        &self,
        table: &str,
        read: impl FnOnce() -> Result<Vec<RecordBatch>>,
        count: u64,
    ) -> Result<Vec<RecordBatch>> {
        let mut batches = read().map_err(|e| self.named(e))?;
        batches.retain(|b| b.num_rows() > 0);
        for b in &mut batches {
            *b = take_record_batch(b, &UInt32Array::from_iter_values(0..b.num_rows() as u32))?;
        }
        if batches.iter().map(|b| b.num_rows() as u64).sum::<u64>() != count {
            return Err(self.damaged(format!("{table}: fewer rows than the footer lists")));
        }
        Ok(batches)
    }

    /// Makes sure a series is in hand, reading the next range if the last one
    /// is used up. False when the input has no more series.
    fn fill_series(&mut self, stopped: &dyn Fn() -> bool) -> Result<bool> {
        if self.series_at.0 < self.series.len() {
            return Ok(true);
        }
        let total = self.reader.meta().traces;
        if self.next_series_row >= total {
            return Ok(false);
        }
        if stopped() {
            return Err(Error::unavailable("the merge was stopped"));
        }
        let at = self.next_series_row;
        let n = if self.series_row_bytes == 0 {
            let est = self
                .reader
                .estimated_series_row_bytes(at)
                .max(SERIES_ROW_BYTES);
            (self.run_bytes / est).min(PROBE_ROWS)
        } else {
            self.run_bytes / self.series_row_bytes.max(SERIES_ROW_BYTES)
        }
        .clamp(1, total - at);
        self.series = Vec::new();
        self.series = self.read(
            SERIES_FILE,
            || self.reader.series_rows(self.next_series_row, n, None),
            n,
        )?;
        self.series_row_bytes = memory(&self.series).div_ceil(n).max(1);
        self.series_at = (0, 0);
        self.next_series_row += n;
        Ok(true)
    }

    fn has_series(&self) -> bool {
        self.series_at.0 < self.series.len()
    }

    fn key(&self) -> Result<Key<'_>> {
        self.key_at(self.series_at)
    }

    fn key_at(&self, at: (usize, usize)) -> Result<Key<'_>> {
        let (b, r) = (&self.series[at.0], at.1);
        let key = || -> Result<Key<'_>> {
            Ok((
                required(dict_str(b, col::NAME, r)?)?.as_bytes(),
                column(b, col::KIND).as_primitive::<UInt8Type>().value(r),
                column(b, col::TEMPORALITY)
                    .as_primitive::<UInt8Type>()
                    .value(r),
                column(b, col::MONOTONIC).as_boolean().value(r),
                required(dict_str(b, col::UNIT, r)?)?.as_bytes(),
                column(b, col::SERIES_ID).as_fixed_size_binary().value(r),
            ))
        };
        key().map_err(|e| self.named(e))
    }

    /// Hands the series in hand to `writer`.
    fn write_series(&self, writer: &mut MetricPartWriter) -> Result<()> {
        let (b, r) = (&self.series[self.series_at.0], self.series_at.1);
        let mut row = || -> Result<()> {
            let metadata = column(b, col::METADATA).as_binary::<i64>();
            let id: [u8; 16] = column(b, col::SERIES_ID)
                .as_fixed_size_binary()
                .value(r)
                .try_into()
                .map_err(|_| Error::corrupt("series.parquet: a series_id is not 16 bytes"))?;
            writer.series(&SeriesRow {
                name: required(dict_str(b, col::NAME, r)?)?,
                kind: column(b, col::KIND).as_primitive::<UInt8Type>().value(r),
                temporality: column(b, col::TEMPORALITY)
                    .as_primitive::<UInt8Type>()
                    .value(r),
                monotonic: column(b, col::MONOTONIC).as_boolean().value(r),
                unit: required(dict_str(b, col::UNIT, r)?)?,
                series_id: id,
                description: dict_str(b, col::DESCRIPTION, r)?,
                metadata: metadata.is_valid(r).then(|| metadata.value(r)),
                origin: Origin {
                    resource: dict_bin(b, col::RESOURCE, r)?,
                    service_name: dict_str(b, col::SERVICE_NAME, r)?,
                    resource_schema_url: dict_str(b, col::RESOURCE_SCHEMA_URL, r)?,
                    scope: dict_bin(b, col::SCOPE, r)?,
                    scope_name: dict_str(b, col::SCOPE_NAME, r)?,
                    scope_version: dict_str(b, col::SCOPE_VERSION, r)?,
                    scope_schema_url: dict_str(b, col::SCOPE_SCHEMA_URL, r)?,
                },
                attrs: column(b, col::ATTRS).as_binary::<i64>().value(r),
            })
        };
        row().map_err(|e| self.named(e))
    }

    /// Takes the points of the series in hand as the ones to merge next, after
    /// checking that they are where its row says.
    fn begin_points(&mut self) -> Result<()> {
        let (b, r) = (&self.series[self.series_at.0], self.series_at.1);
        let first = column(b, col::FIRST_POINT)
            .as_primitive::<UInt64Type>()
            .value(r);
        let n = column(b, col::POINTS).as_primitive::<UInt64Type>().value(r);
        let end = self.claimed.checked_add(n);
        if first != self.claimed || n == 0 || end.is_none_or(|e| e > self.reader.meta().rows) {
            return Err(
                self.damaged("series.parquet: first_point or points do not follow the rows before")
            );
        }
        self.left = n;
        self.claimed += n;
        Ok(())
    }

    /// Moves to the next series.
    fn end_series(&mut self) {
        let (b, r) = self.series_at;
        self.series_at = if r + 1 < self.series[b].num_rows() {
            (b, r + 1)
        } else {
            (b + 1, 0)
        };
    }

    fn times(&self) -> &Int64Array {
        // time_ns is the first column of the points table.
        self.points[self.points_at.0]
            .column(0)
            .as_primitive::<Int64Type>()
    }

    /// The time of the next point of the series in hand, reading the next
    /// range of points if the last one is used up.
    fn time(&mut self, stopped: &dyn Fn() -> bool) -> Result<i64> {
        if self.points_at.0 >= self.points.len() {
            let total = self.reader.meta().rows;
            if self.next_point_row >= total {
                return Err(self.damaged("points.parquet: fewer points than the series rows list"));
            }
            if stopped() {
                return Err(Error::unavailable("the merge was stopped"));
            }
            let at = self.next_point_row;
            if at >= self.stream_end {
                self.find_stream_end()?;
            }
            let n = match self.stream_bytes.checked_div(self.stream_rows) {
                Some(row_bytes) => self.run_bytes / row_bytes.max(POINT_ROW_BYTES),
                None => {
                    let est = self
                        .reader
                        .estimated_point_row_bytes(at)
                        .max(POINT_ROW_BYTES);
                    (self.run_bytes / est).min(PROBE_ROWS)
                }
            }
            .clamp(1, self.stream_end.min(total).saturating_sub(at).max(1));
            // The range used up is not held while the next is read.
            self.points = Vec::new();
            self.points = self.read(
                POINTS_FILE,
                || self.reader.point_rows(self.next_point_row, n, None),
                n,
            )?;
            let bytes = memory(&self.points);
            self.stream_bytes += bytes;
            self.stream_rows += n;
            self.point_row_bytes = bytes.div_ceil(n).max(1);
            self.points_at = (0, 0);
            self.next_point_row += n;
        }
        Ok(self.times().value(self.points_at.1))
    }

    /// Finds where the stream of the series in hand ends in the points table,
    /// as far as the series rows in hand show it (a stream that goes on in
    /// the next range of series rows is cut there, which costs one more range
    /// and no more), and starts counting a new stream if it is not the one
    /// the points read so far belong to.
    fn find_stream_end(&mut self) -> Result<()> {
        let identity = |k: &Key| {
            let mut id = (k.0.len() as u32).to_le_bytes().to_vec();
            id.extend_from_slice(k.0);
            id.extend_from_slice(&[k.1, k.2, u8::from(k.3)]);
            id.extend_from_slice(k.4);
            id
        };
        let id = identity(&self.key()?);
        let mut end = self.claimed;
        let (mut b, mut r) = self.series_at;
        r += 1;
        'rows: while b < self.series.len() {
            while r < self.series[b].num_rows() {
                if identity(&self.key_at((b, r))?) != id {
                    break 'rows;
                }
                end = end.saturating_add(
                    column(&self.series[b], col::POINTS)
                        .as_primitive::<UInt64Type>()
                        .value(r),
                );
                r += 1;
            }
            (b, r) = (b + 1, 0);
        }
        if id != self.stream {
            self.stream = id;
            self.stream_bytes = 0;
            self.stream_rows = 0;
        }
        self.stream_end = end;
        Ok(())
    }

    /// How many points from the next one on, in the batch in hand, come before
    /// `other` (the smallest `(time, input)` of the other inputs) and so can
    /// go out together. At least 1.
    fn run(&self, other: Option<(i64, usize)>) -> Result<usize> {
        let times = self.times();
        let at = self.points_at.1;
        let most = (self.left as usize).min(times.len() - at);
        let mut n = 1;
        while n < most {
            let t = times.value(at + n);
            if t <= times.value(at + n - 1) {
                return Err(self.damaged("points.parquet: times do not increase within a series"));
            }
            if other.is_some_and(|o| (t, self.index) >= o) {
                break;
            }
            n += 1;
        }
        Ok(n)
    }

    /// Passes `n` points of the batch in hand.
    fn skip(&mut self, n: usize) {
        self.left -= n as u64;
        let (b, r) = self.points_at;
        self.points_at = if r + n < self.points[b].num_rows() {
            (b, r + n)
        } else {
            (b + 1, 0)
        };
    }
}

fn flush(writer: &mut MetricPartWriter, pending: &mut Vec<RecordBatch>) -> Result<()> {
    match pending.len() {
        0 => {}
        1 => writer.points(&pending[0])?,
        _ => writer.points(&concat_batches(&points_schema(), pending.iter())?)?,
    }
    pending.clear();
    Ok(())
}

/// Merges `inputs` into one new metric part, `<parts_dir>/<part_id>`.
///
/// `inputs` are the parts of one window, earliest first. The output is the part
/// a flush would write if it received every point of every input at once:
///
/// - Series are in the order a part needs: `(name, kind, temporality,
///   monotonic, unit, series_id)`. A series that several inputs hold is one
///   series, whose `description`, `metadata`, origin and `attrs` are those of
///   the first input that has it.
/// - The points of a series are in increasing order of `time_ns`. Two points
///   with the same series and the same `time_ns` are one point: the one of the
///   earliest input is kept and the others are counted in
///   [`MergeStats::duplicates_dropped`]. `MergeStats::traces` is the number of
///   series of the output.
/// - Every value reads back as the input returns it.
///
/// Memory: one range of series rows and one of points for each input, each of
/// about `chunk_bytes` divided by the number of inputs (the rows of a range
/// are that many bytes as the rows read before it from the same table, or the
/// same stream of points, took in memory, and at least 256 for a series row
/// and 64 for a point; the first range of a table or of a stream is at most
/// 16 rows, and no range of points goes past the end of its stream), the
/// points waiting to go to the writer (at most 8,192 rows, 64 runs or about
/// `chunk_bytes` as measured, besides the ranges they come from), and what the
/// part writer holds. It does not grow with the size of the inputs or of a
/// point, except that a point much larger than the ones before it in its
/// stream is read with its neighbours once, before the size adapts. A row
/// larger than a whole range is read alone, one row per range, so then a
/// range, and the output batch, is that row.
///
/// The inputs are never modified. Any error removes the temporary directory
/// and leaves nothing behind (after [`Error::Fatal`] the part may exist, as for
/// [`MetricPartWriter::finish`]). Damage found in an input is [`Error::Corrupt`]
/// naming the input by its position and directory. The stop flag of `options`
/// is checked before each input is verified and before each range is read; when
/// it is set the merge returns [`Error::Unavailable`] and may be run again.
///
/// Fails with [`Error::InvalidArgument`], before anything is written, if
/// `inputs` is empty or has more than 65,535 parts, `chunk_bytes` is 0, or an
/// input's window is not inside the output's.
pub fn merge_metric_parts(
    inputs: &[&MetricPartReader],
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

    let mut writer = MetricPartWriter::create(
        parts_dir,
        part_id,
        window_start_ns,
        window_ns,
        options.writer,
    )?;
    let run_bytes = options.chunk_bytes / inputs.len();
    let mut ins: Vec<Input> = inputs
        .iter()
        .enumerate()
        .map(|(i, r)| Input::new(r, i, run_bytes))
        .collect();
    let mut dropped = 0u64;
    let mut pending: Vec<RecordBatch> = Vec::new();
    let mut group: Vec<usize> = Vec::new();
    loop {
        let mut live = false;
        for input in ins.iter_mut() {
            live |= input.fill_series(&stopped)?;
        }
        if !live {
            break;
        }
        // A plain scan over the inputs for the smallest series, where a heap
        // would be O(log k): the inputs of a merge are a handful.
        group.clear();
        let mut smallest: Option<Key> = None;
        for (i, input) in ins.iter().enumerate() {
            if !input.has_series() {
                continue;
            }
            let key = input.key()?;
            match smallest.map(|s| key.cmp(&s)) {
                Some(std::cmp::Ordering::Greater) => {}
                Some(std::cmp::Ordering::Equal) => group.push(i),
                _ => {
                    smallest = Some(key);
                    group.clear();
                    group.push(i);
                }
            }
        }
        ins[group[0]].write_series(&mut writer)?;
        for &i in &group {
            ins[i].begin_points()?;
        }

        let mut rows = 0;
        let mut bytes = 0u64;
        let mut last: Option<i64> = None;
        loop {
            // The smallest `(time, input)` among the points to come, and the
            // next smallest.
            let mut best: Option<(i64, usize)> = None;
            let mut second: Option<(i64, usize)> = None;
            for &i in &group {
                if ins[i].left == 0 {
                    continue;
                }
                let c = (ins[i].time(&stopped)?, i);
                if best.is_none_or(|b| c < b) {
                    second = best;
                    best = Some(c);
                } else if second.is_none_or(|s| c < s) {
                    second = Some(c);
                }
            }
            let Some((t, i)) = best else { break };
            if last.is_some_and(|l| l >= t) {
                return Err(ins[i].damaged("points.parquet: times do not increase within a series"));
            }
            let n = ins[i].run(second)?;
            let (b, r) = ins[i].points_at;
            pending.push(ins[i].points[b].slice(r, n));
            rows += n;
            bytes += n as u64 * ins[i].point_row_bytes;
            let end = ins[i].times().value(r + n - 1);
            last = Some(end);
            ins[i].skip(n);
            // Points of the other inputs at the same time are copies of the
            // one just taken.
            for &j in &group {
                if j != i && ins[j].left > 0 && ins[j].time(&stopped)? == end {
                    ins[j].skip(1);
                    dropped += 1;
                }
            }
            if rows >= OUTPUT_BATCH_ROWS
                || pending.len() >= OUTPUT_BATCH_RUNS
                || bytes >= options.chunk_bytes as u64
            {
                flush(&mut writer, &mut pending)?;
                rows = 0;
                bytes = 0;
            }
        }
        flush(&mut writer, &mut pending)?;
        for &i in &group {
            ins[i].end_series();
        }
    }
    for input in &ins {
        if input.claimed != input.reader.meta().rows {
            return Err(input.damaged("points.parquet: more points than the series rows list"));
        }
    }
    let meta = writer.finish(options.level)?;
    let stats = MergeStats {
        inputs: inputs.len(),
        rows_in: inputs.iter().map(|r| r.meta().rows).sum(),
        rows_out: meta.rows,
        duplicates_dropped: dropped,
        traces: meta.traces,
        ..MergeStats::default()
    };
    Ok((meta, stats))
}
