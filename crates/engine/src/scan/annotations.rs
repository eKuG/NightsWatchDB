//! The scan of annotations.

use std::borrow::Borrow;
use std::sync::Arc;

use arrow_array::builder::{FixedSizeBinaryBuilder, Float64Builder, StringBuilder};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt64Array};
use nwdb_core::{BatchLimits, Result, annotation_schema, col};
use nwdb_segment::{Annotation, AnnotationCursor, AnnotationReader};

use super::{ScanLimits, column_positions};
use crate::engine::LiveAnnotationPart;
use crate::query::Snapshot;

/// What the scan counts for each annotation part it reads: its cursor holds
/// one compressed block (at most 64 KiB) and one decompressed block (at most
/// 32 KiB), and the part's next record is held beside them. Rounded up.
const CURSOR_BYTES: usize = 128 * 1024;

/// Bytes of an entry of the buffer's order: a record number and a position.
const ORDER_ENTRY_BYTES: usize = size_of::<(u32, u32)>();

impl Snapshot {
    /// Every annotation the snapshot shows, as batches of the columns
    /// `columns`.
    ///
    /// **Visibility.** The rows are the winners of [`annotations`](Self::annotations)
    /// for every trace, field for field: of the records with one identity
    /// (trace, span or none, name, source) the one with the largest `arrival`
    /// wins, whether it is in an annotation part, in the buffer being flushed
    /// or in the active buffer, and a winning delete leaves no row. Deletes are
    /// never returned. The scan reads every annotation part and the buffers
    /// once, where `annotations` reads the parts of the windows that hold the
    /// trace; the two agree because a record is stored only in a window that
    /// holds its trace, and the parts of a window leave together with its
    /// spans.
    ///
    /// **No time range.** There is no range parameter, and no part is skipped
    /// by its time bounds. A part's bounds hold the `time_ns` of its records,
    /// but a record is replaced or deleted by a newer record whatever its
    /// `time_ns`, and the newer one can sit in a part whose bounds are outside
    /// any range that holds the older: skipping that part would show the older
    /// record again. The caller filters on `time_ns`.
    ///
    /// **Columns.** Names from [`annotation_schema`], in the order wanted;
    /// each batch has exactly these columns, in this order, with the types and
    /// nullability of the schema. An unknown or repeated name is
    /// [`Error::InvalidArgument`]. An empty list is allowed: the batches have
    /// no column and the right number of rows.
    ///
    /// **Order and size.** Rows come in identity order (trace id, span id with
    /// none first, name, source). A batch holds at most the rows of the
    /// engine's `batch_limits`, and at most the bytes of `name`, `source`,
    /// `label` and `comment` of `batch_limits`; one annotation, which is under
    /// 5 KiB, is a batch alone if it is larger than the byte bound.
    ///
    /// **Memory.** The scan merges the parts and the buffers by identity, so
    /// it holds, besides the batch it is producing, one block of each
    /// annotation part (counted as 128 KiB per part) and 8 bytes for each
    /// buffered annotation (the order of the buffer; the records themselves
    /// stay where the snapshot has them). That is what is charged to
    /// `limits.state_bytes`: over it is [`Error::InvalidArgument`] when the
    /// scan starts, never growth.
    ///
    /// **Limits.** `limits.stop` is checked before every batch and before
    /// every record read, so a scan that skips many deletes still stops; a
    /// stopped scan returns [`Error::Unavailable`] once and then ends. After
    /// any error the iterator ends.
    ///
    /// The iterator does synchronous file IO and is meant to be driven from a
    /// blocking thread; it needs no async runtime. It owns the snapshot.
    ///
    /// [`Error::InvalidArgument`]: nwdb_core::Error::InvalidArgument
    /// [`Error::Unavailable`]: nwdb_core::Error::Unavailable
    pub fn scan_annotations(
        self,
        columns: &[&str],
        limits: ScanLimits,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send + 'static> {
        let schema = annotation_schema();
        let positions = column_positions(columns, |n| schema.index_of(n).ok())?;
        let buffers: Vec<Arc<Vec<Annotation>>> = self
            .vis
            .ann_frozen
            .iter()
            .flat_map(|f| f.iter())
            .chain(self.vis.ann_active.iter())
            .cloned()
            .collect();
        Ok(AnnotationScan {
            batch_limits: self.limits,
            parts: self.vis.ann_parts.clone(),
            positions,
            limits,
            merge: None,
            buffers,
            held: None,
            done: false,
        })
    }
}

/// Keeps a live part, and with it its reader, alive for a cursor.
struct Held(Arc<LiveAnnotationPart>);

impl Borrow<AnnotationReader> for Held {
    fn borrow(&self) -> &AnnotationReader {
        &self.0.reader
    }
}

/// The merge of all the parts and the buffers: per identity the record with
/// the largest `arrival`, deletes included, in identity order. The inputs are
/// the cursors of the parts in part order, then the buffers as one more. Of
/// equal arrivals the earlier input wins, as in [`nwdb_segment::Latest`].
struct Merge {
    cursors: Vec<AnnotationCursor<'static>>,
    /// The next record of each cursor.
    heads: Vec<Option<Annotation>>,
    buffers: Vec<Arc<Vec<Annotation>>>,
    /// The buffered records, one per identity (the largest `arrival`), in
    /// identity order: a record is `buffers[.0][.1]`.
    order: Vec<(u32, u32)>,
    next_buffered: usize,
    /// Scratch: the inputs whose head has the identity being taken.
    same: Vec<usize>,
}

impl Merge {
    /// The head of input `i`; the last input is the buffers.
    fn head(&self, i: usize) -> Option<&Annotation> {
        if i < self.cursors.len() {
            self.heads[i].as_ref()
        } else {
            self.order
                .get(self.next_buffered)
                .map(|&(b, r)| &self.buffers[b as usize][r as usize])
        }
    }

    fn refill(&mut self, i: usize, limits: &ScanLimits) -> Result<()> {
        limits.check_stop()?;
        if i < self.cursors.len() {
            self.heads[i] = self.cursors[i].next()?;
        } else {
            self.next_buffered += 1;
        }
        Ok(())
    }

    /// The next winner, deletes included.
    fn next(&mut self, limits: &ScanLimits) -> Result<Option<Annotation>> {
        let inputs = self.cursors.len() + 1;
        let mut min: Option<usize> = None;
        for i in 0..inputs {
            let Some(h) = self.head(i) else { continue };
            if min.is_none_or(|m| h.identity_cmp(self.head(m).expect("set")).is_lt()) {
                min = Some(i);
            }
        }
        let Some(min) = min else { return Ok(None) };
        let mut winner = min;
        self.same.clear();
        for i in min..inputs {
            let Some(h) = self.head(i) else { continue };
            if h.identity_cmp(self.head(min).expect("set")).is_eq() {
                let beats = h.arrival > self.head(winner).expect("set").arrival;
                self.same.push(i);
                if beats {
                    winner = i;
                }
            }
        }
        let out = if winner < self.cursors.len() {
            self.heads[winner].take().expect("set")
        } else {
            self.head(winner).expect("set").clone()
        };
        for k in 0..self.same.len() {
            let i = self.same[k];
            self.refill(i, limits)?;
        }
        Ok(Some(out))
    }
}

struct AnnotationScan {
    batch_limits: BatchLimits,
    parts: Arc<Vec<Arc<LiveAnnotationPart>>>,
    /// Where each asked column is in the full schema.
    positions: Vec<usize>,
    limits: ScanLimits,
    /// Built, and the first records read, when the first batch is asked for.
    merge: Option<Merge>,
    buffers: Vec<Arc<Vec<Annotation>>>,
    /// A winner that did not fit the batch being made, for the next one.
    held: Option<Annotation>,
    done: bool,
}

/// Bytes of the values of `a` that count against a batch's byte bound.
fn value_bytes(a: &Annotation) -> u64 {
    (a.name.len()
        + a.source.len()
        + a.label.as_ref().map_or(0, String::len)
        + a.comment.as_ref().map_or(0, String::len)) as u64
}

impl AnnotationScan {
    /// Charges the state, opens the cursors and reads each one's first record.
    fn start(&mut self) -> Result<()> {
        let buffered: usize = self.buffers.iter().map(|b| b.len()).sum();
        self.limits
            .check_state(self.parts.len() * CURSOR_BYTES + buffered * ORDER_ENTRY_BYTES)?;
        let mut order: Vec<(u32, u32)> = Vec::with_capacity(buffered);
        for (b, records) in self.buffers.iter().enumerate() {
            order.extend((0..records.len()).map(|r| (b as u32, r as u32)));
        }
        let at = |&(b, r): &(u32, u32)| &self.buffers[b as usize][r as usize];
        order.sort_by(|x, y| {
            at(x)
                .identity_cmp(at(y))
                .then(at(x).arrival.cmp(&at(y).arrival))
        });
        // One record per identity: the last of each run, the largest arrival.
        let mut reduced: Vec<(u32, u32)> = Vec::with_capacity(order.len());
        for r in order {
            match reduced.last_mut() {
                Some(last) if at(last).identity_cmp(at(&r)).is_eq() => *last = r,
                _ => reduced.push(r),
            }
        }
        let cursors: Vec<AnnotationCursor<'static>> = self
            .parts
            .iter()
            .map(|p| AnnotationReader::cursor_held(Held(p.clone()), None))
            .collect();
        let mut merge = Merge {
            heads: vec![None; cursors.len()],
            cursors,
            buffers: std::mem::take(&mut self.buffers),
            order: reduced,
            next_buffered: 0,
            same: Vec::new(),
        };
        for i in 0..merge.cursors.len() {
            merge.refill(i, &self.limits)?;
        }
        self.merge = Some(merge);
        Ok(())
    }

    /// The next batch of winners that are not deletes, or `None` at the end.
    fn batch(&mut self) -> Result<Option<RecordBatch>> {
        self.limits.check_stop()?;
        if self.merge.is_none() {
            self.start()?;
        }
        let merge = self.merge.as_mut().expect("started");
        let mut rows: Vec<Annotation> = Vec::new();
        let mut bytes = 0u64;
        loop {
            let a = match self.held.take() {
                Some(a) => a,
                None => match merge.next(&self.limits)? {
                    Some(a) if a.delete => continue,
                    Some(a) => a,
                    None => break,
                },
            };
            let w = value_bytes(&a);
            if !rows.is_empty()
                && (rows.len() >= self.batch_limits.max_rows
                    || bytes.saturating_add(w) > self.batch_limits.max_bytes as u64)
            {
                self.held = Some(a);
                break;
            }
            bytes = bytes.saturating_add(w);
            rows.push(a);
        }
        if rows.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.build(&rows)?))
    }

    fn build(&self, rows: &[Annotation]) -> Result<RecordBatch> {
        if self.positions.is_empty() {
            let one: ArrayRef = Arc::new(UInt64Array::from(vec![0u64; rows.len()]));
            return Ok(RecordBatch::try_from_iter([("rows", one)])?.project(&[])?);
        }
        let schema = Arc::new(annotation_schema().project(&self.positions)?);
        let columns: Vec<ArrayRef> = self.positions.iter().map(|&p| column(p, rows)).collect();
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

/// The column at position `at` of [`annotation_schema`] for `rows`.
fn column(at: usize, rows: &[Annotation]) -> ArrayRef {
    let strings = |f: fn(&Annotation) -> Option<&str>| -> ArrayRef {
        let mut b = StringBuilder::new();
        for a in rows {
            b.append_option(f(a));
        }
        Arc::new(b.finish())
    };
    match annotation_schema().field(at).name().as_str() {
        col::TRACE_ID => {
            let mut b = FixedSizeBinaryBuilder::new(16);
            for a in rows {
                b.append_value(a.trace_id.0).expect("16 bytes");
            }
            Arc::new(b.finish())
        }
        col::SPAN_ID => {
            let mut b = FixedSizeBinaryBuilder::new(8);
            for a in rows {
                match a.span_id {
                    Some(s) => b.append_value(s.0).expect("8 bytes"),
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        col::NAME => strings(|a| Some(a.name.as_str())),
        col::SOURCE => strings(|a| Some(a.source.as_str())),
        col::TIME_NS => Arc::new(Int64Array::from_iter_values(rows.iter().map(|a| a.time_ns))),
        col::VALUE => {
            let mut b = Float64Builder::new();
            for a in rows {
                b.append_option(a.value);
            }
            Arc::new(b.finish())
        }
        col::LABEL => strings(|a| a.label.as_deref()),
        col::COMMENT => strings(|a| a.comment.as_deref()),
        col::ARRIVAL => Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|a| a.arrival),
        )),
        other => unreachable!("column {other} is not in the annotation schema"),
    }
}

impl Iterator for AnnotationScan {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.batch() {
            Ok(Some(b)) => Some(Ok(b)),
            Ok(None) => {
                self.done = true;
                None
            }
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
        }
    }
}
