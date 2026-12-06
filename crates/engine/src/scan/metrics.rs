//! The scans of the metric tables: the points and the series.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, LargeBinaryArray, RecordBatch, RecordBatchOptions};
use nwdb_core::{
    METRIC_WINDOW_NS, MetricBatchBuilder, MetricColumns, MetricRecord, Origin, OriginKeys, Result,
    col, metric_schema, points_schema, series_schema, window_start,
};
use nwdb_segment::StreamEntry;

use super::{ScanLimits, column_positions};
use crate::metric_read::{
    BufKey, Cursor, Identity, Merge, PartInput, Proj, Step, WalkState, identity_of,
};
use crate::query::Snapshot;

impl Snapshot {
    /// Every point of the metric table, as batches of the columns `columns`.
    ///
    /// **Visibility.** A point is identified by its series and its time. Each
    /// point visible in the snapshot is returned exactly once, whether it is
    /// in a metric part, in the buffer being flushed or in the active buffer,
    /// and whatever flush, merge or retention pass runs meanwhile; of the
    /// copies of a point the first in snapshot order is the one returned (parts
    /// by part id, then the frozen buffer, then the active buffer, each in
    /// arrival order), the copy the product reads keep. Points flagged "no
    /// recorded value" are returned like any other, with their flags: unlike
    /// a query, a scan skips nothing.
    ///
    /// **Time range.** `from_ns..=to_ns` (both ends inclusive) is a hint on
    /// `time_ns`: every visible point in it is returned, and points outside it
    /// may be returned too, so the caller filters again. A window of two
    /// hours, a part's stream and a buffered point that the range cannot meet
    /// are not read. De-duplication stays exact: the copies of a point share
    /// its time, so a part that is left out holds no copy of a point that is
    /// returned. `i64::MIN..=i64::MAX` scans everything; `from_ns > to_ns` is
    /// nothing.
    ///
    /// **Columns.** The names of [`points_schema`] and `series_id`
    /// (`FixedSizeBinary(16)`, not null), which is the series of the point and
    /// joins it to [`scan_metric_series`](Self::scan_metric_series); in the
    /// order wanted, each once, with the types of the core schemas. An unknown
    /// or repeated name is [`Error::InvalidArgument`]. An empty list is
    /// allowed: the batches have no column and the right number of rows. A part's
    /// point columns are read only if one other than `time_ns` and `series_id`
    /// is asked for; then all of them are.
    ///
    /// **Order and size.** No order of rows is promised; the scan walks the
    /// windows in time order, each stream of a window one after the other and
    /// each series of a stream by time. A batch holds at most the rows and
    /// bytes of values of the engine's `batch_limits`; one point larger than
    /// the byte bound is a batch alone.
    ///
    /// **Limits.** `limits.stop` is checked before every batch is returned and
    /// before every point, series and window is read or passed, so a scan that
    /// skips a lot still stops; a stopped scan returns [`Error::Unavailable`]
    /// once and then ends. The state the scan holds besides the batch it is
    /// producing is charged to `limits.state_bytes`, else
    /// [`Error::InvalidArgument`]: 40 bytes for each buffered point whose time
    /// is in the range, 16 for each window of parts or of those points, the
    /// stream directory of the parts of the window being read (the entries of
    /// the streams that the range can meet, and their names) and the chunks of
    /// series rows and points read from those parts, 8,192 rows of each in
    /// all and one row of each per part where there are more parts than that,
    /// measured after each read of either, including the reads of points that
    /// are only passed on the way to the range. While the buffered keys are
    /// sorted, 4 bytes for each buffered row are held as well, and counted. So it is bounded by the buffer, the streams
    /// of one window and the number of parts, not by the points stored. After
    /// any error the iterator ends.
    ///
    /// The iterator does synchronous file IO and is meant to be driven from a
    /// blocking thread; it needs no async runtime. It owns the snapshot.
    ///
    /// [`Error::InvalidArgument`]: nwdb_core::Error::InvalidArgument
    /// [`Error::Unavailable`]: nwdb_core::Error::Unavailable
    pub fn scan_metric_points(
        self,
        from_ns: i64,
        to_ns: i64,
        columns: &[&str],
        limits: ScanLimits,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send + 'static> {
        let points = points_schema();
        let schema = metric_schema();
        let positions = column_positions(columns, |n| {
            (n == col::SERIES_ID || points.index_of(n).is_ok())
                .then(|| schema.index_of(n).ok())
                .flatten()
        })?;
        let mut builder = MetricBatchBuilder::new(self.limits);
        let origin = builder.intern_origin(&Origin::default());
        // A part's other point columns are read only if one is asked for.
        let proj = if columns
            .iter()
            .all(|&n| n == col::TIME_NS || n == col::SERIES_ID)
        {
            Proj::Time
        } else {
            Proj::All
        };
        Ok(PointScan {
            proj,
            snap: self,
            from_ns,
            to_ns,
            positions,
            limits,
            builder,
            origin,
            started: false,
            keys: Vec::new(),
            fixed: 0,
            clusters: Vec::new(),
            next_cluster: 0,
            key_at: 0,
            streams: Vec::new().into_iter(),
            window_bytes: 0,
            active: None,
            pending: None,
            done: from_ns > to_ns,
        })
    }

    /// Every series of the metric tables, as batches of the columns `columns`.
    ///
    /// **Visibility.** A series is identified by its stream (name, kind,
    /// temporality, monotonic flag and unit) and its `series_id`. Each series
    /// that has a point in the snapshot is returned exactly once, however many
    /// parts and buffers hold it. Its fields are those of the first input
    /// that holds it, in the earliest window that holds it, and inside that
    /// window in snapshot order: parts by part id, then the frozen buffer,
    /// then the active buffer; inside a buffer the fields are those of the
    /// series' earliest point (by time, then arrival). So they do not depend
    /// on part ids across windows or on whether the data sits in a buffer or a
    /// part, and do not change when a flush ends or parts are merged; only
    /// retention of the earliest window can change them. `description` and
    /// `metadata` are not part of the identity and may differ between parts;
    /// those of the first input are returned.
    ///
    /// **No time range.** A series has no time: it lives as long as a point
    /// of it does, in any window. A caller that wants the series of a range
    /// joins [`scan_metric_points`](Self::scan_metric_points) to this scan on
    /// `series_id`.
    ///
    /// **Columns.** The names of [`series_schema`] that describe a series:
    /// `name`, `kind`, `temporality`, `monotonic`, `unit`, `series_id`,
    /// `description`, `metadata`, the seven origin columns and `attrs`;
    /// in the order wanted, each once, with the types of the schema. `first_point`
    /// and `points` are left out, and named, they are unknown columns: they
    /// are positions inside one part, which mean nothing once the parts are
    /// merged. An unknown or repeated name is [`Error::InvalidArgument`]. An
    /// empty list is allowed: the batches have no column and the right number
    /// of rows.
    ///
    /// **Order and size.** Streams in stream order, then by series id; a batch
    /// holds at most the rows and bytes of values of the engine's
    /// `batch_limits`.
    ///
    /// **Limits.** As for [`scan_metric_points`](Self::scan_metric_points):
    /// `limits.stop` is checked before every batch and every series, and
    /// every few thousand buffered rows while the buffer is prepared. The
    /// state charged to `limits.state_bytes` is 40 bytes for each buffered
    /// point (the keys, which are kept until the series of the buffer are
    /// walked; 4 bytes more for each buffered row while they are sorted), the list of the streams (their names and 56 bytes each), and
    /// the chunks of series rows read from the parts of the stream being
    /// walked, all of its parts at once. The parts of a merge share 8,192
    /// series rows, so the chunk of each is that many over the number of parts,
    /// but at least one row: with more than 8,192 parts holding a stream the
    /// scan holds one row (and the read of it) for each part, which is charged
    /// as it is measured, after each read. The number of live parts is what
    /// the compaction policy keeps small, so this is the bound that grows with
    /// the data, not the series stored. After any error the iterator ends.
    ///
    /// The iterator does synchronous file IO and is meant to be driven from a
    /// blocking thread; it needs no async runtime. It owns the snapshot.
    ///
    /// [`Error::InvalidArgument`]: nwdb_core::Error::InvalidArgument
    /// [`Error::Unavailable`]: nwdb_core::Error::Unavailable
    pub fn scan_metric_series(
        self,
        columns: &[&str],
        limits: ScanLimits,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send + 'static> {
        let series = series_schema();
        let schema = metric_schema();
        let at = column_positions(columns, |n| {
            (n != col::FIRST_POINT && n != col::POINTS)
                .then(|| series.index_of(n).ok())
                .flatten()
        })?;
        let positions = columns
            .iter()
            .map(|n| {
                schema
                    .index_of(n)
                    .expect("a series column is a metric column")
            })
            .collect();
        let template = RecordBatch::new_empty(Arc::new(series.project(&at)?));
        let mut builder = MetricBatchBuilder::new(self.limits);
        let origin = builder.intern_origin(&Origin::default());
        Ok(SeriesScan {
            snap: self,
            positions,
            template,
            limits,
            builder,
            origin,
            started: false,
            keys: Vec::new(),
            fixed: 0,
            streams: Vec::new().into_iter(),
            active: None,
            pending: None,
            done: false,
        })
    }
}

/// Bytes charged for each key of a buffered point.
const KEY_BYTES: usize = size_of::<BufKey>();
/// Bytes charged for each window.
const WINDOW_BYTES: usize = size_of::<(i64, i64)>();

/// The identity of the stream of a buffered point.
fn ident<'a>(buf: &[MetricColumns<'a>], k: &BufKey) -> (&'a str, u8, u8, bool, &'a str) {
    let r = buf[k.batch as usize].record(k.row as usize);
    (r.name, r.kind, r.temporality, r.monotonic, r.unit)
}

/// Rows between two looks at the stop flag while the buffer is prepared.
const STOP_EVERY: usize = 4096;

/// The keys of the buffered points that `keep` accepts, in snapshot order.
/// The count is charged before the keys are made.
fn buffer_keys(
    buf: &[MetricColumns<'_>],
    limits: &ScanLimits,
    keep: &dyn Fn(i64) -> bool,
) -> Result<Vec<BufKey>> {
    let mut n = 0usize;
    for c in buf {
        for row in 0..c.len() {
            if row % STOP_EVERY == 0 {
                limits.check_stop()?;
            }
            n += usize::from(keep(c.record(row).time_ns));
        }
    }
    limits.check_state(n.saturating_mul(KEY_BYTES))?;
    let mut keys = Vec::with_capacity(n);
    for (batch, c) in buf.iter().enumerate() {
        for row in 0..c.len() {
            if row % STOP_EVERY == 0 {
                limits.check_stop()?;
            }
            let r = c.record(row);
            if keep(r.time_ns) {
                keys.push(BufKey {
                    window: window_start(r.time_ns, METRIC_WINDOW_NS),
                    series: r.series_id,
                    time_ns: r.time_ns,
                    batch: batch as u32,
                    row: row as u32,
                });
            }
        }
    }
    Ok(keys)
}

/// Sorts keys by window, stream, series, input, time, batch and row; with
/// `window_last` by stream, series, window, input, time, batch and row, so the
/// first key of a series is the one of its earliest window. The input
/// of a key is 0 for a batch before `first_active` and 1 from it on, so a
/// scan that passes the number of frozen batches puts the frozen buffer before
/// the active one; one that passes 0 has a single input. The stream of each key is read once and replaced by its
/// rank among the streams, so a comparison is made of integers. The ranks
/// are held, 4 bytes for each buffered row, only while the keys are sorted.
fn sort_keys(
    keys: &mut [BufKey],
    buf: &[MetricColumns<'_>],
    limits: &ScanLimits,
    first_active: usize,
    window_last: bool,
) -> Result<()> {
    let rows: usize = buf.iter().map(MetricColumns::len).sum();
    limits.check_state(
        keys.len()
            .saturating_mul(KEY_BYTES)
            .saturating_add(rows.saturating_mul(size_of::<u32>())),
    )?;
    limits.check_stop()?;
    let mut rank: Vec<Vec<u32>> = buf.iter().map(|c| vec![0; c.len()]).collect();
    let mut seen: HashMap<_, u32> = HashMap::new();
    for (i, k) in keys.iter().enumerate() {
        if i % STOP_EVERY == 0 {
            limits.check_stop()?;
        }
        let id = ident(buf, k);
        let next = seen.len() as u32;
        rank[k.batch as usize][k.row as usize] = *seen.entry(id).or_insert(next);
    }
    let mut ids: Vec<_> = seen.into_iter().collect();
    ids.sort_unstable();
    let mut place = vec![0u32; ids.len()];
    for (at, (_, first)) in ids.iter().enumerate() {
        place[*first as usize] = at as u32;
    }
    for k in keys.iter() {
        let r = &mut rank[k.batch as usize][k.row as usize];
        *r = place[*r as usize];
    }
    limits.check_stop()?;
    keys.sort_unstable_by_key(|k| {
        (
            if window_last { 0 } else { k.window },
            rank[k.batch as usize][k.row as usize],
            k.series,
            if window_last { k.window } else { 0 },
            k.batch as usize >= first_active,
            k.time_ns,
            k.batch,
            k.row,
        )
    });
    limits.check_stop()
}

/// The ranges of `keys` of one stream each (of one window and stream each
/// unless `across_windows`), in order. The keys must be sorted.
fn groups(
    keys: &[BufKey],
    buf: &[MetricColumns<'_>],
    across_windows: bool,
) -> Vec<(Identity, Range<usize>)> {
    let mut out = Vec::new();
    let mut start = 0;
    while start < keys.len() {
        let id = ident(buf, &keys[start]);
        let end = start
            + keys[start..]
                .iter()
                .take_while(|k| {
                    (across_windows || k.window == keys[start].window) && ident(buf, k) == id
                })
                .count();
        out.push((
            (id.0.to_string(), id.1, id.2, id.3, id.4.to_string()),
            start..end,
        ));
        start = end;
    }
    out
}

/// What the entry of a stream or a stream's name costs to hold.
fn identity_bytes(id: &Identity) -> usize {
    size_of::<Identity>() + id.0.len() + id.4.len()
}

/// Whether `[min, max]` meets `[from, to]`.
fn overlaps(min: i64, max: i64, from: i64, to: i64) -> bool {
    min <= to && max >= from
}

/// Whether the window `[start, start + ns)` holds a time in `[from, to]`.
fn window_overlaps(start: i64, ns: i64, from: i64, to: i64) -> bool {
    let start = i128::from(start);
    start <= i128::from(to) && start + i128::from(ns) > i128::from(from)
}

/// The stream being read, the inputs of its merge and where it is.
struct Active {
    identity: Identity,
    inputs: Vec<PartInput>,
    cursor: Cursor,
    /// The stream's keys in the scan's list.
    keys: Range<usize>,
    /// The walk of the series being read and its id.
    walk: Option<(WalkState, [u8; 16])>,
}

/// The entries of a stream in the parts of a window and its keys.
type Work = (Vec<(usize, StreamEntry)>, Range<usize>);

/// A stream to read: its identity, its entries in the parts of the window
/// (those whose times the range can meet) and its keys.
struct StreamWork {
    identity: Identity,
    entries: Vec<(usize, StreamEntry)>,
    keys: Range<usize>,
}

struct PointScan {
    snap: Snapshot,
    from_ns: i64,
    to_ns: i64,
    /// The point columns read from a part.
    proj: Proj,
    /// Where each asked column is in the metric schema.
    positions: Vec<usize>,
    limits: ScanLimits,
    builder: MetricBatchBuilder,
    origin: OriginKeys,
    started: bool,
    /// The keys of the buffered points in range, by cluster (the start of the
    /// cluster in `window`), stream, series, time, batch and row.
    keys: Vec<BufKey>,
    /// The bytes of `keys` and `clusters`.
    fixed: usize,
    /// The windows of parts and buffered points, joined where they overlap:
    /// start and end. The copies of a point are in one cluster.
    clusters: Vec<(i64, i64)>,
    next_cluster: usize,
    key_at: usize,
    streams: std::vec::IntoIter<StreamWork>,
    /// The bytes of the streams of the cluster being read.
    window_bytes: usize,
    active: Option<Active>,
    pending: Option<RecordBatch>,
    done: bool,
}

impl PointScan {
    /// Makes the keys and the clusters.
    fn start(&mut self) -> Result<()> {
        let buf = self.snap.metric_buffer()?;
        let (from, to) = (self.from_ns, self.to_ns);
        let mut keys = buffer_keys(&buf, &self.limits, &|t| from <= t && t <= to)?;
        keys.sort_unstable_by_key(|k| k.window);
        let parts = &self.snap.vis.metric_parts;
        let mut windows: Vec<(i64, i64)> = parts
            .iter()
            .map(|p| (p.meta.window_start_ns, p.meta.window_ns))
            .filter(|&(s, ns)| window_overlaps(s, ns, from, to))
            .collect();
        let mut last = None;
        for k in &keys {
            if last != Some(k.window) {
                last = Some(k.window);
                windows.push((k.window, METRIC_WINDOW_NS));
            }
        }
        self.limits.check_state(
            keys.len()
                .saturating_mul(KEY_BYTES)
                .saturating_add(windows.len().saturating_mul(WINDOW_BYTES)),
        )?;
        windows.sort_unstable();
        windows.dedup();
        for (start, ns) in windows {
            let end = start.saturating_add(ns);
            match self.clusters.last_mut() {
                Some(c) if start < c.1 => c.1 = c.1.max(end),
                _ => self.clusters.push((start, end)),
            }
        }
        let clusters = &self.clusters;
        for k in &mut keys {
            k.window = clusters[clusters.partition_point(|c| c.0 <= k.time_ns) - 1].0;
        }
        sort_keys(&mut keys, &buf, &self.limits, 0, false)?;
        self.fixed = keys.len() * KEY_BYTES + self.clusters.len() * WINDOW_BYTES;
        self.limits.check_state(self.fixed)?;
        self.keys = keys;
        self.started = true;
        Ok(())
    }

    /// Lists the streams of the next cluster: those of its parts' entries that
    /// the range can meet and those of its buffered points.
    fn open_cluster(&mut self) -> Result<()> {
        let (start, _) = self.clusters[self.next_cluster];
        self.next_cluster += 1;
        let (from, to) = (self.from_ns, self.to_ns);
        let clusters = &self.clusters;
        let cluster_of = |t: i64| clusters[clusters.partition_point(|c| c.0 <= t) - 1].0;
        let limits = &self.limits;
        let fixed = self.fixed;
        let mut found: BTreeMap<Identity, Work> = BTreeMap::new();
        let mut bytes = 0usize;
        for (i, p) in self.snap.vis.metric_parts.iter().enumerate() {
            let (s, ns) = (p.meta.window_start_ns, p.meta.window_ns);
            if !window_overlaps(s, ns, from, to) || cluster_of(s) != start {
                continue;
            }
            limits.check_stop()?;
            p.reader.streams(None, &mut |e| {
                limits.check_stop()?;
                if overlaps(e.min_time_ns, e.max_time_ns, from, to) {
                    let id = identity_of(&e);
                    bytes += size_of::<(usize, StreamEntry)>() + identity_bytes(&id);
                    limits.check_state(fixed + bytes)?;
                    found.entry(id).or_default().0.push((i, e));
                }
                Ok(true)
            })?;
        }
        let buf = self.snap.metric_buffer_after_check()?;
        let key_end = self.key_at
            + self.keys[self.key_at..]
                .iter()
                .take_while(|k| k.window == start)
                .count();
        for (id, r) in groups(&self.keys[self.key_at..key_end], &buf, false) {
            bytes += identity_bytes(&id);
            limits.check_state(fixed + bytes)?;
            found.entry(id).or_default().1 = self.key_at + r.start..self.key_at + r.end;
        }
        self.key_at = key_end;
        self.window_bytes = bytes;
        self.streams = found
            .into_iter()
            .map(|(identity, (entries, keys))| StreamWork {
                identity,
                entries,
                keys,
            })
            .collect::<Vec<_>>()
            .into_iter();
        Ok(())
    }

    /// Reads the active stream until a batch is full or the stream ends.
    fn run(&mut self) -> Result<()> {
        let Self {
            snap,
            from_ns,
            to_ns,
            proj,
            positions,
            limits,
            builder,
            origin,
            keys,
            fixed,
            window_bytes,
            active,
            pending,
            ..
        } = self;
        let a = active.as_mut().expect("a stream is active");
        let buf = snap.metric_buffer_after_check()?;
        let mut merge = Merge::new(
            std::mem::take(&mut a.inputs),
            &buf,
            &keys[a.keys.clone()],
            *proj,
        )
        .resume(std::mem::take(&mut a.cursor));
        loop {
            limits.check_stop()?;
            if a.walk.is_none() {
                let Some(id) = merge.next_series()? else {
                    *active = None;
                    return Ok(());
                };
                limits.check_state(*fixed + *window_bytes + merge.held_bytes())?;
                a.walk = Some((merge.walk_start(true)?, id));
            }
            let (walk, id) = a.walk.as_mut().expect("a series is being walked");
            let step = merge.walk_step(walk, *from_ns, *to_ns)?;
            if merge.take_read() {
                limits.check_state(*fixed + *window_bytes + merge.held_bytes())?;
            }
            match step {
                Step::Done => {
                    merge.skip();
                    a.walk = None;
                }
                Step::Skipped => {}
                Step::Point(part, pos) => {
                    // The columns of the series and the metric are not
                    // asked for; the buffer's rows have them, so they are
                    // cleared.
                    let r = MetricRecord {
                        name: "",
                        unit: "",
                        description: None,
                        metadata: None,
                        attrs: &[],
                        series_id: *id,
                        ..merge.record_at(part, pos)?
                    };
                    builder.append_record(&r, origin);
                    if merge.take_read() {
                        limits.check_state(*fixed + *window_bytes + merge.held_bytes())?;
                    }
                    if builder.is_full() {
                        limits.check_state(*fixed + *window_bytes + merge.held_bytes())?;
                        let batch = builder.finish().project(positions)?;
                        *origin = builder.intern_origin(&Origin::default());
                        *pending = Some(batch);
                        (a.inputs, a.cursor) = merge.suspend();
                        return Ok(());
                    }
                }
            }
        }
    }

    /// Moves forward until a batch is pending or nothing is left.
    fn fill(&mut self) -> Result<()> {
        if !self.started {
            self.start()?;
        }
        while self.pending.is_none() {
            self.limits.check_stop()?;
            if self.active.is_some() {
                self.run()?;
            } else if let Some(s) = self.streams.next() {
                let parts = &self.snap.vis.metric_parts;
                let inputs = s
                    .entries
                    .into_iter()
                    .map(|(i, e)| PartInput::new(Arc::clone(&parts[i]), e))
                    .collect();
                self.active = Some(Active {
                    identity: s.identity,
                    inputs,
                    cursor: Cursor::default(),
                    keys: s.keys,
                    walk: None,
                });
            } else if self.next_cluster < self.clusters.len() {
                self.open_cluster()?;
            } else {
                if !self.builder.is_empty() {
                    let batch = self.builder.finish().project(&self.positions)?;
                    self.pending = Some(batch);
                }
                return Ok(());
            }
        }
        Ok(())
    }
}

impl Iterator for PointScan {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        // A stop is seen even when a batch is already waiting.
        let step = self.limits.check_stop().and_then(|()| self.fill());
        match step {
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
            Ok(()) => {
                let next = self.pending.take();
                self.done = next.is_none();
                next.map(Ok)
            }
        }
    }
}

struct SeriesScan {
    snap: Snapshot,
    /// Where each asked column is in the metric schema.
    positions: Vec<usize>,
    /// An empty batch with the asked columns of the series schema: it gives
    /// the schema of the batches.
    template: RecordBatch,
    limits: ScanLimits,
    builder: MetricBatchBuilder,
    origin: OriginKeys,
    started: bool,
    /// The key of the first buffered point of each series in snapshot order, by stream and
    /// series.
    keys: Vec<BufKey>,
    /// The bytes of the keys at their largest and of the stream list.
    fixed: usize,
    streams: std::vec::IntoIter<(Identity, Range<usize>)>,
    active: Option<Active>,
    pending: Option<RecordBatch>,
    done: bool,
}

impl SeriesScan {
    /// Makes the keys and lists the streams of the parts and the buffers.
    fn start(&mut self) -> Result<()> {
        let buf = self.snap.metric_buffer()?;
        let mut keys = buffer_keys(&buf, &self.limits, &|_| true)?;
        let frozen = self
            .snap
            .vis
            .metric_frozen
            .iter()
            .flat_map(|b| b.iter())
            .count();
        sort_keys(&mut keys, &buf, &self.limits, frozen, true)?;
        keys.dedup_by(|b, a| a.series == b.series && ident(&buf, a) == ident(&buf, b));
        let mut found: BTreeMap<Identity, Range<usize>> = BTreeMap::new();
        let mut bytes = keys.len() * KEY_BYTES;
        for (id, r) in groups(&keys, &buf, true) {
            bytes += identity_bytes(&id);
            self.limits.check_state(bytes)?;
            found.insert(id, r);
        }
        let limits = &self.limits;
        for p in self.snap.vis.metric_parts.iter() {
            limits.check_stop()?;
            p.reader.streams(None, &mut |e| {
                limits.check_stop()?;
                let id = identity_of(&e);
                let size = identity_bytes(&id);
                if let Entry::Vacant(v) = found.entry(id) {
                    bytes += size;
                    limits.check_state(bytes)?;
                    v.insert(0..0);
                }
                Ok(true)
            })?;
        }
        self.fixed = bytes;
        self.keys = keys;
        self.streams = found.into_iter().collect::<Vec<_>>().into_iter();
        self.started = true;
        Ok(())
    }

    /// Makes the merge of the next stream of the list.
    fn activate(&mut self, identity: Identity, keys: Range<usize>) -> Result<()> {
        let mut inputs = Vec::new();
        for p in self.snap.vis.metric_parts.iter() {
            self.limits.check_stop()?;
            for e in p.reader.find(&identity.0)? {
                if identity_of(&e) == identity {
                    inputs.push(PartInput::new(Arc::clone(p), e).with_details());
                }
            }
        }
        // The parts are in id order; a stable sort puts the earliest window
        // first and keeps id order inside a window.
        inputs.sort_by_key(PartInput::window);
        self.active = Some(Active {
            identity,
            inputs,
            cursor: Cursor::default(),
            keys,
            walk: None,
        });
        Ok(())
    }

    /// The rows of the builder as a batch of the asked columns.
    fn batch(&mut self) -> Result<RecordBatch> {
        let b = self.builder.finish();
        self.origin = self.builder.intern_origin(&Origin::default());
        take_series_columns(&b, &self.positions, &self.template)
    }

    /// Reads the active stream until a batch is full or the stream ends.
    fn run(&mut self) -> Result<()> {
        let buf = self.snap.metric_buffer_after_check()?;
        let a = self.active.as_mut().expect("a stream is active");
        let mut merge = Merge::new(
            std::mem::take(&mut a.inputs),
            &buf,
            &self.keys[a.keys.clone()],
            Proj::All,
        )
        .earliest_window_first()
        .resume(std::mem::take(&mut a.cursor));
        let id = &a.identity;
        loop {
            self.limits.check_stop()?;
            let Some(series_id) = merge.next_series()? else {
                self.active = None;
                return Ok(());
            };
            self.limits.check_state(self.fixed + merge.held_bytes())?;
            let view = merge.view(series_id)?;
            let (description, metadata) = merge.details()?;
            let r = MetricRecord {
                name: &id.0,
                kind: id.1,
                temporality: id.2,
                monotonic: id.3,
                unit: &id.4,
                description,
                metadata,
                attrs: view.attrs,
                series_id,
                ..MetricRecord::default()
            };
            self.builder.append(&r, &view.origin);
            merge.skip();
            if self.builder.is_full() {
                (a.inputs, a.cursor) = merge.suspend();
                let batch = {
                    let b = self.builder.finish();
                    self.origin = self.builder.intern_origin(&Origin::default());
                    take_series_columns(&b, &self.positions, &self.template)?
                };
                self.pending = Some(batch);
                return Ok(());
            }
        }
    }

    /// Moves forward until a batch is pending or nothing is left.
    fn fill(&mut self) -> Result<()> {
        if !self.started {
            self.start()?;
        }
        while self.pending.is_none() {
            self.limits.check_stop()?;
            if self.active.is_some() {
                self.run()?;
            } else if let Some((id, keys)) = self.streams.next() {
                self.activate(id, keys)?;
            } else {
                if !self.builder.is_empty() {
                    self.pending = Some(self.batch()?);
                }
                return Ok(());
            }
        }
        Ok(())
    }
}

/// The asked columns of a batch with the metric schema, as a batch with the
/// series schema: `metadata` is a dictionary in the first and plain bytes in
/// the second.
fn take_series_columns(
    b: &RecordBatch,
    positions: &[usize],
    template: &RecordBatch,
) -> Result<RecordBatch> {
    let metadata = metric_schema().index_of(col::METADATA).expect("a column");
    let columns: Vec<ArrayRef> = positions
        .iter()
        .map(|&i| {
            let c = b.column(i);
            if i != metadata {
                return Arc::clone(c);
            }
            let d = c
                .as_dictionary::<Int32Type>()
                .downcast_dict::<LargeBinaryArray>()
                .expect("metadata is a dictionary of bytes");
            Arc::new(d.into_iter().collect::<LargeBinaryArray>()) as ArrayRef
        })
        .collect();
    Ok(RecordBatch::try_new_with_options(
        template.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(b.num_rows())),
    )?)
}

impl Iterator for SeriesScan {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        // A stop is seen even when a batch is already waiting.
        let step = self.limits.check_stop().and_then(|()| self.fill());
        match step {
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
            Ok(()) => {
                let next = self.pending.take();
                self.done = next.is_none();
                next.map(Ok)
            }
        }
    }
}
