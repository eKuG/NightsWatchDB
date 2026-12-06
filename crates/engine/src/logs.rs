//! Reads of the log table over the log parts and the buffered log rows of a
//! snapshot.

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayAccessor, DictionaryArray, FixedSizeBinaryArray, Int32Array, Int64Array,
    RecordBatch, StringArray, UInt32Array, UInt64Array,
};
use nwdb_core::{
    BatchLimits, Error, LogBatchBuilder, LogColumns, LogReserve, Result, TraceId, col,
};
use nwdb_segment::SearchLimits;
use nwdb_textindex::Query;

use crate::query::{Snapshot, column};

/// The most records one [`Snapshot::list_logs`] call may be asked for.
pub const MAX_LOG_LIMIT: usize = 1000;

/// The most rows of a trace in one part that a listing holds at once.
const TRACE_WINDOW: usize = 16384;

/// The most rows whose key columns are read in one call and held at once: a
/// chunk doubles while the page is not full, up to this.
const KEY_CHUNK_ROWS: usize = 4096;

/// The place of a log record in the total order: its filing time, then the
/// log record it arrived in, then its index in that record. Unique, and the
/// same after a restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogKey {
    /// The `time_ns` column.
    pub time_ns: i64,
    /// The `arrival` column.
    pub arrival: u64,
    /// The `seq` column.
    pub seq: u32,
}

/// Parameters of [`Snapshot::list_logs`].
#[derive(Clone, Debug, PartialEq)]
pub struct LogQuery {
    /// Inclusive lower bound of `time_ns`.
    pub from_ns: i64,
    /// Exclusive upper bound of `time_ns`; `i64::MAX` means no upper bound,
    /// so a record at `i64::MAX` is included.
    pub to_ns: i64,
    /// Keep only records whose `service_name` equals this.
    pub service: Option<String>,
    /// Keep only records with a `severity_number` of at least this (records
    /// without one, number 0, are excluded).
    pub severity_min: Option<i32>,
    /// Keep only records with this trace id.
    pub trace_id: Option<TraceId>,
    /// Keep only records whose text matches. The buffer is not searched,
    /// only log parts are.
    pub text: Option<Query>,
    /// Keep only records whose key is below this one: the `next` of the
    /// previous page.
    pub before: Option<LogKey>,
    /// Return at most this many records, 1 to [`MAX_LOG_LIMIT`].
    pub limit: usize,
    /// Stop the page before a record that would take the values of its
    /// records past this many bytes, but never return fewer than one record.
    pub max_bytes: u64,
}

impl LogQuery {
    /// Whether a record at `t` is inside `[from_ns, to_ns)`, where a `to_ns`
    /// of `i64::MAX` has no upper bound. Every filter and prune on the time
    /// of a log query goes through this and `newest_time`.
    pub(crate) fn time_in_range(&self, t: i64) -> bool {
        t >= self.from_ns && (self.to_ns == i64::MAX || t < self.to_ns)
    }

    /// The newest time a record can have and match; only for a query for
    /// which `time_in_range(from_ns)` holds.
    pub(crate) fn newest_time(&self) -> i64 {
        if self.to_ns == i64::MAX {
            i64::MAX
        } else {
            self.to_ns - 1
        }
    }
}

/// One page of [`Snapshot::list_logs`].
#[derive(Clone, Debug)]
pub struct LogPage {
    /// The records, newest first (descending [`LogKey`]), in batches of the
    /// log table.
    pub batches: Vec<RecordBatch>,
    /// The key of the last record returned, if records below it may match.
    /// Pass it as `before` to get the next page.
    pub next: Option<LogKey>,
    /// With `text` set: every log record up to this position that is in a
    /// part was searched; records after it are in the buffer or arrived
    /// later. `None` without `text`.
    pub searched_through_lsn: Option<u64>,
}

/// What the seven keys of a row to its origin take: the part of the measure
/// of a batch that is the same for every row.
const ORIGIN_KEY_BYTES: u64 = 28;

/// The bytes of the values of one row as a read of that row alone holds
/// them, which is the measure of a page: its strings and binaries, the keys
/// to its origin and the values of its origin, whatever rows come before or
/// after it. A row of a part is measured by
/// [`LogPartReader::value_bytes`](nwdb_segment::LogPartReader::value_bytes),
/// which measures each row alone, so that it comes to the same.
pub(crate) fn value_bytes(c: &LogColumns<'_>, row: usize) -> u64 {
    let r = c.record(row);
    let o = c.origin(row);
    let strings = [
        r.severity_text,
        r.event_name,
        o.service_name,
        o.resource_schema_url,
        o.scope_name,
        o.scope_version,
        o.scope_schema_url,
    ]
    .map(|s| s.map_or(0, str::len));
    let blobs = [r.body, o.resource, o.scope].map(|b| b.map_or(0, <[u8]>::len));
    (strings.iter().sum::<usize>() + blobs.iter().sum::<usize>() + r.attrs.len()) as u64
        + ORIGIN_KEY_BYTES
}

/// The work one [`Snapshot::list_logs_with_stats`] call did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LogListStats {
    /// Log parts of the snapshot.
    pub parts: u64,
    /// Parts ruled out by their time bounds alone: outside the time range, or
    /// wholly above `before`.
    pub parts_out_of_range: u64,
    /// Parts whose rows were read or searched.
    pub parts_read: u64,
    /// Parts left alone because they could not change the answer: enough
    /// records were held and the part's newest time was below the worst held.
    pub parts_skipped_early: u64,
    /// Row groups of a part's table that were read, for a listing that walks
    /// the table (not for `trace_id` or `text`).
    pub row_groups_read: u64,
    /// Rows whose key columns were read.
    pub key_rows_read: u64,
    /// Calls that read key columns of a part: one for each row group walked
    /// and one for each chunk of a sparse set of rows (a trace's rows, a
    /// search's matches).
    pub key_reads: u64,
    /// Calls that sized the candidate rows of a part: one for each part that
    /// holds a candidate.
    pub size_reads: u64,
    /// Calls that read the values of the rows kept from a part: one for each
    /// part that contributes to the page.
    pub value_reads: u64,
    /// Rows whose values were read from parts for the page.
    pub value_rows_read: u64,
    /// Lookups of the trace index of a part, for `trace_id`.
    pub trace_probes: u64,
    /// Blocks of the trace indexes of all the snapshot's parts that were
    /// read meanwhile (counted like `piece_blocks_loaded`).
    pub index_blocks_read: u64,
    /// Blocks of the piece stores of all the snapshot's parts that were read
    /// and decompressed meanwhile: the counters belong to the parts, so
    /// another reader of the same parts shows in them.
    pub piece_blocks_loaded: u64,
    /// The bytes of values (as a part measures them) of the rows read from
    /// parts for the page.
    pub value_bytes_read: u64,
    /// Bytes of piece text read to confirm phrases and long words in all
    /// parts together; the one budget [`SearchLimits::max_confirm_bytes`]
    /// limits.
    pub confirm_bytes: u64,
}

/// Where a candidate row is: in a buffered batch or in a log part.
#[derive(Clone, Copy)]
enum Loc {
    Buffer { batch: u32, row: u32 },
    Part { part: u32, row: u32 },
}

/// The best rows found so far: at most one more than a page holds, so that
/// the page knows whether more match.
struct Held {
    cap: usize,
    /// In key order, so the worst is first.
    rows: BTreeMap<LogKey, Loc>,
}

impl Held {
    /// The worst held key, once the set is full.
    fn worst(&self) -> Option<LogKey> {
        if self.rows.len() < self.cap {
            return None;
        }
        self.rows.first_key_value().map(|(k, _)| *k)
    }

    fn insert(&mut self, key: LogKey, loc: Loc) {
        if self.worst().is_some_and(|w| key <= w) || self.rows.contains_key(&key) {
            return;
        }
        if self.rows.len() >= self.cap {
            self.rows.pop_first();
        }
        self.rows.insert(key, loc);
    }
}

/// The key columns of one batch read from a part, as far as the query needs
/// them.
struct KeyColumns<'a> {
    time_ns: &'a Int64Array,
    arrival: &'a UInt64Array,
    seq: &'a UInt32Array,
    severity: Option<&'a Int32Array>,
    service: Option<&'a DictionaryArray<Int32Type>>,
    trace: Option<&'a FixedSizeBinaryArray>,
}

impl<'a> KeyColumns<'a> {
    fn new(batch: &'a RecordBatch, q: &LogQuery) -> Result<Self> {
        Ok(Self {
            time_ns: column(batch, col::TIME_NS)?,
            arrival: column(batch, col::ARRIVAL)?,
            seq: column(batch, col::SEQ)?,
            severity: q
                .severity_min
                .map(|_| column(batch, col::SEVERITY_NUMBER))
                .transpose()?,
            service: q
                .service
                .as_ref()
                .map(|_| column(batch, col::SERVICE_NAME))
                .transpose()?,
            trace: (q.text.is_some() && q.trace_id.is_some())
                .then(|| column(batch, col::TRACE_ID))
                .transpose()?,
        })
    }

    /// Whether the row passes the filters that need a column.
    fn keeps(&self, row: usize, q: &LogQuery) -> Result<bool> {
        if let (Some(n), Some(sev)) = (q.severity_min, self.severity) {
            let v = sev.value(row);
            if v == 0 || v < n {
                return Ok(false);
            }
        }
        if let (Some(want), Some(dict)) = (q.service.as_deref(), self.service) {
            let Some(names) = dict.downcast_dict::<StringArray>() else {
                return Err(Error::corrupt(
                    "column `service_name` does not hold strings",
                ));
            };
            if !(names.is_valid(row) && names.value(row) == want) {
                return Ok(false);
            }
        }
        if let (Some(want), Some(ids)) = (q.trace_id, self.trace)
            && (ids.is_null(row) || ids.value(row) != want.0)
        {
            return Ok(false);
        }
        Ok(true)
    }
}

impl Snapshot {
    /// One page of log records, newest first.
    ///
    /// The records are those of the log parts and of the buffers (the one
    /// being flushed and the active one), whose `time_ns` is in
    /// `[from_ns, to_ns)`, whose key is below `before` if given, and that pass
    /// every filter given: `service` (exact), `severity_min`, `trace_id`
    /// (exact), `text`. A buffered record is visible from the moment its
    /// request was acknowledged, a record in a part from the flush that wrote
    /// it, and a snapshot sees each once whatever flushes run. They come in
    /// descending [`LogKey`] order. Paging with the `next` of each page as
    /// the `before` of the next returns every matching record once.
    ///
    /// The page holds at most `limit` records and stops before the record
    /// that would take the values of its records past `max_bytes`, but holds
    /// one record at least. The size of a record is its body, attributes,
    /// texts and origin as a read of it alone holds them (the keys to its
    /// origin and the values of its origin included, for every record), the
    /// same for a buffered record and for one in a part, so a page is cut at
    /// the same record wherever the records are; for a record in a part it is
    /// what [`LogPartReader::value_bytes`](nwdb_segment::LogPartReader::value_bytes)
    /// says of that row alone, from the stored ropes. `next` is the key of the last record when
    /// more records match below it.
    ///
    /// With `text` set only parts are searched, as for
    /// [`search`](Self::search): `searched_through_lsn` says how far the log
    /// was searched, and the other filters apply to the matches. The limit on
    /// the bytes read to confirm phrases and long words is one budget for the
    /// whole call.
    ///
    /// # How the walk stops early
    ///
    /// Parts are taken in descending order of their newest `time_ns`. Once
    /// `limit` + 1 records are held and the next part's newest time is below
    /// the time of the worst held key, no row of it or of a later part can
    /// enter, and the parts left are counted in
    /// [`LogListStats::parts_skipped_early`]. The test is strict: a row of an
    /// equal time can still have a greater key. Rows of a part are in key
    /// order, so its row groups are read newest first, a group from its
    /// newest row, and the part is dropped at the first row below the worst
    /// held key or below `from_ns`. A part or a group wholly above `before`
    /// is not read: its statistics rule it out.
    ///
    /// # Cost
    ///
    /// The filters `service`, `severity_min`, the time range and `before` are
    /// evaluated on the key columns of the rows walked, read a row group at a
    /// time (16,384 rows at most); no value is read for a row that is not
    /// returned. `trace_id` asks each part's trace index for the trace's
    /// newest rows in windows (the page plus one, doubling to 16,384, each
    /// dropped before the next is asked for) and reads the key columns of
    /// those rows only; when the other filters reject the rows of the trace the
    /// walk reaches all of them, in time linear in them. `text` reads the key
    /// columns of the rows each part's search matched, in chunks of at most
    /// 4,096 taken from the newest, and only while the page is not full.
    /// The candidates of a part are sized in one call, and the values of the
    /// rows returned are read last, once the page is cut, in one call for each
    /// part, whatever the distance between the rows. Memory is the keys of the
    /// `limit` + 1 best candidates, one window of a trace's rows or one chunk
    /// of key columns (or one group of them), the page, and for `text` 4 bytes
    /// for every row the search of a part matched (the search layer's own
    /// result, at most `max_leaf_rows` rows); the engine holds nothing else
    /// for the matches.
    ///
    /// [`Error::InvalidArgument`] if `limit` is not in `1..=1000`, or the
    /// query is over a limit of [`SearchLimits`].
    pub fn list_logs(&self, query: &LogQuery) -> Result<LogPage> {
        self.list_logs_with_stats(query).map(|(page, _)| page)
    }

    /// [`list_logs`](Self::list_logs) and a count of the work it did.
    pub fn list_logs_with_stats(&self, query: &LogQuery) -> Result<(LogPage, LogListStats)> {
        self.list_logs_limited(query, SearchLimits::default())
    }

    pub(crate) fn list_logs_limited(
        &self,
        query: &LogQuery,
        limits: SearchLimits,
    ) -> Result<(LogPage, LogListStats)> {
        if !(1..=MAX_LOG_LIMIT).contains(&query.limit) {
            return Err(Error::invalid_argument(format!(
                "limit must be 1 to {MAX_LOG_LIMIT}, got {}",
                query.limit
            )));
        }
        let parts = &self.vis.log_parts;
        let mut stats = LogListStats {
            parts: parts.len() as u64,
            ..LogListStats::default()
        };
        let searched_through_lsn = query.text.is_some().then_some(self.flushed_lsn);
        let empty = LogPage {
            batches: Vec::new(),
            next: None,
            searched_through_lsn,
        };
        if !query.time_in_range(query.from_ns) {
            return Ok((empty, stats));
        }
        let loaded_before = piece_blocks_loaded(self);
        let index_before = index_blocks_read(self);

        let buffers: Vec<&RecordBatch> = self
            .vis
            .log_frozen
            .iter()
            .flat_map(|f| f.iter())
            .chain(self.vis.log_active.iter())
            .map(|b| b.as_ref())
            .collect();
        let columns = buffers
            .iter()
            .map(|b| LogColumns::try_new(b))
            .collect::<Result<Vec<_>>>()?;

        let mut held = Held {
            cap: query.limit + 1,
            rows: BTreeMap::new(),
        };
        // The buffer is not searched.
        if query.text.is_none() {
            for (b, c) in columns.iter().enumerate() {
                for row in 0..c.len() {
                    let r = c.record(row);
                    let key = LogKey {
                        time_ns: r.time_ns,
                        arrival: r.arrival,
                        seq: r.seq,
                    };
                    let keep = query.time_in_range(key.time_ns)
                        && query.before.is_none_or(|before| key < before)
                        && held.worst().is_none_or(|w| key > w)
                        && query
                            .severity_min
                            .is_none_or(|n| r.severity_number != 0 && r.severity_number >= n)
                        && query.trace_id.is_none_or(|t| r.trace_id == Some(t))
                        && query
                            .service
                            .as_deref()
                            .is_none_or(|s| c.origin(row).service_name == Some(s));
                    if keep {
                        let loc = Loc::Buffer {
                            batch: b as u32,
                            row: row as u32,
                        };
                        held.insert(key, loc);
                    }
                }
            }
        }

        // The newest time a row can have and still match, and the parts that
        // can hold such a row, by their newest time.
        let newest = query
            .newest_time()
            .min(query.before.map_or(i64::MAX, |b| b.time_ns));
        let mut order: Vec<(i64, usize)> = Vec::new();
        for (i, p) in parts.iter().enumerate() {
            if p.meta.min_start_ns > newest || p.meta.max_end_ns < query.from_ns {
                stats.parts_out_of_range += 1;
                continue;
            }
            order.push((p.meta.max_end_ns, i));
        }
        order.sort_unstable_by_key(|&(upper, i)| (Reverse(upper), i));
        for (n, &(upper, i)) in order.iter().enumerate() {
            // Stop: see the comment on `list_logs`.
            if held.worst().is_some_and(|w| upper < w.time_ns) {
                stats.parts_skipped_early = (order.len() - n) as u64;
                break;
            }
            stats.parts_read += 1;
            let reader = &parts[i].reader;
            let part = i as u32;
            if let Some(text) = &query.text {
                let left = SearchLimits {
                    max_confirm_bytes: limits.max_confirm_bytes.saturating_sub(stats.confirm_bytes),
                    ..limits
                };
                let (rows, spent) = reader.search_counted(text, &left)?;
                stats.confirm_bytes += spent;
                scan_rows(self, query, part, &rows, 0, &mut held, &mut stats)?;
            } else if let Some(trace) = query.trace_id {
                // The trace's rows in windows, newest first: each window is
                // offered to the page and dropped before the next is asked
                // for, so memory is one window however many rows match. The
                // first window is the page plus one; they double up to
                // `TRACE_WINDOW`.
                let mut want = query.limit + 1;
                let mut below = None;
                loop {
                    stats.trace_probes += 1;
                    let rows = reader.trace_rows_below(trace, below, want)?;
                    // A window after the first is read whole: the page
                    // did not fill from the ones before.
                    let first_chunk = if below.is_some() { rows.len() } else { 0 };
                    let done =
                        scan_rows(self, query, part, &rows, first_chunk, &mut held, &mut stats)?;
                    if done || rows.len() < want {
                        break;
                    }
                    below = Some(rows[0]);
                    want = (want * 2).min(TRACE_WINDOW);
                }
            } else {
                for (range, _) in reader.groups_rev(query.from_ns, newest)? {
                    stats.row_groups_read += 1;
                    let (first, count) = (range.start, range.end - range.start);
                    if scan_group(self, query, part, first, count, &mut held, &mut stats)? {
                        break;
                    }
                }
            }
        }

        // The candidates, newest first, and the size of each: the rows of a
        // part are sized in one call.
        let candidates: Vec<(LogKey, Loc)> = held.rows.into_iter().rev().collect();
        let mut sizes = vec![0u64; candidates.len()];
        let mut by_part: BTreeMap<u32, Vec<(u32, usize)>> = BTreeMap::new();
        for (n, (_, loc)) in candidates.iter().enumerate() {
            match *loc {
                Loc::Buffer { batch, row } => {
                    sizes[n] = value_bytes(&columns[batch as usize], row as usize);
                }
                Loc::Part { part, row } => by_part.entry(part).or_default().push((row, n)),
            }
        }
        for (part, mut rows) in by_part {
            rows.sort_unstable();
            let asked: Vec<u32> = rows.iter().map(|r| r.0).collect();
            stats.size_reads += 1;
            let live = &parts[part as usize];
            let got = live.reader.value_bytes(&asked)?;
            if got.len() != asked.len() {
                return Err(Error::corrupt(format!(
                    "log part {} returned {} sizes for {} rows",
                    live.meta.part_id,
                    got.len(),
                    asked.len()
                )));
            }
            for ((_, n), size) in rows.into_iter().zip(got) {
                sizes[n] = size;
            }
        }

        // Cut where the values would pass the byte bound, keeping one record.
        let mut taken = 0;
        let mut bytes = 0u64;
        for &size in sizes.iter().take(query.limit) {
            if taken > 0 && bytes.saturating_add(size) > query.max_bytes {
                break;
            }
            bytes = bytes.saturating_add(size);
            taken += 1;
        }
        if taken == 0 {
            return Ok((
                empty,
                with_loaded(stats, self, (loaded_before, index_before)),
            ));
        }
        let next = (taken < candidates.len()).then(|| candidates[taken - 1].0);
        let kept = &candidates[..taken];

        // Only now are values read: the rows kept, one call for each part.
        let mut wanted: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
        for (n, (_, loc)) in kept.iter().enumerate() {
            if let Loc::Part { part, row } = *loc {
                wanted.entry(part).or_default().push(row);
                stats.value_bytes_read += sizes[n];
            }
        }
        let mut fetched: Vec<RecordBatch> = Vec::new();
        let mut at: HashMap<(u32, u32), (usize, usize)> = HashMap::new();
        for (part, mut rows) in wanted {
            rows.sort_unstable();
            stats.value_reads += 1;
            stats.value_rows_read += rows.len() as u64;
            let live = &parts[part as usize];
            let batches = live.reader.read_selected(&rows, None)?;
            let returned: usize = batches.iter().map(RecordBatch::num_rows).sum();
            if returned != rows.len() {
                return Err(Error::corrupt(format!(
                    "log part {} returned {} rows for {} asked for",
                    live.meta.part_id,
                    returned,
                    rows.len()
                )));
            }
            let mut rows = rows.into_iter();
            for b in batches {
                for r in 0..b.num_rows() {
                    if let Some(row) = rows.next() {
                        at.insert((part, row), (fetched.len(), r));
                    }
                }
                fetched.push(b);
            }
        }
        let read_cols = fetched
            .iter()
            .map(LogColumns::try_new)
            .collect::<Result<Vec<_>>>()?;

        // Where each kept row is read from, so that the page's buffers can be
        // reserved for exactly the values that go in them.
        let mut sources: Vec<(&LogColumns<'_>, usize, usize)> = Vec::with_capacity(kept.len());
        for (_, loc) in kept {
            sources.push(match *loc {
                Loc::Buffer { batch, row } => {
                    (&columns[batch as usize], batch as usize, row as usize)
                }
                Loc::Part { part, row } => {
                    let &(b, r) = at.get(&(part, row)).ok_or_else(|| {
                        Error::corrupt("a log part returned fewer rows than were asked for")
                    })?;
                    (&read_cols[b], columns.len() + b, r)
                }
            });
        }
        // The batches of the page are cut where the builder will cut them,
        // and each is reserved for exactly its own rows.
        let limits = self.limits;
        let mut plan = batch_reserves(limits, &sources).into_iter();
        let mut out = Vec::new();
        let mut builder = LogBatchBuilder::with_reserve(limits, &plan.next().unwrap_or_default());
        for (n, &(source, number, row)) in sources.iter().enumerate() {
            builder.append_from(source, number, row);
            if builder.is_full() {
                out.push(builder.finish());
                if n + 1 < sources.len() {
                    builder =
                        LogBatchBuilder::with_reserve(limits, &plan.next().unwrap_or_default());
                }
            }
        }
        if !builder.is_empty() {
            out.push(builder.finish());
        }
        let page = LogPage {
            batches: out,
            next,
            searched_through_lsn,
        };
        Ok((
            page,
            with_loaded(stats, self, (loaded_before, index_before)),
        ))
    }
}

/// What each batch of a page needs reserved: `sources` are the rows of the
/// page in order, and are cut into batches by the rule of
/// [`LogBatchBuilder::is_full`] (rows until the limits are reached, and at
/// least one row, however large). The rows are appended to a builder without
/// their `body` and `attrs`, which are counted here, so that nothing large is
/// copied to find the cut and the cut is the builder's own.
fn batch_reserves(
    limits: BatchLimits,
    sources: &[(&LogColumns<'_>, usize, usize)],
) -> Vec<LogReserve> {
    let mut probe = LogBatchBuilder::with_reserve(limits, &LogReserve::default());
    let (mut out, mut cur, mut extra) = (Vec::new(), LogReserve::default(), 0usize);
    for &(c, number, row) in sources {
        let rec = c.record(row);
        let (body, attrs) = (rec.body.map_or(0, <[u8]>::len), rec.attrs.len());
        probe.append_from_with_raw(c, number, row, None, &[]);
        cur.rows += 1;
        cur.body += body;
        cur.attrs += attrs;
        cur.severity_text += rec.severity_text.map_or(0, str::len);
        cur.event_name += rec.event_name.map_or(0, str::len);
        extra += body + attrs;
        if probe.is_full_with(extra) {
            out.push(std::mem::take(&mut cur));
            probe.finish();
            extra = 0;
        }
    }
    if cur.rows > 0 {
        out.push(cur);
    }
    out
}

/// Piece blocks read so far by all log parts of the snapshot.
fn piece_blocks_loaded(snap: &Snapshot) -> u64 {
    snap.vis
        .log_parts
        .iter()
        .map(|p| p.reader.payload_blocks_loaded())
        .sum()
}

/// Blocks of the trace indexes read so far by all log parts of the snapshot.
fn index_blocks_read(snap: &Snapshot) -> u64 {
    snap.vis
        .log_parts
        .iter()
        .map(|p| p.reader.index_blocks_read())
        .sum()
}

fn with_loaded(mut stats: LogListStats, snap: &Snapshot, before: (u64, u64)) -> LogListStats {
    stats.piece_blocks_loaded = piece_blocks_loaded(snap).saturating_sub(before.0);
    stats.index_blocks_read = index_blocks_read(snap).saturating_sub(before.1);
    stats
}

/// The columns the filters of the query need besides the key.
fn key_projection(q: &LogQuery) -> Vec<&'static str> {
    let mut projection = vec![col::TIME_NS, col::ARRIVAL, col::SEQ];
    if q.severity_min.is_some() {
        projection.push(col::SEVERITY_NUMBER);
    }
    if q.service.is_some() {
        projection.push(col::SERVICE_NAME);
    }
    if q.text.is_some() && q.trace_id.is_some() {
        projection.push(col::TRACE_ID);
    }
    projection
}

/// Offers the rows of a part (ascending) to `held` from the newest, reading
/// their key columns in chunks taken from the end: a chunk is four times the
/// places the page still lacks, and doubles while the page is not full, up to
/// `KEY_CHUNK_ROWS`. The
/// rows come in key order, so the newest are at the end and the older ones
/// are never read once the page is full of better ones. Returns true once
/// nothing older in the part can enter.
fn scan_rows(
    snap: &Snapshot,
    q: &LogQuery,
    part: u32,
    rows: &[u32],
    first_chunk: usize,
    held: &mut Held,
    stats: &mut LogListStats,
) -> Result<bool> {
    let projection = key_projection(q);
    let reader = &snap.vis.log_parts[part as usize].reader;
    let (mut hi, mut grown) = (rows.len(), first_chunk);
    while hi > 0 {
        let lack = if held.rows.len() < held.cap {
            held.cap - held.rows.len()
        } else {
            held.cap
        };
        grown = (4 * lack).max(grown * 2).min(KEY_CHUNK_ROWS);
        let lo = hi.saturating_sub(grown);
        let chunk = &rows[lo..hi];
        let batches = reader.read_selected(chunk, Some(&projection))?;
        stats.key_reads += 1;
        stats.key_rows_read += chunk.len() as u64;
        if offer(q, part, &batches, |i| chunk[i], held)? {
            return Ok(true);
        }
        hi = lo;
    }
    Ok(false)
}

/// Reads the key columns of rows `first..first + count` of a part and offers
/// them to `held` from the newest down. Returns true when a row shows that no
/// older row of the part can enter.
fn scan_group(
    snap: &Snapshot,
    q: &LogQuery,
    part: u32,
    first: u64,
    count: u64,
    held: &mut Held,
    stats: &mut LogListStats,
) -> Result<bool> {
    let reader = &snap.vis.log_parts[part as usize].reader;
    let batches = reader.read_rows(first, count, Some(&key_projection(q)))?;
    stats.key_reads += 1;
    stats.key_rows_read += count;
    offer(q, part, &batches, |i| (first + i as u64) as u32, held)
}

/// Offers the rows of `batches` (the `i`th of them in all is row `row_at(i)`
/// of the part) from the last to the first. Returns true when a row shows that
/// no older row of the part can enter: it is below `from_ns` or below the
/// worst held key.
fn offer(
    q: &LogQuery,
    part: u32,
    batches: &[RecordBatch],
    row_at: impl Fn(usize) -> u32,
    held: &mut Held,
) -> Result<bool> {
    let mut end: usize = batches.iter().map(RecordBatch::num_rows).sum();
    for batch in batches.iter().rev() {
        let start = end - batch.num_rows();
        let cols = KeyColumns::new(batch, q)?;
        for r in (0..batch.num_rows()).rev() {
            let key = LogKey {
                time_ns: cols.time_ns.value(r),
                arrival: cols.arrival.value(r),
                seq: cols.seq.value(r),
            };
            if key.time_ns < q.from_ns || held.worst().is_some_and(|w| key < w) {
                return Ok(true);
            }
            if !q.time_in_range(key.time_ns) || q.before.is_some_and(|b| key >= b) {
                continue;
            }
            if cols.keeps(r, q)? {
                let loc = Loc::Part {
                    part,
                    row: row_at(start + r),
                };
                held.insert(key, loc);
                // The page is full and this row is its worst: nothing older
                // in the part can enter.
                if held.worst() == Some(key) {
                    return Ok(true);
                }
            }
        }
        end = start;
    }
    Ok(false)
}
