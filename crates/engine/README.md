# nwdb-engine

The storage engine of NightsWatchDB. It wires the write-ahead log, a memory
buffer, immutable parts and the manifest together: a request is logged,
acknowledged once durable, visible to queries, later written into parts, and
survives a crash at any point. It is a library; the OTLP door and the server
come later and call it.

```rust
let engine = Engine::open(EngineOptions::new(dir), vec![(TAG, Arc::new(my_decoder))])?;
engine.ingest(TAG, wire_bytes, batches, |result| { /* durable and visible */ })?;
let trace = engine.get_trace(trace_id)?;
engine.shutdown()?;
```

## Life of a request

1. A door calls `ingest(tag, record, batches, on_durable)`: the bytes in its
   own wire format, a one-byte tag naming the format, and the already-decoded
   batches, of the span, log, metric or profile table. The engine
   checks the tag has a decoder, the batches have the schema of one of these
   tables, and
   that the buffer and the log have room (`Unavailable`
   otherwise, nothing changed), then appends `[tag] + record` to the log.
2. The log's thread syncs a group of records and runs each record's callback in
   log order. The callback only pushes the result onto a queue.
3. The applier thread pops the queue in order, inserts the batches into the
   active buffer, and only then calls `on_durable(Ok)`. Data is therefore never
   visible before it is durable, and an acknowledged sender can read its own
   write. A record the log failed gets the log's error (`Fatal`).
4. The flusher thread writes the buffer into parts when it reaches
   `buffer_bytes`, when its oldest data is `flush_interval` old, or when a request
   was refused for the disk (see below); `flush()` does it on demand. The maintenance thread removes parts that retention has
   expired (see Retention) and merges the parts of a window (see Compaction).
5. After a crash `open` loads the manifest, opens the parts and replays the log
   from the position the manifest records through the registered decoders.

Besides the room in the buffer (`max_buffered_bytes`) and in the log
(`max_wal_pending_bytes`), step 1 looks at the free space of the disk when
`EngineOptions::free_bytes` gives it. A request needs the floor,
`min_free_bytes`, and twice the bytes of everything that was accepted and is not
in a part yet (waiting for the log, in the buffer, being flushed: the number
that `max_buffered_bytes` bounds), so that the flush of it leaves the floor
free. With less it is refused with `Unavailable`, nothing changes, and
`ingest_refused_disk` counts it. The text of the refusal has all the numbers,
and `EngineStats::min_free_bytes` is the sum that a request is compared with now,
not the option (also while a reading fails). A request that is refused for the disk
while something is in the active buffer makes a flush due at once, as a full buffer
does. Refusals in a row ask for one flush, those that come while a flush runs ask
for none, and a flush that failed is not tried again for a second, however many
are refused meanwhile. So with little more than the floor free, requests are taken
while the buffer is small, refused as it grows, and taken again when that flush is
over: in smaller steps, which give more and smaller parts than the size and the
age of the buffer do.
Reads, flushes, the trim of the log, retention and shutdown go on below the
floor, a merge does not start without room (see Known limits), and requests are
taken again as soon as there is space. The function is called
at most every 100 ms, by an admission, by a merge that is about to start, at the
start of a maintenance pass and once by `open`, on the thread that needs the
number; whoever comes while it runs uses the number before. A reading that fails
makes the number unknown, which holds nothing back. A line on standard error
says when the free space falls below the floor and when it is back, which is a
sixteenth of the floor above it, so that a disk that stays near the floor does
not give a line for every flush. A reading that fails in between does not end
the pair. `open` says nothing when the space is low already: the caller reads
`disk_free_bytes`, and the server says it with the name of its flag. Other lines
say when the free space cannot be read, when a flush fails for the first time
and works again, and when the log could not start a new file after a flush.

### Annotations

An annotation is a score, label or comment attached, after the spans were
written, to a trace or to one span of it (`nwdb_segment::Annotation`; its
identity is the trace, the span or none, the name and the source). A door does
not decode them: `annotate(items, on_durable)` takes the items themselves and
the engine writes one log record `[0xA1] + nwdb_segment::encode_batch(items)`
(`ANNOTATION_RECORD_TAG`). The life of such a request is the one above:

- `annotate` first checks each item, in this order: `validate` fails, the item
  is rejected with its message; the trace is unknown, it is rejected with
  "unknown trace". A trace is known if it has rows in the buffers or in a live
  part (`Snapshot::known_traces`, see Reads). The span id is not checked
  against the trace's spans, because spans may arrive later. The rejected
  items come back with their index in the request.
- Two accepted items of one request with the same identity: the later one
  wins, the earlier counts as accepted and is not logged (the log body never
  repeats an identity). If nothing is left to log (every item rejected) nothing
  is logged or admitted, `on_durable` is dropped uncalled and the call returns
  `Ok` with the rejections; admission errors are not returned for such a
  request. No items, or more than `MAX_BATCH_ITEMS` (1000), is
  `InvalidArgument` for the whole call.
- Admission is the same as for `ingest` and shares its code: `Fatal`,
  `Unavailable` when closing, when the buffer would pass `max_buffered_bytes`
  and when the log has too many bytes waiting. An annotation counts for the
  size of its struct (`size_of::<Annotation>()`, 160 bytes) plus 2 x 32 bytes
  (the allocator's header and rounding for its name and source) plus the bytes
  of its name and source, plus, for a label and for a comment if present, their
  bytes and 32 more each; the same in the in-flight total, in the buffer and
  everywhere else, so the limit means the same for both kinds of request. The
  figure is set from a measurement with the counting allocator of
  `nwdb-testkit`: a small annotation (an 8-byte name, a 1-byte source) holds
  170 bytes of heap and counts for 233, one of the largest size (name, source,
  label and comment at their limits) holds 4,817 bytes per annotation and
  counts for 4,896; a test pins that the counted bytes are never below the
  heap held. What the log keeps in memory for a request (a buffer as large as
  its largest record) is the log's own bound (`max_wal_pending_bytes`), not
  counted here.
- The record's number is the `arrival` of its items: it is stamped when the
  record is applied to the buffer, for live requests and replay alike, and the
  caller's value is ignored. Of all records of one identity the one with the
  largest `arrival` wins; a winning delete means there is no annotation.
  `time_ns` plays no part.
- Visibility is that of spans: the items enter the annotation buffer in log
  order, in the same step that makes a span record visible, and only then is
  `on_durable` called. They are not visible when `annotate` returns, and are
  visible to the sender when `on_durable` runs. `on_durable` is called exactly
  once, if and only if something was logged.
- Replay decodes annotation records with the record's number as `arrival`.
  The start-up pre-check reads them like any record (see Start-up), so one
  that does not decode refuses the start with the directory unchanged.

Statistics: `annotations_buffered` (in the active buffer and the buffer being
flushed), `annotation_parts` and `annotation_bytes` (live annotation parts and
the sum of their file sizes), `annotations_written` (records written into
parts by flushes since the engine opened) and `annotations_dropped` (see The
flush).

A binary that does not know the tag meets it in the log and refuses to start
with "unknown format tag" before it changes anything, so an older binary cannot
silently drop annotations.

### Logs

A log record is a request like a span request, with batches of the log table
(`nwdb_core::log_schema`) instead of the span table. The door's decoder and
tag are registered as for spans; the engine knows no log tag.

- `ingest` classifies the batches of a record with `nwdb_core::table_of`, and
  checks each whole (`SpanColumns` or `LogColumns`). All batches of one record
  must be of the same table: a mix, or a batch of neither table, is
  `InvalidArgument`, and nothing is logged. On replay the decoder's batches
  get the same check and a failure is `Corrupt` (the start-up pre-check reads
  the records too, so the start is refused with the directory unchanged). A
  record with no batch counts as spans.
- When the record is applied, in log order under the core lock, every row gets
  `arrival` (the record's log position, as for spans) and `seq` (the row's
  index in the record across its batches, in decoder order, from 0). Both are
  set again on replay, so a row has the same `(time_ns, arrival, seq)` key
  after a restart, and the key is unique.
- The rows go to their own buffer, active and frozen like the others. They are
  visible to queries when `on_durable` is called, never before. Their memory
  (Arrow's `get_array_memory_size` of the batches plus 216 bytes per column,
  as for spans, see Known limits) is counted with the
  span and annotation buffers: in admission (`Unavailable` over
  `max_buffered_bytes`, the same rule), in `buffered_bytes`, in the size
  trigger of the flusher and in its age clock, so a buffer that holds only log
  rows is flushed like one that holds only spans.
- `Snapshot::list_logs(&LogQuery)` and `Engine::list_logs` (see Reads).
- Statistics: `logs_buffered` (rows in the active and frozen buffers);
  `log_parts`, `log_bytes` and `log_rows` (live log parts, their bytes on
  disk, their rows).

**A log record in a flush.** A flush writes the frozen log rows as log parts
after the span and annotation parts, and commits all of them in the one
manifest edit that moves `wal_flushed_lsn`; so a log record is in the buffer
or in a part, the log is trimmed as for any record, and replay has one rule
(everything after `wal_flushed_lsn`). See The flush.

**What a log part is.** The rows of one window, in key order
`(time_ns, arrival, seq)`, in the files of `nwdb_segment::LogPartWriter` (see
that crate's README, "Logs: the part"): `logs.parquet`, `logs.idx` (the trace
index), the piece store and the text index. The window of a row is
`window_start(time_ns, window_ns)` and depends on nothing else: a row with a
trace id goes by its own time, not by the window of the trace's spans. Parts
hold at most 10,000,000 rows (`nwdb_segment::MAX_LOG_PART_ROWS`, the one cap:
the flush cuts a window above it into several parts and the compaction policy
never joins parts past it), which is what keeps `text` answerable.

**What happens to log parts afterwards.** They are merged, expired and counted
like the other kinds, by the same code (see Compaction, Retention and Replacing
parts):

- Parts of one window are merged with `nwdb_segment::merge_log_parts`: one
  k-way merge in key order, no row dropped or de-duplicated. A merge never
  crosses a window or a kind, and never takes inputs whose rows add up to more
  than the cap, so a window with more rows than the cap stays in several
  parts.
- A log part expires with the end of its window, exactly as a span part does
  (`window_start_ns + window_ns <= now - retention`), in the same replacement
  and the same manifest version as the expired span and annotation parts.
- A log record is filed by its own time and by nothing else, so retention
  needs no retry for logs (annotation parts need the retention epoch because
  their window follows their trace). A **late** record, whose time is in an
  expired window, is acknowledged, shown while it is in the buffer, flushed
  into a part of its window and removed by the next pass, so it leaves queries
  one flush and one pass after it arrived. A **future** record is kept until
  its window has ended and the retention has passed after that. A flush that
  publishes a log part into a window that expires while a retention
  replacement is being prepared has the part removed by that replacement: the
  expired log parts are taken, under the publish gate, from the list as it is
  then.

### Metrics

A metrics request is a request like the others, with batches of the metric
buffer table (`nwdb_core::metric_schema`), one row per data point. The WAL tag
is 3 (`RECORD_TAG_OTLP_METRICS`) and the record is the decompressed
`ExportMetricsServiceRequest` exactly as received. The engine cannot parse OTLP:
everything below works on batches and on the opaque `attrs`, `exemplars` and
`series_id` columns.

- **Ingest and replay.** As for logs: `table_of` classifies the batches, a mix
  of tables is `InvalidArgument` (`Corrupt` on replay). The rows go to their own
  buffer, active and frozen, visible when `on_durable` is called. There is no
  `arrival` or `seq`: buffer order is arrival order, and the duplicate rule needs
  nothing more. Their memory counts toward `buffered_bytes` and back-pressure
  like the others, and `value_bytes` of the builder counts list values.
- **Duplicates.** `(series_id, time_ns)` is a point's identity. Equal keys are
  duplicates and one copy is kept: at flush and on every read over parts and
  buffer. The first in snapshot order wins (see Reads). It differs from keeping
  the last only for unequal copies, which only a misconfigured sender makes. A
  retried request would otherwise double every sum, count and increase.
- **Flush.** The freeze moves the active metric buffer to the frozen one with
  the other buffers. The frozen points are sorted by 48-byte keys (window,
  stream, series id, time, batch, row), streams in stream order (name, kind,
  temporality, monotonic, unit); copies are adjacent, the first in arrival order
  is kept and the rest are counted in `metric_points_deduplicated`. One metric
  part per window, by the point's own time and `METRIC_WINDOW_NS`, is written
  after the log parts and listed in the same single manifest commit. A series
  row takes its description and origin from the series' first point. The kept
  points are copied in key order into one batch at a time
  (`BatchLimits::DEFAULT`: 8,192 points or 32 MiB of values as the builder
  counts them), and the writer takes slices of that batch. The new parts and the
  empty frozen buffer are published in one step, so a snapshot sees each point
  once. Late points for a window already flushed form a new part of that
  window. The log is trimmed by the same rule as for spans and logs.
- **Start-up** checks the format version of each metric part the manifest lists
  before it opens it (`check_metric_format_version`). A part of another version
  stops the open with an error that names the version, and the directory is
  left as it is. A metric part directory the manifest does not list is removed
  like any other leftover.
- **Merges.** The compaction policy plans metric windows as it plans the
  others, per (window, kind), with the same tiered and final rules and byte
  cap, but walks a window's metric parts newest first, so a merge takes the
  newest parts of its window (see Compaction, "Metric parts"). The merge is
  `merge_metric_parts` with the inputs oldest first: of the copies of a point
  in several inputs the earliest input's is kept, which is the copy a read
  kept, and the rest are counted in `metric_points_deduplicated`. The output's
  id is above every live part's, so it takes its inputs' place in snapshot
  order and no merge changes which copy a read keeps. A flush that publishes a
  newer part of the window after the policy chose is caught under the flush
  gate before the id is taken, and the pass chooses again (see Compaction, The
  pass). A window of metric parts counts in `windows_with_many_parts` while the
  policy would merge it.
- **Retention** removes metric parts with the parts of the other kinds, in the
  same replacement and manifest version, when their window (two hours) has
  ended by `now - retention`. Metric parts that a flush publishes into an
  expired window while the replacement is prepared are taken under the publish
  gate, as for the other kinds. Buffered points of an expired window are read
  until a flush writes them into a part, which the next pass removes.
- **Stats** in `EngineStats`: `metric_parts`, `metric_bytes` and
  `metric_points` (live metric parts, their bytes and points, right after
  merges and retention as after flushes), `metrics_buffered` (points in the
  active and the frozen buffer) and `metric_points_deduplicated` (copies that
  flushes and merges dropped since start-up).

### Profiles

A profiles request is a request like the others, with batches of the profile
buffer table (`nwdb_core::profile_schema`), one row per sample. The WAL tag is
4 (`RECORD_TAG_OTLP_PROFILES`) and the record is the request as received. The
engine does not depend on the protocol crate: it is given the decoder for the
tag, as for the other signals.

- **Ingest, buffer, memory.** As for metrics: an own active and frozen buffer,
  no `arrival` or `seq`, counted toward `buffered_bytes`. The `stack` column
  holds further arrays inside its dictionary, which `batches_bytes` counts as
  more columns.
- **No de-duplication.** A request delivered twice is stored twice.
- **Flush.** The frozen samples are sorted (`sorted_profile_rows`) and cut
  into parts by the two-hour window of `time_ns` (`PROFILE_WINDOW_NS`, whatever
  `window_ns` is) and by the part caps on samples, stacks and frames
  (`profile_cuts`). The parts are written last, after the metric parts, and are
  listed in the same single manifest commit and published in the same step. A
  failed flush puts the frozen samples back in front of the active ones.
- **Start-up, retention, bucket mode, eviction.** As for the other kinds.
- **Merges.** The policy plans profile windows as log windows, smallest first.
  It does not choose inputs whose samples, stacks or frames add up to more than
  a part holds. The sums overstate the merged part, which shares stacks and
  frames, so a merge it allows stays within the writer's caps. A merge that
  fails leaves its inputs and backs off like any other.
- **Stats** in `EngineStats`: `profiles_buffered`, `profile_parts`,
  `profile_bytes` and `profile_samples`.
- **Reads.** `Snapshot::profile_types`, `Snapshot::flamegraph` and
  `Snapshot::scan_profile_samples`, described below.

#### Profile reads

The types and the flame graph select rows by `time_ns` in `(from, to]`; with a
trace filter a row matches when `[profile_start_ns, time_ns]` overlaps the
range, and the ids select.

- **Types.** One entry per (service, sample type, unit, period type, period
  unit, period). A run of a part that lies wholly in the range is answered from
  its directory entry, unless there is a trace filter. The reply rows share
  equal names (`Arc<str>`) and each row is charged its own texts, since whoever
  writes the rows out writes them at every row. A sum that does not fit 64 bits
  is absent from its entry and the other entries are answered.
- **Directory.** A part's entries are taken one at a time from its directory,
  with a service named only from the blocks that can hold it, and never held
  as a whole. The stop flag and the deadline are looked at every 64 entries.
  A damaged block is the query's read error, with no partial answer.
- **Flame graph.** Each part sums its selected values by stack row number, in
  chunks of 65,536 rows, then reads only the stacks with rows and the frames
  they name. The tree is merged across parts and buffer by `frame_key`; the
  label is what `names` shows, and the root's name is `all`. Negative values are
  left out of the tree and counted apart; `rows`, `observations`,
  `profile_times` and `largest_duration_ns` are of all selected rows. Distinct
  times are collected from the rows, because the directory's counts cannot be
  added. `aggregation` is `snapshot` for a type that is not additive shown at
  one time, else `sum`. With a span filter, `trace_total` covers only the
  trace's rows of the span's unit, period type and, for a count, period; other
  periods and units of the trace are left out. It is absent when the type is
  not additive, no sum was asked for and the trace holds more than one time. A
  span without samples gives `total` 0 and takes unit and period from the
  trace's one kind; with several kinds both and `trace_total` are absent. The
  error of a mixed selection lists the first 100 choices. After the whole
  merge the nodes are ranked by (total descending, depth, path by name then
  key); the first `max_nodes` stay and the dropped children of each become one
  `other` node.
- **Bounds.** `ProfileLimits` holds the stop flag, a deadline and the state
  limit. The stop flag and the deadline are looked at between chunks. Stacks
  and frames are read in slices of 64 rows, because a frame row may hold 128 KiB
  of attributes; the slice in hand counts towards the state, and the tree keys
  frames by a 128-bit hash of `frame_key`. A query
  over a bound is an error (`ProfileError`), never a partial answer.
- **Scan.** `profile_scan_empty()` gives the columns and their types. The
  stacks of a part are read only for `stack_id` or a column made from the
  frames; the frames only for the latter. Stacks and frames already read are
  kept and charged to `state_bytes`, dropped when they would pass it. A batch
  ends at the engine's row limit, or with the row that reaches its byte limit,
  counting what each row shows of shared values. The names of the directory
  entry in hand count against `state_bytes`.

**Reads.** The engine cannot parse attributes, and core must not, so a query
takes a function from the server that maps a series to a group number or to
"filtered out", and the series and exemplar reads take a filter. Each read works
on one snapshot: the live metric parts whose window can hold a time of its
range, then the frozen buffer, then the active buffer.

**Snapshot order.** Parts by part id, then the frozen buffer, then the active
buffer, each buffer batch by batch and row by row (arrival order). Of points
with equal `(series_id, time_ns)` the first in snapshot order is kept. A series
the series scan lists takes its fields from the earliest window that holds it;
inside that window from the first input in snapshot order (parts by id, then
the frozen buffer, then the active buffer), and inside a buffer from its
earliest point; so they do not depend on part ids across windows, nor on
whether the data sits in a buffer or a part. A flush writes one part for each
window of its buffer, from the earliest point of each series in that window,
and a merge keeps the first input's fields, and both put the data where the
rule already looks for it (the part's window, after the parts of that window
that were live), so a flush or a merge does not change a row; a merge that
runs while a flush publishes cannot reorder the parts of a window (it is
dropped and chosen again, see the merge's gate). Only retention can change a
row: when the earliest window that holds a series expires, the row has the
fields of the next one. A flush gives its
parts higher ids than every live part and keeps the first copy in arrival order,
so the copy a read keeps does not change when points move from the buffer into
parts. A merge takes the newest parts of a window, keeps the earliest input's
copy and gives its output an id above every live part, so the copy a read keeps
does not change when parts are merged either; retention removes whole windows,
so it removes every copy of a point in parts at once.

```rust
pub struct StreamSel<'a> {
    pub name: &'a str,
    pub kind: Option<u8>,          // 5 gauge, 7 sum, 9 histogram, 10 exponential histogram, 11 summary
    pub unit: Option<&'a str>,
    pub temporality: Option<u8>,   // 1 delta, 2 cumulative; gauges and summaries store 0
    pub monotonic: Option<bool>,   // stored false for every kind but sum
}
pub struct SeriesView<'a> { pub series_id: [u8; 16], pub origin: Origin<'a>, pub attrs: &'a [u8] }
pub enum MetricFn { Last, Min, Max, Avg, Sum, Count, Rate, Increase, Quantile(f64) }
pub struct MetricQuery<'a> {
    pub stream: StreamSel<'a>,
    pub from_ns: i64, pub to_ns: i64, pub step_ns: i64,  // checked again here
    pub func: MetricFn,
    pub group_of: &'a mut dyn FnMut(&SeriesView<'_>) -> Result<Option<u32>>,
    pub max_groups: u32,      // a limit on listed groups, not on ids handed out
    pub state_bytes: usize,   // the server sets 64 MiB
}
pub struct MetricAnswer {
    pub stream: StreamEntry,             // the selected stream's identity; counts and times 0
    pub groups: u32,                     // listed groups: those with a valued point in (from, to]
    pub group_ids: Vec<u32>,             // listed group k is the one group_of numbered group_ids[k], ascending
    pub cells: Vec<Option<f64>>,         // group-major, groups x buckets; None = null
    pub series: Vec<u64>,                // per listed group, series with a valued point in (from, to]
    pub incompatible: Vec<Vec<u32>>,     // per listed group, bucket indexes made null
    pub points_read: u64,                // rows of kept series in the read range, before de-duplication:
                                         // each buffered copy counts, a part holds one copy, so it
                                         // can fall after a flush or a merge
    pub reads: MetricReadStats,          // parts, blocks_read, series_ranges, point_ranges, series_rows_read, point_rows_read
}
pub struct StreamInfo { pub name: String, pub kind: u8, pub temporality: u8, pub monotonic: bool,
                        pub unit: String, pub points: u64, pub series_max: u64 }
pub struct SeriesQuery<'a> {
    pub stream: StreamSel<'a>, pub from_ns: i64, pub to_ns: i64,
    pub after: Option<[u8; 16]>, pub limit: usize, pub max_bytes: usize,
    pub filter: &'a dyn Fn(&SeriesView<'_>) -> bool,
}
pub struct SeriesItem { pub series_id: [u8; 16], pub resource: Option<Vec<u8>>, pub scope: Option<Vec<u8>>,
                        pub scope_name: Option<String>, pub scope_version: Option<String>, pub attrs: Vec<u8> }
pub struct SeriesPage { pub series: Vec<SeriesItem>, pub next: Option<[u8; 16]> }
pub struct ExemplarQuery<'a> {
    pub stream: StreamSel<'a>, pub from_ns: i64, pub to_ns: i64,
    pub limit: usize, pub max_bytes: usize,
    pub filter: &'a dyn Fn(&SeriesView<'_>) -> bool,
}
pub struct ExemplarItem { pub series_id: [u8; 16], pub point_time_ns: i64, pub bytes: Vec<u8> }
pub struct ExemplarPage { pub exemplars: Vec<ExemplarItem>, pub truncated: bool }
impl Snapshot {
    pub fn list_metrics(&self, from_ns: i64, to_ns: i64, after: Option<&str>, limit: usize) -> Result<Vec<StreamInfo>>;
    pub fn metric_series(&self, q: &SeriesQuery<'_>) -> Result<SeriesPage>;
    pub fn metric_query(&self, q: &mut MetricQuery<'_>) -> Result<MetricAnswer>;
    pub fn metric_exemplars(&self, q: &ExemplarQuery<'_>) -> Result<ExemplarPage>;
}
```

`Engine` has the same four methods, each taking a snapshot, as `list_logs`
does. The semantics of each function are in the server README, "Metrics API".

- **Stream selection.** A read resolves its stream from the directory records
  of the parts and from the buffer, by the 2-hour windows its read range
  `(read_from, to]` touches (`read_from` is `from` but for a cumulative
  `increase`, `rate` or `quantile`): a stream is in range when a part whose
  window meets that range has an entry of it, or the buffer has a point of it
  in such a window, whatever the times of the entry or the point. Parts and
  buffer follow one rule, so whether a stream is found does not change with
  flushes and merges. A name with more than one stream in range is
  `InvalidArgument` that lists the parameters of each (`kind=sum&unit=1&
  temporality=cumulative&monotonic=false | ...`, ten at most, then `| and N
  more`); none is `NotFound` ("no metric stream named `x` in range"). A stream
  in range with no point in the range itself answers with no group, and a
  series or exemplar read of it with an empty page.
- **How a query reads.** The read range is `(from, to]`, or `(max(0, from -
  max(step, LOOK_BACK_NS)), to]` for a cumulative `increase`, `rate` or
  `quantile` (`metric_math::read_from`; `LOOK_BACK_NS` is 10 minutes), where
  the points at or before `from` serve only as predecessors. With a step
  shorter than the export interval the first point in range still finds its
  predecessor, so the total over a range does not move with the step while
  the sender exports at least every 10 minutes. The buffered points of
  the stream in the read range are counted first, and their 40-byte keys are
  made only when they fit the budget. The parts' windows and the buffered
  points' windows are joined in clusters where they overlap, and the query walks
  the clusters in time order. Within a cluster a k-way merge runs by
  `series_id` over each part's series rows of the stream, read a chunk at a
  time, and the buffered keys; the points of one series merge by time, ties to
  the first input in snapshot order. A part's points are read from the row the
  series needs, a chunk at a time, so the points of consecutive kept series
  come in one range and a filtered-out series' points are never read unless
  they lie in a chunk already wanted. The parts of a merge share 8,192 series
  rows and 8,192 points: with `n` parts each reads `8,192 / n` rows at a time
  (at least one), and keeps them in buffers cut to those rows, so what a merge
  holds does not grow with the number of parts. Only the needed columns are read: `exemplars` never
  in a query, value columns never in an exemplar read. The state of each kept
  series is carried in a map from one cluster to the next, with its group.
- **`group_of`** is called at most once per series per query for a series it
  groups (the group is carried with the state), and once per series per cluster
  for a series it leaves out. It must give the same answer every time.
- **Limits.** Over budget is `InvalidArgument` ("the query needs more than 64
  MiB of state; ..."), checked after every point and every new series or
  group, so the state passes the budget by at most what one point adds. More
  listed groups than `max_groups` is `InvalidArgument` ("more than 100 groups;
  ..."). A range, step or function the server should have refused is
  `InvalidArgument` with the server's message. The limit of three `by` keys is
  the server's: the engine sees only group numbers.
- **Series and exemplars** merge every part whose record meets `(from, to]` with
  the buffer in one pass, by series id. `metric_series` stops at `limit` or
  after the series that takes the page's bytes past `max_bytes`, and `next` is
  the last id when another series follows. `metric_exemplars` splits each
  point's length-prefixed messages (a broken prefix gives the rest as one item)
  and stops at `limit` or after the message that takes the bytes past
  `max_bytes`, with `truncated` set. The byte caps count raw bytes, not rendered
  JSON; the server bounds the rendered size.
- **`list_metrics`** returns the streams in range by the rule of stream
  selection (an entry in a part whose window meets `(from, to]`, or a buffered
  point in such a window) and a name after `after`, in stream order, every
  stream of a name together, for at most `limit` names; a caller asks for one
  more to learn whether more follow. `points` counts the whole records of those
  parts plus the buffered points in those windows, before de-duplication: an
  estimate of whole windows. `series_max` is the most series in one part or in
  the buffer. It holds the streams of at most `2 * limit` names at a time,
  whatever the number of parts.
- **`reads`** are deltas of the parts' shared read counters, so a read that
  runs at the same time on the same parts is counted too.

**Bucket math (`metric_math`).** The arithmetic of a read is a module of pure
functions with no I/O and no engine state, so the read path only feeds it.
`Grid::new` checks the range and step and makes the buckets
`(from + i*step, min(from + (i+1)*step, to)]` (at most 2,000, all in i128).
`Plan::new` checks the function against the stream (`check_function`) and fixes
the read start. The read path keeps one `SeriesState` per series, an
`Option<GroupCells>` per group number and one `Scratch` per query, and calls
`SeriesState::push` for each de-duplicated point of a series in time order
(across parts, with the same state), then `SeriesState::finish` when the series
is done, then `GroupCells::finish` for each group. `push` makes a group's cells
on its first valued point in `(from, to]` and returns true on a series' first
such point, which is the count for `series`. The carry state is one chain per
(series, start), kept in a map by start, so a point finds its chain in the same
time however many starts its series has (a sender that puts start = time makes
one chain per point): `CHAIN_BYTES` (about 200 bytes) for each, plus a copy of
the previous point for histograms (8 bytes per bucket, 16 per non-empty
exponential bucket), plus the pending `last` value; a cell is 16 bytes, or a
count vector for a quantile. `heap_bytes` on both states gives the state's
size; `SeriesState::push_measured` returns how much one point changed it,
looking only at the chain and the cell the point reaches, and the read adds
that to a running total and checks it against the budget after every point, so
the state passes the budget by at most what one point adds. Resets, chains, baselines,
quantiles on explicit and exponential histograms (at the lowest scale, by
exponent arithmetic) and the null, NaN and incompatible states of a cell follow
rules R1 to R28 (the server README, "Metrics API", "Semantics"); HTTP, JSON and the reading of parts
are not in the module.

**Memory bounds.**

| Path | Bound |
|---|---|
| Buffer | counted by `buffered_bytes` like spans and logs; back-pressure unchanged |
| Flush | the frozen buffer, 48 bytes a point of sort keys, one batch of series rows (at most 8,192 rows or 4 MiB), the row group being filled (64 bytes a point and 8 a list element as the writer counts it) and the batch the points are copied into (8,192 points or 32 MiB of values, up to twice that while its builders grow): 11.6 MB for 100,000 gauge points (`metric_flush_peak_is_the_buffer_plus_keys`) and 37.2 MB for 24,000 explicit histograms with 100 bounds, of which the batch is the largest share, in a debug build (`metric_flush_of_histograms_is_bounded_with_the_batch_it_copies_into`) |
| Merge | one range of series rows and one of points per input, about 32 MiB in all as the merge measures what it read, up to 8,192 points (or about 32 MiB of them) waiting for the writer, and the writer's row groups (at most 64 MiB each as it counts them); nothing grows with the number of series or points: a merge of four parts holding a million one-point series stays inside this bound, and under half of what the buffers of its flushes held (`series_churn_of_a_million_one_point_series_flushes_and_merges_in_bounded_memory`) |
| Open part | the Parquet footers and offset indexes of two tables, and 36 bytes per 16 KiB directory block; nothing per series or point |
| Query | a state budget (`state_bytes`): 40 bytes per buffered point of the stream in the read range, the carried state per series with its map entry, the cells, and a slot per group number up to the highest, plus 8,192 series rows and 8,192 points shared by the parts of a cluster (at least one of each per part). Over budget is an error, never growth (`metric_query_over_budget_is_refused_not_grown`) |
| Series, exemplars | the page (`max_bytes` and one item more), the buffered keys of the stream in range, 8,192 series rows and 8,192 points shared by the parts in range (at least one of each per part), and the decoding of one read; the same from 4 parts to 48: 11.2 and 11.4 MB for a series read over parts of 2,100 series with 1 KiB of attributes, 10.8 and 11.3 MB for an exemplar read over 1 KiB exemplars, in a debug build (`series_and_exemplar_reads_hold_one_chunk_whatever_the_number_of_parts`) |

## Directory layout

```
<data_dir>/            exclusively locked (flock on the directory itself) for the life of the engine
<data_dir>/manifest/   numbered manifest files
<data_dir>/parts/      one directory per part, of spans, annotations, logs, metric points or profiles (and <id>.tmp while being written)
<data_dir>/wal/        log files
```

## Start-up

Nothing is created, committed, renamed or deleted under `manifest/` or `parts/`
until every check that can refuse the start has passed. The only changes
before that are: creating the data directory, the log's own repair of a torn
tail, its removal of files that lie wholly inside parts (see step 3), and the
manifest crate's removal of its temporary files. In this order; each step
finishes before the next.

0. Validate the arguments: the options and duplicate decoder tags. A decoder
   registered under the annotation tag 0xA1 is `InvalidArgument`.
1. Create the directory if allowed, then lock it: the lock is `File::try_lock`
   on the open directory itself, so no file in it can be deleted to get around
   it, and no `LOCK` file exists. A second `open` is `Conflict`. The lock is
   released by `shutdown` or when the last handle is dropped.
2. Read, without changing: whether a manifest exists. If there is none and
   `parts/` holds any part directory (final or `.tmp`, whatever its id), the
   manifest is lost and the start is `Corrupt`: refusing is the only safe
   answer. If there is none and the database may not be created, `NotFound`.
   Otherwise load the manifest state, and open every live part by its kind: a
   span part through `PartReader` after its format version is checked, an
   annotation part through `AnnotationReader` after
   `check_annotation_format_version`, a log part through `LogPartReader` with
   the part's metadata after `check_log_format_version` (so a log part of
   another format version is refused with the version message, before any file
   of it is looked at), a metric part through `MetricPartReader` after
   `check_metric_format_version`, in the same way. Any failure (another format version, a
   truncated or missing file) stops start-up with the directory unchanged.
3. Open the log with `min_next_lsn = wal_flushed_lsn + 1` (position 0 for a
   database with no manifest yet). The log first removes files wholly below
   that position, as a trim would, so damage in them cannot block the start.
   Then, if the log ends below the position (its files were lost: in healthy
   operation the next record number is never below `wal_flushed_lsn + 1`,
   because records are applied only after they are durable and trimming never
   removes the newest file), the start is `Corrupt` and the message names the
   missing records and `accept_lost_log`. With `EngineOptions::accept_lost_log`
   set, the log is instead renumbered above the position and the records
   acknowledged after the last flush are gone. If the log starts above
   `wal_flushed_lsn + 1` (empty or not) the records in between were
   acknowledged and are gone: `Corrupt`. A new database has nothing to
   refuse here.
4. Check the records to be replayed. Read every record from
   `wal_flushed_lsn + 1` once and check exactly what the replay would refuse:
   not empty, a known tag (a registered decoder's, or the annotation tag),
   decodes, decodes to the span, log, metric or profile table, one
   table for the whole record (for an annotation record: it decodes),
   numbers contiguous, the count as
   expected. Each record's batches are dropped at
   once, so one record's worth of memory is held. Any failure is `Corrupt` and
   nothing has changed. The stage `OpenChecked` is reached only after this
   pass.
5. Only now the disk changes. For a new database, create the manifest and commit
   an empty first version (so a crash during the very first flush, parts on
   disk and no manifest file, is not mistaken for a lost manifest). Then raise
   `next_part_id` above the highest part directory id (final or `.tmp`), so an
   id that ever reached the disk is never handed out again. Only ids below
   `next_part_id + PART_ID_LEFTOVER_WINDOW` (2^32) count: ids are handed out in
   order and only flushes that did not commit leave ids above `next_part_id`,
   so a leftover of this database is close above it. A directory at or above
   that (and any id from `MAX_NEXT_PART_ID` up) is a stray: it never raises
   `next_part_id`, because that would use up the id space and stop every later
   flush; it is an ordinary unreferenced directory and is deleted in step 7.
   The arithmetic is checked.
6. Replay from `wal_flushed_lsn + 1`; each record is `[tag] + bytes`. The
   checks of step 4 are made again as internal-error guards (the decoders are
   deterministic, so they cannot refuse for those reasons). While replaying,
   the buffer is flushed whenever it reaches `buffer_bytes`, so a long log
   needs no more memory than a running engine; the log is not trimmed until it
   has been read.
7. Only after the replay succeeded: delete the part directories the manifest
   does not reference. One of them may be the only decoded copy of data whose
   log record no longer decodes, so it must outlive a refused replay.
8. Start the threads and accept requests. The maintenance thread's first pass
   runs at once, so what expired while the engine was down goes soon.

A refusal is a verdict on what is on disk: log, manifest or parts are damaged
or missing, and the start changes nothing. The one exception is a failure
while working, as opposed to a refusal: an I/O error or a full disk during a
flush made by the replay can leave the start-up half done (some parts written,
some manifest versions committed, the leftovers not yet deleted). That is a
failure, not a refusal, and the next start continues from where it stopped.

## Bucket mode

With `EngineOptions::store` set the manifest and every part live in an object
store (`nwdb-store`). The data directory keeps the log, a node id (`node-id`)
and a bounded local tier: copies of the most recent parts, read from the disk
while they are there and from the bucket after. Without a store nothing in this
section applies and nothing differs from the rest of this document.

**Start-up.** In this order, each refusal before anything on the disk or in the
bucket changes:

0. A start without a store refuses a data directory that holds a `node-id`
   (it belongs to a database in bucket mode), before it creates or changes
   anything. This is the only change to local mode.
1. Refuse a data directory that has a local `manifest/` (it belongs to a
   database in local mode), a bucket with no manifest next to a data directory
   that has a node id, log records or part directories (a wrong URL), a bucket
   with parts but no manifest, and a bucket manifest that names no writer.
2. Decide who this start is, before the log is opened. The node id is the
   random id in `node-id`; the manifest's `writer` is `<node id>:<per-start
   value>`. Same node part: recover as in local mode. No node id and no local
   data, manifest names a writer: this node takes the bucket over, refused
   unless `StoreOptions::take_over`. A node id that is not the writer's (or no
   node id but a log or parts): this node was replaced, refused unless
   `StoreOptions::discard_local_log`. A replaced node takes a new node id (it
   is written after the claim), because an id must not outlive the local state
   it belongs to: otherwise a node that was the writer of bucket B, was moved
   to bucket A, acknowledged records and is pointed at B again would count as
   B's writer and replay A's records into B. This does not cover a bucket that
   was copied (two buckets whose manifests name the same writer): the node id
   cannot tell them apart. A refusal never calls `Wal::open`, which deletes
   files before it checks. Both work on a bucket that has parts: a node with an
   empty disk serves every part from the bucket. The refusal of a take-over
   says, when the manifest has no parts and its log position is 0, that this is
   also what a first start looks like that stopped between its claim and the
   write of its node id, and that `take_over` is then safe.
3. One listing of `parts/` in the bucket must show every file of every named
   part at its recorded size, else the start is refused naming the part and
   file (before any part is opened and before the claim). Then every part is
   opened. A part is local when its directory holds every file at the recorded
   size, remote otherwise (a replaced node adopts no local directory: every
   part is opened from the bucket); a partial or stale directory of a remote part is
   removed once the log has been checked. Remote parts are opened by up to 16
   threads at a time (opening a part costs a few small ranged reads, 10 for a
   span or log part, 6 for a metric part, 2 for an annotation part, more for a profile part); the lists
   of live parts are built in manifest order whatever order the threads finish
   in.
4. A replaced node with the switch now discards `wal/`, `parts/` and `node-id`,
   after every check that can refuse; from here the claim is the only step
   that can still fail (it leaves a node with no id and no data, which the next
   start treats as a take-over). Then open the log and check its records. For a takeover or a replaced node the
   log is empty and starts above `wal_flushed_lsn` (the log's lost-log switch,
   set by the engine for these two cases only), and one line on standard error
   says the previous writer's records after its last flush are not in the
   bucket. `OpenChecked`.
5. The claim, at every start: one manifest commit that sets `writer` and raises
   `next_part_id` to the larger of its value and the highest local part id plus
   one, plus 2^20. A failed claim refuses the start. The gap keeps the ids of
   two process lifetimes apart, so an older process that is still running can
   never write an object a newer one uses. The gap is `StoreOptions::claim_id_gap`
   (leave it alone; tests lower it). A writer that cannot reach the bucket
   reserves new ids at every failed flush attempt, so before ids are reserved,
   if the ones reserved so far are more than half the gap above the
   `next_part_id` of the newest version this process committed, one commit
   raises `next_part_id` over them. The bucket is read first (see "A commit
   that uploads nothing" below); a failed read or commit fails the attempt
   before anything is uploaded; a fenced writer learns it there (`Fatal`). `node-id` is written after the first
   claim succeeded (a crash between the two makes the next start a takeover).
   `IdsRaised`.
6. Replay, then the local sweep as in local mode, then the bucket sweep: one
   fresh listing of `parts/`, and the objects of part ids the manifest does not
   name **and** that are below this start's claim are deleted. A newer writer's
   ids are all above the claim, so a sweep cannot delete what it names. A failed
   delete is reported and does not stop the start.

**Write path.** A flush or merge builds the part locally as before, then
uploads every file to `parts/<20-digit id>/<name>` (the files of a part in
parallel) before the publish gate is taken (`Uploaded`), then commits, publishes
and trims as before. A failure that is not `Fatal` removes the local directory
and the objects that attempt uploaded. A `Fatal` from the commit (another
writer's version exists, or the outcome is unknown) takes the existing fatal
path: the buffer stays, nothing is cleaned up, the flusher and the maintenance
thread do not run again.

**A commit that uploads nothing.** A flush that cannot reach the bucket fails
harmlessly, because its upload fails first. A commit with no upload in front of
it (retention's replacement, a merge that produces no output, the commit that
raises the reserved ids) goes straight to the manifest's create, which after
five attempts with an unknown outcome is fatal. So in bucket mode the engine
first reads the newest manifest version back from the bucket (one `get` of a
small object, counted in `request_counts`); if that fails the operation fails
with an ordinary error, nothing is committed, and the pass or the flush attempt
is tried again later. One window remains: a bucket that goes away between that
read and the create ends in the fatal state. The operator then sees the process
exit with code 1, and a restart is refused until the bucket answers (the claim
needs it). No acknowledged record is lost: they are in the log on the disk and
are replayed at the next start.

**Read path.** Every part reader is opened through the part's `PartSet` (one
source per file, from `nwdb-store`), which the engine keeps with the live part.
A source reads the local file while there is one and the bucket after; from the
bucket an ordinary read goes through one memory cache of 256 KiB blocks shared
by all parts (`StoreOptions::cache_bytes`, default 256 MiB), bytes a reader
keeps (indexes, footers) are fetched exactly and not cached, and the ranges a
row-group or piece read announces are fetched in one request. A failed fetch is
an I/O error for that query only: the part is not marked damaged, the engine is
not fatal, and the same query works when the bucket does. That includes a
connection cut off in the middle of an answer. Only the store's own "not found"
and an answer whose length is not the length asked for are damage. `Engine::request_counts`
gives the calls and bytes the engine has asked of the bucket (`None` in local
mode). Measured on the in-process test bucket: a start from an empty disk makes
4 listings, 1 whole-object read (the newest manifest version), 1 conditional
put (the claim), no upload and no delete, and 10 ranged reads per span part
(so 10 N + 1 reads for N span parts); a
trace by id on an evicted part makes 2 ranged requests (about 10 KB) the first
time and none the second time, while the blocks stay cached.

**The local tier.** `StoreOptions::local_bytes` (default 20 GiB) bounds the
committed parts kept on the disk. A maintenance pass that finds more evicts
whole parts, oldest window first (ties by part id), until the bound holds: the
part's directory is renamed to `<id>.tmp` (a crash then leaves a name the
start-up sweep removes), its files are closed once reads in flight are done,
the directory is removed, and its reads go to the bucket (`PartEvicted`, once
per part). If the removal fails, the `<id>.tmp` directory is left, and the next
pass removes the `.tmp` directory of every live part (a writer's `.tmp` is for
an id that is not live yet, and is not touched). Only parts in the published lists are candidates, so a part is never
evicted before the commit that names it is published. Eviction runs before the
merges of the pass, so merges are chosen among what is on the disk. The bound
is soft: it is applied once per pass, on the maintenance thread, which a long
merge keeps busy. A part never comes back to the disk. A merge plan is not run
when its window has a part off the disk (its inputs would be read twice over
the network, once to check and once to merge): late data for an old window
stays in the small parts it arrived in.

**Deletes.** A replacement (merge or retention) removes the local directory of
a removed part as before, then, after the commit succeeded and the new list is
published, dooms the part's sources and remembers its file names. When the last
holder of the sources lets go (the last snapshot that can read the part), its
id goes on a queue (a drop does no I/O and the queue's lock is a leaf), and the
maintenance pass deletes the objects of all such parts together, in calls of up
to 1000 keys (a part is never split): a call that fails puts its parts back
for a later pass, and the stop flag is looked at between calls. A clean
shutdown tries once more, and starts no new call after 5 seconds; what is left
is found by the next start-up sweep. The pass also prunes old manifest
versions (`Manifest::prune`; the bucket's commit does not). Whatever is left
after a crash, or while a snapshot is held at exit, is found by the next
start-up sweep. So a snapshot taken before a merge or before retention removed a
part, evicted or not, reads it to the end, and its objects go only after the
snapshot is dropped and a pass has run.

**Not built.** The log is not in the bucket: records acknowledged since the last
flush are only on this node's disk. Only one process may write a bucket; a
second one is detected at its next commit, the older stops. A part that left the
disk is not brought back, and a window with a part off the disk is not merged.
Opening is not lazy: every live part is opened at start-up.

## Threads

| Thread | Does |
|---|---|
| log thread (in `nwdb-wal`) | writes and syncs groups, runs callbacks in order; its callbacks only push to a queue |
| applier (`nwdb-applier`) | pops results in log order, inserts into the buffer, calls `on_durable` outside every lock |
| flusher (`nwdb-flusher`) | waits for the size or age trigger, then flushes; after a failed flush waits one second before retrying |
| maintenance (`nwdb-maintenance`) | wakes every `maintenance_interval` (default 10 s) and after every flush, and runs one pass: it retries directory deletions that failed, applies retention, (in bucket mode) evicts parts from the local tier, then merges parts until the policy finds nothing to merge, applying retention again between merges once an interval has passed (see Retention and Compaction), and (in bucket mode) deletes the objects of removed parts nobody reads any more and prunes the manifest |
| callers | `flush()` runs on the calling thread, serialised with the flusher by a gate; it checks the closing state after taking the gate. `run_maintenance()` runs one pass on the calling thread, serialised with the thread |

One mutex (`Core`) holds the visible state and counters, and is held only to
move pointers, never across I/O. A snapshot is a dozen `Arc` clones taken under
it (the part list, the split map, the buffers of spans, of annotations, of
log rows, of metric points and of profile samples, each an active and a
frozen one, the annotation part list with its window index, the log, metric
and profile part lists; the frozen ones only while a flush runs). The only blocking calls in the log's callback path are the queue's short
lock; the log is never called from a callback.

Three more mutexes order the long operations: the flush gate (one flush at a
time), the maintenance gate (one pass at a time) and the publish gate (a
manifest commit that changes the part list, together with the publish that
follows it; see Replacing parts). Where a thread needs two, it takes them in
the order flush gate or maintenance gate first, then the publish gate, then
the core mutex. The publish gate is never held while parts are written or
directories are deleted (the flush gate is held for a whole flush and the
maintenance gate for a whole pass); a flush that fails after taking it
releases it before it removes the directories it wrote.

`Engine` is a cheap clone. `shutdown()` stops accepting and, in the same step,
tells maintenance to stop (the pass flag and the merge stop flag), waits for
every accepted request to be acknowledged, stops the flusher (a request in
flight may need a flush), waits for the maintenance thread, then takes the maintenance gate and the flush gate and holds them while
it flushes, shuts the log down, stops the applier and releases the lock; a `flush()` that raced with it finishes before it or finds
the engine closed, so nothing is written after the lock is gone. A second
concurrent `shutdown()` waits for the first to finish. Dropping the last handle
does the same without the flush (what is acknowledged is in the log), and if the
last handle is dropped by a callback running on an engine thread, the cleanup
runs on a separate thread rather than joining itself.

**How long shutdown can wait for maintenance.** A pass looks at the stop flag
between its steps (and compaction between its merges), and shutdown sets it
in the same critical section that refuses new requests, before it waits for
them, so no merge is started once ingest is refused; a merge that is running is
asked to stop and ends at the next place it reads the flag (see The stop flag),
except one whose output is already written, which is finished (an open and a
commit are left). Shutdown waits for the step in progress and no more. A step is one
manifest commit together with the publish that follows it (a file write and two
syncs; the split map is rebuilt before the gate, see Replacing parts), or the
deletion of one part directory, or a stretch of a merge that cannot be
interrupted. A merge in progress is abandoned: `merge_parts` checks the stop
flag before it verifies each input and before each chunk
(`MergeOptions::chunk_bytes`, 32 MiB of rows by default), removes its output and
returns `Unavailable`. Verifying one input (a sequential read of its files) and
the writer's `finish` at the end are not interrupted, so shutdown waits for the
longer of those and one chunk, not for one chunk in all cases. A merge that has already written its output is finished: shutdown then
waits for one open, one commit and one publish. No further merge is started.
In bucket mode the objects of removed parts are deleted in batches, the stop
flag is looked at between batches, and the drain at shutdown starts no batch
after 5 seconds; a batch that has started is bounded only by its own call
deadline (the retry budget, 20 s, when the bucket is down). If shutdown arrives while a replacement is deleting its directories, the ones
not yet reached stay on disk, unreferenced; the next start-up deletes them. A
pass that is waiting for the publish gate waits for a flush's commit and
publish, which is the same order of time. Nothing in a pass waits for ingest,
for queries or for a flush's writing of parts.

## The flush

`do_flush` (one at a time):

1. **Freeze.** Under the core lock, refuse (fatal) if a frozen buffer (of
   spans, annotations, log rows, metric points or profile samples) is already
   present, then move the whole active buffer, spans, annotations, log rows,
   metric points and profile samples together, to the frozen slots (they stay
   visible to queries) and record `applied_lsn`. Because requests enter the
   buffers in log order under the same lock, every log position up to
   `applied_lsn` is in a frozen buffer or in a part, and the position is
   always a contiguous prefix. There is nothing to flush only when all
   five active buffers are empty and `applied_lsn` equals `flushed_lsn`; a
   buffer that holds only annotations, only log rows or only metric points is
   flushed like any other, by size, by age or on demand.
2. **Group.** Sort the frozen rows by trace and span id, drop duplicate
   `(trace, span)` pairs (the row with the smallest `arrival` stays, then the
   first in batch order), order each trace's spans by
   `(start_ns, span_id)` and the traces by `(earliest start, trace id)`. A
   trace's window is `window_start` of its earliest span in this buffer.
   **Annotations.** The frozen annotations are reduced to one record per
   identity (the largest `arrival`), by sorting and picking references into
   the frozen buffer: nothing of the buffer is copied, so the flush needs 8
   bytes per annotation on top of the buffer, not a second copy of it. Each
   record goes to a window, the one that **ends last** of: the window its
   trace's rows go to in this flush, if the trace has rows in it, and the
   windows of the live span parts that hold the trace. The end of a window is
   `window_start_ns + window_ns` in wide arithmetic, exactly what retention
   compares with the clock; on equal ends the larger start. The window that
   ends last, because it is the one retention removes last, whatever the
   widths of the windows (`window_ns` can differ between two runs on one
   directory): an annotation must never be in a window that expires before
   the window of an earlier annotation of its identity, or removing the older
   window later would bring an overwritten value back. (Ordering by start
   would not do: a window that starts later can end first when the widths
   differ.) The windows of all annotated traces are found together: the
   annotated trace ids are sorted once, the live span parts are walked in
   descending order of window end, and in each part the ids not yet placed
   that lie inside the part's id range are looked up in its sorted trace index
   with one forward (galloping) walk; an id is placed at its first holder, or
   as soon as this flush's window for it ends no earlier than the part being
   walked. The cost is the annotated traces times the parts that can hold
   them, with no per-trace search from the start of each index, and a part is
   asked only about the ids in its range. With ids that fall evenly over the
   parts' ranges (random trace ids) the range pruning does not help, and the
   walk costs about annotated traces times parts / 2 index probes (a trace in
   the part at rank `r` in the walk costs `r + 1`); with ids that are
   grouped by window, as ids made in order are, it costs about one probe per
   annotated trace. If no window results (the trace is in no live part and
   has no rows in this flush) the annotation is dropped, and that is the only
   rule that drops one; the number of drops becomes part of
   `annotations_dropped` at the publish, so a flush that fails and is retried
   counts nothing twice. The list the decision is based on is read together
   with the engine's retention epoch (see step 4).
3. **Write parts.** Reserve fresh part ids from the manifest, one per window
   of spans, one per window of annotations, one per log part and one per
   window of metric points and one per profile part (see below), in one
   reservation. For each window
   write one part through `PartWriter` in `parts/<id>.tmp`, which syncs and
   renames it to `parts/<id>`. Open a `PartReader` for it. The part writer is
   given `EngineOptions::splitter` and `EngineOptions::dedup_window_bytes`:
   with a splitter, the large text of the raw columns is cut out of the rows
   and stored once per part in the part's piece store (see `nwdb-segment` and
   `nwdb-payload`); without one every value stays in its row. Either way a read
   returns the original bytes, so nothing else here depends on it. The memory
   of a flush is the buffer being written plus, for the part being written,
   its row group and its de-duplication window (64 MiB by default), plus 8
   bytes per frozen annotation for the references that reduce them (a test
   pins that a flush of annotations peaks well below a second copy of them).
   After
   the span parts, one annotation part per window that received annotations
   is written through `AnnotationWriter` (records in identity order, no
   splitter: annotations are small) and opened with `AnnotationReader`.
   Last come the log parts: the frozen log rows are sorted by
   `(time_ns, arrival, seq)` (a key is unique), cut where
   `window_start(time_ns, window_ns)` changes and at 10,000,000 rows, and each
   cut is written through `LogPartWriter` (it refuses rows out of order or out
   of its window, and the engine never offers them) and opened with
   `LogPartReader`. The sort holds 32 bytes per row (the key and the place of
   the row in the buffer), not a copy of the text; the rows of a part are
   gathered from the buffer into batches of the batch limits, one batch at a
   time. After them the metric parts: the frozen points are sorted by 48-byte
   keys, the copies of a point are dropped and one part is written per 2-hour
   window through `MetricPartWriter` and opened with `MetricPartReader` (see
   Metrics, "Flush"). `Stage::PartWritten` is called once per part of any
   kind: span parts first, then annotation parts, then log parts, then metric
   parts.
4. **Commit.** Take the publish gate. A flush that carries annotations then
   compares the retention epoch with the one it read in step 2. The epoch is a
   counter that a replacement by retention increments, in the step that
   publishes it, whenever it removed at least one span part (a merge does not
   move it: the merged window keeps its content, and the traces in it; a
   retention replacement that removes only annotation or log parts does not
   move it either, as where an annotation is stored depends only on which span
   parts exist). If it moved, a
   replacement removed span parts after the decisions of step 2 were made, and
   nothing here can tell which decisions it changed (a window the annotation
   was sent to may have lost the trace, or the trace may live on only in a
   window that was not considered), so the flush does not repair them: it
   fails with `Unavailable` before the commit, its directories are removed,
   both frozen buffers are put back in order and nothing is committed or
   counted, which is the ordinary path of a failed flush. The flusher tries
   again after its retry delay, and the attempt decides every window again
   from the list as it is then. A flush without annotations does not look at
   the epoch. Retries are bounded: an attempt fails only if a replacement that
   removed span parts was published during it, a pass makes such a replacement
   at most once per `maintenance_interval` (and once at its start), and one
   needs expired parts, which it removes: a second failure in a row needs new
   expired parts, from the clock passing another window or from late data
   flushed into an expired window, and retention that has nothing left to
   remove does not move the epoch. Under the gate, then, the windows are the
   ones decided from the list the commit extends. Then one manifest commit adds all the
   parts, span, annotation, log, metric and profile parts, and sets `wal_flushed_lsn`
   to the frozen position. A log, metric or profile part needs no epoch check: its
   window depends only on its own rows. The gate is taken only now, after the long work of step 3.
   A flush that carries only annotations commits too, even when every
   annotation was dropped (the commit then only moves `wal_flushed_lsn`), and
   rotates and trims the log as after any flush.
5. **Publish.** Build the new part list and split map (outside the core lock,
   in memory, from the list the last replacement left; see Replacing parts),
   then under the core lock replace the part list and the
   split map, the annotation part list and its window index, the log, metric
   and profile part lists, and clear all five frozen buffers in one
   step, so a snapshot sees the data, annotations, log rows, metric points and
   profile samples included, exactly once and its map matches its parts. Then release the
   publish gate.
6. **Rotate and trim.** `Wal::rotate` starts a new log file at the current
   write position (nothing happens if the newest file holds no records), then
   `truncate_before(wal_flushed_lsn + 1)` removes the files wholly inside
   parts, only after the commit returned `Ok`. A trim never removes the newest
   file, so without the rotation the records of this flush would stay in it
   until it reached `max_file_bytes` (256 MiB by default): a benchmark found
   134 MB of log on disk after everything had been flushed. After a flush with
   no ingest in between, `wal/` holds one file of 20 bytes (its header). Records
   that arrive between the freeze and the rotation stay in the old file, which
   the next flush removes. The same rotation and trim run when a flush finds
   nothing to write, so a log that is all flushed (the state older versions
   left) is cleaned too, and at shutdown. The data is in parts whatever
   happens here, and a failure is recorded in `stats().last_error`:
   - If the new log file cannot be created (a full disk, say), the log keeps
     writing to the current file, whose records are intact, nothing is
     poisoned, and ingest goes on. The flush returns the error (it is not
     `Fatal`), the trim still runs, and the next flush tries the rotation
     again. While the buffer is empty the flusher tries it every second: below
     the floor of free space no request comes that would lead to a flush, and
     the old file may be what takes the space. A line on standard error says so
     once until it works.
   - If syncing the current file fails, that is a failed sync like any other:
     the log is poisoned and the engine is in the fatal state at once, not at
     the next ingest, and the flush returns `Fatal`. A restart recovers from
     the log.
   - A failed trim is only recorded; the next flush tries it again.

What a crash leaves, and why recovery is right. The stage names are those of
`EngineOptions::stage_hook` (below); the crash tests abort the process at each
and check the column "On disk":

| Crash at / during | On disk | Recovery |
|---|---|---|
| `FlushFrozen` (freeze, group) | nothing new | replay from the old `wal_flushed_lsn` rebuilds the buffer |
| a part write, `PartWritten` | `<id>.tmp`, maybe finished parts, manifest unchanged | the leftovers are unreferenced; `next_part_id` is first moved above them; replay rebuilds the buffer; then they are deleted |
| `AllPartsWritten` (before the commit) | finished parts the manifest does not know | same: never reused, data replayed, then deleted |
| the commit | the new manifest file either exists or not (create-if-absent link, directory sync) | not there: as above. There: parts are referenced and `wal_flushed_lsn` covers them, so replay starts after them |
| `Committed`, `Published` (before rotating) | parts referenced; log files wholly inside parts | replay starts at `wal_flushed_lsn + 1`; `Wal::open` removes the obsolete files first, damaged or not |
| the rotation | a `wal-<n>.log.tmp` that is being written, or a new file holding only its header after the old files | the log opens either way: `open` removes the temporary file; a header-only newest file is an ordinary newest file with no records, numbered after the last record |
| `LogRotated` (before trimming) | as after `Published`, plus the new file | same as above |
| trimming | a prefix of the old files removed, oldest first | the log is still contiguous and covers `wal_flushed_lsn + 1`; it may consist of the header-only file alone, which starts exactly at `wal_flushed_lsn + 1`: that is a healthy log, not a lost one |
| `Trimmed` | nothing obsolete | nothing to do |

The invariants behind the table: `wal_flushed_lsn` only moves in the same
commit that makes the data live, and the log is only rotated and trimmed after
that commit returned. A record is therefore always in the log or in live
parts, and replaying from `wal_flushed_lsn + 1` never replays something already
in a part.

A non-`Fatal` error in steps 2 to 4 puts the frozen buffers, spans,
annotations, log rows and metric points, back in front of the active ones
(nothing is lost, and the annotations, log rows and metric points keep their
order), removes the parts this
attempt wrote, of every kind, and the retry uses fresh ids. `Fatal` from the log, the manifest or a part writer
puts the engine in the fatal state: ingest and flush return `Fatal`, pending
callbacks get `Fatal`, reads keep working on what is visible, nothing is
retried. A restart recovers from the log and the manifest.

A panic while writing or committing (after the freeze) is caught and treated
as `Fatal`: the frozen buffer stays visible, no later flush can freeze over it
and commit a position that covers records not in a part, and a restart recovers
from the log. A panic in the stage hook after the commit is ignored.

## Replacing parts

Parts are immutable and a flush only adds them. Everything that takes parts
away (retention and merging) goes through one internal operation,
`Inner::replace_parts(remove: &[u64], add: Added) -> Result<Replaced>`: the ids
of live parts to remove, of any kind, and `Added { spans, annotations, logs,
metrics, profiles }`, zero or more new parts of each kind, each already written to
`parts/` with its `PartMeta` and an open reader (`PartReader`,
`AnnotationReader`, `LogPartReader`, `MetricPartReader` or `ProfilePartReader`; ids reserved with
`manifest.reserve_part_ids`, one id space for all kinds). It is "replace these
by those". Every id in `remove` must be live in exactly one of the five lists
(span parts, annotation parts, log parts, metric parts, profile parts),
otherwise the call is refused as below. There are five lists but one edit, one commit and one
publish:

1. **Commit.** One manifest commit that removes and adds them, parts of all
   kinds in the same edit.
2. **Publish.** The new span list, a split map that matches it, the new
   annotation list and its window index, and the new log, metric and profile lists
   replace the old ones in one step under the core lock. A snapshot sees the
   state from before or the state from after, each with its own map; never a
   removed part and its replacement both present or both absent, and never one
   kind changed without the others (a window's spans without its annotations,
   logs or metric points after all were removed together, or a merged part
   missing). The span list and the map are built before the gate is taken (see
   below); the annotation, log, metric and profile lists are small and are rebuilt under
   the gate from the lists as they are then, so parts of those kinds that a
   flush published in the meantime stay.
3. **Delete.** The directories of the removed parts are deleted, one at a
   time, and `parts/` is synced.

Rules:

- **A flush and a replacement never interleave.** The publish gate is held from
  just before the manifest commit to the end of the publish, by a flush and by
  a replacement alike. Each therefore reads the list the other left, and each
  commit's edit is valid against the state it was built from. Nothing long
  happens under it: a flush takes it only after its parts are written, a
  replacement only after its span list and split map are built, and deleting
  directories comes after it is released. The part list stays in part
  id order whichever of the two published first (a replacement can reserve an
  id, a flush then reserve and publish higher ones, and the replacement publish
  last).
- **Before the commit an error changes nothing.** An id in `remove` that is not
  live, or listed twice, is `InvalidArgument`, and so is anything the manifest
  refuses (such as a new part whose id is live). The stage hook is called at
  `BeforeReplaceCommit` after these checks, with the publish gate held and
  just before the commit; an error it returns is handled as if the commit had
  failed with that error (a panic in it is a panic of the pass, which is
  fatal). The new parts are then not
  live; their directories stay the caller's to delete, and a restart deletes
  them otherwise. `Fatal` from the manifest puts the engine in the fatal state
  as it does in a flush.
- **After the commit the replacement is done.** A failure to delete a directory
  is returned in `Replaced::deletion_errors`, recorded in the statistics by the
  pass, and the directory is kept in a list that the next pass retries (the
  directory is unreferenced, so a restart removes it too). A stage hook's
  result or panic after the commit is ignored.
- **Old snapshots are not disturbed.** A snapshot taken before the removal reads
  the removed parts, of any kind, from files its readers hold open, so a read never fails
  because a directory is gone. A directory that is already gone when the
  deletion gets to it is not an error.

The split map stores positions in the part list, so it is rebuilt for the new
list, in memory, outside the core lock and **before the publish gate is
taken**, from the list the replacement sees then. The step costs the traces of
the added parts times the number of live parts (see below); with 700 live
parts and a merged window of a million traces that is hundreds of millions of
steps, which must not block flushes, so the gate is taken only afterwards.
Under the gate the replacement reads the list again. A flush may have published
in between, and only a flush can have: replacements are made only by a
maintenance pass (retention and merging), passes run one at a time, and so no
other replacement can run between the build and the publish. The list now is
therefore the list seen plus the parts a flush added, and the replacement adds
those to the list and map it built, which costs what a flush's own publish
costs (the added parts' traces against the other parts). If the list is not
that (a part seen is gone, or a part to remove was added since), the
replacement is refused before its commit and changes nothing; this does not
happen while the rule above holds. The stage `ReplaceMapBuilt` marks the point
between the two steps, and a test publishes a flush there and compares the
resulting map with one built from scratch. The annotation list needs none of
this: a flush only adds to it, so the list under the gate is the list that
results from removing the ids and adding the new parts, whatever a flush
published meanwhile (a test flushes annotation parts into the window being
replaced while the replacement waits at `ReplaceMapBuilt`, and none is lost).

How the map is rebuilt:

- The old map is renumbered: each of its entries (one per split trace) loses
  the holders that were removed, is mapped to the new positions, and is
  dropped if fewer than two holders are left. Cost: the number of split
  traces; no part is read.
- For the added parts, the same merge over their sorted trace indexes and a
  galloping step in every other part's index as a flush does: the added parts'
  traces times, per other part, a step of at most the logarithm of its size
  over those traces. With nothing added (retention) there is no such step.
- Allocating the new list costs the number of live parts.

So a removal costs the number of live parts plus the number of split traces,
and a merge adds the traces of the merged part times the number of live parts
(with the logarithm above). None of it is done under the gate except the parts
a flush added in the meantime.

Crash points. The stage names are those of the stage hook; the crash tests
abort the process at each and reopen. Start-up deletes the directories the
manifest does not reference after the replay, and a part id that reached the
disk is never reused, so no new rule is needed:

| Crash at / during | On disk | Recovery |
|---|---|---|
| before the commit (`BeforeReplaceCommit`, or any earlier step of a merge) | the new parts' directories, unreferenced; the old parts live | the new directories are deleted at start-up; nothing was removed |
| `ReplaceCommitted` (after the commit, before the publish) | the manifest has the new list; the removed parts' directories still exist, unreferenced | the manifest decides: the removed parts are gone, the new ones live; the leftover directories are deleted at start-up |
| `ReplacePublished` (before any deletion) | as above | as above |
| `PartDirDeleted` (once per directory; in the middle of deleting several) | some of the removed directories deleted, the rest unreferenced | the rest are deleted at start-up |

The rows hold for every kind: the directories of span parts, annotation parts,
log parts and metric parts, removed or new, are all "parts" to the manifest, and one edit
changes them together, so after a crash either every removed part of every kind
is still live or none is.

After each crash the database reopens with exactly the surviving data (what
the manifest lists, plus the log's records after `wal_flushed_lsn`), and
nothing acknowledged is lost: a replacement does not touch `wal_flushed_lsn`
or the log.

## Retention

`EngineOptions::retention` is `None` (keep everything, the default) or a
duration. A part, of any kind (span, annotation, log, metric or profile part), is
expired when its whole time window is older than the retention:
`window_start_ns + window_ns <= now - retention`, computed without overflow (a
metric part's window is `METRIC_WINDOW_NS`, two hours, whatever `window_ns`
is). A maintenance pass removes all expired parts of all kinds with one
replacement, in one manifest version, so retention is atomic for queries: a
snapshot sees the expired parts or not, never some of them, and never a
window's spans without its annotations, logs, metric points or profiles or the other way
round (tests read the manifest versions: the span parts, the annotation parts,
the log, metric and profile parts of the expired time go in one). The expired
set is decided in one place, by the replacement and from the cut-off alone (the
pass only checks that something is expired, in any of the five lists, and
hands the cut-off over): every live part of any kind whose window ends at or
before it, taken from the span list the replacement is built on and, under the
publish gate, from the parts a flush published since and from the annotation,
log, metric and profile lists as they are then. A flush
that publishes at any time before the gate closes, even between the pass's
check and the replacement's first look at the list, so has its parts in an
expired window removed with the rest, and the window goes whole.
`retention_parts_removed` counts the parts the commit removed. The clock is `EngineOptions::clock` (Unix nanoseconds; a
test facility like the stage hook), by default the system clock. A retention
of zero and a `maintenance_interval` of zero are refused by `open`.

**A part, and so every trace in it, is kept until its window has ended and
the retention after that has passed, and is removed at most one maintenance
interval plus the length of one step of a pass after that.** The window of a
part is the window of the earliest span of each trace in the flush that wrote
it, so a span does not necessarily start inside its part's window: a trace
that is longer than a window, or has spans that arrive late, has spans that
start after the end of the window of the part that holds them. Retention goes
by the window, not by the start of each span: **a trace is removed with the
window of its earliest span in that flush**, and a span that starts much later
than that can be removed while it is younger than the retention.

The bound on how late a removal is: retention runs at the start of every pass,
and in a pass that merges, again before a merge whenever `maintenance_interval`
has passed since it last ran, together with the retry of deletions that
failed. Passes start at least every `maintenance_interval` (and after every
flush). So two runs of retention are never further apart than
`maintenance_interval` plus one step, where a step is the commit and publish of
a replacement, the deletion of one directory, or one merge (the longest, see
the bound on shutdown). A part that has expired is therefore removed no later
than `maintenance_interval` plus one step, plus its own commit and deletions,
after its window plus the retention has passed. A pass that keeps finding
merges (steady flushes into a busy window) does not hold retention back by
more than that. On top of that comes the age of data in the buffer: a part is
written when the data is flushed, up to `flush_interval` after it arrived.

What this means for particular data:

- **Data that is already expired when it arrives** is nothing special: it is
  logged, acknowledged, visible to queries while it is in the buffer, written
  by a flush into a part like any other, and removed by the first pass after
  that. It leaves queries one flush and one pass after it arrived.
- **Log records** follow the same two rules. A log record is filed by its own
  time (`window_start(time_ns, window_ns)`), so its part expires with its
  window; a record with a trace id is not placed by its trace, and a trace can
  outlive its logs or the other way round. Logs need no retention epoch: the
  window of a record depends on nothing that retention can change.
- **Data with timestamps in the future** is kept until its window ages out: its
  part is not expired until `now` has passed the end of its window plus the
  retention. A sender whose clock is a year ahead has its data kept a year
  longer.
- **A trace is cut by window.** A part holds the traces of one window of one
  flush, each in the window of its earliest span in that flush's buffer; its
  other spans go with it, whenever they start. Retention removes parts, so a
  trace whose spans were flushed into different windows (late spans, a trace
  longer than a window) can lose its older part and keep the newer one;
  queries then return what is left.
- **The buffer is not touched.** Data in the buffer, expired or not, is
  removed only after a flush has written it into a part.
- **An annotation lives as long as the window that ends last among those that
  held its trace when it was flushed**, because that is the window of the
  annotation part it was written to (see The flush). It goes with that window,
  and nothing else decides: an annotation flushed into the window of a trace's
  earlier-ending part expires with that window even if a later-ending window
  still holds part of the trace (it is then gone while the trace is still
  readable), and an annotation flushed into the later-ending window outlives
  the earlier one. The window rule is what keeps an overwritten value from
  coming back: of two records of one identity the newer is never in a window
  that ends before the other's, whatever the widths of the windows, so
  expiring the earlier-ending window can take the older record and never the
  newer one alone. An annotation part is committed only into a window decided
  from a part list that no retention replacement has changed since (the
  retention epoch, see The flush, step 4); if one has, the flush fails and
  decides again. So the window of a committed annotation holds its trace, in a
  live span part or in the flush's own, at the commit, and a record is counted
  in `annotations_dropped` only by the rule of the decision: no live span part
  and no row of the flush holds its trace (the data it is about has expired).

Statistics: `maintenance_passes` (every pass counts, failed ones too),
`retention_parts_removed` and `last_maintenance_error`. A pass that fails
records its error there (a later success does not clear it, like `last_error`)
and the next pass tries again; a failed step does not keep the later steps of
the pass from running.

## Compaction

Every flush writes one small part per window, so a window that keeps receiving
data ends up as many small parts and every query opens all of them, while a
window that has stopped receiving data should be one part. A merge is
`nwdb_segment::merge_parts`: the parts of one window become one part in which a
trace split over the inputs is one run, a span that occurs more than once is
kept once (the copy that arrived first, the one with the smallest `arrival`,
wins; the order of the inputs only breaks a tie) and text is shared across the inputs and
never rebuilt. Annotation parts are merged too, by
`nwdb_segment::merge_annotation_parts`: the annotation parts of one window
become one part holding, of each identity, the record with the largest
`arrival` (see below for what is kept). Log parts are merged by
`nwdb_segment::merge_log_parts`: one part in key order holding every row of the
inputs, none dropped (a log row has no identity beyond its key). Metric parts
are merged by `nwdb_segment::merge_metric_parts`: one part as a flush of every
input's points would write it, a point with copies in several inputs kept once,
the copy of the earliest input (see Metric parts below for what that needs of
the policy). **The kinds are
never mixed**: a merge has inputs of one kind and one window. `EngineOptions::compaction` (`CompactionOptions`, validated by
`open`) holds the settings; `compaction.rs` holds the policy.

**The policy** is a pure function of the live parts: for each part its id, kind,
window, size on disk (the sum of the files in its metadata), pieces of text,
rows (log parts only), level and how long ago it became live in this process (parts the manifest listed at start-up count
from start-up, and a merged part from the moment it was published). It returns
at most one merge, of parts of one kind in one window; a merge never crosses
windows or kinds. The parts are grouped by (kind, window), and every rule below
is applied to one such group: the span parts, the annotation parts, the log
parts, the metric parts and the profile parts of a window are five groups, each with its own
count, its own tiers and its own "quiet" (a metric window is two hours wide
whatever `window_ns` is, so it is a window of its own anyway). The size of an annotation part is its file size from `PartMeta.files`.

- **Tiered.** Within a window, sort the parts by size. If some run of at least
  `min_parts` (4) parts has its largest at most `size_ratio` (4) times its
  smallest, merge the first such run (the smallest parts), at most `max_parts`
  (32) of them, smallest first. Each byte is then rewritten once per tier it
  climbs, about `log(window size / flush size)` times, not once per later
  flush: a simulation of 4,096 flushes into one window (the unit test) rewrites
  5.9 bytes per byte ingested and never holds more than 13 parts.
- **Final.** If a window has at least two parts and none became live less than
  `quiet` (60 s) ago, merge the smallest `max_parts` (32) of them, smallest
  first. A window of many parts (after a period with compaction off there can
  be thousands) is then merged in steps of at most 32 inputs, each step taking
  the next smallest, until it is one part; a merge looks up every trace of
  every input, so one merge of thousands of inputs would be very slow and
  shutdown would wait for it. The output of a final merge counts as live
  since its youngest input became live, so as quiet as they were, and the
  window goes on to its next step at once instead of after another `quiet`
  (the output of a tiered merge counts from the moment it was published).
  This leaves one part per window once the window has stopped receiving data.
  It does not look at the event time of the window: data may be loaded long
  after it happened.
- **Byte cap.** No merge takes more than `max_input_bytes` (4 GiB) of inputs:
  the largest candidate is dropped until it fits, and a window with fewer
  than two left falls to the pair rule (see the row cap below), and is skipped
  only if no pair fits. When more than one limit (row cap, piece ceiling,
  byte cap) is passed at once, they are handled in that order, one candidate
  at a time.
- **Piece ceiling.** A part holds at most `max_pieces` pieces of text (the
  writer's ceiling, 16,777,216); text past it is stored inline and cannot be
  searched. A merge whose inputs have more pieces between them than that would
  change what a search finds, so it is not chosen: the candidate with the most
  pieces is dropped until the pieces fit, and a window with fewer than two left falls to the pair rule, as
  for the byte cap. Such a window stays in more than one part
  (`windows_with_many_parts` counts it), and nothing is retried, because
  nothing is attempted. The piece count of a part is `meta.payload.pieces`; the
  the ceiling is the one the engine writes parts with
  (`EngineOptions::max_pieces`, a test facility). It does not concern
  annotation parts, which have no pieces.
- **Row cap.** A log part holds at most `MAX_LOG_PART_ROWS` (10,000,000) rows,
  so no merge takes log inputs whose rows add up to more: the same shape as the
  piece ceiling, the candidate with the most rows is dropped until the rows
  fit (so a few parts of many rows and small size on disk do not keep two small
  ones from being joined) and a
  window with fewer than two left falls to the pair rule below; one with no
  legal pair is skipped, nothing is attempted and nothing is retried. A window with more rows than the cap stays in several parts.
  The candidates are cut by the limits one at a time as above; if that leaves
  fewer than two (two limits can interact: the part dropped for its rows may
  be the one that fits with another under the pieces), the pair of the
  candidates (at most `max_parts` of them) that fits every limit and has the
  fewest bytes is merged, the earlier pair on a tie, and only a window with no
  such pair is left alone.
  `windows_with_many_parts` counts a window of log parts only if the policy
  itself finds a merge for it, with quiet time and back-off ignored (the
  counter calls the same function that chooses the merge): a window in which no
  two parts can be joined under the row cap, the piece ceiling and the byte cap
  is not counted, because nothing more will happen to it and the counter is
  what a script waits on. The counter and the policy agree on what is
  mergeable, which is not the same as what will be merged: a window marked
  damaged after a merge found a corrupt input is still counted (the counter
  does not look at the mark) and is not merged again until the next start. An
  operator sees it as `windows_with_many_parts` staying above zero with
  `last_compaction_error` naming the parts and saying "damaged data: this
  window is left alone until the next start". It does count a window of span parts held back by the
  piece ceiling, and one of annotation parts, as before: a test pins that for
  spans, and the rule for them is unchanged.
  The segment crate refuses a merge past either limit before it writes
  anything (`InvalidArgument`), which the policy makes unreachable; if one were
  refused, it fails like any merge (below): the window backs off.
- **Metric parts** are walked newest first (by part id) instead of smallest
  first, so a merge of them always takes the newest parts of its window. A read
  keeps the first copy of a metric point in snapshot order, parts by id (see
  Metrics); span and log rows carry an `arrival` that decides between copies
  wherever they are, a metric point carries nothing of the kind. The merged
  part gets an id above every live part, which is the place the newest parts
  had, so the order of the copies is unchanged. The rules keep to that: the
  tiered run must start at the newest part (it is the newest `min_parts` to
  `max_parts` parts, within `size_ratio` of each other), the final rule takes
  the newest `max_parts`, the byte cap leaves out the oldest, and there is no
  pair to fall back to. They have no pieces and no row cap. In the simulation
  of 4,096 flushes into one window (the unit test) this rewrites under seven
  bytes per byte ingested and never holds more than 25 parts. The final rule
  costs more than for spans: a quiet window of more than `max_parts` parts is
  merged newest first, so each step rewrites the output of the step before,
  about `parts / max_parts` rewrites of the window instead of one.
- Among the groups that qualify, the one with the most parts goes first, across
  kinds (the oldest window on a tie, span parts before annotation parts before
  log parts before metric parts within one window), so no kind starves another. Groups that are backing off
  or damaged are left out: **the failing and damaged groups are remembered per
  (kind, window)**, so an annotation part that cannot be merged does not stop
  the span merges of its window, and the other way round.

One huge part and many tiny ones: the tiny ones are merged among themselves and
climb tiers; the huge one is in a run only when `min_parts - 1` other parts are
within `size_ratio` of it, so it is rewritten once per roughly three quarters
of its own size in new data (the simulation: a part of 1 MB with 10 MB of late
data in parts of 1 KB is rewritten twice, and 6.1 bytes are rewritten per byte
ingested). The final rule rewrites it once more when the window goes quiet.
**A late small part for a window that was merged into one is merged into it
after the quiet period, which rewrites the whole window: late data that
arrives less often than `quiet` costs one rewrite of the window each time.**
That is the price of one part per window; lengthen `quiet` to batch late data,
or switch compaction off for a database that is loaded in arbitrary order.

**The pass.** Retention runs first, so a merge that starts at the beginning of
a pass never works on a window that was already expired then. This holds
at the start of the pass only: a window can expire while the pass runs
(retention runs again before a merge once `maintenance_interval` has passed),
and a merge may then work on a window that has just expired; its output goes
with the next retention. Then, until the policy returns nothing or shutdown asks maintenance to
stop (retention and the retry of deletions run again before a merge once
`maintenance_interval` has passed since they last ran; see Retention):

1. the policy chooses a merge;
2. the stage `MergeStarting` is called and an id is reserved (for metric parts
   after the check below); then, by the kind of the plan,
   `merge_parts` (span parts), `merge_annotation_parts` (annotation parts),
   `merge_log_parts` (log parts) or `merge_metric_parts` (metric parts) with
   the inputs oldest first (by part id; the order decides only between
   copies of a span, or records of an identity, with the same `arrival`, and
   for metric parts which copy of a point is kept), the
   window of the inputs and a level one above the highest input level; the
   span, log, metric and profile merges also get the writer options a flush uses (`splitter`,
   `dedup_window_bytes`, `max_pieces`); all get the stop flag;
3. a reader is opened on the result (`PartReader::open`,
   `AnnotationReader::open`, `LogPartReader::open` or `MetricPartReader::open`)
   and the stage `MergeWritten` is called;
4. `replace_parts` replaces the inputs by it (see Replacing parts), in the
   list of its kind.

The kinds share everything around the merge call itself (the id, the level,
the stages, abandoning the output, the replacement, the statistics, the failure
handling below); only the input list, the merge function and the reader that
opens the result differ.

A merge holds no lock while it reads and writes; only step 4's commit and
publish hold the publish gate, as a flush does. Flushes, queries and retention
go on during a merge (a part a flush added meanwhile to the same window is not
an input and is merged by the next round of the loop). A merge of metric parts
also takes the flush gate for a moment in step 2: with it held, no flush is
between taking its ids and publishing, and the merge checks that no part of its
window with an id above its oldest input was published since the policy chose
(such a part would hold later copies than the inputs, and the output's id would
put it before them). If one was, nothing is merged and the loop chooses again,
with that part among the newest (`a_merge_chooses_again_when_a_flush_publishes_a_newer_part_of_its_window`
makes a flush publish at `MergeStarting`). Otherwise the id is reserved before
the gate is let go, so every later flush has higher ids. The inputs stay live
throughout, because only maintenance removes parts and passes run one at a
time. Snapshots taken before the replacement keep reading the inputs from open
files.

**Crash points of a merge and its replacement.** Nothing needs a rule beyond
those of Replacing parts: a part id that reached the disk is never reused and
start-up deletes the directories the manifest does not reference.

| Crash at / during | On disk | Recovery |
|---|---|---|
| inside `merge_parts` | `<id>.tmp` and the live inputs | the temporary directory is deleted at start-up |
| `MergeStarting` | the live inputs | nothing was written |
| `MergeWritten`, `BeforeReplaceCommit` | the finished merged part, unreferenced; every input live | the merged part is deleted at start-up; nothing was replaced |
| the commit | the new manifest version exists or not | not there: as above. There: as below |
| `ReplaceCommitted`, `ReplacePublished` | the manifest lists the merged part; the inputs' directories remain, unreferenced | the manifest decides; the directories are deleted at start-up |
| `PartDirDeleted` | some input directories deleted | the rest are deleted at start-up |

The same table holds for a merge of annotation parts: the output is an
`annotations.nwa` part directory instead of a span part, and every row is the
same (the crash tests abort at each stage of an annotation merge and of a
retention replacement that holds annotation parts, and check that every
acknowledged annotation is there once as the winner, or gone with its expired
window, and that no directory is left over), and for a merge of log parts (the
output is a log part directory; the crash tests abort at each stage of a merge
of log parts and of a retention replacement that removes span and log parts,
check that the merged part holds every row of its inputs after the commit,
that the retention commit is one manifest version, and that every acknowledged
log row of an unexpired window is shown once), and for a merge of metric parts
(the output is a metric part directory; the crash tests abort at each stage of
a merge of metric parts and of a retention replacement that removes metric
parts with the span parts of their time, check that the merged part holds
every point of its inputs and has an id above them after the commit, that the
retention commit is one manifest version, and that every acknowledged point
is read once, except those of the committed expired parts, which never come
back).

A merge does not touch the log or `wal_flushed_lsn`, so every acknowledged
record is in live parts or in the log whichever side of the commit the crash
fell on; the crash tests abort at each stage and check that the reopened
database holds each acknowledged record exactly once.

**Failures.** An error before the commit leaves the database as it was and
removes the new directory (after `Fatal`, which includes a panic, the outcome is
not known and the directory is left for the next start). It is recorded in
`last_compaction_error` (and the pass returns it, so it is also
`last_maintenance_error`). The window is left alone for `retry_backoff` (30 s,
doubling with each failure in a row up to 64 times that; zero retries
at the next pass) and for the rest of the pass, so a failure that persists
neither spins in a pass nor holds back the other windows or the other kind of
the same window. Damage found in an
input is `Corrupt` (the merges of every kind check every input in full before
they start; the engine names the damaged annotation input
and its directory in the error); the message also says which parts, the
window is not tried again until the next start, the inputs stay live and
readable as far as they are, and the engine is not put in the fatal state. A
failure to delete an input directory after the commit is not a failed merge:
the merge counts, and the pass records the deletion error and retries it.

**The stop flag.** The engine owns an `AtomicBool` (`Inner::merge_stop`) that
shutdown sets, together with the flag that refuses new requests, before it waits
for those requests or for the maintenance thread. The merge loop starts no
further merge once it is set (the flag is tested before each merge, and a merge
abandoned because of it ends the loop, so the loop cannot spin while the thread
exits), and a merge that returns an error while it is
set is not counted as a failure: no backoff, no `last_compaction_error`, and
the engine is not put in the fatal state (unless the error is `Fatal`). The
flag is also handed to the merge of every kind, which ends a merge that is
running with `Unavailable` at the next place it reads the flag. A span merge
(`merge_parts`, `MergeOptions::stop`) reads it before an input is verified and
before each chunk; an annotation merge (`merge_annotation_parts`) reads it
before an input is verified and after every 64 output blocks; a log merge
(`merge_log_parts`) before an input is verified and before each run of an
input is read; a metric merge (`merge_metric_parts`) before an input is
verified and before each range of an input is read. A merge whose
output is written is not stopped: only its open and its commit are left. After
an error that says an input is damaged, the annotation inputs are verified
again to name the damaged one; that is not done once the flag is set (the error
is not recorded then), so shutdown does not wait for a second read of every
input.

**Shutdown during a merge.** A merge in progress is abandoned at the next
place it reads the stop flag (see The stop flag; for every kind): its temporary output is removed, no part is added or replaced, and the
inputs stay live; the next start merges them again. A merge that has written
its output when shutdown begins is finished, since only an open and a commit
are left. A merge that is abandoned for another reason (the stage hook returns
an error at `MergeWritten` or `BeforeReplaceCommit`) deletes its output and
leaves nothing behind; tests do both.

**Annotation merges.** The output holds, of each identity (trace, span, name,
source) in the inputs, the record with the largest `arrival`, in identity
order; the others are counted in `annotations_superseded`. **A delete record is
never dropped by a merge**, even when it is the winner and nothing older is in
the inputs: an older record of the same identity can be in an annotation part of
a window that ends earlier (an annotation is in the window that ends last among
those that held its trace when it was flushed, so the older version can be in an
earlier-ending window), and
dropping the delete would show that record again as soon as nothing newer hides
it. A delete is dropped only when its window expires, with everything else in
it. What a merge changes for readers: before it `annotations` reads the trace's
records from several parts of the window and takes the largest `arrival`, after
it from one, with the same winners, the same deletes and the same filtered
listings; a snapshot taken before keeps reading the inputs.

**What a merge changes for queries.** A trace that was split over parts is one
run in one part and leaves the split map; a duplicate span (a sender's retry
that crossed a flush) is counted once by `list_traces` and `aggregate_tokens`
from then on; `get_trace` and `search` showed one copy all along, and it is the
same copy as after the merge. The spans of a trace are
grouped into a part by the window of the trace's earliest span in one flush, so
a trace whose spans reached the engine in different windows can have copies of
one span in different windows; those are not in one merge and stay duplicates
for the summaries, while `get_trace` and `search` still show one.

Statistics (`EngineStats`, `/api/v1/stats`): `merges_done`,
`parts_merged_away`, `merge_input_bytes` and `merge_output_bytes` (bytes on
disk) count merges of all kinds; `duplicate_spans_dropped` (span merges) and
`annotations_superseded` (annotation merges: records dropped because a newer
record of the identity was in the same window) since the engine opened; the
copies of a metric point that metric merges drop are counted with those
flushes drop, in `metric_points_deduplicated` (see Metrics);
`retention_parts_removed` counts parts of all kinds;
`windows_with_many_parts` (pairs of a window and a kind of part with more than
one live part, so `0` means every window is settled, for span, annotation, log,
metric and profile parts alike: a script that waits for it waits for all five; a window
of log, metric or profile parts for which the policy finds no merge, because of the row
cap, the piece ceiling or the byte cap, is not counted, see Compaction); `merging` (a merge is being written or
replaced); `last_compaction_error`. `Engine::run_maintenance()` runs a pass,
merges included. `CompactionOptions::background` false (a test facility) keeps
the thread from merging so a test decides when.

## Stored text

`EngineStats::payload_logical_bytes`, `payload_unique_bytes` and
`payload_stored_bytes` are the sums, over the live parts, of what the parts'
rows refer to in their piece stores counting every use, of the distinct pieces
(what is stored once, before compression), and of what the piece stores take on
disk, compressed. They come from the part's `PartMeta::payload`, which the
manifest records, so they survive a restart. Text still in the buffer is in
none of them: it is stored once it is flushed. The distance between logical and
unique is what sharing saves, and between unique and stored what compression
saves; stored alone cannot tell the two apart, so a test of sharing asserts on
unique.

## Stage hook

`EngineOptions::stage_hook` is a test facility, in the manner of the log's
`sync_hook`: the engine calls it with a `Stage` at each of these points.

- Start-up: `OpenChecked` (every refusing check passed, including the read of
  the records to replay; nothing changed yet),
  `IdsRaised`, `ReplayFinished`, `LeftoversDeleted`.
- A flush: `FlushFrozen`, `PartWritten` (once per part of any kind: span,
  annotation, log, then metric parts), `AllPartsWritten`
  (before the commit; in bucket mode `Uploaded` follows it, with the files in
  the bucket and nothing committed, before the publish gate is taken),
  `Committed` (before publishing), `Published`
  (before the log is rotated), `LogRotated` (before the trim), `Trimmed`.
- A merge: `MergeStarting` (before the merge takes its id and calls the merge
  function; nothing is written; an error returned here is the merge's own
  error; a flush may publish here), `MergeWritten` (its output is written and open; nothing is
  replaced yet). An error returned here abandons the merge: its directory is
  deleted and nothing else changes (`Fatal` puts the engine in the fatal
  state and the directory is left for the next start). In bucket mode
  `Uploaded` follows: the output is in the bucket, with the same rule.
- Retention: `RetentionDecided` (a pass found an expired window and the
  replacement has not looked at the part list yet; no gate is held; an error
  returned here changes nothing, `Fatal` puts the engine in the fatal state).
- A replacement of parts: `ReplaceMapBuilt` (the list and split map are
  built, the publish gate is not held; an error returned here changes
  nothing, `Fatal` puts the engine in the fatal state), `BeforeReplaceCommit` (arguments checked, publish
  gate held, just before the manifest commit; an error returned here is
  honoured, nothing changes, and `Fatal` puts the engine in the fatal state),
  `ReplaceCommitted` (before publishing),
  `ReplacePublished` (before any directory is deleted), `PartDirDeleted`
  (after each directory).
- Bucket mode, in a maintenance pass: `PartEvicted` (after each part that left
  the local disk).

An error returned at a stage before the manifest commit is handled exactly as
if that step had failed with that error (`Fatal` puts the engine in the fatal
state; anything else restores the buffer and removes the parts of that
attempt). After the commit the return value is ignored, and so is a panic;
this covers every stage from `Committed` on, the replacement stages included.


## Reads

`snapshot()` returns the live parts, the frozen buffer if there is one, and the
active buffer's batches, all as of one instant, and queries on it never change
however long they run. Files are immutable and parts stay open, so a snapshot
does not block, and is not blocked by, ingest or flush.

- `list_logs(&LogQuery { from_ns, to_ns, service, severity_min, trace_id,
  text, before, limit, max_bytes })` returns a `LogPage { batches, next,
  searched_through_lsn }`: the log rows of the live log parts and of the
  buffers (the frozen and the active one) newest first, that is in descending
  `LogKey { time_ns, arrival, seq }`, one total order over both. A snapshot
  sees each acknowledged row exactly once, in a part or in a buffer, never both
  and never neither, whatever flushes run. `time_ns` is in `[from_ns, to_ns)`,
  except that a `to_ns` of `i64::MAX` has no upper bound (a record at exactly
  `i64::MAX` is accepted, so it must be listable; the buffer filter, the part
  pruning and the row filter all use one helper for this) (an empty range is an
  empty page, as for `list_traces`); `before` keeps the
  keys strictly below it; `service` is an exact match on `service_name`;
  `severity_min` keeps `severity_number >= n` and drops 0; `trace_id` is
  exact; `text` is a text query over the parts (below). `limit` is 1 to 1000
  (`InvalidArgument` otherwise). The page also stops before the record that
  would take its values (body, attributes, `severity_text`, `event_name`,
  origin texts and blobs) past `max_bytes`, but holds one record at least.
  `next` is the key of the last record when more match below it, so paging with
  `before = next` returns every match once. Batches are built with the batch
  limits. `list_logs_with_stats` also returns the `LogListStats` counters.
  - *Early stop.* The parts are taken in descending order of their newest
    `time_ns`. The walk holds the best `limit + 1` candidates (one more than
    the page, so it knows whether more match). Once they are held and the next
    part's newest time is below the time of the worst held key, no row of that
    part or of a later one can enter: the rest are counted in
    `parts_skipped_early`. The test is strict, because rows of an equal time can
    still have a greater key. Within a part rows are in key order, so its row
    groups (16,384 rows at most) are taken newest first, each from its newest
    row, and the part is dropped at the first row below the worst held key or
    below `from_ns`. A part or a row group wholly above `before` is ruled out
    by its bounds and not read (`parts_out_of_range`; groups through the
    statistics of `time_ns`).
  - *No value for a row that is not returned.* `service`, `severity_min`, the
    time range and `before` are decided on the key columns of the rows walked
    (`time_ns`, `arrival`, `seq`, and the filter's own column), read a row
    group at a time. The values (body, attributes and the rest) are read last.
    A plain walk costs one read of the key columns for each row group walked.
  - *`trace_id`* walks the trace's rows in a part newest first in windows
    (`LogPartReader::trace_rows_below`): the first window is the newest
    `limit + 1` rows, and while the other filters leave the page short and older
    rows exist each next window is the newest rows below the first row of the
    one before, twice as many, up to 16,384. Each window's key columns are read
    (in one read, or in chunks taken from the newest if the page can use fewer)
    and offered to the page, and the window is dropped before the next is asked
    for: `trace_probes` counts the windows and no row group is walked. A page
    filled from the newest rows is one window. A window below a row is found by
    a binary search over the blocks of the trace's index, a few blocks read for
    each window after the first (`index_blocks_read`). A part that holds no row
    of the trace costs the one block of its index and no read of its table. The
    buffer is scanned as before. The cost of what matches is time, not memory:
    a filter that rejects every row of the trace walks all of them, about
    33 ns a row (release, one part of 400,000 rows of one trace, the
    time of `log_list_timing`), while the heap stays that of one window (the
    same for 50,000 and 400,000 rows of the trace, `tests/log_list_heap.rs`).
  - *`text`* is searched in the parts only, as for spans (the buffer would
    answer differently once flushed): `search_counted` for each part under one
    budget for the whole call (`SearchLimits::max_confirm_bytes`, each part gets
    what the earlier ones left). The matches come back ascending by row, which
    is key order, so the newest are at the end: the key columns are read for
    chunks of them taken from the end (four times the places the page still
    lacks, each chunk at least twice the one before, at most 4,096 rows), the
    other filters are applied to each and the chunk is dropped, and an older
    chunk is read only while the page is not full. The key rows read are about
    the page, not the matches, unless the filters reject them
    (`key_rows_read`, `key_reads`). The search itself returns the row of every
    match in the part before the engine takes the newest: 4 bytes for each
    match are held until the part is done, at most 10 million matches (the
    search's `max_leaf_rows`), 40 MB; while the search collects them it peaks
    at about two to three times that (8 to 12 bytes a match, 80 to 120 MB at
    the limit). Concurrent searches of common words add up. The engine holds
    nothing else for the matches. `searched_through_lsn` is the position of the last flush
    (`flushed_lsn`): every log row at or below it is in a part and was
    searched. It is `None` without `text`.
  - *The page cap* is decided before a value is read. The sizes of the
    candidates come first, all by one rule: the lengths of the texts and blobs
    of the row, the origin values of the row, and four bytes for each of its
    seven origin columns, with the origin counted for every row, whatever rows
    are next to it. In the buffer that is the stored size of the row; in a part
    it is `LogPartReader::value_bytes` (the rebuilt size from the stored
    ropes, no piece read), which measures each row alone, so the size of a row
    does not depend on which rows are asked for with it. A page
    is therefore cut at the same record wherever the records are, and a record
    that moves from the buffer to a part by a flush or from a part to another
    by a merge keeps its size. The candidates of a part are sized in one call
    (`size_reads`). The page is cut at `limit` or before the record that passes
    `max_bytes`, and only then are the values of the rows kept read, in one
    call for each part (`LogPartReader::read_selected`, `value_reads`): each
    page of the table is decoded once and only the rows kept are rebuilt,
    however far apart they are (`value_rows_read`). `value_bytes_read` is the
    sum of the sizes of the rows read from parts, `piece_blocks_loaded` the
    piece blocks the parts
    of the snapshot decompressed during the call.
  - *Memory* of one call: the keys of `limit + 1` candidates, the row numbers
    of one part's search matches (4 bytes each, see above) or of one window of
    a trace's rows (16,384 at most), one chunk of key columns (4,096 rows at
    most) or one row group of them, and the page: the values read from parts
    (the rows kept, rebuilt) and the batches built from them. The page's
    buffers are reserved for exactly the values of the rows each batch
    takes (the page is cut into batches by the rule of the builder's
    `is_full`, never capped at the batch byte limit, so a record a little over
    that limit is not reserved for the limit and then doubled;
    `LogBatchBuilder::with_reserve`), so a large record is not followed by the
    doubling of its buffer: a page whose newest record is 4 MiB less 8 KiB
    and that has 20 small ones holds about once its values from the buffer and
    twice from a part (`tests/log_list_heap.rs`), where it held twice and three
    times. A record of 32 MiB read from a part costs about two copies of it:
    the value rebuilt from the stored pieces, and the copy in the page (the
    decompressed piece block that the value is rebuilt from is gone by then).
    Never a part's or the buffer's text. A test measures the peak with a
    counting allocator over parts of 256 KiB bodies and finds it the same for
    20 and for 200 records stored.
- `scan_logs(self, from_ns, to_ns, columns, ScanLimits)` (in `src/scan/`):
  every visible log record, as batches of the columns asked for, for a caller
  that wants rows and not answers (the first user is ad-hoc SQL, which reads
  through it). It takes the snapshot by value and returns an iterator of
  `Result<RecordBatch>` that owns it, is `Send + 'static`, does synchronous
  file IO (drive it from a blocking thread) and needs no async runtime.
  - *Visibility.* Each record of the snapshot is returned exactly once,
    from a part, the frozen buffer or the active buffer, whatever a flush, a
    merge or a retention pass does meanwhile. Logs have no identity, so
    nothing is de-duplicated: two equal records are two rows.
  - *Range.* `from_ns..=to_ns`, both ends inclusive, is a hint on `time_ns`.
    Every visible record in it is returned; records outside it may be
    returned too, so the caller filters again. A part whose time bounds are
    outside it is not read, and neither is a row group whose `time_ns`
    statistics are (a group with no statistics is read). Buffered records are
    returned whole. `i64::MIN..=i64::MAX` is everything; `from_ns > to_ns` is
    nothing.
  - *Columns.* Names of `log_schema`, in the order wanted, each once
    (`InvalidArgument` for an unknown or repeated name). The batches have
    exactly these columns with the schema's types. An empty list gives
    batches with no column and the right row count. `body` and `attrs` are
    rebuilt from their pieces if and only if they are asked for: a scan that
    asks for neither reads no piece block (a test counts them).
  - *Order and size.* No order is promised. A batch holds at most the
    engine's `batch_limits.max_rows` rows. Its bytes of values are bounded
    by `batch_limits.max_bytes` for buffered records (measured as a page
    measures them) and by the part reader's 32 MiB for records of parts; one
    record over the bound is a batch alone. A row limit of 0 is taken as 1.
    Besides the batch it is producing the scan holds the read-ahead of one
    chunk of rows of one part: the first chunk of a row group is at most 64
    rows, and each next chunk is as many rows as the engine's
    `batch_limits.max_bytes` allows at the in-memory size of the rows just
    rebuilt (at least one row, at most `max_rows`), so a body stored as a
    short reference to large pieces does not make the read-ahead larger.
  - *Limits.* `ScanLimits.stop` is checked before every batch and before
    every read, so a long skip over parts or groups ends at once. A stopped
    scan returns `Error::Unavailable` once and then ends: the error a stopped
    merge returns, and the only `Unavailable` a scan makes, so a caller can
    tell it from a failure. `ScanLimits.state_bytes` bounds what the scan
    holds besides batches: the list of row groups of the part being read (16
    bytes each) and the cuts of one buffered batch (16 bytes each); over it
    is `InvalidArgument`, never growth. After any error the iterator ends.
- `scan_metric_points(self, from_ns, to_ns, columns, ScanLimits)` and
  `scan_metric_series(self, columns, ScanLimits)` (in `src/scan/`): every
  visible metric point, and every series, as batches of the columns asked for,
  with the same shape as `scan_logs` (a snapshot by value, an iterator of
  `Result<RecordBatch>` that is `Send + 'static`, synchronous file IO, the
  same `ScanLimits`, no order promised, the iterator ends after an error).
  - *Points: visibility.* A point is `(series_id, time_ns)`. Each point of the
    snapshot is returned once, from a part, the frozen buffer or the active
    buffer, whatever a flush, a merge or a retention pass does meanwhile. Of
    copies the first in snapshot order is returned (parts by part id, then the
    frozen buffer, then the active buffer), which is the copy the product
    reads keep; a test compares the values with `metric_query`. Points flagged
    "no recorded value" are returned with their flags: a scan skips nothing.
  - *Points: range.* `from_ns..=to_ns`, both ends inclusive, is a hint on
    `time_ns`: every visible point in it is returned, others may be. A window
    the range cannot meet, a part whose stream times it cannot meet, and a
    buffered point outside it are not read. This does not weaken
    de-duplication: copies of a point share its time, so a part left out holds
    no copy of a point that is returned (a test puts copies in four inputs
    and asks every range). Windows are walked in time order, as clusters of
    overlapping part windows, as a query walks them; each stream of a window,
    each series of a stream by time.
  - *Points: columns.* The names of `points_schema` and `series_id`
    (`FixedSizeBinary(16)`, not null), the series of the point: join it to the
    series scan on `series_id` for the metric name and the attributes. Order
    as asked, types as in the core schemas, each name once, `InvalidArgument`
    for an unknown or repeated one, an empty list gives batches with no column
    and the right row count. A part's point columns are read only if one
    other than `time_ns` and `series_id` is asked for; then all of them are.
  - *Series.* One row per series, that is per stream (name, kind,
    temporality, monotonic flag, unit) and `series_id`, however many parts and
    buffers hold it, with the fields of the earliest window that holds it; in
    that window those of the first input (parts by part id, then the frozen
    buffer, then the active buffer; in a buffer the earliest point, by time and
    then arrival), as the "Snapshot order" rule says, so a series keeps its
    fields when a flush ends or parts are merged, and part ids of different
    windows do not matter. Retention that removes the earliest window can
    change the row. `description` and `metadata` are not part of the identity
    and may differ between parts; those of the first input are returned.
    Columns: those of `series_schema` that describe a series; `first_point`
    and `points` are positions inside one part, mean nothing once parts are
    merged, and are refused as unknown. There is no time range: a series has
    no time, it lives as long as a point of it does; a caller that wants the
    series of a range joins the points to the series on `series_id`.
  - *Limits and memory.* `ScanLimits.stop` is checked before every batch and
    before every point, series and window; a stopped scan returns
    `Error::Unavailable` once. What the scan holds besides the batch it builds
    is charged to `ScanLimits.state_bytes` (`InvalidArgument` over it): for
    points, 40 bytes per buffered point in range, 16 per window, the stream
    directory of the window being read (its entries that the range can meet
    and their names) and the chunks of series rows and points of its parts
    (8,192 rows of each shared by the parts, at least one row per part,
    measured after each read of either, so the points passed on the way to the
    range count too and a scan that would hold more than its limit fails with
    `InvalidArgument`). For series, 40 bytes per buffered point, the
    list of the streams (names and 56 bytes each) and the chunks of series
    rows of the parts holding the stream being walked. So memory is bounded by
    the buffer, the streams of a window (all streams for series) and the
    number of parts, not by the points or series stored. With more than 8,192
    parts holding one stream the chunk of each part is one row, and the scan
    holds one row and one read for each part; the compaction policy keeps the
    number of parts small, and that is the one bound that grows with the data.
    Buffered keys are made before the first batch and sorted by stream: the
    stream of each key is read once and the sort compares integers, with 4
    bytes per buffered row held (and counted) while it runs. The stop flag is
    checked every few thousand rows of that work and before and after the
    sort. The dictionary keys of the buffer are checked once when a scan
    starts, not again each time it reads the buffer. The charges of small
    bookkeeping (directory entries, key lists, the annotation sort) are
    approximate: they can be under the real use by about a factor of two.
- `scan_annotations(self, columns, ScanLimits)` (in `src/scan/annotations.rs`):
  every annotation the snapshot shows, as batches of the columns asked for.
  Same shape as `scan_logs`: it owns the snapshot, is `Send + 'static` and
  does synchronous file IO.
  - *Visibility.* The rows are the winners `annotations(trace, usize::MAX)`
    returns for every trace, field for field: of the records of one identity
    (trace, span or none, name, source) the largest `arrival` wins, whether it
    is in an annotation part, the frozen buffer or the active buffer, and a
    winning delete leaves no row. Deletes are never returned. The scan reads
    every annotation part and the buffers once, where `annotations` reads only
    the parts of the windows that hold the trace; the two agree because a
    record is stored only in a window that holds its trace and the parts of a
    window leave with its spans (see Retention).
  - *No range.* There is no time range, and no part is skipped by its time
    bounds. A part's bounds hold the `time_ns` of its records, but a record
    is replaced or deleted by a newer one whatever its `time_ns`, and records
    of one identity can be in parts of different windows (an annotation goes
    to the window that ends last among those that hold its trace): the newer
    record can sit in a part whose bounds are outside any range that holds
    the older one, and skipping that part would show the older record again.
    The caller filters on `time_ns`.
  - *Columns.* Names of `annotation_schema` (`nwdb_core`): `trace_id`
    FixedSizeBinary(16), `span_id` FixedSizeBinary(8) nullable (null for an
    annotation on the trace), `name` and `source` Utf8, `time_ns` Int64,
    `value` Float64 nullable, `label` and `comment` Utf8 nullable, `arrival`
    UInt64. Same rules as `scan_logs`: the order wanted, each once
    (`InvalidArgument` otherwise), an empty list gives batches with no column
    and the right row count.
  - *Order and size.* Rows come in identity order (trace id, span id with none
    first, name, source). A batch holds at most `batch_limits.max_rows` rows
    and at most `batch_limits.max_bytes` bytes of `name`, `source`, `label`
    and `comment`; an annotation is under 5 KiB, so one over the bound is a
    batch alone.
  - *How.* One merge by identity over a cursor of every annotation part
    (`AnnotationReader::cursor_held`, a cursor that keeps its part alive, so
    the iterator borrows nothing) and the buffered records sorted by identity
    (references, 8 bytes each); per identity the largest `arrival` wins, the
    earlier input on a tie, as `Latest` decides. The records of one identity
    in the buffers are reduced to the newest before the merge.
  - *Memory and limits.* Besides the batch it is producing the scan holds one
    block of each annotation part (counted as 128 KiB per part: a block is at
    most 32 KiB decompressed and 64 KiB compressed) and 8 bytes per buffered
    annotation, charged to `ScanLimits.state_bytes` when the scan starts; over
    it is `InvalidArgument` and nothing is returned. `ScanLimits.stop` is
    checked before every batch and every record read, so a long run of deletes
    still stops; a stopped scan returns `Error::Unavailable` once and ends.
- `scan_traces(self, from_ns, to_ns, columns, ScanLimits)` (in
  `src/scan/traces.rs`): one summary row per trace visible in the snapshot,
  as batches of the columns asked for.
  - *Visibility: the listing's rule.* A row equals field for field the
    summary `list_traces` returns for the trace (no filters, a range that
    holds it): the merge (`TraceSummary::merge`) of the partial summaries of
    every part that holds the trace (the split map) and of the buffers. So
    `span_count` and the token sums count every copy of a span that was stored
    twice (a sender's retry across a flush) until the parts that hold the
    copies are merged, once after; unlike the spans scan and `get_trace`,
    which show one copy. This is the documented behaviour of the listing, and
    the scan reproduces it.
  - *Range.* `from_ns..=to_ns`, both ends inclusive, is a hint on the
    `start_ns` of the merged summary: every trace whose merged start is in it
    is returned, others may be, and a returned row is always the whole
    trace's summary, never a partial one. It is used only where it is safe:
    row groups whose `start_ns` statistics are outside it are not read, a
    part whose earliest start is above it is not opened, and a trace whose
    merged start is outside it, which is known from the in-memory trace
    indexes (each holder's `start_ns`) and the buffers' partials before any
    summary row is read for it, is skipped. A part's partial that starts in
    the range does not decide: a trace whose other holder starts earlier has a
    merged start outside, and a trace with a partial outside the range and
    another inside is judged by the smaller.
  - *Columns.* Names of `summary_schema`, with the rules of `scan_logs`.
  - *One holder emits each trace, with no set of seen traces.* A trace that is
    in the buffers is emitted from the buffers: their partial is merged with
    the partial of each part that holds it (the split map, or the first part
    whose index has it, as `list_traces` finds them), each read as one summary
    row. A trace that is not in the buffers is emitted by the one part that
    holds it, or, if split, by the holder with the earliest `start_ns` in its
    in-memory index (the lowest position on a tie): every part reads its
    summary rows, and a row of a split trace is skipped by every holder but
    that one, which reads one summary row of each other holder and merges the
    partials in part order. The choice costs no IO. A row group is read once
    per part. The row of another holder is found without decoding its row
    group: the scan reads only the `start_ns` and `trace_id` columns of the
    group the trace's index start points to (24 bytes a row), finds the row by
    binary search and reads it with the other rows of its block: a run of
    rows of a data page (up to 4,096 rows at a multiple of the block's size
    from the group's first row), as large as fits an eighth of `state_bytes`
    at the size a summary was last measured, and 8 rows at least, so a limit
    of a few MiB gets whole pages and a tiny one small blocks. A read decodes
    a page of every column whatever the rows asked for, so with the block of a
    page a page is decoded about once however the lookups are ordered. A
    block is kept as the summaries it holds and charged at their size in
    memory.
    The keys of a group and the blocks read are kept for the next lookups
    (least recently used dropped first); the keys of a group that would take
    more than a quarter of `state_bytes` are not kept, and that group is
    searched a slice of 512 rows at a time. So a split trace costs one block
    read per extra holder, shared with its neighbours, and one index search
    per holder.
  - *Order and size.* No order. A batch holds at most `batch_limits.max_rows`
    rows and at most `batch_limits.max_bytes` bytes of `root_service`,
    `root_name`, `models`, `session_id` and `user_id` values; a summary over
    the bound is a batch alone.
  - *Memory and limits.* Besides the batch it is producing the scan holds the
    summaries of the buffers' traces and their ids (bounded by the buffer), one
    summary row group of the part being read (counted at its size in memory),
    the keys and row blocks of other holders (see above; the least recently used
    are dropped to stay within the limit),
    and the partial summaries of the split trace being merged. All of it is
    charged to `ScanLimits.state_bytes`; over it is `InvalidArgument`, never
    growth. Every charge goes through one function that first drops cached
    keys and blocks, least recently used first, until the total fits, and
    refuses only when what cannot be dropped (the buffers' summaries, the group
    being read, what is held for the trace in hand) is itself over the limit:
    the cache is never the reason for a refusal. Before the buffered rows are
    grouped, an upper bound of what grouping them holds (176 bytes a row: the
    rows and the traces, each twice, while they are sorted) is charged, and so
    is that and the map of the summaries before the map is allocated, so a
    buffer that does not fit is refused before the memory is taken. The
    summaries are charged as each is built, so a buffer
    that does not fit fails the scan as soon as it passes the limit, not after
    it is all built; a block that alone passes the limit is `InvalidArgument`.
    Reading a row decodes one data page of each column, up to 1 MiB for the
    widest, which is not charged: it is freed as soon as the row is read.
    `ScanLimits.stop` is checked before every batch, every
    row of a part's summaries, every read of a partial and every buffered
    trace summarised when the scan starts, and while the buffered rows are
    grouped: between the sorts and inside them (the sorts are made of runs of
    8,192 values sorted one at a time and merged with a check every 8,192
    values, and give the sort's order), so a trace with many holders or a
    large buffer still stops promptly; a stopped scan returns `Error::Unavailable`
    once and ends.
- `scan_spans(self, from_ns, to_ns, columns, ScanLimits)` (in
  `src/scan/spans.rs`): the same for spans, with the shape, the limits and the
  error rules of `scan_logs`. Spans have an identity, so it de-duplicates.
  - *Visibility.* For every `(trace_id, span_id)` visible in the snapshot,
    exactly one row: the copy `get_trace` shows. Of the copies of a span the
    one with the smallest `arrival` is returned, and among equal values the
    first in snapshot order (parts in list order, then the buffer being
    flushed, then the active buffer). It is the rule of `get_trace` and
    `search`, so a merge keeps the same copy, and so it can differ from what
    `list_traces` and `aggregate_tokens` count until a merge: they count
    every copy. It holds before, during and after flushes, merges and
    retention.
  - *Finding the copies.* The window of a part plays no part: copies of one
    span can be in parts of different windows. A trace that is in one part
    only has no copy among the parts. For a trace in the split map, every part
    that holds it is read (the span ids and `arrival` of the trace's rows,
    `rivals.rs`, the code `search` uses) whatever the time range ruled out,
    because a copy outside the range can beat one inside it, and the winner of
    each span id is kept in a winner cache. Only the parts that hold a split
    trace read the columns `trace_id`, `span_id` and `arrival` (also when they
    are not asked for; they are returned only if they are). A span of a buffer
    can have a copy in a part the split map does not name (a buffered trace
    that a part holds is not split), so the buffers are indexed: the rows of
    both buffers sorted by `(trace_id, span_id, arrival, batch, row)`, which
    keeps the first of each span, and for each buffered trace the parts that
    hold it are found (the split map, or the part whose in-memory index has it,
    by a walk forward over the sorted traces) and read for span ids and
    `arrival`. A part's copy wins over a buffered one unless the buffered one
    arrived before it, which it cannot (a part holds only log positions up to
    the flushed one).
  - *Range.* `from_ns..=to_ns`, both ends inclusive, is a hint on `start_ns`:
    every visible span (the winning copy) in it is returned, others may be,
    and a copy that loses never is. A part whose `min_start_ns` is above the
    range or whose `max_start_ns` is below it is not read, nor is a row group
    whose `start_ns` statistics are outside it; the window is never used.
    What is still read for a span in range is the rivals of its split trace in
    every holder, in range or not, once for each holder (more only if the
    winner cache was emptied). Buffered spans are not pruned by time.
  - *Columns.* As for logs, with the names of `span_schema`; the dictionary
    columns stay dictionary columns. `attrs`, `events` and `links` are
    rebuilt from their pieces if and only if asked for (a test counts the
    piece blocks, with split traces and copies in the scan); `resource` and
    `scope` are dictionary columns, not pieces.
  - *Order and size.* No order. A batch holds at most `batch_limits.max_rows`
    rows (a limit of 0 is taken as 1; a run of buffered rows is cut at it), and
    the bytes of values of the part reader's bound or of a buffered batch.
    Where copies are left out a batch is cut into runs of the rows
    kept, so a part with many lost copies gives many small batches.
  - *Memory.* `ScanLimits.state_bytes` bounds what is held besides batches,
    with no set of the spans seen. Reading parts: 16 bytes for each part, 8
    for each row group of the part being read, 16 for each run of the batch
    being cut, and the winner cache, 64 bytes for each span id and 160 for
    each trace held. A trace is charged before it is read, at most as many
    span ids as its holders' indexes have rows for it; if it does not fit with
    what is held the cache is emptied first (the trace is read again if it
    comes again: time, not a wrong answer), and if it does not fit alone the
    scan fails with `InvalidArgument`. A trace in one part costs nothing.
    Reading the buffers, after the cache is dropped: 40 bytes for each
    buffered row (sorted, never a set of spans seen), and, for the one
    buffered trace being decided that a part holds, 64 bytes for each row it
    has there and 160. The state is the larger of the two. `ScanLimits.stop`
    is checked before every batch, before every read of a trace and for every
    buffered trace and batch while the buffer is indexed, so a large buffer
    does not delay a stop.
- `get_trace`: the trace's rows from every part (through the part reader's
  byte-bounded batches) and from the buffers, duplicates by span id removed
  (the copy with the smallest `arrival` kept, then the first found), ordered by `(start_ns, span_id)`, returned in
  byte-bounded batches. A trace in a single part that is already in order is
  returned untouched.
- `annotations(trace, limit)`: the winning annotations of a trace, on the
  trace and on its spans, deletes applied (a deleted identity is absent), in
  identity order (trace-level first, then by span id, name, source), at most
  `limit`, and a flag that says more exist. The annotation parts are kept in
  their own list in the snapshot (`Visible.parts` and the split map hold span
  parts only, so listing, search, token sums and `known_traces` do not see
  them). The windows that hold the trace are those of the span parts that hold
  it (the split map, or the first part whose in-memory index has it, among
  the span parts whose window has at least one annotation part: with no
  annotation part in the snapshot no span part index is searched at all, and
  a trace of a window without annotation parts reads no block;
  `AnnotationStats::span_index_probes` counts the searches, and a test pins
  zero for a database without annotations and one per trace, not one per live
  part, for traces of windows without annotation parts when a single window
  has some); the
  records of the trace are read from every annotation part of those windows
  (a lookup reads only the blocks that can hold the trace, typically one per
  part) and merged with the trace's buffered records by `Latest`: per identity
  the largest `arrival`, whether it is in a part or the buffer, so a delete in
  a later part or in the buffer hides an older value. `annotations_with_stats`
  returns `AnnotationStats` (parts probed, blocks read). A trace that is only
  in the buffer has only buffered annotations. The winners are streamed out of
  the merge and the read stops as soon as `limit` winners are held and one more
  was seen, so what is held is bounded by `limit` (and by the trace's buffered
  records, which are bounded by the buffer). What is read is not bounded by the
  limit: the time to read a trace's annotations is proportional to the records
  stored for that trace, delete records included. A delete of an identity that
  never existed is stored like any other record until its window expires.
  `annotations_many(traces, per_trace_limit)` gives the winners of each trace
  of a slice as `annotations` would, in the order of the slice, with one pass
  over the buffered annotations for all of them (an index of references sorted
  by trace id, 24 bytes per buffered annotation, then a lookup per trace); the
  parts are read per trace. The buffered records of a trace are held as
  references, and only the winners that are returned are copied, so a call
  holds the records it returns (one copy) and nothing in proportion to the
  buffer besides the index (a test asserts a peak of at most 1.25 times the
  returned records for 1,000 records of the largest size).
- `known_traces(ids)`: for each id, whether the trace has rows in a live part
  or in the buffers. The ids are sorted once; each part's in-memory trace
  index is walked forward with the galloping search of the split map, for the
  ids still unknown, with no I/O; only if some are still unknown, one pass over
  the trace id column of every buffered batch.
- `list_traces`: late spans can put one trace in several parts and the buffer,
  each holding a partial summary. A trace's merged start is the smallest
  partial start, so any trace that belongs in the result has a partial whose
  own start is in range. The partials of all parts (each summary file is
  sorted by start and is read from its newest row group backwards, one group
  per part at a time, and a part is not read at all until its newest possible
  start reaches the front) and of the buffer are taken newest first. The first
  time a trace is seen, its other partials are fetched (the split map names the
  parts, the buffer is a hash map), merged with `TraceSummary::merge`, and
  only then are the range and the filters applied; the best `limit` merged
  summaries are kept (order: start descending, trace id ascending). The scan
  stops once `limit` results are held and the next partial starts strictly
  below the worst held start: every trace not yet seen has all its partials
  at or below that start, so its merged start, the minimum, is below the worst
  held one and the trace cannot enter. Equal starts keep the scan going,
  because the tie goes to the smaller trace id. A filter that rejects most
  traces keeps the scan going back to the range's lower bound. Cost: about
  `limit` summary rows and one row group per part that can reach the front,
  one split-map lookup per trace seen, and one trace-index lookup and one row
  group read per extra part of a split trace. A trace first met in the buffer
  that is not split has its one part, if any, searched for in the indexes (at
  most one lookup per part), which only buffered traces pay. Memory: the results, the ids of
  the traces seen so far, one summary row group per part being read, and the
  buffer's summaries (the buffer is summarised on every call).
- The annotation filter of `list_traces` (`ListQuery::annotation`): a trace
  matches if some winning, not deleted annotation on the trace or on any of its
  spans has the filter's `name`, and its `source` if one is given, a value of
  at least `min` and at most `max` if given (an annotation without a value
  matches neither bound) and its `label` if given. It is a per-trace test
  applied to the merged summary after the other filters, like `error`, so the
  early stop above holds. How it is evaluated, per candidate trace:
  - A candidate that is split (held by more than one span part), or has any
    buffered annotation, or exists only in the buffer, goes the exact way
    (`annotation_exact_lookups`): the winners of the trace are streamed out of
    the merge of its annotation parts and its buffered records, each tested as
    it comes, and the read stops at the first match. Nothing is copied: the
    buffered records are looked at through references, and the part records
    are held one at a time. The buffered annotations are read once per query,
    on first use, into an index of references sorted by trace id: **24 bytes
    per buffered annotation per query** (a trace id of 16 bytes and a pointer
    of 8), so 24 times the number of buffered annotations. Worst case at the
    default buffer limit (`max_buffered_bytes`, 512 MiB): the smallest
    annotation counts for 231 bytes (a 1-byte name and source, see the
    counted size above), so at most 2,324,000 buffered annotations and an
    index of 55.8 MB (53 MiB), on top of the buffer, once per list query
    that has a filter and finds a candidate on the exact path; a test pins that a list over a trace with 3,000 buffered
    versions of 4.5 KiB each peaks below 5% of the buffer and below 1 MiB. A
    candidate's buffered records are a lookup in it.
  - Every other candidate is in exactly one span part, so all its annotations
    are in the annotation parts of that part's window: an annotation is
    committed into a window whose span part held its trace at the commit (see
    The flush, step 4), and a window's span parts and annotation parts leave
    together, so while the one holder is live every annotation of the trace is
    in its window. For that window the set of
    trace ids that match is built once, on first use, by one `Latest` scan
    over all its annotation parts (`annotation_windows_scanned`); a winner that
    is not a delete and passes the test puts its trace id in the set, and
    membership answers the filter. At most the two most recently used sets are
    kept. A set holds at most 1,048,576 trace ids (16 bytes of id plus hash
    table overhead each, so about 40 to 50 MB at most per set). When a
    window's set would pass the cap the set is dropped, the window is
    remembered for the rest of the query as over the cap (its scan is not
    repeated), and that window's candidates go the exact way: a filter that
    broad matches most candidates, so the listing stops early and each exact
    lookup ends at its first match. The query never fails because of the cap,
    and its memory stays bounded by the cap.
  - Cost: one pass over the buffered annotations per query, however many
    candidates have buffered annotations. A filter that most traces match
    stops with the newest windows (`limit` results come from one or two
    windows); a filter that few match reads each window that has annotation
    parts once, with no per-trace block read; a window over the cap costs its
    one scan plus one exact lookup per candidate of it.
- The split map: each part's trace index is sorted by trace id, and when the
  set of parts changes (start-up, a flush publishing parts) the traces that
  are in more than one part are found with a merge over the sorted indexes of
  the new parts, then looked up in the old parts with a galloping walk, all
  outside the core lock. The result is a map from trace id to the parts that
  hold it, for split traces only, and it is published in the same step as the
  part list, so a snapshot's map always matches its parts. Memory: about 40
  bytes per split trace (the id, a small boxed list of part numbers and the
  table overhead), nothing for the rest; a flush copies the old map, which
  costs the number of split traces. The cost of building it for a flush is the
  new parts' traces, plus for each of them a galloping step in every old part's
  index. `get_trace` uses it too: a trace in the map is read from its parts
  only, and any other trace is in at most one part, so the search of the
  indexes ends at the first part that has it. When parts are removed, the part
  numbers in the map are rebuilt with the list (see Replacing parts).
- Token sums: a negative count in a column (possible from another ingest
  path; the OTLP door never stores one) counts as 0, so every term is
  non-negative and saturating addition gives the same total however the spans
  were grouped by flushes.
- `aggregate_tokens`: a pruned scan of five columns per part, and the buffers
  (frozen and active together, as one set) grouped by `group_traces`, the same
  routine `list_traces` uses, so a span id seen twice for one trace in the
  buffers is counted once and the three queries agree inside one snapshot.

- `search` (see "Search" below): full-text search over the flushed parts.

A trace's summary is a function of its set of spans only: merging partial
summaries in any order gives the same result as summarising all the spans at
once. `session_id` and `user_id` are the smallest non-null value among the
spans, and the root fields come from the root with the smallest `(name,
service)`. A malformed trace with several roots therefore shows the smallest
root, not the earliest.

## Whole traces

`Snapshot::whole_traces(self, from_ns, to_ns, columns, &WholeLimits, each)`
(in `src/whole.rs`) calls `each` once for every trace that starts in the
range, with all its spans, as Arrow rows. It knows nothing about what the
spans mean: it takes column names and hands out `WholeTrace { trace_id,
batches, rows }`, the batches of the asked columns in the order asked and the
`(batch, row)` of each span. It is synchronous, runs on one thread, owns the
snapshot and needs no async runtime.

- *The range rule.* A trace is walked when its earliest span start, over every
  part and buffer that holds it, is in `[covered_from_ns, to_ns)`; it is then
  taken whole, whatever the times of its other spans. This is the rule of
  `list_traces` and `scan_traces`, so the two give the same trace ids for the
  same range. A long trace counts in the range it started in, and its later
  spans can be after `to_ns`. The window of a part plays no part.
- *The copy rule.* One row for each `(trace id, span id)`: among the copies in
  parts the smallest `arrival` wins (among equal values the lowest part in the
  list), and a buffered copy is used only when no part has the span. This is
  the copy `get_trace` shows, before and after any merge, and the copies left
  out are counted in `duplicates_dropped`. Copies inside the buffers are
  dropped by the rule of the grouping `list_traces` uses; they are counted too.
- *How a split trace is put together.* A trace in the buffers is emitted from
  the buffers, first, with the rows of every part that holds it (the split map,
  or the one part whose in-memory index has it) read by `read_rows`; no part
  emits it again. Any other trace is emitted by one part, the holder with the
  earliest `start_ns` in its index (the lowest part on a tie, as in
  `scan_traces`), which scans its own rows and reads the other holders with
  `read_rows`, in or out of the range, on the disk or in the bucket. No set of
  the traces seen is kept. The parts are scanned with the lower bound of the
  range only: a row group is pruned when its `start_ns` statistics are all
  below `covered_from_ns`, never by the upper bound, because a trace that
  starts just before `to_ns` keeps its later spans in later groups, whose rows
  can all start after `to_ns`. A part is left when its next trace starts at or
  after `to_ns` (the traces of a part are in order of their start).
- *The plan and the caps.* Before anything is read, from the in-memory
  indexes alone, the walk counts for the traces of the range, for each minute
  of trace start, their spans, their split reads (reads of a trace from a part
  other than its emitter; for a buffered trace, every part that holds it) and
  their evicted reads (the split reads that go to the bucket, `is_evicted`).
  `WholeLimits` caps the three totals (`max_spans`, `max_split_reads`,
  `max_evicted_reads`). When the whole range does not fit, `covered_from_ns`
  is moved later, to the boundary of a minute, the earliest one from which all
  three totals fit, and the answer is exact for `[covered_from_ns, to_ns)`.
  If the newest minute alone does not fit, the walk fails with
  `InvalidArgument` ("narrow the range"). A trace with more spans than
  `max_trace_spans` (by the indexes: the rows of every holder and of the
  buffers) is not read and not handed out; it is counted in `traces_over_cap`
  and `spans_in_traces_over_cap`, and takes no part in the caps. A trace is
  also over the cap when the bytes of the rows held for it, from all its
  parts, with what the walk holds besides, pass `state_bytes`: what was read
  is dropped, the trace is counted the same way, and the walk goes on. So
  "over the cap" is spans (`max_trace_spans`) or bytes (`state_bytes`). The
  spans counted by the plan are an upper bound: copies are counted until the
  walk drops them. Split reads are made as planned, except for a trace that is
  dropped for bytes: the holders after the one that did not fit are not read.
  The piece that did not fit is counted as a split read (and an evicted read
  if its part is off the disk), once, when its first slice is read: evicted
  reads never exceed split reads. Evicted reads are counted from memory by the plan, and again when
  they are made: a part can leave the disk after the plan, so the read that
  would pass `max_evicted_reads` is not made and the walk fails with
  `Unavailable` (the message starts with `PARTS_LEFT`, "parts left the disk
  during the walk"), the error the stop flag gives; try again. It repeats
  when the parts a range needs keep leaving the disk: end the range a few
  minutes earlier, where every part is already off the disk when the plan is
  made, or keep more on the disk (`--local-bytes` in the server).
- *A piece of a split trace is bounded while it is read, not before.* The
  rows of a trace in a holder other than the emitting part are read by
  `read_rows`, in slices of rows, and the real bytes of the rows read (counted
  as below) are charged after each slice: as soon as what the walk holds, with
  the trace in hand, passes `state_bytes`, the piece is let go, the trace is
  dropped and counted in `traces_over_cap`, and the other holders are not read.
  The first slice is 64 rows; each later one is as many rows as the bytes per
  row seen so far in the piece put at 8 MiB (`SLICE_BYTES`), at least 1, at most
  8,192 (`SLICE_ROWS`) and at most four times the rows read so far. So what is
  held passes the limit by at most one slice: at most 8,192 rows, sized at 8
  MiB by the rows already seen, so rows much larger than the ones before them
  make a slice larger. A piece that does not fit costs the reads up to the
  limit; there is no estimate before the first read. A piece that fits is read
  whole. The stop flag is checked before each slice; in bucket mode a slice
  makes one store call for each row group it touches, so a walk can outlive a
  stop by one such slice.
- *What a trace in hand is charged.* The bytes of a trace's rows are the bytes
  of its own rows, not a share of the batch they came in: for a string or
  binary column the bytes between the offsets of its rows and the offsets
  (4 or 8 a row), for a fixed-width column the width times the rows, one bit
  a row for validity where the column has nulls, and for a dictionary column
  the keys and the share of the dictionary values (the values are shared by
  the batch). A trace of large rows among small ones in one batch is charged
  about its own size, and so is a small trace beside large rows. The columns
  of a batch are classified once for the batch, and the rows of each trace are
  then a few additions.
- *Memory.* `ScanLimits.state_bytes` bounds everything the walk holds besides
  the batches read, as one running total: each check adds what the walk holds
  at that moment, and a trace in hand is never checked alone. The parts are 16
  bytes each. The buffers are one record for each buffered row, **32 bytes**
  (trace id 16, start 8, batch 4, row 4) in one vector that is sorted in place
  and charged before it is made, `32 x rows + 1024 x batches` (1 KiB for each
  buffered batch: the projected batch and its two arrays), for the whole walk:
  a trace is a
  run of equal ids in it and has no object of its own, so one-span traces and
  twenty-span traces cost the same. The copies of a span inside the buffers are
  chosen for one trace at a time, when the trace is needed (for the plan and
  again for the walk): the copy with the smallest `arrival`, among equal ones
  the first in batch order, the rule of the grouping the flush uses; the
  copies of one trace are charged on top of everything else as 80 bytes for
  each buffered row of that trace, except that a buffered trace with more than
  twice `max_trace_spans` records is counted over the cap without its copies
  being chosen, in the plan and in the walk alike. The plan is 64 bytes for each minute
  (charged before the minute is added) and is let go when the range has been
  chosen. When the buffers have been handed out the records are cut to one for
  each distinct trace (32 bytes a trace, to tell the parts' traces from the
  buffered ones) and the batches are let go. Then 8 bytes for each row group of
  the part being scanned, and for the trace in hand 169 bytes for each of its
  spans by the indexes (the worst case of the map that picks the copies, with
  the table's slack and the old table alive while it grows, and the rows), 160,
  and the bytes of its rows (above). A buffer full to its limit needs
  `32 x rows + 1024 x batches` and no more: the walk of 2.3 million rows (the
  engine's 512 MiB of buffers with the default limits, at about 230 bytes a
  row) is 75 MiB of state, and the server's 256 MiB state limit holds 8 million
  rows. Records of the whole buffer are listed even for a range that holds
  none of its traces, since the traces of the range are found among them; only
  the traces that can start before `to_ns` (their earliest start over the
  buffers and their parts is below it) have their copies chosen. The sort of
  the records is one in-memory sort that is not interrupted by the stop flag.
  Over the limit is `InvalidArgument`, except for the bytes of one trace
  (above).
- *Stopping.* The stop flag is checked once for every trace, once for every
  batch read (a batch is one row group), before every slice of a read of
  another holder (and so in a read of a piece), every few thousand entries while the plan is made, and
  around the sort of the buffer's records; a stopped walk returns
  `Unavailable`. So a walk ends at its next check after the flag is set. In
  bucket mode the worst case is one store call, and the store's deadline for
  one call is 90 s (a request is limited to 30 s, its retries to 20 s more): a
  batch of the part being scanned is one row group, one call, and a slice of
  another holder's rows is one call for each row group it touches, made one
  after the other, so up to that many times 90 s; plus one call of `each`. The
  gate of the server and its shutdown wait that long at most. An error of `each`
  ends the walk and is returned as it is; so is the error of a damaged or
  unavailable part, which `Error::Io` carries for an unavailable bucket as for
  `get_trace`.
- *What is held alive.* The walk copies the part list and the split map out of
  the snapshot and lets go of the rest of it (the buffers, the annotations, the
  logs, the metrics) as soon as the buffers are listed. The buffered
  batches are dropped when the buffered traces have been handed out, before
  the first part is scanned, so a long part phase does not pin buffered memory
  (the walk keeps one 32-byte record for each buffered trace, to skip them in
  the parts).
  The parts stay open through the snapshot, so a merge or retention that runs
  meanwhile cannot take away what the walk reads: it removes the part's
  directory, but the open files stay readable and their disk space stays in
  use until the walk ends. A caller that cloned the snapshot still holds the
  buffers.
- *Cost.* The plan reads no row: one pass over the in-memory trace index of
  each part that can hold a trace of the range, a hash lookup in the split map
  and a binary search in the buffered ids for each entry in range, and a
  binary search in every other holder of a split trace. From memory: the
  buffered rows, listed and sorted once, and, for the traces of the range,
  looked at twice (for the plan and for the walk) to choose the copies. From the disk or the bucket:
  for each part, the row groups that are not below the range, with the asked
  columns and `trace_id`, `span_id` and `arrival` (`attrs`, `events` and
  `links` are rebuilt only when asked); and for each split trace one
  read of each other holder (`read_rows`, in slices when large), which decodes
  a data page of each column read and, on an evicted part, makes 2 ranged
  requests the first time.
  The walk does not call `get_trace` for each trace, which would scan the
  buffer each time. The batches handed to `each` are views on what was read;
  they are valid during the call.

## Search

`Snapshot::search(&SearchQuery { query, from_ns, to_ns, limit })` returns the
newest `limit` spans whose text matches the query, with `start_ns` in
`[from_ns, to_ns)`, ordered by `(start_ns` descending, trace id, span id)`. A
hit is the span's trace id, span id, start, end, name, service name, operation
and request model. `Engine::search` takes a fresh snapshot and returns the hits
with `searched_through_lsn`; a snapshot has `searched_through_lsn()` too.
`query` is an `nwdb_textindex::Query`, built by `nwdb_engine::textindex::parse`
from the grammar documented in that crate (words are ANDed, `OR`, a leading `-`,
`"a phrase"`, `prefix*`, parentheses).

**Freshness: search covers flushed parts only.** Spans that are still in the
memory buffer (the active buffer, or the one being flushed) are not searched.
They become searchable at the next flush, at most `flush_interval` (30 seconds by
default) after they arrive, or sooner when the buffer reaches its size limit. The
log position returned with the hits is the highest position whose data is in
the parts that were searched: a caller that knows the position its own spans were
acknowledged at can tell whether they could be found yet. A snapshot never
changes: one taken before a flush does not see the part the flush writes.

What is searched is what the parts index: the text held in pieces (see the
segment README: text under 8 bytes, attribute values under 256 bytes that are
not under a content key, and text past a part's piece ceiling stay inline in the
span row and are not searched).

How the walk goes, and why it may stop early. Every span of a part starts no
later than the part's `U`, the largest maximum in the statistics of its
`start_ns` column (`PartReader::max_start_ns`). The parts are searched in
descending order of `U` (older part first among equal ones), the best `limit`
hits are held, and the walk stops when `limit` hits are held and the next
part's `U` is below the start of the worst held hit: a span enters the answer only
if it sorts before the worst held hit, the order starts with the start descending,
so no span of that part, nor of any later part (their `U` is no larger), can enter.
The test is strict, since a span that starts exactly at the worst held start can
win on trace id. The worst held hit only gets better as hits are added, so a part
that was ruled out stays ruled out. Parts whose time bounds cannot reach the
range (`min_start_ns >= to`, or `U < from`) are not looked at. `search_with_stats`
returns `SearchStats` (parts searched, skipped early and out of range, rows
matched and read, winner lookups, confirm bytes) and tests pin them.

Per part, `PartReader::search` gives the matching rows. They are read in ranges
(rows less than 64 apart are read together, at most 16,384 rows a call) with a
projection of nine columns that has none of the raw columns, so no piece is read
and no rope rebuilt (a test checks that a search of words reads no piece block;
only a phrase, which has to be confirmed against its text, reads pieces). Only the
`limit` best hits are held, so memory is one range of rows, the matching row
numbers of one part, the hits and the winner cache described next (at most
2^20 span entries, 8 bytes of span id and 16 of winner each plus map overhead;
one trace with more spans than that is still held whole).

The same span (trace id and span id) can be in two parts: a retry that crossed a
flush, until a merge. Only its winning copy is a hit: the one with the smallest
`arrival` (the log record the row arrived in), and among equal values the part
that is first in the list. This is the copy `get_trace` returns and a merge
keeps, so the answer does not change when parts are merged. A row that matches
is checked before it is held or counted toward the limit, whatever the limit,
the time range and the query: a losing copy is never returned, whether or not
the winner matches or lies in the time range, and the early stop above stays
valid. The check costs one read of the trace in each part that holds it (the span
ids and `arrival` of its rows are read, nothing else), once per search however
many parts have matching rows in it: a trace split over H parts costs H reads,
not H times H-1. The winner of every span id of the trace among all holders is
kept in a cache shared by the whole search, bounded at 2^20 span entries in
total (a single trace with more spans is still held whole); when adding a trace would pass the bound the cache is emptied first, which
costs reads again and never changes the answer. The check is only for a hit
whose trace is in the split map; a trace in one part is not checked. A search
reads `span_id` and `arrival` of a split trace from every part that holds it, so
damage in one of those parts fails a search whose hits are in other parts.
Spans in the buffers are not searched and always arrived later than the spans in
parts, so they need no check. The limit counts spans.

Limits of a search are those of `SearchLimits` (1,024 terms for a prefix, 256 MiB
of piece text read to confirm, 10 million rows a leaf); a query over one is
`Error::InvalidArgument` saying which. The terms and rows limits apply to each
part. The confirm limit is one budget for the whole search: each part is given
what the parts before it left, so a phrase of common words that occurs nowhere
reads at most 256 MiB in all, not in each part (the message then names the part's
remaining budget). The text index and the row
lists of the parts a flush writes have the budgets
`EngineOptions::text_index_budget_bytes` and `EngineOptions::row_list_budget_bytes`
(32 MiB each by default, per part being written).

## Known limits

- A window with more than 10,000,000 log rows stays in several parts: the
  flush cuts it at the cap and merges never pass it (see Compaction), so such
  a window is not merged into one part, and a query reads each of its parts.
  `windows_with_many_parts` does not count it.
- A quiet window of more metric parts than `max_parts` (after a period with
  compaction off, say) is merged newest first, `max_parts` at a time, so each
  step rewrites the output of the step before: about `parts / max_parts`
  rewrites of the window where span parts need one. Metric merges must take
  the newest parts to keep the copy a read keeps (see Compaction).
- A metric query's carry map is not pruned: a series it groups stays in it
  from its first cluster of windows to the end of the query, after its last
  point too, at about 176 bytes (`CARRY_BYTES`) plus its state. So even a
  `count` of a gauge or a `sum` of a delta sum, which carry nothing else, can
  reach the state budget over a long range with many short-lived series: about
  380,000 series ever seen at the 64 MiB default.
- `group_of` is called once per query for a series it groups, and the group is
  carried with the series' state, but a series it leaves out is asked again in
  each cluster of windows, so a filter costs one call per left-out series per
  cluster.
- A search (`text`) over log parts is bounded by `SearchLimits`. With the
  default `max_leaf_rows` of 10,000,000 equal to the row cap, no word, prefix
  or negation on one part is refused as too broad, since a part has no more
  rows than that; a caller that passes a lower `max_leaf_rows` gets
  `InvalidArgument` for a word that matches more rows than that in a part. The
  other limits still apply and can refuse a query on a full part: a prefix that
  expands to more than 1,024 terms, and phrases and long words whose
  confirmation reads more than 256 MiB of text in all the parts together.
- `list_traces` combines the per-trace summaries of every part (and of the
  buffers) that holds the trace (`TraceSummary::merge`, crates/core/src/summary.rs),
  whatever copy of a span each was built from. A span stored in two parts, or in
  a part and the buffers, is therefore counted twice (span count, token sums)
  until the parts are merged (the merge keeps one copy and writes the summary
  from the rows it kept) or, for the buffers, until the flush has happened. More
  than the counts is affected: the fields a listing shows and filters on (root
  name and root service, models, session id, user id, start, end, error) are the
  smallest, largest or union over all copies, so they can come from a copy that
  `get_trace` and `search` do not show, for example a later-arriving copy with
  another root name, model or session, an error, or an earlier start or later
  end. `aggregate_tokens` does not read summaries: it scans the span rows of the
  parts, so it counts every stored copy with that copy's own model, tokens and
  start (the buffers are de-duplicated by span id). This holds for any span
  stored twice, not only for identical copies. Copies of a span in parts of
  different windows (see Compaction) are never in one merge, so for those this
  lasts until retention removes the parts. `get_trace` and `search` always show
  exactly one copy of a span, the one with the smallest `arrival`, before and
  after any merge.
- An annotation lives as long as the window that ends last among those that
  held its trace when it was flushed (see Retention): it goes with that window
  even if a later-ending window still holds part of the trace, so a trace
  spread over windows can be readable with its annotations gone. Annotation parts of one window are merged into one, and a delete record
  stays in the part until the window expires, so a window of mostly deletes
  does not shrink. A flush that carries annotations fails once with
  `Unavailable` (and is retried by the flusher; `flush()` returns the error)
  when a retention replacement that removed parts landed while it was
  writing its parts.
- A span id of an annotation is not checked against the trace's spans (spans
  may arrive later), and an annotation for a trace the engine does not know
  yet is refused ("unknown trace"): annotate after the spans were
  acknowledged.
- A trace's annotations in the buffer are found by reading every buffered
  annotation (`annotations`), or once for a whole list or a page of traces
  (`list_traces` with a filter, `annotations_many`), and `known_traces` reads
  the trace id column of every buffered batch for ids it did not find in a
  part; both cost time proportional to the buffer.
- Reading a trace's annotations costs time in proportion to the records stored
  for that trace, delete records included (a delete of an identity that never
  existed is stored like any other record until its window expires). The
  limits bound what is returned and held, not what is read.
- The annotation filter of a list builds one set of matching trace ids per
  window it meets, up to 1,048,576 ids; a window past that is answered trace by
  trace.
- A trace's rows are found in the buffers by reading the trace id column of
  every buffered batch; `list_traces` summarises the whole buffer per call. Both
  cost time proportional to the buffer, and are fine for a buffer of a few
  hundred megabytes but are not an index.
- `get_trace` holds a whole trace in memory (up to twice, while merging
  sources). Batches are byte-bounded, the trace as a whole is not.
- What a log listing holds depends on what matches in one way, and its time
  in another. A search (`text`) holds 4 bytes for every matching row of the
  part it is searching, until the part is done: 40 MB at the search limit of
  10 million rows (`max_leaf_rows`), even when the page is empty because
  another filter rejects every match. While it collects the rows it peaks at
  about two to three times that, 8 to 12 bytes a match (80 to 120 MB at the
  limit; measured with 400,000 matches: the search alone peaks at 4.2 MB,
  10.5 bytes a row, and the engine adds one chunk of key columns, the same for
  50,000 matches); concurrent searches of common words add up. A listing for a trace
  holds one window of its rows (16,384) however many the trace has, but its
  time is linear in the rows of the trace when the filters reject them
  (about 33 ns a row).
- Memory accounting of span, log, metric and profile batches uses Arrow's own memory
  estimate, including spare capacity of the builders, plus 216 bytes per column
  of each batch, which the estimate leaves out (the array structs, their `Arc`s
  and buffer headers, the allocator's rounding). Measured with the counting
  allocator of `nwdb-testkit` on the batches of one request of 1 to 20 rows:
  a log batch (21 columns) holds 25,197 bytes against an estimate of 21,236
  (3,961 more, 189 a column), a span batch (37 columns) holds 37,017 against
  30,303 (6,714 more, 181 a column), and a metric batch (37 columns) needs 202
  to 209 a column (a one-point gauge holds 80,089 bytes against 72,361),
  whatever the number of rows; without the addition the count was 15 to 20%
  below the heap held, and `max_buffered_bytes` was not a bound, and at 190 a
  column metric batches were counted about 1% below it. One value serves the
  tables: the largest, 209, with a few bytes to spare. The `stack` column of a
  profile batch holds further arrays inside its dictionary, counted as more
  columns. There is no
  per-batch constant: the fit of one comes out negative. The same function
  counts a request in admission, in the buffer, in `buffered_bytes`, in the
  flush trigger and after a replay. A test for logs and one for spans pin that
  the counted bytes are never below the heap a flush gives back, and
  `batches_of_every_table_are_counted_at_no_less_than_the_heap_they_hold` that
  the count of a batch of each table is never below the heap it holds. Small
  batches count for more than their values. The bound is on the buffer, not on
  in-flight query results.
- Back-pressure is checked before a request is admitted, and the bytes of
  requests already in flight (admitted, not yet in the buffer) are counted at
  the check, so concurrent requests do not overshoot `max_buffered_bytes`. A
  request is admitted if the total including it stays within the limit; one
  request larger than the limit is admitted only when nothing else is
  buffered.
- Flush is one part per window per flush: many windows in one buffer make many
  small parts, which compaction merges.
- Retention removes whole parts and nothing else: the buffer and the log are
  not touched by it. There is no object store.
- A merge is stopped only at the places that read the stop flag: a span merge
  between inputs being verified and between chunks, an annotation merge between
  inputs being verified and every 64 output blocks, log and metric merges
  between inputs being verified and between the runs or ranges they read.
  Shutdown therefore waits
  for the one input being verified, the chunk (32 MiB of rows by default), the
  64 blocks or the range that are running, or the writer's `finish`, whichever is
  longest; a merge whose output is written is finished, not stopped. A window that gets a
  small late part more rarely than `quiet` is rewritten whole each time.
- The output of a merge, up to `max_input_bytes` of data, is written while its
  inputs are still on disk, so a merge needs that much space in addition. With
  `min_free_bytes` set it does not start while less is free than the floor and
  the bytes of its inputs. That is looked at once: a merge that is running goes
  on, and what it writes beside the requests that are taken meanwhile can bring
  the free space below the floor. A merge or a flush that then fails for lack of
  space is tried again and ends nothing. An output that is larger than its
  inputs is possible in principle and was not measured. A merge that has to wait
  counts as a failed one: its window is tried again after 30 seconds, then after
  60, up to 32 minutes, and after space is back it can still wait that long.
  Without the check a full disk makes the merge fail (the window backs off and is
  tried again) and also fails log appends, which is `Fatal` for the log.
- `min_free_bytes` is a margin, not a reservation. Another writer that takes the
  space faster than the 100 ms between two readings, or a floor that is too low,
  still makes a write of the log fail, which is `Fatal`; nothing acknowledged is
  lost. The reserve above the floor is for one flush of everything accepted,
  whose records are in the log until it is committed. How many bytes a flush
  writes has no bound in the code: for text of words it was 0.47 of the bytes the
  buffer counted, for random text, which does not compress, 1.61 (40 requests of
  1 MiB each; more than half of it is the text index). The reserve is 2 for each
  byte. Not measured: a buffer that is spread over very many time windows, each
  of which gets a part with its own files. The floor itself is what remains for
  the rest: the records that still wait for the log (at most
  `max_wal_pending_bytes`, and what passes that limit together), the request that
  is admitted, which its own check does not count, and what was written since the
  reading. With the ratios of random text (0.97 in the log and 1.61 in a part) that
  is up to 170 MiB for a request of 64 MiB, and 0.58 for each byte that waits for
  the log, 297 MiB if `max_buffered_bytes` of 512 MiB wait. A floor that does not
  cover both brings back the failed write of the log, or a flush that fails for
  lack of space every second in which a request is refused, and nothing is admitted
  until retention or somebody frees space.
- A buffer that is to fill up to `max_buffered_bytes` needs twice that free above
  the floor: with the defaults, 1 GiB. With less it is flushed when a request is
  refused for it, and requests are refused until that flush is over.
- Below the floor a flush that does not fit is tried again when its buffer is a
  `flush_interval` old, or every second with a full buffer or while requests are
  refused, and writes until the disk is full each time. What a failed attempt
  wrote is removed.
- A start needs room for one manifest version when a crash left a part directory
  behind, and room for a flush when the records in the log fill the buffer. With
  less it fails, and works when there is space.
- The free space is that of the file system of the data directory. Inodes are
  not counted, and in bucket mode no local part is evicted because space is
  short.
- An admission that finds the reading old measures on its own thread, with the
  read lock of the log that every admission holds. On a network file system that
  does not answer it waits, and `shutdown` with it, which needs that lock for
  itself; the other admissions go on with the old number. `min_free_bytes` 0
  takes the call away. While no request arrives, `disk_free_bytes` is as old as
  the last maintenance pass: about 10 seconds, and longer while a merge runs.
- The inputs of a merge are ordered by part id, which is the order of flushes,
  not of the data they hold (a merged part has a newer id than a flush
  published before it was merged). For the other kinds only which of two
  identical copies is kept depends on it. For metric parts it
  decides which copy of a point is kept, which is why their merges take the
  newest parts of a window (see Compaction, "Metric parts").
- The age limit counts from the first batch that entered an empty buffer.
- A callback that panics is caught and ignored; a panic anywhere else on the
  applier thread would leave `shutdown` waiting.

## The crash test

`src/bin/nwdb-crashtest.rs` is a test tool, not part of the database. Its
child process ingests records, prints each acknowledged id, and marks a flush
from `FlushFrozen` to `Trimmed` through the stage hook. Two kinds of test run it.

- `tests/crash.rs` runs it as a child process on one directory 24 times, kills
  it with SIGKILL after a seeded random delay, reopens the directory (half the
  recoveries with a small buffer, so the replay-time flush runs), and checks
  that every record the child printed as acknowledged is present exactly once,
  that queries work, and that the engine accepts and flushes a new record. It
  reports how many kills found a flush in progress (the marker covers the
  trim) and how many left a temporary or an unreferenced finished part
  directory behind, looking at the directory without opening the manifest.
- `tests/bucket_crash.rs` does the same with the child in bucket mode
  (`NWDB_STORE_URL` is a `file://` URL of a directory the test shares, and
  `NWDB_TAKE_OVER` and `NWDB_DISCARD_LOCAL_LOG` set the two switches), at every
  stage of a flush, of a merge and of start-up including `Uploaded`, and checks
  that bucket and disk hold exactly what the manifest names after the restart.
- `tests/crash_stages.rs` makes the child abort itself (`std::process::abort`)
  at a named stage on its n-th occurrence, so every flush stage, every
  replacement stage and every start-up stage is hit deterministically. For each it checks the on-disk state
  that stage should leave (for example unreferenced finished parts after
  `AllPartsWritten`; referenced parts and obsolete log files after
  `Committed`), reopens, and checks every acknowledged record is present
  exactly once, queries work, and a new record is accepted and flushed. The
  start-up stages are run on a directory with leftovers and a log to replay,
  with a buffer small enough that the replay flushes.

`tests/crash_logs.rs` runs the child with `NWDB_LOGS=with`: it ingests a log
record of two rows for each span record, in windows that depend on the id (and
now and then far in the future), aborts at each stage of a flush that writes
log parts (`PartWritten` after the first part, in the middle and after many
parts) and of a start-up that replays log records, and under SIGKILL, and
checks that every acknowledged log row is shown once after the restart, that
no part of a flush that did not commit is live afterwards, and that no
directory is left over. It also aborts a child that opens a directory with
log parts of several windows at each stage of a merge (the merge of log parts
is chosen from the order of the policy) and of a retention replacement, and
checks the manifest at each (merge inputs live or all replaced by one part with
their rows; the retention commit one version that removes the parts of every
kind), then the recovery.

`tests/crash_annotations.rs` runs the child with `NWDB_ANNOTATE`: it annotates
the traces it ingests (or, alone, traces that are already stored), aborts at
each stage of a flush that carries spans and annotations, of a flush that
carries only annotations, and of a start-up that replays annotation records,
and checks that every acknowledged annotation is the winner exactly once after
the restart and that no part directory is left over.

`tests/crash_metrics.rs` runs the child with `NWDB_METRICS=with` under SIGKILL
and checks that every acknowledged metric point is read once after the
restart. `tests/crash_metric_parts.rs` makes the child ingest a metric record
of two points, in one of three metric windows, for each span record, aborts it
at each stage of a flush that writes metric parts, of a start-up that replays
metric records, of a merge of metric parts and of a retention replacement that
removes them, and checks that every acknowledged point is read once (a `count`
over the whole range), that no part of a flush or merge that did not commit is
live afterwards and that no directory is left over. `tests/metric_model.rs`
walks metric ingests (retried requests, late points, resets, flagged points,
cumulative and delta streams), flushes, restarts, crashes, merges and
retention against a model that keeps every copy and reads the first.

`tests/startup_safety.rs` and `tests/regressions_second_pass.rs` check that
every refusal, including each kind of refused replay with a buffer so small
that the replay would flush after every record, leaves the directory byte for
byte as it was and that restoring what was lost lets it open;
`tests/injected.rs` injects errors and panics through the hook;
`tests/shutdown_races.rs` runs `flush`, `ingest` and two `shutdown` calls at
once. `tests/log_rotation.rs` checks the size of `wal/` after a flush and
opens a copy of the directory taken at each stage of a flush, with records
acknowledged after the freeze, to see that exactly the records not in parts are
replayed. `tests/compaction.rs` tests merging end to end (a resent span counted twice
and then once, a trace split over flushes in one part afterwards, the quiet
rule and late data, errors before the commit, a failing window that backs off
without holding back another, a damaged input, a flush and queries during a
merge, shutdown during a merge, the size of span-only data before and after,
and ingest, flush, queries, retention and merging at once); `tests/model.rs`
also runs the random walk with compaction and retention, in which spans are sent
again across flushes; `tests/crash_stages.rs` aborts the child at each stage of
a merge and its replacement. `tests/retention.rs` runs retention against a model with a clock the
test moves (across flushes and restarts), checks the boundaries, the thread,
shutdown during a pass, and ingest, flush, queries and maintenance at once for
a few seconds. The replace operation itself, which no public call reaches, is
tested inside the crate (`src/replace_tests.rs`): an old snapshot reads every
trace after the removal, a flush and a replacement wait for each other, errors
before the commit change nothing, and a directory that cannot be deleted is
retried. `tests/crash_stages.rs` also starts the child on a directory with
expired parts and a fixed clock, so that retention's replacement is aborted at
each of its stages.

Known limit: killing a process does not drop the operating system's page
cache, so a write that was never synced is still seen by the next start. The
tests therefore prove the order of the steps and the recovery rules, not the
order of the syncs; a power-loss test would be needed for that.
