# Checkpoints

The engine is built in small steps. Each checkpoint is a tested increment:
its tests pass in a Linux container, it has been through an independent
review, and it is committed, tagged `checkpoint-NN` and pushed.

```
Progress  [████████████████]  16 of 16 checkpoints
```

| # | Checkpoint | State |
|---|---|---|
| 0 | Repository set-up: licence, design, experiments and measured results | done |
| 1 | Storage core as libraries: shared types, write-ahead log, span parts (segment files, trace index, summary), manifest | done |
| 2 | Engine: memory buffer, flush, recovery from the log, snapshot reads; open a trace, list traces, aggregate | done |
| 3 | Server: OTLP door for traces, HTTP query API, container image, end-to-end test with the generator | done |
| 4 | Large text out of line, each distinct piece stored once | done |
| 5 | Text index over distinct pieces; search | done |
| 6 | Compaction, retention, late spans | done |
| 7 | Scores and annotations | done |
| 8 | Logs | done |
| 9 | Metrics | done |
| 10 | SQL and a Postgres-compatible endpoint | done |
| 11 | OTel-Arrow door | done |
| 12 | Semantic-convention mapping | done |
| 13 | Object-store backend | done |
| 14 | Entity graph | done |
| 15 | Profiles | done |

Benchmarks against the baseline are re-run when a checkpoint changes the
write or read path, and added to [benchmarks](benchmarks/README.md).

## Checkpoint 1: storage core

Four library crates, 152 tests, no server yet.

| Crate | What it does |
|---|---|
| `nwdb-core` | Ids, errors, time windows, byte-based batch limits, the span table and its builder, per-trace summaries and how to merge them, part metadata |
| `nwdb-wal` | Write-ahead log with group commit. A record is acknowledged only after the sync that covers it |
| `nwdb-segment` | One immutable part: span rows with a trace's spans adjacent, a trace index, a per-trace summary. Writer and reader |
| `nwdb-manifest` | The list of live parts, published as numbered files with create-if-absent |

Each crate's README documents its file formats and rules.

An independent review of the first version found twelve defects, each proven
with a failing test, among them three that could lose acknowledged data
without an error. All were fixed and the tests kept as regressions:

- Damage in the middle of the log is now reported and the file left alone; it
  used to be treated as the end of the log, discarding every later record and
  reusing its sequence numbers. A torn tail is still repaired automatically.
- Replaying from a position that was already trimmed, or beyond the end of
  the log, is an error; the engine can also tell the log never to number below
  what is already in data files.
- A missing manifest is never read as an empty database next to existing
  parts, and a manifest must be opened explicitly as new or as existing.
- State read at start-up is synced before it is trusted.
- A component whose state is unknown after a failed sync returns a distinct
  error that means "restart and recover" and refuses further work.
- Damaged Parquet files produce an error; the Parquet library's panics on bad
  input are contained. Span files carry checksums that can be verified.
- Readers never wait for a manifest commit, read batches are bounded by
  bytes, and part files are held open so a read survives the part's deletion.

Known limits at this checkpoint: behaviour under real power loss rests on the
order of writes and syncs and is not yet exercised by crash injection; that
arrives with the engine in checkpoint 2.

## Checkpoint 2: engine

`nwdb-engine` joins the four storage crates into a database library. A
request is written to the log, acknowledged once the log is synced, visible to
queries from that moment, written into parts later, and recovered after a
crash at any point. Queries read a snapshot that neither blocks nor is blocked
by ingest and flush. Three queries exist: open a trace, list traces in a time
range with filters, and token totals per model.

How it was tested:

- A model-based randomized test: random ingest, flushes, restarts, retries
  and malformed traces, with every query compared against a simple model.
- Crash injection at every stage of a flush and of start-up: the process
  aborts at a named point, the on-disk state is checked, the database is
  reopened, and every acknowledged record must be present exactly once.
- Repeated `kill -9` at random moments under load.
- Injected failures and panics inside a flush.
- For every start-up refusal (lost or older manifest, lost log, damaged part,
  a log record that does not decode): the data directory must be byte for
  byte what it was before the refused start.

An independent review found eight defects, six of them proven with failing
tests. All were fixed and the tests kept as regressions:

- Start-up used to delete part directories and commit a manifest version
  before it had checked that the log and the manifest agree. With the newest
  manifest file lost, it deleted the parts only that file knew and then
  refused to start. Start-up now changes nothing until every check has
  passed, and deletes leftovers only after the log has replayed.
- A log that ends before the position the manifest records proves that log
  files were lost. That used to be accepted silently; it is now refused,
  unless the operator explicitly accepts the loss.
- A damaged log file that is no longer needed no longer blocks start-up.
- Token totals counted a retried span twice while it was still in memory.
- A trace's summary could depend on when its spans were flushed. It is now a
  function of the trace's set of spans only.
- A stray part directory with an impossible id could stop all flushes; the
  directory lock could be bypassed by deleting a file; a panic inside a flush
  could lose acknowledged data; a flush racing shutdown could write after the
  lock was released.

The span table also gained the instrumentation scope's attributes and the
resource and scope schema URLs, so nothing a sender puts in an OTLP request is
dropped.

A second independent review, of the fixes themselves, ran after the tag and
found three more defects. They are fixed in the commits that follow
`checkpoint-02`:

- The statement above, that a refused start leaves the directory unchanged,
  was not true for one kind of refusal: a log record that does not decode.
  By the time replay reached it, start-up had already written parts and
  committed manifest versions. Start-up now reads and checks every log record
  before its first change. No acknowledged data was at risk.
- A stray part directory with an id a little below the limit could still use
  up the id space. Ids far above anything the database has handed out no
  longer count.
- Token totals could depend on flush timing when a sender reported negative
  token counts. A negative number is no longer treated as a count.

Four tests that could pass for the wrong reason were tightened; the
crash-injection tests now require proof that the process died at the named
stage.

Known limits at this checkpoint:

- Killing a process does not drop the operating system's page cache, so the
  order of syncs is still untested against real power loss.
- No compaction: every flush adds parts, and a span retried across a flush is
  stored twice (reads of one trace remove the duplicate; counts do not).
- A whole trace is held in memory to read it.

## Checkpoint 3: server

The database now runs as one process, `nightswatchdb`, with a container
image. It accepts traces over OTLP gRPC and reads them back over a small HTTP
API: open a trace as JSON or as OTLP, list traces with filters, token totals
per model. How to run it is in the [server README](../crates/server/README.md).

What was added, beyond the process itself:

- **OTLP decoding without a protobuf library.** Requests are read with the
  crate's own wire reader. A sender gets its reply only after the request is
  in the log and synced.
- **The OTLP door handles the gRPC call itself**, on the HTTP library, with
  no gRPC library in the server. That is what lets it take memory budget for
  a message from its 5-byte header, before any of the message is held, and
  cap decompression at the size the message claims.
- **Resource and scope are stored once per batch**, as dictionary columns,
  instead of once per span.
- **One bad span does not sink its request or its trace.** A span with an
  invalid id is rejected alone and reported to the sender as OTLP partial
  success. Stored bytes that are not valid (a string cut inside a character,
  for instance) are shown with a replacement character in JSON and repaired
  in the OTLP view, so the rest of the trace always reads.
- **Reading streams.** A trace is written to the client as it is rendered,
  with a few kilobytes of working memory whatever the size of the trace.
- **A benchmark harness** (`scripts/bench.sh`, `bench/querybench`) that loads
  a dataset into the container and records ingest cost, storage, restart
  times and query latencies.

How it was tested: unit and integration tests in each crate (395 in the
workspace at this checkpoint); requests truncated at every length, with
flipped bits and random bytes; comparison against the reference OTLP types;
hand-written HTTP/2 clients that stall, trickle, reset streams and open more
streams than allowed, with memory measured by a counting allocator; the real
binary under signals; and an end-to-end run in containers, in CI on every
push, that loads generated traces from a Go gRPC client, half of them
compressed, and checks them after `kill -9` and after a clean stop.

Two independent reviews. The first found fifteen defects, the second, of the
fixes, ten more. Each proven one is kept as a regression test. The ones that
mattered most:

- A small request could make the decoder allocate without bound, because the
  resource was copied onto every span. Decoded size is now bounded by the
  request size, and the door charges for the measured worst case.
- The door's memory budget did not bound its memory: the gRPC library
  buffered whole messages before the budget was asked, a reset stream gave
  its budget back while its work went on, a slow sender could hold the
  budget for ever, and waiting streams held data outside it. All four are
  closed, with limits on calls, connections, waits and receive time.
- One stored span with a bad byte made its whole trace unreadable.
- Shutdown hung while any sender held a stream open; clients that did not
  read could freeze the API, health check included.
- A web page could read traces from an instance on the user's own machine
  (DNS rebinding). The API now checks the `Host` header.
- The part format changed without its version changing. It is now version 3,
  and an older part is refused with a message that says so.

Known limits at this checkpoint:

- No authentication and no TLS. Both listeners bind to loopback by default.
  An unauthenticated door cannot be made proof against a sender that keeps
  retrying; what is bounded is memory, waiting time and what a refused sender
  is told (retry or do not).
- The second round of server fixes has not itself had an independent review.
- OTLP over HTTP, logs and metrics are not accepted yet.
- No compaction and no large-text store: every flush adds small parts, and
  message text is stored in the span rows. Both are the next checkpoints, and
  the storage and query numbers will not resemble the experiments' until
  they land.
- Benchmarks: the harness has only been run on its smoke dataset. Measured
  results for the two reference datasets are not in the repository yet.
- A log file stays on disk until it reaches its size limit even when
  everything in it has been flushed.
- A whole trace is held in memory by the engine while it is read.

## Checkpoint 4: large text stored once

In agent traces every model call sends the system prompt, the tool
definitions and the conversation so far again. A part now stores each distinct
piece of that text once.

- When a part is written, large text is cut out of the bytes of a span's
  attributes, events and links exactly as the sender sent them: any long
  value, every value under a known content attribute, and each message of a
  JSON array of messages separately. The span row keeps the small bytes and
  references to the pieces.
- Nothing is re-encoded. A value is read by putting its bytes and pieces back
  together, so it is the sender's bytes by construction, and each rebuilt
  value is checked against a checksum taken when it was written.
- Two pieces share storage only if their bytes are equal. A hash finds the
  candidates and the bytes are then compared, because a hash alone would let
  one sender's text stand in for another's.
- Listing traces and summing tokens never open the text files.
- The part format is version 5. Parts written by earlier development versions
  are refused with a message that says so.

Measured in the tests (small data, debug builds; not a benchmark):

| Data | Text as sent | Stored | |
|---|---|---|---|
| Agent conversations, 3 traces of 30 calls | 14.4 MB | 0.54 MB | 27 times smaller |
| A growing conversation through the server | 2.08 MB | 0.10 MB | 21 times smaller |
| Text with no repetition | 1.35 MB | | the part is 1.4% larger than without the store |

Measured with the benchmark harness on the reference datasets (2 CPUs, 4 GB;
full results in [benchmarks](benchmarks/README.md)): 8.0 GB of agent-trace
text is stored in 62.1 MB, 129 times smaller, which is what the experiment
predicted and about an eighth of what the ClickHouse baseline needed for the
same data. Ten million spans without text take 560 MB, which is worse than
the experiment and worse than the baseline.

Sharing is within one part. Parts are only merged by compaction, which is
checkpoint 6, so the same system prompt is stored once per flush rather than
once per time window. On the text-heavy dataset that already reaches the
experiment's size; on span-only data the many small parts cost space.

An independent review found no input for which a value read back differs from
what was written. It did find five defects in bounds and in the handling of
damaged files, each proven with a failing test and fixed:

- Two parts whose text files had equal lengths could have them swapped, and a
  part would then return the other part's text without an error. The text
  files are now bound to their part by checksum when the part is opened.
- One flipped bit in a span row could make a read return a piece belonging to
  another span. Every rebuilt value now carries a checksum.
- Reading one 4 KB span could decompress a thousand blocks; a crafted row
  could ask for a terabyte and abort the process. Blocks are now read once
  per batch, and sizes are checked before anything is allocated.
- Memory grew with the number of pieces, and a sender could choose to send
  millions of tiny ones. There is now a smallest piece, a largest number of
  pieces per part, and compact tables: an open part holds about one byte per
  piece instead of twelve.

Two things found outside the review, by running the benchmark harness on ten
million spans:

- Listing the newest traces took 6.4 seconds. It read every trace summary in
  the range and asked every part about every trace. It now reads newest first
  and stops when the answer cannot change, and it keeps a map of the traces
  that are spread over more than one part. The tests count the work done per
  query, and were checked to fail when the stopping rule is deliberately
  broken.
- The harness itself needed half an hour to page through the traces, for the
  same reason.

Known limits at this checkpoint:

- The fixes of this checkpoint have not yet had a second independent review.
- A value shorter than 8 bytes is never stored as a piece, and text beyond
  16.7 million pieces in one part is stored in the row.
- Verifying a part rebuilds every value in it.
- Span-only data takes more space than the baseline until parts are
  compacted. Token totals over a long range read every part on one thread.

## Checkpoint 5: full-text search

The text a part stores once is now indexed once, and
`GET /api/v1/search` returns the newest spans whose messages match a query.

- **An index of our own, over pieces instead of spans.** `nwdb-textindex` is
  an inverted index with its own file format and no search library under it.
  A part indexes each distinct piece of text once (`text.idx`) and keeps, per
  piece, the rows that use it (`text.rows`). A system prompt that ten thousand
  spans repeat is cut into words once, and a phrase in it is checked once.
- **The query language.** Words are ANDed; `OR`, a leading `-` for NOT,
  `"a phrase"`, `prefix*` and parentheses. ASCII case does not matter and any
  script is a word. The index holds no positions: a phrase finds its
  candidates by its words and is confirmed against the text of the piece, so
  a phrase must lie inside one message.
- **JSON is searched as the text it encodes.** A piece that is a complete JSON
  value is indexed with its escapes decoded, so a word after `\n` or one
  written as `\u00e9` is found. The stored bytes are not changed.
- **Every cost has a limit.** How many terms a prefix may expand to, how many
  rows one word may match in a part, and how much text one search may read to
  confirm phrases (one budget for the whole search). Over a limit is an error
  that says which, not a slow query.
- **Bounded memory on both sides.** The index is built within a byte budget
  whatever the input (one very large message is spread over several index
  segments), and a search reads each group of row lists once however many
  pieces match.
- **The part format is version 7.** The index files are bound to their part by
  checksum when the part is opened, like the text files of checkpoint 4.

Measured with the benchmark harness (2 CPUs, 4 GB; full results in
[benchmarks](benchmarks/README.md)): on 8.0 GB of agent-trace text, the newest
20 spans for a word, an AND, an OR or a prefix come back in 0.24 to 0.30 ms at
the median, a NOT in 0.57 ms and a phrase in 1.5 ms. The part files, text
index included, take 87.8 MB.

What is searched: the pieces, in flushed parts. Not searched: spans still in
the memory buffer (at most one flush interval, 30 seconds by default), values
too short to be pieces, and the promoted columns such as the span name and the
service, which the list filters cover.

How it was tested: searches over random text compared with a scan of the same
text, for every operator, through the index alone, through a part, through the
engine and through the server; index and row files truncated, swapped between
parts and damaged byte by byte; memory measured while building and searching;
and the end-to-end run now searches for a word and a phrase before a crash,
after `kill -9` and after a clean stop.

Two independent examinations of the search path and a second pass over the
fixes found these defects, each proven with a failing test first and kept as
a regression:

- Index and row files of another part, of equal length, were accepted, and a
  search then answered from the wrong part's text.
- A span stored twice could be returned as either copy depending on `limit`.
  (The rule that settles this is in checkpoint 6.)
- A word after a JSON escape was not found: `Hello\nError` was indexed as the
  word `nerror`.
- One large message made of distinct words took the index builder far past
  its memory budget.
- A common word read the row lists once per matching piece instead of once.
- An empty AND matched nothing instead of everything.
- Checking which copy of a duplicated span to show cost a number of reads that
  grew with the square of the number of parts holding the trace.

Known limits at this checkpoint:

- A value that is not complete, valid JSON (a message array cut off by a
  sender's length limit, for instance) is indexed as plain text. A word that
  directly follows an escape in it is not found.
- No ranking. Results are the newest matching spans.
- Of a span stored twice, only the copy that arrived first is ever returned,
  even when only the later copy matches.
- Damage in one part fails a search that has to read that part, including to
  decide which copy of a span in a split trace to show.

## Checkpoint 6: compaction, retention, late spans

A flush writes one small part per 15-minute window. A background thread now
merges them, removes data past its retention, and trims the log.

- **Merging.** Parts of similar size in one window are merged once there are
  four (so data that keeps arriving is rewritten a logarithmic number of
  times, about six bytes written per byte ingested in the simulation), and a
  window that has gone quiet becomes one part. A merge never crosses a window,
  holds no lock while it works, and runs in bounded memory: it reads a
  chunk of rows at a time (32 MiB by default) and carries the stored text over
  without rebuilding it.
- **Retention.** `--retention 7d` removes parts whose whole window is older
  than that, all expired parts in one step, so a query sees a part or does
  not. Retention is not held up by a busy merge.
- **Late and repeated spans.** Every span row now carries `arrival`, the
  number of the log record that brought it. Where one span is stored more than
  once (a sender's retry that crossed a flush), the copy that arrived first is
  the one shown: by a flush, by a merge, when a trace is opened and in search.
  The number comes from the log, so a crash, a restart or the order of merges
  cannot change which copy that is. A merge drops the later copies.
- **The log is rotated after each flush**, so it no longer keeps records that
  are already in parts.
- **Shutdown does not wait for a merge.** A running merge is abandoned and
  leaves nothing behind; the next start merges again.
- **Smaller span tables.** Column encodings were chosen per column (deltas for
  sorted values, bytes split by position for ids).

Measured with the benchmark harness (2 CPUs, 4 GB; full results in
[benchmarks](benchmarks/README.md)): ten million spans without text take
431 MB in 95 parts, one per window, down from 560 MB in 125 parts, and less
than the ClickHouse baseline's 469 MB. The saving came from the column
encodings, not from merging, which rewrote 143.2 MB into 142.8 MB; what
merging buys is one part per window for queries and, on text, sharing across
flushes. The log holds 4 KB after a load instead of 134 MB.

How it was tested: the process is aborted at every stage of a merge and of a
replacement, and each acknowledged record must be there exactly once after the
restart; ingest, flushes, queries, retention and merges run concurrently
against a model; merges with damaged inputs, at the piece ceiling, stopped
half way, and with resident memory measured; rotation with a file that cannot
be created and with a directory sync that fails.

Two independent examinations and a second pass over the fixes found these
defects, each proven with a failing test first:

- Which copy of a repeated span was kept depended on part order: a tiered
  merge could keep the later one, and the answer changed when another window
  was merged.
- A window that kept merging could hold retention back without bound.
- A failed log rotation left the log unusable until a restart; a failed
  directory sync during rotation could leave files that a restart refused.
- Very large option values overflowed and panicked a background thread.
- A merge whose inputs held more text pieces than one part may hold moved text
  out of the index, so searches lost hits. Such a merge is now not chosen.
- A row listed under the wrong trace by a damaged index was merged as data.
- Shutdown waited for a merge to finish, which could be minutes.

After the fixes, each behaviour the fixes of checkpoints 5 and 6 added was
taken out again, one at a time, to see a test fail: 53 removals. For 42 a test
failed as it should. Two were expected to change nothing and changed nothing
(the order of a merge's inputs and the order in which parts are read no longer
decide which copy of a span is shown). One could not be reached by any input.
For the remaining eight no test noticed, among them the comparison of a row's
trace id in a merge and the arrival term of a flush's sort key; a test was
added or tightened for each until the removal made it fail.

Known limits at this checkpoint:

- Until a merge has dropped the later copy of a repeated span, token totals
  count both, and a trace listing can show fields from either. Copies that
  were flushed into different windows are never in one merge, so for those
  this lasts until retention removes them. Opening a trace and searching show
  one copy all along.
- Late data for a window that was already merged into one part rewrites that
  window once it is quiet again.
- Retention goes by the window of a trace's earliest span in a flush, not by
  each span's own time.
- A merge does not check free disk space before it starts; it needs about the
  size of its inputs.
- Stopping a merge waits for the input being verified or for the final write
  of the output, whichever is in progress.
- The fixes of the last pass have had removal checks but no further
  independent examination.

## Checkpoint 7: scores and annotations

Evaluation scores, human labels and feedback arrive minutes or days after the
spans they are about, and span files are immutable. An annotation is now a
record of its own, attached to a trace or to one span of it.

- **The record.** A name (`accuracy`, `thumbs`), a source (who or what made
  it), a time, a number and/or a short label, an optional comment. Written
  again for the same trace, span, name and source, the latest write wins; a
  delete removes it.
- **Writing.** `POST /api/v1/annotations` takes up to 1,000 at a time. The
  answer comes after the write is in the log and synced, and from then on the
  annotation shows. An annotation for a trace the database does not hold is
  refused, by its position in the request; the others are written.
- **Storage.** Annotations are flushed into immutable annotation parts beside
  the span parts, in the same time windows, listed in the same manifest
  (format version 2; version 1 is still read) and committed in the same step.
  The file has its own small format: checksummed compressed blocks and a table
  that finds one trace's annotations by reading one block. Which version wins
  is decided by the number of the log record that carried it, so a crash, a
  restart or a merge cannot change it.
- **Reading.** A trace shows its annotations. The trace list filters on them
  (has a score named so, a value range, a label) and shows up to eight per
  trace. A filter scans a window's annotations once instead of looking up each
  trace.
- **Merging and expiry.** Annotation parts of a window are merged into one,
  and removed with their window by retention, in the same step as its spans.
  An annotation is stored in the window that ends last among those holding its
  trace, so removing an older window can never bring an overwritten value
  back. A delete is kept by merges for the same reason.
- **The first write endpoint, and what it needed.** The API had only ever
  answered reads. A write endpoint on an unauthenticated local port can be
  reached by any web page in the user's browser, so a write must be JSON by
  content type, must not come from another origin, is at most 1 MiB, and must
  arrive within a deadline. No cross-origin permission is ever granted.

Not built: deleting traces or spans, annotations arriving over OTLP, and a
summary of scores over time. The last waited for SQL, which checkpoint 10
built: a summary of scores is a query over the `annotations` table.

How it was tested: the encodings and the part file against truncation at
every length and every single flipped bit (no flipped bit yields a wrong
record); random walks of annotate, overwrite, delete, flush, restart, merging
and expiry against a model; the process aborted at every stage of a flush, of
an annotation merge and of a retention step, with every acknowledged
annotation required exactly once afterwards; hand-written HTTP for the write
rules; and the end-to-end run, which now annotates, overwrites, deletes and
tries three cross-site writes, and checks the result from memory, after
`kill -9` and after a clean stop.

Three independent examinations found fourteen defects, each proven with a
failing test before it was fixed:

- **A web page could read traces, and now write annotations, in the container
  set-up.** The check of the `Host` header, the defence against DNS rebinding
  since checkpoint 3, switched itself off when the server listened on all
  interfaces, which the container image does. It is now always on: an address
  or `localhost` is accepted, any other name only when it is listed.
- An overwritten or deleted annotation could come back after retention when
  the window width had been changed between runs, and, through a rare race
  between a flush and retention, when the clock stepped back.
- One request for a trace list could hold a gigabyte, and a list with a
  filter took time that grew with the square of the annotations in memory.
- A filter that matched more than a million traces of one window failed
  instead of answering.
- A request written as a JSON array instead of an object was accepted; the
  reply to a malformed request repeated the request, three times larger.
- A planted annotation file made the reader allocate as much as the file was
  long before checking its length.
- A merge whose result could not be opened marked its window as damaged until
  the next restart.

A second, independent pass over the fixes found four of the fourteen only
partly closed, and new problems the fixes had brought. The check that was
meant to keep an annotation out of an expired window compared windows where
it should have compared traces, so it could still misplace an annotation and
could drop one whose trace was live; a flush now starts over when retention
removed parts while it was deciding. The trace list, made to stream so that it
would not hold a gigabyte, held the whole database snapshot for as long as a
slow client read it; it now reads its page, lets the snapshot go, and then
replies. The always-on `Host` check had also closed the health endpoint to
load balancers that address it by name; `/healthz`, which says only `ok`, is
exempt again. These are fixed with tests; each fix that changes behaviour was
then removed once more to see its test fail.

The benchmark found one thing the tests had not: listing the newest fifty
traces had become a third slower on a database with no annotations at all,
because each listed trace was looked up in every part before finding there was
nothing to read. Nothing is looked up now when there is nothing.

A pass over the whole code base for duplicated and unused code ran beside the
checkpoint: about a thousand lines went, among them nine copies of a counting
allocator and ten of a varint encoder, with no change in behaviour.

Measured with the benchmark harness (2 CPUs, 4 GB; full results in
[benchmarks](benchmarks/README.md)): on ten million spans in 545,163 traces,
60,000 annotations are written at 39,900 a second, each request answered
after its log sync, and take 29 bytes each on disk. Opening an annotated trace
takes 0.7 ms at the median. Listing the newest 50 traces with a score takes
1.8 ms when one trace in ten has one, 3.8 ms for a label one in a hundred
has, and 236 ms for a value one in ten thousand has, which has to look at
every trace in the range. The queries of the earlier checkpoints take what
they took. One did not: a phrase search on the
text-heavy data went from 1.50 ms to 2.44 ms. Old code on the same machine
and the benchmark at five commits in between showed that the engine's
annotation commit had made it slower without touching the search code; a
profile put the time in the decompression of the same text blocks. Reusing
the decompression context and buffers across a read brought it to 1.73 ms.
The last 0.2 ms is not explained, and the benchmark page says what was ruled
out.

Known limits at this checkpoint:

- An annotation is removed with the time window it was stored in: the window
  that ended last among those holding its trace when it was written to disk.
- An annotation cannot be written before its trace has arrived.
- Reading a trace's annotations costs time in proportion to the records stored
  for that trace, deleted ones included. There is no limit on annotations per
  trace.
- A span id in an annotation is not checked against the trace's spans.
- Every flush that carries annotations writes one small part per window it
  touches; scoring old traces across many windows writes many parts before
  merging catches up.
- No authentication. The write endpoint lets a local client attach
  annotations to existing traces; it cannot remove trace data.
- A phrase search is 15% slower than at checkpoint 6 for a reason that is
  only partly found (see the benchmark page).
- The fixes of the second pass had removal checks but no further independent
  examination.


## Checkpoint 8: logs

Logs are the second signal. A log record is stored like a span is, in
immutable time-windowed parts beside the span parts, and can be listed and
searched over HTTP.

- **Door.** OTLP gRPC `LogsService/Export` on the same port as traces, with
  the same framing, compression, limits and deadlines. The reply comes after
  the record is in the log and synced. A record that cannot be stored (an id of
  the wrong length, no time at all, a time past the year 2262, a resource or
  scope over the limit) is skipped and counted in the reply's partial success,
  and the rest of the request is stored. A trace request sent to the logs path
  is refused as `INVALID_ARGUMENT` and nothing is stored. The memory a request
  may take while it is decoded is charged to the same budget, at 28 times its
  size for logs (16 for traces), because a log record can be as small as 11
  bytes and the decoder's buffers double as they grow.
- **The record.** Every field of an OTLP log record is kept as sent: both
  times, severity number and text, body (any value), attributes, trace and span
  id, flags, event name, dropped-attribute count, and the resource and scope,
  stored once per batch as for spans. An empty or all-zero trace or span id is
  stored as none.
- **Filing time and order.** A record is filed by its own `time_unix_nano`, or
  by `observed_time_unix_nano` when that is zero, and by nothing else: not by
  the window of its trace. Rows are ordered by that time, then by the number of
  the log record they arrived in, then by their place in it, so the order is
  the same after a flush, a merge or a restart.
- **Log parts.** One part holds the records of one window and has six files:
  `logs.parquet` (the table), `logs.idx` (the trace index), and the piece store
  and text index in the formats the span parts use. A part holds at most
  10,000,000 rows; a window with more stays in several parts. The manifest is
  format version 3 (versions 1 and 2 are still read).
- **The trace index.** `logs.idx` finds the newest rows of one trace id by a
  binary search over a table of its blocks and reads only the blocks it needs.
  Rows without a trace id are not in it.
- **Search.** Bodies and long values go through the piece store and text index
  like span text. A body that is a string or bytes value is searchable
  whatever its length. Inside an array or key-value list in a body the values
  of 8 bytes or more are searchable. Attribute values are searchable from 256
  bytes or under a content key such as `gen_ai.input.messages`. Not
  searchable: keys, shorter values inside a body, short attribute values,
  severity text, event name, service name.
- **Flush, merge, retention.** The buffer holds log rows beside spans and
  annotations and counts toward the same byte limit; a flush writes log parts
  in the same manifest edit as the others. Parts of a window are merged into
  one in key order, never past the row cap, and nothing is dropped or
  de-duplicated. A part is removed with its window, like a span part. A late
  record is acknowledged, listed while it is in the buffer, written into a part
  of its window and removed by the next retention pass. A future record is kept
  until its window has ended and the retention has passed after that.
- **Reading.** `GET /api/v1/logs` lists records newest first, with filters on
  time range, service, minimum severity (a number or a name), trace id and a
  text query in the grammar of `/api/v1/search`. A page is at most 1,000
  records (20 by default) and at most 4 MiB of values plus one record; the
  reply carries a cursor `<time_ns>.<arrival>.<seq>`, and paging with it
  returns every record once. The time range defaults to the last hour. Without
  a text query a record is listed as soon as it is acknowledged; a text query
  searches flushed records only and says up to which log position it looked
  (`searched_through_lsn`).
- **A trace's logs are a listing, not part of the trace view.** They are the
  listing with `trace_id`. A log is filed by its own time, so a trace and its
  logs can expire at different times, and the trace view promises nothing about
  them.

Not built: OTLP/HTTP, live tail, patterns, metrics from logs, ascending order,
de-duplication of retried records, a text query over the memory buffer, and
SQL (built in checkpoint 10: the `logs` table).

How it was tested: the table, the part files and the merge against truncation
and against every byte of the five files set to three other values; random
walks of ingest, flush, restart, merge and expiry (220 steps, with failing
flushes) against a model; the process aborted at every stage of a flush, of a
merge of log parts and of a retention step, with every acknowledged record
required exactly once afterwards; counting-allocator bounds on decoding every
shape of request, on a page, on an open part, on a merge and on a search; work
counters that pin how many reads a page takes, each shown to fail on the logic
it replaced; and the end-to-end run, which now sends logs and checks them from
memory, after `kill -9` and after a clean stop. The whole suite is 1,211 tests, all passing on the final code; three more
are timings that are run by hand and are ignored in the suite. One test failed
once in one run, `every_replace_stage_leaves_a_recoverable_directory`. It was
traced to the test's own base: it built the base with eight flushes triggered
by size, and when the flushes are quick all eight land in one window, which
breaks the test's own condition that the base has several windows. It was not
a fault of recovery. The test now builds its base so that this cannot happen.

Three independent examinations found thirteen defects, each proven with a
failing test before it was fixed:

- **A record could be accepted and then never listed or kept.** A record at
  exactly the largest signed time was stored and never listed, because the end
  of a range is exclusive. A time above the largest signed time wrapped to a
  negative number, so the record was filed in the far past and deleted by
  retention after it had been acknowledged. The first is fixed by an end of the
  largest time meaning no end; the second by refusing such a record at the
  door, with a reason in the reply.
- **Maintenance did the wrong thing for logs.** A window that could have been
  merged under the row cap never was, because the policy dropped the largest
  candidate by size and not by rows; the counter that scripts wait on counted a
  window in which no two parts could be joined; and a retention pass that
  removed only log parts made the next annotation flush fail, stalling the
  flusher for a second each time (a late log made it constant).
- **Memory was larger than stated.** The buffer's count was 15 to 20% below
  the heap for small requests (spans too, an older defect); 190 bytes per
  column are now added. A 16 MiB body made of one-letter strings took 225 MiB at
  flush because every one was cut into a piece; with the final rule it takes
  97 MiB stored inline, 105 MiB as 8-byte strings and 33 MiB as one string. A
  page held up to three times its values, because the page's buffers doubled;
  they are now reserved exactly (a page of 4.19 MB held 8.40 MB from the
  buffer and 12.60 MB from a part, and now holds 4.20 and 8.40). A listing for
  a trace held 20 bytes for every row of the trace, and a text query held its
  matches while the page stayed empty; the trace is now walked in windows of at
  most 16,384 rows (400,000 rows all rejected: 8.7 MB, now 0.61 MB) and what a
  text query holds is bounded and stated. Small zstd requests took up to 3.69
  times their charge at the door, because the decompressor's own memory was not
  in it (traces too, an older defect); the charge now includes it, and they
  take 0.71 to 0.80 of it.
- **Damage and versions were not always seen.** One damaged byte in the footer
  of the Parquet file silently hid a row group from a range read, because the
  footer was not checksummed at open: `logs.idx` now records the checksum of
  the Parquet tail and the open checks it (span parts have the same older
  weakness and are not changed). `verify` passed an index that left out a row
  or filed it under another trace; it now compares a count and an
  order-independent sum of hashes of every (trace, row) between index and
  table. A manifest with a kind the reader does not know was reported as
  invalid JSON before its version was looked at; the version is now read
  first. The previous build still does this with a version 3 manifest.
- A request with the method `HEAD` was answered 200 and ran the query, on
  every read route; every method but `GET` is now a 405.

A second, independent pass over the fixes and over the reworked read path
found that no record can be skipped or repeated across pages (checked with
equal times in several parts), and seven things that a second round of fixes
closed:

- **The 8-byte rule for nested values applied to bodies only.** A log
  attribute under a content key such as `gen_ai.input.messages` that held an
  array of one-byte strings still made every leaf a piece. The rule now holds
  for every column: for the measured shape the flush went from 218 MiB to 97
  MiB. One span splitter test changed its expectation, because short nested
  values under a content key are no longer proposed as cuts; the stored span
  bytes are unchanged.
- **A window could stay in several parts for ever.** When the row cap and the
  piece ceiling both applied, the policy dropped candidates one at a time and
  could end with no pair although a legal pair existed. When the plan leaves
  fewer than two parts it now searches for the legal pair with the fewest
  bytes.
- **A test helper no longer checked that a lookup of a trace's logs never
  returns a row of another trace** once the index failed to verify. A short
  answer is tolerated there, a foreign row never. Nothing in production calls
  the reader's `verify`; the limits now say so.
- **A fallback could bind the whole Parquet file as its tail** when a table
  has no page index. It now uses the start of the footer.
- **The documents understated the memory of a search** (4 bytes held and 8 to
  12 at the peak for each matching row, not 40 MB for a part at the cap), and
  claimed that the counter and the policy cannot disagree, which a damaged
  window falsifies.
- **A missing check between reader and engine:** the engine now checks that
  the reader returned exactly the rows asked for before it pairs them with
  their sizes. This one has no test of its own.
- **A regression of the first round's page fix**, found by the full test run
  and not by the pass. One 32 MiB record cost 68.1 MB from the buffer and
  100.8 MB from a part, because the reserve was capped at the batch limit and
  a record just over it grew by doubling. It now costs 34.6 MB and 67.3 MB.

The second round has not itself had another independent pass.

The first benchmark found what the tests had not: log queries were slow, 3.8 to
88.5 ms at the median, because a page sized and read each candidate row on its
own. Rows are now sized in one pass and read in one pass per part, the keys of
a text query are read from its newest matches only, and the tests that pin the
number of reads fail on the old logic. In the engine, with 40 parts of 50,000
rows and a limit of 100 (release build, median): newest 4.49 to 0.32 ms, one
service 24.6 to 0.37, errors 43.5 to 1.39, one trace 19.3 to 0.84, a word 20.2
to 1.23, a phrase 25.3 to 6.09, the tenth page 9.15 to 0.44. What is left in a
word or phrase search is the confirmation of about 16,000 candidate pieces;
confirming newest first and stopping when the page is full would fix it and is
not built. On the benchmark dataset `l1` (5,060,388 records, 99 log parts),
over HTTP, the medians went from 3.76 to 0.45 ms for the newest 100, 3.77 to
0.45 for one service, 39.2 to 1.64 for errors, 70.8 to 4.03 for one trace, 47.2
to 9.70 for a word, 88.5 to 9.66 for a phrase and 15.0 to 1.18 for the tenth
page.

Measured with the benchmark harness (2 CPUs, 4 GB; full results in
[benchmarks](benchmarks/README.md)), commit `4d067b2`, one run of each
dataset. On `l1`, 5,060,388 generated log records (697.6 MB of requests) were
loaded at 173,248 records a second, with the 30,194 spans of the run sharing
the time, none rejected, at a peak of 889 MiB. The log parts take 33.5 bytes a
record, 1.46 times the zstd-3 stream (22.9 bytes). Medians over HTTP, newest
100, over the whole range, before the listing was reworked and now: newest
3.76 to 0.45 ms, one service 3.77 to 0.45, errors 39.2 to 1.64, one trace 70.8
to 4.03, a word 47.2 to 9.70, a phrase 88.5 to 9.66, the tenth page 15.0 to
1.18. The traces are unchanged against checkpoint 7 beyond run-to-run noise:
`d1` and `d2` load at 984 and 39,670 spans a second (960 and 38,990), take the
same bytes on disk (88,073,326 and 431,488,917), and 24 and 22 of 25 query
medians are within 10%. Three rows of `d2` moved by more than that in one run
each, `search_not` from 5.30 to 3.12 ms (back to its checkpoint 6 level),
opening a trace from 0.55 to 0.66 ms and the list with a score from 1.82 to
1.45 ms, and one run cannot tell whether those are changes or noise. The phrase
search of `d1` is 1.59 ms, down from 1.73 at checkpoint 7 and above 1.50 at
checkpoint 6.

Storage against the wire and against general compression, on the benchmark
dataset `l1` (5,060,388 log records, mostly plain service logs, with 30,000
spans beside them): the requests are 697.6 MB on the wire, 137.9 bytes a
record. Compressed as one stream they are 115.7 MB with zstd at level 3 (22.9
bytes a record), 85.7 MB at level 19 (16.9) and 116.7 MB with gzip at level 6
(23.1); zstd at level 3 request by request gives 119.6 MB (23.6). The log parts
hold 169.5 MB, 33.5 bytes a record: 4.12 times smaller than the wire and about
1.46 times the size of the zstd-3 stream. The store is larger than a compressed
copy of the requests because it also holds a text index, a trace index and
columns that can be read one at a time. No baseline of another system
for logs existed when this checkpoint was tagged, so none of these figures is a
comparison with one. ClickHouse and an Iceberg table were measured on the same
data afterwards: see "Baselines for logs" in
[benchmarks](benchmarks/README.md).

What was cut, and why: a record count in the door's charge, because a factor
per signal covers every shape measured and a count would be a second rule to
keep right; logs inside the trace view, because a log is filed by its own time
(see above); a text query over the memory buffer, because it would answer
differently once flushed; de-duplication of retried records, because a log
record has no identity and a retry cannot be told from a second record;
ascending order and protobuf output; pruning of parts by service and by
severity (a listing with those filters reads the key columns of the rows it
walks); a baseline against another system, which was measured after the tag.

Known limits at this checkpoint:

- There was no baseline for logs at the tag. The one measured afterwards shows
  the log store as the largest of three systems (33.5 bytes a record against
  20.63 for ClickHouse and 17.47 for Iceberg).
- The log store is larger than the requests compressed: 1.46 times a zstd
  level 3 stream. How a log part divides by file was not measured.
- Log search and the logs of one trace take about 10 ms and 4 ms on 99 parts,
  against 0.5 to 1.6 ms for a listing without a text query.
- A text query holds 4 bytes for each matching row of the part it searches,
  until the part is done: 40 MB at the search limit of 10 million rows (a leaf
  of more than that is refused). While it collects them it peaks at about two
  to three times that, 8 to 12 bytes a match (80 to 120 MB at the limit).
  Concurrent searches of common words add up. Span search has the same.
- A phrase search confirms every candidate piece against its text before the
  newest are taken, so a word or phrase with many candidates is slower for it.
- A large value stored inline costs about six times its size while a part is
  written; a 64 MiB record can take several hundred megabytes at flush, outside
  the byte budget. Spans have the same (older).
- Values under 8 bytes inside an array or key-value list in a body are stored
  inline and are not searchable.
- A window with more than 10 million rows stays in several parts and is read
  part by part.
- A request that the sender retries after a lost reply is stored twice. A log
  record has no identity.
- A text query sees only flushed records: at most 30 seconds after arrival, or
  sooner when the buffer reaches its limit.
- A listing for a trace with another filter that rejects every row of it reads
  all of them (about 33 ns a row).
- `verify`, and not the lookup of a trace's logs, detects a trace index that
  disagrees with the table; a lookup on such an index (a writer bug or a
  crafted file) is short, and never returns a row of another trace. Nothing
  runs `verify` on a log part on its own: a merge checks its inputs' files and
  rebuilds the index from the table, which repairs such an index, so the lookups
  are short until the part is merged.
- The previous build cannot open a directory that holds log parts: it reads a
  version 3 manifest as invalid.
- The footer statistics of a span part are not checksummed at open, so one
  damaged byte there can hide a row group from a scan. Older.
- A span that starts at exactly the largest signed time cannot be listed.
  Older; logs are fixed.
- The door's memory charge for logs was measured with the default batch limit
  (8,192 rows); a program that embeds the server with a row limit of 1 is not
  covered.
- The fixes of the second round have not had a further independent
  examination.
- No authentication or TLS.


## Checkpoint 9: metrics

Metrics are the third signal. A metric point is stored in immutable
time-windowed parts of its own, beside the span, annotation and log parts, and
can be listed, aggregated and read back over HTTP.

- **Door.** OTLP gRPC `MetricsService/Export` on the same port as traces and
  logs, with the same framing, compression, limits and deadlines. The reply
  comes after the points are in the log and synced. A point that cannot be
  stored (a temporality that is neither delta nor cumulative, bucket bounds
  that are not finite and increasing, a non-finite zero threshold, a name or
  unit over 1,024 bytes, a resource or scope over the limit) is skipped and
  counted in the reply's partial success (`rejected_data_points`), and the rest
  of the request is stored. A field replaced within a request is counted as
  rejected, so the points stored and the points rejected add up to the points
  sent. The memory a request may take while it is decoded is charged to the
  same budget, at 43 times its size plus 96 KiB, because a point of 11 bytes
  on the wire is about 200 bytes as a row in the buffer. A metrics request
  whose charge is above the pool is refused with `RESOURCE_EXHAUSTED`, where
  traces and logs over the pool still run alone. At the default pool of 256
  MiB the largest metrics request is about 5.95 MiB decompressed.
- **The point.** Gauges, sums, histograms, exponential histograms and
  summaries are all kept as sent: value (integer or double), start time and
  time, flags, temporality and the monotonic flag, bucket bounds and counts,
  the exponential buckets with scale, zero count and zero threshold, minimum
  and maximum, the summary's quantiles, the attributes of the point, the
  resource and the scope, and the exemplars with their trace and span ids.
  Delta and cumulative are stored as they arrive; nothing is converted.
- **The series.** A series is identified by a 16-byte id computed once, at
  decode, from the resource, the scope, the metric's name, unit, kind,
  temporality and monotonic flag, and the attributes of the point, each list
  of attributes sorted by bytes, so the order of attributes in a request does
  not matter. The first 4 bytes depend on the resource alone, so that the
  series of one resource sit next to each other; the other 12 are the
  identity. The id is frozen once stored.
- **Metric parts.** One part holds the points of one 2-hour window, filed by
  the point's own time, and has three files: `series.parquet` (one row per
  series, sorted by stream and then id), `points.parquet` (one row per point,
  in the order of the series rows and then by time) and `metrics.idx` (the
  list of the streams of the part). A stream is a metric name with its kind,
  unit, temporality and monotonic flag. A point carries no series id; its
  series row says where its points begin and how many there are. The manifest
  is format version 4 (versions 1 to 3 are still read). The encodings of the
  columns were chosen by measurement on generated host and model metrics
  before the part was written.
- **Identity of a point and duplicates.** A point is identified by its series
  and its time. Of points with the same identity the first copy in snapshot
  order is kept, at flush, at merge and at every read, so a request that the
  sender retries does not double a sum. Snapshot order is parts by part id,
  then the frozen buffer, then the active buffer.
- **Flush, merge, retention.** The buffer holds metric points beside spans,
  annotations and logs and counts toward the same byte limit; a flush writes
  one part per window in the same manifest edit as the others. The metric
  parts of a window are merged newest first, and the output takes an id above
  every live part, which keeps the order in which copies are read. A part is
  removed with its window by retention. A merge reads its inputs in ranges
  sized by the bytes measured for each stream, not by rows.
- **Reading.** Four routes, all over the last hour unless `from` is given and
  all on ranges `(from, to]`: `GET /api/v1/metrics` lists the streams,
  `/api/v1/metrics/series` lists the series of a stream with their
  attributes, `/api/v1/metrics/query` aggregates a stream into buckets of
  `step`, and `/api/v1/metrics/exemplars` lists exemplars with their trace
  ids. A query names one stream, by name, and by kind, unit, temporality and
  monotonic flag when the name has several; if that is ambiguous the reply says
  which parameters tell them apart. The functions are `last`, `min`, `max`,
  `avg`, `count`, `sum`, `increase`, `rate` and `quantile`, each allowed only
  for the kinds and temporalities where it has a meaning, with `by` (up to
  three keys) and `attr.<key>=<value>` filters. A cumulative stream is read as
  chains, one per series and start time, a value below its predecessor is a
  reset, and `increase`, `rate` and `quantile` look back the larger of one step
  and 10 minutes for the predecessor. Quantiles come from bucket counts,
  explicit or exponential. The whole amount of a point goes to the bucket of
  its time. A read is bounded by 64 MiB of state, 2,000 buckets, 100 groups and
  a page of at most 4 MiB.
- **Exemplars lead to traces.** An exemplar carries the trace and span id it
  was recorded under. The exemplar route lists them for a stream and a range,
  and the trace id opens the trace.

Not built: PromQL, the Prometheus API and remote write, a label index, rollups,
queries of summary points, a cap on the number of series, conversion between
delta and cumulative, extrapolation in `rate`, OTLP/HTTP, and SQL (built in checkpoint 10: the
`metric_series` and `metric_points` tables).

How it was tested: the part files against truncation and damaged bytes; the
series id against fixed ids; the bucket math against 37 hand-computed cases
written down before the code, with a property test of random series; random
walks of ingest, flush, restart, merge, expiry and crash against a model that
keeps every copy and answers every read; the process aborted at every stage of
a flush, of a merge of metric parts and of a retention step, with every
acknowledged point required exactly once afterwards; counting-allocator bounds
on decoding every shape of request, on a read, on a flush and on a merge; and
the end-to-end run, which now sends metrics, queries them, and checks the held
points from memory, after `kill -9` and after a clean stop, and then sends the
same data a second time and checks that every answer is the same as for one
copy. At the final code the whole suite passes with 1,365 tests, and 4 more are ignored (timing or long measurements); the end-to-end run passes.

Removal checks took a rule or a fix out again to see a test fail: 75 removals over the engine, the part format and the decoder. 59 were caught by tests that already existed. 15, all in the part format (the order of the stream directory, the footer's record of the length and tail of each table, and the consistency checks of `verify`), were caught by no test; five tests were added, each shown to fail with the rule removed and pass with it in place. One removal changed nothing that can be observed: the engine repeats a format-version check that the part reader already makes. One removal (the order in which metric parts of a window are merged) is caught by a unit test and also makes another test run without end instead of failing.

Three independent examinations found more than twenty defects, most of them
proven with a failing test before they were fixed and the others argued from
the code:

- **The memory bound of the decoder did not hold.** A request of tiny
  histogram or summary points, 11 bytes each, took 1.137 times the bound at
  decode and 1.134 times its charge at the door. The factor went from 30 to
  42 (43 at the door), with the shape added to the tests; the worst measured
  decode is now 0.83 of its bound and the worst door 0.84 of its charge.
- **Open files were unbounded, for every signal.** Each live part keeps its
  files open, 3 for a metric part, 8 for a log part, 9 for a span part, and
  nothing raised the process's limit. At the limit every flush failed, and so
  did the restart. This is older than metrics. The server now raises its soft
  limit to the hard limit at start-up, says so, and says what to do on "too
  many open files". Keeping files closed until read is not built.
- **Merges and reads held more than they said.** Merge ranges were sized by
  rows, so points of 160 or 640 buckets took 3.4 and 8.2 times the memory of
  number points; they are sized by measured bytes per stream, and a mixed case
  of 32 inputs went from 30.0 MB to 10.2 MB. A series or exemplar read held a
  chunk for every part in range (206 MB over 48 parts for a page of one item);
  the parts now share one chunk (11.4 MB). A query checked its state budget
  only after a whole series (16 MB used against a budget of 1 MiB); it is
  checked after every point. The buffer's byte count was too low for metric
  batches; it counts 216 bytes per column now.
- **Answers depended on things they should not.** The total increase over a
  range depended on the step, because a step shorter than the export interval
  lost the first amount; the look-back is now at least 10 minutes. Whether a
  stream existed (a 404 or an empty 200) depended on whether a flush had
  happened; a stream is now found by the windows the range touches, in parts
  and buffer alike.
- **Smaller ones.** Looking up a series' chains was quadratic in the number of
  distinct start times; it is a map. A non-finite zero threshold made every
  cumulative point a reset; it is refused. Replaced fields in a request were
  neither stored nor counted as rejected. A benchmark check counted `NaN` as a
  cell holding a number. Several README sentences about merges, request size
  and the files of a part directory were untrue and were corrected.
- **A test that was loosened.** The test that merge memory is flat as inputs
  grow measured a 10.2% spread against its limit of 10%, because memory fell
  as inputs were added. It now checks growth above the peak of one input.

The examinations found the arithmetic of the functions, the chains, the resets,
the quantiles, the bucket edges and the de-duplication sound, and the series
id, the flush order, replay, start-up, the part format and the order of merges
and retention sound.

Measured with the benchmark harness (2 CPUs, 4 GB; full results in
[benchmarks](benchmarks/README.md)), commit `25ab4c2`, one run. On `m1`, 10,024
series with 14,434,560 points over 24 hours (1,079,065,935 bytes of
requests), the points were loaded at
136,188 points a second, with the 365,207 spans of the run sharing the time, and the metric parts take
2.86 bytes a point on disk, 41,300,114 bytes in 13 parts. Medians over HTTP, one request at a time, for a
list of the streams, a list of the series of one, the last value, the rate
by host, the 0.99 quantile by model and the exemplars of 5 minutes:
0.16, 2.344, 6.464, 6.04, 1.298 and 0.59 ms.

Storage against the wire and against general compression, on `m1`
(14,434,560 points, with 65,619 exemplars): the requests are 1,079,065,935
bytes on the wire, 74.8 bytes a point. Compressed as one stream they are
100,397,045 bytes with zstd at level 3 (6.96 bytes a point) and 72,786,893
with zstd at level 19 (5.04). ClickHouse, loaded through the Collector's
exporter into the tables it creates, holds 111,530,553 bytes, 7.73 bytes a
point, which is larger than the zstd level 3 stream. The metric parts of the
server hold 41,300,114 bytes, 2.86 bytes a point: 0.41 of the zstd level 3 stream and 0.37 of ClickHouse, which holds 2.70 times as much. The experiment that chose the layout, with its own
writer on similar generated data, measured 2.88 bytes a point; the parts written by
the server measured 2.86. ClickHouse answered all six query
kinds with the same values as a reference computed from the points; it keeps
times in whole seconds, so 120 of 2,280 cells of the rate query differ from a
reference that uses the true nanosecond times, and equal one that uses whole
seconds. Its exponential-histogram quantile was checked only on a small
separate data set. On queries the server has the lower median on all six: 3.2 to 6.7 times lower on the five that compare (series 2.344 ms against 7.505, last value 6.464 against 21.112, rate 6.04 against 23.327, quantile 1.298 against 8.642, exemplars 0.59 against 3.54), and ClickHouse scans every row for the list of the streams (2,370.35 ms against 0.16). ClickHouse loaded faster, 246,366 points a second against 136,188; the rates are not the same measurement (the server acknowledges a request after it is in the log and synced, and used 11% of its two CPUs, so round trips set its rate). See "Baseline for metrics" in
[benchmarks](benchmarks/README.md).

What was cut, and why: a cap on the number of series, because a cap that drops
points is a second rule to keep right and the cost is stated instead (see the
limits); exemplars as a table of their own, because they stay with their point
and cost little (0.07 bytes a point in the experiment); attribute columns
promoted out of the attributes; summary quantiles, which are stored and listed
(checkpoint 10 reads them through SQL); a label index; rollups; extrapolation in `rate`; splitting a
point's amount over its interval, so that the buckets of a range add up to its
total; and a conversion between delta and cumulative.

Known limits at this checkpoint:

- There is no label index. An attribute filter or a `by` reads every series of
  the stream in each part of the range.
- No PromQL, no Prometheus API and no remote write. Metrics are read through
  the four routes (and, since checkpoint 10, through SQL), and `rate` has no extrapolation, so it is not Prometheus
  `rate()`.
- Summary points are stored and listed, and cannot be queried over HTTP. SQL,
  built in checkpoint 10, reads them in `metric_points`.
- Open files grow with live parts: 3 for a metric part, 8 for a log part and 9
  for a span part. The server raises its soft limit to the hard limit at
  start-up. Readers that open files on demand are left for a later checkpoint.
- Late data that arrives more slowly than the quiet period of compaction
  rewrites its whole 2-hour window each time. Measured: 316 bytes rewritten
  for each byte of late data arriving every 90 s, against 1.5 when it arrives
  every 30 s.
- A metrics request larger than the memory pool allows is refused: about 5.95
  MiB decompressed at the default 256 MiB pool, because decoding costs up to
  42 times the request. A sender with more than that sends several requests.
- Cumulative `increase`, `rate` and `quantile` look back the larger of one step
  and 10 minutes for the previous point. A sender that exports less often than
  every 10 minutes, read with a shorter step, still loses the amount of the
  first point in range.
- A query reads the whole 2-hour window of each part it touches, up to 24 times
  the points of a 5-minute range.
- A sender whose attribute values are unbounded makes a series for each value,
  and each costs a series row in every part of its window. The cap on series
  (`--max-series`, 1,000,000 by default) was added after checkpoint 15.
- A query's carry map is not pruned: about 380,000 series seen in one query
  reach its budget of 64 MiB.
- A buffered metric point costs about 200 bytes of heap, about 400 at the peak
  just after the builder's buffers double; this is what sets the door factor.
- A step that is not a multiple of the export interval makes `increase`, `rate`
  and `last` alternate between buckets; totals over the range are right.
- Two writers on one series are added as two chains.
- The generator gives every series of a host's family the same time on each
  export, so neighbouring series repeat their times exactly; the layout may be
  smaller on generated data than on data from several SDKs on one host.
- The previous build cannot open a directory that holds metric parts: it refuses
  a version 4 manifest.
- The fixes of the examinations have not had a further independent
  examination.
- No authentication or TLS.


## Checkpoint 10: SQL and a PostgreSQL-compatible endpoint

The stored traces, logs, metrics and annotations can be queried with SQL from
any PostgreSQL client. The server has a second listener that speaks the
PostgreSQL wire protocol, read-only, and six tables behind it. The pass mark
is that a desktop database tool shows the table tree and runs a `SELECT`. The
final check with the desktop tool is made by the maintainer by hand. What was
checked automatically, against the real server image with generated data:
`psql` 17, CloudBeaver (the web edition of DBeaver, which uses the same
PostgreSQL driver and the same catalog code as the desktop tool) and Grafana's
PostgreSQL data source. CloudBeaver connected, showed the tree down to the six
tables with their columns, opened the data view of each table and ran
`SELECT`, aggregate, filter and sort statements. Grafana's health check, table
and column lists, and time series and table queries ran with no error
response. `psql` ran `\dt`, `\d`, counts, filters, a join, `attr()`, `\bind`,
`\watch` and a cancel with Ctrl-C.

What was built:

- **Six scans in the engine** (`nwdb-engine`, `src/scan/`): logs, metric
  points, metric series, spans, annotations and traces. Each takes a snapshot
  by value and returns an iterator of Arrow batches with the columns asked
  for; the engine has no SQL library in it. A time range is a hint: every
  visible row in it is returned, and others may be. A scan has a limit on its
  state in bytes and a stop flag that ends it. Each follows the rule the
  product already has for its kind. A log record is one row. A span is one row,
  the copy that arrived first (the trace view's rule). A metric point is one row
  for each series and time, the first copy in snapshot order. A metric series is
  one row for each stream and series. An annotation is the newest record of its
  identity unless that is a delete, with no pruning by time, because a newer
  record replaces an older one whatever its time. A trace is the summary the
  trace list shows, which counts every copy of a span until a merge. The
  segment crate gained the reads this needed (summary rows by key, annotation
  cursors that can be held), and the span search's rival-copy code and the
  metric merge were reshaped so that scans could share them. Their tests passed
  unchanged.
- **The SQL core** (`nwdb-sql`, on DataFusion 56, pinned exactly): storage is
  seen only through a `Source` and a `Table` interface, with one `Source` call,
  and so one snapshot, for each statement. A statement is parsed, planned and
  run with a memory pool that does not spill, a deadline, a cap on statements
  running at once, cancel, and read-only enforced in three layers. A generated
  catalog (`pg_catalog`, `information_schema` and the functions clients call)
  makes the clients' own queries work, with PostgreSQL 17's type rows.
- **Six tables:** `spans`, `traces`, `logs`, `metric_series`, `metric_points`
  and `annotations`. Ids are lower-case hex text. Every stored time is a
  `bigint` of nanoseconds and also a `timestamptz` twin. Attributes, events,
  links, bodies, resources and scopes are JSON text, and the function
  `attr(json, key)` reads one key. A filter on time, and `trace_id = '...'` on
  spans, reach the storage; SQL filters the rest.
- **The wire front end** (`nwdb-sql`, `wire`, on `pgwire` 0.43's message types
  with a connection loop of this crate's own): the simple and extended
  protocols, text and binary values, cancel in every phase, several statements
  in one text, results streamed in constant memory, transaction state reported
  as a client expects, and PostgreSQL error codes.
- **The server flag.** `--pg-addr` (`NWDB_PG_ADDR`), default `127.0.0.1:4322`;
  an empty value turns the endpoint off. SQL runs on a runtime and threads of
  its own, so a heavy statement cannot take a thread that ingest needs. The
  end-to-end script now checks the six tables with `psql` after the load and
  after a clean stop.
- **Limits** at the defaults: 64 sessions; a message of at most 4 MiB and a
  statement text of at most 256 KiB; 256 MiB of operator memory, 64 MiB of scan
  state and 60 s for each statement; 8 statements at once; 64 MiB for what is
  prepared across all sessions. A statement is also bounded by its structure:
  512 levels, 64 relations, 100 set operations, a weight and a plan of 70,000
  nodes, all measured with every reference to a CTE expanded; a type of at
  most 32 levels; at most 4,096 grouping sets in a GROUP BY.

Decisions (the reasons are in [design](DESIGN.md), decisions 25 to 33):

- SQL runs on an embedded engine that sees storage only as tables; it is for
  ad-hoc reads and is never in the write path. The scans are in the engine and
  do not depend on the SQL library.
- One crate holds the SQL library and the wire front end. The server library
  does not link it: `main.rs` composes the endpoint behind the Cargo feature
  `sql`, which is on by default. A test binary that linked DataFusion is about
  0.5 GB, and the server has 44 of them.
- The default port is 4322 on loopback. 5432 would collide with a local
  PostgreSQL and stop the server from starting.
- Trust authentication and no TLS, as on the HTTP API. Anyone who can reach the
  address can read everything.
- Read-only. There is no SQL write path, so no write can reach the log.
- Statements run on threads this crate owns, with large stacks, and the caller
  is answered at the deadline or the cancel at once.
- Statements are bounded by their structure (what recurses or grows), not by
  their length.
- No spilling to disk. A sort or join over the memory limit fails with a
  message that says to add a `LIMIT` or a `WHERE`.
- Rewrites that could change what a statement means run only on statements that
  read nothing but catalog tables. A statement over stored data gets only the
  rewrites that keep its meaning; when the library cannot plan it, it gets the
  library's own error or a plain "not supported", never another answer.

How it was tested: the scans against a model of each product read, with random
worlds, restarts and the stop flag; a corpus of 80 statements recorded from
`psql`, CloudBeaver and Grafana, each asserted on content; every read-only form
(DDL, DML, `COPY`, file paths, file-reading functions, engine options, several
statements); the wire protocol over real sockets, with a counting allocator for
memory and live `psql` in a container; and the end-to-end run. The SQL crate's
tests are one binary (a second one that links the SQL library costs 0.3 to 0.5
GB of disk): 292 tests, and 8 more are ignored (measurements run by hand). At the final code
the whole workspace passes with 1,831 tests, and 12 more are ignored
(measurements run by hand); the formatter check and the lints are clean.

Removal checks took a rule or a fix out again to see a test fail, piece by
piece: 18 rules in the annotation and trace scans, 16 in the span scan, 15 in
the SQL core, 14 in the wire front end and 15 in the tables, and more for each
fix. In each of those pieces between one and four rules were caught by no test,
and got one. One (that the tables of one statement share one snapshot) has no
reliable test from outside the crate and is checked by reading.

The independent examinations were done as proofs: each finding is a failing
test before it is fixed, so the number of failing tests is the number of
proofs.

- **Before the code,** an examination of the design, read-only. It found that
  the product already has two rules for a span (the trace view and search show
  one copy; the list and the token totals count copies until a merge), that
  reading the parts and then the buffer is the wrong order for points,
  annotations and traces, that pruning annotations by time would bring back
  replaced and deleted ones, and that a held snapshot keeps buffer memory the
  engine does not count. The design was changed before any scan was written.
- **The scans** (two examiners, 16 and 13 tests, 7 and 5 failing). No scan
  returned a wrong, missing or repeated row. They held more than they said: a
  buffered batch could pass its row limit, the log read-ahead held 150 MiB for
  64 KiB bodies, a trace scan decoded a whole summary row group for each split
  trace without charging it (29.6 MB against a limit of 1 MiB, and 650 times
  slower), a stop was not seen while the metric buffer was sorted, and a metric
  series' description changed when a flush ended. All were fixed.
- **A second look at those fixes** (14 tests, 6 failing). The scan of traces was
  refused at every state limit, the SQL default included, once its cache was
  full and a new group was charged: split traces broke every SQL `traces` scan.
  It also held 69 MB before it refused at 1 MiB, and did not see a stop during
  its sorts, which made the test of "stops" a coin flip (it failed 3 of 8 runs).
  Fixed; the test now compares with a ratio that a loaded machine does not
  break.
- **The wire front end** (22 tests, 13 failing). **A statement of about 600
  bytes, `select 1+1+...` 300 times, ended the whole server process:** the
  planner recursed past the stack of a runtime thread. 144 silent sockets locked
  every client out. Parsing cost 348 times the size of a message (1 MiB of text,
  365 MB), a stored prepared statement held 165 times its text, a cancel dropped
  the session of a slow reader, a closed connection did not stop its statement,
  and a count of columns or parameters wrapped its 16 bits. All 13 were fixed.
- **The SQL core and the tables** (35 tests, 24 failing). Three statements ended
  the process: `SELECT $1000000000` (a 24 GB allocation), `repeat(...)` of a
  large string (8 GB) and an operator chain of 100,000 terms. The deadline and
  the cancel were not seen inside one call of a function or one planning step (a
  30,000-item `IN` list planned for 13.6 s against a deadline of 1 s), the
  memory pool did not bound a value that one call builds, and the rewrites that
  make catalog statements work changed the meaning of ordinary ones (a `min()`
  around a scalar subquery, a hoisted condition that gave NULL for 0,
  `ARRAY(subquery)` losing its `ORDER BY`). The matching of `psql`'s own
  statements was by substring and could panic. The fixes were: the structural
  bounds, caps on the functions that build large values, the rewrite rule above,
  and a catch for panics.
- **A second look at the wire and core fixes** (19 tests, 14 failing). **The
  process ended again, with about 4.6 KB of text:** a parenthesised join of 150
  tables, a chain of 75 CTEs, derived tables nested 15 deep. The first fix had
  bounded the spelling (50 levels, 12 tables in one FROM) and not what the
  planner builds from it. Three statements of 750 bytes (14 CTEs, each reading
  the one before) kept every runtime thread of SQL busy for about 13 s, and four
  statements of 40 CTEs that read the one before twice, once cancelled, still
  held every planning thread, so that all other statements were refused. Names of
  statements were not charged, one connection could fill the server's budget for
  prepared statements with 15 `Parse` messages, and an array parameter cost 55
  times its size.
- **The third round measured the expanded statement and the plan.** The first
  two fix rounds had each bounded the surface, and an examiner had found a
  deeper shape each time. The second moved all work to threads the crate owns (a
  thread with a 64 MiB stack for each running statement, 256 MiB stacks for
  planning), which kept the stack from overflowing and did not bound the time of
  an expanded statement. This round counts levels, relations and weight with
  every reference to a CTE expanded, in one walk of the text (so 40 CTEs that
  double are measured from their text, not run), and counts the plan's nodes,
  depth and weight once it is planned. The limits were measured again on the
  stacks the crate owns, with the bounds lifted and the size of each shape
  doubled until it was refused or took 20 s: no shape ended the process at any
  size it reached. Time ended them, not the stack. The old bounds were 40 times
  below the stack limit and still missed the expansion; the new ones are a
  quarter or less of the largest size that ran (512 levels against chains of
  2,048, 64 relations against joins of 1,024 and more). Removal checks of three
  of the new bounds failed as expected. The slowest statements accepted take
  about 2 s in a debug build.

- **A last examination, of one property only:** no input a client can send may
  end the server process or hold a thread, a slot or memory for ever (11 tests,
  6 failing). The property was not met. Four inputs, each within every bound in
  force, broke it. **An array type nested with `[]` suffixes** (`select
  null::int[][]...` with 2,000 pairs, 4 KB of text) overflowed the stack of a
  runtime thread, where the value formatter recurses once for each level; 5,000
  pairs inside an expression overflowed the 64 MiB thread of the statement while
  planning. The parser builds the suffixes in a loop its recursion counter does
  not see, and the structural measure counted levels of expressions, queries and
  tables, not of a type. **`GROUP BY CUBE` of 30 columns** (476 bytes) makes
  2^30 grouping sets, in one case as a single allocation of 24 GiB, and the
  process aborted; the structural weight saw about 31 nodes. **`select
  count(*)` over a cross join of two series of 10^8 rows** was answered at the
  deadline, and the statement kept its slot, its thread and a core (still held
  300 s after a deadline of 3 s): a batch with no columns has a size of 0 and
  is never charged, the join hands batch after batch to the aggregate without
  yielding, and the statement's thread looked at its stop signal only between
  polls. **Text doubled with `||`** (a statement of 232 bytes builds a value of
  1.8 GB outside the memory pool; this had been written down as accepted): four
  sessions at once ended a process limited to 7 GiB. `||` is an operator, and the
  caps were on functions. The fixes bound each cause. A type nests at most 32
  levels, counted in the text, in the casts of the plan, and on every result
  column and parameter before anything is built from it. A GROUP BY makes at
  most 4,096 grouping sets, counted on the parsed statement before anything is
  planned. Every operator of a running statement looks at the stop signal and
  the deadline before each batch (a wrapper around every operator of the
  physical plan, with no measurable cost), so a loop over a child ends within one
  batch. `||` and the concatenating functions are capped like the functions that
  build values. Each has tests just under and over its bound and a removal check
  that failed as expected. After the fixes the slot of the cross-join
  statements comes back 6 to 16 ms after the stream ends.

Altogether 75 proofs failed over the seven sets of examinations (7 and 5, 6, 13,
24, 14 and 6) and the suite passes with none failing. The fixes of the last set
have not had a further independent examination.

Live clients found what the recorded statements could not. The first run of
CloudBeaver against the real server showed every scalar column as one generic
type (the rows of `pg_type` were not PostgreSQL's), array columns as
`{"{gpt-4o}"}`, timestamps without a zone, about twenty folders of
the navigator failing to open, and a "Dependencies" statement that joined more
than 12 tables and was refused. The type rows now are PostgreSQL 17's, the
folders open (empty, because the database has no triggers, rules or policies),
and the "Dependencies" statement, which joins 21 relations (`pg_depend` and 20
left joins) under the limit of 64, works.

The clients were run again on the finished tree (`psql` 17.12, CloudBeaver
26.3.0, Grafana 13.3.2, against the real server image with generated data).
CloudBeaver showed the tree down to the six tables and their columns, with the
kinds text, numeric, datetime, boolean and array, arrays as arrays and
timestamps with a zone; it showed the table DDL, opened the data view of all six
tables, and opened all 102 folders of a walk of the tree with no error. A loop
of 300 refreshes of the tree, with folder opens and data views, ran 7,701
statements in 656 s with no error. A sort from a column header is refused on
`spans` with the plain sentence about memory (it needs more memory than the
limit when the JSON text is large, and nothing spills) and works on the other
five tables. `psql` ran `\dt`, `\d`, `\d+`, `\dT`, `\du`, `\dn+` and `\l`, a
statement with 500 ANDed conditions, and a cancel with Ctrl-C (57014, the
session usable); a join of 70 catalog tables is refused with a plain sentence.
Grafana's health check, the query builder's table and column lists, a time
series with `$__timeFilter` and `$__timeGroup` and a table query gave no error
response. The server held 576 MiB after all of it, its thread count did not grow
(10 at the start, 9 at the end), and a SIGTERM with sessions open, one of them
running a statement, ended it with exit code 0 in 0.4 s. One failure: a
timestamp text beyond the year 2262 (`'9999-12-31'::timestamptz`) was answered
with the name of an optimizer rule. Times are nanoseconds in 64 bits, so the
refusal is right and the message was not. It is now SQLSTATE 22008 with a
sentence that gives the range (1677-09-21 to 2262-04-11), and no optimizer rule
name reaches a client any more.

What a client that can reach the port can still do. It can read every row and
every value, because there is no authentication. **It may be able to end the
server process, and ingest ends with it.** Each of four rounds of examination
found an input that ended the process, and the last round found four more
shapes within every bound of the third. Bounds on the shapes that are known do
not close the class: the SQL library allocates outside any limit this crate can
set, and an allocation failure or a stack overflow ends the whole process. The
containment that would close the class is a process boundary (SQL in a process
of its own, with its own memory limit); it is not built, and it is an open
design item.

It can also run statements that together take a few gigabytes (the worst case at
the defaults is about 3.6 GiB for the running statements alone, besides
connections, planning and prepared statements), and some things are bounded by
nothing but the statement's own bounds:

- A non-equi join that never matches loops inside one operator on one batch of
  its probe side and holds its slot for that long: 30 s with 200,000 build
  rows, about 300 s with 2,000,000 (in a debug build, after a deadline of 3 s).
- An aggregate over 4,096 grouping sets works about 40 s on one batch before the
  memory pool refuses it.
- 480 window functions take about 25 s of planning on the statement's thread in
  a debug build, which cannot be interrupted.
- A large text literal is copied into every row of a batch outside the memory
  pool. Eight statements that each select a 200 KiB literal in 1,000 columns
  ended a process limited to 7 GiB.
- Capped values side by side add up, because a cap is on one call.
- A cap counts the bytes of one whole batch (16 MiB), so `'a' || col` over a
  batch that holds more than that of text is refused, which an ordinary
  statement over large text columns can meet.
- A regular expression, such as one with nested counted repetition, can keep one
  call busy for minutes.

The caller is answered at the deadline in each case, but the statement keeps its
slot, its thread and its CPU until the work returns. Eight such statements take
every slot, and every other statement then waits one second and fails. The four
planning threads can be kept busy for about 2 s at a time. 64 sessions can be
held open, and there is no idle timeout (the system ends a session whose peer
has vanished). A flood of sockets that each send one byte can still close a
client in the middle of its start-up. The endpoint is for trusted clients on a
trusted network; it listens on loopback by default, `--pg-addr ''` turns it
off, and `--no-default-features` builds a server without it.

Measured with the benchmark harness (2 CPUs, 4 GB; full results in
[benchmarks](benchmarks/README.md)), commit `ee4dc31`, the same machine as
checkpoint 9, `d1`, `l1` and `m1` once and `d2` twice (`m1` twice as well). The
checkpoint reworked the metric, log and span read paths, and none of their
numbers moved beyond run-to-run noise: of the six metric queries on `m1` the
medians are within 5% of checkpoint 9 in both runs (`metrics_last` 6.464 to
6.281 and 6.339 ms, `metrics_rate` 6.04 to 5.994 and 5.885) except
`metrics_series` in one run (2.344 to 2.761 ms; 2.402 in the other); the log
queries on `l1` are within 8% except `logs_errors` (1.796 to 1.591 ms); the
eight text searches are within 10% on all four data sets, `search_phrase` on
`d1` 1.660 ms (1.817 and 1.714 at checkpoint 9); and the listings, token
totals and searches on `d2` are within 3%. Bytes on disk, parts and merges are
identical to the byte on all four sets (431,488,469 on `d2`, 88,073,310 on `d1`,
174,100,614 on `l1`, 59,266,553 on `m1`; 2.86 bytes a metric point, 33.5 bytes a
log record).

What looked slower against the figures recorded for checkpoint 9: **the `d2` load**, in both runs,
37,116 and 37,142 spans a second against 40,741 (-8.9% and -8.8%), with 6% more
CPU for each million spans (4.86 and 4.87 s against 4.59) and annotations 8%
slower to write; `d1`, `l1` and `m1`, which use the same write path, are 2% to
4% faster, and the checkpoint did not change the write path. **Opening a trace
on `d2`**, 0.597 and 0.690 ms against 0.547 (+9% and +26%), a row that has
always moved by about 0.1 ms. **Restart**: the clean restart to `/healthz` is 2%
to 17% longer on all six runs and the restart after `kill -9` 1% to 15% longer,
all under 15 ms (91.6 against 78.0 ms on `d1`). The checkpoint 9 code was then
run again on `d2` the same day, twice: 37,269 and 37,334 spans a second, opening
a trace 0.691 and 0.625 ms, clean restart 127.5 and 130.5 ms (132.0 and 143.0 at
checkpoint 10). So the slower load and the slower open are the day (the state of
the machine), not the code. What remains on the same day is 3% more server CPU
for each million spans (4.86 and 4.87 s against 4.71 and 4.73), not explained.
The restart on the other three data sets was not compared on the same day.
Faster, with no explanation: `open_trace` on `m1`, 0.765 to 0.636 and 0.628 ms.

SQL, by hand (there is no harness: `psql` 17 over a private network, `\timing`,
one session for each statement, 21 runs with the first dropped, the server at
2 CPUs and 4 GB, `d2` plus 1,474,560 metric points). Median and slowest of 20, in
ms, and the rows returned: `select count(*) from spans` 22.97 and 25.24 (1 row,
10,000,039); the newest 50 traces from `traces` 161.2 and 165.5 (50; the HTTP
listing of the same takes 0.7 ms); the 66 spans of one trace 1.91 and 2.49 (66;
HTTP open 0.6 to 0.7); spans and mean length by service over all 10 million
spans 99.1 and 112.7 (12); the same over one hour (427,730 spans) 9.1 and 12.2
(12); a count with an `attr()` filter over that hour 326.9 and 332.5 (1; 74,118);
a one-minute average of one metric (120 series, 172,800 points) joined to its
series 566.8 and 580.4 (1,440); `select * from spans limit 200` 7.5 and 8.4
(200). No statement was refused by a limit. The server's peak memory, since its
start, after the load and every statement 21 times: 1,240,457,216 bytes (1,183
MiB), 13 MiB above the peak before the SQL statements; after a restart and one
run of each of the eight statements, 289,906,688 bytes (276.5 MiB).

Size and build time, one build each in the pinned image with 4 CPUs and 8 GB
and an empty target directory: the release binary is 120,678,144 bytes (115.1
MiB) with SQL and 15,295,520 (14.6 MiB) with `--no-default-features`, 105,382,624
bytes (7.9 times) less; a clean build takes 234 s and 47 s; the container image
is 292,696,665 bytes (279.1 MiB; without SQL about 187 MB by subtraction, not
built).

Not built: TLS, passwords or SCRAM, `COPY`, writes of any kind, `LISTEN` and
`NOTIFY`, multi-dimensional array parameters, spilling to disk, indexes or
constraints in the catalog, and PromQL (metrics are queried through SQL).

Known limits at this checkpoint:

- No authentication and no TLS on the SQL endpoint, and the limits above. A
  client that can reach the port may be able to end the server process.
- A sort, join or aggregate over the memory limit of a statement (256 MiB by
  default) fails. DBeaver and CloudBeaver trigger it by sorting the whole spans
  table from a column header.
- Only a time range, and `trace_id` on spans, reach the storage. Any other
  filter scans every row of the table, and series and annotations are always
  scanned whole. A `LIMIT` stops a scan early.
- A statement reads at most 8 stored tables at once (a table read twice counts
  twice).
- A call of a function, planning, and the work one operator does on one batch
  cannot be interrupted once begun. The caller is answered at the deadline, and
  the slot is held until the work ends. Between batches every operator looks at
  the stop signal.
- A timestamp text outside 1677-09-21 to 2262-04-11 is refused with 22008, not
  saturated. A cap on a value counts one call, which is one whole batch (16 MiB):
  an operator such as `'a' || col` is refused over a batch that holds more than
  that of text.
- The operators of a statement run on one thread, so a heavy aggregate uses one
  core.
- `traces.span_count` and the token sums count every copy of a span until a
  merge, and `spans` shows one. After a retry that crossed a flush the two differ
  for the same trace. SQL has no `(from, to]` range and no default range, and
  points flagged "no recorded value" are rows, unlike the API (the README of
  `nwdb-sql` lists the differences).
- Two kinds of statement over stored data are refused: a correlated scalar
  subquery with a condition on the outer row inside, and `ARRAY(subquery)`.
  `SHOW ALL`, `SHOW TABLES` and `DESCRIBE` are refused.
- The statements that `psql`, CloudBeaver and Grafana send were recorded for
  one version of each (`psql` 17, CloudBeaver 26.3, Grafana 13). Another client
  may send a statement the catalog does not answer. Seven of `psql` 17's `\d`
  queries are answered by replacements tied to that version, and a few `psql`
  commands (`\dp`, `\dd`, `\dL`, `\dC`, `\do`, `\dc`, `\dy`, `\dRp`, `\dF`)
  still fail.
- The server binary and the container image are larger because of the SQL
  library: the release binary is 120,678,144 bytes (115.1 MiB) against
  15,295,520 (14.6 MiB) without it, a clean release build takes 234 s against
  47 s, and the image is 292,696,665 bytes (279.1 MiB).
  `--no-default-features` builds a server without it.
- The newest 50 traces by SQL take 161 ms where the HTTP listing takes 0.7 ms,
  and the `d2` load takes 3% more server CPU for each million spans than the
  checkpoint 9 code run on the same day (see the measured figures above).
- The fixes of the last round have not had a further independent examination.
  Four rounds each found an input that ended the process, so the bounds are not
  known to be complete. Until SQL runs in a process of its own with its own
  memory limit, a client that can reach the SQL port may be able to end the
  server process, and ingest ends with it. Keep the endpoint on loopback or a
  trusted network, turn it off with `--pg-addr ''`, or build without it with
  `--no-default-features`.

What was learned about method:

- A test that something must stop needs a time limit of its own. A removal
  check that took out the deadline made the test that covered it wait for ever,
  and it went unnoticed for 21 minutes. The same happened to a spin loop in
  checkpoint 9.
- A bound has to measure the thing that recurses or grows, not its spelling. A
  limit on the nesting of brackets did not limit a chain of CTEs that expands at
  planning, and a limit on the length of a text did not limit what 260 bytes of
  memory for each byte of text cost.
- A second look at every fix round paid off each time. Each found something that
  the round before had made or missed, twice a crash.
- Live tools found what a captured corpus could not: type rows that made every
  column look the same, folders that failed on a missing table, a sort that the
  viewer sends. The corpus holds only what a client sent on the day it was
  recorded.
- A list of bounded shapes is not a closed class. Each round bounded the shapes
  its examiners had found, and the next found others within every bound. While
  the library allocates outside any limit the crate can set, and a failed
  allocation or a stack overflow ends the whole process, the only bound that
  closes the class is a process boundary.
- A result is checked by running it, not by how plausible it sounds. A fix whose
  tests were said to pass sooner than seemed possible was checked by running
  them again, and they passed.
- A spike measured the cost of the dependency before the design was fixed. It
  is why the SQL library is in one crate outside the server library, so that the
  44 server test binaries stay small.


## Checkpoint 11: OTel-Arrow door

The server accepts OpenTelemetry Arrow (OTAP) streams of traces, logs and
metrics on the gRPC port, the protocol the Collector's `otelarrow` exporter
speaks. Each batch is translated at the door into ordinary OTLP export requests,
and those take the path an `Export` request takes. The engine, the log, replay
and the part formats are unchanged.

The pass mark, as set before the work: a real Collector 0.166.0 with the
`otelarrow` exporter, downgrade disabled and compression at its defaults, sends
traces, logs and metrics to the server; every record arrives, and reads back
equal to the same data sent through OTLP by the same Collector to a second
server. "Equal" is defined in writing (below) and checked by a script, not by
eye. Result: met. Three runs of `scripts/compare-doors.sh` on the final tree,
with the Collector `otel/opentelemetry-collector-contrib:0.166.0`:

- `--door-b otlp`, the control, strict (the loss steps are off): `OK: door B
  (otlp) reads back equal to door A`, exit status 0.
- `--door-b otelarrow`, the pass mark: `OK: door B (otelarrow) reads back equal
  to door A`, exit status 0. Rows on A and on B alike: spans 28,442, log records
  68,367, metric series 835, metric points 27,202. Of these the generated load
  is 27,949 spans, 67,949 log records, 448 series and 26,769 points. The
  decoder's fixture inputs (the `input-<n>.otlp` files of the 40 fixture cases,
  75 request files, 75 posted and 75 accepted over OTLP/HTTP to the same
  Collector) carry 922 spans, 425 log records and 461 points, of which both
  servers keep 493, 418 and 433, identically; the rest reuse ids or are refused
  by the store at both doors.
- `--door-b otelarrow --plant`: `NOT EQUAL: 8432 differing rows in total`, exit
  status 1. The differences are exactly the three planted ones: a model name
  changed on 1,137 spans, 3,423 ERROR log records dropped, and one metric unit
  changed. The rows add up: 8,432 = 1,137 spans + 3,423 log records + 32 metric
  series + 3,840 metric points (the series and points of the metric whose unit
  was changed).

What the Collector did in the Arrow run: no downgrade to OTLP and no Arrow
errors; `grpc-encoding: zstdarrow5`; 7 streams for each signal, 21 in all, each
replaced about every 28.5 s (the exporter's stream lifetime of 30 s) and ended
with gRPC status 0; 40 "arrow stream shutdown" lines, all EOF; 169 batches over
Arrow, 13,912,056 bytes on the wire for the whole run (a figure that is not to
be compared with OTLP here; the measurements section does that); no retry
logged for the Arrow exporter (the Collector's counter does not see a batch
the exporter sends again, see below). The door's own counters on B in that run:
streams opened 105, ended because the sender closed 84 (21 still open when
read), batches answered `OK` 169, `UNAVAILABLE` 0, ended without a status 0, of
those partly stored 0, requests stored 267; `duplicate_spans_dropped` 0 on A and
0 on B. Server A printed 8 partial-success warnings for refused fixture items
(for example a trace id that is not 16 bytes, a time past the year 2262, an
unspecified aggregation temporality). Over Arrow the sender gets no such reply
(the door puts the count of skipped rows in the status message); the stored rows
are the same.

What was built:

- **The door** (`crates/server/src/door/arrow.rs`, on the same HTTP/2 front end
  as the OTLP door, with no gRPC library). Three bidirectional streaming
  methods on the same port, `ArrowTracesService/ArrowTraces`,
  `ArrowLogsService/ArrowLogs` and `ArrowMetricsService/ArrowMetrics` of the
  package `opentelemetry.proto.experimental.arrow.v1`. The sender writes
  `BatchArrowRecords` messages; the door answers each with one uncompressed
  `BatchStatus`, after every request the batch became is in the log and synced.
  The next message is read without waiting for the previous batch to be durable,
  at most `arrow_max_unacked` batches deep. `grpc-encoding` `zstdarrow1` to
  `zstdarrow10` (the exporter's per-message compression) is read as zstd on all
  three routes. The step-by-step order of a message and every answer are in the
  server README, "OpenTelemetry Arrow streams".
- **The decoder** (`nwdb-otap`, layer 3, `crates/otap`). Bytes in, OTLP request
  bytes out, with no network code, no async runtime and no gRPC or protobuf
  library. It parses the stream framing itself (the messages, and the schema and
  dictionary bookkeeping) with a bounds check on every length, and decodes
  column data with the `arrow-ipc` library's record batch decoder; keeps the dictionaries of a stream as chunks
  (a delta batch appends a chunk and is never copied again), checks each schema
  against the data model before any buffer is decoded, resolves ids in the
  three encodings (`plain`, delta and quasi-delta) at the width the reference
  reads them, and reads the CBOR of map and slice values with bounds. Every
  variant the reference producer makes is decoded: dictionary or plain columns,
  absent optional columns, replacement and delta dictionaries, schema changes,
  zstd buffers. Metrics read 16 payload types (metrics, number, summary,
  histogram and exponential histogram points, exemplars, and the attributes of
  each). A batch is planned before it is built: the number of requests, their
  total bytes and the largest are known exactly, and each request is built at
  its turn in one allocation of its exact length. A metric with many points is
  cut between points; each piece repeats the metric header, resource and scope.
- **Translation, not a second path.** The OTLP bytes are written in the field
  order and with the always-written fields of the reference marshaller. They go
  to the decoder `Export` uses, with the same tag and the same record format. A
  log record still decodes on its own, which replay needs; OTAP messages depend
  on the stream's state and could not do that.
- **Test material made with the reference implementation.** A small Go program
  (`crates/otap/tests/gen`, otel-arrow Go module v0.60.2, the version Collector
  0.166.0 uses; pdata v1.70.0) runs the reference producer on fixed OTLP data,
  feeds the stream to the reference consumer, and writes the stream and what the
  consumer returned. 40 fixture cases are committed
  (`crates/otap/tests/fixtures`): the fields of each signal, edge attributes and
  resource ids, ordering, dictionary growth and upgrade (8 to 16 bits),
  dictionary fallback to plain, compression on and off, zero-row messages, and
  eight minimal streams that each show one behaviour of the reference consumer.
  The decoder's output equals the reference consumer's, byte for byte, with two
  exceptions pinned by name: the key order inside nested map values (the
  consumer's order is random, so the generator sorts it) and repeated attribute
  keys (the reference consumer keeps the last row of a repeated key; the decoder
  keeps all). The generator's output is byte-identical from run to run.
- **Options** of the server for the door: `max_arrow_streams`,
  `arrow_dictionary_bytes`, `arrow_max_unacked`, `arrow_idle_timeout`,
  `arrow_max_age`, `arrow_request_bytes` and `arrow_batch_bytes`; the decoder
  limits are in the table below.

### Equal

The reference encoder changes the data before any receiver sees it (see the
next section), so the comparison is between the two doors, not with the
original. `scripts/compare-doors.sh` builds the server image from the working
tree, starts two servers with empty data and one Collector, which sends every
signal to server A with the `otlp` exporter and to server B with the `otlp` or
the `otelarrow` exporter. The `otelarrow` configuration sets
`disable_downgrade: true`, so it cannot fall back to OTLP, and leaves
compression, streams and stream lifetime at their defaults. Both exporters block
instead of dropping and retry a failed send.

Two sources go through the same Collector, so both reach both exporters. The
generated load, over OTLP gRPC: about 1,500 traces (spans with large text
attributes, a log record for every span), 40,000 service log records and 27,000
metric points (host series, cumulative in one run and delta in the other,
explicit histograms, an exponential histogram and their exemplars). And the
inputs of the decoder's fixtures, 75 serialized OTLP requests posted to the
Collector's OTLP/HTTP receiver, which carry what the generator does not: span
events and links; bool, double, bytes, array and map attribute values; empty
keys, unset values and repeated keys; summaries; metric metadata; and records
that both doors refuse. Fixture requests are delivered to both servers one at a
time, because the store keeps one span for a trace and span id and which one
stays depends on arrival order. The script waits until the Collector's counters
show everything sent to both servers or failed for good, with nothing queued.

The comparison reads `spans`, `logs`, `metric_series` and `metric_points` of
both servers through the SQL port:

- spans by (`trace_id`, `span_id`); log records as a multiset of whole records;
  metric points by (series description, time), where the description is the
  resource, scope, name, unit, kind, temporality, monotonic flag and point
  attributes, not the stored series id. Counts per table are always printed;
- the SQL surface writes attributes as JSON in stored order, keeps a repeated key
  as many times as it was sent, and writes an int as `1` and a double as `1.0`.
  So objects are compared as multisets of key and typed value, and number text
  is compared as it is;
- steps applied before comparing, each switched off with `--off` and counted on
  each side: `null-empty` (a NULL text or JSON column equals an empty string);
  `empty-resource-scope` (an empty resource or scope equals `{}` and NULL);
  `attr-maps` (attributes, resource, scope and the attributes of events, links
  and exemplars are multisets of entries, in any order); `sorted-lists` (span
  events, span links and exemplars are compared as sorted lists); `nan-equal`;
- steps for what the Arrow encoder loses, used with `--door-b otelarrow` and off
  with `--door-b otlp`, where the comparison is strict, applied only at the
  attribute-list level where the encoder drops them: `drop-empty-attrs-a`
  (on side A, attributes with an empty key or an unset value are removed),
  `drop-metadata-a` (on side A, metric metadata is removed), and two counted
  as upstream loss in a section of their own that does not fail the run:
  `zero-stat-loss` (a histogram or exponential histogram point whose sum, min
  or max is exactly 0 on A and absent on B) and `resource-merge-loss` (a
  resource or scope that is the same on both sides except that an int or an
  unset attribute value became the same text as a string on B);
- resource grouping is not compared: each row carries its own resource and scope;
- the number of series with an equal description and a different series id is
  printed as information.

Every table prints its number of differing rows. With none, the script ends
`OK: door B (...) reads back equal to door A`; otherwise it prints `NOT EQUAL`,
up to 20 differing rows per table with both values, and ends with exit status 1.
`--plant` puts a processor on the Collector's pipeline B only, which changes
one attribute on about one span in sixteen, drops the log records of severity
ERROR and alters one metric unit; that run must fail and show those rows.

The comparison cannot tell bytes from a string of the same text, or a NaN or
infinite double from the string of the same name, in the JSON the SQL surface
returns. It does not cover concurrent arrival of colliding span ids, dictionary
state across stream restarts beyond one stream lifetime of 30 s, or very large
batches beyond what the generated load does.

### What the reference encoder changes before any receiver

The reference producer, which the Collector's exporter uses, changes or drops
the following. A receiver cannot restore any of it.

- It drops top-level attributes with an empty key or an empty value.
- It drops `Metric.metadata`.
- A histogram or exponential histogram `sum`, `min` or `max` of exactly 0.0 is
  sent as null and arrives unset.
- It re-sorts: spans by name and then trace id, resources and scopes grouped,
  attributes by value type and then key, events by name, links by trace id,
  exemplars ascending, metrics by name. Log records and data points keep their
  order.
- It merges resources, and scopes, whose identity strings collide. Their
  identity is built from the text of the values with no type and no escaping, so
  an int `1` and a string `"1"`, `""` and an empty value, `true` and `"true"`,
  attribute order, and one attribute `a="1,b:2"` against two attributes `a="1"`
  and `b="2"` all give one resource, and the second resource's attributes are
  lost. Reported as `open-telemetry/otel-arrow#5081`; a fix is proposed in
  `open-telemetry/otel-arrow#5082`. Until it is released, a Collector that sends
  OTAP can merge two resources that OTLP keeps apart.
- An empty export request is sent as one zero-row batch and arrives as an empty
  request.
- A producer message holds at most 65,535 rows.

Repeated keys within one attribute list reach the stream as rows; the
reference consumer keeps the last, the decoder keeps all, and the producer
re-sorts them.

### The series id

A metric series id now depends on what the attributes mean, not on their bytes.
It was built from each attribute's protobuf bytes as received. One attribute has
more than one valid encoding: a Collector writes the value before the key, most
SDKs the key before the value. The same series sent directly and through a
Collector got two ids. The id is built from a canonical encoding of the decoded
key and value (ascending, minimal; arrays and key-value lists canonical inside,
in the order sent), so field order, long varints, repeated and unknown fields do
not matter.

An attribute with an empty key or an unset value no longer takes part in the
identity, because the Arrow encoder drops it. Without this, a series that
carries one would get a second id through OTel-Arrow, a split that cannot be
fixed at the receiver and that the two doors could not read back equal. The
stored attribute bytes are still the ones received.

Cost: ids already stored do not change for data in the common ascending
encoding; they change for series that arrived with the value written first (a
Collector's) and for series with an empty-key or unset-value attribute. One
pinned id in the tests moved for the second reason (a fixture with an unset
value); the other ten did not move, and a golden value computed with the old
code was added. Decoding 100,000 points with 3 attributes each took 421 ms
before and 448 ms after in a debug build, 6% more; the release build was not
measured. The rules are in the README of `nwdb-otlp`.

### Status rules

The exporter understands four statuses. `OK` is done. `UNAVAILABLE` is retried.
`INVALID_ARGUMENT` and `RESOURCE_EXHAUSTED` are permanent: the exporter drops
the batch. Any other code breaks the stream. A stream that ends without a
status for a batch makes the exporter send that batch again on a new stream,
where it is the first message. The door follows from that:

| Situation | Answer |
|---|---|
| Every request of the batch durable | `OK`; the `status_message` says how many rows the OTLP decoder left out, if any |
| The engine has no room for the first request of the batch within `budget_wait`, a request fails to become durable, or the charge for the largest request is not free at once | `UNAVAILABLE`; the stream goes on |
| First message of a stream, nothing of its batch stored: invalid OTAP, over a decoder limit, over the decoding pool or over `arrow_batch_bytes` | `INVALID_ARGUMENT` or `RESOURCE_EXHAUSTED`, then the stream ends; the text names what to change |
| Any later fault, a later request that the engine has no room for within `budget_wait`, and anything that leaves the stream's state unknown | no status for that batch; the statuses owed are sent, then the stream ends with `grpc-status: 14` |
| Half-close by the sender, silence over `arrow_idle_timeout`, age over `arrow_max_age` | the statuses owed, then `grpc-status: 0` |

The permanent statuses are sent only while nothing of the batch is stored. On
a later message the fault can lie in the state the stream built from earlier
messages, not in the batch, and a permanent status would make the exporter drop
data that a clean stream could take. Everything that makes a batch too large is
decided from the plan, before the first request is stored.

When the engine has no room for a request (its buffer or log has too much
waiting, which clears as it flushes), the door does not answer. It keeps the
request it built, with its charge, and offers it again every 50 ms until the
engine takes it, for up to `budget_wait`, while the server is not stopping and
the sender is there. A status after part of a batch was stored would make the
exporter send the stored part again. Only when the wait runs out does a batch
of which nothing is stored get `UNAVAILABLE`, and a batch of which a request is
stored get no status, which is counted.

### Bounds

Every decoder limit is accepted at its bound and refused above it
(`TooLarge`); anything else wrong with the bytes is `Invalid`. Door options are
in `ServerOptions`.

| Bound | Default | What it limits |
|---|---|---|
| `max_dictionary_bytes` (decoder) | 64 MiB | dictionary values held by one stream, as the buffers declare them |
| `max_dictionary_chunks` | 4,096 | chunks of one dictionary |
| `max_payloads` | 32 | payloads in one message |
| `max_ipc_bytes` | 256 MiB | decompressed size one message declares, checked before decompressing |
| `max_root_rows` | 1,000,000 | rows of the spans, logs or metrics table of a batch |
| `max_child_rows` | 16,000,000 | rows of one attribute, event, link, data point or exemplar table of a batch |
| `max_cbor_depth` | 32 | nesting of a map or slice value |
| `max_cbor_elements` | 100,000 | values and keys in one map or slice value |
| `max_row_bytes` | 64 MiB | the request one root row needs alone, with its resource and scope |
| `max_schema_bytes` | 32 MiB | one schema once converted, counted before it is converted |
| zstd length prefix | 32,768 times its frame | a larger prefix is `Invalid` before anything is decompressed |
| `max_arrow_streams` (door) | 64 | open Arrow streams, all connections together |
| `arrow_dictionary_bytes` | 256 MiB | dictionaries of all streams, a pool of its own; one stream may hold all of it |
| `arrow_max_unacked` | 32 | un-acknowledged batches of one stream |
| `arrow_idle_timeout` | 60 s | silence between messages |
| `arrow_max_age` | 10 min | age of a stream, checked between messages |
| `arrow_request_bytes` | 4 MiB | size the requests of a batch are cut to, or less when one that size could never be charged |
| `arrow_batch_bytes` | 256 MiB | the OTLP one batch may become, all requests together; larger is refused before any of it is stored |

The door replaces the decoder's `max_dictionary_bytes` with the dictionary pool
(`arrow_dictionary_bytes`) and lowers `max_row_bytes` to what the decoding pool
can charge for one row; the other decoder limits run at the defaults shown.

Other checks with no setting: a `schema_id` over 1 KiB; ids of root rows,
events and links must be distinct; value types above 7, CBOR tags, non-text map
keys and integers beyond `i64` are invalid; only zstd buffer compression is
accepted; big-endian data is refused; a zstd window above 8 MiB is refused.

What the decoder says it needs is what it holds. `Stream::measure` reads the
message headers and gives an upper bound of the heap that decoding and holding
the batch take beyond the message; `Stream::held_bytes` bounds what the stream
keeps between messages. The door charges both, plus the requests of the batch
counted from the plan, before it does the work, and never waits for a pool
while it holds part of it. On the reference streams `measure` is 0.6 to 5.6
times the real peak, 2.2 at the median. When every stream place or the
dictionary pool is taken, the stream that has owed no status for the longest is
asked to end and the newcomer waits its turn, up to `budget_wait`.

### The independent examinations

Two independent examinations were made, one of the door and one of the
decoder. Each finding below was proved by a test that failed for its stated
reason before the fix and passes after.

In all, 17 findings (7 at the door, 10 in the decoder), all fixed, each with a
test that failed before the fix. The zstd window above 8 MiB is a separate
protocol limit and not one of them. The live Collector run found one more
problem (next subsection), so 18 problems were fixed in all.

**The door** (7 findings, 9 failing tests):

| Finding | Measured effect | What was done |
|---|---|---|
| A request was built whole before it was charged, and `max_row_bytes` did not count the resource and scope copied into each request | A message of 2,721 bytes (one log record, a resource of 512 attributes that all point at one 1 MB dictionary value) made one 512 MB allocation under a 64 MiB budget | A batch is planned first and each request is charged before it is built; a request's bound counts its resource and scope |
| What the decoder held was not covered by what the door charged | A message of 190 bytes declaring 1,000,000 rows without columns held 32 MB and was charged 0; 16 such streams (3,040 bytes in all) held 465 MB, measured; 8 million attribute rows declaring 48 MB held 240 MB | `measure` counts the per-row vectors from the row counts in the headers, and the door charges it before decoding |
| Amplification | A message of 2,034 bytes became 32 records and 268 MB in the log in about 0.75 s (debug), heap up 294 MB; the bound of 2 GiB allowed about 2.1 GB and 6 s from 2 KB; the work could not be interrupted | The OTLP total of a batch is capped (`arrow_batch_bytes`, from the plan, before anything is stored); stop and a gone sender are checked between requests |
| One client could keep the others out | A client that held all `max_arrow_streams` with an empty message a minute, or 4 streams with 64 MiB of dictionaries each, kept every other client out; the exporter retries `UNAVAILABLE` for ever | A full pool asks the quiet stream to end and the newcomer waits its turn; the per-stream dictionary cap is gone (the limit is the pool) |
| Deadlock in the decoding pool | Two streams that each hold their IPC charge and wait for the request charge both ended `UNAVAILABLE` after `budget_wait`, nothing stored, both sent again; the README said it cannot happen | The IPC charge and one request-sized reservation are taken in one acquisition; a stream that cannot get it gives back what it holds and waits for all of it at once |
| A permanent status after part of the batch was stored | Request 1 of 17 stored, request 2 over the pool: `RESOURCE_EXHAUSTED`, so the sender dropped the batch; the status was also sent before request 1 was durable | Everything that makes a batch too large is decided from the plan before the first store; later faults give no status |
| Rows the OTLP decoder skips were not reported | A batch with skipped rows was `OK` with nothing said | The count and the first reason are in the `status_message` of the `OK` |

The same examination confirmed as sound: replacement dictionaries are covered by
the charges, the exporter sends before the response headers arrive, a
trailers-only reply and `grpc-status: 0` make it restart and send again, a
header split across frames, tiny frames, zero-length messages and the
compressed flag with identity all work, and a status is sent only after the
batch is durable.

Kept as a protocol limit, not fixed: a zstd window above 8 MiB. The exporter's
window is 4 MiB at levels 1 and 2 and 8 MiB at 3 to 10, but its
`arrow.zstd.window_size_mib` setting can be larger, and the reference receiver
takes up to 32 MiB. The door refuses a larger window with a plain message that
names the setting; the exporter then retries.

**The decoder** (10 findings, 6 failing hold tests, a failing random
comparison and 8 minimal fixtures, of which 7 failed):

| Finding | Measured effect | What was done |
|---|---|---|
| Two absent attribute values were never equal | Wrong data stored: three records with an empty bytes value, the second got the key twice and the third none | A null or absent value is the zero of its kind when parents are compared; a NaN equals nothing |
| An exemplar parent id out of range refused the batch | The reference wraps in unsigned arithmetic; 25 of 36 random metrics streams hit it | Ids wrap at their width |
| The same for attribute parent ids | 14 spans with a double attribute, one of them NaN, were refused | Wrapped as above |
| A time of 2^63 or more refused the batch | Every signal | The time keeps its bits, as the reference reads it |
| Dictionary chunks kept their whole IPC body | 64 deltas of one value, each in a 1 MiB body: the stream held 67 MB and counted 694 bytes | A chunk is copied out of its body |
| The record batch body was kept and not counted | A 33.5 MB message with one record and 32 MiB unused: `measure` 9 bytes, 33.5 MB held | `measure` counts copied bodies |
| Schemas were not counted | 100,000 ignored columns, zero rows, a 10 MB message: 10.2 MB held, `measure` 0 | `max_schema_bytes`; schemas are counted in `measure` and `held_bytes` |
| Per-chunk overhead was counted at about 12 bytes | 3 x 4,096 one-value deltas: 4.1 MB held against 144 KB declared | 512 bytes a chunk |
| A CBOR value shared through one dictionary entry was parsed once per row | 102 KB over 40 rows 0.38 s, 104 KB over 400 rows 3.79 s (debug); output 16 bytes | Parsed once per message; a kept value of 1 KiB or more is checked once (40 bytes each in `held_bytes`): a 6.7 KB message that took 4.6 to 4.9 s now takes 0.001 s |
| Write amplification in `requests()` | 2,000 rows under a 256 KiB resource: `otlp_len` 278 KB, `requests(1)` wrote 524 MB (1,885 times); a client could force a target of 1 by inflating a declared size | The plan gives the exact total with the repeated resource; the door cuts only to its option; `arrow_batch_bytes` caps the total |

The fixes also tightened two things that, as first built, were taken on trust.
`measure` is 0.6 to 5.6 times the peak; it was 105 times the peak at the median
and 778 at the worst on the same streams, and 6 to 8 times on row-heavy input
(1,000,000 rows now measure 44.0 MB against a peak of 40.0 MB). Two long,
nearly equal dictionary entries are compared by their bytes at most once per
message (20,000 rows took 1.52 s before, 0.03 s after).

The same examination confirmed as sound: the length of the OTLP a batch becomes
is exact on every message, the split into requests loses and duplicates nothing
(5,316 split messages at 12 targets), a failed stream stays failed, a schema
reset affects only its own payload type, a delta without a base is refused, a
batch keeps the dictionary chunks it read so a replacement is safe, and one
dictionary id with two value types is refused. Against the reference
implementation, 381 random messages before the fixes differed in only 7 of
the 8 minimal cases (the eighth, a span that ends before it starts, already
agreed); after them, 346 messages of 108 streams (made
without leaving out the known triggers) differ in none. Two further random cases
were dropped because the reference itself failed on them (one with "Too many
consecutive schema updates", one with a nil pointer).

### What the live Collector run found

The examinations and the tests did not find this one. Only real load did.

| Finding | Measured effect | What was done |
|---|---|---|
| The door answered a batch `UNAVAILABLE` after it had stored some of its requests, when the store had no room for a later one | In six Arrow runs under the generated load, the server fed over Arrow counted 1,297, 1,781, 1,314, 498, 385 and 1,657 in `duplicate_spans_dropped`, against 0 on the OTLP-fed server every time; a lighter run (400 spans a second for 75 s) gave 0 and 0. The comparison still said equal, because the store keeps one span for a trace and span id; log records and metric points have no such identity and would have stayed doubled | The door keeps the request it built, with its charge, and offers it again every 50 ms until the store takes it, `budget_wait` has passed, the server stops or the sender is gone. Only when the wait runs out does a first request make the batch `UNAVAILABLE` (nothing stored) and a later one end the stream without a status, which is counted |

The cause was proven in one instrumented run. The store refused a later request
of a trace batch that the door had cut into several requests, for lack of room
(`bytes are buffered, the limit is 536870912`), and the door answered the batch
`UNAVAILABLE` although its earlier requests were stored; the exporter sent the
whole batch again. 27 batches were answered `UNAVAILABLE` in that run: 24 with
nothing stored, and 3 after 2, 2 and 3 of their requests were stored. Those 7
requests appear a second time, identified by a hash of their content, under new
batch ids; their rows are 247 + 218 + 263 + 252 + 211 + 209 + 289 = 1,689, and
`duplicate_spans_dropped` in that run was 1,689. Log batches of this load fit in
one request, which is why logs never doubled.

Two tests that failed before the fix cover it:
`a_request_the_store_refuses_for_a_moment_is_stored_once_when_there_is_room` (one
of them on log records) and
`a_request_the_store_refuses_beyond_budget_wait_ends_the_stream_without_a_status`.
After the fix, the runs above: 0 and 0 in `duplicate_spans_dropped`, no batch
`UNAVAILABLE`, none partly stored.

Two things were learnt. The Collector's retry counter does not see a batch the
`otelarrow` exporter sends again, so only the server's counters show it. And the
door had no counters at all before this; they are now in `/api/v1/stats`
(`arrow_streams_opened`, `arrow_streams_ended_sender_closed`,
`arrow_streams_ended_asked`, `arrow_streams_ended_age`,
`arrow_streams_ended_idle`, `arrow_streams_ended_stopped`,
`arrow_streams_ended_error`, `arrow_batches_ok`, `arrow_batches_unavailable`,
`arrow_batches_invalid_argument`, `arrow_batches_resource_exhausted`,
`arrow_batches_without_status`, `arrow_batches_without_status_partly_stored` and
`arrow_requests_stored`).

Not explained: `metric_points_deduplicated` varied between 3 and 17 from run to
run on the OTLP-fed server, and was 17 on both servers in the final runs. It
does not come from re-sent batches.

### What the hosted test run found after the tag

The same commit passed on the main branch and failed on the tag, in
`a_client_that_reopens_at_once_cannot_keep_other_clients_streams_out`: one of
the other client's five streams ended `UNAVAILABLE` after 8 ms with no status.
No data was lost, since the exporter sends such a batch again, but the door did
not do what the design document says. The test written for that fix then hung
in two of ten runs, and the hang was a second, older problem.

| Finding | Effect | What was done |
|---|---|---|
| A stream that had just got its place could be asked to end before its first message was read whole, when every other stream had already been asked or had not read a message either | It lost that message without a status, and its sender sent it again | A stream that has not read a whole message is not asked at all for half of `budget_wait` after it got its place, and "has read" now means a whole message, not its first five bytes. A stream that waits for a place and finds nobody to ask keeps its turn and looks again every 50 ms |
| A stream that ended because its sender had closed, and that had been asked to end in the meantime, took the lock on its own state twice on one thread | The stream never ended and its place was never given back. Its task stayed blocked on a runtime thread, holding the lock that every later search for a stream to ask must take | The state is read before the condition that acts on it, so the lock is released first |

The second finding needs only a full set of stream places and a sender that
closes its stream while one of its batches is not durable yet. In the hung
test process
one runtime thread was left waiting on a lock. A ten-line program showed the
cause: in this edition of the language a lock taken in an `if let` condition
is still held inside the block.

Two tests that failed before cover them.
`a_stream_keeps_its_place_while_its_first_message_is_read` ended `UNAVAILABLE`
with no status. `a_stream_asked_to_end_after_its_sender_closed_still_ends` got
its status and then no end of the stream, in two runs of two. With both fixes
the seven tests of that file passed in 20 runs of 20. The tag stays where it
is; the fixes are on the main branch.

### Measurements

Measured with the benchmark harness (2 CPUs, 4 GB; full results, ranges, rates
and limits in [benchmarks](benchmarks/README.md), "Results at checkpoint 11"),
on the machine of checkpoint 10. One Collector 0.166.0 in front of one server,
with a single exporter: `otlp` with its default gzip, or `otelarrow` with its
defaults and downgrade disabled. The two doors were measured in separate runs,
never fanned out together, at a fixed rate for each data set. Median of 3 runs
for each cell. All 27 counted runs were clean: everything stored, no failed
item, no retry, no duplicate, no refused or partly stored batch. The server
code measured is the code of commit `d1e91aa`; the benchmark's result files
carry `93c2a1b19a-dirty` in their names because the tree had uncommitted
changes when they were made.

| Data set | Door | Wire bytes to the server | Server CPU s | Server peak memory MiB | Collector CPU s |
|---|---|---|---|---|---|
| `d1`: 91,419 spans of 87.7 KB, text-heavy | OTLP gzip | 1,410,710,522 | 26.87 | 1,019.6 | 49.43 |
| | Arrow | 80,294,868 | 17.88 | 1,401.5 | 24.10 |
| | Arrow / OTLP | 0.06 | 0.67 | 1.37 | 0.49 |
| `d2`: 10,000,039 spans of 362 bytes, no text | OTLP gzip | 474,514,448 | 59.76 | 1,161.1 | 64.27 |
| | Arrow | 372,681,625 | 56.04 | 1,171.1 | 88.95 |
| | Arrow / OTLP | 0.79 | 0.94 | 1.01 | 1.38 |
| `l1`: 30,194 spans and 5,060,388 log records of about 138 bytes | OTLP gzip | 127,357,940 | 13.12 | 868.8 | 10.58 |
| | Arrow | 104,137,183 | 15.22 | 843.4 | 16.42 |
| | Arrow / OTLP | 0.82 | 1.16 | 0.97 | 1.55 |
| `m1`: 365,207 spans and 14,434,560 metric points of about 75 bytes | OTLP gzip | 181,525,508 | 32.50 | 802.2 | 34.64 |
| | Arrow | 118,958,557 | 42.34 | 869.6 | 46.61 |
| | Arrow / OTLP | 0.66 | 1.30 | 1.08 | 1.35 |

With the OTLP exporter on zstd instead of gzip (`d2` only): 3.5% fewer bytes than
gzip, the same server CPU (0.4% more, inside the range of the gzip runs), and
7.2% less Collector CPU. Arrow sent 0.81 of the zstd bytes.

What the numbers say against what was expected. The design had assumed (decision
11, from the earlier experiment) about a fifth of the bytes on text-heavy traces
and more CPU at the receiver. Measured:

- Bytes: on text-heavy traces Arrow sent about a seventeenth of the OTLP bytes
  (0.06), far below the fifth expected. Arrow keeps string dictionaries across
  the batches of a stream, and gzip sees one request at a time; 93% of the text
  of `d1` repeats, so a repeated value travels once for a stream. That favours
  Arrow, and data with less repetition would save less; the cause was not
  separated further. On small rows Arrow sent 18 to 34% fewer bytes (0.79, 0.82
  and 0.66), where gzip already does most of the work.
- Server CPU was lower, not higher, on text-heavy traces (0.67, because the OTLP
  door spends its time inflating 1.41 GB of gzip) and on small spans (0.94, with
  ranges that do not overlap), and higher on log records (1.16) and metric
  points (1.30). With the CPU used while parts settled afterwards the ratios
  are 0.67, 0.94, 1.21 and 1.30.
- The cost of encoding moves to the sender: Collector CPU was 1.38, 1.55 and
  1.35 times on small spans, logs and points, and 0.49 on text-heavy traces,
  where gzip of 8 GB of text costs more than Arrow encoding.

What is not explained or not good:

- Server peak memory was 1.37 times on `d1` (1,328 to 1,435 MiB over three Arrow
  runs against about 1,019 to 1,059 for OTLP). The cause was not investigated.
  On the other three data sets it was within 8%.
- The stored volume after settling was 0.1% to 1.2% larger through Arrow on
  every data set (77,410 to 2,073,981 bytes). The cause was not investigated.
- Three runs per cell, on one shared machine, with CPU within 4% of the median
  inside a cell. A different machine or Collector version will give different
  CPU figures.
- Wire bytes are the server's network counter, so they include HTTP/2 and TCP
  framing.
- The Arrow side batches twice (the exporter's own batching and the `batch`
  processor); the OTLP side once. That is the default configuration a user would
  have.
- The rates were chosen, below what both doors take, so CPU seconds for the whole
  load are comparable; they are not the doors' limits. The data are synthetic.
- The drain after the last send was 1.1 to 1.7 s on Arrow and 0.3 to 0.6 s on
  OTLP.
- An observation, not a result: an unthrottled pilot on `l1` (not kept as
  files) had the OTLP door refused ten times in each of three runs by the
  server's in-flight byte limit, and the exporter waited out its back-off (16.7,
  19.1 and 21.7 s against 11.5 to 11.7 s for Arrow, which was not refused and
  waits). Everything was stored in all six. That measures back-pressure and
  back-off, not the doors, so the results use a fixed rate.

### What was cut, and why

A second ingest path with its own log record kind that stores OTAP batches
directly: it would save little and add a second row producer, while a log record
has to replay on its own (decision 34). The upstream Rust crate as the decoder
(decision 35). Reading the `headers` field: the protocol says a server may
ignore it, and it is never decoded.

### Known limits at this checkpoint

- Every batch is decoded to OTLP and decoded again by the OTLP decoder, so the
  receiver does more work than the OTLP door for the same data. What the door
  buys is bytes on the wire.
- A batch can be stored twice when the exporter sends it again, in exactly these
  cases, and no other: the engine had no room for a later request of the batch
  for all of `budget_wait` (the requests before it); a request failed to become
  durable, a failure of the log (the requests before it); the OTLP decoder
  refused a later request (the requests before it); shutdown or a sender that is
  gone stopped the batch between two requests (the requests before the stop);
  the status was lost on the way, the connection breaking after the batch was
  stored (all of them). The door counts the batches of the first, third and
  fourth case in `arrow_batches_without_status_partly_stored`; it cannot see the
  last, and the second is answered `UNAVAILABLE`. Spans and metric points
  de-duplicate (a merge drops the copy and counts it in
  `duplicate_spans_dropped`; until then counts can include it). Log records have
  no identity and are stored twice.
- The Collector's retry counter does not see a batch the `otelarrow` exporter
  sends again; only the door's counters show it.
- `metric_points_deduplicated` varied from run to run on the OTLP-fed server in
  the comparison; the cause is not known and is not re-sent batches.
- A zstd window above 8 MiB is refused and the exporter retries (see above).
- Repeated attribute keys are kept, where the reference consumer keeps the last.
  The order of keys inside nested map values is the one in the data; the
  reference consumer's is random.
- The reference encoder's changes and drops (above) cannot be restored, and
  until `open-telemetry/otel-arrow#5081` is fixed and released a Collector can
  merge resources that differ only as listed.
- `measure` is an upper bound within a small multiple of the real peak, not
  exact: at most 5.6 times above it on the reference streams, and an upper bound
  only with a 64 KiB allowance for each message.
- A first message whose bound alone is more than the decoding pool is refused
  permanently with a status that names the exporter's batch size and
  `max_inflight_bytes`.
- Payload 26 (metric attributes) is read as `Metric.metadata`, which the
  reference does not read; the reference producer never sends it.
- The random corpus (27 MB) is not in the repository; the test that reads it
  runs only when it is there.
- Stored series ids change for series that arrived with the value written first
  and for series with an empty-key or unset-value attribute.
- The 16 to 32 bit dictionary index upgrade has no fixture: it needs more than
  65,535 distinct values, about 2.4 MB of files.
- The fixes of the examinations have not had a further independent examination.
- No authentication or TLS, as on the other listeners.

### How to run it

```sh
scripts/test.sh                       # format, lints and every test, in a Linux container
scripts/compare-doors.sh              # the live comparison: Collector, otelarrow to server B
scripts/compare-doors.sh --door-b otlp
scripts/compare-doors.sh --door-b otlp --plant   # self-test, must fail
cd crates/otap/tests/gen && go run .             # regenerate the fixtures (Go 1.26 or newer)
cd crates/otap/tests/gen && go run . -random ../corpus 36 101   # the random corpus: 36 streams per signal from seed 101
```

`crates/otap/tests/decode_reference.rs` reads the corpus when it is there;
`OTAPGEN_AVOID_KNOWN=1` leaves out the inputs that the minimal fixtures already
show. The last comparison over the corpus was 108 streams, 346 messages, 0
differ; 2 generated cases are left out because the reference implementation
itself fails on them. The tests of the stage are the decoder's unit tests, `fixtures.rs`,
`decode_hold.rs` and `decode_reference.rs` in `crates/otap`, and
`arrow_door.rs`, `arrow_door_rules.rs`, `arrow_door_order.rs` and
`arrow_door_hold.rs` in `crates/server`. The whole workspace at the final code:

1,936 tests passed and none failed, with 12 ignored, in 239 test binaries;
the format and lint checks were clean.

## Checkpoint 12: semantic-convention mapping

OpenTelemetry renames attribute keys and metric names from one release of its
semantic conventions to the next (`http.method` became `http.request.method`,
`db.client.connections.usage` became `db.client.connection.count`). Data is
stored as sent, so a store that holds both names answers a question about one
of them with half of the data. This checkpoint adds a table of the renames, in
a new crate `nwdb-semconv` with no dependencies, and uses it at read time: SQL
`attr()` and the metric routes find a name by the other names it has had. The
one place where the table changes what is written is the promotion of twelve
span columns at ingest. Nothing stored is rewritten, and values are never
translated.

The pass mark, as set before the work: old names are found by new ones and the
reverse, checked by a script against a running server image, in three groups
(HTTP, database, GenAI), with negative checks counted as much as positive ones:

- a request for a name that is stored as asked is answered byte for byte as
  with the table off;
- a metric sent under both names is not doubled;
- a bare `state` key is not matched by `db.client.connection.state`;
- `enduser.id` does not fill the user id;
- `http.server.duration` (milliseconds) is not found by
  `http.server.request.duration` (seconds);
- two earlier names of one name do not find each other.

Result: met. `scripts/semconv-check.sh` on the final tree ran 71 checks, each
once with the data in the memory buffer and once after the flush, 142 in all,
and all passed. The script sends hand-written OTLP JSON through a Collector
0.166.0 (the server takes OTLP over gRPC only) and reads the data back over
the HTTP API and with a real `psql`. Nine of its checks were shown able to
fail by breaking the expectation on purpose: six negative and three positive.

What was built:

- **The table** (`nwdb-semconv`, layer 0, `crates/semconv`). Two sorted static
  tables, one of attribute keys and one of metric names, generated from the
  semantic conventions at tag v1.46.0 and checked in. Functions give the names
  a name matches (`attr_names`, `metric_names`) and its current name
  (`current_attr`, `current_metric`).
- **The generator** (`crates/semconv/gen`, a small Go program with one
  dependency, a YAML parser), run by `scripts/gen-semconv.sh`.
- **Ingest.** The promoted span columns take their older names from the table.
- **SQL.** `attr()` knows the other names of a key. `attr_exact()`,
  `canonical_attr()` and `canonical_metric()` are new.
- **The metric routes** (series, query, exemplars) find a metric by another
  name when the name asked has no point in the range, take the other names of
  an `attr.` filter and of a `by` key, and take a `semconv` parameter.
- **One engine read**, `metric_has_point`, which answers "has a point in the
  range" for a stream from the buffer and from parts alike, reading only times
  and stopping at the first point in range.

### What "the same name" means

A rename is a directed pair, an old name and a new name. Each old name has one
new name and there is no cycle, so the pairs form a forest. The current name of
a name is the end of its chain. Names are not equal in the table: a name has a
list of names that a lookup of it matches, in an order, and the order matters
because a reader that takes the first name with a value takes the newest.

A rename is two-way or one-way.

- Two-way: a lookup of the old name matches the new name, and a lookup of the
  new name matches the old name.
- One-way: a lookup of the new name matches the old name, and a lookup of the
  old name does not match the new name.

Many renames go from a name that was specific (one database, one messaging
system, one side of a connection) to a generic name. Asking for the generic
name may read the old specific one. The reverse is wrong. So a rename is
one-way when its new name has two or more accepted old names, or when a line of
the overrides file says so. A line may also make such a rename two-way
(`db.name` to `db.namespace` holds for every database system).

The list of a name, as `attr_names` and `metric_names` return it, is: the name
itself; then its later names, reached through two-way renames only and stopping
at the first one-way rename, the current-most first; then all its earlier
names, through renames of either kind, nearest first, ties in byte order.
"Current" is the end of the chain through renames of either kind. Two old
names of one new name never list each other.

Examples from the table at v1.46.0:

- `http.method` and `http.request.method` find each other: a span that carries
  `http.method` is found by `attr(attrs, 'http.request.method')` and the
  reverse.
- `db.collection.name` reads `db.cassandra.table` and `db.mongodb.collection`
  (and `db.cosmosdb.container`), but `db.cassandra.table` does not read
  `db.collection.name`, and `db.cassandra.table` and `db.mongodb.collection` do
  not find each other. Likewise `db.cassandra.keyspace` does not read
  `db.namespace`, which would be the `db.namespace` of every database.
- `server.address` reads `net.host.name`, but `net.host.name` does not read
  `server.address`: on a client span `server.address` is the remote host.
- A chain: `faas.execution` was renamed `faas.invocation_id`, which was
  renamed `faas.invocation.id`. The list of `faas.invocation.id` is itself,
  `faas.invocation_id`, `faas.execution`; the list of `faas.execution` is
  itself, `faas.invocation.id`, `faas.invocation_id`.
- A metric: `db.client.connection.count` reads a stream stored as
  `db.client.connections.usage`, and the reverse.

### Where the table comes from

Two upstream sources, both at the tag the generated table names (`VERSION`,
v1.46.0 here):

- the telemetry schema file `schemas/<version>`: `rename_attributes` in the
  sections `all`, `spans`, `resources` and `metrics`, and `rename_metrics`,
  each with the version it is listed under;
- the registry under `model/`: whether a name is live or deprecated, its
  `renamed_to` and `note`, the type of an attribute, and the unit and
  instrument of a metric. The registry has two file formats (`groups` files
  and `definition/2` files); both are read.

Only what upstream marks as a plain rename can be in. Every other pair is left
out and listed in the generated file with its reason. At v1.46.0 the table has
157 attribute renames, of which 27 are one-way, and 60 metric renames, none of
them one-way: 285 attribute names and 116 metric names. Left out:

| Kind | Reason | Count | Meaning |
|---|---|---|---|
| attribute | `conditional` | 41 | the rename holds only for named metrics; so does every other rename of the same old name (bare words such as `state`) |
| attribute | `unconfirmed` | 14 | the registry deprecates the old name for another reason than a rename (moved, folded, split, no replacement) |
| attribute | `template` | 10 | the old or the new name is a `template[...]` attribute |
| attribute | `conflict` | 6 | the registry names a target that is not the schema's target nor a later name of it |
| attribute | `override` | 3 | removed by a line of the overrides file |
| attribute | `superseded` | 1 | a newer schema version renames the same old name again |
| | | 75 | |
| metric | `unit` | 31 | the registry does not give a unit for both names, or the units differ |
| metric | `override` | 9 | removed by a line of the overrides file |
| metric | `reused` | 3 | the old name is live in the registry at the tag |
| metric | `instrument` | 2 | the instruments differ or are not both given |
| metric | `unconfirmed` | 1 | as for attributes |
| | | 46 | |

The rules are applied in a fixed order and the first that applies names the
reason; the full wording of each is in the crate README. An attribute rename
whose registry types differ would be left out as `type`; none is at this tag.
After the rules every old name must have one target and there must be no
cycle, or the generator fails. It also fails on input it does not know: an
unknown kind of change, section or key in the schema file, a key it does not
know on an attribute or a metric in the registry, an unknown `file_format`, an
unknown shape of `deprecated`. The same tag and overrides give the same bytes.

`crates/semconv/overrides.txt` is hand-written, one decision with its reason
on each line. It has four kinds of line:

| Line | Meaning |
|---|---|
| `+ old new` | adds a rename after the rules (the old name must be in the registry); used where the registry note names exactly the target, and for the GenAI renames below |
| `- old new` | removes a rename the rules accepted |
| `> old new` | makes an accepted rename one-way |
| `= old new` | makes a rename two-way although its new name has two or more old names |

A line that changes nothing, or that names a rename that is not accepted, is
an error, so the file cannot go stale. An added line whose old name the
registry does not have is an error too: a mistyped name once created a rename
silently (finding 8 below).

**The GenAI repository.** At 1.46 the GenAI conventions moved to a repository
of their own. It publishes no machine-readable renames, so it is not an input
of the generator. Three renames made there are added by hand in the overrides
file, each quoting its changelog: one attribute
(`gen_ai.usage.cache_creation.input_tokens` to
`gen_ai.usage.cache_write.input_tokens`) and two metrics
(`gen_ai.client.operation.time_to_first_chunk` and
`gen_ai.client.operation.time_per_output_chunk`, to the same names with
`inference` for `operation`), whose units were compared by hand and are
written in the reason. The renames of `gen_ai.system`, `gen_ai.usage.prompt_tokens`
and `gen_ai.usage.completion_tokens` are `+` lines too, with the registry note
quoted, because the registry marks them as moved and not renamed.

### Where it is used

**Ingest.** Twelve span columns are promoted from attributes. Each names only
its current key in the code; its older names come from the table, in the
table's order. At this tag the lists are exactly the ones the decoder had by
hand before: the provider from `gen_ai.system`, and the input and output token
counts from `gen_ai.usage.prompt_tokens` and `gen_ai.usage.completion_tokens`.
A test pins every list by hand, so that a regenerated table that would change
what is written fails that test first. This is the only place where the table
affects what is stored. Stored parts are not rewritten, and a promoted column
is not filled afterwards for rows written before a name was in the list.
`enduser.id` is not a name of `user.id` and fills nothing.

**SQL.** `attr(json, key)` looks for the key asked first and exactly; only when
the object has no such key does it try the other names of the key from the
table. It applies to any JSON object it is given, including a log body that is
a map. `attr_exact(json, key)` is the exact lookup alone. `canonical_attr(text)`
and `canonical_metric(text)` give the current name of a key or a metric, or the
text itself when the table does not know it. Because several earlier names can
share one current name, `GROUP BY canonical_attr(key)` puts keys together
across a one-way rename, where `attr` would not find one by the other.

```sql
select attr(attrs, 'http.request.method') as method, count(*)
from spans group by 1;

select canonical_metric(name) as metric, count(*)
from metric_series group by 1;
```

**The metric routes** (`/api/v1/metrics/series`, `/query` and `/exemplars`).
The rule for which name is read:

- A name counts when it has at least one point in the range asked, whatever the
  `attr.` filters are, in a part or in the buffer alike. A stream that exists
  in a two-hour window of the range but has no point in the range does not
  count.
- The name asked is looked at first. If it counts, the reply is exactly the one
  without this rule, whatever it holds.
- If it does not count, its other names are looked at, in the order of its list.
  There are three outcomes. Exactly one counts: that name is read, with the
  other parameters applied. None counts: the reply is the answer of the name
  asked, its own empty answer or its 404. More than one counts: a 400 that
  names them, because an answer from one would leave the others out.
- A reply that came from another name says so. The query reply has `name` (the
  stored name that was read) and then `name_asked`; the series and exemplars
  replies end with `name` and `name_asked`. When the name read is the name
  asked, the reply is unchanged.
- `attr.<k>` and `by`: the key asked is looked for first, in the point
  attributes and then the resource attributes. Only when neither has it are
  its other names tried, each in the same order.
- Every read of one request is on one snapshot.
- `semconv=off` compares every name and key exactly. `semconv=bogus` is a 400.

```
GET /api/v1/metrics/query?name=db.client.connection.count&fn=last&by=db.system.name
200 {"name":"db.client.connections.usage","name_asked":"db.client.connection.count","kind":"sum",...}
```

### The independent examinations

Before any query code was written, an examination of the design found that it
would have given wrong answers: `enduser.id` equated with `user.id` and, at
ingest, written into the user id column for good; renames that hold only for
some metrics (`state`, `pool.name`) taken as general; names of one class all
made equal to each other; a renamed metric whose unit changed read as the same;
a metric sent under both names counted twice; a rename cycle upstream
(`system.cpu.time` to `cpu.time` at 1.31 and back at 1.34); and a pass mark
with no negative checks. The design was rewritten before the build.

Then three examinations were made on the built code: one of the table against
the upstream sources (every accepted rename, one by one), one of the code that
uses the table, and a second one of both after the fixes. In all, 18 findings
were fixed after the build (10 in the table and generator, 5 in the code that
uses it, 3 in the second examination), besides the design faults found before
it. Each finding in code has a test that failed before the fix.

**The table and the generator** (10 findings):

| Finding | Measured effect | What was done |
|---|---|---|
| A rename from a specific name to a generic one was followed in both directions | Asking `db.cassandra.keyspace` returned every database's `db.namespace`; asking `net.host.name` returned the remote host of client spans | Renames made one-way by rule (a new name with two or more old names) and by hand-written `>` lines |
| `v8js.memory.heap.limit`: upstream renamed it and reused the old name for another quantity | The old name was read as the same thing as the new one | Removed |
| Four messaging metrics that upstream unified two into one (`messaging.publish.duration` and `messaging.receive.duration`; `messaging.receive.messages` and `messaging.process.messages`) | Two different metrics read as one | Removed |
| `io.state`: a typo in the schema file at 1.31.0, corrected at 1.37.0 | A rename to a name for another platform | Removed |
| A hand-added rename whose value changed from text to a list (`enduser.role`) | Values of two types read as the same | Removed |
| The rule for conflicting sources depended on the order of the input where a name has two renames | Three different outcomes in 300 runs on such an input (not reachable at this tag) | Made deterministic |
| A metric's instrument was not compared | Two SDK metrics that went from an up-down counter to a counter were read as the same | Rule added (`instrument`) |
| A hand-added line with a mistyped name | It created a rename silently | Now an error |
| The page said the registry was read strictly | It was not | The generator and the page both made true |
| The page named one key whose values changed with the rename | There are several | All listed (see "What was cut") |

While these were fixed the generator was found to read only one of the
registry's two file formats: 71 of 266 files were not read. It reads both now,
and the accepted renames did not change by it. Also removed as doubtful: two
HTTP body sizes (from uncompressed to compressed) and four container limit and
request metrics (a split into a desired and a current value).

**The code that uses the table** (5 findings):

| Finding | Measured effect | What was done |
|---|---|---|
| One request read several states of the database | Under concurrent writes, 32 of 60 replies answered from one of two names that were stored together | One snapshot per request |
| A name with a stream in the two-hour window but no data in the range counted as stored | Requests that had a single answer were refused | A name counts only with a point in the range (see finding 1 of the second examination) |
| Pages of a listing read under another name could go on with another stream | A client that paged by the name asked could change stream between pages | The reply's stored name is what the client asks the next page by; documented and tested |
| The earlier names of a name were listed in byte order | The oldest of two earlier names won over the newer one | Listed nearest first |
| The current-name functions of SQL put several earlier names under one name | None: this is what a current name is | Kept; documented and pinned by a test |

**The second examination, after the fixes** (3 findings). It found no wrong
match. Its own program rebuilt every one of the 401 name lists from the
accepted renames and got the table. Its findings:

| Finding | Measured effect | What was done |
|---|---|---|
| A name asked that had a stream in the window but no point in the range gave an empty answer while the other name held the data of that range | The hours around a fleet's move to the new name gave an empty answer | The rule by points in range |
| The same request was answered while the data was in memory and refused after the flush | A part lists a series that has no point in the range, a buffer does not | The same rule, read by `metric_has_point` from buffer and parts alike |
| A chain that upstream lists twice (the oldest name to the middle one at an early version; later the oldest and the middle one both to the newest) was taken as two old names of one name | Both renames to the newest name were made one-way, so the middle name did not find the newest one, and the newest name listed the oldest name before the middle one. Four families: `kafka.offset`, `rpc.status_code`, `db.client.connection.limit`, the replication controller pod metrics | Kept as a chain: the direct rename of the oldest name to the newest says nothing new when the middle name reaches the newest, and is counted as implied. The newest name lists the middle name first |

### Measurements

The question was whether the table costs anything where it is not needed: at
ingest, and on reads that ask for a name as it is stored. The code of
checkpoint 11 and the code of this checkpoint (the commit before the last two
fixes, which change only the path taken when the name asked has no point in
range) were run on the same day, in turn, with `scripts/bench.sh --profile
small` (the server limited to 2 CPUs and 4 GB, on a laptop in Docker). Another
container was running on the machine during some of the runs; the pairs that
differed were run again. Three runs of each for spans, two for metrics.

| 10 million spans without text (`d2`) | Checkpoint 11 | Checkpoint 12 |
|---|---|---|
| Spans a second | 39,737 / 42,618 / 41,192 | 41,164 / 41,750 / 42,186 |
| Server CPU seconds per million spans | 5.00 / 4.53 / 4.84 | 4.36 / 5.16 / 4.81 |
| Server peak memory during the load, MiB | 1,022.8 / 1,126.2 / 1,136.3 | 1,196.9 / 1,196.2 / 1,150.8 |
| Bytes per span on disk | 43.1 | 43.1 |

| 14.4 million metric points (`m1`) | Checkpoint 11 | Checkpoint 12 |
|---|---|---|
| Server CPU seconds per million points | 1.56 / 1.70 | 1.66 / 1.69 |
| Server peak memory during the load, MiB | 630.1 / 628.3 | 633.5 / 622.3 |
| Stored bytes per point | 2.86 | 2.86 |
| Series page, median ms | 2.75 / 2.39 | 2.72 / 2.36 |
| `last`, median ms | 6.92 / 6.33 | 7.32 / 6.30 |
| `rate`, median ms | 7.61 / 6.81 | 8.10 / 6.69 |
| `quantile`, median ms | 1.50 / 1.33 | 1.57 / 1.31 |

Ingest CPU and throughput, bytes on disk and the medians of every query kind
of the query tool are inside the spread between runs of the same code. The
query tool asks only for names as they are stored, so these are the reads that
must not have changed.

One figure is not settled: the peak memory of the server during the load of
spans. Every run of this checkpoint is at or above the highest run of
checkpoint 11 (1,150.8 against 1,136.3 MiB at the closest, 8% apart on the
means). Nothing in the change holds memory at ingest (the table is static and
the promoted names are twelve short lists), the same load recorded 1,129.5 MiB
in a run of an earlier checkpoint, and the peak depends on when a flush meets a merge; but three
runs a side do not show that it is noise.

SQL `attr()`, on 500,006 spans in parts, timed by `psql` at the server, the
median of seven runs with the lowest and highest:

| Statement: `select count(*) from spans where attr(attrs, K) is not null` | Checkpoint 11, ms | Checkpoint 12, ms |
|---|---|---|
| `K` is a key every span has (`gen_ai.operation.name`) | 269.2 (255.8 to 278.5) | 256.3 (253.6 to 258.1) |
| `K` is a key no span has and the table knows (`http.request.method`) | 259.4 (255.6 to 262.1) | 257.7 (255.2 to 260.9) |
| `K` is a key no span has and the table does not know | 266.3 (259.2 to 271.0) | 254.6 (252.3 to 257.3) |

A miss on a key the table knows is the case that does more work now (a search
of the table and one more lookup in the parsed object for each other name). At
this size it does not show: the time is the scan and the parsing of the JSON.

Not measured: the metric routes when a filter or a group key is missing on a
series, or when the name asked has no point in range (up to three reads of
times and one more read of the answer). The query tool has no such requests.

### What was cut, and why

- Translation of values. A value stored under an old key stays as it was sent.
  These keys had their values changed by the rename: `db.system` to
  `db.system.name`; `messaging.system` to `messaging.system.name` (`aws_sqs`
  became `aws.sqs`, among others); `rpc.system` to `rpc.system.name`;
  `net.transport` to `network.transport` (`ip_tcp` became `tcp`);
  `system.network.state` to `network.connection.state` (`close` became
  `closed`); `gen_ai.system` to `gen_ai.provider.name` (several values; the
  GenAI repository also renamed a provider value later);
  `rpc.connect_rpc.error_code` to `rpc.status_code`; `messaging.operation` to
  `messaging.operation.type` (`publish` became `send`, `deliver` became
  `process`); `db.name` to `db.namespace` (for some systems the namespace
  components are joined with `|`). The names match; the values do not.
- Renames that are folds or splits.
- Renames that hold only for some metrics. So a `by=` on the new key does not
  group the old streams of, for example, `db.client.connections.usage` by
  state.
- Template attributes.
- Metric renames whose unit or instrument changed, or is not known upstream
  (31 and 2; the HTTP duration metrics and the JVM renames among them). Each
  can be added by hand with one `+` line once its meaning is checked.
- Adding together streams stored under two names. A fleet half way through a
  rename is read under one name at a time.
- A backfill of promoted columns in stored parts.
- Attribute filters for spans and logs over HTTP. There is none, so the table
  is reached through SQL there.
- A table for the metric list route. It lists names as stored and does not
  take `semconv` (it answers 400 "unknown parameter").
- Upstream's schema tooling. The rules it would apply are the ones read here
  from the same files.
- Following the GenAI repository automatically.

### Known limits at this checkpoint

- Around a rename, a range that holds points under both names is answered from
  the name asked only, never from both. A request whose name asked has no
  point in the range pays up to three small extra reads (the name asked and
  each of at most two other names, each reading times up to the first point
  in range), then one read of the answer. A name that is stored, `semconv=off`
  and a name the table does not know cost nothing extra.
- One-way pairs were decided by a rule (a new name with two or more old names)
  plus hand-written lines. A rename to a wider name that has a single earlier
  name and no line is followed both ways. The candidates that were looked at
  and left two-way: `http.url` to `url.full`, `http.scheme` to `url.scheme`,
  and the `net.*` to `network.*` moves.
- Old client instrumentation that set `net.host.name` to the local host would
  be read by `server.address`. None was found upstream.
- The table is fixed at one upstream tag. A newer tag needs a regeneration, the
  `VERSION` check in `crates/semconv/src/tests.rs` changed, and a look at what
  changed in the promoted names.
- Values are not translated (see above), so a filter on a value finds only the
  spelling that was stored.
- Stored parts and promoted columns are as they were written.
- A client that pages a series listing must ask for the next pages by the
  stored name that the first reply carries as `name`. If it keeps asking by the
  name asked, and that name was stored in between, page two reads that stream.
- The fixes of the second examination have not had a further independent
  examination.

### How to run it

```sh
scripts/gen-semconv.sh                       # regenerate crates/semconv/src/table.rs from the pinned tag
SEMCONV_VERSION=1.47.0 scripts/gen-semconv.sh   # a newer tag (see the limits above)
cd crates/semconv/gen && go test ./...       # the generator's own tests (Go)
scripts/semconv-check.sh                     # the end-to-end check against the server image
scripts/test.sh                              # format, lints and every test, in a Linux container
```

`scripts/gen-semconv.sh` makes a shallow clone of the public tag in a temporary
directory, runs the generator with `crates/semconv/overrides.txt`, and prints
how many pairs it read from each source and every rename it left out with its
reason. It needs `git` and `go`. `scripts/semconv-check.sh` builds the image,
starts the server and a Collector, sends the hand-written set, and prints one
line for each check, `ok: [state] ...` or `FAIL: [state] ...`; a wrong answer
does not stop the run, the exit status is non-zero if any check failed, and the
last line is `OK: N checks`. It removes its containers, network and volume on
exit.

By hand, with a server that holds a span stored with `http.method`:

```sh
psql -h 127.0.0.1 -p 4322 -U any -d nwdb \
  -c "select count(*) from spans where attr(attrs, 'http.request.method') = 'GET'"
curl 'http://127.0.0.1:4320/api/v1/metrics/query?name=db.client.connection.count&fn=last&semconv=off'
```

## Checkpoint 13: object-store backend

Until now the database was the files in one directory on one disk. This
checkpoint lets the same process keep its parts and its manifest in an object
store (a bucket on Azure Blob Storage, S3 or Google Cloud Storage), so that the
disk of the node can be small, or thrown away and replaced. One process still
owns the database; a flag chooses a disk or a bucket, and without the flag
nothing differs from checkpoint 12.

In bucket mode the bucket holds the manifest and a copy of every part, and the
node's disk holds the write-ahead log, a file with the node's id and the most
recent parts, up to a byte bound. Older parts are read from the bucket through
a memory cache. What it costs: data that was acknowledged but not yet flushed
exists only in the log on the node's disk, so losing that disk loses it; the
cloud clients add 7.0 MB to the binary; a start from an empty disk makes ten
requests for each span part. What it does not do: it does not put the log in
the bucket, it does not allow a second process on a bucket, and it was run only
against the Azure emulator. S3 and Google Cloud Storage are compiled and
untested, and real Azure has not been run.

The pass mark was set before the work: a server image and the Azurite
emulator; ingest; flush; stop; wipe the data volume; start on the bucket alone
with `--take-over`; every query answers as before; the bucket holds exactly the
manifest's parts. Two more conditions: local mode must be unchanged against
checkpoint 12, and bucket mode is measured by request counts, not by the
emulator's latency. The first condition is met, by `scripts/bucket-check.sh`
(233 checks). The second is met as far as the bench shows: ingest rate, bytes
per span, peak memory and the query medians are inside the spread between runs.
Bucket mode is measured by request counts for a start, a flush and each query,
on small parts only (see "Measurements").

What was built:

- **A new crate**, `nwdb-store` (`crates/store`). A blocking interface to a
  bucket (`Remote`), an implementation over the `object_store` library, the
  manifest's version files kept in a bucket, and the sources a part is read
  from when it lives in a bucket.
- **Readers read through a trait.** Every part reader (spans, logs, metrics,
  annotations, the piece store, the text index) takes its bytes from `ReadAt`
  in `nwdb-core`. A local file is one implementation and a part in a bucket is
  another.
- **Engine.** Start-up in bucket mode, the upload of a part, the claim of
  the bucket, the bounded local tier, the deletion of objects, in
  `crates/engine/src/bucket.rs` and the engine's start-up.
- **Server.** Five flags (`--object-store`, `--local-bytes`,
  `--store-cache-bytes`, `--take-over`, `--discard-local-log`), a
  `bucket_requests` object in `/api/v1/stats`, and `scripts/bucket-check.sh`.

### What is in the bucket and what is on the disk

In the bucket, under the prefix of the URL:

```
manifest/<20 digits>.json        one file per manifest version, never overwritten
parts/<20-digit part id>/<name>  every file of every part, as in local mode
```

On the disk of the node, in the data directory:

```
wal/        the write-ahead log (not in the bucket)
node-id     a random id that names this node (see "One writer")
parts/      copies of the most recent parts, at most --local-bytes of them
```

A data directory of local mode has a `manifest/` directory and no `node-id`;
a data directory of bucket mode is the other way round. The two are never
mixed (see the table of refusals below).

The manifest is the only list of what exists. A part is live when the newest
manifest version names it, and the manifest records the name and size of every
file of every part. Objects in `parts/` that the manifest does not name are
leftovers of a failed upload or of a deleted part, and a sweep at start-up
removes some of them (see "One writer").

### The write path

A request is acknowledged as before: appended to the log on the local disk and
acknowledged after the sync. Nothing about that changes, and that is why the log
stays local: a log in the bucket would be a write to the bucket for every group
commit. The cost is the one named above: what was acknowledged after the last
flush is only on the disk of the node. A flush is made every 30 seconds or
at 256 MiB by default.

A flush (or a merge) then goes as follows:

1. The part is built on the local disk, as before.
2. Every file of it is uploaded to `parts/<id>/<name>`, the files of a part in
   parallel. A file up to 16 MiB is one request; above that it is a multipart
   upload.
3. Only then is the manifest committed, naming the part. This is the one commit
   point: before it the part does not exist, after it the part is live.
4. The new part list is published to readers and the log is trimmed, as before.

The upload happens inside the flush, before the gate that publishes. The other
order (commit locally, upload behind) would make two commit points: the
manifest would name a part that the bucket does not hold yet, and a node lost
in between would take committed parts with it. If an upload or the commit fails
with an error that is not fatal, the local directory and the objects of that
attempt are removed and the flush is tried again. A fatal error from the commit
takes the path that existed already: the buffer stays, nothing is cleaned up,
and the flusher and the maintenance thread stop.

A slow or unreachable bucket delays the flush. The buffer then fills and ingest
pushes back on senders, as it does for a slow disk.

**A commit that uploads nothing.** A flush fails harmlessly while the bucket is
out of reach, because its upload fails first. A retention commit and the commit
that raises the reserved part ids upload nothing and would go straight to the
manifest's create. A create whose outcome cannot be learned is fatal (see the
next section), so an outage could have stopped the writer. Before such a commit
the engine reads the newest manifest version back from the bucket (one small
get). If that fails, the pass or the attempt fails with an ordinary error,
nothing is committed, and it is tried again later. One window remains: a bucket
that goes away between that read and the create. There the process still ends
with exit code 1, and the next start is refused until the bucket answers. No
acknowledged record is lost, because the records are in the log and are replayed
at the next start.

### How a commit is made safe in a bucket

On a disk the manifest relies on a directory lock and on a hard link that fails
if the name exists. A bucket has neither. What a bucket offers is a conditional
put: "create this object only if it does not exist". Two writers that both try
to create version 17 cannot both win. A conditional put alone is not enough,
for three reasons:

- The answer can be lost. A put can take effect and the reply can fail. If that
  were read as "not written", the writer would try version 17 again and find
  its own file.
- A number can come back. Pruning removes old version files, which frees their
  numbers. A writer that stalled (a long pause of the process, a partition) and
  then tries to create an old number would succeed, though newer versions exist.
- A lost race is not an ordinary conflict. The engine retries a conflict, and a
  retry here would write over what another writer decided.

So the commit follows three rules, and a violation of any of them is a fatal
error, never a conflict (`crates/store/src/bucket.rs`):

1. **Create, then read back.** `create` is a conditional put. On "exists", or
   on any error, the version is read back. Our own bytes: it worked. Other
   bytes: another writer made this version, which is fatal. Nothing there: put
   again with the same bytes, at most five times, and then fatal, because the
   outcome is unknown.
2. **List after every create.** After a create, `manifest/` is listed. A version
   above ours means another writer is ahead, which is fatal. This is what stops
   the stalled writer: its put may succeed on a freed number, but a freed number
   means a newer version exists, and the listing shows it. It assumes that a
   list made right after a create sees the created object, which holds for
   Azure, S3 and Google Cloud Storage; the conformance set checks it.
3. **Pruning is not part of the commit.** The owner calls `Manifest::prune`,
   which removes only versions older than the newest `keep_versions` of its own
   handle. The newest version is never removed. The maintenance pass calls it.
   Prune does not hold the manifest's writer lock across requests (the first
   version did, and a slow bucket then stopped commits).

### One writer

Only one process may write a bucket. This is enforced, not assumed, with these
parts:

- **A node id.** A random id kept in `node-id` in the data directory. It is
  written after the first claim succeeded.
- **A claim at every start.** The first commit of every start sets the
  manifest's `writer` to `<node id>:<a value of this start>` and raises the
  next part id by 2^20 above everything seen (the highest local part id and the
  committed value). The gap keeps the part ids of two lifetimes apart, so an
  older process that still runs cannot write an object that a newer one uses.
  A failed claim refuses the start.
- **The older writer stops.** It learns of the newer one at its next commit,
  which fails with a fatal error. The process ends with exit code 1 and its last
  line says `another writer owns the bucket`. Until then it goes on serving
  reads (see the limits).
- **The sweep is bounded.** At start, after replay, the objects in `parts/` that
  the manifest does not name are deleted, but only those with a part id below
  this start's own claim. The ids of a newer writer are all above the claim, so
  a sweep cannot delete what a newer writer committed. A failed delete is
  reported and does not stop the start.
- **The id gap is watched.** A writer that cannot reach the bucket reserves new
  part ids at every failed flush, about once a second. At that rate the gap of
  2^20 would last about 7 hours, and then ids would collide with a newer
  writer's. So before a process reserves more than half of the gap above the
  newest id it committed, one commit raises the committed id over the reserved
  ones. That commit uploads nothing, so the bucket is read first (see "A commit
  that uploads nothing"). A writer that has been fenced learns it at that commit
  and stops.
- **A node id belongs to one bucket.** It is deleted with the local state it
  belongs to. Without this, a node that wrote bucket B, was moved to bucket A,
  acknowledged records there and was pointed at B again would count as the
  writer of B and replay A's records into B. A copied bucket (two buckets whose
  manifests name the same writer) is not covered, because the node id cannot
  tell them apart.

Every start refuses what it cannot be sure of, before anything on the disk or
in the bucket changes. The log is never opened before the refusals that protect
it, because opening it deletes files.

| What the start finds | What happens | How to go on |
|---|---|---|
| A data directory with a `manifest/` (local mode), started with a bucket | Refused: the sweep would delete every part the bucket does not name | Use another data directory, or leave the bucket flag out. No flag lifts it |
| A bucket with no manifest, and a data directory with a node id, log records or parts | Refused: a wrong URL would make a used database a new empty one | Correct the URL. No flag lifts it |
| A bucket with parts and no manifest | Refused: the manifest is lost, and the sweep would delete every part | Restore the manifest. No flag lifts it |
| A bucket manifest that names no writer | Refused: it was not made in bucket mode | No flag lifts it |
| An empty disk (no node id, no log, no parts) and a manifest that names a writer | Refused. Taking the bucket stops that writer at its next commit and loses what it acknowledged after its last flush | `--take-over`. Meant for deployments whose disk is disposable |
| A node id that is not the manifest's writer, or no node id with a log or parts | Refused. The node was replaced and its log is not in the bucket | `--discard-local-log`, on the command line only. It deletes `wal/`, `parts/` and `node-id`, and the records of this node after its last flush are lost |
| A data directory with a `node-id`, started without `--object-store` | Refused: local mode would create a manifest next to a log that the bucket is waiting for | Pass `--object-store` |
| A named part with a file missing or of another size | Refused, naming the part and the file, before any part is opened and before the claim | Restore the object. No flag lifts it |

`--local-bytes`, `--store-cache-bytes`, `--take-over` and `--discard-local-log`
without `--object-store` are usage errors (exit code 2). `--discard-local-log`
is read from the command line only. An environment variable of that name is not
read, so a template that sets variables cannot discard a log by accident.

Two crashes leave a state that the next start reads as a take-over: one between
the first claim and the write of the node id, and one between a discard and the
claim. Each needs `--take-over`. The refusal says so when the manifest has no
parts and its log position is 0, which is what a first start that stopped there
looks like.

### The read path

**The seam.** A part reader asks a `ReadAt` for the size of a file and for
exact byte ranges. Four calls matter: `size`, `read_exact_at` (the ordinary
read), `read_once` (for bytes the caller keeps, such as a footer or a whole
index) and `prefetch` (the ranges about to be read). A fifth call, `is_remote()`, is false
for a local file. Readers announce pages, call `prefetch` and choose a row
selection that skips pages only when it is true. So for a local file the read
path of `read_sorted` and `group_reader` is the code of checkpoint 12 again, and
`read_once` and `prefetch` do nothing special. For a file in a bucket:

- **Sizes come from the manifest.** No request ever asks the bucket for a size,
  and no request is a suffix range ("the last N bytes"). The Azure emulator
  answers a suffix range wrongly, and the database knows every size anyway.
- **Exact reads at open.** The footer and the indexes a reader keeps are
  fetched with `read_once`: exactly the range, nothing cached. This gives the
  counts under Measurements: 10 ranged requests to open a span part or a log
  part, 6 for a metric part and 2 for an annotation part.
- **The block cache.** An ordinary read goes through one memory cache shared by
  all parts, in blocks of 256 KiB, bounded in bytes (256 MiB by default,
  `--store-cache-bytes`), least recently used out first. The missing blocks of
  one read come in one request. Two threads that miss the same block may both
  fetch it; the bytes are the same.
- **One request per row group.** Before a row group is read, the reader
  announces the pages its row selection needs, and `prefetch` fetches the
  missing blocks of all of them in one `get_ranges` call. The text index checks
  a checksum on first use, which was one request for every 64 KiB; it is now
  3 requests for a 9 MiB segment (see the examinations).
- **A failure to reach the bucket** is an I/O error for that query only. The
  part is not marked damaged, the engine is not fatal, and the same query works
  when the bucket does. Only the store's own "not found" answer means that an
  object is missing, and an answer of the wrong length is damage, as a missing
  or short local file is. Every other error from the store (a timeout, a
  connection error, a connection cut off in the middle of an answer) is a
  failure to reach it. A cut-off body has the same I/O kind as a file that ends
  early, and an earlier version reported it as damage; a test now covers it.
- **A lost object is damage wherever it is first met.** Every open-time read of
  every reader goes through `Error::read_failed(name, e)` in `nwdb-core`: an
  error marked unavailable is an I/O error, an early end of file is "corrupt"
  and names the file, and anything else is an I/O error. A part's files are
  opened once each and held (`crates/segment/src/held.rs`).

**The local tier.** `--local-bytes` (20 GiB by default) bounds the bytes of
committed parts kept on the disk. A maintenance pass that finds more evicts whole
parts, the oldest window first (ties by part id), until the bound holds. The
directory is renamed to `<id>.tmp` first, so a crash leaves a name the start-up
sweep removes. Reads in flight finish, never fail and never see other bytes;
later reads go to the bucket. A part is evicted only after the commit that names
it has been published. A part never comes back to the disk.

**What is not merged any more.** A merge plan is not run when its window has a
part that is off the disk: its inputs would cross the network twice, once to
check and once to merge. Late data for an old window stays in the small parts it
arrived in. Eviction runs before the merges of a pass, so merges are chosen among
what is on the disk.

**Opening is not lazy.** Every live part is opened at start-up, as before. From
an empty disk that costs the requests under Measurements, up to 16 parts at a
time.

### Deletes

When a merge or retention removes a part, the commit that does it comes first.
Then the part's sources are marked doomed. When the last reader that can read
the part lets go (the last snapshot, or a SQL portal until its deadline), the
part id goes on a queue. A drop does no I/O and the queue's lock is a leaf. The
maintenance pass drains the queue and deletes the objects; a delete that fails
is queued again for a later pass. The objects of released parts are deleted in batches (the start-up sweep
deletes the same way), and the stop flag is looked at between batches. A clean
shutdown tries once, and starts no new call after 5 seconds
(`SHUTDOWN_DELETE_BUDGET`). What is left after a crash, or while a snapshot is
held at exit, is found by the sweep of the next start. The first version waited
for one call per removed part, each with its own retries: with 8 calls delayed
500 ms each, a stop took 4.0 s in a failing test.

So a snapshot taken before a merge reads the removed part to the end, evicted or
not, and its objects go only after the snapshot is dropped and a pass has run.

### The independent examinations

Three examinations by independent agents were made.

**Of the design, before any code.** It found six faults that would lose data or
wipe a database, all in fencing and start-up, and eleven lesser items. All were
taken into the design before the build, except two that were cut (see "What was
cut"). The six:

1. A fenced commit was retried, never fatal.
2. Pruning reopened version numbers for a stalled writer.
3. The start-up sweep could delete the committed parts of a newer writer.
4. The part ids of two writers collided, and a plain put overwrote.
5. The log was opened, and files deleted, before the refusal that protects them.
6. A directory of local mode started on a bucket, or a wrong URL with a used
   directory, was swept.

**Of the built code** (the first five commits, read-only: it could add failing
tests but could not change code). It found no interleaving that breaks the fence.
Of the must-fix items of the first examination, all but one were confirmed
closed in the code. It re-did by hand three of the claims of the form "we removed
the rule and a test failed", and all three were true. Its findings, fixed in three
commits after it (7, 8 and 10), all landed:

| Finding | What was done |
|---|---|
| A decision made while the design was settled was wrong: it cut the database id, and a node id was not tied to a bucket. A node that had written two buckets replayed one's records into the other. A failing test proved it | The node id is discarded with the local state it belongs to |
| The gap of 2^20 part ids did not bound a writer cut off from the bucket: a failed flush reserves ids about once a second, so the gap would be crossed in about 7 hours | One commit raises the committed id before more than half the gap is reserved |
| A lost or short object read as "try again", never as damage | Reported as damage at every open-time read (commit 10); a failure to reach the bucket stays an I/O error. The third examination found this over-corrected (below) |
| Local mode adopted a data directory of bucket mode. A failing test proved it | Refused (see the table of refusals) |
| Prune held the manifest's writer lock across requests | It does not |
| Local reads paid for remote bookkeeping | Readers do the bookkeeping for a remote source only (finished in commit 10: for a local file the read path is the code of checkpoint 12) |
| The text index's first-use checksum was one request per 64 KiB: 141 requests for a 9 MiB segment | Three requests |
| A scattered row selection read every page of a column instead of the pages announced (found while settling an open question of the examination) | Only the announced pages are read |
| The discard of the local log ran before later refusals | It runs after every check that can refuse |
| A confusing message | Reworded |
| A test that could not fail on half its name | Made able to fail |

**Of the whole, a third time** (commits 6 to 10: remote reads, eviction, deletes,
the fixes of the examination before it, the server flags and the script;
read-only, it could add failing tests). What held:

- No path was found that deletes an object the current manifest names. A part is
  marked for deletion only after the commit that removed it succeeded, every
  holder of a part's bytes holds its sources, and ids are never reused.
- Eviction and merges run on one thread in one pass, and only published parts
  are evicted.
- A replaced node opens all its parts from the bucket, so the discard of its
  local state invalidates nothing.
- The id gap holds. After a writer's last successful commit with next id C, its
  ids stay below C + 2^19 plus one reservation, and a newer writer's claim starts
  at C + 2^20 or above. An overlap would need a single reservation of more than
  524,288 ids.
- Option parsing, what is printed at start, and the exit on a fatal error found
  by the maintenance thread.
- The fixes of the examination before it are closed, except one that was
  over-corrected (first row below).
- A mutation check. With the mark-for-deletion call removed and the merge filter
  always passing, 6 of the 18 tests of `crates/engine/tests/bucket_read.rs`
  failed. With eviction made a no-op, 8 failed.

Its findings, all fixed or written down, in one commit (commit 11):

| Finding | What was done |
|---|---|
| A connection that dropped in the middle of a response was reported as a damaged part. The fix for "a lost object is damage" looked at the kind of the I/O error inside the store's error, and a body cut off has the same kind as a file that ends early. A start from the bucket would have been refused over a healthy part. A failing test proved it | Only the store's own "not found" answer means the object is not there. An answer of the wrong length is damage. Every other error from the store is a failure to reach it |
| A stop waited for one delete call per removed part, each with its own retries. A failing test proved it (8 calls delayed 500 ms each: 4.0 s) | Objects of released parts are deleted in batches, the stop flag is looked at between batches, and the drain at a stop starts no new call after 5 seconds. What is left is found by the next start |
| An outage could stop the writer. A retention commit and the raise of the part id upload nothing, went straight to the manifest's create, and a create whose outcome cannot be learned is fatal. A failing test proved it | Before a commit that uploads nothing, the engine reads the newest manifest version back from the bucket. If that fails, the pass or the attempt fails and is tried again later, and nothing is committed. The window between that read and the create remains (see "Known limits") |
| A failed eviction left `<id>.tmp` on the disk, counted nowhere | The next pass removes `.tmp` directories of live part ids |
| Opening the parts went on after one had failed | It stops handing out parts |
| A doc comment said nothing reads `discard_local_log` from the environment, but the crash-test tool does | The comment is true now: the server never does |
| The end-to-end script did not check the HTTP status of 10 of its 17 recorded answers, compared only bucket-mode servers with each other, and never ran a merge or retention against the emulator | Every status is checked; a local-mode server gets the same input and its 25 answers must equal the bucket-mode server's; a new phase runs a server with compaction and retention on until parts were merged, expired and their objects deleted, after which the bucket holds exactly what the manifest names |

Three of these findings (the dropped body, the shutdown time and the outage that
stops the writer) were proven by a failing test before they were fixed. The tests
are in the tree: `crates/store/tests/dropped_body.rs` and
`crates/engine/tests/bucket_outage.rs` (7 tests).

**What has not been examined.** The fixes of this third examination (commit 11)
have had no further independent examination. Their checks are their own tests,
the three proof tests above, and the runs of the script and of the test suite.

Two of the findings of the second examination (the node id and a data directory of
bucket mode taken by local mode) were proven by a failing test before they were
fixed.

### Measurements

Request counts, on an in-process bucket. They count calls and do not depend on
the provider:

| Step | Requests |
|---|---|
| Open one part from the bucket | 10 ranged requests for a span part, 10 for a log part, 6 for a metric part, 2 for an annotation part; nothing goes into the block cache |
| Start from an empty disk with N span parts | 10 ranged reads per part, 1 get (the manifest), 4 lists, 1 conditional put (the claim), 0 puts, 0 deletes |
| A trace by id on a part that left the disk | 2 ranged requests (9,857 bytes) the first time, none the second |

For the second row, N = 2, 8 and 16 gave 20, 80 and 160 ranged reads exactly, and
a test asserts it. In the store crate's own test, on a larger part, the same
lookup was one batched request of 3 ranges and 2 MiB, then none.

The cost of the cloud clients, in a cold release build on the development
machine (one run's figures):

| | Without the clients | With them | Change |
|---|---|---|---|
| Release binary, bytes | 122,253,960 | 129,284,272 | +7.0 MB, +5.7% |
| Cold build, seconds | 180 | 201 | +12% |
| Crates | 381 | 416 | +35 |

The runtime image also gains CA certificates: without them the Azure client does
not start.

End to end, `scripts/bucket-check.sh` against the Azurite emulator, version
3.38.0, ends with `OK: 233 checks` (0 failed) on the final tree. 25
queries (17 over HTTP and 8 in SQL) answer exactly the same after a take-over
from an empty disk, after a second take-over, after a restart, after every part
has left the disk, and after the replaced node returns. A server in local mode
that gets the same input gives the same 25 answers. The script also checks that
the bucket holds exactly what the manifest names, that a second server without
`--take-over` changes nothing, that of two writers the older one stops by
itself, and that the HTTP status of every recorded answer is right. A last phase
runs a server with compaction and retention on (`--compaction-quiet 20s`,
`--retention 1h`) on a bucket prefix of its own until parts were merged, parts
were removed by retention and their objects were deleted. Three fresh traces
answer as recorded, the expired trace is a 404, and the bucket equals the newest
manifest while the server runs and after a clean stop.

Other checks on the final tree: `scripts/semconv-check.sh` ran 142 checks with 0
failed, and `scripts/e2e.sh` passed. The server also builds without the cloud
feature (`cargo build -p nightswatchdb --no-default-features`), and its tests
pass (40 unit tests and the 4 of `tests/bucket_mode.rs`, one of which checks
that an `az://` URL is refused with a message naming the feature). No CI job
runs that build.

The whole workspace on the final tree, `scripts/test.sh`: 2,140 tests passed, 0
failed and 12 were ignored, in 265 test binaries, with the formatter and the
lints clean.

Two memory-measuring tests of the SQL crate from checkpoint 10 proved unstable
under load while this checkpoint was built: each reads the process-wide
allocator while about 300 other tests of the same binary run. Both were made
steadier (one judges the middle of three rounds, the other takes the least of up
to sixteen attempts). Neither is in code this checkpoint changed. One retention
timing test failed once in a run under heavy load and passed in every other run.

Measured by experiment before the build: on Azurite, create-if-absent held in a
16-way race over 50 rounds (exactly one winner each round). It answers 409 where
Azure may answer 412, and it answers a suffix range wrongly (the whole blob),
which is one reason no request uses one.

**Local mode against checkpoint 12.** The same method as the table of checkpoint
12: `scripts/bench.sh --dataset d2 --profile small`, three runs of each tree,
alternating, each run on an image built from its own tree. The three values are
the three runs.

| | Checkpoint 12 | Checkpoint 13 |
|---|---|---|
| Spans per second | 41,358 / 41,185 / 41,194 | 41,047 / 41,220 / 41,203 |
| Server CPU seconds per million spans | 5.31 / 5.21 / 5.16 | 4.91 / 4.88 / 4.87 |
| Bytes per span | 43.1 | 43.1 |
| Server peak memory during load, MiB | 1,146.0 / 1,138.8 / 1,148.0 | 1,158.0 / 1,147.7 / 1,134.3 |
| Clean restart, ms | 138.5 / 136.6 / 130.7 | 132.5 / 143.2 / 133.3 |
| Crash restart, ms | 136.7 / 142.0 / 140.6 | 146.7 / 133.5 / 140.5 |
| Open a trace, median ms | 0.677 / 0.774 / 0.721 | 0.737 / 0.664 / 0.709 |
| Newest 50 traces, median ms | 0.698 / 0.708 / 0.702 | 0.705 / 0.706 / 0.696 |
| Token sums over the range, median ms | 310.9 / 298.6 / 295.9 | 307.1 / 297.9 / 297.9 |
| Text search for a word, median ms | 0.211 / 0.214 / 0.215 | 0.219 / 0.231 / 0.211 |
| Text search with "not", median ms | 3.188 / 3.087 / 3.090 | 3.207 / 3.184 / 3.143 |
| List by annotation value, median ms | 240.7 / 243.6 / 240.6 | 235.6 / 236.7 / 234.7 |

Of the 25 timed queries and the rows above, two differ by more than the spread
between runs of one tree, both lower at this checkpoint: the CPU per million
spans (6.5% lower) and the list by annotation value (2.5% lower). Why was not
looked into, so neither is claimed as a gain. Every other row is inside the
spread. The peak memory during load, which checkpoint 12 left unsettled at +8%,
is the same in both trees here. The load of the machine at the start of the six
runs was between 2.8 and 3.8.

**Bucket mode, by requests.** Counted as the difference of `bucket_requests`
in `/api/v1/stats` before and after a step, against the emulator, with
compaction off. The counts do not depend on the provider; no time is given.

| Step | Requests | Bytes up |
|---|---|---|
| A flush that writes one span part (7 files) | 7 puts and 1 conditional put (the manifest) | 14,210, then 460 more at each later flush |
| A flush that writes a span part, a log part and a metric part (16 files) | 16 puts and 1 conditional put | 33,419, then 1,285 more at each later flush |
| 60 seconds with no ingest and no query | 6 lists, nothing else | 0 |

Each was done three times with equal counts. A flush is one put for each file of
each part and one conditional put, whatever the size of the batch, until a file
passes 16 MiB and becomes a multipart upload. The bytes grow from flush to
flush, which fits a manifest that names one more part each time (not checked
further). An idle server lists `manifest/` once in each maintenance pass, every
10 seconds: 6 lists a minute, 8,640 a day. The window of each flush also held 6
lists. They include the list the commit makes after its create and the lists of
the passes that fell into the window, and these were not told apart.

Queries with every part off the local disk (`--local-bytes 1`), on a server with
one span part, one log part and one metric part. Each query was run first on a
server started for it, so its block cache was empty, and then a second time.
"Requests" are gets and ranged gets together.

| Query | Requests, first run | Bytes down | Requests, second run |
|---|---|---|---|
| A trace by id | 2 | 9,625 | 0 |
| The trace list, with or without a service filter | 1 | 3,271 | 0 |
| A trace that does not exist | 0 | 0 | 0 |
| Text search for a word | 4 | 10,036 | 0 |
| Text search for a phrase | 5 | 10,132 | 0 |
| Text search for a word nobody wrote | 2 | 438 | 0 |
| The log list | 2 | 5,690 | 0 |
| Log text search for a word | 5 | 6,056 | 0 |
| Metric names | 0 | 0 | 0 |
| Metric series | 2 | 5,341 | 0 |
| A metric query | 3 | 10,787 | 0 |
| SQL over spans | 1 | 9,529 | 0 |
| SQL over traces | 1 | 3,271 | 0 |
| SQL over logs | 1 | 5,630 | 0 |
| SQL over metric points | 3 | 10,787 | 0 |

No query made a request the second time: the block cache held what it needed.
These parts are tiny (a few spans), so the table shows how many requests a query
makes for each part it must read, not what a query over a large store costs. That
grows with the parts and row groups a query touches, and it was not measured on
a large data set.

Not measured:

- Bucket mode on a large data set: the ingest rate with uploads, and queries
  over many parts that left the disk.
- Anything against a real provider. The emulator's latency is not a provider's
  and is not a figure to quote.

### What was cut, and why

- **The write-ahead log in the bucket.** It would be a write to the bucket for
  every group commit.
- **More than one process on a bucket, and readers on other nodes.** One writer
  is enforced; a second is stopped.
- **Bringing parts back to the local disk once they left it.** A part that left
  is read from the bucket from then on.
- **Merging a window that has a part off the disk.** Late data for an old window
  stays small.
- **Lazy opening.** Every live part is opened at start-up, as before: 10
  requests for each span part from an empty disk, and the memory for every
  footer and index as before.
- **A replaced node returning without a flag after a clean stop.** It would need
  a marker "flushed through this position". It was cut; the flag is needed.
- **A database id.** The node id's lifetime does the job, except for a copied
  bucket. This cut was wrong, as the second examination showed (see above): the node
  id is now tied to the local state, and a copied bucket stays uncovered.
- **Storage classes, lifecycle rules and encryption settings.**
- **Testing S3 and Google Cloud Storage.** Only the in-memory store, a
  directory and the Azure emulator were run. S3 and GCS compile and are
  untested. No free, maintained S3 emulator was found that could be trusted for
  conditional puts. Real Azure is the next step.

### Known limits at this checkpoint

- A second writer is noticed only at the older writer's next commit. Until
  then the older one serves reads, and they can fail on objects the newer one
  deleted.
- The local bound is soft. Eviction runs on the maintenance thread, and a long
  merge delays it.
- A slow or unreachable bucket delays the flush. The buffer fills and ingest
  pushes back.
- An outage can still end the process. A commit that uploads nothing reads the
  bucket first and fails harmlessly if it cannot. If the bucket goes away
  between that read and the create, the outcome is unknown, the error is fatal
  and the process exits with code 1. It starts again when the bucket answers.
  No acknowledged record is lost.
- The log is on the local disk only. Losing the disk loses what was
  acknowledged after the last flush.
- A crash between a first claim and the write of the node id, and one between a
  discard and the claim, make the next start a take-over (it needs
  `--take-over`).
- A copied bucket is not covered by the node id.
- `file://` stores do not sync and are for tests.
- Azurite caps a blob at 2 GiB. A merge output above that fails on the emulator
  only.
- Deletes wait for the longest reader of a part, for example a SQL portal until
  its deadline.
- A start from an empty disk costs requests in proportion to the number of
  parts.
- A part evicted in the middle of a read. A read looks once, at its start,
  whether its source is remote. A read that began while the part was local and
  loses it half way fetches the rest one page at a time (about one request per
  MiB of the projected row group at worst), and a failure to reach the bucket
  inside that one read is reported as damage. Only reads in flight at the moment
  of an eviction are affected, and the bytes are right.
- The local copy of a part is trusted by its sizes. A local copy damaged after
  the upload is not replaced by the good copy in the bucket. A start removes a
  local directory that lacks a file or has one of another size and reads that
  part from the bucket, so removing a part's directory on a stopped node has the
  same effect.
- Prefetched blocks can be pushed out of the block cache before they are read (a
  small cache, many readers), and the bytes are then fetched twice.
  `--store-cache-bytes 0` is accepted and means no caching.
- One delete call can still take as long as its own deadline when the bucket is
  down.
- An idle server in bucket mode lists `manifest/` in every maintenance pass: 6
  list requests a minute, 8,640 a day, with nothing to do.
- Bucket mode was not measured on a large data set.
- The build without the cloud feature was built and tested once by hand. No CI
  job runs it.
- Only the Azure emulator has been run. S3 and Google Cloud Storage compile and
  are untested; real Azure has not been run.
- The fixes of the third examination (commit 11) have had no further independent
  examination.

### How to run it

```sh
scripts/bucket-check.sh                  # the end-to-end check against the Azurite emulator
scripts/test.sh                          # format, lints and every test, in a Linux container
```

The flags (each also has an environment variable, except the last):

| Flag | Meaning |
|---|---|
| `--object-store URL` | `az://container/prefix`, `s3://bucket/prefix`, `gs://bucket/prefix`, or `file:///dir` and `memory://` for tests. The container or bucket must exist: the server does not create it |
| `--local-bytes N` | the most bytes of parts kept on the disk, default 21474836480 (20 GiB) |
| `--store-cache-bytes N` | memory for blocks read from the bucket, default 268435456 (256 MiB) |
| `--take-over` | let a node with an empty disk take a bucket another writer owns |
| `--discard-local-log` | let a replaced node delete its log and its parts and take the bucket back; command line only |

Credentials are the provider's own environment variables. For Azure:

- `AZURE_STORAGE_ACCOUNT_NAME`, and one of `AZURE_STORAGE_ACCOUNT_KEY`,
  `AZURE_STORAGE_SAS_TOKEN`, `AZURE_STORAGE_TOKEN` (a bearer token), or
  `AZURE_STORAGE_CLIENT_ID` with `AZURE_STORAGE_CLIENT_SECRET` and
  `AZURE_STORAGE_TENANT_ID`. With none of them the client tries a managed
  identity, a workload identity and the Azure CLI, in that order.
- `AZURE_STORAGE_ENDPOINT` for a private endpoint or an emulator, and
  `AZURE_ALLOW_HTTP=true` for an endpoint that is not HTTPS.
- `AZURE_STORAGE_USE_EMULATOR=true` selects the emulator's built-in development
  account and plain HTTP. The emulator's address is `http://127.0.0.1:10000`
  unless `AZURITE_BLOB_STORAGE_URL` says otherwise.

AWS uses `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`,
`AWS_ENDPOINT` and `AWS_ALLOW_HTTP`; Google Cloud Storage uses
`GOOGLE_SERVICE_ACCOUNT` and the like. Only variables that start `AZURE_`,
`AWS_` or `GOOGLE_` are passed to the client.

`scripts/bucket-check.sh` pulls the Azurite image, builds the server image,
starts a Collector to forward hand-written OTLP JSON, creates the storage
container (neither the emulator nor the database does), and prints one line for
each check, `ok:` or `FAIL:`. It ends with `OK: N checks` and removes its
containers, network and volumes on exit. It needs Docker and `python3`.

The server's test binaries now link the cloud clients. With 7 parallel jobs and
10 GB of memory the linker was killed for memory once, while an image build ran
beside it. 5 CPUs with 9 GB, and 6 with 10 GB, alone, were fine.

To try bucket mode by hand against the emulator, with no key in any file: start
Azurite (`azurite-blob --blobHost 0.0.0.0`, or its container image) and create a
container in it with any Azure client that supports the emulator's development
storage. The script does it with a small helper that reads the emulator's
development key out of the emulator image when it runs, and keeps it in a shell
variable only. The server itself needs no key: with `AZURE_STORAGE_USE_EMULATOR=true`
it uses the emulator's built-in account.

```sh
docker run -d --name nwdb \
  -e NWDB_NO_AUTH=1 \
  -e AZURE_STORAGE_USE_EMULATOR=true \
  -e AZURITE_BLOB_STORAGE_URL=http://<emulator host>:10000 \
  -v nwdb-data:/var/lib/nightswatchdb \
  -p 127.0.0.1:4317:4317 -p 127.0.0.1:4320:4320 -p 127.0.0.1:4322:4322 \
  nightswatchdb --object-store az://<container>/nwdb
curl http://127.0.0.1:4320/api/v1/stats     # the object "bucket_requests" counts the calls
```

At start one line names the bucket (scheme, container and prefix only; a query
string or user info in the URL is never printed) and the two bounds. To see
the disk become small, add `--local-bytes 1`: the parts leave the disk, the
answers do not change, and `bucket_requests` shows ranged reads.

## Checkpoint 14: entity graph

A trace shows one request from the inside. This checkpoint answers a question
across traces: which services, hosts, databases, queues, models, agents and
tools exist in a time range, and who calls whom. Two read routes,
`GET /api/v1/graph` and `GET /api/v1/entities`, return the entities seen in a
range and the edges between them. An edge has a count, the errors, the sum and
the greatest of the durations, and up to three example trace ids. With `root`,
`depth` and `direction` the graph route walks outward from one entity.

Nothing is stored for it. The part format did not change, so every existing
data directory and bucket is read as before, and no data needs converting. The
answer is derived at read time from the spans already stored.

The pass mark was set before the work: the answer for a recorded run of the
load generator's topology profile must equal the generator's own account of
what it sent (every caller and callee with count, errors, duration sum and
greatest; agent, tool and model use; resources; nothing beside them), with the
data in parts and in the buffer, after flushes, and after a merge. Result:
met (see "Checked against the truth file").

What was built:

- **Whole traces in the engine.** `Snapshot::whole_traces` hands out every
  whole trace of a range, with one copy of each span, as Arrow rows. It knows
  nothing about OTLP.
- **The graph in the OTLP crate.** `nwdb_otlp::graph` is a pure function: one
  whole trace goes in, entities and edges go into an accumulator.
- **The server joins them.** The two routes, one flag (`--graph-max-spans`,
  default 20,000,000) and six counters in `/api/v1/stats`. No new dependency
  between crates.
- **The load generator.** `tracegen --topology` is a fixed, seeded world of
  eight services, five trace shapes and three kinds of nested client spans,
  with a paced mode and a truth file of what was sent.
- **A check script.** `scripts/graph-check.sh` sends a paced run of the
  topology profile to two real servers and compares both routes with the
  generator's truth file, through a new graph mode of `bench/compare`. It runs
  in CI as the job `graph`.

The reference for the routes is the "Entity graph" section of the server
README; the rules are in the "Graph" section of the README of `nwdb-otlp`, and
the walk is in the "Whole traces" section of the README of `nwdb-engine`.

### How it works

**What a range holds.** A trace is in a range when its earliest span start,
over every part and buffer that holds it, is in the range. This is the rule of
the trace list. The trace is then taken whole, with one copy of each span. So a
long run counts in the range it started in, and the last time of an entity can
lie after the end of the range.

**Why it is derived at read.** A flush places a trace by its earliest span in
that flush, and merges never cross a window, so a trace can stay spread over
two windows for ever. A table written per part would lose edges for good. A new
file or column would also make every older data directory unreadable, and there
is no migration before a release. At read time the engine can put a trace
together from every part and buffer that holds it. A stored table would be a
cache of the same function, and it would be built only if a measurement of long
ranges asked for it. The measurement did not ask for it (see "Measurements").

**One call is a chain.** Instrumentation nests client spans: an HTTP span under
a chat span, under a database client, an outbound proxy span. Drawn span by
span, that is several calls. A call is a chain of client spans of one service,
however deep they nest. The members of a chain are CLIENT spans, PRODUCER spans
and INTERNAL spans that carry a model. One tool use is a chain of tool spans in
the same way. The chain is answered by the services of its children, or it is a
call to a database, a queue, a model, an agent or an `external` peer.

**Where names come from.** An entity's identity is the value as text, so a port
sent as a number and as a string is one entity. Peer names are read from the
span's own attributes by a fixed list of names. The general table of older
attribute names is not used for them, because it maps the host a client runs
on to the server address. Entity types are open strings, because the upstream
entity types are still changing. The id is XXH3-128 over the type and the
identity attribute names and values. An in-process agent is one node per
service. A span's agent, for model and tool use, is looked for only inside its
own service. A span's own agent name stands for an agent only when no
in-process agent span is above the span in any service; below an agent of
another service a span has no agent, and its model call is drawn from its
service. An agent that invokes an agent in another service is still drawn
across the boundary, but a handoff never draws an agent invoking itself.

**What bounds a query.** The work of a graph query is bounded before it reads:
spans, reads of a trace's other pieces and reads from parts off the disk are
counted from memory per minute of trace start. When a cap would be passed, the
start of the covered range moves later to a minute boundary, and the answer
states it in `covered_from_ns`. One graph query runs at a time, on both routes
together; a second is refused with 503. A query is stopped after 30 s, when its
client goes away, and at shutdown. The stop belongs to the walk, not to the
request, so a client that leaves does not leave a walk running.

Memory is bounded in the same way. The buffers cost one 32-byte record for each
buffered row in one vector, plus 1 KiB for each buffered batch, and a trace is
a run of equal ids, so a full buffer of one-span traces can be walked under the
limit. One running total counts everything the walk holds at one moment against
the state limit (256 MiB in the server). A trace is charged by its own bytes. A
piece of a trace that lies in another part or buffer is read in slices of rows:
64 rows first, then as many rows as the bytes per row seen so far put at 8 MiB,
at most 8,192 and at most four times the rows read so far. The real bytes are
charged after each slice, and the trace is dropped as soon as the total passes
the limit. So what is held can pass the limit by at most one slice, and a piece
that does not fit costs the reads up to the limit. If parts leave the disk
during a walk, the query is refused with 503 and `Retry-After: 1` and counted in
`graph_cut_by_cap`. A stop (deadline, client gone, shutdown) is noticed between
slices and traces. In bucket mode a walk can outlive a stop by one store call
for each row group a slice touches, one after the other, each at most 90 s (the
store's own deadline); the gate and the shutdown wait that long at most. A stop
at shutdown is counted in `graph_stopped_client_gone`.

**Where the code lives.** The engine knows nothing about OTLP or graphs. The
OTLP crate derives. The binary joins them, as it does for SQL. The graph is a
module of `nwdb-otlp` and a walk in `nwdb-engine`; nothing is added to the
manifest crate and no crate is added.

### The independent checks

Six independent checks were made, two before any code and four of the built
code. What each found, including what was our fault:

1. **The first design**, which kept two derived tables in every span part. It
   found 4 faults that would have lost or misstated data and 11 serious ones.
   A trace can stay spread over two windows for ever, so "exact after a merge"
   was false. The part writer holds no whole trace. A new file means every
   older part is unreadable. The old-name table would name databases after the
   calling host. Its main point was taken: what the tables held is a function
   of stored spans, and running it at read is more exact and needs no format
   change. The design was changed to the one above.
2. **The second design.** It found that the design never said what a range
   holds, and that nested client spans drew one call twice: 2 faults of the
   first kind and 7 serious ones. Both were taken into the design (decisions
   60 and 61 in the design document).
3. **The built rules.** This check worked out every shape of the load
   generator by hand before it read the module's tests, and got the same
   answer as the module. It found two faults in the code: the answer depended
   on the order of traces for an entity known by an id and shown by a name, and
   duration sums could overflow. It found six places where the rules themselves
   drew the wrong thing: an agent's context crossing into a called service; a
   chat span emitted as INTERNAL; a PRODUCER's HTTP span; the far side of a tool
   call; a handoff back to an earlier agent; and a wrapper client span hiding
   the peer name. The tests caught 6 of 12 one-line breaks of the rules. After
   the fixes each of the 12, and a break of every changed rule, fails a test.
4. **The walk and the routes.** The data was right in every case this check
   built, also with a flush, a merge and retention started from inside a
   running walk, and in 500 random cases against a model. The bounds were
   wrong:
   - a client that left took the deadline with it, and the walk ran on holding
     the one place for graph queries;
   - at shutdown the walk outlived the server;
   - the buffers were charged in full whatever the range, so with about a
     million rows buffered every query was refused;
   - the cap on reads from parts off the disk was only checked in the plan;
   - a trace was bounded by spans, not by bytes;
   - `/api/v1/graph` returned every entity whatever `limit` was.

   The comparison with the truth file let 3 of 6 one-line breaks through; all 6
   fail a test now.

5. **The two rounds of fixes**, read without running anything. It found no
   case of two walks at once, no gate left taken after a panic, a client that
   left or a shutdown, and that a trace over the byte cap is dropped whole. It
   found five faults in the fixes themselves:
   - a span's own agent name was still used when no agent of its own service
     was above it, so a called service whose spans carry the caller's agent
     name (propagated context copies it) was drawn as that agent: the fix of
     the third check had missed this path;
   - the buffers cost 96 + 232/k bytes a buffered row for traces of k spans:
     328 bytes for one-span traces, more than before the fix, so a full buffer
     of small traces could not be walked under the 256 MiB limit. The test of
     the fix round had used the 20-span shape that fits;
   - the buffer records and the trace in hand were each checked against the
     whole limit, so the walk could hold twice the limit;
   - a piece of a trace in another part was read whole and only then checked;
   - a trace was charged its share of the batch it lies in, not its own bytes
     (an 8 MiB trace among small ones was charged about 132 KB).
6. **The rewrite that fixed those**, read, and then measured. The data was
   right in every case tried by hand: no wrong trace, none handed out twice,
   none lost across a flush. It found that the size step added before each read
   of a piece counted a shared value (a service name, a resource) once for every
   row, so large traces that fit were dropped, and that for values stored in
   line it read the whole piece to size it. The measurement then showed what
   the tests could not: with that step every piece was decoded twice, and a
   query over data with many split traces took 8.9 s against 5.6 s (+61 %), one
   with rows still in the buffer 3.55 s against 2.16 s (+64 %), with
   byte-identical answers. The size step was deleted.

The faults of the third to sixth checks were faults in our own code, rules and
fixes, found by checks of the built work.

### Checked against the truth file

The test `graph_matches_the_truth_file_of_the_topology_profile` replays a
recorded run of the topology profile through the OTLP door: 110 traces, 2,044
spans and 230 requests, with every shape, every nest, an error, a span whose
parent is never sent and a span sent twice, and four flushes in the middle. The
answer, 71 entities and 130 edges, equals the generator's account exactly:
every caller and callee with count, errors, duration sum and greatest; agent,
tool and model use; resources; and nothing beside them. This holds in three
states: with spans in parts and in the buffer (38 traces are put together from
several places), after every flush, and after a merge.

**Against a real server.** `scripts/graph-check.sh` builds the server image and
sends a paced run of the topology profile (180 traces, 2,972 spans) to two
servers at once. It compares `/api/v1/graph` and `/api/v1/entities` with the
generator's truth file, using the graph mode of `bench/compare`.

- Local server, compaction off, so traces stay spread over many parts (10 or
  11): equal at once with spans still in the buffer (50 of 180 traces put
  together from several parts); equal after `kill -9` and a restart on the same
  volume (again 50; the buffered bytes are the same before and after, so the log
  was replayed); equal after a restart with compaction on, once the window has
  merged. The first two comparisons fail if fewer than 20 traces are split.
- Bucket mode (the Azurite emulator, `--local-bytes 1`, every part off the
  disk): equal, with 3,296 spans, 62 split traces and 243 to 246 reads from
  parts off the disk.
- Limits: a span cap of half the spans moves `covered_from_ns` to a minute
  boundary and `graph_cut_by_cap` goes up. With 24 queries at once each is
  answered (200) or refused (503 with `Retry-After: 1`), nothing else. An
  unknown parameter and `limit=0` give 400, an unknown `root` gives 404.
- Negative checks: it reports a difference for the truth file of another seed,
  for a truth file with one count changed, and for a range beside the data.

It ends with `OK: N checks`, where N is 42 or 43 (one assertion applies only
when one part is left after the merge). A run takes 6 to 9 minutes with the
images cached. A job `graph` runs it in CI, and the Go tests of `bench/compare`
run in the existing Go job.

It does not cover a trace across a 15-minute window boundary: there is no server
flag for the flush interval or the window, and the engine tests cover that case.

### Measurements

Machine: an Apple M4 Pro with a Docker VM of 14 CPUs and 15.6 GiB. The small
profile limits the server to 2 CPUs and 4 GB, the standard one to 8 CPUs and 12
GB. The data is the topology profile: 1,600,000 traces, 26.4 million spans in 17
parts after merges, 40.3 bytes a span on disk. Five runs each, nothing
discarded, spread under 2 %. These were measured before the last two rounds of
fixes; the final build was measured again on the same data (below).

`GET /api/v1/graph`, small profile:

| spans walked | time | ns a span |
|---|---|---|
| 100,478 | 0.09 s | 853 |
| 1,003,963 | 0.75 s | 751 |
| 5,029,540 | 3.77 s | 749 |
| 10,060,914 | 7.56 s | 751 |
| 19,924,556 (the default cap) | 15.24 s | 765 |

- The whole range (26.4 million spans) answers 200 in 15.4 s: the cap keeps the
  newest 19,942,375 spans and `covered_from_ns` is 3,540 s after `from`. No
  query ended in 503. So the default cap of 20,000,000 spans fits the 30 s
  deadline with about half to spare. The largest range under 10 s is about 13.1
  million spans.
- Memory: a fresh server holds 134 MB, and a graph query adds about 4.3 MB
  whether it walks 1 million or 20 million spans. It reads about 33 bytes of
  file data per span walked.
- Standard profile: 14.4 s for 20 million spans (5 % less), because one thread
  walks.
- `/api/v1/entities` is the same walk: 0.74 s for 1 million spans, 7.56 s for 10
  million.
- While the generator loads at its full speed (about 25,000 spans a second) a 10
  million span query takes 7.9 s instead of 7.5 s, and the ingest rate does not
  change.
- The d2 dataset of the bench (10,000,039 spans, an LLM-agent shape, 545,063
  traces): 6.8 s, 685 ns a span, 428 entities, 4,464 edges, a 1.39 MB reply and
  +18.6 MB of memory.
- Data that is not merged costs more. With `--no-compaction`, 3.05 million spans
  in several parts and 19,806 traces in more than one part, the walk costs about
  2,300 ns a span: reading a trace's piece from another part costs about 0.2 ms.

Bucket mode (Azurite), small profile, cold (a fresh process), merged data:

| spans walked | ranged requests | downloaded | time |
|---|---|---|---|
| 100,387 | 7 | 4.2 MB | 0.11 s |
| 1,016,071 | 63 | 36.4 MB | 0.90 s |
| 3,055,400 | 187 | 108 MB | 2.6 s |

The same query again sends no request (the block cache) and takes 0.73 s for 1
million spans.

The measurement found a limit. Parts that are off the disk are never merged.
With a `--local-bytes` so small that parts leave the disk before their window
merges (9 parts for 3 million spans), the caps on reads of a trace's other
pieces cut a range of 1 million spans to 20,042 spans (313 reads from parts off
the disk) and a range of 3 million to 195,089; `covered_from_ns` says so. A
`--local-bytes` large enough to hold a window until it merges avoids it.

The final build against the build measured above:

The last two rounds of fixes changed how the walk bounds its memory, so the
final build was measured against the build above on the same data, the two
alternating, two rounds each. The replies were compared byte for byte and are
identical in every case.

| case | build above | final build |
|---|---|---|
| merged data, 10 million spans | 7.59 / 7.67 s | 7.64 / 7.74 s |
| 19,806 split traces, not merged (2.4 million spans walked) | 5.15 / 5.23 s | 5.50 / 5.53 s |
| 54 MB of rows still in the buffer (987,301 spans, one round) | 2.08 s | 2.26 s |

On merged data the difference is inside the spread between two rounds of one
build. A walk over many split traces is 6 % slower and a walk over buffered
rows 9 % slower. The bounds are the likely cause: a piece of a trace is read in
slices with a check after each, and the copies of a buffered trace are worked
out twice, once for the plan and once for the walk.

Nothing else got slower. `scripts/bench.sh --dataset d2 --profile small`,
checkpoint 13 against this checkpoint, two runs each, alternating:

| | checkpoint 13 | checkpoint 14 |
|---|---|---|
| spans a second (ingest) | 41,208 / 41,247 | 41,279 / 41,342 |
| server CPU s per million spans | 4.93 / 4.90 | 4.78 / 4.88 |
| bytes per span | 43.10 | 43.10 |
| total bytes on the volume | 431,488,469 | 431,488,469 |
| peak memory during load, MiB | 1,136 / 1,144 | 1,139 / 1,156 |
| clean restart, ms | 141 / 133 | 140 / 134 |

Of 35 compared rows (the query medians included) 33 are inside the spread
between two runs of the same build; the other two differ by 0.2 % (ingest,
faster) and 1.4 % (one query median, 0.008 ms). No file on the ingest or flush
path differs from checkpoint 13.

The whole workspace on the final tree, `scripts/test.sh`: 2,380 tests passed, 0
failed and 12 were ignored, in 275 test binaries, with the formatter and the
lints clean. New test targets of this checkpoint: `graph_rules` (84),
`graph_probe` (75) and `graph_rules_more` (13) in `nwdb-otlp`; `whole_traces`,
`whole_edges`, `whole_bounds`, `whole_slices` and `bucket_whole` in
`nwdb-engine`; `graph_api` (13) and `graph_limits` in the server;
`topology_test.go` in `bench/tracegen` and `graph_test.go` in `bench/compare`.

**What the measurement decided.** Deriving at read is enough: no stored table,
no cache and no change of the part format. Decision 59 said a stored table would
be built only if a measurement of long ranges asked for it. It did not.

### What was cut, and why

- **A stored table for the graph.** It would be a cache of the function that
  runs at read (decision 59). It was to be built only if a measurement of long
  ranges asked for it. The measurement did not ask for it (see "Measurements").
- **OpenTelemetry entity events and `entity_refs`.** They have Development
  status upstream, one emitter was found, and types are still being removed.
- **Resources of logs and metrics.** A host that sends only metrics is not an
  entity yet.
- **A `step` answer, SQL tables for entities and edges, latency percentiles
  and edges by span links.** See the limits below.

### Known limits at this checkpoint

- A graph over a long range at a high rate is slow or cut by the cap: the work
  grows with the spans of the range (about 0.75 s for 1 million spans, 15 s for
  20 million, on 2 CPUs).
- The walk is one thread: more CPUs do not make one query faster.
- Data that is not merged costs about three times as much per span.
- In bucket mode, parts that left the disk before their window merged are never
  merged, and a walk over them is cut early by the caps on reads. Use a
  `--local-bytes` that holds a window until it merges.
- A piece of a trace that does not fit is read up to the limit before the trace
  is dropped.
- The part scan decodes whole batches, so a walk can hold two batches beyond
  what it charges.
- A CONSUMER `receive` span with an HTTP client child draws an `external` peer:
  the span kinds cannot tell polling from a real call.
- An INTERNAL span without a model between two client spans of one call splits
  it into two calls.
- Service to service through a queue is not one edge: the two services meet at
  the destination node. Span links are not read.
- There are no latency percentiles: an edge has a sum, a count and the greatest.
- Peer, database and messaging attributes are read only on CLIENT, PRODUCER and
  CONSUMER spans.
- An agent is known by its name within a service. `gen_ai.main_agent.id` is
  not read. A handoff to an agent of the caller's own name draws nothing, and
  a handoff from under a called service to an agent of the calling agent's name
  does not reach a same-name agent of the called service.
- A host seen by `host.id` from one sender and only by `host.name` from another
  is two hosts.
- The graph drops copies of a span; the trace list and the token sums count
  them, so their counts can differ.
- `parent_missing` cannot tell a parent that expired from one never sent.
- Errors and durations are as the caller saw them, else as the callee saw them.
- Two copies of one span with different start times: which range the trace
  belongs to follows the part index and can change after a merge.
- An unknown `type` on `/api/v1/entities` gives an empty list.
- Large integers (nanosecond times, duration sums) are JSON numbers, as on every
  route.
- There is no `step` (per time bucket) answer, and there are no SQL tables for
  entities and edges.
- OpenTelemetry entity events and `entity_refs` are not read, and neither are
  the resources of logs and metrics.
- Not proven: a real paced run across a 15-minute window boundary against a
  server (engine tests cover the case), traces from real instrumentation
  libraries, and a real cloud bucket. The checks ran against the load generator
  and hand-made traces.

### How to run it

```sh
scripts/test.sh                  # format, lints and every test, in a Linux container
scripts/graph-check.sh           # the graph routes against the generator's truth file
```

By hand, with a server that holds traces:

```sh
curl 'http://127.0.0.1:4320/api/v1/graph?from=<ns>&to=<ns>'
curl 'http://127.0.0.1:4320/api/v1/graph?from=<ns>&to=<ns>&root=<entity id>&depth=2&direction=out'
curl 'http://127.0.0.1:4320/api/v1/entities?type=database&q=orders'
```

The load generator's topology profile, with a truth file to compare with:

```sh
./tracegen --topology --traces 100000 --trace-rate 50 --out-file /tmp/topo.bin --truth-file /tmp/truth.json
```

The flags of the profile are in the README of `bench/tracegen`.

## Checkpoint 15: profiles

Traces say what a request did, logs what was said, metrics how much. A profile
says where a program spent its time or memory, down to the line. This
checkpoint adds OpenTelemetry profiles as a fourth signal: a gRPC service on
the same port, a fourth kind of part, two read routes,
`GET /api/v1/profiles/types` and `GET /api/v1/profiles/flamegraph`, and a
seventh SQL table, `profile_samples`. A sample that links to a span can be read
by trace or span id, so the flame graph of one slow request can be asked for.

The profiles signal of OpenTelemetry is in development upstream. The server
accepts the development version of the OTLP protocol
(`opentelemetry.proto.collector.profiles.v1development`). A later change of
that protocol can need a change here.

What was built:

- **The door.** `ProfilesService/Export` beside the three other services, with
  its own record tag in the log.
- **The decoder.** `ProfileDecoder` in the OTLP crate, written by hand like the
  others, with no protobuf library. Two requests captured from a real sender
  are test fixtures.
- **A part of four files** and manifest version 6.
- **The engine.** Buffer, flush, recovery, merges, retention, bucket mode and
  three reads: the sample types, a flame graph and the rows for SQL.
- **The routes and the table.**
- **The load generator.** `tracegen --profiles` sends a fixed, seeded world of
  profiles, with a truth file of what a server must answer and reject.
- **A check script.** `scripts/profiles-check.sh` compares a real server with
  the truth file, through a new profiles mode of `bench/compare`. It runs in CI
  as the job `profiles`.

The references are the "Profiles" sections of the READMEs of the server, the
engine, the segment crate and the OTLP crate, and `profile_samples` in the
README of `nwdb-sql`. The decisions are 67 to 80 in the design document.

### How it works

**What is accepted.** A request may carry the header
`otlp-profiles-development-version`. It may be absent; if it is sent it must
occur once with the value `1`, or the call is `INVALID_ARGUMENT` before its
body is read. A profile is checked whole before its first row is stored. A
profile that cannot be stored leaves no row, is counted in
`partial_success.rejected_profiles` with the first reason as the message, and
the rest of the request is stored. It is rejected for an index out of range,
a string that is not UTF-8, an empty sample type name, a type or unit over
1,024 bytes, a sample with neither values nor timestamps or with different
numbers of both, a time or a sum of values past 64 bits, no time at all, a
link id of a wrong length, an attribute set, resource or scope over 64 KiB, a
value nested 64 deep, or the output bound below. A resource whose
`service.name` is over 1,024 bytes has all its profiles rejected. Function,
system and file names over 4 KiB are cut. A stack over 1,024 frames keeps its
512 root-most and 511 leaf-most frames with a frame `[truncated]` between
them. `original_payload` and the units of attributes are dropped. Damaged
protobuf fails the whole request, as for the other signals.

The dictionary of a request is read by content. The protocol says that entry 0
of every table is the zero value, but the captured requests have real entries
there. So every index, 0 included, is resolved by what the entry holds, and an
entry that holds nothing means none.

**A row is one sample.** It is filed at the END of the collection of its
profile (`time_unix_nano + duration_nano`; without a start time, the largest
timestamp of its samples). That time decides the window, the sort order,
retention, the SQL column `time` and the range of a query, which is
`(from, to]`. The start and the duration are stored beside it. The values and
timestamps of a sample are kept as sent; `value` is their sum, or the number
of timestamps when there are no values. So placement in time is exact to the
length of one profile. A heap profile of the captured sender arrives with the
time of the scrape, no duration and values counted since the program started.

**Frame and stack identity.** A frame is one line of one location; an inlined
chain is several frames. Its id is a 128-bit hash of what it is: function,
system and file name, start line, line, column, the inlined flag, the file
name and attributes of its mapping, its address relative to the mapping, and
the attributes of the location. A stack's id is a hash of its frame ids in
order. Left out on purpose are table positions, attribute order, the resource,
and:

- **load addresses and mapping ranges**, so that one program loaded at two
  addresses, or restarted, gives the same ids;
- **the mapping attributes whose key starts with `pprof.mapping.has_`**. They
  say what one export managed to look up, not what the code is. The Go runtime
  clears such a flag for a whole program when one address fails, which would
  give every frame of that program a new id from one scrape to the next. They
  are not stored.

An address is made relative only inside a mapping that has a file name or an
attribute, because a relative address means nothing without the thing it is
relative to.

**The buffer.** A row holds one key for each thing it shares with other rows:
the profile, the attributes, the link and the stack. A batch holds each frame
once, and the text of each mapping, function and set of location attributes
once. A sender that profiles a whole host has many addresses under one
mapping; with the names repeated in every frame, its requests took up to 42
bytes of memory for each byte sent and part of their profiles was refused.

**The part.** A part of kind `profiles` covers two hours by the time of the
row and is four files:

| File | Holds |
|---|---|
| `samples.parquet` | one row per sample, sorted by service, sample type, unit, period type, period unit, period and time; the stack as a row number; `observations`, the number of timestamps or values |
| `stacks.parquet` | each distinct stack once: its id and its frames as row numbers |
| `frames.parquet` | each distinct frame once, one column per field |
| `profiles.idx` | a directory with one entry per run of the sort key, and a footer |

A part holds at most 10,000,000 samples, 4,000,000 stacks and 4,000,000
frames; a flush cuts a window into several parts at these caps, and a merge
that could pass them is not planned. A merge de-duplicates nothing. Each part
repeats the stacks and frames of its window, which is why the window is 2
hours and not 15 minutes. The directory is not held in memory: an open part
keeps 36 bytes per block of it, and a query reads the blocks it needs, with a
service named only those that can hold it. Each slice of the directory starts
with a marker byte that says whether an entry begins there, which is what
makes a read from the middle possible. The manifest is written as version 6
only while a profiles part is listed, so a database without profiles stays
readable by an older build.

**The routes.** `/api/v1/profiles/types` lists what a range holds: one entry
for each service, sample type, unit, period type, period unit and period, with
its rows, first and last time, largest profile duration and, for an additive
type, the sum (left out if it does not fit 64 bits).
`/api/v1/profiles/flamegraph` takes one sample type and answers a tree: the
names once, and a flat list of nodes, parents before children, each
`[parent, name, total, self]`. The rules:

- **Additive types** are `cpu`, `off_cpu` and `wall` in `nanoseconds`, and
  `samples` and `events` in `count`. The values of any other type are
  snapshots: adding two heap snapshots counts the same memory twice. A query
  for one over more than one point in time is refused, unless `agg=sum` asks
  for the sum.
- **Mixed units.** A selection with more than one unit or period type, or
  several periods of a count, is refused with the list of choices.
- **Trace and span.** With `trace_id` (and `span_id`) a sample is selected
  when it was taken in that trace and the collection of its profile OVERLAPS
  the range, so a profile that ends after the range is still found. `from` and
  `to` are then required. With a span the reply also gives `trace_total`,
  absent when the snapshot rule forbids that sum.
- **Merging.** Nodes are merged by frame key across parts and buffer: the
  function name, else the system name, else the mapping and relative address.
  The label shown is not the key.
- **Node limit.** After the whole merge, the `max_nodes` largest nodes stay
  (default 8,192, at most 65,536), and the dropped children of each become one
  `other` node.
- Negative values are left out of the tree and reported apart. Totals are
  summed in 128 bits, and a total that does not fit 64 bits is a 400.

There is never a partial tree: a query over a bound is an error that says what
to change.

**The table.** `profile_samples` has one row per sample, with the frames of its
stack as parallel lists, leaf first (`functions`, `files`, `lines`,
`addresses` and four more), and `function`, the label of the leaf. It joins to
`spans` on `trace_id` and `span_id`. The stacks and frames of a part are read
only for the statements that name them. The time range, `service_name` and
`sample_type` are passed to the storage.

**What bounds the memory.** A small request can name much: one stack or one
long name, referred to millions of times. Each edge has its own bound.

| Edge | Bound | What it protects against |
|---|---|---|
| Door | a request is charged 29 times its size plus 11 MiB before it is decoded; one whose charge passes the decoding pool is refused. At the default pool the largest request accepted is 8,858,659 bytes | a request that expands into more than the server has |
| Compressed request | a zstd frame that states no size is charged at most the largest admitted request, and refused only when its output really passes it. This holds for metrics too | refusing an honest sender whose compressor states no size |
| Decoder | what is stored is charged before it is copied, 28 bytes per byte of request plus 8 MiB; refused work is charged too | a dictionary that multiplies, and refused work that costs as much as kept work |
| Part | the caps above; frames and stacks are read 64 rows at a time | a frame row that returns a large attribute set once for every row |
| Open part | 36 bytes per directory block; a service name of at most 1,024 bytes | a directory of long names held for the life of the part |
| Query walk | 256 MiB of state, checked between slices and as each frame is added; tree nodes keyed by a 128-bit hash; 30 s; 2 queries at a time | one request that holds gigabytes before any limit is looked at |
| Reply | at most 64 MiB of text, written straight from the result and counted | names that grow six times longer when written as JSON |
| SQL | a statement that reads a frame list runs in batches of 256 rows | a shared stack repeated at every row of a batch of 8,192 |

The factor of the decoder, 28, and the allowance of 8 MiB were chosen by
measuring the peak heap on the captured requests multiplied in several ways.
The limits of the decoder, the service name limit among them, decide which
profiles of a logged request are rejected, and a replay must reject the same
ones. Raising a limit later is harmless. Lowering one would drop rows that
were acknowledged and are still only in the log.

**Where the code lives.** No crate was added. The table, the frame identity and
the window are in `nwdb-core`, the decoder in `nwdb-otlp`, the part and its
merge in `nwdb-segment`, the buffer, flush and reads in `nwdb-engine`, the
table in `nwdb-sql`, and the door and the routes in the server.

### The independent checks

Seven independent checks were made, each by reading the finished code of one
step against the design before the next step was built on it. What each looked
at, what was wrong and what was changed:

1. **The table and the identity rules.** Two places in unnamed memory got one
   frame id; an address is now relative only inside a mapping with a name or
   an attribute. A mapping with no upper bound gave new ids at every restart of
   a program, and a location without an address was given one; both are fixed.
   Two different frames shared a merge key; the key now says whether the
   address is relative. A batch with null dictionary entries was accepted and
   is now refused.
2. **The part.** A directory slice did not say whether an entry starts in it,
   so the directory could only ever be read whole; the marker byte was added
   before any part was written. The size that closes a row group ignored most
   of a sample and counted shared values again in every row. Nothing bounded
   the frames of a merged part; the cap of 4,000,000 was added.
3. **The decoder.** The export flags were part of the frame id and are now
   left out. Refused work was not charged, so a small request could ask for
   tens of gigabytes of copying, again at every replay. The first factor, 16,
   refused ordinary requests of the captured sender once they grew; the
   constants were measured again. A hash table of cached entries was charged
   less than it holds while it grows.
4. **The engine.** No wrong behaviour was found by reading the code; the
   weakness was the tests. Every one gave a sample a start equal to its row
   time, so cutting windows or expiring parts by the wrong field would have
   passed. Tests were added for that, for a crash at every stage, a failed
   upload, a failed merge and a replay without the decoder.
5. **The reads.** With a span filter, the total of the trace added snapshots
   of several times. A flame graph and the SQL scan could hold gigabytes
   before the state limit was looked at; stacks and frames are now read in
   slices, and each is checked. The lists of values were read only to be
   counted; the column `observations` replaced that. A page that gave fewer
   rows than asked for ended in a short sum or a panic, in every kind of part;
   it is now an error.
6. **The door and the routes.** One export of about 3 MB could make the list
   of types build a reply of many gigabytes, and make an open part hold about
   6 GB for as long as it lived; the directory is now read on demand, names
   are shared, and service names are limited. The flame graph reply was
   outside the state limit; replies are now capped. A test of shutdown passed
   without the code it was for, and now fails without it.
7. **The SQL table.** A `WHERE` merged the scan's small batches back to 8,192
   rows, so ordinary stored data could take gigabytes outside the memory pool,
   and folding stacks to text was refused on ordinary data; statements that
   read a frame list now run in batches of 256 rows.

The faults were in our own code, rules and tests, found by checks of the built
work.

### Checked against the truth file

`scripts/profiles-check.sh` sends the profiles of `tracegen --profiles` to a
real server and compares its answers with the generator's truth file, which is
computed apart from the encoder. The comparison is the profiles mode of
`bench/compare`. It checks:

- the version header: `2` is refused with nothing stored, no header and `1` are
  accepted;
- the rejected profiles the sender is told of, against the truth file's count,
  one for each request;
- the types route, one entry per key;
- the flame graph of every key: totals, counts and the tree as a set of paths
  from the root;
- every trace and every span filter: the types of the trace, the total, the
  rows and `trace_total`;
- the node limit, at several values of `max_nodes`;
- in SQL, rows and sums by the columns of a key, the sum per leaf `function`
  and per function of `unnest(functions)`, and the join to `spans`.

A topology run goes first and the profile samples name its spans. The
comparison is made in four states: with samples still in the memory buffer,
after `kill -9` and a restart, after the profile parts are merged, and in
bucket mode on the Azurite emulator with the parts off the disk. It must fail
for the truth file of another seed, for a truth file with one changed number in
a sum, in a tree total or in a span total, and for a missing file. A range
before the data gives empty answers. It ends with `OK: 41 checks`. The CI job
`profiles` runs it.

Beside it, `scripts/bucket-check.sh` now sends profiles too, and
`scripts/e2e.sh` expects seven tables.

What it does not cover: a single time of a snapshot type is checked on its
total, rows and observations and not on its tree; the expiry of profiles is not
part of the bucket check; and the CI job had not run on a Linux runner when
this was written.

### Measurements

Machine: an Apple M4 Pro with a Docker VM of 14 CPUs and 15.6 GiB. The server
is limited to 2 CPUs and 4 GB; the generator and the Collector are not limited.
Bucket mode runs against the Azurite emulator on the same machine.

**The data's shape, before any number.** The profiles come from
`tracegen --profiles`, a small fixed world: eight good profiles and one bad one
in each request. The 16.2 million sample set holds only 85 distinct stacks,
with a mean depth of 70 frames for `cpu` and the deepest at 1,024. So stacks
and frames take far less space, and a flame graph walk is cheaper, than on real
data. The generator has no native-code shape, where frames have an address
only.

**Ingest.** One sender and four senders, three request sizes; each sender sends
one request at a time.

| senders | KiB a request | requests a second | samples a second | MiB a second | server CPU us a sample | peak anonymous memory, MiB |
|---|---|---|---|---|---|---|
| 1 | 58 | 78 to 82 | 124,000 to 131,000 | 4.4 to 4.6 | 1.67 to 1.80 | 387 to 389 |
| 1 | 1,031 | 4.3 | 154,000 to 156,000 | 4.3 to 4.4 | 1.94 to 1.99 | 412 to 413 |
| 1 | 4,080 | 1.1 | 161,000 | 4.4 to 4.5 | 1.97 to 1.98 | 420 to 423 |
| 4 | 58 | 186 | 298,000 | 10.5 | 2.57 | 535 |
| 4 | 1,035 | 15.3 | 550,000 | 15.4 | 2.11 | 583 |
| 4 | 4,094 | 4.0 | 570,000 | 15.8 | 2.09 | 620 |

One sender leaves the server mostly idle, so its rates measure the generator.
Four senders used about 1.15 of the 2 CPUs on average and did not reach the
server's limit. Every run rejected exactly the bad profiles, and the samples
held equalled the samples sent.

**Size on disk.** 16,200,000 samples (475 MB of protobuf) in four 2-hour
windows, after the flush and after merging 10 parts into 4.

| | bytes a sample | `samples.parquet` | frames, stacks and directory |
|---|---|---|---|
| after the flush | 13.75 | 99.956 % | 0.044 % |
| after the merge | 13.75 | 99.983 % | 0.017 % |

A sample costs about 13.8 bytes on this data, essentially all of it in
`samples.parquet`, and merging saves nothing. With the default shape of 200
samples a profile, unmerged, it is 14.4 bytes.

**Flame graph and types**, `type=cpu`, on the merged set, median of seven.
"Restarted" is a new server process with the operating system's page cache
kept.

| range | rows walked | warm | restarted |
|---|---|---|---|
| 15 min | 126,000 | 14 ms | 27 ms |
| 2 h | 1,017,000 | 36 ms | 62 ms |
| 4 h | 2,025,000 | 68 ms | 97 ms |
| 8 h | 4,050,000 | 132 ms | 160 ms |
| one span, over 8 h | 373 | 192 ms | 216 ms |
| types, 8 h | - | 2 ms | 4 ms |

The walk is about 33 ns a row and grows with the range. Unmerged data (10
parts) is within 2 ms of merged. On about a million samples still in the buffer
(252,000 rows walked) a flame graph takes 19 ms, against 12 ms once they are
flushed, and the types route takes 28 ms. Anonymous memory during the warm
queries peaked at 54 to 62 MiB.

**SQL**, on the same set, from `psql`, median of seven. W is a time range on
`time_ns`.

```sql
-- A
select sample_type, sum(value) from profile_samples where W group by sample_type order by 1
-- B
select function, sum(value) as self from profile_samples where sample_type='cpu' and W group by function order by self desc limit 20
-- C
select f, sum(value) from (select unnest(functions) as f, value from profile_samples where sample_type='cpu' and W) t group by f order by 2 desc limit 20
```

| statement | 2 h | 8 h | peak anonymous memory, MiB (2 h, 8 h) |
|---|---|---|---|
| A (4.05 and 16.2 million rows) | 0.39 s | 1.59 s | 11, 11 |
| B | 0.66 s | 2.67 s | 9, 9 |
| C | 2.07 s | 8.37 s | 42, 38 |

**The batch size of statements that read frame lists**, the shipped 256 rows
against 8,192, two rounds each over a 2 h range.

| statement | 256 rows | 8,192 rows |
|---|---|---|
| C (`unnest`) | 2.10, 2.09 s | 1.04, 1.02 s |
| B | 0.67, 0.68 s | 0.68, 0.68 s |
| `select count(functions)` | 1.08, 1.13 s | 1.05, 1.06 s |

The small batch costs twice the time of the `unnest` statement and saves about
5 MiB on this data. The others are unchanged.

**Bucket mode**, the same set with every part off the local disk. Cold is a
restarted server.

| query | cold | warm | cold requests (batched reads, ranges) | cold bytes down |
|---|---|---|---|---|
| flame graph 15 min | 40 ms | 11 ms | 8, 11 | 2.1 MB |
| flame graph 2 h | 74 ms | 36 ms | 10, 15 | 3.7 MB |
| flame graph 8 h | 215 ms | 133 ms | 28, 48 | 15.0 MB |
| one span, 8 h | 270 ms | 189 ms | 22, 42 | 16.5 MB |
| types 8 h | 8 ms | 2 ms | 4, 4 | 2.3 KB |

A warm query made no request to the bucket. A cold flame graph over 8 h reads
15 MB of the 223 MB of parts. A real bucket has more latency than the
emulator.

**The other signals against checkpoint 14.** Traces (5 million spans), logs (3
million) and metrics (3.6 million points), no profiles sent, the two builds
alternating, two runs each. Ingest time, server CPU and bytes on disk are
unchanged (331,117,108 bytes in every run), and so are the reply sizes. Peak
anonymous memory at the end of the log and metric ingest is 10 to 16 MiB (2 to
3 %) higher in this build in both pairs; in the trace ingest the pairs
disagree. Four queries were timed. The token sums and the metric query are
unchanged and the trace list shows no difference. The small log query (errors,
newest 100) is not settled: its mean of medians is 0.3 ms (6 %) higher in this
build, and the ranges of the two builds overlap.

**A real sender.** A Collector 0.166.0 profiling itself with the `pprof`
receiver (heap and CPU every 10 s), for about 4 minutes, once with gzip and once
with zstd.

| | gzip | zstd |
|---|---|---|
| requests stored | 41 | 42 |
| samples the exporter says it sent | 14,588 | 14,526 |
| samples stored (parts and buffer) | 14,588 | 14,526 |
| rejected profiles | none | none |

SQL gives the same row counts as the types route, and `sum(value)` equals the
flame graph totals. A heap type over the whole range is refused as a snapshot,
as designed; at one time it answers. The answers look like a Go program
profiling itself: the most CPU time of its own is in functions such as
`runtime.step` and `compress/flate.(*fastEncL1).encode`.

The whole workspace on the final tree, `scripts/test.sh`: 2,598 tests passed, 0
failed and 13 were ignored, in 302 test binaries, with the formatter and the
lints clean. New test targets of this checkpoint: `profiles_rules`,
`profiles_identity`, `profiles_random`, `profiles_memory` and
`profiles_fixtures` in `nwdb-otlp`; `profile_part`, `profile_reads`,
`profile_merge`, `profile_directory`, `profile_damage`, `profile_frame_memory`
and `profile_merge_memory` in `nwdb-segment`; `profile_buffer`,
`profile_crash`, `profile_maintenance`, `profile_bucket`, `profile_scan` and
six targets `profile_read_*` in `nwdb-engine`; `door_profiles`, `profiles_api`,
`profiles_reply_memory` and `regressions_decode_peak_profiles` in the server;
the tests of `profile_samples` in `nwdb-sql`; `profiles_test.go` in
`bench/tracegen` and in `bench/compare`.

**Not measured:**

- a native-code shape, which the generator cannot make;
- size and speed with many distinct stacks and frames;
- the server's ingest limit;
- the 8 CPU profile, and `samples.parquet` by column;
- a cold disk, and a real bucket.

### What was cut, and why

- **OTLP over HTTP.** No signal has it.
- **pprof import and export, and profile comparison.** The server takes OTLP
  and answers its own tree.
- **Symbol lookup.** A frame is shown with what the sender sent; one with an
  address only is shown as `<mapping file>+0x<address>`.
- **The OpenTelemetry Arrow door.** Profiles have no Arrow stream here.
- **Entities from profiles.** The graph reads spans only.
- **`original_payload`.** It is not stored.
- **De-duplication of retried requests.** A sample has no identity, as a log
  record has none.

### Known limits at this checkpoint

- A request that is sent again doubles its values.
- The protocol is in development upstream.
- There is no pprof import or export, no symbol lookup, no profile comparison,
  no OTLP over HTTP and no Arrow stream for profiles.
- The name and version of the scope are stored and not exposed in SQL. Neither
  are columns, start lines, the inlined flag, raw addresses, mapping ranges or
  other mapping and location attributes.
- Samples without a service name are listed and cannot be selected by
  `service`.
- Two heap snapshots are never added unless `agg=sum` asks for it. Additive
  types are known by exact name and unit: `samples` in `count` is additive
  whatever its period type, and a type under another name is a snapshot.
- Functions merge by name, so two of one name in different files under one
  parent are one node. Places in unnamed code under the same generic mapping
  name, or two builds of one file sent without a build id, share a frame id. A
  real function named `[truncated]` cannot be told from the marker, and two
  deep stacks that differ only in the removed middle share one stack id.
- Frame and stack ids are a hash that is not made to resist a sender who wants
  two frames to collide.
- `unnest` over frame lists is slower because of the small batch: twice the
  time on the generator's data (2.1 s against 1.0 s), and about 80 % longer on
  the data of the change that lowered the batch size. `unnest` in the select
  list also repeats the other columns of a row for each frame.
- A flame graph with a span filter reads the trace and span columns of every
  row in the range, so it is slower than the whole range although it keeps few
  rows (0.19 s against 0.13 s over 8 h), and in bucket mode it downloads more
  (16.5 MB against 15.0 MB).
- A SQL sum is about three times slower for each row than the flame graph walk
  (about 100 ns against 33 ns).
- The types route is slower on buffered rows than on parts: 28 ms on a million
  buffered samples, where parts answer from their directory in 2 ms.
- A sample takes 13.8 bytes on disk on data with only 85 distinct stacks,
  almost all of it in `samples.parquet`, and merging saves nothing.
- A zstd frame that states no size and is over about 135 KiB compressed is
  charged the largest admitted request, so such calls run one at a time and
  others may wait for the pool.
- The door's charge for a compressed profiles request is measured (the worst
  shape reaches 0.97 of the charge), not proven.
- Two of the memory constants of the flame graph were raised by a quarter
  without being measured.
- A merge sizes its reads of samples and stacks by the estimate of the file,
  which can be low for long lists.
- The SQL scan may decode a page twice where a chunk ends.
- The flame graph and the scan make one read of samples for each directory
  entry, so data with very many tiny entries is slow.
- A window can stay in several parts although the merged part would fit,
  because the merge adds up the stacks and frames of its inputs.
- Values, totals, periods and times are JSON numbers and can pass 2^53.

### How to run it

```sh
scripts/test.sh                  # format, lints and every test, in a Linux container
scripts/profiles-check.sh        # profiles against the generator's truth file
```

By hand, against a server on the default ports. The load generator starts its
data at `2026-01-01T00:00:00Z`, so the ranges are given:

```sh
cd bench/tracegen && go build -o tracegen .
./tracegen --profiles --otlp-endpoint 127.0.0.1:4317 --profiles-truth-file /tmp/profiles-truth.json
curl 'http://127.0.0.1:4320/api/v1/profiles/types?from=1767225000000000000&to=1767229200000000000'
curl 'http://127.0.0.1:4320/api/v1/profiles/flamegraph?from=1767225000000000000&to=1767229200000000000&type=cpu'
psql -h 127.0.0.1 -p 4322 -U any -d nwdb \
  -c "select function, sum(value) as self from profile_samples where sample_type = 'cpu' group by function order by self desc limit 10"
```

A Collector sends profiles with the feature gate
`--feature-gates=service.profilesSupport` and an `otlp_grpc` exporter in a
`profiles` pipeline; the configuration that produced the captured requests is
in `crates/otlp/tests/fixtures/profiles/README.md`.
