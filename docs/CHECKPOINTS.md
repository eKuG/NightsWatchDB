# Checkpoints

The engine is built in small steps. Each checkpoint is a tested increment:
its tests pass in a Linux container, it has been through an independent
review, and it is committed, tagged `checkpoint-NN` and pushed.

```
Progress  [███████████░░░░░]  11 of 16 checkpoints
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
| 11 | OTel-Arrow door | |
| 12 | Semantic-convention mapping | |
| 13 | Object-store backend | |
| 14 | Entity graph | |
| 15 | Profiles | |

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
- There is no cap on series: a sender whose attribute values are unbounded
  makes a series for each value, and each costs a series row in every part of
  its window.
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
