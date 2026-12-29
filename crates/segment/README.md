# nwdb-segment

Writes and reads one immutable **part**: the spans of the traces that started in
one time window, stored so that opening a trace is one index lookup and one
contiguous read.

- `PartWriter` builds a part in `<parts dir>/<id>.tmp` and renames it to
  `<parts dir>/<id>` once every file is synced.
- `PartReader` opens a finished part and keeps its files open. Every reader
  (the span, log, metric, profile and annotation parts) reads through `nwdb_core::ReadAt`
  and opens its files through `nwdb_core::PartFiles`: `open(dir)` wraps a local
  directory and `open_from(files)` takes any other source. Reads are positioned
  reads that never use a shared file offset, so one reader can be shared by many
  threads, and on Unix it keeps reading after the part directory has been
  deleted (by compaction or retention). Whatever is kept in memory after open
  (footers, page indexes, `traces.idx`, block tables, the text index directory,
  whole-file checksum passes) is read with `read_once`, and before a Parquet row
  group is read the byte ranges of the pages its row selection needs are passed
  to `prefetch`, and a selection is read with selectors; both only while the
  source `is_remote` at the time of the read, so a local file keeps the plain
  reads and the library's default selection policy. A source
  that could not fetch bytes puts `nwdb_core::Unavailable` in its `io::Error`,
  and a reader reports that as `Error::Io`, never as `Error::Corrupt`; short or
  wrong bytes are still damage.
- Large text is not stored in the span rows. The raw columns `attrs`, `events`
  and `links` hold *ropes* that refer to a piece store (`pieces.blk`,
  `pieces.idx`, see `nwdb-payload`) in which each distinct piece of text is
  stored once per part. Reads rebuild the original bytes, so what comes back is
  exactly what was written.
- `merge_parts` writes one part from several, without rebuilding their text
  (see [Merging](#merging)).
- Every part carries a full-text index of its pieces and, for each piece, the
  rows that refer to it; `PartReader::search` answers a text query with the
  rows that match (see [Text search](#text-search)).
- `LogPartWriter` and `LogPartReader` do the same for log records, in a part of
  six files with its own trace index (see [Logs: the part](#logs-the-part)).
- `MetricPartWriter` and `MetricPartReader` do the same for metric points, in
  a part of three files, and `merge_metric_parts` merges them (see
  [Metrics: the part](#metrics-the-part)).
- `ProfilePartWriter` and `ProfilePartReader` do the same for profile samples,
  in a part of four files, and `merge_profile_parts` merges them (see
  [Profiles: the part](#profiles-the-part)).

## Files of a part

All integers are little-endian. A part directory holds exactly these seven
files.

### `spans.parquet`

One row per span with exactly `nwdb_core::span_schema()`, in the order the
writer was given them. The last column, `arrival`, is the number of the log
record the row arrived in; of a span stored more than once the copy with the
smallest value is the one that is shown. It is not in `summary.parquet`. The columns `attrs`, `events` and `links` hold ropes
(see below) instead of the raw values. The spans of a trace are adjacent (the writer rejects
input that interleaves traces), so a trace is a contiguous row range and
repeated text between its spans compresses well.

Parquet settings:

| Setting | Value | Why |
|---|---|---|
| Compression | zstd level 3; level 6 for `attrs` | `attrs` is most of a part's bytes and long repeated text: level 6 makes it 4 to 5 bytes per span smaller than level 3, at about half a microsecond per span of write time; for every other column a higher level gains almost nothing |
| Statistics | chunk level for every column except the raw ones, which have none; page level (so also the column index) for `start_ns` only | row group pruning reads the chunk statistics of `start_ns`; nothing prunes pages by another column, and the column index of every column cost about a quarter of a byte per span |
| Dictionary encoding | on, except off for `attrs`, `events` and `links` and for the columns listed under Encodings | `resource` and `scope` repeat heavily across spans; the other three are close to unique per row |
| Encodings | `trace_id`, `span_id`, `parent_span_id`: plain. `start_ns` and `arrival`: delta binary packed. `end_ns`, `input_tokens`, `output_tokens`: byte stream split. The summary has the same settings for the columns it shares by name | ids are random bytes, so dictionary keys only add to them; the other four are numbers of which only the low bytes vary, and the delta of a sorted value or the bytes split by position are far smaller than dictionary keys over thousands of distinct values (together about 8 bytes per span less) |
| Offset index | on, for every column (also those without statistics) | lets a row selection skip pages; a test pins that `read_trace` does not fetch other traces' pages |
| Bloom filters | off | the trace index replaces them |
| Row group size | 16,384 rows or 64 MiB of stored value bytes, whichever first | rows range from 1 KB to several MB, so a row bound alone is unsafe; the row that crosses the byte bound stays in the group; the rope of a raw value, not the value, is what is counted |
| Data page size | 1 MiB | |
| Data page rows | 4,096 | a trace lookup should not decode a page of tens of thousands of unrelated small rows; 16,384 would make a part 0.4 bytes per span (under 1%) smaller and opening a trace about a quarter slower |
| Dictionary page | 1 MiB | |
| Write batch | 256 values | the Parquet writer checks page limits between batches of this many values |

Value bytes are the lengths of all string and binary values of a row, the
measure `nwdb_core::BatchLimits` uses; for the writer's row group bound the
raw columns count as stored, that is as ropes. The seven origin columns (`resource`,
`service_name`, `resource_schema_url`, `scope`, `scope_name`, `scope_version`,
`scope_schema_url`) are Arrow dictionary columns, `Dictionary(Int32, Utf8)` or
`Dictionary(Int32, LargeBinary)`. For the row group bound a row counts its
4-byte key in each of them, and the values of a batch's dictionaries are
counted once, on the first row of the batch.

### Ropes and the piece store

A raw value is stored as a *rope*: a sequence of segments, each inline bytes or
a reference to a piece of the store. The encoding is documented in
`nwdb-payload`: an empty value is zero bytes, a value with no cuts is `0x00`
and the value, and a value with cuts is `0x03`, the CRC-32C of the value
(4 bytes), the length of the value (a varint), then `varint(len << 1)` and inline bytes, or `varint(id << 1 | 1)`
for piece `id`. A null `events` or `links` stays null. The cuts are made in the
value's original bytes and nothing is re-encoded, so reading concatenates the
segments and gets the original back byte for byte. The checksum is there because
Parquet pages carry none and a read does not run `verify`: one flipped bit in a
reference would otherwise return a piece of another span, perhaps another
sender's text. The reader checks every rebuilt value that has references against
its checksum and returns `Corrupt` instead of the bytes on a mismatch; a value
with none is its own bytes and costs nothing extra. The length is there so
that a damaged run length cannot make a read allocate what the whole store
holds (see Reading).

Which bytes become pieces is decided by the `PayloadSplitter` in
`WriterOptions::splitter` (`nwdb_otlp::OtlpSplitter` for OTLP); with none every
value is stored inline, as a rope with no references. The writer checks the
splitter's ranges (ascending, not overlapping, not empty, inside the value, no
piece over 1 GiB) and stores a value whole if they break the contract. Two
more rules keep the number of pieces, which a sender decides, from deciding the
memory of the writer and of every open part:

- A cut shorter than `WriterOptions::min_piece_bytes` (default 8) is stored
  inline, whatever the splitter says: a reference and a table entry cost more
  than such a piece.
- Once the part holds `WriterOptions::max_pieces` pieces (default 16,777,216),
  further new text is stored inline; pieces that exist can still be referenced.
  Sharing is lost beyond the ceiling, nothing else.

`WriterOptions::piece_observer` is told about each piece the first time it is
stored (id and bytes, in the order of the ids, before the batch is written), for
something built on the pieces such as an index of their text. A piece that was
dropped from the window and is stored again is a new piece and is announced
again; text stored inline is not announced.

`pieces.blk` and `pieces.idx` are written by `nwdb_payload::PieceWriter` and
described in that crate's README: blocks of about 1 MiB of uncompressed pieces,
each compressed with zstd level 3, a block table and a piece table with its own
magic, version and checksum, and exact de-duplication within a window of recent
blocks. Both files exist in every part; a part with no pieces has an empty
`pieces.blk` and a header-only `pieces.idx`.

### `text.idx` and `text.rows`

The text of a part is searched through two files, both written by the part
writer while it writes the part, so that a flush and a merge produce them in
the same way (there is one implementation, in `src/text.rs`, fed from the one
path every piece and every rope of a part passes).

- `text.idx` is an `nwdb_textindex` index (format described in that crate's
  README) with **one document per piece** of the part's piece store, the
  document id being the piece id. A message that a thousand calls repeat is one
  piece and is tokenised once. Each new piece is added to an `IndexBuilder`
  when the piece is first stored (the same moment `WriterOptions::piece_observer`
  hears of it, in the order of the ids). The builder closes a segment when its
  open postings pass `WriterOptions::text_index_budget_bytes` (default 32 MiB,
  at least 1 MiB), so its memory does not grow with the part. The builder
  feeds a piece to the open segment in chunks of about 1 KiB and may close the
  segment inside a piece, so one piece can be in the lists of several
  consecutive segments; the reader returns it once (see `nwdb_textindex`).
  What is indexed for a piece is its **search text**, see below.
- `text.rows` is an `nwdb_textindex` id-list file with one key per piece id,
  dense from 0 to the number of pieces minus one: the key's list is the
  **ascending numbers of the rows** whose `attrs`, `events` or `links` refer to
  the piece (a row that refers to a piece twice, or from two columns, lists it
  once; a piece that no row refers to has an empty list). Row numbers are
  `u32`: a part of more than 4,294,967,295 rows is refused by the writer.

The `(piece, row)` pairs are collected from the ropes of every batch as it is
written. They are kept in memory up to `WriterOptions::row_list_budget_bytes`
(default 32 MiB, 8 bytes a pair), then sorted and written to a run file,
`text.rows.runN`, in the part's temporary directory; when the part is finished
the runs and the pairs still in memory are merged into `text.rows` and the run
files are deleted before the directory is renamed. The sort is `SpillSort` in
`src/spill.rs`, which holds any fixed-size ordered pair. The result does not depend
on the budget (a test builds a part with a 16 byte budget and a part with the
default and compares the two files byte for byte). Memory while merging is one
read buffer for each run (the budget divided between the runs, 4 to 64 KiB
each) and the list of the piece being written, which is as long as the number of
rows that refer to it (4 bytes a row: a system prompt shared by ten million
rows is a 40 MB list).

**The search text of a piece.** A JSON string stores a newline as `\n` and an
accented letter as `\u00e9`, so the bytes of a piece that is JSON would not
hold the words a reader sees. A piece is therefore indexed, and a phrase is
confirmed, on `nwdb_payload::json_search_text` of its bytes, the same function
in both places:

- A piece is JSON text if it is exactly one valid JSON value that is an object,
  an array or a string, with optional white space around it. A bare number,
  `true`, `false` or `null`, two values, or anything with a syntax error is not.
  Bytes of 0x80 and above inside a string are not checked to be UTF-8.
  Nesting deeper than 256 levels is "not JSON": the check uses a fixed array and
  no recursion, so it takes no more memory for a hostile piece.
- Of a JSON text, the escapes inside its strings are decoded: `\n`, `\t`,
  `\r`, `\b` and `\f` become a space, `\"`, `\\` and `\/` the character itself,
  `\uXXXX` the UTF-8 of the code point, and a surrogate pair of two `\u`
  escapes the one code point it stands for. The six bytes of a lone surrogate
  are left as they are. Object keys are strings and are decoded too; the
  structure characters are not changed.
- A piece that is not JSON text, and a JSON text with no backslash, is indexed
  and confirmed as its stored bytes, without a copy.

The stored piece is never changed; only what the index and the confirmation see.
So a word that follows `\n` in a JSON string is a word of its own, and a phrase
may span what was a `\n` (it is a space now), but not a boundary between two
pieces.

**What is not indexed, by design.** Only text that is in a piece is searchable.
Text that stays inline in a row is not: a cut shorter than
`WriterOptions::min_piece_bytes` (values under 8 bytes), a value the splitter
does not cut (for the OTLP splitter: attribute values under 256 bytes that are
not under a content key, and everything in a column the splitter does not
read), and text stored after the part held `WriterOptions::max_pieces` pieces
(the piece ceiling of a part; pieces that exist can still be referenced).
Keys, names, ids and the promoted columns (`name`, `service_name`, models and
the rest) are not text of pieces either; they are columns of the span row.

### Dictionary columns in Parquet

What the Parquet library (60.2.0) does with them. `tests/dictionaries.rs`
pins that parts written from batches with different dictionaries read back to
the same values and exactly the span schema; the rest was read from the
library and measured:

- Writing: `ArrowWriter` takes the dictionary arrays as they are and embeds
  the Arrow schema in the file. Two batches of one part may number the same
  value differently, or hold values the other lacks; each is written by value,
  so the file does not depend on the numbering. Within one dictionary array
  each distinct value is hashed once, not once per row (this holds when the
  array has at most as many values as the rows written together, and for every
  later write of the same array); a batch of rows sliced off a larger
  dictionary still hashes per row when the slice is shorter than the
  dictionary.
- Reading: because the Arrow schema is embedded, the reader gives back
  `Dictionary(Int32, Utf8)` and `Dictionary(Int32, LargeBinary)` columns, and
  every batch has exactly `span_schema()` (or the projection of it), so no
  conversion is done. Keys are numbered per batch and mean nothing outside it;
  use `SpanColumns`, which resolves them.
- The Parquet reader gives a batch the dictionary of the page being decoded
  (up to 4,096 rows), not only the values of the rows returned: at most about
  1 MiB per column, since the writer's dictionary page limit is 1 MiB. The
  point reads (`read_trace`, `read_rows`) therefore compact every batch with
  Arrow's dictionary garbage collection (`arrow-select`), for any projection:
  each dictionary column of a returned batch holds only the values its rows
  use. A trace that spans parts or row groups holds at most those values once
  per batch. `scan` reads whole row groups and keeps whole dictionaries, as
  compacting them would cost a pass over data the caller reads anyway.

The writer hands rows to Parquet in pieces that end exactly where a row group
ends, and closes the group itself. What the Parquet writer buffers is therefore
one row group of at most 64 MiB of values plus one row. Within a column, the
Parquet writer in the pinned version splits a batch of large values so that a
page holds one value past the page limit rather than a whole write batch of
them; a test pins this for 1 MiB values.

### `traces.idx`

```
offset  size   field
0       4      magic "NWTI"
4       4      version, u32 = 7, the part format version
8       8      trace count N, u64
16      8      length of spans.parquet in bytes, u64
24      4      CRC-32C of every byte of spans.parquet, u32
28      8      length of summary.parquet in bytes, u64
36      4      CRC-32C of every byte of summary.parquet, u32
40      8      length of pieces.blk in bytes, u64
48      4      CRC-32C of every byte of pieces.blk, u32
52      8      length of pieces.idx in bytes, u64
60      4      CRC-32C of every byte of pieces.idx but its last four, u32
64      8      length of text.idx in bytes, u64
72      4      CRC-32C of every byte of text.idx, u32
76      8      length of text.rows in bytes, u64
84      4      CRC-32C of every byte of text.rows, u32
88      4      the checksum in the footer of text.idx, u32 (see below)
92      4      the checksum in the footer of text.rows, u32 (see below)
96      44*N   records, sorted by trace_id (bytes compared in order)
96+44N  4      CRC-32C (Castagnoli) of every byte before it
```

The version is the first thing checked when a part is opened, before the
lengths, the checksum or the Parquet schema. An index with any other version
is refused with an error that gives the version the part has and the one this
build reads. For a higher version it says that a newer release wrote the part
and that there is no migration back to an older release; for a lower one, that
parts of development versions before release 0.1.0 cannot be read.
Versions 2 and 3 had shorter headers, version 4 ropes have no checksum,
version 5 ropes have no length and version 5 parts no text files, and version 6
parts have no footer checksums for the text files and no checksum per group in
`text.rows`. Release 0.1.0 writes version 7, and later releases go on reading
it.

Parquet 60.2.0 writes no page checksums and zstd's frame checksum is off, so
damage that leaves the file structure intact would otherwise be returned as
data. The writer therefore keeps a running length and CRC-32C of everything
it writes to each Parquet file, to the two piece files and to the two text
files and records them here, once the files are complete (the piece store, the
text files and the summary are written before the index). `PartReader::open`
checks the lengths, and the CRC-32C of `pieces.idx`, which it reads in full
anyway and which holds the checksum of every block; `PartReader::verify` checks
the other CRCs, every block of the piece store, both text files and every rope,
and re-checks everything `open` checks (below).

The checksum recorded for `pieces.idx` leaves out the file's last four bytes.
They are the file's own CRC-32C, and the CRC-32C of a message with its CRC-32C
appended is the same constant (0x48674bc7) for every message, so a checksum of
the whole file would be the same for every part and bind nothing; over the rest
it is that trailing checksum, which depends on every block's checksum. The
other recorded CRCs are over every byte of their file. Since nothing re-reads
those four bytes after open, `verify` reads them again and compares them with
the CRC-32C of the rest of the file.

The two footer checksums bind the text files to the part the way the checksum of
`pieces.idx` binds the piece files. The footer of `text.idx` ends with a CRC-32C
of the file's directory, which holds the CRC-32C of every segment, and of the
rest of the footer. The footer of `text.rows` ends with a CRC-32C of the group
index, which holds the CRC-32C of every group, and of the rest of the footer.
`open` reads both footers (it reads them anyway) and refuses a file whose footer
checksum is not the recorded one, so the text files of another part are refused
at open whatever their lengths. After that no byte of either file is trusted
unchecked: a segment of `text.idx` is checked against the CRC-32C in the
directory the first time it is used, and a group of `text.rows` is checked
against the CRC-32C in the group index every time it is read.

A record:

```
offset  size  field
0       16    trace_id
16      8     first_row, u64: row of the trace's first span in spans.parquet
24      4     row_count, u32
28      8     start_ns, i64: earliest span start in the trace
36      8     end_ns, i64: latest span end in the trace
```

The records' row ranges tile `0..rows` of `spans.parquet` exactly. A reader
loads the whole file, checks all of the above, and binary-searches the records.

### `summary.parquet`

One row per trace with `nwdb_core::summary_schema()`, sorted by
`(start_ns, trace_id)`, with the same settings (the columns it shares with the
span table by name are encoded alike), and row groups of 16,384 rows. Sorting
by start time makes the `start_ns` statistics of the row groups nearly
disjoint, so a time-range listing reads only the groups that overlap the range.

## Reading

`PartReader::open` fails with `Error::Corrupt`, naming the file, when a file is
missing, `traces.idx` fails a check, the length of a file (any of the seven)
differs from the one recorded in the index, `text.idx` or `text.rows` fails the
open checks of its own format (footer, directory, group index), has a footer
checksum other than the one the index recorded (it is the file of another part),
or does not cover exactly the part's pieces (a different number of documents or
of lists than `pieces.idx` has pieces), `pieces.idx` fails its own checks (magic, version,
checksum, tables that do not fill the blocks), a Parquet file does not have the
expected columns, the index's ranges do not match the number of rows, or the
summary's row count differs from the trace count. The two piece files are
compared with the record before anything is read: their lengths first (a file
extended to any size is not read), then, once `pieces.idx` has been read in
full (it is read anyway), its CRC-32C. `pieces.idx` holds the checksum of every
block, so this binds the blocks to the part: the piece files of another part are
refused at open, naming `pieces.idx`, because its checksum differs, whatever
the lengths. A `pieces.blk` of the same length alone, with this part's
`pieces.idx`, passes open: its blocks are caught by their checksums when they
are read and by `verify`. Open does not read the data pages or the blocks of
the piece store.

- **A part that passes `verify` opens, as long as its files were not replaced
  after this reader opened them.** `verify` checks the files this reader holds
  open. It checks again, against those files as they are now, everything `open`
  checks: it reads `traces.idx` again and requires it to decode to what was
  decoded at open (through the handle kept from open, so it works after the
  directory has been removed, like the other files), and it checks the trailing
  checksum of `pieces.idx` against the rest of that file. A file replaced by a
  rename after open (a restore or a copy tool does this) is not seen by `verify`,
  and the next `open` reads the new file.
  `merge_parts`'s input check (without the walk over the ropes) does the same.
  A test flips a bit at every offset of every file of a small part, and at a
  sample of offsets of a larger one, and requires that either `verify` on the
  open reader fails or a fresh `open` succeeds and its own `verify` passes.
- `PartReader::verify` re-reads all six data files and compares their length
  and CRC-32C with the recorded values (`Corrupt` naming the file on a
  mismatch), reads every block of the piece store, checks every segment of
  `text.idx` (the CRC-32C of `text.rows` covers its lists), and
  then walks every rope of
  every row against the store: each must be well formed, name pieces that exist,
  rebuild to the checksum it carries, and together the ropes must refer to
  exactly the bytes of pieces that `pieces.idx` records. It is the read path
  itself, run over the whole part, so a part that passes can be read. It is
  meant for compaction and a future scrubber and is not called on open; it costs
  a sequential read and a rebuild of every value.
  `spans_checksum()` and `summary_checksum()` return the recorded values.
  Without `verify`, a damaged Parquet data page can still be returned as data
  (damage in a row's own bytes changes only that row); a damaged reference
  cannot return another span's text, since a value that has references is
  checked against its checksum after it is rebuilt, and a damaged piece block
  cannot, since a block's checksum is checked every time it is decompressed.
- A read whose projection includes none of `attrs`, `events` and `links` does
  not touch the piece files at all (a test pins this: `payload_blocks_loaded()`
  stays zero, and damaged blocks are not noticed). A read that includes one
  rebuilds the original bytes of all the raw values it returns.
- A returned batch is rebuilt by block, not by reference. The reader collects
  every reference of the rows of the batch (all three raw columns), puts them in
  the order of the pieces, which is the order of the blocks, decompresses each
  block the batch needs once, and copies its pieces to their places in the
  output. The cost of a batch is the blocks it touches, however many references
  there are and in whatever order: a trace whose 1,000 references go round 40
  blocks decompresses 40 (before, a session that forgot everything past 32 MiB
  decompressed 1,000). Memory beyond the output itself is one decompressed block
  and 16 bytes for each reference of the batch (at most one for every 8 bytes of
  output for an honest part, since a piece is at least 8 bytes by default).
- A rope never decides how much is allocated. A rope with references records
  the length of the value it rebuilds to; before anything is allocated the
  reader adds up the segments and refuses (`Corrupt`) a value that does not add
  up to it, stopping at the first segment that goes past it, so one flipped bit
  in an inline run's length, which can turn text into hundreds of references to
  a large piece, costs a few steps and no allocation. A value whose references add up to more bytes than
  `pieces.idx` records for the whole part, and a batch whose references together
  do (no honest value or batch can exceed the total of all references of its
  part), and a total that cannot be represented; the output is then reserved
  with a fallible allocation, so a size that is absurd but consistent with the
  store is an error and not an abort. The checks name `spans.parquet`.
- Returned batches can exceed `BatchLimits` by the dictionaries of the origin
  columns: the dictionary values come with the batch, at most about 1 MiB for
  each of the seven origin columns (the size of a Parquet dictionary page), and
  the batches sliced off one Parquet batch share the same dictionary buffers (a
  `read_trace` or `read_rows` compacts each batch to the values its rows use;
  `scan` keeps whole dictionaries). The limits count the values of the rows.
- Because a rebuilt value can be thousands of times larger than its rope, the
  reader measures every batch it reads from Parquet in rebuilt bytes (from the
  piece lengths in the table, without reading any piece) and divides it so that
  every returned batch respects `BatchLimits::DEFAULT` in rebuilt value bytes.
  One row larger than the limit is a batch of its own. It then rebuilds one
  returned batch at a time. This holds for `read_trace`, `read_rows` and
  `scan`.
- Every call into the Parquet library, at open and on every read including
  each `Scan::next`, runs inside `std::panic::catch_unwind`. A panic (the
  library asserts and unwraps on damaged files) becomes `Error::Corrupt`
  naming the file, and a `Scan` that hit one ends. This relies on the build
  not using `panic = "abort"`. The reader holds no mutable state, so a caught
  panic leaves nothing half-updated.
- `read_rows_stored(first_row, row_count, projection)` returns the same rows with
  `attrs`, `events` and `links` as they are stored, ropes, and reads no piece;
  `nwdb_payload::rope::piece_ids(rope)` lists the pieces a rope refers to, and
  `piece_store()` gives the `PieceReader` that fetches a piece by id
  (`read_piece`, or `read_sorted` for many at once). This is the way to build
  something on the pieces, such as an index of their text, together with
  `WriterOptions::piece_observer` at write time. Ropes returned this way are not
  checked; a read that rebuilds them is.
- `read_trace` and `read_rows` read a row range with a Parquet row selection,
  so pages holding none of the rows are not fetched, and return batches whose
  dictionary columns hold only the values their rows use.
- Reads go one row group at a time, so a returned batch never spans row
  groups. A batch is also bounded by bytes: its row count for a group is
  `BatchLimits::DEFAULT.max_bytes` (32 MiB) divided by the group's average
  uncompressed row size, at least 1 and at most 8,192. A group with a few huge
  rows among many small ones can still exceed this, as the bound uses the
  average. This applies to `read_trace`, `read_rows`, `scan` and
  `scan_summary`.
- `scan` and `scan_summary` prune row groups by the `start_ns` statistics
  (found by Parquet column name, not by position in the Arrow schema) and do
  not filter rows; the caller filters. The Parquet footer these statistics come
  from is loaded at open without a checksum of its own, so one damaged byte in a
  statistic can hide a row group from a scan and only `verify` notices; this is a
  known limit of the span format (version 7, released), which is not changed for
  it. Log parts do not have it (see `logs.idx`). `scan` is lazy: it builds one group's
  reader at a time, so file errors surface from the iterator. `Scan` reports
  how many row groups were read and skipped.
- `scan_summary_rev` is the lazy, newest-first form of `scan_summary`: it
  yields one row group per call, starting with the group that holds the latest
  starts (the file is sorted by start, so the groups' order is the file's order
  reversed), and `next_upper_bound` gives the largest start the next group can
  hold, from the statistics, without reading it. A caller merging several
  parts uses it to leave a part unread until it can matter. The rows inside a
  group are still in ascending order, so a caller wanting descending order
  walks them backwards.
- A projection returns the requested columns in the requested order; an
  unknown or repeated column is `Error::InvalidArgument`.

## Text search

```rust
let rows = reader.search(&nwdb_textindex::parse("error \"rate limit\" -retry*")?,
                         &SearchLimits::default())?;
```

`PartReader::search(&Query, &SearchLimits) -> Result<Vec<u32>>` returns the
ascending rows whose text matches. A row's text is the union of the pieces its
raw columns refer to:

- A word (or a prefix) matches a row if **any** piece of the row has it.
- A phrase must lie **inside one piece**.
- `AND`, `OR` and `NOT` combine **sets of rows**, not of pieces: the two words
  of an `AND` may be in different messages of one span, and `-x` is every row
  of the part without a piece that has `x` (rows with no pieces included).

For each leaf of the query the index gives candidate pieces. Where the library
says the index alone cannot decide (a phrase; a word of more than 64 bytes),
each candidate piece is read once, in the order of its blocks
(`PieceReader::read_sorted`), and checked with `phrase_matches` /
`contains_token`. The confirmed pieces become rows through `text.rows`, which is
read one group at a time in ascending order of piece id, so a group is read once
per leaf however many of its pieces match, and united. Then
`nwdb_textindex::evaluate` combines the leaves. The set of all rows is built
only when the query contains a `NOT` or an `AND` with no operands (every row).

One query cannot hold a reader hostage. `SearchLimits` bounds, and a query over
a bound is `Error::InvalidArgument` saying which (the reader is unharmed):

| Limit | Default | What it bounds |
|---|---|---|
| `max_prefix_terms` | 1,024 | the terms a prefix may expand to |
| `max_confirm_bytes` | 256 MiB | the bytes of piece text read to confirm phrases and long words, over the whole query (a piece counts once per leaf that reads it) |
| `max_leaf_rows` | 10 million | the rows one leaf may produce; for a query with a `NOT`, also the rows the part may have, since the universe is built |

The count at the head of each list of `text.rows` is read before the list is
decoded: a list longer than `max_leaf_rows` is refused without being decoded,
and the rows collected so far are sorted and de-duplicated before a list is added
that would take them past twice the limit. So memory is about twice the limit in
row numbers (80 MB at the default) however many pieces match, and a piece shared
by a million rows costs nothing before the query is refused. A test pins the memory of a query over 300,000 matching
pieces with a limit of 100,000 rows, in a child process (4 MiB of growth).

A reader is shared by threads and holds no mutable state for a search. A damaged
`text.idx` or `text.rows` is `Corrupt` naming the file: the segments of the index
are checksummed the first time they are used, each group of `text.rows` every time
it is read, a row number outside the part is refused, and so is a document of
`text.idx` that is not a piece of the part. A search never returns
a wrong answer because of damage: a test damages every byte of the ends of both
files and a sample of the rest (truncation, extension, flipped bits) and
requires `Corrupt` from `open`, `verify` or the search, and the right rows
from any search that succeeds. A `text.idx` or `text.rows` of
another part is refused at open, naming the file, by its length or by its footer
checksum (see `traces.idx`), whatever its length; the counts of documents and
lists are checked as well, and every read of either file is checked against a
checksum that chains back to `traces.idx`.

`PartReader::text_stats()` reports the sizes of the two files and what they
cover. `PartReader::max_start_ns()` is the largest maximum in the statistics of
the `start_ns` column of the row groups, an upper bound for the walk of
`nwdb-engine`'s search over parts.

## Writing

The part of the writer that is not about traces, the Parquet main table with its
row groups, the payload sink that turns raw columns into ropes, the file digests
and the commit of the directory, is `RowsWriter` in `src/rows.rs`; `PartWriter`
adds the trace rules, the summaries and `traces.idx`.

Traces must arrive contiguously, though a trace may continue across batches,
and a trace that has ended must not come back (`Error::InvalidArgument`; the
rejected batch is not written and the writer stays usable). `write` takes
batches of raw values; for each row it asks the splitter for cuts, stores the
pieces and writes the ropes. Memory is one row group of ropes (bounded in
stored bytes), the de-duplication window (`WriterOptions::dedup_window_bytes`,
default 64 MiB) with the open piece block and the map over its pieces, the
length of every distinct piece in the compact form it has on disk (one to three
bytes each, at most `max_pieces` of them: 16 to 48 MB at the default ceiling,
for pieces under 16 KiB), held in a vector that doubles, so that the peak while
it grows is up to three times its length: **at most 3 bytes for each piece
under 128 bytes** (50 MiB at the default ceiling of 16,777,216 pieces), and
`pieces.idx` is written from that vector, not from a copy of it, plus 44 bytes of index entry, a trace summary, and a
16-byte finished-id entry per trace. It does not grow with the amount of unique
text: a test writes 120 MiB of text that never repeats through a 4 MiB window
and shows the peak resident memory stays within a few MiB of what 24 MiB of such
text took (with the text index and the row lists at 1 MiB; at their defaults
each adds up to its budget, 32 MiB, to the peak of a part being written), and
another that 3.5 million pieces of 12 bytes raise it by about 5 MiB over
what 0.7 million took (31 and 36 MiB in one run; before, with 16 bytes a piece for the life
of the part, 37 and 101 MiB). That test allows 3 bytes for each extra piece and
4 MiB besides. A part with no rows is refused, `window_ns` must be positive
(`InvalidArgument`), and dropping an unfinished writer removes its temporary
directory.

`finish` syncs each file, the temporary directory, renames it, and syncs the
parts directory. When `create` has to create the parts directory (and any
missing parents), it also syncs the parent of each directory it created, since
a new directory is not durable until its parent is synced.

Failure rules for the caller:

- After any error from `write` or `finish` other than `Error::Fatal`, the
  writer is unusable or consumed and its temporary directory is removed;
  use a new part id for the next attempt.
- If anything fails after the rename (the sync of the parts directory),
  `finish` returns `Error::Fatal`: the part may or may not be durable. Do not
  reuse the id; restart.

## Merging

```rust
let (meta, stats) = merge_parts(&[&oldest, &newer], parts_dir, part_id,
                                window_start_ns, window_ns, MergeOptions::default())?;
```

`merge_parts(inputs, parts_dir, part_id, window_start_ns, window_ns, options)`
takes open readers, oldest first, and writes the part a flush would have written
had it received all the rows of its inputs at once. It is a function and not a
type: a merge has no state a caller could use between its start and its end, and
the engine needs one call that either returns a finished part or leaves nothing.
It returns the `PartMeta` (with `level` from `MergeOptions::level`, default 1)
and `MergeStats`.

What the output is:

- The spans of a trace are adjacent, ordered by `(start_ns, span_id)`. Traces
  are ordered by `(the earliest start of the trace in any input, trace_id)`. A
  trace with rows in several inputs is one run. The trace index and the summary
  are built by the writer a flush uses; the summary of a trace is computed from
  its merged rows. The order in `spans.parquet` uses the inputs' index entries,
  which can count the start of a copy of a span that the merge then drops (the
  copy that arrived first may start later); such a trace's rows sit where that
  earlier start puts them, not where the kept rows' start would, while the
  summary file (sorted by the kept rows' `(start_ns, trace_id)`) and the trace
  index carry the kept rows' times.
- A `(trace_id, span_id)` that occurs more than once is kept once: the row with
  the smallest `arrival`; among equal values the row of the earlier input, and
  within one input its first row. So the order of the inputs matters only for
  rows with the same `arrival`. The others are
  `MergeStats::duplicates_dropped`. A row that differs in content but shares
  the ids of a row that arrived earlier loses to it, and the kept row keeps its
  own `arrival`.
- Every value of every kept row reads back byte for byte as the input returns
  it, including nulls, origins and ropes.
- The ordering of traces looks at the earliest start of any row of the trace in
  any input, also of a row that is dropped as a duplicate; the index entry and
  the summary describe the kept rows. A flush orders by the kept rows. The two
  differ only when a dropped duplicate started before every kept row of its
  trace, which a sender's retry (the same span again) never does, and the
  merge cannot know it without a pass over every row before it writes the first
  trace.

How it works:

- **Text is not rebuilt.** Rows are read as stored (`read_rows_stored`). A rope
  keeps its checksum (the CRC-32C of the value, which does not change) and has
  its piece references translated from the numbering of the input's store to the
  output's (`nwdb_payload::rope::translate`). A piece is read from an input store
  once, in the order of its blocks, and added to the output's store through the
  same path a flush uses, with the same de-duplication window
  (`WriterOptions::dedup_window_bytes`). Pieces go in by input and piece id, a
  flush's by row, so what the window still holds when a piece arrives differs:
  equal text that two inputs hold is stored once only if the first copy is still
  in the window when the second arrives, and `unique_bytes` of the output can be
  more or less than that of a flush of the same rows. What does hold: an input
  piece is never split, the output has no more pieces than its inputs together,
  and every piece of the output is referenced. The references are counted as the ropes are written, so `verify` finds the part
  consistent. Because the checksum is carried and not recomputed, a wrong
  translation is not trusted: a reader finds that the value does not rebuild
  to its checksum and returns `Corrupt` (`tests/merge.rs` swaps the pieces of a
  merged part and shows it).
- **The piece ceiling.** Text past `max_pieces` in a part is stored inline and
  cannot be searched, and a merge must not change what a search finds. The
  pieces of the inputs added up are an upper bound of the output's pieces, so
  `merge_parts` refuses with `Error::InvalidArgument`, before it writes
  anything, when that sum is more than `WriterOptions::max_pieces`; refusing on
  the bound, not on the exact count after de-duplication, is intended. A sum
  exactly at the ceiling is merged, and no piece of it goes inline. The caller
  chooses inputs that fit.
- The same writer. Rows go through the part writer's row groups, dictionary
  columns (`SpanBatchBuilder::append_from_with_raw`, the dictionaries of
  batches are merged by value), summary and index and file checksums. The
  writer takes batches whose raw columns already are ropes
  (`PartWriter::write_stored`, crate private); everything else is the code of a
  flush, and a flush's output did not change. The format version does not
  depend on how a part was made: a merged part is an ordinary part, its text
  index and row lists are built by the writer from the pieces and ropes it is
  given exactly as on a flush (a test merges parts and requires every search to
  give the rows, by trace id and span id, that the same search gives over the
  inputs), and `PieceObserver` hears of the output's pieces exactly as on a
  flush.
- **Chunks.** The distinct traces of all inputs are ordered first (24 bytes
  each; the inputs' indexes are sorted by trace id, so this is a merge of
  sorted lists). Then traces are taken in output order into a chunk until the
  estimated stored size of their rows reaches `MergeOptions::chunk_bytes`
  (default 32 MiB), or 524,288 rows; one trace is never split between chunks
  unless a chunk is only that trace. The size of a row is estimated from the
  average of its row group, so a group that mixes tiny and huge rows can make a
  chunk larger than the bound. For a chunk: (1) the keys (`span_id`, `start_ns`,
  `arrival`) of its rows are read, 40 bytes a row, each input's rows in coalesced runs;
  (2) duplicates are dropped and the rows are ordered as a flush orders them;
  (3) the rows are cut into units of about `chunk_bytes` (this is what bounds a
  trace larger than a chunk: it is processed in several units, in order) and for
  each unit the rows are read in full, again in runs (a gap of up to 32 rows is
  read through rather than skipped), their pieces are carried over and the rows
  are appended to the writer. The inputs are nearly in output order already
  (each is sorted by its own traces' starts), so the reading is close to
  sequential, with a few extra runs for traces that are split.

**Stopping.** `MergeOptions::stop` is an optional `Arc<AtomicBool>`. The merge
reads it before it verifies each input and before each chunk; when it is set,
the merge removes its temporary directory and returns `Error::Unavailable`,
which is not damage: nothing was changed and the merge may be run again.
Verifying one input, a chunk that has begun and the writer's `finish` are not
interrupted, so the wait for a stop is at most the longest of those.

Durability and failure are those of any part: the part is built in
`<id>.tmp`, every file is synced, the directory is renamed and the parts
directory synced; any error removes the temporary directory (a merge that
returns `Fatal` after the rename is the writer's case, and the id must not be
reused). The inputs are never modified; a merge only reads them, with
positioned reads, so other threads keep reading them (a test runs readers
against merges).

Damage: unless `MergeOptions::verify_inputs` is false, every input is first
checked in full: the length and CRC-32C of its four data files against its
index and every block of its piece store (`PartReader::verify` without the walk
over the ropes, which the checksum of `spans.parquet` makes redundant); the
cost is a sequential read of each input. Then everything the merge reads is
checked as it is read, with the reader's own checks. Any damage is
`Error::Corrupt` naming `merge input N` and the directory; no output is
produced and nothing is left behind. A damaged part cannot panic the merge.
`traces.idx` is read when a reader is opened, so damage to it is refused there.
An input of another format version is refused there too (`open` checks the
version first); a merge is only given open readers.

Memory, besides the chunk: 24 bytes per distinct trace for the order, 4 bytes
per piece of every input for the translation table, 40 bytes per row of the
chunk for its keys (at most 20 MiB, 2^19 rows, unless one trace has more rows than that), the
output batch (the chunk size, between 1 and 16 MiB), and what the writer
itself holds, which is what a flush holds: a row group, the de-duplication
window, one entry per trace written (index entry, summary, finished id) and one
or two bytes per piece. Nothing depends on the size of the inputs. Each input
has a small cost of its own (its open readers and buffers, about 0.5 to 1.5 MiB),
so a merge of more inputs raises the peak a little: measured with the same
data split over four and over eight parts, the peak rose by 30 to 32 MiB and by
34 to 37 MiB. `tests/merge_memory.rs` merges eight inputs (96 KiB of text left in
the row and 196 KiB cut into pieces per row) with a chunk and a window of 4 MiB in
a child process, once as eight traces stitched from all inputs and once as a
single trace, with inputs of half the size and of the full size, and compares the
peak resident memory (`VmHWM`) with that at the start of the merge: it must not
grow with the size.

Cost: a merge reads each input once for the keys (two small columns), once for
the rows, once for the pieces it needs, and once more for the up-front check; it
writes the output once. In a debug build, which is what the tests run, it
merged about 16,000 rows per second (spans without text, 40 parts into one, with
the check of the inputs). The
size of what it makes is that of a flush of all the rows at once: 40 parts of 48
spans (1,710,200 bytes in all, 120 row groups) became one part of 97,933 bytes
(5.7%) with one row group; eight parts of agent-shaped text (the same system
prompt and tools in each part, conversations that grow across them) became
13.7% of their size, and their 765,952 unique bytes of text 160,256.

## Format version

`FORMAT_VERSION` (7) is recorded in `PartMeta.format_version`, which the
manifest stores for every part, and in the header of `traces.idx`. The engine
checks the manifest's value and `PartReader::open` the index's, both before
looking at any Parquet file. It covers the columns of `spans.parquet` and
`summary.parquet`, their types and order, the meaning of the raw encodings
inside them (`attrs`, `events`, `links`, `resource`, `scope`), and the layout of
`traces.idx`, and the formats of `text.idx` and `text.rows`. It must be raised
on any change to those. A part with another
version is refused; there is no migration. History: 2 added the file lengths
and checksums to the index; 3 made the seven origin columns dictionary
columns; 4 stores `attrs`, `events` and `links` as ropes, adds `pieces.blk` and
`pieces.idx`, and records their lengths and checksums in the index header; 5
adds the CRC-32C of the rebuilt value to every rope that has a reference (the
rope tag `0x03` is followed by 4 bytes of checksum), and makes `open` compare the
CRC-32C of `pieces.idx` with the one in the index; 6 adds the length of the
rebuilt value to every rope that has a reference, after its checksum, and adds
the text index and the piece-to-rows lists, `text.idx` and `text.rows`, and
records their lengths and checksums in the index header (the header grows from
64 to 88 bytes); 7 adds the `arrival` column (`UInt64`, the last column) to
`spans.parquet`, adds the CRC-32C of each group to the group index of
`text.rows` (the id-list format version becomes 2), and records the footer
checksums of `text.idx` and `text.rows` in the index header (the header grows
from 88 to 96 bytes).

## Annotations: the record

An annotation is a score, a label or a comment attached to a trace, or to one
span of it, after the spans were written. This crate defines the record and its
encoding (`Annotation`, `encode_batch`, `decode_batch`); the annotation part
file (`annotations.nwa`, format version `ANNOTATION_FORMAT_VERSION` = 1) is
described in the next section.

**Identity.** `(trace_id, span_id, name, source)`. `Annotation::identity_cmp`
orders by trace id, then span id (no span id first), then the bytes of the name,
then the bytes of the source. Of all records with one identity the one with the
largest `arrival` (the number of the log record that brought it) is the one
shown; if it has the delete flag there is no annotation. Time is not part of the
identity.

**Limits.**

| Field | Rule |
| --- | --- |
| `trace_id` | not all zeros |
| `span_id` | if present, not all zeros |
| `name` | 1 to 128 bytes (`MAX_NAME_BYTES`), UTF-8, no control characters |
| `source` | 0 to 128 bytes (`MAX_SOURCE_BYTES`), same rule |
| `label` | if present, 1 to 256 bytes (`MAX_LABEL_BYTES`), same rule |
| `comment` | if present, 1 to 4096 bytes (`MAX_COMMENT_BYTES`), UTF-8; control characters other than `\n` and `\t` refused |
| `value` | if present, finite (no NaN, no infinity) |
| not a delete | at least one of `value` and `label` (a comment alone is not an annotation) |
| a delete | none of `value`, `label`, `comment` |
| items per log record | 1 to 1000 (`MAX_BATCH_ITEMS`) |

Control characters are those for which `char::is_control` is true. Lengths are
in bytes.

**Record.** All integers little-endian.

```
trace_id[16] | flags u8 | span_id[8] if flag 1 | arrival u64 (part blocks only)
| time_ns i64 | name_len u8, name | source_len u8, source
| value f64 bits if flag 4 | label_len u16, label if flag 8
| comment_len u16, comment if flag 16
```

Flags: 1 has a span id, 2 delete, 4 has a value, 8 has a label, 16 has a
comment. Bits 5 to 7 are reserved and must be zero. The encoding of a valid
record is unique, so decoding and encoding again gives the same bytes.

**Log record body.** `count u16` (1 to 1000), then that many records without
`arrival`. The log record's own number is the `arrival` of every item in it;
`decode_batch(body, arrival)` stamps it. The decoder is strict and returns
`Corrupt` for a count of 0 or over 1000, a truncated or over-long body, a flag
bit that is reserved, text that is not UTF-8, a record `validate` refuses, or an
identity that occurs twice in one body. It reserves memory only for as many
records as the body's bytes can hold. `encode_batch` returns `InvalidArgument`,
and writes nothing, for the same faults.

## Annotations: the part

An annotation part holds annotation records (see above) of one time window, one
record per identity, in one file. It is the form annotations take once they have
left the log. A part directory is `parts/<20-digit id>/` and holds one file,
`annotations.nwa`; `PartMeta.kind` is `Annotations`.

**Layout.** All integers little-endian.

```
blocks, back to back from offset 0: each a zstd level-3 frame of whole records
        (the record encoding with arrival)
block table, B entries of 36 bytes:
        first_trace_id[16] | offset u64 | clen u32 | ulen u32 | crc32c(compressed bytes) u32
footer, 80 bytes:
  0 magic "NWAN" | 4 version u32 = 1 | 8 part_id u64 | 16 window_start_ns i64 | 24 window_ns i64
 32 records u64 | 40 traces u64 | 48 blocks B u64 | 56 min_time_ns i64 | 64 max_time_ns i64
 72 crc32c(block table) u32 | 76 crc32c(footer[0..76]) u32
```

Records are in strictly increasing identity order (`identity_cmp`) across the
whole file, and there is at most one record per identity. A block is closed once
it holds at least 16 KiB of uncompressed records; a record never crosses a
block. A block's `ulen` is at most 32 KiB, a limit the reader enforces; the
largest record is under 5 KiB, so a writer stays far below it. `first_trace_id`
is the trace id of the block's first record. A trace can span several blocks, and
then several consecutive blocks have it as first key.

The blocks, the block table and the checks and lookup over them are in
`src/blocks.rs`, shared with any file laid out this way.

**`PartMeta` of an annotation part.** `rows` is the number of records, `traces`
the number of distinct trace ids, `min_start_ns` and `max_end_ns` the smallest
and largest `time_ns`, the window as given to the writer, `files` the one file
and its length, `payload` zero, `format_version` 1.

**The writer.** `AnnotationWriter::create` makes `<id>.tmp`; `append` refuses
(`InvalidArgument`, writer still usable) a record `validate` refuses and one
whose identity is not strictly greater than the previous one's; `finish` closes
the last block, writes the table and the footer, syncs the file, syncs the
directory, renames it into place and syncs the parts directory, as `PartWriter`
does. A part without records is refused and nothing is left behind; a writer
dropped without `finish` removes its temporary directory. A failure after the
rename is `Fatal`: the part may or may not be durable, do not reuse its id.

**Open checks**, in this order, each `Corrupt` (a missing file as well, through
`Error::part_file_open`):

1. the file has at least 80 bytes and the footer starts with the magic;
2. the version, through `check_annotation_format_version`, before any checksum
   is looked at: a file of another version is refused as such, whatever else is
   wrong with it (there is no migration; a reader of version 1 refuses every
   other version);
3. the footer's checksum;
4. `part_id`, `window_start_ns` and `window_ns` equal those of the `PartMeta`
   given. This binds the file to its part: the file of another part, even one of
   equal length and equal records, is refused;
5. the file's real length equals `meta.files["annotations.nwa"]`, and the table
   the footer declares (36 x B plus the footer's 80 bytes) fits in it. Both are
   decided before anything sized by the file's content is allocated, so a long
   or sparse file that the manifest does not describe is refused without reading
   its table;
6. the table is read; the file's length equals the sum of the `clen` plus
   36 x B plus 80;
7. the table's checksum;
8. blocks are contiguous from offset 0 (each `offset` is the end of the one
   before);
9. first keys do not decrease;
10. every `ulen` is 1 to 32 KiB and every `clen` 1 to 64 KiB;
11. B is at least 1;
12. the footer's record count, trace count and time range equal the `PartMeta`'s.

**Read checks**, for every block read, in this order: the CRC of the compressed
bytes; decompression into exactly `ulen` bytes (the buffer is sized by the table,
never by what the frame says, and a frame that holds more or fewer bytes is
`Corrupt`); then strict decoding: every record decodes and passes `validate`,
the block ends exactly after a record, identities increase strictly inside the
block and from the last record of the block before, and the block's first trace
id is the table's. A cursor that has failed returns the error once and then the
end.

**`verify`** reads every block with those checks and then compares the number of
records, of distinct traces and the smallest and largest `time_ns` with the
`PartMeta`; these are what open could not check.

**Lookup.** `cursor(Some(trace))` binary-searches the first keys and reads the
blocks that can hold the trace: block `i` can when `first_i <= trace <=
first_(i+1)` (the last block when `first_i <= trace`). That is the blocks the
trace spans, plus the one before the first of them when the trace is a block's
first key; an id that is not stored reads at most one block.

**Latest and merge.** Of all records with one identity the one with the largest
`arrival` wins; on a tie the earlier input. `Latest` yields the winners of
several cursors and of one more input held in memory (the last input), in
identity order, deletes included. `merge_annotation_parts` merges parts of one
window into one part with it. **A delete that wins is written to the output.**
An older version of the same identity can be in a part of another time window,
which this merge does not see; if the delete were dropped that version would
become the winner again. `AnnotationMergeStats::superseded`
counts the records of the inputs that are not in the output. Inputs of another
window than the one given, or no input, are `InvalidArgument`. Every input is
verified first. The stop flag is looked at before each input is verified and
after every 64 output blocks; when it is set the temporary directory is removed
and the result is `Unavailable("the merge was stopped")`.

**Memory.** An open reader holds the file, the metadata and the table: 36 bytes
per block, nothing per record or per trace. A cursor holds one compressed block
(up to 64 KiB) and one decompressed block (up to 32 KiB), the last identity it
returned, and one record. `Latest` and a merge hold that for each input, one
record per input, and, for a merge, the writer's open block (under 21 KiB) and
its table, 36 bytes per output block. Tests pin these: the table of two parts of
equal block count and very different record sizes is the same size, and the peak
resident memory of a merge of eight inputs does not grow when the inputs are four
times larger.

**Limits.** At most 32 KiB uncompressed per block; the most blocks are those
that fit in a file (the table is read whole at open: 36 bytes per block, 36 MiB
for a million blocks, about 16 GiB of records). A part has at most one record per
identity, so a record is replaced by writing a later arrival into another part
and merging, never in place.

**Format version.** `ANNOTATION_FORMAT_VERSION` = 1, in the footer and in
`PartMeta.format_version`. A reader that finds another version returns `Corrupt`
naming the version found and the one understood, before it looks at anything else
in the footer, and never guesses at the rest of the file.

## Logs: the part

A log part holds the log records of one time window. It is written by
`LogPartWriter` and read by `LogPartReader`, siblings of `PartWriter` and
`PartReader` that share the table writer, the piece store, the text files and
their search, and the blocks of the trace index with them
(`src/rows.rs`, `src/blocks.rs`, `src/spill.rs`, `src/search.rs`,
`src/reader.rs`). `PartMeta.kind` is `Logs`. The code is in `src/logs/`.

### Files

A log part directory holds exactly these six files.

| File | What it is |
|---|---|
| `logs.parquet` | the log table, `nwdb_core::log_schema()`, one row per record |
| `logs.idx` | the trace index: `(trace id, row)` blocks, the block table and a footer that binds every other file to the part |
| `pieces.blk`, `pieces.idx` | the piece store, as in a span part |
| `text.idx`, `text.rows` | the text index and the lists of rows of each piece, as in a span part; the rows are rows of `logs.parquet` |

### `logs.parquet`

The columns, in order:

| Column | Type | Meaning |
|---|---|---|
| `time_ns` | `Int64` | the time the record is filed and sorted by |
| `time_unix_nano` | `Int64` | as sent |
| `observed_time_unix_nano` | `Int64` | as sent |
| `severity_number` | `Int32` | as sent |
| `severity_text` | `Utf8`, nullable | |
| `body` | `LargeBinary` rope, nullable | the serialized `AnyValue`, no length prefix; null if the record had none |
| `attrs` | `LargeBinary` rope | length-prefixed `KeyValue` messages, as in the span table |
| `dropped_attributes_count` | `UInt32` | |
| `flags` | `UInt32` | |
| `trace_id` | `FixedSizeBinary(16)`, nullable | |
| `span_id` | `FixedSizeBinary(8)`, nullable | |
| `event_name` | `Utf8`, nullable | |
| the seven origin columns | dictionary | as in the span table |
| `arrival` | `UInt64` | the number of the log record the row arrived in |
| `seq` | `UInt32` | the row's position in that log record |

Rows are in strictly increasing order of `(time_ns, arrival, seq)` and every
`time_ns` lies in the part's window, `window_start_ns <= time_ns <
window_start_ns + window_ns`. The writer refuses anything else, so a reader may
rely on both, and the Parquet statistics of `time_ns` give each row group's range
of times.

The Parquet settings are those of the span table, chosen by column name; a log
column that has a span counterpart is set as it is. `body` is set as `attrs`: no
statistics, no dictionary, zstd level 6. `time_ns` is set as `start_ns`: page
statistics, delta binary packed, no dictionary. `time_unix_nano`,
`observed_time_unix_nano` and `seq` are delta binary packed without a dictionary,
`arrival` is as for spans, `trace_id` and `span_id` are plain. Row groups and
pages are as for spans.

### `logs.idx`

All integers little-endian.

```
blocks:  back to back from offset 0: each a zstd level-3 frame of 20-byte records,
         trace_id[16] | row u32, strictly increasing by (trace_id bytes, row) across
         the file; a block closes once it holds 16,384 bytes or more, so it has at
         most 16,400; its ulen is at most 32 KiB, a limit the reader enforces
table:   B entries of 36 bytes, the table of the annotation part:
         first_trace_id[16] | offset u64 | clen u32 | ulen u32 | crc32c(compressed bytes) u32
         (B may be 0)
footer:  168 bytes
   0  magic "NWLG"                 4  version u32 = 1            8  part_id u64
  16  window_start_ns i64         24  window_ns i64             32  rows u64
  40  traces u64                  48  entries u64               56  blocks B u64
  64  min_time_ns i64             72  max_time_ns i64
  80  logs.parquet | 92 pieces.blk | 104 pieces.idx | 116 text.idx | 128 text.rows
      each: length u64, crc32c u32 (pieces.idx: of every byte but its last four, as in
      traces.idx)
 140  footer checksum of text.idx u32          144  footer checksum of text.rows u32
 148  crc32c(block table) u32                  152  tail of logs.parquet: offset u64
 160  crc32c(logs.parquet[offset..end]) u32    164  crc32c(footer[0..164]) u32
```

The tail of `logs.parquet` is what the open reads first: the page indexes of every
column chunk, which come after the last row group, and the Parquet footer after them,
to the end of the file (`offset` is the smallest start of a column or offset index in
the file, or 0 if there are none). Row group pruning trusts the time statistics in
that footer, so the open checks this checksum before the library sees the bytes,
from the same read, and a mismatch is `Corrupt` naming `logs.parquet`. The writer
reads the tail back from the file it has just closed to compute it. This layout of
the footer has never been written by a released build, so the format version stays 1.

`entries` is the number of rows that have a trace id, one record each, and
`traces` the number of distinct trace ids among them. Rows with no trace id are
in no block, so a part of such rows has none (a file of just the footer). `rows`,
`traces`, `min_time_ns` (the first row's) and `max_time_ns` (the last's) are those
of the `PartMeta`. A trace can span several blocks, and then several consecutive
blocks have it as first key. The footer is the one place that holds the lengths
and checksums of the other five files, as `traces.idx` does for a span part; the
footer checksums of `text.idx` and `text.rows` cover their directory and group
index, which hold the checksum of every segment and group (see `traces.idx`).

**`PartMeta`.** `rows` is the number of rows, `traces` the number of distinct
non-null trace ids, `min_start_ns` and `max_end_ns` the smallest and largest
`time_ns`, `files` the six files with their lengths, `payload` the totals of the
piece store, `format_version` `LOG_FORMAT_VERSION`.

### The writer

`LogPartWriter::create(parts_dir, part_id, window_start_ns, window_ns, options)`
makes `<id>.tmp`. `write` takes batches with the log schema and refuses with
`InvalidArgument`, before anything of the batch is written and with the writer
still usable: a batch with a row whose `time_ns` is outside the window, a row
whose key is not greater than the one before it (across batches as well), a batch
that would take the part past 10,000,000 rows, and a batch of another schema. An
empty batch is nothing. `finish(level)` sorts the `(trace id, row)` pairs, writes
the blocks, the table and the footer, syncs, renames the directory into place and
returns the `PartMeta`; a part of no rows is refused, a failure before the rename
leaves nothing behind, and one after it is `Fatal` (the part may or may not be
durable: do not reuse its id). A writer dropped without `finish` removes its
temporary directory.

The caller must hand over rows in order and inside the window; the writer does not
sort and does not split. A flush sorts its rows by `(time_ns, arrival, seq)`, cuts
them at window boundaries and at 10,000,000 rows, and writes each cut as a part.

**`min_piece_bytes`.** Log parts are written with `min_piece_bytes` of 1: the
writer sets it whatever `WriterOptions` says, so that a body such as `timeout` is a
piece and is searchable. Every other option is used as given, and the splitter
decides what is cut (`RawColumn::Body` is the body column's). The 10,000,000-row cap
is a constant (`MAX_LOG_PART_ROWS`), not an option. It keeps a part searchable: a
search with a negation, or a leaf of more rows than `SearchLimits::max_leaf_rows`, is
refused on a part of more rows than that limit, 10 million by default.

**Memory.** What a span writer holds for its table, piece store and text files, plus
the pairs of `(trace id, row)` of the rows that have a trace id, 20 bytes each, within
`row_list_budget_bytes` (the option of the text row lists, used once for each); the
rest is in run files in the temporary directory, merged at `finish`, so the files do
not depend on the budget. It does not grow with the number of rows.

### The reader

`LogPartReader::open(part_dir, meta)` first checks the `PartMeta` itself, each as
`Corrupt`: its kind is logs, and its `format_version` is `LOG_FORMAT_VERSION` (through
`check_log_format_version`, so the message is the version message). Then it checks, in
this order, each as `Corrupt` naming the file (a missing file as well):

1. `logs.idx` ends in a footer, and the footer starts with the magic;
2. the version, through `check_log_format_version`, before any checksum: a part of
   another version is refused as such, whatever else is wrong with it;
3. the footer's checksum;
4. `part_id`, `window_start_ns` and `window_ns` are those of the `PartMeta`: the file of
   another part, even of equal length and rows, is refused;
5. the file's length is `meta.files["logs.idx"]`, and the table the footer declares
   (36 x B plus 168) fits in it; both are decided before anything sized by the file's
   content is allocated;
6. the blocks, the table and the footer add up to the file (the `clen` sum plus
   36 x B plus 168);
7. the table's checksum;
8. blocks are contiguous from offset 0;
9. first keys do not decrease;
10. every `ulen` is 1 to 32 KiB and every `clen` 1 to 64 KiB;
11. the footer's rows, traces, `min_time_ns` and `max_time_ns` are the `PartMeta`'s;
    entries are at most rows and traces at most entries; every `ulen` is a multiple of
    20 and they add up to 20 x entries (these two come from the table alone, no block
    is read);
12. the length of each other file is the one the footer records and `meta.files`
    lists, before the file is read; `pieces.idx` has the checksum the footer records (it holds the checksum of
    every piece block); `text.idx` and `text.rows` have the footer checksums recorded
    and as many documents and lists as the part has pieces; `logs.parquet` has the
    checksum the footer records for its tail (checked from the bytes the open reads for
    the Parquet metadata, before the library parses them), the log schema and as many
    rows as the `PartMeta`.

**Read checks**, for every block of `logs.idx` read: the CRC of the compressed bytes;
decompression into exactly `ulen` bytes (the buffer is sized by the table, never by
what the frame says); whole records; the records increase strictly inside the block
and the block ends before the next one starts (or starts after the one before it
ends); every row is below the part's row count; the first record's trace id is the
table's. Every row `trace_rows` returns is then read from `logs.parquet` with its
`trace_id`, and a row that holds another trace is `Corrupt` naming `logs.idx`.

**`verify`** re-reads `logs.parquet`, `pieces.blk` and `pieces.idx` against the lengths
and CRC-32Cs of the footer, every piece block, both text files in full, every rope of
every row (each must be well formed, name pieces that exist, rebuild to the checksum it
carries, and together refer to the bytes the store records), and every block of
`logs.idx` with its checks, the order of its records across the file, and its entry and
trace counts against the footer. Last it reads the `trace_id` column of
`logs.parquet` once, in batches of at most 65,536 rows, and compares it with the index
through the count and an order-independent sum of hashes of `(trace id, row)` of the
rows that have a trace id: an index that is consistent in itself but files a row under
another trace, or leaves one out, is `Corrupt` naming `logs.idx`. A lookup alone cannot
see such an index; `verify` does. It reads the handles the reader holds open.
Nothing runs `verify` on a log part on its own: a merge checks its inputs' files
(`verify_inputs`, which does not make this comparison) and builds the output's
index from the table, so a merge also repairs such an index. An index that
disagrees with its table, which only a writer bug or a crafted file can produce,
gives short trace lookups until that part is merged; a lookup never returns a
row of another trace, because every row it returns is checked against the table
(`Corrupt`).

**Reading.**

- `groups_rev(from_ns, to_ns)` lists the row groups whose `time_ns` statistics overlap
  the inclusive range, newest first, each as its row range and the largest `time_ns`
  its statistics allow (`i64::MAX` if it has none); a group without statistics is kept.
  It reads no data page and no block. The caller reads rows with `read_rows` and filters
  them.
- `read_rows(first, count, projection)` returns the rows with `body` and `attrs`
  rebuilt, in batches within `BatchLimits::DEFAULT`; `read_rows_stored` returns the two
  columns as stored (ropes) and reads no piece.
- `read_selected(rows, projection)` returns the strictly ascending rows in one pass over
  the table: a page that holds none of them is not read, each other page is decoded once,
  and `body` and `attrs` are rebuilt for the selected rows only. Memory is the selected
  rows' values plus one page of each column read, never the rows skipped.
- `value_bytes(rows)` returns, for strictly ascending rows, what each takes once
  rebuilt, in one pass: the measure of `BatchLimits` for a row read alone, which is the
  lengths of the strings and binaries, and for each origin key 4 bytes and the length of
  the value it names. A row is measured the same whichever rows are asked for with it.
  It works on the ropes and the piece lengths, so it reads no piece.
- `trace_rows(trace, last)` returns the last `last` rows of a trace in ascending order,
  which are its newest. It binary-searches the table, reads the trace's blocks from the
  last and stops when it has `last` rows. Rows with no trace id are never listed. A
  trace in no block reads at most one block.
- `trace_rows_below(trace, below, max)` returns the newest `max` rows of a trace whose row
  is below `below` (all, if `None`), ascending: a window of the trace, walked newest first
  by passing the first row of one window as `below` of the next. The rows of a trace are
  consecutive in the index, so it finds the end of the window by a binary search over the
  trace's blocks (one block read for each step; none without `below`), reads blocks
  backwards from there and stops at `max` rows. `trace_rows(trace, last)` is the same with
  no `below`.
- `search_counted(query, limits)` is the search of a span part over the pieces of `body`
  and `attrs`, with rows of `logs.parquet`; see [Text search](#text-search).

**Memory.** An open reader holds the files, the Parquet footer and offset index of
`logs.parquet`, the length of each piece, the directories of the text files, and the
block table of `logs.idx`: 36 bytes per block, about 0.04 bytes per row that has a trace
id. It holds nothing per row. `trace_rows` holds one compressed and one decompressed
block and the rows it returns (4 bytes each, and 16 more while it checks them), so its
memory is bounded by `last`, or by `max` for `trace_rows_below`, whatever the trace holds. Tests pin these: an open reader of 60,000 rows is no larger
than one of 2,000 rows by more than the growth of the table and of the page index, and a
lookup of the newest 10 rows of a trace of 60,000 holds a small fraction of what the
lookup of all of them does.

**Limits.** 10,000,000 rows per part; `max_pieces` per part; a body or an attribute up
to the size of the request that carried it; at most 32 KiB uncompressed per block of
`logs.idx`. Nothing runs `verify` on a log part on its own, so a trace index
that disagrees with its table (a writer bug or a crafted file) gives short trace
lookups until the part is merged, which rebuilds the index from the table.

**Format version.** `LOG_FORMAT_VERSION` = 1, in the footer and in
`PartMeta.format_version`. A reader that finds another version returns `Corrupt` naming
the version found and the one it reads, before it looks at anything else in the footer,
and does not guess at the rest of the file. It must be raised on any change to the
columns of `logs.parquet`, their types, order or encodings, the meaning of the raw
encodings in them, the layout of `logs.idx`, or the formats of the shared files
(`pieces.*`, `text.*`) as a log part uses them. There is no migration.

### Merging

`merge_log_parts(inputs, parts_dir, part_id, window_start_ns, window_ns, options)` takes
open `LogPartReader`s and writes one log part with all their rows, with the
`MergeOptions` of the span merge (`writer`, `chunk_bytes`, `level`, `verify_inputs`,
`stop`) and the same `MergeStats` (`duplicates_dropped` is always 0 and
`traces_stitched` is not computed).

- **Order.** A k-way merge of the inputs' rows on `(time_ns, arrival, seq)`. The output
  is the part that writing the same rows at once would give: its rows, trace lookups,
  row groups and search answers are those of such a part; piece ids may differ.
- **What it never does.** It does not de-duplicate, drop or move a row, and it does not
  cross windows: every input's window must lie inside the output's, so every row does.
  `(arrival, seq)` is unique by construction, so two rows with the same key (in two
  inputs, or out of order in one) are an error: the writer refuses the batch with
  `InvalidArgument`, the merge fails and nothing is written.
- **Refusals before anything is written**, as `InvalidArgument`: no inputs, more than
  65,535, `chunk_bytes` of 0, an input's window not inside the output's, rows that add up
  to more than 10,000,000, and pieces that add up to more than `writer.max_pieces` (the
  sum is an upper bound of the output's, and a part past the ceiling would store text
  inline, where search cannot find it).
- **Inputs** are verified before use as the span merge verifies its inputs
  (`logs.parquet`, `pieces.blk`, `pieces.idx` against the footer's checksums, every piece
  block, every block of `logs.idx`); damage is `Corrupt` naming the input by its position
  and directory and the file. The stop flag is read before each input is verified and
  before each run; when set the merge returns `Unavailable("the merge was stopped")`,
  removes its temporary directory and may be run again. Any error leaves nothing behind.
- **How.** Each input is read as stored (`read_rows_stored`) in runs of about
  `chunk_bytes / inputs` bytes, sized by the average row of the row group. A run's pieces
  are carried into the output's piece store and its ropes translated by the code the span
  merge uses (`carry.rs`), so text is not rebuilt, each piece is copied once, and text the
  inputs share is stored once as far as the dedup window reaches. A run is merged only as
  far as the other inputs' loaded rows allow; an input is read again when its run is used
  up.
- **Memory.** About `chunk_bytes` in all for the runs, the output batch (at most
  `chunk_bytes`, between 1 and 16 MiB), 4 bytes per piece of every input for the
  translation tables, and what the writer holds. Nothing per row, whatever the size of
  the inputs; a test measures the resident peak of a child process for inputs of two sizes.

## Metrics: the part

The writer, the reader and the merge are in `src/metrics/`, laid out as
`src/logs/`. The column encodings are the ones a measurement on generated
metric data chose (`experiments/expE`, with its addendum on series order:
`time_ns` has no dictionary, see "Writer properties").

A metric part holds the points of one metric window (`METRIC_WINDOW_NS`, 2
hours) in three files. `PartMeta.kind` is `Metrics`; `rows` is the number of
points, `traces` the number of series rows, `min_start_ns` and `max_end_ns` the
smallest and largest point time, and `payload` is empty.

| File | What it is |
|---|---|
| `series.parquet` | `nwdb_core::series_schema()`, one row per series, in strictly increasing order of `(name, kind, temporality, monotonic, unit, series_id)` |
| `points.parquet` | `nwdb_core::points_schema()`, one row per point, with no series column: the rows follow the series rows, then time strictly increasing within a series |
| `metrics.idx` | the stream directory: blocks, the block table and a footer that binds the other two files to the part |

There is no piece store and no text index: attributes stay in `attrs` as
received. `first_point` of a series row is the running sum of the `points` of
the rows before it, from 0; the writer refuses anything else. A series is
listed once per part; the same series in two parts needs nothing beyond its
hash, and reads merge parts by `series_id`.

**Why sorted by name first.** One metric is then contiguous in both files, so
a query reads one range, and a listing needs only the directory. Sorting by the
hash alone would scatter a metric.

**Duplicates.** A point has an identity, `(series_id, time_ns)`. Equal keys are
duplicates: one copy is kept, at flush, at merge and on every read. A merge keeps
the copy of the earliest input (by part id) and counts the others in
`MergeStats::duplicates_dropped`.

### `metrics.idx`

A stream is a metric of one name, kind, temporality, monotonic flag and unit. The
file is zstd-3 blocks of directory records (the block layer of `logs.idx`,
unchanged, keyed by 16 bytes), the block table, then a footer. All integers are
little-endian.

```
record: name_len u16 | name | kind u8 | temporality u8 | monotonic u8 | unit_len u16 | unit |
        first_series u64 | series u64 | first_point u64 | points u64 | min_time i64 | max_time i64
key of a record: the first 16 bytes of name, zero-padded
table:  one 36-byte entry per block: key[16] | offset u64 | clen u32 | ulen u32 | crc32c u32
footer: 136 bytes
   0 "NWMT"      4 version u32 = 1   8 part_id u64     16 window_start i64   24 window_ns i64
  32 points u64  40 series u64       48 streams u64    56 blocks u64         64 min_time i64
  72 max_time i64
  80 series.parquet length u64 + crc32c u32   92 points.parquet length u64 + crc32c u32
 104 table crc u32
 108 series.parquet tail offset u64 + tail crc u32
 120 points.parquet tail offset u64 + tail crc u32
 132 crc32c of footer[0..132]
```

A name and a unit are at most 1,024 bytes each (the decoder rejects longer
ones), so a record is at most 2,103 bytes and always fits a block. Records are
strictly increasing by `(name, kind, temporality, monotonic, unit)`; the series
and point ranges are contiguous from 0 and cover the files.

**Open checks**, in this order: magic; version (before anything else, with a
message naming the version found and the one read); footer checksum; part id and
window equal the `PartMeta`'s; the length equals `meta.files`; blocks, table and
footer add up to the file; table checksum; blocks contiguous; keys do not
decrease; every `ulen` and `clen` in bounds; points, series, minimum and maximum
time equal the `PartMeta`'s; then each Parquet file's length and tail checksum
against the footer, its schema, and its row count equal to `series` and `points`.

**Read checks.** Per directory block: checksum, exact `ulen`, records that parse
exactly to the block's end, order across blocks, ranges within the totals. Per
stream read: every series row's identity columns equal the record's,
`series_id` strictly increasing, `first_point` chained. A read of points
(`point_rows`) checks only that each `time_ns` is inside the part's time range;
that point times strictly increase within a series and stay inside the window
is checked by `verify`. Any mismatch is `Corrupt` naming the file. `verify`
checks the checksums of every file, walks the directory, and checks the
series-to-points chain over all rows.

### The API

```rust
pub const METRIC_FORMAT_VERSION: u32 = 1;
pub const SERIES_FILE: &str = "series.parquet"; pub const POINTS_FILE: &str = "points.parquet";
pub const METRIC_INDEX_FILE: &str = "metrics.idx";
pub const MAX_METRIC_NAME_BYTES: usize = 1024; pub const MAX_METRIC_UNIT_BYTES: usize = 1024;
pub fn check_metric_format_version(found: u32) -> Result<()>;
pub struct SeriesRow<'a> { pub name: &'a str, pub kind: u8, pub temporality: u8, pub monotonic: bool,
    pub unit: &'a str, pub series_id: [u8; 16], pub description: Option<&'a str>,
    pub metadata: Option<&'a [u8]>, pub origin: Origin<'a>, pub attrs: &'a [u8] }
pub struct MetricPartWriter;
impl MetricPartWriter {
    pub fn create(parts_dir: impl AsRef<Path>, part_id: u64, window_start_ns: i64, window_ns: i64,
        options: WriterOptions) -> Result<Self>;
    pub fn series(&mut self, row: &SeriesRow<'_>) -> Result<()>;   // starts the next series
    pub fn points(&mut self, batch: &RecordBatch) -> Result<()>;   // points_schema; appends to the current series
    pub fn finish(self, level: u8) -> Result<PartMeta>;
}
pub struct StreamEntry { pub name: String, pub kind: u8, pub temporality: u8, pub monotonic: bool,
    pub unit: String, pub first_series: u64, pub series: u64, pub first_point: u64, pub points: u64,
    pub min_time_ns: i64, pub max_time_ns: i64 }
pub struct ReadCounters { pub files_opened: u64, pub blocks_read: u64, pub series_ranges: u64,
    pub point_ranges: u64, pub series_rows_read: u64, pub point_rows_read: u64 }
pub struct MetricPartReader;
impl MetricPartReader {
    pub fn open(part_dir: impl AsRef<Path>, meta: &PartMeta) -> Result<Self>;
    pub fn meta(&self) -> &PartMeta;  pub fn verify(&self) -> Result<()>;
    pub fn streams(&self, after: Option<&str>, each: &mut dyn FnMut(StreamEntry) -> Result<bool>) -> Result<()>;
    pub fn find(&self, name: &str) -> Result<Vec<StreamEntry>>;
    pub fn series_rows(&self, first: u64, count: u64, projection: Option<&[&str]>) -> Result<Vec<RecordBatch>>;
    pub fn stream_series(&self, stream: &StreamEntry, projection: Option<&[&str]>) -> Result<Vec<RecordBatch>>;
    pub fn point_rows(&self, first: u64, count: u64, projection: Option<&[&str]>) -> Result<Vec<RecordBatch>>;
    pub fn reads(&self) -> ReadCounters;
}
pub fn merge_metric_parts(inputs: &[&MetricPartReader], parts_dir: &Path, part_id: u64,
    window_start_ns: i64, window_ns: i64, options: MergeOptions) -> Result<(PartMeta, MergeStats)>;
```

Details of the API:

- `series_rows` and `point_rows` are plain reads of a
  row range; `stream_series` reads the series rows of one stream as one range
  and makes the per-stream read checks of the identity, the order of
  `series_id` and the chain of `first_point` against the directory record.
  The check of a point's time against its series needs the series boundaries,
  so it is made by `verify`; a `point_rows` read checks that each `time_ns` it
  returns is inside the part's time range.
- `ReadCounters` has the fields shown. A range is one call of a read method
  (it may cross row groups). `files_opened` is 3 and stays 3: no read opens a
  file again. `verify` is not counted.
- The writer takes the first row of a series from `series`, and the counts
  `first_point` and `points` from the points that follow, so a series has no
  count to get wrong; what the writer refuses is a series with no points
  (when the next series starts, and at `finish`), points before any series,
  and a part with no points.
- `WriterOptions::row_group_rows` does not apply to metric tables: their row
  groups close at 1,048,576 rows (the measured value) or at
  `WriterOptions::row_group_bytes`, whichever comes first.

### Writer properties

`metric_parquet_props` (in `src/rows.rs`) is what the measurement chose:
zstd 3 for every column (6 for `attrs`), row groups of at most 1,048,576 rows
(and at most `row_group_bytes`, below), pages
of 65,536 rows, page statistics off (no column index), the offset index on,
chunk statistics on except for the raw binary columns, a dictionary page
limit of 4 MiB.

| Column | Encoding |
|---|---|
| `time_ns` | BYTE_STREAM_SPLIT, no dictionary. Adjacent series share their times, so the split bytes and zstd are about half the size of a dictionary (0.32 against 0.59 bytes a point), and there is no dictionary size to outgrow |
| `start_ns` | dictionary, with BYTE_STREAM_SPLIT as the fallback: a dictionary that outgrows its page continues as byte-stream-split, not PLAIN |
| `flags`, `bounds`, `scale`, `zero_threshold`, `positive_offset`, `negative_offset` | dictionary |
| `int_value`, `double_value`, `sum`, `min`, `max` | BYTE_STREAM_SPLIT |
| `count`, `zero_count`, bucket and quantile lists, `exemplars` | PLAIN |
| series table: `first_point` | DELTA_BINARY_PACKED (256 per block, 4 miniblocks) |
| series table: `series_id`, `attrs`, `metadata` | PLAIN |
| series table: identity and origin columns, `kind`, `temporality`, `points` | dictionary |

`bounds` is a list of f64 with a dictionary, as `points_schema` has it; the
measurement found one binary value per point 30% smaller on that column, which
is 3 KB of 56 MB. On the generated data at a 60 second interval the points and
series of a part took 3.89 bytes a point with series in hash order and a
dictionary on `time_ns` (0.56 of the zstd-3 stream of the same requests), and
2.88 with the series of one resource adjacent, as the series id now orders
them, and `time_ns` byte-stream-split (0.42 of it; the addendum of
`experiments/expE`).

A row group is closed by bytes as well as rows. A point counts for 64 bytes,
8 for each list element and the length of its exemplars; a series row for 32
bytes and its strings and binaries. A point with a million buckets is 8 MB, so
a group never holds more points than the byte bound allows (the row that
crosses the bound stays in its group, and a row larger than the bound is a
group alone).

**Memory of a writer.** One batch of series rows (at most 8,192 rows or 4 MiB),
the batch of points the caller passed, the row group being filled in each table
(Parquet holds its encoded columns until the group closes; the group is at most
`row_group_bytes`, 64 MiB by default, of the measure above, and 1,048,576
rows), and the directory block being filled. Nothing grows with the number of
series, points or streams, because series and streams arrive in order and the
directory is written as it goes.

**What `verify` checks beyond `open`.** `open` reads the footer, the block
table and the tails of both Parquet files (their page indexes and footers); it
reads no directory block and no data page. `verify` reads everything: the
length and CRC-32C of both tables against the footer; every directory block
(checksum, exact length, records that parse to the block's end, strict order
across the file, ranges chained from 0 to the footer's totals, counts and time
range equal to the footer's); then every series row against its stream's
record (identity, `series_id` strictly increasing, `first_point` chained,
`points` at least 1, series and points adding up to the record) and every point
time against its series (inside the window, strictly increasing, the minimum and
maximum of the record). It holds one chunk of series rows (8,192) and one of
times (65,536) at a time.

**An open reader** holds the three open files, the Parquet footers and offset
indexes of both tables and the block table of `metrics.idx` (36 bytes per
16 KiB of directory). Nothing per series or per point
(`open_metric_part_holds_nothing_per_series_or_point`).

**Read patterns** (pinned by `ReadCounters`): `find` reads the directory blocks
that can hold the name, by its first 16 bytes, and no series row; a stream's
series rows are one range and its points are one range; the points of chosen
series that are neighbours in the stream are one range, and the caller joins
neighbours. A loop over series costs a range each; the tests show it exceeds
the bound.

### Merge

`merge_metric_parts` takes the metric parts of one window, earliest first, and
writes the part a flush of all their points at once would write. It takes the
`MergeOptions` of the other merges (`writer`, `chunk_bytes`, `level`,
`verify_inputs`, `stop`) and returns the `PartMeta` and the same `MergeStats`:
`duplicates_dropped` counts the points dropped as copies, `traces` is the number
of series of the output, and `rows_in` is `rows_out` plus the copies.

It is a nested k-way merge: series by `(name, kind, temporality, monotonic, unit,
series_id)`, and for a series that several inputs hold, their points by
`time_ns`. A series row (`description`, `metadata`, origin, `attrs`) is taken
from the first input that has the series. Two points with the same series and
the same `time_ns` are one point: the earliest input's is kept, and the rest are
counted. So the order of the inputs decides which copy survives when copies
differ; a retried request holds equal copies, and then it does not matter.

Each input is read front to back, never one series at a time: its series rows in
ranges through `series_rows`, and its points in ranges through `point_rows`,
the first row of each range following the last of the one before
(`merge_reads_each_input_front_to_back_in_chunks` counts the ranges and the rows
read, which is each row once). A range is about `chunk_bytes` divided by the
number of inputs in bytes, and the bytes are measured: each range is copied to
exact size (because the Parquet reader's batches keep buffers of about 1 MiB for
a handful of rows) and what the copy holds in memory, divided by its rows, sizes
the next range, counting a series row as at least 256 bytes and a point as at
least 64, and at least one row. For points the measure is that of the stream the
rows belong to, and a range never goes past the end of its stream (as far as
the series rows in hand show it): the points table is sorted by stream, so the
rows of one stream are alike and the next stream may not be. The first range of
a table, and of each stream of points, is a probe of at most 16 rows (fewer if
the average uncompressed row of its Parquet row group says fewer fit), which is
the one place that average is used. The points waiting for the writer are closed
at 8,192 rows, 64 runs or about `chunk_bytes` of what the rows were measured to
hold, whichever comes first, so that joining them never copies more than that.
Memory is therefore one range of each table for each input, the points waiting
for the writer and what the writer holds; it follows `chunk_bytes`, not the
number of inputs, the size of the inputs or the size of a point, nor whether
large and small points share a row group
(`metric_merge_peak_memory_is_flat_as_inputs_grow`: 800,000 points dealt over 1
to 16 inputs, with the chunk and the writer fixed, at a chunk of 256 KiB no peak
is more than 10% above the peak of one input, and the peak falls a little as the
inputs grow; the test does not hold a larger chunk to this;
`merge_peak_follows_the_chunk_whatever_a_point_weighs`: points of 160 and 640
buckets peak within a few chunks and a few row groups of the peak of number
points; `merge_peak_follows_the_chunk_when_big_points_share_a_row_group_with_small`:
histogram points of one stream in the same row group as many number points of
others, 8 and 32 inputs, same bound). The one case left is a point much larger
than the points before it in its stream: it is read with the rows of its range
once, before the size adapts to it, so that range can be larger than planned by
the ratio of the sizes, at most a range of the first kind. A row larger than a
whole range is read alone, one row per range, so then the bound is a few rows
(one per input, the waiting batch and its copy) besides the writer, not
`chunk_bytes` (`a_point_larger_than_the_chunk_still_merges_one_row_per_range`).
The stop flag is checked before each input is verified and before each range is
read; a stopped merge leaves no directory and returns `Unavailable`. Damage in
an input is `Corrupt` naming the input by its position and directory. With
`verify_inputs` on, every input is verified first; with it off, a series row
whose `first_point` or `points` do not follow from the rows before it, points
fewer or more than the rows list, and times that do not increase are still
`Corrupt`.

### Format version

`METRIC_FORMAT_VERSION` is 1. It must be raised on any change to the columns of
the two tables, their types, order or encodings, or the layout of `metrics.idx`.
There is no migration.

## Profiles: the part

The writer, the reader and the merge are in `src/profiles/`. A profile part
holds the samples of one profile window (`PROFILE_WINDOW_NS`, 2 hours, by
`time_ns`, the end of the profile's collection) in four files:

| File | One row per | Order |
|---|---|---|
| `samples.parquet` | sample | `(service_name, sample type, sample unit, period type, period unit, period, time_ns)`; a sample without a service name first |
| `stacks.parquet` | distinct stack of the part | first use by the sorted samples |
| `frames.parquet` | distinct frame of the part | first use by the stacks |
| `profiles.idx` | run of equal key (all but `time_ns`) in the samples | that of the samples |

A sample names its stack by row number, a stack its frames by row number.
Because both are numbered in the order of first use, a merge reads each
input's stacks and frames once, front to back.

### Columns and encodings

Every page is zstd level 3. Data pages close at 1 MiB, or at 16,384 samples,
1,024 stacks or 4,096 frames; dictionary pages at 1 MiB. Chunk statistics,
page statistics for `time_ns` of the samples alone, and offset indexes for
reads by row number. A row group closes by the bytes counted for its rows,
a dictionary value counted when a batch first stores it.

`samples.parquet`:

| Column | Type | Encoding |
|---|---|---|
| `service_name`, `scope_name`, `scope_version`, `resource_schema_url`, `scope_schema_url` | dictionary of text, nullable | dictionary |
| `resource`, `scope` | dictionary of binary, nullable | dictionary |
| `sample_type`, `sample_unit`, `period_type`, `period_unit` | dictionary of text | dictionary |
| `period`, `profile_start_ns`, `duration_ns` | int64 | dictionary |
| `profile_id` | 16 bytes, nullable | dictionary |
| `profile_attrs`, `attrs` | dictionary of binary | dictionary |
| `dropped_attributes_count` | uint32 | dictionary |
| `time_ns`, `timestamps` | int64, list of int64 | delta |
| `value`, `values` | int64, list of int64 | byte-stream-split |
| `observations` | int64 | dictionary |
| `trace_id`, `span_id` | 16 and 8 bytes, nullable | dictionary |
| `stack` | uint32 | byte-stream-split |

`observations` is the number of timestamps of the sample, or of values when
it has no timestamps, so that a reader can count without reading the lists.
`verify` checks it against them.

`stacks.parquet`: `stack_id` (16 bytes, plain) and `frames` (list of uint32,
leaf first, byte-stream-split). Row groups close at about 16 MiB.

`frames.parquet`: `frame_id` (16 bytes, plain) and one column for each field
of `nwdb_core::Frame`: the names, `mapping_attrs`, `location_attrs`,
`memory_start`, `memory_limit` and `file_offset` use a dictionary,
`start_line`, `line`, `column`, `address` and `raw_address` byte-stream-split,
the two booleans are plain.

### `profiles.idx`

Blocks of the block layer (as `metrics.idx`), the block table, a footer. The
records are slices of at most 8 KiB of the directory entries, so that a long
service name cannot pass the block bound. A record is a marker byte (0: an
entry starts here; 1: it continues the entry of the record before), a `u16`
length and the slice. A slice shorter than 8 KiB ends its entry. A reader
refuses a continuation where an entry is expected, the first record included.
No entry is over 1 MiB, so the writer refuses names that together pass half
of that.

The key of a block is that of its first record. A reader of one service finds
its blocks in the table and skips the continuations that start the first of
them: they belong to a block of smaller keys, so to a service not asked for.

Open reads the block table and no block. A block is checked when it is read,
and the entry count of the footer only by `verify`, which reads them all. An entry is: a byte that says
whether there is a service name; the name, sample type, sample unit, period
type and period unit, each a `u32` length and bytes; then `period i64`,
`first_row u64`, `rows u64`, `sum i128`, `observations u64`, `min_time_ns`,
`max_time_ns`, `min_start_ns`, `max_duration_ns` (all `i64`) and `times u64`
(distinct `time_ns`). The key of a record is the first 16 bytes of the service
name.

The footer is 168 bytes, little-endian:

| At | Field |
|---|---|
| 0 | magic `NWPF`, format version `u32` |
| 8 | part id, window start, window width |
| 32 | samples, stacks, frames, directory entries, blocks (`u64` each) |
| 72 | smallest profile start, largest `time_ns` |
| 88 | length `u64` and CRC-32C `u32` of samples, stacks, frames |
| 124 | CRC-32C of the block table |
| 128 | start `u64` and CRC-32C `u32` of the tail (page indexes and Parquet footer) of samples, stacks, frames |
| 164 | CRC-32C of the footer |

In the `PartMeta` of a profile part `rows` is samples, `traces` is stacks,
`min_start_ns` the smallest profile start and `max_end_ns` the largest
`time_ns`.

### Use

- A flush orders its buffered rows with `sorted_profile_rows`, cuts them with
  `profile_cuts` (one window each, at most 10,000,000 samples, 4,000,000
  stacks and 4,000,000 frames) and writes each cut with `ProfilePartWriter::write`, then `finish`.
- `ProfilePartReader::entries` iterates the directory for all services, one
  `service_name` or the samples without one, holding one block and the entry
  in hand; the names that entries in a row have in common are shared.
- An open part holds nothing for each entry: 36 bytes for each block of the
  directory (about 16 KiB of entries, so some 64 KB for 200,000 entries of
  short names), the footer, its metadata and the Parquet metadata and page
  indexes of the three tables.
- `samples` and
  `sample_chunks` read row ranges, `stacks` and `frames` read rows by number;
  all take a projection. `profile_frame_at` turns a frame row into a `Frame`;
  `PROFILE_LABEL_COLUMNS` is the projection for `frame_key` and `frame_label`.
  Nothing is cached: each call decodes the dictionary pages and the data pages
  it needs again.
- `stacks` and `frames` return everything asked for at once, for short lists.
  A frame row can hold two attribute sets of up to 64 KiB, stored once and
  returned for every row, so long lists go through `stack_slices` and
  `frame_slices`: batches of at most 64 rows, decoded one at a time.
  `sample_chunks` ends a chunk at its row bound or once it holds about 8 MiB.
- A read that gets fewer rows than it asked for is `Corrupt`, in every kind of
  part.
- `open` checks the footer, the block table and the tail of each table.
  A damaged data page is found when it does not decode, or by `verify`, which
  checks the checksum of each table and every rule above.
- `merge_profile_parts` keeps every sample (there is no de-duplication), joins
  stacks and frames by id and refuses an output past a cap. It holds one range
  of samples and stacks and 64 frames for each input, 4 bytes for each input stack and
  frame, and what the writer holds.

### Format version

`PROFILE_FORMAT_VERSION` is 1. A change of the files, their columns, types,
order or encodings, of `profiles.idx` or of the frame and stack identity is a
new version; a build reads only its own, and there is no migration.
