# What release 0.1.0 wrote

Data directories and buckets written by the server of release 0.1.0, with
the answers that server gave. `crates/server/tests/compat.rs` opens copies of
them with the build under test. They are never written again: a build that
cannot read them breaks the promise that stored data stays readable.

Made by `scripts/compat-fixture.sh` from the published image `ghcr.io/ekug/nightswatchdb@sha256:d9eb16b74c3797e1ef19e8b9a605657f19e98e338f8809bf954b805b62bb9bc6`,
which prints `nightswatchdb 0.1.0` and was built from the tag `v0.1.0`, commit
`d072ae024313aaa53b6ea2d993b54aa1db3baab6`.

| Directory | What it holds | Newest manifest |
|---|---|---|
| `local/data/` | A data directory. The window at 2026-01-01T00:00:00Z holds one merged part of each kind (spans, logs, metrics, profiles, annotations), made of two flushes; the window two hours later one unmerged part of each kind. The log holds eleven records, of all kinds, that are in no part, and then the beginning of one more: the server died while it wrote it (it had reached the file size it was allowed). | version 6 |
| `bucket/store/`, `bucket/data/` | A bucket kept as a directory (`--object-store file:///store`) with one merged part of each kind, and the data directory of its server, which has these parts on its local disk too and five records in its log, one of each kind. The server was killed with SIGKILL. | version 6 |
| `local-plain/data/` | A data directory that never received a profile: one part of each other kind. The server was stopped cleanly. | version 4 |
| `bucket-plain/store/`, `bucket-plain/data/` | The same for a bucket. No part was left on the local disk (`--local-bytes 1`) when the server was stopped cleanly. | version 5 |

Beside each:

- `queries.txt`: one request a line, `label|status|class|path`, and
  `answers/N.json`, the body the release sent for the request on line N, byte
  for byte. An answer of the class `window` is about whole 2-hour windows, so
  it gains a metric that is written into them later; those of the class `exact`
  stay as they are.
- `answers/N.flushed.json`, only for the requests whose answer changed when the
  release was started again and had written its log to parts: text search reads
  parts only.
- `sql.txt`: one statement a line, `label|statement`, and `sql/N.txt`, the
  rows the release sent for the statement on line N: a row a line, a tab
  between columns, `NULL` for a null.

What the data has, in `local/` in a merged part, in an unmerged part and in the
log:

- attribute values of every type (text, bool, integer, double, bytes, array, list
  of key and value, none) on resources, scopes, spans, events, links, log
  records, metric points, exemplars, profiles and their samples; log bodies of
  every type;
- sums and gauges of integers and doubles, cumulative and delta, explicit and
  exponential histograms, summaries, exemplars, and a point without a value;
- profiles with every field of a mapping, a location and a function, inlined and
  unnamed frames, an empty stack, a link, timestamps with and without values, and
  one with neither an id nor a time of its own;
- annotations with a value, a label and a comment, on traces and on spans, and
  deletes: of an annotation in the same part, of one in another part before the
  merge, and in the log of one that is in a part;
- in the parts, a text of 1.1 MiB, more than a block of the piece store, and
  texts that several spans share;
- in the unmerged part of spans, a text index of two groups of words, over 4,160
  messages.

What they do not have:

- a log of more than one file: a file ends at 256 MiB;
- a real cloud bucket: both buckets are directories behind `file://`;
- anything written on a big-endian machine;
- a Parquet file of more than one row group: a group holds 16,384 rows;
- a manifest of version 1, 2 or 3: this release reads them and does not write
  them.

Stored here but in no answer of this release, over HTTP or SQL, so a wrong
reading of them is not noticed: of a frame the address as sent and the start,
limit and file offset of its mapping; of a profile the count of dropped
attributes, the name and version of its scope and the schema URLs.

An answer is changed by hand only for a fault of the release that wrote it, in
the commit that corrects the fault, with the reason written here.
