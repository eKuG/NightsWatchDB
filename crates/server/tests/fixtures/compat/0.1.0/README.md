# What release 0.1.0 wrote

A data directory and a bucket written by the server of release 0.1.0, with
the answers that server gave. `crates/server/tests/compat.rs` opens copies of
them with the build under test. They are never written again: a build that
cannot read them breaks the promise that stored data stays readable.

Made by, from the repository root:

    sh scripts/compat-fixture.sh 0.1.0 nwdb-s1-nwdb:0.1.0

The image was built from the tag `v0.1.0` (commit `d072ae0`), with nothing of
another commit in it:

    git archive v0.1.0 | docker build -t nwdb-s1-nwdb:0.1.0 -

`nwdb-s1-nwdb:0.1.0 --version` printed `nightswatchdb 0.1.0`. The image id was
`sha256:256e1feef9ebff8846f5b8561164734a1aab637031d212dd45a16199ee2bf2e4`.

- `local/data/`: a data directory. The window at 2026-01-01T00:00:00Z holds
  one merged part of each kind (spans, logs, metrics, profiles, annotations),
  made of two flushes. The window two hours later holds one unmerged part of
  each kind. The log holds five records, one of each kind, that are in no part:
  the server was killed with SIGKILL.
- `bucket/store/` and `bucket/data/`: a bucket kept as a directory
  (`--object-store file:///store --local-bytes 1`) with one part of each kind,
  and the data directory of its server, which was stopped cleanly after every
  part had left its local disk.
- `queries.txt` beside each: one request a line,
  `label|status|class|path`. The answers of the class `window` count whole
  2-hour windows and are compared only until the test writes data of its own;
  those of the class `exact` are compared at every step.
- `answers/N.json`: the body the release sent for the request on line N, byte
  for byte.

An answer is changed by hand only for a fault of the release that wrote it, in
the commit that corrects the fault, with the reason written here.
