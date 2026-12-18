# nwdb-store

Object storage for NightsWatchDB: a blocking interface to a bucket, and the
manifest's numbered version files kept in one.

The storage code of the database is synchronous and the `object_store` crate
is async. This crate is the seam. Nothing else in the workspace needs to know
about futures or about which provider is behind a URL.

## `Remote`

`Remote` is exactly what the database asks of a bucket:

| call | meaning |
| --- | --- |
| `put_file(key, path)` | upload a local file, replacing the object; one request up to 16 MiB, multipart above |
| `put_if_absent(key, bytes)` | one request with `PutMode::Create`; `Created` or `Exists` |
| `get(key)` | the whole object, `None` when absent |
| `get_range(key, range)`, `get_ranges(key, ranges)` | byte ranges inside one object |
| `list(prefix)` | keys and sizes under a prefix, recursively, sorted by key here |
| `delete(keys)` | an absent key is not an error |

Keys are relative to the prefix of the URL. Errors are `io::Error` with the
true kind: `NotFound` (only the store's own "not found" answer), `TimedOut` (the
overall deadline of the call passed) or `Other`. An error whose causes include
an I/O error of kind end-of-file or not-found (a connection cut off in the
middle of an answer) is `Other`: the object is not known to be missing. A range that is not fully inside the object is an error, not a short
answer. Suffix ranges ("the last N bytes") are never sent: the Azurite emulator
answers them wrongly, and the database knows every size.

`ObjectRemote` implements it over any store `object_store` opens from a URL:
`az://container/prefix`, `s3://bucket/prefix`, `gs://bucket/prefix`,
`file:///dir` and `memory://`. `ObjectRemote::new(url, options)` takes the
options as `(key, value)` pairs; `ObjectRemote::from_env(url)` passes the
provider variables of the environment (names starting `AZURE_`, `AWS_` or
`GOOGLE_`) as options.

### Options and environment variables

The `object_store` crate does not read the environment when it opens a store
from a URL. `from_env` works because option keys are matched without regard to
case and keys the crate does not know are ignored, so the variable
`AZURE_STORAGE_ACCOUNT_NAME` is the option `azure_storage_account_name`. The
names that work for Azure:

* `AZURE_STORAGE_ACCOUNT_NAME`, and one of `AZURE_STORAGE_ACCOUNT_KEY`,
  `AZURE_STORAGE_SAS_TOKEN`, `AZURE_STORAGE_TOKEN` (a bearer token), or
  `AZURE_STORAGE_CLIENT_ID` with `AZURE_STORAGE_CLIENT_SECRET` and
  `AZURE_STORAGE_TENANT_ID`. Without any of them the crate tries a managed
  identity, a workload identity and the Azure CLI, in that order.
* `AZURE_STORAGE_ENDPOINT` for a private endpoint or an emulator.
* `AZURE_ALLOW_HTTP=true` for an endpoint that is not HTTPS.
* `AZURE_STORAGE_USE_EMULATOR=true` selects the emulator's built-in
  development account and key and plain HTTP; the emulator's address is
  `http://127.0.0.1:10000` unless `AZURITE_BLOB_STORAGE_URL` says otherwise
  (the crate reads that one variable itself).

AWS uses the usual `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
`AWS_REGION`, `AWS_ENDPOINT` and `AWS_ALLOW_HTTP`; GCS uses
`GOOGLE_SERVICE_ACCOUNT` and friends.

Only variables starting `AZURE_`, `AWS_` or `GOOGLE_` are passed, so an
unrelated `TIMEOUT`, `TOKEN` or `ENDPOINT` in the environment cannot change the
client (option keys have short aliases such as those). `AZURITE_BLOB_STORAGE_URL`
is read by the crate itself and needs no passing.

### Runtime, deadlines, clients

One tokio runtime serves the whole process: two worker threads named
`nwdb-store`, created on first use and never dropped (dropping a multi-thread
runtime from inside another runtime panics, and the last holder of a store can
be anywhere). A call spawns its future there and blocks the calling thread on a
channel with an overall deadline: 90 s for calls that move little data, 30 min
for an upload (`set_deadlines` changes them). At the deadline the task is
aborted and the error is `TimedOut`. A call works from a plain thread, from a
`spawn_blocking` thread and from a thread inside another runtime. It must not
be made from a task of the store's own runtime, which nothing in this crate
does.

Two clients are opened on one URL: one for uploads with a 300 s request
timeout, one for everything else with a 30 s request timeout and, for the cloud
providers, a retry budget of 20 s (the crate's default is three minutes). A
store that has no server behind it (`memory://`, `file://`) is opened once and
shared by both; two `memory://` stores would be two empty buckets.

The cloud providers are behind the cargo feature `cloud` (Azure, S3 and GCS
together), which is off by default in this crate and is turned on by the
server's default feature `object-store`. It adds reqwest and rustls (with `aws-lc-rs`
as the crypto provider) to the build. `file://` does not fsync; it is for tests.

## `BucketVersionFiles`

The manifest's `VersionFiles` over a `Remote`: `manifest/<20 digits>.json`.
There is no directory lock and no hard link in a bucket, so the fence is built
from three rules, and a violation of any is `Error::Fatal`, never `Conflict`
(the engine retries a conflict and stops on a fatal error):

1. `create` is `put_if_absent`. On "exists", or on any error (the answer may
   have been lost after the put took effect), the version is read back. Equal
   bytes: it worked. Other bytes: another writer made this version, fatal.
   Nothing there: put again with the same bytes, at most five attempts, then
   fatal because the outcome is unknown.
2. After a create, `manifest/` is listed. A version above ours means another
   writer is ahead, fatal. This is what stops a writer that stalled: pruning
   frees old version numbers, so its conditional put could succeed, but a freed
   number implies a newer version exists.
3. Pruning is not done by `commit`. The owner calls `Manifest::prune`, which
   only ever removes versions older than the newest `keep_versions` of its own
   handle, so the newest version is never removed.

It assumes a list right after a create sees the created object (true for S3,
Azure and GCS; the conformance set checks it).

## Reading a part that lives in a bucket

`PartSet` is the sources of one part. It is built from the `Remote`, a shared
`BlockCache`, the part's id, the part's files as (name, size) exactly as the
manifest records them, and optionally the local directory that holds them. It
implements `nwdb_core::PartFiles`: `open(name)` returns the one shared source
of that file (a `Tiered`), and a name the part does not have is `NotFound`.
Objects are named `parts/<20-digit id>/<name>`. Sizes are trusted: no request
asks the bucket for a size, and no request is a suffix range.

A `Tiered` reads the local file while there is one and the bucket after.
Remote, `read_exact_at` goes through the block cache (256 KiB blocks, bounded
in bytes, least recently used out first; the missing blocks of one read come
in one request); `read_once` fetches exactly the range and caches nothing;
`prefetch` fetches the missing blocks of all its ranges in one `get_ranges`
call. A failure to reach the bucket (a timeout, a connection error, any other
error of the call) is an `io::Error` that carries `nwdb_core::Unavailable`, so
readers report it as an I/O failure and never as damage; that includes a
connection that drops in the middle of the answer. Two answers carry no such
marker: an object that is not there (the store's `NotFound`) and an answer of
the wrong length. Both come out as `UnexpectedEof`, naming the part and the
file, and readers report a damaged part, as they do for a local file that is
missing or short. Two threads that miss the same block may both
fetch it; the bytes are the same.

`PartSet::evict_local()` renames the local directory to `<id>.tmp`, takes
every open file out of the sources (waiting for reads in flight), removes the
directory and returns the bytes freed. Reads running at the same time never
fail and never see other bytes; later reads go to the bucket.

Every `Tiered` keeps the part's shared inner object alive. After
`PartSet::doom()` (the part left the manifest), the last holder to let go
pushes the part id on a `DeleteQueue` (a leaf lock; no I/O in any `Drop`).
The maintenance thread drains it and calls `delete_part`, which deletes the
part's objects and does not mind objects that are already gone.

`Counted` wraps any `Remote` and counts calls and bytes per kind. Take a
`snapshot()` before and after a step and subtract them; `Counts` prints.

## Test helpers

* `testing::Faulty` wraps any `Remote`: fail the nth call of a kind, either
  before the request (nothing happened) or after it took effect (the caller
  sees an error although the write happened), delay a kind, count calls.
* `conformance::run(&dyn Remote)` is the set of behaviours the database relies
  on: sixteen threads racing on `put_if_absent` (exactly one `Created`, the
  stored bytes are the winner's), a list right after a create, ranges and
  multi-ranges, listing sizes across more keys than one page, delete of an absent
  key, multipart upload of a file above 16 MiB read back by ranges, overwrite
  by `put_file`. It writes under a prefix of its own and removes it. The tests
  run it against `memory://` and `file://`, and against `NWDB_STORE_TEST_URL`
  when that is set (with the provider's variables for credentials). To run it
  against a real or emulated bucket:

```
NWDB_STORE_TEST_URL=az://container/prefix cargo test -p nwdb-store --features cloud --test conformance
```
