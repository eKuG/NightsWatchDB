# nightswatchdb (the server)

The first runnable form of NightsWatchDB. One process opens a data directory
with the storage engine and offers three doors:

- an **OTLP gRPC door** that accepts trace, log, metric and profile exports,
- a small **HTTP API** that reads traces, logs, metrics and profiles back, and
- a read-only **SQL endpoint** that speaks the PostgreSQL wire protocol (see
  SQL endpoint).

The crate is a library (`nwdb_server`, so tests can start a server on
ephemeral ports) plus the binary `nightswatchdb`.

## Security: read this first

Stored telemetry includes prompts and model output. Who may read it, and who may
add to it, is decided by three things:

- **The address.** All listeners default to the loopback address `127.0.0.1`,
  without credentials and without TLS. There, everybody on the machine can read
  everything and can write. On any other address the server does not start
  without credentials, unless it is told to serve everybody.
- **Tokens.** With credentials, every request needs a token that has the right
  to do what it asks: `ingest` or `read`. Two things need none: `/healthz`, and
  the request of PostgreSQL clients that cancels a running statement, which
  carries the random key of its session.
- **TLS.** With a certificate, all three listeners serve requests inside TLS only.
  The SQL port still takes a cancel request in clear (it carries a key and no data)
  and answers a client that did not ask for TLS with an error in clear.

A server for other machines, in short (each part is explained below):

```sh
openssl rand -hex 32      # one token for each client; put them into the credentials file
nightswatchdb --data-dir ./data \
  --otlp-grpc-addr 0.0.0.0:4317 --api-addr 0.0.0.0:4320 --pg-addr 0.0.0.0:4322 \
  --auth-file /etc/nightswatchdb/credentials \
  --tls-cert /etc/nightswatchdb/server.crt --tls-key /etc/nightswatchdb/server.key
```

The complete example for Docker, with the certificate and three clients, is in
the [README of the repository](../../README.md#tokens-and-tls).
`scripts/access-check.sh` runs a credentials file, a certificate and client
settings like these with a Collector, `curl` and `psql`. It runs the image, not the
binary with flags, publishes the OTLP port and the API on the loopback address, and
reaches the API by address and not by a name.

### When the server starts

| Listeners | Credentials | Certificate | `--no-auth` | What the server does |
|---|---|---|---|---|
| all on loopback | none | with or without | with or without | starts and serves everybody on the machine |
| all on loopback | given | with or without | no | starts and asks for a token |
| one or more elsewhere | none | with or without | no | does not start, exit code 2 |
| one or more elsewhere | none | with or without | yes | starts, with a warning that names the addresses |
| one or more elsewhere | given | none | no | starts, with a warning that tokens, SQL passwords and data can be read on the network |
| one or more elsewhere | given | given | no | starts; the rule adds no warning |
| any | given | any | yes | does not start, exit code 2: the two contradict each other |
| any | a file and `NWDB_TOKEN` | any | any | does not start, exit code 2 |
| any | any | only one of the two files | any | does not start, exit code 2 |

- Loopback is `127.0.0.0/8` and `::1`. `0.0.0.0`, `::` and an IPv4 address
  written as IPv6 (`::ffff:127.0.0.1`) are not.
- All three addresses count, the SQL address as long as the endpoint is on.
- A certificate alone is not a protection of the data: it does not take the
  place of credentials.
- The server knows the address it listens on and not what a firewall, Docker or
  a proxy does with it. That is why the container image, which listens on
  `0.0.0.0`, needs credentials or `NWDB_NO_AUTH=1` also when its ports are
  published on the loopback address only.
- **An empty variable counts as not set**, also `NWDB_TOKEN`, `NWDB_AUTH_FILE`,
  `NWDB_TLS_CERT` and `NWDB_TLS_KEY`. A template that leaves both TLS variables
  empty starts a server with tokens and without TLS, with one warning on an address
  outside loopback and none on it. An empty `NWDB_TOKEN` on loopback starts an open
  server, and together with `NWDB_NO_AUTH=1` an open server on every address, where
  a real token would have been refused as a contradiction. Read the line about
  authentication and TLS (below) after every start.

The refusal names the addresses and the ways out:

```
nightswatchdb: 0.0.0.0:4317, 0.0.0.0:4320, 0.0.0.0:4322 can be reached from other machines and there are no credentials. Set NWDB_TOKEN or --auth-file, or pass --no-auth (NWDB_NO_AUTH=1) to serve everybody.
```

One line of every start tells what is in force, for example `nightswatchdb:
authentication on (2 credentials: collector, grafana), TLS on`, or `nightswatchdb:
authentication off, TLS off`. It has the names only when there are at most 10
credentials.

The rule is in the binary. A program that embeds the library decides for itself:
the default of `ServerOptions::access` serves everybody.

### Credentials

The credentials file (`--auth-file`, or `NWDB_AUTH_FILE`) has one credential on
each line:

```
# name     rights       token
collector  ingest       <a token>
grafana    read         <another token>
eval-job   ingest,read  <a third token>
```

- **Name**: 1 to 64 letters, digits, `_`, `.` or `-`. It is only for people: the
  server prints it at the start. Several lines may have one name. A name of 32
  characters or more is counted and not printed, because it may be a token in
  the wrong column.
- **Rights**: `ingest`, `read` or `ingest,read`. `ingest` allows the exports of
  all four signals, the OpenTelemetry Arrow streams and `POST
  /api/v1/annotations`. `read` allows every other route of the API and SQL.
- **Token**: 32 to 512 printable ASCII characters without a space. `openssl rand
  -hex 32` makes one. The same token on two lines is an error.
- Spaces or tabs separate the three. Empty lines are skipped, and so are lines
  that begin with `#`. A comment goes on a line of its own: a `#` after a credential
  is an error when a space stands before it, and **right behind the token it becomes
  part of the token, without an error**. A file has at most 1,000 credentials and
  1 MiB, is UTF-8 without a byte order mark, and has at least one credential: an
  empty one is an error, at the start and later.

A mistake ends the start with exit code 2 and a message that names the line and
quotes none of it. Everybody who can read the file has the tokens: it holds them
as they are. There is no hashed form: a hash in the place of a token is taken as the
token itself. At the start the server looks at the mode of this file and of the key
of the certificate. If it gives other users any right, a warning says that they can
read the file, and the server starts all the same, because secret mounts often look
like that. When a file is read again later its mode is not looked at.

**One token without a file.** `NWDB_TOKEN` holds a single token with both
rights. It cannot be given together with a file, and it changes only with a
restart. There is no flag that takes a token, because everybody on a machine can
list the arguments of a process. In case a token gets there by mistake, a
message does not repeat an argument that is not a flag, a wrong value of 32
characters or more, or a path that cannot be opened as a regular file. Docker
keeps the environment of a container in its configuration, so everybody who may
use Docker can read `NWDB_TOKEN` with `docker inspect`; a mounted file is not
shown there.

**What the server does with a token.** It hashes the tokens of the file with
SHA-256 when it reads it and keeps the hashes. A token that a client sends is
hashed too, and the hash is compared with every stored one in constant time. No
line and no answer holds a token, and no answer says whether a token exists. The
bytes of a token do pass through memory that is not cleared: the file is read whole
every 30 s, `NWDB_TOKEN` stays in the environment of the process, and the buffers of
the HTTP and TLS libraries hold them until they are used again, for an idle SQL
session under TLS as long as it is idle.

How a client sends it:

| Listener | How |
|---|---|
| OTLP and Arrow | the header `authorization: Bearer <token>` in every call |
| HTTP API | `Authorization: Bearer <token>`, or HTTP Basic with any user name and the token as the password, which is what a browser asks for |
| SQL | the password; the user name is not used |

### TLS

`--tls-cert` and `--tls-key` (`NWDB_TLS_CERT`, `NWDB_TLS_KEY`) name two PEM
files: the certificate with its chain, and its private key. They are needed
together, and a key that does not belong to the certificate ends the start with
exit code 2. The one certificate is used by all three listeners, so it has to
carry every name and address that clients connect to.

TLS 1.3 and 1.2 are spoken. The OTLP port needs a client that offers `h2`, as
gRPC clients do (one that offers no protocol is closed after the handshake); the
API offers `http/1.1`. A handshake has 10 s. A client that does not speak TLS
gets no answer it understands on the OTLP port and the API; the SQL port tells it
to turn TLS on. A client that speaks TLS to a server without a certificate fails in
its handshake on the OTLP port and the API; the SQL port answers `N`, and a client
that requires TLS ends there.

The server does not look at the dates of the certificate, nor at its names or its
chain: one that has expired, or that does not carry the name a client uses, is
served, and only clients that verify it refuse it. It does not ask clients for
certificates.

### Changing tokens and certificates

The server reads the three files again every 30 s; no signal and no restart is
needed. New content is used when two readings one second apart agree and it is
valid. Otherwise what was read before stays in use, and one line says why, for
example `key /etc/nightswatchdb/server.key: keys may not be consistent:
KeyMismatch; what was read before stays in use`. The credentials file is taken
or refused by itself, the certificate and its key together. The time counts from
when the new file can be read where the server runs: a secret mount of an
orchestrator, a network file system or a shared folder can show it later.

- **Emptying or deleting the credentials file takes no token away.** That is no
  valid content, so every token that was read before stays valid, without a time
  limit (see A token that was removed).
- **Replace a file by renaming a new one over it**: write it beside the old one,
  then `mv`. A file that is written in place can be read when it is half
  written. If it stays like that for the second between the two readings, and
  what is there is a valid file, it is used, and the credentials that are missing
  from it are refused: honest sessions end, and the Collector's `otlp` exporter
  drops what it sends.
- **The new file must already be readable by the server's user** when it is renamed,
  in the container the user 10001: it belongs to that user, or its mode lets others
  read it (`chmod 644`). OpenSSL writes a new key that only its owner can read. If
  the server cannot read the file, it says `cannot be read` once and goes on with
  what it read before, for a key or a certificate with the old pair, and **the next
  start ends with exit code 2**.
- **To change a token**, add the new one on a line of its own, wait until the
  line `read the credentials file again: ...` is written, move the clients to
  it, then remove the old line. A token that is refused can cost data (see What
  a refused client sees), so the two have to overlap.
- **To change the certificate**, rename the new certificate and the new key, in
  any order. While they do not fit each other the server goes on with the old
  pair. Open connections keep the certificate they began with.
- **In a container**, mount the directory of the files and not the files: a file
  that was renamed over another one is not seen through a mount of the file.
- A file system that does not answer (a network mount that hangs) stops the
  reading, and no line says so: what was read last stays in use, removed tokens
  included, until it answers. A file that is different at every reading is not
  used either; after three passes a line says that it keeps changing.

`scripts/access-check.sh` replaces all three files while a generator sends and
checks that no span is lost.

### What a refused client sees

| Listener | No valid token | A valid token without the right |
|---|---|---|
| OTLP and Arrow | `UNAUTHENTICATED` (16), `no valid credential: send the header authorization: Bearer <token>` | `PERMISSION_DENIED` (7), `the credential does not have the ingest right` |
| HTTP API | 401 with `WWW-Authenticate: Basic`, `no valid credential: send Authorization: Bearer <token>, or Basic with the token as the password` | 403, `the credential does not have the read right` (or `ingest`) |
| SQL | `FATAL` 28P01, `password authentication failed: the password is a token with the read right, the user name is not used` | `FATAL` 42501, `the credential does not have the read right` |

The check comes before anything is done for the request: before its body is read,
before it takes a slot and before a statement is looked at. The API checks the
`Host` header first (421), then the token, then the path and the method, so
without a token every path but `/healthz` is 401, one that does not exist and an
`OPTIONS` request included. A `POST` needs `ingest`, every other method `read`.
With credentials a 401, a 421, a 403 to a `POST` and every answer of `/healthz`
end their connection, so a health check that keeps its connection has to connect
again for each probe. Each such probe is a new connection and takes one of the 64
places for them (see Connections without an accepted request).

What the clients make of it, as seen with the Collector 0.166.0 and `psql` 17:

- The Collector's **`otlp`** exporter does not try again: it logs `not retryable
  error: Permanent error: rpc error: code = Unauthenticated desc = no valid
  credential: ...` and **drops the data at once**.
- Its **`otelarrow`** exporter logs the status as `"code": 16` and keeps the
  data, but opens its streams again **without a pause**. In a trial by hand on a
  laptop it made about 13,700 calls a second that were refused, with the
  Collector at about 700% CPU and the server at about 40% of one CPU. Limit the
  CPUs of such a Collector, and watch `auth_refused_otlp` after a token was
  changed.
- `psql` prints the message of the table. Without a password it says `no password
  supplied`. With `sslmode=disable` against a server with TLS it prints `this
  server accepts encrypted connections only: use sslmode=verify-full with its
  certificate authority, or at least sslmode=require`. A certificate from another
  authority is `certificate verify failed`. With `sslnegotiation=direct`, which
  this server does not support, it prints `SSL error: wrong version number`.
- DBeaver and Grafana were tried without a password only.

At most once a minute a line on standard error says how many requests were
refused, on which listener the last one was and from which address: `nightswatchdb:
refused 12 requests without a valid credential since the last such line; the last
was on the OTLP listener from 192.0.2.7:51234`. Requests with a valid token that
does not have the right are in that number too. The line is written when a refusal
comes: refusals after the last line are told with the next one, however late it is,
and the counters in `/api/v1/stats` have them at once. Nothing records which token
read or wrote what.

### A token that was removed

**A file without a credential, or one that is gone or cannot be read, takes nothing
away**: every token stays valid, without a time limit, and one line says why. To
shut everybody out, put a file with one new token in its place, or restart the
server: without a credential in the file it does not start. `NWDB_TOKEN` is removed
only by a restart.

A change of the credentials file is known to the server at most about 31 s later as
a rule (it reads every 30 s and waits one second for the second reading). If the
file changes again within that second, the next reading takes it, about 31 s later,
and every time below moves with it. From then on the token is refused for everything
new. What was open ends later. Every time in the table counts from the same moment,
the change of the file as the server's file system shows it, and is the longest:

| What was open | When it ends, counted from the change of the file |
|---|---|
| An OpenTelemetry Arrow stream | The server looks every 30 s at the token of each open call, so after about 61 s (31 + 30) it reads no more. Every batch that was read whole gets its status first; then the stream ends with `UNAVAILABLE` (14) and `the token of this stream is no longer valid; open a new one with a valid token and send the batches without a status again`. |
| An export call (OTLP), or an answer of the API that its client reads slowly | It may finish. A connection that has no valid token left is asked to end at the next look, and dropped if it is still there 60 s after that: after about 121 s (31 + 30 + 60). |
| An export call on a connection that a valid token of another sender keeps open (a proxy in between) | Nothing ends it but its own limits, which add up to about 150 s after it was accepted: less than 200 s after the change. Its message is then decoded and stored, which has no limit of its own. |
| A SQL session that is idle | At the next look, every 30 s, and about 2 s for the closing: after about 65 s (31 + 30 + 2, rounded up). It is told `the credential of this session is no longer valid`. |
| A SQL statement that runs | Its rows go on to the end or to the statement's deadline of 60 s, but the session ends sooner when its client has taken nothing between two looks; over TLS a client that reads very slowly can count as one that takes nothing. The next statement is refused, and without one the session ends at the next look: after about 125 s (31 + 60 + 30 + 2, rounded up), and the time that the planning of the statement takes, which has no limit of its own. |

The times are the server's settings added up, not measurements; the script
allows 45 s for a changed file and 90 s for an idle session.

- A connection is looked at by the tokens of its open calls and of the last call
  that was accepted. On a connection that several senders share, the others may
  have to connect again once, when the removed token made the last call. A sender
  that tries again loses nothing.
- A request with a valid token can arrive while such a connection is being
  closed. It is not carried out: the answer is `UNAVAILABLE` or 503 with `the
  connection is being closed; retry`, or the connection ends without one.
- An export call that is being stored when its connection is dropped is stored
  and not answered. Its sender sends it again with its new token, and it is
  stored twice.

### Connections without an accepted request

With credentials, a connection to the OTLP port or the API counts as new until a
request on it was accepted. A new connection is closed after 10 s, the TLS
handshake included. At most 256 may be new on the OTLP port and 64 on the API;
when one more arrives, or when no connection place is free, the oldest new one
is closed. So connections without a token hold at most a quarter of the 1,024
and 256 places. The three numbers are fields of `ServerOptions` and not flags.
The SQL port has the same kind of limit, with the same weak side, with and without
credentials (see `crates/sql/README.md`, "Connection limits").

- On a server without credentials nothing of this applies, also with TLS:
  connections that send nothing can take every place.
- These limits hold against slow and silent clients. A fast flood still keeps new
  clients out, because the oldest connection is closed before its first request
  arrives; clients that are already accepted go on. For a client 30 ms away that
  takes about 2,800 connections a second at the OTLP port and 700 at the API. When
  nearly every place is held by accepted connections it takes far fewer: with one
  place left and a client 40 ms away, 25 a second. These numbers are calculated,
  not measured. Where such senders can reach the ports, put something in front
  that limits the rate of connections.
- There is no limit on the rate of requests and no lock-out: a wrong token costs a
  hash each time, and at the length a token must have, guessing one is hopeless.

### The cap on metric series

A sender with an attribute that never repeats (a request id, a timestamp) makes a
new metric series for every value, and each costs a row in every part of its
window. The server therefore stores the points of at most `--max-series` series
(1,000,000 by default; 0 turns the cap off), counted over the running period of
two hours and the one before, and of at most a quarter of them for one metric
name (`--max-series-per-metric`).

- A point of a series that was seen in one of the two periods is always stored.
  A point of a new series above the cap is not. The sender gets the number in
  `rejected_data_points` of the partial success and a reason: `metric
  http.requests has 250000 series, the most one metric may have
  (--max-series-per-metric); points of further new series are not stored`, or
  `the server has 1000000 metric series, the most it accepts (--max-series);
  ...`. An Arrow batch carries it in its status message. The first refusal of a
  period prints the same as a line.
- When the cap was filled, new series of honest senders are refused too, up to
  four hours after the flood ended. Series that were seen in the running period or
  the one before are not touched. After a restart there are none: every series is
  new, and while a flood goes on, series in steady use compete with it for the
  places. A series that sends less often than every two hours can be new each time.
- The sets are in memory. They are empty after a restart, and the replay of the
  log is not capped: after a crash, points can appear that were refused in a
  request of which other points were stored. The periods are counted from the
  clock at the start and at an even pace, so setting the system's clock changes
  nothing.
- A series is known by the last 8 bytes of its id, which come from a hash without
  a secret. That two of a million series share them by chance is very unlikely
  (about 3 in 100 million, calculated), but a sender who means to can look for
  such series and pass the cap. It is a guard against a faulty sender only.
- It bounds series, not bytes: one series that is sent with old times makes a row
  in each two-hour window it touches. A series takes its place also when the
  engine then refuses the request with `UNAVAILABLE`. There is no cap for one
  resource. A batch of which only some rows are refused keeps the resources of
  all of them in memory until the next flush.
- Memory, calculated from the layout of the tables: 37.7 MB when both sets have
  once held a million series, and up to 127 MB for a moment when every series
  also has a metric name of its own. It is not given back before the process
  ends. When points are taken out of a batch the rest is copied, which the
  memory charge of the request (see What the budget bounds) does not count: by
  calculation up to about half a megabyte for one request.

### Lines to the operator

Everything the server tells its operator is a line on standard error. A line is
put into a queue of 256 lines and written by a thread of its own, so a reader that
stops (a full pipe, a terminal that is paused) never holds a request or the
reading of the files. When the queue is full further lines are dropped and counted; the next
line that can be written is followed by `nightswatchdb: dropped 3 lines that could
not be written in time`, and `operator_lines_dropped` in `/api/v1/stats` counts
them. A line whose write fails (the reader is gone, its disk is full) is lost and
not counted. A line is cut at 8 KiB. At its end the process waits at most 2 s for
the lines that are left.

### What `/api/v1/stats` says about it

| Name | Meaning, since the start unless it says otherwise |
|---|---|
| `auth_refused_otlp`, `auth_refused_api`, `auth_refused_sql` | requests of that listener without a valid token or without the right, and open connections, calls and sessions whose token was found removed. The first request of a browser, which it sends before it asks for the password, counts too |
| `tls_handshakes_failed` | TLS handshakes that failed with an error, all listeners together. A probe that opens a port and closes it counts each time. One that is too slow (10 s) counts on the OTLP port and the API of a server without credentials. With credentials the limits for new connections can end it first, and then it may not be counted. A SQL client that runs into the time limit of the start-up is not counted |
| `arrow_streams_ended_asked` | Arrow streams that were asked to end: for another stream's place or dictionary room, and because their token was removed |
| `operator_lines_dropped` | lines dropped because 256 were waiting |
| `max_series` | the cap in force, 0 for none |
| `series_counted` | the series of the running period and the one before, now |
| `metric_points_over_series_cap` | points refused by the cap; a request that is sent again counts again |

### Known limits of access

- **A `read` token reads everything**: every signal, every service, prompts
  included. There are no users, no roles, no rights for one service or table, and
  no OpenID Connect.
- **A `read` token can end the server.** SQL runs in the server's process, and
  known statements take more memory than the machine may have (see
  `crates/sql/README.md`, "Memory" and "Known gaps"). On an open server everybody
  who reaches the SQL port can do it. `--pg-addr ""` turns SQL off.
- A `read` token can also hold all eight statement slots for minutes and take CPU
  from ingest.
- **There is no limit for one token.** One `ingest` token can hold all 1,024
  connections or all 256 call slots of the OTLP port, fill the series cap and write
  as much as the disk takes. One `read` token can hold all 64 SQL sessions. Give a
  token only to a sender that you would let do that, and one token to each, so that
  it can be removed.
- **Whoever watches the server can read everything**: `/api/v1/stats` needs a token
  with the `read` right. Only `/healthz` needs none.
- The SQL password is sent as it is and not by SCRAM. Without TLS everybody who
  can read the network can read it, like every other token and the data.
- One certificate and one set of credentials serve all three listeners. A place
  that asks for client certificates needs a proxy in front.
- Behind a proxy that ends TLS, writes from a browser are refused (see Browsers
  and write requests).
- What is stored is not encrypted, on the disk or in the bucket: the disk or the
  bucket has to do it.
- The process has no memory limit of its own as a whole. The OTLP port and each
  query have theirs.

### Browsers and write requests

- **Host check.** A web page can make a browser send requests to
  `127.0.0.1` under the page's own host name (DNS rebinding) and read the
  answers, and write, because such a request is same-origin and needs no
  preflight. The check is **always on**, whatever address the API listens on:
  every request whose `Host` header is not allowed is refused with 421 and a
  JSON error that names `--api-allowed-hosts`. The one exception is
  `/healthz`, which answers for any `Host` and for none (a health check that
  sends the name of its upstream, or, like HAProxy's default one, HTTP/1.0
  without a `Host`, must not get a 421; it returns `ok` or, with 503, a fixed
  sentence, and nothing a rebinding page could use). `/api/v1/stats` is behind the
  check like the rest. Allowed without any configuration: `localhost` and an
  IP address literal (IPv4, or IPv6 in brackets), each with or without a
  port. A rebinding attack needs a DNS name in `Host`, and a literal or
  `localhost` cannot be pointed somewhere else. Every other name is allowed
  only if it is listed in `--api-allowed-hosts`. The port is ignored; case is
  ignored; one trailing dot is ignored (`Traces.Internal.:80` is
  `traces.internal`; a second one is not, and `localhost..` is refused); there
  are no wildcards, and a subdomain of a listed name
  is not listed. A missing or empty `Host` is refused (except on `/healthz`). Anything that reaches the
  API by a name has to list it: a container reached by its name on a Docker
  network (`http://nwdb:4320`) needs `--api-allowed-hosts nwdb`.
- **The write endpoint.** `POST /api/v1/annotations` is the only way to write
  through the API. It needs a token with the `ingest` right. On a server without
  credentials, any client that can reach the port and passes the rules below can
  attach annotations (scores, labels, comments) to traces that
  exist, overwrite or delete annotations, and so change what the trace view and
  the list show. It cannot create, change or delete traces or spans, and it
  cannot annotate a trace the server does not hold.
- **Cross-site requests to write endpoints.** Write endpoints take a POST with
  a JSON body. A web page of another site can make a browser send a POST to
  `127.0.0.1:4320` itself, which carries a `Host` the check allows, so the host
  check does not stop it, and a browser that knows the token as the password of
  Basic attaches it. The defence is to refuse
  every request a page can send across sites without a CORS preflight, and to
  never answer a preflight with permission: no response of the API carries an
  `Access-Control-*` header, and an `OPTIONS` request, which a browser sends
  without the token, is answered 401 with credentials and 405 without (404 on
  a path that does not exist). A write request is refused with 415 unless its
  `Content-Type` is `application/json` (any case, optional parameters, and
  `charset` only `utf-8`): `text/plain`, `application/x-www-form-urlencoded`
  and `multipart/form-data` are the only types a page can send without a
  preflight. It is refused with 403 if it has an `Origin` that is not the scheme
  this server speaks (`https://` with a certificate, `http://` without) plus its
  own `Host` (so `Origin: null` is refused too), or a
  `Sec-Fetch-Site` other than `same-origin` or `none`. Behind a proxy that ends
  TLS a page has an `https://` origin and the server speaks `http://`, so writes
  from a browser are refused there. A request with no
  `Origin`, such as one from curl or an SDK, is accepted. Without credentials,
  anything on the machine that can reach the port can still write.

### Docker, SQL and files

- **Docker.** The container image listens on `0.0.0.0` inside the container,
  because a published port does not reach loopback there. So it does not start
  without credentials unless `NWDB_NO_AUTH=1` is set. With that, the published
  port is the access control for other machines. Publish the
  ports on the loopback address only: `-p 127.0.0.1:4317:4317 -p
  127.0.0.1:4320:4320 -p 127.0.0.1:4322:4322`. `-p 4320:4320` publishes to every interface of the
  host, and anything that can reach it can then read and write; a network
  firewall or `-p 127.0.0.1:...` is what stops that. Neither stops the other
  containers on the same Docker network: they reach the three ports directly,
  whatever `-p` says.
  The host check is on in the container too, so a web page in the user's own
  browser cannot reach a port published on the loopback address through a
  rebound name; reached by the address or `localhost` it works as before. A
  client that uses another name sets `NWDB_API_ALLOWED_HOSTS` (see the Docker
  network case above). The server runs as the user 10001, who has to be able to
  read the credentials file, the certificate and the key.
- **The SQL endpoint.** Its password is a token with the `read` right, and it
  has no host check. A client that may use it can read every stored value and can
  load the server with statements, and it may be able to end the server
  process, and ingest with it (see SQL endpoint). On a server without credentials
  that is every client that can reach the port. It is read-only.
- **Files.** A data directory that the server creates has mode 0700. An
  existing directory is not changed.

## Running it

Binary:

```sh
cargo build --release -p nightswatchdb
./target/release/nightswatchdb --data-dir ./data
```

Container (build from the repository root):

```sh
docker build -t nightswatchdb .
docker run -d --name nwdb \
  -e NWDB_NO_AUTH=1 \
  -v nwdb-data:/var/lib/nightswatchdb \
  -p 127.0.0.1:4317:4317 -p 127.0.0.1:4320:4320 -p 127.0.0.1:4322:4322 \
  nightswatchdb
```

`NWDB_NO_AUTH=1` is for trying it on one machine: the server serves everybody
who can reach the published ports, here this machine only, and every other
container on the same Docker network. Without the variable and
without credentials the image does not start (see When the server starts).

The image runs as a non-root user and keeps its data in the volume
`/var/lib/nightswatchdb`. Stop it with `docker stop`: SIGTERM flushes the
database and the process exits with code 0. `scripts/e2e.sh` runs the image
against generated traces, including a `kill -9`.

Point an OpenTelemetry Collector at it with the `otlp` exporter, endpoint
`127.0.0.1:4317`, `tls: insecure: true`. gzip is the exporter's default and is
accepted, as is zstd. For a server with tokens and TLS the exporter needs the
header and the certificate authority instead (this is the exporter only, without the
receiver and the pipeline; the Collector 0.166.0 warns that the name `otlp` is
deprecated and to use `otlp_grpc` instead):

```yaml
exporters:
  otlp:
    endpoint: nwdb.example.com:4317
    headers:
      authorization: "Bearer ${env:COLLECTOR_TOKEN}"
    tls:
      ca_file: /etc/otelcol/ca.crt
```

**Open files.** Every live part keeps its files open: about 3 per metric part,
8 per log part and 9 per span part. The number of open files therefore grows
with the number of live parts, and so with retention. One sender for 30 days
with everything kept needs about 1,100 open files for metrics and about 49,000
for logs and spans. At start-up the server raises the soft open-files limit to
the hard limit (on macOS, to the system cap if the hard limit is refused) and
prints one line, for example `nightswatchdb: open files limit 1024 raised to
1048576`; if the limit cannot be raised it says so and goes on. If the hard
limit is still too low, a flush or the start fails with "too many open files":
raise the limit of the process (`ulimit -n`, `LimitNOFILE=`, `--ulimit
nofile=`) or shorten retention. Keeping part files closed until they are read
is not built yet.

## Configuration

Each setting is a flag, with an environment variable as fallback. A flag wins.
Both `--flag value` and `--flag=value` work. A variable that is set and empty counts
as not set, the credentials and TLS included (see When the server starts); only an
empty `NWDB_PG_ADDR` means something, SQL off.

| Flag | Environment | Default |
|---|---|---|
| `--data-dir` | `NWDB_DATA_DIR` | `./data` |
| `--otlp-grpc-addr` | `NWDB_OTLP_GRPC_ADDR` | `127.0.0.1:4317` |
| `--api-addr` | `NWDB_API_ADDR` | `127.0.0.1:4320` |
| `--pg-addr` | `NWDB_PG_ADDR` | `127.0.0.1:4322`; an empty value turns the SQL endpoint off (see SQL endpoint) |
| `--api-allowed-hosts` | `NWDB_API_ALLOWED_HOSTS` | none; comma-separated host names besides `localhost` and IP address literals, which are always allowed (see Security) |
| `--accept-lost-log` | `NWDB_ACCEPT_LOST_LOG` | off; a switch (the variable is `1`, `true`, `0` or `false`) |
| `--retention` | `NWDB_RETENTION` | unset: keep everything; otherwise a positive whole number and a unit `s`, `m`, `h` or `d`, such as `7d` |
| `--no-compaction` | `NWDB_NO_COMPACTION` | off; a switch like `--accept-lost-log`: do not merge parts |
| `--compaction-quiet` | `NWDB_COMPACTION_QUIET` | `60s`; the same syntax as `--retention` |
| `--min-free-bytes` | `NWDB_MIN_FREE_BYTES` | `1073741824` (1 GiB); a whole number of bytes; `0` turns the check off (see A full disk) |
| `--object-store` | `NWDB_OBJECT_STORE` | unset: local mode, the files in the data directory are the database; otherwise a bucket URL (see Bucket mode) |
| `--local-bytes` | `NWDB_LOCAL_BYTES` | `21474836480` (20 GiB); a whole number of bytes; bucket mode only |
| `--store-cache-bytes` | `NWDB_STORE_CACHE_BYTES` | `268435456` (256 MiB); a whole number of bytes; bucket mode only |
| `--graph-max-spans` | `NWDB_GRAPH_MAX_SPANS` | `20000000`; a whole number; the most spans one graph or entities query walks (see Entity graph) |
| `--take-over` | `NWDB_TAKE_OVER` | off; a switch like `--accept-lost-log`; bucket mode only |
| `--discard-local-log` | none | off; a switch; bucket mode only; the command line only |
| `--auth-file` | `NWDB_AUTH_FILE` | none; the path of the credentials file (see Credentials) |
| none | `NWDB_TOKEN` | none; one token with both rights, in place of a file; the environment only |
| `--tls-cert` | `NWDB_TLS_CERT` | none; the path of the certificate with its chain (PEM); needs `--tls-key` (see TLS) |
| `--tls-key` | `NWDB_TLS_KEY` | none; the path of its private key (PEM) |
| `--no-auth` | `NWDB_NO_AUTH` | off; a switch like `--accept-lost-log`: serve everybody, also on an address that other machines can reach (see When the server starts) |
| `--max-series` | `NWDB_MAX_SERIES` | `1000000`; a whole number; `0` turns the cap off (see The cap on metric series) |
| `--max-series-per-metric` | `NWDB_MAX_SERIES_PER_METRIC` | a quarter of `--max-series`; a whole number, at least 1 |
| `--help` | | print the options |
| `--version` | | print the version |

Addresses are `IP:PORT`; host names are not resolved. The data directory is
locked: a second process on the same directory fails to start. An argument or
a `NWDB_*` variable that is not valid UTF-8 is a usage error (exit code 2).

### Bucket mode

`--object-store URL` keeps the manifest and the parts in an object store:
`az://container/prefix`, `s3://bucket/prefix`, `gs://bucket/prefix`,
`file:///dir` or `memory://` (the last two are for tests). The container or
bucket must exist; the server does not create it. Credentials come from the
environment variables of the provider (`AZURE_STORAGE_ACCOUNT_NAME`,
`AZURE_STORAGE_ACCOUNT_KEY` and the others, `AWS_*`, `GOOGLE_*`; the store
crate's README lists them). The data directory then holds the write-ahead log,
a `node-id` file and the most recent parts, at most `--local-bytes` of them;
older parts are read from the bucket through a block cache of
`--store-cache-bytes` of memory. The engine README, "Bucket mode", says what is
written when. Without `--object-store` nothing changes: the database is the
files in the data directory.

At start in bucket mode one line names the bucket (scheme, container and
prefix only; a query string or user info in the URL is never printed) and the
two bounds. `GET /api/v1/stats` gains an object `bucket_requests`: the calls
and bytes the process has asked of the bucket since it started, by kind
(`puts`, `conditional_puts`, `gets`, `range_gets`, `multi_gets`, `ranges`,
`lists`, `deletes`, `bytes_up`, `bytes_down`). It is absent in local mode; no
other field changes.

One process owns a bucket. Three more switches decide what a start may do to
the owner:

- `--take-over` (`NWDB_TAKE_OVER`): set it for a deployment whose disk is
  disposable. It lets a node with an empty disk take a bucket whose manifest
  names another writer. That writer stops at its next commit, and what it
  acknowledged after its last flush is lost. Without it such a start is
  refused and nothing in the bucket is changed.
- `--discard-local-log`: for a node whose id is no longer the manifest's
  writer (another node took the bucket). It deletes this node's `wal/` and
  local `parts/`, giving up the records this node acknowledged after its last
  flush, and takes the bucket back. It is a command-line flag only: the
  environment variable of that name is not read, so a template that sets
  variables cannot discard a log by accident.
- `--local-bytes`, `--store-cache-bytes`, `--take-over` and
  `--discard-local-log` without `--object-store` are usage errors (exit code 2).

A fatal engine error ends the process with exit code 1. When it is the older of
two writers finding out that another one owns the bucket, the last line says
`another writer owns the bucket`.

The cargo feature `object-store`, on by default, adds the Azure, S3 and GCS
clients. A build without it (`--no-default-features --features sql`) still
opens `file://` and `memory://` and refuses the other schemes at start with a
message that names the feature. `scripts/bucket-check.sh` runs the whole
life cycle against the Azurite emulator.

### SQL endpoint

`--pg-addr` serves read-only SQL over the PostgreSQL wire protocol, so `psql`,
CloudBeaver or Grafana can query the stored data (the tables and what they
hold are in `crates/sql/README.md`). `--pg-addr ""` (or an empty
`NWDB_PG_ADDR`) turns it off. Port 0 picks a free port; the address that was
bound is in the `listening:` line on standard error, after `PostgreSQL on`.

```sh
psql -h 127.0.0.1 -p 4322 -U any -d nwdb -c 'select count(*) from spans'
```

Any user name and database name are accepted. A server without credentials asks
for no password. One with credentials asks for a token with the `read` right as
the password, and one with a certificate accepts encrypted connections only:

```sh
PGPASSWORD="$(cat reader.token)" psql \
  "host=nwdb.example.com port=4322 user=any dbname=nwdb sslmode=verify-full sslrootcert=ca.crt" \
  -c 'select count(*) from spans'
```

**Whoever may use this endpoint can read all stored data and can load the
server with statements, and may be able to end the server process. With
credentials that is every holder of a `read` token, without them everybody who
can reach the address.** The endpoint is read-only: nothing can be written
through it. The container image binds it on every interface (as it does the other
two ports). Publish `4322` only where it is used, and turn the endpoint off where
it is not, with `--pg-addr ''` after the name of the image: the image passes its
addresses as flags, and a flag wins over `NWDB_PG_ADDR`.

The endpoint is the Cargo feature `sql`, on by default. Only the binary uses
it; the library crate does not link the SQL library. It costs size: the release
binary is 120,678,144 bytes (115.1 MiB) with it and 15,295,520 (14.6 MiB)
without, and a clean release build takes 234 s against 47 s (4 CPUs). A build with
`--no-default-features` leaves it out: `--pg-addr` is then off unless given,
and giving it (or `NWDB_PG_ADDR`) with an address is a usage error (exit code
2).

SQL work does not run on the runtime that serves OTLP ingest and the HTTP API.
The sessions run on a runtime of its own with two worker threads named
`nwdb-sql`. Each statement is planned and run on threads that the SQL library
owns (a thread of its own for each running statement, a few for planning, and
blocking threads for the table scans), so a heavy query cannot take a thread
that ingest needs. It still shares the machine's CPUs and memory; each
statement is bounded by the limits in `crates/sql/README.md`. The limits and
the wire settings are the defaults: 64 sessions at once, 8 statements running
at once.

### Retention

With `--retention 7d` the server removes data once it is older than that.
Anything that is not a positive whole number followed by `s`, `m`, `h` or `d`
(zero, `1.5h`, `7`, `7w`, an empty flag) is a usage error and exits with code
2; unset keeps everything, and an empty `NWDB_RETENTION` counts as unset. A
background thread, every 10 seconds and after every flush, removes the parts
whose whole time window (15 minutes; 2 hours for metric points) is older than
the retention, in one step, so a query sees a part or does not. **A trace, or a
metric point, is kept for at least the retention after the start of its
window, and for at most the retention plus one window plus one maintenance
interval** (a window is 15 minutes, 2 hours for a metric point, and the interval 10
seconds, plus at most one step of a pass, the longest being one merge; data
that waits in the buffer is also written up to the flush interval after it
arrived).
Data that is already older than the retention when it arrives is accepted,
stored and then removed by a later pass; data with timestamps in the future is
kept until its window has aged out. Retention works on whole parts: a trace
whose spans arrived in different windows can lose its older part and keep the
newer one. Data still in the memory buffer is removed after it has been
written, not before. Removed data is deleted from disk; the log is rotated
after each flush, so `wal/` does not keep records that are already stored.

### Compaction

Every flush writes one small part per time window (15 minutes; 2 hours for
metric points), so a window that
keeps receiving data is many small parts and queries must open them all. A
background thread merges them: parts of similar size are merged once there are
four of them (so data that keeps arriving is rewritten a logarithmic number of
times, not once per flush), and a window that has received no new part for the
quiet period (60 seconds by default, counted from when the part became live in
this process, not from the event time of the data) is merged into one part.
The merge drops a span that was delivered twice, so a retry that crossed a
flush stops being counted twice (a metric point of the same series and time is
kept once at every flush, merge and read), and it reuses the stored text of the inputs
instead of rebuilding it, so the merged part is a good deal smaller than its
inputs. Queries and ingest go on during a merge; a merge never crosses a window
and takes at most 4 GiB of inputs. Retention runs first in each pass.
`--no-compaction` turns it off; `--compaction-quiet 5m` waits longer before
merging a window into one part. A merge that is running when shutdown begins is
abandoned: it leaves no part behind, loses nothing and is done again after the
next start; shutdown waits only for the input being verified or the chunk being
written (the engine README gives the bound). `/api/v1/stats` reports what
compaction has done.

### A lost log

The database records how far the write-ahead log has been flushed into parts.
If the log's files are gone or end below that position (a deleted `wal`
directory, a restored partial backup), the records acknowledged after the last
flush are lost, and the engine refuses to start rather than carry on as if
nothing happened. The process prints the engine's message, a line naming
`--accept-lost-log`, and exits with code 1. First look for the files: restoring
them lets the database open with nothing lost. Pass `--accept-lost-log` (or
set `NWDB_ACCEPT_LOST_LOG=1`) only when they cannot be found and losing those
records is acceptable: the server then starts a new log above the position and
carries on with the parts that exist. A new database is never refused.

Logs are plain lines on standard error: the addresses, a recovery summary,
shutdown, errors, warnings and what was read again. Nothing is logged for each
request. A line can be lost when nobody reads them (see Lines to the operator).

### A full disk

The server stops taking data before the disk is full. While the file system of
the data directory has less than `--min-free-bytes` free (1 GiB by default; `0`
turns the check off), every export, Arrow batch and annotation is refused with
`UNAVAILABLE` (503 on the API), which a Collector sends again. Nothing is
acknowledged that is not on disk. Queries go on, what is in memory is still
written out, and retention still removes expired data. Ingest comes back by
itself when space does. `/healthz` stays `ok`: the server is healthy for reads.

What is in memory has to be written out too, so more than the floor must be free
while something is: twice its bytes in addition. The floor is then still free
after the flush, except that a large request taken into an empty memory, and what
waits for the log when that is full, can each take a part of it. A request that is
refused while something is in memory starts a flush, and data is taken again as
soon as that is over. So between the floor and that sum the server takes data in
smaller steps, and writes more and smaller parts while the disk is that full. With
the default limits up to 512 MiB are in memory, so up to 2 GiB must be free for a
full buffer, and while they are nothing is refused for this reason.

A merge does not start while less is free than the floor and the bytes of the
parts it reads. A merge that is running goes on, and what it writes can bring the
free space below the floor. A merge or a flush that fails for lack of space is
tried again and ends nothing.

`/api/v1/stats` shows `disk_free_bytes`, and `min_free_bytes`, which is what a
request needs now: the floor and the addition for what is in memory.
`disk_free_bytes` is null while the check is off or the space cannot be read,
`min_free_bytes` only while the check is turned off with `0`.
`ingest_refused_disk` and `flush_failures` count.
The text of a refusal has the same numbers. On standard error one line says that
the free space fell below the floor and one that it is back, which is when a
sixteenth more than the floor is free, so that a disk that stays near the floor
does not give two lines for every flush. Data is taken again before that second
line, as soon as the floor is free. A server that starts with less than the
floor says so in one line, with the name of the flag. Data that is refused above
the floor, because of what is in memory, is seen in the refusals and the
statistics only.

The floor is a margin, not a reservation. If another program takes the last
space faster than the server can notice, or the check is off, a write of the log
fails. The server then stops with exit code 1 and `No space left on device` in
its last line, as for every failed log write. Nothing that was acknowledged is
lost. Started again, it answers queries and, with the check on, refuses ingest
until space is back. To start it needs little: room for one small file, and room
for one flush if the records waiting in the log fill the buffer of 256 MiB. With
less free than the floor from the beginning the server starts too, and says
among its first lines that it takes no data.
`scripts/disk-full-check.sh` runs both cases on a small disk.

The floor itself has to cover what the check does not count. For text that does
not compress that is up to about 170 MiB for the request that is being taken (one
of 64 MiB, its record and its part) and up to about 300 MiB for what waits for the
log. A floor below 512 MiB does not cover both with the default limits: a write of
the log can then fail as above, or a flush can fail for lack of space again and
again while nothing is taken, until retention or somebody frees some.

Known limits:

- Only the file system of the data directory is watched. If `wal/` or `parts/` in
  it is another mount or a link to one, the space there is not.
- In bucket mode the parts kept on the local disk, up to `--local-bytes` (20 GiB
  by default), are not removed to keep the floor free. On a disk of less than
  about 21 GiB they grow until ingest is refused, and it stays refused until the
  server is started with a lower `--local-bytes`.
- An Arrow batch that is stored as several requests can be cut when the free
  space falls below what is needed. The sender then sends the whole batch again,
  so the requests that were stored before the cut can be stored twice.
- A file system that reports no size, such as a memory file system without a
  limit, cannot be checked: the check is off there, and one line says so.
- Old log files that cannot be removed after a flush are tried again only by the
  next flush, which does not come while nothing is taken, and if only the sync of
  the directory after a removal fails, no more of them are removed until a restart.
- A server that is stopped while it cannot make a new log file says so and exits
  with code 1, although nothing is lost and the next start needs no flag.

## The OTLP door

The door is a small HTTP/2 server of its own (with TLS when a certificate is
given, else prior knowledge only), not a gRPC library: it reads the call itself
so that every byte is counted before it is held. With credentials, the token of a
call is checked before anything else (see Security). Four services are served, each with the method `Export`, on
the same port and by the same code:

- `opentelemetry.proto.collector.trace.v1.TraceService`,
- `opentelemetry.proto.collector.logs.v1.LogsService`,
- `opentelemetry.proto.collector.metrics.v1.MetricsService`, and
- `opentelemetry.proto.collector.profiles.v1development.ProfilesService`.

The path chooses only the decoder and the record's format tag; framing,
compression, size limits, budget, timeouts, call slots and the rule that the
reply follows durability are shared, and so are the pools: a trace, a log and
a metrics export draw on the same budget and the same call slots. The same port
also serves OpenTelemetry Arrow streams (see
[OpenTelemetry Arrow streams](#opentelemetry-arrow-streams)). Any other path
is `UNIMPLEMENTED`. Messages up to 64 MiB are
accepted (or the log's record limit, if that is smaller), uncompressed or after
decompression.

Limits, with their defaults. The ones with a field name are set in
`ServerOptions` (for a program that embeds the server); the binary uses the
defaults and has no flags for them.

| Limit | Default |
|---|---|
| Open connections (`otlp_max_connections`) | 1024; more wait in the accept queue. With credentials one more is accepted and waits for a place, and the oldest connection that has had no accepted call makes room for it |
| Connections without an accepted call, with credentials (`otlp_max_unaccepted`, `first_request_timeout`) | 256, each for at most 10 s (see Connections without an accepted request) |
| Concurrent streams per connection | 64; a 65th is refused with `REFUSED_STREAM` |
| Export calls in progress (`max_calls`) | 256, counted from before the first byte of the body is read |
| Header list size | 16 KiB |
| HTTP/2 flow-control window | 128 KiB per stream and per connection, adaptive windows off; largest frame 16 KiB |
| Keepalive pings | every 30 s, a connection that does not answer within 10 s is closed |
| Silence from a sender in the middle of a call (`stall_timeout`) | 20 s, then `DEADLINE_EXCEEDED` |
| Time to deliver a whole message (`receive_timeout`) | 30 s from the moment its budget is taken, then `DEADLINE_EXCEEDED` |
| Wait for a call slot or for budget (`budget_wait`) | 5 s, then `UNAVAILABLE` |
| Budget (`max_inflight_bytes`) | 512 MiB, see below |
| Zstd window | at most 8 MiB; a frame that asks for more is `INVALID_ARGUMENT`, and the message says to set the OpenTelemetry Arrow exporter's `arrow.zstd.window_size_mib` to 8 or less |

For each call:

1. `grpc-encoding` may be absent, `identity`, `gzip` or `zstd`; `zstdarrow1`
   to `zstdarrow10` (the names the OpenTelemetry Arrow exporter gives zstd at
   each level) are zstd. Replies always carry
   `grpc-accept-encoding: identity,gzip,zstd`.
2. The call takes one of the `max_calls` slots before the first byte of its
   body is read, and keeps it until the call ends. A call that cannot get a
   slot within `budget_wait` is refused with `UNAVAILABLE`.
3. The 5-byte message header is read. A length above the limit is refused at
   once, before any payload is read.
4. The length is taken from the budget, then the payload is read. A call that
   cannot get the budget within `budget_wait` is refused with `UNAVAILABLE`.
   From the moment the budget is taken the sender has `receive_timeout` to
   deliver the whole message, however steadily it sends; after that the call
   fails with `DEADLINE_EXCEEDED`, the stream is dropped and the budget is
   free. This deadline stops counting when the message is complete: the time
   the server spends decoding and waiting for the log is not held against the
   sender, because a failure reply after the record is durable would make it
   retry something that is already stored.
5. The stream must end after the message. A second message, or any further
   byte, is an error and nothing is stored.
6. A compressed message states its size: the gzip trailer, or the zstd frame's
   content size. Streaming zstd encoders (the ones gRPC libraries in Go use)
   write frames without a size; for those the size is assumed to be 64 times
   the frame's length, at least 1 MiB and at most the limit. If the frame
   expands to more than that, the output is discarded, the charge is given
   back, the whole decoding pool is taken (so this call runs alone) and the
   frame is expanded again with the limit as the cap; more than the limit is
   `RESOURCE_EXHAUSTED`. For metrics and profiles, read "the limit" as the
   largest request the decoding pool admits: an assumed size is cut to it, and
   only output that passes it is refused. A size above the limit is refused. For a stated size,
   more output, a different size, bytes after the compressed data, or corrupt
   data is an error.
7. The request is decoded on a blocking thread. Spans that cannot be stored (a
   trace or span id of the wrong length or all zero, a resource or scope over
   the decoder's limit) are skipped and counted; the rest is stored. Log
   records that cannot be stored (a trace or span id of the wrong length, no
   time at all, a resource or scope over the limit) are skipped and counted in
   the same way. A request with nothing left gets a success reply and nothing
   is logged. A trace request sent to the logs path, or a log request sent to
   the traces path, is not a valid message of the other service (the field
   numbers overlap but the wire types do not): it is `INVALID_ARGUMENT` and
   nothing is stored.
8. Otherwise it is handed to the engine. **The reply is sent only after the
   record is durable in the write-ahead log.** The reply is HTTP 200 with
   `content-type: application/grpc`, one message and the trailer
   `grpc-status: 0`. The message is an empty `ExportTraceServiceResponse`, or,
   if spans were skipped, one with `partial_success` carrying their number and
   the reason; senders do not retry those. For logs it is an empty
   `ExportLogsServiceResponse`, or one with `partial_success` carrying
   `rejected_log_records` and an `error_message` such as `record 2 of the
   request: time_unix_nano and observed_time_unix_nano are both zero`, or
   `record 2 of the request: its time is past the year 2262` (the time the
   record is filed under does not fit a signed 64-bit number of nanoseconds;
   the largest one that does is accepted), or an id of the wrong length or an
   origin over its limit (the first reason); the other records of
   the request are stored.
   **A sender's retry stores the records again.** A log record has no
   identity, so a request whose outcome the sender did not learn (and that it
   therefore sends again) is stored twice. The door never fails once the record
   is durable, so a retry follows only a reply that was lost on the way.

Errors are replies with HTTP 200 and `grpc-status` and `grpc-message` in the
headers and no body:

| Situation | gRPC status | Sender should |
|---|---|---|
| No valid token, on a server with credentials; checked first, whatever the path | `UNAUTHENTICATED` | not retry until its token is changed |
| A valid token without the right `ingest` | `PERMISSION_DENIED` | not retry until its token is changed |
| The connection is being closed (as one without an accepted call, or because its tokens were removed) | `UNAVAILABLE` | retry; nothing was stored |
| Not one of the four `Export` methods, not `application/grpc`, unknown `grpc-encoding` | `UNIMPLEMENTED` | not retry |
| Request does not decode; bad framing; second message; bad or mismatched compressed data | `INVALID_ARGUMENT` | not retry |
| Message, or its decompressed size, above the limit | `RESOURCE_EXHAUSTED` | not retry: it can never succeed |
| Sender silent for too long (`stall_timeout`), or the whole message not delivered in time (`receive_timeout`) | `DEADLINE_EXCEEDED` | retry |
| No call slot or no budget within `budget_wait`; the message says which limit | `UNAVAILABLE` | retry with back-off |
| Buffers full (`Unavailable`), or shutting down | `UNAVAILABLE` | retry later |
| Fatal engine error | `UNAVAILABLE` | retry; the process shuts down and exits with code 1 so a supervisor restarts it and recovery runs |
| Anything else | `INTERNAL` | |

### What the budget bounds

The budget (`max_inflight_bytes`, 512 MiB by default) is split in two halves
of one pool each:

- **Bytes read.** A message takes its length from the first half before its
  payload is read, and keeps it until the record is durable or the call has
  failed. Stalled and slow senders therefore hold only what they have sent, and
  only up to the budget, and only until `receive_timeout`.
- **Expansion and decoding.** Before decompression and decoding a message
  takes a multiple of its decompressed size plus 64 KiB from the second half
  (the stated size for compressed messages, the assumed size for zstd frames
  that state none): 16 times for traces, 28 times for logs (for metrics see
below); a zstd-compressed
  message takes a further 240 KiB (`ZSTD_DECODE_FIXED`). Decoded batches are
  the main memory use. The factor comes from the heap the decoder holds at its
  peak, which is more than the finished batches, and a compressed message also
  has its decompressed request in this pool, one more time its size. For traces
  the worst shape measured is 14.0 times the request (see the README of the
  otlp crate). A log record can be as small as 11 bytes, and the builders'
  buffers double as they grow, so just past a power of two (1,025, 2,049 or
  4,097 records with only a time) the peak is 21 to 22 times the request, which
  is why logs have a larger factor; the worst shape is 0.75 of the charge (0.76 with a very large row limit). The
  tests `decoding_never_needs_more_than_the_door_charges` (one for each signal)
  check the charge against the worst shapes at several sizes, using the
  constants the door uses. The charge is measured for the default batch limits
  (8,192 rows). The binary never sets other limits, but a program that embeds
  the server and sets a small row limit (each batch then costs a few kilobytes
  however small it is) needs a larger charge.

**Profiles.** `/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export`
takes `PROFILES_DOOR_FACTOR` (29: the decoder's `PROFILE_DECODE_FACTOR` and one
more for the decompressed request) times the decompressed size plus
`PROFILE_DECODE_FIXED` (11 MiB), and a zstd frame its further 240 KiB. As for
metrics, a request whose charge is more than the whole decoding pool is
`RESOURCE_EXHAUSTED`, nothing is stored, and the message names the largest
request accepted: with the default pool (256 MiB) that is 8,858,659 bytes,
about 8.45 MiB. A zstd frame that states no size and is over about 135 KiB
compressed is charged that largest request, so such calls run one at a time and
other calls may wait up to the budget wait for the pool. A pool under `PROFILE_DECODE_FIXED` (a `max_inflight_bytes`
under 22 MiB) accepts no profiles request. The header
`otlp-profiles-development-version` may be absent; if sent, it must be there
once with the value `1`, otherwise the call is `INVALID_ARGUMENT` before its
body is read. Profiles that cannot be stored are skipped whole and counted in
`partial_success` (`rejected_profiles`, and the first reason as
`error_message`); a request with nothing left stores nothing. The rules are in
the README of `nwdb-otlp`. There is no OpenTelemetry Arrow stream for profiles.

**Metrics.** `/opentelemetry.proto.collector.metrics.v1.MetricsService/Export`
takes `METRICS_DOOR_FACTOR` (43: the decoder's 42 and one more for the
decompressed request, which a compressed message holds) times the decompressed
size plus
`METRICS_DECODE_FIXED` (96 KiB, not the 64 KiB of the other two: one point
already peaks near 90 KB), and a zstd frame its further 240 KiB. Unlike the
other two services, a metrics request whose charge is more than the whole
decoding pool is not run alone: it is `RESOURCE_EXHAUSTED` and nothing is
stored, because a point is a few bytes on the wire and hundreds in memory.
With the default pool (256 MiB) the largest decompressed request accepted is
(256 MiB - 96 KiB) / 43 = 6,240,398 bytes, about 5.95 MiB (6,234,683 bytes in a
zstd frame); a sender with more points sends several requests. A zstd frame
that states no size and is over about 95 KiB compressed is charged that largest
request, so such calls run one at a time and other calls may wait up to the
budget wait for the pool. Rejected points
come back in `partial_success` (`rejected_data_points`, `error_message`), and
the reply follows durability as for the others. The test
`decoding_never_needs_more_than_the_door_charges` in
`tests/regressions_decode_peak_metrics.rs` checks the charge against the worst
shapes, which are points of 11 bytes (a histogram, exponential histogram or
summary point that holds only its time) at 4,097 points, and those requests
sent gzip and zstd compressed, counting the vector the door expands into (its
capacity, up to twice the request) and the compressed frame it keeps. The
worst of them is 0.84 of the charge, so the compressed path needs no more
than the one extra times the request.

The zstd part is for the decoder's own memory, which zstd allocates in the C
heap, where the factor was not measured: a context of about 96 KB (96,208
bytes measured) and, for a frame that sets a large window (the door accepts up
to 2^23), a buffer of one block, 128 KiB; the largest measured for a small
request is 228,732 bytes, rounded up to 240 KiB. Without it, a small zstd
request used up to 3.7 times its charge, about 190 KB each, 50 MiB at 256 call
slots. gzip needs no such part: its inflate state is about 43 KB in the Rust
heap (43,357 bytes measured), the door frees it before it decodes, and the
larger of the two is inside the 64 KiB fixed part (`tests/regressions_door_gzip_memory.rs`
counts it).

Two pools, not one, so that a request never waits for more of a pool it holds
a part of. A request that needs more than a whole pool is charged the whole
pool: it runs alone instead of never. So the budget is a bound for requests
that fit it; a single trace or log request can use more (up to about 64 MiB
uncompressed, more while decoding). A metrics request that needs more than the
pool is refused (see Metrics above), and so is a profiles request (see Profiles
above).

The permits are held by the work, not by the call. If the sender resets its
stream or closes the connection while a message is being expanded and decoded,
the blocking task goes on, and the charge stays taken until that task has
finished and freed its memory. Once the record is handed to the engine, the
charge is given back when the log has it, whether or not the call is still
there.

What remains **outside** the budget, and its bound:

- **First frames.** A call reads the first DATA frame of its body (up to
  16 KiB) before it knows the message's length and so before it can wait for
  budget. At most `max_calls` calls are past the slot at once, so this is at
  most `max_calls` x 16 KiB: 4 MiB by default. Streams that wait for a slot
  have read nothing.
- **What HTTP/2 buffers.** Data a client has sent that no call has read yet
  waits in the HTTP/2 library, bounded by flow control: the connection window
  is 128 KiB and is shared by all streams of the connection, so a connection
  holds at most 128 KiB of unread data (128 MiB for 1024 connections).
  Windows are set explicitly (128 KiB per stream and per connection, no
  adaptive resizing, frames of 16 KiB). Each open stream also holds its
  request headers, at most 16 KiB (the header list limit) and in practice a
  few hundred bytes; with 64 streams a connection can hold up to 1 MiB of
  them. These bounds multiply with `otlp_max_connections`; lower it if the
  door is exposed to many untrusted connections.
- **The engine's buffers**, which hold accepted records until they are flushed
  and have their own limits (see the engine README).

### OpenTelemetry Arrow streams

The door also serves the three streaming methods of OpenTelemetry Arrow
(OTAP), which the Collector's OpenTelemetry Arrow exporter uses:

- `/opentelemetry.proto.experimental.arrow.v1.ArrowTracesService/ArrowTraces`,
- `/opentelemetry.proto.experimental.arrow.v1.ArrowLogsService/ArrowLogs`, and
- `/opentelemetry.proto.experimental.arrow.v1.ArrowMetricsService/ArrowMetrics`.

Each call is a bidirectional stream. The sender writes gRPC messages, each a
`BatchArrowRecords`; the door answers each batch with one uncompressed
`BatchStatus` (`batch_id`, `status_code`, `status_message`), in the order the
batches become durable. `grpc-encoding` is chosen as for `Export` (the
exporter's `zstdarrowN` is zstd per message). Traces, logs and metrics are all
served.

The messages of a stream are decoded in order, by one decoder that keeps the
stream's dictionaries from message to message. A batch is cut into OTLP
requests of whole rows of about `arrow_request_bytes`, and each request is
stored as an `Export` request is: the same decoder, the same format tag, the
request's bytes as the record. A metric with many data points can be cut
between its points; each piece repeats the metric, its resource and its scope,
and the points of the pieces are those of the metric, each stored once. The
next message is read without waiting for
the previous batch to be durable; **a batch's status is sent once every request
it became is durable**.

For each message:

1. The 5-byte header is read. A stream that waits here holds no call slot and
   nothing of the budget.
2. The batch takes a place among the stream's un-acknowledged batches, then a
   call slot, which it keeps until its status is sent.
3. The length is taken from the bytes-read pool, also until the status is
   sent, and the payload is read under `stall_timeout` and `receive_timeout`.
4. A compressed message is expanded as for `Export` (stated size, assumed size,
   expanded again up to the limit), under a charge from the decoding pool of
   twice the size plus 64 KiB (and 240 KiB more for zstd), taken alone; once
   expanded, the charge shrinks to the expanded message.
5. The decoder reads the message's headers and gives an upper bound of what
   decoding the message and holding its batch take beyond the message (the IPC
   bodies, copied and expanded, the bookkeeping of every row they declare, the
   schemas, and what the message adds to the stream's dictionaries). A first
   message whose bound alone is more than the decoding pool can ever grant
   beside it is `RESOURCE_EXHAUSTED`, with a status that says to lower the
   exporter's batch size or raise `max_inflight_bytes`.
6. Beside the message, the decoding pool is charged for that bound and for the
   requests of the batch, counted as one request of the size requests are cut
   to (step 8), all of it at once. If that is not free now, the stream gives
   back the expanded message and its charge, waits up to `budget_wait` for all
   of it in one piece, and expands the message again. A stream never waits for
   the decoding pool while it holds a part of it, so two streams can never each
   hold what the other waits for.
7. The message is decoded on a blocking thread, and the decoder plans the
   batch's requests: how many, their total and the largest, without building
   any. What the stream keeps between messages (its dictionaries and schemas)
   is taken from the dictionary pool (see Dictionaries below); the part of it
   the message added is counted in both pools while the batch is held. Then,
   before anything is built or stored, the plan decides: requests that come to
   more than `arrow_batch_bytes`, or a largest request the decoding pool can
   never charge beside the batch, make the batch too large
   (`RESOURCE_EXHAUSTED`, with a status that names what to change); otherwise
   the request charge becomes exactly what the largest request needs. If the
   part of it that is missing is not free at once, the batch is answered
   `UNAVAILABLE` with nothing stored, because waiting for it would mean waiting
   while holding a part of the pool.
8. The requests are built and stored one after another, each built when its
   turn comes and handed to the engine once the one before it is durable, all
   under the batch's one request charge. A request is charged as an `Export`
   request (16, 28 or 43 times its size for traces, logs or metrics, plus
   64 KiB, or 96 KiB for metrics) and decoded on a blocking thread. The stream
   reads its next message as soon as the first request of the batch is with
   the engine; a task of the batch stores the others. The decoded batch is
   given back once its last request is built. Between two requests, shutdown
   and a sender that is gone stop the batch, which then gets no status.
9. When the engine has no room for a request (its memory buffer or its log
   has too much waiting, which clears as it flushes: the refusal that the
   `Export` door turns into `UNAVAILABLE` for the sender to retry), the door
   keeps the request it built, under its charge, and offers it again every
   50 ms until the engine takes it, for up to `budget_wait`, while the server
   is not stopping and the sender is there. The stream reads nothing more
   while its first request waits; a later request waits in the task of its
   batch, and the stream goes on reading. Neither takes more of any pool than
   it holds. If the engine still has no room after that, a batch of which
   nothing is stored is answered `UNAVAILABLE`, and a batch of which a request
   is stored gets no status and the stream ends `UNAVAILABLE` (the
   later-message rule).

Requests are cut at `arrow_request_bytes`, or smaller when a request that size
could never be charged; never smaller because of what a sender sends. A
request is larger only when it is one row (a span, a log record or one data
point of a metric). A charge the decoding pool can never grant beside what the
batch already holds is "too large", not "busy": unlike an `Export` request, a
request the door cut itself is never run alone with the whole pool.

| Situation | Answer |
|---|---|
| Every request of the batch durable | status `OK`; its `status_message` says how many rows the OTLP decoder left out, if any |
| The engine has no room for the first request of the batch within `budget_wait` (step 9), a request fails to become durable, or the charge for the largest request is not free at once | status `UNAVAILABLE`; the stream goes on |
| First message of the stream, nothing of its batch stored: not valid OTAP, over a decoder limit, more than the decoding pool, or more than `arrow_batch_bytes` | status `INVALID_ARGUMENT` or `RESOURCE_EXHAUSTED`, then the stream ends with `grpc-status: 0`; a message that is not protobuf has no batch id and ends the stream with that code instead |
| The same on a later message; a request the decoder refuses after the first request of its batch; a later request of a batch that the engine has no room for within `budget_wait` (step 9); a batch id used again while the batch that has it has no status; no budget, call slot or place among the un-acknowledged batches within `budget_wait`; no dictionary room (see Dictionaries) | no status for that batch; the statuses owed are sent, then `grpc-status: 14` (`UNAVAILABLE`) |
| Below the protocol: bad framing, unknown `grpc-encoding`, zstd window, a message over the limit or over the bytes-read pool, `stall_timeout`, `receive_timeout` | the code `Export` gives for it, after the statuses owed; no status for that message |
| The sender half-closes; no message within `arrow_idle_timeout`; the stream is older than `arrow_max_age` | the statuses owed, then `grpc-status: 0` |
| Shutdown | the stream stops reading; a batch stops between two requests without a status; the statuses owed are sent as their batches become durable, then `grpc-status: 14` |
| The token of the stream was removed (looked at every 30 s) | the stream stops reading, sends the statuses owed as their batches become durable, then `grpc-status: 14` with a text that says to open a new stream with a valid token |
| Asked to end, for another stream's place or dictionary room | the stream stops reading, sends the statuses owed as their batches become durable (a batch being stored is finished), then `grpc-status: 14`; the exporter opens a new stream |
| `max_arrow_streams` streams open | the open stream that has owed no status for the longest is asked to end (a stream that owes none comes before every stream that owes one, and a stream that has not read a whole message yet comes last, and is not asked at all for half of `budget_wait` after it got its place; while there is nobody to ask, the new stream looks again every 50 ms); the new stream waits for its place up to `budget_wait`, first come first served, else it is refused with `UNAVAILABLE` |

A stream that ends before it has sent a status gets a trailers-only reply.
Rows the OTLP decoder refuses (as `Export` would: a span with an id of the
wrong length, a log record without a time, a metric without a name, a sum or
histogram without an aggregation temporality) are left out and the rest of the
batch is stored. Its status is still `OK`, with a `status_message` such as `1000
log records of the batch were not stored; the first: record 0 of the request:
time_unix_nano and observed_time_unix_nano are both zero` (the request is the
one the door cut); the `Export` reply carries the same in `partial_success`.
`INVALID_ARGUMENT` and `RESOURCE_EXHAUSTED` statuses are permanent for the
exporter: it drops the batch, so they are sent only while nothing of the batch
is stored. On a later message the fault can lie in the state the stream built
from earlier messages rather than in the batch, so that batch gets no status:
the exporter sends every batch without a status again on a new stream, where
it is the first message.

**Dictionaries.** What a stream keeps between messages grows by is taken from
the dictionary pool. When the pool does not have it, the streams that owe no
status and hold dictionaries are asked to end, those that hold most first,
provided that together with what is free they hold enough; the stream waits for
their room up to `budget_wait`. Otherwise the stream ends `UNAVAILABLE`
without a status for that batch. One stream may hold the whole pool; more than
the whole pool is too large, which on a first message is a permanent
`RESOURCE_EXHAUSTED`.

**What a re-send can store twice.** The exporter sends again every batch that
was answered `UNAVAILABLE` and every batch whose status it did not get before
the stream ended. Everything the plan decides comes before the first request is
stored, so a batch refused for its size, or answered `UNAVAILABLE` because its
request charge was not free or the engine had no room for its first request,
has nothing stored. Requests of a re-sent batch that were already stored are
stored again in exactly these cases, and no other:

- the engine had no room for a later request of the batch for all of
  `budget_wait` (the requests before it);
- a request failed to become durable, which is a failure of the log (the
  requests before it);
- the OTLP decoder refused a later request (the requests before it);
- shutdown or a sender that is gone stopped the batch between two requests
  (the requests before the stop);
- the status was lost on the way: the connection broke after the batch was
  stored (all of them).

`arrow_batches_without_status_partly_stored` counts the batches of the first,
third and fourth case (the server cannot see the last one; the second is
answered `UNAVAILABLE`). Spans and metric points de-duplicate (a merge drops
the copy: `duplicate_spans_dropped` counts it; until then counts can include
it); log records have no identity and are stored twice.

Bounds, set in `ServerOptions`:

| Bound | Default |
|---|---|
| Open Arrow streams, all connections together (`max_arrow_streams`) | 64 |
| Dictionaries of all streams (`arrow_dictionary_bytes`) | 256 MiB, a pool of its own; a stream gives its part back when it ends. One stream may hold all of it |
| Un-acknowledged batches per stream (`arrow_max_unacked`) | 32; the door reads no further message of the stream until a status has been sent |
| Silence between messages (`arrow_idle_timeout`) | 60 s |
| Age of a stream (`arrow_max_age`) | 10 min, checked between messages |
| Size of the requests a batch is cut into (`arrow_request_bytes`) | 4 MiB, or less when a request that size could never be charged |
| OTLP one batch is stored as, all its requests together (`arrow_batch_bytes`) | 256 MiB; a larger batch is refused before any of it is stored |

The decoder's limits that must fit the pools are taken from them: the
dictionaries of one stream at most the dictionary pool, and the request of one
row at most what the decoding pool can charge for it. What decoding one
message takes is checked against the decoding pool by the door (step 5). The
other decoder limits are its defaults (see the README of the otap crate).

A stream the door does not read stalls the other streams of its connection,
because the connection's flow-control window is no larger than one stream's.
So the wait for a place among the un-acknowledged batches is bounded by
`budget_wait`, like every other wait. A sender that never reads its statuses
(its window for them stays closed) has at most `arrow_max_unacked` batches read
(one more status may sit in the HTTP/2 layer); after `budget_wait` its stream
ends and gives back everything except those small status messages, which wait
with the stream until the connection closes. Besides the pools, a stream holds
between messages the rest of the last DATA frame it read (less than 16 KiB).

## The HTTP API

The API speaks HTTP/1.1 only, with TLS when a certificate is given. It serves at
most 256 connections at once (more wait in the accept queue; with credentials the
oldest one without an accepted request makes room for a new one), gives a client
10 s to send the request headers, which may have at most 128 KiB (431 above it),
and runs at most 64 requests at once (more wait), except `/healthz` and
`/api/v1/stats`, which answer from memory and never wait for a slot (`/healthz`
answers for any `Host`; `/api/v1/stats` passes the `Host` check like every
other request). A request
holds its slot until its response has been sent, and also as long as work for it
is running: a query that was started keeps the slot until it has finished even
if the client has gone, and the task that renders a trace keeps it for as long
as it holds the trace's rows.

A client that does not read its response cannot hold a slot for ever: a
response that makes no progress on the socket for `api_write_timeout` (30 s by
default, a field of `ServerOptions`) is aborted. The connection is closed, the
task that renders the response ends, and its rows and its slot are freed. A
client that reads slowly but steadily is not cut off, unless the token it used
was removed. With credentials the server looks every 30 s whether the token of the
last accepted request of a connection is still valid, and ends the connection if
it is not (see A token that was removed).

**Write requests.** `/api/v1/annotations` takes a POST and every other route a
GET. A path that takes a POST answers 405 to a GET; a path of the API that
takes only GET answers 405 to a POST, and 405 to every other method, `HEAD`
included (`/healthz` too: a health check sends a GET); a path that does not
exist answers 404 whatever the method. On a server with credentials all of this
is for a request with a valid token: without one the answer is 401. A handler of a write path receives the body through
`JsonBody` (in `src/api/body.rs`), which applies these rules after the `Host`
check and after the request has its concurrency slot, so the bodies held in
memory at one time are at most the limit x 64 slots. The body is handed over as
it was sent; the handler parses it, and decides what an empty body means.
Requests that are refused: 403 for a cross-site `Origin` or `Sec-Fetch-Site`
(see Security), 415 for a `Content-Type` that is not `application/json` in
UTF-8 or for a `Content-Encoding` other than `identity` (the API does not
decompress), 413 for a body over the limit, 408 for a body not received in
time. A `Content-Length` over the limit is refused before any byte of the body
is read; a body without one (chunked) is read up to the limit and refused once
it passes it. A 408 or a 413 carries `Connection: close` and the connection
ends after the response, whatever of the body was already received. A 403 or a
415 does not close the connection by itself: the body is not read, and when it
was sent whole the next request on the connection is served; when the rest of
the body has not arrived, the connection ends after the response.

| Limit | Default |
|---|---|
| Request body (`api_max_body_bytes`) | 1 MiB; worst-case memory for bodies is limit x 64 slots, 64 MiB by default |
| 64 concurrent annotate requests, each the largest well-formed one (1000 items filling the 1 MiB body) | at most 2.5 x limit x 64 slots, 160 MiB by default. The text exists as the body, as the items parsed from it, and as the annotations the engine keeps in its buffers until they are flushed (that is where the earlier "3 x" came from), but the body is freed once it is parsed and the three are not all there at once. Measured: a peak of 119 MB (1.8 x limit per request), 70 MB of it kept by the engine's buffers afterwards |
| 64 concurrent malformed requests of the largest size | a string where an object, a number or a bool is expected gets a fixed message that does not quote it, so the request holds its body and nothing more: 1.5 x limit measured (the HTTP layer holds a body in pieces while it is received), 96 MiB for 64. A field name of a megabyte is the worst case: serde copies it into its error message once (with the growth of the string, twice its size at the moment of the copy), so that one request peaks at 3.5 x limit; the reply is cut to 160 bytes and the message is freed at once. The parse of a request runs on a runtime thread without waiting, so no more parses are in flight than the runtime has threads; 64 such requests measured 1.5 x limit x 64 = 100 MB. Absolute ceiling if every one of the 64 were parsing at the same moment: 3.5 x limit x 64 = 224 MiB. (`tests/regressions_annotate_memory.rs` asserts the bound of each of these rows: 2.5 x limit x 64 for the first, 2 x limit x 64 for 64 malformed ones, and alone 2 x limit for a string and 4 x limit for a field name) |
| Time to receive a whole request body (`api_body_timeout`) | 30 s from the moment the request has its slot, then 408 and the slot is freed |

Neither has a command-line flag. The body timeout is a total, not a time
without progress: a sender that trickles one byte at a time is cut off at the
deadline like one that stops, so no sender holds a slot longer than the
timeout.

All responses are JSON, except `/healthz` and the protobuf form of a trace.
Errors are always `{"error": "<message>"}`, and small whatever was sent: a
message that would repeat the request is cut (at most 160 bytes of the text of
a malformed body, with its line and column; at most 64 bytes of the name of an
unknown parameter). 400 for bad input (including an
unknown parameter name and percent-encoding that is wrong or not UTF-8), 404
for a missing trace or path, 405 for a method the path does not take, 408, 413
and 415 for write requests (above), 421 for a `Host`
that is not allowed (see Security), 401 without a valid token and 403 without the
right on a server with credentials, 403 for a cross-site write request, 503 for an engine that is
unavailable or fatal, 500 otherwise. The one exception is a request that the HTTP library
cannot parse at all (for example a header line without a colon) or whose head is
too large: the library
answers it itself with status 400, 414 or 431 and no body, before any of this code runs.
Fields that are null are left out. In percent-encoding `%` must be followed by
exactly two hex digits.

Time values are Unix nanoseconds, written as the unsigned numbers the sender
sent. `from` is inclusive and `to` exclusive (both are signed 64-bit numbers).
By default `to` is now and `from` is one hour earlier.

**`GET /healthz`** returns `ok`, or 503 with a JSON error when the engine is in
its fatal state (it accepts and flushes nothing; restart it).

```sh
curl http://127.0.0.1:4320/healthz
```

**`GET /api/v1/stats`** returns the engine counters: `records_ingested`,
`bytes_ingested`, `acked_lsn`, `flushed_lsn`, `buffered_bytes`, `parts`,
`flushes`, `flushing`, `fatal`, `last_error`, `payload_logical_bytes`,
`payload_unique_bytes`, `payload_stored_bytes`, `maintenance_passes`,
`retention_parts_removed`, `last_maintenance_error` and the compaction
counters `merges_done`, `parts_merged_away`, `duplicate_spans_dropped`,
`merge_input_bytes`, `merge_output_bytes`, `windows_with_many_parts` (windows
that now have more than one part of a kind, span, annotation, log and metric
parts counted apart; `0` means everything is settled), `merging` (a merge is running),
`last_compaction_error`, and what the graph routes did since the start
(`graph_queries`, `graph_refused_busy`, `graph_cut_by_cap`,
`graph_stopped_by_deadline`, `graph_stopped_client_gone`, `graph_spans_walked`:
see "Entity graph"), and for annotations `annotations_buffered` (in the
memory buffers, not yet in parts), `annotation_parts` and `annotation_bytes`
(the annotation parts on disk and their size), `annotations_written` (records
written into parts since the start), `annotations_dropped` (annotations
whose trace was gone when they were to be written) and `annotations_superseded`
(records that merges of annotation parts left out because a newer record of the
same annotation existed), and for logs `logs_buffered` (rows in the memory
buffers), `log_parts`, `log_bytes` and `log_rows` (the live log parts, their
size and their rows), and for metrics `metrics_buffered` (points in the memory
buffers), `metric_parts`, `metric_bytes` and `metric_points` (the live metric
parts, their size and their points) and `metric_points_deduplicated` (points
that flushes dropped because the same series and time came earlier in the same
flush, and that merges dropped because an earlier input held them), and for
profiles `profiles_buffered` (samples in the memory buffers), `profile_parts`,
`profile_bytes` and `profile_samples` (the live profile parts, their size and
their samples), and for the disk (see "A full disk") `disk_free_bytes` (the
bytes that were free in the data directory when the server last looked, some
seconds ago at most while nothing is sent; null while the check is off or the
number cannot be read), `min_free_bytes` (the free bytes a request needs now:
the floor and twice the sum of `buffered_bytes` and what waits for the log; null
only while the check is turned off),
`ingest_refused_disk` (requests refused because less was free, since the start;
an Arrow batch that waits is refused several times) and `flush_failures`
(flushes that failed since the start), and
what the OpenTelemetry Arrow streams did since the start: the streams that
got a place (`arrow_streams_opened`) and why each ended
(`arrow_streams_ended_sender_closed`, `arrow_streams_ended_asked`: asked to
end for another stream's place or dictionary room,
`arrow_streams_ended_age`, `arrow_streams_ended_idle`,
`arrow_streams_ended_stopped`: shutdown, and `arrow_streams_ended_error`:
everything else, a batch that ended the stream included); every batch read by
its status (`arrow_batches_ok`, `arrow_batches_unavailable`,
`arrow_batches_invalid_argument`, `arrow_batches_resource_exhausted`) or
without one (`arrow_batches_without_status`), and of those the batches with
one or more requests stored (`arrow_batches_without_status_partly_stored`,
which their sender sends again: see "What a re-send can store twice"); and
the requests the engine took (`arrow_requests_stored`; each is one record of
`records_ingested`). The three `payload_*`
fields are for the flushed parts: the large text (prompts, completions, tool definitions and
results, and other long values) their spans hold, counting every use; the same
text with each distinct piece counted once per part; and what that takes on
disk after compression. In agent traces the second is a small fraction of the
first. A trace reads back exactly as it was
sent either way. `maintenance_passes` counts the maintenance passes since the
start (failed ones too), `retention_parts_removed` the parts that retention
removed, and `last_maintenance_error` is the error of the most recent pass that
failed, or null.

```sh
curl http://127.0.0.1:4320/api/v1/stats
```

It also has the counters of refused tokens, failed TLS handshakes, dropped lines
and the series cap: see "What `/api/v1/stats` says about it" under Security. On a
server with tokens and TLS the request needs a token with the `read` right, here
from a file that holds `Authorization: Bearer <token>`, so that it is not in the
list of processes:

```sh
curl --cacert ca.crt -H @reader.header https://nwdb.example.com:4320/api/v1/stats
```

**`GET /api/v1/traces/{trace_id}`** (32 hex digits) returns all spans of the
trace in the engine's order (by start time), then its annotations.

```sh
curl http://127.0.0.1:4320/api/v1/traces/0af7651916cd43dd8448eb211c80319c
# {"trace_id":"0af7...","spans":[{"span_id":"b7ad...","name":"chat gpt", ...}],
#  "annotations":[{"name":"quality","source":"judge","time_ns":1700000000000000000,"value":0.9}]}
```

`annotations` follows `spans` and is left out when the trace has none. It
holds at most 1000 annotations, ordered by span id (trace-level ones first),
name, then source; when more exist the answer has `"annotations_truncated":
true`. An annotation has `name`, `time_ns` and, when present, `span_id`,
`source` (left out when empty), `value`, `label` and `comment`. The spans and
the annotations are read from one snapshot. At most 1000 annotations of at
most about 9.4 KB of JSON each (a comment of 4096 characters that JSON writes
as two bytes each) make at most about 9.4 MB of JSON; they are written one at
a time into the stream, never held as JSON, and what is held while
they are written is the rows of the annotations read with the trace: up to
1000 of them with their comments, each at most about 4.9 KB (the comment's
4096 bytes, name, source and label of 128, 128 and 256 bytes, the record of
about 160 bytes and the allocator's rounding), so at most about 4.9 MB per trace
view and, for 64 at once, 311 MB, on top of the rows of the spans. The protobuf form (below) has no
annotations and is the same bytes with or without them.

A span has `span_id`, `parent_span_id`, `name`, `kind`, `start_ns`, `end_ns`,
`status_code`, `status_message`, `trace_state`, `service_name`, `scope_name`,
`scope_version`, `resource_schema_url`, `scope_schema_url`, the promoted
columns (`operation`, `provider`,
`request_model`, `response_model`, `input_tokens`, `output_tokens`,
`conversation_id`, `session_id`, `user_id`, `agent_name`, `tool_name`,
`error_type`), `flags` and the three `dropped_*_count` fields when not zero,
and `resource` and `attributes` (objects), `resource_dropped_attributes_count`
and `scope_dropped_attributes_count` (when not zero), `scope_attributes`
(object, only when the scope has attributes), `events` and `links` (arrays).
The JSON of a trace is streamed in chunks of about 64 KiB as it is written
(`Transfer-Encoding: chunked`), so a trace is never held as JSON; the rows of
the trace are still held in memory. Whatever is stored, the output is valid
JSON: bytes that cannot be read are shown as `{"$unparsed": "<base64>"}` (see
the otlp README). If the server fails in the middle of a response, the
connection is cut instead of the body being ended. Keys of an object appear in
stored order and a key the sender repeated appears twice.
Attribute values map as follows: strings, bools and ints as themselves;
doubles as numbers, with NaN and the infinities as the strings `"NaN"`,
`"Infinity"`, `"-Infinity"`; arrays as arrays; key-value lists as objects;
bytes as base64; an unset value as `null`. 

If `Accept` contains the media range `application/x-protobuf` with a quality
other than 0, the response is the trace as an OTLP `ExportTraceServiceRequest`
instead:

```sh
curl -H 'Accept: application/x-protobuf' -o trace.pb http://127.0.0.1:4320/api/v1/traces/0af7651916cd43dd8448eb211c80319c
```

**`GET /api/v1/traces?from=&to=&service=&model=&error=&limit=`** lists trace
summaries. `service` is the root span's service, `model` matches any span's
request model, `error` is `true` or `false`, `limit` is 1 to 1000 (default 20).
Five more parameters keep the traces that have an annotation (as the trace
view shows it, after overwrites and deletes) that passes all of them:
`annotation` (its name), `annotation_source`, `annotation_min` and
`annotation_max` (the annotation has a value at least or at most this; one
without a value passes neither), and `annotation_label`. The last four are
refused with 400 without `annotation`, and `annotation_min` and
`annotation_max` must be finite numbers (`inf`, `NaN` and `1e400` are 400).
Every listed trace shows its annotations (all of them, not only the one that
matched) as `annotations`, **at most 8 and without their `comment`** (the trace
view has the comments and up to 1000 annotations), with
`"annotations_truncated": true` when there are more than 8; both are left out
when it has none. Everything the reply shows is read from one snapshot before
the first byte is sent, with one pass over the buffered annotations for each
batch of 100 listed traces (10 passes for 1000 traces, not one per trace), and
the snapshot is dropped then: a client that reads slowly keeps no part files
open, so merges and retention free their disk space whatever the clients do.
An engine error found while reading is an ordinary error response (503 or 500
and JSON), not a cut-off 200. The reply is written trace by trace into the
response (`Transfer-Encoding: chunked`) from the rows held, and never held as
JSON; if the server fails after the first byte, or the task that writes it
panics, the connection is cut without the final chunk, so the client sees a
broken reply and not a short one that looks complete. **Worst case of one list reply:** an annotation of a list is
at most about 1.1 KB of JSON (name, source and label of the longest length,
made of characters JSON writes as two bytes), so the annotations of a trace are
at most about 9 KB and the 1000 traces of the largest list about 9 MB; the
summaries come on top (a few hundred bytes of ids and numbers, and the
service, root name, session, user and model strings of the stored spans, which
this server does not shorten). **Heap of one list request:** what is held while the reply is written
is the 1000 summaries (about 0.3 MB for traces with short strings; the strings
of the stored spans are not shortened) and the annotations of the page without
their comments: at most 8000 of them, each at most 768 bytes (the record of
about 160 bytes, a name of 128, a source of 128 and a label of 256 bytes, and
the allocator's rounding), so at most 6.1 MB; the chunks in flight add 320 KiB
(5 of 64 KiB). While the last batch of 100 traces is read its 800 annotations
are still whole, with comments of up to 4 KiB: up to 3.9 MB more. That makes at
most about 10.7 MB per list request, 685 MB for 64 at once; 9.0 MB is measured
for the largest list, asserted below 12 MiB
(`tests/regressions_list_reply_memory.rs`). Inside the engine every batch
also builds an index of references to the buffered annotations, 24 bytes per
buffered annotation, for the length of its read; a list with an `annotation`
filter costs more for the length of the query: see the list memory of the
reads in `crates/engine/README.md` for what, and its current figures.

```sh
curl 'http://127.0.0.1:4320/api/v1/traces?service=agent&error=true&limit=5'
# {"traces":[{"trace_id":"...","start_ns":...,"end_ns":...,"root_service":"agent",
#   "root_name":"invoke_agent","span_count":12,"error":true,"input_tokens":900,
#   "output_tokens":120,"models":["gpt-4o"],"session_id":"...","user_id":"..."}]}
```

**`POST /api/v1/annotations`** attaches scores, labels and comments to traces
and to spans.

```sh
curl -X POST http://127.0.0.1:4320/api/v1/annotations \
  -H 'Content-Type: application/json' \
  -d '{"annotations":[
        {"trace_id":"0af7651916cd43dd8448eb211c80319c","name":"quality",
         "source":"judge","value":0.9,"label":"good"},
        {"trace_id":"0af7651916cd43dd8448eb211c80319c","span_id":"b7ad6b7169203331",
         "name":"relevance","value":3,"comment":"off topic"},
        {"trace_id":"0af7651916cd43dd8448eb211c80319c","name":"quality",
         "source":"human","delete":true}]}'
# {"accepted":3,"rejected":[]}
```

An item has `trace_id` (32 hex digits) and `name`, which are required, and
optionally `span_id` (16 hex digits; without it the annotation is on the trace),
`source` (default empty), `time_ns` (an integer; default the time the server
received the request, filled in before the record is stored), `value` (a finite
number), `label`, `comment` and `delete`. It needs a `value` or a `label`, or
`"delete": true` and then none of `value`, `label` and `comment`. The `name` is
1 to 128 bytes, `source` up to 128, `label` 1 to 256, `comment` 1 to 4096 (of
the control characters only newline and tab), and none but the comment may hold
a control character. The reply is `{"accepted": n, "rejected": [{"index": i,
"error": "..."}]}`; `rejected` is always there. `accepted` counts the items
written, including one that a later item of the same request with the same
identity replaced.

**What is a 400 and what is a rejected item.** The whole request is a 400 and
nothing is written for: a body that is not JSON of this shape (an empty body, a
wrong type, a missing `trace_id` or `name`, a field twice, a field that is not
listed, text after the JSON, a number that is not a finite 64-bit float such as
`1e400`, a `time_ns` that is not a 64-bit integer, a string with an unpaired
surrogate), a body or an item that is not a JSON object (a JSON array in
either place, which would otherwise be read field by field, is refused), no
items, and more than 1000 items (the list is read one item at a time and
refused at the 1001st, which is skipped without being built as an item, so a
body of many small items is never built up). The message of such a 400 names the
place (line and column) and quotes at most 160 bytes of what was wrong. A problem in one item's own content is a **rejected
item**: the other items are still written. That is an id that is not hex of the
right length or is all zeros, a name, label or comment that is too long or
holds characters not allowed, a `value` with `delete`, no `value` or `label`,
and `unknown trace`. The `index` is the position in the request. The limits of
the write requests (1 MiB body, content type, `Origin`) apply as above.

**Durability and visibility.** A 200 is sent after the log sync that covers
the written items, so a 200 survives `kill -9`; the same holds for an answer of
which every item was rejected, as nothing was written. An annotation is visible
to the trace view and the list from the moment the answer is sent. A client
that goes away while it waits does not undo the write: it is logged or not
whatever the client does. The request keeps its concurrency slot until it has
answered or the client has gone. When the engine is unavailable, closing or
fatal the answer is 503 (a request with nothing to write is answered 200 with
its rejections instead).

**Identity.** An annotation is identified by (trace, span or none, name,
source). Writing one with an identity that exists replaces it as a whole, and
the latest write wins; with `"delete": true` it removes it. A delete of an
annotation that does not exist is accepted and stored as a delete record like
any other: it takes space and costs a read until the time window of its trace
expires, and changes nothing that is shown. A trace must exist
for an annotation to be written: one that is sent before the trace's spans
arrived (or after they expired) is rejected with `unknown trace`; retry it once
the spans are in. An annotation is stored with the time window of its trace, so
it is removed together with the trace's data when retention removes it. Spans
that arrive later do not change annotations already written.

**`GET /api/v1/tokens?from=&to=&operation=&limit=`** sums token counts per
request model over spans that start in the range. Rows are ordered by `count`
descending, then by model name. `limit` is 1 to 10000 (default 1000); when rows
were cut the reply has `"truncated": true`.

```sh
curl 'http://127.0.0.1:4320/api/v1/tokens?operation=chat'
# {"models":[{"model":"gpt-4o","count":42,"input_tokens":12000,"output_tokens":3400}]}
```

**`GET /api/v1/search?q=&from=&to=&limit=`** returns the newest spans whose text
matches `q`: `from`, `to` and `limit` are as for `/api/v1/traces` (`limit` is 1
to 1000, default 20), and the spans are ordered by `start_ns` descending, then
trace id, then span id. `q` is required and is written in this grammar: words
are ANDed (`error timeout`), `OR` (upper case) binds tighter than the implicit
AND (`error OR retry`), a leading `-` negates (`error -timeout`, `-"a phrase"`,
`-(a OR b)`; a query that is only negations is refused), `"a phrase"` must
occur in one message, `prefix*` (2 to 64 bytes before the `*`), and parentheses.
Words are cut like the index cuts text: letters and digits (and all non-ASCII
bytes) make a word, everything else separates them, and ASCII case does not
matter, so `foo-bar` is the phrase `"foo bar"`. Percent-encode the query (`+` is a
space).

```sh
curl 'http://127.0.0.1:4320/api/v1/search?q=%22rate+limit%22+-retry*&limit=3'
# {"spans":[{"trace_id":"0af7...","span_id":"b7ad...","start_ns":1700000000000000000,
#   "end_ns":1700000001000000000,"name":"chat gpt","service_name":"agent",
#   "operation":"chat","request_model":"gpt-4o"}],"searched_through_lsn":4172}
curl 'http://127.0.0.1:4320/api/v1/search?q=caf%C3%A9+(refund+OR+invoice)&from=1700000000000000000'
```

A span has `trace_id`, `span_id`, `start_ns`, `end_ns`, `name`, and, when not
null, `service_name`, `operation` and `request_model`; open the trace for the
rest.

**What is searched and what is not.** Search covers **flushed parts only**. A
span still in the memory buffer is not searched: it becomes searchable at the
next flush, at most 30 seconds after it arrived (or sooner when the buffer
reaches its size limit). `searched_through_lsn` is the log position up to which
data was searched (compare it with `acked_lsn` in `/api/v1/stats`). Only text
that the parts index is searched: the content of messages, prompts, completions,
tool definitions and results, and other long values, in the span's attributes,
events and links. Text that stays in the span row is not: values under 8 bytes,
attribute values under 256 bytes that are not under a content key, and text past
the part's piece ceiling; and the columns `name`, `service_name`, the models and
the other promoted attributes are not text either (list traces by `service` and
`model` instead). A span's text is all its messages together: a word matches if
any message has it, a phrase must lie inside one message, and `AND`, `OR` and `-`
combine spans. A span that was delivered twice into different parts is returned
once, from the copy that arrived first; a later copy is never returned, even when
only the later copy matches the query or lies in the time range. The search takes a concurrency slot like the other queries.

**Escaped text is searched as it reads.** Messages are often JSON, where a
newline is written `\n` and `é` may be written `\u00e9`. When a message is one
JSON object, array or string (a chat history sent as a JSON array, say), it is
searched with those escapes decoded: a line break or tab is a space, so the last
word of one line and the first word of the next are separate words, and a
phrase can run from one line into the next; `\u00e9` is `é`, so `café` finds
`caf\u00e9`; `\"` is a quote. The same text is used to confirm a phrase, so
what a phrase finds does not depend on whether the index or a read decided it.
A message that is not a JSON object, array or string (plain text, a bare number,
JSON with a syntax error, nesting deeper than 256 levels) is searched exactly as it was sent, so a
literal backslash-n in plain text stays two bytes. Nothing stored changes: the
trace still returns the original bytes. The phrase rule is the same as before:
a phrase must lie inside one message, never across two.

A query that the parser refuses (nothing to search for, an unterminated quote or
parenthesis, more than 64 operands, nesting deeper than 32, a query longer than
16 KiB) or that is over a limit (a prefix that expands to more than 1,024 terms or a
word or phrase that matches more than 10 million rows, each counted in one part;
more than 256 MiB of text to read to confirm phrases and words longer than 64
bytes, one budget for the whole search, parts together) is a 400 with the
message.

**`GET /api/v1/logs?from=&to=&limit=&service=&severity_min=&trace_id=&q=&before=`**
lists log records, newest first, one page at a time. A trace's logs are this
listing with `trace_id` (the trace view does not show logs).

| Parameter | Meaning |
|---|---|
| `from`, `to` | As for `/api/v1/traces`: Unix nanoseconds, `from` inclusive and `to` exclusive, on the record's filing time (`time_ns`: its `time_unix_nano`, or its `observed_time_unix_nano` when that is 0). `to` defaults to now and `from` to an hour before `to`, so a listing without them shows the last hour; pass `from` for older records. The door refuses a record whose filing time is above 2^63 - 1, so none is stored as a negative time. |
| `limit` | 1 to 1000, default 20. Bad: 400 `` `limit` must be 1 to 1000 ``. |
| `service` | Exact match on `service_name`. |
| `severity_min` | A number 1 to 24, or `TRACE`, `DEBUG`, `INFO`, `WARN`, `ERROR`, `FATAL` in any letter case (1, 5, 9, 13, 17, 21): records with at least that `severity_number`. Records with 0 are excluded when it is given. |
| `trace_id` | 32 hex digits, either case: records with that trace id. |
| `q` | The grammar of `/api/v1/search`, parsed by the same code, with the same limits and error messages. Only flushed records are searched (below), and the reply carries `searched_through_lsn`. |
| `before` | A cursor: only records strictly older than it are returned. |

The reply is a 200 with `Transfer-Encoding: chunked`:

```sh
curl 'http://127.0.0.1:4320/api/v1/logs?service=checkout&severity_min=ERROR&limit=2'
# {"logs":[{"key":"1700000000000000000.41.0","time_ns":1700000000000000000,
#   "time_unix_nano":1700000000000000000,"observed_time_unix_nano":1700000000000000005,
#   "severity_number":17,"severity_text":"ERROR","body":"payment failed",
#   "trace_id":"abab...","span_id":"cdcd...","event_name":"payment.failed","flags":1,
#   "dropped_attributes_count":3,"service_name":"checkout","scope_name":"lib",
#   "scope_version":"1.2","resource_schema_url":"...","scope_schema_url":"...",
#   "resource":{"service.name":"checkout"},"resource_dropped_attributes_count":2,
#   "scope_attributes":{"sk":"sv"},"scope_dropped_attributes_count":4,
#   "attributes":{"a":"b","n":7}}, ...],
#  "next":"1699999999999999000.40.2"}
```

- **A record** has these fields in this order: `key`, `time_ns`,
  `time_unix_nano`, `observed_time_unix_nano`, `severity_number` (always
  present; times are unsigned numbers, as everywhere in the API, and 0 means not
  sent); then, when present, `severity_text`, `body`, `trace_id`, `span_id`,
  `event_name`; `flags` and `dropped_attributes_count` when not 0; then the
  origin as a span shows it (`service_name`, `scope_name`, `scope_version`,
  `resource_schema_url`, `scope_schema_url` when present, `resource`,
  `resource_dropped_attributes_count`, `scope_attributes`,
  `scope_dropped_attributes_count` when present or not 0); then `attributes`.
  Span JSON is written by the same code, so the two cannot differ.
- **`body`** is the value the sender gave: a string, number, bool, array or
  object as JSON, bytes as a base64 string, `null` for an empty value; it is
  absent when the record had none. Damaged bytes are shown as `{"$unparsed":
  "<base64>"}` as in the trace view, and text that is not UTF-8 has U+FFFD in
  its place: the reply is always valid JSON.
- **The cursor** is `<time_ns>.<arrival>.<seq>`: the record's filing time, the
  log record it arrived in, and its index in that record. It is exactly what a
  record's `key` and the reply's `next` print, so a client passes either as
  `before` unchanged. The time is the **unsigned** form, the one the `time_ns`
  field shows; it is stored as the same 64 bits, so a time from 2^63 on
  round-trips to the same record. The parts are decimal digits only: no sign,
  no leading zeros (other than a lone `0`), exactly three parts; anything else
  is a 400 `` `before` must be a cursor: <time_ns>.<arrival>.<seq> `` (a time or
  arrival over 2^64 - 1, or a seq over 2^32 - 1, is one too). Records are
  ordered by this key, so records with equal times have a fixed order that does
  not change with flush, merge or restart; they are listed in strictly
  descending key order and paging with `before=<next>` returns every record
  once.
- **`next`** is present when more records may match below the last one of the
  page. A page ends at `limit` records or when the values (bodies, attributes,
  origin) of the next record would take it past **4 MiB**, whichever is first,
  but it always holds one record. So a reply is at most 4 MiB of stored values
  plus one record, in JSON a few times that for text with many control
  characters (a byte of 0x01 is six bytes of JSON); the client follows `next`.
- **`searched_through_lsn`** is present only with `q`.

**What is searchable, and when.** Without `q` a record is listed from the
moment its request is acknowledged, from the buffer or from a part. With `q`
only parts are searched, as for spans: a record becomes searchable at the next
flush (at most 30 seconds after it arrived, or sooner when the buffer reaches
its size limit), and `searched_through_lsn` says up to which log position the
search covered (compare with `acked_lsn` and `flushed_lsn` in
`/api/v1/stats`). What is searched is a body that is a string or bytes value
(whatever its length), and inside an array or key-value list in a body the
values of 8 bytes or more (not keys, nor shorter values), attribute values of 256 bytes or more or
under a content key (`gen_ai.prompt` and the like, which covers GenAI events
sent as logs); not attribute keys, short attribute values, `severity_text`,
`event_name` or the service. A query over a limit of the search is a 400.

**Errors.** Each bad parameter is a 400 with a short message that names it
(`` `severity_min` must be 1 to 24 or one of TRACE, DEBUG, INFO, WARN, ERROR,
FATAL ``, `` `trace_id` must be 32 hex digits ``, `` `from` must be an integer
``, and so on); a name the route does not take is `unknown parameter`, as
everywhere. An engine `InvalidArgument` is a 400, `Unavailable` a 503. Any
method but GET is a 405, a bad `Host` a 421, and the route takes a
concurrency slot like the other reads.

**Heap of one request.** The page is read before the first byte is sent, from
one snapshot that is dropped at once, so a slow client keeps no part alive; the
reply is written from the page a record at a time, through the chunk pipeline
of the other streamed replies (5 chunks of 64 KiB). So a request holds the
page: up to 4 MiB of values and one record more, plus, while the page is read
from a part, the text it is read from, which is of the same size. Measured
(`tests/regressions_logs_memory.rs`): 40 records of 1 MiB listed with
`limit=1000` give a page of 3 records, 3.1 MB of reply, and a heap peak of 4.9
MB from the buffer and 7.5 MB from a part; one record of 32 MiB gives a 33.6 MB
reply and a peak of 34.6 MB from the buffer and 67 MB from a part (twice the
record: the page and the text it was read from). How many stored records
match does not matter for a listing by time, service, severity or `trace_id`
(a trace is walked in windows of at most 16,384 rows). A search (`q`) is the
exception: it holds 4 bytes for every record of the part being searched that
the words match (40 MB at the search limit of 10 million rows), even when the
page comes back empty; while it collects them it peaks at about two to three
times that (8 to 12 bytes a match: the decoded ids, the rows and a growing
vector; 80 to 120 MB at the limit; `tests/regressions_logs_matches_memory.rs`).
At 64 requests at once that is at most 64 pages, plus that for each search of a
common word: concurrent searches of common words add up. `tests/
regressions_logs_snapshot.rs` shows that a client that has read nothing but
the headers does not keep the snapshot: the memory of the buffered rows is
freed by a flush while it waits.

### Entity graph

**`GET /api/v1/graph?from=&to=&root=&depth=&direction=&limit=`** and
**`GET /api/v1/entities?from=&to=&type=&q=&limit=`** derive the entity graph of
the traces that start in a range, on every request; nothing is stored for them.
What an entity, an edge and a rule are is in the README of `nwdb-otlp`, section
"Graph". `from` and `to` are as for `/api/v1/traces` (Unix nanoseconds, the last
hour by default; `from` must be before `to`). A parameter the route does not
take is a 400, as everywhere.

**The range.** A trace is in the answer when its earliest span start, over every
part and buffer that holds it, is in `[from, to)`. It is then taken whole,
whatever the times of its other spans, with one copy of each span (a span sent
twice is counted once). So a long trace counts in the range it started in, and
an entity's `first_ns` and `last_ns` can lie after `to`. The graph drops copies
of a span, which the trace list and the token sums count, so their counts can
differ.

**Parameters.** `root` is an entity id (32 hexadecimal characters). With it the
answer is what a breadth-first walk over the answer's edges reaches from the
root in at most `depth` steps (1 to 4, default 2) going `out` (along the edges),
`in` (against them) or `both` (default). `depth` and `direction` need `root`. A
`root` that is not an entity of the answer is a 404. `limit` is 1 to 10000
(default 1000): `/graph` cuts the edges, by `calls` descending then source,
destination and type, and the entities (see "The reply"); `/entities` cuts the
list, sorted by type, name and id.
`type` is an entity type (exact: `service`, `host`, `k8s.cluster`,
`k8s.namespace`, `k8s.node`, `k8s.workload`, `k8s.pod`, `database`,
`messaging.destination`, `external`, `model`, `agent`, `tool`) and `q` a
case-blind substring of the name.

```sh
curl 'http://127.0.0.1:4320/api/v1/graph?from=1766224800000000000&to=1766228400000000000'
# {"from_ns":1766224800000000000,"to_ns":1766228400000000000,
#  "covered_from_ns":1766224800000000000,"complete":true,"truncated":false,
#  "entities":[{"id":"5f0c...e1","type":"service","name":"checkout",
#    "key":{"service.name":"checkout"},"strong":true,
#    "first_ns":1766224801000000000,"last_ns":1766228399000000000}, ...],
#  "edges":[{"src":"5f0c...e1","dst":"a91b...07","type":"calls","calls":1200,
#    "errors":3,"duration_sum_ns":2400000000,"duration_max_ns":90000000,
#    "examples":["4bf92f3577b34da6a3ce929d0e0e4736"]}, ...],
#  "counts":{"traces":5400,"spans":61000,"split_traces":310,"split_reads":330,
#    "evicted_reads":0,"duplicates_dropped":4,"parent_missing":12,
#    "unnamed_calls":0,"unreadable_attrs":0,"traces_over_cap":0,
#    "spans_in_traces_over_cap":0}}
```

**The reply.** `from_ns` and `to_ns` are the range asked. `covered_from_ns` is
`from_ns`, or later (a minute boundary) when a cap shortened the range (the span
cap, the split-read cap or the evicted-read cap): only the traces that start at
or after it are in the answer, the newest ones.
`complete` is false when a trace was skipped because it has more than 100,000
spans (`counts.traces_over_cap` and `counts.spans_in_traces_over_cap` say how
many and how large; a trace is over the cap when it has more than 100,000 spans
or when the bytes of its rows pass the walk's state limit, 256 MiB, which is
shared by everything the walk holds at that moment: 32 bytes for each buffered
row and 1 KiB for each buffered batch, the plan and the trace in hand. A buffer
full to the engine's limit of 512 MiB (about 2.3 million rows) needs about 75
MiB of it, whatever the number of spans of a trace; and a piece of a trace in
another part is bounded while it is read, not before: it is read in slices (at
most 8,192 rows, sized at 8 MiB by the rows already seen) and dropped as soon
as what is held passes the limit, so a piece that does not fit costs the
reads up to the limit). `truncated` is true when `limit` cut the answer: an
edge or an entity was left out. An entity
has `id` (32 lower-case hexadecimal characters), `type`, `name` (cut to 256
bytes), `key` (the identity attributes, an object of text), `strong` (false for
an identity that can merge distinct things: a name that repeats, an IP address),
`first_ns` (the earliest start of a span that showed it) and `last_ns` (the
latest end). An edge has `src`, `dst`, `type` (`calls`, `publishes`,
`consumes`, `runs`, `uses`, `invokes` or `on`) and, except for `on`, `calls`,
`errors`, `duration_sum_ns`, `duration_max_ns` and `examples` (at most three
trace ids, traces with an error on the edge first, then the smallest). `on`
edges carry only `src`, `dst` and `type`. `/graph` returns at most `limit`
edges and at most 3 x `limit` entities: the entities the returned edges name,
the root when there is one, and, when there is no `root`, entities that have no
edge at all, up to `limit` of them (sorted by type, name and id); with a `root`
the edges are those its walk reaches, within `depth`, cut by `limit`, so the
entities are the root and those the returned edges name. An entity that has
edges, all of which were cut, is left out, and `truncated` says so. `counts` holds what the walk did (`traces`, `spans`,
`split_traces`: traces put together from more than one part or the buffer,
`split_reads`, `evicted_reads`, `duplicates_dropped`) and the counters of the
rules (`parent_missing`, `unnamed_calls`, `unreadable_attrs`).

**Limits.** One graph or entities query runs at a time, both routes together: a
second gets a 503 with `Retry-After: 1` at once and does not wait. A query that
runs 30 s is stopped and gets a 503 that says to narrow the range. The walk
stops on its own flag, which is set by the deadline, by the client leaving
(its request is dropped) and by the server shutting down, so none of the three
depends on the request being alive; the gate is free as soon as the walk has
stopped, and shutdown waits for that before it closes the engine. A walk ends
at its next stop check: one is made for every trace, every row group read and
every slice of the read of one trace from one part, so it runs past a stop
request by at most one slow read plus one trace handed to the graph (up to
100,000 spans). In bucket mode a slow read is a store call, and the store
gives up a call after 90 s (a request is limited to 30 s and its retries to 20
s more); a row group of the part being scanned is one call, and a slice of
another part's rows is one call for each row group it touches, one after the
other. So in the worst case a walk outlives a stop request by 90 s for each
call it is in the middle of, and the gate (a client that left and came back
gets `503 busy` until the walk has stopped) and the shutdown wait that long at
most; a second signal to the server still exits at once. The building of the
reply is not checked, but it is the work of at most 100,000 entities and
200,000 edges, and it is written to the client after the gate is free: a reply
is at most about 25 MB of JSON, so the slow clients hold at most that much
each, and a write that stalls times out. The walk runs on one thread, takes no more than
`--graph-max-spans` spans (at least 1; 20,000,000), and checks its other caps
from memory before it reads: 20,000 reads of a trace from a part other than the
one that emits it, 1,000 of those from parts that are off the disk, 100,000
spans in one trace (a larger trace is skipped and counted). The reads from
parts off the disk are also counted as they are made: parts can leave the disk
after the check, and when the count passes 1,000 the walk fails with a 503
("parts left the disk during the walk") with `Retry-After: 1`, counted in
`graph_cut_by_cap`. When it repeats, a larger `--local-bytes` keeps more parts
on the disk, and a narrower range, or one that ends a few minutes earlier,
needs fewer reads from the bucket. When a cap would be
passed before the walk starts, it starts later, at a minute boundary, and
says so in `covered_from_ns` (the span cap, the split-read cap or the
evicted-read cap can each move it); when the newest minute alone is over a
cap, the request is a 400 with the engine's message. An answer with more than 100,000
entities or 200,000 edges is a 400 ("narrow the range"), whatever the order the
traces were read in; only the output is cut by `limit`. Status codes: 400 for a
bad parameter or a cap, 404 for an unknown `root`, 503 for a busy server, the
deadline, parts that left the disk during the walk, or an engine that is fatal;
an unknown `type` on `/entities` is a 200 with an empty list. The 503 for a
busy server and for parts that left the disk carry `Retry-After: 1`.
A bucket read that fails gives what it gives on every other route: the engine
reports it as an I/O error, which the API maps to 500 (only the engine's
"unavailable" and "fatal" errors map to 503), with the error text. Numbers are
plain JSON numbers: a time in nanoseconds (about 1.8 x 10^18) is past what a
JavaScript number holds exactly, as on the other routes.

**Counters** in `/api/v1/stats`, since the start: `graph_queries` (queries that
took the gate), `graph_refused_busy`, `graph_cut_by_cap` (queries that a cap
shortened or failed), `graph_stopped_by_deadline` (the deadline alone), `graph_stopped_client_gone`
(the client left or the server shut down) and `graph_spans_walked` (spans of
every walk, finished, stopped or panicked).

Left out: a `step` that splits the answer by time, a filter by edge type, a
parallel scan, folding a host seen by name and by id into one, `gen_ai.main_agent.id`,
queue hops by span links, percentiles, SQL tables and entities from logs and
metrics. `parent_missing` cannot tell a parent that expired from one that was
never sent.

### Profiles

**`GET /api/v1/profiles/types?from=&to=&service=&trace_id=&span_id=`** lists
what the profile samples of a range hold.
**`GET /api/v1/profiles/flamegraph?from=&to=&type=&unit=&period_type=&period_unit=&period=&service=&trace_id=&span_id=&agg=&max_nodes=`**
builds one flame graph of a sample type. A parameter a route does not take is a
400, as everywhere.

**The range** is `(from, to]` in Unix nanoseconds, the last hour by default, and
`from` must be before `to`. A sample's time is the end of the collection of its
profile. With `trace_id` a sample is selected when the collection of its
profile overlaps the range and it was taken in that trace (and span);
`trace_id` then needs both `from` and `to`, and `span_id` needs `trace_id`.

**Types.** `{"from":..,"to":..,"types":[..]}` with one entry per (service, sample
type, unit, period type, period unit, period): `service`, `type`, `unit`,
`period_type`, `period_unit`, `period`, `rows`, `first_ns`, `last_ns`,
`largest_duration_ns`, `additive` and, for an additive type only, `sum`
(left out if it does not fit 64 bits).
Additive types are `cpu`, `off_cpu` and `wall` in `nanoseconds`, and `samples`
and `events` in `count`; the values of any other are snapshots. Samples that
came without a service name are listed with `"service": null`. They cannot be
selected by `service`: an empty `service=` selects a service whose name is "".

**Flame graph.** `type` is required. `unit`, `period_type`, `period_unit` and
`period` narrow the selection; `agg` takes only `sum`; `max_nodes` is 1 to
65536 (default 8192).

```sh
curl 'http://127.0.0.1:4320/api/v1/profiles/flamegraph?from=1766224800000000000&to=1766228400000000000&type=cpu'
# {"names":["all","main","work","idle"],
#  "nodes":[[-1,0,90,0],[0,1,90,0],[1,2,70,70],[1,3,20,20]],
#  "total":90,"unit":"nanoseconds","period_type":"cpu","period_unit":"nanoseconds",
#  "period":10000000,"rows":2,"observations":2,"profile_times":1,"aggregation":"sum",
#  "largest_duration_ns":1000000000,"from":1766224800000000000,
#  "to":1766228400000000000,"negative_rows":0,"negative_total":0}
```

Each node is `[parent, name, total, self]`: the index of its parent in `nodes`
(-1 for the root, which comes first and is named `all`), an index into `names`,
the value of the node with everything under it, and the value of the stacks that
end at it. Parents come before their children. Past `max_nodes`, the nodes with
the largest totals stay and the dropped children of each become one `other`
node. `unit`, `period_type` and `period_unit` are null when nothing is
selected; `period` is null also when there are several. `aggregation` is
`snapshot` for a type that is not additive shown at one time, else `sum`.
`trace_total` is there only with `span_id`: the total of the whole trace under
the same filters, or null when it cannot be given.

`rows`, `observations`, `profile_times` and `largest_duration_ns` count all
selected samples, those with a negative value too. The tree and `total` leave
negative values out; `negative_rows` and `negative_total` report them.

Values, totals, periods and times are plain JSON numbers and can pass 2^53: a
reader that holds numbers as 64-bit floats loses their last digits.

**Errors.** There is never a partial answer. A 400 says what to do: the values
cannot be added (more than one unit or period type, or several periods of a
count; the message lists the choices), the type is a snapshot and the range
holds more than one time (narrow it, or `agg=sum`), a total does not fit 64
bits, the walk needs more than 256 MiB of state (narrow the range), or the
reply would be more than 64 MiB (the same message with that figure; narrow the
range or lower `max_nodes`).

**The largest reply** is 64 MiB (67108864 bytes) of JSON, for either route. It
is written straight from the result of the walk, which is within the state
limit, and counted as it is written. The permit is free once it is written, and
a client that reads slowly holds its reply until it has read it, as on every
route.

**Limits.** Two profile queries run at a time, both routes together: a third
gets a 503 with `Retry-After: 1` at once and does not wait, as on the graph
routes. A query that runs 30 s is stopped and gets a 503 that says to narrow the
range. A client that leaves and a server that shuts down stop it too, and
shutdown waits until it has stopped. The stop flag and the deadline are looked
at between chunks of the walk, between the steps that order and cut the tree,
once more before the reply is written and after every 64 KiB of it. A query
runs past them by at most one read or one such step (the longest is a sort of
the tree's nodes).

## Metrics API

The semantics below are what the engine's functions compute (module
`metric_math` of the engine, and its tests).

**The door.** `/opentelemetry.proto.collector.metrics.v1.MetricsService/Export`
on the OTLP gRPC port, beside traces and logs. The WAL tag is 3. Rejected points
come back in `ExportMetricsPartialSuccess` (`rejected_data_points`,
`error_message`). The door charges `METRICS_DOOR_FACTOR` (one more than
`METRICS_DECODE_FACTOR`) times the
decompressed size, measured as the logs factor was; the smallest stored point is
11 bytes on the wire (a histogram, exponential histogram or summary point that holds only its time; a gauge point is 13) and about 200 bytes as a buffer row, so the factor is
higher than for logs (42 as measured). With the default pool the largest
metrics request is then about 5.95 MiB decompressed, and a larger one gets
`RESOURCE_EXHAUSTED`.

**What is built**: list streams; query with `last`, `min`, `max`, `avg`, `sum`, `count`,
`rate`, `increase` and `by`; explicit histogram quantile; exemplars; series
listing; exponential quantile. **What the routes leave out**: joins with spans and
logs, expressions and arithmetic between metrics, top-k, gap filling and
interpolation, regex and negative filters, offsets and comparisons, summary
quantiles, rollups. A statement over `metric_series` and `metric_points` in the
SQL endpoint can express joins with spans and logs, arithmetic, top-k, regex
and negative filters and summary quantiles (they are columns); gap filling,
interpolation and rollups are not built.

Where the OTLP metrics protocol and the OpenTelemetry metrics data model have a
rule, these rules follow it. A point covers (start, time]. A start equal to the
time means the start is unknown. The no-recorded-value flag means the series was
removed. Exponential bucket j is (base^j, base^(j+1)]. Times are Unix
nanoseconds (i64); the examples below use seconds. Q(a, b, s) means `from` = a,
`to` = b, `step` = s.

### Rules for every route

- There are four routes, all GET, behind the existing `Host` check. A Host the
  server does not answer to gets 421. Any other method gets 405, HEAD included.
- Every metric route answers for the range (`from`, `to`]: open at the start,
  closed at the end. A cumulative `increase`, `rate` or `quantile` also reads
  back the larger of one step and 10 minutes, for predecessors only. Span and log
  routes keep [from, to).
- `from` must be at least 0 and less than `to`. The check is in the metric
  handlers; the span and log routes do not change.
- An unknown parameter is 400. A parameter given twice keeps its last value, as
  in the other routes. The exception is `attr.<k>`: a repeat is 400.
- A reply is JSON with status 200. Times in replies are numbers in Unix ns.

### Parameters

| Parameter | Type | Default | Limits and rules | Routes |
|---|---|---|---|---|
| `from` | i64, Unix ns | `to` - 1 h | 0 <= `from` < `to` | all four |
| `to` | i64, Unix ns | now | | all four |
| `limit` | integer | 100 | 1 to 1,000 | list (counts names), series, exemplars |
| `after` | list: a metric name; series: 32 hex digits, either case | none | resumes strictly after it | list, series |
| `name` | text | required | exact bytes; only when the name has no point in the range and `semconv` is `on`, another name of the metric that has one is read (see "Names that mean the same") | series, query, exemplars |
| `kind` | `gauge`, `sum`, `histogram`, `exponential_histogram`, `summary` | any | | series, query, exemplars |
| `unit` | text, may be empty | any | exact bytes | series, query, exemplars |
| `temporality` | `delta`, `cumulative` | any | | series, query, exemplars |
| `monotonic` | `true`, `false` | any | | series, query, exemplars |
| `attr.<k>` | text | none | each key at most once; every one must match | series, query, exemplars |
| `semconv` | `on`, `off` | `on` | `off` compares every name and key exactly; see "Names that mean the same" | series, query, exemplars |
| `step` | integer, ns | max(ceil((`to` - `from`) / 100), 60 s) | >= 1; at most 2,000 buckets | query |
| `fn` | `last`, `min`, `max`, `avg`, `sum`, `count`, `increase`, `rate`, `quantile` | required | must be allowed for the stream | query |
| `q` | finite number | required with `quantile` | 0 <= q <= 1; 400 with any other `fn` | query |
| `by` | 1 to 3 keys, comma-separated | none: one group | keys distinct and non-empty; a key cannot contain a comma | query |

60 s is 60,000,000,000 ns.

### Stream selection

A query names a **stream**, not just a metric: `name=` is a parameter
(instrument names may contain `/`). A stream is one (name, kind, temporality,
monotonic, unit).

- `name` picks the streams of exactly that name that are in range. A stream is in
  range when it has a point in a 2-hour window that the read range touches (the
  read range is (`from`, `to`], reaching further back for a cumulative
  `increase`, `rate` or `quantile`): a part of such a window has a directory
  entry of it, whatever its [min_time, max_time], or the buffer holds a point of
  it in such a window. Parts and buffer follow one rule, so the same request
  finds the same streams before and after a flush or a merge. A stream in range
  with no point in (`from`, `to`] answers with no group or an empty list.
- `kind`, `unit`, `temporality` and `monotonic` narrow the set. Each must equal
  the stored value. Gauges and summaries store temporality 0, so any
  `temporality` parameter leaves them out. Every kind but sum stores monotonic
  false.
- No stream left is 404. One stream is that stream. More than one is 400; the
  message lists up to 10, in stream order, each as the parameters that select it.

Stream order: name by bytes; kind by its stored number (5 gauge, 7 sum,
9 histogram, 10 exponential histogram, 11 summary); temporality by its stored
number (0 for gauge and summary, 1 delta, 2 cumulative); monotonic false before
true; unit by bytes.

Example: two streams `x`, both sum, cumulative and unit `1`; one is monotonic
and one is not.

```
GET /api/v1/metrics/query?name=x&fn=count
400 {"error":"`x` matches 2 streams; add the parameters of one: kind=sum&unit=1&temporality=cumulative&monotonic=false | kind=sum&unit=1&temporality=cumulative&monotonic=true"}
```

Each stream in that message shows `kind` and `unit`. It adds `temporality` when
the stream has one, and `monotonic` for a sum. `name=x&monotonic=true` selects
the monotonic stream.

### Names that mean the same

OpenTelemetry renamed some metrics and attribute keys from one release to the
next (`db.client.connections.usage` became `db.client.connection.count`,
`db.system` became `db.system.name`). Data is stored as sent; the routes above
find a name by its upstream renames, from the table of the `nwdb-semconv`
crate, unless `semconv=off`. The rule has a direction. Asking for the new name
may read an old one; asking for an old name reads the new one only when the
rename is two-way. A rename is one-way when its new name has two or more old
names (for example the attribute keys `db.cassandra.table` and
`db.mongodb.collection`, both renamed to `db.collection.name`) or when the
table's overrides say so (an old name that was specific to one system and a new
name that is generic, such as `faas.id` and `cloud.resource_id`): stored under
the new name, such a key is not found by the old name. No metric name is
one-way today: the `k8s.replication_controller.available_pods`,
`k8s.replicationcontroller.available_pods` and
`k8s.replicationcontroller.pod.available` names are one chain and find each
other. Two old names with one new
name do not find each other.

- `name=`: a name counts when it has at least one point in the range asked,
  whatever the `attr.` filters are, in a part or in the buffer alike (a stream
  that exists in a window of the range but has no point in it does not count).
  The name asked is looked for first. If its answer is not empty, or it is empty
  but the name has points in the range that the filters removed, the reply is
  exactly the one without this rule. Only when the name asked does not count (no
  stream of that name in range, or a stream with no point in the range) are the
  other names of the metric looked at. If exactly one counts, it is read, with
  the other parameters applied. If none counts, the reply is what the name asked
  gave: its own empty answer, or its 404. If more than one counts (two earlier
  names of one name, or two links of a chain), the answer is 400 "`a` is not
  stored in range, and more than one of its other names is: `b`, `c`; ask for
  one of them", with the names in the order of the table's list for the name
  asked after the name itself: its later names (the current name first, the
  nearest last), then its earlier names, nearest first, ties in byte order (for
  the oldest name of a chain these are its later names, the current name
  first; for the current name, its earlier names, nearest first), because an
  answer from one would leave the others out. More than one stream of the name
  read is still 400. When another name was read, the query reply
  has `name_asked` after `name`, and the series and exemplars replies end with
  `name` (the name read) and `name_asked`; when the name read is the name asked
  the replies are unchanged. The whole request, the name asked, the checks of
  the other names and the read, runs on one snapshot of the database. A name
  that is read by a fallback is chosen per request: a client that pages a
  series listing must ask for the following pages by the stored name that the
  first reply carries as `name` (an exact hit never falls back). If it keeps
  asking by the name asked, the name asked can have been stored in between, and
  page two then reads that stream (its reply has no `name` member, which differs
  from page one's).
- `attr.<k>` and `by`: the key asked is looked for first, in the point
  attributes and then the resource attributes. Only when neither has it, the
  other names of the key are tried, each in the point attributes and then the
  resource attributes. Keys are shown as typed; values are compared as sent
  (they are not translated).

Example: a stream stored as `db.client.connections.usage` is read by the current
name, and the reply says what was read.

```
GET /api/v1/metrics/query?name=db.client.connection.count&fn=last&by=db.system.name
200 {"name":"db.client.connections.usage","name_asked":"db.client.connection.count","kind":"sum",...}
```

A request whose name and keys are all stored as asked is answered exactly as
before. A `by=` or `attr.` request over series that carry only another name of
the key now puts those series where the key says; that is the feature. Series
ids, the stored data and the values do not change.

Limits. Streams stored under two names (a fleet half way through a rename)
are not added together: a query reads one name at a time. A renamed metric whose
unit changed (`http.server.duration` in ms, `http.server.request.duration` in s)
is not in the table, so the two names stay different (the same holds for a changed instrument). A key renamed only for some metrics is not followed.

The rule does not reach everywhere:

- The list route (`GET /api/v1/metrics`) does not use the table: it lists every
  name as stored, and it does not take `semconv` (it answers 400 "unknown
  parameter `semconv`").
- The span and log routes have no attribute filter over HTTP, so there the
  table is reached through SQL (`attr`, `canonical_attr`).
- Nothing in the server keys on the name asked (there is no query cache); the
  engine's per-series group cache is keyed by series id, which is made from the
  stored names.
- A fallback costs, in the worst case (the name asked has an empty answer and
  two other names), three reads that look for a first point in the range
  (the name asked and each other name; at most two other names in the table),
  each reading the time of the stream's points up to the first in range for
  each series, then one more read of the answer. A non-empty answer from the
  name asked, an exact hit, `semconv=off` and a name the table does not know
  cost nothing extra. A name asked that is not found costs only the reads of
  the other names.

### Errors

Every error body is `{"error":"<short message>"}`. A message the engine made
repeats the request's name or unit, so it is cut at 2048 bytes.

| Status | When | Message |
|---|---|---|
| 400 | a missing, malformed or out-of-limit parameter, an unknown parameter, or a repeated `attr.<k>` | names the parameter, for example "`limit` must be 1 to 1000" |
| 400 | `from` < 0 or `from` >= `to` | "`from` must be at least 0 and less than `to`" |
| 400 | more than 2,000 buckets | "the query has more than 2000 buckets; use a larger step or a shorter range" |
| 400 | the name asked has no point in the range and more than one of its other names has points in it | "`a` is not stored in range, and more than one of its other names is: `b`, `c`; ask for one of them" |
| 400 | more than one stream matches | lists up to 10 streams, each as the parameters that select it, then "and N more" |
| 400 | `fn` not allowed for the stream | names the allowed functions; for a summary, "summary points cannot be queried yet" |
| 400 | more than 100 listed groups | "more than 100 groups; add filters or group by fewer keys" |
| 400 | more than 64 MiB of query state | "the query needs more than 64 MiB of state; narrow the range, add filters or group by fewer keys" |
| 404 | no stream of that name, after narrowing, in range | "no metric stream named `x` in range" |
| 405 | any method but GET | "the method is not supported on this path" |
| 421 | a Host the server does not answer to | the existing message |

Not errors: a stream in range with no listed group gives 200 with
`"groups":[]`; a series or exemplars request with nothing to show gives 200 with
an empty list.

### `GET /api/v1/metrics?from&to&limit&after`

Lists the streams in range by the rule of stream selection, from the parts'
stream directories and the buffer: a part counts when its 2-hour window meets
(`from`, `to`]; the buffer counts when it holds a point of the stream in such a
window.

- Order: stream order.
- `limit` counts names. A page never splits a name: all streams of a name are on
  one page. `next` is the last name of a page that stopped at `limit`, and is
  left out otherwise. `after=<name>` resumes with the first name greater than it.
- `points` adds the record counts of the parts that count and the stream's
  buffered points in the windows that count, before de-duplication: whole
  windows, not only the range. It estimates size; it is not a count of the
  range.
- `series_max` is the most series of the stream in one part or in the buffer.
  Series cannot be added across windows.
- `temporality` is left out for gauges and summaries. `monotonic` is present for
  sums only.

```json
{"metrics":[
  {"name":"gen_ai.client.operation.duration","kind":"histogram","temporality":"cumulative","unit":"s","points":2880,"series_max":12},
  {"name":"system.cpu.time","kind":"sum","temporality":"cumulative","monotonic":true,"unit":"s","points":192000,"series_max":1600},
  {"name":"system.memory.usage","kind":"gauge","unit":"By","points":48000,"series_max":400}],
 "next":"system.memory.usage"}
```

### `GET /api/v1/metrics/series?name&[kind&unit&temporality&monotonic]&from&to&limit&after&attr.<k>=<v>...`

Selects one stream. Lists the series of that stream that pass the `attr.`
filters, by series id ascending, each once. A series is listed when it has a row
in a part whose record of the stream meets (`from`, `to`], or when the buffer
holds a point of it in (`from`, `to`]. A part spans 2 hours, so a series can be
listed without a point in the exact range. A listed series takes its fields from
the first input that holds it: parts by part id, then the buffer.

- `limit` is 1 to 1,000, default 100. A page also stops at the first series that
  takes the rendered values past 4 MiB; that series is still on the page.
- `next` is the last id of a page that stopped at `limit` or at 4 MiB.
  `after=<id>` resumes after that id.
- An item has `id` (32 lower-case hex digits), `resource` (the resource
  attributes, as the log reply writes them), `scope`
  (`{"name":...,"version":...,"attributes":{...}}`; `name` and `version` are left
  out when empty, `attributes` is `{}` when there are none) and `attributes` (the
  point attributes). Schema URLs and dropped counts are not shown, because they
  are not part of the identity.

```json
{"series":[
  {"id":"0c5e7a9f3b1d4e2a8f6c0b7d9e1a3c5f","resource":{"service.name":"host-007","host.name":"host-007"},
   "scope":{"name":"hostmetrics","version":"0.1.0","attributes":{}},"attributes":{"cpu":"cpu0","state":"user"}}],
 "next":"0c5e7a9f3b1d4e2a8f6c0b7d9e1a3c5f"}
```

### `GET /api/v1/metrics/query?name&[kind&unit&temporality&monotonic]&from&to&[step]&fn&[q]&[by]&attr.<k>=<v>...`

Selects one stream, checks `fn` against the table of functions, then computes one
value per (group, bucket), following the semantics below. Reply fields, in this
order: `name`, `kind`, `unit`; `temporality` (left out for gauges); `monotonic`
(sums only); `fn`; `step` (the step used, after the default); `from`, `to`; `by`
(the keys, `[]` without `by`); `groups`; `points_read`.

A group has `key` (each `by` key mapped to its text or null; `{}` without `by`),
`series` (the number of its series with a valued point in (`from`, `to`]),
`values` (one entry per bucket) and `incompatible` (the indexes of the buckets
made null by mismatched bounds or zero thresholds; `[]` when none). Groups are
sorted by key. `points_read` is the number of point rows read from parts and
buffer, including baselines, duplicates and flagged points.

A query holds its cells (groups times buckets) and the chunks of its reply,
never the reply as JSON. A cell is 16 bytes, 3.1 MiB at the limits of 100
groups and 2000 buckets. A `quantile` cell holds the counts it adds up: 64
bytes and 8 x (2B + 1) for an explicit histogram of B bounds, 80 bytes and 16
per non-empty bucket for an exponential one. With 14 bounds that is 296 bytes,
about 56 MiB at those limits, near the 64 MiB state budget, which refuses a
query whose cells would pass it. Like the logs listing, it reads everything
from one snapshot before the first byte is sent and drops the snapshot, so a
client that reads slowly holds no part files or buffer rows.

How each state of bucket i of a group shows:

| State | `values[i]` | `incompatible` |
|---|---|---|
| a finite result | a number | |
| no point of the group counted in it: no points, only baselines, only flagged points, or for `last` a flagged latest point | `null` | |
| counted points with mismatched bounds (explicit) or zero thresholds (exponential) | `null` | holds i |
| counted points, but the value is undefined: a quantile with no observations or no bounds, or a NaN from the inputs | `"NaN"` | |
| an infinite result | `"+Inf"` or `"-Inf"` | |

```
GET /api/v1/metrics/query?name=llm.latency&from=1000000000000&to=1600000000000&step=100000000000&fn=quantile&q=0.5&by=model
```

```json
{"name":"llm.latency","kind":"exponential_histogram","unit":"s","temporality":"delta","fn":"quantile",
 "step":100000000000,"from":1000000000000,"to":1600000000000,"by":["model"],
 "groups":[
  {"key":{"model":null},"series":1,"values":[1.4142135623730951,null,null,null,null,null],"incompatible":[]},
  {"key":{"model":"m1"},"series":2,"values":[2,null,null,null,"NaN","+Inf"],"incompatible":[3]}],
 "points_read":7}
```

The group without `model` sorts first: null comes before any text.

### `GET /api/v1/metrics/exemplars?name&[kind&unit&temporality&monotonic]&from&to&limit&attr.<k>=<v>...`

Selects one stream. Returns the exemplars of the kept, unflagged points whose time
is in (`from`, `to`], from series that pass the filters, by series id, then point
time, then stored order. It stops at `limit` exemplars (1 to 1,000, default 100)
or at 4 MiB of rendered values, plus the exemplar that passed it. `truncated` is
always present and is true when more exist. There is no paging and no
newest-first order: to see more, narrow the range to the bucket of interest. An
item has `series`, `point_time`, `time` (the exemplar's own time), `value` (an
integer or a number as sent; non-finite as `"NaN"`, `"+Inf"`, `"-Inf"`; left out
when the exemplar has none), `trace_id` (32 hex) and `span_id` (16 hex), both left
out when empty, and `attributes` (the exemplar's filtered attributes, `{}` when
none). An exemplar that cannot be read keeps `series` and `point_time`; its other
fields are replaced by `"$unparsed":"<base64 of its bytes>"`.

```json
{"exemplars":[
  {"series":"0c5e7a9f3b1d4e2a8f6c0b7d9e1a3c5f","point_time":1764720060000000000,"time":1764720043512000000,
   "value":0.84,"trace_id":"5b8efff798038103d269b633813fc60c","span_id":"eee19b7ec3c1b174","attributes":{}},
  {"series":"1a2b3c4d5e6f708192a3b4c5d6e7f809","point_time":1764720060000000000,"$unparsed":"Cgr/AQ=="}],
 "truncated":true}
```

### Semantics

Words used below. A **kept copy** is the one point left of points with equal
(series_id, time). A **valued point** is a kept copy that is not flagged; in a
cumulative monotonic sum it must also have a finite value. A point is **counted
in a cell** (one group and bucket) when it is a valued point in that bucket from
which the function takes an amount; a baseline is not counted, and for `last` at
most one point per series is counted. p is a point and r is its predecessor in its
chain.

| Rule | What it says | Worked example |
|---|---|---|
| **Range and step** (R1) | 0 <= `from` < `to` (else 400) and `step` >= 1. Without `step`, step = max(ceil((`to` - `from`) / 100), 60 s). There are n = ceil((`to` - `from`) / step) buckets; n and the edges are computed in i128 and edges are capped at `to`. | Q(0, 1000 ns, 3 ns) has 334 buckets. A 3,600 s range gets step 60 s, so 60 buckets. |
| **Read range** (R2) | `increase`, `rate` and `quantile` on a cumulative stream read points with time in (read_from, `to`], with read_from = max(0, `from` - max(step, 10 min)). Every other read covers (`from`, `to`]. A point with time <= `from` is in no bucket; it can only be a predecessor. | Q(1000, 1270, 90): read_from = 1000 - 600 = 400, so a point at 1000 only serves as the predecessor of the one at 1060. |
| **Parts and buffer** (R3) | A query reads every part whose window holds a time in its read range, with the buffer. A buffered point is read from the moment it is acknowledged, de-duplicated with the parts. | Both copies of a retried point still in the buffer are read (`points_read` 2); one is kept. |
| **Duplicates** (R4) | Points with equal (series_id, time) are one point. The first copy in input order is kept: parts by part id, then the frozen buffer, then the active buffer; within the buffer, arrival order. This happens before any other rule; the kept copy is then judged alone. | S at 1050 with 5, then again with 9: `count` [1], `last` [5]. If the first copy is flagged: `count` [null]. |
| **Flags** (R5) | A point with the no-recorded-value flag has no value. No function counts it and it is never a predecessor. A cumulative chain continues from its last valued point. | Start 920, (1020, 5), (1050, flagged), (1150, 8) at Q(1000, 1200, 100): `increase` [5, 3]. |
| **Buckets** (R6) | Bucket i is (`from` + i*step, min(`from` + (i+1)*step, `to`)], open at the start, closed at the end, aligned to `from`. A point at `from` is in no bucket; a point at `to` is in the last. | Q(1000, 1250, 100), gauge points at 1000, 1100 and 1250: `count` [1, null, 1]. |
| **Attribution** (R7) | The whole amount of a point goes to the bucket of its time. A delta point's (start, time] is never split, and neither is a cumulative difference over (r.time, p.time]. A delta point whose start is before `from` counts in full; one whose time is after `to` does not count. If the step is not a multiple of the export interval, `increase`, `rate` and `last` alternate between buckets; totals over the range are unaffected while the export interval is at most the look back of R2. | A counter rising 1 a second, exported every 60 s, Q(1000, 1270, 90): `increase` [60, 120, 60], total 240. Over (1030, 1270] the total is 240 with step 60 and with step 15: both reads start at 430 and take 1000 as the predecessor of 1060. |
| **Functions by kind** (R8) | The pair (stream, `fn`) must be in the table below, else 400 naming the allowed functions. `rate` on a gauge or on a cumulative non-monotonic sum has no meaning; the net change of a delta non-monotonic sum is its `sum`. | `sum` on a gauge exported at 60, 120, 180, 240 would give [10, 10, 10, 10] at step 60 but [20, 20] at step 120, so it is refused. |
| **Cells** (R9) | A cell is null when no point of the group is counted in it, or when it is incompatible (only then is its bucket index listed in `incompatible`). It is `"NaN"` when points are counted but the value is undefined. Infinite results render as `"+Inf"` and `"-Inf"`. | One delta histogram point with counts [0, 0, 0] gives `"NaN"`; a bucket with no point gives null. |
| **`last`** (R10) | For each series, its latest valued point in the bucket; a series whose latest kept point in the bucket is flagged adds nothing. The cell is the sum of these over the group's series. No look back into earlier buckets. | Gauge A has (1010, 5), (1060, 7); gauge B has (1050, 100): `last` [107]. A gauge with (1020, 5), then (1080, flagged): [null]. |
| **`min` `max` `avg` `count`** (R11) | They pool every counted point of every series of the group in the bucket. `count` is the number of those points; `avg` is their sum divided by `count`. A series that reports more often weighs more. | With A and B above: `min` 5, `max` 100, `avg` 37.333333333333336, `count` 3. |
| **`sum`** (R12) | Delta sums only: the sum of the counted values of the group in the bucket. | A delta up-down counter with +3 and -1 in one bucket: `sum` [2]. |
| **`increase`** (R13) | Delta sum: equal to `sum`, with no reset logic and no look back. Cumulative sum: the sum of the chain amounts (R20 to R22) that fall in the bucket, over every chain of every series of the group. Histogram: the same, applied to the `count` field. | Delta (1000 to 1100, 10) and (1100 to 1200, 20): [10, 20]. Cumulative (950, 10), (1050, 15), (1150, 4), (1250, 9), Q(1000, 1300, 100): [5, 4, 5]. |
| **`rate`** (R14) | `increase` divided by the bucket's width in seconds; the last bucket may be narrower. No extrapolation to the bucket edges. | Q(1000, 1250, 100), cumulative (1150, 0), (1240, 10): `increase` [null, null, 10], `rate` [null, null, 0.2]. |
| **Explicit quantile, count vector** (R15) | Each counted point adds to the cell's vector: a delta point its bucket counts, a cumulative point its chain amount (a baseline adds nothing). If the counted points of a cell do not all have equal bounds, the cell is null and its index goes into `incompatible`. The recorded `sum`, `min` and `max` are not used. | Bounds [1, 2], r [5, 5, 0], p [8, 3, 0]: p is a reset and adds [8, 3, 0]. Two delta points with bounds [1, 2] and [1, 3]: null, `incompatible` [0]. |
| **Explicit quantile, value** (R16) | N is the sum of the vector, not the `count` field. The cell is `"NaN"` if N = 0 or there are no bounds. Otherwise rank = q x N; i is the first bucket with count > 0 whose running total >= rank; frac = (rank - running total before i) / count_i; bucket i is (b[i-1], b[i]]. The value is: for i = 0, b[0] x frac if b[0] > 0, else b[0]; for the overflow bucket, the last bound; otherwise b[i-1] + (b[i] - b[i-1]) x frac. So q = 0 gives the lower edge of the first non-empty bucket, and q = 1 the upper edge of the last one (or the last bound for the overflow bucket). Bounds are always finite: the decoder refuses one that is not. | Bounds [1, 2, 4], counts [0, 2, 2, 0]: q 0, 0.5, 0.75, 1 give 1, 2, 3, 4. Bounds [10, 20], counts [4, 0, 0], q 0.5: 5; with bounds [-5, 20]: -5. Counts [0, 0, 3]: 20. Bounds [], counts [3]: `"NaN"`. |
| **Exponential quantile, vectors and scales** (R17) | Vectors are taken as in R15. Each keeps its scale, zero_count and zero threshold. If the zero thresholds of the counted points of a cell differ, the cell is null and its index goes into `incompatible`. Otherwise every vector is brought to the lowest scale t among them: absolute index j = offset + position at scale s becomes j >> (s - t), an arithmetic shift (floor division by 2^(s-t)); the negative range is treated the same way; counts that land on one index are added. | Scale 1 offset 2 [1] and scale 0 offset 1 [1] become scale 0, index 1, count 2. Scale 1, offset -1, [4] becomes scale 0, index -1, which is (0.5, 1]. |
| **Exponential quantile, order and value** (R18) | N = negative counts + zero_count + positive counts; `"NaN"` if N = 0. Rank order: negative buckets by descending index (most negative values first), the zero bucket, positive buckets by ascending index; the bucket and frac are picked as in R16. The value is 2^((j + frac) x 2^-t) for positive bucket j, -2^((j + 1 - frac) x 2^-t) for negative bucket j, and 0 for the zero bucket. | Scale 0, positive [2, 2]: q 0, 0.25, 0.75, 1 give 1, 1.4142135623730951, 2.8284271247461903, 4. |
| **Extreme scales** (R19) | The value is computed as exp2 of its exponent, never as a power of a computed base (at scale -10 the base is +Inf in f64, and powers of a rounded base drift at scale 20). A result beyond f64 is `"+Inf"` or `"-Inf"`. | Scale -10, offset 0, [2]: q 0.5 gives 2^512 = 1.3407807929942597e+154; q 1 gives `"+Inf"`. Offset -1: 2^-512 = 7.458340731200207e-155. |
| **Reset test** (R20) | Number points: p is a reset when p.value < r.value; two int values compare as integers. Histogram points: a reset when p.count < r.count, any bucket count of p (positive or negative) is below the same bucket of r, p.zero_count < r.zero_count, p.bounds differ from r.bounds, p.scale > r.scale, or p.zero_threshold differs. Exponential buckets compare after r is brought down to p's scale; an index p does not hold counts as 0. `sum`, `min` and `max` are never compared. On a reset every field of p is taken whole; otherwise every field is p - r. `increase`, `rate` and `quantile` of one stream all use this one test. | Bounds [1, 2], r [5, 5, 0], p [8, 3, 0]: reset; `increase` +11; q 0.5 gives 0.6875. r scale 1 offset 2 [3], p scale 0 offset 1 [5]: no reset, index 1 gains 2. r scale 0 offset 1 [5], p scale 1 offset 2 [6]: the scale rose, so p is taken whole. |
| **Chains** (R21) | In a cumulative stream, a chain is the valued points of one series that share one start value, in time order. A start of 0, or after the point's time, counts as 0 (absent). A point p with a predecessor r adds p in full on a reset and p - r otherwise, to the bucket of p.time. The group value is the sum over every chain of every series in the group. | Two writers on one series: A start 10 (1010, 100), (1070, 110), (1130, 120), B start 20 (1040, 50), (1100, 55), (1160, 60), Q(1000, 1200, 100): `increase` [15, 15]. |
| **First points and baselines** (R22) | A point with no predecessor in its chain adds itself in full only when its time is after `from`, 0 < start < time, and start >= read_from. Otherwise it adds nothing and is the chain's baseline: an absent start, an unknown start (start = time) or a start older than the read. A baseline never makes a cell non-null. | Q(1000, 1200, 100), (1050, 7), (1150, 9): read_from = 400, so start 920 gives [7, 2]; start 350 gives [null, 2]; start 1050 with (1050, 1000000), (1150, 1000010) gives [null, 10]. |
| **Key text** (R23) | `by` and `attr.` keys are looked up in the point attributes first, then the resource attributes; scope attributes are not searched. Values compare as text: a string as it is; a bool as `true` or `false`; an int in decimal; a double in the shortest form that reads back to the same f64, always with a `.` or an exponent (Rust's `{:?}`: `1.0`, `0.5`, `1e20`; non-finite as `NaN`, `+Inf`, `-Inf`); any other value as the JSON written for it in `attributes`. The int 1 is `1`, the double 1.0 is `1.0`, and they do not match. A missing key groups as null and never matches a filter. | With `by=k`: point k = "c" and resource k = "r" is in "c"; no k is in the null group; the double 1.0 is in "1.0". |
| **Filters and group order** (R24) | Every `attr.<k>=<v>` must match; a repeated `attr.<k>` is 400. Without `by`, all matching series form one group with key `{}`. Groups sort by their key values in `by` order: null before any text, text by bytes. | The order is null, "1.0", "a", "b", "c". `attr.k=1` matches no series whose k is the double 1.0. |
| **Listed groups and `series`** (R25) | A group is listed only if one of its series has a valued point in (`from`, `to`], whatever the function. `series` is the number of such series. The 100-group limit counts listed groups. A stream in range with no listed group gives 200 with `"groups":[]`. | A gauge with (1020, 5), (1080, flagged) is listed with `series` 1 and `values` [null]. A series whose only copy is flagged lists no group. |
| **Non-finite values** (R26) | In a cumulative monotonic sum, a NaN or infinite value is not a valued point: no function counts it, and it is never a predecessor. Everywhere else they are values: `count` counts them; `sum` and `avg` follow IEEE 754 (any NaN gives NaN; +Inf + -Inf gives NaN); `min` and `max` ignore NaN unless every value is NaN; `last` returns the value as it is. | A gauge with NaN, 1, 3 in one bucket: `min` 1, `max` 3, `avg` `"NaN"`, `count` 3, `last` 3. A double counter (950, 1), (1050, NaN), (1150, 4), Q(1000, 1200, 100): `increase` [null, 3]. |
| **Integer precision** (R27) | Int and double values become f64. Where both points of a difference are integers, the difference is taken in i128 and then converted to f64; that covers int cumulative sums and histogram counts. All other arithmetic is in f64, so values above 2^53 lose precision there. | Int counter (1050, 9007199254740992), (1150, 9007199254740993): `increase` [null, 1]. |
| **Limits** (R28) | At most 2,000 buckets, 100 listed groups and 3 `by` keys, each a 400 when passed. `limit` is 1 to 1,000. Series and exemplar pages stop at 4 MiB of rendered values, plus the one item that passed the cap. Nothing is cut silently: a cut page says so with `next` or `truncated`. | Q(0, 2001 ns, 1 ns) has 2,001 buckets: 400. |
| **State budget** (R29) | A query holds at most 64 MiB of state: the buffer sort keys (40 bytes per matching buffered point), the carry state of every chain and of `last`, the cells (one value per cell, or a count vector per cell for `quantile`) and the set of series ids counted for `series`. Past the budget the query stops with 400 and never grows past it. The server's map from key text to group id is bounded by the same figure. | One series with two writers holds two carry entries, one per start. |

**Functions allowed by stream**

| Stream | Allowed `fn` |
|---|---|
| gauge | `last` `min` `max` `avg` `count` |
| sum, cumulative, not monotonic | `last` `min` `max` `avg` `count` |
| sum, cumulative, monotonic | `last` `min` `max` `avg` `count` `increase` `rate` |
| sum, delta, not monotonic | `sum` `min` `max` `avg` `count` |
| sum, delta, monotonic | `sum` `min` `max` `avg` `count` `increase` `rate` (here `increase` = `sum`) |
| histogram or exponential histogram, either temporality | `increase` `rate` (of the observation count) `quantile` |
| summary | none: 400 "summary points cannot be queried yet" |

### Known limits

- `rate` has no extrapolation to the bucket edges, so it differs from Prometheus
  `rate()`, most in sparse buckets.
- The whole amount of a point goes to the bucket of its time; nothing is split in
  proportion over its interval. When the step is not a multiple of the export
  interval, `increase`, `rate` and `last` alternate between buckets. Totals over
  the range are right.
- Look back is the larger of one step and 10 minutes. A series whose start is
  older than the read loses the increase before its first point in range. A
  sender that exports less often than every 10 minutes, read with a shorter
  step, still loses the amount of the first point in range: its predecessor is
  not read. A first point with an unknown start (start = time) adds nothing.
- `min`, `max`, `avg` and `count` pool points, so a series that reports more
  often weighs more.
- `last` never looks back. A series with no point in the bucket adds nothing;
  there is no five-minute staleness window.
- `sum` is refused on gauges and cumulative sums, and `last` on delta sums.
- Two writers on one series are added as two chains, not merged into one.
- Mismatched bounds or zero thresholds make a cell null. Nothing is merged to the
  largest threshold.
- Explicit quantiles interpolate from 0 in the first bucket, return the last bound
  for the overflow bucket, and never clamp to the recorded min and max.
- A NaN or infinite value in a cumulative monotonic sum is dropped, not passed on.
- Integers above 2^53 are exact only in differences. Sums, averages, `last` and
  the totals over series are f64.
- Int 1 and double 1.0 are different group keys.
- Delta and cumulative streams are each queried as sent; there is no conversion
  between them.
- Summary points cannot be queried.
- Exemplars list by series, not newest first, and have no paging.
- Buckets are aligned to `from`, not to the epoch. With the default `from`, the
  edges move on every request.
- Metric ranges are (from, to]; span and log ranges stay [from, to).
- Which streams are in range, and the stream list's `points` and `series_max`,
  come from whole 2-hour windows; the series listing comes from whole parts.
  They may include streams, points or series outside the range.
- A query reads the whole 2-hour window of each part it touches. For a 5-minute
  range that is up to 24 times the needed points. Attribute filters cost one pass
  over the series of the stream in each part; there is no label index.
- Metrics requests above about 5.95 MiB decompressed are refused at the
  default pool. Metric names and units above 1,024 bytes are rejected.

## Shutdown

On SIGTERM or SIGINT the SQL endpoint stops first (running statements are
cancelled, open sessions are told and, after at most 5 s, dropped), because its
scans read the engine. Then the server stops accepting connections and asks
every open connection to finish. It waits up to 5 s (`drain_timeout` in
`ServerOptions`) for requests in progress, then drops whatever is left, so an
open but stalled export stream or an idle client never delays shutdown. An
OpenTelemetry Arrow stream stops reading at once and stops storing a batch
between two of its requests, sends the statuses of the batches that become
durable in that time and ends with `UNAVAILABLE`. Then
it flushes the engine and exits with code 0. After a fatal engine error (met by
a request, or by the background flush, which is checked once a second) it
does the same and exits with code 1. A second SIGTERM or SIGINT exits at once
with code 130; that is safe, because the next start replays the log. So does
a SIGTERM or SIGINT that arrives while the server is still starting (opening
the database and replaying the log can take long): nothing has been accepted
yet, the process exits with code 130 at once, and recovery is redone at the
next start. After a
crash or `kill -9` the next start replays the log; nothing that was
acknowledged is lost. Requests that were cut off by the drain deadline were not
acknowledged, and their senders retry.

## What is missing

- OTLP over HTTP (traces, logs and metrics go over gRPC only).
- Client certificates, users and roles, a record of who read what, and a limit on
  the rate of requests (see Known limits of access).
- Writing spans or traces through the API (it takes annotations only), and
  annotating a trace before its spans have arrived.
- Searching or aggregating by annotation beyond the list filter.
- Streaming from storage: the rows of a trace are held in memory while it is
  rendered, though its JSON is not.
- Counts and token sums may include a span twice if a sender retried it across
  a flush (see the engine README, "Known limits").
