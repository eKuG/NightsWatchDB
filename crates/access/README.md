# nwdb-access

Who may talk to the server: tokens with rights, TLS for the three listeners, and
the reading of their files again while the server runs. The server library and
`nwdb-sql` use it, so that the rules exist once.

How an operator sets it up, what a refused client sees and what is not protected
are in the README of the [server](../server/README.md#security-read-this-first).
This page is about the crate.

## What is in it

- `Settings`: the path of the credentials file or one token, and the paths of the
  certificate and its key. The default is nothing.
- `Access`: the one object the listeners share.
  - `open` reads the files, checks them, and starts the thread that reads them
    again. An error is a text for the operator. `open_to_all` is a server without
    credentials and without TLS.
  - `accept` turns a new socket into an `Io`, after the TLS handshake if there is
    a certificate. It ends early when the server stops.
  - `check` says whether a token has a right, and gives a `Pass`. `check_again`
    says whether a `Pass` still holds.
  - `describe` is the line that tells what is in force. `refused` and
    `handshakes_failed` are the counters. A handshake counts when it ends in an
    error, and not when the listener drops the connection before that.
- `token_of`: the token in the value of an `Authorization` header, `Bearer` and,
  where the caller allows it, `Basic`.
- `Io`: a stream that is plain TCP or TLS.
- `Secret`: a text whose debug form is `Secret(..)`.

## Rules

- **No token is ever printed**, and no part of one. A message about the
  credentials file names the line and quotes nothing of it. A configured path that
  cannot be opened as a regular file is not repeated, because it may be a token
  that was given by mistake; the message names the flag instead. A name of 32
  characters or more is counted and not shown.
- **The credentials in use are kept as hashes only.** A token is hashed with
  SHA-256 when it is read and when a client presents it. The hash is compared with
  every stored one in constant time, and the comparison does not stop at the first
  match. A presented text of more than 512 bytes is refused without that. The bytes
  still pass through memory: the file is read whole every 30 s, and `NWDB_TOKEN`
  stays in the environment of the process.
- **The files are read again every 30 s.** A changed file is read a second time
  after one second, and is used if both readings agree and it is valid. The
  credentials are taken or refused by themselves, and the certificate and its key
  as a pair, so a broken certificate does not keep a removed token valid. Otherwise
  what was read before stays in use and one line says why. That holds for a
  credentials file that is empty or gone too, so emptying it takes no token away.
- **A file is a regular file of at most 1 MiB.** A directory, a pipe or a missing
  file is an error at once and not a wait.
- **Lines go through the queue of `nwdb-core`**, so neither a request nor the thread
  that reads the files waits for whoever reads standard error. At most one line a
  minute tells of refused requests.
- **TLS** is 1.3 and 1.2 from `rustls` with the `aws-lc-rs` provider. A handshake
  has 10 s. The protocol offered is `h2` for OTLP, `http/1.1` for the API and none
  for SQL.

## What it does not do

- It does not decide whether a server without credentials may start. That rule is in
  the binary (`crates/server/src/main.rs`), and a program that embeds the server
  decides for itself.
- It does not limit connections or requests, and it does not lock anybody out. The
  listeners have the limits for connections.
- It does not close what is open when a token is removed. `check_again` tells a
  listener, which does it.
- It does not look at the dates of a certificate and does not ask clients for one.
- It does not notice a file system that does not answer: the reading waits, and what
  was read last stays in use without a line.
- It has no users, no roles and no record of who did what.

## Tests

`scripts/test.sh` runs them with the tests of the whole workspace, in a Linux
container; it takes no choice of a crate. The unit tests are in `src/lib.rs`; the
tests in `tests/access.rs` use the crate as a listener does: malformed files and the
boundaries of the format, a removed token, a reload with a broken file, a pair that
does not fit, and TLS over real sockets on loopback. Their certificates are made
during the run by the `openssl` command (crate `nwdb-testkit`), so there is no key
in the repository. `scripts/access-check.sh` runs the image with a Collector, `curl`
and `psql`.
