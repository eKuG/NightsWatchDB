# Security policy

## Supported versions

Fixes go into the newest release only. There are no fixes for older releases:
update to the newest one.

Release 0.1.0 has no tokens and no TLS: keep its ports on the loopback address.
Both came after it. What is said below about tokens and TLS is about the main
branch and the releases after 0.1.0.

## Reporting a vulnerability

Please report it in private on GitHub: open the "Security" tab of the repository
and choose "Report a vulnerability". Do not open a public issue for it.

Helpful in a report: the version or the commit, how the server was started
(without tokens or keys), what you sent, what happened, and what you expected.
Please do not include real telemetry or real credentials.

## What to expect

This is a small project with one maintainer, and it has no fixed response time. You
get an answer in the private report. When a report is confirmed, the fix is
published in a release, and the changelog says what was wrong.

## What counts

In scope: reading or writing data without a valid token on a server that has
credentials; doing something with a token that its rights do not allow; a token
that is still accepted after the bounds the documents give for its removal; a
token of the credentials file or of `NWDB_TOKEN`, or a key, that is printed in a
line, an answer or a statistic; ending the server, or making it use memory without
a bound, without a valid token on a server that has credentials; a page of another
site that reads or writes through a browser; and a SQL statement that writes, or
reads a file of the machine.

Known and documented, so not a vulnerability by itself: a server that was told to
serve everybody (`--no-auth`), or that is on loopback without credentials, serves
everybody who reaches it; a `read` token reads everything that is stored, and its
holder may be able to end the server with a SQL statement; a fast flood of
connections can keep new clients out; without TLS, tokens and data can be read on
the network; stored data is not encrypted; and the cap on metric series does not
hold against somebody who means to pass it. New statements that end the server are
still worth an ordinary issue. The full list is in the
[server README](crates/server/README.md#known-limits-of-access).
