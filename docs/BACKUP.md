# Backup and restore

A backup is a copy of the data directory of a stopped server. Stop the
server with SIGTERM and wait for exit code 0, copy the whole directory,
compare checksums, start again. To restore, put the copy in place and start
the server on it: no flag is needed, and the server refuses to start if the
manifest, a part or the log is missing rather than carry on with less. The
few things a start cannot notice are listed below; the clean stop and the
checksums are what covers them. A copy of a running server is not supported
yet: it may be refused when it is restored. `scripts/backup-check.sh` runs
the whole procedure, and the refusals, on every change.

## A directory on a host

Stop the server with the service manager, or as here (PID is its process id;
the second command waits until it has ended). Its last line is then `shut down
cleanly`. `/backup/nwdb-1` is a new directory for every backup.

```sh
kill -TERM PID && tail --pid=PID -f /dev/null
mkdir /backup/nwdb-1 &&
cp -a /var/lib/nightswatchdb /backup/nwdb-1/data &&
(cd /var/lib/nightswatchdb && find . -type f -exec sha256sum {} + | sort -k 2) > /backup/nwdb-1/SHA256SUMS &&
(cd /backup/nwdb-1/data && sha256sum -c --quiet /backup/nwdb-1/SHA256SUMS) && echo copied
```

Start the server again. The list stays beside the copy and not in it, so that
the last line can check the copy again later.

Restore into a new directory, for the same release of the server or a later one.
Copy as root, or as the user the server runs as, who must own the files:

```sh
mkdir /var/lib/nightswatchdb-restored &&
cp -a /backup/nwdb-1/data/. /var/lib/nightswatchdb-restored/ &&
(cd /var/lib/nightswatchdb-restored && sha256sum -c --quiet /backup/nwdb-1/SHA256SUMS) && echo restored
```

Then start the server with `--data-dir /var/lib/nightswatchdb-restored`.

## The container image with a volume

```sh
docker stop -t 60 nwdb                          # without -t it is killed after 10 s
docker inspect -f '{{.State.ExitCode}}' nwdb    # 0
mkdir backup &&
docker run --rm --user 0 --entrypoint sh \
  -v nwdb-data:/from:ro -v "$PWD/backup":/to nightswatchdb -ec '
    cp -a /from /to/data
    (cd /from && find . -type f -exec sha256sum {} + | sort -k 2) > /to/SHA256SUMS
    cd /to/data && sha256sum -c --quiet /to/SHA256SUMS && echo copied'
docker start nwdb
```

Restore into a new volume. Its files must belong to uid 10001, the user of the
image:

```sh
docker run --rm --user 0 --entrypoint sh \
  -v "$PWD/backup":/from:ro -v nwdb-restored:/to nightswatchdb -ec '
    [ -z "$(ls -A /to)" ] || { echo "the volume is not empty"; exit 1; }
    cp -a /from/data/. /to/
    chown -R 10001:10001 /to
    cd /to && sha256sum -c --quiet /from/SHA256SUMS && echo restored'
```

Then start a server as before, with `-v nwdb-restored:/var/lib/nightswatchdb`.

## Did it work?

The checksums say whether the copy is whole: a command that ends with `copied`
or `restored` found every file as it was. The restored server then prints
`recovered: N parts, 0 log records replayed, 0 bytes buffered` before its
`listening:` line. N counts the parts that hold spans.

If the exit code was not 0 (the stop was cut short, or the server had ended on
an error), the directory is still complete, and a start on the copy replays its
log. But the log then holds acknowledged records that are in no part, and only
the checksums show whether every file of `wal/` was copied at its full length.
Compare them, or start the server once more and stop it cleanly.

## Bucket mode

The backup is the bucket's prefix and the data directory of the stopped server.
Copy the prefix with the provider's tool, and `node-id` and `wal/` of the data
directory as above; its `parts/` are copies of what the bucket holds and may be
left out. To restore, copy the prefix to a new one and start the server on the
kept data directory with `--object-store` pointing at the new prefix. With the
bucket alone, start on an empty data directory with `--take-over`: after a clean
stop nothing is lost by that.

Never let two servers run on one copy. The node id cannot tell a copied bucket
from its original: a restored server that is given the URL of the original
takes it from the server that still runs there.

## What a start refuses

The server prints the message after `nightswatchdb: cannot start:`, exits with
code 1 and leaves every file as it was.

| Missing or wrong | The message says |
|---|---|
| `wal/`, or a log that ends before what is in parts | `log files were lost`, and a line names `--accept-lost-log`. After a clean stop nothing is lost by passing it |
| a part, or a file of a part | `file is missing from the part` |
| a file of a part has another length | `file has N bytes` and the length that was recorded; for an index file, that it is damaged |
| `manifest/` | `holds part directories but no manifest` |
| bucket mode: the data directory | a line names `--take-over` |

## What a start does not notice

- The newest log file is shorter than it was and held records that were in no
  part yet. A clean stop leaves no such record.
- A file of a part has other bytes and the same length. It is found when a query
  or a merge reads the damage, and not always by a query. The checksums find it.
- A database that never wrote a part, copied without `wal/`, opens empty. A
  clean stop writes what the log holds into parts.
- A copy was put into a directory that holds another database. The start can
  succeed on a mixture of the two, and the checksums of the copied files are
  right. The commands above copy only into a new directory or an empty volume.

## Not supported yet

A copy of a running server. The files are read at different moments, while the
server adds parts, merges them and removes the log they came from, and nobody
can tell before the restore whether they fit together. Of 32 copies made under
heavy load, the 22 made in one go (mostly 1 to 4 seconds) all opened, with the
data of one moment, and the 10 that were slowed down to more than 10 seconds
were all refused.

A snapshot of the file system that is atomic over the whole data directory
holds what a loss of power would leave, and a start is built to recover from
that. This has not been tested.

The test of this page is `scripts/backup-check.sh`.
