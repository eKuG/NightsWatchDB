# Backup and restore

A backup is a copy of the data directory of a stopped server. Stop the
server with SIGTERM and wait for exit code 0, copy the whole directory,
compare checksums, start again. To restore, put the copy into a new directory
and start the server on it: no flag is needed, and the server refuses to start
if the manifest, a part or the log is missing rather than carry on with less.
An empty directory is not refused, it is a new database: look at what the
restored server holds before you send it data. What else a start cannot notice
is listed below. A copy of a running server is not supported yet: it may be
refused when it is restored.

`scripts/backup-check.sh` runs the four command blocks of this page, which it
takes from the page, and the refusals. CI runs the script on every push. The two
blocks for a host run in a container that plays the host.

## A directory on a host

This block stops the server, waits until the process has ended, copies the
directory and compares the copy. If the server was not stopped, it says so and
copies nothing. Run it as root, or as the user the server runs as. `/backup` is a
directory that exists, best on another disk; `/backup/nwdb-1` is a new one for
every backup.

<!-- block: host backup -->
```sh
PID=$(pgrep -x nightswatchdb)
if mkdir /backup/nwdb-1 && kill -TERM "$PID"; then
  while kill -0 "$PID" 2>/dev/null; do sleep 1; done
  cp -a /var/lib/nightswatchdb /backup/nwdb-1/data &&
  (cd /var/lib/nightswatchdb && find . -type f -exec sha256sum {} +) > /backup/nwdb-1/SHA256SUMS &&
  (cd /backup/nwdb-1/data && sha256sum -c --quiet /backup/nwdb-1/SHA256SUMS) &&
  if pgrep -x nightswatchdb; then echo "a server runs again: this is not a backup"; else echo copied; fi
else
  echo "nothing was copied: the server was not stopped"
fi
```

If a service manager runs the server, stop it there, because it may start the
server again at once: write `systemctl stop nightswatchdb` in the place of
`kill -TERM "$PID"`, or `true` if the server has ended already. With more than one
server on the host, set `PID` by hand and write `echo copied` in the place of the
last test.

After a clean stop the last line of the server is `shut down cleanly`. Start the
server again. The list stays beside the copy and not in it, so that the line with
`sha256sum -c` can check the copy again later. A macOS without `sha256sum` has
`shasum -a 256`, which takes the same arguments.

Restore into a new directory, for the same release of the server or a later one.
Copy as root, or as the user the server runs as, who must own the files. If the
backup was kept where owners are lost, give them back with `chown -R`.

<!-- block: host restore -->
```sh
mkdir /var/lib/nightswatchdb-restored &&
cp -a /backup/nwdb-1/data/. /var/lib/nightswatchdb-restored/ &&
(cd /var/lib/nightswatchdb-restored && sha256sum -c --quiet /backup/nwdb-1/SHA256SUMS) && echo restored
```

Then start the server with `--data-dir /var/lib/nightswatchdb-restored`.

## The container image with a volume

The container is `nwdb`, its volume `nwdb-data` and the image `nightswatchdb`. The
backup is the new directory `backup` where the block is run. Without `-t 60` the
server is killed after 10 s. The block copies only when no running container has
the volume, and starts the server again.

<!-- block: container backup -->
```sh
if mkdir backup && docker stop -t 60 nwdb && [ -z "$(docker ps -q --filter volume=nwdb-data)" ]; then
  [ "$(docker inspect -f '{{.State.ExitCode}}' nwdb)" = 0 ] || echo "this was not a clean stop"
  docker run --rm --user 0 --entrypoint sh \
    -v nwdb-data:/from:ro -v "$PWD/backup":/to nightswatchdb -ec '
      cp -a /from /to/data
      (cd /from && find . -type f -exec sha256sum {} +) > /to/SHA256SUMS
      cd /to/data && sha256sum -c --quiet /to/SHA256SUMS && echo copied'
  docker start nwdb
else
  echo "nothing was copied: the server was not stopped, or another one has the volume"
fi
```

On Linux the files in `backup` belong to root and to uid 10001, so it takes root to
move or delete them. Where SELinux is enforced, the mounts of `backup` need the
option `z`.

Restore into a new volume. Its files must belong to uid 10001, the user of the
image:

<!-- block: container restore -->
```sh
docker run --rm --user 0 --entrypoint sh \
  -v "$PWD/backup":/from:ro -v nwdb-restored:/to nightswatchdb -ec '
    [ -z "$(ls -A /to)" ] || { echo "the volume is not empty"; exit 1; }
    cp -a /from/data/. /to/
    chown -R 10001 /to
    cd /to && sha256sum -c --quiet /from/SHA256SUMS && echo restored'
```

Then start a server as before, with `-v nwdb-restored:/var/lib/nightswatchdb`.

## Did it work?

The checksums say whether the copy is whole: a command that ends with `copied`
or `restored` found every file as it was.

Then look at the restored server before anything sends data to it. Before its
`listening:` line it prints `recovered: N parts, 0 log records replayed, 0 bytes
buffered`. N counts the parts that hold spans, so it is 0 for a new, empty database
and for one that never got a span. One request tells the two apart:
`curl http://127.0.0.1:4320/api/v1/stats` (with `-H "Authorization: Bearer TOKEN"`
if the server wants a token) has `"acked_lsn":0` only if this database never stored
anything. Then the server is on the wrong directory, volume or prefix.

If the stop was not clean (the exit code is not 0, because the stop was cut short
or the server had ended on an error), the directory is still complete, and a start
on the copy replays its log. But the log then holds acknowledged records that are in
no part, and only the checksums show whether every file of `wal/` was copied at its
full length. Compare them, or start the server once more and stop it cleanly.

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
takes it from the server that still runs there, and what that one acknowledged
after its last flush is lost.

`scripts/backup-check.sh` runs this with a directory in the place of the bucket:
a start on copies of both, and a start on a copy of the bucket alone with
`--take-over`. It does not run a real bucket, the provider's tool, or a data
directory without its `parts/`.

## What a start refuses

The server prints the message after `nightswatchdb: cannot start:` and exits with
code 1. It leaves the manifest and the parts as they were. Of the log it may remove
files that are wholly in parts and a last record that was cut. So after a refused
start take the copy from the backup again before the next attempt, and never start
a server on the only copy.

| Missing or wrong | The message says |
|---|---|
| `wal/`, or a log that ends before what is in parts | `log files were lost`, and a line names `--accept-lost-log`. After a clean stop nothing is lost by passing it |
| a part, or a file of a part | `file is missing from the part` |
| a file of a part has another length | `file has N bytes` and the length that was recorded; for an index file, that it is damaged |
| `manifest/` | `holds part directories but no manifest` |
| bucket mode: the data directory | a line names `--take-over` |

## What a start does not notice

- A directory that holds no database (empty, missing, or with the copy one level
  too deep) is a new and empty database, and in bucket mode so is an empty prefix
  with an empty data directory. The start succeeds, and `--take-over` does not
  help: it is not asked for. "Did it work?" says how to see it at once.
- **A target that is not empty loses data.** The manifest with the higher number
  wins, and a start that succeeds deletes every part directory which that manifest
  does not name, so the parts of the other database are gone. Restore only into an
  empty target, as the commands above do. The checksums do not show it: they are
  about the copied files.
- The newest log file is missing, or shorter than it was, and held records that were
  in no part yet. A clean stop leaves no such record.
- A file of a part has other bytes and the same length. It is found when a query
  or a merge reads the damage, and not always by a query. The checksums find it.
- A database that never wrote a part, copied without `wal/`, opens empty. A
  clean stop writes what the log holds into parts.

## Not supported yet

A copy of a running server. The files are read at different moments, while the
server adds parts, merges them and removes the log they came from, and nobody
can tell before the restore whether they fit together. In one trial by hand quick
copies opened and slow ones were refused, so a copy that opens says nothing about
the next one.

A snapshot of the file system that is atomic over the whole data directory
holds what a loss of power would leave, and a start is built to recover from
that. This has not been tested.
