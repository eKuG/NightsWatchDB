# nwdb-semconv

Names that mean the same thing in the OpenTelemetry semantic conventions, as
two sorted static tables: attribute keys and metric names. It has no
dependencies.

```rust
nwdb_semconv::attr_names("http.method");
// Some(["http.method", "http.request.method"])
nwdb_semconv::attr_names("http.request.method");
// Some(["http.request.method", "http.method"])
nwdb_semconv::current_attr("db.statement");           // "db.query.text"
nwdb_semconv::current_metric("cpu.time");             // "system.cpu.time"
nwdb_semconv::current_attr("my.own.key");             // "my.own.key"
```

An accepted rename is a directed pair, old name to new name. Each old name has
one new name and there is no cycle, so the pairs form a forest. The current
name of a name is the end of its chain.

## Direction

Many renames go from a name that was specific (one database, one messaging
system, one side of a connection) to a generic name. Asking for the generic new
name may read the old specific name; the reverse is wrong: `db.cassandra.keyspace`
would find the `db.namespace` of every database, and `net.host.name` would find
`server.address` on client spans, where it is the remote host. So a rename is
two-way or one-way.

- A rename is one-way when its new name has two or more accepted old names
  (all of those renames), or when a `>` line of `overrides.txt` says so. An `=`
  line makes such a rename two-way anyway (`db.name` to `db.namespace` holds
  for every database system).
- `*_names(n)` returns: `n` itself; then its later names, reached by walking up
  from `n` through two-way renames only and stopping at the first one-way
  rename (the current-most first, the nearest last); then all its earlier
  names, through renames of either kind, nearest first (by the number of
  renames between them), ties in byte order, so that a reader that takes the
  first name with a value takes the newest. So the current name
  lists every earlier name, and an old name behind a one-way rename lists only
  itself and its own earlier names. Two old names with one new name never list
  each other.
- `current_*` is the end of the chain through renames of either kind.
- A name whose list is only itself and whose current name is itself is not in
  the table. One whose list is only itself but whose current name differs is
  (for `current_*`).

## Where the table comes from

`src/table.rs` is generated and checked in. `scripts/gen-semconv.sh` clones the
tag in `VERSION` and runs the generator in `gen/`, a small Go program. It reads
the telemetry schema file `schemas/<version>` (`rename_attributes` in the
sections `all`, `spans`, `resources` and `metrics`, and `rename_metrics`, each
with the version it is listed under) and the registry under `model/` (live or
deprecated, `renamed_to`, `note`, attribute type, metric unit and instrument,
in both the `groups` files and the `definition/2` files). A rename is left
out, and listed in `EXCLUDED_ATTRS` or `EXCLUDED_METRICS` as (old name, new
name, reason), by the first rule that applies:

| Reason | Meaning |
| --- | --- |
| `conditional` | the rename holds only for named metrics (`apply_to_metrics`); so does every other rename, from either source, of the same old name (bare words such as `state`) |
| `template` | the old or the new name is a `template[...]` attribute |
| `reused` | the old name is live in the registry at the tag (this also removes the undone half of a rename that was later reverted) |
| `superseded` | a newer schema version renames the same old name again; only the newest stays, unless the older target leads to the newer one through accepted pairs (upstream then lists the oldest name of a chain again, straight to the newest): the older pair stays and the newer one is implied by the chain, so it is listed as implied by the generator and not left out |
| `unconfirmed` | the registry deprecates the old name for another reason than a rename (moved, folded, split, no replacement) |
| `conflict` | the registry names a target that is not the schema's target nor a later name of it |
| `type` | attributes: the registry gives a type for both names and they differ (an enum counts as the type of its values; the check is skipped when the type of either name is missing) |
| `unit` | metrics: the registry does not give a unit for both names, or the units differ |
| `instrument` | metrics: the registry does not give an instrument for both names, or the instruments differ |
| `override` | removed by a `-` line of `overrides.txt` |

After the rules every old name must have one target and there must be no
cycle, or the generator fails. The schema file is read strictly: an unknown
kind of change, section or key fails. The registry is read strictly only where
it matters: a key it does not know on an attribute or on a metric (as the files
at the tag use them), an unknown `file_format`, or an unknown shape of
`deprecated` fails; other parts of the registry files (spans, events, groups of
other types) are not looked at.

`overrides.txt` is hand-written: one decision per line with its reason. `+ old
new` adds a rename (used for `unconfirmed` ones whose registry note names
exactly the target, and for GenAI renames after 1.46, which the GenAI
repository publishes only as prose; the old name must be in the registry); `-
old new` removes one; `> old new` makes a rename one-way; `= old new` makes one
two-way although its new name has two old names. A line that changes nothing,
or names a rename that is not accepted, makes the generator fail.

## Not covered

Values are not translated. These keys had their VALUES changed by the rename,
and a value stored under the old key stays as it was sent: `db.system` to
`db.system.name`; `messaging.system` to `messaging.system.name` (`aws_sqs` became
`aws.sqs`, among others); `rpc.system` to `rpc.system.name`; `net.transport`
to `network.transport` (`ip_tcp` became `tcp`); `system.network.state` to
`network.connection.state` (`close` became `closed`); `gen_ai.system` to
`gen_ai.provider.name` (several values; the GenAI repository also renamed a
provider value later); `rpc.connect_rpc.error_code` to `rpc.status_code`;
`messaging.operation` to `messaging.operation.type` (the registry renames the
value `publish` to `send` and `deliver` to `process`); `db.name` to
`db.namespace` (the registry note says that for some systems the namespace
components are concatenated with `|`, so the text of the value can differ).

Also not in the table: folded and split attributes, renames that hold only for
some metrics, template attributes and metric renames whose unit or instrument
changed or is unknown. An attribute that splits a metric and was renamed only
for that metric (the conditional renames) is not followed, so a `by=` on the
new key does not group the old streams of, for example,
`db.client.connections.usage`.
