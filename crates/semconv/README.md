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
one new name and there is no cycle, so the pairs form a forest. Two names are
the same when one is reached from the other by a chain of renames. Two old
names with one new name are each the same as the new name but not as each
other. `*_names` returns the name itself first, then its later names (the
current name first, the nearest last), then its earlier names in byte order;
`None` for a name in no rename.

## Where the table comes from

`src/table.rs` is generated and checked in. `scripts/gen-semconv.sh` clones the
tag in `VERSION` and runs the generator in `gen/`, a small Go program. It reads
the telemetry schema file `schemas/<version>` (`rename_attributes` in the
sections `all`, `spans`, `resources` and `metrics`, and `rename_metrics`, each
with the version it is listed under) and the registry under `model/` (live or
deprecated, `renamed_to`, `note`, attribute type, metric unit). A rename is left
out, and listed in `EXCLUDED_ATTRS` or `EXCLUDED_METRICS` as (old name, new
name, reason), by the first rule that applies:

| Reason | Meaning |
| --- | --- |
| `conditional` | the rename holds only for named metrics (`apply_to_metrics`); so does every other rename, from either source, of the same old name (bare words such as `state`) |
| `template` | the old or the new name is a `template[...]` attribute |
| `reused` | the old name is live in the registry at the tag (this also removes the undone half of a rename that was later reverted) |
| `superseded` | a newer schema version renames the same old name again; only the newest stays |
| `unconfirmed` | the registry deprecates the old name for another reason than a rename (moved, folded, split, no replacement) |
| `conflict` | the registry names a target that is not the schema's target nor a later name of it |
| `unit` | metrics: the registry does not give a unit for both names, or the units differ |
| `override` | removed by a `-` line of `overrides.txt` |

After the rules every old name must have one target and there must be no
cycle, or the generator fails. It also fails on any input it does not know.

`overrides.txt` is hand-written: one decision per line with its reason. `+ old
new` adds a rename (used for `unconfirmed` ones whose registry note names
exactly the target, and for GenAI renames after 1.46, which the GenAI
repository publishes only as prose); `- old new` removes one. A line that
changes nothing makes the generator fail.

## Not covered

Values are not translated (`db.system` values, the HTTP method `_OTHER`,
integer to string status codes). Folded and split attributes, renames that hold
only for some metrics, template attributes and metric renames whose unit changed
or is unknown are not in the table.
