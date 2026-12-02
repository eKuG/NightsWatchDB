#!/usr/bin/env python3
"""Bulk conversion of the generator's OTLP logs file into an Iceberg table (PyIceberg, SQLite catalog,
local warehouse), then storage figures and a read-back check against the decoded protobuf.

usage: load.py --config headline|default --logs /data/logs.bin --warehouse /wh/NAME --out /out [--batch 250000]

headline: partitioned by day of `ts`, sort order `ts` ascending recorded in the table, loaded in batches
          and then compacted (each day read back, sorted by ts, rewritten as one file per 512 MiB).
default : unpartitioned, no sort order, no properties set, left as the batches were appended.
Both: format version 2, one column per OTLP log field. Everything printed is JSON on stdout of `load.json`.
"""
import argparse
import glob
import hashlib
import json
import os
import struct
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from google.protobuf import json_format
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import (BooleanType, FixedType, IntegerType, LongType, MapType, NestedField, StringType, TimestamptzType)

ap = argparse.ArgumentParser()
ap.add_argument("--config", required=True, choices=["headline", "default"])
ap.add_argument("--logs", required=True)
ap.add_argument("--warehouse", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--level", type=int, default=3, help="zstd level of the headline table; 0 leaves the property unset (library default)")
ap.add_argument("--batch", type=int, default=250000)
ap.add_argument("--sample-every", type=int, default=500)
args = ap.parse_args()

# ---------------------------------------------------------------- schema
MAP_ST = pa.map_(pa.string(), pa.string())
COLS = [  # name, arrow type, iceberg type
    # filing time: time_unix_nano, or observed_time_unix_nano when the record has none (OpenTelemetry's rule); microseconds
    ("ts", pa.timestamp("us", tz="UTC"), TimestamptzType()),
    ("ts_ns_rem", pa.int32(), IntegerType()),                  # nanoseconds below the microsecond, 0..999: ts * 1000 + ts_ns_rem is exact
    ("time_absent", pa.bool_(), BooleanType()),                # true when time_unix_nano was 0 (the time as sent is then 0, else the filing time)
    ("observed_ts", pa.timestamp("us", tz="UTC"), TimestamptzType()),
    ("observed_ts_ns_rem", pa.int32(), IntegerType()),         # null with observed_ts when observed_time_unix_nano was 0
    ("severity_number", pa.int32(), IntegerType()),
    ("severity_text", pa.string(), StringType()),
    ("body", pa.string(), StringType()),
    ("trace_id", pa.binary(16), FixedType(16)),                # null when absent
    ("span_id", pa.binary(8), FixedType(8)),
    ("flags", pa.int64(), LongType()),                         # uint32 in OTLP
    ("dropped_attributes_count", pa.int64(), LongType()),      # uint32 in OTLP
    ("event_name", pa.string(), StringType()),
    ("service_name", pa.string(), StringType()),
    ("resource_attributes", MAP_ST, None),
    ("resource_dropped_attributes_count", pa.int64(), LongType()),
    ("resource_schema_url", pa.string(), StringType()),
    ("scope_name", pa.string(), StringType()),
    ("scope_version", pa.string(), StringType()),
    ("scope_attributes", MAP_ST, None),
    ("scope_dropped_attributes_count", pa.int64(), LongType()),
    ("scope_schema_url", pa.string(), StringType()),
    ("log_attributes", MAP_ST, None),
]
ARROW_SCHEMA = pa.schema([pa.field(n, t) for n, t, _ in COLS])
fid = [0]


def nf(name, it):
    fid[0] += 1
    return NestedField(fid[0], name, it, required=False)


def build_iceberg_schema():
    fields = []
    for n, _, it in COLS:
        if it is None:
            kid, vid = fid[0] + 100 + len(fields) * 2 + 1, fid[0] + 100 + len(fields) * 2 + 2
            it = MapType(key_id=kid, key_type=StringType(), value_id=vid, value_type=StringType(), value_required=False)
        fields.append(nf(n, it))
    return Schema(*fields)


# ---------------------------------------------------------------- decoding
def av(v):
    """AnyValue as text: strings as they are; integers, booleans and doubles as their plain text; bytes, arrays and
    lists of key-values as compact JSON."""
    k = v.WhichOneof("value")
    if k == "string_value":
        return v.string_value
    if k is None:
        return ""
    if k == "int_value":
        return str(v.int_value)
    if k == "bool_value":
        return "true" if v.bool_value else "false"
    if k == "double_value":
        return repr(v.double_value)
    return json.dumps(json_format.MessageToDict(v), separators=(",", ":"), sort_keys=True)


def kvs(attrs):
    return [(a.key, av(a.value)) for a in attrs]


def us(ns):
    return ns // 1000 if ns else None


def records(path):
    """Yields one (columns dict of lists) per request, plus the number of non-string bodies seen."""
    with open(path, "rb") as f:
        while True:
            h = f.read(4)
            if not h:
                return
            (n,) = struct.unpack(">I", h)
            req = ExportLogsServiceRequest()
            req.ParseFromString(f.read(n))
            yield req


def flatten(req, cols, stats):
    for rl in req.resource_logs:
        rattrs = kvs(rl.resource.attributes)
        svc = next((v for k, v in rattrs if k == "service.name"), None)
        for sl in rl.scope_logs:
            sattrs = kvs(sl.scope.attributes)
            for r in sl.log_records:
                fn = r.time_unix_nano or r.observed_time_unix_nano   # filing time
                cols["ts"].append(us(fn)); cols["ts_ns_rem"].append(fn % 1000 if fn else None)
                cols["time_absent"].append(r.time_unix_nano == 0)
                on = r.observed_time_unix_nano
                cols["observed_ts"].append(us(on)); cols["observed_ts_ns_rem"].append(on % 1000 if on else None)
                cols["severity_number"].append(r.severity_number)
                cols["severity_text"].append(r.severity_text)
                bk = r.body.WhichOneof("value")
                if bk != "string_value":
                    stats["non_string_bodies"] += 1
                cols["body"].append(None if bk is None else av(r.body))
                cols["trace_id"].append(bytes(r.trace_id) or None)
                cols["span_id"].append(bytes(r.span_id) or None)
                cols["flags"].append(r.flags)
                cols["dropped_attributes_count"].append(r.dropped_attributes_count)
                cols["event_name"].append(r.event_name)
                cols["service_name"].append(svc)
                cols["resource_attributes"].append(rattrs)
                cols["resource_dropped_attributes_count"].append(rl.resource.dropped_attributes_count)
                cols["resource_schema_url"].append(rl.schema_url)
                cols["scope_name"].append(sl.scope.name)
                cols["scope_version"].append(sl.scope.version)
                cols["scope_attributes"].append(sattrs)
                cols["scope_dropped_attributes_count"].append(sl.scope.dropped_attributes_count)
                cols["scope_schema_url"].append(sl.schema_url)
                cols["log_attributes"].append(kvs(r.attributes))
                stats["records"] += 1


def to_arrow(cols):
    return pa.table({n: pa.array(cols[n], type=t) for n, t, _ in COLS}, schema=ARROW_SCHEMA)


def new_cols():
    return {n: [] for n, _, _ in COLS}


# ---------------------------------------------------------------- cgroup
def cg(name):
    try:
        return open("/sys/fs/cgroup/" + name).read()
    except OSError:
        return ""


def cpu_s():
    d = dict(l.split() for l in cg("cpu.stat").splitlines())
    return (int(d.get("user_usec", 0)) + int(d.get("system_usec", 0))) / 1e6, int(d.get("user_usec", 0)) / 1e6, int(d.get("system_usec", 0)) / 1e6


# ---------------------------------------------------------------- table
os.makedirs(args.warehouse, exist_ok=True)
os.makedirs(args.out, exist_ok=True)
cat = SqlCatalog("c", uri=f"sqlite:///{args.warehouse}/catalog.db", warehouse=f"file://{args.warehouse}/wh")
cat.create_namespace("logs")
schema = build_iceberg_schema()
if args.config == "headline":
    ts_id = schema.find_field("ts").field_id
    props = {"format-version": "2", "write.parquet.compression-codec": "zstd", "write.target-file-size-bytes": str(512 * 1024 * 1024)}
    if args.level:
        props["write.parquet.compression-level"] = str(args.level)
    spec = PartitionSpec(PartitionField(source_id=ts_id, field_id=1000, transform=DayTransform(), name="ts_day"))
    tbl = cat.create_table("logs.otel_logs", schema, partition_spec=spec, properties=props)
    with tbl.update_sort_order() as so:
        so.asc("ts", IdentityTransform())
    tbl = cat.load_table("logs.otel_logs")
else:
    tbl = cat.create_table("logs.otel_logs", schema, properties={"format-version": "2"})

stats = {"records": 0, "non_string_bodies": 0}
t0 = time.time(); c0 = cpu_s()
t_decode = t_append = 0.0
cols = new_cols(); batches = 0
for req in records(args.logs):
    a = time.time(); flatten(req, cols, stats); t_decode += time.time() - a
    if len(cols["ts"]) >= args.batch:
        a = time.time(); at = to_arrow(cols); t_decode += time.time() - a
        a = time.time(); tbl.append(at); t_append += time.time() - a
        cols = new_cols(); batches += 1
if cols["ts"]:
    a = time.time(); at = to_arrow(cols); t_decode += time.time() - a
    a = time.time(); tbl.append(at); t_append += time.time() - a
    batches += 1
del cols
t1 = time.time(); c1 = cpu_s()
tbl = cat.load_table("logs.otel_logs")
files_before = len(tbl.inspect.files())
phase = {"decode_s": t_decode, "append_s": t_append, "batches": batches, "files_after_append": files_before}


def tree_bytes(root):
    data = meta = 0
    n_data = 0
    for dp, _, fs in os.walk(root):
        for f in fs:
            p = os.path.join(dp, f); s = os.path.getsize(p)
            if f.endswith(".parquet"):
                data += s; n_data += 1
            else:
                meta += s
    return data, meta, n_data


phase["dir_bytes_after_append"] = dict(zip(("data", "metadata_incl_catalog", "data_files"), tree_bytes(args.warehouse)))

# ---------------------------------------------------------------- compaction (headline only)
if args.config == "headline":
    a = time.time(); ca = cpu_s()
    ts_all = tbl.scan(selected_fields=("ts",)).to_arrow().column("ts")
    day_vals = pc.unique(pc.floor_temporal(ts_all, unit="day")).to_pylist()
    del ts_all
    import datetime as dt
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan, IsNull
    for d in sorted(x for x in day_vals if x is not None) + ([None] if any(x is None for x in day_vals) else []):   # None: a record with neither time (their own partition)
        if d is None:
            flt = IsNull("ts")
        else:
            lo = d.replace(tzinfo=dt.timezone.utc) if d.tzinfo is None else d
            flt = And(GreaterThanOrEqual("ts", lo.isoformat()), LessThan("ts", (lo + dt.timedelta(days=1)).isoformat()))
        day = tbl.scan(row_filter=flt).to_arrow()
        day = day.sort_by([("ts", "ascending"), ("ts_ns_rem", "ascending"), ("observed_ts", "ascending"), ("observed_ts_ns_rem", "ascending")])
        day = day.cast(ARROW_SCHEMA)
        tbl.overwrite(day, overwrite_filter=flt)  # dynamic_partition_overwrite refuses day() partitions in 0.12
        del day
        tbl = cat.load_table("logs.otel_logs")
    phase["compact_s"] = time.time() - a
    # snapshots: keep the current one only, then delete every file the current snapshot does not reference
    # (what expire_snapshots and remove_orphan_files do in other engines; PyIceberg 0.12 only drops the snapshot entries)
    cur = tbl.current_snapshot().snapshot_id
    old = [s.snapshot_id for s in tbl.snapshots() if s.snapshot_id != cur] if callable(getattr(tbl, "snapshots", None)) else [s.snapshot_id for s in tbl.metadata.snapshots if s.snapshot_id != cur]
    with tbl.maintenance.expire_snapshots() as ex:
        ex.by_ids(old)
    tbl = cat.load_table("logs.otel_logs")
    phase["snapshots_expired"] = len(old)
    snap = tbl.current_snapshot()
    live = {tbl.io.new_input(snap.manifest_list).location}
    for m in snap.manifests(tbl.io):
        live.add(m.manifest_path)
    live |= {f for f in tbl.inspect.files().column("file_path").to_pylist()}
    live |= {tbl.metadata_location}
    keep_prefix = f"file://{args.warehouse}/"

    def norm(p):
        return p[len("file://"):] if p.startswith("file://") else p
    live_n = {norm(p) for p in live}
    removed = []
    for dp, _, fs in os.walk(args.warehouse + "/wh"):
        for f in fs:
            p = os.path.join(dp, f)
            # older metadata.json files are kept (Iceberg's metadata log); other unreferenced files are removed
            if p not in live_n and not f.endswith(".metadata.json") and ".metadata.json" not in f:
                removed.append((p, os.path.getsize(p))); os.remove(p)
    phase["orphans_removed"] = {"files": len(removed), "bytes": sum(s for _, s in removed)}
    cb = cpu_s()
    phase["compact_cpu_s"] = cb[0] - ca[0]
t2 = time.time(); c2 = cpu_s()
peak = cg("memory.peak").strip()

# ---------------------------------------------------------------- storage
tbl = cat.load_table("logs.otel_logs")
data_b, meta_b, n_files = tree_bytes(args.warehouse)
tbl_dir = args.warehouse + "/wh"
wdata, wmeta, _ = tree_bytes(tbl_dir)
cat_b = os.path.getsize(args.warehouse + "/catalog.db")
rows = tbl.scan(selected_fields=("ts",)).count()
files = sorted(glob.glob(tbl_dir + "/**/*.parquet", recursive=True))
colsz = {}; rgs = 0; per_file = []
for f in files:
    md = pq.ParquetFile(f).metadata
    rgs += md.num_row_groups
    per_file.append({"file": os.path.relpath(f, args.warehouse), "bytes": os.path.getsize(f), "rows": md.num_rows, "row_groups": md.num_row_groups,
                     "codecs": sorted({md.row_group(0).column(i).compression for i in range(md.num_columns)}),
                     "created_by": md.created_by})
    for g in range(md.num_row_groups):
        rg = md.row_group(g)
        for i in range(rg.num_columns):
            c = rg.column(i)
            top = c.path_in_schema.split(".")[0]
            e = colsz.setdefault(top, {"compressed": 0, "uncompressed": 0, "encodings": set()})
            e["compressed"] += c.total_compressed_size; e["uncompressed"] += c.total_uncompressed_size
            e["encodings"] |= set(c.encodings)
for e in colsz.values():
    e["encodings"] = sorted(e["encodings"])
# nothing unreferenced may be left: every data file, manifest and manifest list on disk is reachable from the current snapshot
snap_now = tbl.current_snapshot()
reach = {p[len("file://"):] if p.startswith("file://") else p for p in tbl.inspect.files().column("file_path").to_pylist()}
reach.add(snap_now.manifest_list.replace("file://", ""))
reach |= {m.manifest_path.replace("file://", "") for m in snap_now.manifests(tbl.io)}
on_disk = {p for p in glob.glob(tbl_dir + "/**/*", recursive=True) if os.path.isfile(p) and not p.endswith(".metadata.json")}
orphans = sorted(on_disk - reach)
storage = {
    "unreferenced_files_left": len(orphans), "unreferenced_files_left_list": [os.path.relpath(p, args.warehouse) for p in orphans[:20]],
    "referenced_files_missing_on_disk": len(reach - on_disk),
    "rows": rows, "data_files": len(files), "row_groups": rgs,
    "data_bytes": wdata, "metadata_bytes_in_table_dir": wmeta, "catalog_file_bytes": cat_b,
    "total_bytes_incl_catalog": wdata + wmeta + cat_b,
    "bytes_per_record_data": wdata / rows, "bytes_per_record_total": (wdata + wmeta + cat_b) / rows,
    "metadata_files": {"metadata_json": len(glob.glob(tbl_dir + "/**/metadata/*.metadata.json", recursive=True)),
                       "manifest_lists_and_manifests_avro": len(glob.glob(tbl_dir + "/**/metadata/*.avro", recursive=True))},
    "per_file": per_file,
    "columns": dict(sorted(colsz.items(), key=lambda kv: -kv[1]["compressed"])),
    "column_bytes_sum_compressed": sum(e["compressed"] for e in colsz.values()),
    "sort_order": str(tbl.sort_order()), "partition_spec": str(tbl.spec()), "properties": dict(tbl.properties),
    "metadata_location": os.path.relpath(tbl.metadata_location.replace("file://", ""), args.warehouse),
}

# ---------------------------------------------------------------- read-back check
# Sampled records are decoded again from the protobuf, by a different route (the library's own JSON mapping), and each is
# looked up in the table by its nanosecond timestamp and compared field by field.
def canon_pb(r, rl, sl):
    d = json_format.MessageToDict(r, preserving_proto_field_name=True)
    def txt(v):
        k, x = next(iter(v.items()))
        return x if k == "string_value" else (str(x) if k in ("int_value", "double_value") else json.dumps(x, separators=(",", ":"), sort_keys=True))
    def flat(attrs):
        return sorted((a["key"], txt(a["value"])) for a in attrs)
    body = d.get("body")
    return {
        "time_unix_nano": r.time_unix_nano, "observed_time_unix_nano": r.observed_time_unix_nano,
        "severity_number": r.severity_number, "severity_text": r.severity_text,
        "body": None if body is None else txt(body),
        "trace_id": r.trace_id or None, "span_id": r.span_id or None,
        "flags": r.flags, "dropped_attributes_count": r.dropped_attributes_count,
        "event_name": r.event_name,
        "log_attributes": flat(d.get("attributes", [])),
        "resource_attributes": sorted((a.key, a.value.string_value if a.value.WhichOneof("value") == "string_value" else json.dumps(json_format.MessageToDict(a.value), sort_keys=True, separators=(",", ":"))) for a in rl.resource.attributes),
        "scope_name": sl.scope.name, "scope_version": sl.scope.version,
        "scope_attributes": sorted((a.key, a.value.string_value) for a in sl.scope.attributes),
        "resource_schema_url": rl.schema_url, "scope_schema_url": sl.schema_url,
        "resource_dropped_attributes_count": rl.resource.dropped_attributes_count,
        "scope_dropped_attributes_count": sl.scope.dropped_attributes_count,
    }


def from_table(g):
    """The table row as the same dictionary: both nanosecond values rebuilt from the microsecond column and the remainder."""
    epoch_us = lambda t: (t - dt_epoch) // dt.timedelta(microseconds=1)
    fn = epoch_us(g["ts"]) * 1000 + g["ts_ns_rem"] if g["ts"] is not None else 0
    on = epoch_us(g["observed_ts"]) * 1000 + g["observed_ts_ns_rem"] if g["observed_ts"] is not None else 0
    o = {k: v for k, v in g.items() if k not in ("ts", "ts_ns_rem", "time_absent", "observed_ts", "observed_ts_ns_rem", "service_name")}
    o["time_unix_nano"] = 0 if g["time_absent"] else fn
    o["observed_time_unix_nano"] = on
    for k in ("log_attributes", "resource_attributes", "scope_attributes"):
        o[k] = sorted(g[k] or [])
    return o, fn


import datetime as dt
dt_epoch = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
samples = []; i = 0; svc_expected = []
for req in records(args.logs):
    for rl in req.resource_logs:
        svc = next((a.value.string_value for a in rl.resource.attributes if a.key == "service.name"), None)
        for sl in rl.scope_logs:
            for r in sl.log_records:
                if i % args.sample_every == 0:
                    samples.append((canon_pb(r, rl, sl), svc, r.time_unix_nano or r.observed_time_unix_nano))
                i += 1
want_us = pa.array(sorted({fn // 1000 for _, _, fn in samples}), pa.int64())
got = {}
rdr = tbl.scan().to_arrow_batch_reader()
for batch in rdr:
    us_col = pc.cast(batch.column(batch.schema.get_field_index("ts")), pa.int64())
    hit = batch.filter(pc.is_in(us_col, value_set=want_us))
    for g in pa.Table.from_batches([hit]).to_pylist() if hit.num_rows else []:
        o, fn = from_table(g)
        got.setdefault(fn, []).append((o, g["service_name"]))
bad = 0; first_bad = None
for s_, svc, fn in samples:
    if not any(o == s_ and sv == svc for o, sv in got.get(fn, [])):
        bad += 1
        if first_bad is None:
            first_bad = {"sample": {k: (v if not isinstance(v, bytes) else v.hex()) for k, v in s_.items()}, "candidates": len(got.get(fn, []))}
verify = {"records_decoded": i, "sampled": len(samples), "sample_every": args.sample_every, "mismatches": bad, "first_mismatch": first_bad,
          "table_rows_equal_decoded_records": rows == i,
          "checked": "all 22 fields; time_unix_nano and observed_time_unix_nano rebuilt to the nanosecond from ts, ts_ns_rem, time_absent, observed_ts, observed_ts_ns_rem; service_name equals resource service.name"}

res = {"config": args.config, "records": stats["records"], "non_string_bodies": stats["non_string_bodies"],
       "loader_wall_s": t2 - t0, "loader_cpu_s_total": c2[0] - c0[0], "loader_cpu_s_user": c2[1] - c0[1], "loader_cpu_s_system": c2[2] - c0[2],
       "loader_peak_memory_bytes": int(peak) if peak.isdigit() else None,
       "phase": phase, "storage": storage, "verify": verify,
       "versions": {"python": sys.version.split()[0], "pyarrow": pa.__version__}}
import pyiceberg
res["versions"]["pyiceberg"] = pyiceberg.__version__
json.dump(res, open(args.out + "/load.json", "w"), indent=1, default=str)
open(args.out + "/metadata-location.txt", "w").write(tbl.metadata_location.replace("file://", "") + "\n")
print(json.dumps({k: res[k] for k in ("config", "records", "loader_wall_s", "loader_cpu_s_total", "loader_peak_memory_bytes")}, default=str))
print(json.dumps({k: storage[k] for k in ("rows", "data_files", "row_groups", "data_bytes", "metadata_bytes_in_table_dir", "catalog_file_bytes", "bytes_per_record_data", "bytes_per_record_total")}))
print(json.dumps(verify))
