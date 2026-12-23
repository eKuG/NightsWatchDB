//! The two requests captured from a real sender, against the facts their
//! README lists.

mod profiles_common;

use profiles_common::*;
use std::collections::BTreeMap;

const CPU: &[u8] = include_bytes!("fixtures/profiles/collector-0.166.0-pprof-cpu.bin");
const HEAP: &[u8] = include_bytes!("fixtures/profiles/collector-0.166.0-pprof-heap.bin");

/// The rows of each sample type and unit.
fn by_type(rows: &[Row]) -> BTreeMap<(String, String), Vec<&Row>> {
    let mut out = BTreeMap::new();
    for row in rows {
        let r = row.record();
        out.entry((r.sample_type.to_string(), r.sample_unit.to_string()))
            .or_insert_with(Vec::new)
            .push(row);
    }
    out
}

fn types(rows: &[Row]) -> Vec<String> {
    by_type(rows)
        .keys()
        .map(|(t, u)| format!("{t}/{u}"))
        .collect()
}

fn deepest(rows: &[Row]) -> usize {
    rows.iter().map(|r| r.frames.len()).max().unwrap()
}

#[test]
fn the_heap_request_decodes_whole() {
    let (rows, stats) = decode(HEAP);
    assert_eq!(stats.rejected, 0, "{:?}", stats.rejected_reason);
    assert_eq!((stats.profiles, stats.rows), (4, 376));
    assert_eq!(
        types(&rows),
        [
            "alloc_objects/count",
            "alloc_space/bytes",
            "inuse_objects/count",
            "inuse_space/bytes"
        ]
    );
    assert!(by_type(&rows).values().all(|r| r.len() == 94));
    assert_eq!(deepest(&rows), 79);
    for row in &rows {
        let record = row.record();
        assert_eq!((record.period_type, record.period_unit), ("space", "bytes"));
        assert_eq!(record.period, 524_288);
        // A snapshot: the scrape time and no duration.
        assert_eq!(record.duration_ns, 0);
        assert_eq!(row.time_ns, record.profile_start_ns);
        assert_eq!(record.profile_id, None);
        // Cumulative values are stored as sent.
        assert_eq!(row.values, [row.value]);
        assert!(row.value >= 0 && row.timestamps.is_empty());
        assert_eq!(row.link, None);
        // The empty resource: no service name, as for the other signals.
        assert_eq!(row.service, None);
        assert_eq!(attributes(&row.attrs)[0].key, "bytes");
        for f in row.frames() {
            assert_eq!(f.mapping_file_name, "/otelcol-contrib");
            assert!(f.address_is_normalised);
            assert!(!f.function_name.is_empty());
            assert!(
                nwdb_core::build_id(f.mapping_attrs)
                    .unwrap()
                    .starts_with("gnu:")
            );
        }
    }
    assert_eq!(stats.cut_stacks + stats.cut_names + stats.dropped_units, 0);
}

#[test]
fn the_cpu_request_decodes_whole() {
    let (rows, stats) = decode(CPU);
    assert_eq!(stats.rejected, 0, "{:?}", stats.rejected_reason);
    assert_eq!((stats.profiles, stats.rows), (2, 4));
    assert_eq!(types(&rows), ["cpu/nanoseconds", "samples/count"]);
    assert_eq!(deepest(&rows), 16);
    for row in &rows {
        let record = row.record();
        assert_eq!(record.duration_ns, 10_002_597_254);
        assert_eq!(row.time_ns, record.profile_start_ns + record.duration_ns);
        assert_eq!(record.period, 10_000_000);
        assert!(row.attrs.is_empty());
        let keys: Vec<String> = attributes(record.attrs)
            .into_iter()
            .map(|a| a.key)
            .collect();
        assert_eq!(
            keys,
            [
                "pprof.profile.drop_frames",
                "pprof.profile.keep_frames",
                "pprof.profile.doc_url"
            ]
        );
    }
}
