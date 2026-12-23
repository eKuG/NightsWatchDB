//! A manifest of a format this build does not read is refused by its version,
//! whatever else is new in it: the point of the version is that a newer file
//! is refused as such and never misread or reported as damage.

use nwdb_manifest::ManifestState;

fn file(json: &str) -> Vec<u8> {
    format!("{json}\ncrc32c:{:08x}\n", crc32c::crc32c(json.as_bytes())).into_bytes()
}

fn json(format_version: u32, kind: &str) -> String {
    format!(
        concat!(
            r#"{{"format_version":{},"version":1,"next_part_id":3,"wal_flushed_lsn":5,"#,
            r#""parts":[{{"part_id":2,"level":0,"window_start_ns":0,"window_ns":900000000000,"#,
            r#""rows":2,"traces":1,"min_start_ns":1,"max_end_ns":2,"files":{{"x":20}},"#,
            r#""created_unix_ms":1700000000000,"format_version":1,"#,
            r#""payload":{{"pieces":0,"logical_bytes":0,"unique_bytes":0,"stored_bytes":0}},"#,
            r#""kind":"{}"}}],"created_unix_ms":1700000000123}}"#,
        ),
        format_version, kind
    )
}

#[test]
fn a_newer_manifest_with_a_kind_this_build_does_not_know_is_refused_by_its_version() {
    for (version, kind) in [(7, "metrics"), (7, "profiles"), (9, "scores")] {
        let err = ManifestState::decode("m", &file(&json(version, kind))).expect_err("refused");
        let msg = err.to_string();
        assert!(
            msg.contains(&format!("unsupported format_version {version}")),
            "version {version} with kind {kind}: {msg}"
        );
    }
}

#[test]
fn a_version_refuses_the_kinds_it_could_not_have_written() {
    for (version, kind) in [
        (1, "annotations"),
        (1, "logs"),
        (2, "logs"),
        (3, "metrics"),
        (4, "profiles"),
        (5, "profiles"),
    ] {
        let err = ManifestState::decode("m", &file(&json(version, kind))).expect_err("refused");
        let msg = err.to_string();
        assert!(
            matches!(err, nwdb_core::Error::Corrupt(_))
                && msg.contains("is not part of format version"),
            "format {version} listing {kind}: {msg}"
        );
    }
    for (version, kind) in [
        (1, "spans"),
        (2, "annotations"),
        (3, "logs"),
        (4, "metrics"),
        (6, "profiles"),
        (6, "metrics"),
    ] {
        ManifestState::decode("m", &file(&json(version, kind))).expect("accepted");
    }
}
