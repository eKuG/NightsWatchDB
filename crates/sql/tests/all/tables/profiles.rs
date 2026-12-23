//! The `profile_samples` table: every column against the samples ingested, the statements a person
//! writes first, what is read and what is not, the hints and the memory limits.

use arrow_array::Array;
use arrow_array::cast::AsArray;
use nwdb_core::{
    BatchLimits, Frame, Link, Origin, ProfileBatchBuilder, ProfileRecord, ProfileRow, frame_id,
    stack_id,
};
use nwdb_sql::{ErrorClass, Limits};

use super::values::{self as v, string};
use super::world::*;
use super::{error_of, query, run_sql, scalar};

/// A frame as a sender gives it.
#[derive(Clone, Default)]
struct Fr {
    function: String,
    system: &'static str,
    file: &'static str,
    line: i64,
    mapping: &'static str,
    build: &'static str,
    address: u64,
    kind: &'static str,
    marker: bool,
}

fn named(function: &str, line: i64, address: u64) -> Fr {
    Fr {
        function: function.into(),
        system: "_Z4work",
        file: "src/work.rs",
        line,
        mapping: "/bin/app",
        build: "abc",
        address,
        kind: "native",
        ..Fr::default()
    }
}

/// A frame with nothing but its place in a mapping.
fn place() -> Fr {
    Fr {
        mapping: "/usr/lib/libc.so.6",
        build: "c0de",
        address: 0x1a2b,
        ..Fr::default()
    }
}

/// A kernel frame: no mapping, an address above the largest signed 64-bit integer.
fn kernel() -> Fr {
    Fr {
        address: 0xffff_ffff_8100_0000,
        kind: "kernel",
        ..Fr::default()
    }
}

/// The frame that stands for those cut from a stack that was too deep.
fn marker() -> Fr {
    Fr {
        function: "[truncated]".into(),
        marker: true,
        ..Fr::default()
    }
}

impl Fr {
    fn label(&self) -> String {
        if !self.function.is_empty() {
            self.function.clone()
        } else if !self.mapping.is_empty() {
            let base = self.mapping.rsplit('/').next().unwrap();
            format!("{base}+0x{:x}", self.address)
        } else {
            format!("[{}]", self.kind)
        }
    }

    fn with<T>(&self, f: impl FnOnce(&Frame<'_>) -> T) -> T {
        if self.marker {
            return f(&Frame::truncated());
        }
        let attrs = |key: &str, value: &str| match value {
            "" => Vec::new(),
            value => v::attrs(&[(key, string(value))]),
        };
        let mapping_attrs = attrs("process.executable.build_id.gnu", self.build);
        let location_attrs = attrs("profile.frame.type", self.kind);
        f(&Frame {
            function_name: &self.function,
            system_name: self.system,
            file_name: self.file,
            line: self.line,
            mapping_file_name: self.mapping,
            mapping_attrs: &mapping_attrs,
            address: self.address,
            location_attrs: &location_attrs,
            ..Frame::default()
        })
    }
}

#[derive(Clone)]
struct Smp {
    service: Option<&'static str>,
    ty: &'static str,
    unit: &'static str,
    time: i64,
    value: i64,
    values: Vec<i64>,
    timestamps: Vec<i64>,
    /// 0 for none, and so for the trace and the span.
    profile: u8,
    trace: u8,
    span: u8,
    /// Whether it has a resource, a scope and attributes.
    full: bool,
    stack: Vec<Fr>,
}

fn smp(time: i64, value: i64, stack: Vec<Fr>) -> Smp {
    Smp {
        service: Some("api"),
        ty: "cpu",
        unit: "nanoseconds",
        time,
        value,
        values: vec![value],
        timestamps: Vec::new(),
        profile: 0,
        trace: 0,
        span: 0,
        full: false,
        stack,
    }
}

fn samples() -> Vec<Smp> {
    let linked = Smp {
        profile: 1,
        trace: 2,
        span: 3,
        full: true,
        ..smp(1_000, 7, vec![named("work", 10, 0x40), place(), kernel()])
    };
    let bare = Smp {
        service: None,
        values: vec![2, 3],
        timestamps: vec![1_500, 1_600],
        ..smp(2_000, 5, Vec::new())
    };
    let cut = Smp {
        service: Some("web"),
        ty: "inuse_space",
        unit: "bytes",
        ..smp(
            3_000,
            100,
            vec![
                named("work", 10, 0x40),
                named("work", 11, 0x44),
                named("main", 1, 0x50),
                marker(),
            ],
        )
    };
    let other = Smp {
        service: Some("web"),
        ..smp(4_000, 20, vec![named("main", 1, 0x50)])
    };
    vec![linked, bare, cut, other]
}

fn ingest(w: &World, rows: &[Smp]) {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    for r in rows {
        let resource = v::resource(&[("host", string("a"))], 0);
        let scope = v::scope("lib", "1.2", &[("s.k", v::boolean(true))]);
        let origin = b.intern_origin(&Origin {
            service_name: r.service,
            resource: r.full.then_some(resource.as_slice()),
            scope: r.full.then_some(scope.as_slice()),
            ..Origin::default()
        });
        let frames: Vec<_> = r
            .stack
            .iter()
            .map(|f| {
                let mut bytes = Vec::new();
                f.with(|frame| frame.encode(&mut bytes));
                b.intern_frame(&bytes).expect("a frame").0
            })
            .collect();
        let stack = b.intern_stack(&frames);
        let attrs_of = |key| match r.full {
            true => v::attrs(&[(key, string("x"))]),
            false => Vec::new(),
        };
        let profile_attrs = attrs_of("p.k");
        let mut record = Vec::new();
        ProfileRecord {
            profile_id: (r.profile > 0).then_some([r.profile; 16]),
            profile_start_ns: r.time - 100,
            duration_ns: 100,
            sample_type: r.ty,
            sample_unit: r.unit,
            period_type: "cpu",
            period_unit: "nanoseconds",
            period: 10,
            attrs: &profile_attrs,
            dropped_attributes_count: 0,
        }
        .encode(&mut record);
        let profile = b.intern_profile(&record).expect("a record");
        let attrs = b.intern_attrs(&attrs_of("a.k"));
        let link = b.intern_link(Link {
            trace_id: (r.trace > 0).then_some(nwdb_core::TraceId([r.trace; 16])),
            span_id: (r.span > 0).then_some(nwdb_core::SpanId([r.span; 8])),
        });
        b.append(&ProfileRow {
            origin,
            profile,
            attrs,
            link,
            stack,
            time_ns: r.time,
            value: r.value,
            values: &r.values,
            timestamps: &r.timestamps,
        });
    }
    ingest_profiles(&w.engine, b.finish());
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A time under one second, as the cells show it.
fn stamp(ns: i64) -> String {
    format!("1970-01-01 00:00:00.{ns:09}+00:00")
}

fn list<T>(items: &[T], f: impl Fn(&T) -> String) -> String {
    format!("[{}]", items.iter().map(f).collect::<Vec<_>>().join(", "))
}

/// The row the table shows for a sample, column by column.
fn row(r: &Smp) -> Vec<Option<String>> {
    let text = |s: &str| Some(s.to_string());
    let frames = |f: &dyn Fn(&Fr) -> String| Some(list(&r.stack, f));
    let ids: Vec<[u8; 16]> = r.stack.iter().map(|f| f.with(frame_id)).collect();
    let id = |n: u8, len: usize| (n > 0).then(|| hex(&vec![n; len]));
    let json = |full: &str| text(if r.full { full } else { "{}" });
    let prefixed = |kind: &str, s: &str| match s {
        "" => String::new(),
        s => format!("{kind}{s}"),
    };
    vec![
        Some(stamp(r.time)),
        Some(r.time.to_string()),
        Some(r.value.to_string()),
        text(if r.ty == "cpu" { "additive" } else { "unknown" }),
        text(r.ty),
        text(r.unit),
        text("cpu"),
        text("nanoseconds"),
        text("10"),
        id(r.profile, 16),
        Some(stamp(r.time - 100)),
        text("100"),
        r.service.map(String::from),
        r.full.then(|| r#"{"host":"a"}"#.into()),
        r.full.then(|| r#"{"s.k":true}"#.into()),
        json(r#"{"a.k":"x"}"#),
        json(r#"{"p.k":"x"}"#),
        id(r.trace, 16),
        id(r.span, 8),
        Some(hex(&stack_id(&ids))),
        Some(list(&r.timestamps, i64::to_string)),
        Some(list(&r.values, i64::to_string)),
        r.stack.first().map(Fr::label),
        frames(&Fr::label),
        frames(&|f| f.system.into()),
        frames(&|f| f.file.into()),
        frames(&|f| f.line.to_string()),
        // The marker has no address.
        frames(&|f| match f.marker {
            true => String::new(),
            false => format!("0x{:x}", f.address),
        }),
        frames(&|f| f.mapping.into()),
        frames(&|f| prefixed("gnu:", f.build)),
        frames(&|f| f.kind.into()),
    ]
}

/// Every row in time order; an absent address may be shown as `0x0`.
fn all_rows(w: &World) -> Vec<Vec<Option<String>>> {
    let mut rows = query(w, "SELECT * FROM profile_samples ORDER BY time_ns");
    for r in &mut rows {
        r[27] = r[27].take().map(|a| a.replace(", 0x0]", ", ]"));
    }
    rows
}

#[test]
fn every_column_of_a_sample_is_what_was_ingested_in_the_buffer_and_in_a_part() {
    let w = World::open();
    let rows = samples();
    ingest(&w, &rows);
    let want: Vec<_> = rows.iter().map(row).collect();
    for place in ["the buffer", "a part"] {
        assert_eq!(all_rows(&w), want, "in {place}");
        assert_eq!(
            query(
                &w,
                "SELECT functions[1], addresses[3] FROM profile_samples WHERE time_ns = 1000"
            ),
            [[
                Some("work".to_string()),
                Some("0xffffffff81000000".to_string())
            ]]
        );
        // The frame lists of a row are parallel.
        for batch in run_sql(&w, "SELECT * FROM profile_samples").unwrap() {
            let lengths: Vec<_> = [
                "functions",
                "system_names",
                "files",
                "lines",
                "addresses",
                "mapping_files",
                "build_ids",
                "frame_types",
            ]
            .iter()
            .map(|name| {
                let list = batch.column_by_name(name).unwrap().as_list::<i32>();
                assert_eq!(list.null_count(), 0, "{name}");
                list.offsets().lengths().collect::<Vec<_>>()
            })
            .collect();
            assert!(lengths.windows(2).all(|w| w[0] == w[1]), "{lengths:?}");
        }
        assert_eq!(
            scalar(
                &w,
                "SELECT count(*) FROM profile_samples WHERE function IS DISTINCT FROM functions[1]"
            )
            .as_deref(),
            Some("0")
        );
        w.flush();
    }
}

fn cells(rows: &[&[&str]]) -> Vec<Vec<Option<String>>> {
    rows.iter()
        .map(|r| r.iter().map(|c| Some((*c).to_string())).collect())
        .collect()
}

/// The samples once in a part and once more, 10,000 ns later, in the buffer.
fn both(w: &World) -> Vec<Smp> {
    let mut rows = samples();
    ingest(w, &rows);
    w.flush();
    let later: Vec<_> = rows
        .iter()
        .map(|r| Smp {
            time: r.time + 10_000,
            ..r.clone()
        })
        .collect();
    ingest(w, &later);
    rows.extend(later);
    rows
}

#[test]
fn sums_and_time_ranges_agree_with_the_samples() {
    let w = World::open();
    let rows = both(&w);
    let mut sums = std::collections::BTreeMap::new();
    for r in &rows {
        *sums.entry((r.ty, r.service.unwrap_or("-"))).or_insert(0) += r.value;
    }
    let want: Vec<Vec<Option<String>>> = sums
        .iter()
        .map(|((ty, service), sum)| {
            vec![
                Some(ty.to_string()),
                Some(service.to_string()),
                Some(sum.to_string()),
            ]
        })
        .collect();
    assert_eq!(
        query(
            &w,
            "SELECT sample_type, coalesce(service_name, '-'), sum(value) FROM profile_samples \
             GROUP BY 1, 2 ORDER BY 1, 2"
        ),
        want
    );
    for (filter, keep) in [
        (
            "time_ns >= 2000 AND time_ns <= 11000",
            (|t| (2_000..=11_000).contains(&t)) as fn(i64) -> bool,
        ),
        ("time_ns > 2000 AND time_ns < 11000", |t| {
            t > 2_000 && t < 11_000
        }),
        ("time_ns BETWEEN 4000 AND 11000", |t| {
            (4_000..=11_000).contains(&t)
        }),
        ("time = '1970-01-01T00:00:00.000012Z'", |t| t == 12_000),
    ] {
        let want: Vec<Vec<Option<String>>> = rows
            .iter()
            .filter(|r| keep(r.time))
            .map(|r| vec![Some(r.time.to_string())])
            .collect();
        assert_eq!(
            query(
                &w,
                &format!("SELECT time_ns FROM profile_samples WHERE {filter} ORDER BY 1")
            ),
            want,
            "{filter}"
        );
    }
}

#[test]
fn the_first_statements_a_person_writes_answer() {
    let w = World::open();
    let rows = samples();
    ingest_spans(
        &w.engine,
        &[Sp::new(
            u128::from_be_bytes([2; 16]),
            u64::from_be_bytes([3; 8]),
            900,
        )],
    );
    ingest(&w, &rows);
    w.flush();
    // Self value by function.
    assert_eq!(
        query(
            &w,
            "SELECT function, sum(value) AS self FROM profile_samples \
             WHERE sample_type = 'cpu' AND function IS NOT NULL GROUP BY function ORDER BY self DESC"
        ),
        cells(&[&["main", "20"], &["work", "7"]])
    );
    // The samples of one span.
    assert_eq!(
        query(
            &w,
            "SELECT s.name, p.function, p.value FROM profile_samples p \
             JOIN spans s ON p.trace_id = s.trace_id AND p.span_id = s.span_id"
        ),
        cells(&[&["op-217020518514230019", "work", "7"]])
    );
    // Totals by function, once for each frame.
    assert_eq!(
        query(
            &w,
            "SELECT f, sum(value) FROM (SELECT unnest(functions) AS f, value FROM profile_samples \
             WHERE sample_type = 'cpu') t GROUP BY f ORDER BY f"
        ),
        cells(&[
            &["[kernel]", "7"],
            &["libc.so.6+0x1a2b", "7"],
            &["main", "20"],
            &["work", "7"],
        ])
    );
    assert_eq!(
        query(
            &w,
            "SELECT values, timestamps FROM profile_samples WHERE time_ns = 2000"
        ),
        cells(&[&["[2, 3]", "[1500, 1600]"]])
    );
}

/// A sample whose only frame has a name of 100,000 bytes.
fn long_name(time: i64) -> Smp {
    smp(time, 1, vec![named(&"f".repeat(100_000), 1, 0x40)])
}

#[test]
fn a_statement_without_frame_columns_reads_no_frames() {
    // Holding the one frame takes more than the scan may hold, so a statement that reads it fails.
    let w = World::open_with(Limits {
        scan_state_bytes: 50_000,
        ..Limits::default()
    });
    ingest(&w, &[long_name(1_000)]);
    for place in ["the buffer", "a part"] {
        for text in [
            "SELECT count(*) FROM profile_samples",
            "SELECT sum(value) FROM profile_samples GROUP BY sample_type, date_trunc('second', time)",
            "SELECT * FROM (SELECT value, stack_id FROM profile_samples \
             WHERE service_name = 'api' AND sample_type = 'cpu' AND time_ns > 0) t",
        ] {
            assert_eq!(query(&w, text).len(), 1, "{text} in {place}");
            let asked = w.stats.requested("profile_samples").unwrap();
            assert!(
                !asked.iter().any(|c| c == "function" || c == "functions"),
                "{text}: {asked:?}"
            );
        }
        for column in ["function", "functions", "addresses", "lines"] {
            let e = error_of(&w, &format!("SELECT {column} FROM profile_samples"));
            assert_eq!(e.class(), ErrorClass::ResourceLimit, "{column}: {e}");
            assert!(e.message().contains("state"), "{column}: {e}");
        }
        w.flush();
    }
}

#[test]
fn a_sort_over_the_memory_of_a_statement_says_what_to_do() {
    let w = World::open_with(Limits {
        memory_bytes: 2 << 20,
        ..Limits::default()
    });
    let rows: Vec<_> = (1..=100).map(long_name).collect();
    ingest(&w, &rows);
    w.flush();
    let e = error_of(
        &w,
        "SELECT functions FROM profile_samples ORDER BY time_ns DESC",
    );
    assert_eq!(e.class(), ErrorClass::ResourceLimit, "{e}");
    assert!(
        e.message()
            .ends_with(" allows: add a LIMIT or a WHERE, or select fewer columns"),
        "{e}"
    );
    assert_eq!(
        query(
            &w,
            "SELECT time_ns FROM profile_samples ORDER BY time_ns DESC LIMIT 1"
        ),
        cells(&[&["100"]])
    );
}

#[test]
fn hints_reach_the_scan_and_keep_every_match() {
    let w = World::open();
    both(&w);
    // The statement, its answer and the rows the engine handed to SQL for it.
    for (filter, matches, read) in [
        ("service_name = 'web'", 4, 4),
        ("sample_type = 'cpu'", 6, 6),
        ("service_name = 'web' AND sample_type = 'cpu'", 2, 2),
        ("time_ns >= 3000 AND time_ns <= 11000", 3, 3),
        ("service_name = 'nobody'", 0, 0),
        // No hint: every row is read and SQL picks.
        ("service_name = 'web' OR value = 7", 6, 8),
        ("service_name IS NULL", 2, 8),
    ] {
        let before = w.stats.counts().rows;
        assert_eq!(
            scalar(
                &w,
                &format!("SELECT count(*) FROM profile_samples WHERE {filter}")
            ),
            Some(matches.to_string()),
            "{filter}"
        );
        assert_eq!(w.stats.counts().rows - before, read, "{filter}");
    }
    assert_eq!(
        scalar(
            &w,
            "SELECT count(*) FROM profile_samples WHERE service_name = 'web' AND service_name = 'api'"
        )
        .as_deref(),
        Some("0")
    );
}
