//! The `profile_samples` table: every column against the samples ingested, the statements a person
//! writes first, what is read and what is not, the hints and the memory limits.

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::StreamExt;
use nwdb_core::{
    BatchLimits, Frame, Link, Origin, ProfileBatchBuilder, ProfileRecord, ProfileRow, frame_id,
    stack_id,
};
use nwdb_sql::{Cancel, ErrorClass, Limits};

use super::reference::cells as cells_of;
use super::values::{self as v, string};
use super::world::*;
use super::{error_of, query, run, run_sql, scalar};
use crate::wire::alloc;
use crate::wire::client::{Client, bind, describe, execute, fields_of, parse, row_of, sync};
use crate::wire::types_rt::array_elements;

/// A frame as a sender gives it.
#[derive(Clone, Default, PartialEq)]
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

pub(super) fn ingest_samples(w: &World) {
    ingest(w, &samples());
}

fn ingest(w: &World, rows: &[Smp]) {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    // Rows of one stack encode its frames once.
    let mut last: Option<(&[Fr], _)> = None;
    for r in rows {
        let resource = v::resource(&[("host", string("a"))], 0);
        let scope = v::scope("lib", "1.2", &[("s.k", v::boolean(true))]);
        let origin = b.intern_origin(&Origin {
            service_name: r.service,
            resource: r.full.then_some(resource.as_slice()),
            scope: r.full.then_some(scope.as_slice()),
            ..Origin::default()
        });
        let stack = match last {
            Some((frames, stack)) if frames == r.stack => stack,
            _ => {
                let frames: Vec<_> = r
                    .stack
                    .iter()
                    .map(|f| {
                        let mut bytes = Vec::new();
                        f.with(|frame| frame.encode(&mut bytes));
                        b.intern_frame(&bytes).expect("a frame").0
                    })
                    .collect();
                b.intern_stack(&frames)
            }
        };
        last = Some((r.stack.as_slice(), stack));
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

#[test]
fn every_column_of_a_sample_is_what_was_ingested_in_the_buffer_and_in_a_part() {
    let w = World::open();
    let rows = samples();
    ingest(&w, &rows);
    let want: Vec<_> = rows.iter().map(row).collect();
    for place in ["the buffer", "a part"] {
        assert_eq!(
            query(&w, "SELECT * FROM profile_samples ORDER BY time_ns"),
            want,
            "in {place}"
        );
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
        for column in ["function", "functions"] {
            let e = error_of(&w, &format!("SELECT {column} FROM profile_samples"));
            assert_eq!(e.class(), ErrorClass::ResourceLimit, "{column}: {e}");
            assert!(e.message().contains("state"), "{column}: {e}");
        }
        // Only the texts asked for are held, and the long one is not among these.
        for column in ["addresses", "lines"] {
            let rows = query(&w, &format!("SELECT {column} FROM profile_samples"));
            assert_eq!(rows.len(), 1, "{column} in {place}");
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

#[test]
fn a_scan_asks_for_the_columns_a_statement_uses() {
    let w = World::open();
    ingest(&w, &samples());
    for (text, want) in [
        ("SELECT count(*) FROM profile_samples", &[][..]),
        ("SELECT function FROM profile_samples", &["function"]),
        (
            "SELECT value FROM profile_samples WHERE cardinality(files) > 0",
            &["value", "files"],
        ),
        (
            "SELECT value FROM profile_samples ORDER BY lines",
            &["value", "lines"],
        ),
        (
            "SELECT f FROM (SELECT unnest(functions) AS f FROM profile_samples) t",
            &["functions"],
        ),
    ] {
        query(&w, text);
        assert_eq!(
            w.stats.requested("profile_samples").unwrap(),
            want,
            "{text}"
        );
    }
}

#[test]
fn a_service_that_is_absent_is_not_a_service_that_is_empty() {
    let w = World::open();
    let one = |time, service| Smp {
        service,
        ..smp(time, 1, vec![named("main", 1, 0x50)])
    };
    ingest(
        &w,
        &[
            one(1, None),
            one(2, Some("")),
            Smp {
                ty: "wall",
                ..one(3, Some("api"))
            },
            Smp {
                ty: "alloc",
                ..one(4, Some("web"))
            },
        ],
    );
    for place in ["the buffer", "a part"] {
        for (filter, want) in [
            ("service_name = ''", &["2"][..]),
            ("service_name IS NULL", &["1"]),
            ("sample_type IN ('cpu', 'wall')", &["1", "2", "3"]),
            ("service_name = 'web' OR sample_type = 'wall'", &["3", "4"]),
        ] {
            let text =
                format!("SELECT time_ns FROM profile_samples WHERE {filter} ORDER BY time_ns");
            let got: Vec<_> = query(&w, &text).into_iter().flatten().flatten().collect();
            assert_eq!(got, want, "{filter} in {place}");
        }
        for (service, want) in [("", "2"), ("web", "4")] {
            let batches = run(60, async {
                let text = "SELECT time_ns FROM profile_samples WHERE service_name = $1";
                let prepared = w.sql.prepare(text, &[]).await.unwrap();
                prepared
                    .execute(&[Some(service.to_string())], Cancel::new())
                    .await
                    .unwrap()
                    .map(Result::unwrap)
                    .collect::<Vec<_>>()
                    .await
            });
            assert_eq!(
                cells_of(&batches),
                cells(&[&[want]]),
                "$1 = {service:?} in {place}"
            );
        }
        w.flush();
    }
}

/// `n` samples of one stack of `depth` frames, their values 1, in a part.
fn repeated(n: i64, depth: usize, name: impl Fn(usize) -> String) -> World {
    let w = World::open();
    let stack: Vec<_> = (0..depth).map(|i| named(&name(i), 1, 0x40)).collect();
    let rows: Vec<_> = (1..=n).map(|t| smp(t, 1, stack.clone())).collect();
    ingest(&w, &rows);
    w.flush();
    w
}

/// Set in the process that measures, so that no other test allocates beside it.
const ALONE: &str = "NWDB_TEST_ALONE";

#[test]
fn a_batch_of_frame_lists_stays_small_through_a_filter() {
    let name = "tables::profiles::a_batch_of_frame_lists_stays_small_through_a_filter";
    if std::env::var_os(ALONE).is_none() {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture"])
            .env(ALONE, "1")
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        let log = String::from_utf8_lossy(&out.stderr);
        eprint!("{log}");
        assert!(
            out.status.success() && text.contains("1 passed"),
            "{text}{log}"
        );
        return;
    }
    let w = repeated(8_192, 1_000, |i| format!("{i:0>40}"));
    let (rows, largest, peak) = run(120, async {
        let text = "SELECT functions FROM profile_samples WHERE sample_type = 'cpu'";
        let prepared = w.sql.prepare(text, &[]).await.unwrap();
        let before = alloc::live();
        alloc::reset_peak();
        let mut stream = prepared.execute(&[], Cancel::new()).await.unwrap();
        let (mut rows, mut largest) = (0, 0);
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            rows += batch.num_rows();
            largest = largest.max(batch.get_array_memory_size());
        }
        (rows, largest, alloc::peak().saturating_sub(before))
    });
    eprintln!("frame lists: largest batch {largest} bytes, peak {peak} bytes");
    assert_eq!(rows, 8_192);
    assert!(largest < 32 << 20, "a batch of {largest} bytes");
    assert!(peak < 160 << 20, "a peak of {peak} bytes");
}

#[test]
fn folding_stacks_to_text_answers() {
    let name = |i: usize| format!("{i:0>40}");
    let w = repeated(8_192, 60, name);
    let folded = (0..60).map(name).collect::<Vec<_>>().join(";");
    let rows = query(
        &w,
        "SELECT array_to_string(functions, ';'), sum(value) FROM profile_samples GROUP BY 1",
    );
    assert_eq!(rows, cells(&[&[folded.as_str(), "8192"]]));
}

#[test]
fn unnest_belongs_in_the_select_list() {
    let w = World::open();
    ingest(&w, &samples());
    let e = error_of(&w, "SELECT f FROM profile_samples, unnest(functions) AS f");
    assert!(e.message().contains("No field named f"), "{e}");
}

#[test]
fn the_frame_lists_travel_as_arrays_over_the_wire() {
    let w = World::open();
    ingest(&w, &[smp(1, 1, vec![named("work", 10, 0x40), marker()])]);
    let text = "SELECT functions, addresses, lines FROM profile_samples";
    run(60, async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let config = nwdb_sql::wire::WireConfig::new(w.sql.clone());
        let server = tokio::spawn(nwdb_sql::wire::serve(
            listener,
            config,
            std::future::pending(),
        ));
        let mut c = Client::connect(addr).await;
        for format in [0, 1] {
            c.send_all(&[
                parse("", text, &[]),
                bind("", "", &[], &[], &[format]),
                describe(b'P', ""),
                execute("", 0),
                sync(),
            ])
            .await;
            let reply = c.until_ready().await;
            assert!(reply.errors().is_empty(), "{:?}", reply.errors());
            let body = |tag| &reply.msgs.iter().find(|m| m.tag == tag).unwrap().body;
            let oids: Vec<u32> = fields_of(body(b'T')).iter().map(|f| f.oid).collect();
            assert_eq!(oids, [1009, 1009, 1016]);
            let row = row_of(body(b'D'));
            for ((cell, oid), (plain, items)) in row.iter().zip(oids).zip([
                ("{work,[truncated]}", ["work", "[truncated]"]),
                ("{0x40,\"\"}", ["0x40", ""]),
                ("{10,0}", ["10", "0"]),
            ]) {
                let cell = cell.as_deref().unwrap();
                if format == 0 {
                    assert_eq!(std::str::from_utf8(cell).unwrap(), plain);
                } else {
                    let want: Vec<_> = items.iter().map(|s| Some(s.to_string())).collect();
                    assert_eq!(array_elements(oid, cell), want);
                }
            }
        }
        server.abort();
    });
}
