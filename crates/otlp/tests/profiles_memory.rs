//! The heap a profiles request needs to decode, counted with a global
//! allocator (the heap alive at the peak above what was alive before decoding,
//! the batches included). It must stay within `PROFILE_DECODE_FACTOR` times the
//! request plus `PROFILE_DECODE_FIXED` for any request: the honest ones, which
//! must be stored whole, and the shapes in which a few bytes name many.
//!
//! The shapes run small here; `the_full_sizes` runs them at 64 MiB and is
//! ignored by default. One test, because the allocator counts the process.

mod profiles_common;

use nwdb_core::BatchLimits;
use nwdb_otlp::{DecodeStats, PROFILE_DECODE_FACTOR, PROFILE_DECODE_FIXED, ProfileDecoder};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use nwdb_testkit::proto::{ld, varint};
use profiles_common::*;

#[global_allocator]
static ALLOC: Counting = Counting;

fn vf(field: u32, v: u64) -> Vec<u8> {
    [varint(u64::from(field) << 3), varint(v)].concat()
}

/// A request written by hand, so that it can be large without a large tree of
/// structs: the dictionary tables, and one resource for each list of profiles.
struct Raw {
    tables: Vec<u8>,
    strings: u64,
}

impl Raw {
    /// The zero string, then `cpu` and `nanoseconds` as 1 and 2.
    fn new() -> Self {
        let mut raw = Self {
            tables: Vec::new(),
            strings: 0,
        };
        for s in ["", "cpu", "nanoseconds"] {
            raw.string(s.as_bytes());
        }
        raw
    }

    fn string(&mut self, s: &[u8]) -> u64 {
        self.tables.extend(ld(5, s));
        self.strings += 1;
        self.strings - 1
    }

    fn entry(&mut self, table: u32, body: &[u8]) {
        self.tables.extend(ld(table, body));
    }

    fn request(&self, resources: &[Vec<u8>]) -> Vec<u8> {
        let mut out: Vec<u8> = resources.iter().flat_map(|r| ld(1, r)).collect();
        out.extend(ld(2, &self.tables));
        out
    }
}

/// `cpu` in `nanoseconds` at a fixed time, with these samples.
fn profile(samples: &[u8]) -> Vec<u8> {
    let kind = [vf(1, 1), vf(2, 2)].concat();
    let mut out = ld(1, &kind);
    out.push(3 << 3 | 1);
    out.extend(T0.to_le_bytes());
    out.extend_from_slice(samples);
    out
}

fn resource(profiles: &[Vec<u8>]) -> Vec<u8> {
    let scope: Vec<u8> = profiles.iter().flat_map(|p| ld(2, p)).collect();
    ld(2, &scope)
}

/// Samples until `bytes` of them are written; `f` makes the fields of one.
fn samples(bytes: usize, mut f: impl FnMut(usize) -> Vec<u8>) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes + 64);
    let mut i = 0;
    while out.len() < bytes {
        out.extend(ld(2, &f(i)));
        i += 1;
    }
    out
}

/// A sample on stack `stack` with one value.
fn on(stack: u64) -> Vec<u8> {
    [vf(1, stack), ld(4, &[1])].concat()
}

/// Stack entry 0 is empty; location 0 too.
fn with_stacks(raw: &mut Raw, stacks: usize, depth: usize) {
    raw.entry(3, &[]);
    raw.entry(2, &[]);
    for i in 0..depth {
        let name = raw.string(format!("function_{i}").as_bytes());
        raw.entry(3, &vf(1, name));
        raw.entry(2, &ld(3, &vf(1, i as u64 + 1)));
    }
    raw.entry(7, &[]);
    for s in 0..stacks {
        let run: Vec<u8> = (0..depth)
            .flat_map(|i| varint(((i + s) % depth) as u64 + 1))
            .collect();
        raw.entry(7, &ld(1, &run));
    }
}

/// An attribute entry with key `key` and a string value.
fn attribute(key: u64, value: &[u8]) -> Vec<u8> {
    [vf(1, key), ld(2, &ld(1, value))].concat()
}

fn deep_stack(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    with_stacks(&mut raw, 1, 1024);
    raw.request(&[resource(&[profile(&samples(bytes, |_| on(1)))])])
}

fn one_big_attribute(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    with_stacks(&mut raw, 1, 1);
    let key = raw.string(b"k");
    raw.entry(6, &[]);
    raw.entry(6, &attribute(key, &vec![b'x'; 60 * 1024]));
    let s = samples(bytes, |_| [on(1), vf(2, 1)].concat());
    raw.request(&[resource(&[profile(&s)])])
}

/// Distinct locations that all name one function of 4 KiB, each sampled once.
fn one_name_many_places(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    raw.entry(2, &[]);
    raw.entry(3, &[]);
    raw.entry(7, &[]);
    let name = raw.string(&[b'n'; 4096]);
    raw.entry(3, &vf(1, name));
    let n = bytes / 24;
    for i in 1..=n as u64 {
        raw.entry(2, &[vf(2, i), ld(3, &vf(1, 1))].concat());
        raw.entry(7, &ld(1, &varint(i)));
    }
    let s = samples(bytes / 2, |i| on((i % n) as u64 + 1));
    raw.request(&[resource(&[profile(&s)])])
}

fn empty_entries(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    for _ in 0..bytes / 2 {
        raw.tables.extend([2 << 3 | 2, 0]);
    }
    raw.request(&[resource(&[profile(&samples(16, |_| ld(4, &[1])))])])
}

/// Every sample has an attribute set of its own, each with a long value that
/// the sets share.
fn distinct_sets(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    with_stacks(&mut raw, 1, 1);
    let key = raw.string(b"k");
    raw.entry(6, &[]);
    raw.entry(6, &attribute(key, &vec![b'x'; 8 * 1024]));
    for i in 0..2000u32 {
        raw.entry(6, &attribute(key, &i.to_le_bytes()));
    }
    let s = samples(bytes, |i| {
        let indices = [
            varint(1),
            varint(2 + (i % 2000) as u64),
            varint(2 + (i / 2000) as u64),
        ]
        .concat();
        [on(1), ld(2, &indices)].concat()
    });
    raw.request(&[resource(&[profile(&s)])])
}

/// Attributes whose key is one string of 60 KiB.
fn one_long_key(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    with_stacks(&mut raw, 1, 1);
    let key = raw.string(&vec![b'k'; 60 * 1024]);
    let n = bytes / 24;
    for i in 0..n as u32 {
        raw.entry(6, &attribute(key, &i.to_le_bytes()));
    }
    let s = samples(bytes / 2, |i| [on(1), vf(2, (i % n) as u64)].concat());
    raw.request(&[resource(&[profile(&s)])])
}

/// Stacks cycled so that every batch stores all of them again.
fn many_deep_stacks(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    with_stacks(&mut raw, 1000, 1000);
    let s = samples(bytes, |i| on((i % 1000) as u64 + 1));
    raw.request(&[resource(&[profile(&s)])])
}

/// Many values of one byte in one sample.
fn long_lists(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    with_stacks(&mut raw, 1, 1);
    let list = [vf(1, 1), ld(4, &vec![1; bytes])].concat();
    raw.request(&[resource(&[profile(&ld(2, &list))])])
}

/// The smallest rows: a sample of one value and nothing else.
fn tiny_samples(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    with_stacks(&mut raw, 1, 1);
    let s = samples(bytes, |_| ld(4, &[1]));
    raw.request(&[resource(&[profile(&s)])])
}

/// A profile of one sample each, every second one refused.
fn many_profiles(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    with_stacks(&mut raw, 1, 1);
    let profiles: Vec<Vec<u8>> = (0..bytes / 30)
        .map(|i| profile(&ld(2, &on(if i % 2 == 0 { 1 } else { 99 }))))
        .collect();
    raw.request(&[resource(&profiles)])
}

/// Resources of a few bytes that each name a string of 60 KiB.
fn many_referring_resources(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    with_stacks(&mut raw, 1, 1);
    let key = raw.string(&vec![b'k'; 60 * 1024]);
    let resources: Vec<Vec<u8>> = (0..bytes / 40)
        .map(|_| {
            let mut r = ld(1, &ld(1, &vf(3, key)));
            r.extend(resource(&[profile(&ld(2, &on(1)))]));
            r
        })
        .collect();
    raw.request(&resources)
}

/// A location of very many lines, and a stack of it many times over.
fn very_deep(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    raw.entry(3, &[]);
    raw.entry(2, &[]);
    raw.entry(2, &ld(3, &[]).repeat(bytes / 4));
    raw.entry(7, &[]);
    raw.entry(7, &ld(1, &vec![1; bytes / 2]));
    raw.request(&[resource(&[profile(&ld(2, &on(1)))])])
}

/// An honest request: `n` samples on a few hundred stacks of 30 frames, with
/// `shape` choosing what each carries.
fn honest(n: usize, shape: fn(usize) -> (Vec<i64>, Vec<u64>)) -> Vec<u8> {
    let mut r = Req::new();
    let functions: Vec<i32> = (0..400)
        .map(|i| r.named_location(&[&format!("github.com/example/service/pkg.Function{i}")]))
        .collect();
    let stacks: Vec<i32> = (0..300)
        .map(|s| r.stack_of((0..30).map(|d| functions[(s * 7 + d) % 400]).collect()))
        .collect();
    let thread = r.attr("thread.name", str_val("worker"));
    let samples = (0..n)
        .map(|i| {
            let (values, timestamps) = shape(i);
            let mut s = sample(stacks[(i * 31) % 300], 0);
            s.values = values;
            s.timestamps_unix_nano = timestamps;
            s.attribute_indices = vec![thread];
            s
        })
        .collect();
    r.add_cpu(samples);
    r.encode()
}

/// Decodes and checks the bound. Returns the peak per byte of request.
fn measure(name: &str, request: &[u8]) -> (DecodeStats, f64) {
    let decoder = ProfileDecoder::new(BatchLimits::DEFAULT);
    let before = live();
    reset_peak();
    let (batches, stats) = decoder.decode_with_stats(request).unwrap();
    let held = (peak() - before) as usize;
    drop(batches);
    let bound = PROFILE_DECODE_FACTOR * request.len() + PROFILE_DECODE_FIXED;
    let per_byte = held as f64 / request.len() as f64;
    println!(
        "{name}: request {} peak {held} ({per_byte:.1} per byte, {:.2} of the bound), \
         rows {} rejected {}",
        request.len(),
        held as f64 / bound as f64,
        stats.rows,
        stats.rejected
    );
    assert!(held <= bound, "{name}: {held} is over the bound {bound}");
    (stats, per_byte)
}

type Shape = (&'static str, fn(usize) -> Vec<u8>, bool);

/// The hostile shapes, and whether the ceiling must refuse something once the
/// request is large enough for the fixed allowance not to cover it.
const HOSTILE: &[Shape] = &[
    ("samples on one deep stack", deep_stack, true),
    ("one big attribute", one_big_attribute, false),
    ("one name, many places", one_name_many_places, true),
    ("empty table entries", empty_entries, false),
    ("distinct attribute sets", distinct_sets, true),
    ("one long key", one_long_key, true),
    ("deep stacks again in every batch", many_deep_stacks, true),
    ("long value lists", long_lists, true),
    ("tiny samples", tiny_samples, true),
    ("many profiles", many_profiles, false),
    ("many referring resources", many_referring_resources, true),
    ("very deep", very_deep, false),
];

fn hostile(bytes: usize, large: bool) {
    for &(name, shape, over) in HOSTILE {
        let request = shape(bytes);
        let (stats, _) = measure(name, &request);
        let refused = stats
            .rejected_reason
            .as_deref()
            .is_some_and(|r| r.contains("more than its size allows"));
        if large {
            assert_eq!(refused, over, "{name}: {:?}", stats.rejected_reason);
        }
    }
}

#[test]
fn decoding_profiles_stays_within_its_heap_bound() {
    // Small requests, where the fixed part is everything.
    for n in [1, 10, 1_000] {
        measure("small", &deep_stack(n * 7));
    }
    hostile(2 << 20, true);
    hostile(64 << 10, false);

    let fixtures: [(&str, &[u8]); 2] = [
        (
            "captured heap",
            include_bytes!("fixtures/profiles/collector-0.166.0-pprof-heap.bin"),
        ),
        (
            "captured cpu",
            include_bytes!("fixtures/profiles/collector-0.166.0-pprof-cpu.bin"),
        ),
    ];
    let honest_requests = [
        (
            "timestamps",
            honest(100_000, |i| (vec![], vec![T0 + i as u64])),
        ),
        (
            "one value",
            honest(100_000, |i| (vec![10_000_000 + i as i64], vec![])),
        ),
        ("small value", honest(100_000, |_| (vec![1], vec![]))),
        (
            "pairs",
            honest(30_000, |i| {
                (vec![1; 4], (0..4).map(|k| T0 + (i + k) as u64).collect())
            }),
        ),
    ];
    let all = fixtures
        .into_iter()
        .chain(honest_requests.iter().map(|(n, r)| (*n, r.as_slice())));
    for (name, request) in all {
        let (stats, _) = measure(name, request);
        assert_eq!(stats.rejected, 0, "{name}: {:?}", stats.rejected_reason);
    }
}

#[test]
#[ignore = "the hostile shapes at 64 MiB; needs several GB of memory"]
fn the_full_sizes() {
    hostile(64 << 20, true);
}
