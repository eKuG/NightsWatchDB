//! The heap a profiles request needs to decode, counted with a global
//! allocator (the heap alive at the peak above what was alive before decoding,
//! the batches included). It must stay within `PROFILE_DECODE_FACTOR` times the
//! request plus `PROFILE_DECODE_FIXED` for any request: the honest ones, which
//! must be stored whole, and the shapes in which a few bytes name many.
//!
//! The shapes run small here; `the_full_sizes` runs them at 64 MiB and is
//! ignored by default. The tests take turns, because the allocator counts the
//! process.

mod profiles_common;

use nwdb_core::BatchLimits;
use nwdb_otlp::{DecodeStats, PROFILE_DECODE_FACTOR, PROFILE_DECODE_FIXED, ProfileDecoder};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use nwdb_testkit::proto::{ld, varint};
use opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesServiceRequest;
use opentelemetry_proto::tonic::profiles::v1development::{Location, Mapping, ProfilesDictionary};
use profiles_common::*;
use prost::Message;
use std::sync::Mutex;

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

const HEAP: &[u8] = include_bytes!("fixtures/profiles/collector-0.166.0-pprof-heap.bin");
const CPU: &[u8] = include_bytes!("fixtures/profiles/collector-0.166.0-pprof-cpu.bin");

/// `request` as a program with `k` times the program counters per function
/// would send it: every location `k` times at another address, and every stack
/// and sample once for each.
fn more_counters(request: &ExportProfilesServiceRequest, k: usize) -> ExportProfilesServiceRequest {
    let mut out = request.clone();
    let dict = out.dictionary.as_mut().unwrap();
    let (locations, stacks) = (dict.location_table.len(), dict.stack_table.len());
    let (first_locations, first_stacks) = (dict.location_table.clone(), dict.stack_table.clone());
    for j in 1..k {
        dict.location_table.extend(first_locations.iter().map(|l| {
            let mut l = l.clone();
            l.address += 4 * j as u64;
            l
        }));
        dict.stack_table.extend(first_stacks.iter().map(|s| {
            let mut s = s.clone();
            for i in &mut s.location_indices {
                *i += (j * locations) as i32;
            }
            s
        }));
    }
    for r in &mut out.resource_profiles {
        for scope in &mut r.scope_profiles {
            for p in &mut scope.profiles {
                p.samples = (0..k)
                    .flat_map(|j| {
                        p.samples.iter().map(move |s| {
                            let mut s = s.clone();
                            s.stack_index += (j * stacks) as i32;
                            s
                        })
                    })
                    .collect();
            }
        }
    }
    out
}

/// `request` as `n` different programs would send it in one request: each
/// with its own dictionary entries and names.
fn programs(request: &ExportProfilesServiceRequest, n: usize) -> ExportProfilesServiceRequest {
    let one = request.dictionary.as_ref().unwrap();
    let mut all = ProfilesDictionary::default();
    let mut resources = Vec::new();
    for q in 0..n {
        let strings = all.string_table.len() as i32;
        let mappings = all.mapping_table.len() as i32;
        let functions = all.function_table.len() as i32;
        let locations = all.location_table.len() as i32;
        let attributes = all.attribute_table.len() as i32;
        let stacks = all.stack_table.len() as i32;
        let shift = |list: &mut Vec<i32>, by: i32| list.iter_mut().for_each(|i| *i += by);
        all.string_table.extend(one.string_table.iter().map(|s| {
            if s.is_empty() || s.starts_with("pprof.") || s.starts_with("process.") {
                s.clone()
            } else {
                format!("{s}{q:03}")
            }
        }));
        all.mapping_table
            .extend(one.mapping_table.iter().cloned().map(|mut m| {
                m.filename_strindex += strings;
                shift(&mut m.attribute_indices, attributes);
                m
            }));
        all.function_table
            .extend(one.function_table.iter().cloned().map(|mut f| {
                f.name_strindex += strings;
                f.system_name_strindex += strings;
                f.filename_strindex += strings;
                f
            }));
        all.location_table
            .extend(one.location_table.iter().cloned().map(|mut l| {
                l.mapping_index += mappings;
                l.lines
                    .iter_mut()
                    .for_each(|x| x.function_index += functions);
                shift(&mut l.attribute_indices, attributes);
                l
            }));
        all.attribute_table
            .extend(one.attribute_table.iter().cloned().map(|mut a| {
                a.key_strindex += strings;
                a
            }));
        all.stack_table
            .extend(one.stack_table.iter().cloned().map(|mut s| {
                shift(&mut s.location_indices, locations);
                s
            }));
        for mut r in request.resource_profiles.clone() {
            for scope in &mut r.scope_profiles {
                for p in &mut scope.profiles {
                    for t in [&mut p.sample_type, &mut p.period_type]
                        .into_iter()
                        .flatten()
                    {
                        t.type_strindex += strings;
                        t.unit_strindex += strings;
                    }
                    shift(&mut p.attribute_indices, attributes);
                    for s in &mut p.samples {
                        s.stack_index += stacks;
                        shift(&mut s.attribute_indices, attributes);
                    }
                }
            }
            resources.push(r);
        }
    }
    ExportProfilesServiceRequest {
        resource_profiles: resources,
        dictionary: Some(all),
    }
}

/// Unsymbolised native code: `samples` stacks of 20 to 50 addresses in one
/// mapping, each address new or one of those seen `shared` samples before.
fn native(samples: usize, shared: usize) -> Vec<u8> {
    let mut r = Req::new();
    let id = r.attr(
        "process.executable.build_id.gnu",
        str_val("4f0e8a9c2b7d1e6f3a5c9b8d7e6f5a4b3c2d1e0f"),
    );
    let filename_strindex = r.string("/usr/lib/aarch64/libexample.so");
    let mapping = r.mapping(Mapping {
        memory_start: 0x7f00_0000_0000,
        memory_limit: 0x7f00_4000_0000,
        filename_strindex,
        attribute_indices: vec![id],
        ..Mapping::default()
    });
    let kind = r.attr("profile.frame.type", str_val("native"));
    let mut pool: Vec<i32> = Vec::new();
    let out = (0..samples)
        .map(|i| {
            let stack = (0..20 + (i * 7) % 31)
                .map(|d| {
                    if i % shared != 0 {
                        return pool[(i * 13 + d * 7) % pool.len()];
                    }
                    let l = r.location(Location {
                        mapping_index: mapping,
                        address: 0x7f00_0000_1000 + 4 * r.dict.location_table.len() as u64,
                        attribute_indices: vec![kind],
                        ..Location::default()
                    });
                    pool.push(l);
                    l
                })
                .collect();
            sample(r.stack_of(stack), 10_000_000)
        })
        .collect();
    r.add_cpu(out);
    r.encode()
}

/// `native` with about `bytes` of request.
fn native_of(bytes: usize, shared: usize) -> Vec<u8> {
    let probe = native(400, shared).len();
    native(bytes * 400 / probe, shared)
}

/// Samples of 5 and 7 bytes on a few stacks.
fn small_samples(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    with_stacks(&mut raw, 3, 30);
    let s = samples(bytes, |i| {
        if i % 2 == 0 {
            ld(4, &[1])
        } else {
            on((i % 3) as u64 + 1)
        }
    });
    raw.request(&[resource(&[profile(&s)])])
}

/// Every request an ordinary sender could make, which must be stored whole.
#[test]
fn ordinary_requests_of_any_size_are_stored_whole() {
    let _one_at_a_time = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let mut shapes: Vec<(String, Vec<u8>)> = Vec::new();
    for (name, bytes) in [("heap", HEAP), ("cpu", CPU)] {
        let one = ExportProfilesServiceRequest::decode(bytes).unwrap();
        for k in [1, 3, 4, 16] {
            shapes.push((
                format!("{name} x{k} counters"),
                more_counters(&one, k).encode_to_vec(),
            ));
        }
        for n in [20, 100] {
            shapes.push((
                format!("{name} {n} programs"),
                programs(&one, n).encode_to_vec(),
            ));
        }
        for k in [2, 4] {
            let all = programs(&more_counters(&one, k), 20);
            shapes.push((
                format!("{name} 20 programs x{k} counters"),
                all.encode_to_vec(),
            ));
        }
    }
    // Native code is the dearest: each address is a frame of some 230 bytes
    // made from about 17 bytes of request. These are stored; with fewer stacks
    // to an address a large request is refused.
    for (name, bytes, shared) in [
        ("250 KiB", 250 << 10, 4),
        ("250 KiB", 250 << 10, 16),
        ("1 MiB", 1 << 20, 16),
        ("4 MiB", 4 << 20, 16),
    ] {
        shapes.push((
            format!("native {name} shared {shared}"),
            native_of(bytes, shared),
        ));
    }
    shapes.push(("5 and 7 byte samples 4 MiB".into(), small_samples(4 << 20)));
    for (name, request) in &shapes {
        let (stats, _) = measure(name, request);
        assert_eq!(stats.rejected, 0, "{name}: {:?}", stats.rejected_reason);
    }
}

/// The allocator counts the process, so only one test may measure at a time.
static ONE: Mutex<()> = Mutex::new(());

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

/// Locations of a few bytes each, all of them in one stack, just past seven
/// eighths of a power of two: where the table of the locations is largest
/// against its entries, while it doubles.
fn many_locations(bytes: usize) -> Vec<u8> {
    let slots = 1usize << (bytes / 8).ilog2();
    let n = slots / 8 * 7 + 1;
    let mut raw = Raw::new();
    raw.entry(3, &[]);
    raw.entry(2, &[]);
    for _ in 0..n {
        raw.entry(2, &vf(2, 1));
    }
    let run: Vec<u8> = (1..=n as u64).flat_map(varint).collect();
    raw.entry(7, &[]);
    raw.entry(7, &ld(1, &run));
    raw.request(&[resource(&[profile(&ld(2, &on(1)))])])
}

type Shape = (&'static str, fn(usize) -> Vec<u8>, bool);

/// The hostile shapes, and whether the ceiling must refuse something once the
/// request is large enough for the fixed allowance not to cover it.
const HOSTILE: &[Shape] = &[
    ("samples on one deep stack", deep_stack, false),
    ("one big attribute", one_big_attribute, false),
    ("one name, many places", one_name_many_places, true),
    ("empty table entries", empty_entries, false),
    ("distinct attribute sets", distinct_sets, true),
    ("one long key", one_long_key, true),
    ("deep stacks again in every batch", many_deep_stacks, true),
    ("long value lists", long_lists, false),
    ("tiny samples", tiny_samples, false),
    ("many profiles", many_profiles, false),
    ("many referring resources", many_referring_resources, true),
    ("very deep", very_deep, false),
    ("many locations", many_locations, true),
];

fn hostile(bytes: usize) {
    let _one_at_a_time = ONE.lock().unwrap_or_else(|e| e.into_inner());
    for &(name, shape, over) in HOSTILE {
        let request = shape(bytes);
        let (stats, _) = measure(name, &request);
        let refused = stats
            .rejected_reason
            .as_deref()
            .is_some_and(|r| r.contains("more than its size allows"));
        assert_eq!(refused, over, "{name}: {:?}", stats.rejected_reason);
    }
}

/// The shapes in which a few bytes name many, at a size where the fixed part
/// of the bound does not cover them.
#[test]
fn hostile_requests_stay_within_the_heap_bound() {
    hostile(2 << 20);
}

#[test]
#[ignore = "the hostile shapes at 64 MiB; needs several GB of memory"]
fn the_full_sizes() {
    hostile(64 << 20);
}
