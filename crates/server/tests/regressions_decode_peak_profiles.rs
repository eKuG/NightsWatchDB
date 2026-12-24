//! The twin of `regressions_decode_peak_metrics.rs` for profiles requests
//! that come compressed: expanding and decoding one never needs more than the
//! door charges for it (`PROFILES_DOOR_FACTOR` times the size plus
//! `PROFILE_DECODE_FIXED`). The door expands a message into a vector that
//! grows as it is read, so its capacity can be twice the request, and keeps
//! the compressed frame while it decodes. The shapes are of the kinds in the
//! decoder's own heap test: the ones in which a few bytes name many, which
//! reach the decoder's ceiling, and plain small samples, at sizes a little
//! past a power of two.
//!
//! It is the only test in this file because the allocator counts the whole
//! process.

use nwdb_core::BatchLimits;
use nwdb_otlp::{PROFILE_DECODE_FIXED, ProfileDecoder};
use nwdb_server::PROFILES_DOOR_FACTOR;
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use nwdb_testkit::proto::{ld, varint};
use std::io::{Read, Write};

#[global_allocator]
static ALLOC: Counting = Counting;

fn vf(field: u32, v: u64) -> Vec<u8> {
    [varint(u64::from(field) << 3), varint(v)].concat()
}

/// A request written by hand: the dictionary tables and one resource.
struct Raw {
    tables: Vec<u8>,
    strings: u64,
}

impl Raw {
    /// The zero string, then `cpu` and `nanoseconds` as 1 and 2; entry 0 of
    /// the location, function and stack tables is empty.
    fn new() -> Self {
        let mut raw = Self {
            tables: Vec::new(),
            strings: 0,
        };
        for s in ["", "cpu", "nanoseconds"] {
            raw.string(s.as_bytes());
        }
        for table in [2, 3, 7] {
            raw.entry(table, &[]);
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

    /// Functions 1 to `depth`, each at a location of its own, and `stacks`
    /// stacks of all of them.
    fn stacks(&mut self, stacks: usize, depth: usize) {
        for i in 0..depth {
            let name = self.string(format!("function_{i}").as_bytes());
            self.entry(3, &vf(1, name));
            self.entry(2, &ld(3, &vf(1, i as u64 + 1)));
        }
        for s in 0..stacks {
            let run: Vec<u8> = (0..depth)
                .flat_map(|i| varint(((i + s) % depth) as u64 + 1))
                .collect();
            self.entry(7, &ld(1, &run));
        }
    }

    /// The request: one profile of `cpu` in `nanoseconds` with `samples`.
    fn request(&self, samples: &[u8]) -> Vec<u8> {
        let mut profile = ld(1, &[vf(1, 1), vf(2, 2)].concat());
        profile.push(3 << 3 | 1);
        profile.extend(1_700_000_000_000_000_000u64.to_le_bytes());
        profile.extend_from_slice(samples);
        let mut out = ld(1, &ld(2, &ld(2, &profile)));
        out.extend(ld(2, &self.tables));
        out
    }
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

fn attribute(key: u64, value: &[u8]) -> Vec<u8> {
    [vf(1, key), ld(2, &ld(1, value))].concat()
}

fn tiny_samples(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    raw.stacks(1, 1);
    raw.request(&samples(bytes, |_| ld(4, &[1])))
}

fn one_name_many_places(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    let name = raw.string(&[b'n'; 4096]);
    raw.entry(3, &vf(1, name));
    let n = bytes / 24;
    for i in 1..=n as u64 {
        raw.entry(2, &[vf(2, i), ld(3, &vf(1, 1))].concat());
        raw.entry(7, &ld(1, &varint(i)));
    }
    raw.request(&samples(bytes / 2, |i| on((i % n) as u64 + 1)))
}

fn distinct_sets(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    raw.stacks(1, 1);
    let key = raw.string(b"k");
    raw.entry(6, &[]);
    raw.entry(6, &attribute(key, &vec![b'x'; 8 * 1024]));
    for i in 0..2000u32 {
        raw.entry(6, &attribute(key, &i.to_le_bytes()));
    }
    raw.request(&samples(bytes, |i| {
        let indices = [
            varint(1),
            varint(2 + (i % 2000) as u64),
            varint(2 + (i / 2000) as u64),
        ]
        .concat();
        [on(1), ld(2, &indices)].concat()
    }))
}

fn one_long_key(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    raw.stacks(1, 1);
    let key = raw.string(&vec![b'k'; 60 * 1024]);
    let n = bytes / 24;
    for i in 0..n as u32 {
        raw.entry(6, &attribute(key, &i.to_le_bytes()));
    }
    raw.request(&samples(bytes / 2, |i| {
        [on(1), vf(2, (i % n) as u64)].concat()
    }))
}

fn many_deep_stacks(bytes: usize) -> Vec<u8> {
    let mut raw = Raw::new();
    raw.stacks(1000, 1000);
    raw.request(&samples(bytes, |i| on((i % 1000) as u64 + 1)))
}

/// Locations of a few bytes each, all in one stack, where the table of the
/// locations is largest against its entries.
fn many_locations(bytes: usize) -> Vec<u8> {
    let n = (1usize << (bytes / 8).ilog2()) / 8 * 7 + 1;
    let mut raw = Raw::new();
    for _ in 0..n {
        raw.entry(2, &vf(2, 1));
    }
    let run: Vec<u8> = (1..=n as u64).flat_map(varint).collect();
    raw.entry(7, &ld(1, &run));
    raw.request(&ld(2, &on(1)))
}

type Shape = (&'static str, fn(usize) -> Vec<u8>);

const SHAPES: &[Shape] = &[
    ("tiny samples", tiny_samples),
    ("one name, many places", one_name_many_places),
    ("distinct attribute sets", distinct_sets),
    ("one long key", one_long_key),
    ("deep stacks again in every batch", many_deep_stacks),
    ("many locations", many_locations),
];

#[test]
fn a_compressed_profiles_request_never_needs_more_than_the_door_charges() {
    let decoder = ProfileDecoder::new(BatchLimits::DEFAULT);
    let mut worst = 0.0f64;
    let mut over = Vec::new();
    // A little past a power of two the expanded vector has twice the length.
    // The last size, for the shape nearest the ceiling, is close to the largest
    // request the default pool admits.
    let sizes = [1 << 16, 1 << 20, 4 << 20]
        .into_iter()
        .flat_map(|size| SHAPES.iter().map(move |s| (size, *s)));
    for (size, (shape, make)) in sizes.chain([(8 << 20, SHAPES[SHAPES.len() - 1])]) {
        {
            let req = make(size);
            let base = live();
            reset_peak();
            let batches = decoder.decode_with_stats(&req).unwrap();
            let decoding = peak() - base;
            drop(batches);
            let charge = (PROFILES_DOOR_FACTOR * req.len() + PROFILE_DECODE_FIXED) as isize;
            for enc in ["gzip", "zstd, size stated", "zstd, no size"] {
                let frame = match enc {
                    "gzip" => {
                        let mut e = flate2::write::GzEncoder::new(
                            Vec::new(),
                            flate2::Compression::default(),
                        );
                        e.write_all(&req).unwrap();
                        e.finish().unwrap()
                    }
                    "zstd, size stated" => zstd::bulk::compress(&req, 3).unwrap(),
                    _ => zstd::stream::encode_all(&req[..], 3).unwrap(),
                };
                // As the door expands it: into a new vector, one byte past
                // the claim at most.
                let mut out = Vec::new();
                let mut input = &frame[..];
                let limit = req.len() as u64 + 1;
                if enc == "gzip" {
                    flate2::bufread::GzDecoder::new(&mut input)
                        .take(limit)
                        .read_to_end(&mut out)
                        .unwrap();
                } else {
                    zstd::stream::read::Decoder::with_buffer(&mut input)
                        .unwrap()
                        .single_frame()
                        .take(limit)
                        .read_to_end(&mut out)
                        .unwrap();
                }
                assert!(out == req, "{shape}, {enc}");
                let used = decoding + out.capacity() as isize + frame.len() as isize;
                let ratio = used as f64 / charge as f64;
                worst = worst.max(ratio);
                eprintln!(
                    "{shape}, {enc}: request {} frame {} vector {} decoding {decoding}, \
                     {ratio:.3} of the charge",
                    req.len(),
                    frame.len(),
                    out.capacity()
                );
                if used > charge {
                    over.push(format!(
                        "{shape}, {} bytes, {enc}: {used} bytes, charged {charge}",
                        req.len()
                    ));
                }
            }
        }
    }
    eprintln!("worst: {worst:.3} of the charge");
    assert!(over.is_empty(), "{}", over.join("\n"));
}
