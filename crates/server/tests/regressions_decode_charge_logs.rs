//! More shapes for the decoding charge of a log request (28 times the
//! decompressed size plus 64 KiB): records that are only an observed time,
//! a record of many tiny attributes, records whose every origin value is
//! distinct and as short as the wire allows, many resources and scopes with no
//! records, a body sent many times over, unknown fields, and an empty body.
//! A compressed request is counted at twice its size, the most `read_to_end`
//! leaves the decompressed buffer holding (its capacity doubles).
//!
//! The allocator counts the whole process, so this is the only test of the
//! file.

use nwdb_core::BatchLimits;
use nwdb_otlp::LogDecoder;
use nwdb_server::{DECODE_FIXED, LOGS_DECODE_FACTOR};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use nwdb_testkit::proto::{ld, varint};

#[global_allocator]
static ALLOC: Counting = Counting;

fn fixed64(field: u32, v: u64) -> Vec<u8> {
    let mut out = varint(u64::from(field) << 3 | 1);
    out.extend(v.to_le_bytes());
    out
}

fn vint(field: u32, v: u64) -> Vec<u8> {
    let mut out = varint(u64::from(field) << 3);
    out.extend(varint(v));
    out
}

fn request(resources: &[Vec<u8>]) -> Vec<u8> {
    resources.iter().flat_map(|r| ld(1, r)).collect()
}

fn one_scope(records: &[Vec<u8>]) -> Vec<u8> {
    let records: Vec<u8> = records.iter().flat_map(|r| ld(2, r)).collect();
    request(&[ld(2, &records)])
}

/// Two printable bytes that differ for each `i` below 9,025.
fn two(i: usize) -> [u8; 2] {
    [b' ' + (i % 95) as u8, b' ' + (i / 95 % 95) as u8]
}

fn shapes(n: usize) -> Vec<(&'static str, Vec<u8>, usize)> {
    let observed = || fixed64(11, 1_700_000_000_000_000_000);
    let mut out = vec![("only an observed time", one_scope(&vec![observed(); n]), n)];
    // Every origin value distinct and short: a resource and a scope that
    // differ by a dropped count, and three two-byte strings.
    let distinct: Vec<Vec<u8>> = (0..n)
        .map(|i| {
            let resource = ld(1, &vint(2, i as u64));
            let scope = [ld(1, &two(i)), ld(2, &two(i + 1)), vint(4, i as u64)].concat();
            let scope_logs = [ld(1, &scope), ld(2, &observed()), ld(3, &two(i + 2))].concat();
            [resource, ld(2, &scope_logs), ld(3, &two(i + 3))].concat()
        })
        .collect();
    out.push(("every origin value distinct", request(&distinct), n));
    // One record with n empty attributes and n empty attribute values.
    let attrs: Vec<u8> = (0..n).flat_map(|_| ld(6, &[])).collect();
    out.push((
        "one record of empty attributes",
        one_scope(&[[observed(), attrs].concat()]),
        1,
    ));
    // Many resources and scopes with no records, then the records.
    let mut empty: Vec<Vec<u8>> = (0..n).map(|_| ld(2, &[])).collect();
    empty.push(ld(
        2,
        &(0..n).flat_map(|_| ld(2, &observed())).collect::<Vec<_>>(),
    ));
    out.push(("empty scopes and resources", request(&empty), n));
    // A body sent n times in each record (the last wins), unknown fields, an
    // empty body, one-byte texts.
    let odd = |i: usize| {
        [
            observed(),
            (0..4).flat_map(|_| ld(5, &ld(1, b"x"))).collect(),
            ld(99, &[]),
            vint(98, i as u64),
            ld(5, &[]),
            ld(3, b"W"),
            ld(12, b"e"),
        ]
        .concat()
    };
    out.push((
        "odd fields",
        one_scope(&(0..n).map(odd).collect::<Vec<_>>()),
        n,
    ));
    out
}

#[test]
fn decoding_these_log_shapes_needs_no_more_than_the_door_charges() {
    let decoder = LogDecoder::new(BatchLimits::DEFAULT);
    let counts = [
        1usize, 57, 65, 113, 129, 225, 257, 449, 513, 897, 1_025, 1_793, 2_049, 3_585, 4_097,
        7_169, 8_192, 8_193, 9_000,
    ];
    let mut worst = (0.0f64, String::new());
    let mut over = Vec::new();
    for n in counts {
        for (shape, req, rows) in shapes(n) {
            let base = live();
            reset_peak();
            let (batches, stats) = decoder.decode_with_stats(&req).unwrap();
            // The decompressed request, at the capacity read_to_end leaves.
            let used = (peak() - base) as usize + 2 * req.len();
            assert_eq!(
                (stats.rows, stats.rejected),
                (rows as u64, 0),
                "{shape} {n}"
            );
            drop(batches);
            let charge = LOGS_DECODE_FACTOR * req.len() + DECODE_FIXED;
            let ratio = used as f64 / charge as f64;
            if ratio > worst.0 {
                worst = (
                    ratio,
                    format!("{shape}, {n}: request {} bytes, used {used}", req.len()),
                );
            }
            if used > charge {
                over.push(format!(
                    "{shape}, {n}: {used} bytes for a charge of {charge}"
                ));
            }
        }
    }
    eprintln!("worst: {:.3} of the charge ({})", worst.0, worst.1);
    assert!(over.is_empty(), "{}", over.join("\n"));
}
