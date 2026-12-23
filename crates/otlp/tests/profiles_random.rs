//! Random bytes and random damage to valid requests: the decoder returns, does
//! not panic, and stays within its heap bound. Seeded, so a failure repeats.
//! One test, because the allocator counts the process.

mod profiles_common;

use nwdb_core::{BatchLimits, ProfileColumns};
use nwdb_otlp::{PROFILE_DECODE_FACTOR, PROFILE_DECODE_FIXED, ProfileDecoder};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use profiles_common::*;
use rand::{Rng, SeedableRng, rngs::StdRng};

#[global_allocator]
static ALLOC: Counting = Counting;

fn check(request: &[u8], case: &str) -> bool {
    let decoder = ProfileDecoder::new(BatchLimits::DEFAULT);
    let before = live();
    reset_peak();
    let result = decoder.decode_with_stats(request);
    let held = (peak() - before) as usize;
    let bound = PROFILE_DECODE_FACTOR * request.len() + PROFILE_DECODE_FIXED;
    assert!(held <= bound, "{case}: {held} is over the bound {bound}");
    match result {
        Ok((batches, _)) => {
            for batch in &batches {
                ProfileColumns::try_new(batch).unwrap();
            }
            true
        }
        Err(error) => {
            assert!(
                matches!(error, nwdb_core::Error::Corrupt(_)),
                "{case}: {error}"
            );
            false
        }
    }
}

/// A request that uses every table, with indices that are sometimes wrong.
fn valid(rng: &mut StdRng) -> Vec<u8> {
    let mut r = Req::new();
    let wild = |rng: &mut StdRng, good: i32| {
        if rng.random_range(0..20) == 0 {
            rng.random_range(-3..40)
        } else {
            good
        }
    };
    let mapping = r.mapping(Default::default());
    let filename = r.string("/bin/app");
    let build = r.attr("process.executable.build_id.gnu", str_val("ab"));
    r.dict.mapping_table[mapping as usize].filename_strindex = filename;
    r.dict.mapping_table[mapping as usize].memory_start = 0x1000;
    r.dict.mapping_table[mapping as usize].attribute_indices = vec![wild(rng, build)];
    let key = r.string("service.name");
    let nested = r.attr("list", Value::StringValueStrindex(wild(rng, key)));
    let stacks: Vec<i32> = (0..4)
        .map(|s| {
            let l = r.named_location(&["a", &format!("f{s}")]);
            r.dict.location_table[l as usize].mapping_index = wild(rng, mapping);
            r.dict.location_table[l as usize].address = rng.random_range(0..0x3000);
            let l2 = r.named_location(&["main"]);
            r.stack_of(vec![wild(rng, l), l2])
        })
        .collect();
    let link = r.link(vec![3; 16], vec![4; 8]);
    for _ in 0..rng.random_range(1..4) {
        let samples = (0..rng.random_range(0..12))
            .map(|i| {
                let stack = stacks[rng.random_range(0..stacks.len())];
                let mut s = sample(wild(rng, stack), i);
                s.link_index = wild(rng, link);
                s.attribute_indices = vec![wild(rng, nested)];
                if rng.random_range(0..3) == 0 {
                    s.timestamps_unix_nano = vec![T0];
                }
                s
            })
            .collect();
        r.add_cpu(samples);
    }
    r.encode()
}

fn damage(rng: &mut StdRng, bytes: &mut Vec<u8>) {
    for _ in 0..rng.random_range(1..6) {
        if bytes.is_empty() {
            return;
        }
        let at = rng.random_range(0..bytes.len());
        match rng.random_range(0..5) {
            0 => bytes[at] ^= 1 << rng.random_range(0..8),
            1 => bytes[at] = rng.random(),
            2 => bytes.truncate(at),
            3 => bytes.insert(at, rng.random()),
            _ => {
                let end = (at + rng.random_range(1..40)).min(bytes.len());
                let run = bytes[at..end].to_vec();
                bytes.splice(at..at, run);
            }
        }
    }
}

#[test]
fn random_input_is_an_answer_and_never_a_panic() {
    let mut rng = StdRng::seed_from_u64(15);
    for case in 0..2000 {
        let n = rng.random_range(0..600);
        let mut bytes: Vec<u8> = (0..n).map(|_| rng.random()).collect();
        check(&bytes, &format!("random {case}"));
        // The same behind the tags of the two fields of a request.
        for field in [1u32, 2] {
            let inner = nwdb_testkit::proto::ld(field, &bytes);
            check(&inner, &format!("wrapped {case}"));
        }
        bytes.clear();
    }
    let fixtures: [&[u8]; 2] = [
        include_bytes!("fixtures/profiles/collector-0.166.0-pprof-heap.bin"),
        include_bytes!("fixtures/profiles/collector-0.166.0-pprof-cpu.bin"),
    ];
    let mut decoded = 0;
    for case in 0..5000 {
        let mut bytes = match case % 10 {
            0 => fixtures[case % 20 / 10].to_vec(),
            _ => valid(&mut rng),
        };
        if case % 3 != 1 {
            damage(&mut rng, &mut bytes);
        }
        decoded += usize::from(check(&bytes, &format!("damaged {case}")));
    }
    assert!(
        decoded > 1500,
        "too few cases reach past the wire: {decoded}"
    );
}
