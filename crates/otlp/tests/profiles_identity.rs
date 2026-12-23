//! What gives the same identity and what does not, and that a request always
//! decodes to the same rows.

mod profiles_common;

use nwdb_core::{BatchLimits, frame_id};
use nwdb_otlp::{ProfileDecoder, RECORD_TAG_OTLP_PROFILES};
use nwdb_testkit::proto::{ld, varint};
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::profiles::v1development::{Location, Mapping};
use opentelemetry_proto::tonic::resource::v1::Resource;
use profiles_common::*;
use prost::Message;

const CPU: &[u8] = include_bytes!("fixtures/profiles/collector-0.166.0-pprof-cpu.bin");

fn hex(id: [u8; 16]) -> String {
    format!("{:032x}", u128::from_be_bytes(id))
}

/// One location in a mapping loaded at `start`, with attributes in the order
/// given.
fn loaded_at(start: u64, reversed: bool, named: bool) -> Row {
    let mut r = Req::new();
    let mut attrs = vec![
        r.attr("process.executable.build_id.gnu", str_val("ab12")),
        r.attr("z", Value::IntValue(3)),
    ];
    if reversed {
        attrs.reverse();
    }
    let filename_strindex = r.string(if named { "/bin/app" } else { "" });
    let mapping = r.mapping(Mapping {
        memory_start: start,
        memory_limit: start + 0x1000,
        file_offset: 0x40,
        filename_strindex,
        attribute_indices: if named { attrs.clone() } else { vec![] },
    });
    let l = r.location(Location {
        mapping_index: mapping,
        address: start + 0x10,
        attribute_indices: attrs,
        ..Location::default()
    });
    let stack = r.stack_of(vec![l]);
    r.add_cpu(vec![sample(stack, 1)]);
    decode(&r.encode()).0.remove(0)
}

#[test]
fn the_same_code_loaded_elsewhere_with_attributes_in_another_order_is_one_stack() {
    let a = loaded_at(0x7000_0000, false, true);
    let b = loaded_at(0x55d0_0000, true, true);
    assert_eq!(a.stack_id, b.stack_id);
    let f = a.frames()[0];
    assert_eq!((f.address, f.address_is_normalised), (0x50, true));
    assert_eq!(f.raw_address, 0x7000_0010);
    assert_eq!(f.mapping_attrs, b.frames()[0].mapping_attrs);
}

#[test]
fn two_mappings_without_name_or_attributes_keep_their_addresses_apart() {
    let a = loaded_at(0x7000, false, false);
    let b = loaded_at(0x9000, false, false);
    assert!(!a.frames()[0].address_is_normalised);
    assert_ne!(a.stack_id, b.stack_id);
}

#[test]
fn a_mapping_limit_of_zero_still_gives_one_identity_for_two_load_addresses() {
    let at = |start: u64| {
        let mut r = Req::new();
        let filename_strindex = r.string("/bin/app");
        let mapping = r.mapping(Mapping {
            memory_start: start,
            filename_strindex,
            ..Mapping::default()
        });
        let l = r.location(Location {
            mapping_index: mapping,
            address: start + 0x1234,
            ..Location::default()
        });
        let stack = r.stack_of(vec![l]);
        r.add_cpu(vec![sample(stack, 1)]);
        decode(&r.encode()).0.remove(0).stack_id
    };
    assert_eq!(at(0x55d0_0000_0000), at(0x7f00_0000_0000));
}

/// `attribute_table` entry, its value an int in a varint of `extra` bytes more
/// than it needs.
fn long_int_attribute(key: i32, value: u8, extra: usize) -> Vec<u8> {
    let mut int = varint(3 << 3);
    int.push(value | if extra > 0 { 0x80 } else { 0 });
    for i in 0..extra {
        int.push(if i + 1 < extra { 0x80 } else { 0 });
    }
    [varint(1 << 3), varint(key as u64), ld(2, &int)].concat()
}

#[test]
fn long_varints_in_mapping_and_location_attributes_give_the_same_ids() {
    let decode_with = |extra: usize| {
        let mut r = Req::new();
        let key = r.string("k");
        let l = r.location(Location {
            mapping_index: 1,
            address: 0x10,
            attribute_indices: vec![1],
            ..Location::default()
        });
        r.mapping(Mapping {
            attribute_indices: vec![1],
            ..Mapping::default()
        });
        let stack = r.stack_of(vec![l]);
        r.add_cpu(vec![sample(stack, 1)]);
        let mut request = r.request();
        let dict = request.dictionary.as_mut().unwrap();
        // Entry 1 of the attribute table, written by hand after entry 0.
        dict.attribute_table.truncate(1);
        let mut dictionary = dict.encode_to_vec();
        dictionary.extend(ld(6, &long_int_attribute(key, 5, extra)));
        request.dictionary = None;
        let bytes = [request.encode_to_vec(), ld(2, &dictionary)].concat();
        let (mut rows, stats) = decode(&bytes);
        assert_eq!(stats.rejected, 0, "{:?}", stats.rejected_reason);
        rows.remove(0)
    };
    let (plain, long) = (decode_with(0), decode_with(3));
    assert!(!plain.frames()[0].mapping_attrs.is_empty());
    assert!(!plain.frames()[0].location_attrs.is_empty());
    assert_eq!(plain.stack_id, long.stack_id);
}

#[test]
fn an_inline_chain_is_not_the_same_stack_as_separate_locations() {
    let mut r = Req::new();
    let chain = r.named_location(&["inner", "outer"]);
    let chain = r.stack_of(vec![chain]);
    let separate = r.stack(&["inner", "outer"]);
    r.add_cpu(vec![sample(chain, 1), sample(separate, 2)]);
    let (rows, _) = decode(&r.encode());
    assert_eq!(rows[0].names(), rows[1].names());
    assert_ne!(rows[0].stack_id, rows[1].stack_id);
    assert!(rows[0].frames()[0].inlined && !rows[1].frames()[0].inlined);
}

#[test]
fn references_and_inline_keys_give_the_same_resource_bytes() {
    let with = |resource: KeyValue, r: Req| {
        let mut r = r;
        r.resource = Some(Resource {
            attributes: vec![resource],
            ..Resource::default()
        });
        let stack = r.stack(&["main"]);
        r.add_cpu(vec![sample(stack, 1)]);
        decode(&r.encode()).0.remove(0).resource
    };
    let mut r = Req::new();
    let key_strindex = r.string("service.name");
    let value = r.string("shop");
    let referenced = KeyValue {
        key_strindex,
        value: Some(any(Value::StringValueStrindex(value))),
        ..KeyValue::default()
    };
    assert_eq!(
        with(referenced, r),
        with(kv("service.name", str_val("shop")), Req::new())
    );
}

/// The frame and stack ids of the first sample of the captured CPU request.
/// Both are written to disk, so this pins the whole chain from the request to
/// the hash: the resolution of the indices, the normalised address and the
/// canonical attribute form.
#[test]
fn the_ids_of_a_stack_of_the_captured_request_are_golden() {
    let (rows, _) = decode(CPU);
    let row = &rows[0];
    assert_eq!(
        hex(frame_id(&row.frames()[0])),
        "809b3a0b2256c78d486397dbb3637b3a"
    );
    assert_eq!(hex(row.stack_id), "eaa2294ef8be434f103897c5dde9129f");
}

fn big_request() -> Vec<u8> {
    let mut r = Req::new();
    let stacks: Vec<i32> = (0..50)
        .map(|i| r.stack(&[&format!("leaf{i}"), "main"]))
        .collect();
    let attr = r.attr("thread", str_val("worker"));
    let link = r.link(vec![1; 16], vec![2; 8]);
    let samples = (0..20_000usize)
        .map(|i| {
            let mut s = sample(stacks[i % 50], i as i64);
            if i % 3 == 0 {
                s.attribute_indices = vec![attr];
                s.link_index = link;
            }
            s
        })
        .collect();
    r.add_cpu(samples);
    r.add_cpu(vec![sample(99_999, 1)]);
    r.add_cpu(vec![sample(stacks[0], 1)]);
    r.encode()
}

#[test]
fn the_same_bytes_give_the_same_batches() {
    let bytes = big_request();
    let decoder = ProfileDecoder::new(BatchLimits::DEFAULT);
    let first = decoder.decode_with_stats(&bytes).unwrap();
    let second = decoder.decode_with_stats(&bytes).unwrap();
    assert_eq!(first.1, second.1);
    assert_eq!(first.0, second.0);
    assert!(first.0.len() > 1, "the request holds more than one batch");
}

#[test]
fn batch_limits_change_neither_the_rows_nor_the_rejections() {
    let bytes = big_request();
    let run = |limits| {
        let (batches, stats) = ProfileDecoder::new(limits)
            .decode_with_stats(&bytes)
            .unwrap();
        (rows(&batches), stats.rejected, stats.rejected_reason)
    };
    let small = run(BatchLimits {
        max_rows: 7,
        max_bytes: 4096,
    });
    let large = run(BatchLimits {
        max_rows: usize::MAX,
        max_bytes: usize::MAX,
    });
    assert_eq!(small, run(BatchLimits::DEFAULT));
    assert_eq!(small, large);
    assert_eq!((small.0.len(), small.1), (20_001, 1));
}

#[test]
fn replay_goes_through_the_record_decoder() {
    assert_eq!(RECORD_TAG_OTLP_PROFILES, 4);
    let decoder: Box<dyn nwdb_core::RecordDecoder> =
        Box::new(ProfileDecoder::new(BatchLimits::DEFAULT));
    assert_eq!(rows(&decoder.decode(CPU).unwrap()), decode(CPU).0);
}
