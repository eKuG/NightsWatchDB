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
        "8bab3e017832c60f0fb6521d4d1f0bec"
    );
    assert_eq!(hex(row.stack_id), "ca7cae7aabf71ec2913770a8e6174ff4");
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
    // A deep stack: stored again in every small batch, it would pass the
    // budget many times over, so these rows would be refused if the budget
    // followed the limits. The last profile is over the budget under any
    // limits.
    let mut r = Req::new();
    let names: Vec<String> = (0..500)
        .map(|i| format!("a_long_function_name_{i:040}"))
        .collect();
    let deep = r.stack(&names.iter().map(String::as_str).collect::<Vec<_>>());
    r.add_cpu((0..2_000).map(|i| sample(deep, i)).collect());
    r.add_cpu(vec![sample(99_999, 1)]);
    r.add_cpu(vec![sample(deep, 1)]);
    let wide = r.attr("k", str_val(&"x".repeat(60 * 1024)));
    let mapping = r.mapping(Mapping {
        attribute_indices: vec![wide],
        ..Mapping::default()
    });
    // Four stacks of frames of their own, each frame over 60 KiB to make.
    let stacks: Vec<_> = (0..4)
        .map(|q| {
            let locations = (0..1000)
                .map(|i| {
                    r.location(Location {
                        mapping_index: mapping,
                        address: 1 + q * 1000 + i,
                        ..Location::default()
                    })
                })
                .collect();
            r.stack_of(locations)
        })
        .collect();
    r.add_cpu(stacks.into_iter().map(|s| sample(s, 1)).collect());
    let bytes = r.encode();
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
    assert_eq!((small.0.len(), small.1), (2_001, 2));
}

#[test]
fn replay_goes_through_the_record_decoder() {
    assert_eq!(RECORD_TAG_OTLP_PROFILES, 4);
    let decoder: Box<dyn nwdb_core::RecordDecoder> =
        Box::new(ProfileDecoder::new(BatchLimits::DEFAULT));
    assert_eq!(rows(&decoder.decode(CPU).unwrap()), decode(CPU).0);
}

/// The frame of one location in a mapping with these attributes.
fn in_mapping(file: &str, offset: u64, attributes: &[(&str, Value)], kind: bool) -> Row {
    let mut r = Req::new();
    let attribute_indices = attributes
        .iter()
        .map(|(k, v)| r.attr(k, v.clone()))
        .collect();
    let location_attribute = r.attr("profile.frame.type", str_val("native"));
    let filename_strindex = r.string(file);
    let mapping = r.mapping(Mapping {
        memory_start: 0x1000,
        memory_limit: 0x2000,
        file_offset: offset,
        filename_strindex,
        attribute_indices,
    });
    let l = r.location(Location {
        mapping_index: mapping,
        address: 0x1010,
        attribute_indices: if kind {
            vec![location_attribute]
        } else {
            vec![]
        },
        ..Location::default()
    });
    let stack = r.stack_of(vec![l]);
    r.add_cpu(vec![sample(stack, 1)]);
    let (mut rows, stats) = decode(&r.encode());
    assert_eq!(stats.rejected, 0, "{:?}", stats.rejected_reason);
    rows.remove(0)
}

#[test]
fn what_one_export_symbolised_is_not_part_of_the_identity() {
    let id = |flag: Option<bool>| {
        let mut attributes = vec![("process.executable.build_id.gnu", str_val("ab12"))];
        if let Some(flag) = flag {
            for key in ["functions", "filenames", "line_numbers", "inline_frames"] {
                let key = format!("pprof.mapping.has_{key}");
                attributes.push((key.leak(), Value::BoolValue(flag)));
            }
        }
        let row = in_mapping("/bin/app", 0, &attributes, false);
        frame_id(&row.frames()[0])
    };
    assert_eq!(id(None), id(Some(true)));
    assert_eq!(id(None), id(Some(false)));
}

#[test]
fn a_mapping_with_only_export_flags_is_unnamed() {
    let flags = [("pprof.mapping.has_functions", Value::BoolValue(true))];
    let row = in_mapping("", 0, &flags, false);
    let f = row.frames()[0];
    assert_eq!((f.address, f.address_is_normalised), (0x1010, false));
    assert!(f.mapping_attrs.is_empty());
    // Another key that starts the same way is kept.
    let other = [("pprof.location.is_folded", Value::BoolValue(true))];
    assert!(
        !in_mapping("", 0, &other, false).frames()[0]
            .mapping_attrs
            .is_empty()
    );
}

/// A file offset, two mapping attributes given out of order and a location
/// attribute, pinned: all of them are part of what is on disk.
#[test]
fn the_id_of_a_frame_with_an_offset_and_attributes_is_golden() {
    let attributes = [
        ("z", Value::IntValue(3)),
        ("process.executable.build_id.gnu", str_val("ab12")),
    ];
    let row = in_mapping("/bin/app", 0x40, &attributes, true);
    let f = row.frames()[0];
    assert_eq!((f.address, f.address_is_normalised), (0x50, true));
    assert_eq!(hex(frame_id(&f)), "1edd7772162e544981cc58adbbab6f2b");
}
