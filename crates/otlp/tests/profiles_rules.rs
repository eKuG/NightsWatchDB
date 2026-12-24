//! One test for each rule about what a profiles request may hold.

mod profiles_common;

use nwdb_otlp::DecodeStats;
use nwdb_testkit::proto::{ld, varint};
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{ArrayValue, InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::profiles::v1development::{
    Function, KeyValueAndUnit, Line, Location, Mapping, Profile, Sample, ValueType,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use profiles_common::*;
use prost::Message;

/// A request with one good profile and `bad` as a second one, which `change`
/// makes. Only the second must be refused, for a reason holding `why`.
fn refused(why: &str, change: impl FnOnce(&mut Req, &mut Profile)) {
    let mut r = Req::new();
    let stack = r.stack(&["main"]);
    r.add_cpu(vec![sample(stack, 1)]);
    let mut bad = r.cpu(vec![sample(stack, 2), sample(stack, 3)]);
    change(&mut r, &mut bad);
    r.profiles.push(bad);
    let (rows, stats) = decode(&r.encode());
    assert_eq!(
        rows.iter().map(|r| r.value).collect::<Vec<_>>(),
        [1],
        "{why}"
    );
    assert_eq!((stats.profiles, stats.rejected, stats.rows), (1, 1, 1));
    let reason = refusal(&stats);
    assert!(
        reason.starts_with("profile 2 of the request: ") && reason.contains(why),
        "{reason}"
    );
}

/// The only row of a request with one profile of one sample.
fn one(change: impl FnOnce(&mut Req, &mut Profile)) -> (Row, nwdb_otlp::DecodeStats) {
    let mut r = Req::new();
    let stack = r.stack(&["main"]);
    let mut p = r.cpu(vec![sample(stack, 1)]);
    change(&mut r, &mut p);
    r.profiles.push(p);
    let (mut rows, stats) = decode(&r.encode());
    assert_eq!(rows.len(), 1, "{:?}", stats.rejected_reason);
    (rows.remove(0), stats)
}

#[test]
fn a_rejected_profile_leaves_no_row_even_when_only_its_last_sample_is_bad() {
    refused("out of range", |_, p| {
        p.samples = (0..20_000).map(|i| sample(1, i)).collect();
        p.samples.push(sample(99, 1));
    });
}

#[test]
fn a_profile_without_any_time_is_refused() {
    refused("no time", |_, p| p.time_unix_nano = 0);
    refused("no time", |_, p| {
        p.time_unix_nano = 0;
        p.samples.clear();
    });
}

#[test]
fn the_time_of_a_row_is_the_end_of_collection() {
    let (row, _) = one(|_, _| {});
    assert_eq!(row.time_ns, (T0 + 10 * SECOND) as i64);
    assert_eq!(row.record().profile_start_ns, T0 as i64);
    assert_eq!(row.record().duration_ns, 10 * SECOND as i64);
}

#[test]
fn without_a_start_the_timestamps_give_the_time() {
    let (row, _) = one(|_, p| {
        p.time_unix_nano = 0;
        p.samples[0].values = vec![];
        p.samples[0].timestamps_unix_nano = vec![T0 + 5, T0 + 1, 0, T0 + 3];
    });
    assert_eq!(row.time_ns, (T0 + 5) as i64);
    // A timestamp of 0 is no time, so it is not the start.
    assert_eq!(row.record().profile_start_ns, (T0 + 1) as i64);
    // The order is kept: values are paired with timestamps by position.
    assert_eq!(
        row.timestamps,
        [T0 + 5, T0 + 1, 0, T0 + 3].map(|t| t as i64)
    );
    assert_eq!(row.value, 4);
}

#[test]
fn times_past_64_bit_signed_are_refused() {
    let late = i64::MAX as u64 + 1;
    refused("2262", |_, p| p.time_unix_nano = late);
    refused("2262", |_, p| p.duration_nano = late);
    refused("2262", |_, p| {
        p.time_unix_nano = i64::MAX as u64 - 5;
        p.duration_nano = 6;
    });
    refused("2262", |_, p| {
        p.samples[1].timestamps_unix_nano = vec![late];
        p.samples[1].values = vec![];
    });
}

#[test]
fn the_lengths_of_values_and_timestamps_must_fit() {
    refused("no value", |_, p| p.samples[1].values.clear());
    refused("different numbers", |_, p| {
        p.samples[1].values = vec![1, 2];
        p.samples[1].timestamps_unix_nano = vec![T0];
    });
    let (row, _) = one(|_, p| p.samples[0].values = vec![2, -7]);
    assert_eq!((row.value, row.values.clone()), (-5, vec![2, -7]));
}

#[test]
fn a_sum_that_overflows_is_refused() {
    refused("past 64 bits", |_, p| {
        p.samples[1].values = vec![i64::MAX, 1]
    });
}

#[test]
fn the_sample_type_needs_a_name_and_types_have_a_limit() {
    refused("name is empty", |_, p| p.sample_type = None);
    refused("name is empty", |_, p| {
        p.sample_type = Some(ValueType::default())
    });
    let long = "x".repeat(1025);
    refused("1,024", |r, p| {
        p.sample_type = Some(r.value_type(&long, "count"))
    });
    refused("1,024", |r, p| {
        p.period_type = Some(r.value_type("cpu", &long))
    });
}

#[test]
fn every_index_is_resolved_by_what_the_entry_holds() {
    // A sender that writes no zero entry: entry 0 of every table is real.
    let mut r = Req::new();
    r.dict.string_table = ["work", "cpu", "nanoseconds"].map(String::from).to_vec();
    r.dict.function_table = vec![Function::default()];
    r.dict.location_table = vec![Location {
        lines: vec![Line::default()],
        ..Location::default()
    }];
    r.dict.stack_table = vec![Default::default()];
    r.dict.stack_table[0].location_indices = vec![0];
    r.dict.mapping_table.clear();
    r.dict.link_table.clear();
    r.dict.attribute_table.clear();
    r.profiles.push(Profile {
        sample_type: Some(ValueType {
            type_strindex: 1,
            unit_strindex: 2,
        }),
        time_unix_nano: T0,
        samples: vec![sample(0, 1)],
        ..Profile::default()
    });
    let (rows, stats) = decode(&r.encode());
    assert_eq!(stats.rejected, 0, "{:?}", stats.rejected_reason);
    // Function 0 names itself string 0, which is real here.
    assert_eq!(rows[0].names(), ["work"]);
    assert_eq!(rows[0].record().sample_type, "cpu");
    // No link table: index 0 is no link. No period type: two empty strings.
    assert_eq!(rows[0].link, None);
    assert_eq!(rows[0].record().period_type, "");
}

#[test]
fn an_index_out_of_range_or_negative_refuses_the_profile_that_reaches_it() {
    for bad in [-1, 50] {
        refused("out of range", |_, p| p.samples[1].stack_index = bad);
        refused("out of range", |_, p| p.samples[1].link_index = bad);
        refused("out of range", |_, p| {
            p.samples[1].attribute_indices = vec![bad]
        });
        refused("out of range", |_, p| p.attribute_indices = vec![bad]);
        refused("out of range", |r, p| {
            p.sample_type = Some(ValueType {
                type_strindex: bad,
                unit_strindex: r.string("count"),
            })
        });
        refused("out of range", |r, p| {
            let l = r.location(Location {
                mapping_index: bad,
                address: 1,
                ..Location::default()
            });
            p.samples[1].stack_index = r.stack_of(vec![l]);
        });
    }
}

#[test]
fn a_bad_entry_that_nothing_reaches_is_no_harm_and_duplicates_are_fine() {
    let (row, stats) = one(|r, _| {
        r.dict.stack_table.push(Default::default());
        r.dict.stack_table.last_mut().unwrap().location_indices = vec![1000];
        r.dict.string_table.push("main".into());
        r.dict.string_table.push("main".into());
    });
    assert_eq!((row.names(), stats.rejected), (vec!["main"], 0));
}

#[test]
fn a_dictionary_without_profiles_gives_nothing() {
    let mut r = Req::new();
    r.stack(&["main"]);
    let (rows, stats) = decode(&r.encode());
    assert!(rows.is_empty());
    assert_eq!((stats.profiles, stats.rejected), (0, 0));
}

#[test]
fn a_profile_without_samples_is_counted() {
    let mut r = Req::new();
    r.add_cpu(vec![]);
    let (rows, stats) = decode(&r.encode());
    assert!(rows.is_empty());
    assert_eq!((stats.profiles, stats.empty_profiles), (1, 1));
}

#[test]
fn without_a_dictionary_every_profile_lacks_a_sample_type() {
    let mut r = Req::new();
    r.add_cpu(vec![sample(0, 1)]);
    let mut request = r.request();
    request.dictionary = None;
    let (rows, stats) = decode(&request.encode_to_vec());
    assert!(rows.is_empty());
    // Index 1 into an absent string table is out of range.
    assert!(refusal(&stats).contains("out of range"));
}

#[test]
fn a_dictionary_sent_twice_is_joined() {
    let mut r = Req::new();
    let stack = r.stack(&["main"]);
    r.add_cpu(vec![sample(stack, 1)]);
    let whole = r.request();
    let dict = whole.dictionary.clone().unwrap();
    let mut first = dict.clone();
    let mut second = opentelemetry_proto::tonic::profiles::v1development::ProfilesDictionary {
        string_table: first.string_table.split_off(2),
        ..Default::default()
    };
    second.stack_table = first.stack_table.split_off(1);
    let mut request = whole;
    request.dictionary = None;
    let mut bytes = request.encode_to_vec();
    bytes.extend(ld(2, &first.encode_to_vec()));
    bytes.extend(ld(2, &second.encode_to_vec()));
    let (rows, stats) = decode(&bytes);
    assert_eq!(stats.rejected, 0, "{:?}", stats.rejected_reason);
    assert_eq!(
        (rows[0].names(), rows[0].record().sample_unit),
        (vec!["main"], "nanoseconds")
    );
}

#[test]
fn an_index_far_out_of_range_refuses_the_profile() {
    let mut r = Req::new();
    r.add_cpu(vec![]);
    let mut request = r.request();
    let p = &mut request.resource_profiles[0].scope_profiles[0].profiles[0];
    // A stack index of 2^62, which only hand-built bytes can hold.
    let body = [varint(1 << 3), varint((1 << 62) | 7), ld(4, &[1])].concat();
    let mut profile = p.encode_to_vec();
    profile.extend(ld(2, &body));
    let bytes = [
        ld(1, &ld(2, &ld(2, &profile))),
        ld(2, &r.dict.encode_to_vec()),
    ]
    .concat();
    let (rows, stats) = decode(&bytes);
    assert!(rows.is_empty());
    assert!(refusal(&stats).contains("out of range"));
}

#[test]
fn a_string_that_is_not_utf8_refuses_only_the_profiles_that_reach_it() {
    let mut r = Req::new();
    let stack = r.stack(&["main"]);
    r.add_cpu(vec![sample(stack, 1)]);
    let bad_stack = r.stack(&["XX"]);
    r.add_cpu(vec![sample(bad_stack, 2)]);
    let mut bytes = r.encode();
    let at = bytes.windows(2).position(|w| w == b"XX").unwrap();
    bytes[at] = 0xff;
    let (rows, stats) = decode(&bytes);
    assert_eq!((rows.len(), stats.rejected), (1, 1));
    assert!(refusal(&stats).contains("UTF-8"));
}

#[test]
fn a_long_name_is_cut_and_counted() {
    let long = "é".repeat(40_000);
    let (row, stats) = one(|r, p| p.samples[0].stack_index = r.stack(&[&long]));
    assert_eq!(row.names(), ["é".repeat(2048).as_str()]);
    assert_eq!(stats.cut_names, 1);
}

#[test]
fn an_attribute_over_64_kib_refuses_the_profile() {
    let big = "x".repeat(65 * 1024);
    refused("64 KiB", |r, p| {
        p.samples[1].attribute_indices = vec![r.attr("k", str_val(&big))]
    });
    let half = "x".repeat(40 * 1024);
    refused("64 KiB", |r, p| {
        let a = r.attr("a", str_val(&half));
        let b = r.attr("b", str_val(&half));
        p.samples[1].attribute_indices = vec![a, b];
    });
}

#[test]
fn an_attribute_nested_too_deeply_refuses_the_profile() {
    refused("nested", |r, p| {
        let mut v = str_val("x");
        for _ in 0..70 {
            v = Value::ArrayValue(ArrayValue {
                values: vec![any(v)],
            });
        }
        p.samples[1].attribute_indices = vec![r.attr("k", v)];
    });
}

#[test]
fn profile_ids_of_zero_or_another_length_are_no_id() {
    let id = |bytes: Vec<u8>| {
        let (row, stats) = one(|_, p| p.profile_id = bytes);
        (row.record().profile_id, stats.odd_profile_ids)
    };
    assert_eq!(id(vec![]), (None, 0));
    assert_eq!(id(vec![0; 16]), (None, 0));
    assert_eq!(id(vec![7; 16]), (Some([7; 16]), 0));
    assert_eq!(id(vec![7; 5]), (None, 1));
}

#[test]
fn a_link_with_a_zero_or_empty_id_has_none_there() {
    let link = |trace: Vec<u8>, span: Vec<u8>| {
        one(|r, p| p.samples[0].link_index = r.link(trace, span))
            .0
            .link
    };
    assert_eq!(
        link(vec![1; 16], vec![2; 8]),
        Some((Some([1; 16]), Some([2; 8])))
    );
    assert_eq!(link(vec![1; 16], vec![0; 8]), Some((Some([1; 16]), None)));
    assert_eq!(link(vec![], vec![2; 8]), Some((None, Some([2; 8]))));
    assert_eq!(link(vec![0; 16], vec![]), None);
    // The zero entry of a sender that follows the standard.
    assert_eq!(one(|_, _| {}).0.link, None);
}

#[test]
fn a_link_id_of_a_wrong_length_refuses_the_profile() {
    refused("trace id", |r, p| {
        p.samples[1].link_index = r.link(vec![1; 15], vec![2; 8])
    });
    refused("span id", |r, p| {
        p.samples[1].link_index = r.link(vec![1; 16], vec![2; 9])
    });
}

#[test]
fn attributes_are_kept_as_sent_with_their_units_counted() {
    let (row, stats) = one(|r, p| {
        let a = r.attr("z", Value::IntValue(4096));
        let b = r.attr("a", str_val("first"));
        let c = r.attr("a", str_val("second"));
        r.dict.attribute_table[a as usize].unit_strindex = r.string("bytes");
        // Neither key nor value: nothing.
        r.dict.attribute_table.push(KeyValueAndUnit::default());
        let empty = r.dict.attribute_table.len() as i32 - 1;
        p.samples[0].attribute_indices = vec![a, b, 0, empty, c];
        p.attribute_indices = vec![b];
        p.dropped_attributes_count = 3;
        p.original_payload = vec![1; 100];
    });
    assert_eq!(
        attributes(&row.attrs),
        [
            kv("z", Value::IntValue(4096)),
            kv("a", str_val("first")),
            kv("a", str_val("second")),
        ]
    );
    assert_eq!(attributes(row.record().attrs), [kv("a", str_val("first"))]);
    assert_eq!(row.record().dropped_attributes_count, 3);
    assert_eq!((stats.dropped_units, stats.dropped_payload_bytes), (1, 100));
}

fn with_frames(leaf_to_root: &[String]) -> (Row, nwdb_otlp::DecodeStats) {
    one(|r, p| {
        let names: Vec<&str> = leaf_to_root.iter().map(String::as_str).collect();
        p.samples[0].stack_index = r.stack(&names);
    })
}

#[test]
fn a_stack_of_1024_frames_is_whole_and_a_deeper_one_is_cut_in_the_middle() {
    let names: Vec<String> = (0..1024).map(|i| format!("f{i}")).collect();
    let (row, stats) = with_frames(&names);
    assert_eq!((row.names().len(), stats.cut_stacks), (1024, 0));
    assert_eq!(row.names(), names);

    let names: Vec<String> = (0..3000).map(|i| format!("f{i}")).collect();
    let (row, stats) = with_frames(&names);
    let got = row.names();
    assert_eq!((got.len(), stats.cut_stacks), (1024, 1));
    assert_eq!(got[..511], names[..511]);
    assert_eq!(got[511], "[truncated]");
    assert_eq!(got[512..], names[3000 - 512..]);
}

#[test]
fn frames_are_counted_after_inline_expansion() {
    for n in [1024usize, 1025, 1500, 100_000] {
        let mut r = Req::new();
        let line = |i: usize, r: &mut Req| Line {
            function_index: r.function(&format!("i{}", i % 7)),
            line: i as i64,
            column: 0,
        };
        let lines = (0..n).map(|i| line(i, &mut r)).collect();
        let deep = r.location(Location {
            lines,
            ..Location::default()
        });
        let stack = r.stack_of(vec![deep]);
        r.add_cpu(vec![sample(stack, 1)]);
        let (rows, stats) = decode(&r.encode());
        assert_eq!(stats.rejected, 0, "{:?}", stats.rejected_reason);
        let frames = rows[0].frames();
        let lines: Vec<i64> = frames.iter().map(|f| f.line).collect();
        let n = n as i64;
        let want: Vec<i64> = if n <= 1024 {
            (0..n).collect()
        } else {
            (0..511).chain([0]).chain(n - 512..n).collect()
        };
        assert_eq!(lines, want, "{n} lines");
        assert!(frames[..510].iter().all(|f| f.inlined));
        assert!(!frames.last().unwrap().inlined);
    }
}

#[test]
fn every_location_of_a_cut_stack_is_checked() {
    refused("out of range", |r, p| {
        let good = r.named_location(&["f"]);
        let mut locations = vec![good; 3000];
        locations[1500] = 9999;
        p.samples[1].stack_index = r.stack_of(locations);
    });
}

#[test]
fn an_empty_stack_has_no_frames_and_the_fixed_id() {
    let (row, _) = one(|_, p| p.samples[0].stack_index = 0);
    assert!(row.frames.is_empty());
    assert_eq!(row.stack_id, nwdb_core::stack_id(&[]));
}

#[test]
fn resource_and_scope_keep_their_bytes_unless_they_hold_a_reference() {
    let mut r = Req::new();
    let resource = Resource {
        attributes: vec![kv("service.name", str_val("shop"))],
        dropped_attributes_count: 4,
        ..Resource::default()
    };
    r.resource = Some(resource.clone());
    let stack = r.stack(&["main"]);
    r.add_cpu(vec![sample(stack, 1)]);
    let mut request = r.request();
    let scope = InstrumentationScope {
        name: "s".into(),
        version: "1".into(),
        ..InstrumentationScope::default()
    };
    request.resource_profiles[0].scope_profiles[0].scope = Some(scope.clone());
    let (rows, _) = decode(&request.encode_to_vec());
    assert_eq!(rows[0].resource, Some(resource.encode_to_vec()));
    assert_eq!(rows[0].scope, Some(scope.encode_to_vec()));
    assert_eq!(rows[0].service.as_deref(), Some("shop"));
}

#[test]
fn a_reference_in_the_resource_is_followed_before_the_service_name_is_read() {
    let mut r = Req::new();
    let key_strindex = r.string("service.name");
    let value = r.string("shop");
    let tags = r.string("blue");
    let inner = Value::ArrayValue(ArrayValue {
        values: vec![any(Value::StringValueStrindex(tags))],
    });
    r.resource = Some(Resource {
        attributes: vec![
            KeyValue {
                key_strindex,
                value: Some(any(Value::StringValueStrindex(value))),
                ..KeyValue::default()
            },
            kv("tags", inner),
        ],
        dropped_attributes_count: 4,
        ..Resource::default()
    });
    let stack = r.stack(&["main"]);
    r.add_cpu(vec![sample(stack, 1)]);
    let (rows, stats) = decode(&r.encode());
    assert_eq!(stats.rejected, 0, "{:?}", stats.rejected_reason);
    assert_eq!(rows[0].service.as_deref(), Some("shop"));
    let plain = Resource {
        attributes: vec![
            kv("service.name", str_val("shop")),
            kv(
                "tags",
                Value::ArrayValue(ArrayValue {
                    values: vec![any(str_val("blue"))],
                }),
            ),
        ],
        dropped_attributes_count: 4,
        ..Resource::default()
    };
    assert_eq!(rows[0].resource, Some(plain.encode_to_vec()));
}

#[test]
fn a_resource_that_is_too_big_or_points_nowhere_refuses_its_profiles() {
    for (attribute, why) in [
        (kv("k", str_val(&"x".repeat(65 * 1024))), "64 KiB"),
        (
            KeyValue {
                key_strindex: 999,
                ..KeyValue::default()
            },
            "out of range",
        ),
    ] {
        let mut r = Req::new();
        r.resource = Some(Resource {
            attributes: vec![attribute],
            ..Resource::default()
        });
        r.add_cpu(vec![]);
        r.add_cpu(vec![]);
        let (rows, stats) = decode(&r.encode());
        assert!(rows.is_empty());
        assert_eq!(stats.rejected, 2);
        assert!(refusal(&stats).contains(why), "{}", refusal(&stats));
    }
}

#[test]
fn a_service_name_over_1024_bytes_refuses_the_profiles_of_its_resource() {
    let named = |n: usize| {
        Some(Resource {
            attributes: vec![kv("service.name", str_val(&"s".repeat(n)))],
            ..Resource::default()
        })
    };
    let mut r = Req::new();
    r.resource = named(1025);
    let stack = r.stack(&["main"]);
    r.add_cpu(vec![sample(stack, 1)]);
    r.add_cpu(vec![sample(stack, 2)]);
    let mut request = r.request();
    let mut next = request.resource_profiles[0].clone();
    next.resource = named(1024);
    next.scope_profiles[0].profiles.truncate(1);
    request.resource_profiles.push(next);
    let (rows, stats) = decode(&request.encode_to_vec());
    assert_eq!((stats.profiles, stats.rejected, stats.rows), (1, 2, 1));
    assert_eq!(rows.len(), 1);
    assert_eq!(
        refusal(&stats),
        "profile 1 of the request: its service.name is over 1,024 bytes"
    );
}

#[test]
fn a_request_cut_short_is_damaged_and_gives_nothing() {
    let mut r = Req::new();
    let stack = r.stack(&["main"]);
    r.add_cpu(vec![sample(stack, 1)]);
    let bytes = r.encode();
    let decoder = nwdb_otlp::ProfileDecoder::new(nwdb_core::BatchLimits::DEFAULT);
    let error = decoder.decode(&bytes[..bytes.len() - 1]).unwrap_err();
    assert!(matches!(error, nwdb_core::Error::Corrupt(_)), "{error}");
}

#[test]
fn a_mapping_with_nothing_set_is_no_mapping() {
    let (row, _) = one(|r, p| {
        let empty = r.mapping(Mapping::default());
        let l = r.location(Location {
            mapping_index: empty,
            address: 77,
            ..Location::default()
        });
        p.samples[0] = Sample {
            stack_index: r.stack_of(vec![l]),
            values: vec![1],
            ..Sample::default()
        };
    });
    let f = row.frames()[0];
    assert_eq!((f.address, f.address_is_normalised), (77, false));
    assert_eq!((f.mapping_file_name, f.mapping_attrs.len()), ("", 0));
}

fn vf(field: u32, v: u64) -> Vec<u8> {
    [varint(u64::from(field) << 3), varint(v)].concat()
}

#[test]
fn every_repeated_field_may_be_sent_unpacked() {
    let mut r = Req::new();
    let a = r.attr("a", str_val("x"));
    let l = r.named_location(&["leaf"]);
    let root = r.named_location(&["root"]);
    let stack = r.stack_of(vec![l, root]);
    let mut s = sample(stack, 0);
    s.values = vec![5, 6];
    s.timestamps_unix_nano = vec![T0, T0 + 1];
    s.attribute_indices = vec![a, a];
    let mut p = r.cpu(vec![s]);
    p.attribute_indices = vec![a, a];
    r.profiles.push(p.clone());
    let packed = r.encode();

    let time = |t: u64| [varint(5 << 3 | 1), t.to_le_bytes().to_vec()].concat();
    let body = [
        vf(1, stack as u64),
        vf(2, a as u64),
        vf(4, 5),
        time(T0),
        vf(2, a as u64),
        vf(4, 6),
        time(T0 + 1),
    ]
    .concat();
    p.samples.clear();
    p.attribute_indices.clear();
    let mut profile = p.encode_to_vec();
    profile.extend(ld(2, &body));
    profile.extend([vf(11, a as u64), vf(11, a as u64)].concat());
    let mut dict = r.dict.clone();
    dict.stack_table.pop();
    let mut dictionary = dict.encode_to_vec();
    dictionary.extend(ld(7, &[vf(1, l as u64), vf(1, root as u64)].concat()));
    let unpacked = [ld(1, &ld(2, &ld(2, &profile))), ld(2, &dictionary)].concat();

    let (want, stats) = decode(&packed);
    assert_eq!(stats.rejected, 0, "{:?}", stats.rejected_reason);
    assert_eq!(decode(&unpacked).0, want);
    assert_eq!(want[0].names(), ["leaf", "root"]);
    assert_eq!(want[0].values, [5, 6]);
}

#[test]
fn an_inline_key_wins_over_a_key_index_and_a_string_index_of_zero_is_a_reference() {
    let mut r = Req::new();
    let other = r.string("other");
    // A sender without a zero entry: string 0 is a real string.
    r.dict.string_table[0] = "zero".into();
    r.resource = Some(Resource {
        attributes: vec![KeyValue {
            key: "inline".into(),
            key_strindex: other,
            value: Some(any(Value::StringValueStrindex(0))),
        }],
        ..Resource::default()
    });
    r.add_cpu(vec![sample(0, 1)]);
    let (rows, stats) = decode(&r.encode());
    assert_eq!(stats.rejected, 0, "{:?}", stats.rejected_reason);
    let plain = Resource {
        attributes: vec![kv("inline", str_val("zero"))],
        ..Resource::default()
    };
    assert_eq!(rows[0].resource, Some(plain.encode_to_vec()));
}

#[test]
fn an_attribute_with_no_key_and_an_empty_value_message_is_none() {
    let (row, _) = one(|r, p| {
        // What a protobuf library writes for the zero attribute: `12 00`.
        r.dict.attribute_table.push(KeyValueAndUnit {
            value: Some(Default::default()),
            ..KeyValueAndUnit::default()
        });
        p.samples[0].attribute_indices = vec![r.dict.attribute_table.len() as i32 - 1];
    });
    assert!(row.attrs.is_empty(), "{:?}", attributes(&row.attrs));
}

#[test]
fn every_kind_of_name_over_4_kib_is_cut() {
    let long = "n".repeat(5000);
    let (row, stats) = one(|r, p| {
        let long = r.string(&long);
        let mapping = r.mapping(Mapping {
            filename_strindex: long,
            ..Mapping::default()
        });
        r.dict.function_table.push(Function {
            system_name_strindex: long,
            filename_strindex: long,
            ..Function::default()
        });
        let function_index = r.dict.function_table.len() as i32 - 1;
        let l = r.location(Location {
            mapping_index: mapping,
            lines: vec![Line {
                function_index,
                ..Line::default()
            }],
            ..Location::default()
        });
        p.samples[0].stack_index = r.stack_of(vec![l]);
    });
    let f = row.frames()[0];
    let lengths = [f.system_name, f.file_name, f.mapping_file_name].map(str::len);
    assert_eq!(lengths, [4096; 3]);
    assert!(stats.cut_names >= 3);
}

#[test]
fn a_cut_stack_may_end_inside_two_long_inline_chains() {
    let mut r = Req::new();
    let function_index = r.function("f");
    let mut chain = |from: i64| {
        r.location(Location {
            lines: (from..from + 800)
                .map(|line| Line {
                    function_index,
                    line,
                    column: 0,
                })
                .collect(),
            ..Location::default()
        })
    };
    let (leaf, root) = (chain(0), chain(10_000));
    let stack = r.stack_of(vec![leaf, root]);
    r.add_cpu(vec![sample(stack, 1)]);
    let (rows, _) = decode(&r.encode());
    let lines: Vec<i64> = rows[0].frames().iter().map(|f| f.line).collect();
    let want: Vec<i64> = (0..511).chain([0]).chain(10_288..10_800).collect();
    assert_eq!(lines, want);
}

const OVER: &str = "more than its size allows";
const LARGE: usize = 2 << 20;

/// Decodes, and fails when the work was not cut short: uncharged, these
/// requests copy gigabytes.
fn quickly(bytes: &[u8]) -> (Vec<Row>, DecodeStats) {
    let started = std::time::Instant::now();
    let out = decode(bytes);
    let took = started.elapsed();
    assert!(took.as_secs() < 10, "took {took:?}");
    out
}

/// A string of 60 KiB in the table of a request with one good profile. The
/// refused work before that profile must use up the budget, so that it is
/// refused too.
fn long_string() -> (Req, i32) {
    let mut r = Req::new();
    let long = r.string(&"k".repeat(60 * 1024));
    (r, long)
}

#[test]
fn a_refused_resource_is_charged_for_what_it_copied() {
    let (mut r, long) = long_string();
    r.add_cpu(vec![sample(0, 1)]);
    let attribute = ld(1, &vf(3, long as u64));
    let resource = ld(1, &ld(1, &[attribute.clone(), attribute].concat()));
    let mut bytes = resource.repeat(LARGE / resource.len());
    bytes.extend(r.encode());
    let (rows, stats) = quickly(&bytes);
    assert!(rows.is_empty());
    assert!(refusal(&stats).contains(OVER), "{}", refusal(&stats));
}

#[test]
fn a_refused_attribute_is_charged_for_what_it_copied() {
    let (mut r, long) = long_string();
    let n = LARGE / 40;
    for i in 0..n {
        r.dict.attribute_table.push(KeyValueAndUnit {
            key_strindex: long,
            value: Some(any(Value::StringValueStrindex(long))),
            unit_strindex: 0,
        });
        let mut s = sample(0, 1);
        s.attribute_indices = vec![i as i32 + 1];
        r.add_cpu(vec![s]);
    }
    r.add_cpu(vec![sample(0, 1)]);
    let (rows, stats) = quickly(&r.encode());
    assert!(rows.is_empty(), "the good profile was stored");
    assert_eq!(stats.rejected, n as u64 + 1);
}

#[test]
fn attributes_that_are_dropped_from_a_location_are_charged_too() {
    let (mut r, long) = long_string();
    // A key and no value: copied, then left out of the frame.
    r.dict.attribute_table.push(KeyValueAndUnit {
        key_strindex: long,
        ..KeyValueAndUnit::default()
    });
    let n = LARGE / 8;
    let locations = (0..n)
        .map(|_| {
            r.location(Location {
                attribute_indices: vec![1],
                ..Location::default()
            })
        })
        .collect();
    let stack = r.stack_of(locations);
    r.add_cpu(vec![sample(stack, 1)]);
    let (rows, stats) = quickly(&r.encode());
    assert!(rows.is_empty());
    assert!(refusal(&stats).contains(OVER), "{}", refusal(&stats));
}
