//! The series id depends on what the attributes mean, not on how they are
//! encoded: requests are built byte by byte here, so the encoding is ours.

mod common;
#[path = "common/metrics_wire.rs"]
mod mw;

use mw::*;
use nwdb_core::BatchLimits;
use nwdb_otlp::MetricDecoder;

fn ld(tag: u8, body: &[u8]) -> Vec<u8> {
    assert!(body.len() < 128);
    let mut v = vec![tag, body.len() as u8];
    v.extend_from_slice(body);
    v
}

/// `AnyValue` with a string member.
fn any_s(s: &str) -> Vec<u8> {
    ld(0x0a, s.as_bytes())
}

/// `AnyValue` with an int member.
fn any_i(n: u8) -> Vec<u8> {
    vec![0x18, n]
}

/// A `KeyValue`, ascending: key, then value.
fn kv_asc(k: &str, v: &[u8]) -> Vec<u8> {
    [ld(0x0a, k.as_bytes()), ld(0x12, v)].concat()
}

/// The same `KeyValue` as the Collector's marshaller writes it: value first.
fn kv_desc(k: &str, v: &[u8]) -> Vec<u8> {
    [ld(0x12, v), ld(0x0a, k.as_bytes())].concat()
}

/// An `AnyValue` holding a `KeyValueList` of the given entries.
fn any_list(entries: &[Vec<u8>]) -> Vec<u8> {
    let body: Vec<u8> = entries.iter().flat_map(|e| ld(0x0a, e)).collect();
    ld(0x32, &body)
}

fn any_array(items: &[Vec<u8>]) -> Vec<u8> {
    let body: Vec<u8> = items.iter().flat_map(|e| ld(0x0a, e)).collect();
    ld(0x2a, &body)
}

/// A request of one int gauge point whose resource, scope and point carry the
/// given `KeyValue` bytes exactly as written.
fn raw_request(res: &[Vec<u8>], scope: &[Vec<u8>], point: &[Vec<u8>]) -> Vec<u8> {
    let attrs =
        |tag: u8, kvs: &[Vec<u8>]| -> Vec<u8> { kvs.iter().flat_map(|k| ld(tag, k)).collect() };
    let mut dp = attrs(0x3a, point);
    dp.extend_from_slice(&[0x19, 1, 0, 0, 0, 0, 0, 0, 0, 0x31, 5, 0, 0, 0, 0, 0, 0, 0]);
    let gauge = ld(0x0a, &dp);
    let metric = [ld(0x0a, b"m"), ld(0x2a, &gauge)].concat();
    let scope_msg = [ld(0x0a, b"lib"), attrs(0x1a, scope)].concat();
    let sm = [ld(0x0a, &scope_msg), ld(0x12, &metric)].concat();
    let rm = [ld(0x0a, &attrs(0x0a, res)), ld(0x12, &sm)].concat();
    ld(0x0a, &rm)
}

fn raw_id(res: &[Vec<u8>], scope: &[Vec<u8>], point: &[Vec<u8>]) -> [u8; 16] {
    let bytes = raw_request(res, scope, point);
    let (batches, s) = MetricDecoder::new(BatchLimits::DEFAULT)
        .decode_with_stats(&bytes)
        .unwrap();
    assert_eq!((s.rows, s.rejected), (1, 0));
    ids_of(&batches)[0]
}

/// The id with `kvs` at level 0 (resource), 1 (scope) or 2 (point), and a
/// fixed attribute at the other two.
fn id_at(level: usize, kvs: &[Vec<u8>]) -> [u8; 16] {
    let fixed = [kv_asc("fixed", &any_s("x"))];
    let pick = |l: usize| {
        if l == level {
            kvs.to_vec()
        } else {
            fixed.to_vec()
        }
    };
    raw_id(&pick(0), &pick(1), &pick(2))
}

fn hex_of(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[test]
fn one_attribute_has_one_series_id_whatever_its_encoding() {
    // The bytes of the Collector's marshaller, as seen in the field.
    assert_eq!(hex_of(&kv_desc("k", &any_s("v"))), "12030a01760a016b");
    let b = kv_asc("b", &any_s("2"));
    for level in 0..3 {
        let want = id_at(level, &[kv_asc("k", &any_s("v")), b.clone()]);
        for (what, other) in [
            ("descending", kv_desc("k", &any_s("v"))),
            (
                "long varints",
                [vec![0x8a, 0x00, 0x81, 0x00, b'k'], ld(0x12, &any_s("v"))].concat(),
            ),
            (
                "unknown fields",
                [vec![0x78, 5], kv_asc("k", &any_s("v")), ld(0x7a, b"zz")].concat(),
            ),
            (
                "repeated fields",
                [kv_asc("z", &any_s("q")), kv_asc("k", &any_s("v"))].concat(),
            ),
            (
                "replaced and unknown members of the value",
                [
                    ld(0x0a, b"k"),
                    ld(0x12, &[any_i(7), any_s("v"), vec![0x78, 1]].concat()),
                ]
                .concat(),
            ),
        ] {
            assert_eq!(
                id_at(level, &[other.clone(), b.clone()]),
                want,
                "{what}, level {level}"
            );
            assert_eq!(
                id_at(level, &[b.clone(), other]),
                want,
                "{what} reordered, level {level}"
            );
        }
        for (what, other) in [
            ("value", kv_asc("k", &any_s("w"))),
            ("value type", kv_asc("k", &any_i(b'v'))),
            ("key", kv_asc("j", &any_s("v"))),
        ] {
            assert_ne!(
                id_at(level, &[other, b.clone()]),
                want,
                "{what}, level {level}"
            );
        }
        // string "1" and int 1 differ
        assert_ne!(
            id_at(level, &[kv_asc("k", &any_s("\u{1}"))]),
            id_at(level, &[kv_asc("k", &any_i(1))])
        );
    }
}

#[test]
fn nested_values_are_canonical_but_keep_their_order() {
    let (e1, e2) = (kv_asc("a", &any_s("1")), kv_asc("b", &any_i(2)));
    let (d1, d2) = (kv_desc("a", &any_s("1")), kv_desc("b", &any_i(2)));
    for level in 0..3 {
        let want = id_at(level, &[kv_asc("l", &any_list(&[e1.clone(), e2.clone()]))]);
        assert_eq!(
            id_at(level, &[kv_desc("l", &any_list(&[d1.clone(), d2.clone()]))]),
            want
        );
        assert_ne!(
            id_at(level, &[kv_asc("l", &any_list(&[e2.clone(), e1.clone()]))]),
            want
        );
        assert_ne!(
            id_at(level, &[kv_asc("l", &any_array(&[any_s("x"), any_i(1)]))]),
            id_at(level, &[kv_asc("l", &any_array(&[any_i(1), any_s("x")]))])
        );
    }
}

#[test]
fn attributes_with_an_empty_key_or_an_unset_value_take_no_part_in_the_identity() {
    let a = kv_asc("a", &any_s("1"));
    for level in 0..3 {
        let want = id_at(level, std::slice::from_ref(&a));
        for (what, extra) in [
            ("empty key", kv_asc("", &any_s("v"))),
            ("no key, no value", vec![]),
            ("unset value", kv_asc("k", &[])),
            ("no value", ld(0x0a, b"k")),
            ("value with only an unknown field", kv_asc("k", &[0x78, 1])),
        ] {
            assert_eq!(
                id_at(level, &[a.clone(), extra]),
                want,
                "{what}, level {level}"
            );
        }
    }
}

/// Computed by the code before the attributes were put in canonical form.
#[test]
fn id_of_an_ascending_series_is_pinned() {
    let id = raw_id(
        &[
            kv_asc("service.name", &any_s("svc")),
            kv_asc("n", &any_i(3)),
        ],
        &[kv_asc("s", &any_s("t"))],
        &[kv_asc("route", &any_s("/a")), kv_asc("code", &any_i(72))],
    );
    assert_eq!(hex(&id), "ccd7d1fa12c1f58109ce07fb86485d20");
}
