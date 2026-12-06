//! Protobuf encodings of OTLP values, small enough to write here, for the columns the engine stores raw.

use nwdb_core::put_varint;

fn varint(v: u64) -> Vec<u8> {
    let mut out = Vec::new();
    put_varint(&mut out, v);
    out
}

/// A length-delimited field.
pub fn ld(field: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = varint(u64::from(field) << 3 | 2);
    out.extend(varint(payload.len() as u64));
    out.extend(payload);
    out
}

fn fixed64(field: u32, v: u64) -> Vec<u8> {
    let mut out = varint(u64::from(field) << 3 | 1);
    out.extend(v.to_le_bytes());
    out
}

fn varint_field(field: u32, v: u64) -> Vec<u8> {
    let mut out = varint(u64::from(field) << 3);
    out.extend(varint(v));
    out
}

/// `AnyValue` of a string.
pub fn string(s: &str) -> Vec<u8> {
    ld(1, s.as_bytes())
}

pub fn boolean(b: bool) -> Vec<u8> {
    varint_field(2, u64::from(b))
}

pub fn int(i: i64) -> Vec<u8> {
    varint_field(3, i as u64)
}

pub fn double(d: f64) -> Vec<u8> {
    fixed64(4, d.to_bits())
}

pub fn bytes(b: &[u8]) -> Vec<u8> {
    ld(7, b)
}

/// `AnyValue` of an array.
pub fn array(values: &[Vec<u8>]) -> Vec<u8> {
    let inner: Vec<u8> = values.iter().flat_map(|v| ld(1, v)).collect();
    ld(5, &inner)
}

/// `AnyValue` of a list of key-value pairs.
pub fn list(pairs: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let inner: Vec<u8> = pairs.iter().flat_map(|(k, v)| ld(1, &kv(k, v))).collect();
    ld(6, &inner)
}

/// One `KeyValue` message.
pub fn kv(key: &str, value: &[u8]) -> Vec<u8> {
    let mut out = ld(1, key.as_bytes());
    out.extend(ld(2, value));
    out
}

/// The `attrs` column: key-value messages, each with its length in front.
pub fn attrs(pairs: &[(&str, Vec<u8>)]) -> Vec<u8> {
    prefixed(pairs.iter().map(|(k, v)| kv(k, v)))
}

/// Messages, each with its length in front.
pub fn prefixed(messages: impl IntoIterator<Item = Vec<u8>>) -> Vec<u8> {
    let mut out = Vec::new();
    for m in messages {
        out.extend(varint(m.len() as u64));
        out.extend(m);
    }
    out
}

/// A `Resource`: attributes in field 1, the dropped count in field 2.
pub fn resource(pairs: &[(&str, Vec<u8>)], dropped: u64) -> Vec<u8> {
    let mut out: Vec<u8> = pairs.iter().flat_map(|(k, v)| ld(1, &kv(k, v))).collect();
    if dropped != 0 {
        out.extend(varint_field(2, dropped));
    }
    out
}

/// An `InstrumentationScope`: name, version and attributes in field 3.
pub fn scope(name: &str, version: &str, pairs: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut out = ld(1, name.as_bytes());
    out.extend(ld(2, version.as_bytes()));
    out.extend(pairs.iter().flat_map(|(k, v)| ld(3, &kv(k, v))));
    out
}

/// The `events` column of the given events: `(time, name, attributes)`.
pub type Event<'a> = (u64, &'a str, Vec<(&'a str, Vec<u8>)>);

pub fn events(items: &[Event<'_>]) -> Vec<u8> {
    prefixed(items.iter().map(|(time, name, pairs)| {
        let mut m = fixed64(1, *time);
        m.extend(ld(2, name.as_bytes()));
        m.extend(pairs.iter().flat_map(|(k, v)| ld(3, &kv(k, v))));
        m
    }))
}

/// The `links` column of the given links: `(trace id, span id, state)`.
pub fn links(items: &[([u8; 16], [u8; 8], &str)]) -> Vec<u8> {
    prefixed(items.iter().map(|(t, s, state)| {
        let mut m = ld(1, t);
        m.extend(ld(2, s));
        m.extend(ld(3, state.as_bytes()));
        m.extend(ld(4, &kv("link.k", &string("link.v"))));
        m
    }))
}

/// The `exemplars` column of the given exemplars: `(time, value, trace id, span id)`.
pub fn exemplars(items: &[(u64, f64, [u8; 16], [u8; 8])]) -> Vec<u8> {
    prefixed(items.iter().map(|(time, value, t, s)| {
        let mut m = fixed64(2, *time);
        m.extend(fixed64(3, value.to_bits()));
        m.extend(ld(4, s));
        m.extend(ld(5, t));
        m.extend(ld(7, &kv("ex.k", &int(7))));
        m
    }))
}
