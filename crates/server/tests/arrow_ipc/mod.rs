//! Arrow IPC payloads built by hand, for OpenTelemetry Arrow batches that the
//! fixtures do not have. The server's tests have no Arrow IPC writer among
//! their dependencies (`arrow-ipc` is a dependency of the otap crate only), so
//! the flatbuffers of the IPC metadata are written here: only the tables and
//! fields the decoder reads. A test file that uses it has `mod arrow_ipc;`.
#![allow(dead_code)]

use nwdb_testkit::proto::{ld, varint};

// ---- flatbuffers, written front to back ----

enum Fb {
    /// A table: (slot, value) for each field that is set.
    Table(Vec<(u16, Val)>),
    Str(String),
    /// A vector of tables.
    Tables(Vec<Fb>),
    /// A vector of structs of two `i64` (`FieldNode`, `Buffer`).
    Pairs(Vec<(i64, i64)>),
}

enum Val {
    U8(u8),
    I16(i16),
    I32(i32),
    I64(i64),
    Ref(Fb),
}

impl Val {
    fn size(&self) -> usize {
        match self {
            Val::U8(_) => 1,
            Val::I16(_) => 2,
            Val::I32(_) | Val::Ref(_) => 4,
            Val::I64(_) => 8,
        }
    }
}

fn pad(out: &mut Vec<u8>, align: usize) {
    while !out.len().is_multiple_of(align) {
        out.push(0);
    }
}

/// Sets the forward offset at `at` to point at `target`.
fn patch(out: &mut [u8], at: usize, target: usize) {
    let off = u32::try_from(target - at).unwrap();
    out[at..at + 4].copy_from_slice(&off.to_le_bytes());
}

/// Writes `fb` at the end of `out`; returns the position a reference to it
/// points at. Everything a table refers to is written after it, so every
/// offset points forward.
fn write(out: &mut Vec<u8>, fb: Fb) -> usize {
    match fb {
        Fb::Str(s) => {
            pad(out, 4);
            let at = out.len();
            out.extend_from_slice(&(s.len() as u32).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
            out.push(0);
            at
        }
        Fb::Pairs(pairs) => {
            // The elements must be 8-aligned, after the 4-byte length.
            while out.len() % 8 != 4 {
                out.push(0);
            }
            let at = out.len();
            out.extend_from_slice(&(pairs.len() as u32).to_le_bytes());
            for (a, b) in pairs {
                out.extend_from_slice(&a.to_le_bytes());
                out.extend_from_slice(&b.to_le_bytes());
            }
            at
        }
        Fb::Tables(items) => {
            pad(out, 4);
            let at = out.len();
            out.extend_from_slice(&(items.len() as u32).to_le_bytes());
            let mut slots = Vec::new();
            for _ in 0..items.len() {
                slots.push(out.len());
                out.extend_from_slice(&[0; 4]);
            }
            for (slot, item) in slots.into_iter().zip(items) {
                let target = write(out, item);
                patch(out, slot, target);
            }
            at
        }
        Fb::Table(mut fields) => {
            // The table starts 8-aligned with its offset to the vtable; the
            // fields follow, widest first, each aligned to its size.
            fields.sort_by_key(|(_, v)| std::cmp::Reverse(v.size()));
            let mut pos = 4usize;
            let mut at = Vec::new();
            for (_, v) in &fields {
                pos = pos.next_multiple_of(v.size());
                at.push(pos);
                pos += v.size();
            }
            let len = pos;
            let slots = fields
                .iter()
                .map(|(i, _)| usize::from(*i) + 1)
                .max()
                .unwrap_or(0);
            let mut vt = vec![0u16; 2 + slots];
            vt[0] = (2 * (2 + slots)) as u16;
            vt[1] = len as u16;
            for ((i, _), p) in fields.iter().zip(&at) {
                vt[2 + usize::from(*i)] = *p as u16;
            }
            pad(out, 2);
            let vt_at = out.len();
            for x in vt {
                out.extend_from_slice(&x.to_le_bytes());
            }
            pad(out, 8);
            let start = out.len();
            out.extend_from_slice(&((start - vt_at) as i32).to_le_bytes());
            out.resize(start + len, 0);
            let mut refs = Vec::new();
            for ((_, v), p) in fields.into_iter().zip(at) {
                let p = start + p;
                match v {
                    Val::U8(x) => out[p] = x,
                    Val::I16(x) => out[p..p + 2].copy_from_slice(&x.to_le_bytes()),
                    Val::I32(x) => out[p..p + 4].copy_from_slice(&x.to_le_bytes()),
                    Val::I64(x) => out[p..p + 8].copy_from_slice(&x.to_le_bytes()),
                    Val::Ref(fb) => refs.push((p, fb)),
                }
            }
            for (p, fb) in refs {
                let target = write(out, fb);
                patch(out, p, target);
            }
            start
        }
    }
}

fn finish(root: Fb) -> Vec<u8> {
    let mut out = vec![0u8; 4];
    let target = write(&mut out, root);
    patch(&mut out, 0, target);
    pad(&mut out, 8);
    out
}

fn table(fields: Vec<(u16, Val)>) -> Fb {
    Fb::Table(fields)
}

fn r(fb: Fb) -> Val {
    Val::Ref(fb)
}

// ---- columns ----

/// The Arrow type of a column.
#[derive(Clone, Copy)]
pub enum Ty {
    U8,
    U16,
    /// Nanoseconds, no time zone.
    Ts,
    Utf8,
    Struct,
    /// `Dictionary(UInt8, Utf8)` with this dictionary id.
    DictUtf8(i64),
}

/// A column with its rows and its body buffers (validity omitted: no nulls).
pub struct Col {
    pub name: String,
    pub ty: Ty,
    pub rows: usize,
    pub buffers: Vec<Vec<u8>>,
    pub children: Vec<Col>,
}

pub fn u8s(name: &str, v: Vec<u8>) -> Col {
    Col {
        name: name.into(),
        ty: Ty::U8,
        rows: v.len(),
        buffers: vec![v],
        children: Vec::new(),
    }
}

pub fn u16s(name: &str, v: Vec<u16>) -> Col {
    Col {
        name: name.into(),
        ty: Ty::U16,
        rows: v.len(),
        buffers: vec![v.iter().flat_map(|x| x.to_le_bytes()).collect()],
        children: Vec::new(),
    }
}

pub fn times(name: &str, v: Vec<i64>) -> Col {
    Col {
        name: name.into(),
        ty: Ty::Ts,
        rows: v.len(),
        buffers: vec![v.iter().flat_map(|x| x.to_le_bytes()).collect()],
        children: Vec::new(),
    }
}

/// `n` copies of the string `s`.
pub fn strings(name: &str, s: &[u8], n: usize) -> Col {
    let mut offsets = Vec::with_capacity(4 * (n + 1));
    for i in 0..=n {
        offsets.extend_from_slice(&((i * s.len()) as i32).to_le_bytes());
    }
    Col {
        name: name.into(),
        ty: Ty::Utf8,
        rows: n,
        buffers: vec![offsets, s.repeat(n)],
        children: Vec::new(),
    }
}

/// Dictionary keys (one byte each) into dictionary `id` of strings.
pub fn dict_keys(name: &str, id: i64, keys: Vec<u8>) -> Col {
    Col {
        name: name.into(),
        ty: Ty::DictUtf8(id),
        rows: keys.len(),
        buffers: vec![keys],
        children: Vec::new(),
    }
}

pub fn structure(name: &str, rows: usize, children: Vec<Col>) -> Col {
    Col {
        name: name.into(),
        ty: Ty::Struct,
        rows,
        buffers: Vec::new(),
        children,
    }
}

fn int(bits: i32) -> Fb {
    table(vec![(0, Val::I32(bits)), (1, Val::U8(0))])
}

fn field(c: &Col) -> Fb {
    // Type union: Int 2, Utf8 5, Timestamp 10, Struct_ 13.
    let (tt, t) = match c.ty {
        Ty::U8 => (2, int(8)),
        Ty::U16 => (2, int(16)),
        Ty::Ts => (10, table(vec![(0, Val::I16(3))])),
        Ty::Utf8 | Ty::DictUtf8(_) => (5, table(vec![])),
        Ty::Struct => (13, table(vec![])),
    };
    let mut f = vec![
        (0, r(Fb::Str(c.name.clone()))),
        (1, Val::U8(1)),
        (2, Val::U8(tt)),
        (3, r(t)),
        (5, r(Fb::Tables(c.children.iter().map(field).collect()))),
    ];
    if let Ty::DictUtf8(id) = c.ty {
        f.push((4, r(table(vec![(0, Val::I64(id)), (1, r(int(8)))]))));
    }
    table(f)
}

/// The nodes and the buffers of `cols`, depth first, as IPC lays them out.
fn flatten(cols: &[Col], nodes: &mut Vec<(i64, i64)>, bufs: &mut Vec<Vec<u8>>) {
    for c in cols {
        nodes.push((c.rows as i64, 0));
        // Validity: empty, there are no nulls.
        bufs.push(Vec::new());
        bufs.extend(c.buffers.iter().cloned());
        flatten(&c.children, nodes, bufs);
    }
}

/// One encapsulated IPC message: continuation, metadata length, metadata
/// padded to 8, body.
fn message(header_type: u8, header: Fb, body: &[u8]) -> Vec<u8> {
    let meta = finish(table(vec![
        (0, Val::I16(4)),
        (1, Val::U8(header_type)),
        (2, r(header)),
        (3, Val::I64(body.len() as i64)),
    ]));
    let mut out = Vec::with_capacity(8 + meta.len() + body.len());
    out.extend_from_slice(&u32::MAX.to_le_bytes());
    out.extend_from_slice(&(meta.len() as i32).to_le_bytes());
    out.extend_from_slice(&meta);
    out.extend_from_slice(body);
    out
}

/// A record batch header and its body. With `zstd`, every buffer that is not
/// empty is compressed, as `payload_compression: zstd` does it.
fn batch(rows: usize, cols: &[Col], zstd: bool) -> (Fb, Vec<u8>) {
    let mut nodes = Vec::new();
    let mut bufs = Vec::new();
    flatten(cols, &mut nodes, &mut bufs);
    let mut body = Vec::new();
    let mut places = Vec::new();
    for b in bufs {
        let at = body.len();
        if !b.is_empty() {
            if zstd {
                body.extend_from_slice(&(b.len() as i64).to_le_bytes());
                body.extend(zstd::stream::encode_all(b.as_slice(), 1).unwrap());
            } else {
                body.extend_from_slice(&b);
            }
        }
        places.push((at as i64, (body.len() - at) as i64));
        pad(&mut body, 8);
    }
    let mut fields = vec![
        (0, Val::I64(rows as i64)),
        (1, r(Fb::Pairs(nodes))),
        (2, r(Fb::Pairs(places))),
    ];
    if zstd {
        // BodyCompression { codec: ZSTD }.
        fields.push((3, r(table(vec![(0, Val::U8(1))]))));
    }
    (table(fields), body)
}

/// The IPC stream of one payload in its first message: the schema of `cols`,
/// a dictionary batch for each of `dicts` (id, values), and the record batch.
pub fn payload(rows: usize, cols: &[Col], dicts: &[(i64, Vec<&[u8]>)], zstd: bool) -> Vec<u8> {
    let schema = table(vec![(1, r(Fb::Tables(cols.iter().map(field).collect())))]);
    let mut out = message(1, schema, &[]);
    for (id, values) in dicts {
        let mut offsets = vec![0u8; 4];
        let mut data = Vec::new();
        for v in values {
            data.extend_from_slice(v);
            offsets.extend_from_slice(&(data.len() as i32).to_le_bytes());
        }
        let col = Col {
            name: String::new(),
            ty: Ty::Utf8,
            rows: values.len(),
            buffers: vec![offsets, data],
            children: Vec::new(),
        };
        let (rb, body) = batch(values.len(), &[col], zstd);
        let header = table(vec![(0, Val::I64(*id)), (1, r(rb)), (2, Val::U8(0))]);
        out.extend(message(2, header, &body));
    }
    let (rb, body) = batch(rows, cols, zstd);
    out.extend(message(3, rb, &body));
    out
}

pub const RESOURCE_ATTRS: u64 = 1;
pub const LOGS: u64 = 30;
pub const LOG_ATTRS: u64 = 31;

/// A `BatchArrowRecords` with this batch id and these payloads (type, IPC
/// stream). The schema id of each payload is its type.
pub fn records(id: i64, payloads: &[(u64, Vec<u8>)]) -> Vec<u8> {
    let mut m = [vec![0x08], varint(id as u64)].concat();
    for (ty, record) in payloads {
        let p = [
            ld(1, ty.to_string().as_bytes()),
            [vec![0x10], varint(*ty)].concat(),
            ld(3, record),
        ]
        .concat();
        m.extend(ld(2, &p));
    }
    m
}

/// A logs batch of `rows` log records that have no column at all: no time,
/// no body, no resource. The message is a few hundred bytes and declares no
/// IPC data.
pub fn empty_logs(id: i64, rows: usize) -> Vec<u8> {
    records(id, &[(LOGS, payload(rows, &[], &[], false))])
}

/// `rows` log records at `time`, each with one attribute whose value is the
/// one value of dictionary 0, `value` bytes long. Compressed on the wire, the
/// message is a few kilobytes whatever `value` is; as OTLP each record is
/// `value` bytes and some.
pub fn logs_with_large_attribute(id: i64, rows: usize, value: usize, time: i64) -> Vec<u8> {
    // Ids and parent ids as running sums: 0, 1, 2, ...
    let steps: Vec<u8> = (0..rows).map(|i| u8::from(i > 0)).collect();
    let v = vec![b'v'; value];
    let attrs = payload(
        rows,
        &[
            u8s("parent_id", steps.clone()),
            strings("key", b"k", rows),
            u8s("type", vec![1; rows]),
            dict_keys("str", 0, vec![0; rows]),
        ],
        &[(0, vec![v.as_slice()])],
        true,
    );
    let logs = payload(
        rows,
        &[
            u16s("id", steps.iter().map(|s| u16::from(*s)).collect()),
            times("time_unix_nano", vec![time; rows]),
        ],
        &[],
        true,
    );
    records(id, &[(LOGS, logs), (LOG_ATTRS, attrs)])
}
