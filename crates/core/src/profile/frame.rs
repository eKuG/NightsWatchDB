//! Frames and stacks: their encoding, their identity and the rules derived
//! from them.
//!
//! A frame is one (location, line) pair; a location without lines is one
//! frame; the lines of one location are an inline chain and every line but
//! the last is marked `inlined`. A stack is a list of frames, leaf first.
//!
//! # Encoding of a frame
//!
//! A version byte, the identity fields, then the fields that are stored but
//! are not part of the identity. Strings and byte fields are a `u32` length
//! followed by the bytes, integers are fixed width, everything little-endian.
//!
//! ```text
//! version u8 = 1
//! identity: function_name, system_name, file_name, start_line i64, line i64,
//!           column i64, inlined u8, mapping_file_name, mapping_attrs,
//!           address_is_normalised u8, address u64, location_attrs
//! outside:  raw_address u64, memory_start u64, memory_limit u64,
//!           file_offset u64
//! ```
//!
//! # Identity
//!
//! `frame_id` is the XXH3-128 hash (big-endian) of the version byte and the
//! identity fields, which is a prefix of the encoding. `stack_id` is the
//! XXH3-128 hash of a version byte and the frame ids in order. Both are
//! written to disk, so neither the bytes hashed nor the hash may change.
//!
//! # Attribute bytes
//!
//! `mapping_attrs` and `location_attrs` are OTLP `KeyValue` messages, each
//! preceded by its length as a protobuf varint (the framing of the `attrs`
//! column) and sorted by their bytes. Each message is canonical: the key,
//! then the value, minimal varints; an attribute without a value is left out.
//! No count goes before the list, unlike the list the metric series ids hash.
//! The identity hashes these bytes as given, so whoever builds a [`Frame`]
//! must produce this form.
//!
//! `mapping_attrs` holds no attribute whose key starts with
//! `pprof.mapping.has_`. Those say what one export managed to symbolise, not
//! what the code is, and change between two exports of the same program.

use crate::{Error, Result, put_varint};
use twox_hash::XxHash3_128;

/// Version byte of an encoded frame and of the bytes a frame id is made of.
const FRAME_VERSION: u8 = 1;
/// Version byte of the bytes a stack id is made of.
const STACK_VERSION: u8 = 1;
/// The function name of the marker frame.
const TRUNCATED: &str = "[truncated]";

/// One frame of a stack, borrowing its strings and attribute bytes.
///
/// The default is a frame with every field empty or zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Frame<'a> {
    /// Name of the function, empty if unknown.
    pub function_name: &'a str,
    /// Name of the function as the system knows it (mangled), or empty.
    pub system_name: &'a str,
    /// Source file, or empty.
    pub file_name: &'a str,
    /// Line on which the function starts, 0 if unknown.
    pub start_line: i64,
    /// Source line, 0 if unknown.
    pub line: i64,
    /// Source column, 0 if unknown.
    pub column: i64,
    /// True for every line of an inline chain but the last.
    pub inlined: bool,
    /// File name of the mapping, or empty.
    pub mapping_file_name: &'a str,
    /// All attributes of the mapping, canonical and sorted.
    pub mapping_attrs: &'a [u8],
    /// Whether `address` was normalised by [`normalise_address`].
    pub address_is_normalised: bool,
    /// The address that identifies the frame.
    pub address: u64,
    /// Attributes of the location, canonical and sorted.
    pub location_attrs: &'a [u8],
    /// The address as sent. Not part of the identity, nor are the next three.
    pub raw_address: u64,
    /// Start of the mapping in memory.
    pub memory_start: u64,
    /// End (exclusive) of the mapping in memory.
    pub memory_limit: u64,
    /// Offset of the mapping in its file.
    pub file_offset: u64,
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    // Every field comes from a message of far less than 4 GiB.
    let len = u32::try_from(bytes.len()).expect("a field is under 4 GiB");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
}

/// Reads the fields of an encoded record; every failure is an error.
pub(crate) struct Reader<'a> {
    rest: &'a [u8],
    what: &'static str,
}

impl<'a> Reader<'a> {
    /// Starts after checking the version byte.
    pub(crate) fn new(what: &'static str, bytes: &'a [u8], version: u8) -> Result<Self> {
        let mut r = Self { rest: bytes, what };
        if r.u8()? != version {
            return Err(r.bad("unknown version"));
        }
        Ok(r)
    }

    pub(crate) fn bad(&self, why: &str) -> Error {
        Error::invalid_argument(format!("{}: {why}", self.what))
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (head, rest) = self
            .rest
            .split_at_checked(n)
            .ok_or_else(|| self.bad("cut short"))?;
        self.rest = rest;
        Ok(head)
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut out = [0; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    pub(crate) fn bool(&mut self) -> Result<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(self.bad("a flag is not 0 or 1")),
        }
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    pub(crate) fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    pub(crate) fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.u32()?;
        self.take(n as usize)
    }

    pub(crate) fn str(&mut self) -> Result<&'a str> {
        let bytes = self.bytes()?;
        std::str::from_utf8(bytes).map_err(|_| self.bad("a string is not UTF-8"))
    }

    pub(crate) fn end(&self) -> Result<()> {
        if self.rest.is_empty() {
            Ok(())
        } else {
            Err(self.bad("bytes after the end"))
        }
    }
}

impl<'a> Frame<'a> {
    /// The marker put where frames were cut from a stack that was too deep.
    pub fn truncated() -> Frame<'static> {
        Frame {
            function_name: TRUNCATED,
            ..Frame::default()
        }
    }

    fn encode_identity(&self, out: &mut Vec<u8>) {
        out.push(FRAME_VERSION);
        put_bytes(out, self.function_name.as_bytes());
        put_bytes(out, self.system_name.as_bytes());
        put_bytes(out, self.file_name.as_bytes());
        out.extend_from_slice(&self.start_line.to_le_bytes());
        out.extend_from_slice(&self.line.to_le_bytes());
        out.extend_from_slice(&self.column.to_le_bytes());
        out.push(u8::from(self.inlined));
        put_bytes(out, self.mapping_file_name.as_bytes());
        put_bytes(out, self.mapping_attrs);
        out.push(u8::from(self.address_is_normalised));
        out.extend_from_slice(&self.address.to_le_bytes());
        put_bytes(out, self.location_attrs);
    }

    /// Appends the encoded frame to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        self.encode_identity(out);
        for n in [
            self.raw_address,
            self.memory_start,
            self.memory_limit,
            self.file_offset,
        ] {
            out.extend_from_slice(&n.to_le_bytes());
        }
    }

    /// Reads a frame written by [`encode`](Self::encode), which must be the
    /// whole of `bytes`.
    pub fn decode(bytes: &'a [u8]) -> Result<Self> {
        Ok(Self::decode_split(bytes)?.0)
    }

    /// [`decode`](Self::decode), with the identity prefix of `bytes`.
    pub(crate) fn decode_split(bytes: &'a [u8]) -> Result<(Self, &'a [u8])> {
        let mut r = Reader::new("frame", bytes, FRAME_VERSION)?;
        let mut frame = Frame {
            function_name: r.str()?,
            system_name: r.str()?,
            file_name: r.str()?,
            start_line: r.i64()?,
            line: r.i64()?,
            column: r.i64()?,
            inlined: r.bool()?,
            mapping_file_name: r.str()?,
            mapping_attrs: r.bytes()?,
            address_is_normalised: r.bool()?,
            address: r.u64()?,
            location_attrs: r.bytes()?,
            ..Frame::default()
        };
        let identity = &bytes[..bytes.len() - r.rest.len()];
        frame.raw_address = r.u64()?;
        frame.memory_start = r.u64()?;
        frame.memory_limit = r.u64()?;
        frame.file_offset = r.u64()?;
        r.end()?;
        Ok((frame, identity))
    }
}

pub(crate) fn hash(bytes: &[u8]) -> [u8; 16] {
    XxHash3_128::oneshot(bytes).to_be_bytes()
}

/// The 128-bit identity of a frame.
pub fn frame_id(frame: &Frame<'_>) -> [u8; 16] {
    let mut bytes = Vec::new();
    frame.encode_identity(&mut bytes);
    hash(&bytes)
}

/// The 128-bit identity of a stack, from the ids of its frames, leaf first.
/// The empty stack has the id of the version byte alone.
pub fn stack_id(frame_ids: &[[u8; 16]]) -> [u8; 16] {
    let mut bytes = Vec::with_capacity(1 + 16 * frame_ids.len());
    bytes.push(STACK_VERSION);
    bytes.extend_from_slice(frame_ids.as_flattened());
    hash(&bytes)
}

/// The address that identifies a frame, and whether it was normalised.
///
/// `mapping_set` means the mapping has a file name or at least one attribute:
/// a relative address identifies code only together with what it is relative
/// to, so two anonymous mappings must keep their raw addresses apart. When it
/// is set, `address` is not 0 (which means "not available") and `address`
/// lies in `[memory_start, memory_limit)`, the result is `address -
/// memory_start + file_offset`, the same wherever the file was loaded. A
/// `memory_limit` of 0 with a non-zero `memory_start` means no upper bound.
/// Otherwise, or if the sum does not fit 64 bits, it is `address` unchanged.
pub fn normalise_address(
    address: u64,
    memory_start: u64,
    memory_limit: u64,
    file_offset: u64,
    mapping_set: bool,
) -> (u64, bool) {
    if mapping_set
        && address != 0
        && address >= memory_start
        && (address < memory_limit || (memory_limit == 0 && memory_start != 0))
        && let Some(n) = (address - memory_start).checked_add(file_offset)
    {
        return (n, true);
    }
    (address, false)
}

fn take_varint(bytes: &mut &[u8]) -> Option<u64> {
    let mut n = 0u64;
    for shift in (0..64).step_by(7) {
        let (&b, rest) = bytes.split_first()?;
        *bytes = rest;
        n |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            return Some(n);
        }
    }
    None
}

fn take_len<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = usize::try_from(take_varint(bytes)?).ok()?;
    let (head, rest) = bytes.split_at_checked(n)?;
    *bytes = rest;
    Some(head)
}

/// The last length-delimited field `number` of a protobuf message.
fn len_field(mut message: &[u8], number: u64) -> Option<&[u8]> {
    let mut found = None;
    while !message.is_empty() {
        let tag = take_varint(&mut message)?;
        match tag & 7 {
            0 => drop(take_varint(&mut message)?),
            1 => message = message.get(8..)?,
            2 => {
                let value = take_len(&mut message)?;
                if tag >> 3 == number {
                    found = Some(value);
                }
            }
            5 => message = message.get(4..)?,
            _ => return None,
        }
    }
    found
}

/// The non-empty string value of attribute `key` in canonical attribute bytes.
/// Bytes that do not parse hold no attribute.
fn string_attribute<'a>(mut attrs: &'a [u8], key: &str) -> Option<&'a str> {
    while !attrs.is_empty() {
        let kv = take_len(&mut attrs)?;
        if len_field(kv, 1) == Some(key.as_bytes()) {
            let value = len_field(len_field(kv, 2)?, 1)?;
            return std::str::from_utf8(value).ok().filter(|v| !v.is_empty());
        }
    }
    None
}

/// The build id of a mapping with the kind as prefix: `gnu:`, else `go:`,
/// else `htlhash:`, from the `process.executable.build_id.*` attributes.
pub fn build_id(mapping_attrs: &[u8]) -> Option<String> {
    ["gnu", "go", "htlhash"].iter().find_map(|kind| {
        let key = format!("process.executable.build_id.{kind}");
        string_attribute(mapping_attrs, &key).map(|id| format!("{kind}:{id}"))
    })
}

/// What names a frame, by the first of: function name, system name, a place
/// in a mapping, frame type, nothing.
enum Named<'a> {
    Name(&'a str),
    Place,
    Type(&'a str),
    Unknown,
}

fn named<'a>(f: &Frame<'a>) -> Named<'a> {
    let mapped = !f.mapping_file_name.is_empty() || !f.mapping_attrs.is_empty();
    if !f.function_name.is_empty() {
        Named::Name(f.function_name)
    } else if !f.system_name.is_empty() {
        Named::Name(f.system_name)
    } else if mapped && (f.address_is_normalised || f.address != 0) {
        Named::Place
    } else if let Some(t) = string_attribute(f.location_attrs, "profile.frame.type") {
        Named::Type(t)
    } else {
        Named::Unknown
    }
}

/// The text shown for a frame: its function name; else its system name; else
/// `<mapping file base name>+0x<address in hex>` (a frame with a mapping and
/// an address that is normalised or not 0; without a base name the whole file
/// name, then the build id, then `[unknown mapping]`); else
/// `[<profile.frame.type>]`; else `[unknown]`.
pub fn frame_label(frame: &Frame<'_>) -> String {
    match named(frame) {
        Named::Name(name) => name.to_string(),
        Named::Place => {
            let file = frame.mapping_file_name;
            let base = file.rsplit(['/', '\\']).next().unwrap_or(file);
            let name = match [base, file].into_iter().find(|n| !n.is_empty()) {
                Some(name) => name.to_string(),
                None => {
                    build_id(frame.mapping_attrs).unwrap_or_else(|| "[unknown mapping]".to_string())
                }
            };
            format!("{name}+0x{:x}", frame.address)
        }
        Named::Type(t) => format!("[{t}]"),
        Named::Unknown => "[unknown]".to_string(),
    }
}

/// The bytes by which reads merge frames: equal keys are one node. It follows
/// the rule of [`frame_label`] but is not the label: a place is told apart by
/// the whole mapping identity (file name and attributes) and the address. It
/// is not stored, so it may change.
pub fn frame_key(frame: &Frame<'_>) -> Vec<u8> {
    let mut key = Vec::new();
    match named(frame) {
        Named::Name(name) => {
            key.push(0);
            key.extend_from_slice(name.as_bytes());
        }
        Named::Place => {
            key.push(1);
            key.push(u8::from(frame.address_is_normalised));
            put_varint(&mut key, frame.address);
            put_bytes(&mut key, frame.mapping_file_name.as_bytes());
            key.extend_from_slice(frame.mapping_attrs);
        }
        Named::Type(t) => {
            key.push(2);
            key.extend_from_slice(t.as_bytes());
        }
        Named::Unknown => key.push(3),
    }
    key
}

/// Whether the values of this sample type may be added over time: CPU,
/// off-CPU and wall time in nanoseconds, and counts of samples or events. A
/// snapshot (such as memory in use) may not.
pub fn value_is_additive(sample_type: &str, sample_unit: &str) -> bool {
    matches!(
        (sample_type, sample_unit),
        ("cpu" | "off_cpu" | "wall", "nanoseconds") | ("samples" | "events", "count")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{Rng, SeedableRng, rngs::StdRng};

    fn hex(id: [u8; 16]) -> String {
        format!("{:032x}", u128::from_be_bytes(id))
    }

    /// Length-prefixed canonical `KeyValue` messages with string values.
    fn attrs(pairs: &[(&str, &str)]) -> Vec<u8> {
        fn field(out: &mut Vec<u8>, tag: u8, bytes: &[u8]) {
            out.push(tag);
            put_varint(out, bytes.len() as u64);
            out.extend_from_slice(bytes);
        }
        let mut out = Vec::new();
        for (k, v) in pairs {
            let (mut kv, mut any) = (Vec::new(), Vec::new());
            field(&mut any, 0x0a, v.as_bytes());
            field(&mut kv, 0x0a, k.as_bytes());
            field(&mut kv, 0x12, &any);
            put_varint(&mut out, kv.len() as u64);
            out.extend_from_slice(&kv);
        }
        out
    }

    fn full() -> Frame<'static> {
        Frame {
            function_name: "main.work",
            system_name: "_main_work",
            file_name: "work.go",
            start_line: 10,
            line: 12,
            column: 3,
            inlined: false,
            mapping_file_name: "/usr/bin/app",
            mapping_attrs: b"m",
            address_is_normalised: true,
            address: 0x1234,
            location_attrs: b"l",
            raw_address: 0x40_1234,
            memory_start: 0x40_0000,
            memory_limit: 0x50_0000,
            file_offset: 0,
        }
    }

    /// The ids are written to disk. If this fails, the hash input or the hash
    /// changed and stored data no longer joins with new data.
    #[test]
    fn ids_are_golden() {
        let a = frame_id(&full());
        let b = frame_id(&Frame::truncated());
        let c = frame_id(&Frame::default());
        assert_eq!(hex(a), "c5c1efb9697997a1a2b7488bc7dc60bb");
        assert_eq!(hex(b), "666e6821941813cc80eeba15fd8f2ab4");
        assert_eq!(hex(c), "f0cd0ce69b091bdbb2ffe1dd99a75a27");
        assert_eq!(hex(stack_id(&[])), "51025a4491835505e12ef9d2eb86ceeb");
        assert_eq!(hex(stack_id(&[a])), "53856d5faf64772e2943e867da324931");
        assert_eq!(
            hex(stack_id(&[a, b, c])),
            "f4a18df858bf2c121c0af24715c4fb63"
        );
        assert_ne!(stack_id(&[a, b]), stack_id(&[b, a]));
    }

    #[test]
    fn what_is_outside_the_identity_does_not_change_the_id() {
        let mut f = full();
        f.raw_address += 0x1000;
        f.memory_start += 0x1000;
        f.memory_limit += 0x1000;
        f.file_offset += 0x1000;
        assert_eq!(frame_id(&f), frame_id(&full()));
    }

    #[test]
    fn every_identity_field_changes_the_id() {
        let changes: [fn(&mut Frame<'static>); 12] = [
            |f| f.function_name = "x",
            |f| f.system_name = "x",
            |f| f.file_name = "x",
            |f| f.start_line = 11,
            |f| f.line = 13,
            |f| f.column = 4,
            |f| f.inlined = true,
            |f| f.mapping_file_name = "x",
            |f| f.mapping_attrs = b"x",
            |f| f.address_is_normalised = false,
            |f| f.address = 0x1235,
            |f| f.location_attrs = b"x",
        ];
        for (i, change) in changes.iter().enumerate() {
            let mut f = full();
            change(&mut f);
            assert_ne!(frame_id(&f), frame_id(&full()), "field {i}");
        }
    }

    #[test]
    fn text_moved_between_fields_changes_the_id() {
        let f = |a, b| Frame {
            function_name: a,
            system_name: b,
            ..Frame::default()
        };
        assert_ne!(frame_id(&f("ab", "c")), frame_id(&f("a", "bc")));
    }

    #[test]
    fn an_inline_chain_is_not_the_same_stack_as_separate_locations() {
        let inner = Frame {
            function_name: "inner",
            ..Frame::default()
        };
        let outer = Frame {
            function_name: "outer",
            ..Frame::default()
        };
        let chain = Frame {
            inlined: true,
            ..inner
        };
        assert_ne!(
            stack_id(&[frame_id(&chain), frame_id(&outer)]),
            stack_id(&[frame_id(&inner), frame_id(&outer)])
        );
    }

    #[test]
    fn random_frames_round_trip() {
        let mut rng = StdRng::seed_from_u64(7);
        let text = |rng: &mut StdRng| -> String {
            let n = rng.random_range(0..12);
            (0..n).map(|_| rng.random::<char>()).collect()
        };
        for _ in 0..500 {
            let (a, b, c, d) = (
                text(&mut rng),
                text(&mut rng),
                text(&mut rng),
                text(&mut rng),
            );
            let (m, l) = (text(&mut rng), text(&mut rng));
            let f = Frame {
                function_name: &a,
                system_name: &b,
                file_name: &c,
                start_line: rng.random(),
                line: rng.random(),
                column: rng.random(),
                inlined: rng.random(),
                mapping_file_name: &d,
                mapping_attrs: m.as_bytes(),
                address_is_normalised: rng.random(),
                address: rng.random(),
                location_attrs: l.as_bytes(),
                raw_address: rng.random(),
                memory_start: rng.random(),
                memory_limit: rng.random(),
                file_offset: rng.random(),
            };
            let mut bytes = Vec::new();
            f.encode(&mut bytes);
            let (back, identity) = Frame::decode_split(&bytes).unwrap();
            assert_eq!(back, f);
            assert_eq!(hash(identity), frame_id(&f));
        }
    }

    #[test]
    fn bad_frame_bytes_are_errors() {
        let mut bytes = Vec::new();
        full().encode(&mut bytes);
        for end in 0..bytes.len() {
            assert!(Frame::decode(&bytes[..end]).is_err(), "cut at {end}");
        }
        let mut long = bytes.clone();
        long.push(0);
        assert!(Frame::decode(&long).is_err());
        let mut version = bytes.clone();
        version[0] = 2;
        assert!(Frame::decode(&version).is_err());
        let mut length = bytes.clone();
        length[1..5].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(Frame::decode(&length).is_err());
        let mut text = bytes.clone();
        text[5] = 0xff;
        assert!(Frame::decode(&text).is_err());
        // Any other damage is an error or another frame, never a panic.
        for i in 0..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[i] ^= 0xff;
            let _ = Frame::decode(&damaged);
        }
    }

    #[test]
    fn addresses_are_normalised_only_inside_the_mapping() {
        let n = |a| normalise_address(a, 100, 200, 7, true);
        assert_eq!(n(100), (7, true));
        assert_eq!(n(199), (106, true));
        assert_eq!(n(99), (99, false));
        assert_eq!(n(200), (200, false));
        assert_eq!(normalise_address(150, 100, 200, 7, false), (150, false));
        assert_eq!(
            normalise_address(150, 100, 200, u64::MAX, true),
            (150, false)
        );
        assert_eq!(normalise_address(150, 200, 100, 7, true), (150, false));
    }

    #[test]
    fn address_zero_is_no_address() {
        assert_eq!(normalise_address(0, 0, 0x5000, 0x2000, true), (0, false));
    }

    #[test]
    fn a_limit_of_zero_is_no_upper_bound_when_the_mapping_has_a_start() {
        assert_eq!(normalise_address(150, 100, 0, 7, true), (57, true));
        assert_eq!(normalise_address(99, 100, 0, 7, true), (99, false));
        assert_eq!(normalise_address(150, 0, 0, 7, true), (150, false));
    }

    #[test]
    fn a_normalised_address_zero_is_a_place_and_the_flag_is_part_of_the_key() {
        let mut f = Frame {
            mapping_file_name: "/usr/lib/a.so",
            address_is_normalised: true,
            ..Frame::default()
        };
        assert_eq!(frame_label(&f), "a.so+0x0");
        f.address = 0x10;
        let normalised = frame_key(&f);
        f.address_is_normalised = false;
        assert_ne!(frame_key(&f), normalised);
    }

    #[test]
    fn a_place_always_names_its_mapping() {
        let id = attrs(&[("process.executable.build_id.gnu", "ab12")]);
        let mut f = Frame {
            mapping_file_name: "/usr/lib/",
            address: 1,
            ..Frame::default()
        };
        assert_eq!(frame_label(&f), "/usr/lib/+0x1");
        f.mapping_file_name = "";
        f.mapping_attrs = &id;
        assert_eq!(frame_label(&f), "gnu:ab12+0x1");
        let other = attrs(&[("x", "y")]);
        f.mapping_attrs = &other;
        assert_eq!(frame_label(&f), "[unknown mapping]+0x1");
    }

    #[test]
    fn labels_fall_back_in_order() {
        let kind = attrs(&[("a", "b"), ("profile.frame.type", "kernel")]);
        let mut f = Frame {
            function_name: "fun",
            system_name: "sys",
            mapping_file_name: "/usr/lib/libc.so",
            address: 0xbeef,
            location_attrs: &kind,
            ..Frame::default()
        };
        assert_eq!(frame_label(&f), "fun");
        f.function_name = "";
        assert_eq!(frame_label(&f), "sys");
        f.system_name = "";
        assert_eq!(frame_label(&f), "libc.so+0xbeef");
        let place = frame_key(&f);
        // Same label, another file: another key.
        f.mapping_file_name = "/opt/libc.so";
        assert_eq!(frame_label(&f), "libc.so+0xbeef");
        assert_ne!(frame_key(&f), place);
        f.address = 0;
        assert_eq!(frame_label(&f), "[kernel]");
        f.location_attrs = &[];
        assert_eq!(frame_label(&f), "[unknown]");
        f.address = 5;
        f.mapping_file_name = "";
        assert_eq!(frame_label(&f), "[unknown]");
        assert_eq!(frame_label(&Frame::truncated()), "[truncated]");
    }

    #[test]
    fn damaged_attributes_hold_nothing() {
        let good = attrs(&[("profile.frame.type", "native")]);
        for end in 0..good.len() {
            assert_eq!(string_attribute(&good[..end], "profile.frame.type"), None);
        }
        assert_eq!(string_attribute(&[0xff; 20], "k"), None);
    }

    #[test]
    fn build_id_prefers_gnu_then_go_then_htlhash() {
        let key = |k| format!("process.executable.build_id.{k}");
        let (gnu, go, htl) = (key("gnu"), key("go"), key("htlhash"));
        let all = attrs(&[(&go, "2"), (&gnu, "1"), (&htl, "3")]);
        assert_eq!(build_id(&all).as_deref(), Some("gnu:1"));
        let two = attrs(&[(&htl, "3"), (&go, "2")]);
        assert_eq!(build_id(&two).as_deref(), Some("go:2"));
        let one = attrs(&[(&htl, "3")]);
        assert_eq!(build_id(&one).as_deref(), Some("htlhash:3"));
        assert_eq!(build_id(&[]), None);
    }

    #[test]
    fn additive_types() {
        for (t, u) in [
            ("cpu", "nanoseconds"),
            ("off_cpu", "nanoseconds"),
            ("wall", "nanoseconds"),
            ("samples", "count"),
            ("events", "count"),
        ] {
            assert!(value_is_additive(t, u), "{t} {u}");
        }
        for (t, u) in [
            ("cpu", "count"),
            ("samples", "nanoseconds"),
            ("inuse_space", "bytes"),
            ("", ""),
        ] {
            assert!(!value_is_additive(t, u), "{t} {u}");
        }
    }
}
