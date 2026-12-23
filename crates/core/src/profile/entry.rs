//! The entries of a batch's frame dictionary, which is memory only.
//!
//! Every value of that dictionary is tagged by its first byte. The frame
//! entries come first, one for each distinct frame, so a frame key is its
//! position. The text entries follow: what frames share, each distinct value
//! once per batch. A frame entry names three texts by their position among
//! the texts. A text names nothing, so no chain of references can loop.
//!
//! ```text
//! frame:    0, flags, mapping u32, function u32, attrs u32,
//!           line i64, column i64, address u64, raw_address u64
//! mapping:  1, file_name, attrs, memory_start, memory_limit, file_offset
//! function: 2, function_name, system_name, file_name, start_line i64
//! attrs:    3, location_attrs
//! ```

use super::Frame;
use super::frame::{Reader, put_bytes};
use crate::Result;

/// Length of a frame entry.
pub(super) const FRAME_ENTRY_BYTES: usize = 46;
/// The first byte of a frame entry.
const FRAME: u8 = 0;
const MAPPING: u8 = 1;
const FUNCTION: u8 = 2;
const ATTRS: u8 = 3;
const INLINED: u8 = 1;
const NORMALISED: u8 = 2;

/// The texts of `f`, in the order a frame entry names them: each call leaves
/// the next one in `out` and passes it to `text`, which returns its number.
pub(super) fn intern_texts(
    f: &Frame<'_>,
    out: &mut Vec<u8>,
    mut text: impl FnMut(&[u8]) -> u32,
) -> [u32; 3] {
    out.clear();
    out.push(MAPPING);
    put_bytes(out, f.mapping_file_name.as_bytes());
    put_bytes(out, f.mapping_attrs);
    for n in [f.memory_start, f.memory_limit, f.file_offset] {
        out.extend_from_slice(&n.to_le_bytes());
    }
    let mapping = text(out);
    out.clear();
    out.push(FUNCTION);
    put_bytes(out, f.function_name.as_bytes());
    put_bytes(out, f.system_name.as_bytes());
    put_bytes(out, f.file_name.as_bytes());
    out.extend_from_slice(&f.start_line.to_le_bytes());
    let function = text(out);
    out.clear();
    out.push(ATTRS);
    put_bytes(out, f.location_attrs);
    [mapping, function, text(out)]
}

/// The frame entry of `f`, whose texts have the numbers `texts`.
pub(super) fn frame_entry(f: &Frame<'_>, texts: [u32; 3]) -> [u8; FRAME_ENTRY_BYTES] {
    let mut out = [0; FRAME_ENTRY_BYTES];
    out[0] = FRAME;
    out[1] = u8::from(f.inlined) * INLINED + u8::from(f.address_is_normalised) * NORMALISED;
    for (i, text) in texts.into_iter().enumerate() {
        out[2 + 4 * i..6 + 4 * i].copy_from_slice(&text.to_le_bytes());
    }
    let numbers = [f.line as u64, f.column as u64, f.address, f.raw_address];
    for (i, n) in numbers.into_iter().enumerate() {
        out[14 + 8 * i..22 + 8 * i].copy_from_slice(&n.to_le_bytes());
    }
    out
}

/// True for a frame entry, false for a text.
pub(super) fn is_frame(entry: &[u8]) -> bool {
    entry.first() == Some(&FRAME)
}

/// Checks that `entry` is one whole text.
pub(super) fn check_text(entry: &[u8]) -> Result<()> {
    let mut f = Frame::default();
    match entry.first() {
        Some(&MAPPING) => read_mapping(entry, &mut f),
        Some(&FUNCTION) => read_function(entry, &mut f),
        _ => read_attrs(entry, &mut f),
    }
}

/// The frame of the frame entry `entry`; `text` gives a text by its number,
/// `None` when there is none with it.
pub(super) fn assemble<'a>(
    entry: &[u8],
    text: impl Fn(usize) -> Option<&'a [u8]>,
) -> Result<Frame<'a>> {
    let mut r = Reader::new("frame entry", entry, FRAME)?;
    let flags = r.u8()?;
    if flags > INLINED + NORMALISED {
        return Err(r.bad("unknown flags"));
    }
    let numbers = [r.u32()?, r.u32()?, r.u32()?];
    let mut f = Frame {
        inlined: flags & INLINED != 0,
        address_is_normalised: flags & NORMALISED != 0,
        line: r.i64()?,
        column: r.i64()?,
        address: r.u64()?,
        raw_address: r.u64()?,
        ..Frame::default()
    };
    r.end()?;
    let [mapping, function, attrs] =
        numbers.map(|n| text(n as usize).ok_or_else(|| r.bad("a reference outside the texts")));
    read_mapping(mapping?, &mut f)?;
    read_function(function?, &mut f)?;
    read_attrs(attrs?, &mut f)?;
    Ok(f)
}

fn read_mapping<'a>(entry: &'a [u8], f: &mut Frame<'a>) -> Result<()> {
    let mut r = Reader::new("mapping text", entry, MAPPING)?;
    f.mapping_file_name = r.str()?;
    f.mapping_attrs = r.bytes()?;
    f.memory_start = r.u64()?;
    f.memory_limit = r.u64()?;
    f.file_offset = r.u64()?;
    r.end()
}

fn read_function<'a>(entry: &'a [u8], f: &mut Frame<'a>) -> Result<()> {
    let mut r = Reader::new("function text", entry, FUNCTION)?;
    f.function_name = r.str()?;
    f.system_name = r.str()?;
    f.file_name = r.str()?;
    f.start_line = r.i64()?;
    r.end()
}

fn read_attrs<'a>(entry: &'a [u8], f: &mut Frame<'a>) -> Result<()> {
    let mut r = Reader::new("attribute text", entry, ATTRS)?;
    f.location_attrs = r.bytes()?;
    r.end()
}
