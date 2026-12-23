//! The request's shared dictionary: where each entry of each table lies, the
//! one rule that resolves an index, the verdict on each entry reached, and the
//! budget of the request.

use super::{Mark, Stop, resolve};
use crate::metrics::put_canonical_attr;
use crate::wire::{At, Cur, Fault, R, Wire, put_varint};
use nwdb_core::{FrameKey, normalise_address};
use std::collections::{HashMap, VecDeque};

/// Longest function, system or file name stored.
const MAX_NAME_BYTES: usize = 4 * 1024;
/// Largest encoded attribute set, and largest single attribute.
const MAX_ATTR_BYTES: usize = 64 * 1024;
/// Frames kept from the leaf end of a stack that is too deep.
const LEAF_FRAMES: usize = 511;
/// Frames kept from the root end of a stack that is too deep.
const ROOT_FRAMES: usize = 512;
/// The deepest stack stored whole: what a cut one holds, marker included.
const MAX_FRAMES: usize = LEAF_FRAMES + 1 + ROOT_FRAMES;

/// What one entry of a hash table is charged, beside the bytes it holds: the
/// worst case while the table doubles, when the old and the new one live
/// together, `3 * 2^k` slots of the entry and one control byte for `7/8 * 2^k`
/// entries.
pub(super) const fn entry_cost<K, V>() -> usize {
    7 * (std::mem::size_of::<(K, V)>() + 1) / 2
}

/// Start of the keys of a mapping's attributes that are not stored: they
/// describe one export, not the code.
const EXPORT_FLAGS: &[u8] = b"pprof.mapping.has_";

const OVER: &str = "the request decodes to more than its size allows";
const BAD_INDEX: &str = "a dictionary index is out of range";
const NOT_UTF8: &str = "a string is not UTF-8";

/// The bytes a request may still make the decoder hold. Once a charge does not
/// fit, nothing more fits, so the work of a request is bounded too.
pub(super) struct Budget {
    left: u64,
}

impl Budget {
    pub(super) fn new(limit: u64) -> Self {
        Self { left: limit }
    }

    pub(super) fn charge(&mut self, bytes: usize) -> Result<(), Stop> {
        match self.left.checked_sub(bytes as u64) {
            Some(left) => {
                self.left = left;
                Ok(())
            }
            None => Err(self.spend_all()),
        }
    }

    /// Ends the budget: something did not fit what was left of it.
    pub(super) fn spend_all(&mut self) -> Stop {
        self.left = 0;
        Stop::Reject(OVER)
    }

    pub(super) fn left(&self) -> usize {
        usize::try_from(self.left).unwrap_or(usize::MAX)
    }
}

#[derive(Clone, Copy)]
enum Table {
    Mapping,
    Location,
    Function,
    Link,
    String,
    Attribute,
    Stack,
}

const TABLES: usize = 7;

/// A verdict on one entry: what it holds, or why a profile that reaches it is
/// refused.
type Verdict<T> = Result<T, &'static str>;

/// A resolved attribute entry.
struct Attribute {
    /// The plain `KeyValue`; empty for an entry that holds nothing.
    kv: Box<[u8]>,
    /// What rewriting it costs beside its length, for the nesting in it.
    nesting: u32,
}

pub(super) struct Function<'a> {
    pub(super) name: &'a str,
    pub(super) system_name: &'a str,
    pub(super) file_name: &'a str,
    pub(super) start_line: i64,
}

pub(super) struct Mapping<'a> {
    pub(super) start: u64,
    pub(super) limit: u64,
    pub(super) offset: u64,
    pub(super) file_name: &'a str,
    /// Canonical, sorted, each preceded by its length.
    pub(super) attrs: Box<[u8]>,
}

pub(super) struct Location {
    pub(super) mapping: Option<u32>,
    pub(super) raw_address: u64,
    pub(super) address: u64,
    pub(super) normalised: bool,
    pub(super) attrs: Box<[u8]>,
    /// How many `Line` messages the location has.
    lines: usize,
    /// Start in the entry and length of the lines a stack can use, in order:
    /// all of them, or both ends of a chain too long to be stored whole.
    kept: Box<[(u32, u32)]>,
    /// True if nothing at all is set.
    none: bool,
    /// For the frame of a location without lines, which needs no entry in the
    /// table of frames.
    pub(super) mark: Mark<FrameKey>,
}

/// One frame of a stack: a location and one of its lines.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct FrameRef {
    /// Index of the location, or [`MARKER`].
    pub(super) location: u32,
    /// Which of the location's kept lines, or [`NO_LINE`].
    pub(super) line: u32,
    pub(super) inlined: bool,
}

/// The `location` of the frame that stands for the ones cut out.
pub(super) const MARKER: u32 = u32::MAX;
/// The `line` of a location without lines.
pub(super) const NO_LINE: u32 = u32::MAX;

#[derive(Default)]
struct Cache<'a> {
    /// Long strings only, so that each is checked once.
    strings: HashMap<u32, Option<&'a str>>,
    attributes: HashMap<u32, Verdict<Attribute>>,
    functions: HashMap<u32, Verdict<Function<'a>>>,
    mappings: HashMap<u32, Verdict<Option<Mapping<'a>>>>,
    /// Boxed, so that the slots of the table stay small.
    locations: HashMap<u32, Verdict<Box<Location>>>,
    links: HashMap<u32, Verdict<[u8; 24]>>,
}

pub(super) struct Dict<'a> {
    request: &'a [u8],
    /// Start and length in the request of each entry of each table.
    tables: [Vec<(u32, u32)>; TABLES],
    cache: Cache<'a>,
    pub(super) budget: Budget,
    pub(super) cut_names: u64,
    pub(super) dropped_units: u64,
}

/// Calls `f` for each entry of each table of each `dictionary` field. A field
/// that occurs twice is merged, as protobuf does: the tables are joined.
fn entries<'a>(request: &'a [u8], mut f: impl FnMut(usize, &'a [u8])) -> R<()> {
    let mut c = Cur::new(request);
    while let Some((field, w)) = c.next_field()? {
        if field != 2 {
            c.skip(w)?;
            continue;
        }
        let mut d = Cur::new(c.expect_len(w).at("dictionary")?);
        while let Some((table, w)) = d.next_field().at("dictionary")? {
            match table {
                1..=7 => f(table as usize - 1, d.expect_len(w).at("dictionary")?),
                _ => d.skip(w).at("dictionary")?,
            }
        }
    }
    Ok(())
}

/// Reads one occurrence of a repeated `int32` field, packed or not.
pub(super) fn int32s(
    c: &mut Cur<'_>,
    w: Wire,
    mut f: impl FnMut(i32) -> Result<(), Stop>,
) -> Result<(), Stop> {
    if w == Wire::Len {
        let mut run = Cur::new(c.len_delimited()?);
        while run.remaining() > 0 {
            f(run.varint()? as i32)?;
        }
        Ok(())
    } else {
        f(c.expect_varint(w)? as i32)
    }
}

/// `s` cut to at most `MAX_NAME_BYTES` at a character boundary.
fn cut<'a>(s: &'a str, cuts: &mut u64) -> &'a str {
    if s.len() <= MAX_NAME_BYTES {
        return s;
    }
    *cuts += 1;
    let mut end = MAX_NAME_BYTES;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn table_cost<K, V>(_: &HashMap<K, V>) -> usize {
    entry_cost::<K, V>()
}

/// Looks an index up in one cache, computing the verdict the first time. A
/// refusal is a verdict too, unless the budget ran out, which is about the
/// request and not about the entry.
macro_rules! cached {
    ($self:ident, $map:ident, $index:ident, $compute:expr) => {{
        if !$self.cache.$map.contains_key(&$index) {
            $self.budget.charge(table_cost(&$self.cache.$map))?;
            let verdict = match $compute {
                Ok(v) => Ok(v),
                Err(Stop::Reject(why)) if $self.budget.left() > 0 => Err(why),
                Err(e) => return Err(e),
            };
            $self.cache.$map.insert($index, verdict);
        }
        match &$self.cache.$map[&$index] {
            Ok(v) => v,
            Err(why) => return Err(Stop::Reject(why)),
        }
    }};
}

impl<'a> Dict<'a> {
    /// Finds every entry. The entries are counted first, so that each table of
    /// ranges is allocated once.
    pub(super) fn new(request: &'a [u8], mut budget: Budget) -> R<Self> {
        if u32::try_from(request.len()).is_err() {
            return Err(Fault::new("request over 4 GiB"));
        }
        let mut counts = [0usize; TABLES];
        entries(request, |t, _| counts[t] += 1)?;
        let total: usize = counts.iter().sum();
        let mut tables: [Vec<(u32, u32)>; TABLES] = Default::default();
        // Without room for the ranges the budget is spent, and every profile
        // is refused for it.
        if budget.charge(total.saturating_mul(8)).is_ok() {
            for (table, n) in tables.iter_mut().zip(counts) {
                table.reserve_exact(n);
            }
            entries(request, |t, entry| {
                let start = entry.as_ptr() as usize - request.as_ptr() as usize;
                tables[t].push((start as u32, entry.len() as u32));
            })?;
        }
        Ok(Self {
            request,
            tables,
            cache: Cache::default(),
            budget,
            cut_names: 0,
            dropped_units: 0,
        })
    }

    fn range(&self, table: Table, index: usize) -> Option<&'a [u8]> {
        let &(start, len) = self.tables[table as usize].get(index)?;
        let (start, len) = (start as usize, len as usize);
        Some(&self.request[start..start + len])
    }

    /// The rule every index follows: an entry of the table, or none for index
    /// 0 of an absent or empty table. Anything else refuses the profile.
    fn entry(&self, table: Table, index: i32) -> Result<Option<(u32, &'a [u8])>, Stop> {
        match usize::try_from(index)
            .ok()
            .and_then(|i| self.range(table, i))
        {
            Some(entry) => Ok(Some((index as u32, entry))),
            None if index == 0 && self.tables[table as usize].is_empty() => Ok(None),
            None => Err(Stop::Reject(BAD_INDEX)),
        }
    }

    /// The bytes of a string entry, not checked.
    pub(super) fn string_bytes(&self, index: i32) -> Result<&'a [u8], Stop> {
        Ok(self.entry(Table::String, index)?.map_or(&[][..], |e| e.1))
    }

    pub(super) fn string(&mut self, index: i32) -> Result<&'a str, Stop> {
        let bytes = self.string_bytes(index)?;
        let valid = if bytes.len() <= 256 {
            std::str::from_utf8(bytes).ok()
        } else if let Some(&known) = self.cache.strings.get(&(index as u32)) {
            known
        } else {
            self.budget.charge(table_cost(&self.cache.strings))?;
            let valid = std::str::from_utf8(bytes).ok();
            self.cache.strings.insert(index as u32, valid);
            valid
        };
        valid.ok_or(Stop::Reject(NOT_UTF8))
    }

    /// The index of an attribute entry and its plain `KeyValue`; `None` for
    /// one with no key and no value.
    fn attribute(&mut self, index: i32) -> Result<Option<(u32, &[u8])>, Stop> {
        let Some((i, entry)) = self.entry(Table::Attribute, index)? else {
            return Ok(None);
        };
        let a = cached!(self, attributes, i, self.plain_attribute(entry));
        Ok((!a.kv.is_empty()).then_some((i, &a.kv)))
    }

    fn plain_attribute(&mut self, entry: &[u8]) -> Result<Attribute, Stop> {
        let (mut key, mut value, mut unit) = (0i32, None, 0i32);
        let mut c = Cur::new(entry);
        while let Some((f, w)) = c.next_field()? {
            match f {
                1 => key = c.expect_varint(w)? as i32,
                2 => value = Some(c.expect_len(w)?),
                3 => unit = c.expect_varint(w)? as i32,
                _ => c.skip(w)?,
            }
        }
        let key = self.string(key)?;
        // A value message without a member says nothing, and with no key the
        // entry is the zero attribute as a protobuf library writes it.
        if key.is_empty() && !value.map(has_member).transpose()?.unwrap_or(false) {
            value = None;
        }
        // A unit that is left out of the entry is no unit.
        if unit != 0 && self.string_bytes(unit).is_ok_and(|u| !u.is_empty()) {
            self.dropped_units += 1;
        }
        let max = MAX_ATTR_BYTES.min(self.budget.left());
        let mut buf = Vec::new();
        let mut out = resolve::Out {
            buf: &mut buf,
            max,
            referenced: false,
            moved: 0,
        };
        let mut write = || {
            if !key.is_empty() {
                out.bytes_field(1, key.as_bytes())?;
            }
            match value {
                Some(v) => out.message(2, |o| resolve::any_value(self, v, 0, o)),
                None => Ok(()),
            }
        };
        let written = write();
        // Charged whatever came of it: refused work was still done.
        let nesting = out.moved / resolve::MOVED_PER_BYTE;
        self.budget.charge(buf.len() + nesting)?;
        match written {
            Err(Stop::Reject(resolve::TOO_BIG)) if max < MAX_ATTR_BYTES => {
                return Err(self.budget.spend_all());
            }
            written => written?,
        }
        Ok(Attribute {
            kv: buf.into_boxed_slice(),
            nesting: u32::try_from(nesting).unwrap_or(u32::MAX),
        })
    }

    /// Adds `index` to an attribute list being gathered, unless it holds
    /// nothing, and to `len` what it takes in the column.
    pub(super) fn gather(
        &mut self,
        index: i32,
        list: &mut Vec<u32>,
        len: &mut usize,
    ) -> Result<(), Stop> {
        if let Some((i, kv)) = self.attribute(index)? {
            *len += varint_len(kv.len()) + kv.len();
            if *len > MAX_ATTR_BYTES {
                return Err(Stop::Reject("an attribute set is over 64 KiB"));
            }
            list.push(i);
        }
        Ok(())
    }

    fn gathered<'s>(&'s self, list: &'s [u32]) -> impl Iterator<Item = &'s Attribute> {
        list.iter()
            .filter_map(|i| self.cache.attributes.get(i)?.as_ref().ok())
    }

    /// Appends the attributes of a gathered list, each preceded by its length.
    pub(super) fn write_list(&self, list: &[u32], out: &mut Vec<u8>) {
        for a in self.gathered(list) {
            put_varint(out, a.kv.len() as u64);
            out.extend_from_slice(&a.kv);
        }
    }

    /// The attributes of a mapping or location in the form a frame holds
    /// them: canonical, sorted by their bytes, each preceded by its length.
    /// `len` is what gathering them counted; it is charged first, since
    /// attributes that are dropped here are copied too. A mapping leaves out
    /// its [`EXPORT_FLAGS`].
    fn canonical(&mut self, list: &[u32], len: usize, mapping: bool) -> Result<Box<[u8]>, Stop> {
        let nesting: usize = self.gathered(list).map(|a| a.nesting as usize).sum();
        self.budget.charge(len.saturating_add(nesting))?;
        let mut canon = Vec::new();
        let mut ranges = Vec::new();
        for a in self.gathered(list) {
            if mapping && key_of(&a.kv)?.starts_with(EXPORT_FLAGS) {
                continue;
            }
            let start = canon.len();
            put_canonical_attr(&mut canon, &a.kv);
            if canon.len() > start {
                ranges.push(start..canon.len());
            }
        }
        ranges.sort_unstable_by(|a, b| canon[a.clone()].cmp(&canon[b.clone()]));
        let mut out = Vec::new();
        for r in ranges {
            put_varint(&mut out, r.len() as u64);
            out.extend_from_slice(&canon[r]);
        }
        Ok(out.into_boxed_slice())
    }

    fn function(&mut self, index: i32) -> Result<(), Stop> {
        if let Some((i, entry)) = self.entry(Table::Function, index)? {
            cached!(self, functions, i, self.read_function(entry));
        }
        Ok(())
    }

    fn read_function(&mut self, entry: &[u8]) -> Result<Function<'a>, Stop> {
        let (mut names, mut start_line) = ([0i32; 3], 0);
        let mut c = Cur::new(entry);
        while let Some((f, w)) = c.next_field()? {
            match f {
                1..=3 => names[f as usize - 1] = c.expect_varint(w)? as i32,
                4 => start_line = c.expect_varint(w)? as i64,
                _ => c.skip(w)?,
            }
        }
        let [name, system_name, file_name] = names;
        let (name, system_name, file_name) = (
            self.string(name)?,
            self.string(system_name)?,
            self.string(file_name)?,
        );
        let cuts = &mut self.cut_names;
        Ok(Function {
            name: cut(name, cuts),
            system_name: cut(system_name, cuts),
            file_name: cut(file_name, cuts),
            start_line,
        })
    }

    /// The index of a mapping that has something set.
    fn mapping(&mut self, index: i32) -> Result<Option<u32>, Stop> {
        let Some((i, entry)) = self.entry(Table::Mapping, index)? else {
            return Ok(None);
        };
        let set = cached!(self, mappings, i, self.read_mapping(entry)).is_some();
        Ok(set.then_some(i))
    }

    fn read_mapping(&mut self, entry: &[u8]) -> Result<Option<Mapping<'a>>, Stop> {
        let (mut start, mut limit, mut offset, mut file) = (0, 0, 0, 0i32);
        let (mut list, mut len) = (Vec::new(), 0);
        let mut c = Cur::new(entry);
        while let Some((f, w)) = c.next_field()? {
            match f {
                1 => start = c.expect_varint(w)?,
                2 => limit = c.expect_varint(w)?,
                3 => offset = c.expect_varint(w)?,
                4 => file = c.expect_varint(w)? as i32,
                5 => int32s(&mut c, w, |i| self.gather(i, &mut list, &mut len))?,
                _ => c.skip(w)?,
            }
        }
        let file = self.string(file)?;
        let file_name = cut(file, &mut self.cut_names);
        let attrs = self.canonical(&list, len, true)?;
        let none =
            start == 0 && limit == 0 && offset == 0 && file_name.is_empty() && attrs.is_empty();
        Ok((!none).then_some(Mapping {
            start,
            limit,
            offset,
            file_name,
            attrs,
        }))
    }

    /// The index of a location that has something set.
    fn location(&mut self, index: i32) -> Result<Option<u32>, Stop> {
        let Some((i, entry)) = self.entry(Table::Location, index)? else {
            return Ok(None);
        };
        let none = cached!(self, locations, i, self.read_location(entry)).none;
        Ok((!none).then_some(i))
    }

    fn read_location(&mut self, entry: &[u8]) -> Result<Box<Location>, Stop> {
        let (mut mapping, mut raw_address) = (0i32, 0);
        let (mut list, mut len) = (Vec::new(), 0);
        let mut lines = 0;
        let mut head = Vec::new();
        let mut tail = VecDeque::new();
        let mut c = Cur::new(entry);
        while let Some((f, w)) = c.next_field()? {
            match f {
                1 => mapping = c.expect_varint(w)? as i32,
                2 => raw_address = c.expect_varint(w)?,
                3 => {
                    let line = c.expect_len(w)?;
                    self.function(line_fields(line)?.0)?;
                    let at = line.as_ptr() as usize - entry.as_ptr() as usize;
                    let at = (at as u32, line.len() as u32);
                    lines += 1;
                    if head.len() < LEAF_FRAMES {
                        head.push(at);
                    } else {
                        tail.push_back(at);
                        if tail.len() > ROOT_FRAMES + 1 {
                            tail.pop_front();
                        }
                    }
                }
                4 => int32s(&mut c, w, |i| self.gather(i, &mut list, &mut len))?,
                _ => c.skip(w)?,
            }
        }
        let mapping = self.mapping(mapping)?;
        let attrs = self.canonical(&list, len, false)?;
        let (mut address, mut normalised) = (raw_address, false);
        if let Some(m) = mapping.and_then(|m| self.found_mapping(m)) {
            // An address relative to a mapping says which code it is only
            // together with what the mapping is.
            let named = !m.file_name.is_empty() || !m.attrs.is_empty();
            (address, normalised) =
                normalise_address(raw_address, m.start, m.limit, m.offset, named);
        }
        let kept: Box<[(u32, u32)]> = head.into_iter().chain(tail).collect();
        self.budget
            .charge(kept.len() * 8 + std::mem::size_of::<Location>())?;
        let none = mapping.is_none() && raw_address == 0 && lines == 0 && attrs.is_empty();
        Ok(Box::new(Location {
            mapping,
            raw_address,
            address,
            normalised,
            attrs,
            lines,
            kept,
            none,
            mark: Mark::default(),
        }))
    }

    /// The frames of a stack, leaf first, cut in the middle when there are
    /// more than `MAX_FRAMES`, and whether they were cut. Every location of
    /// the stack is checked, those cut out too.
    pub(super) fn stack_frames(&mut self, index: i32) -> Result<(Vec<FrameRef>, bool), Stop> {
        let Some((_, entry)) = self.entry(Table::Stack, index)? else {
            return Ok((Vec::new(), false));
        };
        let mut total = 0usize;
        let mut frames = Vec::new();
        // The root-most locations. Each has at least one frame.
        let mut tail = VecDeque::new();
        let mut c = Cur::new(entry);
        while let Some((f, w)) = c.next_field()? {
            if f != 1 {
                c.skip(w)?;
                continue;
            }
            int32s(&mut c, w, |i| {
                let Some(i) = self.location(i)? else {
                    return Ok(());
                };
                let location = self.found(i);
                total = total.saturating_add(location.lines.max(1));
                let room = LEAF_FRAMES - frames.len();
                frames.extend(frames_of(i, location).take(room));
                tail.push_back(i);
                if tail.len() > ROOT_FRAMES + 1 {
                    tail.pop_front();
                }
                Ok(())
            })?;
        }
        // What follows the leaf end, taken from the root: at most the root end
        // and one more.
        let keep = (total - frames.len()).min(ROOT_FRAMES + 1);
        let mut root = Vec::with_capacity(keep);
        for &i in tail.iter().rev() {
            let room = keep - root.len();
            if room == 0 {
                break;
            }
            root.extend(frames_of(i, self.found(i)).rev().take(room));
        }
        let cut = total > MAX_FRAMES;
        if cut {
            root.truncate(ROOT_FRAMES);
            frames.push(FrameRef {
                location: MARKER,
                line: NO_LINE,
                inlined: false,
            });
        }
        frames.extend(root.into_iter().rev());
        Ok((frames, cut))
    }

    /// A location that [`stack_frames`](Self::stack_frames) handed out.
    pub(super) fn found(&self, index: u32) -> &Location {
        match &self.cache.locations[&index] {
            Ok(l) => l,
            Err(_) => unreachable!("only good locations are handed out"),
        }
    }

    /// The mark of the frame of a good location without lines.
    pub(super) fn mark(&mut self, index: u32) -> &mut Mark<FrameKey> {
        match self.cache.locations.get_mut(&index) {
            Some(Ok(l)) => &mut l.mark,
            _ => unreachable!("only good locations are handed out"),
        }
    }

    pub(super) fn found_mapping(&self, index: u32) -> Option<&Mapping<'a>> {
        self.cache.mappings.get(&index)?.as_ref().ok()?.as_ref()
    }

    /// The function (by index, too), line number and column of a frame of a
    /// good location.
    #[allow(clippy::type_complexity)]
    pub(super) fn line(&self, frame: FrameRef) -> Option<(Option<(u32, &Function<'a>)>, i64, i64)> {
        let location = self.range(Table::Location, frame.location as usize)?;
        let &(at, len) = self.found(frame.location).kept.get(frame.line as usize)?;
        let line = &location[at as usize..(at + len) as usize];
        // Read and checked when the location was, so neither can fail.
        let (function, number, column) = line_fields(line).ok()?;
        let function = u32::try_from(function)
            .ok()
            .and_then(|i| Some((i, self.cache.functions.get(&i)?.as_ref().ok()?)));
        Some((function, number, column))
    }

    /// Trace id and span id of a link entry, zeros for an absent one.
    pub(super) fn link(&mut self, index: i32) -> Result<[u8; 24], Stop> {
        let Some((i, entry)) = self.entry(Table::Link, index)? else {
            return Ok([0; 24]);
        };
        Ok(*cached!(self, links, i, read_link(entry)))
    }
}

fn read_link(entry: &[u8]) -> Result<[u8; 24], Stop> {
    let (mut trace, mut span) = (&[][..], &[][..]);
    let mut c = Cur::new(entry);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => trace = c.expect_len(w)?,
            2 => span = c.expect_len(w)?,
            _ => c.skip(w)?,
        }
    }
    let mut out = [0; 24];
    for (id, to, why) in [
        (trace, 0..16, "a link's trace id is not 16 bytes"),
        (span, 16..24, "a link's span id is not 8 bytes"),
    ] {
        if !id.is_empty() {
            if id.len() != to.len() {
                return Err(Stop::Reject(why));
            }
            out[to].copy_from_slice(id);
        }
    }
    Ok(out)
}

/// The key of a plain `KeyValue`.
fn key_of(kv: &[u8]) -> R<&[u8]> {
    let mut key = &[][..];
    let mut c = Cur::new(kv);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => key = c.expect_len(w)?,
            _ => c.skip(w)?,
        }
    }
    Ok(key)
}

/// Whether an `AnyValue` has any member.
fn has_member(value: &[u8]) -> R<bool> {
    let mut found = false;
    let mut c = Cur::new(value);
    while let Some((f, w)) = c.next_field()? {
        found |= (1..=8).contains(&f);
        c.skip(w)?;
    }
    Ok(found)
}

/// Function index, line and column of a `Line`.
fn line_fields(line: &[u8]) -> R<(i32, i64, i64)> {
    let (mut function, mut number, mut column) = (0, 0, 0);
    let mut c = Cur::new(line);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => function = c.expect_varint(w)? as i32,
            2 => number = c.expect_varint(w)? as i64,
            3 => column = c.expect_varint(w)? as i64,
            _ => c.skip(w)?,
        }
    }
    Ok((function, number, column))
}

/// The frames of one location, leaf first: its lines, every one but the last
/// marked inlined, or one frame if it has none. Of a chain too long to be
/// stored whole only both ends are given.
fn frames_of(index: u32, location: &Location) -> impl DoubleEndedIterator<Item = FrameRef> {
    let kept = location.kept.len() as u32;
    let bare = (kept == 0).then_some(FrameRef {
        location: index,
        line: NO_LINE,
        inlined: false,
    });
    bare.into_iter().chain((0..kept).map(move |line| FrameRef {
        location: index,
        line,
        inlined: line + 1 < kept,
    }))
}

pub(super) fn varint_len(n: usize) -> usize {
    (usize::BITS - (n | 1).leading_zeros()).div_ceil(7) as usize
}
