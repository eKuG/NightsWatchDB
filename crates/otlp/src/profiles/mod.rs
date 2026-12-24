//! Converts OTLP profiles requests into batches of the profile buffer table
//! (`nwdb_core::profile_schema()`), one row per `Sample`.
//!
//! A request has one dictionary that all its profiles refer into, so a few
//! bytes can name megabytes. Two things follow. Each profile is checked whole
//! before its first row is stored, so a refused profile leaves nothing behind.
//! And everything the decoder is about to hold is first charged to a budget
//! that depends only on the length of the request; a profile that does not fit
//! it is refused.
//!
//! Rejections depend on the request bytes and on constants, never on the batch
//! limits, so replay of the write-ahead log skips the same profiles. See the
//! README for the rules.

mod dict;
mod resolve;

use crate::DecodeStats;
use crate::decode::{instrumentation_scope, optional_str, service_name};
use crate::wire::{At, Cur, Fault, R, Wire};
use arrow_array::RecordBatch;
use dict::{Budget, Dict, FrameRef, MARKER, NO_LINE, entry_cost, int32s};
use nwdb_core::{
    AttrsKey, BatchLimits, FRAME_ENTRY_BYTES, Frame, FrameKey, Link, LinkKey, Origin, OriginKeys,
    ProfileBatchBuilder, ProfileKey, ProfileRecord, ProfileRow, RecordDecoder, Result, SpanId,
    StackKey, TraceId,
};
use std::borrow::Cow;
use std::collections::HashMap;

/// The batch the budget counts by. These are the two numbers of
/// [`BatchLimits::DEFAULT`], copied because they are part of what replay
/// accepts: changing that default must not change what is rejected.
const BATCH_ROWS: usize = 8_192;
const BATCH_BYTES: usize = 32 * 1024 * 1024;

/// What a stack stored in a batch is charged beside its frame keys.
const STACK_COST: usize = 200;

// The factor, the allowance, the costs below, `entry_cost` and the batch
// numbers above decide which profiles are refused, and replay of the
// write-ahead log decides it again. Raising the factor or the allowance later
// is harmless; lowering them, or raising a cost, drops rows that were
// acknowledged and are still only in the log.

/// The most heap, per byte of request, a decode holds beyond
/// [`PROFILE_DECODE_FIXED`], the batches it returns included. It is also the
/// factor of the budget: what a request may make the decoder hold.
pub const PROFILE_DECODE_FACTOR: usize = 28;

/// The fixed part of the heap bound: the allowance every request has beside
/// its factor, and the empty builders and growing columns of one batch.
pub const PROFILE_DECODE_FIXED: usize = ALLOWANCE + 3 * 1024 * 1024;

/// The fixed part of the budget, so that a small request with a deep stack or
/// a long attribute is not refused.
const ALLOWANCE: usize = 8 * 1024 * 1024;

/// Charged for each batch beside what it holds.
const BATCH_COST: usize = 8 * 1024;

/// Charged for each value a batch stores, beside three times its length: the
/// buffer that grows, the copy `finish` makes, offsets and the hash table.
const VALUE_COST: usize = 96;

/// Largest serialized resource, scope or schema URL, after references.
const MAX_ORIGIN_BYTES: usize = 64 * 1024;
/// Longest sample type, period type or unit.
const MAX_TYPE_BYTES: usize = 1024;
/// Longest `service.name`: every directory entry of a part and every row of
/// a list of types carries it.
const MAX_SERVICE_BYTES: usize = 1024;
/// What a frame stored in a batch is charged: its entry and its offset in
/// buffers that double, its place in the table of ids, and its id.
const FRAME_COST: usize = 2 * FRAME_ENTRY_BYTES + 3 * 8 + entry_cost::<[u8; 16], u32>() + 3 * 16;
/// Bytes of the texts a frame refers to beside their strings and attributes:
/// of a mapping, a function and a set of location attributes.
const TEXT_FIXED_BYTES: [usize; 3] = [33, 21, 5];
/// The function of the marker frame and of a frame without one, as the key of
/// a text. No table of a request has so many entries.
const NO_INDEX: u32 = u32::MAX;
const MARKER_FUNCTION: u32 = u32::MAX - 1;
/// Bytes of an encoded frame beside its strings and attributes.
const FRAME_FIXED_BYTES: usize = 91;
/// Bytes of an encoded profile record beside its strings and attributes.
const RECORD_FIXED_BYTES: usize = 66;

const TOO_BIG_ORIGIN: &str = "its resource, scope or schema URL is over 64 KiB";

/// Why the walk of one profile ended early.
enum Stop {
    /// The profile is refused; the rest of the request is decoded.
    Reject(&'static str),
    /// The request is damaged.
    Corrupt(Fault),
}

impl From<Fault> for Stop {
    fn from(f: Fault) -> Self {
        Stop::Corrupt(f)
    }
}

/// Converts serialized OTLP profiles requests into batches of the profile
/// buffer table.
///
/// Like the other decoders it holds only its limits. A batch is closed when
/// the limits or the default limits (8,192 rows, 32 MiB) are reached,
/// whichever comes first.
#[derive(Debug, Clone, Copy)]
pub struct ProfileDecoder {
    limits: BatchLimits,
}

impl ProfileDecoder {
    /// Creates a decoder that closes a batch when `limits` is reached.
    ///
    /// What is rejected does not depend on `limits`. The memory bound of
    /// [`PROFILE_DECODE_FACTOR`] holds only for [`BatchLimits::DEFAULT`] or
    /// larger: a smaller batch stores shared values again more often than was
    /// charged.
    pub fn new(limits: BatchLimits) -> Self {
        Self { limits }
    }

    /// Decodes a serialized `ExportProfilesServiceRequest`.
    ///
    /// Rows come out in the order the samples appear in the request. Damaged
    /// input is [`nwdb_core::Error::Corrupt`] and nothing is returned for it.
    /// A profile that cannot be stored is skipped whole and the rest is
    /// decoded. Replay of the write-ahead log uses this call.
    pub fn decode(&self, request: &[u8]) -> Result<Vec<RecordBatch>> {
        self.decode_with_stats(request).map(|(batches, _)| batches)
    }

    /// Like [`decode`](Self::decode), and also reports what was converted.
    /// `rows` counts samples; `profiles` and `rejected` count profiles.
    pub fn decode_with_stats(&self, request: &[u8]) -> Result<(Vec<RecordBatch>, DecodeStats)> {
        let limit = (request.len() as u64)
            .saturating_mul(PROFILE_DECODE_FACTOR as u64)
            .saturating_add(ALLOWANCE as u64);
        let mut walk = Walk {
            dict: Dict::new(request, Budget::new(limit))?,
            builder: ProfileBatchBuilder::new(self.limits),
            batches: Vec::new(),
            stats: DecodeStats::default(),
            batch: Batch {
                number: 1,
                rows: 0,
                bytes: 0,
            },
            cuts: Vec::new(),
            stacks: HashMap::new(),
            frames: HashMap::new(),
            texts: HashMap::new(),
            attr_texts: HashMap::new(),
            sets: HashMap::new(),
            links: HashMap::new(),
            list: Vec::new(),
            scratch: Scratch::default(),
        };
        walk.request(request)?;
        walk.flush();
        walk.stats.cut_names = walk.dict.cut_names;
        walk.stats.dropped_units = walk.dict.dropped_units;
        Ok((walk.batches, walk.stats))
    }
}

impl RecordDecoder for ProfileDecoder {
    fn decode(&self, record: &[u8]) -> Result<Vec<RecordBatch>> {
        ProfileDecoder::decode(self, record)
    }
}

/// The batch being filled as the budget sees it: never more forgiving than the
/// builder under the default limits, so what the builder stores again after a
/// cut has been charged again.
#[derive(Clone, Copy)]
struct Batch {
    number: u64,
    rows: usize,
    bytes: usize,
}

/// What is stored once per batch: the batch it was last charged in, and its
/// key in the builder once stored.
#[derive(Clone, Copy)]
struct Mark<K> {
    charged: u64,
    key: Option<K>,
}

impl<K> Default for Mark<K> {
    fn default() -> Self {
        Self {
            charged: 0,
            key: None,
        }
    }
}

struct Stack {
    frames: Box<[FrameRef]>,
    mark: Mark<StackKey>,
}

struct Set {
    bytes: usize,
    mark: Mark<AttrsKey>,
}

/// A resource or scope of the request: the origin values its rows share.
struct Level<'a> {
    origin: Origin<'a>,
    /// Set when every profile under it is refused.
    refused: Option<&'static str>,
    /// The batch its values were last charged in.
    charged: u64,
    keys: Option<OriginKeys>,
}

#[derive(Default)]
struct Scratch {
    values: Vec<i64>,
    timestamps: Vec<i64>,
    bytes: Vec<u8>,
    frames: Vec<FrameKey>,
}

struct Walk<'a> {
    dict: Dict<'a>,
    builder: ProfileBatchBuilder,
    batches: Vec<RecordBatch>,
    stats: DecodeStats,
    batch: Batch,
    /// The samples of the current profile after which a batch ends.
    cuts: Vec<usize>,
    stacks: HashMap<i32, std::result::Result<Stack, &'static str>>,
    frames: HashMap<FrameRef, Mark<FrameKey>>,
    /// The batch each mapping (`false`) and function (`true`) text was last
    /// charged in.
    texts: HashMap<(bool, u32), u64>,
    /// The same for the sets of location attributes, which have no index.
    attr_texts: HashMap<Box<[u8]>, u64>,
    sets: HashMap<Box<[u32]>, Set>,
    links: HashMap<i32, Mark<LinkKey>>,
    /// The attribute list being gathered.
    list: Vec<u32>,
    scratch: Scratch,
}

/// The fields of a `Profile`, its samples apart.
#[derive(Default)]
struct Head<'a> {
    sample_type: Option<&'a [u8]>,
    period_type: Option<&'a [u8]>,
    time: u64,
    duration: u64,
    period: i64,
    id: &'a [u8],
    dropped_attributes: u32,
    payload_bytes: u64,
}

/// What a checked profile needs to be appended.
struct Checked<'a> {
    head: Head<'a>,
    time_ns: i64,
    start_ns: i64,
    types: [&'a str; 4],
    attrs: Vec<u8>,
    samples: usize,
}

/// The scalar fields of one `Sample`, its lists reduced to counts and a sum.
#[derive(Default)]
struct Sample {
    stack: i32,
    link: i32,
    values: usize,
    timestamps: usize,
    sum: i64,
    first: i64,
    last: i64,
}

impl Sample {
    fn value(&self) -> i64 {
        if self.values == 0 {
            self.timestamps as i64
        } else {
            self.sum
        }
    }
}

const TIME_TOO_LATE: &str = "a time or duration is past the year 2262";

fn time(v: u64) -> std::result::Result<i64, Stop> {
    i64::try_from(v).map_err(|_| Stop::Reject(TIME_TOO_LATE))
}

/// Calls `f` with each `int64` of one occurrence of the `values` field.
fn int64s(
    c: &mut Cur<'_>,
    w: Wire,
    mut f: impl FnMut(i64) -> std::result::Result<(), Stop>,
) -> std::result::Result<(), Stop> {
    if w == Wire::Len {
        let mut run = Cur::new(c.len_delimited()?);
        while run.remaining() > 0 {
            f(run.varint()? as i64)?;
        }
        Ok(())
    } else {
        f(c.expect_varint(w)? as i64)
    }
}

/// Calls `f` with each `fixed64` of one occurrence of the timestamps field.
fn fixed64s(
    c: &mut Cur<'_>,
    w: Wire,
    mut f: impl FnMut(u64) -> std::result::Result<(), Stop>,
) -> std::result::Result<(), Stop> {
    if w == Wire::Len {
        let run = c.len_delimited()?;
        let (words, rest) = run.as_chunks::<8>();
        if !rest.is_empty() {
            return Err(Fault::new("packed fixed64 run is not a multiple of 8 bytes").into());
        }
        words.iter().try_for_each(|b| f(u64::from_le_bytes(*b)))
    } else {
        f(c.expect_fixed64(w)?)
    }
}

fn sample(body: &[u8]) -> std::result::Result<Sample, Stop> {
    let mut s = Sample {
        first: i64::MAX,
        ..Sample::default()
    };
    let mut c = Cur::new(body);
    while let Some((f, w)) = c.next_field()? {
        match f {
            1 => s.stack = c.expect_varint(w)? as i32,
            3 => s.link = c.expect_varint(w)? as i32,
            4 => int64s(&mut c, w, |v| {
                s.values += 1;
                s.sum = s
                    .sum
                    .checked_add(v)
                    .ok_or(Stop::Reject("the values of a sample add up past 64 bits"))?;
                Ok(())
            })?,
            5 => fixed64s(&mut c, w, |v| {
                let v = time(v)?;
                s.timestamps += 1;
                if v > 0 {
                    s.first = s.first.min(v);
                }
                s.last = s.last.max(v);
                Ok(())
            })?,
            _ => c.skip(w)?,
        }
    }
    if s.values == 0 && s.timestamps == 0 {
        return Err(Stop::Reject("a sample has no value and no timestamp"));
    }
    if s.values != 0 && s.timestamps != 0 && s.values != s.timestamps {
        return Err(Stop::Reject(
            "a sample has different numbers of values and timestamps",
        ));
    }
    Ok(s)
}

/// Calls `f` with each `Sample` of a profile and its place among them.
fn samples<'a>(
    profile: &'a [u8],
    mut f: impl FnMut(usize, &'a [u8]) -> std::result::Result<(), Stop>,
) -> std::result::Result<(), Stop> {
    let mut c = Cur::new(profile);
    let mut n = 0;
    while let Some((field, w)) = c.next_field()? {
        if field == 2 {
            f(n, c.expect_len(w).at("samples")?)?;
            n += 1;
        } else {
            c.skip(w)?;
        }
    }
    Ok(())
}

/// Calls `f` with each index of the attribute list in field `field`.
fn indices(
    message: &[u8],
    field: u32,
    mut f: impl FnMut(i32) -> std::result::Result<(), Stop>,
) -> std::result::Result<(), Stop> {
    let mut c = Cur::new(message);
    while let Some((n, w)) = c.next_field()? {
        if n == field {
            int32s(&mut c, w, &mut f)?;
        } else {
            c.skip(w)?;
        }
    }
    Ok(())
}

impl<'a> Walk<'a> {
    fn flush(&mut self) {
        if !self.builder.is_empty() {
            self.stats.bytes_copied += self.builder.value_bytes() as u64;
            self.batches.push(self.builder.finish());
        }
    }

    fn request(&mut self, request: &'a [u8]) -> R<()> {
        let mut c = Cur::new(request);
        while let Some((f, w)) = c.next_field()? {
            if f == 1 {
                let rp = c.expect_len(w).at("resource_profiles")?;
                self.resource_profiles(rp).at("resource_profiles")?;
            } else {
                c.skip(w)?;
            }
        }
        Ok(())
    }

    /// The bytes of a resource or scope with its references followed: those
    /// received when it has none.
    fn plain(
        &mut self,
        raw: &'a [u8],
        attributes: u32,
    ) -> R<(Cow<'a, [u8]>, Option<&'static str>)> {
        if raw.len() > MAX_ORIGIN_BYTES {
            return Ok((Cow::Borrowed(&[]), Some(TOO_BIG_ORIGIN)));
        }
        let max = MAX_ORIGIN_BYTES.min(self.dict.budget.left());
        let mut buf = Vec::new();
        let mut out = resolve::Out {
            buf: &mut buf,
            max,
            referenced: false,
            moved: 0,
        };
        let written = resolve::message(&mut self.dict, raw, attributes, &mut out);
        let referenced = out.referenced;
        // Charged whatever came of it: refused work was still done.
        let nesting = out.moved / resolve::MOVED_PER_BYTE;
        let charged = self.dict.budget.charge(buf.len() + nesting);
        let written = written.and(charged);
        match written {
            Ok(()) if referenced => Ok((Cow::Owned(buf), None)),
            Ok(()) => Ok((Cow::Borrowed(raw), None)),
            Err(Stop::Reject(why)) => {
                // Cut off by the budget, not by the size limit.
                let why = if why == resolve::TOO_BIG && max < MAX_ORIGIN_BYTES {
                    match self.dict.budget.spend_all() {
                        Stop::Reject(over) => over,
                        Stop::Corrupt(f) => return Err(f),
                    }
                } else {
                    why
                };
                Ok((Cow::Borrowed(&[]), Some(why)))
            }
            Err(Stop::Corrupt(f)) => Err(f),
        }
    }

    fn resource_profiles(&mut self, body: &'a [u8]) -> R<()> {
        // The resource may come after the scope profiles on the wire.
        let (mut resource, mut schema_url) = (None, None);
        let mut c = Cur::new(body);
        while let Some((f, w)) = c.next_field()? {
            match f {
                1 => resource = Some(c.expect_len(w).at("resource")?),
                3 => {
                    schema_url = optional_str(c.expect_len(w).at("schema_url")?).at("schema_url")?
                }
                _ => c.skip(w)?,
            }
        }
        let (plain, mut refused) = match resource {
            Some(r) => {
                let (plain, refused) = self.plain(r, 1).at("resource")?;
                (Some(plain), refused)
            }
            None => (None, None),
        };
        if schema_url.is_some_and(|u| u.len() > MAX_ORIGIN_BYTES) {
            refused = Some(TOO_BIG_ORIGIN);
        }
        let mut service = match plain.as_deref() {
            Some(r) if refused.is_none() => service_name(r).at("resource")?,
            _ => None,
        };
        if service.is_some_and(|s| s.len() > MAX_SERVICE_BYTES) {
            refused = Some("its service.name is over 1,024 bytes");
            service = None;
        }
        let mut level = Level {
            origin: Origin {
                resource: plain.as_deref(),
                service_name: service,
                resource_schema_url: schema_url,
                ..Origin::default()
            },
            refused,
            charged: 0,
            keys: None,
        };
        self.stats.resources += 1;

        let mut c = Cur::new(body);
        while let Some((f, w)) = c.next_field()? {
            if f == 2 {
                let sp = c.expect_len(w).at("scope_profiles")?;
                self.scope_profiles(sp, &mut level).at("scope_profiles")?;
            } else {
                c.skip(w)?;
            }
        }
        Ok(())
    }

    fn scope_profiles(&mut self, body: &'a [u8], resource: &mut Level<'_>) -> R<()> {
        let (mut scope, mut schema_url) = (None, None);
        let mut c = Cur::new(body);
        while let Some((f, w)) = c.next_field()? {
            match f {
                1 => scope = Some(c.expect_len(w).at("scope")?),
                3 => {
                    schema_url = optional_str(c.expect_len(w).at("schema_url")?).at("schema_url")?
                }
                _ => c.skip(w)?,
            }
        }
        let (plain, mut refused) = match scope {
            Some(s) => {
                let (plain, refused) = self.plain(s, 3).at("scope")?;
                (Some(plain), refused)
            }
            None => (None, None),
        };
        if schema_url.is_some_and(|u| u.len() > MAX_ORIGIN_BYTES) {
            refused = Some(TOO_BIG_ORIGIN);
        }
        let mut origin = match plain.as_deref() {
            Some(s) if refused.is_none() => instrumentation_scope(s).at("scope")?,
            _ => Origin::default(),
        };
        origin.scope_schema_url = schema_url;
        let mut level = Level {
            origin,
            refused,
            charged: 0,
            keys: None,
        };
        self.stats.scopes += 1;

        let mut c = Cur::new(body);
        while let Some((f, w)) = c.next_field()? {
            if f == 2 {
                let p = c.expect_len(w).at("profiles")?;
                self.profile(p, resource, &mut level).at("profiles")?;
            } else {
                c.skip(w)?;
            }
        }
        Ok(())
    }

    /// Checks one profile whole, then appends it; or counts why not.
    fn profile(
        &mut self,
        body: &'a [u8],
        resource: &mut Level<'_>,
        scope: &mut Level<'_>,
    ) -> R<()> {
        let before = self.batch;
        self.cuts.clear();
        let checked = match resource.refused.or(scope.refused) {
            Some(why) => Err(Stop::Reject(why)),
            None => self.check(body, resource, scope),
        };
        match checked {
            Ok(p) => match self.append(body, p, resource, scope) {
                Ok(()) => Ok(()),
                Err(Stop::Corrupt(f)) => Err(f),
                Err(Stop::Reject(why)) => Err(Fault::new(why)),
            },
            Err(Stop::Corrupt(f)) => Err(f),
            Err(Stop::Reject(why)) => {
                // Nothing of it is stored. What it was charged stays spent, but
                // nothing may count as charged in the batch being filled, which
                // is still as full as it was.
                self.batch = Batch {
                    number: self.batch.number + 1,
                    ..before
                };
                self.stats.rejected += 1;
                if self.stats.rejected_reason.is_none() {
                    let n = self.stats.profiles + self.stats.rejected;
                    self.stats.rejected_reason = Some(format!("profile {n} of the request: {why}"));
                }
                Ok(())
            }
        }
    }

    /// Reads the fields and samples of a profile, resolves everything it
    /// reaches and charges everything appending it will store. Nothing is
    /// stored here.
    fn check(
        &mut self,
        body: &'a [u8],
        resource: &mut Level<'_>,
        scope: &mut Level<'_>,
    ) -> std::result::Result<Checked<'a>, Stop> {
        let mut head = Head::default();
        let mut c = Cur::new(body);
        while let Some((f, w)) = c.next_field()? {
            match f {
                1 => head.sample_type = Some(c.expect_len(w).at("sample_type")?),
                3 => head.time = c.expect_fixed64(w).at("time_unix_nano")?,
                4 => head.duration = c.expect_varint(w).at("duration_nano")?,
                5 => head.period_type = Some(c.expect_len(w).at("period_type")?),
                6 => head.period = c.expect_varint(w).at("period")? as i64,
                7 => head.id = c.expect_len(w).at("profile_id")?,
                8 => {
                    head.dropped_attributes =
                        c.expect_varint(w).at("dropped_attributes_count")? as u32
                }
                10 => {
                    head.payload_bytes += c.expect_len(w).at("original_payload")?.len() as u64;
                }
                _ => c.skip(w)?,
            }
        }

        let [sample_type, sample_unit] = self.value_type(head.sample_type)?;
        if sample_type.is_empty() {
            return Err(Stop::Reject("the sample type name is empty"));
        }
        let [period_type, period_unit] = self.value_type(head.period_type)?;
        let types = [sample_type, sample_unit, period_type, period_unit];

        self.list.clear();
        let mut len = 0;
        indices(body, 11, |i| self.dict.gather(i, &mut self.list, &mut len))?;
        let record = RECORD_FIXED_BYTES + types.iter().map(|t| t.len()).sum::<usize>() + len;
        let record_cost = 3 * record + VALUE_COST;
        self.dict.budget.charge(record_cost)?;
        let mut attrs = Vec::with_capacity(len);
        self.dict.write_list(&self.list, &mut attrs);

        let (mut count, mut first, mut last) = (0, i64::MAX, None);
        let mut record_charged = self.batch.number;
        samples(body, |at, body| {
            let s = sample(body)?;
            count += 1;
            if s.timestamps > 0 {
                first = first.min(s.first);
                last = last.max(Some(s.last));
            }
            let new_record = record_charged != self.batch.number;
            record_charged = self.batch.number;
            let (mut cost, mut bytes) = if new_record {
                (record_cost, record + 8)
            } else {
                (0, 0)
            };
            self.sample_cost(body, &s, resource, scope, &mut cost, &mut bytes)?;
            if at == 0 && !new_record {
                bytes += record + 8;
            }
            self.dict.budget.charge(cost)?;
            self.batch.rows += 1;
            self.batch.bytes += bytes;
            if self.batch.rows >= BATCH_ROWS || self.batch.bytes >= BATCH_BYTES {
                self.dict.budget.charge(BATCH_COST + 8)?;
                self.cuts.push(at);
                self.batch = Batch {
                    number: self.batch.number + 1,
                    rows: 0,
                    bytes: 0,
                };
            }
            Ok(())
        })?;

        let no_time = Stop::Reject("it has no time: no start and no timestamps");
        let (time_ns, start_ns) = if head.time == 0 {
            match last {
                Some(last) if last > 0 => (last, first),
                _ => return Err(no_time),
            }
        } else {
            let start = time(head.time)?;
            let end = start
                .checked_add(time(head.duration)?)
                .ok_or(Stop::Reject(TIME_TOO_LATE))?;
            (end, start)
        };
        time(head.duration)?;
        Ok(Checked {
            head,
            time_ns,
            start_ns,
            types,
            attrs,
            samples: count,
        })
    }

    /// The type and unit of a `ValueType`; both empty when there is none.
    fn value_type(&mut self, message: Option<&[u8]>) -> std::result::Result<[&'a str; 2], Stop> {
        let Some(message) = message else {
            return Ok([""; 2]);
        };
        let mut index = [0i32; 2];
        let mut c = Cur::new(message);
        while let Some((f, w)) = c.next_field()? {
            match f {
                1 | 2 => index[f as usize - 1] = c.expect_varint(w)? as i32,
                _ => c.skip(w)?,
            }
        }
        let mut out = [""; 2];
        for (out, index) in out.iter_mut().zip(index) {
            if self.dict.string_bytes(index)?.len() > MAX_TYPE_BYTES {
                return Err(Stop::Reject("a type or unit is over 1,024 bytes"));
            }
            *out = self.dict.string(index)?;
        }
        Ok(out)
    }

    /// Adds to `cost` what one row and the values it is the first of its batch
    /// to use will hold, and to `bytes` what the batch counts for them.
    fn sample_cost(
        &mut self,
        body: &[u8],
        s: &Sample,
        resource: &mut Level<'_>,
        scope: &mut Level<'_>,
        cost: &mut usize,
        bytes: &mut usize,
    ) -> std::result::Result<(), Stop> {
        let now = self.batch.number;
        // The row in the columns, and its lists once more while they are read.
        let row = ProfileBatchBuilder::row_bytes(s.values, s.timestamps);
        *bytes += row;
        *cost += row + 8 + 16 * (s.values + s.timestamps);

        self.list.clear();
        let mut len = 0;
        indices(body, 2, |i| self.dict.gather(i, &mut self.list, &mut len))?;
        if !self.sets.contains_key(self.list.as_slice()) {
            self.dict
                .budget
                .charge(entry_cost::<Box<[u32]>, Set>() + 4 * self.list.len())?;
            let set = Set {
                bytes: len,
                mark: Mark::default(),
            };
            self.sets.insert(self.list.as_slice().into(), set);
        }
        if let Some(set) = self.sets.get_mut(self.list.as_slice())
            && set.mark.charged != now
        {
            set.mark.charged = now;
            *cost += 3 * set.bytes + VALUE_COST;
            *bytes += set.bytes + 8;
        }

        if self.dict.link(s.link)? != [0; 24] {
            if !self.links.contains_key(&s.link) {
                self.dict
                    .budget
                    .charge(entry_cost::<i32, Mark<LinkKey>>())?;
            }
            let mark = self.links.entry(s.link).or_default();
            if mark.charged != now {
                mark.charged = now;
                *cost += 3 * 24 + VALUE_COST;
                *bytes += 24 + 8;
            }
        }

        level_cost(resource, now, cost, bytes);
        level_cost(scope, now, cost, bytes);

        self.stack_cost(s.stack, cost, bytes)
    }

    fn stack_cost(
        &mut self,
        index: i32,
        cost: &mut usize,
        bytes: &mut usize,
    ) -> std::result::Result<(), Stop> {
        if !self.stacks.contains_key(&index) {
            self.dict
                .budget
                .charge(entry_cost::<i32, std::result::Result<Stack, &str>>())?;
            let verdict = match self.dict.stack_frames(index) {
                Ok((frames, cut)) => {
                    self.dict.budget.charge(12 * frames.len())?;
                    self.stats.cut_stacks += u64::from(cut);
                    Ok(Stack {
                        frames: frames.into(),
                        mark: Mark::default(),
                    })
                }
                Err(Stop::Reject(why)) if self.dict.budget.left() > 0 => Err(why),
                Err(e) => return Err(e),
            };
            self.stacks.insert(index, verdict);
        }
        let stack = match self.stacks.get_mut(&index) {
            Some(Ok(stack)) => stack,
            Some(Err(why)) => return Err(Stop::Reject(why)),
            None => unreachable!("inserted above"),
        };
        let now = self.batch.number;
        if stack.mark.charged == now {
            return Ok(());
        }
        stack.mark.charged = now;
        let n = stack.frames.len();
        *cost += 12 * n + STACK_COST;
        *bytes += 16 + 4 * n + 4;
        for &frame in &stack.frames {
            if !bare(frame) && !self.frames.contains_key(&frame) {
                self.dict
                    .budget
                    .charge(entry_cost::<FrameRef, Mark<FrameKey>>())?;
            }
            let mark = mark_of(&mut self.frames, &mut self.dict, frame);
            if mark.charged != now {
                mark.charged = now;
                let texts = (&mut self.texts, &mut self.attr_texts);
                frame_cost(&mut self.dict, texts, now, frame, cost, bytes)?;
            }
        }
        Ok(())
    }

    /// Stores the rows of a checked profile. All of it has been charged.
    fn append(
        &mut self,
        body: &'a [u8],
        p: Checked<'a>,
        resource: &mut Level<'_>,
        scope: &mut Level<'_>,
    ) -> std::result::Result<(), Stop> {
        let id: Option<[u8; 16]> = p.head.id.try_into().ok();
        let [sample_type, sample_unit, period_type, period_unit] = p.types;
        let mut record = Vec::new();
        ProfileRecord {
            profile_id: id.filter(|id| *id != [0; 16]),
            profile_start_ns: p.start_ns,
            duration_ns: time(p.head.duration)?,
            sample_type,
            sample_unit,
            period_type,
            period_unit,
            period: p.head.period,
            attrs: &p.attrs,
            dropped_attributes_count: p.head.dropped_attributes,
        }
        .encode(&mut record);
        let mut profile: Option<ProfileKey> = None;
        let mut cuts = std::mem::take(&mut self.cuts);
        let mut next_cut = cuts.iter().peekable();
        samples(body, |at, body| {
            let s = sample(body)?;
            self.row(body, &s, p.time_ns, &record, &mut profile, resource, scope)?;
            let cut = next_cut.next_if(|c| **c == at).is_some();
            if cut || self.builder.is_full() {
                self.flush();
            }
            Ok(())
        })?;
        cuts.clear();
        self.cuts = cuts;
        self.stats.rows += p.samples as u64;
        self.stats.profiles += 1;
        self.stats.empty_profiles += u64::from(p.samples == 0);
        self.stats.odd_profile_ids += u64::from(!matches!(p.head.id.len(), 0 | 16));
        self.stats.dropped_payload_bytes += p.head.payload_bytes;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn row(
        &mut self,
        body: &[u8],
        s: &Sample,
        time_ns: i64,
        record: &[u8],
        profile: &mut Option<ProfileKey>,
        resource: &mut Level<'_>,
        scope: &mut Level<'_>,
    ) -> std::result::Result<(), Stop> {
        let builder = &mut self.builder;
        let scratch = &mut self.scratch;
        let refused = |_| Stop::Reject("an encoded value does not decode");

        if !resource.keys.is_some_and(|k| builder.is_current_origin(&k)) {
            resource.keys = Some(builder.intern_origin(&resource.origin));
        }
        if !scope.keys.is_some_and(|k| builder.is_current_origin(&k)) {
            scope.keys = Some(builder.intern_origin(&scope.origin));
        }
        let (Some(r), Some(sc)) = (resource.keys, scope.keys) else {
            unreachable!("set above");
        };
        let origin = OriginKeys::combine(&r, &sc);

        let profile = match *profile {
            Some(k) if builder.is_current_profile(k) => k,
            _ => *profile.insert(builder.intern_profile(record).map_err(refused)?),
        };

        self.list.clear();
        let mut len = 0;
        indices(body, 2, |i| self.dict.gather(i, &mut self.list, &mut len))?;
        let Some(set) = self.sets.get_mut(self.list.as_slice()) else {
            unreachable!("every set was seen by check");
        };
        let attrs = match set.mark.key {
            Some(k) if builder.is_current_attrs(k) => k,
            _ => {
                scratch.bytes.clear();
                self.dict.write_list(&self.list, &mut scratch.bytes);
                *set.mark.key.insert(builder.intern_attrs(&scratch.bytes))
            }
        };

        let ids = self.dict.link(s.link)?;
        let link = match self.links.get_mut(&s.link) {
            Some(mark) if ids != [0; 24] => match mark.key {
                Some(k) if builder.is_current_link(k) => Some(k),
                _ => {
                    mark.key = builder.intern_link(link_of(&ids));
                    mark.key
                }
            },
            _ => None,
        };

        let Some(Ok(stack)) = self.stacks.get_mut(&s.stack) else {
            unreachable!("every stack was seen by check");
        };
        let stack_key = match stack.mark.key {
            Some(k) if builder.is_current_stack(k) => k,
            _ => {
                scratch.frames.clear();
                for &frame in &stack.frames {
                    let key = match mark_of(&mut self.frames, &mut self.dict, frame).key {
                        Some(k) if builder.is_current_frame(k) => k,
                        _ => {
                            scratch.bytes.clear();
                            frame_of(&self.dict, frame).encode(&mut scratch.bytes);
                            let (k, _) = builder.intern_frame(&scratch.bytes).map_err(refused)?;
                            mark_of(&mut self.frames, &mut self.dict, frame).key = Some(k);
                            k
                        }
                    };
                    scratch.frames.push(key);
                }
                *stack.mark.key.insert(builder.intern_stack(&scratch.frames))
            }
        };

        scratch.values.clear();
        scratch.timestamps.clear();
        scratch.values.reserve_exact(s.values);
        scratch.timestamps.reserve_exact(s.timestamps);
        let mut c = Cur::new(body);
        while let Some((f, w)) = c.next_field()? {
            match f {
                4 => int64s(&mut c, w, |v| {
                    scratch.values.push(v);
                    Ok(())
                })?,
                5 => fixed64s(&mut c, w, |v| {
                    scratch.timestamps.push(time(v)?);
                    Ok(())
                })?,
                _ => c.skip(w)?,
            }
        }

        builder.append(&ProfileRow {
            origin,
            profile,
            attrs,
            link,
            stack: stack_key,
            time_ns,
            value: s.value(),
            values: &scratch.values,
            timestamps: &scratch.timestamps,
        });
        Ok(())
    }
}

/// True for the frame of a location without lines.
fn bare(frame: FrameRef) -> bool {
    frame.line == NO_LINE && frame.location != MARKER
}

/// Where the batch and key of a frame are kept: with the location for one
/// without lines, else in the table of frames.
fn mark_of<'s>(
    frames: &'s mut HashMap<FrameRef, Mark<FrameKey>>,
    dict: &'s mut Dict<'_>,
    frame: FrameRef,
) -> &'s mut Mark<FrameKey> {
    if bare(frame) {
        dict.mark(frame.location)
    } else {
        frames.entry(frame).or_default()
    }
}

/// The batch each text was last charged in: of mappings (`false`) and
/// functions (`true`) by index, and of sets of location attributes, which have
/// none, by content.
type Texts<'a> = (
    &'a mut HashMap<(bool, u32), u64>,
    &'a mut HashMap<Box<[u8]>, u64>,
);

/// One frame stored in a batch: its entry, the texts no frame of the batch had
/// before, and the work of making it, which is done on the whole of it.
fn frame_cost(
    dict: &mut Dict<'_>,
    (texts, attr_texts): Texts<'_>,
    now: u64,
    at: FrameRef,
    cost: &mut usize,
    bytes: &mut usize,
) -> std::result::Result<(), Stop> {
    let (mapping, function) = if at.location == MARKER {
        (NO_INDEX, MARKER_FUNCTION)
    } else {
        let function = dict.line(at).and_then(|(f, ..)| Some(f?.0));
        let mapping = dict.found(at.location).mapping;
        (mapping.unwrap_or(NO_INDEX), function.unwrap_or(NO_INDEX))
    };
    let f = frame_of(dict, at);
    let len = frame_len(&f);
    let mapping_len = f.mapping_file_name.len() + f.mapping_attrs.len();
    let function_len = f.function_name.len() + f.system_name.len() + f.file_name.len();
    let [mapping_fixed, function_fixed, attrs_fixed] = TEXT_FIXED_BYTES;
    let attrs_len = attrs_fixed + f.location_attrs.len();
    let attrs = f.location_attrs;
    // Of the text to store: kept while the batch grows, then copied behind the
    // frames.
    let mut text = |len: usize| {
        *cost += 4 * len + VALUE_COST;
        *bytes += len + 8;
    };
    let new_attrs = match attr_texts.get_mut(attrs) {
        Some(charged) => {
            if *charged != now {
                *charged = now;
                text(attrs_len);
            }
            None
        }
        None => {
            text(attrs_len);
            Some(Box::<[u8]>::from(attrs))
        }
    };
    if let Some(attrs) = new_attrs {
        dict.budget
            .charge(entry_cost::<Box<[u8]>, u64>() + attrs.len())?;
        attr_texts.insert(attrs, now);
    }
    for (key, len) in [
        ((false, mapping), mapping_fixed + mapping_len),
        ((true, function), function_fixed + function_len),
    ] {
        if !texts.contains_key(&key) {
            dict.budget.charge(entry_cost::<(bool, u32), u64>())?;
        }
        let charged = texts.entry(key).or_default();
        if *charged != now {
            *charged = now;
            text(len);
        }
    }
    *cost += FRAME_COST + len / resolve::MOVED_PER_BYTE;
    *bytes += FRAME_ENTRY_BYTES + 8;
    Ok(())
}

/// The origin values of a resource or scope, if this batch has not been
/// charged for them.
fn level_cost(level: &mut Level<'_>, now: u64, cost: &mut usize, bytes: &mut usize) {
    if level.charged == now {
        return;
    }
    level.charged = now;
    let o = &level.origin;
    for value in [
        o.resource,
        o.service_name.map(str::as_bytes),
        o.resource_schema_url.map(str::as_bytes),
        o.scope,
        o.scope_name.map(str::as_bytes),
        o.scope_version.map(str::as_bytes),
        o.scope_schema_url.map(str::as_bytes),
    ]
    .into_iter()
    .flatten()
    {
        *cost += 3 * value.len() + VALUE_COST;
        *bytes += value.len() + 8;
    }
}

fn link_of(ids: &[u8; 24]) -> Link {
    let (mut trace, mut span) = (TraceId::default(), SpanId::default());
    trace.0.copy_from_slice(&ids[..16]);
    span.0.copy_from_slice(&ids[16..]);
    Link {
        trace_id: Some(trace),
        span_id: Some(span),
    }
}

fn frame_len(f: &Frame<'_>) -> usize {
    FRAME_FIXED_BYTES
        + f.function_name.len()
        + f.system_name.len()
        + f.file_name.len()
        + f.mapping_file_name.len()
        + f.mapping_attrs.len()
        + f.location_attrs.len()
}

/// The frame a [`FrameRef`] of a checked stack stands for.
fn frame_of<'s>(dict: &'s Dict<'_>, at: FrameRef) -> Frame<'s> {
    if at.location == MARKER {
        return Frame::truncated();
    }
    let location = dict.found(at.location);
    let mut frame = Frame {
        inlined: at.inlined,
        address_is_normalised: location.normalised,
        address: location.address,
        location_attrs: &location.attrs,
        raw_address: location.raw_address,
        ..Frame::default()
    };
    if let Some(m) = location.mapping.and_then(|m| dict.found_mapping(m)) {
        frame.mapping_file_name = m.file_name;
        frame.mapping_attrs = &m.attrs;
        frame.memory_start = m.start;
        frame.memory_limit = m.limit;
        frame.file_offset = m.offset;
    }
    if let Some((function, line, column)) = dict.line(at) {
        frame.line = line;
        frame.column = column;
        if let Some((_, f)) = function {
            frame.function_name = f.name;
            frame.system_name = f.system_name;
            frame.file_name = f.file_name;
            frame.start_line = f.start_line;
        }
    }
    frame
}
