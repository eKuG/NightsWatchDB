//! Reading one profile part.

use super::writer::Sample;
use super::{
    ENTRY_GOES_ON, ENTRY_SLICE_BYTES, ENTRY_START, FOOTER_BYTES, Footer, MAGIC, MAX_ENTRY_BYTES,
    PROFILE_FRAMES_FILE, PROFILE_INDEX_FILE, PROFILE_SAMPLES_FILE, PROFILE_STACKS_FILE,
    ProfileEntry, ProfileSortKey, SLICE_HEADER_BYTES, ServiceFilter, check_profile_format_version,
    observations, profile_col, profile_frame_at, profile_frames_schema, profile_samples_schema,
    profile_stacks_schema, service_key,
};
use crate::blocks::{Blocks, Key, u32_at};
use crate::held::Held;
use crate::reader::Table;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt32Type};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, FixedSizeBinaryArray, Int64Array, LargeBinaryArray,
    ListArray, RecordBatch, StringArray, UInt32Array,
};
use nwdb_core::{
    DirFiles, Error, MAX_PROFILE_PART_FRAMES, MAX_PROFILE_PART_SAMPLES, MAX_PROFILE_PART_STACKS,
    Origin, PartFiles, PartKind, PartMeta, Result, col, frame_id, stack_id,
};
use std::cmp::Ordering;
use std::collections::HashSet;
use std::ops::Range;
use std::path::{Path, PathBuf};

fn bad(msg: impl std::fmt::Display) -> Error {
    Error::corrupt_in(PROFILE_INDEX_FILE, msg)
}

fn bad_samples(msg: impl std::fmt::Display) -> Error {
    Error::corrupt_in(PROFILE_SAMPLES_FILE, msg)
}

fn bad_stacks(msg: impl std::fmt::Display) -> Error {
    Error::corrupt_in(PROFILE_STACKS_FILE, msg)
}

fn bad_frames(msg: impl std::fmt::Display) -> Error {
    Error::corrupt_in(PROFILE_FRAMES_FILE, msg)
}

/// Rows read at a time when `verify` goes over a table.
const VERIFY_ROWS: u64 = 8_192;

/// Reads one profile part. Of the directory only the table of its blocks is
/// held, 36 bytes a block; entries and table rows are read from the files.
///
/// # Cost of a read
///
/// Every call of [`samples`](Self::samples), [`stacks`](Self::stacks) and
/// [`frames`](Self::frames) builds a new Parquet reader for each row group it
/// touches. For each column asked for it reads, and decodes again, the column's
/// dictionary page if it has one (at most 1 MiB compressed input, up to the
/// whole dictionary of the row group in memory) and the data pages that hold a
/// wanted row (at most 1 MiB and 16,384 samples, 1,024 stacks or 4,096
/// frames).
/// Nothing is cached between calls. A source that is remote is told the ranges
/// first, so they are fetched in one batch.
pub struct ProfilePartReader {
    dir: PathBuf,
    meta: PartMeta,
    footer: Footer,
    blocks: Blocks,
    samples: Table,
    stacks: Table,
    frames: Table,
}

impl ProfilePartReader {
    /// Opens the part in `part_dir`, whose metadata is `meta`; see
    /// [`open_from`](Self::open_from).
    pub fn open(part_dir: impl AsRef<Path>, meta: &PartMeta) -> Result<Self> {
        Self::open_from(&DirFiles::new(part_dir.as_ref()), meta)
    }

    /// Opens the part whose files are `files` and whose metadata is `meta`.
    /// Checks, each failure being [`Error::Corrupt`] naming the file: the kind
    /// and format version of `meta`; the magic, format version and checksum of
    /// the footer of `profiles.idx`; that part id, window, counts and times are
    /// those of `meta`; the block table of the directory; and for each table its length, the checksum of its tail
    /// (page indexes and Parquet footer), its exact schema and its row count.
    ///
    /// Reads the footer, the block table and the tail of each table. No block
    /// of the directory is read, so its entries are checked when
    /// [`entries`](Self::entries) reads them, and their count only by
    /// [`verify`](Self::verify). No data page of a table is read: damage there is found when
    /// the page does not decode, or by [`verify`](Self::verify).
    pub fn open_from(files: &dyn PartFiles, meta: &PartMeta) -> Result<Self> {
        if meta.kind != PartKind::Profiles {
            return Err(Error::corrupt(format!(
                "the part's metadata is of a {:?} part, not a profile part",
                meta.kind
            )));
        }
        check_profile_format_version(meta.format_version)?;
        let file = files
            .open(PROFILE_INDEX_FILE)
            .map_err(|e| Error::part_file_open(PROFILE_INDEX_FILE, e))?;
        let len = file.size()?;
        if len < FOOTER_BYTES as u64 {
            return Err(bad(format!(
                "file has {len} bytes, fewer than the {FOOTER_BYTES} of the footer"
            )));
        }
        let mut f = [0u8; FOOTER_BYTES];
        file.read_once(&mut f, len - FOOTER_BYTES as u64)
            .map_err(|e| Error::read_failed(PROFILE_INDEX_FILE, e))?;
        if &f[0..4] != MAGIC {
            return Err(bad("bad magic: not a profile part"));
        }
        if let Err(Error::Corrupt(msg)) = check_profile_format_version(u32_at(&f, 4)) {
            return Err(bad(msg));
        }
        if crc32c::crc32c(&f[..FOOTER_BYTES - 4]) != u32_at(&f, FOOTER_BYTES - 4) {
            return Err(bad("footer checksum mismatch"));
        }
        let footer = Footer::decode(&f);
        if footer.part_id != meta.part_id
            || footer.window_start_ns != meta.window_start_ns
            || footer.window_ns != meta.window_ns
        {
            return Err(bad(format!(
                "the footer is of part {} (window {} + {}), not of part {} (window {} + {})",
                footer.part_id,
                footer.window_start_ns,
                footer.window_ns,
                meta.part_id,
                meta.window_start_ns,
                meta.window_ns
            )));
        }
        if meta.files.get(PROFILE_INDEX_FILE) != Some(&len) {
            return Err(bad(format!(
                "file has {len} bytes but the part's metadata says {:?}",
                meta.files.get(PROFILE_INDEX_FILE)
            )));
        }
        if footer.samples != meta.rows
            || footer.stacks != meta.traces
            || footer.min_start_ns != meta.min_start_ns
            || footer.max_time_ns != meta.max_end_ns
        {
            return Err(bad(
                "the footer's sample count, stack count or times differ from the part's metadata",
            ));
        }
        if footer.samples > MAX_PROFILE_PART_SAMPLES
            || footer.stacks > MAX_PROFILE_PART_STACKS
            || footer.frames > MAX_PROFILE_PART_FRAMES
        {
            return Err(bad(format!(
                "{} samples, {} stacks and {} frames are past the caps",
                footer.samples, footer.stacks, footer.frames
            )));
        }
        if footer.entries == 0 || footer.entries > footer.samples || footer.stacks == 0 {
            return Err(bad(format!(
                "the footer has {} entries, {} samples and {} stacks",
                footer.entries, footer.samples, footer.stacks
            )));
        }
        let blocks = Blocks::open(
            file,
            PROFILE_INDEX_FILE,
            len,
            FOOTER_BYTES,
            footer.blocks,
            footer.table_crc,
        )?;

        let held = Held::new(files);
        let tables = [
            (
                PROFILE_SAMPLES_FILE,
                profile_samples_schema(),
                footer.samples,
            ),
            (PROFILE_STACKS_FILE, profile_stacks_schema(), footer.stacks),
            (PROFILE_FRAMES_FILE, profile_frames_schema(), footer.frames),
        ];
        for ((name, _, _), sum) in tables.iter().zip(footer.files) {
            let on_disk = held.open_and_size(name)?;
            if on_disk != sum.len || meta.files.get(*name) != Some(&on_disk) {
                return Err(Error::corrupt_in(
                    *name,
                    format!(
                        "file has {on_disk} bytes, {PROFILE_INDEX_FILE} recorded {} and the \
                         part's metadata says {:?}",
                        sum.len,
                        meta.files.get(*name)
                    ),
                ));
            }
        }
        let held: &dyn PartFiles = &held;
        let [samples, stacks, frames] = tables;
        let open = |(name, schema, rows): (&'static str, _, u64), i: usize| -> Result<Table> {
            let table = Table::open(
                held,
                name,
                PROFILE_INDEX_FILE,
                &schema,
                footer.files[i].len,
                Some(footer.tails[i]),
            )?;
            if table.rows() != rows {
                return Err(Error::corrupt_in(
                    name,
                    format!(
                        "{} rows but {PROFILE_INDEX_FILE} recorded {rows}",
                        table.rows()
                    ),
                ));
            }
            Ok(table)
        };
        Ok(Self {
            dir: held.location(),
            meta: meta.clone(),
            samples: open(samples, 0)?,
            stacks: open(stacks, 1)?,
            frames: open(frames, 2)?,
            blocks,
            footer,
        })
    }

    /// The directory the part was opened from, to name it in an error.
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// The metadata the part was opened with.
    pub fn meta(&self) -> &PartMeta {
        &self.meta
    }

    /// The directory entries `service` asks for, in the order of the samples:
    /// one for each run of equal service, types, units and period. Blocks are
    /// read as the iterator advances, one decoded block and the entry in hand
    /// being all it holds, and with a service named only the blocks that can
    /// hold it are read. Damage is found when its block is read: the entries
    /// before it come out, then the error, and the iterator ends.
    pub fn entries<'a>(&'a self, service: ServiceFilter<'a>) -> ProfileEntries<'a> {
        let key = match service {
            ServiceFilter::All => None,
            ServiceFilter::Named(name) => Some(service_key(Some(name))),
            ServiceFilter::Unnamed => Some(service_key(None)),
        };
        let (lo, hi) = self.blocks.range(key);
        ProfileEntries {
            blocks: &self.blocks,
            footer: &self.footer,
            service,
            start: lo,
            next: lo,
            end: hi,
            comp: Vec::new(),
            raw: Vec::new(),
            at: 0,
            pending: Vec::new(),
            // The block before holds smaller keys than the one asked for, so
            // an entry that runs on from it is not asked for.
            skipping: lo > 0,
            first_key: None,
            before: None,
            done: false,
        }
    }

    /// Number of samples.
    pub fn sample_count(&self) -> u64 {
        self.footer.samples
    }

    /// Number of distinct stacks.
    pub fn stack_count(&self) -> u64 {
        self.footer.stacks
    }

    /// Number of distinct frames.
    pub fn frame_count(&self) -> u64 {
        self.footer.frames
    }

    /// Reads `count` samples from row `first`. `projection` names the columns
    /// of [`profile_samples_schema`] to return, in the order wanted; `None`
    /// returns all. The batches hold the rows in order. Fails with
    /// [`Error::InvalidArgument`] if the rows are not inside the part.
    pub fn samples(
        &self,
        first: u64,
        count: u64,
        projection: Option<&[&str]>,
    ) -> Result<Vec<RecordBatch>> {
        let projection = self.samples.projection(projection)?;
        self.samples
            .read_rows(first, count, projection.as_ref(), false)
    }

    /// The samples of `rows` in chunks of at most `chunk_rows` rows (at least
    /// one), so that the caller can look at a deadline between chunks. A chunk
    /// also ends once it holds about 8 MiB, whatever its rows hold: samples
    /// with long lists give shorter chunks. Ends after the first error.
    pub fn sample_chunks<'a>(
        &'a self,
        rows: Range<u64>,
        chunk_rows: u64,
        projection: Option<&'a [&'a str]>,
    ) -> impl Iterator<Item = Result<Vec<RecordBatch>>> + 'a {
        let step = chunk_rows.max(1);
        let checked = self.samples.projection(projection).and_then(|p| {
            if rows.start < rows.end && rows.end > self.sample_count() {
                return Err(Error::invalid_argument(format!(
                    "rows {rows:?} are outside the {} samples",
                    self.sample_count()
                )));
            }
            Ok(p)
        });
        let (mut slices, mut error) = match checked {
            Ok(p) => {
                let n = step.min(SAMPLE_SLICE_ROWS) as usize;
                (Some(self.samples.read_slices(rows, p, n)), None)
            }
            Err(e) => (None, Some(e)),
        };
        let mut next: Option<RecordBatch> = None;
        std::iter::from_fn(move || {
            if let Some(e) = error.take() {
                return Some(Err(e));
            }
            let slices = slices.as_mut()?;
            let (mut out, mut held, mut bytes) = (Vec::new(), 0u64, 0usize);
            while held < step && bytes < CHUNK_BYTES {
                let batch = match next.take().map(Ok).or_else(|| slices.next()) {
                    Some(Ok(batch)) => batch,
                    Some(Err(e)) => return Some(Err(e)),
                    None => break,
                };
                // A batch that would pass the row bound opens the next chunk.
                if held + batch.num_rows() as u64 > step {
                    let fit = (step - held) as usize;
                    next = Some(batch.slice(fit, batch.num_rows() - fit));
                    out.push(batch.slice(0, fit));
                    break;
                }
                held += batch.num_rows() as u64;
                bytes += slice_bytes(&batch);
                out.push(batch);
            }
            (!out.is_empty()).then_some(Ok(out))
        })
    }

    /// The stacks at `rows`, which must be strictly ascending, as batches of
    /// at most 64 rows decoded one at a time, so that the caller can stop
    /// between them and count what it holds. For long lists; a short one is
    /// simpler with [`stacks`](Self::stacks).
    pub fn stack_slices<'a>(
        &'a self,
        rows: &'a [u32],
        projection: Option<&[&str]>,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>> + 'a> {
        slices(&self.stacks, rows, projection)
    }

    /// [`stack_slices`](Self::stack_slices) for the frames. A frame row can
    /// hold two attribute sets of up to 64 KiB each, which the file stores
    /// once and a read returns for every row.
    pub fn frame_slices<'a>(
        &'a self,
        rows: &'a [u32],
        projection: Option<&[&str]>,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>> + 'a> {
        slices(&self.frames, rows, projection)
    }

    /// The frames of the part, all columns, as slices.
    pub(super) fn all_frames(&self) -> impl Iterator<Item = Result<RecordBatch>> + '_ {
        self.frames
            .read_slices(0..self.frame_count(), None, LOOKUP_SLICE_ROWS)
    }

    /// Reads the stacks at `rows`, which must be strictly ascending, with a
    /// projection of [`profile_stacks_schema`]. The batches hold one row for
    /// each of `rows`, in order. Only the pages that hold them are read. All
    /// are returned at once: [`stack_slices`](Self::stack_slices) does not.
    pub fn stacks(&self, rows: &[u32], projection: Option<&[&str]>) -> Result<Vec<RecordBatch>> {
        let projection = self.stacks.projection(projection)?;
        self.stacks.read_selected(rows, projection.as_ref(), false)
    }

    /// Like [`stacks`](Self::stacks), for the frames, with a projection of
    /// [`profile_frames_schema`]. See [`profile_frame_at`] for turning a row
    /// into a [`Frame`](nwdb_core::Frame).
    pub fn frames(&self, rows: &[u32], projection: Option<&[&str]>) -> Result<Vec<RecordBatch>> {
        let projection = self.frames.projection(projection)?;
        self.frames.read_selected(rows, projection.as_ref(), false)
    }

    /// About how many bytes a row of a table takes uncompressed: the average
    /// of its row group, at least 1. The merge sizes its ranges with it.
    pub(super) fn estimated_row_bytes(&self, table: usize, row: u64) -> u64 {
        [&self.samples, &self.stacks, &self.frames][table].estimated_row_bytes(row)
    }

    /// Checks everything the format promises, reading all of the part: the
    /// length and CRC-32C of the three tables; that samples are in
    /// sort order, inside the window, and add up to their directory entries;
    /// that stacks are used in the order of their numbers and frames likewise,
    /// with every number inside its table and none unused; that each
    /// `frame_id` is the hash of its frame and each `stack_id` that of its
    /// frame ids; and that no id is stored twice. Fails with
    /// [`Error::Corrupt`] naming the file.
    ///
    /// The caps were checked at open. Holds one chunk of rows of each table,
    /// 20 bytes for each frame and a set of the stack ids.
    pub fn verify(&self) -> Result<()> {
        let f = &self.footer;
        self.samples.verify(f.files[0])?;
        self.stacks.verify(f.files[1])?;
        self.frames.verify(f.files[2])?;
        self.verify_samples()?;
        let ids = self.verify_frames()?;
        self.verify_stacks(&ids)
    }

    fn verify_samples(&self) -> Result<()> {
        let f = &self.footer;
        let mut used = 0u64;
        let (mut min_start, mut max_time) = (i64::MAX, i64::MIN);
        let mut count = 0u64;
        for e in self.entries(ServiceFilter::All) {
            let e = &e?;
            count += 1;
            let mut got = ProfileEntry {
                min_time_ns: i64::MAX,
                max_time_ns: i64::MIN,
                min_start_ns: i64::MAX,
                max_duration_ns: i64::MIN,
                sum: 0,
                observations: 0,
                times: 0,
                ..e.clone()
            };
            let rows = e.first_row..e.first_row + e.rows;
            for chunk in self.sample_chunks(rows, VERIFY_ROWS, None) {
                for batch in chunk? {
                    let arrays = SampleArrays::new(&batch)?;
                    for row in 0..batch.num_rows() {
                        let s = arrays.sample(row)?;
                        let identity = ProfileSortKey {
                            time_ns: 0,
                            ..s.key
                        };
                        if identity != e.identity() {
                            return Err(bad_samples(
                                "a sample does not have the key of its directory entry",
                            ));
                        }
                        let t = s.key.time_ns;
                        let inside = t
                            .checked_sub(f.window_start_ns)
                            .is_some_and(|d| (0..f.window_ns).contains(&d));
                        if !inside || (got.times > 0 && t < got.max_time_ns) {
                            return Err(bad_samples(format!(
                                "time_ns {t} is outside the window or out of order"
                            )));
                        }
                        got.times += u64::from(got.times == 0 || t != got.max_time_ns);
                        got.min_time_ns = got.min_time_ns.min(t);
                        got.max_time_ns = t;
                        got.min_start_ns = got.min_start_ns.min(s.profile_start_ns);
                        got.max_duration_ns = got.max_duration_ns.max(s.duration_ns);
                        got.sum += i128::from(s.value);
                        let n = observations(s.values.len(), s.timestamps.len());
                        if u64::try_from(s.observations) != Ok(n) {
                            return Err(bad_samples(
                                "observations of a sample do not agree with its lists",
                            ));
                        }
                        got.observations += n;
                        let stack = u64::from(arrays.stack(row));
                        if stack > used || stack >= f.stacks {
                            return Err(bad_samples(format!(
                                "stack {stack} is out of range or used before stack {used}"
                            )));
                        }
                        used += u64::from(stack == used);
                    }
                }
            }
            if got != *e {
                return Err(bad(format!(
                    "the directory entry {e:?} does not add up to its samples: {got:?}"
                )));
            }
            min_start = min_start.min(got.min_start_ns);
            max_time = max_time.max(got.max_time_ns);
        }
        if count != f.entries {
            return Err(bad(format!(
                "the directory holds {count} entries, the footer says {}",
                f.entries
            )));
        }
        if used != f.stacks {
            return Err(bad_stacks("a stack that no sample uses"));
        }
        if (min_start, max_time) != (f.min_start_ns, f.max_time_ns) {
            return Err(bad("the times of the footer are not those of the samples"));
        }
        Ok(())
    }

    /// Returns the frame ids in row order.
    fn verify_frames(&self) -> Result<Vec<[u8; 16]>> {
        let mut ids: Vec<[u8; 16]> = Vec::new();
        for batch in self.all_frames() {
            let batch = batch?;
            let stored = batch.column(0).as_fixed_size_binary();
            for row in 0..batch.num_rows() {
                let id = frame_id(&profile_frame_at(&batch, row));
                if stored.value(row) != id {
                    return Err(bad_frames("a frame_id is not the hash of its frame"));
                }
                ids.push(id);
            }
        }
        // Row numbers in the order of their ids, so that the ids are held once.
        let mut order: Vec<u32> = (0..ids.len() as u32).collect();
        order.sort_unstable_by_key(|&i| ids[i as usize]);
        if order
            .windows(2)
            .any(|w| ids[w[0] as usize] == ids[w[1] as usize])
        {
            return Err(bad_frames("a frame is stored twice"));
        }
        Ok(ids)
    }

    fn verify_stacks(&self, frame_ids: &[[u8; 16]]) -> Result<()> {
        let mut seen = HashSet::new();
        let mut used = 0usize;
        let mut members = Vec::new();
        let total = self.footer.stacks;
        let mut at = 0;
        while at < total {
            let n = VERIFY_ROWS.min(total - at);
            for batch in self.stacks.read_rows(at, n, None, false)? {
                let stored = batch.column(0).as_fixed_size_binary();
                let lists: &ListArray = batch.column(1).as_list();
                for row in 0..batch.num_rows() {
                    members.clear();
                    let frames = lists.value(row);
                    for &frame in frames.as_primitive::<UInt32Type>().values() {
                        let frame = frame as usize;
                        if frame > used || frame >= frame_ids.len() {
                            return Err(bad_stacks(format!(
                                "frame {frame} is out of range or used before frame {used}"
                            )));
                        }
                        used += usize::from(frame == used);
                        members.push(frame_ids[frame]);
                    }
                    let id = stack_id(&members);
                    if stored.value(row) != id {
                        return Err(bad_stacks("a stack_id is not the hash of its frames"));
                    }
                    if !seen.insert(id) {
                        return Err(bad_stacks("a stack is stored twice"));
                    }
                }
            }
            at += n;
        }
        if used != frame_ids.len() {
            return Err(bad_frames("a frame that no stack uses"));
        }
        Ok(())
    }
}

/// The most rows of one slice of stacks or frames, and of samples. Small, so
/// that a batch of the largest rows is some megabytes.
const LOOKUP_SLICE_ROWS: usize = 64;
const SAMPLE_SLICE_ROWS: u64 = 256;
/// A chunk of samples takes no further batch once it holds this much.
const CHUNK_BYTES: usize = 8 << 20;

/// What the rows of `batch` take, not counting buffers it shares.
fn slice_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|c| c.to_data().get_slice_memory_size().unwrap_or(0))
        .sum()
}

fn slices<'a>(
    table: &'a Table,
    rows: &'a [u32],
    projection: Option<&[&str]>,
) -> Result<impl Iterator<Item = Result<RecordBatch>> + 'a> {
    let projection = table.projection(projection)?;
    if rows.windows(2).any(|w| w[0] >= w[1])
        || rows.last().is_some_and(|&r| u64::from(r) >= table.rows())
    {
        return Err(Error::invalid_argument(
            "rows must ascend and lie inside their table",
        ));
    }
    let rows = rows.iter().map(|&r| u64::from(r));
    Ok(table.read_slices(rows, projection, LOOKUP_SLICE_ROWS))
}

/// Blocks of the directory announced to a remote source at a time.
const ANNOUNCE_BLOCKS: usize = 32;

/// The iterator of [`ProfilePartReader::entries`].
///
/// A record is a marker (an entry starts, or goes on), a `u16` length and that
/// many bytes, and a slice shorter than [`ENTRY_SLICE_BYTES`] ends its entry.
/// Checks the order of the entries, that their rows chain (from 0 and to the
/// sample count at the ends of the directory), that their times are in the
/// window and that a block starts with the key the table gives it.
pub struct ProfileEntries<'a> {
    blocks: &'a Blocks,
    footer: &'a Footer,
    service: ServiceFilter<'a>,
    start: usize,
    next: usize,
    end: usize,
    comp: Vec<u8>,
    raw: Vec<u8>,
    /// Where in `raw` the next record starts.
    at: usize,
    /// The slices of the entry in hand.
    pending: Vec<u8>,
    skipping: bool,
    /// The key of the block whose first record is part of the entry in hand.
    first_key: Option<Key>,
    /// The entry decoded last, for its order, rows and names.
    before: Option<ProfileEntry>,
    done: bool,
}

impl ProfileEntries<'_> {
    /// The next entry of the range, whether or not it is asked for.
    fn entry(&mut self) -> Result<Option<ProfileEntry>> {
        loop {
            if self.at == self.raw.len() {
                if self.next < self.end {
                    if (self.next - self.start).is_multiple_of(ANNOUNCE_BLOCKS) {
                        let to = self.end.min(self.next + ANNOUNCE_BLOCKS);
                        self.blocks.announce(self.next, to)?;
                    }
                    self.blocks.load(self.next, &mut self.comp, &mut self.raw)?;
                    self.next += 1;
                    self.at = 0;
                    continue;
                }
                if !self.pending.is_empty() {
                    return self.decode().map(Some);
                }
                let rows = self.before.as_ref().map_or(0, |e| e.first_row + e.rows);
                if self.end == self.blocks.len() && rows != self.footer.samples {
                    return Err(bad(format!(
                        "the directory ends after {rows} samples, the footer says {}",
                        self.footer.samples
                    )));
                }
                return Ok(None);
            }
            let cut = || bad("a record is cut short");
            let (head, after) = self.raw[self.at..]
                .split_at_checked(SLICE_HEADER_BYTES)
                .ok_or_else(cut)?;
            let len = usize::from(u16::from_le_bytes([head[1], head[2]]));
            let slice = after.get(..len).ok_or_else(cut)?;
            let after_record = self.at + SLICE_HEADER_BYTES + len;
            match head[0] {
                ENTRY_START => {
                    // The one before ended with a full slice. This record is
                    // looked at again on the next call.
                    if !self.pending.is_empty() {
                        return self.decode().map(Some);
                    }
                    self.skipping = false;
                }
                ENTRY_GOES_ON => {
                    if self.skipping {
                        self.at = after_record;
                        continue;
                    }
                    if self.pending.is_empty() {
                        return Err(bad("a continuation where an entry is expected"));
                    }
                }
                _ => return Err(bad("a record with an unknown marker")),
            }
            if len == 0 || len > ENTRY_SLICE_BYTES || self.pending.len() + len > MAX_ENTRY_BYTES {
                return Err(bad("a record of a length that no entry has"));
            }
            self.pending.extend_from_slice(slice);
            if self.at == 0 {
                self.first_key = Some(self.blocks.first_key(self.next - 1));
            }
            self.at = after_record;
            if len < ENTRY_SLICE_BYTES {
                return self.decode().map(Some);
            }
        }
    }

    /// Decodes and checks the entry in hand.
    fn decode(&mut self) -> Result<ProfileEntry> {
        let footer = self.footer;
        let mut rest = self.pending.as_slice();
        let e = ProfileEntry::decode(&mut rest, self.before.as_ref())
            .filter(|_| rest.is_empty())
            .ok_or_else(|| bad("an entry is damaged"))?;
        self.pending.clear();
        let in_window = |t: i64| {
            t.checked_sub(footer.window_start_ns)
                .is_some_and(|d| (0..footer.window_ns).contains(&d))
        };
        let follows = match &self.before {
            Some(b) => e.first_row == b.first_row + b.rows && b.identity() < e.identity(),
            None => self.start > 0 || e.first_row == 0,
        };
        let ok = follows
            && e.rows >= 1
            && e.first_row
                .checked_add(e.rows)
                .is_some_and(|end| end <= footer.samples)
            && e.min_time_ns <= e.max_time_ns
            && in_window(e.min_time_ns)
            && in_window(e.max_time_ns)
            && self
                .first_key
                .take()
                .is_none_or(|k| k == service_key(e.service_name.as_deref()));
        if !ok {
            return Err(bad("an entry is out of order or out of range"));
        }
        self.before = Some(e.clone());
        Ok(e)
    }
}

impl Iterator for ProfileEntries<'_> {
    type Item = Result<ProfileEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.done {
            let e = match self.entry() {
                Ok(Some(e)) => e,
                Ok(None) => break,
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            };
            let wanted = match self.service {
                ServiceFilter::All => return Some(Ok(e)),
                ServiceFilter::Named(name) => Some(name),
                ServiceFilter::Unnamed => None,
            };
            match e.service_name.as_deref().cmp(&wanted) {
                Ordering::Less => {}
                Ordering::Equal => return Some(Ok(e)),
                Ordering::Greater => break,
            }
        }
        self.done = true;
        None
    }
}

/// The columns of a batch of all of `samples.parquet`, typed, to read rows as
/// [`Sample`]s.
pub(super) struct SampleArrays {
    text: [DictionaryArray<Int32Type>; 9],
    blobs: [DictionaryArray<Int32Type>; 4],
    period: Int64Array,
    profile_id: FixedSizeBinaryArray,
    profile_start_ns: Int64Array,
    duration_ns: Int64Array,
    dropped: UInt32Array,
    time_ns: Int64Array,
    value: Int64Array,
    observations: Int64Array,
    values: ListArray,
    timestamps: ListArray,
    trace_id: FixedSizeBinaryArray,
    span_id: FixedSizeBinaryArray,
    stack: UInt32Array,
}

const TEXT: [&str; 9] = [
    col::SERVICE_NAME,
    col::SCOPE_NAME,
    col::SCOPE_VERSION,
    col::RESOURCE_SCHEMA_URL,
    col::SCOPE_SCHEMA_URL,
    profile_col::SAMPLE_TYPE,
    profile_col::SAMPLE_UNIT,
    profile_col::PERIOD_TYPE,
    profile_col::PERIOD_UNIT,
];
const BLOBS: [&str; 4] = [
    col::RESOURCE,
    col::SCOPE,
    profile_col::PROFILE_ATTRS,
    col::ATTRS,
];

fn column<'a>(batch: &'a RecordBatch, name: &str) -> &'a ArrayRef {
    batch
        .column_by_name(name)
        .expect("the schema was checked at open")
}

/// The value index of `row` of a dictionary, `None` for a null.
fn key(d: &DictionaryArray<Int32Type>, row: usize) -> Result<Option<usize>> {
    match d.key(row) {
        None if d.is_null(row) => Ok(None),
        Some(k) if k < d.values().len() => Ok(Some(k)),
        _ => Err(bad_samples("a dictionary key is outside its dictionary")),
    }
}

/// A fixed size value of the width the schema gives, `None` for a null.
fn fixed<const N: usize>(a: &FixedSizeBinaryArray, row: usize) -> Option<[u8; N]> {
    a.is_valid(row).then(|| a.value(row).try_into().ok())?
}

impl SampleArrays {
    /// `batch` has the schema of the samples table, all columns. A null in a
    /// column that has none is damage: open compares only names and types.
    pub(super) fn new(batch: &RecordBatch) -> Result<Self> {
        for field in profile_samples_schema().fields() {
            if !field.is_nullable() && column(batch, field.name()).null_count() > 0 {
                return Err(bad_samples(format!("a null in column {}", field.name())));
            }
        }
        let dict = |name| column(batch, name).as_dictionary::<Int32Type>().clone();
        let int = |name| column(batch, name).as_primitive::<Int64Type>().clone();
        let fixed = |name| column(batch, name).as_fixed_size_binary().clone();
        let list = |name| column(batch, name).as_list::<i32>().clone();
        let word = |name| column(batch, name).as_primitive::<UInt32Type>().clone();
        Ok(Self {
            text: TEXT.map(dict),
            blobs: BLOBS.map(dict),
            period: int(profile_col::PERIOD),
            profile_id: fixed(profile_col::PROFILE_ID),
            profile_start_ns: int(profile_col::PROFILE_START_NS),
            duration_ns: int(profile_col::DURATION_NS),
            dropped: word(col::DROPPED_ATTRIBUTES_COUNT),
            time_ns: int(col::TIME_NS),
            value: int(col::VALUE),
            observations: int(profile_col::OBSERVATIONS),
            values: list(col::VALUES),
            timestamps: list(col::TIMESTAMPS),
            trace_id: fixed(col::TRACE_ID),
            span_id: fixed(col::SPAN_ID),
            stack: word(col::STACK),
        })
    }

    pub(super) fn stack(&self, row: usize) -> u32 {
        self.stack.value(row)
    }

    fn str(&self, i: usize, row: usize) -> Result<Option<&str>> {
        let d = &self.text[i];
        let values: &StringArray = d.values().as_string();
        Ok(key(d, row)?.map(|k| values.value(k)))
    }

    fn bin(&self, i: usize, row: usize) -> Result<Option<&[u8]>> {
        let d = &self.blobs[i];
        let values: &LargeBinaryArray = d.values().as_binary();
        Ok(key(d, row)?.map(|k| values.value(k)))
    }

    fn ints(list: &ListArray, row: usize) -> &[i64] {
        let offsets = list.value_offsets();
        let values = list.values().as_primitive::<Int64Type>().values();
        &values[offsets[row] as usize..offsets[row + 1] as usize]
    }

    pub(super) fn sample(&self, row: usize) -> Result<Sample<'_>> {
        let need = |v: Option<_>| v.ok_or_else(|| bad_samples("a null in a column that has none"));
        let service_name = self.str(0, row)?;
        Ok(Sample {
            origin: Origin {
                service_name,
                scope_name: self.str(1, row)?,
                scope_version: self.str(2, row)?,
                resource_schema_url: self.str(3, row)?,
                scope_schema_url: self.str(4, row)?,
                resource: self.bin(0, row)?,
                scope: self.bin(1, row)?,
            },
            key: ProfileSortKey {
                service_name,
                sample_type: need(self.str(5, row)?)?,
                sample_unit: need(self.str(6, row)?)?,
                period_type: need(self.str(7, row)?)?,
                period_unit: need(self.str(8, row)?)?,
                period: self.period.value(row),
                time_ns: self.time_ns.value(row),
            },
            profile_id: fixed(&self.profile_id, row),
            profile_start_ns: self.profile_start_ns.value(row),
            duration_ns: self.duration_ns.value(row),
            profile_attrs: self.bin(2, row)?.unwrap_or_default(),
            dropped_attributes_count: self.dropped.value(row),
            value: self.value.value(row),
            observations: self.observations.value(row),
            values: Self::ints(&self.values, row),
            timestamps: Self::ints(&self.timestamps, row),
            attrs: self.bin(3, row)?.unwrap_or_default(),
            trace_id: fixed(&self.trace_id, row),
            span_id: fixed(&self.span_id, row),
        })
    }
}
