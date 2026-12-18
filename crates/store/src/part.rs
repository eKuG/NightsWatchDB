//! The read side of a part that lives in a bucket: one source per file that
//! reads the local copy while there is one and the bucket after, all of them
//! tied to one per-part object that queues the part's objects for deletion
//! when the last reader is gone.

use std::collections::BTreeSet;
use std::fs::File;
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use bytes::Bytes;
use nwdb_core::{PartFiles, ReadAt, Unavailable, lock, part_dir_name};

use crate::Remote;
use crate::cache::{BLOCK_SIZE, BlockCache, BlockKey};

/// Ids of parts whose objects are to be deleted from the bucket.
///
/// The mutex inside is a leaf lock: nothing else is called while it is held,
/// so a push may come from a `Drop` that runs under any other lock.
#[derive(Debug, Default)]
pub struct DeleteQueue {
    ids: Mutex<Vec<u64>>,
}

impl DeleteQueue {
    /// An empty queue.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a part id.
    pub fn push(&self, id: u64) {
        lock(&self.ids).push(id);
    }

    /// Takes every id queued so far.
    pub fn drain(&self) -> Vec<u64> {
        std::mem::take(&mut *lock(&self.ids))
    }
}

/// The key of a file of a part in the bucket.
pub fn part_key(id: u64, name: &str) -> String {
    format!("parts/{}/{name}", part_dir_name(id))
}

/// Deletes the objects of part `id`. An object that is not there is not an
/// error, so a repeat is harmless.
pub fn delete_part(remote: &dyn Remote, id: u64, files: &[impl AsRef<str>]) -> io::Result<()> {
    let keys: Vec<String> = files.iter().map(|f| part_key(id, f.as_ref())).collect();
    remote.delete(&keys)
}

/// What every source of one part shares. When the last holder lets go and the
/// part is doomed, the part id goes on the delete queue. No I/O happens here.
struct PartInner {
    id: u64,
    remote: Arc<dyn Remote>,
    cache: Arc<BlockCache>,
    queue: Arc<DeleteQueue>,
    files: Vec<(String, u64)>,
    doomed: std::sync::atomic::AtomicBool,
}

impl Drop for PartInner {
    fn drop(&mut self) {
        if self.doomed.load(std::sync::atomic::Ordering::Acquire) {
            self.queue.push(self.id);
        }
    }
}

/// One file of a part: the local copy while it exists, the bucket after.
pub struct Tiered {
    local: RwLock<Option<File>>,
    file: u32,
    size: u64,
    key: String,
    part: Arc<PartInner>,
}

fn eof() -> io::Error {
    io::Error::from(io::ErrorKind::UnexpectedEof)
}

impl Tiered {
    /// A failed call of the bucket. Only a failure to reach it is
    /// `Unavailable`, which readers report as an I/O failure to try again. An
    /// object that is not there, or an answer of the wrong length, is a damaged
    /// part, as a local file that is missing or short is. Both come out as
    /// `UnexpectedEof`, the kind the readers already report as damage: an
    /// object that is not there holds none of the bytes the manifest records
    /// for it. Every other error, a body cut off in the middle included, is
    /// unavailable.
    fn remote_failed(&self, e: io::Error) -> io::Error {
        match e.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof => io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "part {} file {} ({}): the object is missing or ends early in the store: {e}",
                    self.part.id, self.part.files[self.file as usize].0, self.key
                ),
            ),
            _ => Unavailable::error(format!("{}: {e}", self.key)),
        }
    }

    /// The store answered with `got` bytes where `want` were asked for.
    fn wrong_length(&self, got: u64, want: u64) -> io::Error {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "part {} file {} ({}): the store returned {got} bytes, {want} were asked for",
                self.part.id, self.part.files[self.file as usize].0, self.key
            ),
        )
    }

    fn has_local(&self) -> bool {
        self.local
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// The byte range of block `b`.
    fn block_range(&self, b: u64) -> Range<u64> {
        b * BLOCK_SIZE..((b + 1) * BLOCK_SIZE).min(self.size)
    }

    fn block_key(&self, block: u64) -> BlockKey {
        BlockKey {
            part: self.part.id,
            file: self.file,
            block,
        }
    }

    /// Cuts the blocks `first..first + n` out of `got`, which starts at the
    /// first byte of block `first`, and keeps them in the cache. Each block
    /// is copied so that the cache holds what it counts.
    fn keep(&self, first: u64, n: u64, got: &Bytes) -> Vec<Bytes> {
        let base = first * BLOCK_SIZE;
        (first..first + n)
            .map(|b| {
                let r = self.block_range(b);
                let block = Bytes::copy_from_slice(
                    &got[(r.start - base) as usize..(r.end - base) as usize],
                );
                self.part.cache.insert(self.block_key(b), block.clone());
                block
            })
            .collect()
    }

    fn read_remote(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let end = offset
            .checked_add(buf.len() as u64)
            .filter(|e| *e <= self.size)
            .ok_or_else(eof)?;
        if buf.is_empty() {
            return Ok(());
        }
        let (b0, b1) = (offset / BLOCK_SIZE, (end - 1) / BLOCK_SIZE);
        let mut blocks: Vec<Option<Bytes>> = (b0..=b1)
            .map(|b| self.part.cache.get(&self.block_key(b)))
            .collect();
        let first = blocks.iter().position(Option::is_none);
        let last = blocks.iter().rposition(Option::is_none);
        if let (Some(first), Some(last)) = (first, last) {
            let (f, l) = (b0 + first as u64, b0 + last as u64);
            let want = self.block_range(f).start..self.block_range(l).end;
            let got = self
                .part
                .remote
                .get_range(&self.key, want.clone())
                .map_err(|e| self.remote_failed(e))?;
            if got.len() as u64 != want.end - want.start {
                return Err(self.wrong_length(got.len() as u64, want.end - want.start));
            }
            let fetched = self.keep(f, l - f + 1, &got);
            for (i, block) in fetched.into_iter().enumerate() {
                blocks[first + i].get_or_insert(block);
            }
        }
        for (b, block) in (b0..=b1).zip(blocks) {
            let block = block.expect("every block was found or fetched");
            let r = self.block_range(b);
            let from = offset.max(r.start);
            let to = end.min(r.end);
            buf[(from - offset) as usize..(to - offset) as usize]
                .copy_from_slice(&block[(from - r.start) as usize..(to - r.start) as usize]);
        }
        Ok(())
    }
}

impl ReadAt for Tiered {
    fn size(&self) -> io::Result<u64> {
        Ok(self.size)
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        if let Some(f) = &*self.local.read().unwrap_or_else(PoisonError::into_inner) {
            return f.read_exact_at(buf, offset);
        }
        self.read_remote(buf, offset)
    }

    fn read_once(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        if let Some(f) = &*self.local.read().unwrap_or_else(PoisonError::into_inner) {
            return f.read_exact_at(buf, offset);
        }
        let end = offset
            .checked_add(buf.len() as u64)
            .filter(|e| *e <= self.size)
            .ok_or_else(eof)?;
        if buf.is_empty() {
            return Ok(());
        }
        let got = self
            .part
            .remote
            .get_range(&self.key, offset..end)
            .map_err(|e| self.remote_failed(e))?;
        if got.len() != buf.len() {
            return Err(self.wrong_length(got.len() as u64, buf.len() as u64));
        }
        buf.copy_from_slice(&got);
        Ok(())
    }

    fn is_remote(&self) -> bool {
        !self.has_local()
    }

    fn prefetch(&self, ranges: &[Range<u64>]) -> io::Result<()> {
        if self.has_local() {
            return Ok(());
        }
        let mut wanted = BTreeSet::new();
        for r in ranges {
            let end = r.end.min(self.size);
            if r.start < end {
                wanted.extend(r.start / BLOCK_SIZE..=(end - 1) / BLOCK_SIZE);
            }
        }
        wanted.retain(|b| !self.part.cache.contains(&self.block_key(*b)));
        // Runs of consecutive blocks: (first block, how many).
        let mut runs: Vec<(u64, u64)> = Vec::new();
        for b in wanted {
            match runs.last_mut() {
                Some((first, n)) if *first + *n == b => *n += 1,
                _ => runs.push((b, 1)),
            }
        }
        if runs.is_empty() {
            return Ok(());
        }
        let want: Vec<Range<u64>> = runs
            .iter()
            .map(|(f, n)| self.block_range(*f).start..self.block_range(f + n - 1).end)
            .collect();
        let got = self
            .part
            .remote
            .get_ranges(&self.key, &want)
            .map_err(|e| self.remote_failed(e))?;
        if got.len() != want.len() {
            return Err(self.wrong_length(got.len() as u64, want.len() as u64));
        }
        if let Some((g, w)) = got
            .iter()
            .zip(&want)
            .find(|(g, w)| g.len() as u64 != w.end - w.start)
        {
            return Err(self.wrong_length(g.len() as u64, w.end - w.start));
        }
        for ((first, n), bytes) in runs.into_iter().zip(&got) {
            self.keep(first, n, bytes);
        }
        Ok(())
    }
}

struct Sources {
    by_file: Vec<Option<Arc<Tiered>>>,
    /// The directory the part's files are read from, until it is evicted.
    local_dir: Option<PathBuf>,
}

/// The sources of one part, one per file, shared by everyone who opens it.
pub struct PartSet {
    inner: Arc<PartInner>,
    sources: Mutex<Sources>,
}

impl PartSet {
    /// The part `id` with `files` as (name, size) exactly as the manifest
    /// records them. Sizes are trusted: no request ever asks the bucket for
    /// one. `local_dir` is the directory that holds the part's files now, if
    /// it is on this machine. `queue` receives the part's id when the part is
    /// doomed and its last holder is gone.
    pub fn new(
        remote: Arc<dyn Remote>,
        cache: Arc<BlockCache>,
        queue: Arc<DeleteQueue>,
        id: u64,
        files: Vec<(String, u64)>,
        local_dir: Option<PathBuf>,
    ) -> Self {
        let by_file = vec![None; files.len()];
        Self {
            inner: Arc::new(PartInner {
                id,
                remote,
                cache,
                queue,
                files,
                doomed: false.into(),
            }),
            sources: Mutex::new(Sources { by_file, local_dir }),
        }
    }

    /// Marks the part as removed from the manifest. When the last holder of
    /// the part's sources lets go, its id is pushed on the delete queue.
    pub fn doom(&self) {
        self.inner
            .doomed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Stops reading the local files and removes their directory; later
    /// reads come from the bucket. Returns the bytes of local files freed.
    /// Reads running at the same time are never wrong or failed: a read
    /// already in a local file finishes there, the next one goes remote.
    ///
    /// The directory is first renamed to `<name>.tmp`, so a crash in the
    /// middle leaves a name the start-up sweep removes. A part with no local
    /// files frees nothing and is left alone.
    pub fn evict_local(&self) -> io::Result<u64> {
        let mut s = lock(&self.sources);
        let Some(dir) = s.local_dir.take() else {
            return Ok(0);
        };
        let tmp = dir.with_file_name(format!(
            "{}.tmp",
            dir.file_name().unwrap_or_default().to_string_lossy()
        ));
        match std::fs::remove_dir_all(&tmp) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let moved = match std::fs::rename(&dir, &tmp) {
            Ok(()) => true,
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(e) => {
                s.local_dir = Some(dir);
                return Err(e);
            }
        };
        // Waits for reads in flight; any read that starts later sees no file.
        for source in s.by_file.iter().flatten() {
            source
                .local
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
        }
        if !moved {
            return Ok(0);
        }
        let mut freed = 0;
        for entry in std::fs::read_dir(&tmp)? {
            freed += entry?.metadata()?.len();
        }
        std::fs::remove_dir_all(&tmp)?;
        Ok(freed)
    }
}

impl PartFiles for PartSet {
    fn open(&self, name: &str) -> io::Result<Arc<dyn ReadAt>> {
        let part = &self.inner;
        let at = part
            .files
            .iter()
            .position(|(n, _)| n == name)
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        let mut s = lock(&self.sources);
        if let Some(t) = &s.by_file[at] {
            return Ok(t.clone());
        }
        let local = s
            .local_dir
            .as_ref()
            .map(|d| File::open(d.join(name)))
            .transpose()?;
        let t = Arc::new(Tiered {
            local: RwLock::new(local),
            file: at as u32,
            size: part.files[at].1,
            key: part_key(part.id, name),
            part: part.clone(),
        });
        s.by_file[at] = Some(t.clone());
        Ok(t)
    }

    fn location(&self) -> PathBuf {
        lock(&self.sources)
            .local_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from(format!("parts/{}", part_dir_name(self.inner.id))))
    }
}
