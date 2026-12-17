//! The files of a part held in memory, with a record of every call made on
//! them and switches to make a source fail, for tests of readers that take a
//! [`PartFiles`].

use nwdb_core::{PartFiles, ReadAt, Unavailable};
use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// What was asked of a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The file was opened.
    Open,
    /// Its size was asked for.
    Size,
    /// `read_once`.
    Once,
    /// `read_exact_at`.
    Exact,
    /// `prefetch`, one entry per range.
    Prefetch,
}

/// One call on a file of the part.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Call {
    /// The file's name.
    pub file: String,
    /// What was asked.
    pub kind: Kind,
    /// First byte (0 for an open or a size).
    pub offset: u64,
    /// Number of bytes (0 for an open or a size).
    pub len: u64,
}

/// Which calls fail with [`Unavailable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fail {
    /// None.
    Nothing,
    /// Every call on a file, including the open.
    Everything,
    /// `read_exact_at` only.
    Exact,
    /// `prefetch` only.
    Prefetch,
}

struct Shared {
    calls: Mutex<Vec<Call>>,
    fail: Mutex<Fail>,
    remote: AtomicBool,
}

/// The files of a part, in memory.
pub struct MemParts {
    files: Mutex<BTreeMap<String, Arc<Vec<u8>>>>,
    shared: Arc<Shared>,
}

impl MemParts {
    /// Holds the files of the directory `dir`.
    pub fn from_dir(dir: &Path) -> Self {
        let files = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (
                    e.file_name().into_string().unwrap(),
                    Arc::new(std::fs::read(e.path()).unwrap()),
                )
            })
            .collect();
        Self {
            files: Mutex::new(files),
            shared: Arc::new(Shared {
                calls: Mutex::default(),
                fail: Mutex::new(Fail::Nothing),
                remote: AtomicBool::new(false),
            }),
        }
    }

    /// Replaces the bytes of the file `name`, for files opened from now on.
    pub fn replace(&self, name: &str, bytes: Vec<u8>) {
        self.files
            .lock()
            .unwrap()
            .insert(name.to_string(), Arc::new(bytes));
    }

    /// The bytes of the file `name`.
    pub fn bytes(&self, name: &str) -> Arc<Vec<u8>> {
        self.files.lock().unwrap()[name].clone()
    }

    /// Chooses which calls fail, for the files already opened too.
    pub fn fail(&self, fail: Fail) {
        *self.shared.fail.lock().unwrap() = fail;
    }

    /// Makes the files answer [`ReadAt::is_remote`] with `remote`, for the
    /// files already opened too. Off by default, as for a local file.
    pub fn set_remote(&self, remote: bool) {
        self.shared.remote.store(remote, Ordering::Relaxed);
    }

    /// Every call so far, in order.
    pub fn calls(&self) -> Vec<Call> {
        self.shared.calls.lock().unwrap().clone()
    }

    /// Forgets the calls so far.
    pub fn clear(&self) {
        self.shared.calls.lock().unwrap().clear();
    }
}

struct MemFile {
    name: String,
    bytes: Arc<Vec<u8>>,
    shared: Arc<Shared>,
}

impl MemFile {
    fn note(&self, kind: Kind, offset: u64, len: u64) {
        self.shared.calls.lock().unwrap().push(Call {
            file: self.name.clone(),
            kind,
            offset,
            len,
        });
    }

    fn failing(&self, kinds: &[Fail]) -> io::Result<()> {
        let now = *self.shared.fail.lock().unwrap();
        if kinds.contains(&now) {
            Err(Unavailable::error(format!(
                "{}: the source is down",
                self.name
            )))
        } else {
            Ok(())
        }
    }
}

impl ReadAt for MemFile {
    fn size(&self) -> io::Result<u64> {
        self.note(Kind::Size, 0, 0);
        self.failing(&[Fail::Everything])?;
        Ok(self.bytes.len() as u64)
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.note(Kind::Exact, offset, buf.len() as u64);
        self.failing(&[Fail::Everything, Fail::Exact])?;
        self.bytes.as_slice().read_exact_at(buf, offset)
    }

    fn read_once(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.note(Kind::Once, offset, buf.len() as u64);
        self.failing(&[Fail::Everything])?;
        self.bytes.as_slice().read_exact_at(buf, offset)
    }

    fn prefetch(&self, ranges: &[Range<u64>]) -> io::Result<()> {
        for r in ranges {
            self.note(Kind::Prefetch, r.start, r.end - r.start);
        }
        self.failing(&[Fail::Everything, Fail::Prefetch])
    }

    fn is_remote(&self) -> bool {
        self.shared.remote.load(Ordering::Relaxed)
    }
}

impl PartFiles for MemParts {
    fn open(&self, name: &str) -> io::Result<Arc<dyn ReadAt>> {
        let file = MemFile {
            name: name.to_string(),
            bytes: self
                .files
                .lock()
                .unwrap()
                .get(name)
                .cloned()
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?,
            shared: self.shared.clone(),
        };
        file.note(Kind::Open, 0, 0);
        file.failing(&[Fail::Everything])?;
        Ok(Arc::new(file))
    }
}

/// Whether every byte of `read` lies inside the union of `ranges`.
pub fn covered(ranges: &[Range<u64>], read: Range<u64>) -> bool {
    let mut at = read.start;
    while at < read.end {
        match ranges
            .iter()
            .filter(|r| r.start <= at && at < r.end)
            .map(|r| r.end)
            .max()
        {
            Some(end) => at = end,
            None => return false,
        }
    }
    true
}
