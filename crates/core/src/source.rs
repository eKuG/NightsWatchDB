//! Positioned reads over a part's files, so a reader does not care whether
//! the bytes are on a local disk or somewhere else.

use std::error::Error as StdError;
use std::fmt;
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

/// Something that can be read at any position and knows its length.
///
/// Reads take `&self` and carry their own offset, so one value serves many
/// threads at once with no shared cursor.
pub trait ReadAt: Send + Sync {
    /// Total length in bytes.
    fn size(&self) -> io::Result<u64>;

    /// Fills `buf` from `offset`; a read that would pass the end is
    /// `UnexpectedEof`.
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()>;

    /// Like [`ReadAt::read_exact_at`], for bytes the caller keeps itself (a
    /// footer, an index read whole, a checksum pass). A source that caches
    /// reads fetches exactly this range and does not cache it.
    fn read_once(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.read_exact_at(buf, offset)
    }

    /// The caller is about to read these ranges. A source that fetches over
    /// a network gets the missing ones in one batch. Ranges may cover more
    /// than will be read. The default does nothing.
    fn prefetch(&self, _ranges: &[Range<u64>]) -> io::Result<()> {
        Ok(())
    }

    /// Whether a read from this source is a request to a remote store right
    /// now. Readers announce ranges with [`ReadAt::prefetch`] and pick
    /// request-friendly read plans only when this is true, so a local read
    /// pays for none of it. A source can change its answer over time. The
    /// default is `false`.
    fn is_remote(&self) -> bool {
        false
    }
}

/// The files of one part, by name.
pub trait PartFiles {
    /// Opens the file `name` of the part. A file that is not there is
    /// `ErrorKind::NotFound`.
    fn open(&self, name: &str) -> io::Result<Arc<dyn ReadAt>>;

    /// Where the part is, to name it in a message. Empty when it has no
    /// place a person could look at.
    fn location(&self) -> PathBuf {
        PathBuf::new()
    }
}

/// The files of a part held in a local directory.
#[derive(Debug, Clone)]
pub struct DirFiles {
    dir: PathBuf,
}

impl DirFiles {
    /// Files of the part in `dir`.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }
}

impl PartFiles for DirFiles {
    fn open(&self, name: &str) -> io::Result<Arc<dyn ReadAt>> {
        Ok(Arc::new(std::fs::File::open(self.dir.join(name))?))
    }

    fn location(&self) -> PathBuf {
        self.dir.clone()
    }
}

/// Put inside an [`io::Error`] by a source to say that the bytes could not be
/// fetched (a network failure, a timeout), as opposed to the bytes being
/// wrong. Readers report it as an I/O failure and never as damage.
#[derive(Debug)]
pub struct Unavailable(pub String);

impl Unavailable {
    /// An [`io::Error`] that carries the marker.
    pub fn error(msg: impl fmt::Display) -> io::Error {
        io::Error::other(Self(msg.to_string()))
    }
}

impl fmt::Display for Unavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unavailable: {}", self.0)
    }
}

impl StdError for Unavailable {}

/// Whether `e` carries [`Unavailable`].
pub fn is_unavailable(e: &io::Error) -> bool {
    e.get_ref().is_some_and(|inner| inner.is::<Unavailable>())
}

/// An [`io::Error`] that carries [`Unavailable`], if `e` or anything in its
/// chain of sources is one. For errors from libraries that wrap the I/O error
/// they were given.
pub fn unavailable_in(e: &(dyn StdError + 'static)) -> Option<io::Error> {
    let mut cur = Some(e);
    while let Some(err) = cur {
        if let Some(inner) = err
            .downcast_ref::<io::Error>()
            .and_then(|io| io.get_ref())
            .and_then(|inner| inner.downcast_ref::<Unavailable>())
        {
            return Some(Unavailable::error(&inner.0));
        }
        cur = err.source();
    }
    None
}

fn eof() -> io::Error {
    io::Error::from(io::ErrorKind::UnexpectedEof)
}

impl ReadAt for [u8] {
    fn size(&self) -> io::Result<u64> {
        Ok(<[u8]>::len(self) as u64)
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let start = usize::try_from(offset).map_err(|_| eof())?;
        let end = start.checked_add(buf.len()).ok_or_else(eof)?;
        buf.copy_from_slice(self.get(start..end).ok_or_else(eof)?);
        Ok(())
    }
}

impl ReadAt for Vec<u8> {
    fn size(&self) -> io::Result<u64> {
        Ok(self.as_slice().len() as u64)
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.as_slice().read_exact_at(buf, offset)
    }
}

impl ReadAt for std::fs::File {
    fn size(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }

    #[cfg(unix)]
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(self, buf, offset)
    }

    #[cfg(windows)]
    fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            let n = std::os::windows::fs::FileExt::seek_read(self, buf, offset)?;
            if n == 0 {
                return Err(eof());
            }
            buf = &mut buf[n..];
            offset += n as u64;
        }
        Ok(())
    }
}

impl<T: ReadAt + ?Sized> ReadAt for &T {
    fn size(&self) -> io::Result<u64> {
        (**self).size()
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        (**self).read_exact_at(buf, offset)
    }

    fn read_once(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        (**self).read_once(buf, offset)
    }

    fn prefetch(&self, ranges: &[Range<u64>]) -> io::Result<()> {
        (**self).prefetch(ranges)
    }

    fn is_remote(&self) -> bool {
        (**self).is_remote()
    }
}

impl<T: ReadAt + ?Sized> ReadAt for Arc<T> {
    fn size(&self) -> io::Result<u64> {
        (**self).size()
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        (**self).read_exact_at(buf, offset)
    }

    fn read_once(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        (**self).read_once(buf, offset)
    }

    fn prefetch(&self, ranges: &[Range<u64>]) -> io::Result<()> {
        (**self).prefetch(ranges)
    }

    fn is_remote(&self) -> bool {
        (**self).is_remote()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marker_is_found_only_when_carried() {
        let e = Unavailable::error("timed out");
        assert!(is_unavailable(&e));
        assert!(!is_unavailable(&io::Error::other("disk")));
        assert!(!is_unavailable(&io::Error::from(io::ErrorKind::NotFound)));
        let wrapped: Box<dyn StdError + Send + Sync> = Box::new(e);
        assert!(unavailable_in(&*wrapped).is_some_and(|e| is_unavailable(&e)));
        let plain = io::Error::other("disk");
        assert!(unavailable_in(&plain).is_none());
    }

    #[test]
    fn dir_files_open_reads_and_reports_missing() {
        let dir = std::env::temp_dir().join(format!("nwdb-core-dirfiles-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("a"), b"hello").unwrap();
        let files = DirFiles::new(&dir);
        let f = files.open("a").unwrap();
        let mut b = [0u8; 3];
        f.read_once(&mut b, 1).unwrap();
        assert_eq!(&b, b"ell");
        assert_eq!(f.size().unwrap(), 5);
        assert_eq!(
            files.open("b").err().unwrap().kind(),
            io::ErrorKind::NotFound
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
