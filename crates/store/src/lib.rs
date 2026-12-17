//! Object storage for NightsWatchDB.
//!
//! The storage code is synchronous and the `object_store` crate is async.
//! [`Remote`] is the blocking surface the database needs from a bucket, and
//! [`ObjectRemote`] implements it over any store `object_store` can open from a
//! URL. [`BucketVersionFiles`] keeps the numbered manifest files in a bucket
//! with the fence that makes a second writer detectable. [`testing`] and
//! [`conformance`] are for tests of this crate and of the crates built on it.
//! See `README.md`.

use std::io;
use std::ops::Range;
use std::path::Path;

use bytes::Bytes;

mod bucket;
mod cache;
pub mod conformance;
mod counted;
mod object;
mod part;
mod runtime;
pub mod testing;

pub use bucket::BucketVersionFiles;
pub use cache::{BLOCK_SIZE, BlockCache, BlockKey};
pub use counted::{Counted, Counts};
pub use object::ObjectRemote;
pub use part::{DeleteQueue, PartSet, Tiered, delete_part, part_key};

/// The result of [`Remote::put_if_absent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Created {
    /// The key did not exist and now holds the bytes.
    Created,
    /// The key exists; nothing was written.
    Exists,
}

/// One object found by [`Remote::list`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    /// The key, relative to the prefix of the store's URL.
    pub key: String,
    /// The size of the object in bytes.
    pub size: u64,
}

/// What the database needs from a bucket, as blocking calls.
///
/// Keys are relative to the prefix of the URL the store was opened with and
/// use `/` between segments. Errors are [`io::Error`] with the kind that is
/// true: `NotFound` for a missing container or object where the call needs
/// one, `TimedOut` when the overall deadline of the call passed, `Other` for
/// the rest.
pub trait Remote: Send + Sync {
    /// Uploads a local file to `key`, replacing an object that is there. One
    /// request up to 16 MiB, a multipart upload above.
    fn put_file(&self, key: &str, file: &Path) -> io::Result<()>;

    /// Writes `bytes` to `key` only if nothing is there, in one request.
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> io::Result<Created>;

    /// The whole object, or `None` when it is not there.
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>>;

    /// One byte range. The range must lie inside the object.
    fn get_range(&self, key: &str, range: Range<u64>) -> io::Result<Bytes>;

    /// Several byte ranges of one object, in the order given. Every range must
    /// lie inside the object.
    fn get_ranges(&self, key: &str, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>>;

    /// Every object under `prefix` (recursively), with its size, sorted by
    /// key. The empty prefix lists the whole store.
    fn list(&self, prefix: &str) -> io::Result<Vec<Listed>>;

    /// Deletes objects. A key that is not there is not an error.
    fn delete(&self, keys: &[String]) -> io::Result<()>;
}
