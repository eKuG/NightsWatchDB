//! Where the numbered manifest files live: a trait, and the local-directory
//! implementation.

use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use nwdb_core::{Error, Result};

use crate::file::{TEMP_PREFIX, parse_version_file_name, version_file_name};

/// Test hook: runs inside `create`, after the temporary file is written and
/// before the link.
pub(crate) type CommitHook = Arc<dyn Fn() + Send + Sync>;

/// The numbered version files of one manifest.
///
/// A version file is created whole or not at all, and never changed after
/// that. The only write primitive is "create this version if it does not
/// exist", which is what makes two writers on one manifest detectable.
pub trait VersionFiles: Send + Sync {
    /// The versions present, in any order. Files that are not version files
    /// are not reported.
    fn list(&self) -> Result<Vec<u64>>;

    /// The bytes of one version, or `None` when it is not there.
    fn read(&self, version: u64) -> Result<Option<Vec<u8>>>;

    /// Creates `version` with `bytes` if it does not exist.
    ///
    /// * [`Error::Conflict`]: the version exists, or a higher one does;
    ///   nothing changed.
    /// * [`Error::Fatal`]: the version may or may not have been created and
    ///   the files cannot tell; the manifest handle is poisoned.
    /// * Any other error: nothing was created.
    fn create(&self, version: u64, bytes: &[u8]) -> Result<()>;

    /// Removes one version. A version that is not there is not an error.
    fn remove(&self, version: u64) -> Result<()>;

    /// Makes what `read` and `create` showed durable. Called after a load and
    /// after a successful `create`; a failure after `create` poisons the
    /// handle. Files that are durable on their own keep the default.
    fn sync(&self) -> Result<()> {
        Ok(())
    }

    /// Whether `Manifest::commit` removes old versions itself. An
    /// implementation for which removing costs requests, or must not happen
    /// under the commit lock, answers `false`, and the owner calls
    /// `Manifest::prune` instead.
    fn prunes_on_commit(&self) -> bool {
        true
    }
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Version files in a local directory.
pub(crate) struct LocalFiles {
    dir: PathBuf,
    hook: Mutex<Option<CommitHook>>,
}

impl LocalFiles {
    pub(crate) fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            hook: Mutex::new(None),
        }
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    pub(crate) fn set_hook(&self, hook: Option<CommitHook>) {
        *nwdb_core::lock(&self.hook) = hook;
    }

    fn write_and_link(&self, temp: &Path, bytes: &[u8], version: u64) -> Result<()> {
        let mut f = OpenOptions::new().write(true).create_new(true).open(temp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        drop(f);

        let hook = nwdb_core::lock(&self.hook).clone();
        if let Some(h) = hook {
            h();
        }

        // Kept even with a single writer: a handle that is far behind could
        // otherwise publish a version that old-file cleanup has already
        // removed, and no reader would ever load it. Refuse if this version
        // or anything newer exists.
        if self.list()?.into_iter().max().is_some_and(|h| h >= version) {
            return Err(conflict(version));
        }
        match fs::hard_link(temp, self.dir.join(version_file_name(version))) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => Err(conflict(version)),
            Err(e) => Err(e.into()),
        }
    }
}

fn conflict(version: u64) -> Error {
    Error::conflict(format!("manifest version {version} already exists"))
}

impl VersionFiles for LocalFiles {
    fn list(&self) -> Result<Vec<u64>> {
        let mut out = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            if let Some(v) = entry?
                .file_name()
                .to_str()
                .and_then(parse_version_file_name)
            {
                out.push(v);
            }
        }
        Ok(out)
    }

    fn read(&self, version: u64) -> Result<Option<Vec<u8>>> {
        match fs::read(self.dir.join(version_file_name(version))) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn create(&self, version: u64, bytes: &[u8]) -> Result<()> {
        // Defence only: with one writer per data directory nothing else
        // removes our temporary file. A second handle's `open` would remove
        // every temporary file it sees, including ours between the write and
        // the link; the link then reports NotFound with nothing published, so
        // writing again is safe. Bounded, so a persistent NotFound (for
        // example a deleted directory) still surfaces.
        let mut attempt = 0;
        loop {
            let temp = self.dir.join(format!(
                "{TEMP_PREFIX}{}-{}-{}",
                std::process::id(),
                TEMP_COUNTER.fetch_add(1, Ordering::Relaxed),
                crate::store::now_unix_ms()
            ));
            let result = self.write_and_link(&temp, bytes, version);
            let _ = fs::remove_file(&temp);
            attempt += 1;
            match result {
                Err(Error::Io(e)) if e.kind() == ErrorKind::NotFound && attempt < 5 => {}
                other => return other,
            }
        }
    }

    fn remove(&self, version: u64) -> Result<()> {
        match fs::remove_file(self.dir.join(version_file_name(version))) {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        }
    }

    fn sync(&self) -> Result<()> {
        crate::store::sync_dir(&self.dir)
    }
}
