//! The manifest's version files in a bucket, with the fence.

use std::sync::Arc;
use std::time::Duration;

use nwdb_core::{Error, Result};
use nwdb_manifest::{VersionFiles, parse_version_file_name, version_file_name};

use crate::{Created, Remote};

/// Where the version files live under the store's prefix.
const DIR: &str = "manifest/";
/// Puts of one version before the outcome is declared unknown.
const ATTEMPTS: u32 = 5;

/// Version files in a bucket: `manifest/<20-digit version>.json`.
///
/// `create` is the point where a second writer is found. The bucket has no
/// directory lock, and pruning removes old version numbers, so a conditional
/// put alone does not stop a writer that stalled for long: its version number
/// may be free again. Three rules together do:
///
/// 1. The put is conditional (`put_if_absent`). When it reports "exists", or
///    fails in any way, the version is read back. Our own bytes mean it
///    worked (a put whose answer was lost); other bytes mean another writer
///    made this version; nothing there means the put did not happen and it is
///    sent again with the same bytes, up to five times.
/// 2. After it, the manifest directory is listed. Any version above ours means
///    another writer is ahead, whatever happened to ours.
/// 3. Pruning is not part of `commit`; the owner calls `Manifest::prune`. The
///    newest version is never removed, and a removed version number implies a
///    newer one, which rule 2 sees.
///
/// Every outcome that is not "created" is [`Error::Fatal`], never
/// `Conflict`: a conflict is retried by the engine, and a retry here would
/// run against a manifest it cannot trust.
pub struct BucketVersionFiles {
    remote: Arc<dyn Remote>,
    pause: Duration,
}

impl BucketVersionFiles {
    /// Version files under `manifest/` of `remote`.
    pub fn new(remote: Arc<dyn Remote>) -> Self {
        Self {
            remote,
            pause: Duration::from_millis(250),
        }
    }

    /// Changes the wait between two attempts of one `create`.
    pub fn with_retry_pause(mut self, pause: Duration) -> Self {
        self.pause = pause;
        self
    }

    fn key(version: u64) -> String {
        format!("{DIR}{}", version_file_name(version))
    }

    fn versions(&self) -> std::io::Result<Vec<u64>> {
        Ok(self
            .remote
            .list(DIR)?
            .iter()
            .filter_map(|l| l.key.strip_prefix(DIR).and_then(parse_version_file_name))
            .collect())
    }

    /// Puts `bytes` as `version` until it is known to be there.
    fn put_until_known(&self, version: u64, bytes: &[u8]) -> Result<()> {
        let key = Self::key(version);
        let mut last = String::from("no attempt");
        for attempt in 1..=ATTEMPTS {
            if attempt > 1 {
                std::thread::sleep(self.pause);
            }
            match self.remote.put_if_absent(&key, bytes) {
                Ok(Created::Created) => return Ok(()),
                Ok(Created::Exists) => last = "the version exists".to_string(),
                Err(e) => last = format!("the put failed: {e}"),
            }
            match self.remote.get(&key) {
                Ok(Some(found)) if found == bytes => return Ok(()),
                Ok(Some(_)) => {
                    return Err(Error::fatal(format!(
                        "manifest version {version} was created by another writer"
                    )));
                }
                Ok(None) => last.push_str(", and nothing is stored under it"),
                Err(e) => last.push_str(&format!(", and reading it back failed: {e}")),
            }
        }
        Err(Error::fatal(format!(
            "manifest version {version}: the outcome is unknown after {ATTEMPTS} attempts \
             ({last}); restart and recover"
        )))
    }

    /// Fails when any version above `version` exists.
    fn check_not_behind(&self, version: u64) -> Result<()> {
        let mut last = None;
        for attempt in 1..=ATTEMPTS {
            if attempt > 1 {
                std::thread::sleep(self.pause);
            }
            match self.versions() {
                Ok(all) => {
                    return match all.into_iter().max() {
                        Some(top) if top > version => Err(Error::fatal(format!(
                            "manifest version {version} was written, but version {top} exists: \
                             another writer is ahead"
                        ))),
                        _ => Ok(()),
                    };
                }
                Err(e) => last = Some(e),
            }
        }
        // The version is in the bucket but cannot be shown to be the newest.
        Err(Error::fatal(format!(
            "manifest version {version} was written, but the versions could not be listed to \
             check for another writer ({}); restart and recover",
            last.map_or_else(String::new, |e| e.to_string())
        )))
    }
}

impl VersionFiles for BucketVersionFiles {
    fn list(&self) -> Result<Vec<u64>> {
        Ok(self.versions()?)
    }

    fn read(&self, version: u64) -> Result<Option<Vec<u8>>> {
        Ok(self.remote.get(&Self::key(version))?)
    }

    fn create(&self, version: u64, bytes: &[u8]) -> Result<()> {
        self.put_until_known(version, bytes)?;
        self.check_not_behind(version)
    }

    fn remove(&self, version: u64) -> Result<()> {
        Ok(self.remote.delete(&[Self::key(version)])?)
    }

    fn prunes_on_commit(&self) -> bool {
        false
    }
}
