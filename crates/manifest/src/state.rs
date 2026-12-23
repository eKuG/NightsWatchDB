use std::collections::BTreeSet;

use nwdb_core::{Error, PartKind, PartMeta, Result};
use serde::{Deserialize, Serialize};

/// The on-disk format version this crate writes. Version 1 files, which can
/// only list span parts, and version 2 and 3 files are still read; see
/// [`READABLE_VERSIONS`]. A state with a profiles part is written as
/// [`PROFILES_FORMAT_VERSION`].
///
/// Version 2 adds `kind` to the parts, so a manifest can list annotation parts.
/// Version 3 adds the kind `logs` and version 4 the kind `metrics`. A build
/// that only knows version 2 does not refuse a version-3 file by its version
/// when the file lists a log part: it meets the unknown kind first and reports
/// that. Builds from version 3 on read the version before anything else, so
/// they refuse a version-4 file by its version.
pub(crate) const FORMAT_VERSION: u32 = 4;

/// The format version of a file that names a writer. Version 5 adds `writer`
/// and nothing else, so a state without one is still written as version 4
/// and an older build keeps reading every file that does not need the field.
pub(crate) const WRITER_FORMAT_VERSION: u32 = 5;

/// The format version of a file that lists a part of kind `profiles`, with a
/// writer or without. A state without such a part is written as before, so an
/// older build keeps reading it, also after the last profiles part has left.
pub(crate) const PROFILES_FORMAT_VERSION: u32 = 6;

/// Format versions this crate reads.
pub(crate) const READABLE_VERSIONS: [u32; 6] = [
    1,
    2,
    3,
    FORMAT_VERSION,
    WRITER_FORMAT_VERSION,
    PROFILES_FORMAT_VERSION,
];

/// Largest `next_part_id` accepted on load or in an edit. A real database
/// never gets near 2^62 parts; a larger value is a damaged or hostile file,
/// and refusing it keeps id arithmetic far from overflow.
pub const MAX_NEXT_PART_ID: u64 = 1 << 62;

/// How far above the manifest's `next_part_id` a part directory's id can be
/// and still be a leftover of this database. Ids are handed out in order and
/// only flushes that did not commit leave ids above `next_part_id`, so a
/// leftover is within a few ids of it. A directory at or above
/// `next_part_id + PART_ID_LEFTOVER_WINDOW` is a stray: it never raises
/// `next_part_id` (that would use up the id space), it is only deleted.
pub const PART_ID_LEFTOVER_WINDOW: u64 = 1 << 32;

/// One immutable version of the manifest.
///
/// Unknown fields are ignored when reading, so an older reader still loads a
/// file written by a newer writer that only added fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestState {
    /// Version of the file format. A state loaded from an older file keeps its
    /// version until the next commit, which writes the current version.
    pub format_version: u32,
    /// Manifest version. 0 is the empty state that exists before the first
    /// commit and is never written to disk.
    pub version: u64,
    /// Smallest part id that has never been used. Every live part id is below
    /// it.
    pub next_part_id: u64,
    /// Every write-ahead-log record up to and including this position is
    /// inside a live part.
    pub wal_flushed_lsn: u64,
    /// The live parts, sorted by `part_id`, ids unique.
    pub parts: Vec<PartMeta>,
    /// When this version was created, Unix milliseconds.
    pub created_unix_ms: u64,
    /// The process that owns a manifest kept in a bucket, set by its start-up
    /// claim and carried forward by every later commit. Absent for a manifest
    /// in a local directory; then the file is written as version 4.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer: Option<String>,
}

/// A change to the set of parts, applied atomically as one new version.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Edit {
    /// Parts to make live.
    pub add: Vec<PartMeta>,
    /// Ids of live parts to drop.
    pub remove: Vec<u64>,
    /// New log position; must not be lower than the current one.
    pub wal_flushed_lsn: Option<u64>,
    /// New `next_part_id`; must not be lower than the current one. When
    /// absent it becomes the larger of the current value and the largest added
    /// id plus one.
    pub next_part_id: Option<u64>,
    /// New writer. When absent the current writer is kept.
    pub writer: Option<String>,
}

impl ManifestState {
    /// The empty state, version 0, from which the first commit starts.
    pub fn empty() -> Self {
        Self {
            format_version: FORMAT_VERSION,
            version: 0,
            next_part_id: 1,
            wal_flushed_lsn: 0,
            parts: Vec::new(),
            created_unix_ms: 0,
            writer: None,
        }
    }

    /// Returns the live part with this id.
    pub fn part(&self, part_id: u64) -> Option<&PartMeta> {
        self.parts
            .binary_search_by_key(&part_id, |p| p.part_id)
            .ok()
            .map(|i| &self.parts[i])
    }

    /// Checks the invariants a loaded or computed state must hold.
    pub(crate) fn validate(&self) -> std::result::Result<(), String> {
        if self.parts.windows(2).any(|w| w[0].part_id >= w[1].part_id) {
            return Err("parts are not sorted by unique part id".to_string());
        }
        if self.next_part_id > MAX_NEXT_PART_ID {
            return Err(format!(
                "next_part_id {} is implausibly large (limit {MAX_NEXT_PART_ID})",
                self.next_part_id
            ));
        }
        if let Some(last) = self.parts.last()
            && last.part_id >= self.next_part_id
        {
            return Err(format!(
                "live part {} is not below next_part_id {}",
                last.part_id, self.next_part_id
            ));
        }
        Ok(())
    }

    /// Computes the state that results from `edit`, as version + 1.
    ///
    /// Nothing is modified. Every error is [`Error::InvalidArgument`]: the
    /// edit is invalid against `self`, the state the caller built it from.
    pub(crate) fn apply(&self, edit: &Edit, now_unix_ms: u64) -> Result<Self> {
        let mut removed = BTreeSet::new();
        for &id in &edit.remove {
            if self.part(id).is_none() {
                return Err(Error::invalid_argument(format!(
                    "cannot remove part {id}: it is not live"
                )));
            }
            if !removed.insert(id) {
                return Err(Error::invalid_argument(format!(
                    "part {id} is removed twice"
                )));
            }
        }
        let mut added = BTreeSet::new();
        for p in &edit.add {
            if self.part(p.part_id).is_some() {
                return Err(Error::invalid_argument(format!(
                    "cannot add part {}: it is already live",
                    p.part_id
                )));
            }
            if !added.insert(p.part_id) {
                return Err(Error::invalid_argument(format!(
                    "part {} is added twice",
                    p.part_id
                )));
            }
        }
        let wal_flushed_lsn = edit.wal_flushed_lsn.unwrap_or(self.wal_flushed_lsn);
        if wal_flushed_lsn < self.wal_flushed_lsn {
            return Err(Error::invalid_argument(format!(
                "wal_flushed_lsn {wal_flushed_lsn} is below the current {}",
                self.wal_flushed_lsn
            )));
        }
        let next_part_id = match edit.next_part_id {
            Some(n) if n < self.next_part_id => {
                return Err(Error::invalid_argument(format!(
                    "next_part_id {n} is below the current {}",
                    self.next_part_id
                )));
            }
            Some(n) => n,
            None => {
                let above_added = match added.last() {
                    Some(&max) => max.saturating_add(1),
                    None => 0,
                };
                self.next_part_id.max(above_added)
            }
        };
        if next_part_id > MAX_NEXT_PART_ID {
            return Err(Error::invalid_argument(format!(
                "next_part_id {next_part_id} is implausibly large (limit {MAX_NEXT_PART_ID})"
            )));
        }
        let version = self
            .version
            .checked_add(1)
            .ok_or_else(|| Error::invalid_argument("manifest version overflow"))?;

        let mut parts: Vec<PartMeta> = self
            .parts
            .iter()
            .filter(|p| !removed.contains(&p.part_id))
            .chain(edit.add.iter())
            .cloned()
            .collect();
        parts.sort_by_key(|p| p.part_id);
        if let Some(last) = parts.last()
            && last.part_id >= next_part_id
        {
            return Err(Error::invalid_argument(format!(
                "part {} is not below next_part_id {next_part_id}",
                last.part_id
            )));
        }
        let writer = edit.writer.clone().or_else(|| self.writer.clone());
        Ok(Self {
            format_version: if parts.iter().any(|p| p.kind == PartKind::Profiles) {
                PROFILES_FORMAT_VERSION
            } else if writer.is_some() {
                WRITER_FORMAT_VERSION
            } else {
                FORMAT_VERSION
            },
            version,
            next_part_id,
            wal_flushed_lsn,
            parts,
            created_unix_ms: now_unix_ms,
            writer,
        })
    }
}
