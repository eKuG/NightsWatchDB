//! Helpers for the bucket-mode tests: a bucket (in memory or in a directory)
//! that counts and can fail calls, and readers of what it holds.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use nwdb_engine::{EngineOptions, StoreOptions};
use nwdb_manifest::{Manifest, ManifestOptions, ManifestState, OpenMode, parse_version_file_name};
use nwdb_store::testing::Faulty;
use nwdb_store::{BucketVersionFiles, ObjectRemote, Remote};

use crate::common::opts;

/// A bucket under test. Engines get `faulty`, which passes calls through
/// until a test sets a fault; the readers below use `raw` and are not counted.
pub struct Bucket {
    pub raw: Arc<dyn Remote>,
    pub faulty: Arc<Faulty>,
    /// The directory of a `file://` bucket, which a child process can open.
    pub dir: Option<tempfile::TempDir>,
    url: Option<String>,
}

impl Bucket {
    /// A bucket that lives in memory, for engines of this process.
    pub fn memory() -> Self {
        Self::over(
            Arc::new(
                ObjectRemote::new("memory://", std::iter::empty::<(String, String)>()).unwrap(),
            ),
            None,
            None,
        )
    }

    /// A bucket in a fresh directory, which child processes can open by URL.
    pub fn file() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("file://{}", dir.path().display());
        let raw = ObjectRemote::new(&url, std::iter::empty::<(String, String)>()).unwrap();
        Self::over(Arc::new(raw), Some(dir), Some(url))
    }

    /// A `file://` bucket in an existing directory (a copy of another bucket).
    pub fn at(path: &Path) -> Self {
        let url = format!("file://{}", path.display());
        let raw = ObjectRemote::new(&url, std::iter::empty::<(String, String)>()).unwrap();
        Self::over(Arc::new(raw), None, Some(url))
    }

    fn over(raw: Arc<dyn Remote>, dir: Option<tempfile::TempDir>, url: Option<String>) -> Self {
        Self {
            url,
            faulty: Arc::new(Faulty::new(raw.clone())),
            raw,
            dir,
        }
    }

    /// The URL of a `file://` bucket.
    pub fn url(&self) -> String {
        self.url.clone().expect("a bucket in memory has no URL")
    }

    /// The store options an engine of this process gets.
    pub fn store(&self) -> StoreOptions {
        StoreOptions::new(self.faulty.clone())
    }

    /// The newest manifest in the bucket.
    pub fn manifest(&self) -> Arc<ManifestState> {
        Manifest::open_with(
            Arc::new(BucketVersionFiles::new(self.raw.clone())),
            OpenMode::MustExist,
            ManifestOptions::default(),
        )
        .unwrap()
        .current()
    }

    /// The manifest version numbers in the bucket, ascending.
    pub fn versions(&self) -> Vec<u64> {
        let mut v: Vec<u64> = self
            .raw
            .list("manifest/")
            .unwrap()
            .iter()
            .filter_map(|l| parse_version_file_name(l.key.strip_prefix("manifest/")?))
            .collect();
        v.sort_unstable();
        v
    }

    /// Every object of the bucket with its bytes.
    pub fn snapshot(&self) -> BTreeMap<String, Vec<u8>> {
        self.raw
            .list("")
            .unwrap()
            .into_iter()
            .map(|l| {
                let bytes = self.raw.get(&l.key).unwrap().unwrap();
                (l.key, bytes)
            })
            .collect()
    }

    /// The objects under `parts/` as (part id, file name) to size.
    pub fn part_objects(&self) -> BTreeMap<(u64, String), u64> {
        self.raw
            .list("parts/")
            .unwrap()
            .into_iter()
            .map(|l| {
                let rest = l.key.strip_prefix("parts/").unwrap();
                let (id, name) = rest.split_once('/').unwrap();
                ((id.parse().unwrap(), name.to_string()), l.size)
            })
            .collect()
    }

    /// The ids of the parts that have any object in the bucket.
    pub fn part_ids(&self) -> BTreeSet<u64> {
        self.part_objects().keys().map(|(id, _)| *id).collect()
    }

    /// Puts an object, whatever is there.
    pub fn put(&self, key: &str, bytes: &[u8]) {
        let f = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(f.path(), bytes).unwrap();
        self.raw.put_file(key, f.path()).unwrap();
    }

    /// Panics unless every file of every part the newest manifest names is in
    /// the bucket at its recorded size.
    pub fn assert_named_parts_present(&self, what: &str) {
        let have = self.part_objects();
        for p in &self.manifest().parts {
            for (name, size) in &p.files {
                assert_eq!(
                    have.get(&(p.part_id, name.clone())),
                    Some(size),
                    "{what}: part {} file {name}",
                    p.part_id
                );
            }
        }
    }

    /// Panics unless the bucket holds the files of the parts the newest
    /// manifest names and nothing else under `parts/`.
    pub fn assert_parts_are_exactly_the_manifest(&self, what: &str) {
        let named: BTreeMap<(u64, String), u64> = self
            .manifest()
            .parts
            .iter()
            .flat_map(|p| {
                p.files
                    .iter()
                    .map(|(n, s)| ((p.part_id, n.clone()), *s))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(self.part_objects(), named, "{what}");
    }
}

/// `opts` for `dir` in bucket mode on `bucket`.
pub fn bopts(dir: &Path, bucket: &Bucket) -> EngineOptions {
    let mut o = opts(dir);
    o.store = Some(bucket.store());
    o
}

/// The names of the part directories in `dir/parts`, sorted.
pub fn local_part_dirs(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir.join("parts"))
        .into_iter()
        .flatten()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    v.sort();
    v
}

/// The node part of a writer string.
pub fn node_of(writer: &str) -> &str {
    writer.split_once(':').unwrap().0
}

/// The trace ids (as numbers) the engine lists.
pub fn traces(e: &nwdb_engine::Engine) -> BTreeSet<u128> {
    e.list_traces(&crate::common::list_all())
        .unwrap()
        .iter()
        .map(|s| u128::from_be_bytes(s.trace_id.0))
        .collect()
}
