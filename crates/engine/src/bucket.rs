//! Bucket mode: the manifest and the parts live in an object store, the data
//! directory keeps the write-ahead log, a node id and a bounded local tier of
//! recent parts.
//!
//! The README's "Bucket mode" section walks through the start-up order and
//! the write path. Everything here is only reached when
//! [`EngineOptions::store`](crate::EngineOptions::store) is set; without it the
//! engine does what it always did.

use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use nwdb_core::{Error, PartFiles, PartKind, PartMeta, Result, part_dir_name};
use nwdb_manifest::{
    Edit, MAX_NEXT_PART_ID, Manifest, ManifestOptions, ManifestState, OpenMode, VersionFiles,
    has_part_dirs, highest_part_dir_id,
};
use nwdb_segment::{
    AnnotationReader, LogPartReader, MetricPartReader, PartReader, ProfilePartReader,
    check_annotation_format_version, check_log_format_version, check_metric_format_version,
    check_profile_format_version,
};
use nwdb_store::{BlockCache, BucketVersionFiles, Counted, DeleteQueue, PartSet, Remote};

use crate::engine::{
    Inner, LiveAnnotationPart, LiveLogPart, LiveMetricPart, LivePart, LiveProfilePart,
};
use crate::lock;

/// How far above everything a process has seen its part ids start. A process
/// that stopped being the writer may still hold reserved ids in memory; the
/// gap keeps them below the ids of every later process, so the two never
/// write the same object.
pub(crate) const CLAIM_ID_GAP: u64 = 1 << 20;

/// The file in the data directory that holds this node's random id.
const NODE_ID_FILE: &str = "node-id";

/// Where the parts of a bucket database are.
const PARTS_PREFIX: &str = "parts/";

/// Keys sent in one delete call.
const DELETE_BATCH: usize = 1000;

/// Parts opened at the same time when start-up reads parts from the bucket.
const OPEN_THREADS: usize = 16;

/// The bucket of [`EngineOptions::store`](crate::EngineOptions::store), the
/// two switches that let a start take over a bucket another writer owns, and
/// the sizes of the read cache and of the local tier.
#[derive(Clone)]
pub struct StoreOptions {
    /// The bucket. The manifest is `manifest/<version>.json` under its prefix
    /// and every part is `parts/<20-digit id>/<file>`.
    pub remote: Arc<dyn Remote>,
    /// Allow a start with no node id and no local data to take over a bucket
    /// whose manifest names another writer (a node with a new, empty disk).
    /// The other writer stops at its next commit. Default false.
    pub take_over: bool,
    /// Allow a start on a node that another writer has replaced: the local
    /// log and the local parts are deleted, and the records this node
    /// acknowledged after its last flush are lost. Default false. The server
    /// never reads it from the environment; only the crash-test tool, which
    /// exists for tests, does.
    pub discard_local_log: bool,
    /// Bytes of memory for blocks read from the bucket (shared by every part
    /// that is not on the local disk). Default 256 MiB.
    pub cache_bytes: u64,
    /// The most bytes of committed parts kept on the local disk. When a
    /// maintenance pass finds more, whole parts leave the disk, oldest window
    /// first, and are read from the bucket after that. The bound is soft: it
    /// is applied once per pass, and a part is never evicted before the
    /// commit that names it. Default 20 GiB.
    pub local_bytes: u64,
    /// How far above everything it has seen a start claims its part ids, and
    /// so how far a writer may reserve ids without committing them (half of
    /// it; see the README). Leave it alone; tests lower it. Default 2^20.
    pub claim_id_gap: u64,
}

impl StoreOptions {
    /// A bucket with both switches off and the default sizes.
    pub fn new(remote: Arc<dyn Remote>) -> Self {
        Self {
            remote,
            take_over: false,
            discard_local_log: false,
            cache_bytes: 256 << 20,
            local_bytes: 20 << 30,
            claim_id_gap: CLAIM_ID_GAP,
        }
    }
}

impl std::fmt::Debug for StoreOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreOptions")
            .field("take_over", &self.take_over)
            .field("discard_local_log", &self.discard_local_log)
            .field("cache_bytes", &self.cache_bytes)
            .field("local_bytes", &self.local_bytes)
            .field("claim_id_gap", &self.claim_id_gap)
            .finish_non_exhaustive()
    }
}

/// How this start relates to the writer the bucket's manifest names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Identity {
    /// No manifest in the bucket and nothing on the local disk: a new
    /// database.
    New,
    /// This node's id is the manifest's writer: recover as in local mode.
    Same,
    /// A node with no local data takes over a bucket another writer owns.
    TakeOver,
    /// This node was replaced: it has an id and local data, and the manifest
    /// names another writer.
    Replaced,
}

impl Identity {
    /// Whether the local log (if any) belongs to a writer whose records the
    /// bucket does not have, so the new log must start above the manifest's
    /// position instead of continuing it.
    pub(crate) fn log_is_foreign(self) -> bool {
        matches!(self, Identity::TakeOver | Identity::Replaced)
    }
}

/// What start-up learned before it changed anything.
pub(crate) struct Plan {
    pub identity: Identity,
    pub node_id: String,
    /// Whether `node-id` is on disk already; if not, it is written after the
    /// first claim succeeded.
    pub node_id_on_disk: bool,
}

fn random_hex() -> String {
    format!("{:032x}", rand::random::<u128>())
}

/// Reads the node id, `None` when there is none.
fn read_node_id(dir: &Path) -> Result<Option<String>> {
    match std::fs::read_to_string(dir.join(NODE_ID_FILE)) {
        Ok(s) => Ok(Some(s.trim().to_string())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Writes the node id so that it is whole or absent, and durable.
pub(crate) fn write_node_id(dir: &Path, id: &str) -> Result<()> {
    use std::io::Write;
    let temp = dir.join(format!("{NODE_ID_FILE}.tmp"));
    let mut f = std::fs::File::create(&temp)?;
    f.write_all(id.as_bytes())?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&temp, dir.join(NODE_ID_FILE))?;
    crate::engine::sync_dir(dir);
    Ok(())
}

/// Opens the bucket's manifest and decides who this start is, refusing what
/// must be refused. Changes nothing on the disk and nothing in the bucket.
pub(crate) fn prepare(
    dir: &Path,
    store: &StoreOptions,
    create_if_missing: bool,
) -> Result<(Manifest, Plan)> {
    // A data directory of a local-mode database must never be adopted by a
    // bucket: the sweep would delete every part the bucket does not name.
    if dir.join("manifest").exists() {
        return Err(Error::corrupt(format!(
            "{} holds a manifest/ directory, so it belongs to a database in local mode; \
             refusing to start it on a bucket",
            dir.display()
        )));
    }
    let manifest = Manifest::open_with(
        Arc::new(BucketVersionFiles::new(store.remote.clone())),
        OpenMode::Create,
        ManifestOptions::default(),
    )?;
    let state = manifest.current();
    let node_id = read_node_id(dir)?;
    let has_log = nwdb_wal::dir_has_records(dir.join("wal"))?;
    let has_parts = has_part_dirs(&dir.join("parts"))?;

    if state.version == 0 {
        // A wrong URL or prefix must not turn a database with local state
        // into a new, empty one.
        if node_id.is_some() || has_log || has_parts {
            return Err(Error::corrupt(format!(
                "the bucket holds no manifest but {} has {}; refusing to start as if the \
                 database were new (is the object store URL right?)",
                dir.display(),
                if node_id.is_some() {
                    "a node id"
                } else if has_log {
                    "log records"
                } else {
                    "part directories"
                }
            )));
        }
        if !create_if_missing {
            return Err(Error::not_found("the bucket holds no manifest"));
        }
        // The same guard for the bucket itself: parts with no manifest mean a
        // lost manifest, and the sweep would delete every one of them.
        if !store.remote.list(PARTS_PREFIX)?.is_empty() {
            return Err(Error::corrupt(
                "the bucket holds parts but no manifest; refusing to start as if the \
                 database were new",
            ));
        }
        let plan = Plan {
            identity: Identity::New,
            node_id: random_hex(),
            node_id_on_disk: false,
        };
        return Ok((manifest, plan));
    }

    let Some(writer) = state.writer.as_deref() else {
        return Err(Error::corrupt(
            "the bucket's manifest names no writer, so it was not made by a database in \
             bucket mode; refusing to start on it",
        ));
    };
    let writer_node = writer.split_once(':').map_or(writer, |(n, _)| n);
    // A replaced node's id goes with its local state (see `discard_local_state`),
    // so it gets a new one, written after the claim like any new id.
    let (identity, node_id, on_disk) = match node_id {
        Some(id) if id == writer_node => (Identity::Same, id, true),
        Some(_) => (Identity::Replaced, random_hex(), false),
        None if has_log || has_parts => (Identity::Replaced, random_hex(), false),
        None => (Identity::TakeOver, random_hex(), false),
    };
    match identity {
        Identity::TakeOver if !store.take_over => {
            return Err(Error::conflict(format!(
                "the bucket's manifest names the writer {writer} and this node has no id and no \
                 data: starting would stop that writer at its next commit and lose the \
                 records it acknowledged after its last flush; start with take_over to do it{}",
                if state.parts.is_empty() && state.wal_flushed_lsn == 0 {
                    ". This is also what a first start looks like that stopped after it \
                     claimed the bucket and before it recorded its node id; if this \
                     database never held data, take_over is safe"
                } else {
                    ""
                }
            )));
        }
        Identity::Replaced if !store.discard_local_log => {
            return Err(Error::conflict(format!(
                "the bucket's manifest names the writer {writer}, which is not this node: \
                 this node was replaced, and the records in its log are not in the bucket. \
                 Nothing was changed. Start with discard_local_log to delete the local log \
                 and parts and take the bucket back"
            )));
        }
        _ => {}
    }
    let plan = Plan {
        identity,
        node_id,
        node_id_on_disk: on_disk,
    };
    Ok((manifest, plan))
}

/// A start without a store refuses a data directory that holds a node id: it
/// belongs to a database in bucket mode, and local mode would create a
/// manifest next to a log whose records the bucket is waiting for.
pub(crate) fn refuse_bucket_directory(dir: &Path) -> Result<()> {
    if dir.join(NODE_ID_FILE).exists() {
        return Err(Error::corrupt(format!(
            "{} holds a node-id file, so it belongs to a database in bucket mode; \
             refusing to start it without the object store",
            dir.display()
        )));
    }
    Ok(())
}

/// Case "replaced": the local log, the local parts and the node id go, as the
/// switch says.
pub(crate) fn discard_local_state(dir: &Path) -> Result<()> {
    for sub in ["wal", "parts"] {
        match std::fs::remove_dir_all(dir.join(sub)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    match std::fs::remove_file(dir.join(NODE_ID_FILE)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    crate::engine::sync_dir(dir);
    Ok(())
}

/// Whether the directory of a part holds every file at its recorded size.
/// Such a part is read from the local disk; any other is read from the bucket
/// and its directory, if there is one, is a leftover.
pub(crate) fn local_part_complete(parts_dir: &Path, meta: &PartMeta) -> bool {
    let dir = parts_dir.join(part_dir_name(meta.part_id));
    meta.files.iter().all(|(name, size)| {
        std::fs::metadata(dir.join(name)).is_ok_and(|m| m.is_file() && m.len() == *size)
    })
}

/// What bucket mode adds to the engine's state: the counted bucket, the block
/// cache every remote read shares, and the deletes of removed parts.
pub(crate) struct Tier {
    pub remote: Arc<Counted>,
    cache: Arc<BlockCache>,
    queue: Arc<DeleteQueue>,
    /// The file names of parts that left the manifest and whose objects are
    /// not deleted yet, by part id. The queue only carries ids.
    doomed: Mutex<HashMap<u64, Vec<String>>>,
}

impl Tier {
    pub(crate) fn new(remote: Arc<Counted>, cache_bytes: u64) -> Self {
        Self {
            remote,
            cache: Arc::new(BlockCache::new(cache_bytes)),
            queue: Arc::new(DeleteQueue::new()),
            doomed: Mutex::default(),
        }
    }

    /// The sources of part `meta`, reading `local_dir` while it exists.
    pub(crate) fn set(&self, meta: &PartMeta, local_dir: Option<PathBuf>) -> Arc<PartSet> {
        Arc::new(PartSet::new(
            self.remote.clone(),
            self.cache.clone(),
            self.queue.clone(),
            meta.part_id,
            meta.files.iter().map(|(n, s)| (n.clone(), *s)).collect(),
            local_dir,
        ))
    }

    /// Remembers the files of a part that left the manifest, then marks its
    /// sources: when the last holder lets go its objects are queued.
    pub(crate) fn doom(&self, meta: &PartMeta, set: &PartSet) {
        lock(&self.doomed).insert(meta.part_id, meta.files.keys().cloned().collect());
        set.doom();
    }

    /// Deletes the objects of every part whose last holder has let go, in
    /// calls of up to `DELETE_BATCH` keys (a part is never split). `give_up`
    /// is asked before each call: the parts of the calls not made, and of a
    /// call that fails, are queued again for a later pass. Called from the
    /// maintenance pass and from shutdown, never under a lock of the engine.
    pub(crate) fn delete_released(&self, give_up: &dyn Fn() -> bool) {
        let mut batches: Vec<(Vec<u64>, Vec<String>)> = Vec::new();
        for id in self.queue.drain() {
            let Some(files) = lock(&self.doomed).get(&id).cloned() else {
                continue;
            };
            let keys = files.iter().map(|f| part_key(id, f));
            match batches.last_mut() {
                Some((ids, all)) if all.len() + files.len() <= DELETE_BATCH => {
                    ids.push(id);
                    all.extend(keys);
                }
                _ => batches.push((vec![id], keys.collect())),
            }
        }
        let mut stop = false;
        for (ids, keys) in batches {
            stop = stop || give_up();
            let failed = !stop
                && match self.remote.delete(&keys) {
                    Ok(()) => false,
                    Err(e) => {
                        eprintln!(
                            "deleting the objects of {} removed parts failed, a later pass \
                             retries: {e}",
                            ids.len()
                        );
                        true
                    }
                };
            if stop || failed {
                for id in ids {
                    self.queue.push(id);
                }
            } else {
                let mut doomed = lock(&self.doomed);
                for id in &ids {
                    doomed.remove(id);
                }
            }
        }
    }
}

/// A part opened, of whichever kind.
pub(crate) enum OpenedPart {
    Spans(Arc<LivePart>),
    Annotations(Arc<LiveAnnotationPart>),
    Logs(Arc<LiveLogPart>),
    Metrics(Arc<LiveMetricPart>),
    Profiles(Arc<LiveProfilePart>),
}

/// Opens the part `meta` from its sources, after the format version it was
/// written with is checked (so an old database is refused by version).
pub(crate) fn open_from_set(
    meta: &PartMeta,
    set: &Arc<PartSet>,
    local: bool,
) -> Result<OpenedPart> {
    let files: &dyn PartFiles = set.as_ref();
    Ok(match meta.kind {
        PartKind::Spans => {
            nwdb_segment::check_format_version(meta.format_version)?;
            let r = PartReader::open_from(files)?;
            OpenedPart::Spans(Arc::new(LivePart::tiered(
                meta.clone(),
                r,
                set.clone(),
                local,
            )))
        }
        PartKind::Annotations => {
            check_annotation_format_version(meta.format_version)?;
            let r = AnnotationReader::open_from(files, meta)?;
            OpenedPart::Annotations(Arc::new(LiveAnnotationPart::tiered(
                meta.clone(),
                r,
                set.clone(),
                local,
            )))
        }
        PartKind::Logs => {
            check_log_format_version(meta.format_version)?;
            let r = LogPartReader::open_from(files, meta)?;
            OpenedPart::Logs(Arc::new(LiveLogPart::tiered(
                meta.clone(),
                r,
                set.clone(),
                local,
            )))
        }
        PartKind::Metrics => {
            check_metric_format_version(meta.format_version)?;
            let r = MetricPartReader::open_from(files, meta)?;
            OpenedPart::Metrics(Arc::new(LiveMetricPart::tiered(
                meta.clone(),
                r,
                set.clone(),
                local,
            )))
        }
        PartKind::Profiles => {
            check_profile_format_version(meta.format_version)?;
            let r = ProfilePartReader::open_from(files, meta)?;
            OpenedPart::Profiles(Arc::new(LiveProfilePart::tiered(
                meta.clone(),
                r,
                set.clone(),
                local,
            )))
        }
    })
}

/// Opens every part of the list, `OPEN_THREADS` at a time, and returns them in
/// the order of the list, so the live lists end in the order the manifest has.
/// The first error (in list order) is the result. Once a part has failed no
/// new part is started; the parts already being opened finish.
pub(crate) fn open_all(jobs: &[(&PartMeta, Arc<PartSet>, bool)]) -> Result<Vec<OpenedPart>> {
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let slots: Vec<Mutex<Option<Result<OpenedPart>>>> =
        jobs.iter().map(|_| Mutex::new(None)).collect();
    std::thread::scope(|s| {
        for _ in 0..OPEN_THREADS.min(jobs.len()) {
            s.spawn(|| {
                loop {
                    if failed.load(Ordering::Relaxed) {
                        return;
                    }
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some((meta, set, local)) = jobs.get(i) else {
                        return;
                    };
                    let opened = open_from_set(meta, set, *local);
                    if opened.is_err() {
                        failed.store(true, Ordering::Relaxed);
                    }
                    *lock(&slots[i]) = Some(opened);
                }
            });
        }
    });
    slots
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .unwrap_or_else(|e| e.into_inner())
                .unwrap_or_else(|| Err(Error::other("a part was not opened")))
        })
        .collect()
}

/// The part id and file name in a key `parts/<20 digits>/<name>`.
fn parse_part_key(key: &str) -> Option<(u64, &str)> {
    let rest = key.strip_prefix(PARTS_PREFIX)?;
    let (digits, name) = rest.split_once('/')?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) || name.is_empty() {
        return None;
    }
    Some((digits.parse().ok()?, name))
}

/// The key of one file of a part.
pub(crate) fn part_key(part_id: u64, name: &str) -> String {
    format!("{PARTS_PREFIX}{}/{name}", part_dir_name(part_id))
}

/// Every key of the files `meta` records.
pub(crate) fn keys_of(meta: &PartMeta) -> Vec<String> {
    meta.files
        .keys()
        .map(|name| part_key(meta.part_id, name))
        .collect()
}

/// Checks, from one listing of `parts/`, that every file of every part the
/// manifest names is in the bucket at its recorded size.
pub(crate) fn check_objects(remote: &dyn Remote, state: &ManifestState) -> Result<()> {
    let sizes: HashMap<(u64, String), u64> = remote
        .list(PARTS_PREFIX)?
        .into_iter()
        .filter_map(|l| {
            let (id, name) = parse_part_key(&l.key)?;
            Some(((id, name.to_string()), l.size))
        })
        .collect();
    for p in &state.parts {
        for (name, size) in &p.files {
            let key = part_key(p.part_id, name);
            match sizes.get(&(p.part_id, name.clone())) {
                None => {
                    return Err(Error::corrupt(format!(
                        "part {} is in the manifest but its object {key} is missing from the bucket",
                        p.part_id
                    )));
                }
                Some(found) if found != size => {
                    return Err(Error::corrupt(format!(
                        "part {} is in the manifest but its object {key} has {found} bytes in \
                         the bucket and the manifest records {size}",
                        p.part_id
                    )));
                }
                Some(_) => {}
            }
        }
    }
    Ok(())
}

/// The claim: one commit that makes this process the writer and moves
/// `next_part_id` clear of every id seen so far. Returns the claimed
/// `next_part_id`, the bound the bucket sweep stays below.
pub(crate) fn claim(manifest: &Manifest, parts_dir: &Path, node_id: &str, gap: u64) -> Result<u64> {
    let current = manifest.current();
    let local = highest_part_dir_id(parts_dir, current.next_part_id)?
        .map_or(0, |highest| highest.saturating_add(1));
    let next = current
        .next_part_id
        .max(local)
        .checked_add(gap)
        .filter(|&n| n <= MAX_NEXT_PART_ID)
        .ok_or_else(|| Error::invalid_argument("part id space exhausted"))?;
    let writer = format!("{node_id}:{:016x}", rand::random::<u64>());
    let claimed = manifest.commit(Edit {
        writer: Some(writer),
        next_part_id: Some(next),
        ..Edit::default()
    })?;
    Ok(claimed.next_part_id)
}

/// Deletes the objects of parts the manifest does not name, but only of ids
/// below `claimed_next`: a newer writer's ids are all at or above the value
/// its own claim derived from ours, so a listing that is stale, or taken
/// while another process starts, can only miss garbage, never delete a part
/// that is named. A failure is reported and does not stop the start; what is
/// left is found by the next one.
pub(crate) fn sweep(remote: &dyn Remote, state: &ManifestState, claimed_next: u64) {
    let listed = match remote.list(PARTS_PREFIX) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("start-up sweep of the bucket skipped, could not list parts/: {e}");
            return;
        }
    };
    let named: HashSet<u64> = state.parts.iter().map(|p| p.part_id).collect();
    let doomed: Vec<String> = listed
        .into_iter()
        .filter(|l| {
            parse_part_key(&l.key).is_some_and(|(id, _)| id < claimed_next && !named.contains(&id))
        })
        .map(|l| l.key)
        .collect();
    for batch in doomed.chunks(DELETE_BATCH) {
        if let Err(e) = remote.delete(batch) {
            eprintln!(
                "start-up sweep of the bucket: deleting {} objects failed, the next start tries \
                 again: {e}",
                batch.len()
            );
        }
    }
}

impl Inner {
    /// Opens the reader of a part this process just wrote into its own
    /// directory. In bucket mode through the part's sources (which read the
    /// local copy until it is evicted), otherwise from the directory as in
    /// local mode.
    pub(crate) fn open_new<R>(
        &self,
        meta: &PartMeta,
        plain: impl FnOnce(PathBuf) -> Result<R>,
        from: impl FnOnce(&dyn PartFiles) -> Result<R>,
    ) -> Result<(R, Option<Arc<PartSet>>)> {
        let dir = self.parts_dir.join(part_dir_name(meta.part_id));
        match &self.tier {
            None => Ok((plain(dir)?, None)),
            Some(t) => {
                let set = t.set(meta, Some(dir));
                let reader = from(set.as_ref())?;
                Ok((reader, Some(set)))
            }
        }
    }

    /// Reserves `n` part ids. In bucket mode, first commits an edit that
    /// raises `next_part_id` over the ids reserved so far when they are more
    /// than half the claim gap above the newest version this process
    /// committed: a flush that cannot reach the bucket reserves new ids at
    /// every attempt, and a newer writer's claim, one gap above the manifest,
    /// must stay above everything this process may still upload. A failed
    /// commit fails the reservation, so nothing is uploaded; a fenced writer
    /// learns it here (`Fatal`).
    pub(crate) fn reserve_part_ids(&self, n: u64) -> Result<std::ops::Range<u64>> {
        let Some(store) = &self.opts.store else {
            return self.manifest.reserve_part_ids(n);
        };
        let mut reserved = lock(&self.reserved_ids);
        let committed = self.manifest.current().next_part_id;
        if *reserved > committed.saturating_add(store.claim_id_gap / 2) {
            self.probe_bucket()?;
            self.manifest.commit(Edit {
                next_part_id: Some(*reserved),
                ..Edit::default()
            })?;
        }
        let ids = self.manifest.reserve_part_ids(n)?;
        *reserved = ids.end;
        Ok(ids)
    }

    /// In bucket mode, reads the newest manifest version back from the bucket.
    /// Called before a commit that uploads nothing: such a commit has no
    /// upload to fail first, and a manifest write that cannot reach the bucket
    /// ends in the fatal state. A failed read here is an ordinary error, the
    /// operation is retried later and nothing is committed.
    pub(crate) fn probe_bucket(&self) -> Result<()> {
        let Some(store) = &self.opts.store else {
            return Ok(());
        };
        BucketVersionFiles::new(store.remote.clone()).read(self.manifest.current().version)?;
        Ok(())
    }

    /// The bucket, in bucket mode.
    pub(crate) fn remote(&self) -> Option<&Arc<dyn Remote>> {
        self.opts.store.as_ref().map(|s| &s.remote)
    }

    /// Uploads every file of the parts to `parts/<id>/<name>`, the files of a
    /// part in parallel and the parts one after the other. Returns the first
    /// error after every started upload has ended. Whatever was uploaded stays
    /// where it is: the caller deletes it if the flush or merge fails.
    pub(crate) fn upload_parts(&self, remote: &dyn Remote, metas: &[&PartMeta]) -> Result<()> {
        for meta in metas {
            let dir = self.parts_dir.join(part_dir_name(meta.part_id));
            let outcomes: Vec<io::Result<()>> = std::thread::scope(|s| {
                let handles: Vec<_> = meta
                    .files
                    .keys()
                    .map(|name| {
                        let key = part_key(meta.part_id, name);
                        let path = dir.join(name);
                        s.spawn(move || remote.put_file(&key, &path))
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| {
                        h.join()
                            .unwrap_or_else(|_| Err(io::Error::other("an upload thread panicked")))
                    })
                    .collect()
            });
            for outcome in outcomes {
                outcome?;
            }
        }
        Ok(())
    }

    /// Deletes objects a failed flush or merge uploaded. Best effort: what is
    /// left names ids below the next claim, and the next start's sweep
    /// removes it.
    pub(crate) fn delete_uploaded(&self, keys: &[String]) {
        let Some(remote) = self.remote() else { return };
        for batch in keys.chunks(DELETE_BATCH) {
            if let Err(e) = remote.delete(batch) {
                eprintln!("could not delete the objects of a failed upload: {e}");
            }
        }
    }
}
