//! Bucket mode: the manifest and the parts live in an object store, the data
//! directory keeps the write-ahead log, a node id and (in this stage) a copy
//! of every part.
//!
//! The README's "Bucket mode" section walks through the start-up order and
//! the write path. Everything here is only reached when
//! [`EngineOptions::store`](crate::EngineOptions::store) is set; without it the
//! engine does what it always did.

use std::collections::{HashMap, HashSet};
use std::io;
use std::path::Path;
use std::sync::Arc;

use nwdb_core::{Error, PartMeta, Result, part_dir_name};
use nwdb_manifest::{
    Edit, MAX_NEXT_PART_ID, Manifest, ManifestOptions, ManifestState, OpenMode, has_part_dirs,
    highest_part_dir_id,
};
use nwdb_store::{BucketVersionFiles, Remote};

use crate::engine::Inner;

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

/// The bucket of [`EngineOptions::store`](crate::EngineOptions::store), and
/// the two switches that let a start take over a bucket another writer owns.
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
    /// acknowledged after its last flush are lost. Default false. Never read
    /// from the environment by anything in this workspace.
    pub discard_local_log: bool,
}

impl StoreOptions {
    /// A bucket with both switches off.
    pub fn new(remote: Arc<dyn Remote>) -> Self {
        Self {
            remote,
            take_over: false,
            discard_local_log: false,
        }
    }
}

impl std::fmt::Debug for StoreOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreOptions")
            .field("take_over", &self.take_over)
            .field("discard_local_log", &self.discard_local_log)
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
    let (identity, node_id, on_disk) = match node_id {
        Some(id) if id == writer_node => (Identity::Same, id, true),
        Some(id) => (Identity::Replaced, id, true),
        None if has_log || has_parts => (Identity::Replaced, random_hex(), false),
        None => (Identity::TakeOver, random_hex(), false),
    };
    match identity {
        Identity::TakeOver if !store.take_over => {
            return Err(Error::conflict(format!(
                "the bucket's manifest names the writer {writer} and this node has no id and no \
                 data: starting would stop that writer at its next commit and lose the \
                 records it acknowledged after its last flush; start with take_over to do it"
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

/// Case "replaced": the local log and the local parts go, as the switch says.
pub(crate) fn discard_local_state(dir: &Path) -> Result<()> {
    for sub in ["wal", "parts"] {
        match std::fs::remove_dir_all(dir.join(sub)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    crate::engine::sync_dir(dir);
    Ok(())
}

/// In this stage a part is read from the local directory only, so it must be
/// there whole.
pub(crate) fn check_local_part(parts_dir: &Path, meta: &PartMeta) -> Result<()> {
    let dir = parts_dir.join(part_dir_name(meta.part_id));
    for (name, size) in &meta.files {
        let found = std::fs::metadata(dir.join(name)).map(|m| m.len());
        if found.as_ref().ok() != Some(size) {
            return Err(Error::corrupt(format!(
                "part {} is in the manifest but {} is {} in the local directory (recorded \
                 size {size}); opening a part from the bucket is not supported yet",
                meta.part_id,
                name,
                match found {
                    Ok(n) => format!("{n} bytes"),
                    Err(_) => "missing".to_string(),
                }
            )));
        }
    }
    Ok(())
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
pub(crate) fn claim(manifest: &Manifest, parts_dir: &Path, node_id: &str) -> Result<u64> {
    let current = manifest.current();
    let local = highest_part_dir_id(parts_dir, current.next_part_id)?
        .map_or(0, |highest| highest.saturating_add(1));
    let next = current
        .next_part_id
        .max(local)
        .checked_add(CLAIM_ID_GAP)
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
