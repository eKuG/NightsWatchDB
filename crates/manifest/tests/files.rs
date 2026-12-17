//! The version files behind a trait, and the `writer` of a bucket manifest.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use nwdb_core::{Error, Result};
use nwdb_manifest::{Edit, Manifest, ManifestOptions, ManifestState, OpenMode, VersionFiles};

/// Version files in memory, with the knobs a test needs.
#[derive(Default)]
struct Mem {
    files: Mutex<BTreeMap<u64, Vec<u8>>>,
    fatal_create: AtomicBool,
    no_prune_on_commit: bool,
    /// Set for one `list` call: it tells the test it is inside, then waits.
    list_gate: Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

impl VersionFiles for Mem {
    fn list(&self) -> Result<Vec<u64>> {
        let gate = self.list_gate.lock().unwrap().take();
        if let Some((inside, release)) = gate {
            inside.send(()).unwrap();
            release.recv().unwrap();
        }
        Ok(self.files.lock().unwrap().keys().copied().collect())
    }
    fn read(&self, version: u64) -> Result<Option<Vec<u8>>> {
        Ok(self.files.lock().unwrap().get(&version).cloned())
    }
    fn create(&self, version: u64, bytes: &[u8]) -> Result<()> {
        if self.fatal_create.load(Ordering::SeqCst) {
            return Err(Error::fatal("outcome unknown"));
        }
        let mut files = self.files.lock().unwrap();
        if files.contains_key(&version) {
            return Err(Error::conflict("exists"));
        }
        files.insert(version, bytes.to_vec());
        Ok(())
    }
    fn remove(&self, version: u64) -> Result<()> {
        self.files.lock().unwrap().remove(&version);
        Ok(())
    }
    fn prunes_on_commit(&self) -> bool {
        !self.no_prune_on_commit
    }
}

fn open(files: Arc<Mem>, keep: usize) -> Manifest {
    Manifest::open_with(
        files,
        OpenMode::Create,
        ManifestOptions {
            keep_versions: keep,
        },
    )
    .unwrap()
}

fn writer(w: &str) -> Edit {
    Edit {
        writer: Some(w.to_string()),
        ..Edit::default()
    }
}

#[test]
fn a_version_4_file_is_read_and_written_back_unchanged_without_a_writer() {
    let json = concat!(
        r#"{"format_version":4,"version":1,"next_part_id":3,"wal_flushed_lsn":5,"#,
        r#""parts":[{"part_id":2,"level":0,"window_start_ns":0,"window_ns":900000000000,"#,
        r#""rows":2,"traces":1,"min_start_ns":1,"max_end_ns":2,"files":{"x":20},"#,
        r#""created_unix_ms":1700000000000,"format_version":1,"#,
        r#""payload":{"pieces":0,"logical_bytes":0,"unique_bytes":0,"stored_bytes":0},"#,
        r#""kind":"metrics"}],"created_unix_ms":1700000000123}"#,
    );
    let bytes = format!("{json}\ncrc32c:{:08x}\n", crc32c::crc32c(json.as_bytes())).into_bytes();
    let state = ManifestState::decode("m", &bytes).unwrap();
    assert_eq!(state.writer, None);
    assert_eq!(state.encode().unwrap(), bytes);

    // The next commit of such a manifest is version 4 again, with no field
    // an older build would not know.
    let files = Arc::new(Mem::default());
    files.files.lock().unwrap().insert(1, bytes);
    let m = open(files.clone(), 10);
    m.commit(Edit::default()).unwrap();
    let text = String::from_utf8(files.read(2).unwrap().unwrap()).unwrap();
    assert!(
        text.starts_with(r#"{"format_version":4,"version":2,"#),
        "{text}"
    );
    assert!(!text.contains("writer"), "{text}");
}

#[test]
fn a_writer_makes_the_file_version_5_and_survives_later_commits() {
    let files = Arc::new(Mem::default());
    let m = open(files.clone(), 10);
    let s = m
        .commit(Edit {
            next_part_id: Some(1 << 20),
            ..writer("node:start-1")
        })
        .unwrap();
    assert_eq!((s.format_version, s.next_part_id), (5, 1 << 20));
    // A commit that does not mention the writer keeps it.
    let s = m.commit(Edit::default()).unwrap();
    assert_eq!(s.writer.as_deref(), Some("node:start-1"));
    assert_eq!(s.format_version, 5);
    let text = String::from_utf8(files.read(2).unwrap().unwrap()).unwrap();
    assert!(text.starts_with(r#"{"format_version":5,"#), "{text}");
    // A later claim replaces it.
    let s = m.commit(writer("node:start-2")).unwrap();
    assert_eq!(s.writer.as_deref(), Some("node:start-2"));

    // A handle opened on the same files, as another process would, sees it.
    let again = open(files, 10);
    assert_eq!(*again.current(), *m.current());
}

#[test]
fn a_fatal_create_poisons_the_handle() {
    let files = Arc::new(Mem::default());
    let m = open(files.clone(), 10);
    m.commit(Edit::default()).unwrap();
    files.fatal_create.store(true, Ordering::SeqCst);
    let err = m.commit(Edit::default()).unwrap_err();
    assert!(matches!(err, Error::Fatal(_)), "{err}");
    assert_eq!(m.current().version, 1);
    files.fatal_create.store(false, Ordering::SeqCst);
    // Even though the files would take it now, the handle stays unusable.
    assert!(matches!(m.commit(Edit::default()), Err(Error::Fatal(_))));
    assert!(matches!(m.reload(), Err(Error::Fatal(_))));
    assert!(files.read(2).unwrap().is_none());
}

#[test]
fn a_conflict_from_create_poisons_nothing() {
    let files = Arc::new(Mem::default());
    let a = open(files.clone(), 10);
    let b = open(files, 10);
    a.commit(Edit::default()).unwrap();
    assert!(matches!(b.commit(Edit::default()), Err(Error::Conflict(_))));
    b.reload().unwrap();
    b.commit(Edit::default()).unwrap();
}

#[test]
fn files_that_do_not_prune_on_commit_are_pruned_on_request() {
    let files = Arc::new(Mem {
        no_prune_on_commit: true,
        ..Mem::default()
    });
    let m = open(files.clone(), 3);
    for _ in 0..8 {
        m.commit(Edit::default()).unwrap();
    }
    assert_eq!(files.list().unwrap().len(), 8);
    m.prune().unwrap();
    assert_eq!(files.list().unwrap(), vec![6, 7, 8]);
    m.prune().unwrap();
    assert_eq!(files.list().unwrap(), vec![6, 7, 8]);
}

#[test]
fn files_that_prune_on_commit_need_no_request() {
    let files = Arc::new(Mem::default());
    let m = open(files.clone(), 3);
    for _ in 0..8 {
        m.commit(Edit::default()).unwrap();
    }
    assert_eq!(files.list().unwrap(), vec![6, 7, 8]);
}

#[test]
fn must_exist_on_empty_files_is_not_found() {
    let err = Manifest::open_with(
        Arc::new(Mem::default()),
        OpenMode::MustExist,
        ManifestOptions::default(),
    )
    .err()
    .unwrap();
    assert!(matches!(err, Error::NotFound(_)), "{err}");
}

#[test]
fn a_commit_does_not_wait_for_a_prune_that_is_listing() {
    let files = Arc::new(Mem {
        no_prune_on_commit: true,
        ..Mem::default()
    });
    let m = Arc::new(open(files.clone(), 2));
    for _ in 0..5 {
        m.commit(Edit::default()).unwrap();
    }
    let (inside_tx, inside_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    *files.list_gate.lock().unwrap() = Some((inside_tx, release_rx));
    let pruner = {
        let m = m.clone();
        std::thread::spawn(move || m.prune().unwrap())
    };
    inside_rx.recv().unwrap();
    // The prune is inside `list` now. The commit runs on its own thread so
    // that a wait on the writer lock fails the test instead of hanging it.
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let committer = {
        let m = m.clone();
        std::thread::spawn(move || done_tx.send(m.commit(Edit::default()).is_ok()))
    };
    let committed = done_rx.recv_timeout(std::time::Duration::from_secs(10));
    release_tx.send(()).unwrap();
    pruner.join().unwrap();
    committer.join().unwrap().ok();
    assert_eq!(committed, Ok(true), "the commit waited for the prune");
    // The prune decided on the version it saw: 5 and 6 are kept at least.
    let left = files.list().unwrap();
    assert!(left.contains(&5) && left.contains(&6), "{left:?}");
    assert!(!left.contains(&1), "{left:?}");
}
