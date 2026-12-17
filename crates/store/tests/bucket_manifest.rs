//! A manifest over version files in a real store: two writers racing for one
//! version, and commit, reopen and prune. Runs on `memory://`, on `file://`
//! and on the store named by `NWDB_STORE_TEST_URL` when that is set.

use std::sync::{Arc, Barrier};
use std::time::{SystemTime, UNIX_EPOCH};

use nwdb_core::Error;
use nwdb_manifest::{Edit, Manifest, ManifestOptions, OpenMode};
use nwdb_store::{BucketVersionFiles, ObjectRemote, Remote};

fn claim(w: &str) -> Edit {
    Edit {
        writer: Some(w.to_string()),
        ..Edit::default()
    }
}

fn run(remote: Arc<dyn Remote>) {
    let open = |mode, keep| {
        Manifest::open_with(
            Arc::new(BucketVersionFiles::new(remote.clone())),
            mode,
            ManifestOptions {
                keep_versions: keep,
            },
        )
        .unwrap()
    };

    // Eight handles opened on the empty bucket all try to create version 1.
    let handles: Vec<Manifest> = (0..8).map(|_| open(OpenMode::Create, 3)).collect();
    let barrier = Barrier::new(handles.len());
    let results: Vec<(usize, Result<(), Error>)> = std::thread::scope(|s| {
        let joins: Vec<_> = handles
            .iter()
            .enumerate()
            .map(|(i, m)| {
                let barrier = &barrier;
                s.spawn(move || {
                    barrier.wait();
                    (i, m.commit(claim(&format!("writer-{i}"))).map(|_| ()))
                })
            })
            .collect();
        joins.into_iter().map(|j| j.join().unwrap()).collect()
    });
    let winners: Vec<usize> = results
        .iter()
        .filter(|(_, r)| r.is_ok())
        .map(|(i, _)| *i)
        .collect();
    assert_eq!(winners.len(), 1, "exactly one writer commits version 1");
    for (i, r) in &results {
        if *i != winners[0] {
            assert!(matches!(r, Err(Error::Fatal(_))), "writer {i}: {r:?}");
        }
    }
    let reopened = open(OpenMode::MustExist, 3);
    assert_eq!(
        reopened.current().writer.as_deref(),
        Some(format!("writer-{}", winners[0]).as_str())
    );

    // The winner goes on; the bucket alone is enough to reopen.
    let m = &handles[winners[0]];
    for _ in 0..5 {
        m.commit(Edit::default()).unwrap();
    }
    assert_eq!(remote.list("manifest").unwrap().len(), 6);
    m.prune().unwrap();
    let keys: Vec<String> = remote
        .list("manifest")
        .unwrap()
        .into_iter()
        .map(|l| l.key)
        .collect();
    assert_eq!(
        keys,
        [4, 5, 6].map(|v| format!("manifest/{v:020}.json")),
        "prune keeps the newest three"
    );
    let again = open(OpenMode::MustExist, 3);
    assert_eq!(*again.current(), *m.current());
    assert_eq!(again.current().version, 6);

    let all: Vec<String> = remote
        .list("")
        .unwrap()
        .into_iter()
        .map(|l| l.key)
        .collect();
    remote.delete(&all).unwrap();
}

fn memory() -> Arc<dyn Remote> {
    Arc::new(ObjectRemote::new("memory://", std::iter::empty::<(&str, &str)>()).unwrap())
}

#[test]
fn racing_writers_on_memory() {
    run(memory());
}

#[test]
fn racing_writers_on_files() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("file://{}", dir.path().display());
    run(Arc::new(
        ObjectRemote::new(&url, std::iter::empty::<(&str, &str)>()).unwrap(),
    ));
}

#[test]
fn racing_writers_on_the_store_named_in_the_environment() {
    let Ok(base) = std::env::var("NWDB_STORE_TEST_URL") else {
        eprintln!("skipped: NWDB_STORE_TEST_URL is not set");
        return;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let url = format!(
        "{}/manifest-{}-{nanos}",
        base.trim_end_matches('/'),
        std::process::id()
    );
    eprintln!("running the bucket manifest tests against {url}");
    run(Arc::new(ObjectRemote::from_env(&url).unwrap()));
}
