//! The rules of `BucketVersionFiles`: each test fails if its rule is removed.

use std::sync::Arc;
use std::time::Duration;

use nwdb_core::Error;
use nwdb_manifest::{Edit, Manifest, ManifestOptions, OpenMode};
use nwdb_store::testing::{Call, Fault, Faulty};
use nwdb_store::{BucketVersionFiles, ObjectRemote, Remote};

fn memory() -> Arc<ObjectRemote> {
    Arc::new(ObjectRemote::new("memory://", std::iter::empty::<(&str, &str)>()).unwrap())
}

fn files(remote: Arc<dyn Remote>) -> Arc<BucketVersionFiles> {
    Arc::new(BucketVersionFiles::new(remote).with_retry_pause(Duration::from_millis(1)))
}

fn open(remote: Arc<dyn Remote>, keep: usize) -> Manifest {
    Manifest::open_with(
        files(remote),
        OpenMode::Create,
        ManifestOptions {
            keep_versions: keep,
        },
    )
    .unwrap()
}

fn versions(remote: &dyn Remote) -> Vec<String> {
    remote
        .list("manifest")
        .unwrap()
        .into_iter()
        .map(|l| l.key)
        .collect()
}

fn name(v: u64) -> String {
    format!("manifest/{v:020}.json")
}

#[test]
fn a_stalled_writer_whose_version_was_pruned_gets_fatal_and_deletes_nothing() {
    let store = memory();
    // The stalled writer: at version 1, about to create version 2.
    let stalled_remote = Arc::new(Faulty::new(store.clone()));
    let stalled = open(stalled_remote.clone(), 2);
    stalled.commit(Edit::default()).unwrap();

    // Another writer opens, commits well past it and prunes, so version 2 is
    // free again.
    let other = open(store.clone(), 2);
    other.reload().unwrap();
    for _ in 0..5 {
        other.commit(Edit::default()).unwrap();
    }
    other.prune().unwrap();
    assert_eq!(versions(store.as_ref()), [name(5), name(6)]);

    let err = stalled.commit(Edit::default()).unwrap_err();
    assert!(matches!(err, Error::Fatal(_)), "{err}");
    assert!(err.to_string().contains("ahead"), "{err}");
    assert_eq!(stalled_remote.calls(Call::Delete), 0);
    // What the newer writer published is still there, and so is its newest.
    let all = versions(store.as_ref());
    assert!(all.contains(&name(5)) && all.contains(&name(6)), "{all:?}");
    // The handle is poisoned: it never tries again.
    assert!(matches!(
        stalled.commit(Edit::default()),
        Err(Error::Fatal(_))
    ));
}

#[test]
fn a_version_that_exists_with_other_bytes_is_fatal() {
    let store = memory();
    let late = open(store.clone(), 10);
    let first = open(store.clone(), 10);
    let claim = |w: &str| Edit {
        writer: Some(w.to_string()),
        ..Edit::default()
    };
    first.commit(claim("a")).unwrap();
    // `late` also believes the next version is 1. Two writers always differ
    // in the writer they name, so the bytes differ.
    let err = late.commit(claim("b")).unwrap_err();
    assert!(matches!(err, Error::Fatal(_)), "{err}");
    assert!(err.to_string().contains("another writer"), "{err}");
    assert_eq!(late.current().version, 0);
    assert_eq!(versions(store.as_ref()), [name(1)]);
}

#[test]
fn an_unknown_outcome_is_found_by_reading_back_and_nothing_is_written_twice() {
    let store = memory();
    let remote = Arc::new(Faulty::new(store.clone()));
    let m = open(remote.clone(), 10);
    // The put takes effect, the caller sees an error.
    remote.fail_next(Call::PutIfAbsent, Fault::After);
    let s = m.commit(Edit::default()).unwrap();
    assert_eq!(s.version, 1);
    assert_eq!(remote.calls(Call::PutIfAbsent), 1);
    assert_eq!(versions(store.as_ref()), [name(1)]);
    // The stored bytes are the commit's.
    let reopened = open(store, 10);
    assert_eq!(*reopened.current(), *s);
}

#[test]
fn a_put_that_failed_is_sent_again_with_the_same_bytes() {
    let store = memory();
    let remote = Arc::new(Faulty::new(store.clone()));
    let m = open(remote.clone(), 10);
    remote.fail_next(Call::PutIfAbsent, Fault::Before);
    let s = m.commit(Edit::default()).unwrap();
    assert_eq!(remote.calls(Call::PutIfAbsent), 2);
    let stored = store.get(&name(1)).unwrap().unwrap();
    assert_eq!(stored, s.encode().unwrap());
}

#[test]
fn five_failed_puts_are_fatal() {
    let store = memory();
    let remote = Arc::new(Faulty::new(store.clone()));
    let m = open(remote.clone(), 10);
    for n in 1..=5 {
        remote.fail_nth(Call::PutIfAbsent, n, Fault::Before);
    }
    let err = m.commit(Edit::default()).unwrap_err();
    assert!(matches!(err, Error::Fatal(_)), "{err}");
    assert_eq!(remote.calls(Call::PutIfAbsent), 5);
    assert!(versions(store.as_ref()).is_empty());
}

#[test]
fn a_list_that_cannot_confirm_the_fence_is_fatal() {
    let store = memory();
    let remote = Arc::new(Faulty::new(store.clone()));
    let m = open(remote.clone(), 10);
    // The open lists once; the fence list fails every time.
    let before = remote.calls(Call::List);
    for n in before + 1..=before + 5 {
        remote.fail_nth(Call::List, n, Fault::Before);
    }
    let err = m.commit(Edit::default()).unwrap_err();
    assert!(matches!(err, Error::Fatal(_)), "{err}");
}

#[test]
fn a_manifest_over_a_bucket_reopens_from_the_bucket_alone() {
    let store = memory();
    let m = open(store.clone(), 3);
    m.commit(Edit {
        writer: Some("node:1".into()),
        next_part_id: Some(1 << 20),
        ..Edit::default()
    })
    .unwrap();
    // A commit that does not set the writer keeps it.
    let last = m.commit(Edit::default()).unwrap();
    assert_eq!(last.writer.as_deref(), Some("node:1"));

    // A process on an empty disk: a new handle on the same bucket.
    let again = Manifest::open_with(
        files(store.clone()),
        OpenMode::MustExist,
        ManifestOptions::default(),
    )
    .unwrap();
    assert_eq!(*again.current(), *last);
    assert_eq!(again.current().writer.as_deref(), Some("node:1"));

    // Commit does not prune; prune on request keeps the newest three.
    for _ in 0..5 {
        m.commit(Edit::default()).unwrap();
    }
    assert_eq!(versions(store.as_ref()).len(), 7);
    m.prune().unwrap();
    assert_eq!(versions(store.as_ref()), [name(5), name(6), name(7)]);
}

#[test]
fn must_exist_on_an_empty_bucket_is_not_found() {
    let err = Manifest::open_with(
        files(memory()),
        OpenMode::MustExist,
        ManifestOptions::default(),
    )
    .err()
    .unwrap();
    assert!(matches!(err, Error::NotFound(_)), "{err}");
}
