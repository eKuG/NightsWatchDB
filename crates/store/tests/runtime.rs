//! A blocking call works from every kind of thread.

use std::sync::Arc;

use nwdb_store::{Created, ObjectRemote, Remote};

fn store() -> Arc<ObjectRemote> {
    Arc::new(ObjectRemote::new("memory://", std::iter::empty::<(&str, &str)>()).unwrap())
}

fn roundtrip(r: &dyn Remote, key: &str) {
    assert_eq!(r.put_if_absent(key, b"hello").unwrap(), Created::Created);
    assert_eq!(r.get(key).unwrap().as_deref(), Some(&b"hello"[..]));
}

#[test]
fn from_a_plain_thread() {
    roundtrip(store().as_ref(), "plain");
}

#[test]
fn from_a_spawn_blocking_thread() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let r = store();
    rt.block_on(async move {
        tokio::task::spawn_blocking(move || roundtrip(r.as_ref(), "blocking"))
            .await
            .unwrap();
    });
}

#[test]
fn from_a_thread_inside_another_runtime() {
    // A task of a current-thread runtime calls straight into the store: the
    // thread blocks, and nothing panics or waits on that runtime.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let r = store();
    rt.block_on(async move { roundtrip(r.as_ref(), "inside") });
    // And a multi-thread runtime's worker.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let r = store();
    rt.block_on(async move {
        tokio::spawn(async move { roundtrip(r.as_ref(), "worker") })
            .await
            .unwrap()
    });
}

#[test]
fn a_store_dropped_inside_a_runtime_does_not_panic() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let r = store();
    roundtrip(r.as_ref(), "drop");
    rt.block_on(async move { drop(r) });
}

#[test]
fn many_threads_at_once_share_the_two_workers() {
    let r = store();
    std::thread::scope(|s| {
        for i in 0..32 {
            let r = &r;
            s.spawn(move || roundtrip(r.as_ref(), &format!("many/{i}")));
        }
    });
    assert_eq!(r.list("many").unwrap().len(), 32);
}
