//! The conformance set against the stores that need no server, and against
//! the one named by `NWDB_STORE_TEST_URL` when it is set.

use nwdb_store::{ObjectRemote, Remote, conformance};

#[test]
fn memory_store_conforms() {
    conformance::run(&ObjectRemote::new("memory://", no_options()).unwrap());
}

#[test]
fn file_store_conforms() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("file://{}", dir.path().display());
    conformance::run(&ObjectRemote::new(&url, no_options()).unwrap());
}

#[test]
fn a_prefix_in_the_url_is_invisible_in_keys() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("file://{}/some/prefix", dir.path().display());
    let r = ObjectRemote::new(&url, no_options()).unwrap();
    r.put_if_absent("a/b", b"x").unwrap();
    let listed = r.list("").unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].key, "a/b");
    assert!(dir.path().join("some/prefix/a/b").is_file());
    conformance::run_with(
        &r,
        &conformance::Options {
            race_rounds: 1,
            list_keys: 20,
        },
    );
}

#[test]
fn the_store_named_in_the_environment_conforms() {
    let Ok(url) = std::env::var("NWDB_STORE_TEST_URL") else {
        eprintln!("skipped: NWDB_STORE_TEST_URL is not set");
        return;
    };
    eprintln!("running the conformance set against {url}");
    conformance::run(&ObjectRemote::from_env(&url).unwrap());
}

fn no_options() -> std::iter::Empty<(&'static str, &'static str)> {
    std::iter::empty()
}

#[test]
fn two_prefixes_of_one_directory_are_two_stores() {
    let dir = tempfile::tempdir().unwrap();
    let open = |p: &str| {
        ObjectRemote::new(
            &format!("file://{}/{p}", dir.path().display()),
            no_options(),
        )
        .unwrap()
    };
    let (a, b) = (open("a"), open("b"));
    a.put_if_absent("parts/00000000000000000001/x", b"1")
        .unwrap();
    assert!(dir.path().join("a/parts/00000000000000000001/x").is_file());
    assert_eq!(b.get("parts/00000000000000000001/x").unwrap(), None);
    assert!(b.list("").unwrap().is_empty());
    for prefix in ["", "parts/"] {
        let keys: Vec<String> = a.list(prefix).unwrap().into_iter().map(|l| l.key).collect();
        assert_eq!(keys, ["parts/00000000000000000001/x"], "list({prefix:?})");
    }
}

/// Run by the Azurite script after the conformance set: the prefix of the URL
/// is honoured on the cloud path.
#[test]
fn the_prefix_of_a_cloud_url_is_honoured() {
    let Ok(url) = std::env::var("NWDB_STORE_TEST_URL") else {
        eprintln!("skipped: NWDB_STORE_TEST_URL is not set");
        return;
    };
    let Some((container, prefix)) = url
        .split_once("://")
        .and_then(|(_, rest)| rest.split_once('/'))
    else {
        eprintln!("skipped: the URL has no prefix");
        return;
    };
    let scheme = url.split_once("://").unwrap().0;
    let inside = ObjectRemote::from_env(&url).unwrap();
    inside.put_if_absent("prefix-check/k", b"v").unwrap();
    let whole = ObjectRemote::from_env(&format!("{scheme}://{container}")).unwrap();
    let seen: Vec<String> = whole.list("").unwrap().into_iter().map(|l| l.key).collect();
    let expected = format!("{prefix}/prefix-check/k");
    let other = ObjectRemote::from_env(&format!(
        "{scheme}://{container}/other-{}",
        std::process::id()
    ))
    .unwrap();
    let other_seen = other.list("").unwrap();
    let inside_seen: Vec<String> = inside
        .list("")
        .unwrap()
        .into_iter()
        .map(|l| l.key)
        .collect();
    inside.delete(&["prefix-check/k".to_string()]).unwrap();
    assert!(
        seen.contains(&expected),
        "whole-container listing: {seen:?}"
    );
    assert!(other_seen.is_empty(), "{other_seen:?}");
    assert!(
        inside_seen.contains(&"prefix-check/k".to_string()),
        "{inside_seen:?}"
    );
}
