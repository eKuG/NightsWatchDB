//! What every [`Remote`] must do, as one function to run against any store.
//!
//! The database relies on these behaviours of a bucket, so a store that fails
//! one of them is not usable, whatever its documentation says. The function
//! panics with a message naming the failed check. It writes only under a
//! prefix of its own and removes what it wrote.

use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Barrier;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{Created, Remote};

/// How much work the checks do.
#[derive(Debug, Clone)]
pub struct Options {
    /// Rounds of the race between writers of one key.
    pub race_rounds: usize,
    /// Objects created for the listing check. Above the size of one page of
    /// the store (5000 for Azure, 1000 for S3) the check proves that listing
    /// follows pages.
    pub list_keys: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            race_rounds: 5,
            list_keys: 5100,
        }
    }
}

/// Runs every check with the default [`Options`].
pub fn run(remote: &dyn Remote) {
    run_with(remote, &Options::default());
}

/// Runs every check.
pub fn run_with(remote: &dyn Remote, options: &Options) {
    let tag = format!(
        "conformance-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    );
    let scratch = std::env::temp_dir().join(&tag);
    std::fs::create_dir_all(&scratch).expect("create the scratch directory");
    let mut keys: Vec<String> = Vec::new();

    races_have_one_winner(remote, &tag, options.race_rounds, &mut keys);
    list_sees_a_create(remote, &tag, &mut keys);
    absent_get_and_delete(remote, &tag);
    ranges(remote, &tag, &scratch, &mut keys);
    multipart_and_overwrite(remote, &tag, &scratch, &mut keys);
    list_pages(remote, &tag, options.list_keys, &mut keys);

    // Remove what was written, and check that the removal is complete.
    for chunk in keys.chunks(500) {
        remote.delete(chunk).expect("delete the test objects");
    }
    let left = remote.list(&tag).expect("list after clean-up");
    assert!(left.is_empty(), "objects left after delete: {left:?}");
    let _ = std::fs::remove_dir_all(&scratch);
}

/// Bytes that differ everywhere, so a misplaced range is noticed.
fn pattern(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn write_file(dir: &Path, name: &str, bytes: &[u8]) -> PathBuf {
    let path = dir.join(name);
    let mut f = std::fs::File::create(&path).expect("create a scratch file");
    f.write_all(bytes).expect("write a scratch file");
    path
}

fn races_have_one_winner(remote: &dyn Remote, tag: &str, rounds: usize, keys: &mut Vec<String>) {
    const WRITERS: usize = 16;
    for round in 0..rounds {
        let key = format!("{tag}/race/{round}");
        keys.push(key.clone());
        let barrier = Barrier::new(WRITERS);
        let results: Vec<(usize, Created)> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..WRITERS)
                .map(|i| {
                    let (barrier, key) = (&barrier, &key);
                    s.spawn(move || {
                        let bytes = format!("writer {i} round {round}").into_bytes();
                        barrier.wait();
                        let r = remote
                            .put_if_absent(key, &bytes)
                            .expect("put_if_absent in a race");
                        (i, r)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let winners: Vec<usize> = results
            .iter()
            .filter(|(_, r)| *r == Created::Created)
            .map(|(i, _)| *i)
            .collect();
        assert_eq!(
            winners.len(),
            1,
            "round {round}: exactly one writer must be told Created, got {winners:?}"
        );
        let stored = remote.get(&key).expect("get").expect("the winner's object");
        assert_eq!(
            stored,
            format!("writer {} round {round}", winners[0]).into_bytes(),
            "round {round}: the stored bytes are not the winner's"
        );
    }
}

fn list_sees_a_create(remote: &dyn Remote, tag: &str, keys: &mut Vec<String>) {
    for i in 0..10 {
        let key = format!("{tag}/fresh/{i:03}");
        keys.push(key.clone());
        let bytes = vec![b'x'; i + 1];
        assert_eq!(
            remote.put_if_absent(&key, &bytes).expect("put"),
            Created::Created
        );
        let listed = remote.list(&format!("{tag}/fresh")).expect("list");
        let found = listed.iter().find(|l| l.key == key);
        assert_eq!(
            found.map(|l| l.size),
            Some(bytes.len() as u64),
            "a list right after a create must show the object ({key}); got {listed:?}"
        );
        assert_eq!(
            remote.put_if_absent(&key, b"other").expect("put again"),
            Created::Exists
        );
    }
}

fn absent_get_and_delete(remote: &dyn Remote, tag: &str) {
    let key = format!("{tag}/never-written");
    assert_eq!(remote.get(&key).expect("get an absent key"), None);
    remote
        .delete(std::slice::from_ref(&key))
        .expect("delete of an absent key is not an error");
    remote
        .delete(&[])
        .expect("delete of no keys is not an error");
    let key2 = format!("{tag}/written-once");
    remote.put_if_absent(&key2, b"1").expect("put");
    remote
        .delete(&[key2.clone(), key])
        .expect("delete of a present and an absent key");
    assert_eq!(remote.get(&key2).expect("get after delete"), None);
}

fn ranges(remote: &dyn Remote, tag: &str, scratch: &Path, keys: &mut Vec<String>) {
    let data = pattern(3 << 20, 7);
    let key = format!("{tag}/ranges/object");
    keys.push(key.clone());
    remote
        .put_file(&key, &write_file(scratch, "ranges", &data))
        .expect("put_file");
    let one = [
        0..1,
        0..4096,
        1000..1001,
        (1 << 20) - 5..(1 << 20) + 5,
        data.len() as u64 - 1..data.len() as u64,
        0..data.len() as u64,
    ];
    for r in &one {
        let got = remote.get_range(&key, r.clone()).expect("get_range");
        assert_eq!(
            &got[..],
            &data[r.start as usize..r.end as usize],
            "get_range {r:?}"
        );
    }
    // Out of order, touching, overlapping and far apart.
    let many = vec![
        2_000_000..2_000_100,
        10..20,
        20..30,
        15..25,
        (2 << 20)..(2 << 20) + 70_000,
        data.len() as u64 - 8..data.len() as u64,
    ];
    let got = remote.get_ranges(&key, &many).expect("get_ranges");
    assert_eq!(got.len(), many.len());
    for (g, r) in got.iter().zip(&many) {
        assert_eq!(
            &g[..],
            &data[r.start as usize..r.end as usize],
            "get_ranges {r:?}"
        );
    }
    assert_eq!(remote.get(&key).expect("get").as_deref(), Some(&data[..]));
}

fn multipart_and_overwrite(remote: &dyn Remote, tag: &str, scratch: &Path, keys: &mut Vec<String>) {
    // Above the single-request size, and not a multiple of the part size.
    let big = pattern((16 << 20) + (3 << 20) + 12_345, 11);
    let key = format!("{tag}/multipart/object");
    keys.push(key.clone());
    remote
        .put_file(&key, &write_file(scratch, "big", &big))
        .expect("multipart put_file");
    let listed = remote.list(&format!("{tag}/multipart")).expect("list");
    assert_eq!(
        listed.iter().map(|l| l.size).collect::<Vec<_>>(),
        [big.len() as u64]
    );
    let end = big.len() as u64;
    // Around every 8 MiB boundary, and the ends.
    let probes = vec![
        0..64,
        (8 << 20) - 32..(8 << 20) + 32,
        (16 << 20) - 32..(16 << 20) + 32,
        end - 64..end,
    ];
    let got = remote.get_ranges(&key, &probes).expect("get_ranges");
    for (g, r) in got.iter().zip(&probes) {
        assert_eq!(
            &g[..],
            &big[r.start as usize..r.end as usize],
            "range {r:?}"
        );
    }
    let whole = remote.get(&key).expect("get").expect("present");
    assert!(whole == big, "the multipart object differs from the file");

    // Overwriting an existing key with put_file replaces it.
    let small = pattern(5000, 13);
    remote
        .put_file(&key, &write_file(scratch, "small", &small))
        .expect("overwrite by put_file");
    assert_eq!(remote.get(&key).expect("get").as_deref(), Some(&small[..]));
    let listed = remote.list(&format!("{tag}/multipart")).expect("list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].size, small.len() as u64);
}

fn list_pages(remote: &dyn Remote, tag: &str, count: usize, keys: &mut Vec<String>) {
    // Keys named so that sorting by key is not the order of creation.
    let names: Vec<String> = (0..count)
        .map(|i| format!("{tag}/many/{:05}", (i * 7919) % count))
        .collect();
    let next = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..16 {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(key) = names.get(i) else { break };
                    let bytes = vec![b'm'; (i % 7) + 1];
                    remote.put_if_absent(key, &bytes).expect("put");
                }
            });
        }
    });
    keys.extend(names.iter().cloned());
    let listed = remote.list(&format!("{tag}/many")).expect("list many");
    assert_eq!(listed.len(), count, "listing must follow every page");
    let got: BTreeSet<&str> = listed.iter().map(|l| l.key.as_str()).collect();
    assert_eq!(got.len(), count, "no key listed twice");
    assert!(
        listed.windows(2).all(|w| w[0].key < w[1].key),
        "the listing is sorted by key"
    );
    for l in &listed {
        let i = names.iter().position(|n| *n == l.key).expect("a known key");
        assert_eq!(l.size, ((i % 7) + 1) as u64, "size of {}", l.key);
    }
    // A prefix that is a path segment, not a string prefix.
    let none = remote.list(&format!("{tag}/man")).expect("list");
    assert!(none.is_empty(), "a prefix matches whole segments: {none:?}");
}
