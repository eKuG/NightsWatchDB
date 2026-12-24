//! The directory of a part is read block by block: what a range of services
//! returns, what damage does to a read, and what a reader holds.

mod profile_support;

use nwdb_core::{Error, PartMeta};
use nwdb_segment::{
    PROFILE_INDEX_FILE, ProfileEntry, ProfilePartReader, ProfilePartWriter, ServiceFilter,
    WriterOptions, sorted_profile_rows,
};
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use nwdb_testkit::parts::{Kind, MemParts, covered};
use profile_support::*;
use std::sync::{Arc, Mutex};

#[global_allocator]
static ALLOC: Counting = Counting;

/// The counts of the allocator are those of the whole binary.
static ALONE: Mutex<()> = Mutex::new(());

const MIB: usize = 1 << 20;

/// A part of `n` samples, sample `k` made by `row`, written `step` at a time.
fn part(root: &std::path::Path, n: i64, step: i64, row: impl Fn(i64) -> Row) -> PartMeta {
    let mut w =
        ProfilePartWriter::create(root, 1, WINDOW_START, WINDOW_NS, WriterOptions::default())
            .unwrap();
    for from in (0..n).step_by(step as usize) {
        let rows: Vec<Row> = (from..n.min(from + step)).map(&row).collect();
        let built = batches(&rows, rows.len());
        let cols = columns(&built);
        w.write(&cols, &sorted_profile_rows(&cols, WINDOW_NS))
            .unwrap();
    }
    w.finish(0).unwrap()
}

#[test]
fn a_range_of_services_is_what_the_whole_directory_filtered_holds() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    // No name, the empty name, short names, and names of 40,000 bytes, each
    // entry of which is in several blocks. The long ones share their first 16
    // bytes, and stand beside short ones at both ends.
    let long = |c: char| format!("service-of-16-by{}", c.to_string().repeat(40_000));
    let mut services: Vec<Option<String>> = vec![None, Some(String::new())];
    services.extend([long('b'), long('d'), long('f')].map(Some));
    services.extend(["a", "service-of-16-bya", "service-of-16-byc", "z"].map(|s| Some(s.into())));
    services.sort();
    // Several periods of each, so that a service has several entries.
    let model: Vec<(Option<String>, i64)> = services
        .iter()
        .flat_map(|s| (0..3).map(move |p| (s.clone(), p)))
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let meta = part(tmp.path(), model.len() as i64, 9, |k| {
        let mut r = Row::at(k, Vec::new());
        (r.service, r.period) = model[k as usize].clone();
        r
    });
    let mem = MemParts::from_dir(&part_dir(tmp.path(), 1));
    let r = ProfilePartReader::open_from(&mem, &meta).unwrap();
    let all = entries(&r);
    assert_eq!(all.len(), model.len());
    r.verify().unwrap();

    let mut asked = services.clone();
    asked.extend([Some("b".into()), Some(long('a')), Some(long('g'))]);
    for remote in [false, true] {
        mem.set_remote(remote);
        for service in &asked {
            let filter = match service {
                Some(s) => ServiceFilter::Named(s),
                None => ServiceFilter::Unnamed,
            };
            mem.clear();
            let got: Vec<ProfileEntry> = r.entries(filter).map(Result::unwrap).collect();
            let want: Vec<ProfileEntry> = all
                .iter()
                .filter(|e| e.service_name.as_deref() == service.as_deref())
                .cloned()
                .collect();
            assert_eq!(
                got,
                want,
                "{:?}",
                service.as_deref().map(|s| &s[..s.len().min(20)])
            );
            // The entries of one service share its name.
            for pair in got.windows(2) {
                if let [Some(a), Some(b)] = [&pair[0].service_name, &pair[1].service_name] {
                    assert!(Arc::ptr_eq(a, b));
                }
                assert!(Arc::ptr_eq(&pair[0].sample_type, &pair[1].sample_type));
            }
            let calls = mem.calls();
            let read: u64 = calls
                .iter()
                .filter(|c| c.kind == Kind::Exact)
                .map(|c| c.len)
                .sum();
            // The last name is short and far from the long ones.
            if service.as_deref() == Some("z") {
                assert!(read < meta.files[PROFILE_INDEX_FILE] / 2, "{read}");
            }
            if remote {
                let announced: Vec<_> = calls
                    .iter()
                    .filter(|c| c.kind == Kind::Prefetch)
                    .map(|c| c.offset..c.offset + c.len)
                    .collect();
                for c in calls.iter().filter(|c| c.kind == Kind::Exact) {
                    assert!(covered(&announced, c.offset..c.offset + c.len), "{c:?}");
                }
            }
        }
    }
}

#[test]
fn a_damaged_block_ends_the_entries_after_those_before_it() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = tempfile::tempdir().unwrap();
    let meta = part(tmp.path(), 2000, 2000, |k| {
        let mut r = Row::at(k, Vec::new());
        r.period = k;
        r
    });
    let dir = part_dir(tmp.path(), 1);
    let path = dir.join(PROFILE_INDEX_FILE);
    let mut bytes = std::fs::read(&path).unwrap();
    // The blocks are the start of the file: a byte in the middle of them.
    let at = bytes.len() / 3;
    bytes[at] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    let r = ProfilePartReader::open(&dir, &meta).unwrap();
    let mut got: Vec<_> = r.entries(ServiceFilter::All).collect();
    let last = got.pop().unwrap();
    assert!(matches!(last, Err(Error::Corrupt(_))), "{last:?}");
    assert!(!got.is_empty() && got.len() < 2000);
    for (k, e) in got.into_iter().enumerate() {
        assert_eq!(e.unwrap().period, k as i64);
    }
    assert!(matches!(r.verify(), Err(Error::Corrupt(_))));
}

/// The heap an open reader of the part holds, and the most that going through
/// its entries adds.
fn held(root: &std::path::Path, meta: &PartMeta, n: usize) -> (usize, usize) {
    let before = live();
    let r = open(root, meta);
    let held = (live() - before).max(0) as usize;
    let before = live();
    reset_peak();
    let mut count = 0;
    for e in r.entries(ServiceFilter::All) {
        e.unwrap();
        count += 1;
    }
    assert_eq!(count, n);
    (held, (peak() - before).max(0) as usize)
}

#[test]
fn an_open_part_holds_its_block_table_and_no_entry() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = tempfile::tempdir().unwrap();
    let meta = part(tmp.path(), 200_000, 20_000, |k| {
        let mut r = Row::at(k, Vec::new());
        r.period = k;
        r
    });
    let (open_bytes, walk) = held(tmp.path(), &meta, 200_000);
    eprintln!("200,000 short entries: open holds {open_bytes} B, entries peak {walk} B");
    assert!(open_bytes < MIB, "{open_bytes}");
    assert!(walk < MIB / 4, "{walk}");

    let tmp = tempfile::tempdir().unwrap();
    let name = "s".repeat(60 << 10);
    let meta = part(tmp.path(), 2000, 100, |k| {
        let mut r = Row::at(k, Vec::new());
        r.service = Some(name.clone());
        r.period = k;
        r
    });
    let (open_bytes, walk) = held(tmp.path(), &meta, 2000);
    eprintln!("2,000 entries of a 60 KiB name: open holds {open_bytes} B, entries peak {walk} B");
    // 36 bytes a block and two blocks an entry, the name once in the Parquet
    // metadata of the samples at most cut short.
    assert!(open_bytes < MIB, "{open_bytes}");
    // A block, the slices of one entry and two copies of the name.
    assert!(walk < MIB / 2, "{walk}");
}
