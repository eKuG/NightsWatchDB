//! What a read of stacks and frames by row number fetches, and what a source
//! that fails does.

mod profile_support;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use nwdb_core::Error;
use nwdb_segment::{ProfilePartReader, WriterOptions, profile_col as p};
use nwdb_testkit::parts::{Call, Fail, Kind, MemParts, covered};
use profile_support::*;

/// A part of many distinct stacks and frames, so that each table has many
/// pages: sample `i` has stack `i`, of one frame of its own.
fn many(root: &std::path::Path) -> nwdb_core::PartMeta {
    let model: Vec<Row> = (0..30_000)
        .map(|i| Row::at(i, vec![F::named(&format!("function_{i:08}"))]))
        .collect();
    write_part(root, 1, &model, 8192, WriterOptions::default())
}

fn names(batches: &[RecordBatch]) -> Vec<String> {
    batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0).as_string::<i32>();
            (0..b.num_rows()).map(|i| c.value(i).to_string())
        })
        .collect()
}

fn read_bytes(calls: &[Call], file: &str) -> u64 {
    calls
        .iter()
        .filter(|c| c.file == file && matches!(c.kind, Kind::Exact | Kind::Once))
        .map(|c| c.len)
        .sum()
}

#[test]
fn stacks_and_frames_by_row_read_only_part_of_the_file() {
    let tmp = tempfile::tempdir().unwrap();
    let meta = many(tmp.path());
    let mem = MemParts::from_dir(&part_dir(tmp.path(), 1));
    let r = ProfilePartReader::open_from(&mem, &meta).unwrap();
    let rows = [3u32, 4, 20_000];

    for remote in [false, true] {
        mem.set_remote(remote);
        mem.clear();
        let stacks = r.stacks(&rows, Some(&[p::FRAMES])).unwrap();
        let got: Vec<Vec<u32>> = stacks
            .iter()
            .flat_map(|b| (0..b.num_rows()).map(|i| u32_list(b, 0, i)))
            .collect();
        assert_eq!(got, [vec![3], vec![4], vec![20_000]]);
        let frames = r.frames(&rows, Some(&[p::FUNCTION_NAME])).unwrap();
        assert_eq!(
            names(&frames),
            [
                "function_00000003",
                "function_00000004",
                "function_00020000"
            ]
        );
        let calls = mem.calls();
        for (file, size) in [
            ("stacks.parquet", meta.files["stacks.parquet"]),
            ("frames.parquet", meta.files["frames.parquet"]),
        ] {
            let read = read_bytes(&calls, file);
            assert!(read > 0 && read < size / 2, "{file}: {read} of {size}");
            if remote {
                let ranges: Vec<_> = calls
                    .iter()
                    .filter(|c| c.file == file && c.kind == Kind::Prefetch)
                    .map(|c| c.offset..c.offset + c.len)
                    .collect();
                for c in calls.iter().filter(|c| c.file == file) {
                    if c.kind == Kind::Exact {
                        assert!(covered(&ranges, c.offset..c.offset + c.len), "{c:?}");
                    }
                }
            }
        }
        // Neither call looks at the other two files.
        assert!(!calls.iter().any(|c| c.file == "samples.parquet"));
    }
}

#[test]
fn a_source_that_fails_is_an_error_and_not_damage() {
    let tmp = tempfile::tempdir().unwrap();
    let meta = many(tmp.path());
    let mem = MemParts::from_dir(&part_dir(tmp.path(), 1));
    mem.fail(Fail::Everything);
    let err = ProfilePartReader::open_from(&mem, &meta).err().unwrap();
    assert!(!matches!(err, Error::Corrupt(_)), "{err}");

    mem.fail(Fail::Nothing);
    let r = ProfilePartReader::open_from(&mem, &meta).unwrap();
    // A source that can fail is a remote one, and answers so.
    mem.set_remote(true);
    for fail in [Fail::Exact, Fail::Prefetch] {
        mem.fail(fail);
        for err in [
            r.samples(0, 10, None).err(),
            r.stacks(&[0], None).err(),
            r.frames(&[0], None).err(),
        ] {
            let err = err.expect("the read fails");
            assert!(!matches!(err, Error::Corrupt(_)), "{err}");
        }
    }
    mem.set_remote(false);
    mem.fail(Fail::Nothing);
    r.verify().unwrap();
}
