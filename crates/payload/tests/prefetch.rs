//! A piece store read through `PartFiles`: opening reads only what the reader
//! keeps, and a read of pieces from several blocks announces their blocks
//! before it fetches any.

use nwdb_core::{Error, is_unavailable};
use nwdb_payload::{PieceReader, PieceWriter, PieceWriterOptions};
use nwdb_testkit::parts::{Fail, Kind, MemParts, covered};
use std::ops::Range;

fn store() -> (tempfile::TempDir, Vec<u32>, Vec<Vec<u8>>) {
    let dir = tempfile::tempdir().unwrap();
    let mut w = PieceWriter::create(
        dir.path(),
        PieceWriterOptions {
            block_bytes: 64 << 10,
            dedup_window_bytes: 1 << 20,
        },
    )
    .unwrap();
    let pieces: Vec<Vec<u8>> = (0..64u32)
        .map(|i| format!("{i:08} ").repeat(3641).into_bytes())
        .collect();
    let ids = pieces.iter().map(|p| w.add(p).unwrap()).collect();
    w.finish().unwrap();
    (dir, ids, pieces)
}

#[test]
fn opening_reads_no_range_it_does_not_keep() {
    let (dir, ..) = store();
    let mem = MemParts::from_dir(dir.path());
    PieceReader::open_from(&mem).unwrap();
    let calls = mem.calls();
    assert!(calls.iter().all(|c| c.kind != Kind::Exact), "{calls:?}");
    assert!(calls.iter().any(|c| c.kind == Kind::Once));
}

#[test]
fn a_read_of_several_blocks_announces_them_first() {
    let (dir, ids, pieces) = store();
    let mem = MemParts::from_dir(dir.path());
    mem.set_remote(true);
    let r = PieceReader::open_from(&mem).unwrap();
    assert!(r.block_count() >= 30, "{} blocks", r.block_count());
    mem.clear();

    // Every third piece: many blocks, some of them skipped.
    let want: Vec<u32> = ids.iter().copied().step_by(3).collect();
    let mut got = Vec::new();
    r.read_sorted(want.iter().copied(), |_, b| got.push(b.to_vec()))
        .unwrap();
    let expected: Vec<Vec<u8>> = pieces.iter().step_by(3).cloned().collect();
    assert_eq!(got, expected);

    let calls = mem.calls();
    let announced: Vec<Range<u64>> = calls
        .iter()
        .filter(|c| c.kind == Kind::Prefetch)
        .map(|c| c.offset..c.offset + c.len)
        .collect();
    assert!(announced.len() > 10, "{announced:?}");
    let first = calls.iter().position(|c| c.kind == Kind::Prefetch).unwrap();
    let reads: Vec<_> = calls
        .iter()
        .enumerate()
        .filter(|(_, c)| c.kind == Kind::Exact)
        .collect();
    assert_eq!(reads.len(), announced.len());
    for (at, c) in reads {
        assert!(at > first);
        assert!(covered(&announced, c.offset..c.offset + c.len), "{c:?}");
    }
}

#[test]
fn a_source_that_cannot_fetch_is_an_io_failure() {
    let (dir, ids, _) = store();
    let mem = MemParts::from_dir(dir.path());
    mem.set_remote(true);
    mem.fail(Fail::Everything);
    let e = PieceReader::open_from(&mem).err().unwrap();
    assert!(matches!(&e, Error::Io(io) if is_unavailable(io)), "{e:?}");

    mem.fail(Fail::Nothing);
    let r = PieceReader::open_from(&mem).unwrap();
    for fail in [Fail::Exact, Fail::Prefetch] {
        mem.fail(fail);
        let e = r.read_sorted(ids.iter().copied(), |_, _| {}).unwrap_err();
        assert!(
            matches!(&e, Error::Io(io) if is_unavailable(io)),
            "{fail:?} {e:?}"
        );
    }
}

#[test]
fn a_short_block_file_is_damage() {
    let (dir, ..) = store();
    let mem = MemParts::from_dir(dir.path());
    let blk = mem.bytes("pieces.blk");
    mem.replace("pieces.blk", blk[..blk.len() - 1].to_vec());
    let e = PieceReader::open_from(&mem).err().unwrap();
    assert!(matches!(e, Error::Corrupt(_)), "{e:?}");
}

#[test]
fn a_local_read_announces_nothing() {
    let (dir, ids, pieces) = store();
    let mem = MemParts::from_dir(dir.path());
    let r = PieceReader::open_from(&mem).unwrap();
    mem.clear();
    let mut got = Vec::new();
    r.read_sorted(ids.iter().copied(), |_, b| got.push(b.to_vec()))
        .unwrap();
    assert_eq!(got, pieces);
    let calls = mem.calls();
    assert!(calls.iter().all(|c| c.kind != Kind::Prefetch), "{calls:?}");
    assert!(calls.iter().filter(|c| c.kind == Kind::Exact).count() > 10);
}
