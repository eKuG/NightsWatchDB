//! The first-use checksum pass reads a segment in large pieces: on a remote
//! source every `read_once` is a request, so the piece size is the number of
//! requests a query waits for.

use std::io;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use nwdb_textindex::{IndexBuilder, IndexOptions, IndexReader, ReadAt};

const PIECE: u64 = 4 << 20;

struct Recording {
    data: Vec<u8>,
    once_calls: AtomicU64,
}

impl ReadAt for Recording {
    fn size(&self) -> io::Result<u64> {
        Ok(self.data.len() as u64)
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        <[u8] as ReadAt>::read_exact_at(&self.data, buf, offset)
    }

    fn read_once(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.once_calls.fetch_add(1, Relaxed);
        self.read_exact_at(buf, offset)
    }
}

#[test]
fn checking_a_segment_costs_one_request_per_four_mebibytes() {
    let mut out = Vec::new();
    let mut b = IndexBuilder::new(IndexOptions::default(), &mut out);
    for i in 0..400_000u32 {
        b.add(i, format!("a{i} b{} c{}", i * 7, i * 13).as_bytes())
            .unwrap();
    }
    let meta = b.finish().unwrap();
    assert_eq!(meta.segments, 1);
    let body = meta.postings_bytes + meta.dictionary_bytes;
    assert!(body > 2 * PIECE, "the segment is {body} bytes");

    let src = Recording {
        data: out,
        once_calls: AtomicU64::new(0),
    };
    let r = IndexReader::open(&src).unwrap();
    let before = src.once_calls.load(Relaxed);
    r.verify().unwrap();
    assert_eq!(src.once_calls.load(Relaxed) - before, body.div_ceil(PIECE));
}
