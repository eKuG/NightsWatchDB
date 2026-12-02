//! An external sort of fixed-size pairs in bounded memory: a full buffer is
//! sorted and written to a run file, and the runs are merged when the sort
//! ends. Used for `(piece, row)` pairs (`text.rows`) and, by the log part, for
//! `(trace id, row)` pairs.

use nwdb_core::Result;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

/// The most bytes a pair may have in a run.
const MAX_PAIR_BYTES: usize = 32;

/// A pair the sort can hold: ordered, and stored in a run as `BYTES` bytes.
pub(crate) trait Pair: Ord + Copy {
    const BYTES: usize;
    fn write(&self, out: &mut [u8]);
    fn read(bytes: &[u8]) -> Self;
}

/// A pair that is a number, as `piece << 32 | row` is: its natural order is the
/// order the lists need.
impl Pair for u64 {
    const BYTES: usize = 8;
    fn write(&self, out: &mut [u8]) {
        out.copy_from_slice(&self.to_le_bytes());
    }
    fn read(bytes: &[u8]) -> Self {
        u64::from_le_bytes(bytes.try_into().expect("8 bytes"))
    }
}

/// Pairs collected in bounded memory. The runs are files `<name>.run<n>` in
/// `dir`, which `finish` removes.
pub(crate) struct SpillSort<P: Pair> {
    dir: PathBuf,
    name: &'static str,
    cap: usize,
    budget: usize,
    buf: Vec<P>,
    runs: Vec<PathBuf>,
}

impl<P: Pair> SpillSort<P> {
    pub(crate) fn new(dir: &Path, name: &'static str, budget_bytes: usize) -> Self {
        assert!(P::BYTES <= MAX_PAIR_BYTES);
        Self {
            dir: dir.to_path_buf(),
            name,
            cap: (budget_bytes / P::BYTES).max(1),
            budget: budget_bytes,
            buf: Vec::new(),
            runs: Vec::new(),
        }
    }

    /// Adds pairs that go in together, so that they are never split between
    /// runs.
    pub(crate) fn add(&mut self, pairs: impl ExactSizeIterator<Item = P>) -> Result<()> {
        let n = pairs.len();
        if !self.buf.is_empty() && self.buf.len() + n > self.cap {
            self.spill()?;
        }
        // Grow by doubling but never past the cap, so the vector's spare room
        // cannot double the budget.
        let need = self.buf.len() + n;
        if self.buf.capacity() < need {
            let want = (self.buf.capacity() * 2).max(1024).min(self.cap).max(need);
            self.buf.reserve_exact(want - self.buf.len());
        }
        self.buf.extend(pairs);
        Ok(())
    }

    fn spill(&mut self) -> Result<()> {
        self.buf.sort_unstable();
        self.buf.dedup();
        let path = self
            .dir
            .join(format!("{}.run{}", self.name, self.runs.len()));
        let mut out = BufWriter::with_capacity(1 << 16, File::create_new(&path)?);
        self.runs.push(path);
        let mut bytes = [0u8; MAX_PAIR_BYTES];
        for pair in &self.buf {
            pair.write(&mut bytes[..P::BYTES]);
            out.write_all(&bytes[..P::BYTES])?;
        }
        out.flush()?;
        self.buf.clear();
        // A run is only read back by the merge in this process, so it needs
        // no sync.
        Ok(())
    }

    /// Calls `each` with every distinct pair, in ascending order, then removes
    /// the run files.
    pub(crate) fn finish(mut self, mut each: impl FnMut(P) -> Result<()>) -> Result<()> {
        self.buf.sort_unstable();
        self.buf.dedup();
        // One read buffer per run, sharing the budget the pair buffer had.
        let per_run = (self.budget / (self.runs.len() + 1)).clamp(4 << 10, 64 << 10);
        let mut sources: Vec<Source<P>> =
            vec![Source::Memory(std::mem::take(&mut self.buf).into_iter())];
        for path in &self.runs {
            sources.push(Source::Run(BufReader::with_capacity(
                per_run,
                File::open(path)?,
            )));
        }
        let mut heap = BinaryHeap::new();
        for (i, s) in sources.iter_mut().enumerate() {
            if let Some(v) = s.next()? {
                heap.push(Reverse((v, i)));
            }
        }
        let mut last = None::<P>;
        while let Some(Reverse((v, i))) = heap.pop() {
            if let Some(n) = sources[i].next()? {
                heap.push(Reverse((n, i)));
            }
            if last == Some(v) {
                continue;
            }
            last = Some(v);
            each(v)?;
        }
        drop(sources);
        for path in &self.runs {
            std::fs::remove_file(path)?;
        }
        Ok(())
    }
}

enum Source<P: Pair> {
    Memory(std::vec::IntoIter<P>),
    Run(BufReader<File>),
}

impl<P: Pair> Source<P> {
    fn next(&mut self) -> Result<Option<P>> {
        match self {
            Source::Memory(it) => Ok(it.next()),
            Source::Run(r) => {
                let mut b = [0u8; MAX_PAIR_BYTES];
                match r.read_exact(&mut b[..P::BYTES]) {
                    Ok(()) => Ok(Some(P::read(&b[..P::BYTES]))),
                    Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(None),
                    Err(e) => Err(e.into()),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `(trace id, row)` as the log part's index sorts it: 20 bytes, ordered by
    /// the trace id and then the row.
    #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
    struct TraceRow([u8; 16], u32);

    impl Pair for TraceRow {
        const BYTES: usize = 20;
        fn write(&self, out: &mut [u8]) {
            out[..16].copy_from_slice(&self.0);
            out[16..].copy_from_slice(&self.1.to_le_bytes());
        }
        fn read(b: &[u8]) -> Self {
            Self(
                b[..16].try_into().unwrap(),
                u32::from_le_bytes(b[16..].try_into().unwrap()),
            )
        }
    }

    fn sorted<P: Pair>(sort: SpillSort<P>) -> Vec<P> {
        let mut out = Vec::new();
        sort.finish(|p| {
            out.push(p);
            Ok(())
        })
        .unwrap();
        out
    }

    fn scrambled(n: u32) -> Vec<TraceRow> {
        (0..n)
            .map(|i| {
                let t = (i.wrapping_mul(2_654_435_761) % 50) as u128;
                TraceRow((t + 1).to_be_bytes(), i)
            })
            .collect()
    }

    #[test]
    fn twenty_byte_pairs_come_out_sorted_whatever_the_budget() {
        let pairs = scrambled(3_000);
        let mut want = pairs.clone();
        want.sort();
        for budget in [20, 700, 20_000, 1 << 20] {
            let tmp = tempfile::tempdir().unwrap();
            let mut sort = SpillSort::<TraceRow>::new(tmp.path(), "pairs", budget);
            // Pairs go in by threes, so a group is never split; and twice, to
            // see the duplicates dropped.
            for _ in 0..2 {
                for group in pairs.chunks(3) {
                    sort.add(group.iter().copied()).unwrap();
                }
            }
            if budget < 20_000 {
                assert!(!sort.runs.is_empty(), "budget {budget} did not spill");
            }
            assert_eq!(sorted(sort), want, "budget {budget}");
            assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
        }
    }

    #[test]
    fn numbers_still_sort_through_the_same_code() {
        let tmp = tempfile::tempdir().unwrap();
        let mut sort = SpillSort::<u64>::new(tmp.path(), "numbers", 64);
        for v in [9u64, 3, 3, u64::MAX, 0, 7] {
            sort.add([v].into_iter()).unwrap();
        }
        assert_eq!(sorted(sort), [0, 3, 7, 9, u64::MAX]);
    }
}
