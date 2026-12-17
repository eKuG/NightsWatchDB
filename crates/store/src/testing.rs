//! A wrapper that makes any [`Remote`] fail on demand, for tests.

use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use bytes::Bytes;

use crate::{Created, Listed, Remote};

/// The calls of [`Remote`], to name which one a fault applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    /// [`Remote::put_file`]
    PutFile,
    /// [`Remote::put_if_absent`]
    PutIfAbsent,
    /// [`Remote::get`]
    Get,
    /// [`Remote::get_range`]
    GetRange,
    /// [`Remote::get_ranges`]
    GetRanges,
    /// [`Remote::list`]
    List,
    /// [`Remote::delete`]
    Delete,
}

const KINDS: usize = 7;

/// When an injected failure happens relative to the real call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// The call fails and the inner store is not touched.
    Before,
    /// The inner call runs and takes effect, then the caller sees an error:
    /// the request that was carried out but whose answer was lost.
    After,
}

#[derive(Default)]
struct State {
    counts: [usize; KINDS],
    faults: Vec<(Call, usize, Fault)>,
    delays: Vec<(Call, Duration)>,
}

/// Wraps a [`Remote`]; calls pass through unless a fault or delay is set.
///
/// Calls are counted per kind from the creation of the wrapper, starting at 1.
pub struct Faulty {
    inner: Arc<dyn Remote>,
    state: Mutex<State>,
}

impl Faulty {
    /// Wraps `inner`.
    pub fn new(inner: Arc<dyn Remote>) -> Self {
        Self {
            inner,
            state: Mutex::new(State::default()),
        }
    }

    /// Makes the `n`th call (counting from 1) of kind `call` fail as `fault`.
    pub fn fail_nth(&self, call: Call, n: usize, fault: Fault) {
        nwdb_core::lock(&self.state).faults.push((call, n, fault));
    }

    /// Makes the next call of kind `call` fail as `fault`.
    pub fn fail_next(&self, call: Call, fault: Fault) {
        let n = self.calls(call) + 1;
        self.fail_nth(call, n, fault);
    }

    /// Makes every call of kind `call` wait `by` before it starts.
    pub fn delay(&self, call: Call, by: Duration) {
        nwdb_core::lock(&self.state).delays.push((call, by));
    }

    /// How many calls of kind `call` were made.
    pub fn calls(&self, call: Call) -> usize {
        nwdb_core::lock(&self.state).counts[call as usize]
    }

    /// Counts the call, waits for its delay, and returns the fault due, if
    /// any.
    fn enter(&self, call: Call) -> Option<Fault> {
        let (fault, delay) = {
            let mut s = nwdb_core::lock(&self.state);
            s.counts[call as usize] += 1;
            let n = s.counts[call as usize];
            let fault = s
                .faults
                .iter()
                .find(|(c, k, _)| *c == call && *k == n)
                .map(|f| f.2);
            let delay = s
                .delays
                .iter()
                .filter(|(c, _)| *c == call)
                .map(|(_, d)| *d)
                .sum::<Duration>();
            (fault, delay)
        };
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        fault
    }

    fn run<T>(&self, call: Call, f: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        match self.enter(call) {
            None => f(),
            Some(Fault::Before) => Err(injected(call, "before")),
            Some(Fault::After) => {
                f()?;
                Err(injected(call, "after"))
            }
        }
    }
}

fn injected(call: Call, when: &str) -> io::Error {
    io::Error::other(format!("injected failure of {call:?} ({when} the request)"))
}

impl Remote for Faulty {
    fn put_file(&self, key: &str, file: &Path) -> io::Result<()> {
        self.run(Call::PutFile, || self.inner.put_file(key, file))
    }
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> io::Result<Created> {
        self.run(Call::PutIfAbsent, || self.inner.put_if_absent(key, bytes))
    }
    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.run(Call::Get, || self.inner.get(key))
    }
    fn get_range(&self, key: &str, range: Range<u64>) -> io::Result<Bytes> {
        self.run(Call::GetRange, || self.inner.get_range(key, range))
    }
    fn get_ranges(&self, key: &str, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
        self.run(Call::GetRanges, || self.inner.get_ranges(key, ranges))
    }
    fn list(&self, prefix: &str) -> io::Result<Vec<Listed>> {
        self.run(Call::List, || self.inner.list(prefix))
    }
    fn delete(&self, keys: &[String]) -> io::Result<()> {
        self.run(Call::Delete, || self.inner.delete(keys))
    }
}
