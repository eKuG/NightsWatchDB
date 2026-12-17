//! A wrapper that counts what is asked of a [`Remote`].

use std::fmt;
use std::io;
use std::ops::{Range, Sub};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;

use crate::{Created, Listed, Remote};

/// Calls and bytes seen by a [`Counted`] so far. Subtract an earlier
/// snapshot to get what one step of a test or a benchmark cost.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    /// `put_file` calls.
    pub puts: u64,
    /// `put_if_absent` calls.
    pub conditional_puts: u64,
    /// `get` calls.
    pub gets: u64,
    /// `get_range` calls.
    pub range_gets: u64,
    /// `get_ranges` calls (each is one request, whatever the ranges).
    pub multi_gets: u64,
    /// Ranges asked for by all `get_ranges` calls.
    pub ranges: u64,
    /// `list` calls.
    pub lists: u64,
    /// `delete` calls.
    pub deletes: u64,
    /// Bytes handed to the store, counted when a call is made (a failed
    /// call counts).
    pub bytes_up: u64,
    /// Bytes the store returned.
    pub bytes_down: u64,
}

impl Counts {
    /// Every call that reads: gets, ranged gets, `get_ranges` calls, lists.
    pub fn reads(&self) -> u64 {
        self.gets + self.range_gets + self.multi_gets + self.lists
    }

    /// Every call.
    pub fn requests(&self) -> u64 {
        self.reads() + self.puts + self.conditional_puts + self.deletes
    }
}

impl Sub for Counts {
    type Output = Counts;

    /// Field by field; a field that would go below zero is zero.
    fn sub(self, o: Counts) -> Counts {
        Counts {
            puts: self.puts.saturating_sub(o.puts),
            conditional_puts: self.conditional_puts.saturating_sub(o.conditional_puts),
            gets: self.gets.saturating_sub(o.gets),
            range_gets: self.range_gets.saturating_sub(o.range_gets),
            multi_gets: self.multi_gets.saturating_sub(o.multi_gets),
            ranges: self.ranges.saturating_sub(o.ranges),
            lists: self.lists.saturating_sub(o.lists),
            deletes: self.deletes.saturating_sub(o.deletes),
            bytes_up: self.bytes_up.saturating_sub(o.bytes_up),
            bytes_down: self.bytes_down.saturating_sub(o.bytes_down),
        }
    }
}

impl fmt::Display for Counts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "put {} cput {} get {} range {} ranges {} ({} ranges) list {} delete {} up {} B down {} B",
            self.puts,
            self.conditional_puts,
            self.gets,
            self.range_gets,
            self.multi_gets,
            self.ranges,
            self.lists,
            self.deletes,
            self.bytes_up,
            self.bytes_down
        )
    }
}

#[derive(Default)]
struct Atomics {
    puts: AtomicU64,
    conditional_puts: AtomicU64,
    gets: AtomicU64,
    range_gets: AtomicU64,
    multi_gets: AtomicU64,
    ranges: AtomicU64,
    lists: AtomicU64,
    deletes: AtomicU64,
    bytes_up: AtomicU64,
    bytes_down: AtomicU64,
}

fn add(counter: &AtomicU64, n: u64) {
    counter.fetch_add(n, Ordering::Relaxed);
}

/// Wraps a [`Remote`] and counts every call and the bytes moved.
pub struct Counted {
    inner: Arc<dyn Remote>,
    n: Atomics,
}

impl Counted {
    /// Wraps `inner`.
    pub fn new(inner: Arc<dyn Remote>) -> Self {
        Self {
            inner,
            n: Atomics::default(),
        }
    }

    /// What has been counted since the wrapper was made.
    pub fn snapshot(&self) -> Counts {
        let n = &self.n;
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        Counts {
            puts: get(&n.puts),
            conditional_puts: get(&n.conditional_puts),
            gets: get(&n.gets),
            range_gets: get(&n.range_gets),
            multi_gets: get(&n.multi_gets),
            ranges: get(&n.ranges),
            lists: get(&n.lists),
            deletes: get(&n.deletes),
            bytes_up: get(&n.bytes_up),
            bytes_down: get(&n.bytes_down),
        }
    }
}

impl Remote for Counted {
    fn put_file(&self, key: &str, file: &Path) -> io::Result<()> {
        add(&self.n.puts, 1);
        add(
            &self.n.bytes_up,
            std::fs::metadata(file).map_or(0, |m| m.len()),
        );
        self.inner.put_file(key, file)
    }

    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> io::Result<Created> {
        add(&self.n.conditional_puts, 1);
        add(&self.n.bytes_up, bytes.len() as u64);
        self.inner.put_if_absent(key, bytes)
    }

    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        add(&self.n.gets, 1);
        let got = self.inner.get(key)?;
        add(
            &self.n.bytes_down,
            got.as_ref().map_or(0, |b| b.len() as u64),
        );
        Ok(got)
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> io::Result<Bytes> {
        add(&self.n.range_gets, 1);
        let got = self.inner.get_range(key, range)?;
        add(&self.n.bytes_down, got.len() as u64);
        Ok(got)
    }

    fn get_ranges(&self, key: &str, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
        add(&self.n.multi_gets, 1);
        add(&self.n.ranges, ranges.len() as u64);
        let got = self.inner.get_ranges(key, ranges)?;
        add(
            &self.n.bytes_down,
            got.iter().map(|b| b.len() as u64).sum::<u64>(),
        );
        Ok(got)
    }

    fn list(&self, prefix: &str) -> io::Result<Vec<Listed>> {
        add(&self.n.lists, 1);
        self.inner.list(prefix)
    }

    fn delete(&self, keys: &[String]) -> io::Result<()> {
        add(&self.n.deletes, 1);
        self.inner.delete(keys)
    }
}
