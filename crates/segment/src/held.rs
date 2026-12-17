//! Opening a part's file once when a reader needs to look at it twice.

use nwdb_core::{Error, PartFiles, ReadAt, Result, lock};
use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

/// Files of a part that were opened to check their length and are handed out
/// again, once each, by the next `open` of the same name. A source that goes
/// to a bucket for every open would otherwise be asked twice per file.
pub(crate) struct Held<'a> {
    inner: &'a dyn PartFiles,
    held: Mutex<HashMap<String, Arc<dyn ReadAt>>>,
}

impl<'a> Held<'a> {
    pub(crate) fn new(inner: &'a dyn PartFiles) -> Self {
        Self {
            inner,
            held: Mutex::new(HashMap::new()),
        }
    }

    /// Opens `name`, keeps it for the next `open` of the name and returns its
    /// length. A missing file is [`Error::Corrupt`].
    pub(crate) fn open_and_size(&self, name: &str) -> Result<u64> {
        let file = self
            .inner
            .open(name)
            .map_err(|e| Error::part_file_open(name, e))?;
        let len = file.size()?;
        lock(&self.held).insert(name.to_string(), file);
        Ok(len)
    }
}

impl PartFiles for Held<'_> {
    fn open(&self, name: &str) -> io::Result<Arc<dyn ReadAt>> {
        if let Some(file) = lock(&self.held).remove(name) {
            return Ok(file);
        }
        self.inner.open(name)
    }

    fn location(&self) -> PathBuf {
        self.inner.location()
    }
}
