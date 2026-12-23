use crate::SpanRecord;
use arrow_array::builder::{Int32Builder, LargeBinaryBuilder, StringBuilder};
use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, DictionaryArray};
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// How many origin columns the span table has.
pub(crate) const ORIGIN_COLUMNS: usize = 7;

/// Positions of the origin columns in [`Origin`] order. The first three come
/// from a `ResourceSpans`, the last four from a `ScopeSpans`.
pub(crate) mod slot {
    pub const RESOURCE: usize = 0;
    pub const SERVICE_NAME: usize = 1;
    pub const RESOURCE_SCHEMA_URL: usize = 2;
    pub const SCOPE: usize = 3;
    pub const SCOPE_NAME: usize = 4;
    pub const SCOPE_VERSION: usize = 5;
    pub const SCOPE_SCHEMA_URL: usize = 6;
    /// Slots from here on belong to the scope level.
    pub const FIRST_SCOPE_LEVEL: usize = SCOPE;
}

/// The seven values a span inherits from the `ResourceSpans` and `ScopeSpans`
/// that hold it: the columns `resource`, `service_name`,
/// `resource_schema_url`, `scope`, `scope_name`, `scope_version` and
/// `scope_schema_url`. Every field may be absent.
///
/// The two levels may be interned separately, by filling only one level, and
/// the keys joined with [`OriginKeys::combine`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Origin<'a> {
    /// `resource` column: serialized OTLP `Resource`, as received.
    pub resource: Option<&'a [u8]>,
    /// `service_name` column.
    pub service_name: Option<&'a str>,
    /// `resource_schema_url` column.
    pub resource_schema_url: Option<&'a str>,
    /// `scope` column: serialized OTLP `InstrumentationScope`, as received.
    pub scope: Option<&'a [u8]>,
    /// `scope_name` column.
    pub scope_name: Option<&'a str>,
    /// `scope_version` column.
    pub scope_version: Option<&'a str>,
    /// `scope_schema_url` column.
    pub scope_schema_url: Option<&'a str>,
}

impl<'a> Origin<'a> {
    /// The origin fields of a record.
    pub fn of(r: &SpanRecord<'a>) -> Self {
        Self {
            resource: r.resource,
            service_name: r.service_name,
            resource_schema_url: r.resource_schema_url,
            scope: r.scope,
            scope_name: r.scope_name,
            scope_version: r.scope_version,
            scope_schema_url: r.scope_schema_url,
        }
    }
}

/// The dictionary keys of one [`Origin`] in the batch being built, from
/// [`SpanBatchBuilder::intern_origin`](crate::SpanBatchBuilder::intern_origin) or
/// [`LogBatchBuilder::intern_origin`](crate::LogBatchBuilder::intern_origin).
///
/// Keys are valid until the builder's next `finish`. Using them afterwards,
/// or with another builder, panics instead of writing wrong data: each key set
/// carries the number of the batch it was made for, and batch numbers are
/// never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OriginKeys {
    pub(crate) batch: u64,
    pub(crate) keys: [Option<u32>; ORIGIN_COLUMNS],
}

impl OriginKeys {
    /// Joins the resource-level keys of `resource_level` (resource, service
    /// name, resource schema URL) with the scope-level keys of `scope_level`
    /// (scope, scope name, scope version, scope schema URL). Both must be for
    /// the same batch of the same builder.
    ///
    /// # Panics
    ///
    /// Panics if the two key sets are for different batches.
    pub fn combine(resource_level: &OriginKeys, scope_level: &OriginKeys) -> OriginKeys {
        assert_eq!(
            resource_level.batch, scope_level.batch,
            "origin keys are for different batches"
        );
        let mut keys = resource_level.keys;
        keys[slot::FIRST_SCOPE_LEVEL..]
            .copy_from_slice(&scope_level.keys[slot::FIRST_SCOPE_LEVEL..]);
        OriginKeys {
            batch: resource_level.batch,
            keys,
        }
    }
}

/// Bytes of the key every row stores for each origin column.
pub(crate) const KEY_BYTES: usize = std::mem::size_of::<i32>();

/// Numbers the batches of all builders. A batch number is never reused, so
/// keys made for one batch cannot be mistaken for keys of another batch or
/// another builder.
static NEXT_BATCH: AtomicU64 = AtomicU64::new(1);

fn next_batch() -> u64 {
    NEXT_BATCH.fetch_add(1, Ordering::Relaxed)
}

/// The distinct values of one origin column in the batch being built, each
/// stored once. Values are found by hashing their content, which is done once
/// per [`OriginBuilder::intern`] call and not per row.
#[derive(Default)]
pub(crate) struct Interner {
    /// All values, back to back.
    pub(crate) data: Vec<u8>,
    /// End of each value in `data`; the key of a value is its position.
    pub(crate) ends: Vec<usize>,
    /// Content hash to the newest key with that hash.
    newest: HashMap<u64, u32>,
    /// For each key, the previous key with the same hash.
    older: Vec<Option<u32>>,
}

impl Interner {
    fn value(&self, key: u32) -> &[u8] {
        let key = key as usize;
        let start = if key == 0 { 0 } else { self.ends[key - 1] };
        &self.data[start..self.ends[key]]
    }

    pub(crate) fn intern(&mut self, hasher: &RandomState, value: &[u8]) -> u32 {
        let hash = hasher.hash_one(value);
        let mut candidate = self.newest.get(&hash).copied();
        while let Some(key) = candidate {
            if self.value(key) == value {
                return key;
            }
            candidate = self.older[key as usize];
        }
        // Keys are 32-bit in the table's `Int32` key columns, and a key past
        // `i32::MAX` would need more than 2^31 distinct values in one batch.
        let key = i32::try_from(self.ends.len()).expect("a batch has under 2^31 distinct values");
        let key = key as u32;
        self.older.push(self.newest.insert(hash, key));
        self.data.extend_from_slice(value);
        self.ends.push(self.data.len());
        key
    }

    /// Hands out the values in key order and starts over.
    pub(crate) fn take(&mut self) -> (Vec<u8>, Vec<usize>) {
        self.newest.clear();
        self.older.clear();
        (
            std::mem::take(&mut self.data),
            std::mem::take(&mut self.ends),
        )
    }
}

/// One dictionary column: the key of every row so far, and its dictionary.
/// The origin columns are these, and so are the identity columns of the
/// metric table.
pub(crate) struct OriginColumn {
    keys: Int32Builder,
    pub(crate) dict: Interner,
}

impl OriginColumn {
    pub(crate) fn new(rows: usize) -> Self {
        Self {
            keys: Int32Builder::with_capacity(rows),
            dict: Interner::default(),
        }
    }

    fn finish_with(&mut self, values: ArrayRef) -> ArrayRef {
        let keys = self.keys.finish();
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(keys, values)
                .expect("every key was handed out by this builder's dictionary"),
        )
    }

    /// Adds a row: `value` stored once in the dictionary, or a null.
    pub(crate) fn push_value(&mut self, hasher: &RandomState, value: Option<&[u8]>) {
        let key = value.map(|v| self.dict.intern(hasher, v) as i32);
        self.keys.append_option(key);
    }

    /// Stores `value` once in the dictionary and returns its key, adding no
    /// row.
    pub(crate) fn intern(&mut self, hasher: &RandomState, value: &[u8]) -> u32 {
        self.dict.intern(hasher, value)
    }

    /// Adds a row with a key from [`intern`](Self::intern), or a null.
    pub(crate) fn push_key(&mut self, key: Option<u32>) {
        self.keys.append_option(key.map(|k| k as i32));
    }

    pub(crate) fn finish_strings(&mut self) -> ArrayRef {
        let (data, ends) = self.dict.take();
        let mut values = StringBuilder::with_capacity(ends.len(), data.len());
        let mut start = 0;
        for end in ends {
            // Each value was a `&str` when it was interned.
            values.append_value(std::str::from_utf8(&data[start..end]).expect("interned as str"));
            start = end;
        }
        self.finish_with(Arc::new(values.finish()))
    }

    pub(crate) fn finish_bytes(&mut self) -> ArrayRef {
        let (data, ends) = self.dict.take();
        let mut values = LargeBinaryBuilder::with_capacity(ends.len(), data.len());
        let mut start = 0;
        for end in ends {
            values.append_value(&data[start..end]);
            start = end;
        }
        self.finish_with(Arc::new(values.finish()))
    }
}

/// Origin columns whose dictionary holds `Utf8` values, which have 32-bit
/// offsets.
const STRING_ORIGINS: [usize; 5] = [
    slot::SERVICE_NAME,
    slot::RESOURCE_SCHEMA_URL,
    slot::SCOPE_NAME,
    slot::SCOPE_VERSION,
    slot::SCOPE_SCHEMA_URL,
];

/// The seven origin columns of a batch being built, shared by the span and
/// the log batch builders: the interner of each column, the keys every row
/// holds, and the numbering of the batch that keys are checked against.
pub(crate) struct OriginBuilder {
    /// Number of the batch being built; see [`OriginKeys`].
    batch: u64,
    hasher: RandomState,
    /// For copying rows between batches: the keys already interned for a row
    /// of a source batch, by the source's number and its dictionary keys of
    /// the row.
    pub(crate) copied: HashMap<(usize, [Option<u32>; ORIGIN_COLUMNS]), OriginKeys>,
    /// The columns, in [`slot`] order.
    pub(crate) columns: [OriginColumn; ORIGIN_COLUMNS],
}

impl OriginBuilder {
    pub(crate) fn new(rows: usize) -> Self {
        Self {
            batch: next_batch(),
            hasher: RandomState::new(),
            copied: HashMap::new(),
            columns: std::array::from_fn(|_| OriginColumn::new(rows)),
        }
    }

    /// Stores the values of `origin`, each distinct value once, and returns
    /// their keys. An absent value gets no key (a null).
    pub(crate) fn intern(&mut self, origin: &Origin<'_>) -> OriginKeys {
        let values: [Option<&[u8]>; ORIGIN_COLUMNS] = [
            origin.resource,
            origin.service_name.map(str::as_bytes),
            origin.resource_schema_url.map(str::as_bytes),
            origin.scope,
            origin.scope_name.map(str::as_bytes),
            origin.scope_version.map(str::as_bytes),
            origin.scope_schema_url.map(str::as_bytes),
        ];
        let mut keys = [None; ORIGIN_COLUMNS];
        for ((out, column), value) in keys.iter_mut().zip(&mut self.columns).zip(values) {
            *out = value.map(|v| column.dict.intern(&self.hasher, v));
        }
        OriginKeys {
            batch: self.batch,
            keys,
        }
    }

    /// The number of the batch being built.
    pub(crate) fn batch(&self) -> u64 {
        self.batch
    }

    pub(crate) fn is_current(&self, keys: &OriginKeys) -> bool {
        keys.batch == self.batch
    }

    /// Adds the keys of one row.
    ///
    /// # Panics
    ///
    /// Panics if `keys` is not current, instead of storing keys that point
    /// at the wrong values.
    pub(crate) fn push(&mut self, keys: &OriginKeys) {
        assert!(
            self.is_current(keys),
            "origin keys are from a batch that was already finished, or from another builder"
        );
        for (column, key) in self.columns.iter_mut().zip(keys.keys) {
            // The key was handed out by this batch's dictionary, so it fits.
            column.keys.append_option(key.map(|k| k as i32));
        }
    }

    /// The keys for a row copied from a source batch: interned from `origin`
    /// the first time this combination of source keys is seen, reused after.
    /// A distinct origin of a source batch is hashed once per output batch.
    pub(crate) fn keys_for<'o>(
        &mut self,
        source: usize,
        source_keys: [Option<u32>; ORIGIN_COLUMNS],
        origin: impl FnOnce() -> Origin<'o>,
    ) -> OriginKeys {
        let cache_key = (source, source_keys);
        if let Some(keys) = self.copied.get(&cache_key) {
            return *keys;
        }
        let keys = self.intern(&origin());
        self.copied.insert(cache_key, keys);
        keys
    }

    /// Bytes of the distinct values stored so far.
    pub(crate) fn dictionary_bytes(&self) -> usize {
        self.columns.iter().map(|c| c.dict.data.len()).sum()
    }

    /// Distinct values stored so far, over all columns.
    pub(crate) fn dictionary_entries(&self) -> usize {
        self.columns.iter().map(|c| c.dict.ends.len()).sum()
    }

    /// Bytes held by the fullest `Utf8` dictionary.
    pub(crate) fn longest_string_dictionary(&self) -> usize {
        STRING_ORIGINS
            .iter()
            .map(|&i| self.columns[i].dict.data.len())
            .max()
            .unwrap_or(0)
    }

    /// Hands out the seven dictionary arrays in [`slot`] order and starts a
    /// new batch: every [`OriginKeys`] made before is invalid after it.
    pub(crate) fn finish(&mut self) -> [ArrayRef; ORIGIN_COLUMNS] {
        self.batch = next_batch();
        self.copied.clear();
        let [
            resource,
            service_name,
            resource_schema_url,
            scope,
            scope_name,
            scope_version,
            scope_schema_url,
        ] = &mut self.columns;
        [
            resource.finish_bytes(),
            service_name.finish_strings(),
            resource_schema_url.finish_strings(),
            scope.finish_bytes(),
            scope_name.finish_strings(),
            scope_version.finish_strings(),
            scope_schema_url.finish_strings(),
        ]
    }
}
