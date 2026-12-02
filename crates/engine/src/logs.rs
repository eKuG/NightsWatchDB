//! Reads of the log table over the buffered log rows of a snapshot.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use arrow_array::RecordBatch;
use nwdb_core::{Error, LogBatchBuilder, LogColumns, Result, TraceId};
use nwdb_textindex::Query;

use crate::engine::oldest_log_record;
use crate::query::Snapshot;

/// The most records one [`Snapshot::list_logs`] call may be asked for.
pub const MAX_LOG_LIMIT: usize = 1000;

/// The place of a log record in the total order: its filing time, then the
/// log record it arrived in, then its index in that record. Unique, and the
/// same after a restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogKey {
    /// The `time_ns` column.
    pub time_ns: i64,
    /// The `arrival` column.
    pub arrival: u64,
    /// The `seq` column.
    pub seq: u32,
}

/// Parameters of [`Snapshot::list_logs`].
#[derive(Clone, Debug, PartialEq)]
pub struct LogQuery {
    /// Inclusive lower bound of `time_ns`.
    pub from_ns: i64,
    /// Exclusive upper bound of `time_ns`.
    pub to_ns: i64,
    /// Keep only records whose `service_name` equals this.
    pub service: Option<String>,
    /// Keep only records with a `severity_number` of at least this (records
    /// without one, number 0, are excluded).
    pub severity_min: Option<i32>,
    /// Keep only records with this trace id.
    pub trace_id: Option<TraceId>,
    /// Keep only records whose text matches. The buffer is not searched,
    /// only flushed parts are.
    pub text: Option<Query>,
    /// Keep only records whose key is below this one: the `next` of the
    /// previous page.
    pub before: Option<LogKey>,
    /// Return at most this many records, 1 to [`MAX_LOG_LIMIT`].
    pub limit: usize,
    /// Stop the page before a record that would take the values of its
    /// records past this many bytes, but never return fewer than one record.
    pub max_bytes: u64,
}

/// One page of [`Snapshot::list_logs`].
#[derive(Clone, Debug)]
pub struct LogPage {
    /// The records, newest first (descending [`LogKey`]), in batches of the
    /// log table.
    pub batches: Vec<RecordBatch>,
    /// The key of the last record returned, if records below it may match.
    /// Pass it as `before` to get the next page.
    pub next: Option<LogKey>,
    /// With `text` set: every log record up to this position that is in a
    /// part was searched. `None` without `text`.
    pub searched_through_lsn: Option<u64>,
}

/// The bytes of the variable-length values of one row.
fn value_bytes(c: &LogColumns<'_>, row: usize) -> u64 {
    let r = c.record(row);
    let o = c.origin(row);
    let strings = [
        r.severity_text,
        r.event_name,
        o.service_name,
        o.resource_schema_url,
        o.scope_name,
        o.scope_version,
        o.scope_schema_url,
    ]
    .map(|s| s.map_or(0, str::len));
    let blobs = [r.body, o.resource, o.scope].map(|b| b.map_or(0, <[u8]>::len));
    (strings.iter().sum::<usize>() + blobs.iter().sum::<usize>() + r.attrs.len()) as u64
}

impl Snapshot {
    /// One page of log records, newest first.
    ///
    /// The records are those of the buffers (the one being flushed and the
    /// active one), visible from the moment their request was acknowledged,
    /// whose `time_ns` is in `[from_ns, to_ns)`, whose key is below `before`
    /// if given, and that pass every filter given: `service` (exact),
    /// `severity_min`, `trace_id` (exact). They come in descending
    /// [`LogKey`] order. Paging with the `next` of each page as the `before`
    /// of the next returns every matching record once.
    ///
    /// The page holds at most `limit` records and stops before the record
    /// that would take the values (body, attributes, texts and origin, as
    /// stored) of its records past `max_bytes`, but holds one record at
    /// least. `next` is the key of the last record when more records match
    /// below it.
    ///
    /// With `text` set the buffer is not searched, as for
    /// [`search`](Self::search): only flushed parts are, and no log part
    /// exists yet, so the page is empty and `searched_through_lsn` says how
    /// far the log was searched.
    ///
    /// Memory: the keys of the `limit` best candidates and the page. No
    /// value is read for a record that is not returned.
    ///
    /// [`Error::InvalidArgument`] if `limit` is not in `1..=1000`.
    pub fn list_logs(&self, query: &LogQuery) -> Result<LogPage> {
        if !(1..=MAX_LOG_LIMIT).contains(&query.limit) {
            return Err(Error::invalid_argument(format!(
                "limit must be 1 to {MAX_LOG_LIMIT}, got {}",
                query.limit
            )));
        }
        let empty = |searched_through_lsn| LogPage {
            batches: Vec::new(),
            next: None,
            searched_through_lsn,
        };
        if query.text.is_some() {
            // The newest records are in the buffer, which is not searched: the
            // log is searched up to the record before the oldest buffered one.
            let oldest = self
                .vis
                .log_frozen
                .as_ref()
                .and_then(oldest_log_record)
                .or_else(|| oldest_log_record(&self.vis.log_active));
            let through = oldest.map_or(self.flushed_lsn, |o| self.flushed_lsn.min(o - 1));
            return Ok(empty(Some(through)));
        }
        if query.to_ns <= query.from_ns {
            return Ok(empty(None));
        }

        let batches: Vec<&RecordBatch> = self
            .vis
            .log_frozen
            .iter()
            .flat_map(|f| f.iter())
            .chain(self.vis.log_active.iter())
            .map(|b| b.as_ref())
            .collect();
        let columns = batches
            .iter()
            .map(|b| LogColumns::try_new(b))
            .collect::<Result<Vec<_>>>()?;

        // The `limit` greatest keys of the matching rows, the least on top.
        let mut best: BinaryHeap<Reverse<(LogKey, usize, usize)>> = BinaryHeap::new();
        let mut matched = 0usize;
        for (b, c) in columns.iter().enumerate() {
            for row in 0..c.len() {
                let r = c.record(row);
                let key = LogKey {
                    time_ns: r.time_ns,
                    arrival: r.arrival,
                    seq: r.seq,
                };
                let keep = (query.from_ns..query.to_ns).contains(&key.time_ns)
                    && query.before.is_none_or(|before| key < before)
                    && query
                        .severity_min
                        .is_none_or(|n| r.severity_number != 0 && r.severity_number >= n)
                    && query.trace_id.is_none_or(|t| r.trace_id == Some(t))
                    && query
                        .service
                        .as_deref()
                        .is_none_or(|s| c.origin(row).service_name == Some(s));
                if !keep {
                    continue;
                }
                matched += 1;
                best.push(Reverse((key, b, row)));
                if best.len() > query.limit {
                    best.pop();
                }
            }
        }
        let mut winners: Vec<(LogKey, usize, usize)> =
            best.into_iter().map(|Reverse(w)| w).collect();
        winners.sort_unstable_by(|a, b| b.cmp(a));

        // Cut where the values would pass the byte bound, keeping one record.
        let mut taken = 0;
        let mut bytes = 0u64;
        for &(_, b, row) in &winners {
            let size = value_bytes(&columns[b], row);
            if taken > 0 && bytes.saturating_add(size) > query.max_bytes {
                break;
            }
            bytes = bytes.saturating_add(size);
            taken += 1;
        }
        let more = taken < winners.len() || matched > winners.len();
        winners.truncate(taken);
        let next = more.then(|| winners[taken - 1].0);

        let mut out = Vec::new();
        let mut builder = LogBatchBuilder::new(self.limits);
        for &(_, b, row) in &winners {
            builder.append(&columns[b].record(row), &columns[b].origin(row));
            if builder.is_full() {
                out.push(builder.finish());
            }
        }
        if !builder.is_empty() {
            out.push(builder.finish());
        }
        Ok(LogPage {
            batches: out,
            next,
            searched_through_lsn: None,
        })
    }
}
