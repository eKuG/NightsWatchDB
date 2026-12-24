//! The interface a table implements to be read by SQL. No type of the SQL library appears here.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::RecordBatch;
use arrow_schema::{SchemaRef, TimeUnit};

use crate::SqlError;

/// What one statement reads from.
pub trait Source: Send + Sync + 'static {
    /// The tables of one statement. Called once per statement, so every table of the statement sees one
    /// consistent state (take the snapshot here). Keep it quick: it runs on the statement's path.
    fn statement(&self) -> Result<Vec<Arc<dyn Table>>, SqlError>;
}

/// One table, in schema `public`.
pub trait Table: Send + Sync + 'static {
    /// The table name: lower case, unique within the statement.
    fn name(&self) -> &str;

    /// The schema SQL sees: unique column names, plain Arrow types (no dictionaries, no unsigned
    /// integers), timestamp columns in UTC.
    fn schema(&self) -> SchemaRef;

    /// Which columns the scan hints may refer to.
    fn hints(&self) -> TableHints;

    /// Read the table. Blocking: it runs on a thread of its own, and the iterator is pulled from there.
    /// The rows may be a superset of what the hints ask for; the SQL engine filters again. The batches
    /// have exactly the requested columns, in the requested order. Stop early once `request.stop` is set.
    fn scan(&self, request: ScanRequest) -> Result<ScanIter, SqlError>;

    /// The most rows a batch may hold in a statement that reads `columns` (indexes into the schema), or
    /// `None` for the usual size. A table asks for it when a column can repeat a long value at many rows:
    /// filters, `unnest` and functions work on whole batches, whatever the scan handed over.
    fn batch_rows(&self, _columns: &[usize]) -> Option<usize> {
        None
    }
}

/// The batches of one scan.
pub type ScanIter = Box<dyn Iterator<Item = Result<RecordBatch, SqlError>> + Send>;

/// A column that carries the table's time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeColumn {
    /// Index in the table schema.
    pub column: usize,
    /// The unit of an integer column (a timestamp column carries its own unit).
    pub unit: TimeUnit,
}

/// Which columns a scan may be told about.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableHints {
    /// Columns that all carry the same instant of a row (an integer column and a timestamp column of it).
    /// A comparison of any of them with a constant becomes `ScanRequest::time`.
    pub time: Vec<TimeColumn>,
    /// Text columns for which `column = 'constant'` becomes an entry of `ScanRequest::equals`.
    pub keys: Vec<usize>,
}

/// What one scan is asked for.
#[derive(Debug, Clone)]
pub struct ScanRequest {
    /// Indexes into the table schema, in the order the batches must have them. May be empty (only the
    /// number of rows is needed).
    pub columns: Vec<usize>,
    /// Inclusive range of nanoseconds since the epoch: a hint, rows outside it may be returned.
    pub time: Option<(i64, i64)>,
    /// `(column, value)` pairs, all of which hold for the rows wanted: a hint.
    pub equals: Vec<(usize, String)>,
    /// Set when nobody reads the scan any more (dropped, cancelled, deadline): stop and return.
    pub stop: Arc<AtomicBool>,
    /// How many bytes of state the scan may hold; over it is an error of class `ResourceLimit`.
    pub state_bytes: usize,
}
