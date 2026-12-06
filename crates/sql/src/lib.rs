//! SQL over the stored data: a read-only SQL core on DataFusion, and a PostgreSQL wire front end.
//!
//! The core reads tables through [`Source`] and [`Table`], which name no type of the SQL library, and runs
//! statements through [`Sql`]. See the README of this crate.

mod bounded;
mod canned;
mod catalog;
mod engine;
mod error;
mod functions;
mod hints;
mod rewrite;
mod scan;
mod statement;
mod table;
mod tables;
mod threads;
pub mod wire;

pub use bounded::{bounded_functions, expression_planners, registered_functions};
pub use engine::{Cancel, Limits, Prepared, RowStream, STATEMENT_WAIT, Sql};
pub use error::{ErrorClass, SqlError};
pub use functions::SERVER_VERSION;
pub use statement::StatementKind;
pub use table::{ScanIter, ScanRequest, Source, Table, TableHints, TimeColumn};
pub use tables::{EngineSource, ReadCounts, ReadStats};
