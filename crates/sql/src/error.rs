//! The error type of the SQL core and the mapping from the SQL library's errors.

use std::fmt;

use datafusion::arrow::error::ArrowError;
use datafusion::common::SchemaError;
use datafusion::error::DataFusionError;
use datafusion::sql::sqlparser::parser::ParserError;

/// What kind of failure an error is; the caller maps it to its own codes (a SQLSTATE for the wire).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    /// The text is not valid SQL, or the statement is invalid for another reason (types, arguments).
    Syntax,
    /// A table or table function does not exist.
    UndefinedTable,
    /// A column does not exist.
    UndefinedColumn,
    /// A function does not exist.
    UndefinedFunction,
    /// Valid SQL that this engine does not do.
    FeatureNotSupported,
    /// The statement would change something or reach outside the tables: refused.
    ReadOnly,
    /// A limit was hit: memory, scan state, or too many concurrent statements.
    ResourceLimit,
    /// The statement is nested too deeply or has too many parts or parameters to be processed safely.
    TooComplex,
    /// The statement ran past its deadline.
    Deadline,
    /// The caller cancelled the statement.
    Cancelled,
    /// A value could not be computed: division by zero, a cast that fails, a value out of range, an
    /// argument a function cannot take. An error of this statement with these data, not of the server.
    DataException,
    /// A time outside the range this engine holds (nanoseconds, 1677-09-21 to 2262-04-11), in a cast or a
    /// literal.
    DatetimeOverflow,
    /// A bug, a failure of the storage, or a failure of the SQL library that is none of the classes above.
    Internal,
}

/// An error with a class and a message.
#[derive(Debug, Clone)]
pub struct SqlError {
    class: ErrorClass,
    message: String,
}

impl SqlError {
    /// An error of `class`.
    pub fn new(class: ErrorClass, message: impl Into<String>) -> Self {
        Self {
            class,
            message: message.into(),
        }
    }

    /// The class of the failure.
    pub fn class(&self) -> ErrorClass {
        self.class
    }

    /// The message; the first line is the summary, later lines are detail for a log.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SqlError {}

impl From<DataFusionError> for SqlError {
    fn from(e: DataFusionError) -> Self {
        // A table's own error travels through the library boxed: give it back unchanged.
        if let Some(own) = find_own(&e) {
            return own.clone();
        }
        SqlError::new(classify(&e), message(&e))
    }
}

/// The text a client sees. The library prints a parser error in its debug form
/// (`ParserError("Expected: ...")`) and a spent memory pool as a list of consumers; both become sentences.
fn message(e: &DataFusionError) -> String {
    if pool_exhausted(e) {
        let m = e.to_string();
        let what = if m.contains("Sort") {
            "a sort"
        } else if m.contains("Join") {
            "a join"
        } else if m.contains("Agg") || m.contains("Group") {
            "an aggregate"
        } else {
            "this statement"
        };
        // Only some of the library's messages name the size of the pool.
        let limit = m
            .split_once("pool_size: ")
            .and_then(|(_, rest)| rest.split_once(')'))
            .map_or(String::new(), |(size, _)| format!(" of {size}"));
        return format!(
            "the statement needed more memory for {what} than its memory limit{limit} allows: \
             add a LIMIT or a WHERE, or select fewer columns"
        );
    }
    if time_overflow(e) {
        return "the time is out of range: times here are nanoseconds from 1677-09-21 to 2262-04-11".into();
    }
    match e {
        // The library names the optimizer rule that was running when a constant failed to fold; the
        // client needs the cause.
        DataFusionError::Context(c, inner) if c.starts_with("Optimizer rule '") => message(inner),
        DataFusionError::SQL(inner, _) => match inner.as_ref() {
            ParserError::ParserError(m) | ParserError::TokenizerError(m) => {
                format!("syntax error: {}", lower_position(m))
            }
            ParserError::RecursionLimitExceeded => "statement is nested too deeply".into(),
        },
        DataFusionError::Diagnostic(_, inner) => message(inner),
        DataFusionError::Shared(inner) => message(inner),
        _ => e.to_string(),
    }
}

/// Whether the library's memory pool refused an allocation, however deep it wrapped the error.
fn pool_exhausted(e: &DataFusionError) -> bool {
    match e {
        DataFusionError::ResourcesExhausted(_) => true,
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
            pool_exhausted(inner)
        }
        DataFusionError::Shared(inner) => pool_exhausted(inner),
        _ => false,
    }
}

/// Whether a cast of a timestamp text overflowed the nanosecond range, however deep the library wrapped
/// it. The library has no typed variant for it: it is an Arrow cast error with a fixed message shape
/// (`Overflow converting <time> to Nanosecond. ...`), so this is the narrowest fragment that names it.
fn time_overflow(e: &DataFusionError) -> bool {
    match e {
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
            time_overflow(inner)
        }
        DataFusionError::Shared(inner) => time_overflow(inner),
        DataFusionError::ArrowError(inner, _) => matches!(
            inner.as_ref(),
            ArrowError::CastError(m) if m.starts_with("Overflow converting ") && m.contains(" to Nanosecond")
        ),
        _ => false,
    }
}

/// `Expected: x, found: y at Line: 1, Column: 2` as `expected x, found: y at line 1, column 2`.
fn lower_position(m: &str) -> String {
    let m = match m.strip_prefix("Expected: ") {
        Some(rest) => format!("expected {rest}"),
        None => m.to_string(),
    };
    match m.rsplit_once(" at Line: ") {
        Some((head, pos)) => format!("{head} at line {}", pos.replace("Column: ", "column ")),
        None => m,
    }
}

/// Our own error inside an `External` wrapper, however deep the library nested it.
fn find_own(e: &DataFusionError) -> Option<&SqlError> {
    match e {
        DataFusionError::External(inner) => inner.downcast_ref::<SqlError>(),
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
            find_own(inner)
        }
        DataFusionError::Shared(inner) => find_own(inner),
        DataFusionError::ArrowError(inner, _) => match inner.as_ref() {
            ArrowError::ExternalError(x) => x
                .downcast_ref::<DataFusionError>()
                .and_then(find_own)
                .or_else(|| x.downcast_ref::<SqlError>()),
            _ => None,
        },
        _ => None,
    }
}

fn classify(e: &DataFusionError) -> ErrorClass {
    use ErrorClass::*;
    match e {
        DataFusionError::SQL(inner, _) => match inner.as_ref() {
            ParserError::RecursionLimitExceeded => TooComplex,
            _ => Syntax,
        },
        DataFusionError::NotImplemented(_) => FeatureNotSupported,
        DataFusionError::ResourcesExhausted(_) => ResourceLimit,
        DataFusionError::Execution(_) => DataException,
        DataFusionError::SchemaError(inner, _) => match inner.as_ref() {
            SchemaError::FieldNotFound { .. } => UndefinedColumn,
            _ => Syntax,
        },
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
            classify(inner)
        }
        DataFusionError::Shared(inner) => classify(inner),
        DataFusionError::Collection(all) => all.first().map_or(Internal, classify),
        _ if time_overflow(e) => DatetimeOverflow,
        DataFusionError::ArrowError(inner, _) => match inner.as_ref() {
            ArrowError::ExternalError(x) => x
                .downcast_ref::<DataFusionError>()
                .map_or(Internal, classify),
            ArrowError::DivideByZero
            | ArrowError::CastError(_)
            | ArrowError::ComputeError(_)
            | ArrowError::ArithmeticOverflow(_)
            | ArrowError::ParseError(_)
            | ArrowError::InvalidArgumentError(_)
            | ArrowError::OffsetOverflowError(_) => DataException,
            _ => Internal,
        },
        // The library has no typed variant for a missing table or function: it is a planning error with
        // a fixed message shape, so these two are the only places a message is looked at.
        DataFusionError::Plan(m) => {
            if (m.starts_with("table '") && m.contains("' not found"))
                || m.starts_with("table function '")
            {
                UndefinedTable
            } else if m.starts_with("Invalid function 'array'") {
                // `ARRAY(subquery)`, which the library does not plan over tables.
                FeatureNotSupported
            } else if m.starts_with("Invalid function '") {
                UndefinedFunction
            } else {
                Syntax
            }
        }
        _ => Internal,
    }
}
