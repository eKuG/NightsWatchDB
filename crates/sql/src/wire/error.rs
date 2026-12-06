//! Errors as the client sees them: a SQLSTATE and a message that names no host path.

use crate::{ErrorClass, SqlError};

use super::types::CellError;

/// What an `ErrorResponse` carries.
#[derive(Debug, Clone)]
pub(super) struct WireErr {
    pub code: &'static str,
    pub message: String,
}

impl WireErr {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn cancelled() -> Self {
        Self::new("57014", "canceling statement due to user request")
    }
}

impl From<CellError> for WireErr {
    fn from(e: CellError) -> Self {
        WireErr::new(e.code, e.message)
    }
}

/// The SQLSTATE of an error class. A resource limit is 53200 (out of memory) unless it is the cap on
/// concurrent statements, which is 53400.
pub(super) fn from_sql(e: SqlError) -> WireErr {
    let (code, message) = match e.class() {
        ErrorClass::Syntax => ("42601", e.message()),
        ErrorClass::UndefinedTable => ("42P01", e.message()),
        ErrorClass::UndefinedColumn => ("42703", e.message()),
        ErrorClass::UndefinedFunction => ("42883", e.message()),
        ErrorClass::FeatureNotSupported => ("0A000", e.message()),
        ErrorClass::ReadOnly => ("25006", e.message()),
        ErrorClass::DataException => ("22000", e.message()),
        ErrorClass::DatetimeOverflow => ("22008", e.message()),
        ErrorClass::ResourceLimit if e.message().starts_with("too many statements") => {
            ("53400", e.message())
        }
        ErrorClass::ResourceLimit => ("53200", e.message()),
        ErrorClass::TooComplex => ("54001", e.message()),
        ErrorClass::Deadline => {
            return WireErr::new("57014", "canceling statement due to statement timeout");
        }
        ErrorClass::Cancelled => return WireErr::cancelled(),
        ErrorClass::Internal => ("XX000", e.message()),
    };
    WireErr::new(code, scrub(message))
}

/// The summary line of a message with everything that looks like a file path replaced: a word that
/// holds a `/` or a `\`. It is what keeps host paths out of what a client reads.
pub(super) fn scrub(message: &str) -> String {
    let first = message.lines().next().unwrap_or("");
    let mut out = String::with_capacity(first.len());
    let mut word = String::new();
    let flush = |word: &mut String, out: &mut String| {
        if word.chars().count() > 1 && (word.contains('/') || word.contains('\\')) {
            out.push_str("<path>");
        } else {
            out.push_str(word);
        }
        word.clear();
    };
    for c in first.chars() {
        if c.is_whitespace() || "'\"(),;=[]{}".contains(c) {
            flush(&mut word, &mut out);
            out.push(c);
        } else if c != '\0' {
            word.push(c);
        }
    }
    flush(&mut word, &mut out);
    out.chars().take(2000).collect()
}
