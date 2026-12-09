//! The error type of the crate.

use std::fmt;

/// Why a call failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// The bytes are not valid OTAP. Permanent: sending them again fails again.
    Invalid,
    /// A limit in [`crate::Limits`] was passed.
    TooLarge,
    /// The signal is not built yet.
    Unsupported,
}

/// A failed call: a kind and a message for a log line.
#[derive(Clone, Debug)]
pub struct Error {
    kind: ErrorKind,
    message: String,
}

impl Error {
    /// What kind of failure this is.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// A human-readable description.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self.kind {
            ErrorKind::Invalid => "invalid OTAP",
            ErrorKind::TooLarge => "limit passed",
            ErrorKind::Unsupported => "unsupported",
        };
        write!(f, "{kind}: {}", self.message)
    }
}

impl std::error::Error for Error {}

pub(crate) fn invalid(message: impl Into<String>) -> Error {
    Error {
        kind: ErrorKind::Invalid,
        message: message.into(),
    }
}

pub(crate) fn too_large(message: impl Into<String>) -> Error {
    Error {
        kind: ErrorKind::TooLarge,
        message: message.into(),
    }
}

pub(crate) fn unsupported(message: impl Into<String>) -> Error {
    Error {
        kind: ErrorKind::Unsupported,
        message: message.into(),
    }
}

/// Maps an Arrow failure on bytes from the network: always [`ErrorKind::Invalid`].
pub(crate) fn arrow(what: &str, e: arrow_schema::ArrowError) -> Error {
    invalid(format!("{what}: {e}"))
}
