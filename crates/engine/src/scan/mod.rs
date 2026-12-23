//! Scans: every visible row of one kind in a time range, some columns, as
//! Arrow batches. This file holds what every kind shares; each kind has a
//! file of its own.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use nwdb_core::{Error, Result};

mod annotations;
mod logs;
mod metrics;
mod profiles;
mod spans;
mod traces;

pub use profiles::{ProfileScan, ProfileScanReads, profile_scan_empty};
#[cfg(test)]
pub(crate) use spans::SpanScanStats;

/// Limits of one scan.
#[derive(Clone, Debug)]
pub struct ScanLimits {
    /// Set by the caller to end the scan: the iterator returns
    /// [`Error::Unavailable`] at its next check, once, and then ends. That is
    /// the error a stopped merge returns, and no other error of a scan is
    /// `Unavailable`, so the caller can tell a stop from a failure.
    pub stop: Arc<AtomicBool>,
    /// Most bytes of state the scan may hold besides the batch it is
    /// producing; over it is [`Error::InvalidArgument`], never growth.
    pub state_bytes: usize,
}

impl ScanLimits {
    /// Fails if the caller asked the scan to stop.
    pub(crate) fn check_stop(&self) -> Result<()> {
        if self.stop.load(Ordering::SeqCst) {
            return Err(Error::unavailable("the scan was stopped"));
        }
        Ok(())
    }

    /// Fails if `bytes` of state are more than the scan may hold.
    pub(crate) fn check_state(&self, bytes: usize) -> Result<()> {
        if bytes > self.state_bytes {
            return Err(Error::invalid_argument(format!(
                "the scan needs {bytes} bytes of state, over its limit of {}",
                self.state_bytes
            )));
        }
        Ok(())
    }
}

/// The position in a table of each of `names`, by `index_of`. An unknown or
/// repeated name is [`Error::InvalidArgument`]; an empty list is allowed.
pub(crate) fn column_positions(
    names: &[&str],
    index_of: impl Fn(&str) -> Option<usize>,
) -> Result<Vec<usize>> {
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        let at = index_of(name)
            .ok_or_else(|| Error::invalid_argument(format!("unknown column `{name}`")))?;
        if out.contains(&at) {
            return Err(Error::invalid_argument(format!(
                "column `{name}` is named twice"
            )));
        }
        out.push(at);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions_refuse_unknown_and_repeated_names() {
        let at = |n: &str| ["a", "b", "c"].iter().position(|x| *x == n);
        assert_eq!(column_positions(&["c", "a"], at).unwrap(), [2, 0]);
        assert!(column_positions(&[], at).unwrap().is_empty());
        assert!(matches!(
            column_positions(&["a", "z"], at),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            column_positions(&["a", "b", "a"], at),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn a_stopped_scan_is_unavailable_and_state_over_the_limit_is_not() {
        let l = ScanLimits {
            stop: Arc::new(AtomicBool::new(false)),
            state_bytes: 10,
        };
        l.check_stop().unwrap();
        l.check_state(10).unwrap();
        assert!(matches!(l.check_state(11), Err(Error::InvalidArgument(_))));
        l.stop.store(true, Ordering::SeqCst);
        assert!(matches!(l.check_stop(), Err(Error::Unavailable(_))));
    }
}
