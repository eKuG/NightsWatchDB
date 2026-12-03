//! The open-files limit. Every live part keeps its files open, so the soft
//! limit is raised to the hard limit at start-up.

use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

/// What macOS lets one process open whatever the hard limit says.
const MACOS_CAP: u64 = 10_240;

fn show(n: Option<u64>) -> String {
    n.map_or_else(|| "unlimited".to_string(), |n| n.to_string())
}

/// Raises the soft open-files limit to the hard limit; if the system refuses,
/// to the macOS cap; if that fails too, leaves it. Returns the line to print.
/// Never fails.
pub fn raise_open_files() -> String {
    let old = getrlimit(Resource::Nofile);
    let Some(soft) = old.current else {
        return "open files limit unlimited".to_string();
    };
    if old.maximum == Some(soft) {
        return format!("open files limit {soft} (already at the hard limit)");
    }
    let mut last = None;
    let capped = old.maximum.map_or(MACOS_CAP, |m| m.min(MACOS_CAP));
    for target in [old.maximum, Some(capped)] {
        if target.is_some_and(|t| t <= soft) {
            continue;
        }
        let new = Rlimit {
            current: target,
            maximum: old.maximum,
        };
        match setrlimit(Resource::Nofile, new) {
            Ok(()) => return format!("open files limit {soft} raised to {}", show(target)),
            Err(e) => last = Some(e),
        }
    }
    match last {
        Some(e) => format!("open files limit {soft} (could not be raised: {e})"),
        None => format!("open files limit {soft} (not raised)"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_soft_limit_goes_up_to_the_hard_limit_or_the_cap() {
        let before = getrlimit(Resource::Nofile);
        let line = raise_open_files();
        let after = getrlimit(Resource::Nofile);
        assert!(line.starts_with("open files limit "), "{line}");
        assert_eq!(after.maximum, before.maximum);
        let Some(b) = before.current else { return };
        let a = after.current.unwrap_or(u64::MAX);
        assert!(a >= b, "{line}");
        let top = before.maximum.map_or(MACOS_CAP, |m| m.min(MACOS_CAP));
        assert!(
            a == before.maximum.unwrap_or(u64::MAX) || a >= top,
            "{line}"
        );
        // A second call changes nothing.
        raise_open_files();
        assert_eq!(getrlimit(Resource::Nofile).current, after.current);
    }
}
