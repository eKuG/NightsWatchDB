//! What the system gives the process. The open-files limit: every live part
//! keeps its files open, so the soft limit is raised to the hard limit at
//! start-up. And the free space of a file system.

use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use rustix::fs::statvfs;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

/// What macOS lets one process open whatever the hard limit says.
const MACOS_CAP: u64 = 10_240;

/// The bytes the process may still write to the file system that holds `dir`,
/// without what is kept back for root. An error if the file system reports no
/// size, as one without a limit does: its free space is unknown and not zero.
pub fn free_bytes(dir: &Path) -> std::io::Result<u64> {
    // `rustix` takes a `Path`, and turns its errors into `std` ones, only with
    // its feature `std`, which this crate does not ask for.
    let dir = CString::new(dir.as_os_str().as_bytes())?;
    let s =
        statvfs(dir.as_c_str()).map_err(|e| std::io::Error::from_raw_os_error(e.raw_os_error()))?;
    if s.f_blocks == 0 {
        return Err(std::io::Error::other("the file system reports no size"));
    }
    Ok(s.f_bavail.saturating_mul(s.f_frsize))
}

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
    use std::io::ErrorKind;

    #[test]
    fn free_bytes_of_a_directory_and_of_what_is_none() {
        let dir = tempfile::tempdir().unwrap();
        assert!(free_bytes(dir.path()).unwrap() > 0);
        // A file is in a file system too.
        let file = dir.path().join("f");
        std::fs::write(&file, "x").unwrap();
        assert!(free_bytes(&file).unwrap() > 0);
        let missing = free_bytes(&dir.path().join("missing")).unwrap_err();
        assert_eq!(missing.kind(), ErrorKind::NotFound);
        let zero = free_bytes(Path::new("a\0b")).unwrap_err();
        assert_eq!(zero.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn free_bytes_of_a_file_system_without_a_size_are_unknown() {
        let unknown = free_bytes(Path::new("/proc")).unwrap_err();
        assert_eq!(unknown.to_string(), "the file system reports no size");
    }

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
