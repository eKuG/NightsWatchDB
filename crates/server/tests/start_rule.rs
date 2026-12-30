//! The binary refuses to serve other machines without credentials.

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};

const BIN: &str = env!("CARGO_BIN_EXE_nightswatchdb");

/// The binary with the OTLP door on every interface and no `NWDB_*` variable
/// of the machine the test runs on.
fn server(dir: &Path) -> Command {
    let mut command = Command::new(BIN);
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"NWDB_") {
            command.env_remove(name);
        }
    }
    command
        .args(["--otlp-grpc-addr", "0.0.0.0:0"])
        .args(["--api-addr", "127.0.0.1:0", "--pg-addr", ""])
        .arg("--data-dir")
        .arg(dir)
        // The test must not depend on the free space of the machine.
        .env("NWDB_MIN_FREE_BYTES", "0")
        .stderr(Stdio::piped())
        .stdout(Stdio::piped());
    command
}

/// The exit code and everything that was printed.
fn refused(command: &mut Command) -> (Option<i32>, String) {
    let out = command.output().unwrap();
    let text = [out.stdout, out.stderr].concat();
    (
        out.status.code(),
        String::from_utf8_lossy(&text).into_owned(),
    )
}

#[test]
fn without_credentials_it_does_not_start_and_names_both_ways_out() {
    let dir = tempfile::tempdir().unwrap();
    let (code, text) = refused(&mut server(dir.path()));
    assert_eq!(code, Some(2), "{text}");
    for part in [
        "0.0.0.0:0",
        "NWDB_TOKEN",
        "--auth-file",
        "--no-auth",
        "NWDB_NO_AUTH=1",
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
}

#[test]
fn with_no_auth_it_starts_and_says_who_it_serves() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = server(dir.path()).env("NWDB_NO_AUTH", "1").spawn().unwrap();
    let mut seen = Vec::new();
    for line in BufReader::new(child.stderr.take().unwrap()).lines() {
        seen.push(line.unwrap());
        if seen.last().is_some_and(|l| l.starts_with("listening: ")) {
            break;
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let text = seen.join("\n");
    for part in [
        "listening: OTLP gRPC on 0.0.0.0:",
        "nightswatchdb: serving everybody who can reach 0.0.0.0:0 (--no-auth)",
        "nightswatchdb: authentication off, TLS off",
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
}

#[test]
fn a_short_token_ends_the_start_and_is_not_printed() {
    let dir = tempfile::tempdir().unwrap();
    let token = "short-secret-value";
    let (code, text) = refused(server(dir.path()).env("NWDB_TOKEN", token));
    assert_eq!(code, Some(2), "{text}");
    assert!(text.contains("NWDB_TOKEN: the token must have"), "{text}");
    assert!(!text.contains(&token[..8]), "{text}");
}
