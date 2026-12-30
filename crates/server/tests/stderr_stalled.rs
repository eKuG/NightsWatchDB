//! The binary when its standard error cannot be written, because nobody reads
//! it or because its reader is gone, and what it says when it ends at once.

mod common;

use bytes::Bytes;
use common::{EXPORT, Feed, connect, http};
use http::Request;
use http_body_util::{BodyExt, Full};
use nwdb_server::config::HELP;
use nwdb_testkit::proto::ld;
use nwdb_testkit::wait_for;
use std::io::{BufRead, BufReader, PipeReader, PipeWriter, Read, Write, pipe};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

const BIN: &str = env!("CARGO_BIN_EXE_nightswatchdb");
/// Test values, no secrets.
const ONE: &str = "one-0123456789abcdef0123456789abcdef";
const TWO: &str = "two-0123456789abcdef0123456789abcdef";
/// Far more than an exit takes. The server waits 2 s for its last lines, and up
/// to three times as long when it panics.
const SOON: Duration = Duration::from_secs(20);

/// The binary without the `NWDB_*` variables of the machine the test runs on.
fn binary() -> Command {
    let mut command = Command::new(BIN);
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"NWDB_") {
            command.env_remove(name);
        }
    }
    // The test must not depend on the free space of the machine.
    command.env("NWDB_MIN_FREE_BYTES", "0");
    command
}

/// The binary with a database in `dir` and its two listeners at `addresses`.
fn server(dir: &Path, addresses: [SocketAddr; 2]) -> Command {
    let mut command = binary();
    let [door, api] = addresses.map(|a| a.to_string());
    command
        .args(["--otlp-grpc-addr", &door, "--api-addr", &api])
        .args(["--pg-addr", "", "--data-dir"])
        .arg(dir.join("data"));
    command
}

/// The system chooses the port.
const ANY: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

/// A process that is killed when the test ends, however it ends.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Running {
    fn terminate(&self) {
        let id = self.0.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &id]).status();
        assert!(sent.unwrap().success());
    }

    /// The code it exits with, soon.
    fn code(&mut self) -> Option<i32> {
        let mut status = None;
        wait_for("the exit", SOON, || {
            status = self.0.try_wait().unwrap();
            status.is_some()
        });
        status.unwrap().code()
    }
}

/// A server that listens at `door` and `api`. Its standard error is a pipe,
/// read up to the line that says so and no further.
struct Listening {
    running: Running,
    door: SocketAddr,
    api: SocketAddr,
    reader: PipeReader,
    writer: PipeWriter,
}

fn listening(mut command: Command) -> Listening {
    let (reader, writer) = pipe().unwrap();
    command.stderr(writer.try_clone().unwrap());
    let running = Running(command.spawn().unwrap());
    let mut lines = BufReader::new(&reader).lines().map(Result::unwrap);
    let line = lines.find(|l| l.starts_with("listening: ")).unwrap();
    let (door, api) = line.split_once(", ").unwrap();
    let [door, api] = [door, api].map(|a| a.rsplit_once(' ').unwrap().1.parse().unwrap());
    Listening {
        running,
        door,
        api,
        reader,
        writer,
    }
}

/// Fills a pipe with zero bytes up to its last byte, so that the next write to
/// it blocks. It is kept full until the flag that is given back is set.
fn fill(writer: PipeWriter) -> Arc<AtomicBool> {
    let written = Arc::new(AtomicUsize::new(0));
    let enough = Arc::new(AtomicBool::new(false));
    let (count, stop) = (Arc::clone(&written), Arc::clone(&enough));
    // It also ends when the reader is gone.
    std::thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) && (&writer).write_all(&[0]).is_ok() {
            count.fetch_add(1, Ordering::Relaxed);
        }
    });
    let mut last = 0;
    wait_for("the full pipe", SOON, || {
        std::thread::sleep(Duration::from_millis(200));
        let before = std::mem::replace(&mut last, written.load(Ordering::Relaxed));
        last > 0 && last == before
    });
    enough
}

/// What is still read from a pipe until nobody can write to it, without the
/// zero bytes of [`fill`].
fn rest(mut reader: PipeReader) -> JoinHandle<String> {
    std::thread::spawn(move || {
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        text.replace('\0', "")
    })
}

/// Sends one span of the trace `[trace; 16]` and gives the status of the call.
async fn export(door: SocketAddr, token: &str, trace: u8) -> String {
    let span = [ld(1, &[trace; 16]), ld(2, &[1; 8])].concat();
    let message = ld(1, &ld(2, &ld(2, &span)));
    let mut body = vec![0];
    body.extend_from_slice(&(message.len() as u32).to_be_bytes());
    body.extend_from_slice(&message);
    let request = Request::post(format!("http://localhost{EXPORT}"))
        .header("content-type", "application/grpc")
        .header("authorization", format!("Bearer {token}"))
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    let mut send = connect(door).await;
    let (parts, body) = send.send_request(request).await.unwrap().into_parts();
    let trailers = body.collect().await.unwrap().trailers().cloned();
    let status = |h: &http::HeaderMap| Some(h.get("grpc-status")?.to_str().unwrap().to_owned());
    status(&parts.headers)
        .or_else(|| status(&trailers?))
        .expect("a status")
}

/// Asks for the trace `[trace; 16]`: the HTTP status and the number of spans.
async fn query(api: SocketAddr, token: &str, trace: u8) -> (u16, usize) {
    let path = format!("/api/v1/traces/{}", format!("{trace:02x}").repeat(16));
    let header = format!("Authorization: Bearer {token}\r\n");
    let reply = http(api, "GET", &path, &header).await;
    let spans = reply.json()["spans"].as_array().map_or(0, Vec::len);
    (reply.status, spans)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_whose_lines_nobody_reads_serves_reloads_and_stops() {
    let dir = tempfile::tempdir().unwrap();
    let credentials = dir.path().join("credentials");
    let both = format!("a ingest,read {ONE}\nb ingest,read {TWO}\n");
    std::fs::write(&credentials, &both).unwrap();
    let start = || {
        let mut command = server(dir.path(), [ANY; 2]);
        command.arg("--auth-file").arg(&credentials);
        listening(command)
    };

    let Listening {
        mut running,
        door,
        api,
        reader: _reader,
        writer,
    } = start();
    fill(writer);
    // The first refusal gives a line, which is stuck from now on.
    for _ in 0..5 {
        assert_eq!(query(api, "wrong", 1).await.0, 401);
    }
    assert_eq!(export(door, ONE, 1).await, "0");
    assert_eq!(query(api, ONE, 1).await, (200, 1));

    // The files are read again 30 s after the start and 1 s after that.
    let answers = async |status| {
        let answered = async {
            while query(api, ONE, 1).await.0 != status {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let limit = Duration::from_secs(90);
        let answered = tokio::time::timeout(limit, answered).await;
        answered.unwrap_or_else(|_| panic!("no reload that gives {status}"));
    };
    std::fs::write(&credentials, format!("b ingest,read {TWO}\n")).unwrap();
    answers(401).await;
    assert_eq!(export(door, ONE, 2).await, "16");
    assert_eq!(export(door, TWO, 2).await, "0");
    assert_eq!(query(api, TWO, 2).await, (200, 1));
    // The line about that is stuck as well. A thread that waited for it would
    // not read the files again.
    std::fs::write(&credentials, both).unwrap();
    answers(200).await;

    running.terminate();
    assert_eq!(running.code(), Some(0));

    // All of it is there after a start whose lines are read.
    let Listening {
        mut running,
        api,
        reader,
        writer,
        ..
    } = start();
    drop(writer);
    let rest = rest(reader);
    for trace in [1, 2] {
        assert_eq!(query(api, TWO, trace).await, (200, 1), "{trace}");
    }
    running.terminate();
    assert_eq!(running.code(), Some(0));
    assert!(rest.join().unwrap().ends_with("\nshut down cleanly\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_whose_standard_error_is_closed_starts_serves_and_stops() {
    let dir = tempfile::tempdir().unwrap();
    // It cannot say where it listens, so the ports are chosen here.
    let [door, api] = [(); 2]
        .map(|()| TcpListener::bind(ANY).unwrap())
        .map(|listener| listener.local_addr().unwrap());
    let (reader, writer) = pipe().unwrap();
    drop(reader);
    let mut command = server(dir.path(), [door, api]);
    let mut running = Running(command.stderr(writer).spawn().unwrap());
    wait_for("the listeners", SOON, || {
        assert_eq!(running.0.try_wait().unwrap(), None);
        [door, api].iter().all(|a| TcpStream::connect(a).is_ok())
    });
    assert_eq!(export(door, ONE, 1).await, "0");
    assert_eq!(query(api, ONE, 1).await, (200, 1));
    running.terminate();
    assert_eq!(running.code(), Some(0));
}

/// The server waits 2 s for its last lines. Whoever reads them in that time
/// gets them all, and if nobody does it ends all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_signal_ends_a_server_whose_lines_are_read_late_or_never() {
    for read in [true, false] {
        let mut attempts = 0..5;
        while !a_second_signal_ends_it(read).await {
            assert!(attempts.next().is_some(), "held up in every attempt");
        }
    }
}

/// `false` when this process was held up for so long that the server may not
/// have waited for it, so that the attempt shows nothing.
async fn a_second_signal_ends_it(read: bool) -> bool {
    /// How long the server waits for its open calls, and for its last lines.
    const DRAIN: Duration = Duration::from_secs(5);
    const LINES: Duration = Duration::from_secs(2);
    let dir = tempfile::tempdir().unwrap();
    let Listening {
        mut running,
        door,
        reader,
        writer,
        ..
    } = listening(server(dir.path(), [ANY; 2]));
    let enough = fill(writer);
    // A call whose message never comes holds up the shutdown. It has begun
    // when a later one on its connection is answered.
    let mut send = connect(door).await;
    let mut call = |message: &'static [u8]| {
        let (tx, body) = mpsc::unbounded_channel();
        tx.send(Bytes::from_static(message)).unwrap();
        let request = Request::post(format!("http://localhost{EXPORT}"))
            .header("content-type", "application/grpc")
            .body(Feed(body))
            .unwrap();
        (tx, tokio::spawn(send.send_request(request)))
    };
    let _held = call(b"");
    let (tx, answer) = call(b"\0\0\0\0\0");
    drop(tx);
    assert_eq!(answer.await.unwrap().unwrap().status(), 200);

    let first = Instant::now();
    running.terminate();
    // Two signals that wait at the same time count as one. The server has
    // taken the first once it no longer listens.
    wait_for("the end of the listener", SOON, || {
        TcpStream::connect(door).is_err()
    });
    let second = Instant::now();
    running.terminate();
    if first.elapsed() >= DRAIN {
        return false;
    }
    if read {
        tokio::time::sleep(Duration::from_millis(100)).await;
        enough.store(true, Ordering::Relaxed);
        let text = rest(reader);
        // Decided by the delay of this process alone, before it is known what
        // the server has written: a server that loses its last lines is not to
        // look like a late reader.
        if second.elapsed() >= LINES / 2 {
            return false;
        }
        assert_eq!(running.code(), Some(130));
        let text = text.join().unwrap();
        let last = "SIGTERM received, shutting down\nsecond SIGTERM received, exiting now\n";
        assert!(text.ends_with(last), "{text}");
    } else {
        assert_eq!(running.code(), Some(130));
        drop(reader);
    }
    true
}

#[test]
fn a_full_pipe_does_not_hold_a_start_that_fails() {
    // An address that is none, and a panic before the runtime exists.
    for (variable, value, code) in [
        ("NWDB_API_ADDR", "none", 2),
        ("TOKIO_WORKER_THREADS", "0", 101),
    ] {
        let (_reader, writer) = pipe().unwrap();
        fill(writer.try_clone().unwrap());
        let mut command = binary();
        command.env(variable, value).stderr(writer);
        let mut running = Running(command.spawn().unwrap());
        assert_eq!(running.code(), Some(code), "{variable}");
    }
}

/// The exit code and what was written to standard output and standard error.
fn ended(command: &mut Command) -> (Option<i32>, String, String) {
    let Output {
        status,
        stdout,
        stderr,
    } = command.stdin(Stdio::null()).output().unwrap();
    let [stdout, stderr] = [stdout, stderr].map(|bytes| String::from_utf8(bytes).unwrap());
    (status.code(), stdout, stderr)
}

/// The text is whole although the process ends as soon as it is given, and it
/// does not repeat what may be a token.
#[test]
fn a_refused_start_says_why() {
    let hidden = "(its text is not shown, because it may be a token)";
    for (argument, shown) in [
        (format!("NWDB_TOKEN={ONE}"), hidden),
        (ONE.to_owned(), hidden),
        (format!("--token={ONE}"), "`--token`"),
    ] {
        // Often enough to notice a line that is lost now and then.
        for _ in 0..20 {
            let (code, out, err) = ended(binary().arg(&argument));
            assert_eq!((code, out.as_str()), (Some(2), ""));
            assert_eq!(
                err,
                format!("nightswatchdb: unknown argument {shown}\nTry --help.\n")
            );
        }
    }
}

#[test]
fn the_help_and_the_version_go_to_standard_output() {
    let version = format!("nightswatchdb {}\n", env!("CARGO_PKG_VERSION"));
    for (argument, text) in [("--help", HELP), ("--version", &version)] {
        let expected = (Some(0), text.to_owned(), String::new());
        assert_eq!(ended(binary().arg(argument)), expected);
    }
}

#[test]
fn a_panic_is_told_on_standard_error() {
    let ended = |backtrace| {
        let mut command = binary();
        command.env("TOKIO_WORKER_THREADS", "0");
        ended(command.env("RUST_BACKTRACE", backtrace))
    };
    let (code, out, err) = ended("0");
    assert_eq!((code, out.as_str()), (Some(101), ""));
    assert!(err.starts_with("\nthread 'main' panicked at "), "{err}");
    assert!(err.contains("cannot be set to 0\nnote: run with"), "{err}");
    let (_, _, err) = ended("1");
    let (_, trace) = err.split_once("to 0\nstack backtrace:\n").unwrap();
    assert!(trace.contains("main"), "{trace}");
}

/// Where no thread can be started there is none that writes the lines either.
#[test]
fn a_process_that_gets_no_thread_says_so() {
    let ended = |command: &mut Command| {
        // No thread has a stack of a petabyte.
        ended(command.env("RUST_MIN_STACK", (1u64 << 50).to_string()))
    };
    let (code, _, err) = ended(&mut binary());
    assert_eq!(code, Some(101));
    assert!(err.contains("OS can't spawn worker thread: "), "{err}");
    let (code, _, err) = ended(binary().arg("--none"));
    assert_eq!(code, Some(2));
    assert_eq!(
        err,
        "nightswatchdb: unknown argument `--none`\nTry --help.\n"
    );
}
