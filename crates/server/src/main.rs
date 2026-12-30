//! The `nightswatchdb` binary. See the README of this crate.

#![cfg_attr(
    not(test),
    deny(clippy::print_stderr, clippy::print_stdout, clippy::dbg_macro)
)]

use nwdb_access::Access;
use nwdb_core::{LineQueue, MAX_LINE, operator_lines, say};
use nwdb_server::config::{Command, Config, HELP};
use nwdb_server::{Server, ServerOptions};
use std::backtrace::Backtrace;
use std::fmt;
use std::net::SocketAddr;
use std::panic::PanicHookInfo;
use std::process::ExitCode;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use tokio::signal::unix::{SignalKind, signal};

/// How long the process waits at its end for the lines that are not written
/// yet. Standard error that works needs far less; one that nobody reads must
/// not hold the exit.
const LAST_LINES: Duration = Duration::from_secs(2);

/// How long a panic waits for the lines that were given before it. Standard
/// error that works takes them in far less; one that nobody reads costs each
/// panic this much and no more.
const EARLIER_LINES: Duration = Duration::from_millis(100);

/// Waits for the last lines when it is dropped.
struct LastLines;

impl Drop for LastLines {
    fn drop(&mut self) {
        operator_lines().flush(LAST_LINES);
    }
}

/// Tells of a panic, much as the standard library does. Its own hook writes to
/// standard error itself, and a thread that panics while nobody reads that
/// would stay in the hook for good. The server goes on after a panic that it
/// catches, for example one of the Parquet library in a damaged part.
fn panicked(info: &PanicHookInfo<'_>) {
    let lines = operator_lines();
    let thread = std::thread::current();
    let name = thread.name().unwrap_or("<unnamed>");
    // A panic can also end the process as soon as this returns, so the lines
    // are waited for, but not behind others that nobody reads. Those that are
    // still there after a moment are such.
    let mut wait = lines.flush(EARLIER_LINES);
    lines.say(format_args!("\nthread '{name}' {info}"));
    wait = wait && lines.flush(LAST_LINES);
    let rest = if std::env::var_os("RUST_BACKTRACE").is_some_and(|v| v != "0") {
        format!("stack backtrace:\n{}", Backtrace::force_capture())
    } else {
        "note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace".to_owned()
    };
    // Line by line: a backtrace is longer than one line may be, and can have
    // more of them than the queue takes.
    let end = Instant::now() + LAST_LINES;
    for line in rest.lines() {
        lines.say(format_args!("{line}"));
        wait = wait && lines.flush(end.saturating_duration_since(Instant::now()));
    }
}

/// Writes the answer to `--help` or `--version`, the only two texts for
/// standard output.
fn answer(text: fmt::Arguments<'_>) -> ExitCode {
    static OUT: LazyLock<LineQueue> = LazyLock::new(|| LineQueue::new(Box::new(std::io::stdout())));
    OUT.say(text);
    OUT.flush(LAST_LINES);
    ExitCode::SUCCESS
}

// The help text is given as one line.
const _: () = assert!(HELP.len() <= MAX_LINE);

fn main() -> ExitCode {
    // The first value is dropped last: after the runtime, and also when this
    // function panics.
    let _last_lines = LastLines;
    std::panic::set_hook(Box::new(panicked));
    let args = std::env::args_os().skip(1);
    let mut config = match nwdb_server::config::parse(args, |k| std::env::var_os(k)) {
        Ok(Command::Run(c)) => c,
        Ok(Command::Help) => return answer(format_args!("{}", HELP.trim_end())),
        Ok(Command::Version) => {
            return answer(format_args!("nightswatchdb {}", env!("CARGO_PKG_VERSION")));
        }
        Err(e) => {
            say!("nightswatchdb: {e}\nTry --help.");
            return ExitCode::from(2);
        }
    };
    if !cfg!(feature = "sql") && config.pg_addr.is_some() {
        say!("nightswatchdb: --pg-addr needs a build with the `sql` feature; this build has none");
        return ExitCode::from(2);
    }
    match start_rule(&config) {
        Ok(Some(warning)) => say!("nightswatchdb: {warning}"),
        Ok(None) => {}
        Err(e) => {
            say!("nightswatchdb: {e}");
            return ExitCode::from(2);
        }
    }
    let access = match Access::open(&config.access) {
        Ok(a) => a,
        Err(e) => {
            say!("nightswatchdb: {e}");
            return ExitCode::from(2);
        }
    };
    // The token is not needed as text any more: `access` holds its hash.
    config.access = Default::default();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(r) => r,
        Err(e) => {
            say!("nightswatchdb: cannot start the runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(run(config, access))
}

/// Who can reach the listeners, and what protects them. An error refuses the
/// start, a text is a warning. The two answers a deployment may want to be
/// different are here and nowhere else.
fn start_rule(config: &Config) -> Result<Option<String>, String> {
    let reachable: Vec<String> = [
        Some(config.otlp_grpc_addr),
        Some(config.api_addr),
        config.pg_addr,
    ]
    .into_iter()
    .flatten()
    .filter(|a| !a.ip().is_loopback())
    .map(|a: SocketAddr| a.to_string())
    .collect();
    if reachable.is_empty() {
        return Ok(None);
    }
    let addresses = reachable.join(", ");
    let credentials = config.access.auth_file.is_some() || config.access.token.is_some();
    if !credentials {
        // The answer to: may a server without credentials start here?
        if !config.no_auth {
            return Err(format!(
                "{addresses} can be reached from other machines and there are no credentials. \
                 Set NWDB_TOKEN or --auth-file, or pass --no-auth (NWDB_NO_AUTH=1) to serve \
                 everybody."
            ));
        }
        return Ok(Some(format!(
            "serving everybody who can reach {addresses} (--no-auth)"
        )));
    }
    // The answer to: may a server with credentials start here without TLS?
    if config.access.tls.is_none() {
        return Ok(Some(format!(
            "{addresses} without TLS: tokens, SQL passwords and data can be read on the network. \
             Set --tls-cert and --tls-key, or put a proxy that ends TLS in front."
        )));
    }
    Ok(None)
}

/// The PostgreSQL wire endpoint. It lives here and not in the library so that
/// the library, and with it every test binary, does not link the SQL library.
/// Its sessions have a small runtime of their own, and a statement plans and
/// runs on threads the SQL crate owns, so a heavy query never takes a thread
/// of the runtime that serves OTLP ingest and the HTTP API.
#[cfg(feature = "sql")]
mod pg {
    use nwdb_access::Access;
    use nwdb_sql::wire::{WireConfig, serve};
    use nwdb_sql::{EngineSource, Limits, Sql};
    use std::net::SocketAddr;
    use std::sync::Arc;
    use tokio::runtime::{Builder, Runtime};
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;

    pub struct Endpoint {
        pub addr: SocketAddr,
        rt: Option<Runtime>,
        stop: Option<oneshot::Sender<()>>,
        task: Option<JoinHandle<()>>,
    }

    pub fn start(
        addr: SocketAddr,
        engine: nwdb_engine::Engine,
        access: Arc<Access>,
    ) -> std::io::Result<Endpoint> {
        let listener = std::net::TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        let rt = Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("nwdb-sql")
            .enable_all()
            .build()?;
        let (stop, stopped) = oneshot::channel::<()>();
        let task = rt.spawn(async move {
            let Ok(listener) = tokio::net::TcpListener::from_std(listener) else {
                return;
            };
            let sql = Sql::new(Arc::new(EngineSource::new(engine)), Limits::default());
            let mut config = WireConfig::new(sql);
            config.access = access;
            serve(listener, config, async {
                let _ = stopped.await;
            })
            .await;
        });
        Ok(Endpoint {
            addr,
            rt: Some(rt),
            stop: Some(stop),
            task: Some(task),
        })
    }

    impl Endpoint {
        /// Stops accepting and ends the sessions; the wire front end bounds
        /// this by its drain time. The runtime is then dropped without
        /// waiting for a thread that is still scanning.
        pub async fn stop(mut self) {
            drop(self.stop.take());
            if let Some(task) = self.task.take() {
                let _ = task.await;
            }
        }
    }

    impl Drop for Endpoint {
        fn drop(&mut self) {
            if let Some(rt) = self.rt.take() {
                rt.shutdown_background();
            }
        }
    }
}

/// Without the `sql` feature the endpoint does not exist.
#[cfg(not(feature = "sql"))]
mod pg {
    use nwdb_access::Access;
    use std::net::SocketAddr;
    use std::sync::Arc;

    pub struct Endpoint {
        pub addr: SocketAddr,
    }

    pub fn start(
        _: SocketAddr,
        _: nwdb_engine::Engine,
        _: Arc<Access>,
    ) -> std::io::Result<Endpoint> {
        Err(std::io::Error::other("built without the `sql` feature"))
    }

    impl Endpoint {
        pub async fn stop(self) {}
    }
}

async fn run(config: Config, access: Arc<Access>) -> ExitCode {
    let (mut term, mut int) = match (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) {
        (Ok(t), Ok(i)) => (t, i),
        _ => {
            say!("nightswatchdb: cannot install signal handlers");
            return ExitCode::FAILURE;
        }
    };
    let mut options = ServerOptions::new(&config.data_dir);
    options.otlp_grpc_addr = config.otlp_grpc_addr;
    options.api_addr = config.api_addr;
    options.access = access.clone();
    if let Some(n) = config.max_series {
        options.max_series = n;
    }
    options.max_series_per_metric = config.max_series_per_metric;
    options.engine.store = match nwdb_server::store::store_options(&config) {
        Ok(s) => s,
        Err(e) => {
            say!("nightswatchdb: {e}");
            return ExitCode::from(2);
        }
    };
    options.api_allowed_hosts = config.api_allowed_hosts;
    if let Some(n) = config.graph_max_spans {
        options.graph_max_spans = n;
    }
    options.engine.accept_lost_log = config.accept_lost_log;
    options.engine.retention = config.retention;
    options.engine.compaction.enabled = !config.no_compaction;
    if let Some(quiet) = config.compaction_quiet {
        options.engine.compaction.quiet = quiet;
    }
    options.engine.min_free_bytes = config.min_free_bytes;
    let dir = config.data_dir.clone();
    options.engine.free_bytes = Some(Arc::new(move || nwdb_server::limits::free_bytes(&dir)));
    say!("nightswatchdb: {}", nwdb_server::limits::raise_open_files());
    say!(
        "nightswatchdb {}: opening {}",
        env!("CARGO_PKG_VERSION"),
        config.data_dir.display()
    );
    say!("nightswatchdb: {}", access.describe());
    if let (Some(url), Some(store)) = (&config.object_store, &options.engine.store) {
        say!(
            "nightswatchdb: bucket mode on {}: at most {} bytes of parts on the local disk, \
             {} bytes of block cache{}",
            nwdb_server::store::redact_url(url),
            store.local_bytes,
            store.cache_bytes,
            if store.take_over {
                ", take-over allowed"
            } else {
                ""
            }
        );
    }
    // Recovery can take long. A signal that arrives meanwhile ends the process
    // at once: nothing has been accepted yet, and recovery is redone at the
    // next start.
    let started = tokio::select! {
        r = Server::start(options) => r,
        _ = term.recv() => quit_now("SIGTERM received while starting, exiting now"),
        _ = int.recv() => quit_now("SIGINT received while starting, exiting now"),
    };
    let server = match started {
        Ok(s) => s,
        Err(e) => {
            say!("nightswatchdb: cannot start: {e}");
            if e.to_string().contains("take_over") {
                say!(
                    "nightswatchdb: the bucket belongs to another writer. To take it over, \
                     stopping that writer at its next commit and losing what it \
                     acknowledged after its last flush, pass --take-over (or set \
                     NWDB_TAKE_OVER=1)."
                );
            }
            if e.to_string().contains("discard_local_log") {
                say!(
                    "nightswatchdb: this node was replaced by another writer. To delete its \
                     local log and parts and take the bucket back, pass --discard-local-log \
                     (a command-line flag only; no environment variable sets it)."
                );
            }
            if e.to_string().contains("accept_lost_log") {
                say!(
                    "nightswatchdb: log files were lost. To start anyway and give up the \
                     records acknowledged since the last flush, pass --accept-lost-log \
                     (or set NWDB_ACCEPT_LOST_LOG=1)."
                );
            }
            if e.to_string().to_lowercase().contains("too many open files") {
                say!(
                    "nightswatchdb: parts keep their files open (about 3 per metric part, \
                     8 per log part, 9 per span part). Raise the open-files limit of the \
                     process (`ulimit -n`, `LimitNOFILE=`, `--ulimit nofile=`) or shorten \
                     retention."
                );
            }
            return ExitCode::FAILURE;
        }
    };
    let s = server.engine().stats();
    say!(
        "recovered: {} parts, {} log records replayed, {} bytes buffered",
        s.parts,
        s.acked_lsn.saturating_sub(s.flushed_lsn),
        s.buffered_bytes
    );
    // The engine tells only of what changes later, and knows no flags.
    let floor = config.min_free_bytes;
    if let Some(free) = s.disk_free_bytes.filter(|&n| n < floor) {
        say!(
            "nightswatchdb: low on disk space: {free} bytes are free in {}, the floor is {floor}; \
             new data is refused until space is back. The floor is set with --min-free-bytes or \
             NWDB_MIN_FREE_BYTES; 0 turns the check off",
            config.data_dir.display()
        );
    }
    let endpoint = match config
        .pg_addr
        .map(|a| pg::start(a, server.engine().clone(), access.clone()))
    {
        Some(Err(e)) => {
            say!("nightswatchdb: cannot start the PostgreSQL endpoint: {e}");
            let _ = server.shutdown().await;
            return ExitCode::FAILURE;
        }
        Some(Ok(e)) => Some(e),
        None => None,
    };
    let sql_note = endpoint
        .as_ref()
        .map(|e| format!(", PostgreSQL on {}", e.addr))
        .unwrap_or_default();
    say!(
        "listening: OTLP gRPC on {}, HTTP API on {}{sql_note}",
        server.otlp_grpc_addr(),
        server.api_addr()
    );

    let fatal = tokio::select! {
        _ = term.recv() => { say!("SIGTERM received, shutting down"); false }
        _ = int.recv() => { say!("SIGINT received, shutting down"); false }
        () = server.fatal() => { say!("fatal engine error, shutting down"); true }
    };
    let mut failed = fatal;
    let fatal_error = if fatal {
        server.engine().stats().last_error
    } else {
        None
    };
    // The write-ahead log makes a quick exit safe: what was acknowledged is
    // replayed at the next start. A second signal asks for exactly that.
    // The SQL sessions end first: their scans read the engine, which the
    // shutdown closes.
    let shutdown = async {
        if let Some(endpoint) = endpoint {
            endpoint.stop().await;
        }
        server.shutdown().await
    };
    tokio::pin!(shutdown);
    let result = tokio::select! {
        r = &mut shutdown => r,
        _ = term.recv() => quit_now("second SIGTERM received, exiting now"),
        _ = int.recv() => quit_now("second SIGINT received, exiting now"),
    };
    if let Err(e) = result {
        say!("error during shutdown: {e}");
        failed = true;
    }
    if let Some(e) = fatal_error {
        // Last on purpose: this is what an operator reads first.
        if e.contains("another writer") {
            say!("nightswatchdb: another writer owns the bucket, stopping: {e}");
        } else {
            say!("nightswatchdb: stopped on a fatal engine error: {e}");
        }
    }
    if failed {
        ExitCode::FAILURE
    } else {
        say!("shut down cleanly");
        ExitCode::SUCCESS
    }
}

/// Exits at once. Returning from `run` would wait for the engine's shutdown
/// thread, which is what the sender of the signal does not want to wait for.
fn quit_now(message: &str) -> ! {
    say!("{message}");
    operator_lines().flush(LAST_LINES);
    std::process::exit(130)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: (&str, &str) = ("NWDB_TOKEN", "0123456789abcdef0123456789abcdef");
    const TLS: [(&str, &str); 2] = [("NWDB_TLS_CERT", "/c"), ("NWDB_TLS_KEY", "/k")];

    /// The rule for the three listeners, in the order OTLP, API, SQL.
    fn rule(addresses: [&str; 3], env: &[(&str, &str)]) -> Result<Option<String>, String> {
        let flags = ["--otlp-grpc-addr", "--api-addr", "--pg-addr"];
        let args = flags
            .iter()
            .zip(addresses)
            .map(|(f, a)| format!("{f}={a}").into());
        let env = |k: &str| env.iter().find(|(n, _)| *n == k).map(|(_, v)| (*v).into());
        match nwdb_server::config::parse(args, env) {
            Ok(Command::Run(c)) => start_rule(&c),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn who_can_reach_the_listeners_and_what_protects_them() {
        let local = "127.0.0.1:0";
        let cases = [
            ([local, local, local], None),
            (["[::1]:0", "[::1]:1", "[::1]:2"], None),
            ([local, "[::1]:1", ""], None),
            (["0.0.0.0:0", local, local], Some("0.0.0.0:0")),
            ([local, "[::]:0", local], Some("[::]:0")),
            (
                [local, "[::ffff:127.0.0.1]:0", local],
                Some("[::ffff:127.0.0.1]:0"),
            ),
            // The SQL endpoint alone.
            ([local, local, "0.0.0.0:1"], Some("0.0.0.0:1")),
            (
                ["0.0.0.0:1", "[::]:2", "10.0.0.7:3"],
                Some("0.0.0.0:1, [::]:2, 10.0.0.7:3"),
            ),
        ];
        let no_auth = ("NWDB_NO_AUTH", "1");
        for (addresses, reachable) in cases {
            for tls in [&[][..], &TLS] {
                let with = |extra: &[(&str, &str)]| rule(addresses, &[tls, extra].concat());
                let Some(reachable) = reachable else {
                    for extra in [&[][..], &[no_auth], &[TOKEN]] {
                        assert_eq!(with(extra), Ok(None), "{addresses:?}");
                    }
                    continue;
                };
                assert_eq!(
                    with(&[]).unwrap_err(),
                    format!(
                        "{reachable} can be reached from other machines and there are no \
                         credentials. Set NWDB_TOKEN or --auth-file, or pass --no-auth \
                         (NWDB_NO_AUTH=1) to serve everybody."
                    )
                );
                assert_eq!(
                    with(&[no_auth]),
                    Ok(Some(format!(
                        "serving everybody who can reach {reachable} (--no-auth)"
                    )))
                );
                for credentials in [TOKEN, ("NWDB_AUTH_FILE", "/a")] {
                    let want = tls.is_empty().then(|| {
                        format!(
                            "{reachable} without TLS: tokens, SQL passwords and data can be read \
                             on the network. Set --tls-cert and --tls-key, or put a proxy that \
                             ends TLS in front."
                        )
                    });
                    assert_eq!(with(&[credentials]), Ok(want));
                }
            }
        }
    }
}
