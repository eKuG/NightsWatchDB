//! The `nightswatchdb` binary. See the README of this crate.

use nwdb_server::config::{Command, Config, HELP};
use nwdb_server::{Server, ServerOptions};
use std::process::ExitCode;
use tokio::signal::unix::{SignalKind, signal};

fn main() -> ExitCode {
    let args = std::env::args_os().skip(1);
    let config = match nwdb_server::config::parse(args, |k| std::env::var_os(k)) {
        Ok(Command::Run(c)) => c,
        Ok(Command::Help) => {
            print!("{HELP}");
            return ExitCode::SUCCESS;
        }
        Ok(Command::Version) => {
            println!("nightswatchdb {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("nightswatchdb: {e}\nTry --help.");
            return ExitCode::from(2);
        }
    };
    if !cfg!(feature = "sql") && config.pg_addr.is_some() {
        eprintln!(
            "nightswatchdb: --pg-addr needs a build with the `sql` feature; this build has none"
        );
        return ExitCode::from(2);
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(r) => r,
        Err(e) => {
            eprintln!("nightswatchdb: cannot start the runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(run(config))
}

/// The PostgreSQL wire endpoint. It lives here and not in the library so that
/// the library, and with it every test binary, does not link the SQL library.
/// Its sessions have a small runtime of their own, and a statement plans and
/// runs on threads the SQL crate owns, so a heavy query never takes a thread
/// of the runtime that serves OTLP ingest and the HTTP API.
#[cfg(feature = "sql")]
mod pg {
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

    pub fn start(addr: SocketAddr, engine: nwdb_engine::Engine) -> std::io::Result<Endpoint> {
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
            serve(listener, WireConfig::new(sql), async {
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
    use std::net::SocketAddr;

    pub struct Endpoint {
        pub addr: SocketAddr,
    }

    pub fn start(_: SocketAddr, _: nwdb_engine::Engine) -> std::io::Result<Endpoint> {
        Err(std::io::Error::other("built without the `sql` feature"))
    }

    impl Endpoint {
        pub async fn stop(self) {}
    }
}

async fn run(config: Config) -> ExitCode {
    let (mut term, mut int) = match (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) {
        (Ok(t), Ok(i)) => (t, i),
        _ => {
            eprintln!("nightswatchdb: cannot install signal handlers");
            return ExitCode::FAILURE;
        }
    };
    let mut options = ServerOptions::new(&config.data_dir);
    options.otlp_grpc_addr = config.otlp_grpc_addr;
    options.api_addr = config.api_addr;
    options.engine.store = match nwdb_server::store::store_options(&config) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("nightswatchdb: {e}");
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
    eprintln!("nightswatchdb: {}", nwdb_server::limits::raise_open_files());
    eprintln!(
        "nightswatchdb {}: opening {}",
        env!("CARGO_PKG_VERSION"),
        config.data_dir.display()
    );
    if let (Some(url), Some(store)) = (&config.object_store, &options.engine.store) {
        eprintln!(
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
            eprintln!("nightswatchdb: cannot start: {e}");
            if e.to_string().contains("take_over") {
                eprintln!(
                    "nightswatchdb: the bucket belongs to another writer. To take it over, \
                     stopping that writer at its next commit and losing what it \
                     acknowledged after its last flush, pass --take-over (or set \
                     NWDB_TAKE_OVER=1)."
                );
            }
            if e.to_string().contains("discard_local_log") {
                eprintln!(
                    "nightswatchdb: this node was replaced by another writer. To delete its \
                     local log and parts and take the bucket back, pass --discard-local-log \
                     (a command-line flag only; no environment variable sets it)."
                );
            }
            if e.to_string().contains("accept_lost_log") {
                eprintln!(
                    "nightswatchdb: log files were lost. To start anyway and give up the \
                     records acknowledged since the last flush, pass --accept-lost-log \
                     (or set NWDB_ACCEPT_LOST_LOG=1)."
                );
            }
            if e.to_string().to_lowercase().contains("too many open files") {
                eprintln!(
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
    eprintln!(
        "recovered: {} parts, {} log records replayed, {} bytes buffered",
        s.parts,
        s.acked_lsn.saturating_sub(s.flushed_lsn),
        s.buffered_bytes
    );
    let endpoint = match config
        .pg_addr
        .map(|a| pg::start(a, server.engine().clone()))
    {
        Some(Err(e)) => {
            eprintln!("nightswatchdb: cannot start the PostgreSQL endpoint: {e}");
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
    eprintln!(
        "listening: OTLP gRPC on {}, HTTP API on {}{sql_note}",
        server.otlp_grpc_addr(),
        server.api_addr()
    );

    let fatal = tokio::select! {
        _ = term.recv() => { eprintln!("SIGTERM received, shutting down"); false }
        _ = int.recv() => { eprintln!("SIGINT received, shutting down"); false }
        () = server.fatal() => { eprintln!("fatal engine error, shutting down"); true }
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
        eprintln!("error during shutdown: {e}");
        failed = true;
    }
    if let Some(e) = fatal_error {
        // Last on purpose: this is what an operator reads first.
        if e.contains("another writer") {
            eprintln!("nightswatchdb: another writer owns the bucket, stopping: {e}");
        } else {
            eprintln!("nightswatchdb: stopped on a fatal engine error: {e}");
        }
    }
    if failed {
        ExitCode::FAILURE
    } else {
        eprintln!("shut down cleanly");
        ExitCode::SUCCESS
    }
}

/// Exits at once. Returning from `run` would wait for the engine's shutdown
/// thread, which is what the sender of the signal does not want to wait for.
fn quit_now(message: &str) -> ! {
    eprintln!("{message}");
    std::process::exit(130)
}
