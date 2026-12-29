//! The NightsWatchDB server: an OTLP gRPC door for traces and a small HTTP
//! query API in front of [`nwdb_engine::Engine`]. See the README of this crate.
//!
//! [`Server::start`] opens the database, binds both listeners and returns
//! at once; tests start it on port 0 and read the bound addresses back.

// A line for the operator goes through `nwdb_core::say!`, which neither blocks
// nor panics.
#![cfg_attr(
    not(test),
    deny(clippy::print_stderr, clippy::print_stdout, clippy::dbg_macro)
)]

mod api;
pub mod config;
mod door;
pub mod limits;
mod series;
mod serve;
pub mod store;

/// Where a profile query that holds a permit calls its [`ProfileHook`]. For
/// tests.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProfileStage {
    /// Before the walk.
    Start,
    /// After each chunk of samples the walk reads; with a hook a chunk is one
    /// row.
    Chunk,
    /// After the walk, before the reply is written.
    Walked,
}

/// Called by a profile query with its stage and stop flag. For tests.
#[doc(hidden)]
pub type ProfileHook = Arc<dyn Fn(ProfileStage, &std::sync::atomic::AtomicBool) + Send + Sync>;

pub use door::{
    DECODE_FACTOR, DECODE_FIXED, LOGS_DECODE_FACTOR, MAX_MESSAGE, METRICS_DOOR_FACTOR,
    PROFILES_DOOR_FACTOR, ZSTD_DECODE_FIXED,
};
pub use series::Clock as SeriesClock;

use nwdb_access::Listener;
use nwdb_core::{Error, RecordDecoder, Result};
use nwdb_engine::{Engine, EngineOptions};
use nwdb_otlp::{
    LogDecoder, MetricDecoder, OtlpSplitter, ProfileDecoder, RECORD_TAG_OTLP_LOGS,
    RECORD_TAG_OTLP_METRICS, RECORD_TAG_OTLP_PROFILES, RECORD_TAG_OTLP_TRACES, TraceDecoder,
};
use std::net::SocketAddr;
use std::os::unix::fs::DirBuilderExt;

use hyper::body::Incoming;
use hyper::service::{Service, service_fn};
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinHandle;

/// How often [`Server::fatal`] looks at the engine's fatal flag.
const FATAL_CHECK: Duration = Duration::from_secs(1);
/// The least of [`ServerOptions::otlp_recheck`] and its grace: at zero every
/// connection would look at its tokens without a pause.
const MIN_RECHECK: Duration = Duration::from_millis(10);

/// Settings of [`Server::start`].
pub struct ServerOptions {
    /// The storage engine's settings, including the data directory.
    pub engine: EngineOptions,
    /// Listen address of the OTLP gRPC door.
    pub otlp_grpc_addr: SocketAddr,
    /// Listen address of the HTTP query API.
    pub api_addr: SocketAddr,
    /// Bytes of export requests that may be read, decoded or waiting for the
    /// log at one time. Default 512 MiB; the README says what it bounds.
    pub max_inflight_bytes: usize,
    /// Host names the API answers to besides `localhost` and IP address
    /// literals, which it always answers to. Default none.
    pub api_allowed_hosts: Vec<String>,
    /// How long shutdown waits for open connections before it drops them.
    /// Default 5 s.
    pub drain_timeout: Duration,
    /// How long a sender may send nothing in the middle of an export before
    /// the call fails. Default 20 s.
    pub stall_timeout: Duration,
    /// How long a sender has to deliver a whole export message, counted from
    /// the moment its budget is taken. Default 30 s. The time after the
    /// request is handed to the engine is not counted.
    pub receive_timeout: Duration,
    /// How long an export waits for a call slot or for budget before it is
    /// refused with `UNAVAILABLE`. Default 5 s.
    pub budget_wait: Duration,
    /// Export calls in progress at once, from before their first byte is
    /// read until they end. Default 256.
    pub max_calls: usize,
    /// How long an API response may make no progress on the socket (the
    /// client does not read) before the connection is closed. Default 30 s.
    pub api_write_timeout: Duration,
    /// Largest request body the API accepts, in bytes. Default 1 MiB.
    pub api_max_body_bytes: usize,
    /// How long a sender has to deliver a whole request body to the API,
    /// counted from the moment the request has its slot. Default 30 s.
    pub api_body_timeout: Duration,
    /// Open connections the OTLP door serves at once. Default 1024.
    pub otlp_max_connections: usize,
    /// Open connections the API serves at once. Default 256.
    pub api_max_connections: usize,
    /// OpenTelemetry Arrow streams open at once, all connections together.
    /// One more asks the open stream that has owed no status the longest to
    /// end, and is refused with `UNAVAILABLE` if no place is free within
    /// `budget_wait`. Default 64.
    pub max_arrow_streams: usize,
    /// Bytes of dictionaries all Arrow streams hold together; one stream may
    /// hold all of it. Default 256 MiB.
    pub arrow_dictionary_bytes: usize,
    /// Batches of one Arrow stream that may wait for their status; the door
    /// reads no further message of the stream until a status has been sent.
    /// Default 32.
    pub arrow_max_unacked: usize,
    /// How long an Arrow stream may be silent between messages before it is
    /// ended with status OK. Default 60 s.
    pub arrow_idle_timeout: Duration,
    /// How long an Arrow stream is read before it is ended with status OK.
    /// Default 10 min.
    pub arrow_max_age: Duration,
    /// The size an Arrow batch is cut into to be stored, as OTLP requests of
    /// whole rows. Default 4 MiB.
    pub arrow_request_bytes: usize,
    /// The most bytes of OTLP requests one Arrow batch is stored as; a larger
    /// batch is refused before any of it is stored. Default 256 MiB.
    pub arrow_batch_bytes: usize,
    /// The most spans one graph or entities query walks. Default 20,000,000.
    pub graph_max_spans: u64,
    /// How long one graph or entities query may run before it is stopped.
    /// Default 30 s. Not a flag; tests shorten it.
    pub graph_deadline: Duration,
    /// Tests only: while set, a graph query that holds the gate waits before
    /// it walks, until the flag is cleared or its deadline passes. Default
    /// clear.
    #[doc(hidden)]
    pub graph_pause: Arc<std::sync::atomic::AtomicBool>,
    /// How long one profile query may run before it is stopped. Default 30 s.
    /// Not a flag; tests shorten it.
    pub profile_deadline: Duration,
    /// Tests only: called by a profile query that holds a permit. Default
    /// none.
    #[doc(hidden)]
    pub profile_hook: Option<ProfileHook>,
    /// The credentials and TLS of the OTLP door and the API. Default:
    /// everybody is served, without TLS.
    pub access: Arc<nwdb_access::Access>,
    /// Connections of the OTLP door that have had no accepted request yet.
    /// Only with credentials. Default 256.
    pub otlp_max_unaccepted: usize,
    /// Connections of the API that have had no accepted request yet. Only
    /// with credentials. Default 64.
    pub api_max_unaccepted: usize,
    /// How long a connection may be open before its first accepted request.
    /// Only with credentials. Default 10 s.
    pub first_request_timeout: Duration,
    /// How often a connection of the OTLP door or of the API looks whether the
    /// tokens of its open calls and of its last accepted one are still valid;
    /// when none is, the connection ends. Only with credentials. Default 30 s,
    /// at least 10 ms. Not a flag; tests shorten it.
    #[doc(hidden)]
    pub otlp_recheck: Duration,
    /// How long such a connection waits for its open calls before it is
    /// dropped. Default 60 s, at least 10 ms. It is longer than the waits of a
    /// unary call, so that a lawful one is answered: `receive_timeout`, and
    /// `budget_wait` for its slot, for the bytes-read pool and at most twice
    /// for the decoding pool. Not a flag; tests shorten it.
    #[doc(hidden)]
    pub otlp_recheck_grace: Duration,
    /// The most metric series that are stored; 0 is no cap. Default
    /// 1,000,000.
    pub max_series: u64,
    /// The most series of one metric; `None` is a quarter of `max_series`.
    pub max_series_per_metric: Option<u64>,
    /// Tests only: the time the series cap reads. Default the system's time of
    /// now plus what elapses, whatever the system's clock is set to later.
    #[doc(hidden)]
    pub series_clock: series::Clock,
}

impl ServerOptions {
    /// The defaults of the binary: loopback addresses, 512 MiB in flight, and
    /// the OTLP splitter, so that repeated text is stored once per part.
    pub fn new(data_dir: impl Into<std::path::PathBuf>) -> Self {
        let mut engine = EngineOptions::new(data_dir);
        engine.splitter = Some(Arc::new(OtlpSplitter::default()));
        Self {
            engine,
            otlp_grpc_addr: SocketAddr::from(([127, 0, 0, 1], 4317)),
            api_addr: SocketAddr::from(([127, 0, 0, 1], 4320)),
            max_inflight_bytes: 512 * 1024 * 1024,
            api_allowed_hosts: Vec::new(),
            drain_timeout: Duration::from_secs(5),
            stall_timeout: Duration::from_secs(20),
            receive_timeout: Duration::from_secs(30),
            budget_wait: Duration::from_secs(5),
            max_calls: 256,
            api_write_timeout: Duration::from_secs(30),
            api_max_body_bytes: 1024 * 1024,
            api_body_timeout: Duration::from_secs(30),
            otlp_max_connections: 1024,
            api_max_connections: 256,
            max_arrow_streams: 64,
            arrow_dictionary_bytes: 256 * 1024 * 1024,
            arrow_max_unacked: 32,
            arrow_idle_timeout: Duration::from_secs(60),
            arrow_max_age: Duration::from_secs(600),
            arrow_request_bytes: 4 * 1024 * 1024,
            arrow_batch_bytes: 256 * 1024 * 1024,
            graph_max_spans: 20_000_000,
            graph_deadline: Duration::from_secs(30),
            graph_pause: Arc::default(),
            profile_deadline: Duration::from_secs(30),
            profile_hook: None,
            access: nwdb_access::Access::open_to_all(),
            otlp_max_unaccepted: 256,
            api_max_unaccepted: 64,
            first_request_timeout: Duration::from_secs(10),
            otlp_recheck: Duration::from_secs(30),
            otlp_recheck_grace: Duration::from_secs(60),
            max_series: series::MAX_SERIES,
            max_series_per_metric: None,
            series_clock: series::steady(std::time::SystemTime::now()),
        }
    }
}

/// A running server.
pub struct Server {
    engine: Engine,
    otlp_grpc_addr: SocketAddr,
    api_addr: SocketAddr,
    stop: watch::Sender<bool>,
    fatal: Arc<Notify>,
    door: Arc<door::Shared>,
    grpc: JoinHandle<()>,
    api: JoinHandle<()>,
    /// Held by the graph or entities query in flight, if any.
    graph_gate: Arc<Semaphore>,
    /// Held by the profile queries in flight, one permit each.
    profile_gate: Arc<Semaphore>,
}

impl Server {
    /// Opens (and if needed recovers) the database, then starts both
    /// listeners.
    pub async fn start(options: ServerOptions) -> Result<Server> {
        let limits = options.engine.batch_limits;
        let traces = TraceDecoder::new(limits);
        let logs = LogDecoder::new(limits);
        let metrics = MetricDecoder::new(limits);
        let profiles = ProfileDecoder::new(limits);
        let data_dir = options.engine.data_dir.clone();
        let engine = tokio::task::spawn_blocking(move || {
            // Trace content is private: a directory this process creates is
            // for its own user only. An existing one is left as it is.
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&data_dir)?;
            Engine::open(
                options.engine,
                vec![
                    (
                        RECORD_TAG_OTLP_TRACES,
                        Arc::new(traces) as Arc<dyn RecordDecoder>,
                    ),
                    (
                        RECORD_TAG_OTLP_LOGS,
                        Arc::new(logs) as Arc<dyn RecordDecoder>,
                    ),
                    (
                        RECORD_TAG_OTLP_METRICS,
                        Arc::new(metrics) as Arc<dyn RecordDecoder>,
                    ),
                    (
                        RECORD_TAG_OTLP_PROFILES,
                        Arc::new(profiles) as Arc<dyn RecordDecoder>,
                    ),
                ],
            )
        })
        .await
        .map_err(Error::other)??;

        // Half of the budget counts bytes read from the network, half the
        // memory for expanding and decoding them (see the README).
        let budget = options.max_inflight_bytes.clamp(2, u32::MAX as usize);
        let (wire_cap, work_cap) = (budget / 2, budget - budget / 2);
        let fatal = Arc::new(Notify::new());
        let (stop, stopped) = watch::channel(false);
        let drain = options.drain_timeout;

        let listener = TcpListener::bind(options.otlp_grpc_addr).await?;
        let otlp_grpc_addr = listener.local_addr()?;
        let calls_cap = options.max_calls.max(1);
        let streams_cap = options.max_arrow_streams.max(1);
        let dicts_cap = options.arrow_dictionary_bytes.min(u32::MAX as usize);
        let series = Arc::new(series::SeriesCap::new(
            options.max_series,
            options.max_series_per_metric,
            options.series_clock.clone(),
        ));
        let shared = Arc::new(door::Shared {
            engine: engine.clone(),
            traces,
            logs,
            metrics,
            profiles,
            wire: Arc::new(Semaphore::new(wire_cap)),
            wire_cap,
            work: Arc::new(Semaphore::new(work_cap)),
            work_cap,
            fatal: fatal.clone(),
            stall: options.stall_timeout,
            receive: options.receive_timeout,
            budget_wait: options.budget_wait,
            calls: Arc::new(Semaphore::new(calls_cap)),
            calls_cap,
            stop: stopped.clone(),
            streams: Arc::new(Semaphore::new(streams_cap)),
            streams_cap,
            dicts: Arc::new(Semaphore::new(dicts_cap)),
            dicts_cap,
            max_unacked: options.arrow_max_unacked.max(1),
            idle: options.arrow_idle_timeout,
            max_age: options.arrow_max_age,
            request_bytes: options.arrow_request_bytes.max(1),
            batch_bytes: options.arrow_batch_bytes,
            arrow: Default::default(),
            series: series.clone(),
            access: options.access.clone(),
        });
        let door_state = shared.clone();
        let arrow_counts = shared.arrow.counts.clone();
        // New connections are limited only when a token is needed.
        let first = |places| {
            options.access.required().then_some(serve::FirstRequest {
                places,
                limit: options.first_request_timeout,
            })
        };
        let h2 = serve::h2_builder();
        let access = options.access.clone();
        let every = options.otlp_recheck.max(MIN_RECHECK);
        let grace = options.otlp_recheck_grace.max(MIN_RECHECK);
        let grpc = tokio::spawn(serve::run(
            listener,
            options.otlp_max_connections,
            first(options.otlp_max_unaccepted),
            stopped.clone(),
            drain,
            move |sock, peer, mut stop| {
                let (h2, access, shared) = (h2.clone(), access.clone(), shared.clone());
                async move {
                    let shutdown = serve::stopped(&mut stop);
                    let Ok(io) = access.accept(sock, Listener::Otlp, shutdown).await else {
                        return;
                    };
                    let tokens = serve::Tokens {
                        peer: &peer,
                        access: &access,
                        listener: Listener::Otlp,
                        every,
                        grace,
                    };
                    let service = service_fn(|req| door::handle(shared.clone(), peer.clone(), req));
                    let conn = h2.serve_connection(TokioIo::new(io), service);
                    serve::drive(conn, stop, tokens, |c| c.graceful_shutdown()).await;
                }
            },
        ));

        let graph_gate = Arc::new(Semaphore::new(1));
        let profile_gate = Arc::new(Semaphore::new(api::PROFILE_PERMITS));
        let listener = TcpListener::bind(options.api_addr).await?;
        let api_addr = listener.local_addr()?;
        let hosts = api::HostCheck::new(&options.api_allowed_hosts);
        let service = TowerToHyperService::new(api::router(
            engine.clone(),
            fatal.clone(),
            api::ApiSettings {
                hosts,
                body: api::BodyLimits {
                    max: options.api_max_body_bytes,
                    timeout: options.api_body_timeout,
                },
                arrow: arrow_counts,
                graph: api::GraphSettings {
                    max_spans: options.graph_max_spans,
                    deadline: options.graph_deadline,
                    pause: options.graph_pause.clone(),
                    shutdown: stop.subscribe(),
                    gate: graph_gate.clone(),
                },
                profiles: api::ProfileSettings {
                    deadline: options.profile_deadline,
                    hook: options.profile_hook.clone(),
                    shutdown: stop.subscribe(),
                    gate: profile_gate.clone(),
                },
                access: options.access.clone(),
                series,
            },
        ));
        let h1 = serve::h1_builder();
        let write_timeout = options.api_write_timeout;
        let access = options.access.clone();
        let api = tokio::spawn(serve::run(
            listener,
            options.api_max_connections,
            first(options.api_max_unaccepted),
            stopped,
            drain,
            move |sock, peer, mut stop| {
                let (h1, access, service) = (h1.clone(), access.clone(), service.clone());
                async move {
                    let shutdown = serve::stopped(&mut stop);
                    let Ok(io) = access.accept(sock, Listener::Api, shutdown).await else {
                        return;
                    };
                    let io = serve::TimedWrite::new(TokioIo::new(io), write_timeout);
                    let tokens = serve::Tokens {
                        peer: &peer,
                        access: &access,
                        listener: Listener::Api,
                        every,
                        grace,
                    };
                    let service = service_fn(|mut req: http::Request<Incoming>| {
                        req.extensions_mut().insert(peer.clone());
                        service.call(req)
                    });
                    let conn = h1.serve_connection(io, service);
                    serve::drive(conn, stop, tokens, |c| c.graceful_shutdown()).await;
                }
            },
        ));

        Ok(Server {
            engine,
            otlp_grpc_addr,
            api_addr,
            stop,
            fatal,
            door: door_state,
            grpc,
            api,
            graph_gate,
            profile_gate,
        })
    }

    /// Free and total units of what the door shares between calls, in this
    /// order: call slots, the bytes-read pool, the decoding pool, the
    /// dictionary pool of Arrow streams and the Arrow streams. For tests that
    /// check that everything is given back.
    #[doc(hidden)]
    pub fn door_room(&self) -> [(usize, usize); 5] {
        self.door.room()
    }

    /// The bound address of the OTLP gRPC door.
    pub fn otlp_grpc_addr(&self) -> SocketAddr {
        self.otlp_grpc_addr
    }

    /// The bound address of the HTTP API.
    pub fn api_addr(&self) -> SocketAddr {
        self.api_addr
    }

    /// The engine, for statistics.
    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// Completes when a request met a fatal engine error. The caller should
    /// then [`shutdown`](Self::shutdown) and exit with a failure so that a
    /// supervisor restarts the process and recovery runs.
    pub async fn fatal(&self) {
        // A request that meets the error says so at once. An error in the
        // background (a flush) has no request to tell, so the flag is looked
        // at once a second as well.
        let mut tick = tokio::time::interval(FATAL_CHECK);
        loop {
            tokio::select! {
                () = self.fatal.notified() => return,
                _ = tick.tick() => if self.engine.stats().fatal { return },
            }
        }
    }

    /// Stops accepting and asks open connections to finish. After
    /// [`ServerOptions::drain_timeout`] the ones still open are dropped, so
    /// this always returns. A graph or entities walk in flight is stopped, and
    /// the engine is closed only after it has ended, which takes at most one
    /// stop check of the walk (see the README, "Entity graph"). Profile
    /// queries in flight are stopped and waited for in the same way. Then it
    /// flushes and closes the engine. Returns the first error met.
    pub async fn shutdown(self) -> Result<()> {
        let _ = self.stop.send(true);
        let mut first = None;
        for task in [self.grpc, self.api] {
            if let Err(e) = task.await {
                first.get_or_insert(Error::other(e));
            }
        }
        // A graph or entities walk is told to stop by the same signal; it
        // ends at its next stop check. The engine is closed after that.
        let _ = self.graph_gate.acquire().await;
        let _ = self
            .profile_gate
            .acquire_many(api::PROFILE_PERMITS as u32)
            .await;
        let engine = self.engine;
        let closed = tokio::task::spawn_blocking(move || engine.shutdown())
            .await
            .map_err(Error::other)
            .and_then(|r| r);
        match (first, closed) {
            (Some(e), _) | (None, Err(e)) => Err(e),
            (None, Ok(())) => Ok(()),
        }
    }
}
