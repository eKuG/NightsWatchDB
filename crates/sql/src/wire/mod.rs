//! The PostgreSQL wire protocol (version 3.0, trust authentication, no TLS) over [`Sql`].
//!
//! The messages are `pgwire`'s; the connection state machine is ours, because a streamed result needs
//! its own cancel, deadline and backpressure paths and the library only cancels the call that builds
//! a response. See the README of this crate for what is supported and the limits.

mod conn;
mod error;
mod types;

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

use crate::{Cancel, Sql};

/// Everything `serve` needs.
#[derive(Clone)]
pub struct WireConfig {
    /// The engine that answers statements, with its limits.
    pub sql: Sql,
    /// Sessions at once; one more is refused with error 53300. Default 64.
    pub max_connections: usize,
    /// The longest message a client may send, start-up packet included (a start-up packet is also
    /// capped at 10,000 bytes, as in PostgreSQL). Default 16 MiB.
    pub max_message_bytes: usize,
    /// How long a client has to finish the start-up (before the first ReadyForQuery). Default 10 s.
    pub startup_timeout: Duration,
    /// How long `serve` waits for connections to end after the stop signal, before it drops them.
    /// Default 5 s.
    pub drain: Duration,
}

impl WireConfig {
    /// The defaults, over `sql`.
    pub fn new(sql: Sql) -> Self {
        Self {
            sql,
            max_connections: 64,
            max_message_bytes: 16 << 20,
            startup_timeout: Duration::from_secs(10),
            drain: Duration::from_secs(5),
        }
    }
}

/// What a connection lets the cancel path reach: the cancel handle of the statement it is running.
#[derive(Default)]
struct Ctl {
    cancel: Mutex<Option<Cancel>>,
}

impl Ctl {
    fn set(&self, cancel: Option<Cancel>) {
        *self.cancel.lock().unwrap_or_else(|e| e.into_inner()) = cancel;
    }

    fn fire(&self) {
        if let Some(c) = self
            .cancel
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            c.cancel();
        }
    }
}

struct Server {
    sql: Sql,
    max_message_bytes: usize,
    startup_timeout: Duration,
    /// One permit per session.
    sessions: Arc<Semaphore>,
    /// Live sessions by process id: the secret key and the cancel handle.
    registry: Mutex<HashMap<i32, (i32, Arc<Ctl>)>>,
}

/// Serve PostgreSQL clients on `listener` until `stop` resolves.
///
/// On stop no new connection is taken (the listener is dropped), every running statement is cancelled,
/// idle sessions get a termination notice (error 57P01), and the function waits up to
/// `config.drain` for them to end; sessions still open after that are dropped. It returns when
/// every connection is down.
pub async fn serve(
    listener: TcpListener,
    config: WireConfig,
    stop: impl Future<Output = ()> + Send,
) {
    let server = Arc::new(Server {
        sql: config.sql.clone(),
        max_message_bytes: config.max_message_bytes,
        startup_timeout: config.startup_timeout,
        sessions: Arc::new(Semaphore::new(config.max_connections)),
        registry: Mutex::new(HashMap::new()),
    });
    // A socket that has not started up yet holds no session. This caps how many such sockets exist,
    // so a flood of silent connections cannot grow without bound; the surplus is closed at once.
    let sockets = Arc::new(Semaphore::new(config.max_connections * 2 + 16));
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut tasks = JoinSet::new();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            _ = &mut stop => break,
            Some(_) = tasks.join_next() => {}
            accepted = listener.accept() => match accepted {
                Ok((socket, _)) => {
                    let Ok(permit) = sockets.clone().try_acquire_owned() else { continue };
                    let (server, stop) = (server.clone(), stop_rx.clone());
                    tasks.spawn(async move {
                        conn::run(server, socket, stop).await;
                        drop(permit);
                    });
                }
                // Out of file descriptors and the like: wait instead of spinning.
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    }
    drop(listener);
    let _ = stop_tx.send(true);
    let all_down = async { while tasks.join_next().await.is_some() {} };
    if tokio::time::timeout(config.drain, all_down).await.is_err() {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
}
