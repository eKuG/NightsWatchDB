//! The PostgreSQL wire protocol (version 3.0) over [`Sql`].
//!
//! [`WireConfig::access`] says who is served. With credentials a client gives a token with the
//! read right as its password, and the token is checked again before each statement and every 30 s
//! while the session waits for its client; with a certificate a session exists only inside TLS; with
//! neither, everybody is served in clear.
//!
//! The messages are `pgwire`'s; the connection state machine is ours, because a streamed result needs
//! its own cancel, deadline and backpressure paths and the library only cancels the call that builds
//! a response. See the README of this crate for what is supported and the limits.

mod conn;
mod error;
mod types;

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nwdb_access::Access;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, oneshot, watch};
use tokio::task::JoinSet;

use crate::{Cancel, Sql};

use self::error::WireErr;

/// Everything `serve` needs.
#[derive(Clone)]
pub struct WireConfig {
    /// The engine that answers statements, with its limits.
    pub sql: Sql,
    /// The credentials and TLS of the server. Default: everybody is served, without TLS.
    pub access: Arc<Access>,
    /// Sessions at once; one more is refused with error 53300. Default 64.
    pub max_connections: usize,
    /// The longest message a client may send, start-up packet included (a start-up packet is also
    /// capped at 10,000 bytes, as in PostgreSQL). Default 4 MiB.
    pub max_message_bytes: usize,
    /// The longest text of one Query or Parse message, checked before the text is looked at; a longer
    /// one is refused with error 54000. Default 256 KiB.
    pub max_statement_bytes: usize,
    /// What the prepared statements and bound portals of all connections together may hold, in bytes
    /// (names, statement text, parameter values and a fixed charge for each). Each connection has an
    /// equal share, `max_stored_bytes / max_connections`, that no other connection can take; over its
    /// share Parse and Bind are refused with error 53200 until something is closed. Default 64 MiB.
    pub max_stored_bytes: usize,
    /// How long a client has to finish the start-up (before the first ReadyForQuery). Default 10 s.
    pub startup_timeout: Duration,
    /// How long `serve` waits for connections to end after the stop signal, before it drops them.
    /// Default 5 s.
    pub drain: Duration,
    /// How often the token of a session that waits for its client is checked again. Default 30 s, at
    /// least 1 ms, at most a day. Not a flag; tests shorten it.
    #[doc(hidden)]
    pub recheck: Duration,
}

impl WireConfig {
    /// The defaults, over `sql`.
    pub fn new(sql: Sql) -> Self {
        Self {
            sql,
            access: Access::open_to_all(),
            max_connections: 64,
            max_message_bytes: 4 << 20,
            max_statement_bytes: 256 << 10,
            max_stored_bytes: 64 << 20,
            startup_timeout: Duration::from_secs(10),
            drain: Duration::from_secs(5),
            recheck: Duration::from_secs(30),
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

/// A budget of bytes for what one connection keeps between messages: its share of `max_stored_bytes`.
pub(super) struct Budget {
    limit: usize,
    used: AtomicUsize,
}

/// Bytes taken from a [`Budget`]; they go back when it is dropped.
pub(super) struct Charge {
    budget: Arc<Budget>,
    bytes: usize,
}

impl Budget {
    fn take(self: &Arc<Self>, bytes: usize) -> Result<Charge, WireErr> {
        let mut used = self.used.load(Ordering::Relaxed);
        loop {
            if used.saturating_add(bytes) > self.limit {
                return Err(WireErr::new(
                    "53200",
                    format!(
                        "prepared statements and portals of this connection hold too much memory (at most {} bytes for each connection): close some",
                        self.limit
                    ),
                ));
            }
            match self.used.compare_exchange_weak(
                used,
                used + bytes,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Ok(Charge {
                        budget: self.clone(),
                        bytes,
                    });
                }
                Err(now) => used = now,
            }
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

struct Server {
    sql: Sql,
    access: Arc<Access>,
    max_message_bytes: usize,
    max_statement_bytes: usize,
    startup_timeout: Duration,
    recheck: Duration,
    /// One permit per session.
    sessions: Arc<Semaphore>,
    /// Live sessions by process id: the secret key and the cancel handle.
    registry: Mutex<HashMap<i32, (i32, Arc<Ctl>)>>,
    /// What the prepared statements and portals of one connection may hold.
    stored_share: usize,
    /// Sockets that have not got a session, oldest first, each with the way to close it and whether
    /// it has sent anything.
    fresh: Mutex<BTreeMap<u64, Fresh>>,
    max_fresh: usize,
    next_socket: AtomicU64,
}

/// A socket that has not got a session: the way to close it, and whether it has sent anything.
type Fresh = (oneshot::Sender<()>, Arc<AtomicBool>);

impl Server {
    /// A socket that has not got a session is not counted by `max_connections`. This caps how many
    /// such sockets exist, so a flood of silent connections cannot grow without bound: to make room
    /// for the new one, the oldest socket that has sent nothing is closed, and only when every one
    /// has sent something the oldest of all, so a client in the middle of its start-up is not turned
    /// away by silent sockets.
    fn admit(&self, kill: oneshot::Sender<()>, heard: Arc<AtomicBool>) -> u64 {
        let id = self.next_socket.fetch_add(1, Ordering::Relaxed);
        let mut fresh = self.fresh.lock().unwrap_or_else(|e| e.into_inner());
        fresh.insert(id, (kill, heard));
        while fresh.len() > self.max_fresh {
            let silent = fresh
                .iter()
                // Not the new one, which has had no time to send anything.
                .find(|(old, (_, heard))| **old != id && !heard.load(Ordering::Relaxed))
                .map(|(id, _)| *id);
            let evicted = match silent {
                Some(id) => fresh.remove(&id),
                None => fresh.pop_first().map(|(_, v)| v),
            };
            if let Some((kill, _)) = evicted {
                let _ = kill.send(());
            }
        }
        id
    }

    /// The socket has got its session or ended.
    fn settled(&self, id: u64) {
        self.fresh
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
    }
}

/// Turn TCP keepalive on, so that the system notices a peer that vanished without closing.
fn keepalive(socket: &TcpStream) {
    let ka = socket2::TcpKeepalive::new()
        .with_time(Duration::from_secs(60))
        .with_interval(Duration::from_secs(10));
    let _ = socket2::SockRef::from(socket).set_tcp_keepalive(&ka);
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
        access: config.access.clone(),
        max_message_bytes: config.max_message_bytes,
        max_statement_bytes: config.max_statement_bytes,
        startup_timeout: config.startup_timeout,
        // A timer cannot have a period of zero, one below its resolution would never rest, and one
        // that is too long goes past the end of the clock.
        recheck: config
            .recheck
            .clamp(Duration::from_millis(1), Duration::from_secs(86_400)),
        sessions: Arc::new(Semaphore::new(config.max_connections)),
        registry: Mutex::new(HashMap::new()),
        stored_share: config.max_stored_bytes / config.max_connections.max(1),
        fresh: Mutex::new(BTreeMap::new()),
        max_fresh: config.max_connections * 2 + 16,
        next_socket: AtomicU64::new(0),
    });
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut tasks = JoinSet::new();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            _ = &mut stop => break,
            Some(_) = tasks.join_next() => {}
            accepted = listener.accept() => match accepted {
                Ok((socket, peer)) => {
                    keepalive(&socket);
                    let (kill_tx, kill_rx) = oneshot::channel();
                    let heard = Arc::new(AtomicBool::new(false));
                    let id = server.admit(kill_tx, heard.clone());
                    let (server, stop) = (server.clone(), stop_rx.clone());
                    tasks.spawn(async move {
                        conn::run(server.clone(), socket, peer, stop, (id, heard), kill_rx).await;
                        server.settled(id);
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
