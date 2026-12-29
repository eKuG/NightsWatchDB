//! The accept loop both listeners share, and the connection settings of each
//! protocol. The gRPC door speaks HTTP/2 only and the API HTTP/1.1 only, both
//! inside TLS when a certificate is configured. With credentials, a connection
//! that has had no accepted request yet is new, and new connections are limited
//! in number and in time, so that those without a token cannot keep the others
//! out. For the same reason a door connection ends when its token is removed.

use http::HeaderMap;
use http::header::AUTHORIZATION;
use hyper::rt::{Read, ReadBufCursor, Write};
use hyper::server::conn::{http1, http2};
use hyper_util::rt::{TokioExecutor, TokioTimer};
use nwdb_access::{Access, Listener, Pass};
use std::collections::VecDeque;
use std::future::Future;
use std::io::{self, IoSlice, Write as _};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Sleep;

/// Concurrent streams one door connection may have open.
const MAX_STREAMS: u32 = 64;
/// Largest header list a door request may carry.
const MAX_HEADER_LIST: u32 = 16 * 1024;
/// Per-stream and per-connection flow-control window. Bytes a sender has
/// pushed but the door has not read yet are bounded by this, so it is kept
/// small: the byte budget only counts what the door has chosen to read. The
/// connection's window is shared by its streams, so a connection holds at
/// most this much unread data, however many streams it has.
const WINDOW: u32 = 128 * 1024;
/// Largest HTTP/2 frame a client may send (the protocol's smallest).
const FRAME: u32 = 16 * 1024;
const PING_INTERVAL: Duration = Duration::from_secs(30);
const PING_TIMEOUT: Duration = Duration::from_secs(10);
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Settings of a door connection (HTTP/2).
pub(crate) fn h2_builder() -> http2::Builder<TokioExecutor> {
    let mut b = http2::Builder::new(TokioExecutor::new());
    b.timer(TokioTimer::new())
        .max_concurrent_streams(MAX_STREAMS)
        .max_header_list_size(MAX_HEADER_LIST)
        .max_frame_size(FRAME)
        .adaptive_window(false)
        .initial_stream_window_size(WINDOW)
        .initial_connection_window_size(WINDOW)
        .keep_alive_interval(PING_INTERVAL)
        .keep_alive_timeout(PING_TIMEOUT);
    b
}

/// Settings of an API connection (HTTP/1.1).
pub(crate) fn h1_builder() -> http1::Builder {
    let mut b = http1::Builder::new();
    b.timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT);
    b
}

/// Drives one connection. When `stop` fires it asks the connection to finish
/// what it is doing and keeps driving it; the accept loop aborts it if that
/// takes too long. When `revoked` completes it asks the same, and drops the
/// connection if it is still there after the time `revoked` completed with.
pub(crate) async fn drive<C>(
    conn: C,
    mut stop: watch::Receiver<bool>,
    revoked: impl Future<Output = Duration>,
    graceful: impl FnOnce(Pin<&mut C>),
) where
    C: Future<Output = hyper::Result<()>>,
{
    let mut conn = pin!(conn);
    tokio::select! {
        _ = conn.as_mut() => return,
        _ = stopped(&mut stop) => graceful(conn.as_mut()),
        grace = revoked => {
            graceful(conn.as_mut());
            let _ = tokio::time::timeout(grace, conn).await;
            return;
        }
    }
    let _ = conn.await;
}

/// The limits of new connections, those that have had no accepted request.
pub(crate) struct FirstRequest {
    /// New connections open at once; cut to half of all connections.
    pub places: usize,
    /// How long a connection may stay new.
    pub limit: Duration,
}

/// The states of a [`Peer`]. It leaves `NEW` once and stays where it went.
const NEW: u8 = 0;
const ACCEPTED: u8 = 1;
const ENDED: u8 = 2;

/// One connection, as its requests see it.
pub(crate) struct Peer {
    pub addr: SocketAddr,
    state: AtomicU8,
    /// Told to close the connection while it is new.
    close: Notify,
    /// The pass of the last accepted call, if the listener keeps it.
    pass: Mutex<Option<Pass>>,
}

impl Peer {
    fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            state: AtomicU8::new(NEW),
            close: Notify::new(),
            pass: Mutex::new(None),
        }
    }

    /// A request has passed the check. May be called often. `false` when the
    /// connection was closed as a new one before that: the request must then
    /// do nothing, because its sender sees a lost connection and sends it
    /// again.
    #[must_use]
    pub(crate) fn accepted(&self) -> bool {
        self.leave_new(ACCEPTED) || self.is(ACCEPTED)
    }

    /// Keeps the pass of an accepted call for [`Peer::revoked`].
    pub(crate) fn keep(&self, pass: Pass) {
        *self.pass.lock().unwrap_or_else(|e| e.into_inner()) = Some(pass);
    }

    /// Completes when the token of the last accepted call of the door is no
    /// longer valid. Looks at it `every` so often; without credentials never.
    pub(crate) async fn revoked(&self, access: &Access, every: Duration) {
        if !access.required() {
            return std::future::pending().await;
        }
        let gone = |pass| {
            access
                .check_again(&pass, Listener::Otlp, self.addr)
                .is_err()
        };
        loop {
            tokio::time::sleep(every).await;
            let pass = self.pass.lock().unwrap_or_else(|e| e.into_inner()).clone();
            if pass.is_some_and(gone) {
                return;
            }
        }
    }

    fn is(&self, state: u8) -> bool {
        self.state.load(Ordering::Relaxed) == state
    }

    /// Whether this call took the connection out of the new ones. A request
    /// that is accepted and a close that happen at once cannot both win.
    fn leave_new(&self, to: u8) -> bool {
        self.state
            .compare_exchange(NEW, to, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    /// Completes when the connection is to be closed as a new one: it was told
    /// to, or it is not accepted after `limit`.
    async fn closed_as_new(&self, limit: Duration) {
        tokio::select! {
            () = self.close.notified() => {}
            () = tokio::time::sleep(limit) => {
                // Only an accepted one stays open. One that is told to close
                // at this moment is no longer new either.
                self.leave_new(ENDED);
                if self.is(ACCEPTED) {
                    std::future::pending::<()>().await;
                }
            }
        }
    }
}

/// The token of a request: exactly one `Authorization` header that carries
/// one. With `basic` also as the password of Basic. Without credentials nobody
/// asks for it, so the header is not looked at.
pub(crate) fn token(access: &Access, headers: &HeaderMap, basic: bool) -> Option<Vec<u8>> {
    if !access.required() {
        return None;
    }
    let mut all = headers.get_all(AUTHORIZATION).iter();
    let (Some(value), None) = (all.next(), all.next()) else {
        return None;
    };
    nwdb_access::token_of(value.as_bytes(), basic)
}

/// One of the places of `max_connections`; `None` when `stop` fires first.
async fn place(
    slots: &Arc<Semaphore>,
    stop: &mut watch::Receiver<bool>,
) -> Option<OwnedSemaphorePermit> {
    tokio::select! {
        slot = slots.clone().acquire_owned() => slot.ok(),
        _ = stopped(stop) => None,
    }
}

/// Accepts connections until `stop` fires, running `serve` for each. At most
/// `max_connections` are open at once; the others wait in the kernel's accept
/// queue. After `stop` it waits up to `drain` for the open connections to
/// finish, then aborts them, so it always returns.
///
/// With `first`, a connection that stays new for `first.limit` is closed, and
/// when one arrives while `first.places` are new, or while no place is free,
/// the oldest new one is closed. To see it arrive it is accepted before it has
/// a place, so one connection more than `max_connections` may be open, which is
/// not served until it has one.
pub(crate) async fn run<F, Fut>(
    listener: TcpListener,
    max_connections: usize,
    first: Option<FirstRequest>,
    mut stop: watch::Receiver<bool>,
    drain: Duration,
    serve: F,
) where
    F: Fn(TcpStream, Arc<Peer>, watch::Receiver<bool>) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let slots = Arc::new(Semaphore::new(max_connections.max(1)));
    let mut conns = JoinSet::new();
    // At most half, so that connections without a token never hold more.
    let first = first.map(|f| FirstRequest {
        places: f.places.min(max_connections / 2).max(1),
        ..f
    });
    // The new connections, the oldest first. Pruned on each accept, so it is
    // never longer than the places.
    let mut new: VecDeque<Arc<Peer>> = VecDeque::new();
    loop {
        let mut slot = None;
        if first.is_none() {
            // Wait for a free slot before accepting, so that connections over
            // the limit stay in the queue instead of being open and idle here.
            slot = place(&slots, &mut stop).await;
            if slot.is_none() {
                break;
            }
        }
        let (sock, addr) = tokio::select! {
            r = listener.accept() => match r {
                Ok(accepted) => accepted,
                Err(e) => {
                    // Typically out of file descriptors; do not spin. A line
                    // that cannot be written is no reason to end the loop.
                    let _ = writeln!(io::stderr(), "accept failed: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
            _ = stopped(&mut stop) => break,
        };
        let _ = sock.set_nodelay(true);
        let peer = Arc::new(Peer::new(addr));
        if let Some(first) = &first {
            new.retain(|p| p.is(NEW));
            // One arrival closes one connection. One that has its first
            // request accepted at this moment is passed over.
            while new.len() >= first.places || slots.available_permits() == 0 {
                let Some(oldest) = new.pop_front() else { break };
                if oldest.leave_new(ENDED) {
                    oldest.close.notify_one();
                    break;
                }
            }
            new.push_back(peer.clone());
            slot = place(&slots, &mut stop).await;
            if slot.is_none() {
                break;
            }
        }
        let conn = serve(sock, peer.clone(), stop.clone());
        let limit = first.as_ref().map(|first| first.limit);
        conns.spawn(async move {
            match limit {
                None => conn.await,
                Some(limit) => {
                    // Dropping the connection closes it, also in its handshake.
                    tokio::select! {
                        () = conn => {}
                        () = peer.closed_as_new(limit) => {}
                    }
                    // Off the list of the new ones. A call of the door is a
                    // task of its own: one that gets to its check only now is
                    // not carried out.
                    peer.leave_new(ENDED);
                }
            }
            drop(slot);
        });
        while conns.try_join_next().is_some() {}
    }
    drop(listener);
    let drained =
        tokio::time::timeout(drain, async { while conns.join_next().await.is_some() {} }).await;
    if drained.is_err() {
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    }
}

/// Completes when `stop` fires or its sender is gone. A function of its own so
/// that the watch guard is not held across an await.
pub(crate) async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|s| *s).await;
}

/// A connection whose writes stop making progress for `limit` fails with
/// `TimedOut`, which makes hyper drop the connection and everything its
/// response holds. A client that asks for a large response and never reads it
/// would otherwise keep it, and what produces it, for as long as it likes.
/// Reads are not limited here.
pub(crate) struct TimedWrite<T> {
    inner: T,
    limit: Duration,
    /// Running while a write or flush is waiting for the socket.
    timer: Option<Pin<Box<Sleep>>>,
}

impl<T> TimedWrite<T> {
    pub(crate) fn new(inner: T, limit: Duration) -> Self {
        Self {
            inner,
            limit,
            timer: None,
        }
    }

    /// Starts the timer when `r` is pending, stops it when not, and turns a
    /// pending result into an error once the timer has run out.
    fn watch<R>(&mut self, cx: &mut Context<'_>, r: Poll<io::Result<R>>) -> Poll<io::Result<R>> {
        if r.is_ready() {
            self.timer = None;
            return r;
        }
        let limit = self.limit;
        let timer = self
            .timer
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        if timer.as_mut().poll(cx).is_ready() {
            self.timer = None;
            return Poll::Ready(Err(io::Error::from(io::ErrorKind::TimedOut)));
        }
        Poll::Pending
    }
}

impl<T: Read + Unpin> Read for TimedWrite<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: Write + Unpin> Write for TimedWrite<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let r = Pin::new(&mut this.inner).poll_write(cx, buf);
        this.watch(cx, r)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let r = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.watch(cx, r)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let r = Pin::new(&mut this.inner).poll_flush(cx);
        this.watch(cx, r)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let r = Pin::new(&mut this.inner).poll_shutdown(cx);
        this.watch(cx, r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Server, ServerOptions, api, door};
    use bytes::Bytes;
    use http::Request;
    use http::header::{CONTENT_TYPE, HOST};
    use http_body_util::{BodyExt, Full};
    use hyper::service::{Service as _, service_fn};
    use hyper_util::rt::TokioIo;
    use hyper_util::service::TowerToHyperService;
    use nwdb_access::{Secret, Settings};
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use prost::Message;

    /// A connection that went from new to `state`.
    fn peer(state: u8) -> Arc<Peer> {
        let peer = Peer::new(([127, 0, 0, 1], 1).into());
        assert!(peer.leave_new(state));
        Arc::new(peer)
    }

    #[test]
    fn a_connection_is_accepted_or_closed_as_new_and_stays_so() {
        let p = peer(NEW);
        assert!(p.accepted());
        assert!(!p.leave_new(ENDED), "closed after its first request");
        assert!(p.accepted(), "the second request");
        let p = peer(ENDED);
        assert!(!p.accepted());
        assert!(!p.accepted(), "the second request");
    }

    /// The accept loop tells a connection to close in two steps, and the limit
    /// may be reached between them.
    #[tokio::test]
    async fn a_connection_told_to_close_at_its_limit_is_closed() {
        let closed = async |state| {
            let p = peer(state);
            let closed = p.closed_as_new(Duration::ZERO);
            tokio::time::timeout(Duration::from_millis(500), closed).await
        };
        assert!(closed(NEW).await.is_ok());
        assert!(closed(ENDED).await.is_ok(), "it holds its place for ever");
        assert!(closed(ACCEPTED).await.is_err());
    }

    #[test]
    fn the_header_is_looked_at_only_when_a_token_is_needed() {
        const TOKEN: &str = "0123456789abcdef0123456789abcdef";
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, format!("Bearer {TOKEN}").parse().unwrap());
        assert_eq!(token(&Access::open_to_all(), &headers, true), None);
        let access = Access::open(&Settings {
            auth_file: None,
            token: Some(Secret::new(TOKEN.into())),
            tls: None,
        })
        .unwrap();
        let found = token(&access, &headers, true);
        assert_eq!(found.as_deref(), Some(TOKEN.as_bytes()));
    }

    /// A request that gets to its check when its connection has just been
    /// closed as a new one is not carried out. Its sender sees a lost
    /// connection and sends it again, and it must not be stored twice.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_that_lost_against_the_close_stores_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut o = ServerOptions::new(dir.path());
        o.otlp_grpc_addr = ([127, 0, 0, 1], 0).into();
        o.api_addr = ([127, 0, 0, 1], 0).into();
        let server = Server::start(o).await.unwrap();
        let stored = || server.engine.stats().records_ingested;

        let span = Span {
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: 2_000_000_000,
            ..Default::default()
        };
        let request = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![span],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mut message = vec![0];
        message.extend_from_slice(&(request.encoded_len() as u32).to_be_bytes());
        request.encode(&mut message).unwrap();
        let message = Bytes::from(message);
        for (state, code, records) in [(ENDED, "14", 0), (NEW, "0", 1)] {
            let (near, far) = tokio::io::duplex(1 << 16);
            let (shared, peer) = (server.door.clone(), peer(state));
            let service = service_fn(move |r| door::handle(shared.clone(), peer.clone(), r));
            tokio::spawn(h2_builder().serve_connection(TokioIo::new(far), service));
            let (mut send, conn) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(near))
                    .await
                    .unwrap();
            tokio::spawn(conn);
            let path = "/opentelemetry.proto.collector.trace.v1.TraceService/Export";
            let request = Request::post(format!("http://localhost{path}"))
                .header(CONTENT_TYPE, "application/grpc")
                .body(Full::new(message.clone()))
                .unwrap();
            let (parts, body) = send.send_request(request).await.unwrap().into_parts();
            let trailers = body.collect().await.unwrap().trailers().cloned();
            let status = parts.headers.get("grpc-status").cloned();
            let status = status.or_else(|| trailers?.get("grpc-status").cloned());
            assert_eq!(status.unwrap(), code);
            assert_eq!(stored(), records, "status {code}");
        }

        let router = api::router(
            server.engine.clone(),
            Arc::new(Notify::new()),
            api::ApiSettings {
                hosts: api::HostCheck::new(&[]),
                body: api::BodyLimits {
                    max: 1000,
                    timeout: Duration::from_secs(10),
                },
                arrow: Default::default(),
                graph: api::GraphSettings {
                    max_spans: 1,
                    deadline: Duration::ZERO,
                    pause: Default::default(),
                    shutdown: watch::channel(false).1,
                    gate: Arc::new(Semaphore::new(1)),
                },
                profiles: api::ProfileSettings {
                    deadline: Duration::ZERO,
                    hook: None,
                    shutdown: watch::channel(false).1,
                    gate: Arc::new(Semaphore::new(1)),
                },
                access: Access::open_to_all(),
                series: server.door.series.clone(),
            },
        );
        let router = TowerToHyperService::new(router);
        let body = r#"{"annotations":[{"trace_id":"01010101010101010101010101010101","name":"quality","source":"judge","value":1}]}"#;
        for (state, code, records) in [(ENDED, 503, 1), (NEW, 200, 2)] {
            let request = Request::post("/api/v1/annotations")
                .header(HOST, "localhost")
                .header(CONTENT_TYPE, "application/json")
                .extension(peer(state))
                .body(Full::new(Bytes::from(body)))
                .unwrap();
            assert_eq!(router.call(request).await.unwrap().status(), code);
            assert_eq!(stored(), records, "status {code}");
        }
        server.shutdown().await.unwrap();
    }
}
