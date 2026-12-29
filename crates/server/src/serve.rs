//! The accept loop both listeners share, and the connection settings of each
//! protocol. The gRPC door speaks HTTP/2 only and the API HTTP/1.1 only, both
//! inside TLS when a certificate is configured. With credentials, a connection
//! that has had no accepted request yet is new, and new connections are limited
//! in number and in time, so that those without a token cannot keep the others
//! out. For the same reason a connection ends when its tokens are removed.

use http::HeaderMap;
use http::header::AUTHORIZATION;
use hyper::rt::{Read, ReadBufCursor, Write};
use hyper::server::conn::{http1, http2};
use hyper_util::rt::{TokioExecutor, TokioTimer};
use nwdb_access::{Access, Listener, Pass};
use std::collections::VecDeque;
use std::future::Future;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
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
/// Largest head (request line and headers) an API request may have; a larger
/// one gets 431. The library bounds the trailers of a chunked body with the
/// same number.
const MAX_HEAD: usize = 128 * 1024;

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
        .header_read_timeout(HEADER_READ_TIMEOUT)
        .max_header_size(MAX_HEAD);
    b
}

/// Drives one connection. When `stop` fires it asks the connection to finish
/// what it is doing and keeps driving it; the accept loop aborts it if that
/// takes too long. When no token of the connection is valid any more it asks
/// the same, and drops the connection if it is still there after the grace,
/// unless a call with a valid token was accepted meanwhile.
pub(crate) async fn drive<C>(
    conn: C,
    mut stop: watch::Receiver<bool>,
    tokens: Tokens<'_>,
    graceful: impl Fn(Pin<&mut C>),
) where
    C: Future<Output = hyper::Result<()>>,
{
    let mut conn = pin!(conn);
    loop {
        tokio::select! {
            _ = conn.as_mut() => return,
            _ = stopped(&mut stop) => break,
            () = tokens.gone() => graceful(conn.as_mut()),
        }
        let ended = tokio::time::timeout(tokens.grace, conn.as_mut()).await;
        if ended.is_ok() || tokens.peer.close_calls() {
            return;
        }
    }
    graceful(conn.as_mut());
    let _ = conn.await;
}

/// How a connection looks whether the tokens of its calls are still valid.
pub(crate) struct Tokens<'a> {
    pub peer: &'a Peer,
    pub access: &'a Access,
    pub listener: Listener,
    /// The time between two looks.
    pub every: Duration,
    /// How long a connection without a valid token waits for its open calls.
    pub grace: Duration,
}

impl Tokens<'_> {
    /// Completes when no token of the connection is valid any more. Without
    /// credentials it never does, and takes no timer.
    async fn gone(&self) {
        if !self.access.required() {
            return std::future::pending().await;
        }
        while !self.look() {
            tokio::time::sleep(self.every).await;
        }
    }

    /// Looks at the token of every open call and of the last accepted one,
    /// and tells each call whose token is no longer valid; one look finds a
    /// call so at most once. `true` when none of these tokens is valid: a
    /// connection is kept by an open call and by its last one, whose sender
    /// is likely to send the next.
    fn look(&self) -> bool {
        let mut calls = self.peer.calls();
        let Some(calls) = calls.as_mut() else {
            return true;
        };
        let last = calls.pop();
        calls.retain(Call::is_open);
        calls.extend(last);
        for call in calls.iter_mut() {
            let gone = |pass| {
                let peer = self.peer.addr;
                self.access.check_again(pass, self.listener, peer).is_err()
            };
            if call.pass.as_ref().is_some_and(gone) {
                call.pass = None;
                call.end.notify_one();
            }
        }
        !calls.is_empty() && calls.iter().all(|call| call.pass.is_none())
    }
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

/// The answer to a request that [`Peer::accept`] does not take.
pub(crate) const CLOSING: &str = "the connection is being closed; retry";

/// An accepted call, and the token it came with.
struct Call {
    /// `None` once a look has found the token no longer valid.
    pass: Option<Pass>,
    /// Told then. The call keeps the other copy as long as it is open.
    end: Arc<Notify>,
}

impl Call {
    fn is_open(&self) -> bool {
        Arc::strong_count(&self.end) > 1
    }
}

/// One connection, as its requests see it.
pub(crate) struct Peer {
    pub addr: SocketAddr,
    state: AtomicU8,
    /// Told to close the connection while it is new.
    close: Notify,
    /// The open calls and the last accepted one, which is the last element.
    /// Only with credentials. `None` once the connection is being dropped
    /// because none of their tokens is valid.
    calls: Mutex<Option<Vec<Call>>>,
}

impl Peer {
    fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            state: AtomicU8::new(NEW),
            close: Notify::new(),
            calls: Mutex::new(Some(Vec::new())),
        }
    }

    /// A request has passed the check, with `pass` if a token is needed.
    /// `None` when the connection was closed before that: the request must
    /// then do nothing, because its sender sees a lost connection and sends it
    /// again. Otherwise what is told when the token is found to be no longer
    /// valid; a call that may outlast others on its connection keeps it until
    /// its answer is ready, because that is what counts it as open.
    #[must_use]
    pub(crate) fn accept(&self, pass: Option<Pass>) -> Option<Arc<Notify>> {
        if !self.leave_new(ACCEPTED) && !self.is(ACCEPTED) {
            return None;
        }
        let end = Arc::new(Notify::new());
        if pass.is_some() {
            let mut calls = self.calls();
            let calls = calls.as_mut()?;
            calls.retain(Call::is_open);
            calls.push(Call {
                pass,
                end: end.clone(),
            });
        }
        Some(end)
    }

    /// For a connection that is to be dropped because no token of it is valid
    /// any more. `false` when a call was accepted since that was found; else
    /// none is accepted from now on.
    fn close_calls(&self) -> bool {
        let mut calls = self.calls();
        let last = calls.as_ref().and_then(|calls| calls.last());
        let gone = last.is_none_or(|call| call.pass.is_none());
        if gone {
            *calls = None;
        }
        gone
    }

    fn calls(&self) -> MutexGuard<'_, Option<Vec<Call>>> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner())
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

/// What a connection holds while it is served. Dropped however it ends, also by
/// a panic: first the connection leaves the new ones, so that the accept loop
/// does not wait for the place of one that is gone, then it gives its place
/// back.
struct Held {
    /// Set where new connections are limited. A call of the door is a task of
    /// its own: one that gets to its check only after the connection has ended
    /// is not carried out.
    new: Option<Arc<Peer>>,
    _slot: Option<OwnedSemaphorePermit>,
}

impl Drop for Held {
    fn drop(&mut self) {
        if let Some(peer) = &self.new {
            peer.leave_new(ENDED);
        }
    }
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
                    // Typically out of file descriptors; do not spin.
                    nwdb_core::say!("accept failed: {e}");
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
        let held = Held {
            new: limit.map(|_| peer.clone()),
            _slot: slot,
        };
        conns.spawn(async move {
            let _held = held;
            match limit {
                None => conn.await,
                // Dropping the connection closes it, also in its handshake.
                Some(limit) => tokio::select! {
                    () = conn => {}
                    () = peer.closed_as_new(limit) => {}
                },
            }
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
    use nwdb_access::{Right, Secret, Settings};
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use prost::Message;
    use std::cell::Cell;
    use std::path::Path;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::AsyncReadExt;
    use tokio::sync::mpsc;

    /// Long enough for everything that does not wait for ever.
    const SOON: Duration = Duration::from_secs(30);
    const ONE: &str = "one-0123456789abcdef0123456789abcdef";
    const TWO: &str = "two-0123456789abcdef0123456789abcdef";

    /// Writes the credentials file again, with these tokens.
    fn write_tokens(dir: &Path, tokens: &[&str]) {
        let line = |(i, token)| format!("t{i} ingest {token}\n");
        let lines: String = tokens.iter().enumerate().map(line).collect();
        std::fs::write(dir.join("credentials"), lines).unwrap();
    }

    /// The credentials of a file with both tokens.
    fn two_tokens(dir: &Path) -> Arc<Access> {
        write_tokens(dir, &[ONE, TWO]);
        let settings = Settings {
            auth_file: Some(dir.join("credentials")),
            ..Settings::default()
        };
        Access::open(&settings).unwrap()
    }

    /// The pass of a call that comes with `token`.
    fn pass(access: &Access, token: &str) -> Option<Pass> {
        let peer = ([127, 0, 0, 1], 1).into();
        let token = Some(token.as_bytes());
        let pass = access.check(token, Right::Ingest, Listener::Otlp, peer);
        Some(pass.expect("a valid token"))
    }

    /// A connection that went from new to `state`.
    fn peer(state: u8) -> Arc<Peer> {
        let peer = Peer::new(([127, 0, 0, 1], 1).into());
        assert!(peer.leave_new(state));
        Arc::new(peer)
    }

    #[test]
    fn a_connection_is_accepted_or_closed_as_new_and_stays_so() {
        let accepted = |p: &Peer| p.accept(None).is_some();
        let p = peer(NEW);
        assert!(accepted(&p));
        assert!(!p.leave_new(ENDED), "closed after its first request");
        assert!(accepted(&p), "the second request");
        let p = peer(ENDED);
        assert!(!accepted(&p));
        assert!(!accepted(&p), "the second request");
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

    #[tokio::test]
    async fn a_look_tells_each_call_of_a_removed_token_once_and_no_other() {
        let dir = tempfile::tempdir().unwrap();
        let access = two_tokens(dir.path());
        let p = peer(NEW);
        let tokens = Tokens {
            peer: &p,
            access: &access,
            listener: Listener::Otlp,
            every: Duration::ZERO,
            grace: Duration::ZERO,
        };
        let told = async |end: &Notify| {
            let told = tokio::time::timeout(Duration::ZERO, end.notified());
            told.await.is_ok()
        };
        assert!(!tokens.look(), "no call was accepted yet");
        let open = |token| p.accept(pass(&access, token)).unwrap();
        let (one, two, also_one) = (open(ONE), open(TWO), open(ONE));
        drop(open(ONE));
        assert!(!tokens.look());

        write_tokens(dir.path(), &[TWO]);
        access.reload();
        // The call that is over is judged as well, because it is the last.
        for _ in 0..3 {
            assert!(!tokens.look());
            assert_eq!(access.refused(Listener::Otlp), 3);
        }
        assert!(told(&one).await && told(&also_one).await);
        assert!(!told(&one).await && !told(&two).await);
        drop(two);
        assert!(tokens.look(), "nothing with a valid token is open");
        // The last accepted call keeps the connection, open or not.
        drop(open(TWO));
        assert!(!tokens.look());
    }

    /// A connection that never ends by itself. It is told to end when its
    /// token is removed, and dropped after the grace; but a call that was
    /// accepted since it was told is not cut.
    #[tokio::test]
    async fn a_call_accepted_while_the_connection_ends_is_not_cut() {
        let dir = tempfile::tempdir().unwrap();
        let access = two_tokens(dir.path());
        let p = peer(NEW);
        assert!(p.accept(pass(&access, ONE)).is_some());
        let late = Cell::new(pass(&access, TWO));
        write_tokens(dir.path(), &[TWO]);
        access.reload();

        let told = Cell::new(0);
        let tokens = Tokens {
            peer: &p,
            access: &access,
            listener: Listener::Otlp,
            every: Duration::from_millis(10),
            grace: Duration::from_millis(100),
        };
        let (_stop, stopped) = watch::channel(false);
        let conn = std::future::pending::<hyper::Result<()>>();
        let mut driven = pin!(drive(conn, stopped, tokens, |_| {
            told.set(told.get() + 1);
            if let Some(pass) = late.take() {
                assert!(p.accept(Some(pass)).is_some());
            }
        }));
        let early = tokio::time::timeout(Duration::from_secs(1), &mut driven).await;
        assert!(early.is_err(), "dropped with a call of a valid token");
        assert_eq!(told.get(), 1);

        write_tokens(dir.path(), &[ONE]);
        access.reload();
        let end = tokio::time::timeout(SOON, &mut driven).await;
        end.expect("it stays without a valid token");
        assert_eq!(told.get(), 2);
        // A call that passes its check at this moment is not carried out.
        assert!(p.accept(pass(&access, ONE)).is_none());
    }

    /// Three connections are accepted, the fourth ends by a panic and the
    /// fifth is silent. The next one takes the place of the silent one, and
    /// does not wait for that of the one that is gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_connection_that_ends_by_a_panic_is_no_longer_new() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = watch::channel(false);
        let (served, mut serving) = mpsc::unbounded_channel();
        let count = AtomicUsize::new(0);
        let serve = move |sock: TcpStream, peer: Arc<Peer>, _| {
            let n = count.fetch_add(1, Ordering::Relaxed);
            let served = served.clone();
            async move {
                let _sock = sock;
                assert!(n > 2 || peer.accept(None).is_some());
                served.send(n).unwrap();
                assert_ne!(n, 3, "the connection that ends by a panic");
                std::future::pending::<()>().await;
            }
        };
        let first = FirstRequest {
            places: 2,
            limit: Duration::from_secs(600),
        };
        let running = tokio::spawn(run(
            listener,
            4,
            Some(first),
            stopped,
            Duration::ZERO,
            serve,
        ));
        let mut clients = Vec::new();
        for n in 0..6 {
            let mut client = TcpStream::connect(addr).await.unwrap();
            let got = tokio::time::timeout(SOON, serving.recv()).await;
            assert_eq!(got.expect("no place"), Some(n));
            if n == 3 {
                let mut byte = [0];
                let end = tokio::time::timeout(SOON, client.read(&mut byte)).await;
                assert!(!matches!(end.expect("no end"), Ok(1..)));
            }
            clients.push(client);
        }
        stop.send(true).unwrap();
        running.await.unwrap();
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
            let why = parts.headers.get("grpc-message").map(|m| m.as_bytes());
            assert_eq!(why, (state == ENDED).then_some(CLOSING.as_bytes()));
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
            let answer = router.call(request).await.unwrap();
            assert_eq!(answer.status(), code);
            let closes = answer
                .headers()
                .get("connection")
                .is_some_and(|c| c == "close");
            assert_eq!(closes, state == ENDED);
            if state == ENDED {
                let body = answer.into_body().collect().await.unwrap().to_bytes();
                assert_eq!(body, format!(r#"{{"error":"{CLOSING}"}}"#));
            }
            assert_eq!(stored(), records, "status {code}");
        }
        server.shutdown().await.unwrap();
    }
}
