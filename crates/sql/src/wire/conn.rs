//! One client connection: start-up, the simple and extended query protocols, streaming of results.
//!
//! Memory held per connection: the read buffer (at most one incoming message, which is at most
//! `max_message_bytes`, plus the start of the next; it grows only as the bytes arrive and is given
//! back after a large message), the output buffer (flushed once it
//! holds `FLUSH_AT` bytes, so at most that plus one row), and one `RecordBatch` of the result being
//! encoded. Nothing else of a result is held: the next batch is only pulled after the previous one is
//! on the socket. With TLS a connection also holds the TLS library's buffers: about 64 KiB of
//! encrypted output, about 16 KiB of decrypted input and the record that is arriving.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::mem::MaybeUninit;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use bytes::{Buf, Bytes, BytesMut};
use futures::{FutureExt, StreamExt};
use nwdb_access::{Io, Listener, Pass, Refused, Right};
use pgwire::messages::data::{FieldDescription, NoData, ParameterDescription, RowDescription};
use pgwire::messages::extendedquery::{
    Bind, BindComplete, Close as CloseMessage, CloseComplete, Describe, Execute, Parse,
    ParseComplete, PortalSuspended, TARGET_TYPE_BYTE_PORTAL, TARGET_TYPE_BYTE_STATEMENT,
};
use pgwire::messages::response::{
    CommandComplete, EmptyQueryResponse, ErrorResponse, NoticeResponse, ReadyForQuery,
    TransactionStatus,
};
use pgwire::messages::startup::{
    Authentication, BackendKeyData, NegotiateProtocolVersion, ParameterStatus, SecretKey,
};
use pgwire::messages::{DecodeContext, PgWireBackendMessage as B, PgWireFrontendMessage as F};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, oneshot, watch};
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};

use super::error::{WireErr, from_sql, scrub};
use super::types::{self, Col, Kind};
use super::{Budget, Charge, Ctl, Server};
use crate::statement::Segment;
use crate::{Cancel, ErrorClass, Prepared, RowStream, SERVER_VERSION, SqlError, StatementKind};

/// The codes a start-up packet may carry instead of a protocol version.
const SSL_REQUEST: i32 = 80877103;
const GSS_REQUEST: i32 = 80877104;
const CANCEL_REQUEST: i32 = 80877102;
/// Output is written to the socket once it holds this many bytes.
const FLUSH_AT: usize = 32 * 1024;
/// A start-up packet is never longer than this (PostgreSQL's own limit).
const STARTUP_MAX: usize = 10_000;
/// Named prepared statements per connection (the unnamed one is extra).
pub(super) const MAX_STATEMENTS: usize = 256;
/// Named portals per connection (the unnamed one is extra).
pub(super) const MAX_PORTALS: usize = 128;
/// Columns a result may have (PostgreSQL's limit; the count of a RowDescription is 16 bits).
const MAX_COLUMNS: usize = 1664;
/// What a stored statement or portal costs besides its text and values, charged to the budget.
const STORED_FIXED: usize = 2048;
/// What each result column and parameter of a stored statement costs, charged to the budget.
const STORED_PER_ITEM: usize = 128;
/// The longest name of a prepared statement or portal, in bytes (PostgreSQL cuts names at 63).
const MAX_NAME: usize = 255;
/// What the read buffer may hold beyond the longest message: the start of the next one.
const READ_SLACK: usize = 8192;
/// A read buffer with more spare capacity than this is replaced once it is mostly empty.
const READ_KEEP: usize = 64 * 1024;

/// Why a connection ends.
#[derive(Debug)]
enum Ended {
    /// The client left, or sent Terminate.
    Eof,
    /// The client vanished while a statement ran.
    Gone,
    /// A socket error.
    Io,
    /// The statement could not be answered on a blocked socket: close without a message.
    Aborted,
    /// The server is stopping.
    Shutdown,
    /// A protocol violation or refusal: a FATAL error is sent first.
    Fatal(WireErr),
}

/// What stops a message from completing.
enum Stop {
    /// The statement failed: report it and carry on.
    Err(WireErr),
    Ended(Ended),
}

impl From<WireErr> for Stop {
    fn from(e: WireErr) -> Self {
        Stop::Err(e)
    }
}

impl From<types::CellError> for Stop {
    fn from(e: types::CellError) -> Self {
        Stop::Err(e.into())
    }
}

impl From<Ended> for Stop {
    fn from(e: Ended) -> Self {
        Stop::Ended(e)
    }
}

fn sql_stop(e: SqlError) -> Stop {
    Stop::Err(from_sql(e))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tx {
    Idle,
    Active,
    Failed,
}

enum Tag {
    Empty,
    /// A query: the command tag word (`SELECT`, `EXPLAIN`, `SHOW`).
    Rows(&'static str),
    Control(String, StatementKind),
}

struct Stmt {
    prepared: Option<Prepared>,
    cols: Vec<Col>,
    param_oids: Vec<u32>,
    param_kinds: Vec<Kind>,
    tag: Tag,
    /// The first word of the statement, upper case.
    first: String,
    /// What the statement is charged while it is stored (none for a statement that runs once).
    _charge: Option<Charge>,
}

struct Running {
    rows: RowStream,
    /// The rest of a batch that was cut by a row limit.
    carry: Option<RecordBatch>,
}

enum PState {
    Fresh,
    Suspended(Running),
    Done,
    Failed(WireErr),
}

struct Portal {
    stmt: Arc<Stmt>,
    params: Vec<Option<String>>,
    /// Per result column: binary format.
    binary: Vec<bool>,
    state: PState,
    cancel: Cancel,
    _charge: Charge,
}

/// A session in the registry; leaving it removes the entry and frees the connection slot.
struct Registration {
    server: Arc<Server>,
    pid: i32,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.server
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.pid);
    }
}

struct Conn {
    server: Arc<Server>,
    rd: ReadHalf<Io>,
    wr: WriteHalf<Io>,
    peer: SocketAddr,
    /// The proof of the password; `None` if the server asks for none.
    pass: Option<Pass>,
    /// When the pass is checked again while the session waits for its client; `None` without a pass.
    recheck: Option<Interval>,
    stop: watch::Receiver<bool>,
    buf: BytesMut,
    out: BytesMut,
    ctx: DecodeContext,
    ctl: Arc<Ctl>,
    _registration: Option<Registration>,
    /// What this connection's statements and portals hold.
    stored: Arc<Budget>,
    /// Set once the socket has sent anything: it is then not the first to be closed for a newer one.
    heard: Arc<AtomicBool>,
    stmts: HashMap<String, Arc<Stmt>>,
    portals: HashMap<String, Portal>,
    /// The portal that is suspended with a stream open (at most one).
    suspended: Option<String>,
    tx: Tx,
    /// After an error in the extended protocol: skip messages until Sync.
    skip: bool,
}

/// What the next message is: one to handle, or one that was read whole and refused before it was decoded
/// (so that the connection stays in step with the client).
enum Incoming {
    Message(F),
    Refused(u8, WireErr),
}

pub(super) async fn run(
    server: Arc<Server>,
    socket: TcpStream,
    peer: SocketAddr,
    mut stop: watch::Receiver<bool>,
    (id, heard): (u64, Arc<AtomicBool>),
    mut kill: oneshot::Receiver<()>,
) {
    let _ = socket.set_nodelay(true);
    // One time limit for the TLS handshake, the password and the parameters together.
    let start_up = async {
        let (io, opening) = match opening(&server, socket, &heard, &mut stop).await {
            Ok(o) => (o.io, Ok((o.code, o.packet))),
            Err(Some((io, why))) => (io, Err(why)),
            Err(None) => return None,
        };
        let encrypted = matches!(io, Io::Tls(_));
        let mut conn = Conn::new(server.clone(), io, peer, stop.clone(), heard.clone());
        let started = match opening {
            Ok((code, packet)) => conn.handshake(code, packet, encrypted).await,
            Err(why) => Err(why),
        };
        Some((conn, started))
    };
    let started = tokio::select! {
        // Closed to make room for a newer socket.
        true = async { (&mut kill).await.is_ok() } => return,
        r = tokio::time::timeout(server.startup_timeout, start_up) => r,
    };
    // Not a client that did not finish start-up, or whose TLS handshake failed.
    let Ok(Some((mut conn, started))) = started else {
        return;
    };
    let why = match started {
        Ok(true) => {
            server.settled(id);
            let why = conn.session().await;
            return conn.finish(why).await;
        }
        // A cancel request: it is answered with no message.
        Ok(false) => Ended::Eof,
        Err(why) => why,
    };
    // A socket that got no session stays counted, and can be closed for a newer one, until it is
    // gone.
    tokio::select! {
        true = async { (&mut kill).await.is_ok() } => {}
        () = conn.finish(why) => {}
    }
}

/// What a client says first, once it is clear whether it speaks TLS.
struct Opening {
    io: Io,
    code: i32,
    packet: BytesMut,
}

/// Answers the requests for encryption, up to the first other start-up packet. An error carries the
/// stream to report it on; `None` is a connection to close without a word.
async fn opening(
    server: &Server,
    socket: TcpStream,
    heard: &AtomicBool,
    stop: &mut watch::Receiver<bool>,
) -> Result<Opening, Option<(Io, Ended)>> {
    let tls = server.access.tls();
    let mut io = Io::Plain(socket);
    loop {
        let read = tokio::select! {
            r = startup_packet(server, &mut io, heard) => r,
            () = stop_requested(stop) => Err(Ended::Shutdown),
        };
        let mut packet = match read {
            Ok(p) => p,
            Err(why) => return Err(Some((io, why))),
        };
        let code = packet.get_i32();
        let encrypted = matches!(io, Io::Tls(_));
        match code {
            SSL_REQUEST | GSS_REQUEST if encrypted => {
                let e = WireErr::new("08P01", "the connection is encrypted already");
                return Err(Some((io, Ended::Fatal(e))));
            }
            SSL_REQUEST if tls => {
                let Io::Plain(mut socket) = io else {
                    return Err(None);
                };
                // Nothing has been read behind the request, so the handshake starts where it
                // should. What is there already was sent without waiting for the answer, in
                // clear, and is refused.
                let mut byte = [MaybeUninit::uninit()];
                if socket2::SockRef::from(&socket)
                    .peek(&mut byte)
                    .is_ok_and(|n| n > 0)
                {
                    let e = WireErr::new("08P01", "unexpected data after the SSL request");
                    return Err(Some((Io::Plain(socket), Ended::Fatal(e))));
                }
                socket.write_all(b"S").await.map_err(|_| None)?;
                io = server
                    .access
                    .accept(socket, Listener::Sql, stop_requested(stop))
                    .await
                    .map_err(|_| None)?;
            }
            SSL_REQUEST | GSS_REQUEST => io.write_all(b"N").await.map_err(|_| None)?,
            _ => {
                return Ok(Opening { io, code, packet });
            }
        }
    }
}

/// Exactly `n` bytes: nothing behind them is taken from the stream, which a TLS handshake may
/// follow on.
async fn read_exactly(
    rd: &mut (impl AsyncRead + Unpin),
    n: usize,
    heard: &AtomicBool,
) -> Result<BytesMut, Ended> {
    let mut buf = BytesMut::with_capacity(n);
    let mut rd = rd.take(n as u64);
    while buf.len() < n {
        match rd.read_buf(&mut buf).await {
            Ok(0) => return Err(Ended::Eof),
            Ok(_) => heard.store(true, Ordering::Relaxed),
            Err(_) => return Err(Ended::Io),
        }
    }
    Ok(buf)
}

/// One untagged start-up phase packet, without its length.
async fn startup_packet(
    server: &Server,
    rd: &mut (impl AsyncRead + Unpin),
    heard: &AtomicBool,
) -> Result<BytesMut, Ended> {
    let cap = server.max_message_bytes.min(STARTUP_MAX);
    let mut head = read_exactly(rd, 4, heard).await?;
    let len = head.get_i32();
    if len < 8 || len as usize > cap {
        return Err(Ended::Fatal(WireErr::new(
            "08P01",
            "invalid length of startup packet",
        )));
    }
    read_exactly(rd, len as usize - 4, heard).await
}

/// Write all of `out` and flush the stream. TLS answers a write with success once it has encrypted
/// the bytes, which may then still be in memory; a plain socket's flush does nothing. Safe to drop
/// and call again.
async fn push(wr: &mut (impl AsyncWrite + Unpin), out: &mut BytesMut) -> io::Result<()> {
    while !out.is_empty() {
        wr.write_buf(out).await?;
    }
    wr.flush().await
}

/// Resolves when the server has been told to stop.
async fn stop_requested(rx: &mut watch::Receiver<bool>) {
    // A dropped sender also means the server is gone.
    let _ = rx.wait_for(|v| *v).await;
}

/// The next time the pass is to be checked again; never without a pass.
async fn tick(recheck: &mut Option<Interval>) {
    match recheck {
        Some(i) => {
            i.tick().await;
        }
        None => std::future::pending().await,
    }
}

/// The name and value pairs of a start-up packet.
fn parameters(p: &[u8]) -> impl Iterator<Item = (&[u8], &[u8])> {
    let mut parts = p.split(|b| *b == 0);
    std::iter::from_fn(move || match (parts.next(), parts.next()) {
        (Some(k), Some(v)) if !k.is_empty() => Some((k, v)),
        _ => None,
    })
}

/// Resolves when the client has closed or reset the connection. What the client sends in the meantime
/// is read into the input buffer, which the session reads from next, so the socket can tell a close
/// from more input; once the buffer holds all it may, nothing more is read and this never resolves.
async fn peer_gone(rd: &mut ReadHalf<Io>, buf: &mut BytesMut, limit: usize) {
    loop {
        if buf.len() >= limit {
            std::future::pending::<()>().await;
        }
        make_room(buf, limit);
        match rd.read_buf(buf).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

/// Make sure `buf` has room to read into, growing it by doubling but never past `limit`. The new
/// capacity is exact (a reallocation of the vector), so the buffer never holds more than `limit`.
fn make_room(buf: &mut BytesMut, limit: usize) {
    if buf.capacity() - buf.len() >= 4096 || buf.capacity() >= limit {
        return;
    }
    let want = (buf.capacity() * 2).clamp(8192, limit);
    if buf.is_empty() {
        *buf = BytesMut::with_capacity(want);
        return;
    }
    let mut v: Vec<u8> = std::mem::take(buf).into();
    v.reserve_exact(want - v.len());
    *buf = BytesMut::from(Bytes::from(v));
}

/// Give back the capacity of a buffer that held a large message and is mostly empty now.
fn shrink(buf: &mut BytesMut) {
    if buf.capacity() > READ_KEEP && buf.capacity() > 4 * (buf.len() + 8192) {
        let mut fresh = BytesMut::with_capacity(buf.len() + 8192);
        fresh.extend_from_slice(buf);
        *buf = fresh;
    }
}

/// Resolves when the suspended portal's statement reaches its deadline.
async fn expiry(portals: &mut HashMap<String, Portal>, name: &Option<String>) -> SqlError {
    if let Some(n) = name
        && let Some(p) = portals.get_mut(n)
        && let PState::Suspended(run) = &mut p.state
    {
        return run.rows.expired().await;
    }
    std::future::pending().await
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

impl Conn {
    fn new(
        server: Arc<Server>,
        io: Io,
        peer: SocketAddr,
        stop: watch::Receiver<bool>,
        heard: Arc<AtomicBool>,
    ) -> Conn {
        let (rd, wr) = tokio::io::split(io);
        let mut ctx = DecodeContext::default();
        ctx.awaiting_frontend_ssl = false;
        ctx.awaiting_frontend_startup = false;
        Conn {
            stored: Arc::new(Budget {
                limit: server.stored_share,
                used: AtomicUsize::new(0),
            }),
            server,
            rd,
            wr,
            peer,
            pass: None,
            recheck: None,
            stop,
            buf: BytesMut::new(),
            out: BytesMut::new(),
            ctx,
            ctl: Arc::new(Ctl::default()),
            _registration: None,
            heard,
            stmts: HashMap::new(),
            portals: HashMap::new(),
            suspended: None,
            tx: Tx::Idle,
            skip: false,
        }
    }

    // ---- output ----

    fn put(&mut self, m: B) {
        let _ = m.encode(&mut self.out);
    }

    fn put_error(&mut self, severity: &str, e: &WireErr) {
        self.put(B::ErrorResponse(ErrorResponse::new(vec![
            (b'S', severity.to_string()),
            (b'V', severity.to_string()),
            (b'C', e.code.to_string()),
            (b'M', e.message.replace('\0', "")),
        ])));
    }

    fn notice(&mut self, code: &str, message: &str) {
        self.put(B::NoticeResponse(NoticeResponse::new(vec![
            (b'S', "WARNING".to_string()),
            (b'V', "WARNING".to_string()),
            (b'C', code.to_string()),
            (b'M', message.to_string()),
        ])));
    }

    /// Report a failed statement and move a transaction block to its failed state.
    fn error(&mut self, e: &WireErr) {
        self.put_error("ERROR", e);
        if self.tx == Tx::Active {
            self.tx = Tx::Failed;
        }
    }

    /// Write the output buffer. A client that does not read blocks the write; while it does, the server
    /// stopping ends it, and a suspended portal of this connection still loses its statement (and its
    /// slot) at its deadline. A credential that is gone ends the session at the next tick, also when
    /// the client is reading: answers have no deadline, so a client that reads a little now and then
    /// could keep its session for ever.
    async fn flush(&mut self) -> Result<(), Ended> {
        loop {
            tokio::select! {
                biased;
                w = push(&mut self.wr, &mut self.out) => return w.map_err(|_| Ended::Io),
                _ = stop_requested(&mut self.stop) => return Err(Ended::Shutdown),
                e = expiry(&mut self.portals, &self.suspended), if self.suspended.is_some() => {
                    self.expire_suspended(e);
                }
                _ = tick(&mut self.recheck) => self.still_allowed()?,
            }
        }
    }

    /// The deadline of the suspended portal has passed: its statement ends and its slot is free.
    fn expire_suspended(&mut self, e: SqlError) {
        if let Some(name) = self.suspended.take()
            && let Some(p) = self.portals.get_mut(&name)
        {
            p.state = PState::Failed(from_sql(e));
        }
    }

    async fn ready(&mut self) -> Result<(), Ended> {
        let status = match self.tx {
            Tx::Idle => TransactionStatus::Idle,
            Tx::Active => TransactionStatus::Transaction,
            Tx::Failed => TransactionStatus::Error,
        };
        self.put(B::ReadyForQuery(ReadyForQuery::new(status)));
        self.flush().await
    }

    /// Write the final message of a connection that ends with an error, then close it: the peer is
    /// given a moment to read the error, and what it still sends is discarded so that closing does not
    /// reset the connection under it. A connection that ends without a message still closes its
    /// sending side in order (with TLS, `close_notify`).
    async fn finish(mut self, why: Ended) {
        let second = Duration::from_secs(1);
        match &why {
            Ended::Fatal(e) => self.put_error("FATAL", e),
            Ended::Shutdown => self.put_error(
                "FATAL",
                &WireErr::new(
                    "57P01",
                    "terminating connection due to administrator command",
                ),
            ),
            _ => {
                let _ = tokio::time::timeout(second, self.wr.shutdown()).await;
                return;
            }
        }
        let _ = tokio::time::timeout(second, push(&mut self.wr, &mut self.out)).await;
        let _ = tokio::time::timeout(second, self.wr.shutdown()).await;
        let mut sink = [0u8; 4096];
        let rd = &mut self.rd;
        let _ = tokio::time::timeout(Duration::from_millis(300), async {
            let mut total = 0usize;
            while let Ok(n) = rd.read(&mut sink).await {
                total += n;
                if n == 0 || total > 1 << 20 {
                    break;
                }
            }
        })
        .await;
    }

    // ---- input ----

    async fn fill(&mut self) -> Result<(), Ended> {
        let limit = self.read_limit();
        make_room(&mut self.buf, limit);
        match self.rd.read_buf(&mut self.buf).await {
            Ok(0) => Err(Ended::Eof),
            Ok(_) => {
                self.heard.store(true, Ordering::Relaxed);
                Ok(())
            }
            Err(_) => Err(Ended::Io),
        }
    }

    /// The most the input buffer may hold: the longest message and the start of the next.
    fn read_limit(&self) -> usize {
        self.server.max_message_bytes + 1 + READ_SLACK
    }

    /// The answer to the request for a password. It is read here and not by `next_message`: a
    /// client that has not given a password may make the server hold no more than a start-up
    /// packet. Returns the length (after the tag) of the whole message at the head of the buffer.
    async fn password(&mut self) -> Result<usize, Ended> {
        let cap = self.server.max_message_bytes.min(STARTUP_MAX);
        loop {
            if self.buf.len() >= 5 {
                if self.buf[0] != b'p' {
                    return Err(Ended::Fatal(WireErr::new(
                        "08P01",
                        "expected a password message",
                    )));
                }
                let len = i32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]);
                if len < 5 || len as usize > cap {
                    return Err(Ended::Fatal(WireErr::new(
                        "08P01",
                        "invalid length of password message",
                    )));
                }
                if self.buf.len() > len as usize {
                    return Ok(len as usize);
                }
            }
            self.fill().await?;
        }
    }

    /// Ask for the password and check it: a token with the read right.
    async fn authenticate(&mut self) -> Result<(), Ended> {
        self.put(B::Authentication(Authentication::CleartextPassword));
        self.flush().await?;
        let mut stop = self.stop.clone();
        let len = tokio::select! {
            len = self.password() => len?,
            () = stop_requested(&mut stop) => return Err(Ended::Shutdown),
        };
        // The password ends at its first zero byte. It is checked where it lies, then overwritten:
        // the buffer lives as long as the session.
        let body = &self.buf[5..=len];
        let end = body.iter().position(|b| *b == 0).unwrap_or(body.len());
        let checked =
            self.server
                .access
                .check(Some(&body[..end]), Right::Read, Listener::Sql, self.peer);
        self.buf[..=len].fill(0);
        self.buf.advance(len + 1);
        let refusal = match checked {
            Ok(pass) => {
                self.pass = Some(pass);
                let every = self.server.recheck;
                let mut recheck = interval_at(Instant::now() + every, every);
                recheck.set_missed_tick_behavior(MissedTickBehavior::Delay);
                self.recheck = Some(recheck);
                return Ok(());
            }
            Err(Refused::Unknown) => WireErr::new(
                "28P01",
                "password authentication failed: the password is a token with the read right, \
                 the user name is not used",
            ),
            Err(Refused::NoRight) => {
                WireErr::new("42501", "the credential does not have the read right")
            }
        };
        Err(Ended::Fatal(refusal))
    }

    /// The credential of the session against the credentials of now.
    fn still_allowed(&self) -> Result<(), Ended> {
        let Some(pass) = &self.pass else {
            return Ok(());
        };
        self.server
            .access
            .check_again(pass, Listener::Sql, self.peer)
            .map_err(|_| {
                Ended::Fatal(WireErr::new(
                    "28P01",
                    "the credential of this session is no longer valid",
                ))
            })
    }

    /// At a tick while rows wait to be written: a session whose client has taken nothing since the
    /// tick before ends if its credential is gone. A client that reads gets its rows to the end, or
    /// to the deadline of the statement.
    fn check_unread(&self, unsent: &mut Option<usize>) -> Result<(), Ended> {
        if unsent.replace(self.out.len()) == Some(self.out.len()) {
            self.still_allowed()?;
        }
        Ok(())
    }

    /// The next frontend message. The length is checked against the limit before anything is
    /// reserved for the body; the text of a Query or Parse is checked (length, UTF-8) before it is
    /// decoded; while waiting, a stop request and the deadline of a suspended portal are watched too.
    async fn next_message(&mut self) -> Result<Incoming, Ended> {
        loop {
            if self.buf.len() >= 5 {
                let len = i32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]);
                let max = self.server.max_message_bytes;
                if len < 4 {
                    return Err(Ended::Fatal(WireErr::new(
                        "08P01",
                        "invalid message length",
                    )));
                }
                if len as usize > max {
                    return Err(Ended::Fatal(WireErr::new(
                        "08P01",
                        format!("message length {len} exceeds the limit of {max} bytes"),
                    )));
                }
                if self.buf.len() > len as usize {
                    // A session never waits while its messages were read already and its answers go
                    // out at once: a tick that is due is taken here too.
                    if tick(&mut self.recheck).now_or_never().is_some() {
                        self.still_allowed()?;
                    }
                    if let Some(e) = self.refuse_text(len as usize) {
                        let tag = self.buf[0];
                        self.buf.advance(len as usize + 1);
                        shrink(&mut self.buf);
                        return Ok(Incoming::Refused(tag, e));
                    }
                    let decoded = F::decode(&mut self.buf, &self.ctx);
                    shrink(&mut self.buf);
                    return match decoded {
                        Ok(Some(m)) => Ok(Incoming::Message(m)),
                        Ok(None) => continue,
                        Err(e) => Err(Ended::Fatal(WireErr::new("08P01", scrub(&e.to_string())))),
                    };
                }
            }
            let limit = self.read_limit();
            make_room(&mut self.buf, limit);
            tokio::select! {
                r = self.rd.read_buf(&mut self.buf) => match r {
                    Ok(0) => return Err(Ended::Eof),
                    Ok(_) => {}
                    Err(_) => return Err(Ended::Io),
                },
                _ = stop_requested(&mut self.stop) => return Err(Ended::Shutdown),
                e = expiry(&mut self.portals, &self.suspended), if self.suspended.is_some() => {
                    self.expire_suspended(e);
                }
                _ = tick(&mut self.recheck) => self.still_allowed()?,
            }
        }
    }

    /// Why the text of the complete Query or Parse message at the head of the buffer (of length `len`
    /// after its tag) cannot be used, if it cannot.
    fn refuse_text(&self, len: usize) -> Option<WireErr> {
        let body = &self.buf[5..=len];
        let text = match self.buf[0] {
            b'Q' => body,
            // The statement name comes first.
            b'P' => body
                .iter()
                .position(|b| *b == 0)
                .map_or(&[][..], |i| &body[i + 1..]),
            _ => return None,
        };
        let text = &text[..text.iter().position(|b| *b == 0).unwrap_or(text.len())];
        let max = self.server.max_statement_bytes;
        if text.len() > max {
            return Some(WireErr::new(
                "54000",
                format!(
                    "statement text of {} bytes exceeds the limit of {max} bytes",
                    text.len()
                ),
            ));
        }
        std::str::from_utf8(text).err().map(|e| {
            WireErr::new(
                "22021",
                format!(
                    "invalid byte sequence for encoding \"UTF8\" at byte {}",
                    e.valid_up_to()
                ),
            )
        })
    }

    /// Run `fut` unless the client goes away, the server stops or the statement is cancelled.
    async fn watched<T>(
        &mut self,
        cancel: &Cancel,
        fut: impl Future<Output = T>,
    ) -> Result<T, Stop> {
        let limit = self.read_limit();
        tokio::select! {
            biased;
            _ = peer_gone(&mut self.rd, &mut self.buf, limit) => Err(Ended::Gone.into()),
            _ = stop_requested(&mut self.stop) => {
                cancel.cancel();
                Err(Ended::Shutdown.into())
            }
            _ = cancel.clone().cancelled() => Err(WireErr::cancelled().into()),
            v = fut => Ok(v),
        }
    }

    fn begin(&mut self) -> Cancel {
        let cancel = Cancel::new();
        self.ctl.set(Some(cancel.clone()));
        cancel
    }

    // ---- start-up ----

    /// Returns true for a session, false for a cancel request.
    async fn handshake(
        &mut self,
        code: i32,
        packet: BytesMut,
        encrypted: bool,
    ) -> Result<bool, Ended> {
        // A cancel request carries a random key and no data, and older clients send it in clear:
        // it is taken with and without TLS, and without a password.
        if code == CANCEL_REQUEST {
            self.cancel_request(&packet);
            return Ok(false);
        }
        self.startup(code, packet, encrypted).await?;
        Ok(true)
    }

    fn cancel_request(&self, p: &[u8]) {
        if !(8..=4 + 256).contains(&p.len()) {
            return;
        }
        let pid = i32::from_be_bytes([p[0], p[1], p[2], p[3]]);
        let registry = self
            .server
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((key, ctl)) = registry.get(&pid)
            && ct_eq(&key.to_be_bytes(), &p[4..])
        {
            ctl.fire();
        }
    }

    async fn startup(&mut self, code: i32, p: BytesMut, encrypted: bool) -> Result<(), Ended> {
        let (major, minor) = ((code >> 16) & 0xffff, code & 0xffff);
        if major != 3 {
            return Err(Ended::Fatal(WireErr::new(
                "0A000",
                format!("unsupported frontend protocol {major}.{minor}: server supports 3.0"),
            )));
        }
        if self.server.access.tls() && !encrypted {
            return Err(Ended::Fatal(WireErr::new(
                "28000",
                "this server accepts encrypted connections only: use sslmode=verify-full with \
                 its certificate authority, or at least sslmode=require",
            )));
        }
        // Protocol options and a newer minor version are declined before the password is asked for,
        // as PostgreSQL does. Only the names are looked at for this.
        let unsupported: Vec<String> = parameters(&p)
            .filter(|(k, _)| k.starts_with(b"_pq_."))
            .map(|(k, _)| String::from_utf8_lossy(k).into_owned())
            .collect();
        if minor != 0 || !unsupported.is_empty() {
            self.put(B::NegotiateProtocolVersion(NegotiateProtocolVersion::new(
                196608,
                unsupported,
            )));
        }
        // Before a parameter is used or a session slot is taken.
        if self.server.access.required() {
            self.authenticate().await?;
        }
        let mut params: HashMap<String, String> = parameters(&p)
            .filter(|(k, _)| !k.starts_with(b"_pq_."))
            .map(|(k, v)| {
                (
                    String::from_utf8_lossy(k).into_owned(),
                    String::from_utf8_lossy(v).into_owned(),
                )
            })
            .collect();
        let Ok(permit) = self.server.sessions.clone().try_acquire_owned() else {
            return Err(Ended::Fatal(WireErr::new(
                "53300",
                "sorry, too many clients already",
            )));
        };
        // Process id and secret key come from the operating system's random source (through the
        // thread generator seeded from it): neither can be guessed from another session's.
        let key: i32 = rand::random();
        let pid = {
            let mut registry = self
                .server
                .registry
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            loop {
                let pid = rand::random::<i32>() & i32::MAX;
                if pid != 0 && !registry.contains_key(&pid) {
                    registry.insert(pid, (key, self.ctl.clone()));
                    break pid;
                }
            }
        };
        self._registration = Some(Registration {
            server: self.server.clone(),
            pid,
            _permit: permit,
        });
        self.put(B::Authentication(Authentication::Ok));
        let app = params.remove("application_name").unwrap_or_default();
        for (k, v) in [
            ("server_version", SERVER_VERSION),
            ("server_encoding", "UTF8"),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, MDY"),
            ("TimeZone", "UTC"),
            ("integer_datetimes", "on"),
            ("standard_conforming_strings", "on"),
            ("application_name", app.as_str()),
        ] {
            self.put(B::ParameterStatus(ParameterStatus::new(
                k.to_string(),
                v.to_string(),
            )));
        }
        self.put(B::BackendKeyData(BackendKeyData::new(
            pid,
            SecretKey::I32(key),
        )));
        self.ready().await
    }

    // ---- the session ----

    async fn session(&mut self) -> Ended {
        loop {
            let r = match self.next_message().await {
                Ok(Incoming::Message(m)) => self.handle(m).await,
                Ok(Incoming::Refused(tag, e)) => self.refused(tag, e).await,
                Err(why) => return why,
            };
            if let Err(why) = r {
                return why;
            }
            if self.out.len() >= FLUSH_AT
                && let Err(why) = self.flush().await
            {
                return why;
            }
        }
    }

    /// A Query or Parse whose text was refused before decoding: what an error in that message does.
    async fn refused(&mut self, tag: u8, e: WireErr) -> Result<(), Ended> {
        self.still_allowed()?;
        if self.skip {
            return Ok(());
        }
        self.error(&e);
        if tag == b'Q' {
            self.ready().await
        } else {
            self.skip = true;
            Ok(())
        }
    }

    async fn handle(&mut self, m: F) -> Result<(), Ended> {
        if self.skip {
            return match m {
                F::Sync(_) => {
                    self.skip = false;
                    self.ready().await
                }
                F::Flush(_) => self.flush().await,
                F::Terminate(_) => Err(Ended::Eof),
                _ => Ok(()),
            };
        }
        let r = match m {
            F::Query(q) => return self.simple(q.query).await,
            F::Parse(p) => self.parse(p).await,
            F::Bind(b) => self.bind(b),
            F::Describe(d) => self.describe(d),
            F::Execute(e) => self.execute(e).await,
            F::Close(c) => {
                self.close(c);
                Ok(())
            }
            F::Flush(_) => return self.flush().await,
            F::Sync(_) => return self.ready().await,
            F::Terminate(_) => return Err(Ended::Eof),
            _ => {
                return Err(Ended::Fatal(WireErr::new(
                    "08P01",
                    "unexpected message from the client",
                )));
            }
        };
        self.ctl.set(None);
        match r {
            Ok(()) => Ok(()),
            Err(Stop::Ended(why)) => Err(why),
            Err(Stop::Err(e)) => {
                self.error(&e);
                self.skip = true;
                Ok(())
            }
        }
    }

    // ---- simple protocol ----

    async fn simple(&mut self, text: String) -> Result<(), Ended> {
        let cancel = self.begin();
        let r = self.simple_statements(&text, &cancel).await;
        self.ctl.set(None);
        match r {
            Ok(()) => {}
            Err(Stop::Ended(why)) => return Err(why),
            Err(Stop::Err(e)) => self.error(&e),
        }
        self.ready().await
    }

    async fn simple_statements(&mut self, text: &str, cancel: &Cancel) -> Result<(), Stop> {
        // Before the text is looked at at all.
        self.still_allowed()?;
        let sql = self.server.sql.clone();
        let segments = self
            .watched(cancel, sql.split(text))
            .await?
            .map_err(sql_stop)?;
        if segments.is_empty() {
            self.put(B::EmptyQueryResponse(EmptyQueryResponse::new()));
            return Ok(());
        }
        for segment in segments {
            let stmt = Arc::new(self.make_stmt(segment, &[], cancel).await?);
            self.run_simple(&stmt, cancel).await?;
        }
        Ok(())
    }

    async fn run_simple(&mut self, stmt: &Arc<Stmt>, cancel: &Cancel) -> Result<(), Stop> {
        match &stmt.tag {
            Tag::Empty => self.put(B::EmptyQueryResponse(EmptyQueryResponse::new())),
            Tag::Control(tag, kind) => {
                let tag = self.control(*kind, tag);
                self.put(B::CommandComplete(CommandComplete::new(tag)));
            }
            Tag::Rows(word) => {
                let Some(prepared) = &stmt.prepared else {
                    return Err(WireErr::new("XX000", "statement has nothing to run").into());
                };
                let rows = self
                    .watched(cancel, prepared.execute(&[], cancel.clone()))
                    .await?
                    .map_err(sql_stop)?;
                let binary = vec![false; stmt.cols.len()];
                self.put(B::RowDescription(row_description(&stmt.cols, &binary)));
                let mut run = Running { rows, carry: None };
                let (n, _) = self.pump(&mut run, &stmt.cols, &binary, 0, cancel).await?;
                self.put(B::CommandComplete(CommandComplete::new(format!(
                    "{word} {n}"
                ))));
            }
        }
        Ok(())
    }

    // ---- statements ----

    fn check_tx(&self, first: &str) -> Result<(), WireErr> {
        if self.tx == Tx::Failed && !matches!(first, "COMMIT" | "END" | "ROLLBACK" | "ABORT") {
            Err(WireErr::new(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            ))
        } else {
            Ok(())
        }
    }

    /// Plan one statement. `declared` are the parameter type oids the client named (0 = unspecified).
    async fn make_stmt(
        &mut self,
        segment: Segment,
        declared: &[u32],
        cancel: &Cancel,
    ) -> Result<Stmt, Stop> {
        self.still_allowed()?;
        let first = segment.words.first().cloned().unwrap_or_default();
        self.check_tx(&first)?;
        let kinds: Vec<Option<Kind>> = declared.iter().map(|o| Kind::from_oid(*o)).collect();
        let hints: Vec<Option<DataType>> = kinds.iter().map(|k| k.and_then(Kind::hint)).collect();
        let sql = self.server.sql.clone();
        // Planning runs on a thread of the engine; a cancel, a disconnect or a stop ends the wait for it.
        let prepared = self
            .watched(cancel, sql.prepare(&segment.text, &hints))
            .await?
            .map_err(sql_stop)?;
        if prepared.schema().fields().len() > MAX_COLUMNS {
            return Err(WireErr::new(
                "54011",
                format!(
                    "the result has {} columns, at most {MAX_COLUMNS} are allowed",
                    prepared.schema().fields().len()
                ),
            )
            .into());
        }
        let types = prepared.parameter_types();
        if declared.len() > types.len() {
            return Err(WireErr::new(
                "08P01",
                format!(
                    "{} parameter types were given but the statement has {} parameters",
                    declared.len(),
                    types.len()
                ),
            )
            .into());
        }
        let mut param_kinds = vec![];
        let mut param_oids = vec![];
        for (i, t) in types.iter().enumerate() {
            let kind = kinds
                .get(i)
                .copied()
                .flatten()
                .unwrap_or_else(|| types::kind_of(t));
            param_oids.push(match declared.get(i) {
                Some(o) if *o != 0 => *o,
                _ => kind.oid(),
            });
            param_kinds.push(kind);
        }
        let w = &segment.words;
        let word = |i: usize| w.get(i).map(String::as_str).unwrap_or("");
        let tag = match prepared.kind() {
            StatementKind::Query => Tag::Rows(match word(0) {
                "EXPLAIN" => "EXPLAIN",
                "SHOW" => "SHOW",
                _ => "SELECT",
            }),
            StatementKind::Empty => Tag::Empty,
            StatementKind::Set => Tag::Control(
                match (word(0), word(1)) {
                    ("RESET", _) => "RESET",
                    ("DISCARD", "PLANS") => "DISCARD PLANS",
                    ("DISCARD", "SEQUENCES") => "DISCARD SEQUENCES",
                    ("DISCARD", "TEMP" | "TEMPORARY") => "DISCARD TEMP",
                    ("DISCARD", _) => "DISCARD ALL",
                    _ => "SET",
                }
                .into(),
                StatementKind::Set,
            ),
            StatementKind::Begin => Tag::Control(
                if word(0) == "START" {
                    "START TRANSACTION"
                } else {
                    "BEGIN"
                }
                .into(),
                StatementKind::Begin,
            ),
            StatementKind::Commit => Tag::Control("COMMIT".into(), StatementKind::Commit),
            StatementKind::Rollback => Tag::Control("ROLLBACK".into(), StatementKind::Rollback),
        };
        Ok(Stmt {
            cols: types::columns(&prepared.schema()),
            prepared: Some(prepared),
            param_oids,
            param_kinds,
            tag,
            first,
            _charge: None,
        })
    }

    /// Apply a control statement to the transaction status; returns the command tag to send. The
    /// database is read-only: nothing but the status changes.
    fn control(&mut self, kind: StatementKind, tag: &str) -> String {
        match kind {
            StatementKind::Begin => {
                if self.tx == Tx::Idle {
                    self.tx = Tx::Active;
                } else {
                    self.notice("25001", "there is already a transaction in progress");
                }
            }
            StatementKind::Commit => match self.tx {
                Tx::Idle => self.notice("25P01", "there is no transaction in progress"),
                Tx::Active => self.tx = Tx::Idle,
                // COMMIT of a failed transaction rolls it back, and says so.
                Tx::Failed => {
                    self.tx = Tx::Idle;
                    return "ROLLBACK".into();
                }
            },
            StatementKind::Rollback => {
                if self.tx == Tx::Idle {
                    self.notice("25P01", "there is no transaction in progress");
                }
                self.tx = Tx::Idle;
            }
            _ => {}
        }
        tag.to_string()
    }

    // ---- extended protocol ----

    async fn parse(&mut self, p: Parse) -> Result<(), Stop> {
        self.still_allowed()?;
        let name = p.name.unwrap_or_default();
        name_fits(&name, "prepared statement")?;
        if !name.is_empty() {
            if self.stmts.contains_key(&name) {
                return Err(WireErr::new(
                    "42P05",
                    format!("prepared statement \"{name}\" already exists"),
                )
                .into());
            }
            let named = self.stmts.len() - usize::from(self.stmts.contains_key(""));
            if named >= MAX_STATEMENTS {
                return Err(WireErr::new(
                    "53400",
                    format!(
                        "too many prepared statements (at most {MAX_STATEMENTS} per connection)"
                    ),
                )
                .into());
            }
        }
        let cancel = self.begin();
        let sql = self.server.sql.clone();
        let mut segments = self
            .watched(&cancel, sql.split(&p.query))
            .await?
            .map_err(sql_stop)?;
        let (mut stmt, text_len) = match segments.len() {
            0 => (
                Stmt {
                    prepared: None,
                    cols: vec![],
                    param_oids: vec![],
                    param_kinds: vec![],
                    tag: Tag::Empty,
                    first: String::new(),
                    _charge: None,
                },
                0,
            ),
            1 => {
                let segment = segments.remove(0);
                let text_len = segment.text.len();
                (
                    self.make_stmt(segment, &p.type_oids, &cancel).await?,
                    text_len,
                )
            }
            _ => {
                return Err(WireErr::new(
                    "42601",
                    "cannot insert multiple commands into a prepared statement",
                )
                .into());
            }
        };
        let items = stmt.cols.len() + stmt.param_oids.len();
        stmt._charge = Some(
            self.stored
                .take(STORED_FIXED + name.len() + text_len + STORED_PER_ITEM * items)?,
        );
        self.stmts.insert(name, Arc::new(stmt));
        self.put(B::ParseComplete(ParseComplete::new()));
        Ok(())
    }

    fn bind(&mut self, b: Bind) -> Result<(), Stop> {
        let sname = b.statement_name.unwrap_or_default();
        let pname = b.portal_name.unwrap_or_default();
        name_fits(&pname, "portal")?;
        let stmt = self.stmts.get(&sname).cloned().ok_or_else(|| {
            WireErr::new(
                "26000",
                format!("prepared statement \"{sname}\" does not exist"),
            )
        })?;
        if !pname.is_empty() {
            if self.portals.contains_key(&pname) {
                return Err(
                    WireErr::new("42P03", format!("cursor \"{pname}\" already exists")).into(),
                );
            }
            let named = self.portals.len() - usize::from(self.portals.contains_key(""));
            if named >= MAX_PORTALS {
                return Err(WireErr::new(
                    "53400",
                    format!("too many portals (at most {MAX_PORTALS} per connection)"),
                )
                .into());
            }
        }
        let n = stmt.param_kinds.len();
        if b.parameters.len() != n {
            return Err(WireErr::new(
                "08P01",
                format!(
                    "bind message supplies {} parameters, but prepared statement \"{sname}\" requires {n}",
                    b.parameters.len()
                ),
            )
            .into());
        }
        let formats = formats(&b.parameter_format_codes, n, "parameter")?;
        // A value is converted on the statement's driver at a multiple of its size, as a statement text
        // is parsed: it has the same cap.
        let max = self.server.max_statement_bytes;
        if let Some(big) = b.parameters.iter().flatten().find(|p| p.len() > max) {
            return Err(WireErr::new(
                "54000",
                format!(
                    "a parameter value of {} bytes exceeds the limit of {max} bytes",
                    big.len()
                ),
            )
            .into());
        }
        let mut params = Vec::with_capacity(n);
        for (i, p) in b.parameters.iter().enumerate() {
            params.push(match p {
                None => None,
                Some(bytes) => Some(types::parameter_text(
                    bytes,
                    stmt.param_kinds[i],
                    formats[i],
                )?),
            });
        }
        let binary = formats_for(&b.result_column_format_codes, &stmt.cols)?;
        let held = STORED_FIXED
            + pname.len()
            + params
                .iter()
                .map(|p| STORED_PER_ITEM + p.as_ref().map_or(0, String::len))
                .sum::<usize>();
        let charge = self.stored.take(held)?;
        if pname.is_empty() {
            if self.suspended.as_deref() == Some("") {
                self.suspended = None;
            }
            self.portals.remove("");
        }
        self.portals.insert(
            pname,
            Portal {
                stmt,
                params,
                binary,
                state: PState::Fresh,
                cancel: Cancel::new(),
                _charge: charge,
            },
        );
        self.put(B::BindComplete(BindComplete::new()));
        Ok(())
    }

    fn describe(&mut self, d: Describe) -> Result<(), Stop> {
        let name = d.name.unwrap_or_default();
        match d.target_type {
            TARGET_TYPE_BYTE_STATEMENT => {
                let stmt = self.stmts.get(&name).cloned().ok_or_else(|| {
                    WireErr::new(
                        "26000",
                        format!("prepared statement \"{name}\" does not exist"),
                    )
                })?;
                self.put(B::ParameterDescription(ParameterDescription::new(
                    stmt.param_oids.clone(),
                )));
                self.put_row_description(&stmt, &vec![false; stmt.cols.len()]);
            }
            TARGET_TYPE_BYTE_PORTAL => {
                let (stmt, binary) = self
                    .portals
                    .get(&name)
                    .map(|p| (p.stmt.clone(), p.binary.clone()))
                    .ok_or_else(|| {
                        WireErr::new("34000", format!("portal \"{name}\" does not exist"))
                    })?;
                self.put_row_description(&stmt, &binary);
            }
            other => {
                return Err(WireErr::new(
                    "08P01",
                    format!("invalid Describe target {}", other as char),
                )
                .into());
            }
        }
        Ok(())
    }

    fn put_row_description(&mut self, stmt: &Stmt, binary: &[bool]) {
        if matches!(stmt.tag, Tag::Rows(_)) && !stmt.cols.is_empty() {
            self.put(B::RowDescription(row_description(&stmt.cols, binary)));
        } else {
            self.put(B::NoData(NoData::new()));
        }
    }

    fn close(&mut self, c: CloseMessage) {
        let name = c.name.unwrap_or_default();
        if c.target_type == TARGET_TYPE_BYTE_STATEMENT {
            self.stmts.remove(&name);
        } else if c.target_type == TARGET_TYPE_BYTE_PORTAL {
            if self.suspended.as_deref() == Some(name.as_str()) {
                self.suspended = None;
            }
            self.portals.remove(&name);
        }
        self.put(B::CloseComplete(CloseComplete::new()));
    }

    async fn execute(&mut self, e: Execute) -> Result<(), Stop> {
        self.still_allowed()?;
        let name = e.name.unwrap_or_default();
        let mut portal = self
            .portals
            .remove(&name)
            .ok_or_else(|| WireErr::new("34000", format!("portal \"{name}\" does not exist")))?;
        let limit = usize::try_from(e.max_rows).unwrap_or(0);
        let r = self.execute_portal(&name, &mut portal, limit).await;
        self.portals.insert(name, portal);
        r
    }

    async fn execute_portal(
        &mut self,
        name: &str,
        portal: &mut Portal,
        limit: usize,
    ) -> Result<(), Stop> {
        let stmt = portal.stmt.clone();
        let word = match &stmt.tag {
            Tag::Empty => {
                self.put(B::EmptyQueryResponse(EmptyQueryResponse::new()));
                return Ok(());
            }
            Tag::Control(tag, kind) => {
                self.check_tx(&stmt.first)?;
                let tag = self.control(*kind, tag);
                self.put(B::CommandComplete(CommandComplete::new(tag)));
                return Ok(());
            }
            Tag::Rows(word) => *word,
        };
        let cancel = portal.cancel.clone();
        let mut run = match std::mem::replace(&mut portal.state, PState::Done) {
            PState::Fresh => {
                self.check_tx(&stmt.first)?;
                if limit != 0 && self.suspended.as_deref().is_some_and(|s| s != name) {
                    return Err(WireErr::new(
                        "53400",
                        "only one portal at a time can be left suspended on a connection",
                    )
                    .into());
                }
                self.ctl.set(Some(cancel.clone()));
                let Some(prepared) = &stmt.prepared else {
                    return Err(WireErr::new("XX000", "statement has nothing to run").into());
                };
                let rows = self
                    .watched(&cancel, prepared.execute(&portal.params, cancel.clone()))
                    .await?
                    .map_err(sql_stop)?;
                Running { rows, carry: None }
            }
            PState::Suspended(run) => {
                self.ctl.set(Some(cancel.clone()));
                run
            }
            PState::Done => {
                self.put(B::CommandComplete(CommandComplete::new(format!(
                    "{word} 0"
                ))));
                return Ok(());
            }
            PState::Failed(e) => return Err(e.into()),
        };
        if self.suspended.as_deref() == Some(name) {
            self.suspended = None;
        }
        let (sent, finished) = self
            .pump(&mut run, &stmt.cols, &portal.binary, limit, &cancel)
            .await?;
        if finished {
            self.put(B::CommandComplete(CommandComplete::new(format!(
                "{word} {sent}"
            ))));
        } else {
            self.put(B::PortalSuspended(PortalSuspended::new()));
            self.suspended = Some(name.to_string());
            portal.state = PState::Suspended(run);
        }
        Ok(())
    }

    // ---- streaming ----

    /// Send rows from `run` until it ends or `limit` rows (0 = no limit) were sent. Returns the
    /// number sent and whether the stream ended. The next batch is pulled only when the previous is
    /// on the socket; while the socket is full the statement's deadline and cancel still act.
    async fn pump(
        &mut self,
        run: &mut Running,
        cols: &[Col],
        binary: &[bool],
        limit: usize,
        cancel: &Cancel,
    ) -> Result<(usize, bool), Stop> {
        let mut sent = 0usize;
        loop {
            if limit != 0 && sent >= limit {
                return Ok((sent, false));
            }
            let batch = match run.carry.take() {
                Some(b) => b,
                None => {
                    // Nothing ready yet: what is already encoded goes out now, not when the buffer fills.
                    let ready = if self.out.is_empty() {
                        None
                    } else {
                        run.rows.next().now_or_never()
                    };
                    if ready.is_none() && !self.out.is_empty() {
                        self.flush_rows(&mut run.rows, cancel).await?;
                    }
                    let limit = self.read_limit();
                    let next = match ready {
                        Some(n) => n,
                        None => tokio::select! {
                        biased;
                        _ = peer_gone(&mut self.rd, &mut self.buf, limit) => {
                            return Err(Ended::Gone.into());
                        }
                        _ = stop_requested(&mut self.stop) => {
                            cancel.cancel();
                            return Err(Ended::Shutdown.into());
                        }
                        n = run.rows.next() => n,
                        },
                    };
                    match next {
                        None => return Ok((sent, true)),
                        Some(Err(e)) => return Err(sql_stop(e)),
                        Some(Ok(b)) => b,
                    }
                }
            };
            let take = if limit == 0 {
                batch.num_rows()
            } else {
                (limit - sent).min(batch.num_rows())
            };
            let mut row = 0;
            while row < take {
                // The formatters are not Send: they live only inside this block, not across the flush.
                {
                    let fmts = types::formatters(&batch, cols)?;
                    row = types::encode_rows(
                        &mut self.out,
                        &batch,
                        (row, take),
                        cols,
                        binary,
                        &fmts,
                        FLUSH_AT,
                    )?;
                }
                if self.out.len() >= FLUSH_AT {
                    self.flush_rows(&mut run.rows, cancel).await?;
                }
            }
            if take < batch.num_rows() {
                run.carry = Some(batch.slice(take, batch.num_rows() - take));
            }
            sent += take;
        }
    }

    /// Write the output buffer while the statement's limits keep acting: a client that does not read
    /// blocks the write. The deadline ends it by closing the connection (part of a message may already be
    /// on the wire). A cancel ends the statement but not the write: what is in the buffer is whole
    /// messages, so it is written out (within the deadline), and then the statement ends with 57014 at a
    /// message boundary and the session goes on.
    async fn flush_rows(&mut self, rows: &mut RowStream, cancel: &Cancel) -> Result<(), Stop> {
        let deadline = rows.deadline_at();
        let mut ended = None;
        let mut unsent = None;
        loop {
            tokio::select! {
                biased;
                w = push(&mut self.wr, &mut self.out) => {
                    w.map_err(|_| Ended::Gone)?;
                    break;
                }
                e = rows.expired(), if ended.is_none() => {
                    if e.class() != ErrorClass::Cancelled {
                        return Err(Ended::Aborted.into());
                    }
                    ended = Some(e);
                }
                _ = tokio::time::sleep_until(deadline), if ended.is_some() => {
                    return Err(Ended::Aborted.into());
                }
                _ = stop_requested(&mut self.stop) => {
                    cancel.cancel();
                    return Err(Ended::Shutdown.into());
                }
                _ = tick(&mut self.recheck) => self.check_unread(&mut unsent)?,
            }
        }
        match ended {
            Some(e) => Err(sql_stop(e)),
            None => Ok(()),
        }
    }
}

/// A name a statement or portal is stored under is at most [`MAX_NAME`] bytes.
fn name_fits(name: &str, what: &str) -> Result<(), WireErr> {
    if name.len() > MAX_NAME {
        return Err(WireErr::new(
            "42622",
            format!(
                "{what} name of {} bytes is too long (at most {MAX_NAME})",
                name.len()
            ),
        ));
    }
    Ok(())
}

fn row_description(cols: &[Col], binary: &[bool]) -> RowDescription {
    RowDescription::new(
        cols.iter()
            .zip(binary)
            .map(|(c, b)| {
                FieldDescription::new(
                    c.name.clone(),
                    0,
                    0,
                    c.kind.oid(),
                    c.kind.size(),
                    -1,
                    i16::from(*b),
                )
            })
            .collect(),
    )
}

/// The format of each of `n` values from the codes of a Bind message: none (all text), one (all) or
/// one per value.
fn formats(codes: &[i16], n: usize, what: &str) -> Result<Vec<bool>, WireErr> {
    let one = |c: i16| match c {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(WireErr::new(
            "08P01",
            format!("unsupported format code {other}"),
        )),
    };
    match codes.len() {
        0 => Ok(vec![false; n]),
        1 => Ok(vec![one(codes[0])?; n]),
        k if k == n => codes.iter().map(|c| one(*c)).collect(),
        k => Err(WireErr::new(
            "08P01",
            format!("bind message has {k} {what} formats but {n} {what}s"),
        )),
    }
}

/// Result formats; binary for a type the wire cannot send that way is refused here.
fn formats_for(codes: &[i16], cols: &[Col]) -> Result<Vec<bool>, WireErr> {
    let binary = formats(codes, cols.len(), "result column")?;
    for (b, c) in binary.iter().zip(cols) {
        if *b && !c.kind.binary_ok() {
            return Err(WireErr::new(
                "0A000",
                format!(
                    "binary format is not supported for column \"{}\" of its type",
                    c.name
                ),
            ));
        }
    }
    Ok(binary)
}
