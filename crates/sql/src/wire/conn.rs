//! One client connection: start-up, the simple and extended query protocols, streaming of results.
//!
//! Memory held per connection: the read buffer (at most one incoming message, which is at most
//! `max_message_bytes`, plus the start of the next; it grows only as the bytes arrive and is given
//! back after a large message), the output buffer (flushed once it
//! holds `FLUSH_AT` bytes, so at most that plus one row), and one `RecordBatch` of the result being
//! encoded. Nothing else of a result is held: the next batch is only pulled after the previous one is
//! on the socket.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use bytes::{Buf, Bytes, BytesMut};
use futures::{FutureExt, StreamExt};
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
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{OwnedSemaphorePermit, oneshot, watch};

use super::error::{WireErr, from_sql, scrub};
use super::types::{self, Col, Kind};
use super::{Budget, Charge, Ctl, Server};
use crate::statement::Segment;
use crate::{Cancel, ErrorClass, Prepared, RowStream, SERVER_VERSION, SqlError, StatementKind};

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
    rd: OwnedReadHalf,
    wr: OwnedWriteHalf,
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
    stop: watch::Receiver<bool>,
    (id, heard): (u64, Arc<AtomicBool>),
    mut kill: oneshot::Receiver<()>,
) {
    let _ = socket.set_nodelay(true);
    let (rd, wr) = socket.into_split();
    let mut ctx = DecodeContext::default();
    ctx.awaiting_frontend_ssl = false;
    ctx.awaiting_frontend_startup = false;
    let mut conn = Conn {
        server: server.clone(),
        rd,
        wr,
        stop,
        buf: BytesMut::new(),
        out: BytesMut::new(),
        ctx,
        ctl: Arc::new(Ctl::default()),
        _registration: None,
        stored: Arc::new(Budget {
            limit: server.stored_share,
            used: AtomicUsize::new(0),
        }),
        heard,
        stmts: HashMap::new(),
        portals: HashMap::new(),
        suspended: None,
        tx: Tx::Idle,
        skip: false,
    };
    let started = tokio::select! {
        // Closed to make room for a newer socket.
        true = async { (&mut kill).await.is_ok() } => return,
        r = tokio::time::timeout(server.startup_timeout, conn.handshake()) => r,
    };
    server.settled(id);
    match started {
        Ok(Ok(true)) => {}
        // A cancel request, or a client that did not finish start-up.
        Ok(Ok(false)) | Err(_) => return,
        Ok(Err(why)) => return conn.finish(why).await,
    }
    let why = conn.session().await;
    conn.finish(why).await;
}

/// Resolves when the server has been told to stop.
async fn stop_requested(rx: &mut watch::Receiver<bool>) {
    // A dropped sender also means the server is gone.
    let _ = rx.wait_for(|v| *v).await;
}

/// Resolves when the client has closed or reset the connection. What the client sends in the meantime
/// is read into the input buffer, which the session reads from next, so the socket can tell a close
/// from more input; once the buffer holds all it may, nothing more is read and this never resolves.
async fn peer_gone(rd: &mut OwnedReadHalf, buf: &mut BytesMut, limit: usize) {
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
    /// slot) at its deadline.
    async fn flush(&mut self) -> Result<(), Ended> {
        while !self.out.is_empty() {
            tokio::select! {
                biased;
                w = self.wr.write_buf(&mut self.out) => {
                    w.map_err(|_| Ended::Io)?;
                }
                _ = stop_requested(&mut self.stop) => return Err(Ended::Shutdown),
                e = expiry(&mut self.portals, &self.suspended), if self.suspended.is_some() => {
                    self.expire_suspended(e);
                }
            }
        }
        Ok(())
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
    /// reset the connection under it.
    async fn finish(mut self, why: Ended) {
        match &why {
            Ended::Fatal(e) => self.put_error("FATAL", e),
            Ended::Shutdown => self.put_error(
                "FATAL",
                &WireErr::new(
                    "57P01",
                    "terminating connection due to administrator command",
                ),
            ),
            _ => return,
        }
        let second = Duration::from_secs(1);
        let _ = tokio::time::timeout(second, self.wr.write_all(&self.out)).await;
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

    /// One untagged start-up phase packet, without its length.
    async fn startup_packet(&mut self) -> Result<BytesMut, Ended> {
        let cap = self.server.max_message_bytes.min(STARTUP_MAX);
        loop {
            if self.buf.len() >= 4 {
                let len = i32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]);
                if len < 8 || len as usize > cap {
                    return Err(Ended::Fatal(WireErr::new(
                        "08P01",
                        "invalid length of startup packet",
                    )));
                }
                if self.buf.len() >= len as usize {
                    let mut p = self.buf.split_to(len as usize);
                    p.advance(4);
                    return Ok(p);
                }
            }
            self.fill().await?;
        }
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
    async fn handshake(&mut self) -> Result<bool, Ended> {
        loop {
            let mut p = self.startup_packet().await?;
            match p.get_i32() {
                // SSLRequest and GSSENCRequest: no encryption here.
                80877103 | 80877104 => self.wr.write_all(b"N").await.map_err(|_| Ended::Io)?,
                80877102 => {
                    self.cancel_request(&p);
                    return Ok(false);
                }
                code => {
                    self.startup(code, p).await?;
                    return Ok(true);
                }
            }
        }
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

    async fn startup(&mut self, code: i32, p: BytesMut) -> Result<(), Ended> {
        let (major, minor) = ((code >> 16) & 0xffff, code & 0xffff);
        if major != 3 {
            return Err(Ended::Fatal(WireErr::new(
                "0A000",
                format!("unsupported frontend protocol {major}.{minor}: server supports 3.0"),
            )));
        }
        let mut params = HashMap::new();
        let mut unsupported = vec![];
        let mut parts = p[..].split(|b| *b == 0);
        while let (Some(k), Some(v)) = (parts.next(), parts.next()) {
            if k.is_empty() {
                break;
            }
            let (k, v) = (
                String::from_utf8_lossy(k).into_owned(),
                String::from_utf8_lossy(v).into_owned(),
            );
            if k.starts_with("_pq_.") {
                unsupported.push(k);
            } else {
                params.insert(k, v);
            }
        }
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
        if minor != 0 || !unsupported.is_empty() {
            self.put(B::NegotiateProtocolVersion(NegotiateProtocolVersion::new(
                196608,
                unsupported,
            )));
        }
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
        while !self.out.is_empty() {
            tokio::select! {
                biased;
                w = self.wr.write_buf(&mut self.out) => {
                    w.map_err(|_| Ended::Gone)?;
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
