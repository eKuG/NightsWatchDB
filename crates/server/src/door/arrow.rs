//! The OpenTelemetry Arrow (OTAP) routes of the door: `ArrowTraces`,
//! `ArrowLogs` and `ArrowMetrics`. Each call is a bidirectional stream. The
//! sender writes `BatchArrowRecords` messages; the door decodes them in order
//! with one decoder per stream, stores each batch as ordinary OTLP records and
//! answers it with one `BatchStatus` once every record it became is durable.
//!
//! The rule of the unary door holds for every message: its call slot, its
//! bytes and the memory to expand and decode it are taken before they are
//! used, and given back when the work they cover is done or durable. A stream
//! that waits for its next message holds none of them. What it keeps between
//! messages is its decoder's dictionaries, charged to a pool of their own.

use super::{
    CALLS_LIMIT, Chunks, DEADLINE_EXCEEDED, DECODE_FIXED, Encoding, Fail, INTERNAL,
    INVALID_ARGUMENT, MAX_MESSAGE, RESOURCE_EXHAUSTED, Reply, Shared, Signal, UNAVAILABLE,
    WIRE_LIMIT, WORK_LIMIT, ZSTD_DECODE_FIXED, charge, claimed_size, decode_charge, decompress,
    encoding_of, is_grpc, percent_encode, reply, reply_headers, take, varint,
};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, Response};
use http_body_util::BodyExt;
use hyper::body::{Frame, Incoming};
use nwdb_otap::ErrorKind;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

const TRACES_PATH: &str =
    "/opentelemetry.proto.experimental.arrow.v1.ArrowTracesService/ArrowTraces";
const LOGS_PATH: &str = "/opentelemetry.proto.experimental.arrow.v1.ArrowLogsService/ArrowLogs";
const METRICS_PATH: &str =
    "/opentelemetry.proto.experimental.arrow.v1.ArrowMetricsService/ArrowMetrics";

const OK: u8 = 0;

/// The signal of an Arrow stream, or `None` when `req` is not one.
pub(super) fn route(shared: &Shared, req: &Request<Incoming>) -> Option<Signal> {
    let signal = match req.uri().path() {
        TRACES_PATH => Signal::Traces(shared.traces),
        LOGS_PATH => Signal::Logs(shared.logs),
        METRICS_PATH => Signal::Metrics(shared.metrics),
        _ => return None,
    };
    (is_grpc(req) && req.method() == Method::POST).then_some(signal)
}

/// Serves one Arrow stream. The work runs in a task of its own, which sends
/// the response headers with the first status: a stream that ends before it
/// has a status to send gets a trailers-only reply.
pub(super) async fn serve(
    shared: Arc<Shared>,
    req: Request<Incoming>,
    signal: Signal,
) -> Response<Reply> {
    let enc = match encoding_of(&req) {
        Ok(enc) => enc,
        Err(fail) => return reply(Err(fail)),
    };
    let Ok(open) = shared.streams.clone().try_acquire_owned() else {
        return reply(Err(Fail::new(
            UNAVAILABLE,
            "the server has max_arrow_streams Arrow streams open; retry with back-off",
        )));
    };
    let (head, response) = oneshot::channel();
    tokio::spawn(run(shared, req.into_body(), signal, enc, open, head));
    response
        .await
        .unwrap_or_else(|_| reply(Err(Fail::new(INTERNAL, "the stream ended without a reply"))))
}

/// The decoder's bounds, cut to what the pools can hold: the dictionaries of
/// one stream to the dictionary pool, the IPC data of one message to the
/// decoding pool, and one row to what the decoding pool can charge for a
/// request that holds it.
fn limits(shared: &Shared, signal: Signal) -> nwdb_otap::Limits {
    let d = nwdb_otap::Limits::default();
    let row = (shared.work_cap.saturating_sub(signal.fixed()) / signal.factor()).min(MAX_MESSAGE);
    nwdb_otap::Limits {
        max_dictionary_bytes: d.max_dictionary_bytes.min(shared.dicts_cap as u64),
        max_ipc_bytes: d.max_ipc_bytes.min(shared.work_cap as u64),
        max_row_bytes: d.max_row_bytes.min(row as u64),
        ..d
    }
}

async fn run(
    shared: Arc<Shared>,
    body: Incoming,
    signal: Signal,
    enc: Encoding,
    open: OwnedSemaphorePermit,
    head: oneshot::Sender<Response<Reply>>,
) {
    let otap = match signal {
        Signal::Traces(_) => nwdb_otap::Signal::Traces,
        Signal::Logs(_) => nwdb_otap::Signal::Logs,
        Signal::Metrics(_) => nwdb_otap::Signal::Metrics,
    };
    let mut stop = shared.stop.clone();
    let mut p = Pipe {
        decoder: Some(nwdb_otap::Stream::new(otap, limits(&shared, signal))),
        dict: None,
        unacked: Arc::new(Semaphore::new(shared.max_unacked.max(1))),
        body: Messages {
            chunks: Chunks {
                body,
                stall: shared.stall,
                deadline: None,
            },
            rest: Bytes::new(),
        },
        out: Out::new(head),
        waiters: JoinSet::new(),
        first: true,
        born: Instant::now(),
        shared,
        signal,
        enc,
    };
    let end = loop {
        while p.waiters.try_join_next().is_some() {}
        // On shutdown the stream stops reading. A message that was read whole
        // is stored and answered; one that was not is dropped with its charges.
        let read = tokio::select! {
            biased;
            () = stopped(&mut stop) => Err(Fail::new(
                UNAVAILABLE,
                "the server is shutting down; send the batches without a status again",
            )),
            read = p.read() => read,
        };
        match read {
            Ok(read) => match p.store(read).await {
                Ok(()) => p.first = false,
                Err(end) => break end,
            },
            Err(end) => break end,
        }
    };
    // What the stream kept between messages goes first, then every status
    // owed is sent as its batch becomes durable.
    p.decoder = None;
    p.dict = None;
    while p.waiters.join_next().await.is_some() {}
    drop(open);
    p.out.finish(end);
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|s| *s).await;
}

/// The state of one stream.
struct Pipe {
    shared: Arc<Shared>,
    signal: Signal,
    enc: Encoding,
    body: Messages,
    /// The stream's decoder. It is out of here only while a message is
    /// decoded on a blocking thread.
    decoder: Option<nwdb_otap::Stream>,
    /// The decoder's dictionaries, taken from the dictionary pool.
    dict: Option<OwnedSemaphorePermit>,
    /// One permit for each batch read and not yet answered.
    unacked: Arc<Semaphore>,
    out: Out,
    /// One task for each batch that waits for its records to be durable.
    waiters: JoinSet<()>,
    /// No message has been stored yet.
    first: bool,
    born: Instant,
}

/// A message read off the stream, and what its batch holds.
struct Read {
    compressed: bool,
    data: Vec<u8>,
    owed: Owed,
}

/// Why a message is not stored.
enum Refused {
    /// The data is at fault: not valid OTAP (`INVALID_ARGUMENT`) or over a
    /// limit (`RESOURCE_EXHAUSTED`).
    Data(u8, String),
    /// Anything else ends the stream with this status.
    End(Fail),
}

impl From<Fail> for Refused {
    fn from(f: Fail) -> Self {
        Refused::End(f)
    }
}

fn refused(e: nwdb_otap::Error) -> Refused {
    match e.kind() {
        ErrorKind::Invalid => Refused::Data(INVALID_ARGUMENT, e.to_string()),
        ErrorKind::TooLarge => Refused::Data(RESOURCE_EXHAUSTED, e.to_string()),
    }
}

impl Pipe {
    /// Reads the next message: its header, then, holding a place among the
    /// un-acknowledged batches, a call slot and its length in the bytes-read
    /// pool, its payload.
    async fn read(&mut self) -> Result<Read, Fail> {
        let s = self.shared.clone();
        let left = s.max_age.saturating_sub(self.born.elapsed());
        let (wait, why) = if left < s.idle {
            (left, "the stream reached arrow_max_age; open a new one")
        } else {
            (s.idle, "no message within arrow_idle_timeout")
        };
        let (compressed, len) = self.body.head(wait, why, s.stall, self.enc).await?;
        // While a stream is not read, what its sender has pushed fills the
        // connection's flow-control window, which is no larger than one
        // stream's (serve.rs): the other streams of the connection stall with
        // it. So every wait for a limit lasts at most budget_wait.
        let unacked = take(
            &self.unacked,
            1,
            s.budget_wait,
            "the un-acknowledged batches of the stream (arrow_max_unacked)",
        )
        .await?;
        let slot = take(&s.calls, 1, s.budget_wait, CALLS_LIMIT).await?;
        if len > s.wire_cap {
            // The batch id is inside the payload, which is never read.
            return Err(Fail::new(
                RESOURCE_EXHAUSTED,
                format!(
                    "a message of {len} bytes is more than the bytes-read half of \
                     max_inflight_bytes ({})",
                    s.wire_cap
                ),
            ));
        }
        let wire = charge(&s.wire, s.wire_cap, len, s.budget_wait, WIRE_LIMIT).await?;
        let data = self.body.payload(len, s.stall, s.receive).await?;
        Ok(Read {
            compressed,
            data,
            owed: Owed {
                unacked,
                slot,
                wire,
                id: None,
                durable: Vec::new(),
                refused: None,
            },
        })
    }

    /// Decodes and stores one message. The batch is answered by a task of its
    /// own once its records are durable, so the next message is read without
    /// waiting for that. `Err` ends the stream with that status.
    async fn store(&mut self, read: Read) -> Result<(), Fail> {
        let Read {
            compressed,
            data,
            mut owed,
        } = read;
        match self.ingest(compressed, data, &mut owed).await {
            Ok(id) => {
                let tx = self.out.start();
                self.waiters.spawn(owed.answer(self.shared.clone(), id, tx));
                Ok(())
            }
            Err(Refused::End(end)) => Err(end),
            Err(Refused::Data(code, why)) => Err(self.refuse(owed, code, why)),
        }
    }

    /// Ends the stream for a message whose data is at fault. On the first
    /// message nothing earlier can be to blame: the batch gets a permanent
    /// status. On a later one the stream's own state might be, so the batch
    /// gets none and its sender sends it again on a new stream, where it is
    /// the first message.
    fn refuse(&mut self, owed: Owed, code: u8, why: String) -> Fail {
        match owed.id.filter(|_| self.first) {
            Some(id) => {
                let tx = self.out.start();
                let _ = tx.send((Frame::data(status(id, code, &why)), Some(owed.unacked)));
                Fail::new(OK, "")
            }
            // Not a protobuf message: there is no batch id to answer.
            None if self.first => Fail::new(code, why),
            None => Fail::new(
                UNAVAILABLE,
                format!(
                    "a batch could not be stored ({why}); it is not acknowledged: send it again \
                     on a new stream"
                ),
            ),
        }
    }

    /// Expands, decodes and hands one message to the engine, request by
    /// request. Returns its batch id.
    async fn ingest(
        &mut self,
        compressed: bool,
        data: Vec<u8>,
        owed: &mut Owed,
    ) -> Result<i64, Refused> {
        let shared = self.shared.clone();
        let signal = self.signal;
        let (message, expanded) = if compressed {
            let (message, permit) = expand(&shared, self.enc, data).await?;
            (message, Some(permit))
        } else {
            (data, None)
        };
        owed.id = batch_id(&message);
        let Some(decoder) = self.decoder.as_ref() else {
            return Err(Fail::new(INTERNAL, "the stream's decoder failed").into());
        };
        let declared = decoder.measure(&message).map_err(refused)?;
        let held = expanded
            .as_ref()
            .map_or(0, OwnedSemaphorePermit::num_permits);
        let ipc = take_more(
            &shared,
            held,
            usize::try_from(declared).unwrap_or(usize::MAX),
        )
        .await?;
        let mut decoder = self.decoder.take().expect("checked above");
        let (decoder, decoded) = tokio::task::spawn_blocking(move || {
            let decoded = decoder.decode(&message);
            drop(message);
            (decoder, decoded)
        })
        .await
        .map_err(|_| Fail::new(INTERNAL, "decoding failed"))?;
        self.decoder = Some(decoder);
        drop(expanded);
        let batch = decoded.map_err(refused)?;
        self.charge_dictionaries()?;
        let id = batch.batch_id();

        // Each request is charged, decoded and handed to the engine as the
        // unary door does with one export. Its charge is given back when its
        // record is durable. The door chooses where the batch is cut, so it
        // cuts no wider than the decoding pool can still charge for one
        // request while the batch holds its own charge. A request that needs
        // more is then one row (a span, a log record or a data point) that
        // needs more alone, and is too large for every signal: the unary
        // door's way of running a large trace or log request alone does not
        // apply to a request the door cut itself.
        let room = shared
            .work_cap
            .saturating_sub(ipc.num_permits())
            .saturating_sub(signal.fixed())
            / signal.factor();
        let mut requests = batch.requests(shared.request_bytes.min(room).max(1));
        loop {
            let (back, next) = tokio::task::spawn_blocking(move || {
                let next = requests.next();
                (requests, next)
            })
            .await
            .map_err(|_| Fail::new(INTERNAL, "building a request failed"))?;
            requests = back;
            let Some(request) = next else { break };
            let request = request.map_err(refused)?;
            let want = decode_charge(signal, Encoding::Identity, request.len());
            let work = take_more(&shared, ipc.num_permits(), want).await?;
            let (request, decoded) = tokio::task::spawn_blocking(move || {
                let decoded = signal.decode_with_stats(&request);
                (request, decoded)
            })
            .await
            .map_err(|_| Fail::new(INTERNAL, "decoding failed"))?;
            let (batches, _) =
                decoded.map_err(|e| Refused::Data(INVALID_ARGUMENT, e.to_string()))?;
            if batches.iter().all(|b| b.num_rows() == 0) {
                continue;
            }
            let (tx, rx) = oneshot::channel();
            let stored = shared
                .engine
                .ingest(signal.tag(), request, batches, move |result| {
                    drop(work);
                    let _ = tx.send(result);
                });
            match stored {
                Ok(()) => owed.durable.push(rx),
                Err(e) => {
                    let fail = shared.fail(&e);
                    if fail.0 != UNAVAILABLE {
                        return Err(fail.into());
                    }
                    // No room: the batch is answered UNAVAILABLE once what was
                    // taken is durable, and the stream goes on, its decoder
                    // intact.
                    owed.refused = Some(fail.1);
                    break;
                }
            }
        }
        Ok(id)
    }

    /// Takes what the decoder's dictionaries grew by from the dictionary pool,
    /// without waiting, and gives back what they shrank by.
    fn charge_dictionaries(&mut self) -> Result<(), Fail> {
        let now = self.decoder.as_ref().map_or(0, |d| d.dictionary_bytes());
        let now = usize::try_from(now).unwrap_or(usize::MAX);
        let had = self
            .dict
            .as_ref()
            .map_or(0, OwnedSemaphorePermit::num_permits);
        if now > had {
            let more = u32::try_from(now - had)
                .ok()
                .and_then(|n| self.shared.dicts.clone().try_acquire_many_owned(n).ok())
                .ok_or_else(|| {
                    Fail::new(
                        UNAVAILABLE,
                        "the Arrow streams' dictionaries fill arrow_dictionary_bytes; send the \
                         batches without a status again on a new stream",
                    )
                })?;
            match &mut self.dict {
                Some(dict) => dict.merge(more),
                None => self.dict = Some(more),
            }
        } else if let Some(dict) = &mut self.dict {
            drop(dict.split(had - now));
        }
        Ok(())
    }
}

/// A batch whose status is owed, and what it holds until the status is sent:
/// its call slot and its bytes-read charge (given back then, as the unary door
/// gives them back with its reply), and its place among the un-acknowledged
/// batches (given back when the status leaves).
struct Owed {
    unacked: OwnedSemaphorePermit,
    slot: OwnedSemaphorePermit,
    wire: OwnedSemaphorePermit,
    id: Option<i64>,
    durable: Vec<oneshot::Receiver<nwdb_core::Result<()>>>,
    /// The engine had no room for a record of the batch.
    refused: Option<String>,
}

impl Owed {
    /// Waits until every record of the batch is durable, then sends its
    /// status: OK, or UNAVAILABLE when a record was refused or failed.
    async fn answer(self, shared: Arc<Shared>, id: i64, tx: Sender) {
        let mut why = self.refused;
        for rx in self.durable {
            let failed = match rx.await {
                Ok(Ok(())) => continue,
                Ok(Err(e)) => shared.fail(&e).1,
                Err(_) => "the engine dropped the request".to_owned(),
            };
            why.get_or_insert(failed);
        }
        let (code, message) = why.map_or((OK, String::new()), |w| (UNAVAILABLE, w));
        drop((self.slot, self.wire));
        let _ = tx.send((Frame::data(status(id, code, &message)), Some(self.unacked)));
    }
}

/// Expands a compressed message as the unary door does: under a charge for
/// the size it states, or the size assumed for a zstd frame that states none,
/// and once more under the whole limit if it turns out larger than assumed.
async fn expand(
    shared: &Shared,
    enc: Encoding,
    data: Vec<u8>,
) -> Result<(Vec<u8>, OwnedSemaphorePermit), Fail> {
    let (mut claim, mut exact) = claimed_size(enc, &data)?;
    let mut input = data;
    loop {
        let want = expand_charge(enc, claim);
        let work = charge(
            &shared.work,
            shared.work_cap,
            want,
            shared.budget_wait,
            WORK_LIMIT,
        )
        .await?;
        let (out, back) =
            tokio::task::spawn_blocking(move || (decompress(enc, &input, claim, exact), input))
                .await
                .map_err(|_| Fail::new(INTERNAL, "decompression failed"))?;
        input = back;
        match out? {
            Some(message) => {
                // From here on the charge covers the expanded message only.
                let mut work = work;
                drop(work.split(work.num_permits().saturating_sub(message.capacity())));
                return Ok((message, work));
            }
            None if exact => {
                return Err(Fail::new(
                    INVALID_ARGUMENT,
                    "the message does not expand to the size it claims",
                ));
            }
            None if claim >= MAX_MESSAGE => {
                return Err(Fail::new(
                    RESOURCE_EXHAUSTED,
                    format!("the message expands to more than the limit of {MAX_MESSAGE} bytes"),
                ));
            }
            None => {
                drop(work);
                (claim, exact) = (MAX_MESSAGE, false);
            }
        }
    }
}

/// What expanding a message of `claim` bytes takes from the decoding pool:
/// the vector it is expanded into, which has up to twice its length, and the
/// decompressor's own state (gzip's is inside [`DECODE_FIXED`]).
fn expand_charge(enc: Encoding, claim: usize) -> usize {
    let zstd = if enc == Encoding::Zstd {
        ZSTD_DECODE_FIXED
    } else {
        0
    };
    claim
        .saturating_mul(2)
        .saturating_add(DECODE_FIXED)
        .saturating_add(zstd)
}

/// Takes `want` bytes of the decoding pool for a message that holds `held` of
/// it already. A charge the pool can never grant while the message holds what
/// it holds is the data's fault (too large), not the server being busy.
async fn take_more(
    shared: &Shared,
    held: usize,
    want: usize,
) -> Result<OwnedSemaphorePermit, Refused> {
    let need = held.saturating_add(want);
    if need > shared.work_cap {
        return Err(Refused::Data(
            RESOURCE_EXHAUSTED,
            format!(
                "the batch needs {need} bytes at once to be decoded, more than the decoding half \
                 of max_inflight_bytes ({}); send smaller batches",
                shared.work_cap
            ),
        ));
    }
    let n = u32::try_from(want).unwrap_or(u32::MAX);
    Ok(take(&shared.work, n, shared.budget_wait, WORK_LIMIT).await?)
}

/// The `batch_id` (field 1) of a `BatchArrowRecords` message: the last one,
/// as a protobuf decoder takes it, or 0 when there is none. `None` when the
/// message is not protobuf.
fn batch_id(m: &[u8]) -> Option<i64> {
    fn read(m: &[u8], at: &mut usize) -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = *m.get(*at)?;
            *at += 1;
            v |= u64::from(b & 0x7f) << shift;
            if b < 0x80 {
                return Some(v);
            }
        }
        None
    }
    let (mut id, mut at) = (0, 0);
    while at < m.len() {
        let key = read(m, &mut at)?;
        let skip = match key & 7 {
            0 => {
                let v = read(m, &mut at)?;
                if key >> 3 == 1 {
                    id = v as i64;
                }
                0
            }
            1 => 8,
            2 => usize::try_from(read(m, &mut at)?).ok()?,
            5 => 4,
            _ => return None,
        };
        at = at.checked_add(skip)?;
    }
    (at == m.len()).then_some(id)
}

/// `BatchStatus { int64 batch_id = 1; StatusCode status_code = 2; string
/// status_message = 3; }` as one uncompressed gRPC message.
fn status(id: i64, code: u8, message: &str) -> Bytes {
    let mut m = Vec::new();
    if id != 0 {
        m.push(0x08);
        varint(&mut m, id as u64);
    }
    if code != OK {
        m.push(0x10);
        varint(&mut m, u64::from(code));
    }
    if !message.is_empty() {
        m.push(0x1a);
        varint(&mut m, message.len() as u64);
        m.extend_from_slice(message.as_bytes());
    }
    let mut framed = Vec::with_capacity(5 + m.len());
    framed.push(0);
    framed.extend_from_slice(&(m.len() as u32).to_be_bytes());
    framed.extend_from_slice(&m);
    framed.into()
}

// ---- reading ----

/// The request body of a stream, read message by message. `rest` holds what
/// was read past the end of the previous message: less than one DATA frame.
struct Messages {
    chunks: Chunks,
    rest: Bytes,
}

impl Messages {
    /// The compressed flag and the length of the next message. The wait for
    /// its first byte lasts at most `idle`, after which the stream ends with
    /// status OK and `why`, as it does when the sender half-closes; the rest
    /// of the header must follow within `stall`.
    async fn head(
        &mut self,
        idle: Duration,
        why: &str,
        stall: Duration,
        enc: Encoding,
    ) -> Result<(bool, usize), Fail> {
        let mut head = [0u8; 5];
        let mut have = 0;
        while have < head.len() {
            if self.rest.is_empty() {
                self.chunks.deadline = None;
                self.chunks.stall = if have == 0 { idle } else { stall };
                self.rest = match self.chunks.next().await {
                    Ok(Some(chunk)) => chunk,
                    Ok(None) if have == 0 => return Err(Fail::new(OK, "")),
                    Err(Fail(DEADLINE_EXCEEDED, _)) if have == 0 => return Err(Fail::new(OK, why)),
                    Ok(None) => {
                        return Err(Fail::new(
                            INVALID_ARGUMENT,
                            "the stream ends inside a message",
                        ));
                    }
                    Err(e) => return Err(e),
                };
            }
            let n = self.rest.len().min(head.len() - have);
            head[have..have + n].copy_from_slice(&self.rest.split_to(n));
            have += n;
        }
        let compressed = match head[0] {
            0 => false,
            1 => true,
            _ => return Err(Fail::new(INVALID_ARGUMENT, "bad compressed flag")),
        };
        if compressed && enc == Encoding::Identity {
            return Err(Fail::new(
                INVALID_ARGUMENT,
                "compressed message without grpc-encoding",
            ));
        }
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        if len > MAX_MESSAGE {
            return Err(Fail::new(
                RESOURCE_EXHAUSTED,
                format!("message of {len} bytes is over the limit of {MAX_MESSAGE}"),
            ));
        }
        Ok((compressed, len))
    }

    /// The `len` bytes of a message's payload, within `receive` of now and
    /// with no silence longer than `stall`.
    async fn payload(
        &mut self,
        len: usize,
        stall: Duration,
        receive: Duration,
    ) -> Result<Vec<u8>, Fail> {
        self.chunks.stall = stall;
        self.chunks.deadline = Some(Instant::now() + receive);
        let mut data = Vec::with_capacity(len);
        while data.len() < len {
            if self.rest.is_empty() {
                self.rest = self.chunks.next().await?.ok_or_else(|| {
                    Fail::new(INVALID_ARGUMENT, "the message is shorter than its length")
                })?;
            }
            let n = self.rest.len().min(len - data.len());
            data.extend_from_slice(&self.rest.split_to(n));
        }
        Ok(data)
    }
}

// ---- the response ----

/// One frame of the response body and, with a status, its batch's place among
/// the un-acknowledged ones, given back when hyper takes the frame to send it.
type Item = (Frame<Bytes>, Option<OwnedSemaphorePermit>);
/// Unbounded, because what it holds is bounded by those places: at most
/// `arrow_max_unacked` statuses and the trailers.
type Sender = mpsc::UnboundedSender<Item>;

struct Statuses(mpsc::UnboundedReceiver<Item>);

impl hyper::body::Body for Statuses {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.0
            .poll_recv(cx)
            .map(|item| item.map(|(frame, _sent)| Ok(frame)))
    }
}

/// The response of a stream. Its headers go out with the first status.
struct Out {
    head: Option<(
        oneshot::Sender<Response<Reply>>,
        mpsc::UnboundedReceiver<Item>,
    )>,
    tx: Sender,
}

impl Out {
    fn new(head: oneshot::Sender<Response<Reply>>) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        Self {
            head: Some((head, rx)),
            tx,
        }
    }

    /// Sends the response headers, the first time, and returns the sender of
    /// the body.
    fn start(&mut self) -> Sender {
        if let Some((head, rx)) = self.head.take() {
            let response = reply_headers()
                .body(Statuses(rx).boxed())
                .expect("static headers are valid");
            let _ = head.send(response);
        }
        self.tx.clone()
    }

    /// Ends the response with `end` in its trailers, or as a trailers-only
    /// reply if nothing was sent.
    fn finish(mut self, end: Fail) {
        if let Some((head, _)) = self.head.take() {
            let _ = head.send(reply(Err(end)));
            return;
        }
        let Fail(code, message) = end;
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from(u16::from(code)));
        if !message.is_empty() {
            let text = HeaderValue::from_str(&percent_encode(&message))
                .expect("percent-encoded text is a valid header value");
            trailers.insert("grpc-message", text);
        }
        let _ = self.tx.send((Frame::trailers(trailers), None));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[derive(Clone, PartialEq, prost::Message)]
    struct BatchStatus {
        #[prost(int64, tag = "1")]
        batch_id: i64,
        #[prost(int32, tag = "2")]
        status_code: i32,
        #[prost(string, tag = "3")]
        status_message: String,
    }

    #[test]
    fn a_status_is_the_protobuf_message_with_grpc_framing() {
        for (id, code, message) in [
            (0, 0, ""),
            (1, 0, ""),
            (7, 3, "bad"),
            (-1, 14, "retry"),
            (i64::MAX, 8, "too large"),
            (i64::MIN, 14, ""),
        ] {
            let framed = status(id, code, message);
            assert_eq!(framed[0], 0);
            let len = u32::from_be_bytes(framed[1..5].try_into().unwrap()) as usize;
            assert_eq!(len, framed.len() - 5);
            let want = BatchStatus {
                batch_id: id,
                status_code: i32::from(code),
                status_message: message.to_owned(),
            };
            assert_eq!(&framed[5..], want.encode_to_vec().as_slice());
        }
    }

    #[test]
    fn the_batch_id_is_found_as_a_protobuf_decoder_finds_it() {
        let ld = |field: u8, data: &[u8]| {
            let mut v = vec![field << 3 | 2];
            varint(&mut v, data.len() as u64);
            v.extend_from_slice(data);
            v
        };
        let id = |n: i64| {
            let mut v = vec![0x08];
            varint(&mut v, n as u64);
            v
        };
        assert_eq!(batch_id(&[]), Some(0));
        assert_eq!(batch_id(&id(5)), Some(5));
        assert_eq!(batch_id(&id(-2)), Some(-2));
        // Fields in any order; the last batch id wins.
        let m = [ld(2, b"payload"), id(3), ld(3, b"headers"), id(9)].concat();
        assert_eq!(batch_id(&m), Some(9));
        // Not protobuf: a length past the end, a cut varint, wire type 7.
        assert_eq!(batch_id(&ld(2, b"payload")[..4]), None);
        assert_eq!(batch_id(&[0x08, 0x80]), None);
        assert_eq!(batch_id(b"\x0fgarbage"), None);
    }
}
