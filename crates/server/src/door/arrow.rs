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
//!
//! A stream never waits for a pool while it holds a part of that pool: what a
//! message needs of the decoding pool beyond its expansion is taken at once,
//! or everything is given back and taken again in one wait. And no stream can
//! keep the others out: one that finds every place taken, or the dictionary
//! pool full, asks a quiet stream to end.

use super::{
    CALLS_LIMIT, Chunks, DEADLINE_EXCEEDED, DECODE_FIXED, Encoding, Fail, INTERNAL,
    INVALID_ARGUMENT, MAX_MESSAGE, RESOURCE_EXHAUSTED, Reply, Shared, Signal, UNAVAILABLE,
    UNIMPLEMENTED, WIRE_LIMIT, WORK_LIMIT, ZSTD_DECODE_FIXED, charge, claimed_size, decode_charge,
    decompress, encoding_of, is_grpc, percent_encode, reply, reply_headers, take, varint,
};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, Response};
use http_body_util::BodyExt;
use hyper::body::{Frame, Incoming};
use nwdb_otap::ErrorKind;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

const TRACES_PATH: &str =
    "/opentelemetry.proto.experimental.arrow.v1.ArrowTracesService/ArrowTraces";
const LOGS_PATH: &str = "/opentelemetry.proto.experimental.arrow.v1.ArrowLogsService/ArrowLogs";
const METRICS_PATH: &str =
    "/opentelemetry.proto.experimental.arrow.v1.ArrowMetricsService/ArrowMetrics";

const OK: u8 = 0;

const STREAMS_LIMIT: &str = "the open Arrow streams (max_arrow_streams)";
const AGE: &str = "the stream reached arrow_max_age; open a new one";
/// How long a request the store refused for lack of room waits before it is
/// offered again.
const STORE_PAUSE: Duration = Duration::from_millis(50);
/// How long a stream that waits for a place and found no stream to ask waits
/// before it looks again.
const ROOM_PAUSE: Duration = Duration::from_millis(50);
const IDLE: &str = "no message within arrow_idle_timeout";
const TOKEN: &str = "the token of this stream is no longer valid; open a new one with a valid \
                     token and send the batches without a status again";
const DICTS_LIMIT: &str = "the Arrow streams' dictionaries (arrow_dictionary_bytes)";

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
/// has a status to send gets a trailers-only reply. When every place among
/// the open streams is taken, the stream that has owed no status the longest
/// is asked to end, and this one waits for a place up to `budget_wait`.
/// `token` is told when the token of the call is no longer valid; it is kept
/// until the stream has ended.
pub(super) async fn serve(
    shared: Arc<Shared>,
    req: Request<Incoming>,
    signal: Signal,
    token: Arc<Notify>,
) -> Response<Reply> {
    let enc = match encoding_of(&req) {
        Ok(enc) => enc,
        Err(fail) => return reply(Err(fail)),
    };
    let open = match shared.streams.clone().try_acquire_owned() {
        Ok(open) => open,
        Err(_) => {
            // The stream keeps its turn among those that wait. While there
            // is no stream to ask (each has just got its place), it looks
            // again now and then.
            let wait = take(&shared.streams, 1, shared.budget_wait, STREAMS_LIMIT);
            tokio::pin!(wait);
            let mut asked = false;
            loop {
                asked = asked || shared.arrow.make_room(shared.budget_wait / 2);
                tokio::select! {
                    open = &mut wait => match open {
                        Ok(open) => break open,
                        Err(fail) => return reply(Err(fail)),
                    },
                    () = tokio::time::sleep(ROOM_PAUSE), if !asked => {}
                }
            }
        }
    };
    let (head, response) = oneshot::channel();
    let body = req.into_body();
    tokio::spawn(run(shared, body, signal, enc, open, head, token));
    response
        .await
        .unwrap_or_else(|_| reply(Err(Fail::new(INTERNAL, "the stream ended without a reply"))))
}

/// The decoder's bounds, cut to what the pools can hold: the dictionaries of
/// one stream to the dictionary pool (the only bound on them: a stream may
/// hold the whole pool), and the request of one row to what the decoding pool
/// can charge for it. What decoding one message takes is bounded by the
/// door's own check of [`nwdb_otap::Stream::measure`] against the decoding
/// pool.
fn limits(shared: &Shared, signal: Signal) -> nwdb_otap::Limits {
    let d = nwdb_otap::Limits::default();
    let row = (shared.work_cap.saturating_sub(signal.fixed()) / signal.factor()).min(MAX_MESSAGE);
    nwdb_otap::Limits {
        max_dictionary_bytes: shared.dicts_cap as u64,
        max_row_bytes: d.max_row_bytes.min(row as u64),
        ..d
    }
}

/// The size the requests of a batch are cut to: `arrow_request_bytes`, or
/// less when a request that large could never be charged. It depends on the
/// options only, never on what a sender sends.
fn target(shared: &Shared, signal: Signal) -> usize {
    (shared.work_cap.saturating_sub(signal.fixed()) / signal.factor())
        .min(shared.request_bytes)
        .max(1)
}

async fn run(
    shared: Arc<Shared>,
    body: Incoming,
    signal: Signal,
    enc: Encoding,
    open: OwnedSemaphorePermit,
    head: oneshot::Sender<Response<Reply>>,
    token: Arc<Notify>,
) {
    let otap = match signal {
        Signal::Traces(_) => nwdb_otap::Signal::Traces,
        Signal::Logs(_) => nwdb_otap::Signal::Logs,
        Signal::Metrics(_) => nwdb_otap::Signal::Metrics,
        // `route` never names profiles: OpenTelemetry Arrow has no stream of them.
        Signal::Profiles(_) => {
            let why = "profiles are not served over OpenTelemetry Arrow";
            let _ = head.send(reply(Err(Fail::new(UNIMPLEMENTED, why))));
            return;
        }
    };
    let mut stop = shared.stop.clone();
    let live = shared.arrow.join();
    let counts = shared.arrow.counts.clone();
    add(&counts.streams_opened);
    let target = target(&shared, signal);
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
        live: live.clone(),
        target,
        reserve: decode_charge(signal, Encoding::Identity, target),
        shared: shared.clone(),
        signal,
        enc,
    };
    let (mut end, mut ended) = loop {
        while p.waiters.try_join_next().is_some() {}
        // On shutdown, or when asked to end, the stream stops reading. A
        // message that was read whole is stored and answered; one that was
        // not is dropped with its charges.
        let read = tokio::select! {
            biased;
            () = stopped(&mut stop) => break (Fail::new(
                UNAVAILABLE,
                "the server is shutting down; send the batches without a status again",
            ), &counts.ended_stopped),
            () = live.end.notified() => {
                break (Fail::new(UNAVAILABLE, live.why()), live.asked_why(&counts));
            }
            () = token.notified() => {
                live.ask(TOKEN);
                continue;
            }
            read = p.read() => read,
        };
        match read {
            Ok(read) => match p.store(read).await {
                Ok(()) => p.first = false,
                Err(end) => break (end, &counts.ended_error),
            },
            Err(end) => {
                let ended = match (end.0, end.1.as_str()) {
                    (OK, "") => &counts.ended_sender_closed,
                    (OK, AGE) => &counts.ended_age,
                    (OK, IDLE) => &counts.ended_idle,
                    _ => &counts.ended_error,
                };
                break (end, ended);
            }
        }
    };
    // What the stream kept between messages goes first, then every status
    // owed is sent as its batch becomes durable.
    p.decoder = None;
    p.dict = None;
    live.seen().dict = 0;
    while p.waiters.join_next().await.is_some() {}
    // A batch left without a status while the stream was ending (its sender
    // had half-closed) still ends the stream UNAVAILABLE, with the reason.
    // The state is read in a statement of its own: a lock taken in the
    // condition would still be held in the block, which locks it again.
    let asked = live.seen().asked.clone();
    if end.0 == OK
        && let Some(why) = asked
    {
        end = Fail::new(UNAVAILABLE, why);
        ended = live.asked_why(&counts);
    }
    add(ended);
    shared.arrow.leave(&live);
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
    /// One task for each batch that is being stored or waits for its records
    /// to be durable.
    waiters: JoinSet<()>,
    /// No message has been stored yet.
    first: bool,
    born: Instant,
    /// What the other streams see of this one.
    live: Arc<Live>,
    /// The size requests are cut to.
    target: usize,
    /// The charge of one request of `target` bytes.
    reserve: usize,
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

/// The later-message rule: a batch that cannot be stored, or not stored
/// whole, gets no status; the stream ends and its sender sends the batch
/// again on a new stream.
fn not_acknowledged(why: &str) -> String {
    format!(
        "a batch could not be stored ({why}); it is not acknowledged: send it again on a new \
         stream"
    )
}

impl Pipe {
    /// Reads the next message: its header, then, holding a place among the
    /// un-acknowledged batches, a call slot and its length in the bytes-read
    /// pool, its payload.
    async fn read(&mut self) -> Result<Read, Fail> {
        let s = self.shared.clone();
        let left = s.max_age.saturating_sub(self.born.elapsed());
        let (wait, why) = if left < s.idle {
            (left, AGE)
        } else {
            (s.idle, IDLE)
        };
        let (compressed, len) = self.body.head(wait, why, s.stall, self.enc).await?;
        let mark = Mark::new(self.live.clone());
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
        self.live.seen().read = true;
        Ok(Read {
            compressed,
            data,
            owed: Owed {
                unacked,
                slot,
                wire,
                mark,
            },
        })
    }

    /// Decodes one message and stores the first request of its batch. A task
    /// of its own stores the rest and answers the batch once its records are
    /// durable, so the next message is read without waiting for that. `Err`
    /// ends the stream with that status.
    async fn store(&mut self, read: Read) -> Result<(), Fail> {
        let Read {
            compressed,
            data,
            mut owed,
        } = read;
        match self.ingest(compressed, data, &mut owed).await {
            Ok(rest) => {
                let tx = self.out.start();
                self.waiters
                    .spawn(rest.finish(owed, self.shared.clone(), self.signal, tx));
                Ok(())
            }
            Err(Refused::End(end)) => Err(end),
            Err(Refused::Data(code, why)) => Err(self.refuse(owed, code, why)),
        }
    }

    /// Ends the stream for a message whose data is at fault; nothing of its
    /// batch is stored. On the first message nothing earlier can be to blame:
    /// the batch gets a permanent status. On a later one the stream's own
    /// state might be, so the batch gets none and its sender sends it again on
    /// a new stream, where it is the first message.
    fn refuse(&mut self, owed: Owed, code: u8, why: String) -> Fail {
        match owed.mark.id.filter(|_| self.first) {
            Some(id) => {
                let tx = self.out.start();
                let Owed {
                    unacked, mut mark, ..
                } = owed;
                if tx
                    .send((Frame::data(status(id, code, &why)), Some(unacked)))
                    .is_ok()
                {
                    mark.answer(code);
                }
                Fail::new(OK, "")
            }
            // Not a protobuf message: there is no batch id to answer.
            None if self.first => Fail::new(code, why),
            None => Fail::new(UNAVAILABLE, not_acknowledged(&why)),
        }
    }

    /// Expands and decodes one message under one charge of the decoding pool
    /// that covers the expanded message, its decoding and the requests of its
    /// batch, decides from the batch's plan whether it can be stored, then
    /// stores the batch's first request. A refusal returned here comes before
    /// anything of the batch is stored.
    async fn ingest(
        &mut self,
        compressed: bool,
        data: Vec<u8>,
        owed: &mut Owed,
    ) -> Result<Rest, Refused> {
        let shared = self.shared.clone();
        let s = &*shared;
        let (mut message, mut work, mut frame) = if compressed {
            let (message, work, frame) = expand(s, self.enc, data).await?;
            (message, work, Some(frame))
        } else {
            let none = s
                .work
                .clone()
                .try_acquire_many_owned(0)
                .expect("no permits");
            (data, none, None)
        };
        if let Some(id) = batch_id(&message)
            && !owed.mark.claim(id)
        {
            return Err(Fail::new(
                UNAVAILABLE,
                format!(
                    "batch id {id} is used again while a batch with that id has no status; send \
                     the batches without a status again on a new stream"
                ),
            )
            .into());
        }
        let Some(decoder) = self.decoder.as_ref() else {
            return Err(Fail::new(INTERNAL, "the stream's decoder failed").into());
        };
        let declared =
            usize::try_from(decoder.measure(&message).map_err(refused)?).unwrap_or(usize::MAX);

        // Beside the message: what decoding it and holding its batch take
        // (`measure`, an upper bound), and the requests its batch is stored
        // as, charged as one request of the full size until the batch's plan
        // shows the largest. All of it is taken at once from what is free,
        // or, if it is not there, the message and its charge are given back
        // and everything is taken in one wait: a stream never waits for this
        // pool while it holds a part of it.
        let held = work.num_permits();
        let room = s.work_cap.saturating_sub(held);
        if declared > room {
            return Err(too_large(held.saturating_add(declared), s.work_cap));
        }
        let want = declared.saturating_add(self.reserve).min(room);
        match try_take(&s.work, want) {
            Some(more) => work.merge(more),
            None => {
                drop(work);
                work = match frame.take() {
                    None => take(&s.work, want as u32, s.budget_wait, WORK_LIMIT).await?,
                    Some(input) => {
                        let len = message.len();
                        drop(message);
                        let all = expand_charge(self.enc, len).saturating_add(want);
                        let mut all =
                            charge(&s.work, s.work_cap, all, s.budget_wait, WORK_LIMIT).await?;
                        let enc = self.enc;
                        let (out, input) = tokio::task::spawn_blocking(move || {
                            (decompress(enc, &input, len, true), input)
                        })
                        .await
                        .map_err(|_| Fail::new(INTERNAL, "decompression failed"))?;
                        message = out?.ok_or_else(|| {
                            Fail::new(INVALID_ARGUMENT, "the message expands differently")
                        })?;
                        frame = Some(input);
                        let keep = message.capacity().saturating_add(want);
                        drop(all.split(all.num_permits().saturating_sub(keep)));
                        all
                    }
                };
            }
        }

        let mut decoder = self.decoder.take().expect("checked above");
        let target = self.target;
        let (decoder, decoded) = tokio::task::spawn_blocking(move || {
            let decoded = decoder.decode(&message).map(|batch| {
                let plan = batch.plan(target);
                (batch, plan)
            });
            drop(message);
            (decoder, decoded)
        })
        .await
        .map_err(|_| Fail::new(INTERNAL, "decoding failed"))?;
        self.decoder = Some(decoder);
        drop(frame);
        let (batch, plan) = decoded.map_err(refused)?;
        self.charge_dictionaries().await?;

        // The message is gone: what it held stays with the batch's requests.
        let held = work
            .split(declared.min(work.num_permits()))
            .expect("within what is held");
        let mut rest = Rest::new(batch, target, held, work);
        rest.fit(s, self.signal, &plan)?;
        // The first request: nothing of the batch is stored before it, so a
        // refusal here is the batch's own.
        if let Some(request) = rest.build().await? {
            let out = &self.out;
            rest.send(s, self.signal, request, &mut owed.mark, || out.gone())
                .await?;
        }
        Ok(rest)
    }

    /// Takes what the decoder keeps between messages grew by from the
    /// dictionary pool and gives back what it shrank by. More than the whole
    /// pool is too large. When the pool does not have it, idle streams that
    /// hold enough are asked to end and their room is waited for, up to
    /// `budget_wait`; otherwise the stream ends.
    async fn charge_dictionaries(&mut self) -> Result<(), Refused> {
        let now = self.decoder.as_ref().map_or(0, |d| d.held_bytes());
        let now = usize::try_from(now).unwrap_or(usize::MAX);
        if now > self.shared.dicts_cap {
            return Err(Refused::Data(
                RESOURCE_EXHAUSTED,
                format!(
                    "the stream's dictionaries and schemas take {now} bytes, more than \
                     arrow_dictionary_bytes ({}); send smaller dictionaries or raise \
                     arrow_dictionary_bytes",
                    self.shared.dicts_cap
                ),
            ));
        }
        let had = self
            .dict
            .as_ref()
            .map_or(0, OwnedSemaphorePermit::num_permits);
        if now > had {
            let s = &self.shared;
            let n = now - had;
            let more = match try_take(&s.dicts, n) {
                Some(more) => more,
                None => {
                    let short = n.saturating_sub(s.dicts.available_permits());
                    if !s.arrow.free_dictionaries(&self.live, short) {
                        return Err(Fail::new(
                            UNAVAILABLE,
                            "the Arrow streams' dictionaries fill arrow_dictionary_bytes; send \
                             the batches without a status again on a new stream",
                        )
                        .into());
                    }
                    take(&s.dicts, n as u32, s.budget_wait, DICTS_LIMIT).await?
                }
            };
            match &mut self.dict {
                Some(dict) => dict.merge(more),
                None => self.dict = Some(more),
            }
        } else if let Some(dict) = &mut self.dict {
            drop(dict.split(had - now));
        }
        self.live.seen().dict = now;
        Ok(())
    }
}

/// The decoder's requests of one batch, each built when its turn comes.
type Requests = Box<dyn Iterator<Item = Result<nwdb_otap::Request, nwdb_otap::Error>> + Send>;

/// A decoded batch whose requests are stored one after another, each built
/// when its turn comes and stored once the one before it is durable, under
/// one charge of the decoding pool for the largest of them, taken before any
/// is built.
struct Rest {
    requests: Option<Requests>,
    /// The decoding pool for the decoded batch, given back with it.
    decoded: Option<OwnedSemaphorePermit>,
    /// The decoding pool for one request: here between requests, with the
    /// engine while a request is on its way to the log.
    reserve: Option<OwnedSemaphorePermit>,
    /// The request on its way to the log, which hands the charge back.
    flight: Option<oneshot::Receiver<(nwdb_core::Result<()>, OwnedSemaphorePermit)>>,
    /// Rows the OTLP decoder left out, and its reason for the first.
    skipped: u64,
    first_skipped: Option<String>,
    /// Why the batch is answered `UNAVAILABLE`.
    unavailable: Option<String>,
}

impl Rest {
    fn new(
        batch: nwdb_otap::Batch,
        target: usize,
        decoded: OwnedSemaphorePermit,
        reserve: OwnedSemaphorePermit,
    ) -> Self {
        Rest {
            requests: Some(Box::new(batch.requests(target))),
            decoded: Some(decoded),
            reserve: Some(reserve),
            flight: None,
            skipped: 0,
            first_skipped: None,
            unavailable: None,
        }
    }

    fn decoded(&self) -> usize {
        self.decoded
            .as_ref()
            .map_or(0, OwnedSemaphorePermit::num_permits)
    }

    /// Decides from the batch's plan, before any request is built or stored,
    /// whether the batch can be stored: its requests together at most
    /// `arrow_batch_bytes`, and its largest request one the decoding pool can
    /// charge beside the decoded batch; otherwise it is too large. Then the
    /// batch's charge for its requests becomes what the largest needs: what
    /// is held beyond it is given back, what is missing is taken if it is
    /// free now, and if it is not the batch is answered `UNAVAILABLE` with
    /// nothing stored.
    fn fit(
        &mut self,
        shared: &Shared,
        signal: Signal,
        plan: &nwdb_otap::Plan,
    ) -> Result<(), Refused> {
        if plan.total_bytes > shared.batch_bytes as u64 {
            return Err(Refused::Data(
                RESOURCE_EXHAUSTED,
                format!(
                    "the batch is {} bytes as OTLP, more than arrow_batch_bytes ({}); lower the \
                     exporter's batch size",
                    plan.total_bytes, shared.batch_bytes
                ),
            ));
        }
        let want = if plan.requests == 0 {
            0
        } else {
            let largest = usize::try_from(plan.largest).unwrap_or(usize::MAX);
            decode_charge(signal, Encoding::Identity, largest)
        };
        let ever = shared.work_cap.saturating_sub(self.decoded());
        if want > ever {
            return Err(Refused::Data(
                RESOURCE_EXHAUSTED,
                format!(
                    "the largest request of the batch ({} bytes as OTLP) needs {want} bytes to be \
                     decoded beside the batch's {} bytes, more than the decoding half of \
                     max_inflight_bytes ({}); lower the exporter's batch size, or raise \
                     max_inflight_bytes",
                    plan.largest,
                    self.decoded(),
                    shared.work_cap
                ),
            ));
        }
        let reserve = self.reserve.as_mut().expect("nothing is stored yet");
        let have = reserve.num_permits();
        if want <= have {
            drop(reserve.split(have - want));
        } else if let Some(more) = try_take(&shared.work, want - have) {
            reserve.merge(more);
        } else {
            self.unavailable = Some(format!(
                "the server is busy: no room for a request of {} bytes in {WORK_LIMIT}; retry \
                 with back-off",
                plan.largest
            ));
        }
        Ok(())
    }

    /// Builds the next request on a blocking thread. `None` once every
    /// request is built, or the batch is `UNAVAILABLE`.
    async fn build(&mut self) -> Result<Option<Vec<u8>>, Refused> {
        if self.unavailable.is_some() {
            return Ok(None);
        }
        let Some(mut requests) = self.requests.take() else {
            return Ok(None);
        };
        let (requests, next) = tokio::task::spawn_blocking(move || {
            let next = requests
                .next()
                .map(|request| request.and_then(nwdb_otap::Request::build));
            (requests, next)
        })
        .await
        .map_err(|_| Fail::new(INTERNAL, "building a request failed"))?;
        match next {
            Some(request) => {
                self.requests = Some(requests);
                Ok(Some(request.map_err(refused)?))
            }
            None => {
                // Every request is built: the decoded batch is given back.
                drop(requests);
                self.decoded = None;
                Ok(None)
            }
        }
    }

    /// Decodes `request` as an `Export` request, under the batch's charge for
    /// its largest request, and hands it to the engine. When the engine has no
    /// room (its buffer or its log is full, which clears as it flushes), the
    /// request is offered again every [`STORE_PAUSE`] until it is taken, for
    /// up to `budget_wait`, while the server is not stopping and the sender
    /// is there (`gone`). If it is still refused then, a first request makes
    /// the batch `UNAVAILABLE`, as nothing of it is stored; a later one is
    /// refused (`Err`): the batch gets no status and the stream ends, by the
    /// later-message rule.
    async fn send(
        &mut self,
        shared: &Shared,
        signal: Signal,
        request: Vec<u8>,
        mark: &mut Mark,
        gone: impl Fn() -> bool,
    ) -> Result<(), Refused> {
        let series = shared.series.clone();
        let (request, decoded) = tokio::task::spawn_blocking(move || {
            let decoded = signal.decode_with_stats(&request, &series);
            (request, decoded)
        })
        .await
        .map_err(|_| Fail::new(INTERNAL, "decoding failed"))?;
        let (batches, stats) =
            decoded.map_err(|e| Refused::Data(INVALID_ARGUMENT, e.to_string()))?;
        self.skipped += stats.rejected;
        if self.first_skipped.is_none() {
            self.first_skipped = stats.rejected_reason;
        }
        if batches.iter().all(|b| b.num_rows() == 0) {
            return Ok(());
        }
        let mut refused_since = None;
        loop {
            // The charge goes with the request while it is on its way to the
            // log, and stays here if the engine does not take it.
            let charge = Arc::new(Mutex::new(self.reserve.take()));
            let back = charge.clone();
            let (tx, rx) = oneshot::channel();
            let stored = shared.engine.ingest(
                signal.tag(),
                request.clone(),
                batches.clone(),
                move |result| {
                    let reserve = locked(&back).take().expect("given once");
                    let _ = tx.send((result, reserve));
                },
            );
            let e = match stored {
                Ok(()) => {
                    mark.stored += 1;
                    add(&shared.arrow.counts.requests_stored);
                    self.flight = Some(rx);
                    return Ok(());
                }
                Err(e) => e,
            };
            self.reserve = locked(&charge).take();
            let fail = shared.fail(&e);
            if fail.0 != UNAVAILABLE {
                return Err(fail.into());
            }
            let since = *refused_since.get_or_insert_with(Instant::now);
            if since.elapsed() >= shared.budget_wait || *shared.stop.borrow() || gone() {
                if mark.stored > 0 {
                    return Err(fail.into());
                }
                // Nothing of the batch is stored: it is answered UNAVAILABLE
                // and the stream goes on, its decoder intact.
                self.unavailable = Some(fail.1);
                return Ok(());
            }
            tokio::time::sleep(STORE_PAUSE).await;
        }
    }

    /// Waits until the request on its way to the log is durable; its charge
    /// comes back for the next one.
    async fn land(&mut self, shared: &Shared) {
        let Some(rx) = self.flight.take() else { return };
        let failed = match rx.await {
            Ok((Ok(()), reserve)) => {
                self.reserve = Some(reserve);
                return;
            }
            Ok((Err(e), _)) => shared.fail(&e).1,
            Err(_) => "the engine dropped the request".to_owned(),
        };
        self.unavailable.get_or_insert(failed);
    }

    /// Stores the rest of the batch and sends its status: OK, with the rows
    /// the OTLP decoder left out, or UNAVAILABLE when a request failed to
    /// become durable. Between requests, shutdown and a sender that is gone
    /// stop the batch without a status; a request the decoder refuses, or
    /// that the engine still has no room for after `budget_wait`, ends the
    /// stream without one.
    async fn finish(mut self, mut owed: Owed, shared: Arc<Shared>, signal: Signal, tx: Sender) {
        loop {
            self.land(&shared).await;
            let request = match self.build().await {
                Ok(Some(request)) => request,
                Ok(None) => break,
                Err(e) => {
                    owed.mark.live.fail(not_acknowledged(&reason(e)));
                    return;
                }
            };
            if *shared.stop.borrow() || tx.is_closed() {
                return;
            }
            if let Err(e) = self
                .send(&shared, signal, request, &mut owed.mark, || tx.is_closed())
                .await
            {
                owed.mark.live.fail(not_acknowledged(&reason(e)));
                return;
            }
        }
        let (code, message) = match self.unavailable.take() {
            Some(why) => (UNAVAILABLE, why),
            None => (OK, skipped(signal, self.skipped, self.first_skipped.take())),
        };
        drop(self);
        let Owed {
            unacked,
            slot,
            wire,
            mut mark,
        } = owed;
        drop((slot, wire));
        let id = mark.id.unwrap_or(0);
        if tx
            .send((Frame::data(status(id, code, &message)), Some(unacked)))
            .is_ok()
        {
            mark.answer(code);
        }
    }
}

fn reason(e: Refused) -> String {
    match e {
        Refused::Data(_, why) | Refused::End(Fail(_, why)) => why,
    }
}

/// The text of an OK status: empty, or how many rows the OTLP decoder left
/// out and why it left out the first.
fn skipped(signal: Signal, n: u64, first: Option<String>) -> String {
    if n == 0 {
        return String::new();
    }
    let rows = match signal {
        Signal::Traces(_) => "spans",
        Signal::Logs(_) => "log records",
        Signal::Metrics(_) => "data points",
        Signal::Profiles(_) => "profiles",
    };
    format!(
        "{n} {rows} of the batch were not stored; the first: {}",
        first.unwrap_or_default()
    )
}

/// A batch whose status is owed, and what it holds until the status is sent:
/// its call slot and its bytes-read charge (given back then, as the unary door
/// gives them back with its reply), and its place among the un-acknowledged
/// batches (given back when the status leaves).
struct Owed {
    unacked: OwnedSemaphorePermit,
    slot: OwnedSemaphorePermit,
    wire: OwnedSemaphorePermit,
    mark: Mark,
}

fn too_large(need: usize, cap: usize) -> Refused {
    Refused::Data(
        RESOURCE_EXHAUSTED,
        format!(
            "the batch needs {need} bytes at once to be decoded, more than the decoding half of \
             max_inflight_bytes ({cap}); lower the exporter's batch size, or raise \
             max_inflight_bytes"
        ),
    )
}

/// `n` permits of `pool` if they are free now.
fn try_take(pool: &Arc<Semaphore>, n: usize) -> Option<OwnedSemaphorePermit> {
    u32::try_from(n)
        .ok()
        .and_then(|n| pool.clone().try_acquire_many_owned(n).ok())
}

/// Expands a compressed message as the unary door does: under a charge for
/// the size it states, or the size assumed for a zstd frame that states none,
/// and once more under the whole limit if it turns out larger than assumed.
/// Returns the message, its charge and the compressed frame.
async fn expand(
    shared: &Shared,
    enc: Encoding,
    data: Vec<u8>,
) -> Result<(Vec<u8>, OwnedSemaphorePermit, Vec<u8>), Fail> {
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
                return Ok((message, work, input));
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

/// The `batch_id` (field 1) of a `BatchArrowRecords` message: the last one,
/// as a protobuf decoder takes it, or 0 when there is none. `None` when the
/// message is not protobuf as the decoder reads it.
fn batch_id(m: &[u8]) -> Option<i64> {
    fn read(m: &[u8], at: &mut usize) -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = *m.get(*at)?;
            *at += 1;
            // The tenth byte holds the 64th bit only.
            if shift == 63 && b > 1 {
                return None;
            }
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

// ---- the open streams ----

/// The open Arrow streams as each one sees the others, so that a stream that
/// needs a place or dictionary room can ask another to end, and what all of
/// them did.
#[derive(Default)]
pub(crate) struct Streams {
    open: Mutex<Vec<Arc<Live>>>,
    pub counts: Arc<Counts>,
}

/// What the Arrow streams did since the server started, as `/api/v1/stats`
/// reports it. Every stream that got a place counts once as opened and once
/// by why it ended; every batch read counts once by its answer, or as
/// without a status.
#[derive(Default)]
pub(crate) struct Counts {
    streams_opened: AtomicU64,
    ended_sender_closed: AtomicU64,
    ended_asked: AtomicU64,
    ended_age: AtomicU64,
    ended_idle: AtomicU64,
    ended_stopped: AtomicU64,
    ended_error: AtomicU64,
    batches_ok: AtomicU64,
    batches_unavailable: AtomicU64,
    batches_invalid_argument: AtomicU64,
    batches_resource_exhausted: AtomicU64,
    batches_without_status: AtomicU64,
    /// Batches without a status of which one or more requests were stored:
    /// their sender sends them again, and those requests are stored twice.
    batches_without_status_partly_stored: AtomicU64,
    /// Requests handed to the engine and taken by it.
    requests_stored: AtomicU64,
}

impl Counts {
    pub(crate) fn fields(&self) -> [(&'static str, u64); 14] {
        let n = |c: &AtomicU64| c.load(Relaxed);
        [
            ("arrow_streams_opened", n(&self.streams_opened)),
            (
                "arrow_streams_ended_sender_closed",
                n(&self.ended_sender_closed),
            ),
            ("arrow_streams_ended_asked", n(&self.ended_asked)),
            ("arrow_streams_ended_age", n(&self.ended_age)),
            ("arrow_streams_ended_idle", n(&self.ended_idle)),
            ("arrow_streams_ended_stopped", n(&self.ended_stopped)),
            ("arrow_streams_ended_error", n(&self.ended_error)),
            ("arrow_batches_ok", n(&self.batches_ok)),
            ("arrow_batches_unavailable", n(&self.batches_unavailable)),
            (
                "arrow_batches_invalid_argument",
                n(&self.batches_invalid_argument),
            ),
            (
                "arrow_batches_resource_exhausted",
                n(&self.batches_resource_exhausted),
            ),
            (
                "arrow_batches_without_status",
                n(&self.batches_without_status),
            ),
            (
                "arrow_batches_without_status_partly_stored",
                n(&self.batches_without_status_partly_stored),
            ),
            ("arrow_requests_stored", n(&self.requests_stored)),
        ]
    }
}

fn add(c: &AtomicU64) {
    c.fetch_add(1, Relaxed);
}

/// What the other streams see of one stream.
struct Live {
    state: Mutex<Seen>,
    /// Told once, when the stream is asked to end.
    end: Notify,
    counts: Arc<Counts>,
}

struct Seen {
    /// Batches read and not answered.
    owed: usize,
    /// The ids of those whose id is known.
    ids: Vec<i64>,
    /// Since when the stream owes no status.
    quiet: Instant,
    /// The stream has read a whole message.
    read: bool,
    /// What the stream holds of the dictionary pool.
    dict: usize,
    /// Why the stream was asked to end.
    asked: Option<String>,
    /// A batch of the stream asked it to end: it ends for an error.
    failed: bool,
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Streams {
    fn join(&self) -> Arc<Live> {
        let live = Arc::new(Live {
            state: Mutex::new(Seen {
                owed: 0,
                ids: Vec::new(),
                quiet: Instant::now(),
                read: false,
                dict: 0,
                asked: None,
                failed: false,
            }),
            end: Notify::new(),
            counts: self.counts.clone(),
        });
        locked(&self.open).push(live.clone());
        live
    }

    fn leave(&self, live: &Arc<Live>) {
        locked(&self.open).retain(|l| !Arc::ptr_eq(l, live));
    }

    /// Asks the stream that has owed no status for the longest to end;
    /// `false` when there is none to ask. A stream that owes none comes
    /// before every stream that owes one. A stream that has not read a whole
    /// message yet comes last, and for `grace` after it got its place it is
    /// not asked at all: a stream that has just got its place keeps it while
    /// its first message is read, and a message read whole is stored and
    /// answered.
    fn make_room(&self, grace: Duration) -> bool {
        let all = locked(&self.open);
        let quietest = all
            .iter()
            .filter_map(|l| {
                let s = l.seen();
                let rank = if !s.read {
                    2
                } else if s.owed > 0 {
                    1
                } else {
                    0
                };
                let kept = !s.read && s.quiet.elapsed() < grace;
                (s.asked.is_none() && !kept).then_some(((rank, s.quiet), l))
            })
            .min_by_key(|(key, _)| *key);
        if let Some((_, live)) = quietest {
            live.ask(
                "the server needs this stream's place (max_arrow_streams) for another stream; \
                 open a new one",
            );
        }
        quietest.is_some()
    }

    /// Asks streams that owe no status and hold dictionaries to end, those
    /// that hold most first, until they hold `need` bytes. `false`, asking
    /// none, when all of them together hold less.
    fn free_dictionaries(&self, me: &Arc<Live>, need: usize) -> bool {
        let all = locked(&self.open);
        let mut idle: Vec<(usize, &Arc<Live>)> = all
            .iter()
            .filter(|l| !Arc::ptr_eq(l, me))
            .filter_map(|l| {
                let s = l.seen();
                (s.asked.is_none() && s.owed == 0 && s.dict > 0).then_some((s.dict, l))
            })
            .collect();
        if idle.iter().map(|(dict, _)| dict).sum::<usize>() < need {
            return false;
        }
        idle.sort_by_key(|(dict, _)| std::cmp::Reverse(*dict));
        let mut freed = 0;
        for (dict, live) in idle {
            if freed >= need {
                break;
            }
            live.ask(
                "the server needs this stream's dictionary room (arrow_dictionary_bytes) for \
                 another stream; open a new one",
            );
            freed += dict;
        }
        true
    }
}

impl Live {
    fn seen(&self) -> MutexGuard<'_, Seen> {
        locked(&self.state)
    }

    /// Asks the stream to end: it reads no further message, answers the
    /// batches it has read and ends with `UNAVAILABLE` and `why`.
    fn ask(&self, why: impl Into<String>) {
        let mut s = self.seen();
        if s.asked.is_none() {
            s.asked = Some(why.into());
            drop(s);
            self.end.notify_one();
        }
    }

    /// Ends the stream for an error of one of its batches, as [`Live::ask`]
    /// does.
    fn fail(&self, why: impl Into<String>) {
        self.seen().failed = true;
        self.ask(why);
    }

    fn why(&self) -> String {
        self.seen().asked.clone().unwrap_or_default()
    }

    /// The count of a stream that ends because it was asked to.
    fn asked_why<'a>(&self, counts: &'a Counts) -> &'a AtomicU64 {
        if self.seen().failed {
            &counts.ended_error
        } else {
            &counts.ended_asked
        }
    }
}

/// A batch read and not yet answered, as the other streams see it.
struct Mark {
    live: Arc<Live>,
    id: Option<i64>,
    /// Its requests the engine took.
    stored: u64,
    answered: bool,
}

impl Mark {
    fn new(live: Arc<Live>) -> Self {
        let mut s = live.seen();
        s.owed += 1;
        drop(s);
        Mark {
            live,
            id: None,
            stored: 0,
            answered: false,
        }
    }

    /// Counts the status sent for the batch.
    fn answer(&mut self, code: u8) {
        self.answered = true;
        let c = &self.live.counts;
        add(match code {
            OK => &c.batches_ok,
            UNAVAILABLE => &c.batches_unavailable,
            INVALID_ARGUMENT => &c.batches_invalid_argument,
            _ => &c.batches_resource_exhausted,
        });
    }

    /// Records the batch's id; `false` if a batch of the stream that has no
    /// status yet has it already.
    fn claim(&mut self, id: i64) -> bool {
        let mut s = self.live.seen();
        if s.ids.contains(&id) {
            return false;
        }
        s.ids.push(id);
        self.id = Some(id);
        true
    }
}

impl Drop for Mark {
    fn drop(&mut self) {
        if !self.answered {
            add(&self.live.counts.batches_without_status);
            if self.stored > 0 {
                add(&self.live.counts.batches_without_status_partly_stored);
            }
        }
        let mut s = self.live.seen();
        s.owed -= 1;
        if let Some(id) = self.id
            && let Some(at) = s.ids.iter().position(|i| *i == id)
        {
            s.ids.swap_remove(at);
        }
        if s.owed == 0 {
            s.quiet = Instant::now();
        }
    }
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

    /// The sender is gone: the reply can no longer reach it.
    fn gone(&self) -> bool {
        match &self.head {
            Some((head, _)) => head.is_closed(),
            None => self.tx.is_closed(),
        }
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

    /// The door reads the batch id with the decoder's rules: a varint of ten
    /// bytes whose last byte holds more than the 64th bit is refused by both.
    #[test]
    fn the_batch_id_scan_refuses_what_the_decoder_refuses() {
        let ten = |last: u8| [&[0x08][..], &[0xff; 9], &[last]].concat();
        assert_eq!(batch_id(&ten(0x01)), Some(-1));
        for last in [0x02, 0x7f] {
            let m = ten(last);
            assert_eq!(batch_id(&m), None, "last byte {last:#x}");
            let s = nwdb_otap::Stream::new(nwdb_otap::Signal::Traces, Default::default());
            assert!(s.measure(&m).is_err(), "last byte {last:#x}");
        }
        // Eleven bytes.
        assert_eq!(batch_id(&[&[0x08][..], &[0x80; 10], &[0]].concat()), None);
    }
}
