//! OpenTelemetry Arrow (OTAP) decoding: the `BatchArrowRecords` messages of one
//! gRPC stream become OTLP export requests.
//!
//! Every byte comes from an untrusted client. The message and the Arrow IPC
//! framing are parsed here by hand, the schema of each payload is checked
//! against what the data model allows before any buffer is decoded, and every
//! bound in [`Limits`] is checked before the memory it protects is used.
//!
//! A [`Stream`] holds the dictionaries of one gRPC stream. Dictionaries are
//! kept as lists of chunks that delta messages extend, and are never copied.

mod cbor;
mod cols;
mod error;
mod ipc;
mod metrics;
mod otlp;
mod schema;
mod tables;
mod wire;

use std::collections::HashMap;

pub use error::{Error, ErrorKind};

use error::invalid;
use tables::{Tables, ty};

/// Which telemetry a stream carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signal {
    /// Spans.
    Traces,
    /// Log records.
    Logs,
    /// Numbers, histograms, exponential histograms and summaries.
    Metrics,
}

/// Every bound on what a client can make the decoder hold or build. A value
/// equal to the bound is accepted, one above it is refused with
/// [`ErrorKind::TooLarge`].
#[derive(Clone, Debug)]
pub struct Limits {
    /// Bytes of dictionary values held by the stream, as the buffers declare them.
    pub max_dictionary_bytes: u64,
    /// Chunks (one replacement plus its deltas) of one dictionary.
    pub max_dictionary_chunks: usize,
    /// Payloads in one message.
    pub max_payloads: usize,
    /// Bytes of one message once its IPC buffers are decompressed, as the
    /// buffers declare them; checked before anything is decompressed.
    pub max_ipc_bytes: u64,
    /// Rows of the root table (spans or log records) of one batch.
    pub max_root_rows: u64,
    /// Rows of one child table (attributes, events, links) of one batch.
    pub max_child_rows: u64,
    /// Nesting of arrays and maps in one map or slice attribute value.
    pub max_cbor_depth: usize,
    /// Values and keys in one map or slice attribute value.
    pub max_cbor_elements: usize,
    /// Bytes of one root row as OTLP, with its events, links and attributes.
    pub max_row_bytes: u64,
    /// Bytes of all the OTLP one batch becomes. Rows that share a resource or
    /// scope copy it into each group they open, so this is not implied by the
    /// other bounds.
    pub max_otlp_bytes: u64,
}

impl Default for Limits {
    fn default() -> Self {
        const MIB: u64 = 1 << 20;
        Self {
            max_dictionary_bytes: 64 * MIB,
            max_dictionary_chunks: 4_096,
            max_payloads: 32,
            max_ipc_bytes: 256 * MIB,
            max_root_rows: 1_000_000,
            max_child_rows: 16_000_000,
            max_cbor_depth: 32,
            max_cbor_elements: 100_000,
            max_row_bytes: 64 * MIB,
            max_otlp_bytes: 2048 * MIB,
        }
    }
}

/// The decoder of one gRPC stream.
///
/// After any call returns an error the stream is unusable: its dictionaries
/// may be half updated, so every later call returns an error too.
pub struct Stream {
    signal: Signal,
    limits: Limits,
    ipc: ipc::Ipc,
    failed: bool,
}

fn root(signal: Signal, ty: i32) -> Option<&'static [schema::Spec]> {
    use schema::{
        ATTRS, EVENTS, EXEMPLARS, EXP_HISTOGRAM_POINTS, HISTOGRAM_POINTS, LINKS, LOGS, METRICS,
        NUMBER_POINTS, SPANS, SUMMARY_POINTS,
    };
    Some(match (signal, ty) {
        (Signal::Metrics, ty::METRICS) => METRICS,
        (Signal::Metrics, ty::NUMBER_POINTS) => NUMBER_POINTS,
        (Signal::Metrics, ty::SUMMARY_POINTS) => SUMMARY_POINTS,
        (Signal::Metrics, ty::HISTOGRAM_POINTS) => HISTOGRAM_POINTS,
        (Signal::Metrics, ty::EXP_HISTOGRAM_POINTS) => EXP_HISTOGRAM_POINTS,
        (
            Signal::Metrics,
            ty::NUMBER_POINT_ATTRS
            | ty::SUMMARY_POINT_ATTRS
            | ty::HISTOGRAM_POINT_ATTRS
            | ty::EXP_HISTOGRAM_POINT_ATTRS
            | ty::NUMBER_EXEMPLAR_ATTRS
            | ty::HISTOGRAM_EXEMPLAR_ATTRS
            | ty::EXP_HISTOGRAM_EXEMPLAR_ATTRS
            | ty::METRIC_ATTRS,
        ) => ATTRS,
        (
            Signal::Metrics,
            ty::NUMBER_EXEMPLARS | ty::HISTOGRAM_EXEMPLARS | ty::EXP_HISTOGRAM_EXEMPLARS,
        ) => EXEMPLARS,
        (Signal::Traces, ty::SPANS) => SPANS,
        (Signal::Logs, ty::LOGS) => LOGS,
        (_, ty::RESOURCE_ATTRS | ty::SCOPE_ATTRS) => ATTRS,
        (Signal::Traces, ty::SPAN_ATTRS | ty::SPAN_EVENT_ATTRS | ty::SPAN_LINK_ATTRS) => ATTRS,
        (Signal::Traces, ty::SPAN_EVENTS) => EVENTS,
        (Signal::Traces, ty::SPAN_LINKS) => LINKS,
        (Signal::Logs, ty::LOG_ATTRS) => ATTRS,
        _ => return None,
    })
}

impl Stream {
    /// An empty stream.
    pub fn new(signal: Signal, limits: Limits) -> Self {
        Self {
            signal,
            limits,
            ipc: ipc::Ipc::default(),
            failed: false,
        }
    }

    fn check(&self) -> Result<(), Error> {
        if self.failed {
            return Err(invalid("the stream failed earlier and cannot be used"));
        }
        Ok(())
    }

    /// The bytes the IPC buffers of the message declare once decompressed. It
    /// reads only the message and the IPC headers and allocates nothing from
    /// what they declare. A message over [`Limits::max_ipc_bytes`] is refused.
    /// This does not change the stream.
    pub fn measure(&self, message: &[u8]) -> Result<u64, Error> {
        self.check()?;
        let m = wire::parse(message, self.limits.max_payloads)?;
        self.declared(&m)
    }

    fn declared(&self, m: &wire::Message<'_>) -> Result<u64, Error> {
        let mut total = 0u64;
        let mut implausible = false;
        for p in &m.payloads {
            let (n, bad) = ipc::declared_payload(p.record)?;
            total = total.saturating_add(n);
            implausible |= bad;
            if total > self.limits.max_ipc_bytes {
                return Err(error::too_large(format!(
                    "message declares more than {} bytes of IPC data",
                    self.limits.max_ipc_bytes
                )));
            }
        }
        if implausible {
            return Err(invalid(
                "a compressed buffer declares more bytes than its frame can hold",
            ));
        }
        Ok(total)
    }

    /// Decodes one message. On an error the stream cannot be used again.
    pub fn decode(&mut self, message: &[u8]) -> Result<Batch, Error> {
        self.check()?;
        let r = self.decode_inner(message);
        if r.is_err() {
            self.failed = true;
        }
        r
    }

    fn decode_inner(&mut self, message: &[u8]) -> Result<Batch, Error> {
        let m = wire::parse(message, self.limits.max_payloads)?;
        self.declared(&m)?;
        let mut seen = Vec::new();
        for p in &m.payloads {
            if root(self.signal, p.ty).is_none() {
                return Err(invalid(format!(
                    "payload type {} does not belong to this signal",
                    p.ty
                )));
            }
            if seen.contains(&p.ty) {
                return Err(invalid(format!("payload type {} appears twice", p.ty)));
            }
            seen.push(p.ty);
        }
        let root_ty = match self.signal {
            Signal::Traces => ty::SPANS,
            Signal::Logs => ty::LOGS,
            Signal::Metrics => ty::METRICS,
        };
        let mut parts = HashMap::new();
        for p in &m.payloads {
            let table = root(self.signal, p.ty).expect("checked above");
            let d = self.ipc.payload(
                p.ty,
                p.schema_id,
                p.record,
                table,
                p.ty == root_ty,
                &self.limits,
            )?;
            parts.insert(p.ty, d);
        }
        let tables = tables::build(self.signal, parts, &self.limits)?;
        let (rows, otlp_len) = match &tables {
            None => (0, 0),
            Some(t) => (t.rows() as u64, t.total()?),
        };
        if otlp_len > self.limits.max_otlp_bytes {
            return Err(error::too_large(format!(
                "the batch is {otlp_len} bytes as OTLP, more than {}",
                self.limits.max_otlp_bytes
            )));
        }
        Ok(Batch {
            batch_id: m.batch_id,
            rows,
            otlp_len,
            tables,
        })
    }

    /// Bytes of dictionary values the stream holds, as the buffers declared them.
    pub fn dictionary_bytes(&self) -> u64 {
        self.ipc.dictionary_bytes()
    }

    #[cfg(test)]
    pub(crate) fn ipc(&self) -> &ipc::Ipc {
        &self.ipc
    }
}

/// A decoded message. It holds the Arrow arrays of the message and shares the
/// dictionary chunks with the stream; the OTLP is built by [`Batch::requests`].
pub struct Batch {
    batch_id: i64,
    rows: u64,
    otlp_len: u64,
    tables: Option<Tables>,
}

impl std::fmt::Debug for Batch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Batch")
            .field("batch_id", &self.batch_id)
            .field("rows", &self.rows)
            .field("otlp_len", &self.otlp_len)
            .finish()
    }
}

impl Batch {
    /// The sender's id for the message, for acknowledging it.
    pub fn batch_id(&self) -> i64 {
        self.batch_id
    }

    /// Root rows (spans, log records or metrics).
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Bytes of the OTLP one request holding every row would have. Computed
    /// when the batch was decoded, without building the output; the requests
    /// of [`Batch::requests`] with an unbounded target add up to exactly this.
    pub fn otlp_len(&self) -> u64 {
        self.otlp_len
    }

    /// The OTLP export requests of the batch, in row order. Each request holds
    /// whole rows and is the largest that does not pass `target` bytes, but a
    /// request always holds at least one row. A batch with no rows gives none.
    /// A metric is the one row that can be split: when it does not fit a request
    /// of its own it is written again, with the same name, unit and type, once
    /// per request, each holding a run of its data points (a data point is
    /// never split). After an error the iterator ends.
    pub fn requests(self, target: usize) -> impl Iterator<Item = Result<Vec<u8>, Error>> {
        self.tables
            .into_iter()
            .flat_map(move |t| otlp::requests(t, target))
    }
}

#[cfg(test)]
mod tests;
