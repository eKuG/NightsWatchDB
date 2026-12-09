//! Grouping root rows into resources and scopes, and writing OTLP export
//! requests. Sizes come from the same planner that decides where requests
//! split, so a length that is reported is a length that is written.
//!
//! A group opens when the resource (or scope) id or schema url differs from
//! the previous row's. Rows are never reordered or merged across a change.
//!
//! A request is made of pieces. A piece is a root row, or, for a metric that a
//! request cannot hold whole, a run of its data points with the metric's
//! header repeated.

use std::sync::Arc;

use crate::error::{Error, invalid};
use crate::tables::Tables;
use crate::wire::{Count, put_ld, wrap};

/// Running size of the request being planned: closed resource groups, and the
/// open resource and scope group.
#[derive(Clone, Copy, Default)]
struct Acc {
    closed: u64,
    res_fixed: u64,
    scopes: u64,
    scope_fixed: u64,
    rows: u64,
    open: bool,
}

impl Acc {
    fn size(&self) -> u64 {
        if !self.open {
            return 0;
        }
        self.closed + wrap(self.res_fixed + self.scopes + wrap(self.scope_fixed + self.rows))
    }
}

impl Tables {
    fn same_res(&self, a: usize, b: usize) -> bool {
        self.c.res_id[a] == self.c.res_id[b] && self.c.res_url(a) == self.c.res_url(b)
    }

    fn same_scope(&self, a: usize, b: usize) -> bool {
        self.c.scope_id[a] == self.c.scope_id[b] && self.c.scope_url(a) == self.c.scope_url(b)
    }

    /// Size of what a resource group holds apart from its scopes.
    pub(crate) fn res_fixed(&self, i: usize) -> Result<u64, Error> {
        let url = self.c.res_url(i);
        let mut c = Count(0);
        self.c.resource(i, &mut c)?;
        Ok(c.0
            + if url.is_empty() {
                0
            } else {
                wrap(url.len() as u64)
            })
    }

    /// Size of what a scope group holds apart from its rows.
    pub(crate) fn scope_fixed(&self, i: usize) -> Result<u64, Error> {
        let url = self.c.scope_url(i);
        let mut c = Count(0);
        self.c.scope(i, &mut c)?;
        Ok(c.0
            + if url.is_empty() {
                0
            } else {
                wrap(url.len() as u64)
            })
    }

    /// The plan after adding a piece of row `i` that takes `w` bytes in its
    /// scope, which follows row `prev` of the same request.
    fn add(&self, a: Acc, prev: Option<usize>, i: usize, w: u64) -> Acc {
        let mut a = a;
        if prev.is_none_or(|p| !self.same_res(p, i)) {
            a.closed = if a.open {
                a.closed + wrap(a.res_fixed + a.scopes + wrap(a.scope_fixed + a.rows))
            } else {
                0
            };
            a.open = true;
            a.res_fixed = u64::from(self.res_len[i]);
            a.scopes = 0;
            a.scope_fixed = u64::from(self.scope_len[i]);
            a.rows = w;
        } else if prev.is_some_and(|p| !self.same_scope(p, i)) {
            a.scopes += wrap(a.scope_fixed + a.rows);
            a.scope_fixed = u64::from(self.scope_len[i]);
            a.rows = w;
        } else {
            a.rows += w;
        }
        a
    }

    pub(crate) fn rows(&self) -> usize {
        self.row_len.len()
    }

    /// Writes the request that holds `pieces`, which is `size` bytes long,
    /// into an allocation of exactly that size.
    fn write(&self, pieces: &[Piece], size: u64) -> Result<Vec<u8>, Error> {
        let cap = usize::try_from(size).map_err(|_| invalid("a request is too large to build"))?;
        let mut out = Vec::with_capacity(cap);
        let row = |k: usize| pieces[k].row;
        let end = pieces.len();
        let mut i = 0;
        while i < end {
            let mut j = i + 1;
            while j < end && self.same_res(row(i), row(j)) {
                j += 1;
            }
            // Scope runs of the resource group: (first piece, end, pieces size).
            let mut runs: Vec<(usize, usize, u64)> = Vec::new();
            let mut k = i;
            while k < j {
                let mut m = k;
                let mut rows = 0;
                while m < j && self.same_scope(row(k), row(m)) {
                    rows += wrap(self.piece_len(row(m), pieces[m].lo, pieces[m].hi));
                    m += 1;
                }
                runs.push((k, m, rows));
                k = m;
            }
            let mut res_len = u64::from(self.res_len[row(i)]);
            for &(a, _, rows) in &runs {
                res_len += wrap(u64::from(self.scope_len[row(a)]) + rows);
            }
            put_ld(&mut out, 1, res_len);
            let before = out.len();
            let url = self.c.res_url(row(i));
            if !url.is_empty() {
                put_ld(&mut out, 3, url.len() as u64);
                out.extend_from_slice(url.as_bytes());
            }
            for &(a, b, rows) in &runs {
                put_ld(&mut out, 2, u64::from(self.scope_len[row(a)]) + rows);
                let url = self.c.scope_url(row(a));
                if !url.is_empty() {
                    put_ld(&mut out, 3, url.len() as u64);
                    out.extend_from_slice(url.as_bytes());
                }
                for p in &pieces[a..b] {
                    let n = self.piece_len(p.row, p.lo, p.hi);
                    put_ld(&mut out, 2, n);
                    let at = out.len();
                    self.emit_piece(p.row, p.lo, p.hi, &mut out)?;
                    if (out.len() - at) as u64 != n {
                        return Err(invalid("internal: a row length was computed wrong"));
                    }
                }
                self.c.scope(row(a), &mut out)?;
            }
            self.c.resource(row(i), &mut out)?;
            if (out.len() - before) as u64 != res_len {
                return Err(invalid("internal: a group length was computed wrong"));
            }
            i = j;
        }
        if out.len() as u64 != size {
            return Err(invalid("internal: a request length was computed wrong"));
        }
        Ok(out)
    }
}

/// A root row, or the data points `lo..hi` of a metric.
#[derive(Clone, Copy)]
struct Piece {
    row: usize,
    lo: u32,
    hi: u32,
}

/// Where the next request starts. Each request holds whole rows and is as
/// large as possible without passing the target, except that a request
/// always holds something. A metric too large for a request of its own is
/// split between its data points.
struct Cursor {
    next: usize,
    /// The first data point of row `next` that is not in a request yet.
    next_point: u32,
    target: u64,
}

impl Cursor {
    fn new(target: usize) -> Self {
        Self {
            next: 0,
            next_point: 0,
            target: target as u64,
        }
    }

    /// The pieces and the size of the next request, or `None` after the last.
    fn step(&mut self, t: &Tables) -> Option<(Vec<Piece>, u64)> {
        let n = t.rows();
        if self.next >= n {
            return None;
        }
        let mut pieces: Vec<Piece> = Vec::new();
        let mut acc = Acc::default();
        while self.next < n {
            let row = self.next;
            let (lo, points) = (self.next_point, t.points(row));
            let prev = pieces.last().map(|p| p.row);
            let with = |hi: u32| t.add(acc, prev, row, wrap(t.piece_len(row, lo, hi)));
            let whole = with(points);
            // The rest of the row fits, or nothing could make it fit.
            let alone = pieces.is_empty();
            if whole.size() <= self.target || (alone && points - lo <= 1) {
                acc = whole;
                pieces.push(Piece {
                    row,
                    lo,
                    hi: points,
                });
                self.next += 1;
                self.next_point = 0;
                continue;
            }
            if !alone {
                // Start a new request unless the metric would not fit one either.
                let fresh = t.add(Acc::default(), None, row, wrap(t.piece_len(row, 0, points)));
                if fresh.size() <= self.target || points - lo <= 1 {
                    break;
                }
            }
            // The most points that fit; the first request takes at least one.
            let (mut fit, mut over) = (0, points - lo);
            while over - fit > 1 {
                let mid = fit + (over - fit) / 2;
                if with(lo + mid).size() <= self.target {
                    fit = mid;
                } else {
                    over = mid;
                }
            }
            if fit == 0 && !alone {
                break;
            }
            let hi = lo + fit.max(1);
            acc = with(hi);
            pieces.push(Piece { row, lo, hi });
            self.next_point = hi;
            break;
        }
        Some((pieces, acc.size()))
    }
}

/// What [`crate::Batch::requests`] produces for a target, computed
/// without building any bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// Requests.
    pub requests: u64,
    /// Bytes of all of them, with the resource and scope every one repeats.
    pub total_bytes: u64,
    /// Bytes of the largest.
    pub largest: u64,
}

pub(crate) fn plan(t: &Tables, target: usize) -> Plan {
    let mut c = Cursor::new(target);
    let mut p = Plan::default();
    while let Some((_, len)) = c.step(t) {
        p.requests += 1;
        p.total_bytes += len;
        p.largest = p.largest.max(len);
    }
    p
}

/// One OTLP export request of a batch. Its length is known before its bytes
/// exist; it holds the batch's tables, not its bytes, until it is built.
pub struct Request {
    t: Arc<Tables>,
    pieces: Vec<Piece>,
    len: u64,
}

// A request always holds at least one row, so it is never empty.
#[allow(clippy::len_without_is_empty)]
impl Request {
    /// Bytes of the encoded request.
    pub fn len(&self) -> u64 {
        self.len
    }

    /// The encoded request, in one allocation of exactly [`Request::len`]
    /// bytes.
    pub fn build(self) -> Result<Vec<u8>, Error> {
        self.t.write(&self.pieces, self.len)
    }
}

pub(crate) fn requests(t: Tables, target: usize) -> impl Iterator<Item = Result<Request, Error>> {
    let t = Arc::new(t);
    let mut c = Cursor::new(target);
    std::iter::from_fn(move || {
        let (pieces, len) = c.step(&t)?;
        Some(Ok(Request {
            t: t.clone(),
            pieces,
            len,
        }))
    })
}
