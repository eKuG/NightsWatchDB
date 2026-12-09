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
    fn res_fixed(&self, i: usize) -> Result<u64, Error> {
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

    fn scope_fixed(&self, i: usize) -> Result<u64, Error> {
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
    fn add(&self, a: Acc, prev: Option<usize>, i: usize, w: u64) -> Result<Acc, Error> {
        let mut a = a;
        if prev.is_none_or(|p| !self.same_res(p, i)) {
            a.closed = if a.open {
                a.closed + wrap(a.res_fixed + a.scopes + wrap(a.scope_fixed + a.rows))
            } else {
                0
            };
            a.open = true;
            a.res_fixed = self.res_fixed(i)?;
            a.scopes = 0;
            a.scope_fixed = self.scope_fixed(i)?;
            a.rows = w;
        } else if prev.is_some_and(|p| !self.same_scope(p, i)) {
            a.scopes += wrap(a.scope_fixed + a.rows);
            a.scope_fixed = self.scope_fixed(i)?;
            a.rows = w;
        } else {
            a.rows += w;
        }
        Ok(a)
    }

    pub(crate) fn rows(&self) -> usize {
        self.row_len.len()
    }

    /// Size of one request holding every row.
    pub(crate) fn total(&self) -> Result<u64, Error> {
        let mut a = Acc::default();
        for i in 0..self.rows() {
            a = self.add(a, i.checked_sub(1), i, wrap(self.row_len[i]))?;
        }
        Ok(a.size())
    }

    /// Writes the request that holds `pieces`.
    fn write(&self, pieces: &[Piece], size: u64) -> Result<Vec<u8>, Error> {
        let mut out = Vec::with_capacity(size as usize);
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
            let mut res_len = self.res_fixed(row(i))?;
            for &(a, _, rows) in &runs {
                res_len += wrap(self.scope_fixed(row(a))? + rows);
            }
            put_ld(&mut out, 1, res_len);
            let before = out.len();
            let url = self.c.res_url(row(i));
            if !url.is_empty() {
                put_ld(&mut out, 3, url.len() as u64);
                out.extend_from_slice(url.as_bytes());
            }
            for &(a, b, rows) in &runs {
                put_ld(&mut out, 2, self.scope_fixed(row(a))? + rows);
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

/// The requests of a batch: each holds whole rows and is as large as possible
/// without passing the target, except that a request always holds something.
/// A metric too large for a request of its own is split between its data
/// points.
struct Requests {
    t: Tables,
    next: usize,
    /// The first data point of row `next` that is not written yet.
    next_point: u32,
    target: u64,
}

impl Requests {
    /// The pieces and the size of the next request.
    fn plan(&mut self) -> Result<(Vec<Piece>, u64), Error> {
        let t = &self.t;
        let n = t.rows();
        let mut pieces: Vec<Piece> = Vec::new();
        let mut acc = Acc::default();
        while self.next < n {
            let row = self.next;
            let (lo, points) = (self.next_point, t.points(row));
            let prev = pieces.last().map(|p| p.row);
            let with = |hi: u32| -> Result<Acc, Error> {
                t.add(acc, prev, row, wrap(t.piece_len(row, lo, hi)))
            };
            let whole = with(points)?;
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
                let fresh = t.add(Acc::default(), None, row, wrap(t.piece_len(row, 0, points)))?;
                if fresh.size() <= self.target || points - lo <= 1 {
                    break;
                }
            }
            // The most points that fit; the first request takes at least one.
            let (mut fit, mut over) = (0, points - lo);
            while over - fit > 1 {
                let mid = fit + (over - fit) / 2;
                if with(lo + mid)?.size() <= self.target {
                    fit = mid;
                } else {
                    over = mid;
                }
            }
            if fit == 0 && !alone {
                break;
            }
            let hi = lo + fit.max(1);
            acc = with(hi)?;
            pieces.push(Piece { row, lo, hi });
            self.next_point = hi;
            break;
        }
        Ok((pieces, acc.size()))
    }
}

impl Iterator for Requests {
    type Item = Result<Vec<u8>, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next >= self.t.rows() {
            return None;
        }
        let r = self
            .plan()
            .and_then(|(pieces, size)| self.t.write(&pieces, size));
        if r.is_err() {
            self.next = self.t.rows();
        }
        Some(r)
    }
}

pub(crate) fn requests(t: Tables, target: usize) -> impl Iterator<Item = Result<Vec<u8>, Error>> {
    Requests {
        t,
        next: 0,
        next_point: 0,
        target: target as u64,
    }
}
