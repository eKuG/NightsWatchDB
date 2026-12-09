//! Grouping root rows into resources and scopes, and writing OTLP export
//! requests. Sizes come from the same planner that decides where requests
//! split, so a length that is reported is a length that is written.
//!
//! A group opens when the resource (or scope) id or schema url differs from
//! the previous row's. Rows are never reordered or merged across a change.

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

    /// The plan after adding row `i`, which follows row `prev` of the same request.
    fn add(&self, a: Acc, prev: Option<usize>, i: usize) -> Result<Acc, Error> {
        let mut a = a;
        let w = wrap(u64::from(self.row_len[i]));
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
            a = self.add(a, i.checked_sub(1), i)?;
        }
        Ok(a.size())
    }

    /// Writes the request for rows `start..end`.
    fn write(&self, start: usize, end: usize, size: u64) -> Result<Vec<u8>, Error> {
        let mut out = Vec::with_capacity(size as usize);
        let mut i = start;
        while i < end {
            let mut j = i + 1;
            while j < end && self.same_res(i, j) {
                j += 1;
            }
            // Scope runs of the resource group: (first row, end, rows size).
            let mut runs: Vec<(usize, usize, u64)> = Vec::new();
            let mut k = i;
            while k < j {
                let mut m = k;
                let mut rows = 0;
                while m < j && self.same_scope(k, m) {
                    rows += wrap(u64::from(self.row_len[m]));
                    m += 1;
                }
                runs.push((k, m, rows));
                k = m;
            }
            let mut res_len = self.res_fixed(i)?;
            for &(a, _, rows) in &runs {
                res_len += wrap(self.scope_fixed(a)? + rows);
            }
            put_ld(&mut out, 1, res_len);
            let before = out.len();
            let url = self.c.res_url(i);
            if !url.is_empty() {
                put_ld(&mut out, 3, url.len() as u64);
                out.extend_from_slice(url.as_bytes());
            }
            for &(a, b, rows) in &runs {
                put_ld(&mut out, 2, self.scope_fixed(a)? + rows);
                let url = self.c.scope_url(a);
                if !url.is_empty() {
                    put_ld(&mut out, 3, url.len() as u64);
                    out.extend_from_slice(url.as_bytes());
                }
                for r in a..b {
                    let n = self.row_len[r];
                    put_ld(&mut out, 2, u64::from(n));
                    let at = out.len();
                    self.emit_row(r, &mut out)?;
                    if out.len() - at != n as usize {
                        return Err(invalid("internal: a row length was computed wrong"));
                    }
                }
                self.c.scope(a, &mut out)?;
            }
            self.c.resource(i, &mut out)?;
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

/// The requests of a batch: each holds whole rows and is as large as possible
/// without passing the target, except that a request always holds one row.
struct Requests {
    t: Tables,
    next: usize,
    target: u64,
}

impl Iterator for Requests {
    type Item = Result<Vec<u8>, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        let n = self.t.rows();
        if self.next >= n {
            return None;
        }
        let start = self.next;
        let plan = |s: &mut Self| -> Result<(usize, u64), Error> {
            let mut a = Acc::default();
            let mut i = start;
            while i < n {
                let b = s.t.add(a, i.checked_sub(1).filter(|p| *p >= start), i)?;
                if i > start && b.size() > s.target {
                    break;
                }
                a = b;
                i += 1;
            }
            Ok((i, a.size()))
        };
        let r = plan(self).and_then(|(end, size)| {
            self.next = end;
            self.t.write(start, end, size)
        });
        if r.is_err() {
            self.next = n;
        }
        Some(r)
    }
}

pub(crate) fn requests(t: Tables, target: usize) -> impl Iterator<Item = Result<Vec<u8>, Error>> {
    Requests {
        t,
        next: 0,
        target: target as u64,
    }
}
