//! What the merge of span parts and the merge of log parts share: carrying
//! the pieces that rows refer to from the piece stores of the inputs into the
//! output's, and rewriting the references of a row's ropes to match. Rows,
//! their order and the writer differ by kind of part; this knows only the
//! piece stores, the output's way of taking a piece and of counting
//! references, and the name of the main table for messages.

use nwdb_core::{Error, Result, unavailable_in};
use nwdb_payload::PieceReader;
use nwdb_payload::rope::{self, Mapped, RopeError};
use std::path::Path;

/// Translation table entry of an input piece not yet carried over.
const UNSET: u32 = u32::MAX;

/// An error from reading input `i`, which lives in `dir`, with the input
/// named. A library error that is neither an I/O failure nor a misuse of the
/// reader comes from a file that does not decode, so it is damage too, unless
/// it carries a source's failure to fetch the bytes: that stays an I/O error.
pub(crate) fn named(dir: &Path, i: usize, e: Error) -> Error {
    let name = |m: String| Error::corrupt(format!("merge input {i} ({}): {m}", dir.display()));
    match e {
        Error::Corrupt(m) => name(m),
        Error::Other(e) => match unavailable_in(&*e) {
            Some(io) => Error::Io(io),
            None => name(e.to_string()),
        },
        other => other,
    }
}

/// The piece stores of the inputs of a merge and, for each, the id in the
/// output of each of its pieces, or `UNSET`.
pub(crate) struct Carrier<'a> {
    inputs: Vec<(&'a PieceReader, &'a Path)>,
    /// File name of the main table, for messages.
    table: &'static str,
    tables: Vec<Vec<u32>>,
}

impl<'a> Carrier<'a> {
    /// `inputs` are each input's piece store and directory.
    pub(crate) fn new(
        inputs: impl Iterator<Item = (&'a PieceReader, &'a Path)>,
        table: &'static str,
    ) -> Self {
        let inputs: Vec<_> = inputs.collect();
        let tables = inputs
            .iter()
            .map(|(s, _)| vec![UNSET; s.totals().pieces as usize])
            .collect();
        Self {
            inputs,
            table,
            tables,
        }
    }

    fn named(&self, i: usize, e: Error) -> Error {
        named(self.inputs[i].1, i, e)
    }

    fn damaged(&self, i: usize, what: impl std::fmt::Display) -> Error {
        self.named(i, Error::corrupt(what))
    }

    fn rope_error(&self, i: usize, e: RopeError) -> Error {
        let table = self.table;
        match e {
            RopeError::Malformed(what) => {
                self.damaged(i, format!("{table}: a stored value is malformed ({what})"))
            }
            RopeError::Checksum => self.damaged(i, format!("{table}: a stored value is damaged")),
            RopeError::Length => self.damaged(
                i,
                format!("{table}: a stored value does not add up to the length it carries"),
            ),
            RopeError::Piece(e) => self.named(i, e),
        }
    }

    /// Makes sure every piece the given rows refer to is in the output, taking
    /// each through `intern` (the writer's `intern_piece`). The inputs' pieces
    /// add up to no more than the output may hold, so the output always takes
    /// them. Each input's pieces are read in the order of their ids, which is
    /// the order of its blocks, so a block is decompressed once.
    ///
    /// `rows` gives, for each row, the input it came from and its ropes, `None`
    /// where the row has no value.
    pub(crate) fn carry_pieces<'c, const N: usize>(
        &mut self,
        rows: impl Iterator<Item = (u16, [Option<&'c [u8]>; N])>,
        mut intern: impl FnMut(&[u8]) -> Result<Option<u32>>,
    ) -> Result<()> {
        let mut need: Vec<(u16, u32)> = Vec::new();
        let mut compact_at = 1 << 16;
        for (input, ropes) in rows {
            let i = usize::from(input);
            for value in ropes.into_iter().flatten() {
                for id in rope::piece_ids(value) {
                    let id = id.map_err(|e| self.rope_error(i, e))?;
                    match self.tables[i].get(id as usize) {
                        None => {
                            return Err(self.damaged(
                                i,
                                format!(
                                    "{}: a stored value refers to piece {id} but the store has {}",
                                    self.table,
                                    self.tables[i].len()
                                ),
                            ));
                        }
                        Some(&UNSET) => {
                            need.push((input, id));
                            // Many references name few pieces: keep the list
                            // as long as the distinct pieces, not the references.
                            if need.len() >= compact_at {
                                need.sort_unstable();
                                need.dedup();
                                compact_at = (need.len() * 2).max(1 << 16);
                            }
                        }
                        Some(_) => {}
                    }
                }
            }
        }
        need.sort_unstable();
        need.dedup();

        let mut at = 0;
        while at < need.len() {
            let input = need[at].0;
            let mut end = at;
            while end < need.len() && need[end].0 == input {
                end += 1;
            }
            let ids: Vec<u32> = need[at..end].iter().map(|n| n.1).collect();
            let i = usize::from(input);
            let table = &mut self.tables[i];
            let mut failure = None;
            self.inputs[i]
                .0
                .read_sorted(ids.iter().copied(), |n, bytes| {
                    if failure.is_some() {
                        return;
                    }
                    let slot = &mut table[ids[n] as usize];
                    if *slot == UNSET {
                        match intern(bytes) {
                            Ok(Some(out)) => *slot = out,
                            Ok(None) => {
                                failure = Some(Error::fatal(
                                    "the output refused a piece below its piece ceiling",
                                ));
                            }
                            Err(e) => failure = Some(e),
                        }
                    }
                })
                .map_err(|e| named(self.inputs[i].1, i, e))?;
            if let Some(e) = failure {
                return Err(e);
            }
            at = end;
        }
        Ok(())
    }

    /// Fills `out` with the translated ropes of one row, which came from input
    /// `input` (`values` as [`carry_pieces`](Self::carry_pieces) takes them,
    /// at most as many as `out` has), and counts the references through
    /// `add_references` (the writer's).
    pub(crate) fn translate_ropes<const N: usize>(
        &self,
        input: u16,
        values: [Option<&[u8]>; N],
        out: &mut [Vec<u8>],
        mut add_references: impl FnMut(u64),
    ) -> Result<()> {
        let i = usize::from(input);
        let table = &self.tables[i];
        for (slot, value) in values.into_iter().enumerate() {
            out[slot].clear();
            let Some(value) = value else { continue };
            let unexpected = |id: u32| {
                Error::corrupt(format!("piece {id} was not carried over before its rows"))
            };
            rope::translate(
                value,
                |id| {
                    let len = self.inputs[i].0.piece_len(id)?;
                    match table.get(id as usize).copied() {
                        Some(UNSET) | None => Err(unexpected(id)),
                        Some(mapped) => {
                            add_references(len);
                            Ok(Mapped::Piece(mapped))
                        }
                    }
                },
                &mut out[slot],
            )
            .map_err(|e| self.rope_error(i, e))?;
        }
        Ok(())
    }
}
