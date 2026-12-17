//! Full-text search over one part.
//!
//! A part's text lives in its pieces. `text.idx` indexes each piece as one
//! document and `text.rows` says which rows refer to each piece. A row's text
//! is the union of its pieces, so a word matches a row when any one of the
//! row's pieces holds it, and a phrase matches when one piece holds it whole.
//! The boolean operators combine sets of rows, never sets of pieces: two words
//! of an `AND` may be in different messages of one span.
//!
//! What is not searched: text that stayed inline in the row (cuts under
//! [`WriterOptions::min_piece_bytes`](crate::WriterOptions::min_piece_bytes),
//! values the splitter does not cut, and anything stored after the part held
//! [`WriterOptions::max_pieces`](crate::WriterOptions::max_pieces) pieces).

use crate::index::FileChecksum;
use crate::reader::{PartReader, check_sum, file_checksum};
use crate::{TEXT_INDEX_FILE, TEXT_ROWS_FILE};
use nwdb_core::{Error, PartFiles, ReadAt, Result};
use nwdb_payload::PieceReader;
use nwdb_textindex::{
    IdListReader, IndexReader, Leaf, Query, contains_token, evaluate, phrase_candidates,
    phrase_matches,
};
use std::sync::Arc;

/// How much work and memory one search of one part may use. A query over the
/// limit is refused with [`Error::InvalidArgument`] saying which limit, and
/// nothing else is affected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SearchLimits {
    /// How many distinct terms a prefix such as `err*` may expand to. Default
    /// 1,024.
    pub max_prefix_terms: usize,
    /// How many bytes of piece text a search may read to confirm phrases and
    /// words longer than 64 bytes, which the index alone cannot decide. A piece
    /// counts once for every leaf that reads it. Default 256 MiB.
    pub max_confirm_bytes: u64,
    /// How many rows a single leaf of the query (a word, a prefix, a phrase) may
    /// produce, and, for a query with a negation, how many rows the part may
    /// have. Default 10 million.
    pub max_leaf_rows: usize,
}

impl Default for SearchLimits {
    fn default() -> Self {
        Self {
            max_prefix_terms: 1_024,
            max_confirm_bytes: 256 << 20,
            max_leaf_rows: 10_000_000,
        }
    }
}

/// Counts describing the text files of a part.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TextStats {
    /// Size of `text.idx`.
    pub index_bytes: u64,
    /// Size of `text.rows`.
    pub row_list_bytes: u64,
    /// Bytes of piece text the index tokenised: the text it covers.
    pub text_bytes: u64,
    /// Pieces indexed.
    pub pieces: u64,
    /// Distinct terms, summed over the index's segments.
    pub terms: u64,
    /// Row numbers in `text.rows`, over all lists.
    pub row_list_ids: u64,
}

/// What the part's index file recorded about the two text files, and the
/// names its error messages use.
pub(crate) struct TextRecord {
    pub index: FileChecksum,
    pub rows: FileChecksum,
    /// The footer checksums of the two files.
    pub index_footer: u32,
    pub rows_footer: u32,
    /// The file that recorded the lengths and checksums, as `traces.idx`.
    pub recorded_by: &'static str,
    /// The part's main table, whose rows `text.rows` names, as `spans.parquet`.
    pub table: &'static str,
}

/// The two text files of an open part. Searching them needs the part's piece
/// store and the row count of its main table, which the caller passes, so any
/// kind of part can use them.
pub(crate) struct TextFiles {
    index: IndexReader<Arc<dyn ReadAt>>,
    rows: IdListReader<Arc<dyn ReadAt>>,
    index_file: Arc<dyn ReadAt>,
    rows_file: Arc<dyn ReadAt>,
    checksums: (FileChecksum, FileChecksum),
    recorded_by: &'static str,
    table: &'static str,
}

/// A library error that names no file gets the file's name; a short read of a
/// file whose length was checked means the file changed under us. A key the
/// file does not have is a file that does not match the part, not a missing
/// resource.
fn named(file: &str, e: Error) -> Error {
    match e {
        // An error that already names the file is left as it is.
        Error::Corrupt(m) if m.starts_with(&format!("{file}: ")) => Error::Corrupt(m),
        Error::Corrupt(m) | Error::NotFound(m) => Error::corrupt_in(file, m),
        Error::Io(io) if io.kind() == std::io::ErrorKind::UnexpectedEof => {
            Error::corrupt_in(file, "file ended before its recorded length")
        }
        other => other,
    }
}

/// Refuses a file whose footer checksum is not the one `traces.idx` recorded:
/// it is not the file this part wrote, whatever its length.
fn check_footer(file: &str, recorded_by: &str, found: u32, recorded: u32) -> Result<()> {
    if found != recorded {
        return Err(Error::corrupt_in(
            file,
            format!(
                "footer checksum is {found:#010x} but {recorded_by} recorded {recorded:#010x}: \
                 not the file this part wrote"
            ),
        ));
    }
    Ok(())
}

fn open_file(
    files: &dyn PartFiles,
    name: &str,
    recorded_by: &str,
    recorded_len: u64,
) -> Result<Arc<dyn ReadAt>> {
    let file = files
        .open(name)
        .map_err(|e| Error::part_file_open(name, e))?;
    let len = file.size()?;
    if len != recorded_len {
        return Err(Error::corrupt_in(
            name,
            format!("file has {len} bytes but {recorded_by} recorded {recorded_len}"),
        ));
    }
    Ok(file)
}

impl TextFiles {
    /// Opens both files, checking their lengths and footer checksums against
    /// the record and that they cover the part's `pieces`. The footer of each
    /// file covers its directory (`text.idx`: the checksum of every segment) or
    /// its group index (`text.rows`: the checksum of every group), and a
    /// segment or a group is checked against those when it is read, so every
    /// later read is bound to `traces.idx` without reading the files now. The
    /// whole-file checksums are not read here; see [`PartReader::verify`].
    pub(crate) fn open(files: &dyn PartFiles, sums: &TextRecord, pieces: u64) -> Result<Self> {
        let by = sums.recorded_by;
        let index_file = open_file(files, TEXT_INDEX_FILE, by, sums.index.len)?;
        let rows_file = open_file(files, TEXT_ROWS_FILE, by, sums.rows.len)?;
        let index = IndexReader::open(index_file.clone()).map_err(|e| named(TEXT_INDEX_FILE, e))?;
        let rows = IdListReader::open(rows_file.clone()).map_err(|e| named(TEXT_ROWS_FILE, e))?;
        check_footer(TEXT_INDEX_FILE, by, index.footer_crc(), sums.index_footer)?;
        check_footer(TEXT_ROWS_FILE, by, rows.meta().footer_crc, sums.rows_footer)?;
        // Both files are made for exactly this part's pieces.
        if index.doc_count() != pieces {
            return Err(Error::corrupt_in(
                TEXT_INDEX_FILE,
                format!(
                    "{} documents but the piece store has {pieces} pieces",
                    index.doc_count()
                ),
            ));
        }
        if rows.keys() != pieces {
            return Err(Error::corrupt_in(
                TEXT_ROWS_FILE,
                format!(
                    "{} lists but the piece store has {pieces} pieces",
                    rows.keys()
                ),
            ));
        }
        Ok(Self {
            index,
            rows,
            index_file,
            rows_file,
            checksums: (sums.index, sums.rows),
            recorded_by: sums.recorded_by,
            table: sums.table,
        })
    }
}

/// True if evaluating the query needs the set of all rows: it holds a `Not`,
/// or an `And` with no operands, which is every row.
fn needs_universe(q: &Query) -> bool {
    match q {
        Query::Not(_) => true,
        Query::And(v) => v.is_empty() || v.iter().any(needs_universe),
        Query::Or(v) => v.iter().any(needs_universe),
        _ => false,
    }
}

impl PartReader {
    /// Counts describing the part's text files.
    pub fn text_stats(&self) -> TextStats {
        self.text.stats()
    }

    /// Checks `text.idx` and `text.rows` in full; part of
    /// [`verify`](Self::verify).
    pub(crate) fn verify_text(&self) -> Result<()> {
        self.text.verify()
    }

    /// The ascending rows whose text matches `query`.
    ///
    /// A row's text is the union of the pieces its raw columns refer to. A word
    /// matches a row if any of the row's pieces has it; a phrase must lie
    /// inside one piece; `AND`, `OR` and `NOT` combine sets of rows. Text that
    /// stayed inline in a row is not searched (see the module documentation).
    ///
    /// For each leaf the index names the candidate pieces. Where the index
    /// cannot decide (a phrase, a word of more than 64 bytes) each candidate
    /// piece is read once, in the order of its blocks, and confirmed; the
    /// confirmed pieces become rows through `text.rows`. The set of all rows is
    /// built only when the query has a `NOT`.
    ///
    /// A query over a limit in `limits` is [`Error::InvalidArgument`] saying
    /// which; a damaged text file is [`Error::Corrupt`] naming it. The reader
    /// is shared: nothing mutable is kept between searches.
    pub fn search(&self, query: &Query, limits: &SearchLimits) -> Result<Vec<u32>> {
        self.search_counted(query, limits).map(|(rows, _)| rows)
    }

    /// [`search`](Self::search), and the bytes of piece text it read to
    /// confirm phrases and long words, counted as `max_confirm_bytes` counts
    /// them. A caller that searches several parts subtracts this from the
    /// limit it gives the next part.
    pub fn search_counted(&self, query: &Query, limits: &SearchLimits) -> Result<(Vec<u32>, u64)> {
        self.text
            .search_counted(self.piece_store(), self.row_count(), query, limits)
    }
}

impl TextFiles {
    /// Counts describing the text files.
    pub(crate) fn stats(&self) -> TextStats {
        let m = self.index.meta();
        TextStats {
            index_bytes: m.index_bytes,
            row_list_bytes: self.rows.meta().bytes,
            text_bytes: m.text_bytes,
            pieces: self.index.doc_count(),
            terms: m.terms,
            row_list_ids: self.rows.meta().ids,
        }
    }

    /// Checks `text.idx` and `text.rows` in full: the length and CRC-32C of
    /// both against the record, and every segment of the index.
    pub(crate) fn verify(&self) -> Result<()> {
        for (name, file, want) in [
            (TEXT_INDEX_FILE, &self.index_file, self.checksums.0),
            (TEXT_ROWS_FILE, &self.rows_file, self.checksums.1),
        ] {
            let now = file_checksum(name, &**file, want.len)?;
            check_sum(name, self.recorded_by, want.len, now, want)?;
        }
        self.index.verify().map_err(|e| named(TEXT_INDEX_FILE, e))?;
        // The CRC-32C above covers every list of `text.rows`, so the lists are
        // as the writer made them. A row number outside the part is refused
        // when a search reads it.
        Ok(())
    }

    /// Refuses piece ids that the part's pieces do not have: `text.idx` names
    /// a document the piece store has no piece for.
    fn check_pieces(&self, pieces: &[u32]) -> Result<()> {
        let count = self.rows.keys();
        if let Some(&bad) = pieces.iter().find(|&&p| u64::from(p) >= count) {
            return Err(Error::corrupt_in(
                TEXT_INDEX_FILE,
                format!("document {bad} but the part has {count} pieces"),
            ));
        }
        Ok(())
    }

    /// [`PartReader::search_counted`] over the part's piece store and the
    /// number of rows of its main table.
    pub(crate) fn search_counted(
        &self,
        store: &PieceReader,
        row_count: u64,
        query: &Query,
        limits: &SearchLimits,
    ) -> Result<(Vec<u32>, u64)> {
        let universe: Vec<u32> = if needs_universe(query) {
            let rows = row_count;
            if rows > limits.max_leaf_rows as u64 {
                return Err(Error::invalid_argument(format!(
                    "the query has a negation or an empty AND, which covers all {rows} rows of \
                     a part, more than the limit of {} rows a leaf may produce",
                    limits.max_leaf_rows
                )));
            }
            let rows = u32::try_from(rows).map_err(|_| {
                Error::corrupt_in(self.table, "more rows than the text lists can name")
            })?;
            (0..rows).collect()
        } else {
            Vec::new()
        };
        let mut confirm_spent = 0u64;
        let rows = evaluate(query, &universe, |leaf| {
            let pieces = self.leaf_pieces(store, leaf, limits, &mut confirm_spent)?;
            self.pieces_to_rows(row_count, &pieces, leaf, limits)
        })?;
        Ok((rows, confirm_spent))
    }

    /// The pieces that match one leaf, ascending.
    fn leaf_pieces(
        &self,
        store: &PieceReader,
        leaf: &Leaf<'_>,
        limits: &SearchLimits,
        confirm_spent: &mut u64,
    ) -> Result<Vec<u32>> {
        let index = &self.index;
        let named_index = |e| named(TEXT_INDEX_FILE, e);
        match *leaf {
            Leaf::Term(token) => {
                let found = index.term(token).map_err(named_index)?;
                if found.exact {
                    Ok(found.ids.into())
                } else {
                    self.confirm(store, found.ids.into(), limits, confirm_spent, |text| {
                        contains_token(text, token.as_bytes())
                    })
                }
            }
            Leaf::Prefix(prefix) => index
                .prefix(prefix, limits.max_prefix_terms)
                .map(Into::into)
                .map_err(|e| match e {
                    Error::InvalidArgument(m) => {
                        Error::invalid_argument(format!("the prefix `{prefix}*` is too broad: {m}"))
                    }
                    other => named_index(other),
                }),
            Leaf::Phrase(tokens) => {
                let found = phrase_candidates(index, tokens).map_err(named_index)?;
                if found.exact {
                    Ok(found.ids.into())
                } else {
                    self.confirm(store, found.ids.into(), limits, confirm_spent, |text| {
                        phrase_matches(text, tokens)
                    })
                }
            }
        }
    }

    /// The candidates whose text `holds` accepts. Each is read once, block by
    /// block, after the bytes to be read have been checked against the limit.
    fn confirm(
        &self,
        store: &PieceReader,
        candidates: Vec<u32>,
        limits: &SearchLimits,
        spent: &mut u64,
        holds: impl Fn(&[u8]) -> bool,
    ) -> Result<Vec<u32>> {
        self.check_pieces(&candidates)?;
        let mut total = *spent;
        for &id in &candidates {
            total = total.saturating_add(store.piece_len(id)?);
            if total > limits.max_confirm_bytes {
                return Err(Error::invalid_argument(format!(
                    "the query needs more than {} bytes of text read to confirm a phrase or a \
                     word longer than 64 bytes ({} candidate pieces so far); make it more \
                     specific",
                    limits.max_confirm_bytes,
                    candidates.len()
                )));
            }
        }
        *spent = total;
        let mut confirmed = Vec::new();
        store.read_sorted(candidates.iter().copied(), |n, bytes| {
            // the text the index was built from, not the stored bytes
            if holds(&nwdb_payload::json_search_text(bytes)) {
                confirmed.push(candidates[n]);
            }
        })?;
        Ok(confirmed)
    }

    /// The ascending rows that refer to any of `pieces`, which are ascending.
    ///
    /// Each group of `text.rows` is read once. A list longer than the limit is
    /// refused from its count, before it is decoded. The rows are collected
    /// and sorted when a list would take them past twice the limit, so a row
    /// that many pieces share does not count many times, and the memory is
    /// about twice the limit however many pieces there are.
    fn pieces_to_rows(
        &self,
        row_count: u64,
        pieces: &[u32],
        leaf: &Leaf<'_>,
        limits: &SearchLimits,
    ) -> Result<Vec<u32>> {
        self.check_pieces(pieces)?;
        let limit = limits.max_leaf_rows;
        let too_broad = || {
            Error::invalid_argument(format!(
                "{} matches more than {limit} rows of a part; make the query more specific",
                describe(leaf)
            ))
        };
        let mut rows: Vec<u32> = Vec::new();
        self.rows
            .for_each(pieces.iter().copied(), |piece, list| {
                let n = list.id_count()?;
                // The ids of one list are distinct, so a list over the limit is
                // over it whatever else is collected.
                if n > limit as u64 {
                    return Err(too_broad());
                }
                if rows.len() as u64 + n > (limit as u64).saturating_mul(2) {
                    rows.sort_unstable();
                    rows.dedup();
                    if rows.len() > limit {
                        return Err(too_broad());
                    }
                }
                let ids = list.decode()?;
                if let Some(&last) = ids.last()
                    && u64::from(last) >= row_count
                {
                    return Err(Error::corrupt_in(
                        TEXT_ROWS_FILE,
                        format!("piece {piece} lists row {last} but the part has {row_count} rows"),
                    ));
                }
                rows.extend(ids);
                Ok(())
            })
            .map_err(|e| named(TEXT_ROWS_FILE, e))?;
        rows.sort_unstable();
        rows.dedup();
        if rows.len() > limit {
            return Err(too_broad());
        }
        Ok(rows)
    }
}

fn describe(leaf: &Leaf<'_>) -> String {
    match leaf {
        Leaf::Term(t) => format!("the word `{t}`"),
        Leaf::Prefix(p) => format!("the prefix `{p}*`"),
        Leaf::Phrase(p) => format!("the phrase \"{}\"", p.join(" ")),
    }
}
