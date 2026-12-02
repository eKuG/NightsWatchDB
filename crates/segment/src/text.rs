//! The two text files of a part, as the writer makes them.
//!
//! `text.idx` is an index (`nwdb_textindex`) with one document per piece of the
//! part's piece store; `text.rows` maps every piece id to the ascending list of
//! rows whose ropes refer to it. Both are produced from the one place every
//! piece and every rope of a part passes, the part writer, so a part made by a
//! merge has them exactly as a flushed part does.

use crate::index::FileChecksum;
use crate::spill::SpillSort;
use crate::writer::{Digest, SharedFile};
use crate::{TEXT_INDEX_FILE, TEXT_ROWS_FILE};
use nwdb_core::{Error, Result};
use nwdb_payload::json_search_text;
use nwdb_textindex::{
    IdListMeta, IdListWriter, IndexBuilder, IndexMeta, IndexOptions, IndexReader,
};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The default for [`WriterOptions::text_index_budget_bytes`]: 32 MiB.
///
/// [`WriterOptions::text_index_budget_bytes`]: crate::WriterOptions::text_index_budget_bytes
pub const DEFAULT_TEXT_INDEX_BUDGET_BYTES: usize = 32 << 20;

/// The default for [`WriterOptions::row_list_budget_bytes`]: 32 MiB.
///
/// [`WriterOptions::row_list_budget_bytes`]: crate::WriterOptions::row_list_budget_bytes
pub const DEFAULT_ROW_LIST_BUDGET_BYTES: usize = 32 << 20;

/// What the writer learned while finishing the two files.
pub(crate) struct TextFinished {
    pub index: FileChecksum,
    pub rows: FileChecksum,
    /// The checksums in the footers of the two files, which cover what the
    /// files' own checksums chain to.
    pub index_footer: u32,
    pub rows_footer: u32,
}

/// Builds `text.idx` and `text.rows` while a part is written.
pub(crate) struct TextWriter {
    builder: IndexBuilder<SharedFile>,
    index_file: Arc<File>,
    index_digest: Arc<Digest>,
    rows_path: PathBuf,
    pairs: SpillSort<u64>,
}

impl TextWriter {
    pub fn create(dir: &Path, index_budget: usize, row_list_budget: usize) -> Result<Self> {
        let index_file = Arc::new(File::create_new(dir.join(TEXT_INDEX_FILE))?);
        let index_digest = Arc::new(Digest::default());
        let sink = SharedFile::new(index_file.clone(), index_digest.clone());
        Ok(Self {
            builder: IndexBuilder::new(
                IndexOptions {
                    segment_budget_bytes: index_budget,
                },
                sink,
            ),
            index_file,
            index_digest,
            rows_path: dir.join(TEXT_ROWS_FILE),
            pairs: SpillSort::new(dir, TEXT_ROWS_FILE, row_list_budget),
        })
    }

    /// Piece `id` was stored and holds `bytes`. Ids arrive in ascending order,
    /// which is what the index builder needs. What is indexed is the piece as
    /// [`json_search_text`] gives it, which is also what a phrase is confirmed
    /// against.
    pub fn add_piece(&mut self, id: u32, bytes: &[u8]) -> Result<()> {
        self.builder.add(id, &json_search_text(bytes))
    }

    /// Records that row `row` refers to the pieces in `pieces` (any order,
    /// repeats allowed: a row lists a piece once).
    pub fn add_row(&mut self, row: u64, pieces: &mut Vec<u32>) -> Result<()> {
        if pieces.is_empty() {
            return Ok(());
        }
        let row = u32::try_from(row).map_err(|_| {
            Error::invalid_argument("a part holds at most 4,294,967,295 rows when it is indexed")
        })?;
        pieces.sort_unstable();
        pieces.dedup();
        self.pairs.add(
            pieces
                .iter()
                .map(|&p| (u64::from(p) << 32) | u64::from(row)),
        )
    }

    /// Writes both files; `pieces` is the number of pieces the store holds.
    pub fn finish(self, pieces: u64) -> Result<TextFinished> {
        let meta: IndexMeta = self.builder.finish()?;
        self.index_file.sync_all()?;
        if meta.docs != pieces {
            return Err(Error::other(format!(
                "the text index has {} documents but the piece store has {pieces} pieces",
                meta.docs
            )));
        }
        let rows_file = Arc::new(File::create_new(&self.rows_path)?);
        let digest = Arc::new(Digest::default());
        let out = SharedFile::new(rows_file.clone(), digest.clone());
        let rows_meta = write_lists(self.pairs, pieces, out)?;
        rows_file.sync_all()?;
        let index_footer = IndexReader::open(self.index_file.try_clone()?)?.footer_crc();
        Ok(TextFinished {
            index: self.index_digest.get(),
            rows: digest.get(),
            index_footer,
            rows_footer: rows_meta.footer_crc,
        })
    }
}

/// Writes `text.rows` from the sorted `(piece, row)` pairs, a pair being
/// `piece << 32 | row`.
fn write_lists(pairs: SpillSort<u64>, pieces: u64, out: SharedFile) -> Result<IdListMeta> {
    let mut lists = Lists {
        writer: IdListWriter::new(out),
        next_key: 0,
        pieces,
    };
    let (mut current, mut list) = (None::<u32>, Vec::<u32>::new());
    pairs.finish(|v| {
        let (piece, row) = ((v >> 32) as u32, v as u32);
        if current != Some(piece) {
            if let Some(c) = current {
                lists.push(c, &list)?;
            }
            current = Some(piece);
            list.clear();
        }
        list.push(row);
        Ok(())
    })?;
    if let Some(c) = current {
        lists.push(c, &list)?;
    }
    lists.finish()
}

/// Pushes the lists of the pieces in key order, filling the pieces that no row
/// refers to with empty lists, so that keys are dense.
struct Lists {
    writer: IdListWriter<SharedFile>,
    next_key: u64,
    pieces: u64,
}

impl Lists {
    fn push(&mut self, piece: u32, rows: &[u32]) -> Result<()> {
        if u64::from(piece) >= self.pieces {
            return Err(Error::other(format!(
                "a row refers to piece {piece} but the store holds {} pieces",
                self.pieces
            )));
        }
        self.fill_to(u64::from(piece))?;
        self.writer.push(rows)?;
        self.next_key += 1;
        Ok(())
    }

    /// Pushes empty lists until the next key is `end`.
    fn fill_to(&mut self, end: u64) -> Result<()> {
        while self.next_key < end {
            self.writer.push(&[])?;
            self.next_key += 1;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<IdListMeta> {
        self.fill_to(self.pieces)?;
        self.writer.finish()
    }
}
