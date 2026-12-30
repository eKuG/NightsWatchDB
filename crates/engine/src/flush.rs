//! Writing the buffer out as parts and publishing them.
//!
//! The order of the steps is what makes a crash at any point recoverable; the
//! README walks through each one.

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering;
use std::sync::{Arc, MutexGuard};
use std::time::Instant;

use arrow_array::RecordBatch;
use nwdb_core::{
    Error, LogBatchBuilder, LogColumns, MAX_PROFILE_PART_FRAMES, MAX_PROFILE_PART_SAMPLES,
    MAX_PROFILE_PART_STACKS, METRIC_WINDOW_NS, MetricBatchBuilder, MetricColumns,
    PROFILE_WINDOW_NS, PartMeta, ProfileColumns, Result, SpanBatchBuilder, SpanColumns, TraceId,
    metric_schema, part_dir_name, points_schema, say, window_start,
};
use nwdb_manifest::Edit;
use nwdb_segment::{
    Annotation, AnnotationReader, AnnotationWriter, LogPartReader, LogPartWriter,
    MAX_LOG_PART_ROWS, MetricPartReader, MetricPartWriter, PartReader, PartWriter,
    ProfilePartReader, ProfilePartWriter, SeriesRow, WriterOptions, profile_cuts_capped,
    sorted_profile_rows,
};
use nwdb_store::PartSet;

use crate::engine::{
    AnnBuf, Inner, LiveAnnotationPart, LiveLogPart, LiveMetricPart, LivePart, LiveProfilePart,
    LogBuf, MetricBuf, ProfileBuf, RETRY_DELAY, Stage, WindowKey, annotation_windows, rebuilt,
    run_hook, window_order,
};
use crate::lock;
use crate::rows::group_traces;
use crate::split::{change_parts, gallop};

/// The error of a flush that gives up before its commit because what it decided
/// may be out of date. The next attempt decides again: nothing failed.
const STARTS_OVER: &str =
    "retention removed parts while the flush was placing annotations; it is retried";

/// A reader and, in bucket mode, the sources it reads through.
type Opened<R> = (R, Option<Arc<PartSet>>);

/// Parts written and committed by one flush, opened and not yet published.
/// Holds the publish gate, which is released when the parts are published.
struct Written<'a> {
    metas: Vec<PartMeta>,
    readers: Vec<Opened<PartReader>>,
    ann_metas: Vec<PartMeta>,
    ann_readers: Vec<Opened<AnnotationReader>>,
    log_metas: Vec<PartMeta>,
    log_readers: Vec<Opened<LogPartReader>>,
    metric_metas: Vec<PartMeta>,
    metric_readers: Vec<Opened<MetricPartReader>>,
    profile_metas: Vec<PartMeta>,
    profile_readers: Vec<Opened<ProfilePartReader>>,
    /// Annotation records written into parts, and annotations dropped.
    ann_written: u64,
    ann_dropped: u64,
    /// Metric points left out because the same series and time came earlier.
    metric_duplicates: u64,
    gate: MutexGuard<'a, ()>,
}

impl Inner {
    /// The settings every part of this engine is written with. A flush and a
    /// merge both use it, so a merged part is written exactly as a flushed
    /// one: the same text cuts, the same sharing window, the same index
    /// budgets.
    pub(crate) fn writer_options(&self) -> WriterOptions {
        WriterOptions {
            splitter: self.opts.splitter.clone(),
            dedup_window_bytes: self.opts.dedup_window_bytes,
            text_index_budget_bytes: self.opts.text_index_budget_bytes,
            row_list_budget_bytes: self.opts.row_list_budget_bytes,
            max_pieces: self.opts.max_pieces,
            ..WriterOptions::default()
        }
    }

    /// Flushes the whole active buffer: one frozen buffer, one part per
    /// window, one manifest commit that also moves `wal_flushed_lsn`, and then
    /// (if `trim`) the log is trimmed.
    ///
    /// Flushes run one at a time. Returns `Fatal` after putting the engine in
    /// the fatal state when the log, the manifest or a part writer reports
    /// `Fatal`. After any other error the frozen buffer is merged back in
    /// front of the active one and nothing is lost.
    pub(crate) fn do_flush(&self, trim: bool) -> Result<()> {
        let _gate = lock(&self.flush_gate);
        // Checked with the gate held: shutdown holds it from its final flush
        // until the lock on the directory is released, so a flush that got
        // here after shutdown began must not write anything.
        {
            let c = lock(&self.core);
            if let Some(f) = &c.fatal {
                return Err(Error::fatal(f.clone()));
            }
            if c.closing {
                return Err(Error::unavailable("the engine is shut down"));
            }
        }
        self.flush_locked(trim)
    }

    /// [`do_flush`](Self::do_flush) for a caller that already holds the flush
    /// gate (shutdown, for its final flush).
    pub(crate) fn flush_locked(&self, trim: bool) -> Result<()> {
        let (frozen, ann_frozen, log_frozen, metric_frozen, profile_frozen, lsn) = {
            let mut c = lock(&self.core);
            if let Some(f) = &c.fatal {
                return Err(Error::fatal(f.clone()));
            }
            if c.vis.frozen.is_some()
                || c.vis.ann_frozen.is_some()
                || c.vis.log_frozen.is_some()
                || c.vis.metric_frozen.is_some()
                || c.vis.profile_frozen.is_some()
            {
                // Freezing again would overwrite the buffer whose data may
                // not be in a part, and the next commit would then cover
                // records that are in neither a part nor the log.
                let msg = "a frozen buffer is still present at the start of a flush".to_string();
                self.set_fatal_locked(&mut c, msg.clone());
                return Err(Error::fatal(msg));
            }
            if self.buffer_is_empty(&c) && c.applied_lsn == c.flushed_lsn {
                drop(c);
                return self.rotate_and_trim_log();
            }
            // Everything with a log position up to `applied_lsn` is in the
            // active buffer or in parts, because requests enter the buffer in
            // log order; the freeze happens under the same lock as an insert.
            let frozen = std::mem::take(&mut c.vis.active);
            c.vis.frozen = Some(frozen.clone());
            let ann_frozen = std::mem::take(&mut c.vis.ann_active);
            c.vis.ann_frozen = Some(ann_frozen.clone());
            let log_frozen = std::mem::take(&mut c.vis.log_active);
            c.vis.log_frozen = Some(log_frozen.clone());
            let metric_frozen = std::mem::take(&mut c.vis.metric_active);
            c.vis.metric_frozen = Some(metric_frozen.clone());
            let profile_frozen = std::mem::take(&mut c.vis.profile_active);
            c.vis.profile_frozen = Some(profile_frozen.clone());
            c.frozen_bytes = std::mem::take(&mut c.active_bytes);
            c.active_oldest = None;
            c.flushing = true;
            (
                frozen,
                ann_frozen,
                log_frozen,
                metric_frozen,
                profile_frozen,
                c.applied_lsn,
            )
        };

        // A panic after the freeze must not unwind past this point with the
        // frozen buffer in place: it is a fatal error, and a restart recovers
        // from the log.
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            self.write_and_commit(
                &frozen,
                &ann_frozen,
                &log_frozen,
                &metric_frozen,
                &profile_frozen,
                lsn,
            )
        }))
        .unwrap_or_else(|panic| {
            Err(Error::fatal(format!(
                "a flush panicked: {}",
                panic_message(panic.as_ref())
            )))
        });
        match outcome {
            Ok(written) => {
                // The publish gate is held since before the commit, so no
                // replacement changed the list since: what is read here is
                // what the new list extends. The split map is built outside
                // the core lock and published with the list.
                let Written {
                    metas,
                    readers,
                    ann_metas,
                    ann_readers,
                    log_metas,
                    log_readers,
                    metric_metas,
                    metric_readers,
                    profile_metas,
                    profile_readers,
                    ann_written,
                    ann_dropped,
                    metric_duplicates,
                    gate,
                } = written;
                let (old_parts, old_split, old_ann, old_logs, old_metrics, old_profiles) = {
                    let c = lock(&self.core);
                    (
                        c.vis.parts.clone(),
                        c.vis.split.clone(),
                        c.vis.ann_parts.clone(),
                        c.vis.log_parts.clone(),
                        c.vis.metric_parts.clone(),
                        c.vis.profile_parts.clone(),
                    )
                };
                let none = HashSet::new();
                let ann_parts = rebuilt(
                    &old_ann,
                    &none,
                    ann_metas
                        .into_iter()
                        .zip(ann_readers)
                        .map(|(meta, (reader, set))| {
                            Arc::new(LiveAnnotationPart::with_set(meta, reader, set))
                        }),
                );
                let log_parts = rebuilt(
                    &old_logs,
                    &none,
                    log_metas
                        .into_iter()
                        .zip(log_readers)
                        .map(|(meta, (reader, set))| {
                            Arc::new(LiveLogPart::with_set(meta, reader, set))
                        }),
                );
                let metric_parts = rebuilt(
                    &old_metrics,
                    &none,
                    metric_metas
                        .into_iter()
                        .zip(metric_readers)
                        .map(|(meta, (reader, set))| {
                            Arc::new(LiveMetricPart::with_set(meta, reader, set))
                        }),
                );
                let profile_parts = rebuilt(
                    &old_profiles,
                    &none,
                    profile_metas
                        .into_iter()
                        .zip(profile_readers)
                        .map(|(meta, (reader, set))| {
                            Arc::new(LiveProfilePart::with_set(meta, reader, set))
                        }),
                );
                let ann_windows = Arc::new(annotation_windows(&ann_parts));
                let added = metas
                    .into_iter()
                    .zip(readers)
                    .map(|(meta, (reader, set))| Arc::new(LivePart::with_set(meta, reader, set)))
                    .collect();
                let (parts, split) = change_parts(&old_parts, &old_split, &[], added);
                let split = Arc::new(split);
                let failures_before = {
                    let mut c = lock(&self.core);
                    // Parts and buffer change in one step, so a snapshot sees
                    // the data exactly once.
                    c.vis.parts = Arc::new(parts);
                    c.vis.split = split;
                    c.vis.ann_parts = Arc::new(ann_parts);
                    c.vis.ann_windows = ann_windows;
                    c.vis.ann_frozen = None;
                    c.vis.log_parts = Arc::new(log_parts);
                    c.vis.log_frozen = None;
                    c.vis.metric_parts = Arc::new(metric_parts);
                    c.vis.metric_frozen = None;
                    c.vis.profile_parts = Arc::new(profile_parts);
                    c.vis.profile_frozen = None;
                    c.annotations_written += ann_written;
                    c.annotations_dropped += ann_dropped;
                    c.metric_points_deduplicated += metric_duplicates;
                    c.vis.frozen = None;
                    c.frozen_bytes = 0;
                    c.flushed_lsn = lsn;
                    c.flushes += 1;
                    c.flushing = false;
                    // Expired parts may be waiting for the next pass.
                    c.maintenance_due = true;
                    self.maintenance_cv.notify_all();
                    std::mem::take(&mut c.flush_failures_in_a_row)
                };
                drop(gate);
                if failures_before > 0 {
                    say!("a flush succeeded after {failures_before} failed attempts");
                }
                self.stage_after_commit(Stage::Published);
                if trim {
                    let rotated = self.rotate_and_trim_log();
                    self.stage_after_commit(Stage::Trimmed);
                    return rotated;
                }
                Ok(())
            }
            Err(e) => {
                let mut c = lock(&self.core);
                c.flushing = false;
                c.last_error = Some(e.to_string());
                let failed = !matches!(&e, Error::Unavailable(why) if why == STARTS_OVER);
                if failed {
                    c.flush_failures += 1;
                    c.flush_failures_in_a_row += 1;
                }
                // A fatal failure is not tried again; whoever runs the engine
                // names it when the process stops.
                let tell =
                    failed && c.flush_failures_in_a_row == 1 && !matches!(e, Error::Fatal(_));
                if matches!(e, Error::Fatal(_)) {
                    // The frozen buffer stays visible: the data is in it, and
                    // may or may not be in a part.
                    c.fatal.get_or_insert(e.to_string());
                    self.flusher_cv.notify_all();
                } else {
                    // Older data first, then what arrived while writing.
                    let mut batches: Vec<Arc<RecordBatch>> = frozen.as_ref().clone();
                    batches.extend(c.vis.active.iter().cloned());
                    // The age clock restarts; the flusher's retry delay keeps
                    // a persistent failure from spinning.
                    c.active_oldest.get_or_insert_with(Instant::now);
                    c.vis.active = Arc::new(batches);
                    c.vis.frozen = None;
                    let mut anns: Vec<_> = ann_frozen.as_ref().clone();
                    anns.extend(c.vis.ann_active.iter().cloned());
                    c.vis.ann_active = Arc::new(anns);
                    c.vis.ann_frozen = None;
                    let mut logs: Vec<_> = log_frozen.as_ref().clone();
                    logs.extend(c.vis.log_active.iter().cloned());
                    c.vis.log_active = Arc::new(logs);
                    c.vis.log_frozen = None;
                    let mut points: Vec<_> = metric_frozen.as_ref().clone();
                    points.extend(c.vis.metric_active.iter().cloned());
                    c.vis.metric_active = Arc::new(points);
                    c.vis.metric_frozen = None;
                    let mut samples: Vec<_> = profile_frozen.as_ref().clone();
                    samples.extend(c.vis.profile_active.iter().cloned());
                    c.vis.profile_active = Arc::new(samples);
                    c.vis.profile_frozen = None;
                    c.active_bytes += std::mem::take(&mut c.frozen_bytes);
                }
                drop(c);
                if tell {
                    say!(
                        "a flush failed; the data stays in memory and in the log, and the flush \
                         is tried again: {e}"
                    );
                }
                Err(e)
            }
        }
    }

    /// Calls the stage hook at a point after the manifest commit, where its
    /// result no longer matters: the flush has happened.
    pub(crate) fn stage_after_commit(&self, stage: Stage) {
        let _ = catch_unwind(AssertUnwindSafe(|| run_hook(&self.opts.stage_hook, stage)));
    }

    /// Starts a new log file and then removes the log files that are entirely
    /// inside parts. The trim never removes the newest file, so without the
    /// new file the records of this flush would stay on disk until that file
    /// reached its size limit.
    ///
    /// The data is in parts either way. If the new file cannot be created the
    /// log keeps writing to the current one: the error is recorded and
    /// returned, and the next flush tries again, or the flusher every
    /// [`RETRY_DELAY`] while the buffer is empty: below the floor of free space
    /// nothing fills it, and the old file may be what takes the space. If
    /// syncing the current file fails the log is poisoned: the engine is put in
    /// the fatal state at once and the error is returned. A failed trim is only
    /// recorded, and the next flush tries it again.
    fn rotate_and_trim_log(&self) -> Result<()> {
        let flushed = lock(&self.core).flushed_lsn;
        let wal = self.wal.read().unwrap_or_else(|e| e.into_inner());
        let Some(wal) = wal.as_ref() else {
            return Ok(());
        };
        let mut rotated = Ok(());
        match wal.rotate() {
            Ok(_) => {
                lock(&self.core).rotation_owed = false;
                self.stage_after_commit(Stage::LogRotated);
            }
            Err(e) => {
                let mut c = lock(&self.core);
                c.last_error = Some(format!("rotating the log failed: {e}"));
                if matches!(e, Error::Fatal(_)) {
                    self.set_fatal_locked(&mut c, e.to_string());
                    return Err(e);
                }
                let tell = !std::mem::replace(&mut c.rotation_owed, true);
                c.retry_after = Some(Instant::now() + RETRY_DELAY);
                self.flusher_cv.notify_all();
                drop(c);
                if tell {
                    say!(
                        "a new log file could not be made after a flush; the old one keeps its \
                         disk space until it can, which is tried again: {e}"
                    );
                }
                rotated = Err(e);
            }
        }
        if let Err(e) = wal.truncate_before(flushed + 1) {
            lock(&self.core).last_error = Some(format!("trimming the log failed: {e}"));
        }
        rotated
    }

    /// Reduces the frozen annotations to one record per identity (the
    /// largest `arrival`) and puts each in a window: the one that ends last
    /// (`window_start_ns + window_ns`, as retention computes it, and on equal
    /// ends the larger start) of the window its trace's rows go to in this
    /// flush and the windows of the live span parts that hold the trace.
    /// Retention removes a window when its end has passed, so the window that
    /// ends last is the one it removes last, whatever the widths of the
    /// windows: an annotation is never in a window that expires before the
    /// window of an earlier annotation of its identity, and removing the older
    /// window later cannot bring an overwritten value back. An annotation
    /// whose trace has no such window (retention removed it) is dropped.
    /// Returns the records of each window in identity order, the number
    /// dropped, and the retention epoch of the part list the decision is based
    /// on (see `write_and_commit`). The records are borrowed from the frozen buffer: nothing of it
    /// is copied.
    ///
    /// The windows are looked up for all annotated traces together: the live
    /// span parts are walked once, in descending order of window end, and in
    /// each the ids not yet placed are looked up in its sorted index with one
    /// forward walk. An id is placed at its first holder (the holder that
    /// ends last), or as soon as the window of this flush ends no earlier
    /// than the part being walked.
    fn annotation_windows_of_flush<'a>(
        &self,
        ann_frozen: &'a AnnBuf,
        flush_windows: &HashMap<TraceId, WindowKey>,
    ) -> (BTreeMap<WindowKey, Vec<&'a Annotation>>, u64, u64) {
        let mut records: Vec<&Annotation> = ann_frozen.iter().flat_map(|b| b.iter()).collect();
        records.sort_by(|a, b| a.identity_cmp(b).then(a.arrival.cmp(&b.arrival)));
        let mut reduced: Vec<&Annotation> = Vec::with_capacity(records.len());
        for a in records {
            match reduced.last_mut() {
                Some(last) if last.identity_cmp(a).is_eq() => *last = a,
                _ => reduced.push(a),
            }
        }
        let mut unplaced: Vec<TraceId> = reduced.iter().map(|a| a.trace_id).collect();
        unplaced.sort_unstable();
        unplaced.dedup();
        let mut window_of: HashMap<TraceId, WindowKey> = HashMap::with_capacity(unplaced.len());

        // Read together: the epoch says which retention replacements the list
        // already reflects.
        let (live, epoch) = {
            let c = lock(&self.core);
            (c.vis.parts.clone(), c.retention_epoch)
        };
        let mut by_end: Vec<&Arc<LivePart>> = live.iter().collect();
        by_end.sort_by_key(|p| Reverse(window_order((p.meta.window_start_ns, p.meta.window_ns))));
        for p in by_end {
            if unplaced.is_empty() {
                break;
            }
            let w = (p.meta.window_start_ns, p.meta.window_ns);
            // The flush's window wins over this part and every later one.
            unplaced.retain(|id| match flush_windows.get(id) {
                Some(&f) if window_order(f) >= window_order(w) => {
                    window_of.insert(*id, f);
                    false
                }
                _ => true,
            });
            let entries = p.reader.trace_entries();
            let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
                continue;
            };
            // Only the ids inside the part's range can be in it.
            let lo = unplaced.partition_point(|id| *id < first.trace_id);
            let hi = unplaced.partition_point(|id| *id <= last.trace_id);
            let mut at = 0;
            let mut found: Vec<TraceId> = Vec::new();
            for id in &unplaced[lo..hi] {
                self.window_probes.fetch_add(1, Ordering::Relaxed);
                at = gallop(entries, at, *id);
                if entries.get(at).is_some_and(|e| e.trace_id == *id) {
                    found.push(*id);
                }
            }
            if !found.is_empty() {
                unplaced.retain(|id| found.binary_search(id).is_err());
                for id in found {
                    window_of.insert(id, w);
                }
            }
        }
        // Not in a part ending later than the flush's window, or in none.
        for id in unplaced {
            if let Some(&f) = flush_windows.get(&id) {
                window_of.insert(id, f);
            }
        }
        let mut out: BTreeMap<WindowKey, Vec<&'a Annotation>> = BTreeMap::new();
        let mut dropped = 0;
        for a in reduced {
            match window_of.get(&a.trace_id) {
                Some(&w) => out.entry(w).or_default().push(a),
                None => dropped += 1,
            }
        }
        (out, dropped, epoch)
    }

    fn write_and_commit(
        &self,
        frozen: &[Arc<RecordBatch>],
        ann_frozen: &AnnBuf,
        log_frozen: &LogBuf,
        metric_frozen: &MetricBuf,
        profile_frozen: &ProfileBuf,
        lsn: u64,
    ) -> Result<Written<'_>> {
        run_hook(&self.opts.stage_hook, Stage::FlushFrozen)?;
        let cols = frozen
            .iter()
            .map(|b| SpanColumns::try_new(b))
            .collect::<Result<Vec<_>>>()?;
        let grouped = group_traces(&cols);
        let window_ns = self.opts.window_ns;

        // Traces are ordered by (earliest start, trace id), so those of one
        // window are adjacent.
        let mut windows: Vec<(i64, std::ops::Range<usize>)> = Vec::new();
        for (i, t) in grouped.traces.iter().enumerate() {
            let w = window_start(t.start_ns, window_ns);
            match windows.last_mut() {
                Some((last, range)) if *last == w => range.end = i + 1,
                _ => windows.push((w, i..i + 1)),
            }
        }

        let wanted: HashSet<TraceId> = ann_frozen
            .iter()
            .flat_map(|b| b.iter().map(|a| a.trace_id))
            .collect();
        let flush_windows: HashMap<TraceId, WindowKey> = grouped
            .traces
            .iter()
            .filter(|t| wanted.contains(&t.trace_id))
            .map(|t| (t.trace_id, (window_start(t.start_ns, window_ns), window_ns)))
            .collect();
        let (ann_by_window, ann_dropped, decided_at) =
            self.annotation_windows_of_flush(ann_frozen, &flush_windows);

        let log_cols = log_frozen
            .iter()
            .map(|b| LogColumns::try_new(b))
            .collect::<Result<Vec<_>>>()?;
        let log_refs = sorted_log_rows(&log_cols);
        let log_cuts = log_cuts(&log_refs, window_ns, log_part_rows());

        let metric_cols = metric_frozen
            .iter()
            .map(|b| MetricColumns::try_new(b))
            .collect::<Result<Vec<_>>>()?;
        let (metric_refs, metric_duplicates) = sorted_metric_points(&metric_cols);
        let metric_cuts = metric_cuts(&metric_refs);

        let profile_cols = profile_frozen
            .iter()
            .map(|b| ProfileColumns::try_new(b))
            .collect::<Result<Vec<_>>>()?;
        let profile_refs = sorted_profile_rows(&profile_cols, PROFILE_WINDOW_NS);
        let profile_cuts = profile_cuts_capped(
            &profile_cols,
            &profile_refs,
            PROFILE_WINDOW_NS,
            profile_part_caps(),
        );

        // Ids come from the manifest and are never reused, even by a retry
        // after an error. Span parts take the first ids, then annotation
        // parts, log parts, metric parts and profile parts.
        let mut ids = self.reserve_part_ids(
            (windows.len()
                + ann_by_window.len()
                + log_cuts.len()
                + metric_cuts.len()
                + profile_cuts.len()) as u64,
        )?;
        let mut metas: Vec<PartMeta> = Vec::new();
        let mut readers: Vec<Opened<PartReader>> = Vec::new();
        let mut ann_metas: Vec<PartMeta> = Vec::new();
        let mut ann_readers: Vec<Opened<AnnotationReader>> = Vec::new();
        let mut log_metas: Vec<PartMeta> = Vec::new();
        let mut log_readers: Vec<Opened<LogPartReader>> = Vec::new();
        let mut metric_metas: Vec<PartMeta> = Vec::new();
        let mut metric_readers: Vec<Opened<MetricPartReader>> = Vec::new();
        let mut profile_metas: Vec<PartMeta> = Vec::new();
        let mut profile_readers: Vec<Opened<ProfilePartReader>> = Vec::new();
        let mut ann_written = 0u64;
        let mut gate = None;
        let mut upload_started = false;
        let result: Result<()> = (|| {
            for (w, range) in windows.iter() {
                let id = ids.next().expect("an id was reserved for each window");
                let mut writer =
                    PartWriter::create(&self.parts_dir, id, *w, window_ns, self.writer_options())?;
                let mut builder = SpanBatchBuilder::new(self.opts.batch_limits);
                for t in &grouped.traces[range.clone()] {
                    for e in &grouped.entries[t.from..t.to] {
                        builder.append_from(
                            &cols[e.batch as usize],
                            e.batch as usize,
                            e.row as usize,
                        );
                        if builder.is_full() {
                            writer.write(&builder.finish())?;
                        }
                    }
                }
                if !builder.is_empty() {
                    writer.write(&builder.finish())?;
                }
                let meta = writer.finish()?;
                // Recorded before the open so a failure still cleans it up.
                metas.push(meta);
                readers.push(self.open_new(
                    metas.last().expect("just pushed"),
                    PartReader::open,
                    PartReader::open_from,
                )?);
                run_hook(&self.opts.stage_hook, Stage::PartWritten)?;
            }
            for ((start, ns), records) in &ann_by_window {
                let id = ids.next().expect("an id was reserved for each window");
                let mut writer = AnnotationWriter::create(&self.parts_dir, id, *start, *ns)?;
                for a in records {
                    writer.append(a)?;
                }
                let meta = writer.finish(0)?;
                ann_written += records.len() as u64;
                ann_metas.push(meta);
                let m = ann_metas.last().expect("just pushed");
                ann_readers.push(self.open_new(
                    m,
                    |dir| AnnotationReader::open(dir, m),
                    |f| AnnotationReader::open_from(f, m),
                )?);
                run_hook(&self.opts.stage_hook, Stage::PartWritten)?;
            }
            for (w, range) in &log_cuts {
                let id = ids.next().expect("an id was reserved for each log part");
                let mut writer = LogPartWriter::create(
                    &self.parts_dir,
                    id,
                    *w,
                    window_ns,
                    self.writer_options(),
                )?;
                let mut builder = LogBatchBuilder::new(self.opts.batch_limits);
                for r in &log_refs[range.clone()] {
                    builder.append_from(
                        &log_cols[r.batch as usize],
                        r.batch as usize,
                        r.row as usize,
                    );
                    if builder.is_full() {
                        writer.write(&builder.finish())?;
                    }
                }
                if !builder.is_empty() {
                    writer.write(&builder.finish())?;
                }
                let meta = writer.finish(0)?;
                log_metas.push(meta);
                let m = log_metas.last().expect("just pushed");
                log_readers.push(self.open_new(
                    m,
                    |dir| LogPartReader::open(dir, m),
                    |f| LogPartReader::open_from(f, m),
                )?);
                run_hook(&self.opts.stage_hook, Stage::PartWritten)?;
            }
            for (w, range) in &metric_cuts {
                let id = ids.next().expect("an id was reserved for each metric part");
                let mut writer = MetricPartWriter::create(
                    &self.parts_dir,
                    id,
                    *w,
                    METRIC_WINDOW_NS,
                    self.writer_options(),
                )?;
                write_metric_points(
                    &mut writer,
                    &metric_cols,
                    &metric_refs[range.clone()],
                    self.opts.batch_limits,
                )?;
                metric_metas.push(writer.finish(0)?);
                let m = metric_metas.last().expect("just pushed");
                metric_readers.push(self.open_new(
                    m,
                    |dir| MetricPartReader::open(dir, m),
                    |f| MetricPartReader::open_from(f, m),
                )?);
                run_hook(&self.opts.stage_hook, Stage::PartWritten)?;
            }
            for (w, range) in &profile_cuts {
                let id = ids
                    .next()
                    .expect("an id was reserved for each profile part");
                let mut writer = ProfilePartWriter::create(
                    &self.parts_dir,
                    id,
                    *w,
                    PROFILE_WINDOW_NS,
                    self.writer_options(),
                )?;
                writer.write(&profile_cols, &profile_refs[range.clone()])?;
                profile_metas.push(writer.finish(0)?);
                let m = profile_metas.last().expect("just pushed");
                profile_readers.push(self.open_new(
                    m,
                    |dir| ProfilePartReader::open(dir, m),
                    |f| ProfilePartReader::open_from(f, m),
                )?);
                run_hook(&self.opts.stage_hook, Stage::PartWritten)?;
            }
            run_hook(&self.opts.stage_hook, Stage::AllPartsWritten)?;
            // Bucket mode: every file is in the bucket before the manifest
            // names the parts, and before the publish gate is taken, so a slow
            // upload holds nothing but this flush.
            if let Some(remote) = self.remote() {
                upload_started = true;
                let all: Vec<&PartMeta> = metas
                    .iter()
                    .chain(&ann_metas)
                    .chain(&log_metas)
                    .chain(&metric_metas)
                    .chain(&profile_metas)
                    .collect();
                self.upload_parts(remote.as_ref(), &all)?;
                run_hook(&self.opts.stage_hook, Stage::Uploaded)?;
            }
            // From here to the publish no replacement may commit: its edit and
            // ours must each see the list the other left. Taken only now, so
            // the long work above never holds it.
            gate = Some(lock(&self.publish_gate));
            // The windows of the annotations were decided from the part list
            // read before the parts were written. A retention replacement that
            // removed parts since may have taken the window of a trace (or the
            // last holder of it) away, and nothing here can tell which
            // decisions it changed: the flush gives up and is run again, and
            // the next attempt decides from the list as it is then. A
            // replacement changes the epoch under this gate, so nothing can
            // move it between this check and the commit.
            if !ann_frozen.is_empty() && lock(&self.core).retention_epoch != decided_at {
                return Err(Error::unavailable(STARTS_OVER));
            }
            self.manifest.commit(Edit {
                add: metas
                    .iter()
                    .chain(&ann_metas)
                    .chain(&log_metas)
                    .chain(&metric_metas)
                    .chain(&profile_metas)
                    .cloned()
                    .collect(),
                wal_flushed_lsn: Some(lsn),
                ..Edit::default()
            })?;
            self.stage_after_commit(Stage::Committed);
            Ok(())
        })();
        match result {
            Ok(()) => Ok(Written {
                metas,
                readers,
                ann_metas,
                ann_readers,
                log_metas,
                log_readers,
                metric_metas,
                metric_readers,
                profile_metas,
                profile_readers,
                ann_written,
                ann_dropped,
                metric_duplicates,
                gate: gate.expect("the publish gate is taken before the commit"),
            }),
            Err(e) => {
                // Cleaning up is long work, which the gate does not cover.
                drop(gate.take());
                if !matches!(e, Error::Fatal(_)) {
                    // Nothing was published, so the directories are garbage.
                    // If this fails they are removed at the next start-up.
                    for m in metas
                        .iter()
                        .chain(&ann_metas)
                        .chain(&log_metas)
                        .chain(&metric_metas)
                        .chain(&profile_metas)
                    {
                        let _ =
                            std::fs::remove_dir_all(self.parts_dir.join(part_dir_name(m.part_id)));
                    }
                    if upload_started {
                        let keys: Vec<String> = metas
                            .iter()
                            .chain(&ann_metas)
                            .chain(&log_metas)
                            .chain(&metric_metas)
                            .chain(&profile_metas)
                            .flat_map(crate::bucket::keys_of)
                            .collect();
                        self.delete_uploaded(&keys);
                    }
                }
                Err(e)
            }
        }
    }
}

// A flush cuts a window into several log parts above the segment crate's
// cap on rows (`MAX_LOG_PART_ROWS`), which its writer refuses to pass.
#[cfg(test)]
thread_local! {
    /// Replaces the cap on this thread, so a test need not flush millions of
    /// rows.
    pub(crate) static LOG_PART_ROWS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(MAX_LOG_PART_ROWS as usize) };
}

/// The most rows a log part is written with and merged to.
#[cfg(test)]
pub(crate) fn log_part_rows() -> usize {
    LOG_PART_ROWS.with(|c| c.get())
}

#[cfg(not(test))]
pub(crate) fn log_part_rows() -> usize {
    MAX_LOG_PART_ROWS as usize
}

// A flush cuts a window of profile samples into several parts above the
// segment crate's caps on samples, stacks and frames, which its writer refuses
// to pass; compaction does not plan a merge above them.
#[cfg(test)]
thread_local! {
    /// Replaces the caps on this thread, so a test need not flush millions of
    /// rows.
    pub(crate) static PROFILE_PART_CAPS: std::cell::Cell<(u64, u64, u64)> = const {
        std::cell::Cell::new((
            MAX_PROFILE_PART_SAMPLES,
            MAX_PROFILE_PART_STACKS,
            MAX_PROFILE_PART_FRAMES,
        ))
    };
}

/// The most samples, stacks and frames of a profile part.
#[cfg(test)]
pub(crate) fn profile_part_caps() -> (u64, u64, u64) {
    PROFILE_PART_CAPS.with(|c| c.get())
}

#[cfg(not(test))]
pub(crate) fn profile_part_caps() -> (u64, u64, u64) {
    (
        MAX_PROFILE_PART_SAMPLES,
        MAX_PROFILE_PART_STACKS,
        MAX_PROFILE_PART_FRAMES,
    )
}

/// Where a buffered log row is and what it sorts by: 32 bytes a row, which
/// is all a flush holds besides the buffer itself.
#[derive(Clone, Copy)]
struct LogRef {
    time_ns: i64,
    arrival: u64,
    seq: u32,
    batch: u32,
    row: u32,
}

/// Every row of the log batches in the order of a log part:
/// `(time_ns, arrival, seq)`, which is unique for each row.
fn sorted_log_rows(cols: &[LogColumns<'_>]) -> Vec<LogRef> {
    let mut refs = Vec::with_capacity(cols.iter().map(|c| c.len()).sum());
    for (batch, c) in cols.iter().enumerate() {
        for row in 0..c.len() {
            let r = c.record(row);
            refs.push(LogRef {
                time_ns: r.time_ns,
                arrival: r.arrival,
                seq: r.seq,
                batch: batch as u32,
                row: row as u32,
            });
        }
    }
    refs.sort_unstable_by_key(|r| (r.time_ns, r.arrival, r.seq));
    refs
}

/// Cuts sorted log rows into the parts they are written as: a part has the
/// rows of one window, as `window_start` of each row's own time says, and at
/// most `cap` rows. Each part is its window start and its rows.
fn log_cuts(refs: &[LogRef], window_ns: i64, cap: usize) -> Vec<(i64, Range<usize>)> {
    let mut out = Vec::new();
    let mut from = 0;
    while from < refs.len() {
        let w = window_start(refs[from].time_ns, window_ns);
        let mut to = from + 1;
        while to < refs.len() && to - from < cap && window_start(refs[to].time_ns, window_ns) == w {
            to += 1;
        }
        out.push((w, from..to));
        from = to;
    }
    out
}

/// Where a buffered metric point is and what it sorts by: 48 bytes a point,
/// which is all a flush holds besides the buffer itself. `stream` is the rank
/// of the point's stream in stream order (name, kind, temporality, monotonic,
/// unit) among the streams of the flush.
#[derive(Clone, Copy)]
struct MetricRef {
    window: i64,
    stream: u32,
    series: [u8; 16],
    time_ns: i64,
    batch: u32,
    row: u32,
}

/// Every point of the metric batches in the order of metric parts: window,
/// stream, series id, time. Of the points with the same window, stream,
/// series and time (a window follows from the time) the first in arrival
/// order is kept. Returns the points and how many were left out.
fn sorted_metric_points(cols: &[MetricColumns<'_>]) -> (Vec<MetricRef>, u64) {
    type Identity<'a> = (&'a str, u8, u8, bool, &'a str);
    let mut streams: HashMap<Identity<'_>, u32> = HashMap::new();
    let mut refs = Vec::with_capacity(cols.iter().map(|c| c.len()).sum());
    for (batch, c) in cols.iter().enumerate() {
        for row in 0..c.len() {
            let r = c.record(row);
            let next = streams.len() as u32;
            let identity = (r.name, r.kind, r.temporality, r.monotonic, r.unit);
            refs.push(MetricRef {
                window: window_start(r.time_ns, METRIC_WINDOW_NS),
                stream: *streams.entry(identity).or_insert(next),
                series: r.series_id,
                time_ns: r.time_ns,
                batch: batch as u32,
                row: row as u32,
            });
        }
    }
    // The streams were numbered as they came; renumber them in stream order.
    let mut order: Vec<(Identity<'_>, u32)> = streams.into_iter().collect();
    order.sort_unstable();
    let mut rank = vec![0u32; order.len()];
    for (i, (_, first_seen)) in order.iter().enumerate() {
        rank[*first_seen as usize] = i as u32;
    }
    for r in &mut refs {
        r.stream = rank[r.stream as usize];
    }
    refs.sort_unstable_by_key(|r| (r.window, r.stream, r.series, r.time_ns, r.batch, r.row));
    let before = refs.len();
    refs.dedup_by_key(|r| (r.window, r.stream, r.series, r.time_ns));
    let dropped = (before - refs.len()) as u64;
    (refs, dropped)
}

/// Cuts sorted metric points into the parts they are written as: one part
/// per window.
fn metric_cuts(refs: &[MetricRef]) -> Vec<(i64, Range<usize>)> {
    let mut out: Vec<(i64, Range<usize>)> = Vec::new();
    for (i, r) in refs.iter().enumerate() {
        match out.last_mut() {
            Some((w, range)) if *w == r.window => range.end = i + 1,
            _ => out.push((r.window, i..i + 1)),
        }
    }
    out
}

/// Writes the sorted points of one window: a series row at the first point
/// of each series, which gives its description, metadata, origin and
/// attributes, and its points in batches of at most `limits`.
fn write_metric_points(
    writer: &mut MetricPartWriter,
    cols: &[MetricColumns<'_>],
    refs: &[MetricRef],
    limits: nwdb_core::BatchLimits,
) -> Result<()> {
    // Where each run of one series starts in the batch being built, and the
    // point that starts the series if the run is its first.
    let mut runs: Vec<(usize, Option<MetricRef>)> = Vec::new();
    let mut builder = MetricBatchBuilder::new(limits);
    let mut emit = |builder: &mut MetricBatchBuilder,
                    runs: &mut Vec<(usize, Option<MetricRef>)>|
     -> Result<()> {
        let batch = builder.finish();
        let first_point_column = metric_schema().fields().len() - points_schema().fields().len();
        let points =
            batch.project(&(first_point_column..batch.num_columns()).collect::<Vec<_>>())?;
        for (i, &(at, first)) in runs.iter().enumerate() {
            if let Some(r) = first {
                let c = &cols[r.batch as usize];
                let p = c.record(r.row as usize);
                writer.series(&SeriesRow {
                    name: p.name,
                    kind: p.kind,
                    temporality: p.temporality,
                    monotonic: p.monotonic,
                    unit: p.unit,
                    series_id: p.series_id,
                    description: p.description,
                    metadata: p.metadata,
                    origin: c.origin(r.row as usize),
                    attrs: p.attrs,
                })?;
            }
            let end = runs.get(i + 1).map_or(points.num_rows(), |r| r.0);
            writer.points(&points.slice(at, end - at))?;
        }
        runs.clear();
        Ok(())
    };
    for (i, r) in refs.iter().enumerate() {
        let new_series = i == 0 || (refs[i - 1].stream, refs[i - 1].series) != (r.stream, r.series);
        if new_series {
            runs.push((builder.rows(), Some(*r)));
        } else if builder.is_empty() {
            runs.push((0, None));
        }
        builder.append_from(&cols[r.batch as usize], r.batch as usize, r.row as usize);
        if builder.is_full() {
            emit(&mut builder, &mut runs)?;
        }
    }
    if !builder.is_empty() {
        emit(&mut builder, &mut runs)?;
    }
    Ok(())
}

/// The text of a panic payload, for the error message.
pub(crate) fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string())
}
