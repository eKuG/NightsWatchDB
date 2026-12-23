//! When to merge parts: the options and the policy, a pure function with no
//! access to the engine, so that it is tested on its own.
//!
//! Every flush writes one small part per window, so a window that keeps
//! receiving data ends up as many small parts, and a window that has stopped
//! receiving it should end up as one. Two rules do that.
//!
//! - **Tiered.** Parts of similar size are merged together once there are
//!   enough of them. A byte is then rewritten once per tier it climbs, about
//!   `log(window size / flush size)` times, instead of once per later flush.
//! - **Final.** A window with several parts of which none is new is merged
//!   into one part. "New" is about when the part became live in this process,
//!   never about the event time of the data, which may be loaded long after it
//!   happened.
//!
//! Span, annotation, log, metric and profile parts are never merged
//! together: the policy groups parts by kind and window, and what it says about
//! a window it says about one kind of it.
//!
//! Metric parts are walked newest first instead of smallest first, so a merge
//! of them always takes the newest parts of its window (see [`policy_order`]).
//!
//! A merge never crosses a window or a kind, never takes more than `max_parts` inputs
//! or a fixed number of input bytes, and never takes inputs whose pieces of
//! text or (log parts) rows add up to more than a part can hold. At most one merge is chosen at a
//! time.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::time::Duration;

use nwdb_core::{Error, PartKind, Result};

use crate::flush::profile_part_caps;

/// Settings of compaction, [`EngineOptions::compaction`](crate::EngineOptions).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionOptions {
    /// Merge parts at all. Default true.
    pub enabled: bool,
    /// The fewest parts of similar size that are merged by the tiered rule;
    /// at least 2. Default 4.
    pub min_parts: usize,
    /// "Similar" for the tiered rule: the largest part of a run is at most
    /// this many times the smallest; at least 1. Default 4.
    pub size_ratio: u64,
    /// The most parts one merge takes; at least `min_parts`. Default 32.
    pub max_parts: usize,
    /// A window with at least two parts, none of which became live less than
    /// this long ago, is merged into one part. Default 60 seconds.
    pub quiet: Duration,
    /// The most bytes of inputs one merge takes; positive. Default 4 GiB.
    pub max_input_bytes: u64,
    /// After a merge of a window fails, that window is left alone for this
    /// long, and for twice as long after the next failure, and so on up to 64
    /// times this. Other windows are not held back. Default 30
    /// seconds; zero tries again at every pass.
    pub retry_backoff: Duration,
    /// Let the maintenance thread merge. When false the thread only does
    /// retention and merges happen only in [`Engine::run_maintenance`], so a
    /// test decides when. Default true; leave it alone outside tests.
    ///
    /// [`Engine::run_maintenance`]: crate::Engine::run_maintenance
    pub background: bool,
}

impl Default for CompactionOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            min_parts: 4,
            size_ratio: 4,
            max_parts: 32,
            quiet: Duration::from_secs(60),
            max_input_bytes: 4 << 30,
            retry_backoff: Duration::from_secs(30),
            background: true,
        }
    }
}

impl CompactionOptions {
    /// Refuses settings that make no sense. Called by `Engine::open`.
    pub fn validate(&self) -> Result<()> {
        if self.min_parts < 2 {
            return Err(Error::invalid_argument(
                "compaction.min_parts must be at least 2",
            ));
        }
        if self.size_ratio < 1 {
            return Err(Error::invalid_argument(
                "compaction.size_ratio must be at least 1",
            ));
        }
        if self.max_parts < self.min_parts {
            return Err(Error::invalid_argument(
                "compaction.max_parts must be at least min_parts",
            ));
        }
        if self.max_parts > usize::from(u16::MAX) {
            return Err(Error::invalid_argument(
                "compaction.max_parts must be at most 65535",
            ));
        }
        if self.max_input_bytes == 0 {
            return Err(Error::invalid_argument(
                "compaction.max_input_bytes must be positive",
            ));
        }
        Ok(())
    }
}

/// What the policy knows about one live part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PartInfo {
    /// The part's id.
    pub id: u64,
    /// What the part holds.
    pub kind: PartKind,
    /// Start of the part's window, Unix nanoseconds.
    pub window_start_ns: i64,
    /// Width of the part's window, nanoseconds.
    pub window_ns: i64,
    /// Bytes on disk.
    pub size_bytes: u64,
    /// Pieces of text the part holds (`meta.payload.pieces`); zero for an
    /// annotation part, which has none.
    pub pieces: u64,
    /// Rows the part holds, for a log or a profile part (samples), which have
    /// a cap on rows; zero for the other kinds, metric parts included.
    pub rows: u64,
    /// Distinct stacks a profile part holds; zero for the other kinds.
    pub stacks: u64,
    /// Distinct frames a profile part holds; zero for the other kinds.
    pub frames: u64,
    /// Compaction level: 0 for a flush, one more than the highest input for
    /// a merge.
    pub level: u8,
    /// How long ago the part became live in this process.
    pub live_for: Duration,
}

/// Which rule chose a merge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rule {
    /// Several parts of similar size.
    Tiered,
    /// A window that has stopped receiving parts.
    Final,
}

/// One merge to do: parts of one window, in the order of [`policy_order`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MergePlan {
    /// The kind of the parts.
    pub kind: PartKind,
    /// Start of the window, Unix nanoseconds.
    pub window_start_ns: i64,
    /// Width of the window, nanoseconds.
    pub window_ns: i64,
    /// The rule that chose it.
    pub rule: Rule,
    /// Ids of the parts to merge, in the order of [`policy_order`].
    pub parts: Vec<u64>,
}

/// The identity of what a merge works on: a window (start, width) and the
/// kind of part in it. The span parts, the annotation parts, the log parts,
/// the metric parts and the profile parts of one window are five of these.
pub(crate) type MergeKey = (i64, i64, PartKind);

/// Chooses the merge to do now, or none. `skip` names the (window, kind)
/// pairs that must not be chosen (backing off or damaged). Among the ones that
/// qualify the one with the most parts goes first, the oldest window on a tie
/// (spans, annotations, logs, metrics and profiles within one window).
///
/// `max_rows` is the most rows one log part holds (a part is searched with a
/// limit on the rows of a leaf, so a larger one could not be): inputs whose
/// rows add up to more are not chosen, by the rule that follows for pieces.
///
/// `max_pieces` is the most pieces of text one part is written with. A part
/// holds no more; text past it is stored inline and cannot be searched, so a
/// merge whose inputs have more pieces than that between them would change
/// what a search finds. Such inputs are not chosen: the largest are left out
/// until the rest fit (see `window_plan` for which), and a window where no two
/// parts fit stays as it is.
///
/// What it does with one huge part and many tiny ones: the tiny ones are
/// merged among themselves (the tiered rule only joins parts within
/// `size_ratio` of each other, so the huge one is not in a run with them) and
/// climb tiers until `min_parts - 1` of them are within `size_ratio` of the
/// huge one, so the huge part is rewritten once for at least about
/// `(min_parts - 1) / size_ratio` of its own size in new data. Once the window
/// has been quiet, the final rule rewrites everything once, huge part
/// included; a window that is a single part is never chosen, so repeated
/// passes cost nothing.
pub(crate) fn choose_merge(
    opts: &CompactionOptions,
    parts: &[PartInfo],
    max_pieces: u64,
    max_rows: u64,
    skip: &dyn Fn(MergeKey) -> bool,
) -> Option<MergePlan> {
    if !opts.enabled {
        return None;
    }
    let mut windows: BTreeMap<MergeKey, Vec<&PartInfo>> = BTreeMap::new();
    for p in parts {
        windows
            .entry((p.window_start_ns, p.window_ns, p.kind))
            .or_default()
            .push(p);
    }
    let mut best: Option<MergePlan> = None;
    let mut best_count = 0;
    for ((start, width, kind), mut ps) in windows {
        if ps.len() < 2 || skip((start, width, kind)) {
            continue;
        }
        policy_order(&mut ps);
        let quiet = ps.iter().all(|p| p.live_for >= opts.quiet);
        let Some((rule, chosen)) = window_plan(opts, &ps, quiet, max_pieces, max_rows) else {
            continue;
        };
        if best.is_none() || ps.len() > best_count {
            best_count = ps.len();
            best = Some(MergePlan {
                kind,
                window_start_ns: start,
                window_ns: width,
                rule,
                parts: chosen.iter().map(|p| p.id).collect(),
            });
        }
    }
    best
}

/// The order the rules walk the parts of one window in: smallest first, the id
/// making it total. Metric parts go newest first (by id) instead. A read keeps
/// the first copy of a metric point in part id order, and a metric point
/// carries nothing else to order copies by (span and log rows carry their
/// arrival), so a merge of metric parts must take the newest parts of its
/// window: its output gets a higher id than every live part, which is then the
/// place its inputs had. The rules keep that: the tiered run must start at the
/// newest part, the final rule and the byte cap keep the newest, and there is
/// no pair to fall back to.
fn policy_order(ps: &mut [&PartInfo]) {
    if ps.first().is_some_and(|p| p.kind == PartKind::Metrics) {
        ps.sort_by_key(|p| Reverse(p.id));
    } else {
        ps.sort_by_key(|p| (p.size_bytes, p.id));
    }
}

/// The merge the policy would make in one window, parts in [`policy_order`]:
/// the final rule if `quiet` (the window has stopped receiving parts), else the
/// tiered rule; then the limits are applied. Each limit that is passed removes
/// the part that holds most of what it limits: the row cap the one with the
/// most rows, the piece ceiling the one with the most pieces, the byte cap the
/// largest (the last of the run). The first limit passed, in that order, is
/// the one acted on, and ties go to the later (larger by size) part. That
/// finds the big merges, but with two limits in play it can end with fewer than
/// two parts although a pair of the candidates is legal: then the pair of
/// fewest bytes (the one of the earlier parts on a tie) is the merge. `None`
/// only if no pair of the candidates fits every limit, which is when the
/// window cannot be merged. For metric parts the last of the run is the oldest
/// and there is no such pair: `None` when the newest two do not fit.
fn window_plan<'a>(
    opts: &CompactionOptions,
    sorted: &[&'a PartInfo],
    quiet: bool,
    max_pieces: u64,
    max_rows: u64,
) -> Option<(Rule, Vec<&'a PartInfo>)> {
    let metrics = sorted.first().is_some_and(|p| p.kind == PartKind::Metrics);
    let (rule, mut chosen) = if quiet {
        // The smallest (the newest, for metric parts), as many as one merge
        // takes; the window becomes one part over as many merges as that
        // needs. A metric step takes the output of the step before again, so
        // a window of n metric parts is rewritten about n / max_parts times:
        // fine for what a window collects between passes; smallest-first steps
        // would need an order key stored with each part.
        let mut all = sorted.to_vec();
        all.truncate(opts.max_parts);
        (Rule::Final, all)
    } else {
        (Rule::Tiered, tiered_run(opts, sorted, metrics)?)
    };
    // Profile parts have their own caps, on samples (their rows), stacks and
    // frames. The sums overstate what the merged part holds, which shares
    // stacks and frames, so they only stop absurd merges.
    let profiles = sorted.first().is_some_and(|p| p.kind == PartKind::Profiles);
    let (max_rows, max_stacks, max_frames) = if profiles {
        profile_part_caps()
    } else {
        (max_rows, u64::MAX, u64::MAX)
    };
    let candidates = chosen.clone();
    while chosen.len() >= 2 {
        let sum = |f: fn(&PartInfo) -> u64| chosen.iter().map(|p| f(p)).sum::<u64>();
        let most = |f: fn(&PartInfo) -> u64| {
            (0..chosen.len())
                .max_by_key(|&i| (f(chosen[i]), i))
                .expect("two or more parts")
        };
        let out = if sum(|p| p.rows) > max_rows {
            most(|p| p.rows)
        } else if sum(|p| p.stacks) > max_stacks {
            most(|p| p.stacks)
        } else if sum(|p| p.frames) > max_frames {
            most(|p| p.frames)
        } else if sum(|p| p.pieces) > max_pieces {
            most(|p| p.pieces)
        } else if sum(|p| p.size_bytes) > opts.max_input_bytes {
            chosen.len() - 1
        } else {
            return Some((rule, chosen));
        };
        chosen.remove(out);
    }
    // Metric parts have no rows or pieces here, so only the byte cap cut the
    // run, from its oldest end: the newest two did not fit, and any other pair
    // would leave a newer part out.
    if metrics {
        return None;
    }
    let caps = (max_rows, max_stacks, max_frames);
    legal_pair(opts, &candidates, max_pieces, caps).map(|pair| (rule, pair))
}

/// The two of `candidates` (smallest first, at most `max_parts` of them) that
/// fit every limit together and have the fewest bytes between them, the
/// earlier pair in the order on a tie.
fn legal_pair<'a>(
    opts: &CompactionOptions,
    candidates: &[&'a PartInfo],
    max_pieces: u64,
    (max_rows, max_stacks, max_frames): (u64, u64, u64),
) -> Option<Vec<&'a PartInfo>> {
    let mut best: Option<(u64, usize, usize)> = None;
    for (i, a) in candidates.iter().enumerate() {
        for (j, b) in candidates.iter().enumerate().skip(i + 1) {
            let bytes = a.size_bytes.saturating_add(b.size_bytes);
            let fits = a.rows.saturating_add(b.rows) <= max_rows
                && a.stacks.saturating_add(b.stacks) <= max_stacks
                && a.frames.saturating_add(b.frames) <= max_frames
                && a.pieces.saturating_add(b.pieces) <= max_pieces
                && bytes <= opts.max_input_bytes;
            if fits && best.is_none_or(|(least, ..)| bytes < least) {
                best = Some((bytes, i, j));
            }
        }
    }
    best.map(|(_, i, j)| vec![candidates[i], candidates[j]])
}

/// Whether a window of parts, in any order, has a merge the policy would
/// choose for it if it had been quiet for long enough and were not backing
/// off. It asks the policy itself, so the two agree on what is mergeable. A
/// window that is damaged or backing off is still counted, since the mark is
/// not the policy's to know: it is not merged until the mark is lifted.
pub(crate) fn can_merge_more(
    opts: &CompactionOptions,
    parts: &[PartInfo],
    max_pieces: u64,
    max_rows: u64,
) -> bool {
    let mut sorted: Vec<&PartInfo> = parts.iter().collect();
    policy_order(&mut sorted);
    sorted.len() > 1 && window_plan(opts, &sorted, true, max_pieces, max_rows).is_some()
}

/// The first (smallest) run of at least `min_parts` parts, in size order, whose
/// largest is at most `size_ratio` times its smallest, cut to `max_parts`. With
/// `newest_only` (metric parts, newest first) only the run that starts at the
/// newest part, of parts at most `size_ratio` times its size.
fn tiered_run<'a>(
    opts: &CompactionOptions,
    sorted: &[&'a PartInfo],
    newest_only: bool,
) -> Option<Vec<&'a PartInfo>> {
    let starts = if newest_only { 1 } else { sorted.len() };
    for (i, first) in sorted.iter().enumerate().take(starts) {
        // A size of zero must not make every other size "too big".
        let limit = first.size_bytes.max(1).saturating_mul(opts.size_ratio);
        let end = i + sorted[i..]
            .iter()
            .take_while(|p| p.size_bytes <= limit)
            .count();
        if end - i >= opts.min_parts {
            let end = end.min(i + opts.max_parts);
            return Some(sorted[i..end].to_vec());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const W: i64 = 1_000;

    fn p(id: u64, window: i64, size: u64, live_secs: u64) -> PartInfo {
        PartInfo {
            id,
            kind: PartKind::Spans,
            window_start_ns: window * W,
            window_ns: W,
            size_bytes: size,
            pieces: 0,
            rows: 0,
            stacks: 0,
            frames: 0,
            level: 0,
            live_for: Duration::from_secs(live_secs),
        }
    }

    /// [`choose_merge`] with no cap on rows.
    fn choose(
        o: &CompactionOptions,
        parts: &[PartInfo],
        max_pieces: u64,
        skip: &dyn Fn(MergeKey) -> bool,
    ) -> Option<MergePlan> {
        choose_merge(o, parts, max_pieces, u64::MAX, skip)
    }

    type Picked = Option<(Rule, i64, Vec<u64>)>;

    fn pick(opts: &CompactionOptions, parts: &[PartInfo]) -> Picked {
        choose(opts, parts, u64::MAX, &|_| false).map(|m| (m.rule, m.window_start_ns / W, m.parts))
    }

    #[test]
    fn tables_of_cases() {
        let o = CompactionOptions::default();
        // (name, parts, expected)
        let cases: Vec<(&str, Vec<PartInfo>, Picked)> = vec![
            ("no parts", vec![], None),
            ("one part, quiet", vec![p(1, 0, 10, 999)], None),
            (
                "three equal parts, not quiet: below the threshold",
                vec![p(1, 0, 10, 1), p(2, 0, 10, 1), p(3, 0, 10, 1)],
                None,
            ),
            (
                "exactly min_parts equal parts",
                (1..=4).map(|i| p(i, 0, 10, 1)).collect(),
                Some((Rule::Tiered, 0, vec![1, 2, 3, 4])),
            ),
            (
                "largest exactly ratio times the smallest is inside",
                vec![
                    p(1, 0, 10, 1),
                    p(2, 0, 20, 1),
                    p(3, 0, 30, 1),
                    p(4, 0, 40, 1),
                ],
                Some((Rule::Tiered, 0, vec![1, 2, 3, 4])),
            ),
            (
                "largest one byte over the ratio is outside",
                vec![
                    p(1, 0, 10, 1),
                    p(2, 0, 20, 1),
                    p(3, 0, 30, 1),
                    p(4, 0, 41, 1),
                ],
                None,
            ),
            (
                "a run that starts above the smallest part",
                vec![
                    p(1, 0, 1, 1),
                    p(2, 0, 100, 1),
                    p(3, 0, 110, 1),
                    p(4, 0, 120, 1),
                    p(5, 0, 130, 1),
                ],
                Some((Rule::Tiered, 0, vec![2, 3, 4, 5])),
            ),
            (
                "the smallest run wins when two exist",
                vec![
                    p(1, 0, 10, 1),
                    p(2, 0, 11, 1),
                    p(3, 0, 12, 1),
                    p(4, 0, 13, 1),
                    p(5, 0, 1000, 1),
                    p(6, 0, 1001, 1),
                    p(7, 0, 1002, 1),
                    p(8, 0, 1003, 1),
                ],
                Some((Rule::Tiered, 0, vec![1, 2, 3, 4])),
            ),
            (
                "quiet window with two parts: final, however different the sizes",
                vec![p(1, 0, 1, 60), p(2, 0, 1_000_000, 61)],
                Some((Rule::Final, 0, vec![1, 2])),
            ),
            (
                "one part live for 59 seconds keeps the window from the final rule",
                vec![p(1, 0, 1, 60), p(2, 0, 1_000_000, 59)],
                None,
            ),
            (
                "final wins over tiered when the window is quiet",
                (1..=6).map(|i| p(i, 0, 10, 60)).collect(),
                Some((Rule::Final, 0, vec![1, 2, 3, 4, 5, 6])),
            ),
            (
                "a part in another window does not count towards the threshold",
                vec![
                    p(1, 0, 10, 1),
                    p(2, 0, 10, 1),
                    p(3, 0, 10, 1),
                    p(4, 1, 10, 1),
                ],
                None,
            ),
        ];
        for (name, parts, want) in cases {
            assert_eq!(pick(&o, &parts), want, "{name}");
        }
    }

    #[test]
    fn at_most_max_parts_the_smallest_first() {
        let o = CompactionOptions {
            max_parts: 5,
            ..CompactionOptions::default()
        };
        let parts: Vec<_> = (1..=9).map(|i| p(i, 0, 10 + i, 1)).collect();
        assert_eq!(
            pick(&o, &parts),
            Some((Rule::Tiered, 0, vec![1, 2, 3, 4, 5]))
        );
        // The final rule is limited by it too, and takes the smallest.
        let parts: Vec<_> = (1..=9).map(|i| p(i, 0, 10 + i, 99)).collect();
        let m = choose(
            &CompactionOptions {
                max_parts: 5,
                ..CompactionOptions::default()
            },
            &parts,
            u64::MAX,
            &|_| false,
        )
        .unwrap();
        assert_eq!((m.rule, m.parts), (Rule::Final, vec![1, 2, 3, 4, 5]));
    }

    #[test]
    fn the_final_rule_takes_max_parts_at_a_time_until_one_part_is_left() {
        let o = CompactionOptions {
            max_parts: 4,
            ..CompactionOptions::default()
        };
        // 11 quiet parts; larger ids are larger parts. Every merge has at
        // most 4 inputs, the smallest first, and the window ends as one part.
        let mut parts: Vec<PartInfo> = (1..=11).map(|i| p(i, 0, 10 * i, 99)).collect();
        let first = choose(&o, &parts, u64::MAX, &|_| false).unwrap();
        assert_eq!((first.rule, first.parts), (Rule::Final, vec![1, 2, 3, 4]));
        let mut merges = 0;
        while let Some(m) = choose(&o, &parts, u64::MAX, &|_| false) {
            assert!(m.parts.len() <= 4 && m.parts.len() >= 2, "{m:?}");
            let size = parts
                .iter()
                .filter(|x| m.parts.contains(&x.id))
                .map(|x| x.size_bytes)
                .sum();
            let id = parts.iter().map(|x| x.id).max().unwrap() + 1;
            parts.retain(|x| !m.parts.contains(&x.id));
            parts.push(p(id, 0, size, 99));
            merges += 1;
            assert!(merges < 20, "does not end");
        }
        assert_eq!(parts.len(), 1);
        assert!(merges >= 3);
    }

    #[test]
    fn a_merge_never_takes_inputs_with_more_pieces_than_the_ceiling() {
        let o = CompactionOptions::default();
        let with = |id, size, pieces, live| PartInfo {
            pieces,
            ..p(id, 0, size, live)
        };
        // Final rule: the largest part is left out until the rest fit.
        let parts = [
            with(1, 10, 40, 99),
            with(2, 20, 40, 99),
            with(3, 30, 40, 99),
        ];
        let m = choose(&o, &parts, 100, &|_| false).unwrap();
        assert_eq!(m.parts, vec![1, 2]);
        // Exactly at the ceiling fits.
        let m = choose(&o, &parts, 80, &|_| false).unwrap();
        assert_eq!(m.parts, vec![1, 2]);
        // One piece less and no two parts fit: the window is left alone.
        assert_eq!(choose(&o, &parts, 79, &|_| false), None);
        // Tiered rule: the same.
        let parts: Vec<_> = (1..=4).map(|i| with(i, 10, 30, 1)).collect();
        let m = choose(&o, &parts, 100, &|_| false).unwrap();
        assert_eq!((m.rule, m.parts), (Rule::Tiered, vec![1, 2, 3]));
        assert_eq!(choose(&o, &parts, 59, &|_| false), None);
        // A window that cannot merge does not hold back another one.
        let mut parts = vec![with(1, 10, 60, 99), with(2, 20, 60, 99)];
        parts.extend([p(3, 1, 5, 99), p(4, 1, 5, 99)]);
        let m = choose(&o, &parts, 100, &|_| false).unwrap();
        assert_eq!((m.window_start_ns, m.parts), (W, vec![3, 4]));
    }

    #[test]
    fn the_byte_cap_drops_the_largest() {
        let o = CompactionOptions {
            max_input_bytes: 100,
            ..CompactionOptions::default()
        };
        // Exactly at the cap fits.
        let parts = vec![p(1, 0, 40, 99), p(2, 0, 60, 99)];
        assert_eq!(pick(&o, &parts), Some((Rule::Final, 0, vec![1, 2])));
        // One byte over: the largest goes, one is left, so the window is skipped.
        let parts = vec![p(1, 0, 40, 99), p(2, 0, 61, 99)];
        assert_eq!(pick(&o, &parts), None);
        // Three parts: the largest is dropped and two remain.
        let parts = vec![p(1, 0, 30, 99), p(2, 0, 40, 99), p(3, 0, 70, 99)];
        let m = choose(&o, &parts, u64::MAX, &|_| false).unwrap();
        let bytes: u64 = parts
            .iter()
            .filter(|p| m.parts.contains(&p.id))
            .map(|p| p.size_bytes)
            .sum();
        assert_eq!((m.parts, bytes), (vec![1, 2], 70));
        // A tiered run over the cap is cut the same way.
        let parts: Vec<_> = (1..=4).map(|i| p(i, 0, 30, 1)).collect();
        let m = choose(&o, &parts, u64::MAX, &|_| false).unwrap();
        assert_eq!((m.rule, m.parts), (Rule::Tiered, vec![1, 2, 3]));
        // A window skipped for its cap does not hold back another window.
        let mut parts = vec![p(1, 0, 40, 99), p(2, 0, 61, 99)];
        parts.extend([p(3, 1, 5, 99), p(4, 1, 5, 99)]);
        assert_eq!(pick(&o, &parts), Some((Rule::Final, 1, vec![3, 4])));
    }

    #[test]
    fn the_window_with_the_most_parts_goes_first_and_skipped_ones_are_left() {
        let o = CompactionOptions::default();
        let mut parts = Vec::new();
        parts.extend((1..=2).map(|i| p(i, 0, 10, 99)));
        parts.extend((3..=7).map(|i| p(i, 1, 10, 99)));
        parts.extend((8..=10).map(|i| p(i, 2, 10, 99)));
        assert_eq!(pick(&o, &parts).unwrap().1, 1);
        let m = choose(&o, &parts, u64::MAX, &|k| k.0 == W).unwrap();
        assert_eq!(m.window_start_ns, 2 * W);
        // A tie goes to the older window.
        let parts: Vec<_> = [(1, 5), (2, 5), (3, 2), (4, 2)]
            .into_iter()
            .map(|(i, w)| p(i, w, 10, 99))
            .collect();
        assert_eq!(pick(&o, &parts).unwrap().1, 2);
        // A window that does not qualify does not take the turn.
        let mut parts: Vec<_> = (1..=6).map(|i| p(i, 0, 10u64.pow(i as u32), 1)).collect();
        parts.extend([p(7, 1, 10, 99), p(8, 1, 10, 99)]);
        assert_eq!(pick(&o, &parts).unwrap().1, 1);
        assert!(
            choose(
                &CompactionOptions {
                    enabled: false,
                    ..o
                },
                &parts,
                u64::MAX,
                &|_| false
            )
            .is_none()
        );
    }

    fn ann(id: u64, window: i64, size: u64, live_secs: u64) -> PartInfo {
        PartInfo {
            kind: PartKind::Annotations,
            ..p(id, window, size, live_secs)
        }
    }

    #[test]
    fn kinds_are_never_in_one_plan() {
        let o = CompactionOptions::default();
        // Two span parts and two annotation parts of one window: each kind
        // alone is below the tiered threshold, and together they would not be.
        let parts = vec![
            p(1, 0, 10, 1),
            p(2, 0, 10, 1),
            ann(3, 0, 10, 1),
            ann(4, 0, 10, 1),
        ];
        assert_eq!(pick(&o, &parts), None);
        // Quiet: one plan per kind, never both.
        let parts = vec![p(1, 0, 10, 99), ann(2, 0, 10, 99), ann(3, 0, 10, 99)];
        let m = choose(&o, &parts, u64::MAX, &|_| false).unwrap();
        assert_eq!((m.kind, m.parts), (PartKind::Annotations, vec![2, 3]));
        // A kind alone with enough parts is chosen, with its kind.
        let parts: Vec<_> = (1..=4).map(|i| ann(i, 0, 10, 1)).collect();
        let m = choose(&o, &parts, u64::MAX, &|_| false).unwrap();
        assert_eq!((m.rule, m.kind), (Rule::Tiered, PartKind::Annotations));
        // The piece ceiling holds span parts back (3 + 3 pieces above a
        // ceiling of 4) and does not concern annotation parts, which carry no
        // pieces: the same window, the same sizes, the same ceiling.
        let spans = |i| PartInfo {
            pieces: 3,
            ..p(i, 0, 10, 99)
        };
        assert!(choose(&o, &[spans(1), spans(2)], 4, &|_| false).is_none());
        assert!(choose(&o, &[ann(1, 0, 10, 99), ann(2, 0, 10, 99)], 4, &|_| false).is_some());
    }

    #[test]
    fn the_window_with_the_most_parts_goes_first_across_kinds() {
        let o = CompactionOptions::default();
        let mut parts: Vec<_> = (1..=2).map(|i| p(i, 0, 10, 99)).collect();
        parts.extend((3..=6).map(|i| ann(i, 1, 10, 99)));
        parts.extend((7..=9).map(|i| p(i, 2, 10, 99)));
        let m = choose(&o, &parts, u64::MAX, &|_| false).unwrap();
        assert_eq!((m.kind, m.window_start_ns), (PartKind::Annotations, W));
        // Skip the annotation window: the three span parts of window 2 follow.
        let m = choose(&o, &parts, u64::MAX, &|k| k.2 == PartKind::Annotations).unwrap();
        assert_eq!((m.kind, m.window_start_ns), (PartKind::Spans, 2 * W));
        // A tie goes to the older window, whatever the kind.
        let parts = vec![
            ann(1, 5, 10, 99),
            ann(2, 5, 10, 99),
            p(3, 2, 10, 99),
            p(4, 2, 10, 99),
        ];
        let m = choose(&o, &parts, u64::MAX, &|_| false).unwrap();
        assert_eq!(m.window_start_ns, 2 * W);
        let parts = vec![
            ann(1, 5, 10, 99),
            ann(2, 5, 10, 99),
            p(3, 7, 10, 99),
            p(4, 7, 10, 99),
        ];
        let m = choose(&o, &parts, u64::MAX, &|_| false).unwrap();
        assert_eq!((m.kind, m.window_start_ns), (PartKind::Annotations, 5 * W));
    }

    #[test]
    fn a_skipped_kind_of_a_window_does_not_hold_back_the_other_kind() {
        let o = CompactionOptions::default();
        let parts = vec![
            ann(1, 0, 10, 99),
            ann(2, 0, 10, 99),
            p(3, 0, 10, 99),
            p(4, 0, 10, 99),
        ];
        // The annotation parts of the window are failing or damaged.
        let skip = |k: MergeKey| k == (0, W, PartKind::Annotations);
        let m = choose(&o, &parts, u64::MAX, &skip).unwrap();
        assert_eq!((m.kind, m.parts), (PartKind::Spans, vec![3, 4]));
        // And the other way round.
        let skip = |k: MergeKey| k == (0, W, PartKind::Spans);
        let m = choose(&o, &parts, u64::MAX, &skip).unwrap();
        assert_eq!((m.kind, m.parts), (PartKind::Annotations, vec![1, 2]));
        // Both skipped: nothing.
        assert!(choose(&o, &parts, u64::MAX, &|k| k.0 == 0).is_none());
    }

    fn log(id: u64, window: i64, size: u64, rows: u64, live_secs: u64) -> PartInfo {
        PartInfo {
            kind: PartKind::Logs,
            rows,
            pieces: rows,
            ..p(id, window, size, live_secs)
        }
    }

    #[test]
    fn log_parts_are_merged_per_window_and_kind_only() {
        let o = CompactionOptions::default();
        // Quiet parts of three kinds in two windows: one plan names the log
        // parts of one window, never a part of another kind or window.
        let parts = vec![
            log(1, 0, 10, 5, 99),
            log(2, 0, 10, 5, 99),
            log(3, 0, 10, 5, 99),
            log(4, 1, 10, 5, 99),
            p(5, 0, 10, 99),
            ann(6, 0, 10, 99),
        ];
        let m = choose_merge(&o, &parts, u64::MAX, u64::MAX, &|_| false).unwrap();
        assert_eq!(
            (m.kind, m.window_start_ns, m.parts),
            (PartKind::Logs, 0, vec![1, 2, 3])
        );
        // One log part and parts of other kinds in the window: nothing.
        let parts = vec![log(1, 0, 10, 5, 99), p(2, 0, 10, 99), ann(3, 0, 10, 99)];
        assert!(choose_merge(&o, &parts, u64::MAX, u64::MAX, &|_| false).is_none());
        // The tiered rule applies to logs as to the others.
        let parts: Vec<_> = (1..=4).map(|i| log(i, 0, 10, 5, 1)).collect();
        let m = choose_merge(&o, &parts, u64::MAX, u64::MAX, &|_| false).unwrap();
        assert_eq!((m.rule, m.kind), (Rule::Tiered, PartKind::Logs));
        // A log window that backs off does not hold back the spans of it.
        let parts = vec![
            log(1, 0, 10, 5, 99),
            log(2, 0, 10, 5, 99),
            p(3, 0, 10, 99),
            p(4, 0, 10, 99),
        ];
        let m = choose_merge(&o, &parts, u64::MAX, u64::MAX, &|k| k.2 == PartKind::Logs).unwrap();
        assert_eq!((m.kind, m.parts), (PartKind::Spans, vec![3, 4]));
    }

    #[test]
    fn a_merge_never_takes_log_inputs_with_more_rows_than_the_cap() {
        let o = CompactionOptions::default();
        let parts = [
            log(1, 0, 10, 40, 99),
            log(2, 0, 20, 40, 99),
            log(3, 0, 30, 40, 99),
        ];
        // The largest is left out until the rest fit.
        let m = choose_merge(&o, &parts, u64::MAX, 100, &|_| false).unwrap();
        assert_eq!(m.parts, vec![1, 2]);
        // Exactly at the cap fits.
        let m = choose_merge(&o, &parts, u64::MAX, 80, &|_| false).unwrap();
        assert_eq!(m.parts, vec![1, 2]);
        // One row under the cap for any two: the window stays as it is.
        assert_eq!(choose_merge(&o, &parts, u64::MAX, 79, &|_| false), None);
        // Tiered rule, four parts of 30 rows under a cap of 100: three go.
        let parts: Vec<_> = (1..=4).map(|i| log(i, 0, 10, 30, 1)).collect();
        let m = choose_merge(&o, &parts, u64::MAX, 100, &|_| false).unwrap();
        assert_eq!((m.rule, m.parts.len()), (Rule::Tiered, 3));
        // The cap is about log parts: spans with rows set... carry none.
        let spans = [p(1, 0, 10, 99), p(2, 0, 10, 99)];
        assert!(choose_merge(&o, &spans, u64::MAX, 0, &|_| false).is_some());
        // Piece ceiling for logs, the same rule as for spans.
        let parts = [log(1, 0, 10, 40, 99), log(2, 0, 20, 40, 99)];
        assert_eq!(choose_merge(&o, &parts, 79, u64::MAX, &|_| false), None);
        assert!(choose_merge(&o, &parts, 80, u64::MAX, &|_| false).is_some());
    }

    #[test]
    fn a_window_stuck_at_a_cap_is_not_one_that_can_merge() {
        let o = CompactionOptions::default();
        // (rows, pieces) of each part, all of one size on disk.
        let can = |shape: &[(u64, u64)], max_rows, max_pieces| {
            let parts: Vec<PartInfo> = shape
                .iter()
                .enumerate()
                .map(|(i, &(rows, pieces))| PartInfo {
                    pieces,
                    ..log(i as u64 + 1, 0, 10, rows, 0)
                })
                .collect();
            can_merge_more(&o, &parts, max_pieces, max_rows)
        };
        assert!(!can(&[], 100, 100));
        assert!(!can(&[(1, 1)], 100, 100));
        assert!(can(&[(50, 5), (50, 5), (90, 9)], 100, 100));
        assert!(!can(&[(51, 5), (50, 5), (90, 9)], 100, 100));
        assert!(!can(&[(5, 51), (5, 50), (9, 90)], 100, 100));
        // The two parts of fewest rows and the two of fewest pieces are
        // different pairs, and no pair fits both.
        assert!(!can(&[(1, 40), (1, 40), (10, 10), (10, 10)], 10, 50));
        // The byte cap counts too.
        let big = PartInfo {
            size_bytes: o.max_input_bytes,
            ..log(1, 0, 0, 1, 0)
        };
        let big2 = PartInfo { id: 2, ..big };
        assert!(!can_merge_more(&o, &[big, big2], u64::MAX, u64::MAX));
    }

    #[test]
    fn the_limit_that_is_passed_decides_which_part_is_left_out() {
        let o = CompactionOptions::default();
        let with = |id, size, rows, pieces| PartInfo {
            pieces,
            ..log(id, 0, size, rows, 99)
        };
        // Rows passed (cap 10): the part of most rows goes, not the largest.
        let parts = [with(1, 10, 6, 0), with(2, 20, 6, 0), with(3, 30, 1, 0)];
        let m = choose_merge(&o, &parts, u64::MAX, 10, &|_| false).unwrap();
        assert_eq!(m.parts, vec![1, 3]);
        // Pieces passed (ceiling 5): the part of most pieces goes.
        let parts = [with(1, 10, 0, 3), with(2, 20, 0, 4), with(3, 30, 0, 1)];
        let m = choose_merge(&o, &parts, 5, u64::MAX, &|_| false).unwrap();
        assert_eq!(m.parts, vec![1, 3]);
    }

    #[test]
    fn a_size_of_zero_is_not_a_trap() {
        let o = CompactionOptions::default();
        let parts: Vec<_> = (1..=4).map(|i| p(i, 0, 0, 1)).collect();
        assert!(pick(&o, &parts).is_some());
    }

    #[test]
    fn options_are_validated() {
        assert!(CompactionOptions::default().validate().is_ok());
        for bad in [
            CompactionOptions {
                min_parts: 1,
                ..CompactionOptions::default()
            },
            CompactionOptions {
                size_ratio: 0,
                ..CompactionOptions::default()
            },
            CompactionOptions {
                max_parts: 3,
                ..CompactionOptions::default()
            },
            CompactionOptions {
                max_parts: 70_000,
                ..CompactionOptions::default()
            },
            CompactionOptions {
                max_input_bytes: 0,
                ..CompactionOptions::default()
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
        }
    }

    /// Plays the policy alone against a long ingest into one window: one
    /// part arrives per tick, merges are applied at once (the output is as
    /// big as its inputs, the worst case: nothing is saved by merging), and
    /// the bytes of every merge are counted.
    struct Sim {
        parts: Vec<PartInfo>,
        next_id: u64,
        ingested: u64,
        rewritten: u64,
        merges: u64,
    }

    impl Sim {
        fn new(parts: Vec<PartInfo>) -> Self {
            let next_id = parts.iter().map(|p| p.id).max().unwrap_or(0) + 1;
            Sim {
                ingested: parts.iter().map(|p| p.size_bytes).sum(),
                parts,
                next_id,
                rewritten: 0,
                merges: 0,
            }
        }

        fn add(&mut self, size: u64) {
            self.ingested += size;
            self.parts.push(p(self.next_id, 0, size, 0));
            self.next_id += 1;
        }

        /// Merges until the policy has nothing left; returns the inputs and
        /// the output id of each merge.
        fn settle(&mut self, o: &CompactionOptions) -> Vec<(Vec<u64>, u64)> {
            let mut done = Vec::new();
            while let Some(m) = choose(o, &self.parts, u64::MAX, &|_| false) {
                let level = self
                    .parts
                    .iter()
                    .filter(|p| m.parts.contains(&p.id))
                    .map(|p| p.level)
                    .max()
                    .unwrap();
                let input_bytes: u64 = self
                    .parts
                    .iter()
                    .filter(|p| m.parts.contains(&p.id))
                    .map(|p| p.size_bytes)
                    .sum();
                self.parts.retain(|p| !m.parts.contains(&p.id));
                self.parts.push(PartInfo {
                    level: level + 1,
                    ..p(self.next_id, 0, input_bytes, 0)
                });
                self.next_id += 1;
                self.rewritten += input_bytes;
                self.merges += 1;
                done.push((m.parts, self.next_id - 1));
            }
            done
        }
    }

    #[test]
    fn a_long_ingest_rewrites_each_byte_about_log_times() {
        let o = CompactionOptions::default();
        let n: u64 = 4096;
        let mut sim = Sim::new(Vec::new());
        let mut most_parts = 0;
        for _ in 0..n {
            sim.add(1_000);
            sim.settle(&o);
            most_parts = most_parts.max(sim.parts.len());
        }
        // Every merge joins at least 4 parts, so a byte climbs at most
        // log4(4096) = 6 tiers (7 with the rounding of runs of unequal parts).
        let ratio = sim.rewritten as f64 / sim.ingested as f64;
        eprintln!(
            "{n} flushes of one window: {} merges, {:.2} bytes rewritten per byte ingested, \
             at most {most_parts} parts, {} at the end",
            sim.merges,
            ratio,
            sim.parts.len()
        );
        assert!(ratio <= 7.0, "{ratio}");
        assert!(most_parts <= 3 * 7 + 4, "{most_parts}");
        // Not quadratic: merging all parts at every flush would rewrite
        // n * n / 2 flushes' worth.
        assert!(sim.rewritten < sim.ingested * 8);
    }

    #[test]
    fn one_huge_part_is_not_rewritten_by_a_trickle_of_small_ones() {
        let o = CompactionOptions::default();
        let huge = 1_000_000u64;
        let mut sim = Sim::new(vec![p(1, 0, huge, 0)]);
        let mut huge_rewrites = 0u64;
        let mut huge_ids = vec![1u64];
        let mut small_ingested = 0;
        // Late parts of 1,000 bytes arrive, the window never being quiet, until
        // as much as ten times the huge part has come in.
        while small_ingested < 10 * huge {
            sim.add(1_000);
            small_ingested += 1_000;
            for (inputs, output) in sim.settle(&o) {
                if inputs.iter().any(|id| huge_ids.contains(id)) {
                    huge_rewrites += 1;
                    // The output is now "the huge part".
                    huge_ids.push(output);
                }
            }
        }
        eprintln!(
            "one part of {huge} bytes, {small_ingested} bytes of late data in parts of 1000: \
             the big part was in {huge_rewrites} merges, {} bytes rewritten, {} ingested",
            sim.rewritten, sim.ingested
        );
        // Each rewrite of the big part needs at least min_parts - 1 = 3 parts
        // within the ratio of it, so about 0.75 of its size in new data: the
        // total rewritten stays proportional to the data ingested times the
        // number of tiers, and the big part is not touched on every flush.
        assert!(huge_rewrites <= 20, "{huge_rewrites}");
        assert!(
            huge_rewrites * 100 < small_ingested / 1_000,
            "{huge_rewrites}"
        );
        assert!(sim.rewritten < sim.ingested * 10, "{}", sim.rewritten);
    }

    #[test]
    fn the_final_rule_rewrites_everything_once_when_the_window_goes_quiet() {
        let o = CompactionOptions::default();
        let mut parts = vec![p(1, 0, 1_000_000, 1)];
        parts.extend((2..=4).map(|i| p(i, 0, 1_000, 1)));
        // Not quiet: three small parts are below the tiered threshold and the
        // huge one is out of their ratio.
        assert_eq!(pick(&o, &parts), None);
        for x in &mut parts {
            x.live_for = Duration::from_secs(61);
        }
        let m = choose(&o, &parts, u64::MAX, &|_| false).unwrap();
        assert_eq!((m.rule, m.parts.len()), (Rule::Final, 4));
        // After the merge the window is one part and nothing is chosen again.
        let one = [p(5, 0, 1_003_000, 0)];
        assert_eq!(pick(&o, &one), None);
    }

    /// Parts `(size, rows, pieces)` of one log window, ids from 1, all quiet.
    fn quiet_logs(shape: &[(u64, u64, u64)]) -> Vec<PartInfo> {
        shape
            .iter()
            .enumerate()
            .map(|(i, &(size, rows, pieces))| PartInfo {
                pieces,
                ..log(i as u64 + 1, 0, size, rows, 99)
            })
            .collect()
    }

    #[test]
    fn two_limits_that_interact_still_leave_a_legal_pair_to_merge() {
        let o = CompactionOptions::default();
        // Row cap 10, piece ceiling 10: the rows are over, the part of most
        // rows (A) goes; B and C have 18 pieces, C goes; yet A and B are 10
        // rows and 10 pieces.
        let logs = quiet_logs(&[(10, 6, 1), (20, 4, 9), (30, 4, 9)]);
        let m = choose_merge(&o, &logs, 10, 10, &|_| false).unwrap();
        assert_eq!((m.rule, m.parts), (Rule::Final, vec![1, 2]));
        assert!(can_merge_more(&o, &logs, 10, 10));

        // Spans: byte cap 100, piece ceiling 10. All three are 17 pieces and
        // 125 bytes; A and B are 30 bytes and 10 pieces.
        let o = CompactionOptions {
            max_input_bytes: 100,
            ..CompactionOptions::default()
        };
        let spans: Vec<PartInfo> = [(10, 2), (20, 8), (95, 7)]
            .iter()
            .enumerate()
            .map(|(i, &(size, pieces))| PartInfo {
                pieces,
                ..p(i as u64 + 1, 0, size, 99)
            })
            .collect();
        let m = choose_merge(&o, &spans, 10, u64::MAX, &|_| false).unwrap();
        assert_eq!(m.parts, vec![1, 2]);
        assert!(can_merge_more(&o, &spans, 10, u64::MAX));
    }

    #[test]
    fn the_pair_chosen_is_the_legal_one_of_fewest_bytes_and_the_plan_is_repeatable() {
        let o = CompactionOptions::default();
        // Row cap 10, piece ceiling 10. The greedy rule drops the part of most
        // rows (1), then the later of the two of most rows (4), then the
        // later of the two of most pieces (3), and is left with one part. The
        // legal pairs are (1, 2) and (1, 3), both 30 bytes, and (1, 4), 50:
        // the fewest bytes, the earlier on a tie.
        let logs = quiet_logs(&[(10, 6, 1), (20, 4, 9), (20, 4, 9), (40, 4, 9)]);
        let first = choose_merge(&o, &logs, 10, 10, &|_| false).unwrap();
        assert_eq!(first.parts, vec![1, 2]);
        for _ in 0..3 {
            assert_eq!(
                choose_merge(&o, &logs, 10, 10, &|_| false),
                Some(first.clone())
            );
        }
        // The input order does not matter.
        let mut shuffled = logs.clone();
        shuffled.reverse();
        assert_eq!(choose_merge(&o, &shuffled, 10, 10, &|_| false), Some(first));
    }

    #[test]
    fn a_window_with_no_legal_pair_is_not_planned_and_not_counted() {
        let o = CompactionOptions::default();
        let logs = quiet_logs(&[(10, 6, 1), (20, 6, 1), (30, 6, 1)]);
        assert_eq!(choose_merge(&o, &logs, u64::MAX, 10, &|_| false), None);
        assert!(!can_merge_more(&o, &logs, u64::MAX, 10));
    }

    fn metric(id: u64, window: i64, size: u64, live_secs: u64) -> PartInfo {
        PartInfo {
            kind: PartKind::Metrics,
            ..p(id, window, size, live_secs)
        }
    }

    /// Whether the plan holds every part of its window and kind that is newer
    /// than its oldest input.
    fn is_newest(parts: &[PartInfo], m: &MergePlan) -> bool {
        let oldest = *m.parts.iter().min().unwrap();
        parts
            .iter()
            .filter(|p| p.kind == m.kind && p.window_start_ns == m.window_start_ns)
            .all(|p| p.id < oldest || m.parts.contains(&p.id))
    }

    #[test]
    fn a_merge_of_metric_parts_takes_the_newest_parts_of_its_window() {
        let o = CompactionOptions::default();
        // Tiered: four old parts of 40 bytes and three new ones of 1. Span
        // parts would merge the four old ones; metric parts wait for a fourth
        // new one, because the run must start at the newest part.
        let shape = [(1, 40), (2, 40), (3, 40), (4, 40), (5, 1), (6, 1), (7, 1)];
        let spans: Vec<_> = shape.iter().map(|&(i, s)| p(i, 0, s, 1)).collect();
        assert_eq!(pick(&o, &spans), Some((Rule::Tiered, 0, vec![1, 2, 3, 4])));
        let mut parts: Vec<_> = shape.iter().map(|&(i, s)| metric(i, 0, s, 1)).collect();
        assert_eq!(pick(&o, &parts), None);
        parts.push(metric(8, 0, 1, 1));
        assert_eq!(pick(&o, &parts), Some((Rule::Tiered, 0, vec![8, 7, 6, 5])));
        // Older parts within the ratio of the newest are taken with it.
        parts.push(metric(9, 0, 10, 1));
        let m = choose(&o, &parts, u64::MAX, &|_| false).unwrap();
        assert_eq!(m.parts, vec![9, 8, 7, 6, 5, 4, 3, 2, 1]);

        // Final: the newest, at most `max_parts`.
        let five = CompactionOptions {
            max_parts: 5,
            ..o.clone()
        };
        let parts: Vec<_> = (1..=9).map(|i| metric(i, 0, 100 - i, 99)).collect();
        assert_eq!(
            pick(&five, &parts),
            Some((Rule::Final, 0, vec![9, 8, 7, 6, 5]))
        );

        // The byte cap drops the oldest, and there is no other pair.
        let capped = CompactionOptions {
            max_input_bytes: 100,
            ..o.clone()
        };
        let parts = [
            metric(1, 0, 60, 99),
            metric(2, 0, 30, 99),
            metric(3, 0, 30, 99),
        ];
        assert_eq!(pick(&capped, &parts), Some((Rule::Final, 0, vec![3, 2])));
        let parts = [
            metric(1, 0, 10, 99),
            metric(2, 0, 10, 99),
            metric(3, 0, 95, 99),
        ];
        assert_eq!(pick(&capped, &parts), None);
        assert!(!can_merge_more(&capped, &parts, u64::MAX, u64::MAX));
        let spans = [p(1, 0, 10, 99), p(2, 0, 10, 99), p(3, 0, 95, 99)];
        assert_eq!(pick(&capped, &spans), Some((Rule::Final, 0, vec![1, 2])));
    }

    #[test]
    fn a_long_ingest_of_metric_parts_merges_newest_first_about_log_times() {
        let o = CompactionOptions::default();
        let (mut parts, mut next_id) = (Vec::<PartInfo>::new(), 1u64);
        let (mut ingested, mut rewritten, mut most_parts) = (0u64, 0u64, 0usize);
        for i in 0..4096u64 {
            let size = 1_000 + (i * 7_919) % 3_000;
            parts.push(metric(next_id, 0, size, 0));
            next_id += 1;
            ingested += size;
            while let Some(m) = choose(&o, &parts, u64::MAX, &|_| false) {
                assert!(is_newest(&parts, &m), "{m:?} of {parts:?}");
                let bytes: u64 = parts
                    .iter()
                    .filter(|p| m.parts.contains(&p.id))
                    .map(|p| p.size_bytes)
                    .sum();
                parts.retain(|p| !m.parts.contains(&p.id));
                parts.push(metric(next_id, 0, bytes, 0));
                next_id += 1;
                rewritten += bytes;
            }
            most_parts = most_parts.max(parts.len());
        }
        let ratio = rewritten as f64 / ingested as f64;
        eprintln!("metric parts: {ratio:.2} bytes rewritten per byte, at most {most_parts} parts");
        assert!(ratio <= 7.0, "{ratio}");
        assert!(most_parts <= 3 * 7 + 4, "{most_parts}");
    }

    /// A profile window is capped by the sums of its samples, stacks and
    /// frames; the other kinds are not.
    #[test]
    fn profile_inputs_over_a_cap_are_not_chosen() {
        use nwdb_core::{
            MAX_PROFILE_PART_FRAMES, MAX_PROFILE_PART_SAMPLES, MAX_PROFILE_PART_STACKS,
        };
        let o = CompactionOptions::default();
        for (rows, stacks, frames) in [
            (MAX_PROFILE_PART_SAMPLES, 0, 0),
            (0, MAX_PROFILE_PART_STACKS, 0),
            (0, 0, MAX_PROFILE_PART_FRAMES),
        ] {
            let part = |id, extra| PartInfo {
                kind: PartKind::Profiles,
                rows: rows / 2 + extra,
                stacks: stacks / 2 + extra,
                frames: frames / 2 + extra,
                ..p(id, 0, 10, 999)
            };
            let fits = [part(1, 0), part(2, 0)];
            assert!(choose(&o, &fits, u64::MAX, &|_| false).is_some());
            let over = [part(1, 0), part(2, 1)];
            assert!(choose(&o, &over, u64::MAX, &|_| false).is_none());
            assert!(!can_merge_more(&o, &over, u64::MAX, u64::MAX));
        }
    }
}
