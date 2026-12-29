//! The lines the server writes for its operator, on standard error.
//!
//! `eprintln!` ends the thread that calls it when the write fails (a closed
//! pipe), and holds it for good when the pipe is full and nobody reads it. A
//! line given to [`say!`](crate::say) does neither: it waits in a queue of
//! fixed size, and one thread of its own writes it.

use crate::lock;
use std::collections::VecDeque;
use std::fmt::{self, Write as _};
use std::io::{self, Write};
use std::sync::{Condvar, LazyLock, Mutex, MutexGuard, PoisonError, TryLockError};
use std::time::{Duration, Instant};

/// The most lines that wait. One more is dropped and counted.
const MAX_WAITING: usize = 256;

/// The longest line, in bytes. A longer one is cut at a character boundary.
pub const MAX_LINE: usize = 8 << 10;

/// Lines on their way to one writer. Nobody who gives a line waits for the
/// writer, however slow it is; only [`LineQueue::flush`] waits.
pub struct LineQueue {
    state: Mutex<State>,
    /// A line was given.
    given: Condvar,
    /// No line waits and none is being written.
    idle: Condvar,
    /// Held by whoever writes, so that the lines keep their order. The thread
    /// never gives it back.
    out: Mutex<Box<dyn Write + Send>>,
    /// While it is set the thread cannot be started.
    #[cfg(test)]
    refused: Mutex<Option<tests::Refused>>,
}

/// Its lock is never held during a write.
struct State {
    waiting: VecDeque<String>,
    /// A line was taken out of `waiting` and is not written yet.
    writing: bool,
    /// The thread that writes runs.
    started: bool,
    dropped: u64,
    /// Those of `dropped` that no written line has told of.
    untold: u64,
}

impl LineQueue {
    /// An empty queue for `out`. Its thread starts with the first line.
    pub fn new(out: Box<dyn Write + Send>) -> Self {
        Self {
            state: Mutex::new(State {
                waiting: VecDeque::with_capacity(MAX_WAITING),
                writing: false,
                started: false,
                dropped: 0,
                untold: 0,
            }),
            given: Condvar::new(),
            idle: Condvar::new(),
            out: Mutex::new(out),
            #[cfg(test)]
            refused: Mutex::default(),
        }
    }

    /// Gives a line, without its end. Returns at once: the line is written
    /// later, or dropped and counted if 256 lines wait already.
    pub fn say(&'static self, line: fmt::Arguments<'_>) {
        let mut cut = Cut::default();
        let _ = cut.write_fmt(line);
        let mut line = cut.text;
        line.push('\n');
        let mut state = lock(&self.state);
        // Also if the queue is full: without the thread it stays full.
        self.start(&mut state);
        if state.waiting.len() == MAX_WAITING {
            state.dropped += 1;
            state.untold += 1;
            return;
        }
        state.waiting.push_back(line);
        self.given.notify_one();
    }

    /// Starts the thread unless it runs, and says whether it runs now. If the
    /// system gives no thread, the next line tries again.
    fn start(&'static self, state: &mut State) -> bool {
        if !state.started {
            #[cfg(test)]
            {
                let refused = *lock(&self.refused);
                if let Some(called) = refused {
                    called(self, state);
                    return false;
                }
            }
            state.started = std::thread::Builder::new()
                .name("nwdb-lines".into())
                .spawn(move || self.write(lock(&self.out), true, || false))
                .is_ok();
        }
        state.started
    }

    /// Waits until every line is written, at most `limit`, and says whether
    /// they are. A process calls it before it ends, which would lose the lines
    /// that wait. If the system gives no thread, the lines are written here;
    /// only then can a writer that is stuck hold the caller for longer, in the
    /// one write that began within `limit`.
    pub fn flush(&'static self, limit: Duration) -> bool {
        let start = Instant::now();
        let left = || limit.saturating_sub(start.elapsed());
        let mut state = lock(&self.state);
        while state.writing || !state.waiting.is_empty() {
            if left().is_zero() {
                return false;
            }
            let out = if state.waiting.is_empty() || self.start(&mut state) {
                None
            } else {
                // Not waited for: another flush may be stuck in a write, and a
                // thread that another caller could start keeps it for good.
                match self.out.try_lock() {
                    Ok(out) => Some(out),
                    Err(TryLockError::Poisoned(e)) => Some(e.into_inner()),
                    Err(TryLockError::WouldBlock) => None,
                }
            };
            if let Some(out) = out {
                drop(state);
                self.write(out, false, || left().is_zero());
                state = lock(&self.state);
            } else {
                let woken = self.idle.wait_timeout(state, left());
                state = woken.unwrap_or_else(PoisonError::into_inner).0;
            }
        }
        true
    }

    /// How many lines were dropped since the start because 256 were waiting.
    /// A line whose write failed is not counted.
    pub fn dropped(&self) -> u64 {
        lock(&self.state).dropped
    }

    /// Writes the lines that wait, and with `forever` those that follow. No
    /// write begins once it is `late`.
    fn write(
        &self,
        mut out: MutexGuard<'_, Box<dyn Write + Send>>,
        forever: bool,
        late: impl Fn() -> bool,
    ) {
        // The reader may be gone or its disk full. The line is lost then, and
        // the next one is tried all the same.
        let mut put = |line: &str| {
            let done = out.write_all(line.as_bytes()).and_then(|()| out.flush());
            done.is_ok()
        };
        loop {
            let mut state = lock(&self.state);
            let line = loop {
                if !late()
                    && let Some(line) = state.waiting.pop_front()
                {
                    break line;
                }
                state.writing = false;
                self.idle.notify_all();
                if !forever {
                    // Before `state`: another flush that waits for `idle` can
                    // then write the lines for which it is too late here.
                    drop(out);
                    return;
                }
                let woken = self.given.wait(state);
                state = woken.unwrap_or_else(PoisonError::into_inner);
            };
            state.writing = true;
            drop(state);
            if !put(&line) {
                continue;
            }
            let untold = lock(&self.state).untold;
            if untold > 0 && !late() {
                let s = if untold == 1 { "" } else { "s" };
                if put(&format!(
                    "nightswatchdb: dropped {untold} line{s} that could not be written in time\n"
                )) {
                    lock(&self.state).untold -= untold;
                }
            }
        }
    }
}

/// The first [`MAX_LINE`] bytes of a text.
#[derive(Default)]
struct Cut {
    text: String,
    /// Something was left out, so what follows is left out too.
    full: bool,
}

impl fmt::Write for Cut {
    fn write_str(&mut self, part: &str) -> fmt::Result {
        if !self.full {
            let end = part.floor_char_boundary(MAX_LINE - self.text.len());
            self.text.push_str(&part[..end]);
            self.full = end < part.len();
        }
        Ok(())
    }
}

/// The lines for the operator of this process. They go to standard error.
pub fn operator_lines() -> &'static LineQueue {
    static LINES: LazyLock<LineQueue> = LazyLock::new(|| LineQueue::new(Box::new(io::stderr())));
    &LINES
}

/// Gives the operator a line, with the arguments of `eprintln!`. The caller
/// neither waits for standard error nor panics if it cannot be written.
#[macro_export]
macro_rules! say {
    ($($line:tt)*) => {
        $crate::operator_lines().say(format_args!($($line)*))
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ops::Range;
    use std::sync::Arc;
    use std::sync::mpsc::channel;

    /// Long enough for everything that does not wait for ever.
    const SOON: Duration = Duration::from_secs(10);

    /// Is called at each attempt to start the thread, which then fails.
    pub(super) type Refused = fn(&'static LineQueue, &mut State);

    /// A place to write to that a test can hold up or make fail.
    #[derive(Clone, Default)]
    struct Out(Arc<(Mutex<Written>, Condvar)>);

    #[derive(Default)]
    struct Written {
        text: String,
        /// The writes so far, with those that failed.
        writes: usize,
        /// The writes that fail.
        failing: Range<usize>,
        /// Writes wait until this is false.
        stuck: bool,
    }

    impl Out {
        fn set(&self, change: impl FnOnce(&mut Written)) {
            change(&mut self.0.0.lock().unwrap());
            self.0.1.notify_all();
        }

        fn text(&self) -> String {
            self.0.0.lock().unwrap().text.clone()
        }
    }

    impl Write for Out {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let (written, changed) = &*self.0;
            let written = written.lock().unwrap();
            let mut written = changed.wait_while(written, |w| w.stuck).unwrap();
            written.writes += 1;
            if written.failing.contains(&(written.writes - 1)) {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            written.text.push_str(std::str::from_utf8(bytes).unwrap());
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn queue(out: impl Write + Send + 'static) -> &'static LineQueue {
        Box::leak(Box::new(LineQueue::new(Box::new(out))))
    }

    /// A queue whose thread is stuck in the write of the line `first`.
    fn stuck() -> (Out, &'static LineQueue) {
        let out = Out::default();
        out.set(|w| w.stuck = true);
        let lines = queue(out.clone());
        lines.say(format_args!("first"));
        while !lock(&lines.state).writing {
            std::thread::yield_now();
        }
        (out, lines)
    }

    /// What `f` returns. It runs on a thread of its own, so that a test whose
    /// `f` waits for ever fails.
    fn soon<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        let (done, result) = channel();
        std::thread::spawn(move || done.send(f()));
        result.recv_timeout(SOON).expect("it did not return")
    }

    #[test]
    fn nobody_waits_for_a_writer_that_is_stuck() {
        let (_out, lines) = stuck();
        // Within a millisecond each, all calls taken together: a single one
        // may lose the processor for longer.
        soon(move || (0..10_000).for_each(|i| lines.say(format_args!("line {i}"))));
        assert_eq!(lock(&lines.state).waiting.len(), 256);
        assert_eq!(lines.dropped(), 10_000 - 256);
    }

    #[test]
    fn a_write_that_fails_loses_its_line_and_no_other() {
        let out = Out::default();
        out.set(|w| w.failing = 0..3);
        let lines = queue(out.clone());
        (1..=5).for_each(|i| lines.say(format_args!("line {i}")));
        assert!(lines.flush(SOON));
        assert_eq!(out.text(), "line 4\nline 5\n");
        assert_eq!(lines.dropped(), 0);
    }

    #[test]
    fn one_line_tells_how_many_were_dropped() {
        // The count follows the first line that is written after the drop. If
        // it cannot be written itself, it follows the next one.
        for (dropped, told, failing, before) in [
            (1, "1 line", 0..0, "first\n"),
            (3, "3 lines", 0..1, "line 0\n"),
            (3, "3 lines", 1..2, "first\nline 0\n"),
        ] {
            let (out, lines) = stuck();
            (0..256 + dropped).for_each(|i| lines.say(format_args!("line {i}")));
            out.set(|w| {
                w.failing = failing;
                w.stuck = false;
            });
            assert!(lines.flush(SOON));
            lines.say(format_args!("last"));
            assert!(lines.flush(SOON));
            let count =
                format!("nightswatchdb: dropped {told} that could not be written in time\n");
            let text = out.text();
            assert!(text.starts_with(&(before.to_owned() + &count)), "{text}");
            assert_eq!(text.matches("dropped").count(), 1, "{text}");
            assert!(text.ends_with("\nline 255\nlast\n"), "{text}");
            assert_eq!(lines.dropped(), dropped);
        }
    }

    #[test]
    fn the_order_is_kept_and_a_line_over_8_kib_is_cut_at_a_character() {
        let out = Out::default();
        let lines = queue(out.clone());
        // Byte 8,192 is the first half of an `é`. What follows the cut is left
        // out too, although the `b` would fit.
        let long = "é".repeat(1 << 19);
        lines.say(format_args!("a{long}b"));
        lines.say(format_args!(""));
        lines.say(format_args!("a\0b"));
        (0..200).for_each(|i| lines.say(format_args!("line {i}")));
        assert!(lines.flush(SOON));
        let text = out.text();
        let (cut, rest) = text.split_once('\n').unwrap();
        assert_eq!(cut.len(), 8191);
        assert!(cut == format!("a{}", "é".repeat(4095)));
        let numbered: String = (0..200).map(|i| format!("line {i}\n")).collect();
        assert_eq!(rest, format!("\na\0b\n{numbered}"));
    }

    #[test]
    fn a_flush_waits_for_the_lines_and_not_longer_than_its_limit() {
        // Without a line there is nothing to wait for and no thread.
        let lines = queue(Out::default());
        assert!(lines.flush(Duration::ZERO));
        assert!(!lock(&lines.state).started);

        let (out, lines) = stuck();
        let limit = Duration::from_millis(50);
        let start = Instant::now();
        assert!(!soon(move || lines.flush(limit)));
        let waited = start.elapsed();
        assert!(waited >= limit && waited < limit * 40, "{waited:?}");

        let waiting: Vec<_> = (0..8)
            .map(|_| std::thread::spawn(move || lines.flush(SOON)))
            .collect();
        out.set(|w| w.stuck = false);
        for flushed in waiting {
            assert!(flushed.join().unwrap());
        }
        assert_eq!(out.text(), "first\n");
        assert!(lines.flush(Duration::ZERO));
    }

    #[test]
    fn a_flush_does_not_wait_for_the_output_behind_a_thread_that_just_started() {
        let out = Out::default();
        let lines = queue(out.clone());
        *lock(&lines.refused) = Some(|_, _| ());
        lines.say(format_args!("first"));
        // The flush gets no thread. Before it goes on another caller gets one,
        // and the thread takes the output.
        *lock(&lines.refused) = Some(|lines, state| {
            *lock(&lines.refused) = None;
            assert!(lines.start(state));
            while lines.out.try_lock().is_ok() {
                std::thread::yield_now();
            }
        });
        assert!(soon(move || lines.flush(SOON)));
        assert_eq!(out.text(), "first\n");
    }

    #[test]
    fn a_flush_without_a_thread_begins_no_write_after_its_limit() {
        let out = Out::default();
        let lines = queue(out.clone());
        *lock(&lines.refused) = Some(|_, _| ());
        for line in ["first", "second", "third"] {
            lines.say(format_args!("{line}"));
        }
        let limit = Duration::from_millis(500);
        // A flush that is in a write until its limit is over.
        let late = |meanwhile: &dyn Fn()| {
            out.set(|w| w.stuck = true);
            let flush = std::thread::spawn(move || lines.flush(limit));
            while !lock(&lines.state).writing {
                assert!(!flush.is_finished(), "it began no write");
                std::thread::yield_now();
            }
            meanwhile();
            std::thread::sleep(limit);
            out.set(|w| w.stuck = false);
            flush
        };

        // Another one does not wait behind it for longer than its own limit.
        let first = late(&|| assert!(!soon(move || lines.flush(limit / 10))));
        assert!(!first.join().unwrap());
        assert_eq!(out.text(), "first\n");

        // One that may wait for longer writes what the late one leaves.
        let (done, result) = channel();
        late(&|| {
            let done = done.clone();
            std::thread::spawn(move || done.send(lines.flush(SOON)));
        });
        assert!(result.recv().unwrap());
        assert_eq!(out.text(), "first\nsecond\nthird\n");
    }

    #[test]
    fn a_full_queue_does_not_keep_the_thread_from_being_started() {
        let out = Out::default();
        let lines = queue(out.clone());
        *lock(&lines.refused) = Some(|_, _| ());
        (0..300).for_each(|i| lines.say(format_args!("line {i}")));
        assert_eq!(lines.dropped(), 300 - 256);
        *lock(&lines.refused) = None;
        // This one is dropped too, but there is a thread now.
        lines.say(format_args!("line 300"));
        assert!(lock(&lines.state).started);
        assert!(lines.flush(SOON));
        lines.say(format_args!("last"));
        assert!(lines.flush(SOON));
        let written: String = (1..256).map(|i| format!("line {i}\n")).collect();
        assert_eq!(
            out.text(),
            format!(
                "line 0\nnightswatchdb: dropped 45 lines that could not be written in time\n\
                 {written}last\n"
            )
        );
        assert_eq!(lines.dropped(), 45);
    }

    #[test]
    fn the_thread_that_writes_may_give_a_line() {
        /// Gives a line to its own queue at the first write.
        struct Echo(Out, Arc<Mutex<Option<&'static LineQueue>>>);
        impl Write for Echo {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                if let Some(lines) = self.1.lock().unwrap().take() {
                    lines.say(format_args!("second"));
                }
                self.0.write(bytes)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let (out, own) = (Out::default(), Arc::default());
        let lines = queue(Echo(out.clone(), Arc::clone(&own)));
        *own.lock().unwrap() = Some(lines);
        lines.say(format_args!("first"));
        assert!(soon(move || lines.flush(SOON)));
        assert_eq!(out.text(), "first\nsecond\n");
    }
}
