//! The one tokio runtime of the process, and the blocking call into it.

use std::future::Future;
use std::io;
use std::sync::OnceLock;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::Duration;

use tokio::runtime::{Builder, Runtime};

/// Never dropped: dropping a multi-thread runtime from inside another
/// runtime's task panics, and the last holder of a store can be anywhere.
static RUNTIME: OnceLock<Runtime> = OnceLock::new();

fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("nwdb-store")
            .enable_all()
            .build()
            .expect("the store runtime starts")
    })
}

/// Runs `fut` on the store runtime and blocks the calling thread until it
/// completes or `deadline` passes. After the deadline the task is aborted and
/// the error is [`io::ErrorKind::TimedOut`], so a request that never answers
/// cannot hold a caller (and the locks it holds) for ever.
///
/// Must not be called from a task of the store runtime itself: that would
/// block one of its two workers on work it has to do.
pub(crate) fn call<T, F>(deadline: Duration, fut: F) -> io::Result<T>
where
    T: Send + 'static,
    F: Future<Output = io::Result<T>> + Send + 'static,
{
    let (tx, rx) = channel();
    let task = runtime().spawn(async move {
        let _ = tx.send(fut.await);
    });
    match rx.recv_timeout(deadline) {
        Ok(result) => result,
        Err(RecvTimeoutError::Timeout) => {
            task.abort();
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("the object store did not answer within {deadline:?}"),
            ))
        }
        // The sender was dropped without a value: the task panicked.
        Err(RecvTimeoutError::Disconnected) => Err(io::Error::other(
            "the object store task ended without an answer",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_elapsed_deadline_is_timed_out_and_the_task_is_aborted() {
        let err = call(Duration::from_millis(50), async {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            Ok(())
        })
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn a_panicking_task_is_an_error_not_a_hang() {
        let err = call::<(), _>(Duration::from_secs(30), async { panic!("boom") }).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }
}
