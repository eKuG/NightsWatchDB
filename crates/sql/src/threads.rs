//! The threads that touch statement text and the syntax tree.
//!
//! Tokenizing, parsing, rewriting, planning and dropping a syntax tree recurse once per level of
//! nesting, and plain blocking code (`Source::statement`) runs with them. None of it runs on the
//! caller's runtime: a job runs on a thread of its own with a stack of [`STACK_BYTES`], whatever the
//! embedder's runtime uses, and at most [`THREADS`] jobs run at once. The async side only waits for the
//! result; dropping the waiting future leaves the job to finish on its thread, which also drops what
//! it produced, so a syntax tree is never dropped on a thread this crate does not own.

use std::sync::Arc;

use tokio::runtime::Handle;
use tokio::sync::{Semaphore, oneshot};

use crate::{ErrorClass, STATEMENT_WAIT, SqlError};

/// Stack of a job thread. The memory is only used as deep as a job recurses.
pub(crate) const STACK_BYTES: usize = 256 << 20;
/// Jobs running at once, over all clones of one `Sql`.
pub(crate) const THREADS: usize = 4;

#[derive(Clone)]
pub(crate) struct Threads {
    slots: Arc<Semaphore>,
}

impl Threads {
    pub fn new() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(THREADS)),
        }
    }

    /// Run `job` on a thread of its own. Waits up to [`STATEMENT_WAIT`] for one of the [`THREADS`]
    /// slots, then fails. `job` gets the handle of the runtime of the caller, for `block_on` of
    /// library futures; it must not return anything that is a syntax tree or recurses when dropped.
    pub async fn run<T: Send + 'static>(
        &self,
        job: impl FnOnce(&Handle) -> T + Send + 'static,
    ) -> Result<T, SqlError> {
        let permit = tokio::time::timeout(STATEMENT_WAIT, self.slots.clone().acquire_owned())
            .await
            .map_err(|_| {
                SqlError::new(
                    ErrorClass::ResourceLimit,
                    format!("too many statements are being planned (at most {THREADS})"),
                )
            })?
            .map_err(|_| SqlError::new(ErrorClass::Internal, "planning threads closed"))?;
        let handle = Handle::current();
        let (tx, rx) = oneshot::channel();
        std::thread::Builder::new()
            .name("nwdb-sql-plan".into())
            .stack_size(STACK_BYTES)
            .spawn(move || {
                let _permit = permit;
                // A receiver that is gone drops the result here, on this thread.
                let _ = tx.send(job(&handle));
            })
            .map_err(|e| {
                SqlError::new(ErrorClass::Internal, format!("cannot start a thread: {e}"))
            })?;
        rx.await
            .map_err(|_| SqlError::new(ErrorClass::Internal, "planning failed"))
    }
}
