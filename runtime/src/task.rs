use crate::Runtime;
use futures::{channel::oneshot, future::AbortHandle, future::Abortable, FutureExt};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::{
    future::Future,
    panic::{catch_unwind, AssertUnwindSafe},
    pin::Pin,
    task::{Context, Poll},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinError {
    Cancelled,
    Panicked,
}

impl JoinError {
    pub fn is_cancelled(&self) -> bool {
        *self == Self::Cancelled
    }

    pub fn is_panic(&self) -> bool {
        *self == Self::Panicked
    }
}

impl std::fmt::Display for JoinError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Cancelled => "task cancelled",
            Self::Panicked => "task panicked",
        })
    }
}

impl std::error::Error for JoinError {}

/// Dropping the handle detaches the task. Abort requests cancellation of async
/// work. Blocking work that has already started must run to completion.
pub struct JoinHandle<T> {
    result: oneshot::Receiver<Result<T, JoinError>>,
    abort: AbortHandle,
    finished: Arc<AtomicBool>,
}

impl<T> JoinHandle<T> {
    pub fn abort(&self) {
        self.abort.abort();
    }

    pub fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.result)
            .poll(cx)
            .map(|r| r.unwrap_or(Err(JoinError::Cancelled)))
    }
}

struct Completion(Arc<AtomicBool>);

impl Drop for Completion {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl Runtime {
    pub fn spawn<F>(&self, task: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let (send, result) = oneshot::channel();
        let finished = Arc::new(AtomicBool::new(false));
        let completion = Completion(finished.clone());
        let (abort, registration) = AbortHandle::new_pair();
        self.0.spawn(Box::pin(async move {
            let outcome = AssertUnwindSafe(Abortable::new(task, registration))
                .catch_unwind()
                .await
                .map_err(|_| JoinError::Panicked)
                .and_then(|value| value.map_err(|_| JoinError::Cancelled));
            drop(completion);
            let _ = send.send(outcome);
        }));
        JoinHandle {
            result,
            abort,
            finished,
        }
    }

    pub fn spawn_blocking<F, T>(&self, task: F) -> JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let (send, result) = oneshot::channel();
        let finished = Arc::new(AtomicBool::new(false));
        let completion = Completion(finished.clone());
        let (abort, _) = AbortHandle::new_pair();
        let cancellation = abort.clone();
        self.0.spawn_blocking(Box::new(move || {
            if !cancellation.is_aborted() {
                let outcome = catch_unwind(AssertUnwindSafe(task)).map_err(|_| JoinError::Panicked);
                drop(completion);
                let _ = send.send(outcome);
            }
        }));
        JoinHandle {
            result,
            abort,
            finished,
        }
    }
}
