//! Process shutdown coordination over the shared synchronous and async work gate.

use std::future::{poll_fn, Future};
use std::io;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use crate::service::spawn_supervised;

use sys::shutdown::{HoldGuard, ShutdownHandle as WorkGate};
use sys::{errc, Error, Rerr, Ret};
use tokio::{runtime::Runtime, task::JoinHandle};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StopReason {
    Requested,
    BackgroundFailure {
        component: &'static str,
        error: Error,
    },
}

impl StopReason {
    pub fn result(self) -> Rerr {
        match self {
            Self::Requested => Ok(()),
            Self::BackgroundFailure {
                component,
                mut error,
            } => {
                error.msg = format!("{component} failed: {error}");
                Err(error)
            }
        }
    }
}

#[derive(Default)]
struct Shared {
    gate: WorkGate,
    reason: Mutex<Option<StopReason>>,
}

/// Cloneable access for workers. Acquire a hold before admitting work, keep it
/// until work and its cleanup are complete, and report any failure before dropping it.
#[derive(Clone)]
pub struct ShutdownHandle(Arc<Shared>);

impl ShutdownHandle {
    pub fn reason(&self) -> Option<StopReason> {
        self.0.reason.lock().expect("shutdown reason").clone()
    }

    pub fn request_stop(&self) {
        self.stop(StopReason::Requested);
    }

    pub fn report_failure(&self, component: &'static str, error: Error) {
        self.stop(StopReason::BackgroundFailure { component, error });
    }

    fn stop(&self, reason: StopReason) {
        {
            let mut current = self.0.reason.lock().expect("shutdown reason");
            match (&*current, &reason) {
                (None, _) | (Some(StopReason::Requested), StopReason::BackgroundFailure { .. }) => {
                    *current = Some(reason);
                }
                _ => {}
            }
        }
        self.0.gate.trigger();
    }

    pub fn is_stopping(&self) -> bool {
        self.0.gate.is_stopping()
    }

    pub fn wait(&self) {
        self.0.gate.wait();
    }

    pub fn wait_timeout(&self, duration: Duration) -> bool {
        self.0.gate.wait_timeout(duration)
    }

    pub async fn cancelled(&self) {
        self.0.gate.cancelled().await;
    }

    pub fn try_hold(&self) -> Option<HoldGuard> {
        self.0.gate.try_hold()
    }

    /// Wait for admitted work to finish after requesting stop, outside the runtime.
    pub fn wait_for_work(&self) {
        self.0.gate.wait_complete();
    }
}

/// One coordinator owns process signals and drains admitted work. Call its
/// blocking methods from the host thread, outside the runtime worker pools.
pub struct Shutdown {
    handle: ShutdownHandle,
    signal_task: Option<JoinHandle<Rerr>>,
}

impl Shutdown {
    pub fn new() -> Self {
        Self {
            handle: ShutdownHandle(Arc::new(Shared::default())),
            signal_task: None,
        }
    }

    /// Install the process signal listener before the caller reports readiness.
    pub fn with_signals(runtime: &Runtime) -> Ret<Self> {
        let mut shutdown = Self::new();
        let mut signal = Box::pin(process_signal());
        // Tokio's signal futures install their OS handlers on the first poll.
        // Poll once here so an early signal or installation failure isn't lost.
        match runtime.block_on(poll_fn(|cx| Poll::Ready(signal.as_mut().poll(cx)))) {
            Poll::Ready(result) => {
                result.map_err(signal_error)?;
                shutdown.handle.request_stop();
            }
            Poll::Pending => shutdown.start_signal_listener(runtime, signal),
        }
        Ok(shutdown)
    }

    fn start_signal_listener(
        &mut self,
        runtime: &Runtime,
        signal: impl Future<Output = io::Result<()>> + Send + 'static,
    ) {
        let handle = self.handle();
        self.signal_task = Some(spawn_supervised(
            runtime,
            "signal listener",
            handle.clone(),
            errc("app_signal", "signal task terminated unexpectedly"),
            async move {
                tokio::select! {
                    result = signal => {
                        result.map_err(signal_error)?;
                        handle.request_stop();
                    }
                    _ = handle.cancelled() => {}
                }
                Ok(())
            },
        ));
    }

    pub fn handle(&self) -> ShutdownHandle {
        self.handle.clone()
    }

    pub fn wait(&self) {
        self.handle.wait();
    }

    /// Stop admission, wait for all holds to drain, join the signal listener,
    /// then return the first reported failure, if any. The runtime must remain alive.
    pub fn finish(mut self, runtime: &Runtime) -> Rerr {
        self.handle.request_stop();
        self.handle.wait_for_work();
        if let Some(task) = self.signal_task.take() {
            if let Err(error) = runtime.block_on(task) {
                self.handle
                    .report_failure("signal listener", errc("app_signal", error.to_string()));
            }
        }
        self.handle.reason().map_or(Ok(()), StopReason::result)
    }
}

impl Default for Shutdown {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Shutdown {
    fn drop(&mut self) {
        self.handle.request_stop();
    }
}

fn signal_error(error: io::Error) -> Error {
    errc("app_signal", format!("shutdown signal: {error}"))
}

#[cfg(unix)]
async fn process_signal() -> io::Result<()> {
    use tokio::signal::unix::{signal, SignalKind};

    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let signal = tokio::select! {
        signal = interrupt.recv() => signal,
        signal = terminate.recv() => signal,
    };
    signal.ok_or_else(|| io::Error::other("signal stream closed"))
}

#[cfg(not(unix))]
async fn process_signal() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RuntimeConfig;

    fn runtime() -> Runtime {
        crate::runtime::build(&RuntimeConfig {
            worker_threads: 1,
            max_blocking_threads: 1,
        })
        .unwrap()
    }

    #[test]
    fn drains_work_and_preserves_first_background_failure_after_request() {
        let runtime = runtime();
        let shutdown = Shutdown::new();
        let handle = shutdown.handle();
        let worker = handle.clone();
        let hold = worker.try_hold().unwrap();
        let task = runtime.spawn(async move {
            worker.cancelled().await;
            worker.report_failure("worker", errc("first", "first error"));
            worker.report_failure("worker", errc("second", "second error"));
            drop(hold);
        });
        assert!(!handle.wait_timeout(Duration::ZERO));
        handle.request_stop();
        shutdown.wait();
        assert!(handle.try_hold().is_none());
        let error = shutdown.finish(&runtime).unwrap_err();
        assert!(error.is("first"));
        runtime.block_on(task).unwrap();
    }

    #[test]
    fn signal_task_panic_wakes_shutdown() {
        let runtime = runtime();
        let mut shutdown = Shutdown::new();
        shutdown.start_signal_listener(&runtime, async { panic!("signal task panic") });
        assert!(shutdown.handle().wait_timeout(Duration::from_secs(2)));
        let error = shutdown.finish(&runtime).unwrap_err();
        assert!(error.is("app_signal"));
        assert_eq!(
            error.msg,
            "signal listener failed: signal task terminated unexpectedly"
        );
    }

    #[test]
    fn signal_task_cancelled_before_first_poll_wakes_shutdown() {
        let runtime = runtime();
        // Keep the single worker busy long enough to abort the queued listener
        // before its future can be polled.
        let (started, busy) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let worker = runtime.spawn(async move {
            started.send(()).unwrap();
            blocked.recv().unwrap();
        });
        busy.recv_timeout(Duration::from_secs(2)).unwrap();
        let mut shutdown = Shutdown::new();
        shutdown.start_signal_listener(&runtime, std::future::pending());
        shutdown.signal_task.as_ref().unwrap().abort();
        release.send(()).unwrap();
        assert!(shutdown.handle().wait_timeout(Duration::from_secs(2)));
        assert!(shutdown.finish(&runtime).unwrap_err().is("app_signal"));
        runtime.block_on(worker).unwrap();
    }

    #[test]
    fn intentional_stop_joins_signal_listener_cleanly() {
        let runtime = runtime();
        let mut shutdown = Shutdown::new();
        shutdown.start_signal_listener(&runtime, std::future::pending());
        shutdown.finish(&runtime).unwrap();
    }
}
