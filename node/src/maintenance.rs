//! Background retry of deferred blocks.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use chain::ChainConfig;
use sys::{Rerr, Ret, errc};

use crate::network::ExtensionObject;
use crate::{LocalChain, Node, NodeConfig};

/// Owns the deferred block retry worker. Dropping it stops and joins it.
pub struct MaintenanceService {
    stopping: Arc<AtomicBool>,
    worker: Option<JoinHandle<Rerr>>,
    _wake: Arc<dyn Fn() + Send + Sync>,
}

impl<N, C, X> Node<N>
where
    N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
    C: ChainConfig + 'static,
    X: ExtensionObject,
{
    pub fn start_maintenance(self: &Arc<Self>) -> Ret<Option<MaintenanceService>> {
        let mut chain = self.chain().writer()?;
        if !chain.supports_deferral() {
            return Ok(None);
        }
        let node = Arc::clone(self);
        let stopping = Arc::new(AtomicBool::new(false));
        let worker_stopping = Arc::clone(&stopping);
        let worker = thread::Builder::new()
            .name("deferred-blocks".into())
            .spawn(move || {
                let result = catch_unwind(AssertUnwindSafe(|| -> Rerr {
                    while !worker_stopping.load(Ordering::Acquire) && !node.failed() {
                        let deadline = node.chain().writer()?.next_deferred_at();
                        match deadline {
                            Some(deadline) => {
                                let remaining = deadline.saturating_duration_since(Instant::now());
                                if remaining.is_zero() {
                                    match node.retry_deferred_blocks(crate::unix_now()) {
                                        Err(error) if error.is("node_stopping") => break,
                                        result => {
                                            result?;
                                        }
                                    }
                                } else {
                                    thread::park_timeout(remaining);
                                }
                            }
                            None => thread::park(),
                        }
                    }
                    Ok(())
                }))
                .unwrap_or_else(|_| {
                    Err(errc(
                        "node_maintenance_panic",
                        "deferred block worker panicked",
                    ))
                });
                if let Err(error) = &result {
                    node.report_failure(error.clone());
                }
                result
            })
            .map_err(|error| errc("node_maintenance_start", error.to_string()))?;
        let thread = worker.thread().clone();
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || thread.unpark());
        chain.set_deferred_waker(&wake);
        drop(chain);
        Ok(Some(MaintenanceService {
            stopping,
            worker: Some(worker),
            _wake: wake,
        }))
    }
}

impl MaintenanceService {
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        if let Some(worker) = &self.worker {
            worker.thread().unpark();
        }
    }

    pub fn join(mut self) -> Rerr {
        self.stop();
        self.join_worker()
    }

    fn join_worker(&mut self) -> Rerr {
        match self.worker.take() {
            Some(worker) => worker.join().unwrap_or_else(|_| {
                Err(errc(
                    "node_maintenance_panic",
                    "deferred block worker panicked",
                ))
            }),
            None => Ok(()),
        }
    }
}

impl Drop for MaintenanceService {
    fn drop(&mut self) {
        self.stop();
        let _ = self.join_worker();
    }
}
