//! Run an indexer after its initial scan. Recheck the tip after subscribing
//! so publication during startup cannot leave the worker waiting on a stale tip.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use sys::{errc, Rerr, Ret};

use super::{catch_up, BoxIndexer, StableSubscription};
use crate::{ChainConfig, ChainReader, ParentBind};

type Ready = Arc<(Mutex<Option<Ret<bool>>>, Condvar)>;

fn set_ready(ready: &Ready, result: Ret<bool>) {
    let mut state = ready.0.lock().expect("index readiness");
    if state.is_none() {
        *state = Some(result);
        ready.1.notify_all();
    }
}

/// A cancellable worker. Dropping it stops and joins the worker.
pub struct IndexService {
    stopping: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
    subscription: Arc<StableSubscription>,
    ready: Ready,
    worker: Option<JoinHandle<Rerr>>,
}

/// An indexer that has scanned a stable prefix and is ready to start its worker.
pub struct PreparedIndex<C: ChainConfig> {
    reader: ChainReader<C>,
    indexer: BoxIndexer<C>,
    tip: ParentBind,
}

impl<C: ChainConfig + 'static> PreparedIndex<C> {
    /// Start from a previously scanned stable prefix, checking it after subscribing.
    pub fn start(self, on_failure: impl FnOnce(sys::Error) + Send + 'static) -> Ret<IndexService> {
        let Self {
            reader,
            mut indexer,
            tip: mut scanned,
        } = self;
        let changes = reader.stable_changes()?;
        let subscription = Arc::new(changes.subscribe());
        let stopping = Arc::new(AtomicBool::new(false));
        let draining = Arc::new(AtomicBool::new(false));
        let ready = Arc::new((Mutex::new(None), Condvar::new()));
        let worker_subscription = Arc::clone(&subscription);
        let worker_stopping = Arc::clone(&stopping);
        let worker_draining = Arc::clone(&draining);
        let worker_ready = Arc::clone(&ready);
        let worker = thread::Builder::new()
            .name("stable-indexer".into())
            .spawn(move || {
                let result = catch_unwind(AssertUnwindSafe(|| {
                    let stopping = || worker_stopping.load(Ordering::Acquire);
                    let draining = || worker_draining.load(Ordering::Acquire);
                    let mut initialized = false;
                    loop {
                        if stopping() {
                            return Ok(());
                        }
                        let drain = draining();
                        let height = changes.latest().height;
                        let current = reader.stable()?;
                        if scanned != current {
                            let pending = current.height.saturating_sub(scanned.height);
                            if let Some((count, timeout)) =
                                indexer.coalesce(pending).filter(|(n, _)| {
                                    initialized
                                        && !drain
                                        && pending < *n
                                        && reader
                                            .receipt_config()
                                            .is_none_or(|c| c.keep_blocks == 0)
                                })
                            {
                                // The original timeout is never reset by intermediate tips.
                                worker_subscription.wait_after(
                                    scanned.height.saturating_add(count).saturating_sub(1),
                                    Some(timeout),
                                );
                            }
                            match catch_up(&reader, indexer.as_mut(), &stopping) {
                                Ok(Some(tip)) => scanned = tip,
                                Ok(None) => return Ok(()),
                                Err(error) if initialized && !drain && error.is("index_retry") => {
                                    worker_subscription
                                        .wait_after(height, Some(Duration::from_secs(1)));
                                    continue;
                                }
                                Err(error) => return Err(error),
                            }
                        }
                        if !initialized {
                            initialized = true;
                            set_ready(&worker_ready, Ok(true));
                        }
                        let timeout = indexer.flush_after();
                        if !drain
                            && !matches!(
                                worker_subscription.wait_after(height, timeout),
                                super::StableWait::Timeout
                            )
                        {
                            continue;
                        }
                        if stopping() {
                            return Ok(());
                        }
                        if timeout.is_some() {
                            let blocks = reader.stable_blocks()?;
                            if blocks.tip() != scanned {
                                continue;
                            }
                            match indexer.flush(&blocks, &stopping) {
                                Err(error) if !drain && error.is("index_retry") => continue,
                                result => result?,
                            }
                        }
                        if drain && scanned == reader.stable()? {
                            return Ok(());
                        }
                    }
                }))
                .unwrap_or_else(|_| Err(errc("chain_indexer_panic", "stable indexer panicked")));
                match &result {
                    Err(error) => {
                        set_ready(&worker_ready, Err(error.clone()));
                        on_failure(error.clone());
                    }
                    Ok(()) => set_ready(&worker_ready, Ok(false)),
                }
                result
            })
            .map_err(|error| {
                errc(
                    "chain_indexer_start",
                    format!("cannot start stable indexer: {error}"),
                )
            })?;
        Ok(IndexService {
            stopping,
            draining,
            subscription,
            ready,
            worker: Some(worker),
        })
    }
}

impl IndexService {
    /// Scan the stable prefix before starting a worker, or return `None` on cancellation.
    pub fn prepare<C: ChainConfig>(
        reader: ChainReader<C>,
        mut indexer: BoxIndexer<C>,
        stopping: &dyn Fn() -> bool,
    ) -> Ret<Option<PreparedIndex<C>>> {
        let Some(tip) = catch_up(&reader, indexer.as_mut(), stopping)? else {
            return Ok(None);
        };
        Ok(Some(PreparedIndex {
            reader,
            indexer,
            tip,
        }))
    }

    /// Wait for the first successful scan. Cancellation also stops the worker.
    pub fn wait_ready(&self, stopping: impl Fn() -> bool) -> Ret<bool> {
        let mut state = self.ready.0.lock().expect("index readiness");
        loop {
            if stopping() {
                drop(state);
                self.stop();
                return Ok(false);
            }
            if let Some(result) = &*state {
                return result.clone();
            }
            state = self
                .ready
                .1
                .wait_timeout(state, Duration::from_millis(100))
                .expect("index readiness")
                .0;
        }
    }

    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        self.subscription.close();
    }

    pub fn join(mut self) -> Rerr {
        self.stop();
        self.join_worker()
    }

    /// After all writers have joined, catch up to the final stable tip and join.
    pub fn drain_and_join(mut self) -> Rerr {
        self.draining.store(true, Ordering::Release);
        self.subscription.close();
        self.join_worker()
    }

    fn join_worker(&mut self) -> Rerr {
        match self.worker.take() {
            Some(worker) => worker.join().unwrap_or_else(|_| {
                Err(errc(
                    "chain_indexer_panic",
                    "stable indexer worker panicked",
                ))
            }),
            None => Ok(()),
        }
    }
}

impl Drop for IndexService {
    fn drop(&mut self) {
        self.stop();
        let _ = self.join_worker();
    }
}
