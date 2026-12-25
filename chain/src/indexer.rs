//! Scans of the published stable chain prefix.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use sys::{errc, Rerr, Ret};

use crate::{ChainConfig, ChainReader, ParentBind, StableBlocks};

pub trait Indexer<C: ChainConfig> {
    fn scan(&mut self, blocks: &StableBlocks<'_, C>, stopping: &dyn Fn() -> bool) -> Rerr;
}

/// Scan one captured stable prefix, returning its tip on success or `None` on cancellation.
pub fn catch_up<C: ChainConfig>(
    reader: &ChainReader<C>,
    indexer: &mut dyn Indexer<C>,
    stopping: &dyn Fn() -> bool,
) -> Ret<Option<ParentBind>> {
    if stopping() {
        return Ok(None);
    }
    let blocks = reader.stable_blocks()?;
    indexer.scan(&blocks, stopping)?;
    Ok((!stopping()).then(|| blocks.tip()))
}

/// Coalescing notifications of newly published stable tips.
#[derive(Clone)]
pub struct StableChanges {
    inner: Arc<StableSignal>,
}

struct StableSignal {
    latest: Mutex<ParentBind>,
    changed: Condvar,
}

pub struct StableSubscription {
    changes: StableChanges,
    closed: AtomicBool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StableWait {
    Changed(ParentBind),
    Timeout,
    Closed,
}

impl StableChanges {
    pub(crate) fn new(tip: ParentBind) -> Self {
        Self {
            inner: Arc::new(StableSignal {
                latest: Mutex::new(tip),
                changed: Condvar::new(),
            }),
        }
    }

    pub fn latest(&self) -> ParentBind {
        *self.inner.latest.lock().expect("stable signal")
    }

    pub fn subscribe(&self) -> StableSubscription {
        StableSubscription {
            changes: self.clone(),
            closed: AtomicBool::new(false),
        }
    }

    pub(crate) fn publish(&self, tip: ParentBind) {
        *self.inner.latest.lock().expect("stable signal") = tip;
        self.inner.changed.notify_all();
    }
}

impl StableSubscription {
    /// Wait for a later stable tip, optionally with a timeout.
    pub fn wait_after(&self, height: u64, timeout: Option<Duration>) -> StableWait {
        let signal = &self.changes.inner;
        let latest = signal.latest.lock().expect("stable signal");
        let waiting =
            |tip: &mut ParentBind| !self.closed.load(Ordering::Relaxed) && tip.height <= height;
        let latest = match timeout {
            Some(timeout) => {
                signal
                    .changed
                    .wait_timeout_while(latest, timeout, waiting)
                    .expect("stable signal")
                    .0
            }
            None => signal
                .changed
                .wait_while(latest, waiting)
                .expect("stable signal"),
        };
        if self.closed.load(Ordering::Relaxed) {
            StableWait::Closed
        } else if latest.height > height {
            StableWait::Changed(*latest)
        } else {
            StableWait::Timeout
        }
    }

    /// Wake and cancel waits on this subscription.
    pub fn close(&self) {
        let signal = &self.changes.inner;
        let latest = signal.latest.lock().expect("stable signal");
        self.closed.store(true, Ordering::Relaxed);
        drop(latest);
        signal.changed.notify_all();
    }
}

pub type BoxIndexer<C> = Box<dyn Indexer<C> + Send + 'static>;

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
                        if scanned != reader.stable()? {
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
                        if drain && scanned == reader.stable()? {
                            return Ok(());
                        }
                        if !drain {
                            worker_subscription.wait_after(height, None);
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
