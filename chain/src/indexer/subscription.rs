//! Coalesce tip changes into one latest value. Each subscriber cancels its own wait.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::ParentBind;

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
