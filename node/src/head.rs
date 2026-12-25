//! Coalescing canonical head notifications.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use chain::HeadPosition;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadWait {
    Changed(HeadPosition),
    Timeout,
    Closed,
}

/// Shared notification of the latest selected head, including same-height
/// branch changes. Consumers needing async waits can bridge one blocking
/// listener to their runtime's watch facility.
#[derive(Clone, Default)]
pub struct HeadChanges {
    inner: Arc<HeadSignal>,
}

/// An independently cancellable listener on the shared head signal.
pub struct HeadSubscription {
    changes: HeadChanges,
    closed: AtomicBool,
}

#[derive(Default)]
struct HeadSignal {
    state: Mutex<HeadState>,
    changed: Condvar,
}

#[derive(Default)]
struct HeadState {
    latest: Option<HeadPosition>,
    closed: bool,
}

impl HeadChanges {
    pub fn latest(&self) -> Option<HeadPosition> {
        self.inner.state.lock().expect("node head signal").latest
    }

    /// Wait for a newer epoch or closure. Intermediate heads may coalesce.
    pub fn wait_after(&self, epoch: u64, timeout: Duration) -> HeadWait {
        self.wait_after_inner(epoch, Some(timeout), None)
    }

    pub fn subscribe(&self) -> HeadSubscription {
        HeadSubscription {
            changes: self.clone(),
            closed: AtomicBool::new(false),
        }
    }

    fn wait_after_inner(
        &self,
        epoch: u64,
        timeout: Option<Duration>,
        closed: Option<&AtomicBool>,
    ) -> HeadWait {
        let is_cancelled = || closed.is_some_and(|flag| flag.load(Ordering::Relaxed));
        let state = self.inner.state.lock().expect("node head signal");
        let waiting = |state: &mut HeadState| {
            !is_cancelled()
                && !state.closed
                && state.latest.is_none_or(|latest| latest.head_epoch <= epoch)
        };
        let state = match timeout {
            Some(timeout) => {
                self.inner
                    .changed
                    .wait_timeout_while(state, timeout, waiting)
                    .expect("node head signal")
                    .0
            }
            None => self
                .inner
                .changed
                .wait_while(state, waiting)
                .expect("node head signal"),
        };
        if is_cancelled() {
            return HeadWait::Closed;
        }
        match state.latest {
            Some(latest) if latest.head_epoch > epoch => HeadWait::Changed(latest),
            _ if state.closed => HeadWait::Closed,
            _ => HeadWait::Timeout,
        }
    }

    pub(crate) fn publish(&self, head: HeadPosition) -> bool {
        let mut state = self.inner.state.lock().expect("node head signal");
        if state.closed
            || state
                .latest
                .is_some_and(|latest| latest.head_epoch >= head.head_epoch)
        {
            return false;
        }
        state.latest = Some(head);
        drop(state);
        self.inner.changed.notify_all();
        true
    }

    pub(crate) fn close(&self) {
        self.inner.state.lock().expect("node head signal").closed = true;
        self.inner.changed.notify_all();
    }
}

impl HeadSubscription {
    pub fn wait_after(&self, epoch: u64, timeout: Duration) -> HeadWait {
        self.changes
            .wait_after_inner(epoch, Some(timeout), Some(&self.closed))
    }

    /// Wait for a newer epoch or closure without a timeout.
    pub fn wait_next(&self, epoch: u64) -> HeadWait {
        self.changes
            .wait_after_inner(epoch, None, Some(&self.closed))
    }

    /// Wake and cancel waits on this subscription.
    pub fn close(&self) {
        let signal = &self.changes.inner;
        let state = signal.state.lock().expect("node head signal");
        self.closed.store(true, Ordering::Relaxed);
        drop(state);
        signal.changed.notify_all();
    }
}
