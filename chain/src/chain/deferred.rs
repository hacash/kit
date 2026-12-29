//! Schedule deferred admission retries and notify the waiting node.

use super::{Chain, ChainBlock, ChainConfig};
use crate::validation::{AdmissionHooks, DeferredBatch};
use std::sync::{Arc, Weak};
use sys::Ret;

impl<C: ChainConfig> Chain<C> {
    pub fn supports_deferral(&self) -> bool {
        C::Admission::SUPPORTS_DEFERRAL
    }

    pub fn next_deferred_at(&self) -> Option<std::time::Instant> {
        self.admission.next_deferred_at()
    }

    /// Register a notification callback owned by the maintenance service.
    /// It can run while the Chain writer is held, so it must not acquire
    /// the writer lock.
    pub fn set_deferred_waker(&mut self, wake: &Arc<dyn Fn() + Send + Sync>) {
        self.deferred_waker = Some(Arc::downgrade(wake));
        self.notify_deferred();
    }

    pub(super) fn notify_deferred(&self) {
        if let Some(wake) = self.deferred_waker.as_ref().and_then(Weak::upgrade) {
            wake();
        }
    }

    pub fn take_deferred_batch(
        &self,
        min_height: u64,
        max_height: u64,
        now: u64,
    ) -> Ret<Option<DeferredBatch<ChainBlock<C>>>> {
        self.admission
            .take_deferred_batch(min_height, max_height, now)
    }

    pub fn finish_deferred_batch(&self, id: u64, retry: bool) {
        self.admission.finish_deferred_batch(id, retry);
        self.notify_deferred();
    }

    /// Access the Chain's admission policy for other services.
    pub fn admission(&self) -> &C::Admission {
        &self.admission
    }
}
