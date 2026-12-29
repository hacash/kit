//! Chain-local admission callbacks. Deferral is separate from consensus validity.

use base::consensus::BlockHistory;
use base::state::StateRead;
use base::types::BlockPkgView;
use sys::{Rerr, Ret};

use super::{AdmissionBlock, AdmissionDecision, AdmissionDeferral, DeferredBatch};

/// Admission rules can read and update local records. The Chain selects
/// the phase order and passes the appropriate `fast_sync` flag.
pub trait AdmissionHooks<B>: Send + Sync {
    /// Whether this policy requires background deferred admission retries.
    const SUPPORTS_DEFERRAL: bool = false;

    /// Live arrival receives history pinned to the canonical head at ingress.
    fn arrive(
        &self,
        _block: &AdmissionBlock<B>,
        _fast_sync: bool,
        _now: u64,
        _canonical_history: Option<&dyn BlockHistory>,
    ) -> Rerr {
        Ok(())
    }

    /// A downloaded tip has been accepted and checkpointed. Local replay
    /// has no network receipt time and must never synthesize this callback.
    fn accepted_network_tip(&self, _block: &B, _received_at: u64) {}

    fn admission(
        &self,
        _block: &AdmissionBlock<B>,
        _fast_sync: bool,
        _now: u64,
    ) -> Ret<AdmissionDecision> {
        Ok(AdmissionDecision::Accept)
    }

    /// A live block with an unavailable parent can be held only if the
    /// policy already knows that parent as a deferred block.
    fn defer_orphan(
        &self,
        _block: &AdmissionBlock<B>,
        _now: u64,
    ) -> Ret<Option<AdmissionDeferral>> {
        Ok(None)
    }

    fn before_execute(
        &self,
        _block: &AdmissionBlock<B>,
        _parent: &dyn BlockPkgView,
        _history: &dyn BlockHistory,
        _fast_sync: bool,
    ) -> Rerr {
        Ok(())
    }

    fn after_execute(
        &self,
        _block: &AdmissionBlock<B>,
        _new_state: &dyn StateRead,
        _parent_state: &dyn StateRead,
        _fast_sync: bool,
        _now: u64,
    ) -> Ret<AdmissionDecision> {
        Ok(AdmissionDecision::Accept)
    }

    /// Earliest local deadline among batches available for retry.
    fn next_deferred_at(&self) -> Option<std::time::Instant> {
        None
    }

    /// Extract one ready batch whose root lies in the live attachment window.
    fn take_deferred_batch(
        &self,
        _min_height: u64,
        _max_height: u64,
        _now: u64,
    ) -> Ret<Option<DeferredBatch<B>>> {
        Ok(None)
    }

    /// Drop any retry permission. Keep the batch when the attempt could not
    /// finish because of a transient runtime failure.
    fn finish_deferred_batch(&self, _id: u64, _retry: bool) {}
}
