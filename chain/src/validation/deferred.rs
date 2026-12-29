//! Keep a held block bound to the chain that accepted it and schedule a later decision.

#[cfg(feature = "execute")]
use std::sync::Arc;

use super::AdmissionHooks;

/// A locally held block may be submitted again after the policy releases it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionDeferral {
    pub id: u64,
    /// Estimated Unix retry time for callers. Local scheduling uses a monotonic deadline.
    pub retry_at: u64,
    pub reason: String,
}

/// A typed admission candidate. Cloning a live candidate retains the block
/// and its originating Chain for a later retry.
#[derive(Clone)]
pub struct AdmissionBlock<B> {
    block: B,
    #[cfg(feature = "execute")]
    origin: Option<Arc<()>>,
}

impl<B> AdmissionBlock<B> {
    /// A candidate for offline evaluation. It cannot be submitted as a live retry.
    pub fn unbound(block: B) -> Self {
        Self {
            block,
            #[cfg(feature = "execute")]
            origin: None,
        }
    }

    pub fn block(&self) -> &B {
        &self.block
    }

    #[cfg(feature = "execute")]
    pub(crate) fn bound(block: B, origin: &Arc<()>) -> Self {
        Self {
            block,
            origin: Some(Arc::clone(origin)),
        }
    }

    #[cfg(feature = "execute")]
    pub(crate) fn belongs_to(&self, origin: &Arc<()>) -> bool {
        self.origin
            .as_ref()
            .is_some_and(|candidate_origin| Arc::ptr_eq(candidate_origin, origin))
    }

    #[cfg(feature = "execute")]
    pub(crate) fn into_block(self) -> B {
        self.block
    }
}

/// Candidates for a single admission retry, in policy order. A candidate
/// contains its blocks in parent-first order and may share a prefix with others.
pub struct DeferredBatch<B> {
    pub id: u64,
    pub candidates: Vec<Vec<AdmissionBlock<B>>>,
}

/// Host admission decision, at either of the policy decision stages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdmissionDecision {
    Accept,
    /// The message is diagnostic only.
    Reject(String),
    Defer(AdmissionDeferral),
}

/// A chain with no additional, local admission policy. Consensus checks still
/// run through the configured block validator and execution engine.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoAdmission;

impl<B> AdmissionHooks<B> for NoAdmission {}
