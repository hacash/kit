//! Deterministic block validation and local admission interfaces for Chain.

#[cfg(feature = "execute")]
use std::sync::Arc;

use base::action::ActionConf;
use base::consensus::{BlockHistory, MintParams};
use base::state::StateRead;
use base::types::{
    calculate_mrklroot, BlockHeader, BlockPkgView, BlockRef, TxProtocol as _, TxSign,
};
use base::upgrade::UpgradeFlags;
use sys::{Rerr, Ret};

/// Deterministic validation rules. The full candidate path calls each stage
/// once and returns on the first failure.
/// - `validate_stateless`: early intrinsic + deterministic structure.
/// - `validate_block_time`: after parent linkage and before transaction timestamps.
/// - `validate_against_parent`: after structure, time and Merkle checks, the
///   mainnet ASERT/difficulty/coinbase checks (history is the candidate
///   parent's branch). `validation_time` is caller-injected; implementations
///   must not read the clock.
/// - `verify_after_state`: deterministic consensus rules on the executed state.
pub trait BlockValidator<A, T0>: Send + Sync {
    fn validate_stateless(&self, block: &BlockRef<A, T0>, mint: &MintParams) -> Rerr;

    /// Deterministic rules for a historical block. Chains with a historical
    /// exception must authenticate the block before applying it.
    fn validate_archive_stateless(&self, block: &BlockRef<A, T0>, mint: &MintParams) -> Rerr {
        self.validate_stateless(block, mint)
    }

    /// The chain controls timestamp ordering and admissible clock skew.
    /// The supplied clock is fixed for this validation attempt.
    fn validate_block_time(
        &self,
        header: &BlockHeader,
        parent: &BlockHeader,
        validation_time: u64,
    ) -> Rerr;

    fn validate_against_parent(
        &self,
        block: &BlockRef<A, T0>,
        parent: &dyn BlockPkgView,
        history: &dyn BlockHistory,
        validation_time: u64,
        flags: UpgradeFlags,
    ) -> Rerr;

    fn verify_after_state(
        &self,
        block: &BlockRef<A, T0>,
        new_state: &dyn StateRead,
        parent_state: &dyn StateRead,
    ) -> Rerr;
}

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

/// A chain with no additional, local admission policy. Consensus checks still
/// run through the configured block validator and execution engine.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoAdmission;

impl<B> AdmissionHooks<B> for NoAdmission {}

/// Consensus checks that can run independently of block execution or storage.
/// Every parent check takes history pinned to the supplied parent's branch.
pub struct BlockValidation<V> {
    validator: V,
    mint_params: MintParams,
}

impl<V> BlockValidation<V> {
    pub fn new(validator: V, mint_params: MintParams) -> Self {
        Self {
            validator,
            mint_params,
        }
    }

    /// Early intrinsic + deterministic structure checks. Reads nothing
    /// parental, calls no hooks.
    pub fn validate_stateless<A, T0>(&self, block: &BlockRef<A, T0>) -> Rerr
    where
        V: BlockValidator<A, T0>,
    {
        self.validate_intrinsic(block)?;
        self.validator.validate_stateless(block, &self.mint_params)
    }

    #[cfg(feature = "execute")]
    pub(crate) fn validate_archive_stateless<A, T0>(&self, block: &BlockRef<A, T0>) -> Rerr
    where
        V: BlockValidator<A, T0>,
    {
        self.validate_intrinsic(block)?;
        self.validator
            .validate_archive_stateless(block, &self.mint_params)
    }

    fn validate_intrinsic<A, T0>(&self, block: &BlockRef<A, T0>) -> Rerr {
        let mint = &self.mint_params;
        let blk = block.block();
        // The version gate + intro re-encode equality are implicit: decode
        // (read_intro) rejects foreign versions and the sealed hash was
        // computed over the decoded intro image.
        // Old check_intrinsic: tx count, then wire size (max payload plus
        // the fixed header allowance).
        if mint.max_block_txs > 0 && blk.txs.len() > mint.max_block_txs {
            return Err(sys::errf!(
                "block tx count {} exceeds max {}",
                blk.txs.len(),
                mint.max_block_txs
            ));
        }
        let wire_len = block.bytes().len();
        if mint.max_block_size > 0 && wire_len > mint.max_block_size.saturating_add(100) {
            return Err(sys::errf!(
                "block wire size {} exceeds max payload {} plus header allowance",
                wire_len,
                mint.max_block_size
            ));
        }
        Ok(())
    }

    /// Late structure, time (injected `validation_time`), Merkle, parent
    /// link and deterministic parent rules (mainnet ASERT — exactly once).
    /// No arrive/admission/before/after hooks here.
    pub fn validate_parent<A, T0>(
        &self,
        block: &BlockRef<A, T0>,
        parent: &dyn BlockPkgView,
        history: &dyn BlockHistory,
        validation_time: u64,
        flags: UpgradeFlags,
    ) -> Rerr
    where
        A: ActionConf,
        T0: TxSign,
        V: BlockValidator<A, T0>,
    {
        let mint = &self.mint_params;
        let blk = block.block();
        let header = &blk.header;
        let txs = &blk.txs;
        // Layout (old verify_block).
        if txs.is_empty() {
            return Err(sys::errf!(
                "block has no transactions; a prelude transaction is required"
            ));
        }
        if header.tx_count as usize != txs.len() {
            return Err(sys::errf!(
                "block tx count says {} but {} transactions were decoded",
                header.tx_count,
                txs.len()
            ));
        }
        if !txs[0].tx().is_block_prelude() {
            return Err(sys::errf!(
                "block first transaction must be a prelude transaction"
            ));
        }
        // Linkage.
        if header.prev_hash != parent.hash() {
            return Err(sys::errf!(
                "block prev hash {:?} does not match parent {:?}",
                header.prev_hash,
                parent.hash()
            ));
        }
        if header.height != parent.header().height.saturating_add(1) {
            return Err(sys::errf!(
                "block height {} does not extend parent height {}",
                header.height,
                parent.header().height
            ));
        }
        self.validator
            .validate_block_time(header, parent.header(), validation_time)?;
        // Per-transaction layout + size + Merkle.
        let prelude_ty = txs[0].tx().ty();
        let mut hashes = Vec::with_capacity(txs.len());
        let mut total_size = 0usize;
        for (idx, tx) in txs.iter().enumerate() {
            if idx > 0 {
                if tx.tx().is_block_prelude() {
                    return Err(sys::errf!(
                        "prelude transaction cannot appear at index {}",
                        idx
                    ));
                }
                if tx.tx().ty() == prelude_ty {
                    return Err(sys::errf!(
                        "tx({}) must not repeat the prelude type {}",
                        idx,
                        prelude_ty
                    ));
                }
                // The action-count and tx-timestamp wire facts are decode
                // invariants of the base codec (the count IS the decoded
                // list); the tx timestamp is checked here.
                if tx.tx().timestamp().value() > validation_time {
                    return Err(sys::errf!(
                        "tx({}) timestamp {} is in the future (now {})",
                        idx,
                        tx.tx().timestamp().value(),
                        validation_time
                    ));
                }
            }
            let size = tx.bytes().len();
            total_size += size;
            if mint.max_tx_size > 0 && size > mint.max_tx_size {
                return Err(sys::errf!(
                    "tx({}) size {} exceeds max {}",
                    idx,
                    size,
                    mint.max_tx_size
                ));
            }
            hashes.push(tx.hash_with_fee());
        }
        if mint.max_block_size > 0 && total_size > mint.max_block_size {
            return Err(sys::errf!(
                "block transaction payload {} exceeds max {}",
                total_size,
                mint.max_block_size
            ));
        }
        if calculate_mrklroot(&hashes) != header.mrkl_root {
            return Err(sys::errf!(
                "block merkle root does not match its transactions"
            ));
        }
        self.validator
            .validate_against_parent(block, parent, history, validation_time, flags)
    }

    /// Validate the tentative state before the chain accepts the candidate.
    pub fn verify_after_state<A, T0>(
        &self,
        block: &BlockRef<A, T0>,
        new_state: &dyn StateRead,
        parent_state: &dyn StateRead,
    ) -> Rerr
    where
        V: BlockValidator<A, T0>,
    {
        self.validator
            .verify_after_state(block, new_state, parent_state)
    }
}
