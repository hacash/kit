//! Run intrinsic, parent-dependent and post-execution checks on a candidate block.

use base::action::ActionConf;
use base::consensus::{BlockHistory, MintParams};
use base::state::StateRead;
use base::types::{calculate_mrklroot, BlockPkgView, BlockRef, TxProtocol as _, TxSign};
use base::upgrade::UpgradeFlags;
use sys::Rerr;

use super::BlockValidator;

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
            hashes.push(tx.hash());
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
