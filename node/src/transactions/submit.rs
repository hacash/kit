//! Precheck and try a transaction at a pinned head, then apply pool and relay policy.

use super::{NodeTransactions, SubmissionMode, TxSubmission};
use crate::network::ExtensionObject;
use base::types::{MempoolPolicy, TxProtocol};
use chain::{ChainConfig, ChainTx, HeadPosition, TrialOutcome};
use sys::{errc, Ret};
use txpool::StoreOutcome;

impl<C: ChainConfig, X: ExtensionObject> NodeTransactions<C, X> {
    pub fn submit_transaction(
        &self,
        tx: &ChainTx<C>,
        mode: SubmissionMode,
        now: u64,
    ) -> Ret<TxSubmission> {
        self.submit_transaction_inner(None, tx, mode, now)
    }

    /// Submit a transaction only against the canonical head used to prepare it.
    pub fn submit_transaction_at(
        &self,
        expected: HeadPosition,
        tx: &ChainTx<C>,
        mode: SubmissionMode,
        now: u64,
    ) -> Ret<TxSubmission> {
        self.submit_transaction_inner(Some(expected), tx, mode, now)
    }

    fn submit_transaction_inner(
        &self,
        expected: Option<HeadPosition>,
        tx: &ChainTx<C>,
        mode: SubmissionMode,
        now: u64,
    ) -> Ret<TxSubmission> {
        let _hold = self.chain.hold_write()?;
        let stale = || {
            errc(
                if expected.is_some() {
                    chain::codes::READ_HEAD_CHANGED
                } else {
                    "node_tx_stale_head"
                },
                "canonical head changed during transaction admission",
            )
        };
        if let Some(expected) = expected {
            if self.chain.reader().checkpointed_head_position()? != expected {
                return Err(stale());
            }
        }
        self.check_size(tx)?;
        let permission = tx.tx().mempool_policy();
        if matches!(permission, MempoolPolicy::Forbidden)
            || (matches!(permission, MempoolPolicy::OnlyLocal) && mode == SubmissionMode::Relay)
        {
            return Err(errc(
                "node_tx_policy",
                "transaction mempool policy forbids this submission",
            ));
        }
        if tx.fee_purity() < self.policy.minimum_fee_purity() {
            return Err(errc(
                "node_tx_fee",
                "transaction fee purity is below the configured floor",
            ));
        }
        let duplicate = || {
            Ok(TxSubmission {
                stored: StoreOutcome::Duplicate,
                relay: false,
            })
        };
        if self
            .pool
            .get(&tx.id())?
            .is_some_and(|known| known.hash() == tx.hash())
        {
            return duplicate();
        }
        let group = self.policy.group(tx)?;
        let preview = self.try_transaction(tx, self.policy.trial_author(), now)?;
        let head = preview.position();
        if expected.is_some_and(|expected| expected != head) {
            return Err(stale());
        }
        if let TrialOutcome::Rejected(error) = preview.result {
            return Err(error);
        }
        let writer = self.chain.writer()?;
        if writer.checkpointed_head_position()? != head {
            return Err(stale());
        }
        if self
            .pool
            .get(&tx.id())?
            .is_some_and(|known| known.hash() == tx.hash())
        {
            return duplicate();
        }
        self.policy.checked(tx, head, now)?;
        let stored = self.pool.insert(group, tx.clone())?;
        Ok(TxSubmission {
            stored,
            relay: mode == SubmissionMode::Relay && stored != StoreOutcome::Duplicate,
        })
    }
}
