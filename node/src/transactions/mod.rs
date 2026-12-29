//! Admission, maintenance and packing over an injected transaction pool.

use std::sync::{Arc, Mutex};

use chain::{ChainConfig, ChainTx, HeadTrial, TrialOutcome};
use field::Address;
use sys::{errc, Rerr, Ret};
use txpool::{StoreOutcome, TxPool};

use crate::network::{ExtensionObject, NoExtension};
use crate::{unix_now, HeadChanges, LocalChain};

mod maintenance;
mod packing;
mod policy;
mod submit;

pub use packing::{PackOptions, PackedTransactions, PackingGroup};
pub use policy::PoolPolicy;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubmissionMode {
    LocalOnly,
    Relay,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxSubmission {
    pub stored: StoreOutcome,
    /// Relay is independent of retention for an otherwise admissible tx.
    pub relay: bool,
}

/// Share this handle between network admission, local submission, queries and
/// a packer. A miner consumes a candidate list without draining the pool.
pub struct NodeTransactions<C: ChainConfig, X: ExtensionObject = NoExtension> {
    chain: Arc<LocalChain<C, X>>,
    pool: Arc<dyn TxPool<C::Engine>>,
    policy: Arc<dyn PoolPolicy<C>>,
    max_tx_bytes: usize,
    maintenance: Mutex<()>,
    maintained: HeadChanges,
}

impl<C: ChainConfig, X: ExtensionObject> NodeTransactions<C, X> {
    pub(crate) fn new(
        chain: Arc<LocalChain<C, X>>,
        pool: Arc<dyn TxPool<C::Engine>>,
        policy: Arc<dyn PoolPolicy<C>>,
        max_tx_bytes: usize,
    ) -> Self {
        Self {
            chain,
            pool,
            policy,
            max_tx_bytes,
            maintenance: Mutex::new(()),
            maintained: HeadChanges::default(),
        }
    }

    /// Latest checkpoint with completed pool maintenance.
    pub fn maintained_heads(&self) -> HeadChanges {
        self.maintained.clone()
    }

    pub fn pool(&self) -> &dyn TxPool<C::Engine> {
        self.pool.as_ref()
    }

    pub fn minimum_fee_purity(&self) -> u64 {
        self.policy.minimum_fee_purity()
    }

    pub fn trial_author(&self) -> Option<Address> {
        self.policy.trial_author()
    }

    /// Use the same candidate author as pool admission, without pool or relay effects.
    pub fn preflight(&self, tx: &ChainTx<C>, now: u64) -> Ret<HeadTrial<TrialOutcome>> {
        self.preview_transaction(tx, self.policy.trial_author(), now)
    }

    pub fn preview_transaction(
        &self,
        tx: &ChainTx<C>,
        author: Option<Address>,
        now: u64,
    ) -> Ret<HeadTrial<TrialOutcome>> {
        self.check_size(tx)?;
        let trial = self.try_transaction(tx, author, now)?;
        if self.chain.writer()?.checkpointed_head_position()? != trial.position() {
            return Err(errc(
                "node_tx_stale_head",
                "canonical head changed during transaction trial",
            ));
        }
        Ok(trial)
    }

    fn try_transaction(
        &self,
        tx: &ChainTx<C>,
        author: Option<Address>,
        now: u64,
    ) -> Ret<HeadTrial<TrialOutcome>> {
        self.chain
            .reader()
            .with_head_trial(author, now, |draft| draft.try_ref(tx))
    }

    fn check_size(&self, tx: &ChainTx<C>) -> Rerr {
        if tx.bytes().len() > self.max_tx_bytes {
            return Err(errc(
                "node_tx_limit",
                "transaction exceeds ingress byte limit",
            ));
        }
        Ok(())
    }

    pub(crate) fn chain(&self) -> &LocalChain<C, X> {
        &self.chain
    }

    pub(crate) fn peer_ready_transaction(&self) -> Ret<Option<ChainTx<C>>> {
        let Some(group) = self.policy.ready_group() else {
            return Ok(None);
        };
        let Some(config) = self.pool.groups().iter().find(|config| config.id == group) else {
            return Ok(None);
        };
        let entries = self.pool.candidates(group, config.max_transactions)?;
        if entries.is_empty() {
            return Ok(None);
        }
        let selected = self.chain.reader().with_head_trial(
            self.policy.trial_author(),
            unix_now(),
            |draft| {
                for entry in &entries {
                    if self
                        .policy
                        .filter_peer_ready(group, draft.parent(), entry)?
                        && matches!(draft.try_ref(entry)?, TrialOutcome::Applied(_))
                    {
                        return Ok(Some(entry.clone()));
                    }
                }
                Ok(None)
            },
        )?;
        let writer = self.chain.writer()?;
        if selected.position() != writer.checkpointed_head_position()? {
            return Ok(None);
        }
        Ok(selected.result)
    }
}

impl<C: ChainConfig, X: ExtensionObject> Drop for NodeTransactions<C, X> {
    fn drop(&mut self) {
        self.maintained.close();
    }
}
