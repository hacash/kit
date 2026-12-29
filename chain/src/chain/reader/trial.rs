//! Pending transactions accumulate under a single canonical parent.

use std::sync::Arc;

use ::engine::state::ParentBind;
use ::engine::{Trial, TrialOutcome};
use base::consensus::BlockHistory;
use base::types::BlockHeader;
use field::Address;
use sys::{errc, Ret};

use super::{check_codec_origin, ChainConfig, ChainReader, ChainTx, NetworkTx, TxPrecheck};
use crate::fork_tree::HeadPosition;

/// A result checked against the canonical head and stable root at the
/// end of the read. Consumers can compare `head_epoch` with a later head.
#[derive(Debug)]
pub struct HeadTrial<T> {
    pub parent: ParentBind,
    pub head_epoch: u64,
    pub result: T,
}

impl<T> HeadTrial<T> {
    pub fn position(&self) -> HeadPosition {
        HeadPosition {
            parent: self.parent,
            head_epoch: self.head_epoch,
        }
    }
}

/// Private pending state for one canonical parent. Accepted transactions
/// accumulate here, while rejected transactions leave it unchanged.
pub struct PendingTrial<'a, C: ChainConfig> {
    trial: Trial<'a, C::Engine>,
    parent: ParentBind,
    origin: &'a Arc<()>,
    failure: Option<sys::Error>,
}

impl<C: ChainConfig> PendingTrial<'_, C> {
    pub fn parent(&self) -> ParentBind {
        self.parent
    }

    pub fn height(&self) -> u64 {
        self.trial.height()
    }

    pub fn try_tx(&mut self, tx: &NetworkTx<C>) -> Ret<TrialOutcome> {
        if let Err(error) = check_codec_origin(self.origin, &tx.origin) {
            if self.failure.is_none() {
                self.failure = Some(error);
            }
        }
        self.try_ref(&tx.tx)
    }

    pub fn try_ref(&mut self, tx: &ChainTx<C>) -> Ret<TrialOutcome> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let result = self.trial.try_tx(tx);
        if let Err(error) = &result {
            self.failure = Some(error.clone());
        }
        result
    }
}

impl<C: ChainConfig> ChainReader<C> {
    pub fn precheck_network_tx(&self, tx: &NetworkTx<C>) -> Ret<TxPrecheck> {
        check_codec_origin(&self.codec.origin, &tx.origin)?;
        self.live()?.read_head_tip(|head| {
            let height = head.height.checked_add(1).ok_or_else(|| {
                errc(
                    "chain_height_overflow",
                    "selected head has no next block height",
                )
            })?;
            self.precheck_at(&tx.tx, height)
        })
    }

    /// Execute against a disposable draft of the selected head's next block.
    /// Work runs outside the writer and tree locks. Publish any effect only
    /// after this function returns successfully.
    pub fn with_head_trial<T>(
        &self,
        author: Option<Address>,
        now: u64,
        work: impl FnOnce(&mut PendingTrial<'_, C>) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.with_block_trial(author, now, |trial, _, _, _| work(trial))
    }

    /// Run a disposable next-block trial with its parent header and history
    /// from the same captured canonical view.
    pub fn with_block_trial<T>(
        &self,
        author: Option<Address>,
        now: u64,
        work: impl FnOnce(
            &mut PendingTrial<'_, C>,
            HeadPosition,
            &BlockHeader,
            &dyn BlockHistory,
        ) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.with_candidate_trial(author, now, None, work)
    }

    /// A supplied prelude determines the author and runs on this same snapshot.
    pub fn with_candidate_trial<T>(
        &self,
        author: Option<Address>,
        now: u64,
        prelude: Option<&ChainTx<C>>,
        work: impl FnOnce(
            &mut PendingTrial<'_, C>,
            HeadPosition,
            &BlockHeader,
            &dyn BlockHistory,
        ) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.live()?.read_head(|head| {
            let position = head.head_position();
            let HeadPosition { parent, head_epoch } = position;
            let mut trial = PendingTrial {
                trial: match prelude {
                    Some(tx) => {
                        self.codec
                            .engine
                            .begin_candidate_trial(head.snapshot(), tx, now)?
                    }
                    None => self
                        .codec
                        .engine
                        .begin_trial(head.snapshot(), author, now)?,
                },
                parent,
                origin: &self.codec.origin,
                failure: None,
            };
            let result = work(&mut trial, position, head.header(), &head.history());
            if let Some(error) = trial.failure {
                return Err(error);
            }
            Ok(HeadTrial {
                parent,
                head_epoch,
                result: result?,
            })
        })
    }
}
