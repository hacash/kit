//! Chain-specific pool admission, candidate selection and maintenance hooks.

use chain::{ChainConfig, ChainTx, HeadPosition, ParentBind};
use field::{Address, Hash};
use sys::{Rerr, Ret};
use txpool::TxGroupId;

pub trait PoolPolicy<C: ChainConfig>: Send + Sync {
    fn group(&self, tx: &ChainTx<C>) -> Ret<TxGroupId>;

    fn minimum_fee_purity(&self) -> u64 {
        0
    }

    fn trial_author(&self) -> Option<Address> {
        None
    }

    fn checked(&self, _tx: &ChainTx<C>, _head: HeadPosition, _now: u64) -> Rerr {
        Ok(())
    }

    fn can_remove_after_recheck(&self, _tx: &ChainTx<C>) -> bool {
        true
    }

    fn filter_candidates(
        &self,
        _group: TxGroupId,
        _parent: ParentBind,
        _tx: &ChainTx<C>,
    ) -> Ret<bool> {
        Ok(true)
    }

    fn recheck_interval(&self, _group: TxGroupId) -> Option<u64> {
        None
    }

    fn should_prune(
        &self,
        _group: TxGroupId,
        _previous: Option<HeadPosition>,
        _current: HeadPosition,
    ) -> bool {
        false
    }

    fn prune(
        &self,
        _group: TxGroupId,
        _current: HeadPosition,
        _txs: &[ChainTx<C>],
    ) -> Ret<Vec<(Hash, Hash)>> {
        Ok(Vec::new())
    }

    fn ready_group(&self) -> Option<TxGroupId> {
        None
    }

    fn filter_peer_ready(
        &self,
        _group: TxGroupId,
        _parent: ParentBind,
        _tx: &ChainTx<C>,
    ) -> Ret<bool> {
        Ok(true)
    }
}
