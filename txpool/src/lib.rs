#![forbid(unsafe_code)]

//! Store grouped pending transactions behind [`TxPool`].
//! [`MemTxPool`] implements ordering, capacity and replacement. Node owns
//! precheck, relay decisions and revalidation after a change of head.

use base::{ProtocolTypes, TxRefOf};
use field::Hash;
use sys::Ret;

mod memory;
pub use memory::MemTxPool;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TxGroupId(pub u16);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxOrdering {
    FeePurity,
    Fee,
    Fifo,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupConfig {
    pub id: TxGroupId,
    pub ordering: TxOrdering,
    pub max_transactions: usize,
    pub max_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolRejection {
    Capacity,
    UnderpricedReplacement,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreOutcome {
    Stored,
    Replaced,
    Duplicate,
    NotStored(PoolRejection),
}

pub trait TxPool<P: ProtocolTypes>: Send + Sync {
    fn groups(&self) -> &[GroupConfig];
    fn count(&self, group: TxGroupId) -> Ret<usize>;
    fn is_empty(&self) -> Ret<bool>;
    fn get(&self, tx_id: &Hash) -> Ret<Option<TxRefOf<P>>>;
    fn first(&self, group: TxGroupId) -> Ret<Option<TxRefOf<P>>>;
    /// Return candidates in priority order, preserving arrival order on ties.
    fn candidates(&self, group: TxGroupId, limit: usize) -> Ret<Vec<TxRefOf<P>>>;
    /// Select in priority order. The predicate must not reenter the pool.
    fn candidates_matching(
        &self,
        group: TxGroupId,
        limit: usize,
        matches: &dyn Fn(&TxRefOf<P>) -> bool,
    ) -> Ret<Vec<TxRefOf<P>>> {
        Ok(self
            .candidates(group, usize::MAX)?
            .into_iter()
            .filter(matches)
            .take(limit)
            .collect())
    }
    /// Page by transaction ID, excluding the supplied cursor.
    fn page(&self, after: Option<Hash>, limit: usize) -> Ret<Vec<TxRefOf<P>>>;
    /// A full FIFO group cannot evict an equally ranked older transaction.
    fn insert(&self, group: TxGroupId, tx: TxRefOf<P>) -> Ret<StoreOutcome>;
    fn remove(&self, ids: &[Hash]) -> Ret<usize>;
    /// Remove only matching `(id, hash)` versions.
    fn remove_if_current(&self, versions: &[(Hash, Hash)]) -> Ret<usize>;
}
