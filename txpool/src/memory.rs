use std::cmp::Ordering;
use std::collections::{btree_map::Entry, BTreeMap, HashSet};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::{Mutex, MutexGuard};

use base::types::TxProtocol;
use base::{ProtocolTypes, TxRefOf};
use field::Hash;
use sys::{errc, Ret};

use crate::{GroupConfig, PoolRejection, StoreOutcome, TxGroupId, TxOrdering, TxPool};

pub struct MemTxPool<P: ProtocolTypes> {
    configs: Vec<GroupConfig>,
    state: Mutex<PoolState<P>>,
}

struct PoolState<P: ProtocolTypes> {
    groups: BTreeMap<TxGroupId, Group<P>>,
    entries: BTreeMap<Hash, (TxGroupId, TxRefOf<P>)>,
}

impl<P: ProtocolTypes> PoolState<P> {
    fn group(&self, id: TxGroupId) -> Ret<&Group<P>> {
        self.groups
            .get(&id)
            .ok_or_else(|| errc("txpool_group", "unknown transaction group"))
    }
}

struct Group<P: ProtocolTypes> {
    config: GroupConfig,
    entries: Vec<TxRefOf<P>>,
    bytes: usize,
}

impl<P: ProtocolTypes> Group<P> {
    fn index_of(&self, tx: &TxRefOf<P>) -> usize {
        let tx_id = tx.id();
        let start = if self.config.ordering == TxOrdering::Fifo {
            0
        } else {
            self.entries.partition_point(|other| {
                rank::<P>(self.config.ordering, other, tx) == Ordering::Greater
            })
        };
        start
            + self.entries[start..]
                .iter()
                .position(|item| item.id() == tx_id)
                .expect("indexed transaction")
    }

    fn insertion_index(&self, tx: &TxRefOf<P>) -> usize {
        if self.config.ordering == TxOrdering::Fifo {
            return self.entries.len();
        }
        // The group is descending. Insert after all equal bids to preserve arrival order.
        self.entries.partition_point(|other| {
            rank::<P>(self.config.ordering, tx, other) != Ordering::Greater
        })
    }

    /// Plan tail evictions without changing either index on a capacity rejection.
    fn fit(
        &self,
        tx: &TxRefOf<P>,
        size: usize,
        old_index: Option<usize>,
    ) -> Option<(usize, usize)> {
        let old_size = old_index.map_or(0, |i| self.entries[i].bytes().len());
        let mut bytes = (self.bytes - old_size) as u128 + size as u128;
        let mut count = self.entries.len() + usize::from(old_index.is_none());
        let mut tails = self.entries.iter().enumerate().rev();
        let mut evict = 0;
        while count > self.config.max_transactions || bytes > self.config.max_bytes as u128 {
            let (i, tail) = tails.next()?;
            if Some(i) == old_index {
                continue;
            }
            if rank::<P>(self.config.ordering, tx, tail) != Ordering::Greater {
                return None;
            }
            count -= 1;
            bytes -= tail.bytes().len() as u128;
            evict += 1;
        }
        Some((evict, bytes as usize))
    }
}

impl<P: ProtocolTypes> MemTxPool<P> {
    pub fn new(configs: Vec<GroupConfig>) -> Ret<Self> {
        let mut groups = BTreeMap::new();
        for config in &configs {
            if config.max_transactions == 0 || config.max_bytes == 0 {
                return Err(errc("txpool_config", "group limits must be positive"));
            }
            if groups
                .insert(
                    config.id,
                    Group {
                        config: *config,
                        entries: Vec::new(),
                        bytes: 0,
                    },
                )
                .is_some()
            {
                return Err(errc("txpool_config", "duplicate transaction group"));
            }
        }
        if groups.is_empty() {
            return Err(errc(
                "txpool_config",
                "at least one transaction group is required",
            ));
        }
        Ok(Self {
            configs,
            state: Mutex::new(PoolState {
                groups,
                entries: BTreeMap::new(),
            }),
        })
    }

    fn lock(&self) -> Ret<MutexGuard<'_, PoolState<P>>> {
        self.state
            .lock()
            .map_err(|_| errc("txpool_lock", "transaction pool lock poisoned"))
    }

    fn remove_matching(
        &self,
        ids: impl ExactSizeIterator<Item = (Hash, Option<Hash>)>,
    ) -> Ret<usize> {
        let mut state = self.lock()?;
        let PoolState { groups, entries } = &mut *state;
        // A short maintenance page is cheaper to remove directly than to
        // hash every entry in a large group. Bound repeated vector shifts.
        const DIRECT_REMOVAL_LIMIT: usize = 16;
        let direct = ids.len() <= DIRECT_REMOVAL_LIMIT;
        let mut pending = BTreeMap::<TxGroupId, HashSet<Hash>>::new();
        let mut removed = 0;
        for (tx_id, expected) in ids {
            let Entry::Occupied(entry) = entries.entry(tx_id) else {
                continue;
            };
            if expected.is_some_and(|hash| hash != entry.get().1.hash()) {
                continue;
            }
            // Remove from the ID index immediately so duplicates count only once.
            let (id, tx) = entry.remove();
            let group = groups.get_mut(&id).expect("configured group");
            group.bytes -= tx.bytes().len();
            if direct {
                group.entries.remove(group.index_of(&tx));
            } else {
                pending.entry(id).or_default().insert(tx_id);
            }
            removed += 1;
        }
        // Compact each affected priority list just once, retaining its order.
        for (id, deleted) in pending {
            let group = groups.get_mut(&id).expect("configured group");
            group.entries.retain(|tx| !deleted.contains(&tx.id()));
        }
        Ok(removed)
    }
}

impl<P: ProtocolTypes> TxPool<P> for MemTxPool<P> {
    fn groups(&self) -> &[GroupConfig] {
        &self.configs
    }

    fn count(&self, group: TxGroupId) -> Ret<usize> {
        Ok(self.lock()?.group(group)?.entries.len())
    }

    fn is_empty(&self) -> Ret<bool> {
        Ok(self.lock()?.entries.is_empty())
    }

    fn get(&self, tx_id: &Hash) -> Ret<Option<TxRefOf<P>>> {
        Ok(self.lock()?.entries.get(tx_id).map(|(_, tx)| tx.clone()))
    }

    fn first(&self, group: TxGroupId) -> Ret<Option<TxRefOf<P>>> {
        Ok(self.lock()?.group(group)?.entries.first().cloned())
    }

    fn candidates(&self, group: TxGroupId, limit: usize) -> Ret<Vec<TxRefOf<P>>> {
        Ok(self
            .lock()?
            .group(group)?
            .entries
            .iter()
            .take(limit)
            .cloned()
            .collect())
    }

    fn candidates_matching(
        &self,
        group: TxGroupId,
        limit: usize,
        matches: &dyn Fn(&TxRefOf<P>) -> bool,
    ) -> Ret<Vec<TxRefOf<P>>> {
        Ok(self
            .lock()?
            .group(group)?
            .entries
            .iter()
            .filter(|tx| matches(tx))
            .take(limit)
            .cloned()
            .collect())
    }

    fn page(&self, after: Option<Hash>, limit: usize) -> Ret<Vec<TxRefOf<P>>> {
        let start = after.map_or(Unbounded, Excluded);
        Ok(self
            .lock()?
            .entries
            .range((start, Unbounded))
            .take(limit)
            .map(|(_, (_, tx))| tx.clone())
            .collect())
    }

    fn insert(&self, group_id: TxGroupId, tx: TxRefOf<P>) -> Ret<StoreOutcome> {
        let size = tx.bytes().len();
        let tx_id = tx.id();
        let mut state = self.lock()?;
        let PoolState { groups, entries } = &mut *state;
        let existing = entries.get(&tx_id);
        let replaced = existing.is_some();
        let group = groups
            .get_mut(&group_id)
            .ok_or_else(|| errc("txpool_group", "unknown transaction group"))?;
        if let Some((old_group, old)) = existing {
            if *old_group != group_id {
                return Err(errc(
                    "txpool_group",
                    "transaction replacement changed groups",
                ));
            }
            if old.hash() == tx.hash() {
                return Ok(StoreOutcome::Duplicate);
            }
            if rank::<P>(group.config.ordering, &tx, old) != Ordering::Greater {
                return Ok(StoreOutcome::NotStored(
                    PoolRejection::UnderpricedReplacement,
                ));
            }
        }
        let old_index = existing.map(|(_, old)| group.index_of(old));
        let Some((evict, bytes)) = group.fit(&tx, size, old_index) else {
            return Ok(StoreOutcome::NotStored(PoolRejection::Capacity));
        };
        if let Some(index) = old_index {
            group.entries.remove(index);
        }
        for _ in 0..evict {
            let tail = group.entries.pop().expect("calculated tail");
            entries.remove(&tail.id());
        }
        let index = group.insertion_index(&tx);
        group.entries.insert(index, tx.clone());
        group.bytes = bytes;
        entries.insert(tx_id, (group_id, tx));
        Ok(if replaced {
            StoreOutcome::Replaced
        } else {
            StoreOutcome::Stored
        })
    }

    fn remove(&self, ids: &[Hash]) -> Ret<usize> {
        self.remove_matching(ids.iter().map(|tx_id| (*tx_id, None)))
    }

    fn remove_if_current(&self, versions: &[(Hash, Hash)]) -> Ret<usize> {
        self.remove_matching(versions.iter().map(|(tx_id, hash)| (*tx_id, Some(*hash))))
    }
}

fn rank<P: ProtocolTypes>(ordering: TxOrdering, left: &TxRefOf<P>, right: &TxRefOf<P>) -> Ordering {
    match ordering {
        TxOrdering::FeePurity => left.fee_purity().cmp(&right.fee_purity()),
        TxOrdering::Fee => left.tx().fee().cmp(right.tx().fee()),
        TxOrdering::Fifo => Ordering::Equal,
    }
}
