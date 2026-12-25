use std::cmp::Ordering;
use std::collections::BTreeMap;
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
        hashes: impl IntoIterator<Item = (Hash, Option<Hash>)>,
    ) -> Ret<usize> {
        let mut state = self.lock()?;
        let mut removed = 0;
        for (hash, expected) in hashes {
            let Some((group_id, tx)) = state.entries.get(&hash) else {
                continue;
            };
            if expected.is_some_and(|fee_hash| fee_hash != tx.hash_with_fee()) {
                continue;
            }
            let group_id = *group_id;
            let group = state.groups.get_mut(&group_id).expect("configured group");
            let index = group
                .entries
                .iter()
                .position(|tx| tx.hash() == hash)
                .expect("indexed transaction");
            let tx = group.entries.remove(index);
            group.bytes -= tx.bytes().len();
            state.entries.remove(&hash);
            removed += 1;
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

    fn get(&self, hash: &Hash) -> Ret<Option<TxRefOf<P>>> {
        Ok(self.lock()?.entries.get(hash).map(|(_, tx)| tx.clone()))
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
        let hash = tx.hash();
        let mut state = self.lock()?;
        let PoolState { groups, entries } = &mut *state;
        let existing = entries.get(&hash);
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
            if old.hash_with_fee() == tx.hash_with_fee() {
                return Ok(StoreOutcome::Duplicate);
            }
            if rank::<P>(group.config.ordering, &tx, old) != Ordering::Greater {
                return Ok(StoreOutcome::NotStored(
                    PoolRejection::UnderpricedReplacement,
                ));
            }
        }
        let old_index = existing.map(|_| {
            group
                .entries
                .iter()
                .position(|tx| tx.hash() == hash)
                .expect("indexed transaction")
        });
        let old_size = existing.map_or(0, |(_, old)| old.bytes().len());
        let mut count = group.entries.len() + usize::from(!replaced);
        let mut bytes = (group.bytes - old_size) as u128 + size as u128;
        let mut evict = 0;
        for tail in group
            .entries
            .iter()
            .rev()
            .filter(|tail| tail.hash() != hash)
        {
            if count <= group.config.max_transactions && bytes <= group.config.max_bytes as u128 {
                break;
            }
            if rank::<P>(group.config.ordering, &tx, tail) != Ordering::Greater {
                return Ok(StoreOutcome::NotStored(PoolRejection::Capacity));
            }
            count -= 1;
            bytes -= tail.bytes().len() as u128;
            evict += 1;
        }
        if count > group.config.max_transactions || bytes > group.config.max_bytes as u128 {
            return Ok(StoreOutcome::NotStored(PoolRejection::Capacity));
        }
        if let Some(index) = old_index {
            group.entries.remove(index);
        }
        for _ in 0..evict {
            let tail = group.entries.pop().expect("calculated tail");
            entries.remove(&tail.hash());
        }
        let index = group
            .entries
            .iter()
            .position(|other| rank::<P>(group.config.ordering, &tx, other) == Ordering::Greater)
            .unwrap_or(group.entries.len());
        group.entries.insert(index, tx.clone());
        group.bytes = bytes as usize;
        entries.insert(hash, (group_id, tx));
        Ok(if replaced {
            StoreOutcome::Replaced
        } else {
            StoreOutcome::Stored
        })
    }

    fn remove(&self, hashes: &[Hash]) -> Ret<usize> {
        self.remove_matching(hashes.iter().map(|hash| (*hash, None)))
    }

    fn remove_if_current(&self, versions: &[(Hash, Hash)]) -> Ret<usize> {
        self.remove_matching(
            versions
                .iter()
                .map(|(hash, fee_hash)| (*hash, Some(*fee_hash))),
        )
    }
}

fn rank<P: ProtocolTypes>(ordering: TxOrdering, left: &TxRefOf<P>, right: &TxRefOf<P>) -> Ordering {
    match ordering {
        TxOrdering::FeePurity => left.fee_purity().cmp(&right.fee_purity()),
        TxOrdering::Fee => left.tx().fee().cmp(right.tx().fee()),
        TxOrdering::Fifo => Ordering::Equal,
    }
}
