//! Fill a block draft from pool candidates without draining the pool.

use std::collections::BTreeSet;

use base::consensus::BlockHistory;
use base::types::BlockHeader;
use chain::{ChainConfig, ChainTx, HeadPosition, TrialOutcome};
use field::Address;
use sys::{errc, Ret};
use txpool::TxGroupId;

use super::NodeTransactions;
use crate::network::ExtensionObject;

#[derive(Clone, Copy, Debug)]
pub struct PackingGroup {
    pub id: TxGroupId,
    pub max_candidates: usize,
    pub max_included: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct PackOptions<'a> {
    pub groups: &'a [PackingGroup],
    pub max_transactions: usize,
    pub max_bytes: usize,
    pub reserved_transactions: usize,
    pub reserved_bytes: usize,
    pub author: Option<Address>,
    pub now: u64,
}

pub struct PackedTransactions<T> {
    pub head: HeadPosition,
    pub transactions: Vec<T>,
    pub bytes: usize,
}

impl<C: ChainConfig, X: ExtensionObject> NodeTransactions<C, X> {
    pub fn pack(&self, options: PackOptions<'_>) -> Ret<PackedTransactions<ChainTx<C>>> {
        self.pack_with(options, |_, _, _| Ok(()))
            .map(|(_, packed)| packed)
    }

    /// Prepare block metadata and execute the packing recipe against one
    /// captured canonical head and its branch history.
    pub fn pack_with<T>(
        &self,
        options: PackOptions<'_>,
        prepare: impl FnOnce(HeadPosition, &BlockHeader, &dyn BlockHistory) -> Ret<T>,
    ) -> Ret<(T, PackedTransactions<ChainTx<C>>)> {
        self.pack_candidate(options, None, prepare)
    }

    /// Execute the supplied prelude before selecting pool transactions. Its
    /// author overrides the trial author. As in pack_with, reservations include
    /// the prelude and the returned list contains only selected transactions.
    pub fn pack_with_prelude<T>(
        &self,
        options: PackOptions<'_>,
        prelude: &ChainTx<C>,
        prepare: impl FnOnce(HeadPosition, &BlockHeader, &dyn BlockHistory) -> Ret<T>,
    ) -> Ret<(T, PackedTransactions<ChainTx<C>>)> {
        if options.reserved_transactions == 0 || options.reserved_bytes < prelude.bytes().len() {
            return Err(errc(
                "node_pack_limits",
                "prelude exceeds packing reservation",
            ));
        }
        self.pack_candidate(options, Some(prelude), prepare)
    }

    fn pack_candidate<T>(
        &self,
        options: PackOptions<'_>,
        prelude: Option<&ChainTx<C>>,
        prepare: impl FnOnce(HeadPosition, &BlockHeader, &dyn BlockHistory) -> Ret<T>,
    ) -> Ret<(T, PackedTransactions<ChainTx<C>>)> {
        let Some(mut slots) = options
            .max_transactions
            .checked_sub(options.reserved_transactions)
        else {
            return Err(errc(
                "node_pack_limits",
                "reserved transaction count exceeds packing limit",
            ));
        };
        let Some(mut bytes_left) = options.max_bytes.checked_sub(options.reserved_bytes) else {
            return Err(errc(
                "node_pack_limits",
                "reserved bytes exceed packing limit",
            ));
        };
        let mut candidates = Vec::with_capacity(options.groups.len());
        let mut seen = BTreeSet::new();
        for group in options.groups {
            if !seen.insert(group.id) {
                return Err(errc(
                    "node_pack_limits",
                    "packing recipe repeats a transaction group",
                ));
            }
            candidates.push((group, self.pool.candidates(group.id, group.max_candidates)?));
        }
        let mut transactions = Vec::new();
        let author = options.author.or_else(|| self.policy.trial_author());
        let head = self.chain.reader().with_candidate_trial(
            author,
            options.now,
            prelude,
            |draft, head, header, history| {
                let prepared = prepare(head, header, history)?;
                for (group, entries) in &candidates {
                    let mut included = 0;
                    for entry in entries {
                        if slots == 0 || included == group.max_included {
                            break;
                        }
                        if entry.bytes().len() > bytes_left
                            || !self
                                .policy
                                .filter_candidates(group.id, draft.parent(), entry)?
                        {
                            continue;
                        }
                        if let TrialOutcome::Applied(_) = draft.try_ref(entry)? {
                            bytes_left -= entry.bytes().len();
                            slots -= 1;
                            included += 1;
                            transactions.push(entry.clone());
                        }
                    }
                }
                Ok(prepared)
            },
        )?;
        if self.chain.reader().checkpointed_head_position()? != head.position() {
            return Err(errc(
                chain::codes::READ_HEAD_CHANGED,
                "canonical head changed during transaction packing",
            ));
        }
        let packed = PackedTransactions {
            head: head.position(),
            transactions,
            bytes: options.max_bytes - bytes_left,
        };
        Ok((head.result, packed))
    }
}
