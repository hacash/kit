//! Admission, maintenance and packing over an injected transaction pool.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use base::consensus::BlockHistory;
use base::types::{BlockHeader, MempoolPolicy, TxProtocol};
use chain::{ChainConfig, ChainTx, HeadPosition, HeadTrial, ParentBind, TrialOutcome};
use field::{Address, Hash};
use sys::{Rerr, Ret, errc};

use crate::network::{ExtensionObject, NoExtension};
use crate::{HeadChanges, LocalChain, unix_now};
use txpool::{StoreOutcome, TxGroupId, TxPool};

const MAINTENANCE_PAGE: usize = 64;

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
            .get(&tx.hash())?
            .is_some_and(|known| known.hash_with_fee() == tx.hash_with_fee())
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
            .get(&tx.hash())?
            .is_some_and(|known| known.hash_with_fee() == tx.hash_with_fee())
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

    /// Process each checkpointed epoch once, with bounded confirmation pages.
    pub fn maintain(&self, now: u64) -> Rerr {
        let _maintenance = self
            .maintenance
            .lock()
            .map_err(|_| errc("node_pool_maintenance", "maintenance lock poisoned"))?;
        let writer = self.chain.writer()?;
        let current = writer.checkpointed_head_position()?;
        let previous = self.maintained.latest();
        if previous.is_some_and(|previous| previous.head_epoch >= current.head_epoch) {
            return Ok(());
        }
        if self.pool.is_empty()? {
            drop(writer);
            self.maintained.publish(current);
            return Ok(());
        }
        drop(writer);
        let mut after = None;
        loop {
            let page = self.pool.page(after, MAINTENANCE_PAGE)?;
            if page.is_empty() {
                break;
            }
            let hashes: Vec<_> = page.iter().map(|entry| entry.hash()).collect();
            let confirmed = self.chain.reader().confirmed_transactions(&hashes)?;
            if confirmed.position() != current {
                return Ok(());
            }
            let writer = self.chain.writer()?;
            if writer.checkpointed_head_position()? != current {
                return Ok(());
            }
            let versions: Vec<_> = page
                .iter()
                .filter(|entry| confirmed.result.contains(&entry.hash()))
                .map(|entry| (entry.hash(), entry.hash_with_fee()))
                .collect();
            self.pool.remove_if_current(&versions)?;
            after = hashes.last().copied();
            if page.len() < MAINTENANCE_PAGE {
                break;
            }
        }
        for group in self.pool.groups() {
            if self.pool.count(group.id)? == 0 {
                continue;
            }
            if self
                .policy
                .recheck_interval(group.id)
                .is_some_and(|interval| {
                    interval != 0
                        && (current.parent.height % interval == 0
                            || previous.is_some_and(|previous| {
                                previous.parent.height / interval
                                    != current.parent.height / interval
                                    || previous.parent.height == current.parent.height
                            }))
                })
            {
                if !self.recheck(group.id, group.max_transactions, current, now)? {
                    return Ok(());
                }
            }
            if self.policy.should_prune(group.id, previous, current) {
                let entries = self.pool.candidates(group.id, group.max_transactions)?;
                if entries.is_empty() {
                    continue;
                }
                let removed = self.policy.prune(group.id, current, &entries)?;
                let writer = self.chain.writer()?;
                if writer.checkpointed_head_position()? != current {
                    return Ok(());
                }
                self.pool.remove_if_current(&removed)?;
            }
        }
        let writer = self.chain.writer()?;
        if writer.checkpointed_head_position()? == current {
            drop(writer);
            self.maintained.publish(current);
        }
        Ok(())
    }

    fn recheck(
        &self,
        group: TxGroupId,
        limit: usize,
        current: HeadPosition,
        now: u64,
    ) -> Ret<bool> {
        let entries = self.pool.candidates(group, limit)?;
        if entries.is_empty() {
            return Ok(true);
        }
        let mut rejected = Vec::new();
        let head =
            self.chain
                .reader()
                .with_head_trial(self.policy.trial_author(), now, |draft| {
                    for entry in &entries {
                        if let TrialOutcome::Rejected(_) = draft.try_ref(entry)? {
                            if !self.policy.can_remove_after_recheck(entry) {
                                break;
                            }
                            rejected.push((entry.hash(), entry.hash_with_fee()));
                        }
                    }
                    Ok(())
                })?;
        if head.position() != current {
            return Ok(false);
        }
        let writer = self.chain.writer()?;
        if writer.checkpointed_head_position()? != current {
            return Ok(false);
        }
        self.pool.remove_if_current(&rejected)?;
        Ok(true)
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
