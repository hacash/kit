//! Network-side assembly. A node can use either a local chain or a remote
//! command handle implementing the same small interface.
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, TryLockError};
use std::time::Instant;

use chain::sync::{BlockSource, RetryReport, SyncOptions, SyncReport};
use chain::{
    Chain, ChainApi, ChainCodec, ChainConfig, ChainReader, HeadPosition, NetworkBlock, NetworkTx,
    ParentBind, SubmitOutcome, TxPrecheck,
};
use field::Hash;
use sys::shutdown::HoldGuard;
use sys::{errc, Bytes, Error, Rerr, Ret};

use crate::network::{
    BlockAnnouncements, BlockObject, ExtensionObject, NetworkChain, NoExtension, TxObject,
};
use crate::production::{Announcement, ProductionOutcome};
use crate::transactions::{NodeTransactions, PoolPolicy};
use crate::HeadChanges;
use txpool::TxPool;

pub trait NodeConfig {
    type Chain: ChainApi + ?Sized;
    /// Chain id and genesis hash expected by this network.
    fn identity(&self) -> (u32, Hash);
    /// Local ingress limit before allocating decoded transaction data.
    fn max_tx_bytes(&self) -> usize;
    fn requires_network_for_production(&self) -> bool {
        false
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncStatus {
    LocalReady,
    NetworkPending,
    NetworkReady,
    Synchronizing,
    Synced,
    HeightLimited,
    Publishing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeStatus {
    pub sync: SyncStatus,
    pub production_allowed: bool,
}

#[derive(Default)]
pub(crate) struct NetworkProgress {
    pub stopped: bool,
    pub working: bool,
    pub peers: Vec<(Arc<AtomicBool>, Instant, u64, bool)>,
    pub check_orphans: Option<Arc<dyn Fn() + Send + Sync>>,
}

struct DeferredAnnouncement {
    batch: u64,
    block: ParentBind,
    send: Box<dyn FnOnce() + Send>,
}

pub struct Node<N: NodeConfig> {
    deferred_announcements: Mutex<Vec<DeferredAnnouncement>>,
    chain: Arc<N::Chain>,
    max_tx_bytes: usize,
    requires_network_for_production: bool,
    pool_update: Option<Arc<dyn Fn(u64) -> Ret<Option<HeadPosition>> + Send + Sync>>,
    failure_handler: Option<Box<dyn Fn(Error) + Send + Sync>>,
    failed: AtomicBool,
    network_applies: AtomicUsize,
    pub(crate) network_progress: Mutex<Option<Arc<Mutex<NetworkProgress>>>>,
    head_changes: OnceLock<HeadChanges>,
    live_head_changes: HeadChanges,
    pub(crate) instance: Arc<()>,
}

impl<N: NodeConfig> Node<N> {
    pub fn open(config: N, chain: Arc<N::Chain>) -> Ret<Self> {
        if config.identity() != chain.identity() {
            return Err(errc(
                "node_chain_mismatch",
                "network and chain identities differ",
            ));
        }
        let max_tx_bytes = config.max_tx_bytes();
        if max_tx_bytes == 0 {
            return Err(errc("node_tx_limit", "ingress byte limit must be positive"));
        }
        Ok(Self {
            chain,
            max_tx_bytes,
            requires_network_for_production: config.requires_network_for_production(),
            pool_update: None,
            failure_handler: None,
            failed: AtomicBool::new(false),
            network_applies: AtomicUsize::new(0),
            network_progress: Mutex::new(None),
            deferred_announcements: Mutex::new(Vec::new()),
            head_changes: OnceLock::new(),
            live_head_changes: HeadChanges::default(),
            instance: Arc::new(()),
        })
    }

    pub(crate) fn chain(&self) -> &N::Chain {
        self.chain.as_ref()
    }

    /// Standalone transaction budget for an adapter before decoding.
    pub fn max_tx_bytes(&self) -> usize {
        self.max_tx_bytes
    }

    pub(crate) fn download_target(&self, height: u64) -> u64 {
        self.chain
            .height_max()
            .map_or(height, |limit| height.min(limit))
    }

    /// Stateless screening against the pending height selected by Chain.
    pub fn precheck_transaction(&self, raw: Bytes) -> Ret<TxPrecheck> {
        self.check_ingress_limit(raw.len())?;
        self.chain.precheck_transaction(raw)
    }

    pub(crate) fn check_ingress_limit(&self, len: usize) -> Ret<()> {
        if len > self.max_tx_bytes {
            return Err(errc(
                "node_tx_limit",
                "transaction exceeds ingress byte limit",
            ));
        }
        Ok(())
    }

    pub fn set_failure_handler(&mut self, handler: Box<dyn Fn(Error) + Send + Sync>) {
        self.failure_handler = Some(handler);
    }

    pub(crate) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub(crate) fn begin_network_apply(&self) -> NetworkApply<'_> {
        self.network_applies.fetch_add(1, Ordering::AcqRel);
        NetworkApply(&self.network_applies)
    }

    fn sync_status_at(&self, height: u64) -> SyncStatus {
        if self.chain.height_max().is_some_and(|max| height >= max) {
            return SyncStatus::HeightLimited;
        }
        let active = self
            .network_progress
            .lock()
            .expect("network registration")
            .clone();
        let Some(active) = active else {
            return if self.requires_network_for_production {
                SyncStatus::NetworkPending
            } else {
                SyncStatus::LocalReady
            };
        };
        let progress = active.lock().expect("network progress");
        if progress.stopped {
            return SyncStatus::NetworkPending;
        }
        if progress.working || self.network_applies.load(Ordering::Acquire) != 0 {
            return SyncStatus::Synchronizing;
        }
        let mut valid = false;
        let now = Instant::now();
        for (active, expires, target, usable) in &progress.peers {
            if active.load(Ordering::Acquire) && *expires > now {
                if !usable && self.download_target(*target) > height {
                    continue;
                }
                valid = true;
                if self.download_target(*target) > height {
                    return SyncStatus::Synchronizing;
                }
            }
        }
        if valid {
            SyncStatus::Synced
        } else {
            SyncStatus::NetworkReady
        }
    }

    fn status_at(&self, head: HeadPosition) -> Ret<NodeStatus> {
        if self.failed() {
            return Err(errc("node_failed", "node has failed"));
        }
        let sync = self.sync_status_at(head.parent.height);
        Ok(NodeStatus {
            sync,
            production_allowed: matches!(sync, SyncStatus::LocalReady | SyncStatus::Synced),
        })
    }

    pub(crate) fn report_failure(&self, error: Error) {
        if self.failed.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(handler) = &self.failure_handler {
            handler(error);
        } else {
            sys::notice!("[Node] {error}");
        }
    }

    pub(crate) fn report_runtime_error(&self, error: &Error) {
        if is_runtime_error(error) {
            self.report_failure(error.clone());
        }
    }
}

pub(crate) struct NetworkApply<'a>(&'a AtomicUsize);

impl Drop for NetworkApply<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<N: NodeConfig> Drop for Node<N> {
    fn drop(&mut self) {
        if let Some(changes) = self.head_changes.get() {
            changes.close();
        }
        self.live_head_changes.close();
    }
}

impl<N: NodeConfig> Node<N>
where
    N::Chain: NetworkChain,
{
    pub fn status(&self) -> Ret<NodeStatus> {
        match self.chain.checkpointed_head_position() {
            Ok(head) => self.status_at(head),
            Err(error) if error.is(chain::codes::READ_PUBLISHING) => {
                if self.failed() {
                    return Err(errc("node_failed", "node has failed"));
                }
                Ok(NodeStatus {
                    sync: SyncStatus::Publishing,
                    production_allowed: false,
                })
            }
            Err(error) => Err(error),
        }
    }

    pub fn head_changes(&self) -> Ret<HeadChanges> {
        let changes = self.head_changes.get_or_init(HeadChanges::default);
        if changes.latest().is_none() {
            changes.publish(self.chain.checkpointed_head_position()?);
        }
        Ok(changes.clone())
    }

    /// Completed live admission heads, excluding range synchronization and initialization.
    pub fn live_head_changes(&self) -> HeadChanges {
        self.live_head_changes.clone()
    }
}

impl<N: NodeConfig> Node<N>
where
    N::Chain: NetworkChain,
{
    pub(crate) fn head_updated(&self, now: u64, live: bool) {
        if self.failed() {
            return;
        }
        let result: Rerr = (|| {
            let live = live && self.network_applies.load(Ordering::Acquire) == 0;
            let head = self.chain.checkpointed_head_position()?;
            let changes = self.head_changes.get_or_init(HeadChanges::default);
            let changed = changes.publish(head);
            let maintained = match &self.pool_update {
                Some(update) => update(now)?,
                None => Some(head),
            };
            if live
                && changed
                && maintained == Some(head)
                && self.network_applies.load(Ordering::Acquire) == 0
                && self.chain.checkpointed_head_position()? == head
            {
                self.live_head_changes.publish(head);
            }
            Ok(())
        })();
        if let Err(error) = result {
            if is_runtime_error(&error) {
                self.report_failure(error);
            } else if !chain::codes::is_read_race(&error) {
                sys::notice!("[Node] head maintenance: {error}");
            }
        }
    }
}

impl<N, C, X> Node<N>
where
    N: NodeConfig<Chain = LocalChain<C, X>>,
    C: ChainConfig + 'static,
    X: ExtensionObject,
{
    pub fn open_with_pool(
        config: N,
        chain: Arc<LocalChain<C, X>>,
        pool: Arc<dyn TxPool<C::Engine>>,
        policy: Arc<dyn PoolPolicy<C>>,
    ) -> Ret<(Self, Arc<NodeTransactions<C, X>>)> {
        let mut node = Self::open(config, Arc::clone(&chain))?;
        // Establish the checkpointed baseline before the node is published.
        node.head_changes()?;
        let transactions = Arc::new(NodeTransactions::new(
            chain,
            pool,
            policy,
            node.max_tx_bytes,
        ));
        transactions.maintain(crate::unix_now())?;
        let maintenance = Arc::clone(&transactions);
        node.pool_update = Some(Arc::new(move |now| {
            maintenance.maintain(now)?;
            Ok(maintenance.maintained_heads().latest())
        }));
        Ok((node, transactions))
    }
}

pub fn is_runtime_error(error: &Error) -> bool {
    chain::codes::is_runtime_error(error)
        || error.is("node_chain_writer")
        || error.is("node_pool_maintenance")
        || error.is("txpool_lock")
}

/// Command handle for an in-process live Chain. Reads use the Chain's
/// independent read handle, while block submission and retries serialize.
pub struct LocalChain<C: ChainConfig, X: ExtensionObject = NoExtension> {
    writer: Mutex<Chain<C>>,
    reader: ChainReader<C>,
    try_hold: Option<Box<dyn Fn() -> Option<HoldGuard> + Send + Sync>>,
    extension: PhantomData<X>,
}

impl<C: ChainConfig> LocalChain<C> {
    pub fn new(chain: Chain<C>) -> Ret<Self> {
        Self::with_extensions(chain)
    }
}

impl<C: ChainConfig, X: ExtensionObject> LocalChain<C, X> {
    pub fn with_extensions(chain: Chain<C>) -> Ret<Self> {
        chain.head()?;
        Ok(Self {
            reader: chain.reader(),
            writer: Mutex::new(chain),
            try_hold: None,
            extension: PhantomData,
        })
    }

    /// Install admission before sharing this local chain with the node.
    pub fn with_admission(
        mut self,
        try_hold: Box<dyn Fn() -> Option<HoldGuard> + Send + Sync>,
    ) -> Self {
        self.try_hold = Some(try_hold);
        self
    }

    pub(crate) fn hold_write(&self) -> Ret<Option<HoldGuard>> {
        match &self.try_hold {
            Some(try_hold) => try_hold()
                .map(Some)
                .ok_or_else(|| errc("node_stopping", "node is stopping")),
            None => Ok(None),
        }
    }

    pub fn codec(&self) -> ChainCodec<C> {
        self.reader.codec()
    }

    pub fn reader(&self) -> &ChainReader<C> {
        &self.reader
    }

    pub(crate) fn writer(&self) -> Ret<MutexGuard<'_, Chain<C>>> {
        self.writer
            .lock()
            .map_err(|_| errc("node_chain_writer", "chain writer lock poisoned"))
    }
}

impl<C: ChainConfig, X: ExtensionObject> ChainApi for LocalChain<C, X> {
    fn height_max(&self) -> Option<u64> {
        self.reader.height_max()
    }

    fn identity(&self) -> (u32, Hash) {
        self.reader.identity()
    }

    fn precheck_transaction(&self, raw: Bytes) -> Ret<TxPrecheck> {
        self.reader.precheck_transaction(raw)
    }
}

impl<C: ChainConfig + 'static> TxObject for NetworkTx<C> {
    fn original_len(&self) -> usize {
        self.bytes().len()
    }

    fn hash_with_fee(&self) -> Hash {
        self.hash_with_fee()
    }
}

impl<C: ChainConfig + 'static> BlockObject for NetworkBlock<C> {
    fn original_len(&self) -> usize {
        self.bytes().len()
    }

    fn bind(&self) -> ParentBind {
        self.bind()
    }

    fn parent_hash(&self) -> Hash {
        self.parent_hash()
    }
}

impl<C: ChainConfig + 'static, X: ExtensionObject> NetworkChain for LocalChain<C, X> {
    type TxRef = NetworkTx<C>;
    type BlockRef = NetworkBlock<C>;
    type Ext = X;

    fn head(&self) -> Ret<ParentBind> {
        Ok(self.reader.checkpointed_head_position()?.parent)
    }

    fn stable(&self) -> Ret<ParentBind> {
        self.reader.stable()
    }

    fn precheck_network_tx(&self, tx: &Self::TxRef) -> Ret<TxPrecheck> {
        self.reader.precheck_network_tx(tx)
    }

    fn known_network_block(&self, bind: ParentBind) -> Ret<bool> {
        self.writer()?.known_block(bind)
    }

    fn submit_network_block(&self, block: &Self::BlockRef, now: u64) -> Ret<SubmitOutcome> {
        let _hold = self.hold_write()?;
        self.writer()?.submit_network_block(block, now)
    }

    fn sync_network_blocks(
        &self,
        blocks: &[Self::BlockRef],
        now: u64,
    ) -> Ret<Option<chain::sync::HeldBlock>> {
        let _hold = self.hold_write()?;
        Ok(self
            .writer()?
            .sync_network_blocks(blocks, SyncOptions::default(), || now)?
            .held)
    }

    fn sync_network_blocks_with_mode(
        &self,
        blocks: &[Self::BlockRef],
        now: u64,
        fast: bool,
    ) -> Ret<Option<chain::sync::HeldBlock>> {
        let _hold = self.hold_write()?;
        Ok(self
            .writer()?
            .sync_network_blocks_with_mode(blocks, SyncOptions::default(), || now, fast)?
            .held)
    }

    fn checkpointed_head_position(&self) -> Ret<HeadPosition> {
        self.reader.checkpointed_head_position()
    }

    fn network_blocks(
        &self,
        start: u64,
        max_blocks: usize,
        max_bytes: usize,
    ) -> Ret<(ParentBind, Vec<Self::BlockRef>)> {
        self.reader.network_blocks(start, max_blocks, max_bytes)
    }

    fn block_hashes(&self, end: u64, count: usize) -> Ret<Vec<Hash>> {
        self.reader.block_hashes(end, count)
    }
}

impl<N, C, X> Node<N>
where
    N: NodeConfig<Chain = LocalChain<C, X>>,
    C: ChainConfig + 'static,
    X: ExtensionObject,
{
    pub fn codec(&self) -> ChainCodec<C> {
        self.chain.codec()
    }

    pub fn reader(&self) -> &ChainReader<C> {
        self.chain.reader()
    }

    fn finish_write<T>(&self, result: Ret<T>, now: u64, live: bool) -> Ret<T> {
        if let Err(error) = &result {
            self.report_runtime_error(error);
            if is_runtime_error(error) {
                return result;
            }
        }
        self.head_updated(now, live);
        result
    }

    /// Submit a chain-verified settlement anchor through the serialized writer.
    /// This cannot choose a different head or override fixed-depth confirmation.
    pub fn confirm_external(&self, anchor: ParentBind) -> Rerr {
        let _hold = self.chain.hold_write()?;
        let result = self
            .chain
            .writer()
            .and_then(|mut chain| chain.confirm_external(anchor));
        if let Err(error) = &result {
            self.report_runtime_error(error);
        }
        result
    }

    /// Manually discard stable receipts below the requested height.
    pub fn prune_receipts(&self, before: u64) -> Rerr {
        let _hold = self.chain.hold_write()?;
        let result = self
            .chain
            .writer()
            .and_then(|mut chain| chain.prune_receipts(before));
        if let Err(error) = &result {
            self.report_runtime_error(error);
        }
        result
    }

    /// Manually discard local contract logs at one stable height.
    pub fn delete_contract_logs(&self, height: u64) -> Ret<usize> {
        let _hold = self.chain.hold_write()?;
        let result = self
            .chain
            .writer()
            .and_then(|mut chain| chain.delete_contract_logs(height));
        if let Err(error) = &result {
            self.report_runtime_error(error);
        }
        result
    }

    pub fn submit_block(&self, raw: Bytes, now: u64) -> Ret<SubmitOutcome> {
        let _hold = self.chain.hold_write()?;
        let result = self
            .chain
            .writer()
            .and_then(|mut chain| chain.submit_and_checkpoint(raw, now));
        self.finish_write(result, now, true)
    }

    // Register under the chain writer so a ready batch cannot be retried first.
    fn defer_announcement(
        &self,
        batch: u64,
        block: NetworkBlock<C>,
        network: Option<&BlockAnnouncements<LocalChain<C, X>>>,
    ) {
        let Some(network) = network else { return };
        let bind = block.bind();
        let mut pending = self
            .deferred_announcements
            .lock()
            .expect("deferred announcements");
        if pending.iter().any(|item| item.block == bind) {
            return;
        }
        let network = network.clone();
        let instance = Arc::clone(&self.instance);
        pending.push(DeferredAnnouncement {
            batch,
            block: bind,
            send: Box::new(move || {
                network.enqueue(&instance, block);
            }),
        });
    }

    /// Admit an externally submitted block without requiring local mining eligibility.
    pub fn submit_and_announce(
        &self,
        block: NetworkBlock<C>,
        now: u64,
        network: Option<&BlockAnnouncements<LocalChain<C, X>>>,
    ) -> Ret<(SubmitOutcome, Announcement)> {
        let _hold = self.chain.hold_write()?;
        let result = self.chain.writer().and_then(|mut chain| {
            let outcome = chain.submit_network_block(&block, now)?;
            let relay = match &outcome {
                SubmitOutcome::Deferred(d) => {
                    self.defer_announcement(d.id, block, network);
                    None
                }
                SubmitOutcome::AlreadyKnown(_) => None,
                SubmitOutcome::Connected(_) => Some(block),
            };
            Ok((outcome, relay))
        });
        let (outcome, relay) = self.finish_write(result, now, true)?;
        let announcement = network
            .zip(relay)
            .map_or(Announcement::NoNetwork, |(network, block)| {
                network.enqueue(&self.instance, block)
            });
        Ok((outcome, announcement))
    }

    /// Stream blocks to Chain in source order.
    pub fn sync_blocks(
        &self,
        source: impl BlockSource,
        options: SyncOptions,
        mut now: impl FnMut() -> u64,
    ) -> Ret<SyncReport> {
        let _hold = self.chain.hold_write()?;
        let mut last = None;
        let result = self.chain.writer().and_then(|mut chain| {
            chain.sync_blocks(source, options, || {
                let time = now();
                last = Some(time);
                time
            })
        });
        self.finish_write(result, last.unwrap_or_else(crate::unix_now), false)
    }

    /// Poll one ready deferred batch. The caller supplies the local clock and
    /// can schedule another call using the held block's retry time.
    pub fn retry_deferred_blocks(&self, now: u64) -> Ret<Option<RetryReport>> {
        let _hold = self.chain.hold_write()?;
        // Match the published head while still serialized with production.
        // A failed retry leaves the batch and its pending announcements intact.
        let mut announcement = None;
        let result = self.chain.writer().and_then(|mut chain| {
            let report = chain.retry_deferred_blocks(now)?;
            let mut pending = self
                .deferred_announcements
                .lock()
                .expect("deferred announcements");
            if pending.is_empty() {
                return Ok(report);
            }
            if let Some(batch) = &report {
                if batch.connected > 0 {
                    let head = chain.checkpointed_head_position()?.parent;
                    if let Some(index) = pending
                        .iter()
                        .position(|item| item.batch == batch.id && item.block == head)
                    {
                        announcement = Some(pending.swap_remove(index));
                    }
                }
                pending.retain(|item| item.batch != batch.id);
            }
            // Admission may have discarded entire groups outside the live window.
            let stable = chain.stable()?.height;
            pending.retain(|item| item.block.height > stable);
            Ok(report)
        });
        if let Some(item) = announcement {
            (item.send)();
        }
        let result = match result {
            Ok(None) => Ok(None),
            result => self.finish_write(result, now, true),
        };
        if result
            .as_ref()
            .is_ok_and(|report| report.as_ref().is_some_and(|r| r.connected > 0))
        {
            let progress = self
                .network_progress
                .lock()
                .expect("network registration")
                .clone();
            let wake = progress.and_then(|progress| {
                progress
                    .lock()
                    .expect("network progress")
                    .check_orphans
                    .clone()
            });
            if let Some(wake) = wake {
                wake();
            }
        }
        result
    }
}

impl<N, C, X> Node<N>
where
    N: NodeConfig<Chain = LocalChain<C, X>>,
    C: ChainConfig + 'static,
    X: ExtensionObject,
{
    /// Try to capture the production anchor without waiting for a live writer.
    /// The returned position still has to be checked again when submitting.
    pub fn production_parent(&self) -> Ret<Option<HeadPosition>> {
        match self.chain.writer.try_lock() {
            Ok(chain) => {
                let parent = chain.checkpointed_head_position()?;
                if !self.status_at(parent)?.production_allowed {
                    return Ok(None);
                }
                Ok(Some(parent))
            }
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Poisoned(_)) => {
                Err(errc("node_chain_writer", "chain writer lock poisoned"))
            }
        }
    }

    /// Submit a sealed result of local production against its original head.
    /// The writer checks the anchor and performs the strict Chain submission
    /// together. Notification, maintenance and relay run after releasing it.
    pub fn submit_produced_block(
        &self,
        parent: HeadPosition,
        block: NetworkBlock<C>,
        now: u64,
        network: Option<&BlockAnnouncements<LocalChain<C, X>>>,
    ) -> Ret<ProductionOutcome> {
        let _hold = self.chain.hold_write()?;
        let result = self.submit_produced(parent, block, now, network);
        if let Err(error) = &result {
            self.report_runtime_error(error);
        }
        result
    }

    fn submit_produced(
        &self,
        parent: HeadPosition,
        block: NetworkBlock<C>,
        now: u64,
        network: Option<&BlockAnnouncements<LocalChain<C, X>>>,
    ) -> Ret<ProductionOutcome> {
        let bind = block.bind();
        if block.parent_hash() != parent.parent.block_hash
            || parent.parent.height.checked_add(1) != Some(bind.height)
        {
            return Err(errc(
                "node_production_parent",
                "produced block does not extend its template parent",
            ));
        }
        let head = {
            let mut chain = match self.chain.writer.try_lock() {
                Ok(chain) => chain,
                Err(TryLockError::WouldBlock) => return Ok(ProductionOutcome::Busy),
                Err(TryLockError::Poisoned(_)) => {
                    return Err(errc("node_chain_writer", "chain writer lock poisoned"));
                }
            };
            let current = chain.checkpointed_head_position()?;
            if chain.known_block(bind)? {
                return Ok(ProductionOutcome::AlreadyKnown(bind));
            }
            if parent != current {
                return Ok(ProductionOutcome::Stale {
                    expected: parent,
                    current,
                });
            }
            if !self.status_at(current)?.production_allowed {
                return Ok(ProductionOutcome::Busy);
            }
            match chain.submit_network_block(&block, now)? {
                SubmitOutcome::Deferred(admission) => {
                    self.defer_announcement(admission.id, block, network);
                    return Ok(ProductionOutcome::Deferred(admission));
                }
                SubmitOutcome::AlreadyKnown(known) => {
                    return Ok(ProductionOutcome::AlreadyKnown(known));
                }
                SubmitOutcome::Connected(_) => chain.checkpointed_head_position()?,
            }
        };
        self.head_updated(now, true);
        if head.parent != bind {
            return Ok(ProductionOutcome::SideBranch { block: bind, head });
        }
        let announcement = network.map_or(Announcement::NoNetwork, |network| {
            network.enqueue(&self.instance, block)
        });
        Ok(ProductionOutcome::Canonical {
            block: bind,
            head,
            announcement,
        })
    }
}
