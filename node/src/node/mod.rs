//! Network-side assembly. A node can use either a local chain or a remote
//! command handle implementing the same small interface.
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use chain::{ChainApi, ChainConfig, HeadPosition, ParentBind, TxPrecheck};
use sys::{errc, Bytes, Error, Rerr, Ret};
use txpool::TxPool;

use crate::network::{ExtensionObject, NetworkChain};
use crate::transactions::{NodeTransactions, PoolPolicy};
use crate::HeadChanges;

mod config;
mod local_chain;
mod status;
mod submit;

pub use config::NodeConfig;
pub use local_chain::LocalChain;
pub(crate) use status::NetworkProgress;
pub use status::{NodeStatus, SyncStatus};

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

    pub fn flush(&self) -> Rerr
    where
        N::Chain: NetworkChain,
    {
        self.chain.flush()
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

    pub(crate) fn report_block_error(&self, height: u64, error: &Error) {
        if !is_runtime_error(error)
            && !chain::codes::is_read_race(error)
            && !error.is("node_stopping")
        {
            sys::display::warning(format_args!("[Block] Cannot insert {height}: {error}"));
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
    pub(crate) fn head_updated(&self, now: u64, live: bool) {
        if self.failed() {
            return;
        }
        let mut pool_error = false;
        let result: Rerr = (|| {
            let live = live && self.network_applies.load(Ordering::Acquire) == 0;
            let head = self.chain.checkpointed_head_position()?;
            let changes = self.head_changes.get_or_init(HeadChanges::default);
            let changed = changes.publish(head);
            let maintained = match &self.pool_update {
                Some(update) => update(now).inspect_err(|_| pool_error = true)?,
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
                if pool_error {
                    sys::display::warning(format_args!("[TxPool] Maintenance failed: {error}"));
                } else {
                    sys::display::warning(format_args!("[Node] Head maintenance failed: {error}"));
                }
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
