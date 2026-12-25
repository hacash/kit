//! The configured Node's transport-independent, object-only message channel.

mod protocol;
mod transactions;

use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use chain::{ChainApi, HeadPosition, ParentBind, SubmitOutcome, TxPrecheck};
use field::Hash;
use sys::{Ret, errc};

use crate::production::Announcement;
use crate::{Node, NodeConfig};

/// A live connection as reported by the transport. Only public endpoints are disclosed.
pub struct PeerInfo {
    pub source: SourceId,
    pub name: String,
    pub address: Option<std::net::SocketAddr>,
    pub outbound: bool,
    pub backbone: bool,
    pub connected: Duration,
    pub idle: Duration,
}

/// One logical messaging source. An adapter must assign a fresh ID for each
/// lifetime and must never reopen an ID after sending its `Closed` event.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExtensionId(pub &'static str);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HistoryCapabilities {
    /// The minimum useful requested payload budget for this source.
    pub min_reply_bytes: u32,
    /// The largest supported block payload budget, excluding transport overhead.
    pub max_reply_bytes: u32,
    pub max_blocks: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PeerCapabilities {
    pub history: Option<HistoryCapabilities>,
    pub accepts_transactions: bool,
    pub extensions: Arc<[ExtensionId]>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockRequest {
    Parent {
        height: u64,
        max_bytes: u32,
    },
    Range {
        id: NonZeroU64,
        start: u64,
        max_blocks: u32,
        max_bytes: u32,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockReply {
    Parent,
    Range(NonZeroU64),
}

pub enum NodeMessage<C: NetworkChain + ?Sized> {
    StatusRequest,
    StatusResponse {
        chain_id: u32,
        genesis: Hash,
        head: ParentBind,
    },
    HashesRequest {
        end: u64,
        limit: u16,
    },
    HashesResponse {
        end: u64,
        hashes: Arc<[Hash]>,
    },
    Tx(C::TxRef),
    Block(C::BlockRef),
    GetBlocks(BlockRequest),
    Blocks {
        reply_to: BlockReply,
        start: u64,
        remote_tip: u64,
        blocks: Arc<[C::BlockRef]>,
    },
    Ext(C::Ext),
}

impl<C: NetworkChain + ?Sized> NodeMessage<C> {
    fn is_status(&self) -> bool {
        matches!(self, Self::StatusRequest | Self::StatusResponse { .. })
    }

    fn payload_size(&self) -> usize {
        match self {
            Self::Tx(tx) => tx.original_len(),
            Self::Block(block) => block.original_len(),
            Self::Blocks { blocks, .. } => blocks
                .iter()
                .fold(0, |n, block| n.saturating_add(block.original_len().max(1))),
            Self::HashesResponse { hashes, .. } => {
                hashes.len().saturating_mul(std::mem::size_of::<Hash>())
            }
            Self::Ext(ext) => ext.retained_size(),
            _ => 0,
        }
    }
}

/// Owns an adapter's allocation permit through processing, including while
/// Node temporarily holds a message for readiness or an earlier block range.
pub struct IngressLease {
    _permit: Box<dyn Send>,
}

impl IngressLease {
    pub fn new(permit: impl Send + 'static) -> Self {
        Self {
            _permit: Box::new(permit),
        }
    }
}

pub enum NetworkEvent<C: NetworkChain + ?Sized> {
    Opened(SourceId, PeerCapabilities),
    /// Retire the logical source and invalidate its queued work.
    Closed(SourceId),
    Message {
        source: SourceId,
        message: Arc<NodeMessage<C>>,
        lease: Option<IngressLease>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngressError {
    Full,
    Stopped,
    MessageTooLarge,
    UnknownSource,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendError {
    Full,
    Stopped,
    Disconnected,
    FrameTooLarge,
    BudgetTooSmall,
    Unsupported,
}

/// Calls return without waiting for delivery. A successful send means the
/// adapter accepted the shared message.
pub trait NetworkTransport<C: NetworkChain + ?Sized>: Send + Sync {
    fn try_send(&self, source: SourceId, message: Arc<NodeMessage<C>>) -> Result<(), SendError>;

    fn try_broadcast(&self, sources: &[SourceId], message: Arc<NodeMessage<C>>) {
        for source in sources {
            let _ = self.try_send(*source, Arc::clone(&message));
        }
    }

    fn close_source(&self, _source: SourceId) {}
}

pub trait TxObject: Send + Sync + 'static {
    fn original_len(&self) -> usize;
    fn hash_with_fee(&self) -> Hash;
}

pub trait BlockObject: Send + Sync + 'static {
    fn original_len(&self) -> usize;
    fn bind(&self) -> ParentBind;
    fn parent_hash(&self) -> Hash;
}

pub trait ExtensionObject: Send + Sync + 'static {
    fn id(&self) -> ExtensionId;
    fn retained_size(&self) -> usize;
}

pub enum NoExtension {}

impl ExtensionObject for NoExtension {
    fn id(&self) -> ExtensionId {
        match *self {}
    }

    fn retained_size(&self) -> usize {
        match *self {}
    }
}

/// The live Node's chain command surface. History service is optional.
pub trait NetworkChain: ChainApi {
    type TxRef: TxObject;
    type BlockRef: BlockObject;
    type Ext: ExtensionObject;

    fn head(&self) -> Ret<ParentBind>;
    fn stable(&self) -> Ret<ParentBind> {
        Ok(ParentBind {
            height: 0,
            block_hash: self.identity().1,
        })
    }
    fn precheck_network_tx(&self, tx: &Self::TxRef) -> Ret<TxPrecheck>;
    fn submit_network_block(&self, block: &Self::BlockRef, now: u64) -> Ret<SubmitOutcome>;

    fn known_network_block(&self, bind: ParentBind) -> Ret<bool> {
        Ok(self.head()? == bind)
    }

    fn sync_network_blocks(
        &self,
        blocks: &[Self::BlockRef],
        now: u64,
    ) -> Ret<Option<chain::sync::HeldBlock>> {
        for block in blocks {
            if let SubmitOutcome::Deferred(deferral) = self.submit_network_block(block, now)? {
                return Ok(Some(chain::sync::HeldBlock {
                    block: block.bind(),
                    deferral,
                }));
            }
        }
        Ok(None)
    }

    fn sync_network_blocks_with_mode(
        &self,
        blocks: &[Self::BlockRef],
        now: u64,
        _fast: bool,
    ) -> Ret<Option<chain::sync::HeldBlock>> {
        self.sync_network_blocks(blocks, now)
    }

    /// Head position published at a successful checkpoint.
    fn checkpointed_head_position(&self) -> Ret<HeadPosition>;

    /// If serving history, return the selected tip and a consecutive prefix.
    /// The tip and blocks come from the same canonical view.
    fn network_blocks(
        &self,
        _start: u64,
        _max_blocks: usize,
        _max_bytes: usize,
    ) -> Ret<(ParentBind, Vec<Self::BlockRef>)> {
        Ok((self.head()?, Vec::new()))
    }

    /// Canonical hashes in descending order, starting with `end`.
    fn block_hashes(&self, _end: u64, _count: usize) -> Ret<Vec<Hash>> {
        Ok(Vec::new())
    }
}

/// Transaction admission, source readiness and typed extensions run on the
/// Node worker. A readiness transaction is screened and sent to this source.
pub trait NetworkPolicy<C: NetworkChain + ?Sized>: Send + Sync {
    fn submit_tx(&self, chain: &C, tx: &C::TxRef) -> Ret<bool> {
        let checked = chain.precheck_network_tx(tx)?;
        if checked.hash_with_fee != tx.hash_with_fee() {
            return Ok(false);
        }
        self.admit_tx(tx, checked)
    }

    fn admit_tx(&self, _tx: &C::TxRef, _checked: TxPrecheck) -> Ret<bool> {
        Ok(false)
    }

    fn peer_ready(
        &self,
        _source: SourceId,
        _capabilities: &PeerCapabilities,
    ) -> Ret<Option<C::TxRef>> {
        Ok(None)
    }

    fn receive_extension(&self, _source: SourceId, _extension: &C::Ext) -> Ret<()> {
        Ok(())
    }
}

impl<C: NetworkChain + ?Sized, F> NetworkPolicy<C> for F
where
    F: Fn(&C::TxRef, TxPrecheck) -> Ret<bool> + Send + Sync,
{
    fn admit_tx(&self, tx: &C::TxRef, checked: TxPrecheck) -> Ret<bool> {
        self(tx, checked)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct NetworkOptions {
    pub max_ancestor_num: u8,
    pub max_sources: usize,
    pub max_inbound_messages: usize,
    pub max_inbound_bytes: usize,
    pub max_source_inbound_messages: usize,
    pub max_source_inbound_bytes: usize,
    pub max_message_bytes: usize,
    pub fast_sync: bool,
    pub download_window: usize,
    pub download_batch_size: u32,
    pub download_batch_bytes: u32,
    pub progress_timeout: Duration,
}

impl Default for NetworkOptions {
    fn default() -> Self {
        Self {
            max_ancestor_num: 80,
            max_sources: 64,
            max_inbound_messages: 64,
            max_inbound_bytes: 96 * 1024 * 1024,
            max_source_inbound_messages: 16,
            max_source_inbound_bytes: 96 * 1024 * 1024,
            max_message_bytes: 32 * 1024 * 1024,
            fast_sync: false,
            download_window: 3,
            download_batch_size: 10_000,
            download_batch_bytes: 20 * 1024 * 1024,
            progress_timeout: Duration::from_secs(60),
        }
    }
}

impl NetworkOptions {
    /// The wire count includes the ancestor at distance zero.
    pub fn ancestor_limit(&self) -> u16 {
        u16::from(self.max_ancestor_num) + 1
    }
}

/// Nonblocking-capacity delivery. The metadata lock never covers callbacks,
/// object destruction, transport sends or chain calls.
pub struct NetworkIngress<C: NetworkChain + ?Sized> {
    inbox: Arc<Inbox<C>>,
}

impl<C: NetworkChain + ?Sized> Clone for NetworkIngress<C> {
    fn clone(&self) -> Self {
        Self {
            inbox: Arc::clone(&self.inbox),
        }
    }
}

impl<C: NetworkChain + ?Sized> NetworkIngress<C> {
    pub fn ancestor_limit(&self) -> u16 {
        self.inbox.options.ancestor_limit()
    }

    pub fn max_tx_bytes(&self) -> usize {
        self.inbox.max_tx_bytes
    }

    /// Stop admitting new messages before joining the transport and worker.
    pub fn stop_admission(&self) {
        self.inbox.stop_admission();
    }

    pub fn try_deliver(&self, event: NetworkEvent<C>) -> Result<(), IngressError> {
        match event {
            NetworkEvent::Closed(source) => {
                return self.inbox.retire(source);
            }
            NetworkEvent::Opened(source, capabilities) => {
                let mut state = self.inbox.lock();
                if state.stopped {
                    return Err(IngressError::Stopped);
                }
                if state.sources.contains_key(&source) {
                    return Ok(());
                }
                if state.sources.len() >= self.inbox.options.max_sources {
                    return Err(IngressError::Full);
                }
                let lifetime = state.next_lifetime;
                state.next_lifetime = lifetime.checked_add(1).ok_or(IngressError::Stopped)?;
                let active = Arc::new(AtomicBool::new(true));
                state.sources.insert(
                    source,
                    Source {
                        active: Arc::clone(&active),
                        lifetime,
                        usage: Usage::default(),
                    },
                );
                state
                    .queue
                    .push_back(Work::Open(source, capabilities, active));
            }
            NetworkEvent::Message {
                source,
                message,
                lease,
            } => {
                let status = message.is_status();
                let bytes = message.payload_size();
                let mut state = self.inbox.lock();
                let lifetime = self.inbox.reserve(&mut state, source, status, bytes)?;
                state.queue.push_back(Work::Message(
                    source,
                    Inbound {
                        message,
                        _lease: lease,
                        _capacity: Capacity {
                            inbox: Arc::downgrade(&self.inbox),
                            lifetime,
                            source,
                            bytes,
                            status,
                        },
                    },
                ));
            }
        }
        self.inbox.ready.notify_one();
        Ok(())
    }
}

/// Owns the Node worker and signals shutdown on drop.
pub struct NetworkWorker<C: NetworkChain + ?Sized> {
    ingress: NetworkIngress<C>,
    transport: Arc<dyn NetworkTransport<C>>,
    join: Option<JoinHandle<()>>,
    instance: Arc<()>,
}

/// Capability to route a locally accepted block through this Node worker.
/// An outstanding capability does not keep the worker alive after shutdown.
pub struct BlockAnnouncements<C: NetworkChain + ?Sized> {
    inbox: Weak<Inbox<C>>,
    instance: Arc<()>,
}

impl<C: NetworkChain + ?Sized> Clone for BlockAnnouncements<C> {
    fn clone(&self) -> Self {
        Self {
            inbox: self.inbox.clone(),
            instance: Arc::clone(&self.instance),
        }
    }
}

impl<C: NetworkChain + ?Sized> BlockAnnouncements<C> {
    pub(crate) fn enqueue(&self, instance: &Arc<()>, block: C::BlockRef) -> Announcement {
        if !Arc::ptr_eq(&self.instance, instance) {
            return Announcement::WrongNode;
        }
        let Some(inbox) = self.inbox.upgrade() else {
            return Announcement::Stopped;
        };
        if block.original_len() > inbox.options.max_message_bytes {
            return Announcement::TooLarge;
        }
        let message = Arc::new(NodeMessage::Block(block));
        let mut state = inbox.lock();
        if state.stopped {
            return Announcement::Stopped;
        }
        if state.has_announcement {
            return Announcement::Full;
        }
        state.has_announcement = true;
        state.queue.push_back(Work::Announce(message));
        drop(state);
        inbox.ready.notify_one();
        Announcement::Queued
    }
}

/// Outcome of one local transaction relay enqueue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayOutcome {
    Queued,
    Stopped,
    TooLarge,
}

/// Capability to route a locally accepted transaction through this Node
/// worker. An outstanding capability does not keep the worker alive after
/// shutdown.
pub struct TxRelay<C: NetworkChain + ?Sized> {
    inbox: Weak<Inbox<C>>,
    instance: Arc<()>,
}

impl<C: NetworkChain + ?Sized> Clone for TxRelay<C> {
    fn clone(&self) -> Self {
        Self {
            inbox: self.inbox.clone(),
            instance: Arc::clone(&self.instance),
        }
    }
}

impl<C: NetworkChain + ?Sized> TxRelay<C> {
    pub fn belongs_to<N: NodeConfig<Chain = C>>(&self, node: &Node<N>) -> bool {
        Arc::ptr_eq(&self.instance, &node.instance)
    }

    /// Forward one locally accepted transaction to every peer that accepts
    /// transactions. Admission already happened; this only forwards. The
    /// capability dies with its worker: a stopped or dropped worker
    /// refuses the enqueue.
    pub fn enqueue(&self, tx: C::TxRef) -> RelayOutcome {
        let Some(inbox) = self.inbox.upgrade() else {
            return RelayOutcome::Stopped;
        };
        let message = Arc::new(NodeMessage::Tx(tx));
        if message.payload_size() > inbox.options.max_message_bytes {
            return RelayOutcome::TooLarge;
        }
        let mut state = inbox.lock();
        if state.stopped {
            return RelayOutcome::Stopped;
        }
        state.queue.push_back(Work::RelayTx(message));
        drop(state);
        inbox.ready.notify_one();
        RelayOutcome::Queued
    }
}

impl<C: NetworkChain + ?Sized> NetworkWorker<C> {
    pub fn ingress(&self) -> NetworkIngress<C> {
        self.ingress.clone()
    }

    pub fn block_announcements(&self) -> BlockAnnouncements<C> {
        BlockAnnouncements {
            inbox: Arc::downgrade(&self.ingress.inbox),
            instance: Arc::clone(&self.instance),
        }
    }

    /// Capability to forward locally accepted transactions to the peers
    /// that accept transactions. This is the outbound half of a relay:
    /// admission stays in [crate::transactions]; the worker only forwards
    /// and records the knowledge so a peer echo never re-admits.
    pub fn tx_relay(&self) -> TxRelay<C> {
        TxRelay {
            inbox: Arc::downgrade(&self.ingress.inbox),
            instance: Arc::clone(&self.instance),
        }
    }

    pub fn begin_shutdown(&self) {
        for source in self.ingress.inbox.stop() {
            self.transport.close_source(source);
        }
    }

    pub fn shutdown(&mut self) -> Ret<()> {
        self.begin_shutdown();
        if let Some(join) = self.join.take() {
            join.join()
                .map_err(|_| errc("node_network_worker", "network worker panicked"))?;
        }
        Ok(())
    }
}

impl<C: NetworkChain + ?Sized> Drop for NetworkWorker<C> {
    fn drop(&mut self) {
        self.begin_shutdown();
    }
}

impl<N> Node<N>
where
    N: NodeConfig + 'static,
    N::Chain: NetworkChain + 'static,
{
    pub fn attach_network(
        self: &Arc<Self>,
        transport: Arc<dyn NetworkTransport<N::Chain>>,
        options: NetworkOptions,
    ) -> Ret<NetworkWorker<N::Chain>> {
        self.start_network(transport, options, None)
    }

    pub fn attach_network_with_tx_admission(
        self: &Arc<Self>,
        transport: Arc<dyn NetworkTransport<N::Chain>>,
        options: NetworkOptions,
        admit_tx: impl Fn(&<N::Chain as NetworkChain>::TxRef, TxPrecheck) -> Ret<bool>
        + Send
        + Sync
        + 'static,
    ) -> Ret<NetworkWorker<N::Chain>> {
        self.attach_network_with_policy(transport, options, Arc::new(admit_tx))
    }

    pub fn attach_network_with_policy(
        self: &Arc<Self>,
        transport: Arc<dyn NetworkTransport<N::Chain>>,
        options: NetworkOptions,
        policy: Arc<dyn NetworkPolicy<N::Chain>>,
    ) -> Ret<NetworkWorker<N::Chain>> {
        self.start_network(transport, options, Some(policy))
    }

    fn start_network(
        self: &Arc<Self>,
        transport: Arc<dyn NetworkTransport<N::Chain>>,
        options: NetworkOptions,
        policy: Option<Arc<dyn NetworkPolicy<N::Chain>>>,
    ) -> Ret<NetworkWorker<N::Chain>> {
        self.prepare_network(options)?.start(transport, policy)
    }

    /// Prepare local relay capabilities without starting a worker.
    pub fn prepare_network(self: &Arc<Self>, options: NetworkOptions) -> Ret<PreparedNetwork<N>> {
        if options.max_sources == 0
            || options.max_inbound_messages == 0
            || options.max_source_inbound_messages == 0
            || options.max_message_bytes == 0
            || options.max_inbound_bytes < options.max_message_bytes
            || options.max_source_inbound_bytes < options.max_message_bytes
            || options.download_window == 0
            || !(1..=protocol::MAX_BATCH).contains(&options.download_batch_size)
            || options.download_batch_bytes == 0
            || options.progress_timeout.is_zero()
        {
            return Err(errc(
                "node_network_options",
                "invalid network capacities or timeout",
            ));
        }
        let inbox = Arc::new(Inbox {
            options,
            progress: Arc::new(Mutex::new(Default::default())),
            max_tx_bytes: self.max_tx_bytes(),
            state: Mutex::new(InboxState {
                queue: VecDeque::new(),
                sources: BTreeMap::new(),
                next_lifetime: 0,
                usage: Usage::default(),
                stopped: false,
                retired: false,
                has_announcement: false,
                has_check_orphans: false,
            }),
            ready: Condvar::new(),
        });
        Ok(PreparedNetwork {
            node: Arc::clone(self),
            inbox,
        })
    }
}

/// Owns the prepared network inbox until it is transferred to the worker.
pub struct PreparedNetwork<N: NodeConfig>
where
    N::Chain: NetworkChain,
{
    node: Arc<Node<N>>,
    inbox: Arc<Inbox<N::Chain>>,
}

impl<N> PreparedNetwork<N>
where
    N: NodeConfig + 'static,
    N::Chain: NetworkChain + 'static,
{
    pub fn block_announcements(&self) -> BlockAnnouncements<N::Chain> {
        BlockAnnouncements {
            inbox: Arc::downgrade(&self.inbox),
            instance: Arc::clone(&self.node.instance),
        }
    }

    pub fn tx_relay(&self) -> TxRelay<N::Chain> {
        TxRelay {
            inbox: Arc::downgrade(&self.inbox),
            instance: Arc::clone(&self.node.instance),
        }
    }

    pub fn start(
        self,
        transport: Arc<dyn NetworkTransport<N::Chain>>,
        policy: Option<Arc<dyn NetworkPolicy<N::Chain>>>,
    ) -> Ret<NetworkWorker<N::Chain>> {
        let Self { node, inbox } = self;
        let registration = NetworkRegistration::register(&node, &inbox)?;
        let instance = Arc::clone(&node.instance);
        let outgoing = Arc::clone(&transport);
        let join = thread::Builder::new()
            .name("node-network".to_owned())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    protocol::run(
                        &registration.node,
                        &registration.inbox,
                        outgoing.as_ref(),
                        policy.as_deref(),
                    )
                }));
                if let Err(panic) = result {
                    registration
                        .node
                        .report_failure(errc("node_network_worker", "network worker panicked"));
                    std::panic::resume_unwind(panic);
                }
            })
            .map_err(|error| errc("node_network_worker", error.to_string()))?;
        Ok(NetworkWorker {
            ingress: NetworkIngress { inbox },
            transport,
            join: Some(join),
            instance,
        })
    }
}

/// Keeps the inbox registered for the worker lifetime, including a failed spawn.
struct NetworkRegistration<N: NodeConfig>
where
    N::Chain: NetworkChain,
{
    node: Arc<Node<N>>,
    inbox: Arc<Inbox<N::Chain>>,
}

impl<N: NodeConfig> NetworkRegistration<N>
where
    N::Chain: NetworkChain,
{
    fn register(node: &Arc<Node<N>>, inbox: &Arc<Inbox<N::Chain>>) -> Ret<Self>
    where
        N::Chain: 'static,
    {
        let mut active = node.network_progress.lock().expect("network registration");
        if active.is_some() {
            return Err(errc(
                "node_network_active",
                "node already has an active network worker",
            ));
        }
        let weak = Arc::downgrade(inbox);
        let wake = Arc::new(move || {
            if let Some(inbox) = weak.upgrade() {
                inbox.check_orphans();
            }
        });
        inbox
            .progress
            .lock()
            .expect("network progress")
            .check_orphans = Some(wake);
        *active = Some(Arc::clone(&inbox.progress));
        Ok(Self {
            node: Arc::clone(node),
            inbox: Arc::clone(inbox),
        })
    }
}

impl<N: NodeConfig> Drop for NetworkRegistration<N>
where
    N::Chain: NetworkChain,
{
    fn drop(&mut self) {
        self.inbox.stop_admission();
        *self
            .node
            .network_progress
            .lock()
            .expect("network registration") = None;
    }
}

enum Work<C: NetworkChain + ?Sized> {
    Open(SourceId, PeerCapabilities, Arc<AtomicBool>),
    Message(SourceId, Inbound<C>),
    Announce(Arc<NodeMessage<C>>),
    RelayTx(Arc<NodeMessage<C>>),
    Applied(protocol::ApplyResult),
    CheckOrphans,
}

impl<C: NetworkChain + ?Sized> Work<C> {
    fn source(&self) -> Option<SourceId> {
        match self {
            Self::Open(source, _, _) | Self::Message(source, _) => Some(*source),
            Self::Announce(_) | Self::RelayTx(_) | Self::Applied(_) | Self::CheckOrphans => None,
        }
    }
}

struct Inbound<C: NetworkChain + ?Sized> {
    message: Arc<NodeMessage<C>>,
    _lease: Option<IngressLease>,
    _capacity: Capacity<C>,
}

struct Capacity<C: NetworkChain + ?Sized> {
    inbox: Weak<Inbox<C>>,
    lifetime: u64,
    source: SourceId,
    bytes: usize,
    status: bool,
}

impl<C: NetworkChain + ?Sized> Drop for Capacity<C> {
    fn drop(&mut self) {
        if let Some(inbox) = self.inbox.upgrade() {
            let mut state = inbox.lock();
            state.usage.release(self.status, self.bytes);
            if let Some(source) = state.sources.get_mut(&self.source) {
                if self.lifetime == source.lifetime {
                    source.usage.release(self.status, self.bytes);
                }
            }
        }
    }
}

struct Inbox<C: NetworkChain + ?Sized> {
    options: NetworkOptions,
    progress: Arc<Mutex<crate::configured::NetworkProgress>>,
    max_tx_bytes: usize,
    state: Mutex<InboxState<C>>,
    ready: Condvar,
}

struct InboxState<C: NetworkChain + ?Sized> {
    queue: VecDeque<Work<C>>,
    sources: BTreeMap<SourceId, Source>,
    next_lifetime: u64,
    usage: Usage,
    stopped: bool,
    retired: bool,
    has_announcement: bool,
    has_check_orphans: bool,
}

struct InboxPoll<C: NetworkChain + ?Sized> {
    work: Option<Work<C>>,
    retired: bool,
}

struct Source {
    active: Arc<AtomicBool>,
    lifetime: u64,
    usage: Usage,
}

#[derive(Default)]
struct Usage {
    status: usize,
    messages: usize,
    bytes: usize,
}

impl Usage {
    fn reserve(&mut self, status: bool, bytes: usize) {
        if status {
            self.status += 1;
        } else {
            self.messages += 1;
            self.bytes += bytes;
        }
    }

    fn release(&mut self, status: bool, bytes: usize) {
        if status {
            self.status -= 1;
        } else {
            self.messages -= 1;
            self.bytes -= bytes;
        }
    }
}

impl<C: NetworkChain + ?Sized> Inbox<C> {
    fn check_orphans(&self) {
        let mut state = self.lock();
        if !state.stopped && !state.has_check_orphans {
            state.has_check_orphans = true;
            state.queue.push_back(Work::CheckOrphans);
            self.ready.notify_one();
        }
    }

    fn applied(&self, result: protocol::ApplyResult) {
        let mut state = self.lock();
        if !state.stopped {
            state.queue.push_back(Work::Applied(result));
            self.ready.notify_one();
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, InboxState<C>> {
        self.state.lock().expect("network inbox")
    }

    fn reserve(
        &self,
        state: &mut InboxState<C>,
        source: SourceId,
        status: bool,
        bytes: usize,
    ) -> Result<u64, IngressError> {
        const STATUS_PER_SOURCE: usize = 4;
        if state.stopped {
            return Err(IngressError::Stopped);
        }
        let opts = self.options;
        let source = state
            .sources
            .get_mut(&source)
            .ok_or(IngressError::UnknownSource)?;
        let usage = &mut source.usage;
        if status {
            if usage.status >= STATUS_PER_SOURCE
                || state.usage.status >= opts.max_sources.saturating_mul(STATUS_PER_SOURCE)
            {
                return Err(IngressError::Full);
            }
        } else {
            if bytes > opts.max_message_bytes {
                return Err(IngressError::MessageTooLarge);
            }
            if usage.messages >= opts.max_source_inbound_messages
                || bytes > opts.max_source_inbound_bytes - usage.bytes
                || state.usage.messages >= opts.max_inbound_messages
                || bytes > opts.max_inbound_bytes - state.usage.bytes
            {
                return Err(IngressError::Full);
            }
        }
        state.usage.reserve(status, bytes);
        usage.reserve(status, bytes);
        Ok(source.lifetime)
    }

    fn next(&self, wait: Option<Duration>) -> Option<InboxPoll<C>> {
        let mut state = self.lock();
        if state.queue.is_empty() && !state.stopped && !state.retired {
            state = match wait {
                Some(wait) => {
                    self.ready
                        .wait_timeout(state, wait)
                        .expect("network inbox")
                        .0
                }
                None => self.ready.wait(state).expect("network inbox"),
            };
        }
        if state.stopped {
            return None;
        }
        let work = state.queue.pop_front();
        if matches!(work, Some(Work::Announce(_))) {
            state.has_announcement = false;
        }
        if matches!(work, Some(Work::CheckOrphans)) {
            state.has_check_orphans = false;
        }
        Some(InboxPoll {
            work,
            retired: std::mem::take(&mut state.retired),
        })
    }

    fn active(&self, source: SourceId) -> bool {
        self.lock().sources.contains_key(&source)
    }

    fn retire(&self, source: SourceId) -> Result<(), IngressError> {
        let mut state = self.lock();
        if state.stopped {
            return Err(IngressError::Stopped);
        }
        let Some(lifetime) = state.sources.remove(&source) else {
            return Ok(());
        };
        lifetime.active.store(false, Ordering::Release);
        state.retired = true;
        let mut dropped = Vec::new();
        let mut index = 0;
        while index < state.queue.len() {
            if state.queue[index].source() == Some(source) {
                dropped.push(state.queue.remove(index).expect("existing work"));
            } else {
                index += 1;
            }
        }
        drop(state);
        self.ready.notify_one();
        drop(dropped);
        Ok(())
    }

    fn mark_stopped(&self, state: &mut InboxState<C>) {
        state.stopped = true;
        let mut progress = self
            .progress
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        progress.stopped = true;
        progress.peers.clear();
    }

    fn stop_admission(&self) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        self.mark_stopped(&mut state);
        drop(state);
        self.ready.notify_all();
    }

    fn stop(&self) -> Vec<SourceId> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        self.mark_stopped(&mut state);
        let queue = std::mem::take(&mut state.queue);
        let sources = std::mem::take(&mut state.sources)
            .into_iter()
            .map(|(id, source)| {
                source.active.store(false, Ordering::Release);
                id
            })
            .collect();
        drop(state);
        self.ready.notify_all();
        drop(queue);
        sources
    }
}
