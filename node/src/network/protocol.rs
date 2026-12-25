//! Typed message routing and ordered download.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use chain::{ChainApi, ParentBind, SubmitOutcome, TxPrecheck};
use field::Hash;

use super::{
    BlockObject, BlockReply, BlockRequest, ExtensionObject, Inbound, Inbox, NetworkChain,
    NetworkPolicy, NetworkTransport, NodeMessage, PeerCapabilities, SendError, SourceId, TxObject,
    Work,
};
use crate::{unix_now as now, HeadChanges, Node, NodeConfig};

const PARENT_DEPTH_LIMIT: usize = 81;
pub(super) const MAX_BATCH: u32 = 10_000;
const TX_KNOWLEDGE: usize = 2_000;
const ORPHAN_LIMIT: usize = 4_096;
const EARLY_MESSAGES: usize = 4;
const RETRY_SEND: Duration = Duration::from_millis(10);
const PEER_RETRY: Duration = Duration::from_secs(5);
const DEFERRED_POLL: Duration = Duration::from_secs(5);
const DEFERRED_MESSAGES: usize = 16;

mod apply;
mod download;
pub(super) use apply::ApplyResult;
use download::Sync;

type NetworkTxOf<N> = <<N as NodeConfig>::Chain as NetworkChain>::TxRef;

pub(super) fn run<N: NodeConfig>(
    node: &Node<N>,
    inbox: &Inbox<N::Chain>,
    transport: &dyn NetworkTransport<N::Chain>,
    policy: Option<&dyn NetworkPolicy<N::Chain>>,
) where
    N::Chain: NetworkChain,
{
    std::thread::scope(|scope| {
        let (send_apply, jobs) = mpsc::sync_channel(1);
        scope.spawn(move || apply::run(node, inbox, jobs));
        let head_changes = match node.head_changes() {
            Ok(changes) => Some(changes),
            Err(error) => {
                node.report_runtime_error(&error);
                None
            }
        };
        let mut router = Router {
            node,
            head_changes,
            inbox,
            transport,
            policy,
            peers: BTreeMap::new(),
            parents: BTreeMap::new(),
            orphans: Orphans::default(),
            orphan_check_pending: false,
            head_update_pending: false,
            parent_queue_check: Instant::now(),
            parent_queue: BTreeMap::new(),
            sync: None,
            next_request: NonZeroU64::new(1),
            seen_txs: HashSet::new(),
            tx_order: VecDeque::new(),
            status_at: Instant::now(),
            send_apply,
            held: None,
            last_status: None,
            progress_dirty: true,
            deferred: VecDeque::new(),
        };
        while !node.failed() {
            let Some(poll) = inbox.next(router.wait()) else {
                break;
            };
            if poll.retired {
                router.progress_dirty = true;
                router
                    .peers
                    .retain(|_, peer| peer.active.load(Ordering::Acquire));
                router
                    .parents
                    .retain(|source, _| router.peers.contains_key(source));
                router
                    .deferred
                    .retain(|(source, _)| router.peers.contains_key(source));
                router
                    .parent_queue
                    .retain(|source, _| router.peers.contains_key(source));
            }
            match poll.work {
                Some(Work::Open(source, capabilities, active))
                    if active.load(Ordering::Acquire) =>
                {
                    router.progress_dirty = true;
                    router.peers.insert(
                        source,
                        Peer {
                            capabilities,
                            active,
                            ready: false,
                            early: VecDeque::new(),
                            remote: None,
                            status_seen: None,
                            retry_at: None,
                            failures: 0,
                            ready_pending: false,
                        },
                    );
                    let _ = router.send(source, NodeMessage::StatusRequest);
                }
                Some(Work::Message(source, inbound)) => {
                    if matches!(
                        inbound.message.as_ref(),
                        NodeMessage::StatusResponse { .. }
                            | NodeMessage::Block(_)
                            | NodeMessage::Blocks { .. }
                            | NodeMessage::HashesResponse { .. }
                    ) {
                        router.progress_dirty = true;
                        inbox.progress.lock().expect("network progress").working = true;
                    }
                    router.route(source, inbound);
                }
                Some(Work::Applied(result)) => {
                    router.progress_dirty = true;
                    router.orphan_check_pending = true;
                    router.applied(result);
                }
                Some(Work::CheckOrphans) => router.orphan_check_pending = true,
                Some(Work::Announce(message)) => {
                    router.orphan_check_pending = true;
                    router.broadcast(None, message, |_| true);
                }
                Some(Work::RelayTx(message)) => {
                    // A locally accepted transaction leaves this node once;
                    // record the knowledge so a peer echo never re-admits or
                    // re-forwards it, and forward only to transaction-capable
                    // peers.
                    if let NodeMessage::Tx(tx) = message.as_ref() {
                        let hash = tx.hash_with_fee();
                        if router.seen_txs.insert(hash) {
                            router.tx_order.push_back(hash);
                        }
                        if router.tx_order.len() > TX_KNOWLEDGE {
                            if let Some(old) = router.tx_order.pop_front() {
                                router.seen_txs.remove(&old);
                            }
                        }
                    }
                    router.broadcast(None, message, |capability| capability.accepts_transactions);
                }
                _ => {}
            }
            router.poll();
            router.check_orphans();
            if !router.busy() && std::mem::take(&mut router.head_update_pending) {
                node.head_updated(now(), true);
            }
            router.publish_progress();
        }
        if let Some(Sync::Download(dl)) = router.sync.as_ref() {
            dl.cancel.store(true, Ordering::Release);
        }
    });
}

struct Router<'a, N: NodeConfig>
where
    N::Chain: NetworkChain,
{
    node: &'a Node<N>,
    head_changes: Option<HeadChanges>,
    inbox: &'a Inbox<N::Chain>,
    transport: &'a dyn NetworkTransport<N::Chain>,
    policy: Option<&'a dyn NetworkPolicy<N::Chain>>,
    peers: BTreeMap<SourceId, Peer<N::Chain>>,
    parents: BTreeMap<SourceId, PendingParent>,
    orphans: Orphans<N::Chain>,
    orphan_check_pending: bool,
    head_update_pending: bool,
    parent_queue_check: Instant,
    parent_queue: BTreeMap<SourceId, VecDeque<ParentBind>>,
    sync: Option<Sync<N::Chain>>,
    next_request: Option<NonZeroU64>,
    seen_txs: HashSet<Hash>,
    tx_order: VecDeque<Hash>,
    status_at: Instant,
    send_apply: mpsc::SyncSender<apply::Job<N::Chain>>,
    held: Option<(SourceId, ParentBind, Instant, Instant)>,
    last_status: Option<crate::SyncStatus>,
    progress_dirty: bool,
    deferred: VecDeque<(SourceId, Inbound<N::Chain>)>,
}

struct Peer<C: NetworkChain + ?Sized> {
    capabilities: PeerCapabilities,
    active: Arc<AtomicBool>,
    ready: bool,
    early: VecDeque<Inbound<C>>,
    remote: Option<u64>,
    status_seen: Option<Instant>,
    retry_at: Option<Instant>,
    failures: u32,
    ready_pending: bool,
}

struct PendingParent {
    expected: ParentBind,
    max_bytes: usize,
    depth: u16,
    sent: Instant,
}

// Retain only the decoded message. Inbound capacity and transport leases
// must be released before requesting an ancestor.
struct Orphan<C: NetworkChain + ?Sized> {
    source: SourceId,
    message: Arc<NodeMessage<C>>,
}

struct Orphans<C: NetworkChain + ?Sized> {
    by_parent: BTreeMap<Hash, Vec<Orphan<C>>>,
    order: VecDeque<(Hash, Hash)>,
    hashes: HashSet<Hash>,
}

impl<C: NetworkChain + ?Sized> Default for Orphans<C> {
    fn default() -> Self {
        Self {
            by_parent: BTreeMap::new(),
            order: VecDeque::new(),
            hashes: HashSet::new(),
        }
    }
}

impl<C: NetworkChain + ?Sized> Orphans<C> {
    fn insert(&mut self, source: SourceId, message: Arc<NodeMessage<C>>) {
        let block = match message.as_ref() {
            NodeMessage::Block(block) => block,
            NodeMessage::Blocks { blocks, .. } if let Some(block) = blocks.first() => block,
            _ => return,
        };
        let hash = block.bind().block_hash;
        let parent = block.parent_hash();
        if !self.hashes.insert(hash) {
            return;
        }
        if self.order.len() >= ORPHAN_LIMIT {
            if let Some((old_parent, old_hash)) = self.order.pop_front() {
                self.hashes.remove(&old_hash);
                if let Some(group) = self.by_parent.get_mut(&old_parent) {
                    group.retain(|orphan| orphan.hash() != old_hash);
                    if group.is_empty() {
                        self.by_parent.remove(&old_parent);
                    }
                }
            }
        }
        self.order.push_back((parent, hash));
        self.by_parent
            .entry(parent)
            .or_default()
            .push(Orphan { source, message });
    }

    fn take_parent(&mut self, parent: Hash) -> Vec<Orphan<C>> {
        let group = self.by_parent.remove(&parent).unwrap_or_default();
        if !group.is_empty() {
            for orphan in &group {
                self.hashes.remove(&orphan.hash());
            }
            self.order.retain(|(key, _)| *key != parent);
        }
        group
    }
}

impl<C: NetworkChain + ?Sized> Orphan<C> {
    fn block(&self) -> &C::BlockRef {
        match self.message.as_ref() {
            NodeMessage::Block(block) => block,
            NodeMessage::Blocks { blocks, .. } => &blocks[0],
            _ => unreachable!(),
        }
    }

    fn hash(&self) -> Hash {
        self.block().bind().block_hash
    }
}

impl<N: NodeConfig> Router<'_, N>
where
    N::Chain: NetworkChain,
{
    fn publish_progress(&mut self) {
        let timeout = self.inbox.options.progress_timeout * 2;
        let mut progress = self.inbox.progress.lock().expect("network progress");
        let working = self.sync.is_some() || !self.parents.is_empty() || self.held.is_some();
        if !self.progress_dirty && progress.working == working {
            return;
        }
        self.progress_dirty = false;
        progress.working = working;
        if progress.stopped {
            return;
        }
        progress.peers = self
            .peers
            .values()
            .filter_map(|peer| {
                let seen = peer.status_seen?;
                if peer.failures != 0 {
                    return None;
                }
                let usable = peer.capabilities.history.is_some();
                Some((
                    Arc::clone(&peer.active),
                    seen + timeout,
                    peer.remote?,
                    usable,
                ))
            })
            .collect();
        drop(progress);
        if let Ok(status) = self.node.status() {
            if self.last_status != Some(status.sync) {
                sync_log(format_args!("[Sync] status={:?}", status.sync));
                self.last_status = Some(status.sync);
            }
        }
    }

    fn read<T>(&self, result: sys::Ret<T>) -> Option<T> {
        match result {
            Ok(value) => Some(value),
            Err(error) => {
                self.node.report_runtime_error(&error);
                None
            }
        }
    }

    fn refresh_status(&mut self) {
        self.status_at = Instant::now();
        for source in self.peers.keys().copied() {
            let _ = self.send(source, NodeMessage::StatusRequest);
        }
    }

    fn defer(&mut self, source: SourceId, inbound: Inbound<N::Chain>) {
        let Some(Sync::Download(download)) = &self.sync else {
            return;
        };
        let opts = self.inbox.options;
        let reserve_messages = download.window.saturating_add(1);
        let reserve_bytes =
            (download.window * download.max_bytes as usize).saturating_add(opts.max_message_bytes);
        let (total_bytes, source_messages, source_bytes) = self.deferred.iter().fold(
            (0usize, 0usize, 0usize),
            |(total, count, bytes), (peer, message)| {
                let size = message._capacity.bytes;
                (
                    total.saturating_add(size),
                    count + usize::from(*peer == source),
                    bytes.saturating_add(if *peer == source { size } else { 0 }),
                )
            },
        );
        let size = inbound._capacity.bytes;
        if self.deferred.len()
            < DEFERRED_MESSAGES.min(opts.max_inbound_messages.saturating_sub(reserve_messages))
            && source_messages
                < opts
                    .max_source_inbound_messages
                    .saturating_sub(reserve_messages)
            && total_bytes.saturating_add(size)
                <= opts.max_inbound_bytes.saturating_sub(reserve_bytes)
            && source_bytes.saturating_add(size)
                <= opts.max_source_inbound_bytes.saturating_sub(reserve_bytes)
        {
            self.deferred.push_back((source, inbound));
        }
    }

    fn drain_deferred(&mut self) {
        let pending = self
            .peers
            .iter()
            .find_map(|(&source, peer)| peer.ready_pending.then_some(source));
        if let Some(source) = pending {
            self.peer_ready(source);
        }
        // Bound the work before returning to the control plane.
        if let Some((source, inbound)) = self.deferred.pop_front() {
            if self.inbox.active(source) {
                self.route(source, inbound);
            }
        }
    }

    fn peer_ready(&mut self, source: SourceId) {
        let Some(peer) = self.peers.get_mut(&source) else {
            return;
        };
        peer.ready_pending = false;
        let capabilities = peer.capabilities.clone();
        let ready_tx =
            self.policy
                .and_then(|policy| match policy.peer_ready(source, &capabilities) {
                    Ok(tx) => tx,
                    Err(error) => {
                        self.node.report_runtime_error(&error);
                        None
                    }
                });
        if let Some(tx) = ready_tx {
            if capabilities.accepts_transactions && self.read(self.screen(&tx)).is_some() {
                let _ = self.send(source, NodeMessage::Tx(tx));
            }
        }
    }

    fn route(&mut self, source: SourceId, inbound: Inbound<N::Chain>) {
        let Some(peer) = self.peers.get_mut(&source) else {
            return;
        };
        if !peer.active.load(Ordering::Acquire) {
            return;
        }
        match inbound.message.as_ref() {
            NodeMessage::StatusRequest => {
                let head = if self.busy() {
                    self.head_changes
                        .as_ref()
                        .and_then(HeadChanges::latest)
                        .map(|head| head.parent)
                } else {
                    self.read(self.node.chain().head())
                };
                if let Some(head) = head {
                    let (chain_id, genesis) = self.node.chain().identity();
                    let _ = self.send(
                        source,
                        NodeMessage::StatusResponse {
                            chain_id,
                            genesis,
                            head,
                        },
                    );
                }
            }
            NodeMessage::StatusResponse {
                chain_id,
                genesis,
                head,
            } => {
                self.receive_status(source, *chain_id, *genesis, *head);
            }
            _ => {
                if peer.ready {
                    self.business(source, inbound);
                } else if peer.early.len() < EARLY_MESSAGES {
                    peer.early.push_back(inbound);
                }
            }
        }
    }

    fn receive_status(
        &mut self,
        source: SourceId,
        chain_id: u32,
        genesis: Hash,
        remote: ParentBind,
    ) {
        if (chain_id, genesis) != self.node.chain().identity()
            || (remote.height == 0 && remote.block_hash != genesis)
        {
            let _ = self.inbox.retire(source);
            self.peers.remove(&source);
            self.parents.remove(&source);
            self.transport.close_source(source);
            return;
        }
        let local_height = self
            .head_changes
            .as_ref()
            .and_then(HeadChanges::latest)
            .map(|head| head.parent.height);
        let Some(peer) = self.peers.get_mut(&source) else {
            return;
        };
        peer.remote = Some(remote.height);
        peer.status_seen = Some(Instant::now());
        if local_height.is_some_and(|height| self.node.download_target(remote.height) <= height) {
            peer.failures = 0;
            peer.retry_at = None;
        }
        let target = self.node.download_target(remote.height);
        match self.sync.as_mut() {
            Some(Sync::Probe {
                source: owner,
                remote_height,
                ..
            }) if *owner == source => {
                *remote_height = target;
            }
            Some(Sync::Download(dl)) if dl.source == source => {
                dl.remote_height = target;
            }
            _ => {}
        }
        if !peer.ready {
            peer.ready = true;
            peer.ready_pending = true;
            let early = std::mem::take(&mut peer.early);
            if !self.busy() {
                self.peer_ready(source);
            }
            for inbound in early {
                if !self.inbox.active(source) {
                    return;
                }
                self.business(source, inbound);
            }
        }
        if !self.busy() {
            self.plan_sync();
        }
        if matches!(&self.sync, Some(Sync::Download(dl)) if dl.source == source && !dl.abandoned) {
            self.drive_download();
        }
    }

    fn business(&mut self, source: SourceId, inbound: Inbound<N::Chain>) {
        // Do not attempt transactions or announcements against a writer whose
        // synchronization segment is in progress. Keep a limited queue for
        // transaction readiness and normal admission after publication.
        if self.busy()
            && matches!(
                inbound.message.as_ref(),
                NodeMessage::Tx(_)
                    | NodeMessage::Ext(_)
                    | NodeMessage::GetBlocks(_)
                    | NodeMessage::HashesRequest { .. }
            )
        {
            self.defer(source, inbound);
            return;
        }
        let update_pool = matches!(
            inbound.message.as_ref(),
            NodeMessage::Block(_)
                | NodeMessage::Blocks {
                    reply_to: BlockReply::Parent,
                    ..
                }
        ) && self.sync.is_none();
        match inbound.message.as_ref() {
            NodeMessage::Tx(tx) => self.transaction(source, tx, &inbound.message),
            NodeMessage::Block(_) => self.announce_block(source, inbound),
            NodeMessage::HashesRequest { end, limit } => self.serve_hashes(source, *end, *limit),
            NodeMessage::HashesResponse { end, hashes } => {
                self.receive_hashes(source, *end, hashes)
            }
            NodeMessage::GetBlocks(request) => self.serve_blocks(source, *request),
            NodeMessage::Blocks {
                reply_to: BlockReply::Parent,
                ..
            } => {
                self.receive_parent(source, inbound);
                self.drive_parent_queue(source);
            }
            NodeMessage::Blocks {
                reply_to: BlockReply::Range(id),
                ..
            } => self.receive_range(source, *id, inbound),
            NodeMessage::Ext(ext) => {
                if self.peers[&source]
                    .capabilities
                    .extensions
                    .contains(&ext.id())
                {
                    if let Some(policy) = self.policy {
                        if let Err(error) = policy.receive_extension(source, ext) {
                            self.node.report_runtime_error(&error);
                        }
                    }
                }
            }
            NodeMessage::StatusRequest | NodeMessage::StatusResponse { .. } => unreachable!(),
        }
        if update_pool && !self.busy() {
            self.head_update_pending = true;
        }
    }

    fn screen(&self, tx: &NetworkTxOf<N>) -> sys::Ret<TxPrecheck> {
        self.node.check_ingress_limit(tx.original_len())?;
        self.node.chain().precheck_network_tx(tx)
    }

    fn transaction(
        &mut self,
        source: SourceId,
        tx: &NetworkTxOf<N>,
        message: &Arc<NodeMessage<N::Chain>>,
    ) {
        let hash = tx.hash_with_fee();
        if self.seen_txs.contains(&hash) {
            return;
        }
        let Some(policy) = self.policy else {
            self.read(self.screen(tx));
            return;
        };
        if self.node.check_ingress_limit(tx.original_len()).is_err() {
            return;
        }
        match policy.submit_tx(self.node.chain(), tx) {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                self.node.report_runtime_error(&error);
                return;
            }
        }
        self.seen_txs.insert(hash);
        self.tx_order.push_back(hash);
        if self.tx_order.len() > TX_KNOWLEDGE {
            if let Some(old) = self.tx_order.pop_front() {
                self.seen_txs.remove(&old);
            }
        }
        self.broadcast(Some(source), Arc::clone(message), |capability| {
            capability.accepts_transactions
        });
    }

    fn broadcast(
        &self,
        except: Option<SourceId>,
        message: Arc<NodeMessage<N::Chain>>,
        allows: impl Fn(&PeerCapabilities) -> bool,
    ) {
        let sources: Vec<_> = {
            let state = self.inbox.lock();
            self.peers
                .iter()
                .filter(|(source, peer)| {
                    Some(**source) != except
                        && peer.ready
                        && allows(&peer.capabilities)
                        && state.sources.contains_key(source)
                })
                .map(|(source, _)| *source)
                .collect()
        };
        if !sources.is_empty() {
            self.transport.try_broadcast(&sources, message);
        }
    }

    fn send(&self, source: SourceId, message: NodeMessage<N::Chain>) -> Result<(), SendError> {
        if !self.inbox.active(source) {
            return Err(SendError::Disconnected);
        }
        self.transport.try_send(source, Arc::new(message))
    }

    fn serve_hashes(&self, source: SourceId, end: u64, limit: u16) {
        if end == 0 || !(1..=self.inbox.options.ancestor_limit()).contains(&limit) {
            return;
        }
        let count = u64::from(limit).min(end) as usize;
        let Some(hashes) = self.read(self.node.chain().block_hashes(end, count)) else {
            return;
        };
        if !hashes.is_empty() && hashes.len() <= count {
            let _ = self.send(
                source,
                NodeMessage::HashesResponse {
                    end,
                    hashes: hashes.into(),
                },
            );
        }
    }

    fn serve_blocks(&self, source: SourceId, request: BlockRequest) {
        let (reply_to, start, max_blocks, max_bytes) = match request {
            BlockRequest::Parent { height, max_bytes } => {
                (BlockReply::Parent, height, 1, max_bytes)
            }
            BlockRequest::Range {
                id,
                start,
                max_blocks,
                max_bytes,
            } => (BlockReply::Range(id), start, max_blocks, max_bytes),
        };
        if start == 0 || !(1..=MAX_BATCH).contains(&max_blocks) || max_bytes == 0 {
            return;
        }
        let max_bytes = (max_bytes as usize).min(self.inbox.options.max_message_bytes);
        let Some((tip, blocks)) = self.read(self.node.chain().network_blocks(
            start,
            max_blocks as usize,
            max_bytes,
        )) else {
            return;
        };
        if valid_blocks(start, tip.height, &blocks, max_blocks as usize, max_bytes).is_some() {
            let _ = self.send(
                source,
                NodeMessage::Blocks {
                    reply_to,
                    start,
                    remote_tip: tip.height,
                    blocks: blocks.into(),
                },
            );
        }
    }

    fn height_limited(&self) -> bool {
        self.node.chain().height_max().is_some_and(|max| {
            self.read(self.node.chain().head())
                .is_some_and(|head| head.height >= max)
        })
    }

    fn announce_block(&mut self, source: SourceId, inbound: Inbound<N::Chain>) {
        let NodeMessage::Block(block) = inbound.message.as_ref() else {
            unreachable!()
        };
        let bind = block.bind();
        let target = self.node.download_target(bind.height);
        if target < bind.height || self.height_limited() {
            return;
        }
        if self.sync.is_some() {
            if self
                .peers
                .get(&source)
                .and_then(|peer| peer.remote)
                .is_some_and(|height| bind.height > height)
            {
                let _ = self.send(source, NodeMessage::StatusRequest);
            }
            return;
        }
        let parent_hash = block.parent_hash();
        let message = Arc::clone(&inbound.message);
        match self.node.chain().submit_network_block(block, now()) {
            Ok(SubmitOutcome::Connected(_)) => {
                self.broadcast(Some(source), Arc::clone(&message), |_| true);
                self.retry_children(bind.block_hash);
            }
            Ok(SubmitOutcome::AlreadyKnown(_)) => self.retry_children(bind.block_hash),
            Ok(SubmitOutcome::Deferred(_)) => {}
            Err(error) if error.is("chain_parent_missing") => {
                self.orphans.insert(source, message);
                // Drop the inbound budget before requesting the parent.
                drop(inbound);
                if let Some(height) = bind.height.checked_sub(1).filter(|height| *height > 0) {
                    self.queue_parent(
                        source,
                        ParentBind {
                            height,
                            block_hash: parent_hash,
                        },
                    );
                }
            }
            Err(error) => self.node.report_runtime_error(&error),
        }
    }

    fn queue_parent(&mut self, source: SourceId, expected: ParentBind) {
        if self
            .parents
            .get(&source)
            .is_some_and(|p| p.expected == expected)
        {
            return;
        }
        let queue = self.parent_queue.entry(source).or_default();
        if queue.len() < ORPHAN_LIMIT && !queue.iter().any(|bind| *bind == expected) {
            queue.push_back(expected);
        }
        self.drive_parent_queue(source);
    }

    fn drive_parent_queue(&mut self, source: SourceId) {
        if self.sync.is_some() || self.parents.contains_key(&source) {
            return;
        }
        if !self.inbox.active(source) || self.height_limited() {
            self.parent_queue.remove(&source);
            return;
        }
        while let Some(expected) = self
            .parent_queue
            .get_mut(&source)
            .and_then(VecDeque::pop_front)
        {
            // An evicted child no longer needs its parent.
            if !self.orphans.by_parent.contains_key(&expected.block_hash) {
                continue;
            }
            if self
                .read(self.node.chain().known_network_block(expected))
                .unwrap_or(false)
            {
                self.retry_children(expected.block_hash);
                continue;
            }
            self.request_parent(source, expected, 1);
            if self.parents.contains_key(&source) {
                break;
            }
        }
        if self
            .parent_queue
            .get(&source)
            .is_some_and(VecDeque::is_empty)
        {
            self.parent_queue.remove(&source);
        }
    }

    fn request_parent(&mut self, source: SourceId, expected: ParentBind, depth: u16) {
        let opts = self.inbox.options;
        let limit = PARENT_DEPTH_LIMIT
            .min(opts.max_source_inbound_messages)
            .min(opts.max_inbound_messages);
        if usize::from(depth) > limit || self.parents.contains_key(&source) {
            return;
        }
        let Some((max_bytes, _)) = self.payload_budget(source) else {
            return;
        };
        if self
            .send(
                source,
                NodeMessage::GetBlocks(BlockRequest::Parent {
                    height: expected.height,
                    max_bytes,
                }),
            )
            .is_ok()
        {
            self.parents.insert(
                source,
                PendingParent {
                    expected,
                    max_bytes: max_bytes as usize,
                    depth,
                    sent: Instant::now(),
                },
            );
        }
    }

    fn receive_parent(&mut self, source: SourceId, inbound: Inbound<N::Chain>) {
        let Some(request) = self.parents.remove(&source) else {
            return;
        };
        if self.sync.is_some() || self.height_limited() {
            return;
        }
        let NodeMessage::Blocks {
            start,
            remote_tip,
            blocks,
            ..
        } = inbound.message.as_ref()
        else {
            unreachable!();
        };
        if valid_blocks(*start, *remote_tip, blocks, 1, request.max_bytes).is_none()
            || blocks[0].bind() != request.expected
        {
            self.refresh_status();
            return;
        }
        let block = &blocks[0];
        let bind = block.bind();
        let parent_hash = block.parent_hash();
        match self.node.chain().submit_network_block(block, now()) {
            Err(error) if error.is("chain_parent_missing") => {
                self.orphans.insert(source, Arc::clone(&inbound.message));
                drop(inbound);
                if let Some(height) = bind.height.checked_sub(1).filter(|height| *height > 0) {
                    self.request_parent(
                        source,
                        ParentBind {
                            height,
                            block_hash: parent_hash,
                        },
                        request.depth + 1,
                    );
                }
            }
            Ok(SubmitOutcome::Connected(_) | SubmitOutcome::AlreadyKnown(_)) => {
                drop(inbound);
                self.retry_children(bind.block_hash);
            }
            Ok(SubmitOutcome::Deferred(_)) => {}
            Err(error) => self.node.report_runtime_error(&error),
        }
    }

    // Replay every branch waiting for this parent, including descendants
    // connected by the replay itself. A failed sibling does not stop others.
    fn retry_children(&mut self, parent: Hash) {
        let mut ready = VecDeque::from([parent]);
        while let Some(parent) = ready.pop_front() {
            for orphan in self.orphans.take_parent(parent) {
                if self.height_limited() {
                    return;
                }
                self.retry_orphan(orphan, &mut ready);
            }
        }
    }

    fn retry_orphan(&mut self, orphan: Orphan<N::Chain>, ready: &mut VecDeque<Hash>) {
        let block = orphan.block();
        let hash = block.bind().block_hash;
        match self.node.chain().submit_network_block(block, now()) {
            Ok(SubmitOutcome::Connected(_)) => {
                self.head_update_pending = true;
                if matches!(orphan.message.as_ref(), NodeMessage::Block(_)) {
                    self.broadcast(Some(orphan.source), Arc::clone(&orphan.message), |_| true);
                }
                ready.push_back(hash);
            }
            Ok(SubmitOutcome::AlreadyKnown(_)) => ready.push_back(hash),
            Ok(SubmitOutcome::Deferred(_)) => {}
            Err(error) if error.is("chain_parent_missing") => {
                self.orphans.insert(orphan.source, orphan.message);
            }
            Err(error) => self.node.report_runtime_error(&error),
        }
    }

    fn check_orphans(&mut self) {
        if self.busy() || self.sync.is_some() {
            return;
        }
        if self.height_limited() {
            self.parents.clear();
            self.parent_queue.clear();
            self.orphans = Orphans::default();
            self.orphan_check_pending = false;
            return;
        }
        if self.parent_queue_check.elapsed() >= DEFERRED_POLL {
            self.parent_queue_check = Instant::now();
            // A request can expire or its source can disconnect without a reply.
            let sources: Vec<_> = self.parent_queue.keys().copied().collect();
            for source in sources {
                self.drive_parent_queue(source);
            }
        }
        if !std::mem::take(&mut self.orphan_check_pending) {
            return;
        }
        // Maintenance and sync batches may connect a parent on a side branch.
        let parents: Vec<_> = self
            .orphans
            .by_parent
            .values()
            .filter_map(|group| {
                let block = group.first()?.block();
                Some(ParentBind {
                    height: block.bind().height.checked_sub(1)?,
                    block_hash: block.parent_hash(),
                })
            })
            .collect();
        for parent in parents {
            if self
                .read(self.node.chain().known_network_block(parent))
                .unwrap_or(false)
            {
                self.retry_children(parent.block_hash);
            }
        }
    }
}

fn valid_blocks(
    start: u64,
    remote_tip: u64,
    blocks: &[impl BlockObject],
    max_blocks: usize,
    mut bytes: usize,
) -> Option<u64> {
    if start == 0 || blocks.is_empty() || blocks.len() > max_blocks {
        return None;
    }
    let end = start.checked_add(blocks.len() as u64 - 1)?;
    if end > remote_tip {
        return None;
    }
    for (height, block) in (start..=end).zip(blocks) {
        if block.bind().height != height || block.original_len() == 0 {
            return None;
        }
        bytes = bytes.checked_sub(block.original_len())?;
    }
    Some(end)
}

fn sync_log(args: std::fmt::Arguments<'_>) {
    sys::display::error(args);
}
