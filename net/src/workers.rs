use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use crate::WireExtension;
use chain::{ChainCodec, ChainConfig};
use field::Hash;
use node::network::{
    BlockReply, BlockRequest, HistoryCapabilities, IngressError, IngressLease, NetworkEvent,
    NetworkIngress, NetworkTransport, NodeMessage, PeerCapabilities, SendError, SourceId,
};
use node::LocalChain;
use p2p::{ConnectionId, Inbound, InboundEvent, InboundFrame, TransportConfig, TransportSender};
use sys::Bytes;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinError;

use crate::handshake::PeerVersion;
use crate::message_codec::{
    self, CodecError, LEGACY_MIN_BLOCK_BYTES, MAX_BLOCKS, STATUS_REQUEST, STATUS_RESPONSE, TX,
};
use crate::peers::PeerBook;

const MAX_REQUESTS: usize = 64;
const KNOWN_TXS: usize = 2_000;
const KNOWN_BLOCKS: usize = 1_024;

#[derive(Default)]
struct KnownHashes {
    hashes: HashSet<Hash>,
    order: VecDeque<Hash>,
}

impl KnownHashes {
    fn remember(&mut self, hash: Hash, limit: usize) {
        if self.hashes.insert(hash) {
            self.order.push_back(hash);
            if self.order.len() > limit {
                if let Some(old) = self.order.pop_front() {
                    self.hashes.remove(&old);
                }
            }
        }
    }
}

#[derive(Default)]
struct KnownObjects {
    txs: KnownHashes,
    blocks: KnownHashes,
}

impl KnownObjects {
    fn contains<C: ChainConfig + 'static, X: WireExtension>(
        &self,
        message: &NodeMessage<LocalChain<C, X>>,
    ) -> bool {
        match message {
            NodeMessage::Tx(tx) => self.txs.hashes.contains(&tx.hash_with_fee()),
            NodeMessage::Block(block) => self.blocks.hashes.contains(&block.bind().block_hash),
            _ => false,
        }
    }

    fn remember<C: ChainConfig + 'static, X: WireExtension>(
        &mut self,
        message: &NodeMessage<LocalChain<C, X>>,
    ) {
        match message {
            NodeMessage::Tx(tx) => self.txs.remember(tx.hash_with_fee(), KNOWN_TXS),
            NodeMessage::Block(block) => {
                self.blocks.remember(block.bind().block_hash, KNOWN_BLOCKS)
            }
            NodeMessage::Blocks { blocks, .. } => {
                for block in blocks.iter() {
                    self.blocks.remember(block.bind().block_hash, KNOWN_BLOCKS);
                }
            }
            _ => {}
        }
    }
}
const CONTROL_FRAMES: usize = 4;
const CONTROL_BYTES: usize = 4 * 512;

pub(crate) struct Binding {
    capabilities: PeerCapabilities,
    active: AtomicBool,
    status_seen: AtomicBool,
    addr_requested: Mutex<Option<std::time::Instant>>,
    decoded: Budget,
    outbound: Budget,
    control_in: Budget,
    control_out: Budget,
    requests: Mutex<VecDeque<BlockRequest>>,
    known: Mutex<KnownObjects>,
}

impl Binding {
    pub(crate) fn new<X: WireExtension>(config: &TransportConfig, mode: &PeerVersion) -> Self {
        let max_reply_bytes = message_codec::max_block_bytes(config.max_frame_bytes);
        let min_reply_bytes = LEGACY_MIN_BLOCK_BYTES;
        Self {
            capabilities: PeerCapabilities {
                history: (mode.services & 1 != 0 && max_reply_bytes >= min_reply_bytes).then_some(
                    HistoryCapabilities {
                        min_reply_bytes: min_reply_bytes as u32,
                        max_reply_bytes: max_reply_bytes as u32,
                        max_blocks: MAX_BLOCKS as u32,
                    },
                ),
                accepts_transactions: mode.relay,
                extensions: X::TYPES
                    .iter()
                    .filter_map(|(kind, id)| mode.kinds.contains(kind).then_some(*id))
                    .collect(),
            },
            active: AtomicBool::new(true),
            status_seen: AtomicBool::new(false),
            addr_requested: Mutex::new(None),
            decoded: Budget::new(
                config.peer_inbound_frames,
                expanded_budget(config.peer_inbound_bytes),
            ),
            outbound: Budget::new(config.peer_outbound_frames, config.peer_outbound_bytes),
            control_in: Budget::new(CONTROL_FRAMES, CONTROL_BYTES),
            control_out: Budget::new(CONTROL_FRAMES, CONTROL_BYTES),
            requests: Mutex::new(VecDeque::new()),
            known: Mutex::new(KnownObjects::default()),
        }
    }
}

struct Budget {
    frames: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

struct Credit {
    _frame: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

impl Budget {
    fn new(frames: usize, bytes: usize) -> Self {
        Self {
            frames: Arc::new(Semaphore::new(frames.min(Semaphore::MAX_PERMITS))),
            bytes: Arc::new(Semaphore::new(bytes.min(Semaphore::MAX_PERMITS))),
        }
    }

    fn reserve(&self, bytes: usize) -> Option<Credit> {
        let frames = self.frames.clone().try_acquire_owned().ok()?;
        let bytes = self
            .bytes
            .clone()
            .try_acquire_many_owned(u32::try_from(bytes).ok()?)
            .ok()?;
        Some(Credit {
            _frame: frames,
            _bytes: bytes,
        })
    }
}

// Charge both the original backing buffer and the parser's expanded objects.
// The object component covers small references and fixed-cost metadata.
fn expanded_budget(bytes: usize) -> usize {
    bytes.saturating_mul(8)
}

pub(crate) struct Shared<C: ChainConfig + 'static, X: WireExtension> {
    pub(crate) config: TransportConfig,
    pub(crate) codec: ChainCodec<C>,
    socket: TransportSender,
    bindings: Mutex<HashMap<ConnectionId, Arc<Binding>>>,
    pub(crate) peers: Arc<PeerBook>,
    decoded: Budget,
    control_in: Budget,
    control_out: Budget,
    outbound: Budget,
    encode: Mutex<Option<mpsc::UnboundedSender<Encode<C, X>>>>,
}

impl<C: ChainConfig + 'static, X: WireExtension> Shared<C, X> {
    pub(crate) fn new(
        config: TransportConfig,
        socket: TransportSender,
        codec: ChainCodec<C>,
        peers: Arc<PeerBook>,
    ) -> Self {
        Self {
            decoded: Budget::new(config.inbound_frames, expanded_budget(config.inbound_bytes)),
            control_in: Budget::new(
                config.max_connections.saturating_mul(CONTROL_FRAMES),
                config.max_connections.saturating_mul(CONTROL_BYTES),
            ),
            control_out: Budget::new(
                config.max_connections.saturating_mul(CONTROL_FRAMES),
                config.max_connections.saturating_mul(CONTROL_BYTES),
            ),
            outbound: Budget::new(config.outbound_frames, config.outbound_bytes),
            config,
            codec,
            socket,
            bindings: Mutex::new(HashMap::new()),
            peers,
            encode: Mutex::new(None),
        }
    }

    pub(crate) fn bind(&self, id: ConnectionId, binding: Binding) {
        self.bindings
            .lock()
            .expect("P2P bindings")
            .insert(id, Arc::new(binding));
    }

    pub(crate) fn retire(&self, id: ConnectionId) -> bool {
        self.peers.retire(id);
        self.remove_binding(id)
    }

    pub(crate) fn remove_binding(&self, id: ConnectionId) -> bool {
        let binding = self.bindings.lock().expect("P2P bindings").remove(&id);
        if let Some(binding) = binding {
            binding.active.store(false, Ordering::Release);
            return true;
        }
        false
    }

    fn binding(&self, id: ConnectionId) -> Option<Arc<Binding>> {
        self.bindings
            .lock()
            .expect("P2P bindings")
            .get(&id)
            .cloned()
    }

    pub(crate) fn control(&self, id: ConnectionId, kind: u8) {
        if kind == 20 {
            let Some(binding) = self.binding(id) else {
                return;
            };
            if !binding.status_seen.load(Ordering::Acquire) {
                return;
            }
            let mut requested = binding
                .addr_requested
                .lock()
                .expect("peer discovery request");
            *requested = Some(std::time::Instant::now());
            if self.socket.try_send_body(id, kind, []).is_err() {
                *requested = None;
            }
        } else {
            let _ = self.socket.try_send_body(id, kind, []);
        }
    }

    pub(crate) fn close(&self, id: ConnectionId) {
        self.socket.disconnect(id);
    }

    fn enqueue(
        &self,
        targets: impl Iterator<Item = (ConnectionId, Arc<Binding>)>,
        message: Arc<NodeMessage<LocalChain<C, X>>>,
    ) -> Result<(), SendError> {
        let mut has_known_peer = false;
        let targets: Vec<_> = targets
            .filter(|(_, binding)| {
                if !binding.active.load(Ordering::Acquire) {
                    return false;
                }
                if let NodeMessage::Ext(ext) = message.as_ref() {
                    return binding.capabilities.extensions.contains(&ext.id());
                }
                if binding
                    .known
                    .lock()
                    .expect("peer knowledge")
                    .contains::<C, X>(&message)
                {
                    has_known_peer = true;
                    return false;
                }
                true
            })
            .collect();
        if targets.is_empty() && matches!(*message, NodeMessage::Ext(_)) {
            return Err(SendError::Unsupported);
        }
        if targets.is_empty() && has_known_peer {
            return Ok(());
        }
        let estimated = message_codec::estimate_encode(&message).map_err(map_codec_error)?;
        if estimated > self.config.max_frame_bytes {
            return Err(SendError::FrameTooLarge);
        }
        if let NodeMessage::GetBlocks(request) = message.as_ref() {
            let max_bytes = match *request {
                BlockRequest::Parent { max_bytes, .. } | BlockRequest::Range { max_bytes, .. } => {
                    max_bytes
                }
            };
            if max_bytes as usize > message_codec::max_block_bytes(self.config.max_frame_bytes) {
                return Err(SendError::FrameTooLarge);
            }
        }
        let charge = estimated + p2p::FRAME_HEADER_SIZE;
        let control = matches!(
            *message,
            NodeMessage::StatusRequest | NodeMessage::StatusResponse { .. }
        );
        let budget = if control {
            &self.control_out
        } else {
            &self.outbound
        };
        let credit = budget.reserve(charge).ok_or(SendError::Full)?;
        let mut recipients = Vec::new();
        let mut failure = SendError::Disconnected;
        for (id, binding) in targets {
            if !binding.active.load(Ordering::Acquire) {
                continue;
            }
            let budget = if control {
                &binding.control_out
            } else {
                &binding.outbound
            };
            let Some(credit) = budget.reserve(charge) else {
                failure = SendError::Full;
                continue;
            };
            recipients.push(Recipient {
                id,
                binding,
                _credit: credit,
            });
        }
        if recipients.is_empty() {
            return Err(failure);
        }
        self.encode
            .lock()
            .expect("P2P codec worker")
            .as_ref()
            .ok_or(SendError::Stopped)?
            .send(Encode {
                recipients,
                message,
                estimated,
                credit,
            })
            .map_err(|_| SendError::Stopped)
    }
}

impl<C: ChainConfig + 'static, X: WireExtension> NetworkTransport<LocalChain<C, X>>
    for Shared<C, X>
{
    fn try_send(
        &self,
        source: SourceId,
        message: Arc<NodeMessage<LocalChain<C, X>>>,
    ) -> Result<(), SendError> {
        let id = ConnectionId::from_raw(source.0);
        let binding = self.binding(id).ok_or(SendError::Disconnected)?;
        self.enqueue(std::iter::once((id, binding)), message)
    }

    fn try_broadcast(&self, sources: &[SourceId], message: Arc<NodeMessage<LocalChain<C, X>>>) {
        let targets = sources.iter().filter_map(|source| {
            let id = ConnectionId::from_raw(source.0);
            self.binding(id).map(|binding| (id, binding))
        });
        let _ = self.enqueue(targets, message);
    }

    fn close_source(&self, source: SourceId) {
        self.close(ConnectionId::from_raw(source.0));
    }
}

struct Recipient {
    id: ConnectionId,
    binding: Arc<Binding>,
    _credit: Credit,
}

struct Encode<C: ChainConfig + 'static, X: WireExtension> {
    recipients: Vec<Recipient>,
    message: Arc<NodeMessage<LocalChain<C, X>>>,
    estimated: usize,
    credit: Credit,
}

#[derive(Clone)]
struct EncodedBody {
    bytes: Bytes,
    _credit: Arc<Credit>,
}

impl AsRef<[u8]> for EncodedBody {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

fn encode<C: ChainConfig + 'static, X: WireExtension>(shared: &Shared<C, X>, job: Encode<C, X>) {
    if job
        .recipients
        .iter()
        .all(|peer| !peer.binding.active.load(Ordering::Acquire))
    {
        return;
    }
    let Ok(frame) = message_codec::encode(&job.message) else {
        for peer in job.recipients {
            shared.close(peer.id);
        }
        return;
    };
    if frame.body.len() > job.estimated {
        for peer in job.recipients {
            shared.close(peer.id);
        }
        return;
    }
    let body = EncodedBody {
        bytes: frame.body,
        _credit: Arc::new(job.credit),
    };
    let mut recipients = job.recipients;
    for attempt in 0..3 {
        let mut retry = Vec::new();
        for peer in recipients {
            if !peer.binding.active.load(Ordering::Acquire) {
                continue;
            }
            let mut known = peer.binding.known.lock().expect("peer knowledge");
            if known.contains::<C, X>(&job.message) {
                continue;
            }
            let result = if let NodeMessage::GetBlocks(request) = job.message.as_ref() {
                // Keep the request insertion and socket enqueue ordered against
                // response matching. Never hold this lock during retry delays.
                let mut pending = peer.binding.requests.lock().expect("P2P pending requests");
                let result = shared
                    .socket
                    .try_send_body(peer.id, frame.kind, body.clone());
                if result.is_ok() {
                    pending.retain(|previous| reply_key(*previous) != reply_key(*request));
                    if pending.len() == MAX_REQUESTS {
                        pending.pop_front();
                    }
                    pending.push_back(*request);
                }
                result
            } else {
                shared
                    .socket
                    .try_send_body(peer.id, frame.kind, body.clone())
            };
            match result {
                Ok(()) => known.remember::<C, X>(&job.message),
                Err(p2p::SendError::Full) if attempt < 2 => {
                    drop(known);
                    retry.push(peer);
                }
                Err(_) => shared.close(peer.id),
            }
        }
        if retry.is_empty() {
            break;
        }
        recipients = retry;
        // Every recipient gets a first attempt before any is retried. Limit
        // the total waiting time of this shared encoder job to two short
        // pauses, and leave all request locks released during each pause.
        thread::sleep(std::time::Duration::from_millis(5));
    }
}

fn reply_key(request: BlockRequest) -> BlockReply {
    match request {
        BlockRequest::Parent { .. } => BlockReply::Parent,
        BlockRequest::Range { id, .. } => BlockReply::Range(id),
    }
}

fn map_codec_error(error: CodecError) -> SendError {
    match error {
        CodecError::UnsupportedKind(_) | CodecError::UnsupportedExtension => SendError::Unsupported,
        CodecError::InsufficientBudget => SendError::BudgetTooSmall,
        _ => SendError::FrameTooLarge,
    }
}

pub(crate) struct Decode<C: ChainConfig + 'static, X: WireExtension> {
    id: ConnectionId,
    binding: Arc<Binding>,
    kind: u8,
    body: Bytes,
    pending: Option<BlockRequest>,
    charge: usize,
    raw_credit: Option<p2p::InboundCredit>,
    lease: Option<Arc<(Credit, Credit)>>,
    message: Option<Arc<NodeMessage<LocalChain<C, X>>>>,
}

fn fail<C: ChainConfig + 'static, X: WireExtension>(
    shared: &Shared<C, X>,
    binding: &Binding,
    id: ConnectionId,
) {
    binding.active.store(false, Ordering::Release);
    shared.close(id);
}

fn decode<C: ChainConfig + 'static, X: WireExtension>(
    shared: &Shared<C, X>,
    ingress: &NetworkIngress<LocalChain<C, X>>,
    mut job: Decode<C, X>,
) -> Option<Decode<C, X>> {
    if !job.binding.active.load(Ordering::Acquire) {
        return None;
    }
    if job.lease.is_none() {
        let control = matches!(job.kind, STATUS_REQUEST | STATUS_RESPONSE);
        let credits = if control {
            shared
                .control_in
                .reserve(512)
                .zip(job.binding.control_in.reserve(512))
        } else {
            shared
                .decoded
                .reserve(job.charge)
                .zip(job.binding.decoded.reserve(job.charge))
        };
        let Some(credits) = credits else {
            return Some(job);
        };
        job.lease = Some(Arc::new(credits));
        drop(job.raw_credit.take());
    }
    if job.message.is_none() {
        let result =
            message_codec::decode_budget(&shared.codec, job.kind, job.body.clone(), job.pending);
        let Ok(mut message) = result else {
            fail(shared, &job.binding, job.id);
            return None;
        };
        if let NodeMessage::GetBlocks(request) = &mut message {
            let limit = match request {
                BlockRequest::Parent { max_bytes, .. } => {
                    let cap = message_codec::max_block_bytes(shared.config.max_frame_bytes);
                    *max_bytes = (*max_bytes).min(cap as u32);
                    *max_bytes
                }
                BlockRequest::Range { max_bytes, .. } => {
                    let cap = message_codec::max_block_bytes(shared.config.max_frame_bytes);
                    *max_bytes = (*max_bytes).min(cap as u32);
                    *max_bytes
                }
            };
            if limit == 0 {
                return None;
            }
        }
        let ancestor_limit = ingress.ancestor_limit();
        match &message {
            NodeMessage::HashesRequest { limit, .. } if *limit > ancestor_limit => return None,
            NodeMessage::HashesResponse { hashes, .. }
                if hashes.len() > usize::from(ancestor_limit) =>
            {
                fail(shared, &job.binding, job.id);
                return None;
            }
            _ => {}
        }
        job.message = Some(Arc::new(message));
    }
    let message = job.message.as_ref().expect("decoded message");
    let status_matches = matches!(
        message.as_ref(),
        NodeMessage::StatusResponse { chain_id, genesis, head }
            if (*chain_id, *genesis) == shared.codec.identity()
                && (head.height != 0 || head.block_hash == *genesis)
    );
    // A response may immediately trigger another request with the same key.
    // Serialize delivery and removal against the outbound request insertion.
    let mut requests = job
        .pending
        .map(|_| job.binding.requests.lock().expect("P2P pending requests"));
    let request_index = match (job.pending, requests.as_ref()) {
        (Some(request), Some(requests)) => {
            match requests.iter().position(|pending| *pending == request) {
                Some(index) => Some(index),
                None => return None,
            }
        }
        _ => None,
    };
    let result = ingress.try_deliver(NetworkEvent::Message {
        source: SourceId(job.id.get()),
        message: Arc::clone(message),
        lease: Some(IngressLease::new(Arc::clone(
            job.lease.as_ref().expect("decode lease"),
        ))),
    });
    if result == Err(IngressError::Full) {
        drop(requests);
        return Some(job);
    }
    if result.is_ok() {
        if let (Some(requests), Some(index)) = (requests.as_mut(), request_index) {
            requests.remove(index);
        }
        drop(requests);
        job.binding
            .known
            .lock()
            .expect("peer knowledge")
            .remember::<C, X>(message);
    }
    if result.is_ok() && status_matches && !job.binding.status_seen.swap(true, Ordering::AcqRel) {
        sys::notice!("[P2P] accepted STATUS from connection {}", job.id.get());
    }
    None
}

fn prepare_decode<C: ChainConfig + 'static, X: WireExtension>(
    shared: &Shared<C, X>,
    message: InboundFrame,
    max_tx_bytes: usize,
) -> Option<Decode<C, X>> {
    let id = message.connection_id();
    let binding = shared.binding(id)?;
    if !binding.active.load(Ordering::Acquire) {
        return None;
    }
    let frame = message.frame();
    if frame.kind > 100
        && !X::TYPES
            .iter()
            .any(|(kind, ext)| frame.kind == *kind && binding.capabilities.extensions.contains(ext))
    {
        return None;
    }
    if frame.kind == TX && frame.body.len() > max_tx_bytes {
        return None;
    }
    shared.peers.touch(id);
    match frame.kind {
        18 if frame.body.is_empty() => {
            let _ = shared.socket.try_send_body(id, 19, []);
            return None;
        }
        20 if frame.body.is_empty() => {
            let _ = shared
                .socket
                .try_send_body(id, 21, shared.peers.addresses());
            return None;
        }
        21 => {
            let requested = binding
                .addr_requested
                .lock()
                .expect("peer discovery request")
                .take();
            if binding.status_seen.load(Ordering::Acquire)
                && requested
                    .is_some_and(|time| time.elapsed() <= std::time::Duration::from_secs(30))
            {
                shared.peers.learn(&frame.body);
            }
            return None;
        }
        19 => return None,
        22 => {
            fail(shared, &binding, id);
            return None;
        }
        _ => {}
    }
    let size = match message_codec::estimate_decode(frame.kind, &frame.body) {
        Ok(size) => size,
        Err(CodecError::UnsupportedKind(_)) => return None,
        Err(_) => {
            fail(shared, &binding, id);
            return None;
        }
    };
    let pending = if let Some(batch) = size.batch {
        let pending = binding
            .requests
            .lock()
            .expect("P2P pending requests")
            .iter()
            .find(|request| reply_key(**request) == batch.reply_to)
            .copied();
        Some(pending?)
    } else {
        None
    };
    let charge = frame
        .body
        .len()
        .saturating_mul(4)
        .saturating_add(size.objects.saturating_mul(256));
    let (frame, raw_credit) = message.into_parts();
    let body = Bytes::from_vec(frame.body);
    Some(Decode {
        id,
        binding,
        kind: frame.kind,
        body,
        pending,
        charge,
        raw_credit: Some(raw_credit),
        lease: None,
        message: None,
    })
}

/// A source is listed once while it is runnable. A worker returns its source
/// to the tail after each message, preserving order without pinning other
/// sources to the same worker.
pub(crate) struct DecodeQueue<C: ChainConfig + 'static, X: WireExtension> {
    state: Mutex<DecodeState<C, X>>,
    ready: Condvar,
}

struct DecodeState<C: ChainConfig + 'static, X: WireExtension> {
    stopped: bool,
    runnable: VecDeque<ConnectionId>,
    sources: HashMap<ConnectionId, VecDeque<Decode<C, X>>>,
}

impl<C: ChainConfig + 'static, X: WireExtension> Default for DecodeQueue<C, X> {
    fn default() -> Self {
        Self {
            state: Mutex::new(DecodeState {
                stopped: false,
                runnable: VecDeque::new(),
                sources: HashMap::new(),
            }),
            ready: Condvar::new(),
        }
    }
}

fn is_control<C: ChainConfig + 'static, X: WireExtension>(job: &Decode<C, X>) -> bool {
    matches!(job.kind, STATUS_REQUEST | STATUS_RESPONSE)
}

impl<C: ChainConfig + 'static, X: WireExtension> DecodeQueue<C, X> {
    fn push(&self, job: Decode<C, X>) {
        let mut state = self.state.lock().expect("P2P decode queue");
        if state.stopped {
            return;
        }
        let id = job.id;
        if !state.sources.contains_key(&id) {
            state.runnable.push_back(id);
            self.ready.notify_one();
        }
        let source = state.sources.entry(id).or_default();
        if is_control(&job) {
            let index = source
                .iter()
                .position(|item| !is_control(item))
                .unwrap_or(source.len());
            source.insert(index, job);
        } else {
            source.push_back(job);
        }
    }

    fn next(&self) -> Option<Decode<C, X>> {
        let mut state = self.state.lock().expect("P2P decode queue");
        while !state.stopped {
            if let Some(id) = state.runnable.pop_front() {
                return Some(
                    state
                        .sources
                        .get_mut(&id)
                        .and_then(VecDeque::pop_front)
                        .expect("runnable source has a frame"),
                );
            }
            state = self.ready.wait(state).expect("P2P decode queue");
        }
        None
    }

    fn completed(&self, id: ConnectionId, retry: Option<Decode<C, X>>) {
        let mut state = self.state.lock().expect("P2P decode queue");
        if let Some(job) = retry {
            if let Some(source) = state.sources.get_mut(&id) {
                // Preserve business order while allowing STATUS to bypass a
                // blocked business message during the handshake.
                let index = if is_control(&job) {
                    0
                } else {
                    source
                        .iter()
                        .position(|item| !is_control(item))
                        .unwrap_or(source.len())
                };
                source.insert(index, job);
            }
        }
        if let Some(queue) = state.sources.get(&id) {
            if queue.is_empty() {
                state.sources.remove(&id);
            } else {
                state.runnable.push_back(id);
                self.ready.notify_one();
            }
        }
    }

    fn retire(&self, id: ConnectionId) {
        let mut state = self.state.lock().expect("P2P decode queue");
        state.runnable.retain(|queued| *queued != id);
        let retired = state.sources.remove(&id);
        drop(state);
        drop(retired);
    }

    fn stop(&self) {
        let mut state = self.state.lock().expect("P2P decode queue");
        state.stopped = true;
        state.runnable.clear();
        let pending = std::mem::take(&mut state.sources);
        drop(state);
        self.ready.notify_all();
        drop(pending);
    }
}

pub(crate) struct StopWorkers<C: ChainConfig + 'static, X: WireExtension> {
    shared: Arc<Shared<C, X>>,
    decode: Arc<DecodeQueue<C, X>>,
    workers: Vec<thread::JoinHandle<()>>,
}

impl<C: ChainConfig + 'static, X: WireExtension> StopWorkers<C, X> {
    pub(crate) fn worker_exited(&self) -> bool {
        self.workers.iter().any(thread::JoinHandle::is_finished)
    }

    pub(crate) async fn join(mut self) -> Result<(), JoinError> {
        self.stop();
        let workers = std::mem::take(&mut self.workers);
        tokio::task::spawn_blocking(move || {
            let mut panicked = false;
            for worker in workers {
                panicked |= worker.join().is_err();
            }
            assert!(!panicked, "P2P codec worker panicked");
        })
        .await
    }

    fn stop(&self) {
        self.decode.stop();
        self.shared.encode.lock().expect("P2P codec worker").take();
    }
}

impl<C: ChainConfig + 'static, X: WireExtension> Drop for StopWorkers<C, X> {
    fn drop(&mut self) {
        self.stop();
    }
}

pub(crate) fn start<C: ChainConfig + 'static, X: WireExtension>(
    shared: Arc<Shared<C, X>>,
    ingress: NetworkIngress<LocalChain<C, X>>,
) -> Result<(Arc<DecodeQueue<C, X>>, StopWorkers<C, X>), (io::Error, StopWorkers<C, X>)> {
    let workers = thread::available_parallelism().map_or(2, |limit| limit.get().clamp(2, 4));
    let queue = Arc::new(DecodeQueue::default());
    let mut stop = StopWorkers {
        shared: shared.clone(),
        decode: queue.clone(),
        workers: Vec::new(),
    };
    for index in 0..workers {
        let queue = queue.clone();
        let shared = shared.clone();
        let ingress = ingress.clone();
        let worker = match thread::Builder::new()
            .name(format!("p2p-decode-{index}"))
            .spawn(move || {
                while let Some(job) = queue.next() {
                    let id = job.id;
                    let retry = decode(&shared, &ingress, job);
                    if retry.is_some() {
                        thread::sleep(std::time::Duration::from_millis(5));
                    }
                    queue.completed(id, retry);
                }
            }) {
            Ok(worker) => worker,
            Err(error) => return Err((error, stop)),
        };
        stop.workers.push(worker);
    }
    let (send, mut encode_queue) = mpsc::unbounded_channel();
    let worker = match thread::Builder::new()
        .name("p2p-encode".to_owned())
        .spawn(move || {
            while let Some(job) = encode_queue.blocking_recv() {
                encode(&shared, job);
            }
        }) {
        Ok(worker) => worker,
        Err(error) => return Err((error, stop)),
    };
    stop.workers.push(worker);
    *stop.shared.encode.lock().expect("P2P codec worker") = Some(send);
    Ok((queue, stop))
}

pub(crate) async fn deliver<C: ChainConfig + 'static, X: WireExtension>(
    mut inbound: Inbound,
    ingress: NetworkIngress<LocalChain<C, X>>,
    shared: Arc<Shared<C, X>>,
    queue: Arc<DecodeQueue<C, X>>,
) {
    let max_tx_bytes = ingress.max_tx_bytes();
    while let Some(event) = inbound.recv().await {
        match event {
            InboundEvent::Registered { id } => {
                if let Some(binding) = shared.binding(id) {
                    let result = ingress.try_deliver(NetworkEvent::Opened(
                        SourceId(id.get()),
                        binding.capabilities.clone(),
                    ));
                    if result.is_err() {
                        fail(&shared, &binding, id);
                    }
                }
            }
            InboundEvent::Message(message) => {
                if let Some(job) = prepare_decode(&shared, message, max_tx_bytes) {
                    queue.push(job);
                }
            }
            InboundEvent::Closed { id, .. } => {
                queue.retire(id);
                if shared.retire(id) {
                    let _ = ingress.try_deliver(NetworkEvent::Closed(SourceId(id.get())));
                }
            }
        }
        tokio::task::consume_budget().await;
    }
    queue.stop();
    for (id, binding) in shared.bindings.lock().expect("P2P bindings").drain() {
        binding.active.store(false, Ordering::Release);
        let _ = ingress.try_deliver(NetworkEvent::Closed(SourceId(id.get())));
    }
}
