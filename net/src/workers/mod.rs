//! Worker lifecycle and shared per-connection state. Outbound and inbound jobs hold budget credits until delivery.

mod budget;

mod lifecycle;
use budget::{expanded_budget, Budget, Credit};
pub(crate) use lifecycle::start;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use chain::ChainConfig;
use node::network::{DedupKey, NodeHandler, SourceId};
use node::LocalChain;
use p2p::{ConnectionId, Inbound, InboundEvent, TransportConfig, TransportSender};
use queue::SendQueue;

use crate::handshake::PeerVersion;
use crate::message_codec::{SessionCodec, WireProtocol};
use crate::peers::PeerBook;
use crate::WireExtension;

mod decode;
mod encode;
mod knowledge;
mod queue;

use decode::{fail, prepare_decode};
use encode::Encode;
use knowledge::KnownObjects;
use queue::DecodeQueue;

const CONTROL_FRAMES: usize = 4;
// Include the decoder's expansion and object allowance for every Status layout.
const CONTROL_FRAME_BYTES: usize = 4 * crate::message_codec::MAX_STATUS_LEN + 256;
const CONTROL_BYTES: usize = CONTROL_FRAMES * CONTROL_FRAME_BYTES;

pub(crate) struct Binding<C: ChainConfig + 'static, X: WireExtension> {
    codec: SessionCodec<C, X>,
    active: AtomicBool,
    addr_requested: Mutex<Option<std::time::Instant>>,
    decoded: Budget,
    outbound: Budget,
    control_in: Budget,
    control_out: Budget,
    known: Mutex<KnownObjects<DedupKey>>,
}

impl<C: ChainConfig + 'static, X: WireExtension> Binding<C, X> {
    pub(crate) fn new(shared: &Shared<C, X>, mode: &PeerVersion) -> Self {
        let config = &shared.config;
        Self {
            codec: shared.protocol.session(
                config.max_frame_bytes,
                mode.services,
                mode.relay,
                &mode.kinds,
            ),
            active: AtomicBool::new(true),
            addr_requested: Mutex::new(None),
            decoded: Budget::new(
                config.peer_inbound_frames,
                expanded_budget(config.peer_inbound_bytes),
            ),
            outbound: Budget::new(config.peer_outbound_frames, config.peer_outbound_bytes),
            control_in: Budget::new(CONTROL_FRAMES, CONTROL_BYTES),
            control_out: Budget::new(CONTROL_FRAMES, CONTROL_BYTES),
            known: Mutex::new(KnownObjects::default()),
        }
    }
}

pub(crate) struct Shared<C: ChainConfig + 'static, X: WireExtension> {
    pub(crate) config: TransportConfig,
    protocol: WireProtocol<C>,
    socket: TransportSender,
    bindings: Mutex<HashMap<ConnectionId, Arc<Binding<C, X>>>>,
    pub(crate) peers: Arc<PeerBook>,
    decoded: Budget,
    control_in: Budget,
    control_out: Budget,
    outbound: Budget,
    encode: SendQueue<Encode<C, X>>,
}

impl<C: ChainConfig + 'static, X: WireExtension> Shared<C, X> {
    pub(crate) fn new(
        config: TransportConfig,
        socket: TransportSender,
        protocol: WireProtocol<C>,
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
            protocol,
            socket,
            bindings: Mutex::new(HashMap::new()),
            peers,
            encode: SendQueue::default(),
        }
    }

    pub(crate) fn bind(&self, id: ConnectionId, binding: Binding<C, X>) {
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
            binding.codec.calls.close();
            return true;
        }
        false
    }

    fn binding(&self, id: ConnectionId) -> Option<Arc<Binding<C, X>>> {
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
            if !binding.codec.matched_status() {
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
        if let Some(binding) = self.binding(id) {
            binding.active.store(false, Ordering::Release);
        }
        self.socket.disconnect(id);
    }
}

pub(crate) async fn deliver<C: ChainConfig + 'static, X: WireExtension>(
    mut inbound: Inbound,
    ingress: Arc<dyn NodeHandler<LocalChain<C, X>>>,
    shared: Arc<Shared<C, X>>,
    queue: Arc<DecodeQueue<C, X>>,
) {
    while let Some(event) = inbound.recv().await {
        match event {
            InboundEvent::Registered { id } => {
                if let Some(binding) = shared.binding(id) {
                    // Publish any compatibility prelude before Node can send
                    // its own Status and before dispatching inbound frames.
                    if let Some(packet) = binding.codec.opening() {
                        if shared
                            .socket
                            .try_send_body(id, packet.kind, packet.body)
                            .is_err()
                        {
                            fail(&shared, &binding, id);
                            continue;
                        }
                    }
                    let result = ingress
                        .on_connected(SourceId(id.get()), binding.codec.capabilities().clone());
                    if result.is_err() {
                        fail(&shared, &binding, id);
                    }
                }
            }
            InboundEvent::Message(message) => {
                if let Some(job) = prepare_decode(&shared, message, ingress.as_ref()) {
                    queue.push(job);
                }
            }
            InboundEvent::Closed { id, .. } => {
                queue.retire(id);
                if shared.retire(id) {
                    ingress.on_disconnected(SourceId(id.get()));
                }
            }
        }
        tokio::task::consume_budget().await;
    }
    queue.stop();
    for (id, binding) in shared.bindings.lock().expect("P2P bindings").drain() {
        binding.active.store(false, Ordering::Release);
        binding.codec.calls.close();
        ingress.on_disconnected(SourceId(id.get()));
    }
}
