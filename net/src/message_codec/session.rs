//! Compatibility with unnumbered replies, zero-ID parents and the old
//! two-frame status exchange is confined to this session.
use super::*;
use chain::{ChainCodec, ChainConfig};
use node::network::{
    Decoded, HistoryCapabilities, MessageCodec, Notice, PeerCapabilities, Priority, Status,
};
use node::{HeadChanges, LocalChain, Node, NodeConfig};
use std::marker::PhantomData;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

pub(super) type Object<C, X> = WireMessage<LocalChain<C, X>>;

/// Shared immutable inputs to the protocol. A new connection gets its own
/// negotiation result, reply mappings and status state.
pub struct WireProtocol<C: ChainConfig> {
    chain: ChainCodec<C>,
    heads: HeadChanges,
    max_tx_bytes: usize,
}

impl<C: ChainConfig + 'static> WireProtocol<C> {
    pub fn for_node<N, X>(node: &Node<N>) -> Ret<Self>
    where
        N: NodeConfig<Chain = LocalChain<C, X>>,
        X: node::network::ExtensionObject,
    {
        Ok(Self {
            chain: node.codec(),
            heads: node.head_changes()?,
            max_tx_bytes: node.max_tx_bytes(),
        })
    }

    pub fn heads(&self) -> &HeadChanges {
        &self.heads
    }

    pub fn identity(&self) -> (u32, field::Hash) {
        self.chain.identity()
    }

    pub fn session<X: WireExtension>(
        &self,
        frame_bytes: usize,
        services: u64,
        relay: bool,
        kinds: &[u8],
    ) -> SessionCodec<C, X> {
        let current = services & SYNC_SERVICE != 0 && kinds.contains(&STATUS);
        let max_reply_bytes = if current {
            frame_bytes.saturating_sub(current::RANGE_HEADER + 4)
        } else {
            max_block_bytes(frame_bytes)
        };
        let caps = PeerCapabilities {
            history: (services & 1 != 0 && max_reply_bytes >= MIN_BLOCK_REPLY_BYTES).then_some(
                HistoryCapabilities {
                    min_reply_bytes: MIN_BLOCK_REPLY_BYTES as u32,
                    max_reply_bytes: max_reply_bytes as u32,
                    max_blocks: if current { u32::MAX } else { MAX_BLOCKS as u32 },
                    max_hashes: if current { u16::MAX } else { 81 },
                    max_inflight: 8,
                },
            ),
            accepts_transactions: relay,
            extensions: X::TYPES
                .iter()
                .filter_map(|(kind, id)| kinds.contains(kind).then_some(*id))
                .collect(),
        };
        SessionCodec {
            chain: self.chain.clone(),
            heads: self.heads.clone(),
            max_tx_bytes: self.max_tx_bytes,
            caps,
            frame_bytes,
            status: StatusFormat::negotiate(kinds, self.chain.identity().0),
            matched_status: AtomicBool::new(false),
            current,
            calls: Arc::new(calls::Calls::new(current)),
            extension: PhantomData,
        }
    }
}

pub struct SessionCodec<C: ChainConfig + 'static, X: WireExtension> {
    pub(super) chain: ChainCodec<C>,
    heads: HeadChanges,
    max_tx_bytes: usize,
    caps: PeerCapabilities,
    frame_bytes: usize,
    status: StatusFormat,
    matched_status: AtomicBool,
    pub(crate) current: bool,
    pub(crate) calls: Arc<
        calls::Calls<Result<node::network::Response<LocalChain<C, X>>, node::network::Failure>>,
    >,
    extension: PhantomData<X>,
}

impl<C: ChainConfig + 'static, X: WireExtension> SessionCodec<C, X> {
    pub fn opening(&self) -> Option<EncodedMessage> {
        self.status.opening()
    }

    pub fn capabilities(&self) -> &PeerCapabilities {
        &self.caps
    }
    pub fn matched_status(&self) -> bool {
        self.matched_status.load(Ordering::Acquire)
    }

    pub fn accepts(&self, message: &Object<C, X>) -> bool {
        match message {
            WireMessage::Notice(n) => match n.as_ref() {
                Notice::Tx(_) => self.caps.accepts_transactions,
                Notice::Ext(ext) => self.caps.extensions.contains(&ext.id()),
                _ => true,
            },
            _ => true,
        }
    }

    /// Estimate before serializing and enforce the negotiated frame budget.
    pub fn estimate(&self, message: &Object<C, X>) -> Result<usize, CodecError> {
        let len = match message {
            WireMessage::Notice(n) => match n.as_ref() {
                Notice::Status(value) => self.status.size(value)?,
                _ => estimate_encode(message)?,
            },
            WireMessage::Request(Request {
                query: Query::Range { max_bytes, .. },
                ..
            }) if !self.current && *max_bytes as usize > max_block_bytes(self.frame_bytes) => {
                return Err(CodecError::FrameTooLarge)
            }
            _ if self.current => current::estimate(message, self.frame_bytes)?,
            _ => estimate_encode(message)?,
        };
        if len > self.frame_bytes {
            return Err(CodecError::FrameTooLarge);
        }
        Ok(len)
    }

    /// Cheap framing checks precede allocation of object and parser budgets.
    pub fn inspect(&self, kind: u8, body: &[u8]) -> Result<Option<(Priority, usize)>, CodecError> {
        if matches!(kind, STATUS | STATUS_REQUEST | STATUS_RESPONSE) {
            self.status.check(kind, body)?;
            return Ok(Some((Priority::High, 1)));
        }
        // Discard pre-Status business packets in socket order, before any
        // parsing, priority scheduling, or per-source knowledge updates.
        if !self.matched_status() {
            return Ok(None);
        }
        if current::is_kind(kind) {
            return if self.current {
                Ok(Some((Priority::Normal, current::inspect::<C>(kind, body)?)))
            } else {
                Ok(None)
            };
        }
        if self.current && matches!(kind, HASHES_REQUEST | HASHES_RESPONSE | GET_BLOCKS | BLOCKS) {
            return Ok(None);
        }
        if kind > 100
            && !X::TYPES
                .iter()
                .any(|(k, id)| *k == kind && self.caps.extensions.contains(id))
        {
            return Ok(None);
        }
        if kind == TX && body.len() > self.max_tx_bytes {
            return Ok(None);
        }
        let size = match estimate_decode(kind, body) {
            Ok(size) => size,
            Err(CodecError::UnsupportedKind(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let priority = match kind {
            BLOCK => Priority::Critical,
            TX => Priority::Low,
            _ => Priority::Normal,
        };
        Ok(Some((priority, size.objects)))
    }

    fn legacy_reply(&self) -> Result<EncodedMessage, CodecError> {
        let (chain_id, genesis) = self.chain.identity();
        let head = self.heads.latest().ok_or(CodecError::InvalidHeight)?.parent;
        self.status.packet(&Status {
            chain_id,
            genesis,
            head,
        })
    }
}

impl<C: ChainConfig + 'static, X: WireExtension> MessageCodec<Object<C, X>> for SessionCodec<C, X> {
    type Packet = EncodedMessage;
    type Error = CodecError;

    fn encode(&self, message: &Object<C, X>) -> Result<Vec<EncodedMessage>, CodecError> {
        if let WireMessage::Notice(n) = message {
            if let Notice::Status(status) = n.as_ref() {
                return Ok(vec![self.status.packet(status)?]);
            }
        }
        if let WireMessage::Request(request) = message {
            if !self.calls.activate(request.id) {
                return Ok(vec![]);
            }
        }
        if self.current && !matches!(message, WireMessage::Notice(_)) {
            return Ok(vec![current::encode(message, self.frame_bytes)?]);
        }
        Ok(vec![encode(message)?])
    }

    fn decode(
        &self,
        packet: EncodedMessage,
    ) -> Result<Decoded<Object<C, X>, EncodedMessage>, CodecError> {
        let EncodedMessage { kind, body } = packet;
        if matches!(kind, STATUS | STATUS_REQUEST | STATUS_RESPONSE) {
            self.status.check(kind, &body)?;
            if kind == STATUS_REQUEST {
                return self.legacy_reply().map(Decoded::Reply);
            }
            let value = self.status.decode(&body)?;
            if value.matches(self.chain.identity()) {
                self.matched_status.store(true, Ordering::Release);
            }
            return Ok(Decoded::Message(WireMessage::Notice(Arc::new(
                Notice::Status(value),
            ))));
        }
        if current::is_kind(kind) {
            if !self.current {
                return Ok(Decoded::Ignore);
            }
            return current::decode(self, kind, body);
        }
        if self.current && matches!(kind, HASHES_REQUEST | HASHES_RESPONSE | GET_BLOCKS | BLOCKS) {
            return Ok(Decoded::Ignore);
        }
        let pending = if matches!(kind, HASHES_RESPONSE | BLOCKS) {
            let Some(request) = self.calls.lookup(kind, &body)? else {
                return Ok(Decoded::Ignore);
            };
            Some(request)
        } else {
            None
        };
        let mut message = decode_budget(&self.chain, kind, body, pending)?;
        if let WireMessage::Request(Request {
            query: Query::Range { max_bytes, .. },
            ..
        }) = &mut message
        {
            *max_bytes = (*max_bytes).min(max_block_bytes(self.frame_bytes) as u32);
        }
        Ok(Decoded::Message(message))
    }
}
