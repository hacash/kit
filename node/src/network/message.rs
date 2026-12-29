//! Typed requests, peer capabilities and outcomes exchanged with a transport.

use std::sync::Arc;
use std::time::Duration;

use chain::ParentBind;
use field::Hash;

use super::{BlockObject, ExtensionObject, Message, MessageTypes, TxObject};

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
/// lifetime and must never reopen an ID after calling `on_disconnected`.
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
    /// Maximum number of hashes including the endpoint.
    pub max_hashes: u16,
    pub max_inflight: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PeerCapabilities {
    pub history: Option<HistoryCapabilities>,
    pub accepts_transactions: bool,
    pub extensions: Arc<[ExtensionId]>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub chain_id: u32,
    pub genesis: Hash,
    pub head: ParentBind,
}

impl Status {
    pub fn matches(&self, identity: (u32, Hash)) -> bool {
        (self.chain_id, self.genesis) == identity
            && (self.head.height != 0 || self.head.block_hash == self.genesis)
    }
}

pub enum Notice<M: MessageTypes + ?Sized> {
    Tx(M::Tx),
    Block(M::Block),
    Ext(M::Extension),
    Status(Status),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Query {
    Hashes {
        end: u64,
        limit: u16,
    },
    Range {
        start: u64,
        max_blocks: u32,
        max_bytes: u32,
    },
}

pub enum Answer<M: MessageTypes + ?Sized> {
    Hashes {
        end: u64,
        hashes: Arc<[Hash]>,
    },
    /// A complete, possibly short prefix. Only the receiver decides what to request next.
    Range {
        start: u64,
        max_blocks: u32,
        max_bytes: u32,
        remote_tip: u64,
        blocks: Arc<[M::Block]>,
    },
}

/// A business rejection that a responder can send to the caller.
/// Admission and transport failures have separate types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    InvalidRequest,
    Unknown(u8),
    NotFound,
    Pruned,
    Busy,
    BudgetTooSmall,
    BranchChanged,
    Unsupported,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Priority {
    Low,
    Normal,
    High,
    Critical,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DedupKey {
    Tx(Hash),
    Block(Hash),
}

/// A checked, shared notification. Only transactions and blocks may be
/// fanned out. Forwarding never clones or rebinds the sealed payload.
pub struct Broadcast<C: MessageTypes + ?Sized>(Arc<Notice<C>>);
impl<C: MessageTypes + ?Sized> Broadcast<C> {
    pub fn tx(tx: C::Tx) -> Self {
        Self(Arc::new(Notice::Tx(tx)))
    }
    pub fn block(block: C::Block) -> Self {
        Self(Arc::new(Notice::Block(block)))
    }
    pub fn from_shared(message: Arc<Notice<C>>) -> Option<Self> {
        matches!(*message, Notice::Tx(_) | Notice::Block(_)).then_some(Self(message))
    }
}
impl<C: MessageTypes + ?Sized> From<Broadcast<C>> for Arc<Notice<C>> {
    fn from(value: Broadcast<C>) -> Self {
        value.0
    }
}

impl<C: MessageTypes + ?Sized> Message for Notice<C> {
    type Broadcast = Broadcast<C>;
    type DedupKey = DedupKey;
    fn priority(&self) -> Priority {
        match self {
            Self::Block(_) => Priority::Critical,
            Self::Status(_) => Priority::High,
            Self::Tx(_) => Priority::Low,
            Self::Ext(_) => Priority::Normal,
        }
    }
    fn dedup_key(&self) -> Option<DedupKey> {
        match self {
            Self::Tx(tx) => Some(DedupKey::Tx(tx.hash())),
            Self::Block(block) => Some(DedupKey::Block(block.bind().block_hash)),
            _ => None,
        }
    }
    fn retained_size(&self) -> usize {
        match self {
            Self::Tx(tx) => tx.original_len(),
            Self::Block(block) => block.original_len(),
            Self::Ext(ext) => ext.retained_size(),
            Self::Status(_) => 0,
        }
    }
}

impl<C: MessageTypes + ?Sized> Answer<C> {
    pub fn retained_size(&self) -> usize {
        match self {
            Self::Range { blocks, .. } => blocks.iter().fold(0usize, |n, block| {
                n.saturating_add(block.original_len().max(1))
            }),
            Self::Hashes { hashes, .. } => hashes.len().saturating_mul(std::mem::size_of::<Hash>()),
        }
    }
}

/// Owns an adapter's allocation permit through processing, including while
/// Node temporarily holds a message for readiness or an earlier block range.
#[derive(Clone)]
pub struct IngressLease {
    _permit: Arc<dyn Send + Sync>,
}

impl IngressLease {
    pub fn new(permit: impl Send + Sync + 'static) -> Self {
        Self {
            _permit: Arc::new(permit),
        }
    }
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
