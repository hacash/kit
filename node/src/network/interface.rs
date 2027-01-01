//! Contracts implemented by transports, chain adapters and host policy.

use std::sync::Arc;

use chain::{ChainApi, HeadPosition, ParentBind, SubmitOutcome, TxPrecheck};
use field::Hash;
use sys::Ret;

use super::{
    Broadcast, ExtensionId, IngressError, IngressLease, Notice, PeerCapabilities, Pending,
    Priority, Query, ReplyOnce, SendError, SourceId,
};

/// All information needed by generic schedulers and per-source caches.
pub trait Message: Send + Sync + Sized {
    type Broadcast: Into<Arc<Self>> + Send;
    type DedupKey: Clone + std::hash::Hash + Eq + Send + Sync;
    fn priority(&self) -> Priority;
    fn dedup_key(&self) -> Option<Self::DedupKey>;
    fn retained_size(&self) -> usize;
}

/// Nonblocking operations. Admission does not promise delivery. Only the
/// network selects broadcast recipients. Broadcast only to peers with a
/// matching Status. Mark a recipient as informed after queue admission. A ban
/// must survive a new source ID.
pub trait Network<C: MessageTypes + ?Sized>: Send + Sync {
    /// Whether this transport wants routine block download progress.
    fn show_sync_progress(&self) -> bool {
        true
    }

    /// Optional display name supplied by the remote peer.
    fn peer_name(&self, _source: SourceId) -> Option<String> {
        None
    }
    fn send(&self, to: SourceId, notice: Arc<Notice<C>>) -> Result<(), SendError>;
    fn broadcast(&self, notice: Broadcast<C>);
    /// Start immediately. Full means the transport accepted no request.
    /// An admitted call completes with a response, remote rejection or
    /// transport failure. Dropping its future cancels the call.
    fn request(&self, to: SourceId, query: Query) -> Result<Pending<C>, SendError>;
    fn disconnect(&self, source: SourceId);
    fn ban(&self, source: SourceId, duration: std::time::Duration);
}

/// A fresh source starts with on_connected and ends with on_disconnected.
/// Deliver the first Status before business traffic, even with priority queues.
/// Pass negotiated capabilities once at open. The optional lease belongs to
/// one delivery. Clone it only when retaining the message after the callback.
/// On Full retry the original shared notice or returned reply with the same lease.
pub trait NodeHandler<C: MessageTypes + ?Sized>: Send + Sync {
    fn on_connected(
        &self,
        source: SourceId,
        capabilities: PeerCapabilities,
    ) -> Result<(), IngressError>;
    fn on_disconnected(&self, source: SourceId);
    fn on_notice(
        &self,
        source: SourceId,
        notice: Arc<Notice<C>>,
        lease: Option<&IngressLease>,
    ) -> Result<(), IngressError>;
    fn on_request(
        &self,
        source: SourceId,
        query: Query,
        reply: ReplyOnce<C>,
        lease: Option<&IngressLease>,
    ) -> Result<(), (IngressError, ReplyOnce<C>)>;
}

/// A session can absorb compatibility traffic or reply without involving Node.
pub enum Decoded<M, P> {
    Message(M),
    Reply(P),
    Ignore,
}

/// One codec per session. A packet includes its protocol discriminator but
/// excludes framing, checksums and socket ownership.
pub trait MessageCodec<M>: Send + Sync {
    type Packet;
    type Error;
    fn encode(&self, message: &M) -> Result<Vec<Self::Packet>, Self::Error>;
    fn decode(&self, packet: Self::Packet) -> Result<Decoded<M, Self::Packet>, Self::Error>;
}

pub trait TxObject: Send + Sync + 'static {
    fn original_len(&self) -> usize;
    fn hash(&self) -> Hash;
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

/// Object families used by messages and transport queues, independent of execution.
pub trait MessageTypes: Send + Sync {
    type Tx: TxObject;
    type Block: BlockObject;
    type Extension: ExtensionObject;
}

// Existing chain implementations do not have to change their associated types.
impl<C: NetworkChain + ?Sized> MessageTypes for C {
    type Tx = C::TxRef;
    type Block = C::BlockRef;
    type Extension = C::Ext;
}

/// The live Node's chain command surface. History service is optional.
pub trait NetworkChain: ChainApi {
    type TxRef: TxObject;
    type BlockRef: BlockObject;
    type Ext: ExtensionObject;

    /// Maximum legal serialized block size, when bounded by this chain.
    fn max_network_block_bytes(&self) -> Option<usize> {
        None
    }
    fn head(&self) -> Ret<ParentBind>;
    /// Complete deferred writes at the end of a download session.
    fn flush(&self) -> sys::Rerr {
        Ok(())
    }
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

    /// Fast range ending at the peer's advertised tip. Keep the response
    /// timestamp separate from the validation clock.
    fn sync_fast_network_tip(
        &self,
        blocks: &[Self::BlockRef],
        now: u64,
        _received_at: u64,
    ) -> Ret<Option<chain::sync::HeldBlock>> {
        self.sync_network_blocks_with_mode(blocks, now, true)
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
        if checked.hash != tx.hash() {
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
