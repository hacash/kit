//! Execution-only canonical import. The caller owns the exclusive writer
//! before opening a live Chain. Coverage comes from a trusted local index,
//! never a peer announcement. No worker or database scheduling lives here.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use base::BlockRefOf;
use field::Hash;
use sys::{errc, Bytes, Ret};

use crate::cap::{ExecCap, TrustCred, TrustedLinearSource};
use crate::state::{
    Checkpoint, MemOverlay, ParentBind, SnapshotId, StateOverlay, StateRead, StateSnapshot,
};
use crate::storage::{BodyTicket, CommitMeta, SharedStorageBatch, Storage};
use crate::{codes, Engine, ExecutionConfig};

/// Where the canonical body is retained after the import.
pub enum FastBody {
    /// Fetch once from this engine's block store.
    Stored,
    /// Persist a new body before publishing its stable height.
    Import(Bytes),
    /// State-only reconstruction against a separate immutable archive.
    /// No local bodies or stable index are built. Not for live node stores.
    External(Bytes),
}

/// A body decoded by this engine's codec, never constructed from a caller's
/// unsealed BlockRef.
pub struct FastBlock<K: ExecutionConfig> {
    block: BlockRefOf<K>,
    origin: Arc<dyn Storage>,
    retention: Retention,
}

enum Retention {
    Stored(Option<BodyTicket>),
    Import,
    External,
}

impl<K: ExecutionConfig> Engine<K> {
    pub fn decode_fast(&self, height: u64, hash: Hash, source: FastBody) -> Ret<FastBlock<K>> {
        let (bytes, retention) = match source {
            FastBody::Stored => {
                let (bytes, ticket) = self.storage().load_for_replay(height, &hash)?;
                (bytes, Retention::Stored(ticket))
            }
            FastBody::Import(bytes) => (bytes, Retention::Import),
            FastBody::External(bytes) => (bytes, Retention::External),
        };
        let block = self.decode_block(bytes)?;
        if block.block().header.height != height || block.hash() != hash {
            return Err(errc(
                codes::IDENTITY_MISMATCH,
                "fast sync body disagrees with its index",
            ));
        }
        Ok(FastBlock {
            block,
            origin: self.storage().clone(),
            retention,
        })
    }
}

// Decouple the read cache from WAL flush frequency. Keep two windows of
// recent writes, rotating only when the older one is covered by the pinned
// durable root. No reads have to walk a chain of unacknowledged batches.
// A deletion is a hit, not a miss. Only the execution thread sees these
// maps; persistence owns immutable VersionSteps, never a mutable snapshot.
const HOT_BLOCKS: u64 = 128;
const HOT_BYTES: usize = 8 * 1024 * 1024;
type Changes = HashMap<Vec<u8>, Option<Vec<u8>>>;

#[derive(Clone)]
struct View {
    durable: Arc<dyn StateSnapshot>,
    previous: Arc<Changes>,
    active: Arc<Changes>,
    bind: ParentBind,
    id: SnapshotId,
}

impl StateRead for View {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        match self.active.get(key).or_else(|| self.previous.get(key)) {
            Some(value) => Ok(value.clone()),
            None => self.durable.get(key),
        }
    }
}

// Private materialized read root, used solely to fork a fresh MemOverlay.
// It never escapes to Storage as a durable base.
impl StateSnapshot for View {
    fn fork(&self) -> Box<dyn StateOverlay> {
        Box::new(MemOverlay::new(Arc::new(self.clone())))
    }
    fn parent(&self) -> Option<Arc<dyn StateSnapshot>> {
        None
    }
    fn delta(&self) -> Option<&Arc<crate::state::FrozenDelta>> {
        None
    }
    fn depth(&self) -> u64 {
        0
    }
    fn id(&self) -> SnapshotId {
        self.id
    }
    fn bind(&self) -> ParentBind {
        self.bind
    }
    fn checkpoint_record(&self) -> Checkpoint {
        self.durable.checkpoint_record()
    }
}

/// A linear stream. The scheduler bounds queued writes and acknowledges them in order.
pub struct FastCursor<K: ExecutionConfig> {
    engine: Arc<Engine<K>>,
    cap: ExecCap,
    view: Arc<View>,
    batch: SharedStorageBatch,
    tickets: Vec<BodyTicket>,
    pending: VecDeque<SnapshotId>,
    previous_end: u64,
    active_bytes: usize,
    batch_receipt_bytes: usize,
    external: Option<bool>,
    indexed: bool,
    clear_recovery: bool,
}

fn empty_batch() -> SharedStorageBatch {
    SharedStorageBatch {
        steps: Vec::new(),
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: None,
    }
}

impl<K: ExecutionConfig> FastCursor<K> {
    pub fn new(engine: Arc<Engine<K>>, source: TrustedLinearSource) -> Ret<Self> {
        let durable = engine.durable_snapshot();
        let bind = durable.bind();
        if bind.height.checked_add(1) != Some(source.start_height)
            || source.end_height.checked_sub(bind.height) != Some(source.hashes.len() as u64)
            || source.hashes.is_empty()
        {
            return Err(errc(
                codes::TRUST_CRED_INVALID,
                "expected contiguous coverage after durable tip",
            ));
        }
        let recovery = engine.recovery_at(durable.as_ref())?;
        if !recovery.blocks.is_empty() {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "cannot fast sync over live recovery blocks",
            ));
        }
        let cap = engine.cap_trusted(TrustCred::LinearSource(source))?;
        let indexed = engine.storage().canonical_tip()?.is_some();
        let view = Arc::new(View {
            id: durable.id(),
            bind,
            durable,
            active: Arc::default(),
            previous: Arc::default(),
        });
        Ok(Self {
            engine,
            cap,
            view,
            batch: empty_batch(),
            tickets: Vec::new(),
            pending: VecDeque::new(),
            previous_end: bind.height,
            active_bytes: 0,
            batch_receipt_bytes: 0,
            external: None,
            indexed,
            clear_recovery: !recovery.marker.is_empty(),
        })
    }

    pub fn apply(&mut self, frame: FastBlock<K>) -> Ret<usize> {
        if !Arc::ptr_eq(self.engine.storage(), &frame.origin) {
            return Err(errc(codes::IDENTITY_MISMATCH, "foreign fast sync storage"));
        }
        let external = matches!(frame.retention, Retention::External);
        if self.external.is_some_and(|old| old != external) {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "mixed external and local fast sync",
            ));
        }
        let block = frame.block;
        let out = self
            .engine
            .execute_inner(self.view.clone(), &block, &self.cap, true)?;
        drop(out.snapshot);
        let view = Arc::make_mut(&mut self.view);
        // Every newer change shadows the entire older window, including
        // tombstones. Never evict a write still ahead of the database.
        if (view.bind.height - self.previous_end >= HOT_BLOCKS || self.active_bytes >= HOT_BYTES)
            && view.durable.bind().height >= self.previous_end
        {
            view.previous = std::mem::take(&mut view.active);
            self.previous_end = view.bind.height;
            self.active_bytes = 0;
        }
        self.active_bytes = self
            .active_bytes
            .saturating_add(out.step.delta().delta_bytes().len());
        self.batch_receipt_bytes = self.batch_receipt_bytes.saturating_add(
            out.step.receipts().map_or(0, |receipts| receipts.encoded_len_upper_bound()),
        );
        let active = Arc::make_mut(&mut view.active);
        for (k, v) in out.step.delta().changes() {
            active.insert(k.clone(), v.clone());
        }
        view.bind = ParentBind {
            height: out.height,
            block_hash: out.block_hash,
        };
        view.id = out.child_id;
        self.external = Some(external);
        match frame.retention {
            Retention::Import => {
                self.batch
                    .bodies
                    .push((out.height, out.block_hash, block.bytes()))
            }
            Retention::Stored(Some(ticket)) => self.tickets.push(ticket),
            _ => {}
        }
        if !external && !self.indexed {
            self.batch.meta_puts.push((
                crate::stable_index::height_key(out.height),
                out.block_hash.as_ref().to_vec(),
            ));
        }
        self.batch.steps.push(out.step);
        Ok(block.block().txs.len())
    }

    pub fn receipt_batch_full(&self) -> bool {
        self.batch_receipt_bytes >= HOT_BYTES
    }

    pub fn take_commit(&mut self) -> Ret<FastCommit> {
        if self.batch.steps.is_empty() {
            return Err(errc(codes::COMMIT_REJECTED, "empty fast sync commit"));
        }
        let view = &self.view;
        // The writer will pin its own base, which may not exist yet.
        // Count each scheduled generation, including metadata changes.
        let base_generation = view
            .durable
            .checkpoint_record()
            .generation()
            .checked_add(self.pending.len() as u64)
            .ok_or_else(|| errc(codes::COMMIT_REJECTED, "fast sync generation overflow"))?;
        self.pending.push_back(view.id);
        let mut batch = std::mem::replace(&mut self.batch, empty_batch());
        self.batch_receipt_bytes = 0;
        let external = self.external == Some(true);
        if !external && self.clear_recovery {
            self.clear_recovery = false;
            // Discard a stale live fork score. The next open computes a new
            // root score, exactly as after importing a stable archive.
            batch.meta_dels.push(crate::persistence::RECOVERY.to_vec());
        }
        batch.state_marker = Some(CommitMeta {
            height: view.bind.height,
            hash: view.bind.block_hash,
            marker: if external {
                b"replay".to_vec()
            } else {
                Vec::new()
            },
        });
        Ok(FastCommit {
            storage: self.engine.storage().clone(),
            base_generation,
            batch,
            tickets: std::mem::take(&mut self.tickets),
        })
    }

    pub fn published(&mut self, receipt: FastReceipt) -> Ret<ParentBind> {
        if !Arc::ptr_eq(self.engine.storage(), &receipt.storage)
            || self.pending.front().copied() != Some(receipt.snapshot.id())
        {
            return Err(errc(
                codes::COMMIT_UNCERTAIN,
                "unexpected fast sync commit receipt",
            ));
        }
        let view = Arc::make_mut(&mut self.view);
        view.durable = receipt.snapshot;
        self.pending.pop_front();
        Ok(view.durable.bind())
    }
}

pub struct FastCommit {
    storage: Arc<dyn Storage>,
    base_generation: u64,
    batch: SharedStorageBatch,
    tickets: Vec<BodyTicket>,
}

pub struct FastReceipt {
    storage: Arc<dyn Storage>,
    snapshot: Arc<dyn StateSnapshot>,
}

impl FastCommit {
    pub fn write(self) -> Ret<FastReceipt> {
        let base = self.storage.durable_snapshot();
        // A stale metadata-only write can have the same snapshot id. Pin
        // both the planned generation and the first version's exact parent.
        if base.checkpoint_record().generation() != self.base_generation
            || self.batch.steps[0].parent() != base.id()
        {
            return Err(errc(
                codes::COMMIT_BASE_STALE,
                "fast sync write out of order",
            ));
        }
        let snapshot = self
            .storage
            .commit_replay(base.as_ref(), self.batch, &self.tickets)?;
        Ok(FastReceipt {
            storage: self.storage,
            snapshot,
        })
    }
}
