//! Live fork tree for the configured Chain. Chunks own their children, and
//! the hash index and parent links do not keep detached chunks alive.

mod selection;

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use ::engine::state::{ParentBind, StateSnapshot};
use ::engine::{Engine, ExecutionConfig};
use base::consensus::ForkChoiceKey;
use base::{BlockRefOf, ProtocolTypes};
use field::Hash;
use sys::errc;

use crate::codes::{READ_PUBLICATION_FAILED, READ_PUBLISHING};
use crate::indexer::StableChanges;
use crate::ChainOptions;

mod history;
mod publication;
mod read;
mod stats;

use stats::StatsCache;
pub use stats::{FeeSample, RecentBlock};

mod branch;
mod positions;
pub(crate) use branch::BlockChunk;
use branch::{ancestry, descendants, disconnected, Chunk};
pub use positions::{ChainPositions, HeadPosition};

/// Read-only access to the live tree. Its writer belongs to `Chain`.
pub struct ForkTree<E: ExecutionConfig> {
    engine: Arc<Engine<E>>,
    inner: Mutex<Inner<E>>,
    options: ChainOptions,
    recent_window: AtomicU64,
    stats: Mutex<Arc<StatsCache>>,
    stable_changes: StableChanges,
}

struct Inner<E: ProtocolTypes> {
    root: Chunk<E>,
    head: Chunk<E>,
    durable: Arc<dyn StateSnapshot>,
    checkpoint: ParentBind,
    index: HashMap<Hash, Weak<BlockChunk<E>>>,
    next_order: u64,
    head_epoch: u64,
    root_epoch: Arc<()>,
    publication: Publication,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Publication {
    Ready,
    Stabilizing,
    Failed,
}

/// Score and parent of a block eligible for selection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkCandidate {
    pub block: ParentBind,
    pub parent_hash: Hash,
    pub score: ForkChoiceKey,
}

pub(crate) struct CapturedBranch<E: ExecutionConfig> {
    ancestry: Vec<Chunk<E>>,
    durable: Arc<dyn StateSnapshot>,
    head_epoch: Option<u64>,
    root_epoch: Arc<()>,
}

/// State and history pinned to a single tip by an optimistic tree read.
pub struct ForkRead<'a, E: ExecutionConfig> {
    tree: &'a ForkTree<E>,
    branch: CapturedBranch<E>,
    snapshot: Arc<dyn StateSnapshot>,
}

pub(crate) struct History<'a, E: ExecutionConfig> {
    engine: &'a Engine<E>,
    branch: &'a CapturedBranch<E>,
    validation_root: u64,
}

pub(crate) struct CommitPlan<E: ProtocolTypes> {
    pub(crate) durable: Arc<dyn StateSnapshot>,
    pub(crate) canonical: Vec<(u64, Hash)>,
    pub(crate) stable_path: Vec<Chunk<E>>,
    pub(crate) root: Chunk<E>,
    pub(crate) head: Chunk<E>,
    pub(crate) retained: Vec<Chunk<E>>,
}

impl<E: ExecutionConfig> ForkTree<E> {
    pub(crate) fn new(
        engine: Arc<Engine<E>>,
        durable: Arc<dyn StateSnapshot>,
        block: BlockRefOf<E>,
        score: ForkChoiceKey,
        options: ChainOptions,
        recent_window: u64,
    ) -> Self {
        let root = Arc::new(BlockChunk {
            block,
            score,
            step: None,
            validation_time: 0,
            validation_root: 0,
            order: 0,
            parent: Weak::new(),
            children: Mutex::new(Vec::new()),
        });
        let bind = root.bind();
        Self {
            engine,
            options,
            recent_window: AtomicU64::new(recent_window),
            stats: Mutex::default(),
            stable_changes: StableChanges::new(bind),
            inner: Mutex::new(Inner {
                head: Arc::clone(&root),
                durable,
                checkpoint: bind,
                index: HashMap::from([(bind.block_hash, Arc::downgrade(&root))]),
                root,
                next_order: 1,
                head_epoch: 0,
                root_epoch: Arc::new(()),
                publication: Publication::Ready,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner<E>> {
        self.inner.lock().expect("fork tree lock poisoned")
    }

    pub(crate) fn stable_changes(&self) -> StableChanges {
        self.stable_changes.clone()
    }

    pub(crate) fn stable_snapshot(&self) -> (ParentBind, Arc<dyn StateSnapshot>) {
        let inner = self.lock();
        (inner.root.bind(), Arc::clone(&inner.durable))
    }

    pub(crate) fn find(&self, hash: &Hash) -> Option<Chunk<E>> {
        self.lock().find(hash)
    }

    pub(crate) fn ensure_ready(&self) -> sys::Rerr {
        self.lock().ensure_ready()
    }
}

impl<E: ProtocolTypes> Inner<E> {
    fn find(&self, hash: &Hash) -> Option<Chunk<E>> {
        self.index.get(hash)?.upgrade()
    }

    fn ordered(&self) -> Vec<Chunk<E>> {
        let mut chunks: Vec<_> = self.index.values().filter_map(Weak::upgrade).collect();
        chunks.sort_unstable_by_key(|chunk| chunk.order);
        chunks
    }

    fn set_head(&mut self, head: Chunk<E>) -> ParentBind {
        if !Arc::ptr_eq(&self.head, &head) {
            self.head = head;
            self.head_epoch += 1;
        }
        self.head.bind()
    }

    fn ensure_ready(&self) -> sys::Rerr {
        match self.publication {
            Publication::Ready => Ok(()),
            Publication::Stabilizing => {
                Err(errc(READ_PUBLISHING, "stable publication is in progress"))
            }
            Publication::Failed => Err(errc(
                READ_PUBLICATION_FAILED,
                "publication failed; reopen the chain",
            )),
        }
    }
}
