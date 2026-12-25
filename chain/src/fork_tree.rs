//! Live fork tree for the configured Chain. Chunks own their children, and
//! the hash index and parent links do not keep detached chunks alive.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::indexer::StableChanges;
use crate::ChainOptions;
use ::engine::state::{ParentBind, SnapshotId, StateSnapshot, VersionStep};
use ::engine::{Engine, ExecutionConfig};
use base::consensus::{BlockHistory, ForkChoiceKey};
use base::state::StateRead;
use base::types::{BlockHeader, BlockPkgView, BlockView, TxProtocol};
use base::{BlockRefOf, ProtocolTypes};
use field::{Address, Amount, Hash};
use sys::{errc, Ret};

use crate::codes::{
    is_runtime_error, READ_BRANCH_DISCONNECTED, READ_HEAD_CHANGED, READ_PUBLICATION_FAILED,
    READ_PUBLISHING, READ_ROOT_CHANGED,
};

type Chunk<E> = Arc<BlockChunk<E>>;

pub(crate) struct BlockChunk<E: ProtocolTypes> {
    pub(crate) block: BlockRefOf<E>,
    pub(crate) score: ForkChoiceKey,
    pub(crate) step: Option<VersionStep>,
    pub(crate) validation_time: u64,
    pub(crate) validation_root: u64,
    order: u64,
    parent: Weak<BlockChunk<E>>,
    children: Mutex<Vec<Chunk<E>>>,
}

impl<E: ProtocolTypes> BlockChunk<E> {
    pub(crate) fn bind(&self) -> ParentBind {
        ParentBind {
            height: self.block.header().height,
            block_hash: self.block.hash(),
        }
    }

    pub(crate) fn snapshot_id(&self, durable: &dyn StateSnapshot) -> SnapshotId {
        self.step
            .as_ref()
            .map_or_else(|| durable.id(), VersionStep::child)
    }
}

/// A summary of a canonical block, newest first when returned by Chain.
#[derive(Clone, Debug, Default)]
pub struct RecentBlock {
    pub height: u64,
    pub hash: Hash,
    pub prev: Hash,
    pub txs: u32,
    pub miner: Address,
    pub message: String,
    pub reward: Amount,
    pub timestamp: u64,
    pub arrive: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeeSample {
    pub tx_count: usize,
    pub middle_third_fee_purity: Option<u64>,
}

#[derive(Clone)]
struct BlockStats {
    recent: RecentBlock,
    fee: FeeSample,
}

#[derive(Clone, Default)]
struct StatsCache {
    stable: u64,
    blocks: HashMap<u64, BlockStats>,
}

/// Read-only access to the live tree. Its writer belongs to `Chain`.
pub struct ForkTree<E: ExecutionConfig> {
    engine: Arc<Engine<E>>,
    inner: Mutex<Inner<E>>,
    options: ChainOptions,
    recent_window: AtomicU64,
    stats: Mutex<StatsCache>,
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

/// Hash-bound positions of the live and persistent views.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChainPositions {
    pub head: ParentBind,
    pub checkpoint: ParentBind,
    pub stable: ParentBind,
    pub head_epoch: u64,
}

/// Canonical tip and its selection epoch. Returning to an earlier tip
/// advances the epoch even when the height and hash match an older read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadPosition {
    pub parent: ParentBind,
    pub head_epoch: u64,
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

    pub fn positions(&self) -> ChainPositions {
        let inner = self.lock();
        ChainPositions {
            head: inner.head.bind(),
            checkpoint: inner.checkpoint,
            stable: inner.root.bind(),
            head_epoch: inner.head_epoch,
        }
    }

    pub(crate) fn head_position(&self) -> Ret<HeadPosition> {
        let inner = self.lock();
        inner.ensure_ready()?;
        Ok(HeadPosition {
            parent: inner.head.bind(),
            head_epoch: inner.head_epoch,
        })
    }

    pub(crate) fn checkpointed_head_position(&self) -> Ret<HeadPosition> {
        let inner = self.lock();
        inner.ensure_ready()?;
        let parent = inner.head.bind();
        if parent != inner.checkpoint {
            return Err(errc(
                READ_PUBLISHING,
                "canonical head checkpoint is pending",
            ));
        }
        Ok(HeadPosition {
            parent,
            head_epoch: inner.head_epoch,
        })
    }

    /// Pin the selected tip and validate the read after the callback returns.
    pub fn read_head<T>(&self, read: impl FnOnce(&ForkRead<'_, E>) -> Ret<T>) -> Ret<T> {
        self.read_at(None, read)
    }

    pub(crate) fn read_head_tip<T>(&self, read: impl FnOnce(ParentBind) -> Ret<T>) -> Ret<T> {
        let (bind, epoch, root_epoch) = {
            let inner = self.lock();
            inner.ensure_ready()?;
            (
                inner.head.bind(),
                inner.head_epoch,
                Arc::clone(&inner.root_epoch),
            )
        };
        let result = read(bind);
        let inner = self.lock();
        inner.ensure_ready()?;
        if inner.head_epoch != epoch {
            return Err(errc(
                READ_HEAD_CHANGED,
                "canonical head changed during read",
            ));
        }
        if !Arc::ptr_eq(&inner.root_epoch, &root_epoch) {
            return Err(errc(READ_ROOT_CHANGED, "stable root changed during read"));
        }
        result
    }

    /// Pin a specific branch. Changing head leaves a connected branch valid.
    pub fn read_branch<T>(
        &self,
        tip: &Hash,
        read: impl FnOnce(&ForkRead<'_, E>) -> Ret<T>,
    ) -> Ret<T> {
        self.read_at(Some(tip), read)
    }

    fn read_at<T>(
        &self,
        hash: Option<&Hash>,
        read: impl FnOnce(&ForkRead<'_, E>) -> Ret<T>,
    ) -> Ret<T> {
        let branch = self.capture(hash)?;
        let snapshot = branch.snapshot(&self.engine)?;
        let view = ForkRead {
            tree: self,
            branch,
            snapshot,
        };
        view.validate()?;
        view.finish_read(read(&view))
    }

    pub(crate) fn capture(&self, hash: Option<&Hash>) -> Ret<CapturedBranch<E>> {
        let inner = self.lock();
        inner.ensure_ready()?;
        let tip = match hash {
            None => Arc::clone(&inner.head),
            Some(hash) => inner.find(hash).ok_or_else(disconnected)?,
        };
        Ok(CapturedBranch {
            ancestry: ancestry(tip, &inner.root).ok_or_else(disconnected)?,
            durable: Arc::clone(&inner.durable),
            head_epoch: hash.is_none().then_some(inner.head_epoch),
            root_epoch: Arc::clone(&inner.root_epoch),
        })
    }

    pub(crate) fn find(&self, hash: &Hash) -> Option<Chunk<E>> {
        self.lock().find(hash)
    }

    pub(crate) fn ensure_ready(&self) -> sys::Rerr {
        self.lock().ensure_ready()
    }

    pub(crate) fn attach(
        &self,
        parent: &Chunk<E>,
        block: BlockRefOf<E>,
        score: ForkChoiceKey,
        step: VersionStep,
        validation_time: u64,
        validation_root: u64,
    ) -> Ret<ParentBind> {
        let mut inner = self.lock();
        inner.ensure_ready()?;
        let order = inner.next_order;
        inner.next_order += 1;
        let chunk = Arc::new(BlockChunk {
            block,
            score,
            step: Some(step),
            validation_time,
            validation_root,
            order,
            parent: Arc::downgrade(parent),
            children: Mutex::new(Vec::new()),
        });
        let bind = chunk.bind();
        inner.index.insert(bind.block_hash, Arc::downgrade(&chunk));
        parent
            .children
            .lock()
            .expect("child lock poisoned")
            .push(chunk);
        Ok(bind)
    }

    pub(crate) fn select_head(&self, hash: &Hash) -> Ret<ParentBind> {
        let mut inner = self.lock();
        inner.ensure_ready()?;
        let head = inner.find(hash).ok_or_else(disconnected)?;
        Ok(inner.set_head(head))
    }

    pub(crate) fn select_best(&self) -> Ret<ParentBind> {
        let mut inner = self.lock();
        inner.ensure_ready()?;
        let mut best = Arc::clone(&inner.head);
        for candidate in inner.index.values().filter_map(Weak::upgrade) {
            if candidate.score > best.score
                || (candidate.score == best.score
                    && !Arc::ptr_eq(&best, &inner.head)
                    && candidate.order < best.order)
            {
                best = candidate;
            }
        }
        Ok(inner.set_head(best))
    }

    pub(crate) fn candidates(&self) -> Vec<ForkCandidate> {
        self.lock()
            .ordered()
            .iter()
            .map(|chunk| ForkCandidate {
                block: chunk.bind(),
                parent_hash: chunk.block.header().prev_hash,
                score: chunk.score.clone(),
            })
            .collect()
    }

    /// Count side chunks, dropping whole side subtrees by increasing score and hash.
    pub(crate) fn enforce_side_capacity(&self) {
        let mut inner = self.lock();
        let canonical_count = (inner.head.bind().height - inner.root.bind().height + 1) as usize;
        let mut side_count = inner.index.len() - canonical_count;
        if side_count <= self.options.side_tree_capacity {
            return;
        }
        let chain = ancestry(Arc::clone(&inner.head), &inner.root).expect("connected head");
        let canonical: HashSet<_> = chain.iter().map(|chunk| chunk.bind().block_hash).collect();
        let mut roots = Vec::new();
        for chunk in &chain {
            roots.extend(
                chunk
                    .children
                    .lock()
                    .expect("child lock poisoned")
                    .iter()
                    .filter(|child| !canonical.contains(&child.bind().block_hash))
                    .cloned(),
            );
        }
        roots.sort_unstable_by(|a, b| {
            (&a.score, a.bind().block_hash).cmp(&(&b.score, b.bind().block_hash))
        });
        for root in roots {
            if side_count <= self.options.side_tree_capacity {
                break;
            }
            let parent = root.parent.upgrade().expect("side root has parent");
            parent
                .children
                .lock()
                .expect("child lock poisoned")
                .retain(|child| !Arc::ptr_eq(child, &root));
            inner.index.remove(&root.bind().block_hash);
            side_count -= 1;
            for chunk in descendants(&root) {
                inner.index.remove(&chunk.bind().block_hash);
                side_count -= 1;
            }
        }
    }

    /// Canonical summaries use a pinned tree generation and cache decoded samples.
    /// Historical I/O is outside the writer lock.
    fn runtime_stats(&self, restoring: bool) -> Ret<(Vec<RecentBlock>, Vec<FeeSample>)> {
        if !self.options.recent_blocks && !self.options.average_fee_purity {
            return Ok((Vec::new(), Vec::new()));
        }
        let branch = self.capture(None)?;
        let tip = branch.tip().bind().height;
        let stable = branch.stable_height();
        let recent_start = stable
            .saturating_sub(self.recent_window.load(Ordering::Relaxed))
            .saturating_add(1)
            .max(1);
        let fee_start = tip.saturating_sub(7).max(1);
        let start = match (self.options.recent_blocks, self.options.average_fee_purity) {
            (true, true) => recent_start.min(fee_start),
            (true, false) => recent_start,
            (false, true) => fee_start,
            (false, false) => unreachable!(),
        };
        let old = self.stats.lock().expect("stats lock poisoned").clone();
        let history = branch.history(&self.engine, stable);
        let mut recent = Vec::new();
        let mut fees = Vec::new();
        let mut next = HashMap::new();
        for height in (start..=tip).rev() {
            let cached = old.blocks.get(&height).filter(|stats| {
                if let Some(block) = branch.in_memory_block(height) {
                    stats.recent.hash == block.hash()
                } else {
                    height <= old.stable
                        || (height < stable
                            && self
                                .engine
                                .stable_hash_at(branch.durable.as_ref(), height)
                                .is_ok_and(|hash| hash == Some(stats.recent.hash)))
                }
            });
            let mut stats = if let Some(stats) = cached {
                stats.clone()
            } else {
                let block = history
                    .typed_block_at_height(height)?
                    .ok_or_else(disconnected)?;
                let arrive = if restoring {
                    0
                } else {
                    branch
                        .ancestry
                        .get((tip - height) as usize)
                        .map_or(0, |chunk| chunk.validation_time)
                };
                self.block_stats(&block, arrive)
            };
            if restoring {
                stats.recent.arrive = 0;
            }
            if self.options.recent_blocks && height >= recent_start {
                recent.push(stats.recent.clone());
            }
            if self.options.average_fee_purity && height >= fee_start {
                fees.push(stats.fee);
            }
            next.insert(height, stats);
        }
        let inner = self.lock();
        inner.ensure_ready()?;
        if branch.head_epoch != Some(inner.head_epoch) {
            return Err(errc(
                READ_HEAD_CHANGED,
                "canonical head changed during read",
            ));
        }
        if !Arc::ptr_eq(&inner.root_epoch, &branch.root_epoch) {
            return Err(errc(READ_ROOT_CHANGED, "stable root changed during read"));
        }
        *self.stats.lock().expect("stats lock poisoned") = StatsCache {
            stable,
            blocks: next,
        };
        Ok((recent, fees))
    }

    fn block_stats(&self, block: &BlockRefOf<E>, arrive: u64) -> BlockStats {
        let txs = &block.block().txs;
        let prelude = txs.first().map(|tx| tx.tx());
        let header = block.header();
        let third = txs.len() / 3;
        let middle_third_fee_purity = if self.options.average_fee_purity && third > 0 {
            let total: u128 = txs[third..third * 2]
                .iter()
                .map(|tx| tx.fee_purity() as u128)
                .sum();
            Some((total / third as u128) as u64)
        } else {
            None
        };
        BlockStats {
            recent: RecentBlock {
                height: header.height,
                hash: block.hash(),
                prev: header.prev_hash,
                txs: header.tx_count,
                miner: prelude.and_then(|tx| tx.author()).unwrap_or_default(),
                message: prelude
                    .and_then(|tx| tx.block_message())
                    .map(|msg| sys::left_readable_string(msg.as_ref()))
                    .unwrap_or_default(),
                reward: prelude
                    .and_then(|tx| tx.block_reward())
                    .cloned()
                    .unwrap_or_default(),
                timestamp: header.timestamp.value(),
                arrive,
            },
            fee: FeeSample {
                tx_count: txs.len(),
                middle_third_fee_purity,
            },
        }
    }

    pub(crate) fn set_recent_window(&self, window: u64) {
        self.recent_window.store(window, Ordering::Relaxed);
    }

    pub(crate) fn refresh_stats(&self, restoring: bool) {
        // Statistics are optional. A history-read failure can be retried by readers.
        let _ = self.runtime_stats(restoring);
    }

    pub fn recent_blocks(&self) -> Ret<Vec<RecentBlock>> {
        self.runtime_stats(false).map(|(recent, _)| recent)
    }

    pub fn fee_samples(&self) -> Ret<Vec<FeeSample>> {
        if !self.options.average_fee_purity {
            return Ok(Vec::new());
        }
        self.runtime_stats(false).map(|(_, fees)| fees)
    }

    pub(crate) fn window_stable(&self, window: u64) -> Ret<Option<ParentBind>> {
        let inner = self.lock();
        inner.ensure_ready()?;
        let height = inner.head.bind().height.saturating_sub(window);
        if height <= inner.root.bind().height {
            return Ok(None);
        }
        let mut chunk = Arc::clone(&inner.head);
        while chunk.bind().height > height {
            chunk = chunk.parent.upgrade().ok_or_else(disconnected)?;
        }
        Ok(Some(chunk.bind()))
    }

    pub(crate) fn commit_plan(&self, stable: Option<&Hash>) -> Ret<CommitPlan<E>> {
        let inner = self.lock();
        inner.ensure_ready()?;
        let head_path = ancestry(Arc::clone(&inner.head), &inner.root).ok_or_else(disconnected)?;
        let target = match stable {
            None => Arc::clone(&inner.root),
            Some(hash) => head_path
                .iter()
                .find(|chunk| chunk.bind().block_hash == *hash)
                .cloned()
                .ok_or_else(|| {
                    errc(
                        "chain_invalid_stable",
                        "stable target must lie between the current stable block and head",
                    )
                })?,
        };
        let mut stable_path =
            ancestry(Arc::clone(&target), &inner.root).ok_or_else(disconnected)?;
        stable_path.pop(); // The existing stable block is already durable.
        stable_path.reverse();
        let mut retained = descendants(&target);
        retained.sort_unstable_by_key(|chunk| chunk.order);
        let canonical = head_path
            .iter()
            .rev()
            .skip(1)
            .map(|chunk| {
                let bind = chunk.bind();
                (bind.height, bind.block_hash)
            })
            .collect();
        Ok(CommitPlan {
            durable: Arc::clone(&inner.durable),
            canonical,
            stable_path,
            root: target,
            head: Arc::clone(&inner.head),
            retained,
        })
    }

    pub(crate) fn start_stable_publication(&self) {
        self.lock().publication = Publication::Stabilizing;
    }

    pub(crate) fn fail_publication(&self) {
        self.lock().publication = Publication::Failed;
    }

    pub(crate) fn publish_commit(
        &self,
        durable: Arc<dyn StateSnapshot>,
        root: Chunk<E>,
        checkpoint: ParentBind,
    ) {
        let mut inner = self.lock();
        let previous = if !Arc::ptr_eq(&inner.root, &root) {
            inner.index = descendants(&root)
                .iter()
                .chain(std::iter::once(&root))
                .map(|chunk| (chunk.bind().block_hash, Arc::downgrade(chunk)))
                .collect();
            inner.root_epoch = Arc::new(());
            Some(std::mem::replace(&mut inner.root, root))
        } else {
            None
        };
        inner.durable = durable;
        inner.checkpoint = checkpoint;
        inner.publication = Publication::Ready;
        let tip = inner.root.bind();
        drop(inner);
        if previous.is_some() {
            self.stable_changes.publish(tip);
        }
        drop(previous);
    }

    pub(crate) fn restore_checkpoint(&self, checkpoint: ParentBind) {
        self.lock().checkpoint = checkpoint;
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

fn descendants<E: ProtocolTypes>(root: &Chunk<E>) -> Vec<Chunk<E>> {
    let mut chunks = root.children.lock().expect("child lock poisoned").clone();
    let mut index = 0;
    while let Some(chunk) = chunks.get(index) {
        let children = chunk.children.lock().expect("child lock poisoned").clone();
        chunks.extend(children);
        index += 1;
    }
    chunks
}

fn ancestry<E: ProtocolTypes>(mut tip: Chunk<E>, root: &Chunk<E>) -> Option<Vec<Chunk<E>>> {
    let mut ancestors = Vec::new();
    while tip.bind().height >= root.bind().height {
        ancestors.push(Arc::clone(&tip));
        if Arc::ptr_eq(&tip, root) {
            return Some(ancestors);
        }
        tip = tip.parent.upgrade()?;
    }
    None
}

fn disconnected() -> sys::Error {
    errc(
        READ_BRANCH_DISCONNECTED,
        "requested branch is disconnected from the live tree",
    )
}

impl<E: ExecutionConfig> CapturedBranch<E> {
    pub(crate) fn tip(&self) -> &Chunk<E> {
        &self.ancestry[0]
    }

    pub(crate) fn stable_height(&self) -> u64 {
        self.durable.bind().height
    }

    pub(crate) fn snapshot(&self, engine: &Engine<E>) -> Ret<Arc<dyn StateSnapshot>> {
        let steps: Vec<_> = self
            .ancestry
            .iter()
            .rev()
            .skip(1)
            .map(|chunk| {
                chunk
                    .step
                    .as_ref()
                    .expect("attached block has a version step")
                    .clone()
            })
            .collect();
        engine.snapshot_from_steps(Arc::clone(&self.durable), &steps)
    }

    pub(crate) fn history<'a>(
        &'a self,
        engine: &'a Engine<E>,
        validation_root: u64,
    ) -> History<'a, E> {
        History {
            engine,
            branch: self,
            validation_root,
        }
    }

    fn in_memory_block(&self, height: u64) -> Option<&BlockRefOf<E>> {
        let offset = usize::try_from(self.tip().bind().height.checked_sub(height)?).ok()?;
        self.ancestry.get(offset).map(|chunk| &chunk.block)
    }
}

impl<E: ExecutionConfig> History<'_, E> {
    fn typed_block_at_height(&self, height: u64) -> Ret<Option<BlockRefOf<E>>> {
        if height >= self.branch.stable_height() {
            return Ok(self.branch.in_memory_block(height).cloned());
        }
        match self
            .engine
            .stable_hash_at(self.branch.durable.as_ref(), height)?
        {
            Some(hash) => self
                .engine
                .read_block(&hash)?
                .filter(|block| block.header().height == height)
                .map(Some)
                .ok_or_else(|| {
                    errc(
                        ::engine::codes::STORAGE_CORRUPT,
                        format!("invalid stable block at height {height}"),
                    )
                }),
            None => Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                format!("missing stable index at height {height}"),
            )),
        }
    }
}

impl<E: ExecutionConfig> BlockHistory for History<'_, E> {
    fn stable_height(&self) -> Ret<u64> {
        Ok(self.validation_root)
    }

    fn block_at_height(&self, height: u64) -> Ret<Option<Arc<dyn BlockPkgView>>> {
        Ok(self
            .typed_block_at_height(height)?
            .map(|block| block.as_view()))
    }
}

impl<E: ExecutionConfig> ForkRead<'_, E> {
    pub fn tip(&self) -> ParentBind {
        self.branch.tip().bind()
    }

    pub fn stable_height(&self) -> u64 {
        self.branch.stable_height()
    }

    pub(crate) fn head_position(&self) -> HeadPosition {
        HeadPosition {
            parent: self.tip(),
            head_epoch: self
                .branch
                .head_epoch
                .expect("canonical read captures head epoch"),
        }
    }

    pub fn params(&self) -> &base::params::ParamTable {
        self.tree.engine.params()
    }

    /// Create a disposable draft against this exact branch for a VM query.
    pub fn sandbox(&self, author: Option<field::Address>, now: u64) -> Ret<::engine::Trial<'_, E>> {
        self.tree.engine.begin_trial(self.snapshot(), author, now)
    }

    pub(crate) fn snapshot(&self) -> Arc<dyn StateSnapshot> {
        Arc::clone(&self.snapshot)
    }

    pub(crate) fn header(&self) -> &BlockHeader {
        self.branch.tip().block.header()
    }

    pub(crate) fn history(&self) -> History<'_, E> {
        self.branch.history(&self.tree.engine, self.stable_height())
    }

    pub fn block_at_height(&self, height: u64) -> Ret<Option<Arc<dyn BlockPkgView>>> {
        Ok(self
            .typed_block_at_height(height)?
            .map(|block| block.as_view()))
    }

    /// Return the header and a shared view of the undecoded transaction bytes.
    pub fn block_intro_at_height(&self, height: u64) -> Ret<Option<(BlockHeader, sys::Bytes)>> {
        let Some(hash) = self.block_hash_at_height(height)? else { return Ok(None) };
        let raw = if height == 0 || height >= self.stable_height() {
            self.typed_block_at_height(height)?.map(|b| b.bytes())
        } else {
            self.tree.engine.storage().read_body_shared(&hash)?
        }.ok_or_else(|| errc(::engine::codes::STORAGE_CORRUPT, "missing indexed block body"))?;
        let (header, used) = BlockHeader::read_intro(raw.as_ref())?;
        use ::engine::BlockHasher;
        if header.height != height || E::Hasher::HASH(height, &raw.as_ref()[..used]) != hash {
            return Err(errc(::engine::codes::STORAGE_CORRUPT, "block header identity mismatch"));
        }
        self.finish_read(Ok(Some((header, raw.slice(used, raw.len()-used)))))
    }

    pub fn typed_block_at_height(&self, height: u64) -> Ret<Option<BlockRefOf<E>>> {
        self.validate()?;
        let result = self
            .branch
            .history(&self.tree.engine, self.stable_height())
            .typed_block_at_height(height);
        self.finish_read(result)
    }

    pub fn receipts_at_height(
        &self,
        height: u64,
    ) -> Ret<Option<Arc<::engine::receipts::BlockReceipts>>> {
        self.validate()?;
        let result = if height > self.tip().height {
            Ok(None)
        } else if height > self.stable_height() {
            let offset = (self.tip().height - height) as usize;
            let chunk = &self.branch.ancestry[offset];
            let receipts = chunk.step.as_ref().and_then(|step| step.receipts()).cloned();
            if receipts.as_ref().is_some_and(|record| record.block_hash != chunk.bind().block_hash) {
                Err(errc(::engine::codes::STORAGE_CORRUPT, "fork receipt block hash mismatch"))
            } else if receipts.is_none()
                && self.tree.engine.storage().receipt_config().is_some_and(|config| config.active(height))
            {
                Err(errc(::engine::codes::STORAGE_CORRUPT, "missing fork receipts"))
            } else {
                Ok(receipts)
            }
        } else {
            self.tree.engine.stable_hash_at(self.branch.durable.as_ref(), height).and_then(|hash| {
                let hash = hash.ok_or_else(|| errc(::engine::codes::STORAGE_CORRUPT, "missing stable receipt block index"))?;
                let receipts = self.tree.engine.storage().load_receipts(height, &hash)?;
                if receipts.as_ref().is_some_and(|record| record.block_hash != hash) {
                    return Err(errc(::engine::codes::STORAGE_CORRUPT, "stable receipt block hash mismatch"));
                }
                Ok(receipts)
            })
        };
        self.finish_read(result)
    }

    pub(crate) fn block_hash_at_height(&self, height: u64) -> Ret<Option<Hash>> {
        self.validate()?;
        let result = if height >= self.stable_height() {
            Ok(self
                .branch
                .in_memory_block(height)
                .map(|block| block.hash()))
        } else {
            self.tree
                .engine
                .stable_hash_at(self.branch.durable.as_ref(), height)
        };
        self.finish_read(result)
    }

    fn finish_read<T>(&self, result: Ret<T>) -> Ret<T> {
        if result.as_ref().is_err_and(is_runtime_error) {
            return result;
        }
        self.validate()?;
        result
    }

    fn validate(&self) -> sys::Rerr {
        let inner = self.tree.lock();
        inner.ensure_ready()?;
        let tip = self.branch.tip();
        if let Some(epoch) = self.branch.head_epoch {
            if inner.head_epoch != epoch || !Arc::ptr_eq(&inner.head, tip) {
                return Err(errc(
                    READ_HEAD_CHANGED,
                    "canonical head changed during read",
                ));
            }
        } else if !inner
            .find(&tip.bind().block_hash)
            .is_some_and(|current| Arc::ptr_eq(&current, tip))
        {
            return Err(disconnected());
        }
        if !Arc::ptr_eq(&inner.root_epoch, &self.branch.root_epoch) {
            return Err(errc(READ_ROOT_CHANGED, "stable root changed during read"));
        }
        Ok(())
    }
}

impl<E: ExecutionConfig> StateRead for ForkRead<'_, E> {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.validate()?;
        self.finish_read(self.snapshot.get(key))
    }
}
