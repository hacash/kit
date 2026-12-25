//! Configured consensus and the single writer of the live fork tree.

use std::collections::HashSet;
use std::sync::{Arc, Weak};

use ::engine::cap::{ExecCap, TrustCred};
use ::engine::overlay::SnapshotReader;
use ::engine::receipts::ExecuteProduct;
use ::engine::state::{ParentBind, StateSnapshot};
use ::engine::{BlockHasher, Engine, EngineConfig, ExecutionConfig, Trial, TrialOutcome};
use base::consensus::{BlockHistory, ForkChoice, ForkChoiceKey};
use base::corestate::CoreStateRead;
use base::state::StateRead;
use base::types::header::BLOCK_VERSION;
use base::types::{
    BlockHeader, BlockPkgView, BlockView, Transaction, TxProtocol, BLOCK_INTRO_SIZE,
};
use base::{ActionOf, BlockOf, BlockRefOf, PreludeOf, TxRefOf};
use field::{Address, Amount, Hash, Uint5};
use sys::{codes, errc, Bytes, Rerr, Ret};

use crate::configured_commit::{
    invalid_marker, ChainCommit, CommitReceipt, PendingCommit, RecoveryMarker,
};
use crate::fork_tree::{ChainPositions, ForkCandidate, ForkTree, HeadPosition};
use crate::validation::{
    AdmissionBlock, AdmissionDecision, AdmissionDeferral, AdmissionHooks, BlockValidation,
    BlockValidator, DeferredBatch,
};

mod boot;
pub use boot::{Finality, RecoveryPhase, RecoveryProgress};

/// Consensus components selected by the chain assembly.
pub trait ChainConfig {
    type Engine: ExecutionConfig;
    type Validator: BlockValidator<ActionOf<Self::Engine>, PreludeOf<Self::Engine>>;
    type Admission: AdmissionHooks<BlockRefOf<Self::Engine>>;
    type Choice: ForkChoice;

    /// Starting score on a store that does not yet have a Chain checkpoint.
    fn initial_score(root: &dyn BlockPkgView) -> ForkChoiceKey {
        ForkChoiceKey::from_height(root.header().height)
    }
}

/// Local runtime policies for chain recovery and live operation.
#[derive(Clone, Copy, Debug)]
pub struct ChainOptions {
    /// Inclusive local limit. Boot truncates canonical history above it.
    pub height_max: Option<u64>,
    pub side_tree_capacity: usize,
    pub recent_blocks: bool,
    pub average_fee_purity: bool,
}

impl Default for ChainOptions {
    fn default() -> Self {
        Self {
            height_max: None,
            side_tree_capacity: 256,
            recent_blocks: true,
            average_fee_purity: true,
        }
    }
}

pub type ChainBlock<C> = BlockRefOf<<C as ChainConfig>::Engine>;
pub type ChainBlockBody<C> = BlockOf<<C as ChainConfig>::Engine>;
pub type ChainTx<C> = TxRefOf<<C as ChainConfig>::Engine>;

/// Decoded objects bound to one Chain. Binding identifies their codec, and
/// does not express any validity or admission decision.
pub struct NetworkTx<C: ChainConfig> {
    tx: ChainTx<C>,
    origin: Arc<()>,
}

impl<C: ChainConfig> Clone for NetworkTx<C> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            origin: Arc::clone(&self.origin),
        }
    }
}

impl<C: ChainConfig> NetworkTx<C> {
    pub fn transaction(&self) -> &ChainTx<C> {
        &self.tx
    }

    pub fn hash_with_fee(&self) -> Hash {
        self.tx.hash_with_fee()
    }

    pub fn hash(&self) -> Hash {
        self.tx.hash()
    }

    pub fn fee(&self) -> &Amount {
        self.tx.tx().fee()
    }

    pub fn fee_purity(&self) -> u64 {
        self.tx.fee_purity()
    }

    pub fn bytes(&self) -> Bytes {
        self.tx.bytes()
    }
}

pub struct NetworkBlock<C: ChainConfig> {
    candidate: AdmissionBlock<ChainBlock<C>>,
}

impl<C: ChainConfig> NetworkBlock<C> {
    pub fn block(&self) -> &ChainBlock<C> {
        self.candidate.block()
    }

    pub fn bind(&self) -> ParentBind {
        ParentBind {
            height: self.block().header().height,
            block_hash: self.block().hash(),
        }
    }

    pub fn parent_hash(&self) -> Hash {
        self.block().header().prev_hash
    }

    pub fn bytes(&self) -> Bytes {
        self.block().bytes()
    }
}

/// A lightweight instance-bound reference to the configured Engine codecs.
pub struct ChainCodec<C: ChainConfig> {
    engine: Arc<Engine<C::Engine>>,
    origin: Arc<()>,
}

impl<C: ChainConfig> Clone for ChainCodec<C> {
    fn clone(&self) -> Self {
        Self {
            engine: Arc::clone(&self.engine),
            origin: Arc::clone(&self.origin),
        }
    }
}

impl<C: ChainConfig> ChainCodec<C> {
    pub fn identity(&self) -> (u32, Hash) {
        self.engine.identity()
    }

    pub fn decode_tx(&self, raw: Bytes) -> Ret<NetworkTx<C>> {
        let max = self.engine.mint_params().max_tx_size;
        if max > 0 && raw.len() > max {
            return Err(errc(
                codes::INVALID_FORMAT,
                "transaction wire size exceeds the ingress limit",
            ));
        }
        Ok(self.bind_tx(self.engine.decode_tx(raw)?))
    }

    /// Bind an already sealed local transaction for delivery by this Chain.
    pub fn bind_tx(&self, tx: ChainTx<C>) -> NetworkTx<C> {
        NetworkTx {
            tx,
            origin: Arc::clone(&self.origin),
        }
    }

    /// Recover a transaction only from this codec's own network binding.
    pub fn network_tx<'a>(&self, tx: &'a NetworkTx<C>) -> Ret<&'a ChainTx<C>> {
        check_codec_origin(&self.origin, &tx.origin)?;
        Ok(&tx.tx)
    }

    pub fn decode_block(&self, raw: Bytes) -> Ret<NetworkBlock<C>> {
        self.check_block_size(raw.len())?;
        Ok(self.bind_block(self.engine.decode_block(raw)?))
    }

    /// Seal a locally assembled block with this Chain's configured hasher.
    /// The count and Merkle root are derived from the supplied transactions.
    pub fn seal_block(&self, mut block: ChainBlockBody<C>) -> Ret<NetworkBlock<C>> {
        if block.header.version != BLOCK_VERSION || block.header.height > Uint5::MAX {
            return Err(errc(codes::INVALID_FORMAT, "invalid local block intro"));
        }
        let size = block.txs.iter().try_fold(BLOCK_INTRO_SIZE, |size, tx| {
            size.checked_add(tx.bytes().len())
                .ok_or_else(|| errc(codes::INVALID_FORMAT, "block size overflow"))
        })?;
        self.check_block_size(size)?;
        block.header.tx_count = u32::try_from(block.txs.len())
            .map_err(|_| errc(codes::INVALID_FORMAT, "block transaction count overflow"))?;
        block.header.mrkl_root = base::types::calculate_mrklroot(&block.tx_hashes());
        let hasher = <<C::Engine as EngineConfig>::Hasher as BlockHasher>::HASH;
        Ok(self.bind_block(ChainBlock::<C>::from_block(block, hasher)))
    }

    pub fn decode_block_prefix(&self, raw: Bytes) -> Ret<(NetworkBlock<C>, usize)> {
        let limit = self.block_size_limit().min(raw.len());
        let (block, used) = self.engine.decode_block_owned_prefix(raw.slice(0, limit))?;
        Ok((self.bind_block(block), used))
    }

    fn bind_block(&self, block: ChainBlock<C>) -> NetworkBlock<C> {
        NetworkBlock {
            candidate: AdmissionBlock::bound(block, &self.origin),
        }
    }

    fn block_size_limit(&self) -> usize {
        let max = self.engine.mint_params().max_block_size;
        if max == 0 {
            usize::MAX
        } else {
            max.saturating_add(100)
        }
    }

    fn check_block_size(&self, len: usize) -> Rerr {
        if len > self.block_size_limit() {
            return Err(errc(
                codes::INVALID_FORMAT,
                "block wire size exceeds the ingress limit",
            ));
        }
        Ok(())
    }
}

pub struct Chain<C: ChainConfig> {
    engine: Arc<Engine<C::Engine>>,
    validation: Arc<BlockValidation<C::Validator>>,
    codec_origin: Arc<()>,
    admission: C::Admission,
    deferred_waker: Option<Weak<dyn Fn() + Send + Sync>>,
    choice: C::Choice,
    tree: Option<Arc<ForkTree<C::Engine>>>,
    pending: Option<PendingCommit<C::Engine>>,
    recoverable: Arc<HashSet<Hash>>,
    confirmation_window: Option<u64>,
    options: ChainOptions,
}

/// Read-only view supplied by an offline evaluator.
pub struct Branch<'a> {
    pub parent: &'a dyn BlockPkgView,
    pub snapshot: Arc<dyn StateSnapshot>,
    pub history: &'a dyn BlockHistory,
    pub score: &'a ForkChoiceKey,
}

pub struct Candidate {
    pub block: Arc<dyn BlockPkgView>,
    pub score: ForkChoiceKey,
    pub outcome: ExecuteProduct,
}

/// Historical evaluation choices, used by hosts restoring a pinned branch.
pub enum HistoricalMode<'a> {
    /// Full preparation and deterministic validation, without local admission.
    Archive,
    /// FastSync or canonical recovery, according to the supplied credential.
    Sync(&'a HistoricalSync),
    /// Full preparation for side-branch recovery.
    Side,
}

pub struct HistoricalSync {
    cap: ExecCap,
    check_parent: bool,
}

#[derive(Clone, Copy)]
enum ConnectMode<'a> {
    Live {
        stable: Option<u64>,
        fast: Option<&'a HistoricalSync>,
    },
    Recover {
        root: u64,
        replay: bool,
    },
}

enum Evaluation<'a> {
    Strict,
    Live(&'a dyn BlockHistory),
    NetworkFast(&'a dyn BlockHistory, &'a HistoricalSync),
    Recovery,
    Historical(HistoricalMode<'a>),
}

enum Evaluated {
    Candidate {
        score: ForkChoiceKey,
        outcome: ExecuteProduct,
    },
    Deferred(AdmissionDeferral),
}

/// Shareable, stateless stage of live block ingress.
pub struct BlockPreparer<C: ChainConfig> {
    codec: ChainCodec<C>,
    validation: Arc<BlockValidation<C::Validator>>,
}

impl<C: ChainConfig> Clone for BlockPreparer<C> {
    fn clone(&self) -> Self {
        Self {
            codec: self.codec.clone(),
            validation: Arc::clone(&self.validation),
        }
    }
}

/// A decoded block that passed the originating Chain's intrinsic rules.
pub struct PreparedBlock<C: ChainConfig> {
    candidate: AdmissionBlock<ChainBlock<C>>,
}

impl<C: ChainConfig> PreparedBlock<C> {
    pub fn bind(&self) -> ParentBind {
        ParentBind {
            height: self.candidate.block().header().height,
            block_hash: self.candidate.block().hash(),
        }
    }

    pub fn parent_hash(&self) -> Hash {
        self.candidate.block().header().prev_hash
    }
}

impl<C: ChainConfig> BlockPreparer<C> {
    pub fn prepare_block(&self, raw: Bytes) -> Ret<PreparedBlock<C>> {
        let NetworkBlock { candidate } = self.codec.decode_block(raw)?;
        self.validate_candidate(candidate)
    }

    pub fn prepare_network_block(&self, object: &NetworkBlock<C>) -> Ret<PreparedBlock<C>> {
        self.prepare_admission_block(object.candidate.clone())
    }

    pub(crate) fn prepare_fast_network_block(
        &self,
        object: &NetworkBlock<C>,
    ) -> Ret<PreparedBlock<C>> {
        let candidate = object.candidate.clone();
        self.check_admission_block(&candidate)?;
        Ok(PreparedBlock { candidate })
    }

    fn prepare_admission_block(
        &self,
        candidate: AdmissionBlock<ChainBlock<C>>,
    ) -> Ret<PreparedBlock<C>> {
        self.check_admission_block(&candidate)?;
        self.validate_candidate(candidate)
    }

    fn check_admission_block(&self, candidate: &AdmissionBlock<ChainBlock<C>>) -> Rerr {
        if !candidate.belongs_to(&self.codec.origin) {
            return Err(errc(
                "chain_foreign_codec",
                "object belongs to another Chain codec",
            ));
        }
        self.codec.check_block_size(candidate.block().bytes().len())
    }

    fn validate_candidate(
        &self,
        candidate: AdmissionBlock<ChainBlock<C>>,
    ) -> Ret<PreparedBlock<C>> {
        self.validation.validate_stateless(candidate.block())?;
        Ok(PreparedBlock { candidate })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmitOutcome {
    Connected(ParentBind),
    AlreadyKnown(ParentBind),
    Deferred(AdmissionDeferral),
}

impl<C: ChainConfig> Chain<C> {
    /// Assemble an offline evaluator. Use `open` for a live chain.
    pub fn new(
        engine: Arc<Engine<C::Engine>>,
        validator: C::Validator,
        admission: C::Admission,
        choice: C::Choice,
    ) -> Self {
        let validation = Arc::new(BlockValidation::new(validator, engine.mint_params()));
        Self {
            engine,
            validation,
            codec_origin: Arc::new(()),
            admission,
            deferred_waker: None,
            choice,
            tree: None,
            pending: None,
            recoverable: Arc::default(),
            confirmation_window: None,
            options: ChainOptions::default(),
        }
    }

    /// Open the single live writer and restore its recoverable branches.
    pub fn open(
        engine: Arc<Engine<C::Engine>>,
        validator: C::Validator,
        admission: C::Admission,
        choice: C::Choice,
    ) -> Ret<Self> {
        Self::open_with_options(
            engine,
            validator,
            admission,
            choice,
            ChainOptions::default(),
        )
    }

    pub fn open_with_options(
        engine: Arc<Engine<C::Engine>>,
        validator: C::Validator,
        admission: C::Admission,
        choice: C::Choice,
        options: ChainOptions,
    ) -> Ret<Self> {
        let mut chain = Self::new(engine, validator, admission, choice);
        chain.options = options;
        chain.restore(false, &|| false, &|_| {})?;
        Ok(chain)
    }

    fn restore(
        &mut self,
        historical_canonical: bool,
        stopping: &impl Fn() -> bool,
        report: &impl Fn(u64),
    ) -> Rerr {
        let durable = self.engine.durable_snapshot();
        let stable = durable.bind();
        let root = self
            .engine
            .read_block(&stable.block_hash)?
            .filter(|block| block.header().height == stable.height)
            .ok_or_else(|| {
                errc(
                    "chain_stable_block_missing",
                    "cannot load the durable root block",
                )
            })?;
        let recovery = self.engine.recovery_at(durable.as_ref())?;
        let marker = if recovery.marker.is_empty() && recovery.blocks.is_empty() {
            None
        } else {
            Some(RecoveryMarker::decode(
                &recovery.marker,
                recovery.blocks.len(),
            )?)
        };
        let score = marker
            .as_ref()
            .map_or_else(|| C::initial_score(&root), |m| m.root_score.clone());
        let tree = Arc::new(ForkTree::new(
            Arc::clone(&self.engine),
            durable,
            root,
            score,
            self.options,
            self.confirmation_window.unwrap_or(4),
        ));

        if let Some(marker) = marker {
            for (hash, (time, validation_root)) in recovery.blocks.iter().zip(marker.validations) {
                boot::check_stopping(stopping)?;
                let block = self.engine.read_block(hash)?.ok_or_else(|| {
                    errc(
                        "chain_recovery_block_missing",
                        format!("cannot restore block {hash:?}"),
                    )
                })?;
                self.check_height(block.header().height)?;
                if validation_root > stable.height || tree.find(hash).is_some() {
                    return Err(invalid_marker());
                }
                let replay = historical_canonical
                    && self
                        .engine
                        .storage()
                        .canonical_hash(block.header().height)?
                        == Some(*hash);
                let height = block.header().height;
                self.connect(
                    &tree,
                    AdmissionBlock::unbound(block),
                    time,
                    ConnectMode::Recover {
                        root: validation_root,
                        replay,
                    },
                )?;
                if replay {
                    report(height);
                }
            }
            let checkpoint = tree
                .select_head(&marker.checkpoint.block_hash)
                .map_err(|_| invalid_marker())?;
            let branch = tree.capture(None)?;
            if checkpoint != marker.checkpoint
                || branch.snapshot(&self.engine)?.id() != marker.checkpoint_snapshot
            {
                return Err(invalid_marker());
            }
            tree.restore_checkpoint(checkpoint);
        }
        tree.enforce_side_capacity();
        tree.refresh_stats(true);
        self.recoverable = Arc::new(recovery.blocks.into_iter().collect());
        self.tree = Some(tree);
        Ok(())
    }

    fn live(&self) -> Ret<&Arc<ForkTree<C::Engine>>> {
        self.tree
            .as_ref()
            .ok_or_else(|| errc("chain_offline", "open a live chain for this operation"))
    }

    pub fn tree(&self) -> Ret<Arc<ForkTree<C::Engine>>> {
        Ok(Arc::clone(self.live()?))
    }

    pub fn positions(&self) -> Ret<ChainPositions> {
        Ok(self.live()?.positions())
    }

    /// Select fixed-depth confirmation for the live synchronization path.
    pub fn with_confirmation_window(mut self, window: u64) -> Self {
        self.confirmation_window = Some(window);
        if let Some(tree) = &self.tree {
            tree.set_recent_window(window);
        }
        self
    }

    pub(crate) fn confirmation_window(&self) -> Option<u64> {
        self.confirmation_window
    }

    pub fn head(&self) -> Ret<ParentBind> {
        Ok(self.positions()?.head)
    }

    pub fn recent_blocks(&self) -> Ret<Vec<crate::RecentBlock>> {
        self.live()?.recent_blocks()
    }

    pub fn fee_samples(&self) -> Ret<Vec<crate::FeeSample>> {
        self.live()?.fee_samples()
    }

    pub fn head_position(&self) -> Ret<HeadPosition> {
        self.live()?.head_position()
    }

    /// Canonical head and epoch once the matching checkpoint is published.
    pub fn checkpointed_head_position(&self) -> Ret<HeadPosition> {
        self.live()?.checkpointed_head_position()
    }

    /// An already connected block can be retried without repeating admission.
    /// Stable blocks are looked up in the published index after tree pruning.
    pub fn known_block(&self, bind: ParentBind) -> Ret<bool> {
        let tree = self.live()?;
        tree.ensure_ready()?;
        if let Some(block) = tree.find(&bind.block_hash) {
            return Ok(block.bind() == bind);
        }
        Ok(bind.height <= tree.positions().stable.height
            && self.engine.stable_hash(bind.height)? == Some(bind.block_hash))
    }

    pub fn height_max(&self) -> Option<u64> {
        self.options.height_max
    }

    fn check_height(&self, height: u64) -> Rerr {
        if self.height_max().is_some_and(|max| height > max) {
            return Err(errc(
                crate::codes::HEIGHT_LIMIT,
                "block exceeds local height limit",
            ));
        }
        Ok(())
    }

    fn report_limit(&self, height: u64) {
        if self.height_max() == Some(height) {
            sys::notice!("[Chain] Height limit {height} reached. Synchronization and mining paused. Change [chain].height_max and restart to resume.");
        }
    }

    pub fn checkpoint(&self) -> Ret<ParentBind> {
        Ok(self.positions()?.checkpoint)
    }

    pub fn stable(&self) -> Ret<ParentBind> {
        Ok(self.positions()?.stable)
    }

    pub fn block_preparer(&self) -> BlockPreparer<C> {
        BlockPreparer {
            codec: self.codec(),
            validation: Arc::clone(&self.validation),
        }
    }

    pub fn codec(&self) -> ChainCodec<C> {
        ChainCodec {
            engine: Arc::clone(&self.engine),
            origin: Arc::clone(&self.codec_origin),
        }
    }

    /// Validate and submit an object decoded by this Chain's codec.
    pub fn submit_network_block(
        &mut self,
        object: &NetworkBlock<C>,
        now: u64,
    ) -> Ret<SubmitOutcome> {
        let prepared = self.block_preparer().prepare_network_block(object)?;
        self.submit_prepared_and_checkpoint(prepared, now)
    }

    pub(crate) fn prepare_admission_block(
        &self,
        candidate: AdmissionBlock<ChainBlock<C>>,
    ) -> Ret<PreparedBlock<C>> {
        self.block_preparer().prepare_admission_block(candidate)
    }

    /// Attach a validated live candidate to the branch named by its previous hash.
    pub fn submit_block(&mut self, raw: Bytes, now: u64) -> Ret<SubmitOutcome> {
        let prepared = self.block_preparer().prepare_block(raw)?;
        self.submit_prepared(prepared, now)
    }

    pub fn submit_prepared(&mut self, prepared: PreparedBlock<C>, now: u64) -> Ret<SubmitOutcome> {
        self.submit_prepared_at_root(prepared, now, None, None)
    }

    pub(crate) fn submit_prepared_at_root(
        &mut self,
        prepared: PreparedBlock<C>,
        now: u64,
        live_root: Option<u64>,
        fast: Option<&HistoricalSync>,
    ) -> Ret<SubmitOutcome> {
        if !prepared.candidate.belongs_to(&self.codec_origin) {
            return Err(errc(
                "chain_foreign_precheck",
                "block precheck belongs to another Chain",
            ));
        }
        let tree = self.live()?;
        tree.ensure_ready()?;
        let bind = prepared.bind();
        self.check_height(bind.height)?;
        let stable = tree.positions().stable;
        if tree.find(&bind.block_hash).is_some() {
            return Ok(SubmitOutcome::AlreadyKnown(bind));
        }
        if bind.height <= stable.height {
            if self.engine.stable_hash(bind.height)? == Some(bind.block_hash) {
                return Ok(SubmitOutcome::AlreadyKnown(bind));
            }
            return Err(errc(
                "chain_below_stable",
                "block conflicts with the stable chain",
            ));
        }
        if fast.is_some() {
            let head = self.head()?;
            if head.block_hash != prepared.parent_hash()
                || head.height.checked_add(1) != Some(bind.height)
            {
                return Err(errc(
                    "chain_sync_order",
                    "fast network block must extend selected head",
                ));
            }
        }
        if tree.find(&prepared.parent_hash()).is_none() {
            if let Some(deferred) = self.admission.defer_orphan(&prepared.candidate, now)? {
                self.notify_deferred();
                return Ok(SubmitOutcome::Deferred(deferred));
            }
            return Err(errc(
                "chain_parent_missing",
                "candidate parent is not connected",
            ));
        }
        self.connect(
            tree,
            prepared.candidate,
            now,
            ConnectMode::Live {
                stable: live_root,
                fast,
            },
        )
    }

    fn connect(
        &self,
        tree: &ForkTree<C::Engine>,
        candidate: AdmissionBlock<ChainBlock<C>>,
        now: u64,
        mode: ConnectMode<'_>,
    ) -> Ret<SubmitOutcome> {
        let branch = tree.capture(Some(&candidate.block().header().prev_hash))?;
        let parent = branch.tip();
        let validation_root = match mode {
            ConnectMode::Live { stable, .. } => stable.unwrap_or_else(|| branch.stable_height()),
            ConnectMode::Recover { root, .. } => root,
        };
        let history = branch.history(&self.engine, validation_root);
        let parent_view = Branch {
            parent: &parent.block,
            snapshot: branch.snapshot(&self.engine)?,
            history: &history,
            score: &parent.score,
        };
        let evaluated = match mode {
            ConnectMode::Recover { replay, .. } => {
                let evaluation = if replay {
                    Evaluation::Historical(HistoricalMode::Side)
                } else {
                    Evaluation::Recovery
                };
                self.evaluate_candidate(&candidate, parent_view, now, evaluation)?
            }
            ConnectMode::Live { stable, fast } => {
                let canonical = tree.capture(None)?;
                let history = canonical.history(
                    &self.engine,
                    stable.unwrap_or_else(|| canonical.stable_height()),
                );
                let evaluation = match fast {
                    Some(sync) => Evaluation::NetworkFast(&history, sync),
                    None => Evaluation::Live(&history),
                };
                self.evaluate_candidate(&candidate, parent_view, now, evaluation)?
            }
        };
        match evaluated {
            Evaluated::Candidate { score, outcome } => {
                let bind = tree.attach(
                    parent,
                    candidate.into_block(),
                    score,
                    outcome.step,
                    now,
                    validation_root,
                )?;
                Ok(SubmitOutcome::Connected(bind))
            }
            Evaluated::Deferred(deferred) => Ok(SubmitOutcome::Deferred(deferred)),
        }
    }

    /// Select the greatest stored branch score, retaining the current head on ties.
    pub fn select_best(&mut self) -> Ret<ParentBind> {
        let tree = self.live()?;
        let head = tree.select_best()?;
        tree.enforce_side_capacity();
        Ok(head)
    }

    /// Apply a policy decision using the current head and connected candidates.
    pub fn reselect(
        &mut self,
        select: impl FnOnce(ParentBind, &[ForkCandidate]) -> Ret<Hash>,
    ) -> Ret<ParentBind> {
        let tree = self.live()?;
        tree.ensure_ready()?;
        let head = tree.positions().head;
        let head = tree.select_head(&select(head, &tree.candidates())?)?;
        tree.enforce_side_capacity();
        Ok(head)
    }

    /// Apply a policy's explicit head hash. Only branches above stable are eligible.
    pub fn select_head(&mut self, hash: &Hash) -> Ret<ParentBind> {
        let tree = self.live()?;
        let head = tree.select_head(hash)?;
        tree.enforce_side_capacity();
        Ok(head)
    }

    /// The current head ancestor selected by a fixed-depth confirmation rule.
    pub fn window_stable(&self, window: u64) -> Ret<Option<ParentBind>> {
        self.live()?.window_stable(window)
    }

    /// Capture the recoverable head and branches for a storage worker. An
    /// optional stable target must be an ancestor of the current head.
    pub fn prepare_commit(&mut self, stable: Option<&Hash>) -> Ret<ChainCommit<C::Engine>> {
        if self.pending.is_some() {
            return Err(errc(
                "chain_commit_in_flight",
                "publish the previous commit before scheduling another",
            ));
        }
        let tree = self.live()?;
        tree.enforce_side_capacity();
        let job = ChainCommit::prepare(
            Arc::clone(&self.engine),
            tree.commit_plan(stable)?,
            Arc::clone(&self.recoverable),
        )?;
        if job.advances_stable() {
            tree.start_stable_publication();
        }
        self.pending = Some(job.pending());
        Ok(job)
    }

    /// Publish the stored generation without replacing the currently selected head.
    pub fn publish_commit(&mut self, receipt: CommitReceipt) -> Rerr {
        if !self
            .pending
            .as_ref()
            .is_some_and(|pending| Arc::ptr_eq(&pending.token, &receipt.token))
        {
            return Err(errc(
                "chain_stale_receipt",
                "commit receipt does not match the in-flight job",
            ));
        }
        let pending = self.pending.take().expect("receipt matched");
        let tree = self.live()?;
        let durable = match receipt.result {
            Ok(durable)
                if durable.bind() == pending.root.bind()
                    && durable.id() == pending.expected_stable =>
            {
                durable
            }
            result => {
                tree.fail_publication();
                return Err(result.err().unwrap_or_else(|| {
                    errc(
                        "chain_commit_mismatch",
                        "stored state differs from the planned stable version",
                    )
                }));
            }
        };
        let reached_limit = self.height_max() == Some(pending.checkpoint.height)
            && tree.positions().checkpoint.height < pending.checkpoint.height;
        tree.publish_commit(durable, pending.root, pending.checkpoint);
        if reached_limit {
            self.report_limit(pending.checkpoint.height);
        }
        tree.refresh_stats(false);
        self.recoverable = Arc::new(pending.recoverable);
        Ok(())
    }

    pub(crate) fn fail_pending_commit(&mut self) {
        if self.pending.take().is_some() {
            if let Some(tree) = &self.tree {
                tree.fail_publication();
            }
        }
    }

    pub fn save_checkpoint(&mut self) -> Rerr {
        let job = self.prepare_commit(None)?;
        self.publish_commit(job.write())
    }

    /// Discard stable receipts below the requested height.
    pub fn prune_receipts(&mut self, before: u64) -> Rerr {
        if self.pending.is_some() {
            return Err(errc(
                "chain_commit_in_flight",
                "publish the pending commit before pruning receipts",
            ));
        }
        let tree = self.live()?;
        tree.ensure_ready()?;
        let stable = tree.positions().stable.height;
        let result = self
            .engine
            .storage()
            .prune_receipts(before.min(stable.saturating_add(1)));
        if result.as_ref().is_err_and(crate::codes::is_runtime_error) {
            tree.fail_publication();
        }
        result
    }

    /// Discard local contract logs at one stable height.
    pub fn delete_contract_logs(&mut self, height: u64) -> Ret<usize> {
        if self.pending.is_some() {
            return Err(errc(
                "chain_commit_in_flight",
                "publish the pending commit before deleting contract logs",
            ));
        }
        let tree = self.live()?;
        tree.ensure_ready()?;
        let result = (|| {
            let reader = self.reader();
            let stable = reader.stable_blocks()?;
            if height == 0 || height > stable.tip().height {
                return Err(errc(
                    "chain_receipt_height_not_stable",
                    "contract log deletion requires a nonzero stable height",
                ));
            }
            let hash = stable.hash(height)?.ok_or_else(|| {
                errc(
                    ::engine::codes::STORAGE_CORRUPT,
                    format!("missing stable index at height {height}"),
                )
            })?;
            self.engine.storage().delete_contract_logs(height, &hash)
        })();
        if result.as_ref().is_err_and(crate::codes::is_runtime_error) {
            tree.fail_publication();
        }
        result
    }

    /// The caller authenticates the settlement decision. Only the local
    /// canonical ancestor at the stated height may be committed.
    pub fn confirm_external(&mut self, anchor: ParentBind) -> Rerr {
        if self.confirmation_window.is_some() {
            return Err(errc(
                "chain_invalid_stable",
                "fixed-depth finality is enabled",
            ));
        }
        let stable = self.stable()?;
        if anchor == stable {
            return Ok(());
        }
        // commit_plan already checks that the hash is on the selected path.
        if self
            .live()?
            .find(&anchor.block_hash)
            .map(|chunk| chunk.bind())
            != Some(anchor)
        {
            return Err(errc("chain_invalid_stable", "unknown external anchor"));
        }
        self.advance_stable(&anchor.block_hash)
    }

    pub fn advance_stable(&mut self, target: &Hash) -> Rerr {
        let job = self.prepare_commit(Some(target))?;
        self.publish_commit(job.write())
    }

    pub fn supports_deferral(&self) -> bool {
        C::Admission::SUPPORTS_DEFERRAL
    }

    pub fn next_deferred_at(&self) -> Option<std::time::Instant> {
        self.admission.next_deferred_at()
    }

    /// Register a notification callback owned by the maintenance service.
    /// It can run while the Chain writer is held, so it must not acquire
    /// the writer lock.
    pub fn set_deferred_waker(&mut self, wake: &Arc<dyn Fn() + Send + Sync>) {
        self.deferred_waker = Some(Arc::downgrade(wake));
        self.notify_deferred();
    }

    fn notify_deferred(&self) {
        if let Some(wake) = self.deferred_waker.as_ref().and_then(Weak::upgrade) {
            wake();
        }
    }

    pub fn take_deferred_batch(
        &self,
        min_height: u64,
        max_height: u64,
        now: u64,
    ) -> Ret<Option<DeferredBatch<ChainBlock<C>>>> {
        self.admission
            .take_deferred_batch(min_height, max_height, now)
    }

    pub fn finish_deferred_batch(&self, id: u64, retry: bool) {
        self.admission.finish_deferred_batch(id, retry);
        self.notify_deferred();
    }

    pub fn validate_stateless(&self, block: &ChainBlock<C>) -> Rerr {
        self.validation.validate_stateless(block)
    }

    pub fn validate_parent(
        &self,
        block: &ChainBlock<C>,
        parent: &dyn BlockPkgView,
        history: &dyn BlockHistory,
        now: u64,
    ) -> Rerr {
        self.validation.validate_parent(
            block,
            parent,
            history,
            now,
            self.engine.flags_at(block.block().header.height),
        )
    }

    /// Share read-only services without sharing ownership of the chain writer.
    pub fn api(&self) -> Arc<dyn ChainApi>
    where
        C: 'static,
    {
        Arc::new(self.reader())
    }

    /// Access the Chain's admission policy for other services.
    pub fn admission(&self) -> &C::Admission {
        &self.admission
    }

    /// Share typed reads without holding the live writer lock.
    pub fn reader(&self) -> ChainReader<C> {
        ChainReader {
            height_max: self.height_max(),
            codec: self.codec(),
            tree: self.tree.clone(),
        }
    }

    pub fn evaluate(&mut self, frame: Bytes, branch: Branch<'_>, now: u64) -> Ret<Candidate> {
        let block = self.engine.decode_block(frame)?;
        self.evaluate_block(&block, branch, now)
    }

    pub fn evaluate_block(
        &mut self,
        block: &ChainBlock<C>,
        branch: Branch<'_>,
        now: u64,
    ) -> Ret<Candidate> {
        let candidate = AdmissionBlock::unbound(block.clone());
        self.evaluate_candidate(&candidate, branch, now, Evaluation::Strict)?
            .into_candidate(block.as_view())
    }

    pub fn evaluate_historical_block(
        &mut self,
        block: &ChainBlock<C>,
        branch: Branch<'_>,
        now: u64,
        mode: HistoricalMode<'_>,
    ) -> Ret<Candidate> {
        let candidate = AdmissionBlock::unbound(block.clone());
        self.evaluate_candidate(&candidate, branch, now, Evaluation::Historical(mode))?
            .into_candidate(block.as_view())
    }

    /// Authorize a historical skip-preparation path for this engine.
    pub fn authorize_historical_sync(&self, credential: TrustCred) -> Ret<HistoricalSync> {
        let check_parent = matches!(credential, TrustCred::LinearSource(_));
        let cap = self.engine.cap_trusted(credential)?;
        Ok(HistoricalSync { cap, check_parent })
    }

    fn evaluate_candidate(
        &self,
        candidate: &AdmissionBlock<ChainBlock<C>>,
        branch: Branch<'_>,
        now: u64,
        mode: Evaluation<'_>,
    ) -> Ret<Evaluated> {
        use Evaluation::{Historical, Live, NetworkFast, Recovery, Strict};
        use HistoricalMode::{Archive, Side, Sync};

        let block = candidate.block();
        match mode {
            Strict | Recovery => self.validate_stateless(block)?,
            Historical(Archive) => self.validation.validate_archive_stateless(block)?,
            Live(_) | NetworkFast(..) | Historical(Sync(_) | Side) => {}
        }
        let bind = branch.snapshot.bind();
        let header = &block.block().header;
        if bind.block_hash != branch.parent.hash()
            || bind.height != branch.parent.header().height
            || header.prev_hash != bind.block_hash
            || bind.height.checked_add(1) != Some(header.height)
        {
            return Err(errc(
                "chain_parent_mismatch",
                "candidate, parent and snapshot do not agree",
            ));
        }

        let realtime = matches!(mode, Strict | Live(_));
        let sync = match mode {
            Historical(Sync(sync)) | NetworkFast(_, sync) => Some(sync),
            _ => None,
        };
        let fast = sync.is_some();
        let trusted = sync.is_some_and(|sync| sync.check_parent);
        if realtime || trusted {
            let canonical = match mode {
                Live(canonical) | NetworkFast(canonical, _) => Some(canonical),
                _ => None,
            };
            self.admission.arrive(candidate, fast, now, canonical)?;
            if let Some(deferred) = deferred(self.admission.admission(candidate, fast, now)?)? {
                self.notify_deferred();
                return Ok(Evaluated::Deferred(deferred));
            }
        }
        if realtime || trusted || matches!(mode, Historical(Archive) | Recovery) {
            self.validate_parent(block, branch.parent, branch.history, now)?;
        }
        let admit = realtime || fast;
        if admit {
            self.admission
                .before_execute(candidate, branch.parent, branch.history, fast)?;
        }
        let score = self
            .choice
            .fork_choice_key(block, branch.score, branch.history)?;
        let strict;
        let cap = match sync {
            Some(sync) => &sync.cap,
            None => {
                strict = self.engine.cap_strict();
                &strict
            }
        };
        let outcome = self
            .engine
            .execute_block(Arc::clone(&branch.snapshot), block, cap)?;
        let child_state = SnapshotReader::new(Arc::clone(&outcome.snapshot));
        let parent_state = SnapshotReader::new(branch.snapshot);
        self.validation
            .verify_after_state(block, &child_state, &parent_state)?;
        if admit {
            let decision =
                self.admission
                    .after_execute(candidate, &child_state, &parent_state, fast, now)?;
            if let Some(deferred) = deferred(decision)? {
                self.notify_deferred();
                return Ok(Evaluated::Deferred(deferred));
            }
        }
        Ok(Evaluated::Candidate { score, outcome })
    }
}

impl Evaluated {
    fn into_candidate(self, block: Arc<dyn BlockPkgView>) -> Ret<Candidate> {
        match self {
            Self::Candidate { score, outcome } => Ok(Candidate {
                block,
                score,
                outcome,
            }),
            Self::Deferred(deferred) => Err(errc("chain_admission_deferred", deferred.reason)),
        }
    }
}

fn deferred(decision: AdmissionDecision) -> Ret<Option<AdmissionDeferral>> {
    match decision {
        AdmissionDecision::Accept => Ok(None),
        AdmissionDecision::Reject(reason) => Err(errc("chain_admission_rejected", reason)),
        AdmissionDecision::Defer(deferred) => Ok(Some(deferred)),
    }
}

/// Pool identity and relay identity differ when a user replaces the fee.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxPrecheck {
    pub hash: Hash,
    pub hash_with_fee: Hash,
}

/// Node-facing surface. No chain-specific transaction, state or VM types.
pub trait ChainApi: Send + Sync {
    fn height_max(&self) -> Option<u64> {
        None
    }

    fn identity(&self) -> (u32, Hash);

    /// Precheck for the next block on the current live head.
    fn precheck_transaction(&self, _raw: Bytes) -> Ret<TxPrecheck> {
        Err(errc(
            "chain_precheck_unavailable",
            "next-height precheck is unavailable",
        ))
    }
}

fn check_codec_origin(expected: &Arc<()>, supplied: &Arc<()>) -> Rerr {
    if !Arc::ptr_eq(expected, supplied) {
        return Err(errc(
            "chain_foreign_codec",
            "object belongs to another Chain codec",
        ));
    }
    Ok(())
}

pub struct ChainReader<C: ChainConfig> {
    height_max: Option<u64>,
    codec: ChainCodec<C>,
    tree: Option<Arc<ForkTree<C::Engine>>>,
}

/// An immutable published prefix. Later head changes do not invalidate it.
pub struct StableBlocks<'a, C: ChainConfig> {
    reader: &'a ChainReader<C>,
    tip: ParentBind,
    durable: Arc<dyn StateSnapshot>,
}

impl<C: ChainConfig> StableBlocks<'_, C> {
    pub fn tip(&self) -> ParentBind {
        self.tip
    }

    /// The same pinned generation used by this stable block reader.
    pub fn snapshot(&self) -> &dyn StateSnapshot {
        self.durable.as_ref()
    }

    pub fn hash(&self, height: u64) -> Ret<Option<Hash>> {
        if height > self.tip.height {
            return Ok(None);
        }
        let engine = &self.reader.codec.engine;
        let hash = engine
            .stable_hash_at(self.durable.as_ref(), height)?
            .ok_or_else(|| {
                errc(
                    ::engine::codes::STORAGE_CORRUPT,
                    format!("missing stable index at height {height}"),
                )
            })?;
        if (height == 0 && hash != engine.identity().1)
            || (height == self.tip.height && hash != self.tip.block_hash)
        {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "stable index identity mismatch",
            ));
        }
        Ok(Some(hash))
    }

    pub fn block(&self, height: u64) -> Ret<Option<ChainBlock<C>>> {
        let Some(hash) = self.hash(height)? else {
            return Ok(None);
        };
        let block = self.reader.codec.engine.read_block(&hash)?.ok_or_else(|| {
            errc(
                ::engine::codes::STORAGE_CORRUPT,
                format!("missing stable block at height {height}"),
            )
        })?;
        if block.header().height != height || block.hash() != hash {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                format!("invalid stable block at height {height}"),
            ));
        }
        Ok(Some(block))
    }

    pub fn receipts(&self, height: u64) -> Ret<Option<Arc<::engine::receipts::BlockReceipts>>> {
        let Some(hash) = self.hash(height)? else {
            return Ok(None);
        };
        let record = self
            .reader
            .codec
            .engine
            .storage()
            .load_receipts(height, &hash)?;
        if record.as_ref().is_some_and(|r| r.block_hash != hash) {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "stable receipt block hash mismatch",
            ));
        }
        Ok(record)
    }

    /// Read the state at the captured stable tip without holding the tree lock.
    pub fn with_state<T>(&self, read: impl FnOnce(&dyn StateRead) -> Ret<T>) -> Ret<T> {
        read(&SnapshotReader::new(Arc::clone(&self.durable)))
    }
}

impl<C: ChainConfig> Clone for ChainReader<C> {
    fn clone(&self) -> Self {
        Self {
            height_max: self.height_max,
            codec: self.codec.clone(),
            tree: self.tree.clone(),
        }
    }
}

/// A result checked against the canonical head and stable root at the
/// end of the read. Consumers can compare `head_epoch` with a later head.
#[derive(Debug)]
pub struct HeadTrial<T> {
    pub parent: ParentBind,
    pub head_epoch: u64,
    pub result: T,
}

impl<T> HeadTrial<T> {
    pub fn position(&self) -> HeadPosition {
        HeadPosition {
            parent: self.parent,
            head_epoch: self.head_epoch,
        }
    }
}

/// Private pending state for one canonical parent. Accepted transactions
/// accumulate here, while rejected transactions leave it unchanged.
pub struct PendingTrial<'a, C: ChainConfig> {
    trial: Trial<'a, C::Engine>,
    parent: ParentBind,
    origin: &'a Arc<()>,
    failure: Option<sys::Error>,
}

impl<C: ChainConfig> PendingTrial<'_, C> {
    pub fn parent(&self) -> ParentBind {
        self.parent
    }

    pub fn height(&self) -> u64 {
        self.trial.height()
    }

    pub fn try_tx(&mut self, tx: &NetworkTx<C>) -> Ret<TrialOutcome> {
        if let Err(error) = check_codec_origin(self.origin, &tx.origin) {
            if self.failure.is_none() {
                self.failure = Some(error);
            }
        }
        self.try_ref(&tx.tx)
    }

    pub fn try_ref(&mut self, tx: &ChainTx<C>) -> Ret<TrialOutcome> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let result = self.trial.try_tx(tx);
        if let Err(error) = &result {
            self.failure = Some(error.clone());
        }
        result
    }
}

impl<C: ChainConfig> ChainReader<C> {
    /// Subscribe to changes of the published stable tip.
    pub fn stable_changes(&self) -> Ret<crate::indexer::StableChanges> {
        Ok(self.live()?.stable_changes())
    }

    /// Capture the published stable boundary without retaining the tree lock.
    pub fn stable_blocks(&self) -> Ret<StableBlocks<'_, C>> {
        let (tip, durable) = self.live()?.stable_snapshot();
        if durable.bind() != tip {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "published stable tip is not durable",
            ));
        }
        Ok(StableBlocks {
            reader: self,
            tip,
            durable,
        })
    }

    pub fn precheck_at(&self, tx: &ChainTx<C>, height: u64) -> Ret<TxPrecheck> {
        if matches!(tx.tx(), Transaction::Prelude(_)) {
            return Err(errc(
                codes::INVALID_FORMAT,
                "block prelude cannot enter the pool",
            ));
        }
        self.codec.engine.precheck_tx(tx, height)?;
        Ok(TxPrecheck {
            hash: tx.hash(),
            hash_with_fee: tx.hash_with_fee(),
        })
    }

    pub fn head(&self) -> Ret<ParentBind> {
        Ok(self.live()?.positions().head)
    }

    pub fn stable(&self) -> Ret<ParentBind> {
        Ok(self.live()?.positions().stable)
    }

    /// Read a canonical block from one captured view. `None` selects its tip.
    pub fn block(&self, height: Option<u64>) -> Ret<Option<ChainBlock<C>>> {
        self.live()?.read_head(|head| {
            head.typed_block_at_height(height.unwrap_or_else(|| head.tip().height))
        })
    }

    /// Resolve a stored block by identity, including retained side branches.
    pub fn block_by_hash(&self, hash: &Hash) -> Ret<Option<ChainBlock<C>>> {
        let tree = self.live()?;
        tree.ensure_ready()?;
        if let Some(chunk) = tree.find(hash) {
            return Ok(Some(chunk.block.clone()));
        }
        self.codec.engine.read_block(hash)
    }

    /// Inspect state, blocks and receipts against the same selected branch.
    pub fn read_canonical<T>(
        &self,
        read: impl FnOnce(&crate::ForkRead<'_, C::Engine>, &dyn StateRead) -> Ret<T>,
    ) -> Ret<T> {
        self.live()?
            .read_head(|head| read(head, &SnapshotReader::new(head.snapshot())))
    }

    /// Read the canonical contract slot as it stands for the next block.
    pub fn read_contract_state(
        &self,
        query: base::port::ContractStateQuery<'_>,
    ) -> Ret<(u64, base::port::ContractStateValue)> {
        self.read_canonical(|head, state| {
            let height = head.tip().height + 1;
            let value = self.codec.engine.read_contract_state(state, height, query)?;
            Ok((height, value))
        })
    }

    pub fn receipt_config(&self) -> Option<::engine::receipts::ReceiptConfig> {
        self.codec.engine.storage().receipt_config()
    }

    pub fn receipts(&self, height: u64) -> Ret<Option<Arc<::engine::receipts::BlockReceipts>>> {
        self.live()?
            .read_head(|head| head.receipts_at_height(height))
    }

    pub fn recent_blocks(&self) -> Ret<Vec<crate::RecentBlock>> {
        self.live()?.recent_blocks()
    }

    pub fn fee_samples(&self) -> Ret<Vec<crate::FeeSample>> {
        self.live()?.fee_samples()
    }

    pub fn head_position(&self) -> Ret<HeadPosition> {
        self.live()?.head_position()
    }

    /// Read the canonical position only when its checkpoint has published.
    pub fn checkpointed_head_position(&self) -> Ret<HeadPosition> {
        self.live()?.checkpointed_head_position()
    }

    pub fn codec(&self) -> ChainCodec<C> {
        self.codec.clone()
    }

    fn live(&self) -> Ret<&ForkTree<C::Engine>> {
        self.tree
            .as_deref()
            .ok_or_else(|| errc("chain_offline", "operation requires a live chain"))
    }

    pub fn precheck_network_tx(&self, tx: &NetworkTx<C>) -> Ret<TxPrecheck> {
        check_codec_origin(&self.codec.origin, &tx.origin)?;
        self.live()?.read_head_tip(|head| {
            let height = head.height.checked_add(1).ok_or_else(|| {
                errc(
                    "chain_height_overflow",
                    "selected head has no next block height",
                )
            })?;
            self.precheck_at(&tx.tx, height)
        })
    }

    /// Execute against a disposable draft of the selected head's next block.
    /// Work runs outside the writer and tree locks. Publish any effect only
    /// after this function returns successfully.
    pub fn with_head_trial<T>(
        &self,
        author: Option<Address>,
        now: u64,
        work: impl FnOnce(&mut PendingTrial<'_, C>) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.with_block_trial(author, now, |trial, _, _, _| work(trial))
    }

    /// Run a disposable next-block trial with its parent header and history
    /// from the same captured canonical view.
    pub fn with_block_trial<T>(
        &self,
        author: Option<Address>,
        now: u64,
        work: impl FnOnce(
            &mut PendingTrial<'_, C>,
            HeadPosition,
            &BlockHeader,
            &dyn BlockHistory,
        ) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.with_candidate_trial(author, now, None, work)
    }

    /// A supplied prelude determines the author and runs on this same snapshot.
    pub fn with_candidate_trial<T>(
        &self,
        author: Option<Address>,
        now: u64,
        prelude: Option<&ChainTx<C>>,
        work: impl FnOnce(
            &mut PendingTrial<'_, C>,
            HeadPosition,
            &BlockHeader,
            &dyn BlockHistory,
        ) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.live()?.read_head(|head| {
            let position = head.head_position();
            let HeadPosition { parent, head_epoch } = position;
            let mut trial = PendingTrial {
                trial: match prelude {
                    Some(tx) => {
                        self.codec
                            .engine
                            .begin_candidate_trial(head.snapshot(), tx, now)?
                    }
                    None => self
                        .codec
                        .engine
                        .begin_trial(head.snapshot(), author, now)?,
                },
                parent,
                origin: &self.codec.origin,
                failure: None,
            };
            let result = work(&mut trial, position, head.header(), &head.history());
            if let Some(error) = trial.failure {
                return Err(error);
            }
            Ok(HeadTrial {
                parent,
                head_epoch,
                result: result?,
            })
        })
    }

    /// Inspect one captured canonical state without holding the writer or
    /// the tree lock. Publish the result only after this function succeeds.
    pub fn with_head_state<T>(
        &self,
        read: impl FnOnce(HeadPosition, &dyn StateRead) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.live()?.read_head(|head| {
            let position = head.head_position();
            let snapshot = SnapshotReader::new(head.snapshot());
            Ok(HeadTrial {
                parent: position.parent,
                head_epoch: position.head_epoch,
                result: read(position, &snapshot)?,
            })
        })
    }

    /// Inspect ONE captured canonical view: the verified head position, the
    /// view's state and typed blocks read from the same head. The block
    /// callback returns `None` above the view tip and reports storage
    /// failures like [Self::block]. Consumers needing a candidate height
    /// from state and its block from one view (transaction lookups) must
    /// use this instead of separate reads.
    pub fn with_head_view<T>(
        &self,
        read: impl FnOnce(
            HeadPosition,
            &dyn StateRead,
            &mut dyn FnMut(u64) -> Ret<Option<ChainBlock<C>>>,
        ) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.live()?.read_head(|head| {
            let position = head.head_position();
            let snapshot = SnapshotReader::new(head.snapshot());
            let mut block = |height: u64| head.typed_block_at_height(height);
            Ok(HeadTrial {
                parent: position.parent,
                head_epoch: position.head_epoch,
                result: read(position, &snapshot, &mut block)?,
            })
        })
    }

    /// Inspect a canonical parent and its captured branch history. The
    /// callback runs outside the chain writer and tree locks.
    pub fn with_head_history<T>(
        &self,
        read: impl FnOnce(HeadPosition, &BlockHeader, &dyn BlockHistory) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.live()?.read_head(|head| {
            let position = head.head_position();
            Ok(HeadTrial {
                parent: position.parent,
                head_epoch: position.head_epoch,
                result: read(position, head.header(), &head.history())?,
            })
        })
    }

    /// Find the supplied fee-independent hashes in the current canonical
    /// state. A connected side branch leaves this result unchanged.
    pub fn confirmed_transactions(&self, hashes: &[Hash]) -> Ret<HeadTrial<Vec<Hash>>> {
        self.with_head_state(|_, state| {
            let state = CoreStateRead::wrap(state);
            let mut confirmed = Vec::new();
            for hash in hashes {
                if state.tx_exist(hash)?.is_some() {
                    confirmed.push(*hash);
                }
            }
            Ok(confirmed)
        })
    }

    pub fn block_hashes(&self, end: u64, count: usize) -> Ret<Vec<Hash>> {
        self.live()?.read_head(|head| {
            let mut hashes = Vec::new();
            for height in (1..=end).rev().take(count) {
                let Some(hash) = head.block_hash_at_height(height)? else {
                    break;
                };
                hashes.push(hash);
            }
            Ok(hashes)
        })
    }

    pub fn network_blocks(
        &self,
        start: u64,
        max_blocks: usize,
        mut max_bytes: usize,
    ) -> Ret<(ParentBind, Vec<NetworkBlock<C>>)> {
        self.live()?.read_head(|head| {
            let tip = head.tip();
            let mut blocks = Vec::new();
            for height in (start..=tip.height).take(max_blocks) {
                let Some(block) = head.typed_block_at_height(height)? else {
                    break;
                };
                let Some(remaining) = max_bytes.checked_sub(block.bytes().len()) else {
                    break;
                };
                max_bytes = remaining;
                blocks.push(self.codec.bind_block(block));
            }
            Ok((tip, blocks))
        })
    }
}

impl<C: ChainConfig> ChainApi for ChainReader<C> {
    fn height_max(&self) -> Option<u64> {
        self.height_max
    }

    fn identity(&self) -> (u32, Hash) {
        self.codec.identity()
    }

    fn precheck_transaction(&self, raw: Bytes) -> Ret<TxPrecheck> {
        self.precheck_network_tx(&self.codec.decode_tx(raw)?)
    }
}
