//! One Chain owns the writer. Hand out a ChainReader to query a published view.
//!
//! To follow a live block, read codec → submit → evaluate → checkpoint.
//! Boot and recovery restore the writer before live submission starts.

use std::collections::HashSet;
use std::sync::{Arc, Weak};

use ::engine::state::ParentBind;
use ::engine::Engine;
use field::Hash;
use sys::{errc, Rerr, Ret};

use crate::checkpoint_commit::PendingCommit;
use crate::fork_tree::{ChainPositions, ForkTree, HeadPosition};
use crate::validation::BlockValidation;

mod boot;
mod checkpoint;
mod codec;
mod config;
mod deferred;
mod evaluate;
mod head;
mod prepare;
mod reader;
mod recovery;
mod submit;

pub use boot::{Finality, RecoveryPhase, RecoveryProgress};
pub use codec::{ChainCodec, NetworkBlock, NetworkTx};
pub use config::{
    ChainApi, ChainBlock, ChainBlockBody, ChainConfig, ChainOptions, ChainTx, TxPrecheck,
};
pub use evaluate::{Branch, Candidate, HistoricalMode, HistoricalSync};
pub use prepare::{BlockPreparer, PreparedBlock};
pub use reader::{ChainReader, HeadTrial, PendingTrial, StableBlocks};
pub use submit::SubmitOutcome;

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
}
