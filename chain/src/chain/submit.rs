//! Attach a prepared candidate to its parent. A live candidate also gets the
//! canonical history observed at ingress for local admission. The choice of
//! head and publication of a checkpoint are separate writer operations.

use ::engine::state::ParentBind;
use base::types::BlockView;
use sys::{errc, Bytes, Ret};

use super::evaluate::{Evaluated, Evaluation};
use super::{
    Branch, Chain, ChainBlock, ChainConfig, HistoricalMode, HistoricalSync, NetworkBlock,
    PreparedBlock,
};
use crate::fork_tree::ForkTree;
use crate::validation::{AdmissionBlock, AdmissionDeferral, AdmissionHooks};

#[derive(Clone, Copy)]
pub(super) enum ConnectMode<'a> {
    Live {
        stable: Option<u64>,
        fast: Option<&'a HistoricalSync>,
    },
    Recover {
        root: u64,
        replay: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmitOutcome {
    Connected(ParentBind),
    AlreadyKnown(ParentBind),
    Deferred(AdmissionDeferral),
}

impl<C: ChainConfig> Chain<C> {
    /// Validate and submit an object decoded by this Chain's codec.
    pub fn submit_network_block(
        &mut self,
        object: &NetworkBlock<C>,
        now: u64,
    ) -> Ret<SubmitOutcome> {
        let prepared = self.block_preparer().prepare_network_block(object)?;
        self.submit_prepared_and_checkpoint(prepared, now)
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

    pub(super) fn connect(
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
}
