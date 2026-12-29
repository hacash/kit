//! Check the parent binding, run the applicable admission and consensus
//! rules and execute on a child overlay. This step returns a candidate or
//! deferral. The caller controls attachment and publication.

use std::sync::Arc;

use ::engine::cap::{ExecCap, TrustCred};
use ::engine::overlay::SnapshotReader;
use ::engine::receipts::ExecuteProduct;
use ::engine::state::StateSnapshot;
use base::consensus::{BlockHistory, ForkChoice, ForkChoiceKey};
use base::types::BlockPkgView;
use sys::{errc, Bytes, Rerr, Ret};

use super::{Chain, ChainBlock, ChainConfig};
use crate::validation::{AdmissionBlock, AdmissionDecision, AdmissionDeferral, AdmissionHooks};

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

pub(super) enum Evaluation<'a> {
    Strict,
    Live(&'a dyn BlockHistory),
    NetworkFast(&'a dyn BlockHistory, &'a HistoricalSync),
    Recovery,
    Historical(HistoricalMode<'a>),
}

pub(super) enum Evaluated {
    Candidate {
        score: ForkChoiceKey,
        outcome: ExecuteProduct,
    },
    Deferred(AdmissionDeferral),
}

impl<C: ChainConfig> Chain<C> {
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

    pub(super) fn evaluate_candidate(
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
        let child_state = SnapshotReader::new(
            Arc::clone(&outcome.snapshot),
            self.engine.decode_context(),
        );
        let parent_state =
            SnapshotReader::new(branch.snapshot, self.engine.decode_context());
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
