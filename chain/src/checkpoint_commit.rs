//! Commit jobs own a captured plan. The storage worker reports its result,
//! and the Chain writer publishes the checkpoint and stable position.

use std::collections::HashSet;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use ::engine::state::{ParentBind, SnapshotId, StateSnapshot};
use ::engine::{Engine, ExecutionConfig, RecoveryState, SharedStableBlock};
use base::consensus::ForkChoiceKey;
use field::Hash;
use sys::{errc, Ret};

use crate::fork_tree::{BlockChunk, CommitPlan};

pub(crate) struct PendingCommit<E: ExecutionConfig> {
    pub(crate) token: Arc<()>,
    pub(crate) root: Arc<BlockChunk<E>>,
    pub(crate) checkpoint: ParentBind,
    pub(crate) expected_stable: SnapshotId,
    pub(crate) recoverable: HashSet<Hash>,
}

/// A bounded, single-flight commit job produced by the Chain writer. It
/// can be moved to a storage thread. Always return the receipt to Chain.
pub struct ChainCommit<E: ExecutionConfig> {
    engine: Arc<Engine<E>>,
    plan: CommitPlan<E>,
    token: Arc<()>,
    recovery: RecoveryState,
    prewritten: Arc<HashSet<Hash>>,
}

/// Result of a commit job. The single Chain writer consumes it.
pub struct CommitReceipt {
    pub(crate) token: Arc<()>,
    pub(crate) result: Ret<Arc<dyn StateSnapshot>>,
}

impl<E: ExecutionConfig> ChainCommit<E> {
    pub(crate) fn prepare(
        engine: Arc<Engine<E>>,
        plan: CommitPlan<E>,
        prewritten: Arc<HashSet<Hash>>,
    ) -> Ret<Self> {
        let marker = RecoveryMarker {
            checkpoint: plan.head.bind(),
            checkpoint_snapshot: plan.head.snapshot_id(plan.durable.as_ref()),
            root_score: plan.root.score.clone(),
            validations: plan
                .retained
                .iter()
                .map(|chunk| (chunk.validation_time, chunk.validation_root))
                .collect(),
        };
        let recovery = RecoveryState {
            blocks: plan
                .retained
                .iter()
                .map(|chunk| chunk.bind().block_hash)
                .collect(),
            marker: marker.encode()?,
        };
        Ok(Self {
            engine,
            plan,
            token: Arc::new(()),
            recovery,
            prewritten,
        })
    }

    pub(crate) fn pending(&self) -> PendingCommit<E> {
        PendingCommit {
            token: Arc::clone(&self.token),
            root: Arc::clone(&self.plan.root),
            checkpoint: self.plan.head.bind(),
            expected_stable: self.plan.root.snapshot_id(self.plan.durable.as_ref()),
            recoverable: self.recovery.blocks.iter().copied().collect(),
        }
    }

    pub(crate) fn advances_stable(&self) -> bool {
        !self.plan.stable_path.is_empty()
    }

    pub fn write(self) -> CommitReceipt {
        self.commit(true)
    }

    // A download consists of many ordered segments. Its owner flushes at
    // the session boundary; the engine also flushes while it is in progress.
    pub(crate) fn write_buffered(self) -> CommitReceipt {
        self.commit(false)
    }

    fn commit(self, flush: bool) -> CommitReceipt {
        let result = catch_unwind(AssertUnwindSafe(|| {
            let snapshot = self.write_inner()?;
            if flush {
                self.engine.storage().flush()?;
            }
            Ok(snapshot)
        }))
        .unwrap_or_else(|_| {
            Err(errc(
                "chain_commit_panicked",
                "storage worker panicked during commit",
            ))
        });
        CommitReceipt {
            token: self.token,
            result,
        }
    }

    fn write_inner(&self) -> Ret<Arc<dyn StateSnapshot>> {
        let replay = self
            .plan
            .retained
            .iter()
            .filter(|chunk| !self.prewritten.contains(&chunk.block.hash()))
            .map(|chunk| &chunk.block);
        let blocks = self
            .plan
            .stable_path
            .iter()
            .map(|chunk| SharedStableBlock {
                step: chunk
                    .step
                    .as_ref()
                    .expect("stable path skips the existing root")
                    .clone(),
                body: (!self.prewritten.contains(&chunk.block.hash())).then(|| chunk.block.bytes()),
            })
            .collect();
        self.engine.commit_canonical_shared(
            self.plan.durable.as_ref(),
            blocks,
            &self.recovery,
            replay,
            &self.plan.canonical,
        )
    }
}

/// Chain-owned metadata. Engine keeps the ordered body references and this
/// marker together with its durable root when publishing a generation.
pub(crate) struct RecoveryMarker {
    pub(crate) checkpoint: ParentBind,
    pub(crate) checkpoint_snapshot: SnapshotId,
    pub(crate) root_score: ForkChoiceKey,
    pub(crate) validations: Vec<(u64, u64)>,
}

impl RecoveryMarker {
    fn encode(&self) -> Ret<Vec<u8>> {
        let score = self.root_score.as_bytes();
        let score_len = u32::try_from(score.len()).map_err(|_| invalid_marker())?;
        let mut bytes = vec![1];
        bytes.extend_from_slice(&self.checkpoint.height.to_be_bytes());
        bytes.extend_from_slice(&self.checkpoint.block_hash.0);
        bytes.extend_from_slice(self.checkpoint_snapshot.as_bytes());
        bytes.extend_from_slice(&score_len.to_be_bytes());
        bytes.extend_from_slice(score);
        for (time, root) in &self.validations {
            bytes.extend_from_slice(&time.to_be_bytes());
            bytes.extend_from_slice(&root.to_be_bytes());
        }
        Ok(bytes)
    }

    pub(crate) fn decode(mut bytes: &[u8], block_count: usize) -> Ret<Self> {
        if take::<1>(&mut bytes)? != [1] {
            return Err(invalid_marker());
        }
        let height = u64::from_be_bytes(take(&mut bytes)?);
        let block_hash = Hash::from(take::<32>(&mut bytes)?);
        let checkpoint_snapshot = SnapshotId::new(take(&mut bytes)?);
        let score_len = u32::from_be_bytes(take(&mut bytes)?) as usize;
        let (score, records) = bytes
            .split_at_checked(score_len)
            .ok_or_else(invalid_marker)?;
        let records = records.chunks_exact(16);
        if !records.remainder().is_empty() || records.len() != block_count {
            return Err(invalid_marker());
        }
        let validations = records
            .map(|mut row| {
                Ok((
                    u64::from_be_bytes(take(&mut row)?),
                    u64::from_be_bytes(take(&mut row)?),
                ))
            })
            .collect::<Ret<_>>()?;
        Ok(Self {
            checkpoint: ParentBind { height, block_hash },
            checkpoint_snapshot,
            root_score: ForkChoiceKey::new(score.to_vec()),
            validations,
        })
    }
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Ret<[u8; N]> {
    let (part, rest) = bytes.split_at_checked(N).ok_or_else(invalid_marker)?;
    *bytes = rest;
    part.try_into().map_err(|_| invalid_marker())
}

pub(crate) fn invalid_marker() -> sys::Error {
    errc("chain_invalid_recovery", "invalid Chain recovery metadata")
}
