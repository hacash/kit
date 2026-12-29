//! Publish stable blocks together with their recovery record and canonical index.

use super::{RecoveryState, SharedStableBlock, StableBlock};
use crate::config::ExecutionConfig;
use crate::stable_index::height_key;
use crate::state::{ParentBind, StateSnapshot};
use crate::{codes, Engine};
use base::BlockRefOf;
use field::Hash;
use std::collections::BTreeSet;
use std::sync::Arc;
use sys::{errc, Ret};

impl<K: ExecutionConfig> Engine<K> {
    /// Replace the checkpoint's replay record. All listed bodies must have
    /// been saved already. Returns the new durable generation of the same
    /// state version. The caller supplies replay order and membership.
    /// On `COMMIT_UNCERTAIN`, reopen the store before another write.
    pub fn record_recoverable(
        &self,
        base: &dyn StateSnapshot,
        recovery: &RecoveryState,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_with_recovery_shared_bodies(base, Vec::new(), recovery, std::iter::empty())
    }

    /// Publish a consecutive range of executed blocks from the current
    /// durable checkpoint, along with stable height indices and the new
    /// replay record. Bodies are written before the generation that
    /// references them, so a rejected or failed commit can leave unindexed
    /// bodies behind. On `COMMIT_UNCERTAIN`, reopen storage and reconcile
    /// the checkpoint and replay record before attempting another write.
    pub fn commit_stable(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<StableBlock>,
        recovery: &RecoveryState,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_stable_shared(
            base,
            blocks.into_iter().map(SharedStableBlock::from).collect(),
            recovery,
        )
    }

    /// Publish stable blocks while retaining the original body buffers.
    pub fn commit_stable_shared(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<SharedStableBlock>,
        recovery: &RecoveryState,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        if blocks.is_empty() {
            return Err(errc(codes::COMMIT_REJECTED, "empty stable block range"));
        }
        self.commit_with_recovery_shared_bodies(base, blocks, recovery, std::iter::empty())
    }

    /// Publish stable steps and the recovery record together, with one batch
    /// of their new bodies. The Chain supplies already validated replay
    /// inputs, including those whose stable parent did not advance.
    pub fn commit_with_recovery_bodies<'a>(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<StableBlock>,
        recovery: &RecoveryState,
        replay: impl IntoIterator<Item = &'a BlockRefOf<K>>,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_with_recovery_shared_bodies(
            base,
            blocks.into_iter().map(SharedStableBlock::from).collect(),
            recovery,
            replay,
        )
    }

    /// Publish stable steps and the recovery record using shared wire buffers.
    pub fn commit_with_recovery_shared_bodies<'a>(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<SharedStableBlock>,
        recovery: &RecoveryState,
        replay: impl IntoIterator<Item = &'a BlockRefOf<K>>,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_recovery(base, blocks, recovery, replay, None)
    }

    pub fn commit_canonical_shared<'a>(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<SharedStableBlock>,
        recovery: &RecoveryState,
        replay: impl IntoIterator<Item = &'a BlockRefOf<K>>,
        canonical: &[(u64, Hash)],
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_recovery(base, blocks, recovery, replay, Some(canonical))
    }

    fn commit_recovery<'a>(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<SharedStableBlock>,
        recovery: &RecoveryState,
        replay: impl IntoIterator<Item = &'a BlockRefOf<K>>,
        canonical: Option<&[(u64, Hash)]>,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        let mut bind = base.bind();
        let mut parent = base.id();
        let mut steps = Vec::with_capacity(blocks.len());
        let mut bodies = Vec::new();
        let indexed = self.storage().canonical_tip()?.is_some();
        let mut index = Vec::new();
        let mut stable = BTreeSet::new();
        for SharedStableBlock { step, body } in blocks {
            let hash = step.block_hash();
            if step.parent() != parent || !stable.insert(hash) {
                return Err(errc(
                    codes::COMMIT_STEP_MALFORMED,
                    "stable blocks must have consecutive versions and distinct hashes",
                ));
            }
            let decoded = match &body {
                Some(bytes) => self.decode_checked(&hash, bytes.clone()).map_err(|err| {
                    errc(
                        codes::COMMIT_REJECTED,
                        format!("supplied block body: {err}"),
                    )
                })?,
                None => self.read_block(&hash)?.ok_or_else(|| {
                    errc(
                        codes::COMMIT_REJECTED,
                        "missing prewritten stable block body",
                    )
                })?,
            };
            let header = &decoded.block().header;
            if bind.height.checked_add(1) != Some(header.height)
                || bind.block_hash != header.prev_hash
            {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    "stable block body does not extend the preceding block",
                ));
            }
            bind = ParentBind {
                height: header.height,
                block_hash: hash,
            };
            if let Some(bytes) = body {
                bodies.push((bind.height, hash, bytes));
            }
            if !indexed {
                index.push((height_key(bind.height), hash.as_bytes().to_vec()));
            }
            parent = step.child();
            steps.push(step);
        }
        let mut supplied = BTreeSet::new();
        for block in replay {
            let (height, hash, bytes) = Self::checked_prewrite(block)?;
            if !supplied.insert(hash) {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    "duplicate supplied recovery block",
                ));
            }
            bodies.push((height, hash, bytes));
        }
        let mut batch = self.recovery_batch(bind, recovery, &stable, &supplied)?;
        if let Some(path) = canonical {
            let mut height = base.bind().height;
            let mut hashes = BTreeSet::new();
            let recoverable: BTreeSet<_> = recovery.blocks.iter().copied().collect();
            for (position, &(next, hash)) in path.iter().enumerate() {
                if height.checked_add(1) != Some(next)
                    || !hashes.insert(hash)
                    || (position < steps.len() && steps[position].block_hash() != hash)
                    || (position >= steps.len() && !recoverable.contains(&hash))
                {
                    return Err(errc(codes::COMMIT_REJECTED, "invalid canonical block path"));
                }
                height = next;
            }
            if path.len() < steps.len() {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    "canonical path omits stable blocks",
                ));
            }
        }
        batch.steps = steps;
        batch.bodies = bodies;
        batch.meta_puts.extend(index);
        match canonical {
            Some(path) => self.storage().commit_canonical_shared(base, batch, path),
            None => self.storage().commit_batch_shared(base, batch),
        }
    }
}
