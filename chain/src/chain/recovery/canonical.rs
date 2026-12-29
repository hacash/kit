//! Rebuild the canonical branch and check that its tail matches the height index.

use super::{
    canonical_hash, check_stopping, optional_side, recovery_error, replay_prefix, unix_now, Chain,
    ChainConfig, ConnectMode, RecoveryPhase, RecoveryProgress,
};
use crate::checkpoint_commit::{invalid_marker, RecoveryMarker};
use crate::validation::AdmissionBlock;
use ::engine::storage::BootStore;
use ::engine::RecoveryState;
use base::consensus::BlockHistory;
use base::types::BlockView;
use std::collections::HashSet;
use std::sync::Arc;
use sys::{errc, Rerr};

impl<C: ChainConfig> Chain<C> {
    pub(in crate::chain) fn boot_canonical(
        &mut self,
        tip: u64,
        confirmed: u64,
        stopping: &(impl Fn() -> bool + Sync),
        rewind: Option<&dyn BootStore>,
        notify: &impl Fn(RecoveryProgress),
    ) -> Rerr {
        let engine = Arc::clone(&self.engine);
        let storage = engine.storage();
        let durable = engine.durable_snapshot();
        let root = durable.bind();
        let genesis = engine.identity().1;
        if root.height > tip
            || canonical_hash(storage.as_ref(), genesis, root.height)? != root.block_hash
        {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "state root is outside the stored canonical history",
            ));
        }
        let tip_hash = canonical_hash(storage.as_ref(), genesis, tip)?;
        let recovery = engine.recovery_at(durable.as_ref())?;
        let marker = if recovery.marker.is_empty() && recovery.blocks.is_empty() {
            None
        } else {
            let marker = RecoveryMarker::decode(&recovery.marker, recovery.blocks.len())
                .map_err(recovery_error)?;
            if marker.checkpoint.height < root.height
                || (marker.checkpoint.height == root.height
                    && marker.checkpoint.block_hash != root.block_hash)
                || marker
                    .validations
                    .iter()
                    .any(|(_, validation_root)| *validation_root > root.height)
                || recovery.blocks.iter().collect::<HashSet<_>>().len() != recovery.blocks.len()
            {
                return Err(recovery_error(invalid_marker()));
            }
            Some(marker)
        };
        let current = marker.as_ref().map_or(tip == root.height, |marker| {
            marker.checkpoint.height == tip && marker.checkpoint.block_hash == tip_hash
        });
        let phase = if root.height == 0 && !current {
            RecoveryPhase::Rebuild
        } else {
            RecoveryPhase::Replay
        };
        let report = |height| {
            notify(RecoveryProgress {
                phase,
                start: root.height,
                height,
                target: tip,
            })
        };
        if root.height < tip {
            report(root.height);
        }
        if current && rewind.is_none() {
            self.restore(true, stopping, &report)
                .map_err(recovery_error)?;
            self.verify_canonical_tail(tip, stopping)?;
            self.report_limit(tip);
            return Ok(());
        }

        // The block index was published before the state checkpoint, or this
        // state version is new. Resume from the last durable state boundary.
        if marker.is_some() {
            engine.record_recoverable(durable.as_ref(), &RecoveryState::default())?;
        }
        // Release the startup generation before replay starts committing batches.
        drop(durable);
        let stable_target = root.height.max(confirmed);
        replay_prefix(&engine, stable_target, stopping, &report)?;
        self.restore(false, stopping, &|_| {})
            .map_err(recovery_error)?;
        let tree = self.live()?.clone();
        let stable = tree.positions().stable.height;
        let now = unix_now();
        for height in stable + 1..=tip {
            check_stopping(stopping)?;
            let hash = canonical_hash(storage.as_ref(), genesis, height)?;
            let block = engine
                .read_block(&hash)?
                .filter(|block| block.header().height == height)
                .ok_or_else(|| {
                    errc(
                        ::engine::codes::STORAGE_CORRUPT,
                        format!("missing canonical block at height {height}"),
                    )
                })?;
            // Previously accepted canonical bodies are historical inputs. The
            // tail gets full execution preparation, without live admission.
            self.connect(
                &tree,
                AdmissionBlock::unbound(block),
                now,
                ConnectMode::Recover {
                    root: stable,
                    replay: true,
                },
            )?;
            report(height);
        }
        if let Some(marker) = marker.filter(|_| rewind.is_none()) {
            // Restore surviving branches from the old checkpoint. Branches
            // below the newly stable path no longer belong to the tree.
            for (hash, (time, validation_root)) in recovery.blocks.iter().zip(marker.validations) {
                check_stopping(stopping)?;
                if tree.find(hash).is_some() || validation_root > stable {
                    continue;
                }
                let Some(block) = optional_side(engine.read_block(hash))?.flatten() else {
                    continue;
                };
                if self.check_height(block.header().height).is_err() {
                    continue;
                }
                if block.header().height > stable && tree.find(&block.header().prev_hash).is_some()
                {
                    optional_side(self.connect(
                        &tree,
                        AdmissionBlock::unbound(block),
                        time,
                        ConnectMode::Recover {
                            root: validation_root,
                            replay: false,
                        },
                    ))?;
                }
            }
        }
        self.select_head(&tip_hash)?;
        self.verify_canonical_tail(tip, stopping)?;
        check_stopping(stopping)?;
        if let Some(store) = rewind {
            store.discard_side_hints()?;
        }
        self.save_checkpoint()?;
        if stable == tip {
            self.report_limit(tip);
        }
        Ok(())
    }

    pub(super) fn verify_canonical_tail(&self, tip: u64, stopping: &impl Fn() -> bool) -> Rerr {
        let tree = self.live()?;
        let positions = tree.positions();
        if positions.head.height != tip {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "recovered head disagrees with canonical cursor",
            ));
        }
        let branch = tree.capture(None)?;
        let history = branch.history(&self.engine, positions.stable.height);
        for height in positions.stable.height + 1..=tip {
            check_stopping(stopping)?;
            let expected = canonical_hash(
                self.engine.storage().as_ref(),
                self.engine.identity().1,
                height,
            )?;
            if history.block_at_height(height)?.map(|block| block.hash()) != Some(expected) {
                return Err(errc(
                    ::engine::codes::STORAGE_CORRUPT,
                    format!("recovered branch disagrees with canonical index at height {height}"),
                ));
            }
        }
        Ok(())
    }
}
