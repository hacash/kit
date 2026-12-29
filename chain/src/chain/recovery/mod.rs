//! Reattach recoverable blocks, verify the canonical tail and salvage optional sides.

mod canonical;

use std::collections::HashSet;
use std::sync::Arc;

use ::engine::storage::BootStore;
use base::types::BlockView;
use sys::{codes, errc, Rerr, Ret};

use super::boot::{self, canonical_hash, check_stopping, replay_prefix};
use super::submit::ConnectMode;
use super::{Chain, ChainConfig, RecoveryPhase, RecoveryProgress};
use crate::checkpoint_commit::{invalid_marker, RecoveryMarker};
use crate::fork_tree::ForkTree;
use crate::validation::AdmissionBlock;

impl<C: ChainConfig> Chain<C> {
    pub(super) fn restore(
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
}

impl<C: ChainConfig> Chain<C> {
    pub(super) fn restore_legacy_sides(
        &self,
        store: &dyn BootStore,
        stopping: &impl Fn() -> bool,
    ) -> Ret<bool> {
        let tree = self.live()?;
        let stable = tree.positions().stable.height;
        let hints = match store.side_hashes() {
            Ok(hints) => hints,
            Err(error) => {
                sys::notice!("[Chain] cannot read legacy side hints: {error}");
                return Ok(false);
            }
        };
        let mut candidates = Vec::new();
        let mut seen = HashSet::new();
        for hash in hints {
            check_stopping(stopping)?;
            if tree.find(&hash).is_some() || !seen.insert(hash) {
                continue;
            }
            if let Some(block) = optional_side(self.engine.read_block(&hash))?.flatten() {
                if block.header().height > stable
                    && self.check_height(block.header().height).is_ok()
                {
                    candidates.push(block);
                }
            }
        }
        candidates.sort_unstable_by_key(|block| (block.header().height, block.hash()));
        let mut restored = false;
        let now = unix_now();
        for block in candidates {
            check_stopping(stopping)?;
            if tree.find(&block.header().prev_hash).is_some()
                && optional_side(self.connect(
                    tree,
                    AdmissionBlock::unbound(block),
                    now,
                    ConnectMode::Recover {
                        root: stable,
                        replay: false,
                    },
                ))?
                .is_some()
            {
                restored = true;
            }
        }
        tree.enforce_side_capacity();
        Ok(restored)
    }
}

fn optional_side<T>(result: Ret<T>) -> Ret<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error)
            if error.is_fatal()
                || error.is(codes::STORAGE_READ_FAILED)
                || error.is(codes::STATE_DECODE_FAILED)
                || error.is(::engine::codes::STATE_CORRUPT) =>
        {
            Err(error)
        }
        Err(error) => {
            sys::notice!("[Chain] skipping side recovery entry: {error}");
            Ok(None)
        }
    }
}

pub(super) fn recovery_error(error: sys::Error) -> sys::Error {
    if error.is("chain_invalid_recovery") {
        errc(::engine::codes::STATE_CORRUPT, error.msg)
    } else {
        error
    }
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
