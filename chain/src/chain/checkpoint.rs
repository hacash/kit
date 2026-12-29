//! Turn a chosen head into a write, publish the receipt and maintain stable data.

use std::sync::Arc;

use ::engine::state::ParentBind;
use field::Hash;
use sys::{errc, Rerr, Ret};

use super::{Chain, ChainConfig};
use crate::checkpoint_commit::{ChainCommit, CommitReceipt};

impl<C: ChainConfig> Chain<C> {
    /// Persist the latest completed checkpoint, without selecting another head.
    pub fn flush(&self) -> Rerr {
        self.engine.storage().flush()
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

    /// Discard local receipt events at one stable height.
    pub fn delete_events(
        &mut self,
        height: u64,
        selector: ::engine::receipts::Selector,
    ) -> Ret<usize> {
        if self.pending.is_some() {
            return Err(errc(
                "chain_commit_in_flight",
                "publish the pending commit before deleting receipt events",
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
                    "receipt event deletion requires a nonzero stable height",
                ));
            }
            let hash = stable.hash(height)?.ok_or_else(|| {
                errc(
                    ::engine::codes::STORAGE_CORRUPT,
                    format!("missing stable index at height {height}"),
                )
            })?;
            self.engine.storage().delete_events(height, &hash, selector)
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
}
