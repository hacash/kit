//! Compute and publish a checkpoint without exposing partially advanced state.

use std::sync::Arc;

use ::engine::state::{ParentBind, StateSnapshot};
use ::engine::ExecutionConfig;
use field::Hash;
use sys::{errc, Ret};

use super::{ancestry, descendants, disconnected, Chunk, CommitPlan, ForkTree, Publication};

impl<E: ExecutionConfig> ForkTree<E> {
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
        let previous_durable = std::mem::replace(&mut inner.durable, durable);
        inner.checkpoint = checkpoint;
        inner.publication = Publication::Ready;
        let tip = inner.root.bind();
        drop(inner);
        drop(previous_durable);
        if previous.is_some() {
            self.stable_changes.publish(tip);
        }
        drop(previous);
    }

    pub(crate) fn restore_checkpoint(&self, checkpoint: ParentBind) {
        self.lock().checkpoint = checkpoint;
    }
}
