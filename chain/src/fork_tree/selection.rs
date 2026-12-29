//! Attach a candidate, choose a tip and prune side branches to the configured capacity.

use super::{ancestry, descendants, disconnected, BlockChunk, Chunk, ForkCandidate, ForkTree};
use ::engine::state::{ParentBind, VersionStep};
use ::engine::ExecutionConfig;
use base::consensus::ForkChoiceKey;
use base::types::BlockView;
use base::BlockRefOf;
use field::Hash;
use std::collections::HashSet;
use std::sync::{Arc, Mutex, Weak};
use sys::Ret;

impl<E: ExecutionConfig> ForkTree<E> {
    pub(crate) fn attach(
        &self,
        parent: &Chunk<E>,
        block: BlockRefOf<E>,
        score: ForkChoiceKey,
        step: VersionStep,
        validation_time: u64,
        validation_root: u64,
    ) -> Ret<ParentBind> {
        let mut inner = self.lock();
        inner.ensure_ready()?;
        let order = inner.next_order;
        inner.next_order += 1;
        let chunk = Arc::new(BlockChunk {
            block,
            score,
            step: Some(step),
            validation_time,
            validation_root,
            order,
            parent: Arc::downgrade(parent),
            children: Mutex::new(Vec::new()),
        });
        let bind = chunk.bind();
        inner.index.insert(bind.block_hash, Arc::downgrade(&chunk));
        parent
            .children
            .lock()
            .expect("child lock poisoned")
            .push(chunk);
        Ok(bind)
    }

    pub(crate) fn select_head(&self, hash: &Hash) -> Ret<ParentBind> {
        let mut inner = self.lock();
        inner.ensure_ready()?;
        let head = inner.find(hash).ok_or_else(disconnected)?;
        Ok(inner.set_head(head))
    }

    pub(crate) fn select_best(&self) -> Ret<ParentBind> {
        let mut inner = self.lock();
        inner.ensure_ready()?;
        let mut best = Arc::clone(&inner.head);
        for candidate in inner.index.values().filter_map(Weak::upgrade) {
            if candidate.score > best.score
                || (candidate.score == best.score
                    && !Arc::ptr_eq(&best, &inner.head)
                    && candidate.order < best.order)
            {
                best = candidate;
            }
        }
        Ok(inner.set_head(best))
    }

    pub(crate) fn candidates(&self) -> Vec<ForkCandidate> {
        self.lock()
            .ordered()
            .iter()
            .map(|chunk| ForkCandidate {
                block: chunk.bind(),
                parent_hash: chunk.block.header().prev_hash,
                score: chunk.score.clone(),
            })
            .collect()
    }

    /// Count side chunks, dropping whole side subtrees by increasing score and hash.
    pub(crate) fn enforce_side_capacity(&self) {
        let mut inner = self.lock();
        let canonical_count = (inner.head.bind().height - inner.root.bind().height + 1) as usize;
        let mut side_count = inner.index.len() - canonical_count;
        if side_count <= self.options.side_tree_capacity {
            return;
        }
        let chain = ancestry(Arc::clone(&inner.head), &inner.root).expect("connected head");
        let canonical: HashSet<_> = chain.iter().map(|chunk| chunk.bind().block_hash).collect();
        let mut roots = Vec::new();
        for chunk in &chain {
            roots.extend(
                chunk
                    .children
                    .lock()
                    .expect("child lock poisoned")
                    .iter()
                    .filter(|child| !canonical.contains(&child.bind().block_hash))
                    .cloned(),
            );
        }
        roots.sort_unstable_by(|a, b| {
            (&a.score, a.bind().block_hash).cmp(&(&b.score, b.bind().block_hash))
        });
        for root in roots {
            if side_count <= self.options.side_tree_capacity {
                break;
            }
            let parent = root.parent.upgrade().expect("side root has parent");
            parent
                .children
                .lock()
                .expect("child lock poisoned")
                .retain(|child| !Arc::ptr_eq(child, &root));
            inner.index.remove(&root.bind().block_hash);
            side_count -= 1;
            for chunk in descendants(&root) {
                inner.index.remove(&chunk.bind().block_hash);
                side_count -= 1;
            }
        }
    }
}
