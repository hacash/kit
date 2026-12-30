//! Read only the immutable prefix pinned by the durable snapshot.

use std::sync::Arc;

use ::engine::overlay::SnapshotReader;
use ::engine::state::{ParentBind, StateSnapshot};
use base::state::StateRead;
use base::types::BlockView;
use field::Hash;
use sys::{errc, Ret};

use super::{ChainBlock, ChainConfig, ChainReader};

/// An immutable published prefix. Later head changes do not invalidate it.
pub struct StableBlocks<'a, C: ChainConfig> {
    reader: &'a ChainReader<C>,
    tip: ParentBind,
    durable: Arc<dyn StateSnapshot>,
}

impl<C: ChainConfig> StableBlocks<'_, C> {
    pub fn tip(&self) -> ParentBind {
        self.tip
    }

    /// The same pinned generation used by this stable block reader.
    pub fn snapshot(&self) -> &dyn StateSnapshot {
        self.durable.as_ref()
    }

    pub fn hash(&self, height: u64) -> Ret<Option<Hash>> {
        if height > self.tip.height {
            return Ok(None);
        }
        let engine = &self.reader.codec.engine;
        let hash = engine
            .stable_hash_at(self.durable.as_ref(), height)?
            .ok_or_else(|| {
                errc(
                    ::engine::codes::STORAGE_CORRUPT,
                    format!("missing stable index at height {height}"),
                )
            })?;
        if (height == 0 && hash != engine.identity().1)
            || (height == self.tip.height && hash != self.tip.block_hash)
        {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "stable index identity mismatch",
            ));
        }
        Ok(Some(hash))
    }

    pub fn block(&self, height: u64) -> Ret<Option<ChainBlock<C>>> {
        let Some(hash) = self.hash(height)? else {
            return Ok(None);
        };
        let block = self.reader.codec.engine.read_block(&hash)?.ok_or_else(|| {
            errc(
                ::engine::codes::STORAGE_CORRUPT,
                format!("missing stable block at height {height}"),
            )
        })?;
        if block.header().height != height || block.hash() != hash {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                format!("invalid stable block at height {height}"),
            ));
        }
        Ok(Some(block))
    }

    /// Historical rewrites invalidate derived caches even when chain hashes agree.
    pub fn receipt_revision(&self) -> Ret<([u8; 16], u64)> {
        self.reader.codec.engine.storage().receipt_revision()
    }

    /// Stream one namespace from the pinned stable state without collecting rows.
    pub fn visit_prefix(
        &self,
        prefix: &[u8],
        mut visit: impl FnMut(&[u8], &[u8]) -> sys::Rerr,
    ) -> sys::Rerr {
        self.reader
            .codec
            .engine
            .storage()
            .visit_stable_prefix(self.snapshot(), prefix, &mut visit)
    }

    /// A rolling window can expire while a consumer waits for another publication.
    pub fn receipt_keep_blocks(&self) -> u64 {
        self.reader.receipt_config().map_or(0, |c| c.keep_blocks)
    }

    /// Configured inclusive retention boundary for derived receipt projections.
    /// Individual receipts can still be absent inside this window.
    pub fn receipt_pruned_through(&self) -> u64 {
        match self.receipt_keep_blocks() {
            0 => 0,
            keep => self.tip.height.saturating_sub(keep),
        }
    }

    /// Reject a newly expired height against an older published anchor.
    /// Explicit pruning and gaps in collection are independent of this window.
    pub fn check_receipt_window(&self, height: u64) -> sys::Rerr {
        let keep = self.receipt_keep_blocks();
        if keep != 0 && height > self.receipt_pruned_through() {
            let stored = self.reader.codec.engine.storage().checkpoint().height();
            if height <= stored.saturating_sub(keep) {
                return Err(errc(
                    crate::codes::READ_ROOT_CHANGED,
                    "receipt retention advanced past the stable view",
                ));
            }
        }
        Ok(())
    }

    pub fn receipts(&self, height: u64) -> Ret<Option<Arc<::engine::receipts::BlockReceipts>>> {
        let Some(hash) = self.hash(height)? else {
            return Ok(None);
        };
        let record = self
            .reader
            .codec
            .engine
            .storage()
            .load_receipts(height, &hash)?;
        if record.as_ref().is_some_and(|r| r.block_hash != hash) {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "stable receipt block hash mismatch",
            ));
        }
        Ok(record)
    }

    /// Read the state at the captured stable tip without holding the tree lock.
    pub fn with_state<T>(&self, read: impl FnOnce(&dyn StateRead) -> Ret<T>) -> Ret<T> {
        read(&SnapshotReader::new(
            Arc::clone(&self.durable),
            self.reader.codec.engine.decode_context(),
        ))
    }
}

impl<C: ChainConfig> ChainReader<C> {
    /// Subscribe to changes of the published stable tip.
    pub fn stable_changes(&self) -> Ret<crate::indexer::StableChanges> {
        Ok(self.live()?.stable_changes())
    }

    /// Capture the published stable boundary without retaining the tree lock.
    pub fn stable_blocks(&self) -> Ret<StableBlocks<'_, C>> {
        let (tip, durable) = self.live()?.stable_snapshot();
        if durable.bind() != tip {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "published stable tip is not durable",
            ));
        }
        Ok(StableBlocks {
            reader: self,
            tip,
            durable,
        })
    }
}
