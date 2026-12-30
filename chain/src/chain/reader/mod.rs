//! Pin a published view for a query. A head read may be retried on a concurrent
//! publication. A stable prefix stays valid across later changes of head.
//! Trials stay private to the callback and never write to the fork tree.

mod head;
mod stable;
mod trial;

pub use stable::StableBlocks;
pub use trial::{HeadTrial, PendingTrial};

use std::sync::Arc;

use ::engine::overlay::SnapshotReader;
use ::engine::state::ParentBind;
use base::state::StateRead;
use base::types::Transaction;
use field::Hash;
use sys::{codes, errc, Bytes, Ret};

use super::codec::check_codec_origin;
use super::{
    Chain, ChainApi, ChainBlock, ChainCodec, ChainConfig, ChainTx, NetworkBlock, NetworkTx,
    TxPrecheck,
};
use crate::fork_tree::{ForkTree, HeadPosition};

pub struct ChainReader<C: ChainConfig> {
    height_max: Option<u64>,
    codec: ChainCodec<C>,
    tree: Option<Arc<ForkTree<C::Engine>>>,
}

impl<C: ChainConfig> Clone for ChainReader<C> {
    fn clone(&self) -> Self {
        Self {
            height_max: self.height_max,
            codec: self.codec.clone(),
            tree: self.tree.clone(),
        }
    }
}

impl<C: ChainConfig> Chain<C> {
    /// Share read-only services without sharing ownership of the chain writer.
    pub fn api(&self) -> Arc<dyn ChainApi>
    where
        C: 'static,
    {
        Arc::new(self.reader())
    }

    /// Share typed reads without holding the live writer lock.
    pub fn reader(&self) -> ChainReader<C> {
        ChainReader {
            height_max: self.height_max(),
            codec: self.codec(),
            tree: self.tree.clone(),
        }
    }
}

impl<C: ChainConfig> ChainReader<C> {
    /// Clones share the same live tree. Chain ID or height alone is insufficient.
    pub fn same_tree(&self, other: &Self) -> bool {
        matches!((&self.tree, &other.tree), (Some(a), Some(b)) if Arc::ptr_eq(a,b))
    }

    pub fn owns_view(&self, head: &crate::ForkRead<'_, C::Engine>) -> bool {
        self.tree.as_ref().is_some_and(|tree| head.belongs_to(tree))
    }

    pub fn open_history_cache(&self) -> Ret<Option<Box<dyn sys::kv::StateDB>>> {
        self.codec.engine.storage().open_history_cache()
    }

    pub fn receipt_revision(&self) -> Ret<([u8; 16], u64)> {
        self.codec.engine.storage().receipt_revision()
    }

    pub fn precheck_at(&self, tx: &ChainTx<C>, height: u64) -> Ret<TxPrecheck> {
        if matches!(tx.tx(), Transaction::Prelude(_)) {
            return Err(errc(
                codes::INVALID_FORMAT,
                "block prelude cannot enter the pool",
            ));
        }
        self.codec.engine.precheck_tx(tx, height)?;
        Ok(TxPrecheck {
            id: tx.id(),
            hash: tx.hash(),
        })
    }

    pub fn head(&self) -> Ret<ParentBind> {
        Ok(self.live()?.positions().head)
    }

    pub fn stable(&self) -> Ret<ParentBind> {
        Ok(self.live()?.positions().stable)
    }

    /// Read a canonical block from one captured view. `None` selects its tip.
    pub fn block(&self, height: Option<u64>) -> Ret<Option<ChainBlock<C>>> {
        self.live()?.read_head(|head| {
            head.typed_block_at_height(height.unwrap_or_else(|| head.tip().height))
        })
    }

    /// Resolve a stored block by identity, including retained side branches.
    pub fn block_by_hash(&self, hash: &Hash) -> Ret<Option<ChainBlock<C>>> {
        let tree = self.live()?;
        tree.ensure_ready()?;
        if let Some(chunk) = tree.find(hash) {
            return Ok(Some(chunk.block.clone()));
        }
        self.codec.engine.read_block(hash)
    }

    /// Bind a retained block to this reader's codec, including side branches.
    pub fn network_block_by_hash(&self, hash: &Hash) -> Ret<Option<NetworkBlock<C>>> {
        Ok(self
            .block_by_hash(hash)?
            .map(|block| self.codec.bind_block(block)))
    }

    /// Inspect state, blocks and receipts against the same selected branch.
    pub fn read_canonical<T>(
        &self,
        read: impl FnOnce(&crate::ForkRead<'_, C::Engine>, &dyn StateRead) -> Ret<T>,
    ) -> Ret<T> {
        self.live()?.read_head(|head| {
            read(
                head,
                &SnapshotReader::new(head.snapshot(), self.codec.engine.decode_context()),
            )
        })
    }

    /// Chain-owned resources pinned to the same engine as this reader.
    pub fn shared(&self) -> &<C::Engine as ::engine::ExecutionConfig>::Shared {
        self.codec.engine.shared()
    }

    pub fn receipt_config(&self) -> Option<::engine::receipts::ReceiptConfig> {
        self.codec.engine.storage().receipt_config()
    }

    pub fn receipts(&self, height: u64) -> Ret<Option<Arc<::engine::receipts::BlockReceipts>>> {
        self.live()?
            .read_head(|head| head.receipts_at_height(height))
    }

    pub fn recent_blocks(&self) -> Ret<Vec<crate::RecentBlock>> {
        self.live()?.recent_blocks()
    }

    pub fn fee_samples(&self) -> Ret<Vec<crate::FeeSample>> {
        self.live()?.fee_samples()
    }

    pub fn head_position(&self) -> Ret<HeadPosition> {
        self.live()?.head_position()
    }

    /// Read the canonical position only when its checkpoint has published.
    pub fn checkpointed_head_position(&self) -> Ret<HeadPosition> {
        self.live()?.checkpointed_head_position()
    }

    pub fn codec(&self) -> ChainCodec<C> {
        self.codec.clone()
    }

    fn live(&self) -> Ret<&ForkTree<C::Engine>> {
        self.tree
            .as_deref()
            .ok_or_else(|| errc("chain_offline", "operation requires a live chain"))
    }

    pub fn block_hashes(&self, end: u64, count: usize) -> Ret<Vec<Hash>> {
        self.live()?.read_head(|head| {
            let mut hashes = Vec::new();
            for height in (0..=end).rev().take(count) {
                let Some(hash) = head.block_hash_at_height(height)? else {
                    break;
                };
                hashes.push(hash);
            }
            Ok(hashes)
        })
    }

    pub fn network_blocks(
        &self,
        start: u64,
        max_blocks: usize,
        mut max_bytes: usize,
    ) -> Ret<(ParentBind, Vec<NetworkBlock<C>>)> {
        self.live()?.read_head(|head| {
            let tip = head.tip();
            let mut blocks = Vec::new();
            for height in (start..=tip.height).take(max_blocks) {
                let Some(block) = head.typed_block_at_height(height)? else {
                    break;
                };
                let Some(remaining) = max_bytes.checked_sub(block.bytes().len()) else {
                    break;
                };
                max_bytes = remaining;
                blocks.push(self.codec.bind_block(block));
            }
            Ok((tip, blocks))
        })
    }
}

impl<C: ChainConfig> ChainApi for ChainReader<C> {
    fn height_max(&self) -> Option<u64> {
        self.height_max
    }

    fn identity(&self) -> (u32, Hash) {
        self.codec.identity()
    }

    fn precheck_transaction(&self, raw: Bytes) -> Ret<TxPrecheck> {
        self.precheck_network_tx(&self.codec.decode_tx(raw)?)
    }
}
