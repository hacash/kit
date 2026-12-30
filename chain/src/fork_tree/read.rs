//! Capture an ancestry path and detect publication races before returning a result.

use std::sync::Arc;

use ::engine::state::{ParentBind, StateSnapshot};
use ::engine::ExecutionConfig;
use base::state::StateRead;
use base::types::{BlockHeader, BlockPkgView, BlockView};
use base::BlockRefOf;
use field::Hash;
use sys::{errc, Ret};

use super::{ancestry, disconnected, CapturedBranch, ForkRead, ForkTree, HeadPosition, History};
use crate::codes::{is_runtime_error, READ_HEAD_CHANGED, READ_ROOT_CHANGED};

impl<E: ExecutionConfig> ForkTree<E> {
    /// Pin the selected tip and validate the read after the callback returns.
    pub fn read_head<T>(&self, read: impl FnOnce(&ForkRead<'_, E>) -> Ret<T>) -> Ret<T> {
        self.read_at(None, read)
    }

    pub(crate) fn read_head_tip<T>(&self, read: impl FnOnce(ParentBind) -> Ret<T>) -> Ret<T> {
        let (bind, epoch, root_epoch) = {
            let inner = self.lock();
            inner.ensure_ready()?;
            (
                inner.head.bind(),
                inner.head_epoch,
                Arc::clone(&inner.root_epoch),
            )
        };
        let result = read(bind);
        let inner = self.lock();
        inner.ensure_ready()?;
        if inner.head_epoch != epoch {
            return Err(errc(
                READ_HEAD_CHANGED,
                "canonical head changed during read",
            ));
        }
        if !Arc::ptr_eq(&inner.root_epoch, &root_epoch) {
            return Err(errc(READ_ROOT_CHANGED, "stable root changed during read"));
        }
        result
    }

    /// Pin a specific branch. Changing head leaves a connected branch valid.
    pub fn read_branch<T>(
        &self,
        tip: &Hash,
        read: impl FnOnce(&ForkRead<'_, E>) -> Ret<T>,
    ) -> Ret<T> {
        self.read_at(Some(tip), read)
    }

    fn read_at<T>(
        &self,
        hash: Option<&Hash>,
        read: impl FnOnce(&ForkRead<'_, E>) -> Ret<T>,
    ) -> Ret<T> {
        let branch = self.capture(hash)?;
        let snapshot = branch.snapshot(&self.engine)?;
        let view = ForkRead {
            tree: self,
            branch,
            snapshot,
        };
        view.validate()?;
        view.finish_read(read(&view))
    }

    pub(crate) fn capture(&self, hash: Option<&Hash>) -> Ret<CapturedBranch<E>> {
        let inner = self.lock();
        inner.ensure_ready()?;
        let tip = match hash {
            None => Arc::clone(&inner.head),
            Some(hash) => inner.find(hash).ok_or_else(disconnected)?,
        };
        Ok(CapturedBranch {
            ancestry: ancestry(tip, &inner.root).ok_or_else(disconnected)?,
            durable: Arc::clone(&inner.durable),
            head_epoch: hash.is_none().then_some(inner.head_epoch),
            root_epoch: Arc::clone(&inner.root_epoch),
        })
    }
}

impl<E: ExecutionConfig> ForkRead<'_, E> {
    pub(crate) fn belongs_to(&self, tree: &ForkTree<E>) -> bool {
        std::ptr::eq(self.tree, tree)
    }

    pub fn tip(&self) -> ParentBind {
        self.branch.tip().bind()
    }

    /// Visit the selected branch, including uncommitted overlay writes and
    /// deletions. As with point reads, publish results only after read_head
    /// validates the captured branch.
    pub fn scan_state(&self, mut visit: impl FnMut(&[u8], &[u8]) -> sys::Rerr) -> sys::Rerr {
        let mut result = Ok(());
        self.tree
            .engine
            .storage()
            .scan_state(self.snapshot.as_ref(), &mut |key, value| {
                if result.is_ok() {
                    result = visit(key, value);
                }
            })?;
        result
    }

    pub fn stable_height(&self) -> u64 {
        self.branch.stable_height()
    }

    pub(crate) fn head_position(&self) -> HeadPosition {
        HeadPosition {
            parent: self.tip(),
            head_epoch: self
                .branch
                .head_epoch
                .expect("canonical read captures head epoch"),
        }
    }

    pub fn params(&self) -> &base::params::ParamTable {
        self.tree.engine.params()
    }

    /// Create a disposable draft against this exact branch for a VM query.
    pub fn sandbox(&self, author: Option<field::Address>, now: u64) -> Ret<::engine::Trial<'_, E>> {
        self.tree.engine.begin_trial(self.snapshot(), author, now)
    }

    pub(crate) fn snapshot(&self) -> Arc<dyn StateSnapshot> {
        Arc::clone(&self.snapshot)
    }

    pub(crate) fn header(&self) -> &BlockHeader {
        self.branch.tip().block.header()
    }

    pub(crate) fn history(&self) -> History<'_, E> {
        self.branch.history(&self.tree.engine, self.stable_height())
    }

    pub fn block_at_height(&self, height: u64) -> Ret<Option<Arc<dyn BlockPkgView>>> {
        Ok(self
            .typed_block_at_height(height)?
            .map(|block| block.as_view()))
    }

    /// Return the header and a shared view of the undecoded transaction bytes.
    pub fn block_intro_at_height(&self, height: u64) -> Ret<Option<(BlockHeader, sys::Bytes)>> {
        let Some(hash) = self.block_hash_at_height(height)? else {
            return Ok(None);
        };
        let raw = if height == 0 || height >= self.stable_height() {
            self.typed_block_at_height(height)?.map(|b| b.bytes())
        } else {
            self.tree.engine.storage().read_body_shared(&hash)?
        }
        .ok_or_else(|| {
            errc(
                ::engine::codes::STORAGE_CORRUPT,
                "missing indexed block body",
            )
        })?;
        let (header, used) = BlockHeader::read_intro(raw.as_ref())?;
        use ::engine::BlockHasher;
        if header.height != height || E::Hasher::HASH(height, &raw.as_ref()[..used]) != hash {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "block header identity mismatch",
            ));
        }
        self.finish_read(Ok(Some((header, raw.slice(used, raw.len() - used)))))
    }

    pub fn typed_block_at_height(&self, height: u64) -> Ret<Option<BlockRefOf<E>>> {
        self.validate()?;
        let result = self
            .branch
            .history(&self.tree.engine, self.stable_height())
            .typed_block_at_height(height);
        self.finish_read(result)
    }

    pub fn receipts_at_height(
        &self,
        height: u64,
    ) -> Ret<Option<Arc<::engine::receipts::BlockReceipts>>> {
        self.validate()?;
        let result = if height > self.tip().height {
            Ok(None)
        } else if height > self.stable_height() {
            let offset = (self.tip().height - height) as usize;
            let chunk = &self.branch.ancestry[offset];
            let receipts = chunk
                .step
                .as_ref()
                .and_then(|step| step.receipts())
                .cloned();
            if receipts
                .as_ref()
                .is_some_and(|record| record.block_hash != chunk.bind().block_hash)
            {
                Err(errc(
                    ::engine::codes::STORAGE_CORRUPT,
                    "fork receipt block hash mismatch",
                ))
            } else if receipts.is_none()
                && self
                    .tree
                    .engine
                    .storage()
                    .receipt_config()
                    .is_some_and(|config| config.active(height))
            {
                Err(errc(
                    ::engine::codes::STORAGE_CORRUPT,
                    "missing fork receipts",
                ))
            } else {
                Ok(receipts)
            }
        } else {
            self.tree
                .engine
                .stable_hash_at(self.branch.durable.as_ref(), height)
                .and_then(|hash| {
                    let hash = hash.ok_or_else(|| {
                        errc(
                            ::engine::codes::STORAGE_CORRUPT,
                            "missing stable receipt block index",
                        )
                    })?;
                    let receipts = self.tree.engine.storage().load_receipts(height, &hash)?;
                    if receipts
                        .as_ref()
                        .is_some_and(|record| record.block_hash != hash)
                    {
                        return Err(errc(
                            ::engine::codes::STORAGE_CORRUPT,
                            "stable receipt block hash mismatch",
                        ));
                    }
                    Ok(receipts)
                })
        };
        self.finish_read(result)
    }

    pub fn block_hash_at_height(&self, height: u64) -> Ret<Option<Hash>> {
        self.validate()?;
        let result = if height >= self.stable_height() {
            Ok(self
                .branch
                .in_memory_block(height)
                .map(|block| block.hash()))
        } else {
            self.tree
                .engine
                .stable_hash_at(self.branch.durable.as_ref(), height)
        };
        self.finish_read(result)
    }

    fn finish_read<T>(&self, result: Ret<T>) -> Ret<T> {
        if result.as_ref().is_err_and(is_runtime_error) {
            return result;
        }
        self.validate()?;
        result
    }

    fn validate(&self) -> sys::Rerr {
        let inner = self.tree.lock();
        inner.ensure_ready()?;
        let tip = self.branch.tip();
        if let Some(epoch) = self.branch.head_epoch {
            if inner.head_epoch != epoch || !Arc::ptr_eq(&inner.head, tip) {
                return Err(errc(
                    READ_HEAD_CHANGED,
                    "canonical head changed during read",
                ));
            }
        } else if !inner
            .find(&tip.bind().block_hash)
            .is_some_and(|current| Arc::ptr_eq(&current, tip))
        {
            return Err(disconnected());
        }
        if !Arc::ptr_eq(&inner.root_epoch, &self.branch.root_epoch) {
            return Err(errc(READ_ROOT_CHANGED, "stable root changed during read"));
        }
        Ok(())
    }
}

impl<E: ExecutionConfig> StateRead for ForkRead<'_, E> {
    fn decode_context(&self) -> chain_policy::DecodeContext<'_> {
        self.tree.engine.decode_context()
    }
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.validate()?;
        self.finish_read(self.snapshot.get(key))
    }
}
