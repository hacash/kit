//! Read blocks from captured ancestry before consulting the durable height index.

use std::sync::Arc;

use ::engine::state::StateSnapshot;
use ::engine::{Engine, ExecutionConfig};
use base::consensus::BlockHistory;
use base::types::{BlockPkgView, BlockView};
use base::BlockRefOf;
use sys::{errc, Ret};

use super::{CapturedBranch, Chunk, History};

impl<E: ExecutionConfig> CapturedBranch<E> {
    pub(crate) fn tip(&self) -> &Chunk<E> {
        &self.ancestry[0]
    }

    pub(crate) fn stable_height(&self) -> u64 {
        self.durable.bind().height
    }

    pub(crate) fn snapshot(&self, engine: &Engine<E>) -> Ret<Arc<dyn StateSnapshot>> {
        let steps: Vec<_> = self
            .ancestry
            .iter()
            .rev()
            .skip(1)
            .map(|chunk| {
                chunk
                    .step
                    .as_ref()
                    .expect("attached block has a version step")
                    .clone()
            })
            .collect();
        engine.snapshot_from_steps(Arc::clone(&self.durable), &steps)
    }

    pub(crate) fn history<'a>(
        &'a self,
        engine: &'a Engine<E>,
        validation_root: u64,
    ) -> History<'a, E> {
        History {
            engine,
            branch: self,
            validation_root,
        }
    }

    pub(super) fn in_memory_block(&self, height: u64) -> Option<&BlockRefOf<E>> {
        let offset = usize::try_from(self.tip().bind().height.checked_sub(height)?).ok()?;
        self.ancestry.get(offset).map(|chunk| &chunk.block)
    }
}

impl<E: ExecutionConfig> History<'_, E> {
    pub(super) fn typed_block_at_height(&self, height: u64) -> Ret<Option<BlockRefOf<E>>> {
        if height >= self.branch.stable_height() {
            return Ok(self.branch.in_memory_block(height).cloned());
        }
        match self
            .engine
            .stable_hash_at(self.branch.durable.as_ref(), height)?
        {
            Some(hash) => self
                .engine
                .read_block(&hash)?
                .filter(|block| block.header().height == height)
                .map(Some)
                .ok_or_else(|| {
                    errc(
                        ::engine::codes::STORAGE_CORRUPT,
                        format!("invalid stable block at height {height}"),
                    )
                }),
            None => Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                format!("missing stable index at height {height}"),
            )),
        }
    }
}

impl<E: ExecutionConfig> BlockHistory for History<'_, E> {
    fn stable_height(&self) -> Ret<u64> {
        Ok(self.validation_root)
    }

    fn block_at_height(&self, height: u64) -> Ret<Option<Arc<dyn BlockPkgView>>> {
        Ok(self
            .typed_block_at_height(height)?
            .map(|block| block.as_view()))
    }
}
