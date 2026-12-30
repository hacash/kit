//! Scan the published stable chain prefix.
//!
//! Implement [`Indexer`] for one index. Call [`catch_up`] for a single scan or
//! [`IndexService::prepare`] followed by [`PreparedIndex::start`] for continuous updates.

use sys::{Rerr, Ret};

use crate::{ChainConfig, ChainReader, ParentBind, StableBlocks};

mod service;
mod subscription;

pub use service::{IndexService, PreparedIndex};
pub use subscription::{StableChanges, StableSubscription, StableWait};

pub trait Indexer<C: ChainConfig> {
    /// Optional bounded wait before acquiring a stable view. Returns the
    /// desired pending height count and maximum wait from this notification.
    fn coalesce(&self, _pending: u64) -> Option<(u64, std::time::Duration)> {
        None
    }

    /// Deferred publications must also finish on a quiet chain or graceful drain.
    fn flush_after(&self) -> Option<std::time::Duration> {
        None
    }

    fn flush(&mut self, _blocks: &StableBlocks<'_, C>, _stopping: &dyn Fn() -> bool) -> Rerr {
        Ok(())
    }

    fn scan(&mut self, blocks: &StableBlocks<'_, C>, stopping: &dyn Fn() -> bool) -> Rerr;
}

/// Scan one captured stable prefix, returning its tip on success or `None` on cancellation.
pub fn catch_up<C: ChainConfig>(
    reader: &ChainReader<C>,
    indexer: &mut dyn Indexer<C>,
    stopping: &dyn Fn() -> bool,
) -> Ret<Option<ParentBind>> {
    if stopping() {
        return Ok(None);
    }
    let blocks = reader.stable_blocks()?;
    indexer.scan(&blocks, stopping)?;
    Ok((!stopping()).then(|| blocks.tip()))
}

pub type BoxIndexer<C> = Box<dyn Indexer<C> + Send + 'static>;
