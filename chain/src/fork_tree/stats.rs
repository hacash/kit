//! Cache canonical summaries and fee samples outside the writer lock.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use ::engine::ExecutionConfig;
use base::types::{BlockView, TxProtocol};
use base::BlockRefOf;
use field::{Address, Amount, Hash};
use sys::{errc, Ret};

use super::{disconnected, ForkTree};
use crate::codes::{READ_HEAD_CHANGED, READ_ROOT_CHANGED};

/// A summary of a canonical block, newest first when returned by Chain.
#[derive(Clone, Debug, Default)]
pub struct RecentBlock {
    pub height: u64,
    pub hash: Hash,
    pub prev: Hash,
    pub txs: u32,
    pub miner: Address,
    pub message: String,
    pub reward: Amount,
    pub timestamp: u64,
    pub arrive: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeeSample {
    pub tx_count: usize,
    pub middle_third_fee_purity: Option<u64>,
}

#[derive(Clone)]
struct BlockStats {
    recent: RecentBlock,
    fee: FeeSample,
}

#[derive(Default)]
pub(super) struct StatsCache {
    stable: u64,
    recent_start: u64,
    fee_start: u64,
    // A single contiguous range, newest first. A reorg can reuse the
    // common prefix without copying block messages or reward amounts.
    blocks: Vec<Arc<BlockStats>>,
}

impl StatsCache {
    fn at(&self, height: u64) -> Option<&Arc<BlockStats>> {
        let tip = self.blocks.first()?.recent.height;
        let offset = usize::try_from(tip.checked_sub(height)?).ok()?;
        self.blocks.get(offset)
    }
}

impl<E: ExecutionConfig> ForkTree<E> {
    /// Canonical summaries use a pinned tree generation and cache decoded samples.
    /// Historical I/O is outside the writer lock.
    fn runtime_stats(&self, restoring: bool) -> Ret<Arc<StatsCache>> {
        if !self.options.recent_blocks && !self.options.average_fee_purity {
            return Ok(self.stats.lock().expect("stats lock poisoned").clone());
        }
        let branch = self.capture(None)?;
        let tip = branch.tip().bind().height;
        let stable = branch.stable_height();
        let recent_start = stable
            .saturating_sub(self.recent_window.load(Ordering::Relaxed))
            .saturating_add(1)
            .max(1);
        let fee_start = tip.saturating_sub(7).max(1);
        let start = match (self.options.recent_blocks, self.options.average_fee_purity) {
            (true, true) => recent_start.min(fee_start),
            (true, false) => recent_start,
            (false, true) => fee_start,
            (false, false) => unreachable!(),
        };
        let old = self.stats.lock().expect("stats lock poisoned").clone();
        let history = branch.history(&self.engine, stable);
        let mut blocks = Vec::new();
        for height in (start..=tip).rev() {
            let cached = old.at(height).filter(|stats| {
                if let Some(block) = branch.in_memory_block(height) {
                    stats.recent.hash == block.hash()
                } else {
                    height <= old.stable
                        || (height < stable
                            && self
                                .engine
                                .stable_hash_at(branch.durable.as_ref(), height)
                                .is_ok_and(|hash| hash == Some(stats.recent.hash)))
                }
            });
            let mut stats = if let Some(stats) = cached {
                stats.clone()
            } else {
                let block = history
                    .typed_block_at_height(height)?
                    .ok_or_else(disconnected)?;
                let arrive = if restoring {
                    0
                } else {
                    branch
                        .ancestry
                        .get((tip - height) as usize)
                        .map_or(0, |chunk| chunk.validation_time)
                };
                Arc::new(self.block_stats(&block, arrive))
            };
            if restoring && stats.recent.arrive != 0 {
                Arc::make_mut(&mut stats).recent.arrive = 0;
            }
            blocks.push(stats);
        }
        let next = Arc::new(StatsCache {
            stable,
            recent_start,
            fee_start,
            blocks,
        });
        let inner = self.lock();
        inner.ensure_ready()?;
        if branch.head_epoch != Some(inner.head_epoch) {
            return Err(errc(
                READ_HEAD_CHANGED,
                "canonical head changed during read",
            ));
        }
        if !Arc::ptr_eq(&inner.root_epoch, &branch.root_epoch) {
            return Err(errc(READ_ROOT_CHANGED, "stable root changed during read"));
        }
        *self.stats.lock().expect("stats lock poisoned") = Arc::clone(&next);
        Ok(next)
    }

    fn block_stats(&self, block: &BlockRefOf<E>, arrive: u64) -> BlockStats {
        let txs = &block.block().txs;
        let prelude = txs.first().map(|tx| tx.tx());
        let header = block.header();
        let third = txs.len() / 3;
        let middle_third_fee_purity = if self.options.average_fee_purity && third > 0 {
            let total: u128 = txs[third..third * 2]
                .iter()
                .map(|tx| tx.fee_purity() as u128)
                .sum();
            Some((total / third as u128) as u64)
        } else {
            None
        };
        BlockStats {
            recent: RecentBlock {
                height: header.height,
                hash: block.hash(),
                prev: header.prev_hash,
                txs: header.tx_count,
                miner: prelude.and_then(|tx| tx.author()).unwrap_or_default(),
                message: prelude
                    .and_then(|tx| tx.block_message())
                    .map(|msg| sys::left_readable_string(msg.as_ref()))
                    .unwrap_or_default(),
                reward: prelude
                    .and_then(|tx| tx.block_reward())
                    .cloned()
                    .unwrap_or_default(),
                timestamp: header.timestamp.value(),
                arrive,
            },
            fee: FeeSample {
                tx_count: txs.len(),
                middle_third_fee_purity,
            },
        }
    }

    pub(crate) fn set_recent_window(&self, window: u64) {
        self.recent_window.store(window, Ordering::Relaxed);
    }

    pub(crate) fn refresh_stats(&self, restoring: bool) {
        // Statistics are optional. A history-read failure can be retried by readers.
        let _ = self.runtime_stats(restoring);
    }

    pub fn recent_blocks(&self) -> Ret<Vec<RecentBlock>> {
        let stats = self.runtime_stats(false)?;
        if !self.options.recent_blocks {
            return Ok(Vec::new());
        }
        Ok(stats
            .blocks
            .iter()
            .take_while(|block| block.recent.height >= stats.recent_start)
            .map(|block| block.recent.clone())
            .collect())
    }

    pub fn fee_samples(&self) -> Ret<Vec<FeeSample>> {
        if !self.options.average_fee_purity {
            return Ok(Vec::new());
        }
        let stats = self.runtime_stats(false)?;
        Ok(stats
            .blocks
            .iter()
            .take_while(|block| block.recent.height >= stats.fee_start)
            .map(|block| block.fee)
            .collect())
    }
}
