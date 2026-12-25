use super::*;
use chain::{ChainBlock, ChainReader, ForkRead, StableBlocks};
use engine::receipts::BlockReceipts;

enum Source<'a, C: ChainConfig> {
    Stable(&'a StableBlocks<'a, C>),
    Head(&'a ForkRead<'a, C::Engine>),
}

/// A stable scan holds the published prefix even if a new head arrives.
pub struct History<'a, C: ChainConfig> {
    source: Source<'a, C>,
    pub latest: u64,
    pub stable: u64,
    pub end: u64,
}

pub struct ScanRange {
    pub start: u64,
    pub offset: usize,
    pub stop: u64,
    pub end: u64,
}

impl<C: ChainConfig> History<'_, C> {
    // Bound sparse scans even when no rows match. A selected block outside
    // the confirmed prefix is distinct from an empty result.
    pub fn scan_range(&self, q: &Query, single: Option<u64>) -> Ret<Option<ScanRange>> {
        let (start, offset) = q.scan_cursor(single)?;
        if single.is_some_and(|h| h != start || h > self.latest) {
            return Err(errf!("invalid block height or cursor"));
        }
        if single.is_some() && q.flag("confirm")? && start > self.stable {
            return Ok(None);
        }
        let end = single.unwrap_or(q.parse("end_height")?.unwrap_or(self.end).min(self.end));
        Ok(Some(ScanRange {
            start,
            offset,
            stop: end.min(start.saturating_add(511)),
            end,
        }))
    }

    pub fn block(&self, h: u64) -> Ret<ChainBlock<C>> {
        match &self.source {
            Source::Stable(view) => view.block(h)?,
            Source::Head(view) => view.typed_block_at_height(h)?,
        }
        .ok_or_else(|| errf!("block {h} unavailable"))
    }
    pub fn receipts(&self, h: u64) -> Ret<Option<Arc<BlockReceipts>>> {
        match &self.source {
            Source::Stable(view) => view.receipts(h),
            Source::Head(view) => view.receipts_at_height(h),
        }
    }
}

pub fn read_history<C: ChainConfig, T>(
    r: &ChainReader<C>,
    stable: bool,
    read: impl FnOnce(&History<'_, C>, &dyn StateRead) -> Ret<T>,
) -> Ret<T> {
    if stable {
        let view = r.stable_blocks()?;
        let end = view.tip().height;
        let history = History {
            source: Source::Stable(&view),
            latest: r.head()?.height,
            stable: end,
            end,
        };
        view.with_state(|state| read(&history, state))
    } else {
        r.read_canonical(|head, state| {
            let latest = head.tip().height;
            read(
                &History {
                    source: Source::Head(head),
                    latest,
                    stable: head.stable_height(),
                    end: latest,
                },
                state,
            )
        })
    }
}
