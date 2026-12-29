//! Bounded precheck, ordered attachment and asynchronous checkpoint writes.

mod fast;
use std::sync::atomic::AtomicBool;

pub(crate) use fast::fast_sync_segment;
pub use fast::{fast_sync, fast_sync_with_progress, FastBody, FastSyncReport};
use sys::{errc, Bytes, Rerr, Ret};

use crate::{Chain, ChainConfig, NetworkBlock, ParentBind, PreparedBlock, SubmitOutcome};

mod pipeline;
use pipeline::block_error;
mod scheduler;
mod source;

pub use source::{BlockSource, HeldBlock, RetryReport, SyncOptions, SyncReport};

impl<F> BlockSource for F
where
    F: FnMut(&AtomicBool) -> Ret<Option<Bytes>> + Send,
{
    fn next_block(&mut self, stop: &AtomicBool) -> Ret<Option<Bytes>> {
        self(stop)
    }
}

impl<C: ChainConfig> Chain<C> {
    /// Apply strict live frames. The caller holds the single writer for the
    /// duration. If input validation fails, checkpoint the earlier valid prefix.
    pub fn sync_blocks(
        &mut self,
        mut source: impl BlockSource,
        options: SyncOptions,
        now: impl FnMut() -> u64,
    ) -> Ret<SyncReport> {
        let result = self.sync_inputs(
            |stop| Ok(source.next_block(stop)?.map(|raw| (raw, None))),
            |preparer, raw| preparer.prepare_block(raw),
            options,
            now,
            false,
            None,
        );
        self.flush()?;
        result
    }

    /// Apply a bounded batch of already decoded network blocks in parent order.
    /// A continuous extension of the selected tip can publish one checkpoint
    /// for many blocks while retaining the logical confirmation window.
    pub fn sync_network_blocks(
        &mut self,
        blocks: &[NetworkBlock<C>],
        options: SyncOptions,
        now: impl FnMut() -> u64,
    ) -> Ret<SyncReport> {
        self.sync_network_blocks_with_mode(blocks, options, now, false)
    }

    /// Apply a requested network range. Fast execution is restricted to a
    /// contiguous extension of the current head; competing branches use strict validation.
    pub fn sync_network_blocks_with_mode(
        &mut self,
        blocks: &[NetworkBlock<C>],
        options: SyncOptions,
        now: impl FnMut() -> u64,
        fast: bool,
    ) -> Ret<SyncReport> {
        let head = self.head()?;
        let trusted = if fast
            && blocks.first().is_some_and(|block| {
                block.parent_hash() == head.block_hash
                    && head.height.checked_add(1) == Some(block.bind().height)
            }) {
            let (chain_id, genesis) = self.codec().identity();
            let coverage = engine::cap::TrustedLinearSource::covering(
                chain_id,
                genesis,
                blocks[0].bind().height,
                blocks
                    .iter()
                    .map(|block| block.bind().block_hash)
                    .collect::<Vec<_>>()
                    .into(),
            )?;
            Some(self.authorize_historical_sync(engine::cap::TrustCred::LinearSource(coverage))?)
        } else {
            None
        };
        let mut blocks = blocks.iter();
        let mut previous: Option<ParentBind> = None;
        self.sync_inputs(
            |_| {
                let Some(block) = blocks.next() else {
                    return Ok(None);
                };
                let bind = block.bind();
                if previous.is_some_and(|parent| {
                    parent.height.checked_add(1) != Some(bind.height)
                        || parent.block_hash != block.parent_hash()
                }) {
                    return Err(block_error(
                        bind,
                        errc(
                            "chain_sync_order",
                            "network batch does not extend its preceding block",
                        ),
                    ));
                }
                previous = Some(bind);
                Ok(Some((block, Some(bind))))
            },
            |preparer, block| {
                if trusted.is_some() {
                    preparer.prepare_fast_network_block(block)
                } else {
                    preparer.prepare_network_block(block)
                }
            },
            options,
            now,
            true,
            trusted.as_ref(),
        )
    }

    /// Write the current recoverable prefix, optionally confirming a stable
    /// prefix according to a distance policy.
    pub fn checkpoint_head(&mut self) -> Rerr {
        let stable = self.stable_target()?;
        let receipt = self
            .prepare_commit(stable.as_ref().map(|bind| &bind.block_hash))?
            .write();
        self.publish_commit(receipt)
    }

    /// Attach one live frame, apply fork choice, and checkpoint its result.
    pub fn submit_and_checkpoint(&mut self, raw: Bytes, now: u64) -> Ret<SubmitOutcome> {
        let prepared = self.block_preparer().prepare_block(raw)?;
        self.submit_prepared_and_checkpoint(prepared, now)
    }

    pub fn submit_prepared_and_checkpoint(
        &mut self,
        prepared: PreparedBlock<C>,
        now: u64,
    ) -> Ret<SubmitOutcome> {
        let outcome = self.submit_prepared(prepared, now)?;
        if matches!(outcome, SubmitOutcome::Connected(_)) {
            self.select_best()?;
            self.checkpoint_head()?;
        }
        Ok(outcome)
    }

    /// Retry one ready batch through strict submission, from highest- to
    /// lowest-priority branch. Attachment keeps valid prefixes of attempted
    /// branches, and receipt publication precedes release of the retry batch.
    pub fn retry_deferred_blocks(&mut self, now: u64) -> Ret<Option<RetryReport>> {
        let min = self.stable()?.height.saturating_add(1);
        let max = self.head()?.height.saturating_add(1);
        let Some(batch) = self.take_deferred_batch(min, max, now)? else {
            return Ok(None);
        };

        let mut report = RetryReport {
            id: batch.id,
            accepted_candidate: None,
            connected: 0,
        };
        let result = (|| -> Rerr {
            'candidates: for (index, candidate) in batch.candidates.into_iter().enumerate() {
                if candidate.is_empty() {
                    continue;
                }
                for block in candidate {
                    let submitted = self
                        .prepare_admission_block(block)
                        .and_then(|prepared| self.submit_prepared(prepared, now));
                    match submitted {
                        Ok(SubmitOutcome::Connected(_)) => {
                            self.select_best()?;
                            self.checkpoint_head()?;
                            report.connected += 1;
                        }
                        Ok(SubmitOutcome::AlreadyKnown(_)) => {}
                        Err(error)
                            if crate::codes::is_runtime_error(&error)
                                || error.is(crate::codes::READ_PUBLISHING) =>
                        {
                            return Err(error);
                        }
                        Ok(SubmitOutcome::Deferred(_)) | Err(_) => continue 'candidates,
                    }
                }
                report.accepted_candidate = Some(index);
                break;
            }
            Ok(())
        })();
        self.finish_deferred_batch(batch.id, result.is_err());
        result.map(|()| Some(report))
    }

    fn stable_target(&self) -> Ret<Option<ParentBind>> {
        match self.confirmation_window() {
            Some(window) => self.window_stable(window),
            None => Ok(None),
        }
    }
}

fn pipeline_closed() -> sys::Error {
    errc(
        "chain_sync_stopped",
        "a synchronization stage stopped unexpectedly",
    )
}
