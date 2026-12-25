//! Bounded precheck, ordered attachment and asynchronous checkpoint writes.

mod fast;
pub use fast::{FastBody, FastSyncReport, fast_sync, fast_sync_with_progress};

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use ::engine::ExecutionConfig;
use sys::{Bytes, Rerr, Ret, errc};

use crate::{
    AdmissionDeferral, BlockPreparer, Chain, ChainCommit, ChainConfig, CommitReceipt, NetworkBlock,
    ParentBind, PreparedBlock, SubmitOutcome,
};

/// Complete wire frames in attachment order. A source that waits for I/O
/// should observe `stop` so a failed or deferred block ends the run.
pub trait BlockSource: Send {
    fn next_block(&mut self, stop: &AtomicBool) -> Ret<Option<Bytes>>;
}

impl<F> BlockSource for F
where
    F: FnMut(&AtomicBool) -> Ret<Option<Bytes>> + Send,
{
    fn next_block(&mut self, stop: &AtomicBool) -> Ret<Option<Bytes>> {
        self(stop)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SyncOptions {
    pub precheck_workers: usize,
    /// Total frames reserved across the source, workers and reorder buffer.
    pub max_in_flight: usize,
    /// Maximum attachments between commit requests. One write may be in flight.
    pub checkpoint_every: usize,
}

impl Default for SyncOptions {
    fn default() -> Self {
        Self {
            precheck_workers: thread::available_parallelism().map_or(1, |n| n.get().min(8)),
            max_in_flight: 16,
            checkpoint_every: 64,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldBlock {
    pub block: ParentBind,
    pub deferral: AdmissionDeferral,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncReport {
    pub connected: u64,
    pub already_known: u64,
    pub head: ParentBind,
    pub checkpoint: ParentBind,
    pub stable: ParentBind,
    /// The source stopped before attaching this block or any later input.
    pub held: Option<HeldBlock>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryReport {
    pub id: u64,
    pub accepted_candidate: Option<usize>,
    pub connected: u64,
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
        self.sync_inputs(
            |stop| Ok(source.next_block(stop)?.map(|raw| (raw, None))),
            |preparer, raw| preparer.prepare_block(raw),
            options,
            now,
            false,
            None,
        )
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

    fn sync_inputs<T: Send>(
        &mut self,
        mut next_input: impl FnMut(&AtomicBool) -> Ret<Option<(T, Option<ParentBind>)>> + Send,
        prepare_input: impl Fn(&BlockPreparer<C>, T) -> Ret<PreparedBlock<C>> + Sync,
        options: SyncOptions,
        mut now: impl FnMut() -> u64,
        network_batch: bool,
        fast: Option<&crate::HistoricalSync>,
    ) -> Ret<SyncReport> {
        if options.precheck_workers == 0
            || options.max_in_flight == 0
            || options.checkpoint_every == 0
        {
            return Err(errc(
                "chain_sync_options",
                "worker count, precheck capacity and checkpoint interval must be positive",
            ));
        }
        let head = self.head()?;
        if self.height_max().is_some_and(|max| head.height >= max) {
            return Ok(SyncReport {
                connected: 0,
                already_known: 0,
                head,
                checkpoint: self.checkpoint()?,
                stable: self.stable()?,
                held: None,
            });
        }
        let coalesce = network_batch && head == self.checkpoint()?;
        let preparer = self.block_preparer();
        let stop = AtomicBool::new(false);

        thread::scope(|scope| {
            let (permits, available) = mpsc::sync_channel(options.max_in_flight);
            for _ in 0..options.max_in_flight {
                permits.send(()).expect("sync feeder has a receiver");
            }
            let (jobs, work) = mpsc::sync_channel(options.max_in_flight);
            let work = Arc::new(Mutex::new(work));
            let (send_result, results) = mpsc::channel();
            let source_errors = send_result.clone();
            let source_stop = &stop;
            scope.spawn(move || {
                let mut sequence = 0;
                while available.recv().is_ok() && !source_stop.load(Ordering::Acquire) {
                    match next_input(source_stop) {
                        Ok(Some((input, bind))) => {
                            if jobs.send((sequence, input, bind)).is_err() {
                                break;
                            }
                        }
                        Ok(None) => break,
                        Err(error) => {
                            let _ = source_errors.send((sequence, Err(error)));
                            break;
                        }
                    }
                    sequence += 1;
                }
            });

            for _ in 0..options.precheck_workers.min(options.max_in_flight) {
                let prepare = preparer.clone();
                let send_result = send_result.clone();
                let stop = &stop;
                let work = Arc::clone(&work);
                let prepare_input = &prepare_input;
                scope.spawn(move || {
                    while !stop.load(Ordering::Acquire) {
                        let job = work.lock().expect("sync work queue lock").recv();
                        let Ok((sequence, input, bind)) = job else {
                            break;
                        };
                        let result =
                            catch_unwind(AssertUnwindSafe(|| prepare_input(&prepare, input)))
                                .unwrap_or_else(|_| {
                                    Err(errc(
                                        "chain_sync_precheck_panic",
                                        "block precheck panicked",
                                    ))
                                })
                                .map_err(|error| match bind {
                                    Some(block) => block_error(block, error),
                                    None => error,
                                });
                        if send_result.send((sequence, result)).is_err() {
                            break;
                        }
                    }
                });
            }
            drop(work);
            drop(send_result);

            let (write_job, write_jobs) = mpsc::sync_channel::<ChainCommit<C::Engine>>(1);
            let (send_receipt, receipts) = mpsc::channel();
            scope.spawn(move || {
                while let Ok(job) = write_jobs.recv() {
                    if send_receipt.send(job.write()).is_err() {
                        break;
                    }
                }
            });

            let mut commits = CommitScheduler::new(write_job, receipts, options, coalesce);
            let mut connected = 0;
            let mut already_known = 0;
            let mut order = BTreeMap::new();
            let mut next = 0;
            let apply = (|| -> Ret<Option<HeldBlock>> {
                loop {
                    let (sequence, result) = if commits.pending.is_some() {
                        // A source can pause with a commit in flight. Publish
                        // ready receipts even when another frame never arrives.
                        match results.recv_timeout(Duration::from_millis(10)) {
                            Ok(result) => result,
                            Err(RecvTimeoutError::Timeout) => {
                                commits.poll(self)?;
                                continue;
                            }
                            Err(RecvTimeoutError::Disconnected) => break,
                        }
                    } else {
                        let Ok(result) = results.recv() else { break };
                        result
                    };
                    order.insert(sequence, result);
                    while let Some(result) = order.remove(&next) {
                        let prepared = result?;
                        let block = prepared.bind();
                        let logical_root = commits.before_apply(self, &prepared)?;
                        let outcome = self
                            .submit_prepared_at_root(prepared, now(), logical_root, fast)
                            .map_err(|error| {
                                if network_batch {
                                    block_error(block, error)
                                } else {
                                    error
                                }
                            })?;
                        match outcome {
                            SubmitOutcome::Connected(_) => {
                                let head = self.select_best().map_err(|error| {
                                    if network_batch {
                                        block_error(block, error)
                                    } else {
                                        error
                                    }
                                })?;
                                connected += 1;
                                commits.attached(self, head == block)?;
                                if self.height_max() == Some(head.height) {
                                    // Flush this prefix normally and stop the source and precheck workers.
                                    return Ok(None);
                                }
                            }
                            SubmitOutcome::AlreadyKnown(_) => {
                                already_known += 1;
                                commits.end_coalescing(self)?;
                            }
                            SubmitOutcome::Deferred(deferral) => {
                                return Ok(Some(HeldBlock { block, deferral }));
                            }
                        }
                        next += 1;
                        let _ = permits.send(());
                    }
                }
                if !order.is_empty() {
                    return Err(pipeline_closed());
                }
                Ok(None)
            })();

            stop.store(true, Ordering::Release);
            drop(permits);
            drop(results);
            commits.finish(self)?;
            if !commits.failed
                && !apply
                    .as_ref()
                    .is_err_and(|error| crate::codes::is_runtime_error(error))
            {
                commits.flush(self)?;
            }
            let held = apply?;
            Ok(SyncReport {
                connected,
                already_known,
                head: self.head()?,
                checkpoint: self.checkpoint()?,
                stable: self.stable()?,
                held,
            })
        })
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

fn block_error(block: ParentBind, mut error: sys::Error) -> sys::Error {
    error.msg = format!(
        "block {} {:?}: {}",
        block.height, block.block_hash, error.msg
    );
    error
}

fn pipeline_closed() -> sys::Error {
    errc(
        "chain_sync_stopped",
        "a synchronization stage stopped unexpectedly",
    )
}

struct CommitScheduler<E: ExecutionConfig> {
    jobs: SyncSender<ChainCommit<E>>,
    receipts: Receiver<CommitReceipt>,
    options: SyncOptions,
    attachments: usize,
    coalesce: bool,
    /// Whether the pending commit also advances stable, blocking tree mutation.
    pending: Option<bool>,
    failed: bool,
}

impl<E: ExecutionConfig> CommitScheduler<E> {
    fn new(
        jobs: SyncSender<ChainCommit<E>>,
        receipts: Receiver<CommitReceipt>,
        options: SyncOptions,
        coalesce: bool,
    ) -> Self {
        Self {
            jobs,
            receipts,
            options,
            attachments: 0,
            coalesce,
            pending: None,
            failed: false,
        }
    }

    fn before_apply<C: ChainConfig<Engine = E>>(
        &mut self,
        chain: &mut Chain<C>,
        prepared: &PreparedBlock<C>,
    ) -> Ret<Option<u64>> {
        if matches!(self.pending, Some(true)) {
            self.finish(chain)?;
        } else if self.pending.is_some() {
            self.poll(chain)?;
        }
        if self.coalesce {
            let head = chain.head()?;
            if prepared.parent_hash() != head.block_hash
                || head.height.checked_add(1) != Some(prepared.bind().height)
            {
                self.end_coalescing(chain)?;
            }
        }
        if self.coalesce && self.attachments > 0 {
            Ok(chain.stable_target()?.map(|stable| stable.height))
        } else {
            Ok(None)
        }
    }

    fn end_coalescing<C: ChainConfig<Engine = E>>(&mut self, chain: &mut Chain<C>) -> Rerr {
        if self.coalesce {
            self.coalesce = false;
            self.finish(chain)?;
            self.flush(chain)?;
        }
        Ok(())
    }

    fn poll<C: ChainConfig<Engine = E>>(&mut self, chain: &mut Chain<C>) -> Rerr {
        match self.receipts.try_recv() {
            Ok(receipt) => self.publish(chain, Ok(receipt)),
            Err(TryRecvError::Empty) => Ok(()),
            Err(TryRecvError::Disconnected) => self.publish(chain, Err(pipeline_closed())),
        }
    }

    fn attached<C: ChainConfig<Engine = E>>(
        &mut self,
        chain: &mut Chain<C>,
        selected: bool,
    ) -> Rerr {
        self.attachments += 1;
        if !selected {
            self.end_coalescing(chain)?;
        }
        if self.attachments >= self.options.checkpoint_every || !self.coalesce {
            let stable = chain.stable_target()?;
            if stable.is_some() || self.attachments >= self.options.checkpoint_every {
                self.finish(chain)?;
                self.schedule(chain, stable)?;
            }
        }
        Ok(())
    }

    fn schedule<C: ChainConfig<Engine = E>>(
        &mut self,
        chain: &mut Chain<C>,
        stable: Option<ParentBind>,
    ) -> Rerr {
        let job = chain.prepare_commit(stable.as_ref().map(|bind| &bind.block_hash))?;
        self.pending = Some(stable.is_some());
        self.attachments = 0;
        if self.jobs.send(job).is_err() {
            self.pending = None;
            self.failed = true;
            chain.fail_pending_commit();
            return Err(pipeline_closed());
        }
        Ok(())
    }

    fn publish<C: ChainConfig<Engine = E>>(
        &mut self,
        chain: &mut Chain<C>,
        receipt: Ret<CommitReceipt>,
    ) -> Rerr {
        self.pending = None;
        let result = match receipt {
            Ok(receipt) => chain.publish_commit(receipt),
            Err(error) => {
                chain.fail_pending_commit();
                Err(error)
            }
        };
        self.failed = result.is_err();
        result
    }

    fn finish<C: ChainConfig<Engine = E>>(&mut self, chain: &mut Chain<C>) -> Rerr {
        if self.pending.is_some() {
            let receipt = self.receipts.recv().map_err(|_| pipeline_closed());
            self.publish(chain, receipt)?;
        }
        Ok(())
    }

    fn flush<C: ChainConfig<Engine = E>>(&mut self, chain: &mut Chain<C>) -> Rerr {
        if self.attachments > 0 {
            let stable = chain.stable_target()?;
            self.schedule(chain, stable)?;
            self.finish(chain)?;
        }
        Ok(())
    }
}
