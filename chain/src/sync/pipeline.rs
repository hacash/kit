//! Validate in parallel and attach one parent-ordered prefix.
//! Permits bound all outstanding frames, including reordered results.
//! One scheduler serializes writes while the chain writer handles receipts.

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use sys::{errc, Ret};

use super::scheduler::CommitScheduler;
use super::{pipeline_closed, HeldBlock, SyncOptions, SyncReport};
use crate::{
    BlockPreparer, Chain, ChainCommit, ChainConfig, ParentBind, PreparedBlock, SubmitOutcome,
};

impl<C: ChainConfig> Chain<C> {
    pub(super) fn sync_inputs<T: Send>(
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
                    if send_receipt.send(job.write_buffered()).is_err() {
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
}

pub(super) fn block_error(block: ParentBind, mut error: sys::Error) -> sys::Error {
    error.msg = format!(
        "block {} {:?}: {}",
        block.height, block.block_hash, error.msg
    );
    error
}
