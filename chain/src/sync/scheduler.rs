//! Serialize checkpoint writes and publish receipts while attachment continues.

use std::sync::mpsc::{Receiver, SyncSender, TryRecvError};

use ::engine::ExecutionConfig;
use sys::{Rerr, Ret};

use super::{pipeline_closed, SyncOptions};
use crate::{Chain, ChainCommit, ChainConfig, CommitReceipt, ParentBind, PreparedBlock};

pub(super) struct CommitScheduler<E: ExecutionConfig> {
    jobs: SyncSender<ChainCommit<E>>,
    receipts: Receiver<CommitReceipt>,
    options: SyncOptions,
    attachments: usize,
    coalesce: bool,
    /// Whether the pending commit also advances stable, blocking tree mutation.
    pub(super) pending: Option<bool>,
    pub(super) failed: bool,
}

impl<E: ExecutionConfig> CommitScheduler<E> {
    pub(super) fn new(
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

    pub(super) fn before_apply<C: ChainConfig<Engine = E>>(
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

    pub(super) fn end_coalescing<C: ChainConfig<Engine = E>>(
        &mut self,
        chain: &mut Chain<C>,
    ) -> Rerr {
        if self.coalesce {
            self.coalesce = false;
            self.finish(chain)?;
            self.flush(chain)?;
        }
        Ok(())
    }

    pub(super) fn poll<C: ChainConfig<Engine = E>>(&mut self, chain: &mut Chain<C>) -> Rerr {
        match self.receipts.try_recv() {
            Ok(receipt) => self.publish(chain, Ok(receipt)),
            Err(TryRecvError::Empty) => Ok(()),
            Err(TryRecvError::Disconnected) => self.publish(chain, Err(pipeline_closed())),
        }
    }

    pub(super) fn attached<C: ChainConfig<Engine = E>>(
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

    pub(super) fn finish<C: ChainConfig<Engine = E>>(&mut self, chain: &mut Chain<C>) -> Rerr {
        if self.pending.is_some() {
            let receipt = self.receipts.recv().map_err(|_| pipeline_closed());
            self.publish(chain, receipt)?;
        }
        Ok(())
    }

    pub(super) fn flush<C: ChainConfig<Engine = E>>(&mut self, chain: &mut Chain<C>) -> Rerr {
        if self.attachments > 0 {
            let stable = chain.stable_target()?;
            self.schedule(chain, stable)?;
            self.finish(chain)?;
        }
        Ok(())
    }
}
