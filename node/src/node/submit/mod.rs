//! Serialize writes and notify the pool, subscribers and transport after admission.

use std::sync::Arc;

use chain::sync::{BlockSource, RetryReport, SyncOptions, SyncReport};
use chain::{ChainCodec, ChainConfig, ChainReader, NetworkBlock, ParentBind, SubmitOutcome};
use sys::{Bytes, Rerr, Ret};

use super::{is_runtime_error, DeferredAnnouncement, LocalChain, Node, NodeConfig};
use crate::network::{BlockAnnouncements, ExtensionObject};
use crate::production::Announcement;

mod production;

impl<N, C, X> Node<N>
where
    N: NodeConfig<Chain = LocalChain<C, X>>,
    C: ChainConfig + 'static,
    X: ExtensionObject,
{
    pub fn codec(&self) -> ChainCodec<C> {
        self.chain.codec()
    }

    pub fn reader(&self) -> &ChainReader<C> {
        self.chain.reader()
    }

    fn finish_write<T>(&self, result: Ret<T>, now: u64, live: bool) -> Ret<T> {
        if let Err(error) = &result {
            self.report_runtime_error(error);
            if is_runtime_error(error) {
                return result;
            }
        }
        self.head_updated(now, live);
        result
    }

    /// Submit a chain-verified settlement anchor through the serialized writer.
    /// This cannot choose a different head or override fixed-depth confirmation.
    pub fn confirm_external(&self, anchor: ParentBind) -> Rerr {
        let _hold = self.chain.hold_write()?;
        let result = self
            .chain
            .writer()
            .and_then(|mut chain| chain.confirm_external(anchor));
        if let Err(error) = &result {
            self.report_runtime_error(error);
        }
        result
    }

    /// Manually discard stable receipts below the requested height.
    pub fn prune_receipts(&self, before: u64) -> Rerr {
        let _hold = self.chain.hold_write()?;
        let result = self
            .chain
            .writer()
            .and_then(|mut chain| chain.prune_receipts(before));
        if let Err(error) = &result {
            self.report_runtime_error(error);
        }
        result
    }

    /// Manually discard local receipt events at one stable height.
    pub fn delete_events(&self, height: u64, selector: base::receipt::Selector) -> Ret<usize> {
        let _hold = self.chain.hold_write()?;
        let result = self
            .chain
            .writer()
            .and_then(|mut chain| chain.delete_events(height, selector));
        if let Err(error) = &result {
            self.report_runtime_error(error);
        }
        result
    }

    pub fn submit_block(&self, raw: Bytes, now: u64) -> Ret<SubmitOutcome> {
        let _hold = self.chain.hold_write()?;
        let result = self
            .chain
            .writer()
            .and_then(|mut chain| chain.submit_and_checkpoint(raw, now));
        self.finish_write(result, now, true)
    }

    // Register under the chain writer so a ready batch cannot be retried first.
    fn defer_announcement(
        &self,
        batch: u64,
        block: NetworkBlock<C>,
        network: Option<&BlockAnnouncements<LocalChain<C, X>>>,
    ) {
        let Some(network) = network else { return };
        let bind = block.bind();
        let mut pending = self
            .deferred_announcements
            .lock()
            .expect("deferred announcements");
        if pending.iter().any(|item| item.block == bind) {
            return;
        }
        let network = network.clone();
        let instance = Arc::clone(&self.instance);
        pending.push(DeferredAnnouncement {
            batch,
            block: bind,
            send: Box::new(move || {
                network.enqueue(&instance, block);
            }),
        });
    }

    /// Admit an externally submitted block without requiring local mining eligibility.
    pub fn submit_and_announce(
        &self,
        block: NetworkBlock<C>,
        now: u64,
        network: Option<&BlockAnnouncements<LocalChain<C, X>>>,
    ) -> Ret<(SubmitOutcome, Announcement)> {
        let _hold = self.chain.hold_write()?;
        let height = block.bind().height;
        let result = self.chain.writer().and_then(|mut chain| {
            let outcome = chain.submit_network_block(&block, now)?;
            let relay = match &outcome {
                SubmitOutcome::Deferred(d) => {
                    self.defer_announcement(d.id, block, network);
                    None
                }
                SubmitOutcome::AlreadyKnown(_) => None,
                SubmitOutcome::Connected(_) => Some(block),
            };
            Ok((outcome, relay))
        });
        let (outcome, relay) = self
            .finish_write(result, now, true)
            .inspect_err(|error| self.report_block_error(height, error))?;
        let announcement = network
            .zip(relay)
            .map_or(Announcement::NoNetwork, |(network, block)| {
                network.enqueue(&self.instance, block)
            });
        Ok((outcome, announcement))
    }

    /// Stream blocks to Chain in source order.
    pub fn sync_blocks(
        &self,
        source: impl BlockSource,
        options: SyncOptions,
        mut now: impl FnMut() -> u64,
    ) -> Ret<SyncReport> {
        let _hold = self.chain.hold_write()?;
        let mut last = None;
        let result = self.chain.writer().and_then(|mut chain| {
            chain.sync_blocks(source, options, || {
                let time = now();
                last = Some(time);
                time
            })
        });
        self.finish_write(result, last.unwrap_or_else(crate::unix_now), false)
    }

    /// Poll one ready deferred batch. The caller supplies the local clock and
    /// can schedule another call using the held block's retry time.
    pub fn retry_deferred_blocks(&self, now: u64) -> Ret<Option<RetryReport>> {
        let _hold = self.chain.hold_write()?;
        // Match the published head while still serialized with production.
        // A failed retry leaves the batch and its pending announcements intact.
        let mut announcement = None;
        let result = self.chain.writer().and_then(|mut chain| {
            let report = chain.retry_deferred_blocks(now)?;
            let mut pending = self
                .deferred_announcements
                .lock()
                .expect("deferred announcements");
            if pending.is_empty() {
                return Ok(report);
            }
            if let Some(batch) = &report {
                if batch.connected > 0 {
                    let head = chain.checkpointed_head_position()?.parent;
                    if let Some(index) = pending
                        .iter()
                        .position(|item| item.batch == batch.id && item.block == head)
                    {
                        announcement = Some(pending.swap_remove(index));
                    }
                }
                pending.retain(|item| item.batch != batch.id);
            }
            // Admission may have discarded entire groups outside the live window.
            let stable = chain.stable()?.height;
            pending.retain(|item| item.block.height > stable);
            Ok(report)
        });
        if let Some(item) = announcement {
            (item.send)();
        }
        let result = match result {
            Ok(None) => Ok(None),
            result => self.finish_write(result, now, true),
        };
        if result
            .as_ref()
            .is_ok_and(|report| report.as_ref().is_some_and(|r| r.connected > 0))
        {
            let progress = self
                .network_progress
                .lock()
                .expect("network registration")
                .clone();
            let wake = progress.and_then(|progress| {
                progress
                    .lock()
                    .expect("network progress")
                    .check_orphans
                    .clone()
            });
            if let Some(wake) = wake {
                wake();
            }
        }
        result
    }
}
