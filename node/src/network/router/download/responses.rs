//! Match replies to requests and pass only contiguous spans to the apply worker.

use super::Received;
use super::{
    apply, now, sync_log, valid_blocks, ApplyResult, NetworkChain, NodeConfig, Router, SourceId,
    Span, Sync, DEFERRED_POLL,
};
use crate::network::{Answer, BlockObject};
use std::sync::Arc;
use std::time::{Duration, Instant};
use sys::ToHex;

impl<N: NodeConfig> Router<'_, N>
where
    N::Chain: NetworkChain,
{
    pub(in crate::network::router) fn receive_range(
        &mut self,
        source: SourceId,
        requested_start: u64,
        inbound: Received<N::Chain>,
    ) {
        let Some(Sync::Download(dl)) = self.sync.as_mut() else {
            return;
        };
        if dl.source != source || dl.abandoned {
            return;
        }
        let Some((span, _)) = dl.inflight.remove(&requested_start) else {
            return;
        };
        let Answer::Range {
            start,
            max_blocks,
            max_bytes,
            remote_tip,
            blocks,
        } = inbound.response.answer.as_ref()
        else {
            self.protocol_violation(source);
            return;
        };
        let end = valid_blocks(
            *start,
            *remote_tip,
            blocks,
            (span.end - span.start + 1) as usize,
            dl.max_bytes as usize,
        );
        let Some(end) = end.filter(|_| {
            *start == span.start
                && u64::from(*max_blocks) == span.end - span.start + 1
                && *max_bytes == dl.max_bytes
        }) else {
            self.protocol_violation(source);
            return;
        };
        if let Some(peer) = self.peers.get_mut(&source) {
            peer.remote = peer.remote.map(|height| height.max(*remote_tip));
        }
        dl.remote_height = dl.remote_height.max(self.node.download_target(*remote_tip));
        dl.last_progress = Instant::now();
        dl.ready.insert(*start, (end, inbound));
        self.drive_download();
    }

    pub(in crate::network::router) fn drive_download(&mut self) {
        let Some(Sync::Download(mut dl)) = self.sync.take() else {
            return;
        };
        let source = dl.source;
        if dl.abandoned {
            self.sync = Some(Sync::Download(dl));
            return;
        }
        if dl.executing.is_none() {
            if let Some((end, inbound)) = dl
                .applied
                .height
                .checked_add(1)
                .and_then(|next| dl.ready.remove(&next))
            {
                let Answer::Range { blocks, .. } = inbound.response.answer.as_ref() else {
                    unreachable!()
                };
                if blocks[0].parent_hash() != dl.applied.block_hash {
                    // Individually valid batches can straddle a reorg. Drop
                    // the old window before the next poll chooses an ancestor.
                    let target = dl.remote_height;
                    drop(inbound);
                    drop(dl);
                    if self.flush_download() {
                        self.start_sync(source, target);
                    }
                    return;
                }
                let Some(peer) = self.peers.get(&source) else {
                    self.sync = Some(Sync::Download(dl));
                    self.end_sync(source, "peer disappeared before execution", false);
                    return;
                };
                let span = Span {
                    start: dl.applied.height + 1,
                    end,
                };
                let job = apply::Job {
                    peer_name: Arc::clone(&dl.peer_name),
                    source,
                    active: Arc::clone(&peer.active),
                    cancel: Arc::clone(&dl.cancel),
                    parent: dl.applied,
                    target: dl.remote_height,
                    inbound,
                };
                if self.send_apply.try_send(job).is_err() {
                    self.node.report_failure(sys::errc(
                        "node_sync_worker",
                        "synchronization apply worker unavailable",
                    ));
                    return;
                }
                dl.executing = Some(span);
            }
        }
        if dl.executing.is_none() && dl.applied.height >= dl.remote_height {
            if !self.flush_download() {
                return;
            }
            if let Some(batch) = &mut self.batch_report {
                batch.flushed = true;
            }
            if let Some(peer) = self.peers.get_mut(&source) {
                peer.failures = 0;
                peer.retry_at = None;
            }
            return;
        }
        let ok = self.refill(&mut dl);
        self.sync = Some(Sync::Download(dl));
        if !ok {
            self.end_sync(source, "failed to request a download range", true);
        }
    }

    pub(in crate::network::router) fn applied(&mut self, result: ApplyResult) {
        let Some(Sync::Download(mut dl)) = self.sync.take() else {
            return;
        };
        if dl.source != result.source || dl.applied != result.parent || dl.executing.is_none() {
            self.sync = Some(Sync::Download(dl));
            return;
        }
        let source = dl.source;
        if dl.abandoned || result.cancelled {
            // Admission can close before the network inbox stops accepting results.
            if !self.flush_download() || dl.abandoned || self.node.failed() {
                return;
            }
            if !self.inbox.active(source) && !self.inbox.lock().stopped {
                sync_log(format_args!(
                    "[Sync] Download from {} cancelled",
                    dl.peer_name
                ));
            } else if self.transport.show_sync_progress() {
                if let Some(batch) = dl.interrupted() {
                    batch.print(self.node, result.applied);
                }
            }
            return;
        }
        dl.executing = None;
        match result.outcome {
            Ok(Some(held)) => {
                if !self.flush_download() {
                    return;
                }
                let head = result.published.unwrap_or(result.applied);
                let start = Instant::now();
                let delay = Duration::from_secs(held.deferral.retry_at.saturating_sub(now()));
                let check = start + DEFERRED_POLL;
                let retry = start.checked_add(delay).unwrap_or(check).max(check);
                self.held = Some((source, head, check, retry));
                sync_log(format_args!(
                    "[Sync] Deferred block {} {} from {}: {}",
                    held.block.height,
                    held.block.block_hash.to_hex(),
                    dl.peer_name,
                    held.deferral.reason
                ));
                return;
            }
            Err(error) => {
                self.sync = Some(Sync::Download(dl));
                self.end_sync(
                    source,
                    &format!(
                        "apply failed after height {}, published height {}: {error}",
                        result.applied.height,
                        result
                            .published
                            .map_or_else(|| "unknown".into(), |head| head.height.to_string())
                    ),
                    true,
                );
                return;
            }
            Ok(None) => {
                if let Some(peer) = self.peers.get_mut(&source) {
                    peer.failures = 0;
                    peer.retry_at = None;
                }
                dl.applied = result.applied;
                if dl.applied.height >= dl.remote_height
                    && result
                        .published
                        .is_some_and(|head| head.height < dl.remote_height)
                {
                    self.sync = Some(Sync::Download(dl));
                    self.end_sync(source, "downloaded chain did not become canonical", true);
                    return;
                }
                self.batch_report = Some(apply::BatchReport {
                    peer: Arc::clone(&dl.peer_name),
                    start: result.parent.height + 1,
                    end: dl.applied.height,
                    target: dl.remote_height,
                    flushed: false,
                });
                dl.last_progress = Instant::now();
            }
        }
        self.sync = Some(Sync::Download(dl));
        self.drain_deferred();
        if matches!(self.sync, Some(Sync::Download(_))) {
            self.drive_download();
        }
    }
}
