//! Fork discovery and bounded ordered block download.

use super::{
    ApplyResult, BlockRequest, DEFERRED_POLL, Inbound, NetworkChain, NodeConfig, NodeMessage,
    PEER_RETRY, ParentBind, RETRY_SEND, Router, SendError, SourceId, apply, sync_log, valid_blocks,
};
use crate::unix_now as now;
use field::Hash;
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

pub(super) enum Sync<C: NetworkChain + ?Sized> {
    Probe {
        source: SourceId,
        remote_height: u64,
        end: u64,
        stable: ParentBind,
        started: Instant,
    },
    Download(Download<C>),
}

impl<C: NetworkChain + ?Sized> Sync<C> {
    fn owner_progress(&self) -> (SourceId, Instant) {
        match self {
            Self::Probe {
                source, started, ..
            } => (*source, *started),
            Self::Download(dl) => (dl.source, dl.last_progress),
        }
    }
}

pub(super) struct Download<C: NetworkChain + ?Sized> {
    pub(super) source: SourceId,
    pub(super) remote_height: u64,
    applied: ParentBind,
    inflight: BTreeMap<NonZeroU64, Span>,
    ready: BTreeMap<u64, (u64, Inbound<C>)>,
    executing: Option<Span>,
    pub(super) cancel: Arc<AtomicBool>,
    pub(super) abandoned: bool,
    pub(super) max_bytes: u32,
    max_blocks: u32,
    pub(super) window: usize,
    last_progress: Instant,
    retry_at: Option<Instant>,
}

#[derive(Clone, Copy)]
struct Span {
    start: u64,
    end: u64,
}

impl<C: NetworkChain + ?Sized> Download<C> {
    /// Find the first uncovered interval, including any short-reply gap.
    fn next_span(&self) -> Option<Span> {
        let mut start = self.applied.height.checked_add(1)?;
        while start <= self.remote_height {
            let mut end = self
                .remote_height
                .min(start.saturating_add(u64::from(self.max_blocks) - 1));
            let mut occupied_until = None;
            for span in self
                .executing
                .into_iter()
                .chain(self.inflight.values().copied())
                .chain(
                    self.ready
                        .iter()
                        .map(|(&start, (end, _))| Span { start, end: *end }),
                )
            {
                if span.start > start {
                    end = end.min(span.start - 1);
                } else if span.end >= start {
                    occupied_until = Some(span.end);
                    break;
                }
            }
            match occupied_until {
                Some(occupied) => start = occupied.checked_add(1)?,
                None => return Some(Span { start, end }),
            }
        }
        None
    }

    fn slots(&self) -> usize {
        self.inflight.len() + self.ready.len() + usize::from(self.executing.is_some())
    }
}

impl<N: NodeConfig> Router<'_, N>
where
    N::Chain: NetworkChain,
{
    pub(super) fn busy(&self) -> bool {
        matches!(&self.sync, Some(Sync::Download(dl)) if dl.executing.is_some())
    }

    pub(super) fn wait(&self) -> Option<Duration> {
        let now = Instant::now();
        let timeout = self.inbox.options.progress_timeout;
        let mut wait = timeout.saturating_sub(self.status_at.elapsed());
        if let Some(sync) = &self.sync {
            if !self.busy() {
                wait = wait.min(timeout.saturating_sub(sync.owner_progress().1.elapsed()));
            }
            if let Sync::Download(dl) = sync {
                if let Some(retry) = dl.retry_at {
                    wait = wait.min(retry.saturating_duration_since(now));
                }
            }
        } else if !self.peers.is_empty() {
            // A pinned read can temporarily race publication. Retry without
            // requiring a fresh network message.
            wait = wait.min(Duration::from_secs(1));
        }
        if !self.busy()
            && (!self.deferred.is_empty() || self.peers.values().any(|peer| peer.ready_pending))
        {
            wait = wait.min(RETRY_SEND);
        }
        if let Some((_, _, check, _)) = self.held {
            wait = wait.min(check.saturating_duration_since(now));
        }
        for parent in self.parents.values() {
            wait = wait.min(timeout.saturating_sub(parent.sent.elapsed()));
        }
        Some(wait)
    }

    fn cool_peer(&mut self, source: SourceId) {
        if let Some(peer) = self.peers.get_mut(&source) {
            self.progress_dirty = true;
            peer.failures = peer.failures.saturating_add(1);
            let delay = PEER_RETRY * peer.failures.min(12);
            peer.retry_at = Some(Instant::now() + delay);
        }
    }

    fn end_sync(&mut self, source: SourceId, reason: &str, penalize: bool) {
        sync_log(format_args!("[Sync] peer={source:?} ended: {reason}"));
        if penalize {
            self.cool_peer(source);
        }
        if let Some(Sync::Download(dl)) = self.sync.as_mut() {
            if dl.executing.is_some() {
                dl.abandoned = true;
                dl.cancel.store(true, Ordering::Release);
                dl.ready.clear();
                dl.inflight.clear();
                dl.retry_at = None;
                return;
            }
        }
        self.sync = None;
        self.refresh_status();
    }

    pub(super) fn poll(&mut self) {
        let timeout = self.inbox.options.progress_timeout;
        if self.status_at.elapsed() >= timeout {
            self.refresh_status();
        }
        for peer in self.peers.values_mut() {
            if peer
                .status_seen
                .is_some_and(|seen| seen.elapsed() >= timeout * 2)
            {
                self.progress_dirty = true;
                peer.remote = None;
                peer.status_seen = None;
                peer.ready = false;
                peer.ready_pending = false;
            }
        }
        let parent_count = self.parents.len();
        self.parents
            .retain(|_, request| request.sent.elapsed() < timeout);
        if self.parents.len() < parent_count {
            self.refresh_status();
        }
        if let Some((source, progress)) = self.sync.as_ref().map(Sync::owner_progress) {
            let abandoned = matches!(&self.sync, Some(Sync::Download(dl)) if dl.abandoned);
            if !abandoned {
                if self
                    .peers
                    .get(&source)
                    .is_none_or(|peer| peer.status_seen.is_none())
                {
                    self.end_sync(source, "peer disconnected", false);
                } else if !self.busy() && progress.elapsed() >= timeout {
                    self.end_sync(source, "network progress timed out", true);
                    let _ = self.inbox.retire(source);
                    self.peers.remove(&source);
                    self.transport.close_source(source);
                }
            }
        }
        if matches!(&self.sync, Some(Sync::Download(dl)) if !dl.abandoned && dl.retry_at.is_some_and(|due| Instant::now() >= due))
        {
            let Some(Sync::Download(mut dl)) = self.sync.take() else {
                unreachable!()
            };
            let source = dl.source;
            let ok = self.refill(&mut dl);
            self.sync = Some(Sync::Download(dl));
            if !ok {
                self.end_sync(source, "failed to request a download range", true);
            }
        }
        if !self.busy() {
            self.drain_deferred();
            self.plan_sync();
        }
    }

    pub(super) fn plan_sync(&mut self) {
        if self.sync.is_some() {
            return;
        }
        if self.head_changes.is_none() {
            self.head_changes = self.read(self.node.head_changes());
            if self.head_changes.is_none() {
                return;
            }
        }
        if let Some((source, held_head, check, retry_at)) = self.held {
            if self.peers.get(&source).is_none_or(|peer| {
                peer.status_seen.is_none()
                    || peer
                        .remote
                        .is_none_or(|height| self.node.download_target(height) <= held_head.height)
            }) {
                self.held = None;
            } else {
                if Instant::now() < check {
                    return;
                }
                let Some(head) = self.read(self.node.chain().head()) else {
                    self.held = Some((source, held_head, Instant::now() + DEFERRED_POLL, retry_at));
                    return;
                };
                if head == held_head && Instant::now() < retry_at {
                    self.held = Some((source, held_head, Instant::now() + DEFERRED_POLL, retry_at));
                    return;
                }
                self.held = None;
                self.refresh_status();
            }
        }
        let Some(head) = self.read(self.node.chain().head()) else {
            return;
        };
        let Some(stable) = self.read(self.node.chain().stable()) else {
            return;
        };
        let candidate = self
            .peers
            .iter()
            .filter_map(|(&source, peer)| {
                if self.parents.contains_key(&source) {
                    return None;
                }
                let remote = peer.remote?;
                (peer.ready
                    && peer.capabilities.history.is_some()
                    && self.node.download_target(remote) > head.height
                    && peer.retry_at.is_none_or(|retry| retry <= Instant::now()))
                .then_some((source, self.node.download_target(remote)))
            })
            .max_by_key(|(_, height)| *height);
        let Some((source, remote_height)) = candidate else {
            return;
        };
        if head.height == 0 {
            self.start_download(source, head, remote_height);
        } else {
            self.start_probe(source, remote_height, head.height, stable);
        }
    }

    fn start_probe(&mut self, source: SourceId, remote_height: u64, end: u64, stable: ParentBind) {
        let low = stable.height.max(1);
        if end < low {
            if stable.height == 0 {
                self.start_download(source, stable, remote_height);
            } else {
                self.end_sync(source, "no common ancestor above stable root", true);
            }
            return;
        }
        let limit = (end - low + 1).min(u64::from(self.inbox.options.ancestor_limit())) as u16;
        if self
            .send(source, NodeMessage::HashesRequest { end, limit })
            .is_ok()
        {
            self.sync = Some(Sync::Probe {
                source,
                remote_height,
                end,
                stable,
                started: Instant::now(),
            });
        } else {
            self.end_sync(source, "cannot request fork hashes", true);
        }
    }

    pub(super) fn receive_hashes(&mut self, source: SourceId, reply_end: u64, hashes: &[Hash]) {
        let Some(Sync::Probe {
            source: owner,
            remote_height,
            end,
            stable,
            ..
        }) = self.sync.as_ref()
        else {
            return;
        };
        if *owner != source || reply_end != *end {
            return;
        }
        let stable = *stable;
        let remote_height = *remote_height;
        if hashes.is_empty()
            || hashes.len() as u64
                > (reply_end - stable.height.max(1) + 1)
                    .min(u64::from(self.inbox.options.ancestor_limit()))
        {
            self.end_sync(source, "invalid fork hash response", true);
            return;
        }
        let Some(local) = self.read(self.node.chain().block_hashes(reply_end, hashes.len())) else {
            self.sync = None;
            return;
        };
        let Some(current_stable) = self.read(self.node.chain().stable()) else {
            self.sync = None;
            return;
        };
        if current_stable != stable {
            self.sync = None;
            self.plan_sync();
            return;
        }
        let match_offset = local
            .iter()
            .zip(hashes)
            .position(|(local, remote)| local == remote)
            .filter(|offset| reply_end - *offset as u64 >= stable.height);
        self.sync = None;
        if let Some(offset) = match_offset {
            self.start_download(
                source,
                ParentBind {
                    height: reply_end - offset as u64,
                    block_hash: hashes[offset],
                },
                remote_height,
            );
        } else {
            let next = reply_end.saturating_sub(hashes.len() as u64);
            self.start_probe(source, remote_height, next, stable);
        }
    }

    pub(super) fn payload_budget(&self, source: SourceId) -> Option<(u32, u32)> {
        let capability = self.peers.get(&source)?.capabilities.history?;
        let bytes = self
            .inbox
            .options
            .max_message_bytes
            .min(capability.max_reply_bytes as usize)
            .min(self.inbox.options.download_batch_bytes as usize) as u32;
        let max_blocks = self
            .inbox
            .options
            .download_batch_size
            .min(capability.max_blocks);
        (bytes > 0 && bytes >= capability.min_reply_bytes && max_blocks > 0)
            .then_some((bytes, max_blocks))
    }

    fn start_download(&mut self, source: SourceId, applied: ParentBind, remote_height: u64) {
        let Some((max_bytes, max_blocks)) = self.payload_budget(source) else {
            self.end_sync(source, "no compatible block download capacity", true);
            return;
        };
        let opts = self.inbox.options;
        let window = opts
            .download_window
            .min(opts.max_inbound_messages)
            .min(opts.max_source_inbound_messages)
            .min(opts.max_inbound_bytes.min(opts.max_source_inbound_bytes) / max_bytes as usize);
        let remote_height = self.node.download_target(remote_height);
        if applied.height >= remote_height || window == 0 {
            return;
        }
        sync_log(format_args!(
            "[Sync] peer={source:?} start={} target={remote_height}",
            applied.height + 1
        ));
        self.parents.clear();
        self.sync = Some(Sync::Download(Download {
            source,
            remote_height,
            applied,
            inflight: BTreeMap::new(),
            ready: BTreeMap::new(),
            executing: None,
            cancel: Arc::new(AtomicBool::new(false)),
            abandoned: false,
            max_bytes,
            max_blocks,
            window,
            last_progress: Instant::now(),
            retry_at: None,
        }));
        self.drive_download();
    }

    fn refill(&mut self, dl: &mut Download<N::Chain>) -> bool {
        dl.retry_at = None;
        if dl.abandoned {
            return true;
        }
        while let Some(span) = dl.next_span() {
            if dl.slots() >= dl.window {
                // All slots can contain short replies beyond an uncovered
                // prefix. Make space for the earliest missing block rather
                // than letting future buffered ranges deadlock the window.
                if dl.executing.is_none() && span.start == dl.applied.height.saturating_add(1) {
                    let discard = dl
                        .ready
                        .last_key_value()
                        .filter(|(&start, _)| start > span.start)
                        .map(|(&start, _)| start);
                    if let Some(start) = discard {
                        dl.ready.remove(&start);
                        continue;
                    }
                }
                break;
            }
            let Some(id) = self.next_request else {
                return false;
            };
            let request = BlockRequest::Range {
                id,
                start: span.start,
                max_blocks: (span.end - span.start + 1) as u32,
                max_bytes: dl.max_bytes,
            };
            match self.send(dl.source, NodeMessage::GetBlocks(request)) {
                Ok(()) => {
                    self.next_request = id.get().checked_add(1).and_then(NonZeroU64::new);
                    dl.inflight.insert(id, span);
                }
                Err(SendError::Full) => {
                    dl.retry_at = Some(Instant::now() + RETRY_SEND);
                    return true;
                }
                Err(_) => return false,
            }
        }
        true
    }

    pub(super) fn receive_range(
        &mut self,
        source: SourceId,
        id: NonZeroU64,
        inbound: Inbound<N::Chain>,
    ) {
        let Some(Sync::Download(dl)) = self.sync.as_mut() else {
            return;
        };
        if dl.source != source || dl.abandoned {
            return;
        }
        let Some(span) = dl.inflight.get(&id).copied() else {
            return;
        };
        let NodeMessage::Blocks {
            start,
            remote_tip,
            blocks,
            ..
        } = inbound.message.as_ref()
        else {
            unreachable!()
        };
        let end = valid_blocks(
            *start,
            *remote_tip,
            blocks,
            (span.end - span.start + 1) as usize,
            dl.max_bytes as usize,
        );
        let Some(end) = end.filter(|_| *start == span.start) else {
            self.end_sync(source, "invalid downloaded block range", true);
            return;
        };
        let remote_tip = *remote_tip;
        dl.remote_height = dl
            .remote_height
            .min(self.node.download_target(remote_tip))
            .max(end);
        dl.last_progress = Instant::now();
        dl.inflight.remove(&id);
        dl.ready.insert(*start, (end, inbound));
        self.drive_download();
    }

    pub(super) fn drive_download(&mut self) {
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
                let Some(peer) = self.peers.get(&source) else {
                    self.end_sync(source, "peer disappeared before execution", false);
                    return;
                };
                let span = Span {
                    start: dl.applied.height + 1,
                    end,
                };
                let job = apply::Job {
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
            if let Some(peer) = self.peers.get_mut(&source) {
                peer.failures = 0;
                peer.retry_at = None;
            }
            sync_log(format_args!(
                "[Sync] peer={source:?} completed target={}",
                dl.applied.height
            ));
            self.refresh_status();
            return;
        }
        let ok = self.refill(&mut dl);
        self.sync = Some(Sync::Download(dl));
        if !ok {
            self.end_sync(source, "failed to request a download range", true);
        }
    }

    pub(super) fn applied(&mut self, result: ApplyResult) {
        let Some(Sync::Download(mut dl)) = self.sync.take() else {
            return;
        };
        if dl.source != result.source || dl.applied != result.parent || dl.executing.is_none() {
            self.sync = Some(Sync::Download(dl));
            return;
        }
        let source = dl.source;
        dl.executing = None;
        if dl.abandoned || result.cancelled {
            self.refresh_status();
            return;
        }
        match result.outcome {
            Ok(Some(held)) => {
                let head = result.published.unwrap_or(result.applied);
                let start = Instant::now();
                let delay = Duration::from_secs(held.deferral.retry_at.saturating_sub(now()));
                let check = start + DEFERRED_POLL;
                let retry = start.checked_add(delay).unwrap_or(check).max(check);
                self.held = Some((source, head, check, retry));
                sync_log(format_args!(
                    "[Sync] peer={source:?} held block {} {:?}: {}",
                    held.block.height, held.block.block_hash, held.deferral.reason
                ));
                self.refresh_status();
                return;
            }
            Err(error) => {
                self.end_sync(
                    source,
                    &format!(
                        "apply failed after {} {:?}, published={:?}: {error}",
                        result.applied.height, result.applied.block_hash, result.published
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
                    self.end_sync(source, "downloaded chain did not become canonical", true);
                    return;
                }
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
