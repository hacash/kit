//! Request bounded ranges and apply them in canonical order.
//! Responses may arrive out of order. The next contiguous range goes
//! to the apply worker, and only its result advances the download cursor.

mod responses;

use super::calls::{Received, Waiting};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use super::{
    apply, sync_log, valid_blocks, ApplyResult, NetworkChain, NodeConfig, ParentBind, Query,
    Router, SendError, SourceId, DEFERRED_POLL, PEER_RETRY, RETRY_SEND,
};
use crate::network::HistoryCapabilities;
use crate::unix_now as now;

pub(super) enum ProbeState<C: NetworkChain + ?Sized> {
    Backpressured {
        retry_at: Instant,
    },
    Waiting {
        pending: Waiting<C>,
        started: Instant,
    },
}

pub(super) enum Sync<C: NetworkChain + ?Sized> {
    Probe {
        state: ProbeState<C>,
        limit: u16,
        source: SourceId,
        remote_height: u64,
        end: u64,
        stable: ParentBind,
    },
    Download(Download<C>),
}

impl<C: NetworkChain + ?Sized> Sync<C> {
    // The peer only owes progress once the transport accepts a request.
    pub(super) fn owner_progress(&self) -> (SourceId, Option<Instant>) {
        match self {
            Self::Probe { source, state, .. } => (
                *source,
                match state {
                    ProbeState::Waiting { started, .. } => Some(*started),
                    ProbeState::Backpressured { .. } => None,
                },
            ),
            Self::Download(dl) => (
                dl.source,
                (!dl.inflight.is_empty()).then_some(dl.last_progress),
            ),
        }
    }

    pub(super) fn retry_at(&self) -> Option<Instant> {
        match self {
            Self::Probe {
                state: ProbeState::Backpressured { retry_at },
                ..
            } => Some(*retry_at),
            Self::Download(dl) if !dl.abandoned => dl.retry_at,
            _ => None,
        }
    }
}

pub(super) struct Download<C: NetworkChain + ?Sized> {
    pub(super) source: SourceId,
    pub(super) remote_height: u64,
    peer_name: Arc<str>,
    applied: ParentBind,
    inflight: BTreeMap<u64, (Span, Waiting<C>)>,
    ready: BTreeMap<u64, (u64, Received<C>)>,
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
    pub(super) fn interrupted(&self) -> Option<apply::InterruptedBatch> {
        self.executing
            .filter(|_| !self.abandoned)
            .map(|span| apply::InterruptedBatch {
                peer: Arc::clone(&self.peer_name),
                start: span.start,
                target: self.remote_height,
            })
    }

    pub(super) fn poll_ready(
        &mut self,
        waker: &std::task::Waker,
    ) -> Option<(u64, Result<Received<C>, crate::network::RequestError>)> {
        self.inflight
            .iter_mut()
            .find_map(|(&start, (_, pending))| pending.poll(waker).map(|result| (start, result)))
    }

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
                .chain(self.inflight.values().map(|(span, _)| *span))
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

    fn cool_peer(&mut self, source: SourceId) {
        if let Some(peer) = self.peers.get_mut(&source) {
            self.progress_dirty = true;
            peer.failures = peer.failures.saturating_add(1);
            let delay = PEER_RETRY * peer.failures.min(12);
            peer.retry_at = Some(Instant::now() + delay);
        }
    }

    fn flush_download(&self) -> bool {
        if let Err(error) = self.node.flush() {
            self.node.report_failure(error);
            return false;
        }
        true
    }

    fn peer_label(&self, source: SourceId) -> Arc<str> {
        let name = self.transport.peer_name(source).unwrap_or_default();
        let name = name.trim();
        if name.is_empty() || name.chars().any(char::is_control) {
            format!("peer {}", source.0).into()
        } else {
            name.into()
        }
    }

    pub(super) fn end_sync(&mut self, source: SourceId, reason: &str, penalize: bool) {
        if penalize {
            self.cool_peer(source);
        }
        if let Some(Sync::Download(dl)) = self.sync.as_mut() {
            if dl.executing.is_some() {
                sync_log(format_args!(
                    "[Sync] Stopping download from {} ({reason})",
                    dl.peer_name
                ));
                dl.abandoned = true;
                dl.cancel.store(true, Ordering::Release);
                dl.ready.clear();
                dl.inflight.clear();
                dl.retry_at = None;
                return;
            }
            if !self.flush_download() {
                self.sync = None;
                return;
            }
        }
        let name = match self.sync.take() {
            Some(Sync::Download(dl)) => dl.peer_name,
            _ => self.peer_label(source),
        };
        sync_log(format_args!(
            "[Sync] Download from {} ended ({reason})",
            name
        ));
    }

    /// Intersect the advertised service with local memory and request limits.
    pub(super) fn download_limits(&self, source: SourceId) -> Option<HistoryCapabilities> {
        let mut limits = self.peers.get(&source)?.capabilities.history?;
        let opts = self.inbox.options;
        let bytes = opts
            .max_message_bytes
            .min(limits.max_reply_bytes as usize)
            .min(opts.download_batch_bytes as usize);
        if bytes == 0 || bytes < limits.min_reply_bytes as usize {
            return None;
        }
        limits.max_reply_bytes = bytes as u32;
        limits.max_blocks = limits.max_blocks.min(opts.download_batch_size);
        limits.max_inflight = limits
            .max_inflight
            .min(opts.download_window)
            .min(opts.max_inbound_messages)
            .min(opts.max_source_inbound_messages)
            .min(opts.max_inbound_bytes.min(opts.max_source_inbound_bytes) / bytes);
        (limits.max_inflight > 0).then_some(limits)
    }

    pub(super) fn start_download(
        &mut self,
        source: SourceId,
        applied: ParentBind,
        remote_height: u64,
    ) {
        let Some(limits) = self.download_limits(source) else {
            self.end_sync(source, "no compatible block download capacity", true);
            return;
        };
        let remote_height = self.node.download_target(remote_height);
        if applied.height >= remote_height {
            return;
        }
        let peer_name = self.peer_label(source);
        self.sync = Some(Sync::Download(Download {
            source,
            peer_name,
            remote_height,
            applied,
            inflight: BTreeMap::new(),
            ready: BTreeMap::new(),
            executing: None,
            cancel: Arc::new(AtomicBool::new(false)),
            abandoned: false,
            max_bytes: limits.max_reply_bytes,
            max_blocks: limits.max_blocks,
            window: limits.max_inflight,
            last_progress: Instant::now(),
            retry_at: None,
        }));
        self.drive_download();
    }

    pub(super) fn refill(&mut self, dl: &mut Download<N::Chain>) -> bool {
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
            let request = Query::Range {
                start: span.start,
                max_blocks: (span.end - span.start + 1) as u32,
                max_bytes: dl.max_bytes,
            };
            match self.ask(dl.source, request) {
                Ok(pending) => {
                    if dl.inflight.is_empty() {
                        dl.last_progress = Instant::now();
                    }
                    dl.inflight.insert(span.start, (span, pending));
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
}
