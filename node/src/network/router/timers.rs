//! Wake the router for peer and progress deadlines.
//! While the apply worker owns a range, wait for its receipt before
//! treating the peer as stalled.

use std::time::{Duration, Instant};

use super::{NetworkChain, NodeConfig, Router, Sync, RETRY_SEND};

impl<N: NodeConfig> Router<'_, N>
where
    N::Chain: NetworkChain,
{
    pub(super) fn wait(&self) -> Option<Duration> {
        let now = Instant::now();
        let timeout = self.inbox.options.progress_timeout;
        if self.peers.is_empty()
            && self.sync.is_none()
            && self.held.is_none()
            && self.retry_reply.is_none()
        {
            return None;
        }
        let mut wait = timeout;
        for retry in self.peers.values().filter_map(|peer| peer.status_retry) {
            wait = wait.min(retry.saturating_duration_since(now));
        }
        if let Some(reply) = &self.retry_reply {
            wait = wait.min(reply.retry_at.saturating_duration_since(now));
        }
        if let Some(sync) = &self.sync {
            if !self.busy() {
                if let Some(progress) = sync.owner_progress().1 {
                    wait = wait.min(timeout.saturating_sub(progress.elapsed()));
                }
            }
            if let Some(retry) = sync.retry_at() {
                wait = wait.min(retry.saturating_duration_since(now));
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
        Some(wait)
    }

    pub(super) fn poll(&mut self) {
        self.retry_response();
        let timeout = self.inbox.options.progress_timeout;
        let now = Instant::now();
        let due: Vec<_> = self
            .peers
            .iter()
            .filter_map(|(&id, peer)| {
                peer.status_retry
                    .is_some_and(|due| due <= now)
                    .then_some(id)
            })
            .collect();
        for source in due {
            self.send_status(source);
        }
        if let Some((source, progress)) = self.sync.as_ref().map(Sync::owner_progress) {
            let abandoned = matches!(&self.sync, Some(Sync::Download(dl)) if dl.abandoned);
            if !abandoned {
                if self
                    .peers
                    .get(&source)
                    .is_none_or(|peer| peer.remote.is_none())
                {
                    self.end_sync(source, "peer disconnected", false);
                } else if !self.busy() && progress.is_some_and(|start| start.elapsed() >= timeout) {
                    self.end_sync(source, "network progress timed out", true);
                    let _ = self.inbox.retire(source);
                    self.peers.remove(&source);
                    self.transport.disconnect(source);
                }
            }
        }
        if let Some(sync) = self
            .sync
            .take_if(|sync| sync.retry_at().is_some_and(|due| due <= now))
        {
            match sync {
                Sync::Probe {
                    source,
                    remote_height,
                    end,
                    stable,
                    limit,
                    ..
                } => {
                    self.send_probe(source, remote_height, end, stable, limit);
                }
                Sync::Download(mut dl) => {
                    let source = dl.source;
                    let ok = self.refill(&mut dl);
                    self.sync = Some(Sync::Download(dl));
                    if !ok {
                        self.end_sync(source, "failed to request a download range", true);
                    }
                }
            }
        }
        if !self.busy() {
            self.drain_deferred();
            self.plan_sync();
        }
    }
}
