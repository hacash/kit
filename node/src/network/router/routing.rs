//! Gate business messages on peer status and defer work during block application.

use std::sync::atomic::Ordering;

use chain::ChainApi;

use super::{Router, Sync, DEFERRED_MESSAGES};
use crate::network::{
    ExtensionObject, Failure, Inbound, Incoming, NetworkChain, Notice, SourceId, Status,
};
use crate::{HeadChanges, NodeConfig};

impl<N: NodeConfig> Router<'_, N>
where
    N::Chain: NetworkChain,
{
    fn defer(&mut self, source: SourceId, inbound: Inbound<N::Chain>) {
        let Some(Sync::Download(download)) = &self.sync else {
            return;
        };
        let opts = self.inbox.options;
        let reserve_messages = download.window.saturating_add(1);
        let reserve_bytes =
            (download.window * download.max_bytes as usize).saturating_add(opts.max_message_bytes);
        let (total_bytes, source_messages, source_bytes) = self.deferred.iter().fold(
            (0usize, 0usize, 0usize),
            |(total, count, bytes), (peer, message)| {
                let size = message._capacity.bytes;
                (
                    total.saturating_add(size),
                    count + usize::from(*peer == source),
                    bytes.saturating_add(if *peer == source { size } else { 0 }),
                )
            },
        );
        let size = inbound._capacity.bytes;
        if self.deferred.len()
            < DEFERRED_MESSAGES.min(opts.max_inbound_messages.saturating_sub(reserve_messages))
            && source_messages
                < opts
                    .max_source_inbound_messages
                    .saturating_sub(reserve_messages)
            && total_bytes.saturating_add(size)
                <= opts.max_inbound_bytes.saturating_sub(reserve_bytes)
            && source_bytes.saturating_add(size)
                <= opts.max_source_inbound_bytes.saturating_sub(reserve_bytes)
        {
            self.deferred.push_back((source, inbound));
        } else if let Incoming::Request(_, reply) = inbound.message {
            let _ = reply.send(Err(Failure::Busy));
        }
    }

    pub(super) fn drain_deferred(&mut self) {
        let pending = self
            .peers
            .iter()
            .find_map(|(&source, peer)| peer.ready_pending.then_some(source));
        if let Some(source) = pending {
            self.peer_ready(source);
        }
        // Bound the work before returning to the control plane.
        if let Some((source, inbound)) = self.deferred.pop_front() {
            if self.inbox.active(source) {
                self.route(source, inbound);
            }
        }
    }

    pub(super) fn peer_ready(&mut self, source: SourceId) {
        let Some(peer) = self.peers.get_mut(&source) else {
            return;
        };
        peer.ready_pending = false;
        let capabilities = peer.capabilities.clone();
        let ready_tx =
            self.policy
                .and_then(|policy| match policy.peer_ready(source, &capabilities) {
                    Ok(tx) => tx,
                    Err(error) => {
                        self.node.report_runtime_error(&error);
                        None
                    }
                });
        if let Some(tx) = ready_tx {
            if capabilities.accepts_transactions && self.read(self.screen(&tx)).is_some() {
                let _ = self.send(source, Notice::Tx(tx));
            }
        }
    }

    pub(super) fn route(&mut self, source: SourceId, inbound: Inbound<N::Chain>) {
        let Some(peer) = self.peers.get_mut(&source) else {
            return;
        };
        if !peer.active.load(Ordering::Acquire) {
            return;
        }
        if let Incoming::Notice(n) = &inbound.message {
            if let Notice::Status(status) = **n {
                return self.receive_status(source, status);
            }
        }
        if peer.remote.is_some() {
            self.business(source, inbound);
        }
    }

    pub(super) fn receive_status(&mut self, source: SourceId, status: Status) {
        let remote = status.head;
        if !status.matches(self.node.chain().identity()) {
            let _ = self.inbox.retire(source);
            self.peers.remove(&source);
            self.transport.disconnect(source);
            return;
        }
        let local_height = self
            .head_changes
            .as_ref()
            .and_then(HeadChanges::latest)
            .map(|head| head.parent.height);
        let Some(peer) = self.peers.get_mut(&source) else {
            return;
        };
        let first = peer.remote.replace(remote.height).is_none();
        if local_height.is_some_and(|height| self.node.download_target(remote.height) <= height) {
            peer.failures = 0;
            peer.retry_at = None;
        }
        if first {
            peer.ready_pending = true;
            if !self.busy() {
                self.peer_ready(source);
            }
        }
        if local_height.is_none_or(|height| self.node.download_target(remote.height) > height) {
            self.start_sync(source, remote.height);
        }
        if matches!(&self.sync, Some(Sync::Download(dl)) if dl.source == source && !dl.abandoned) {
            self.drive_download();
        }
    }

    fn business(&mut self, source: SourceId, inbound: Inbound<N::Chain>) {
        if self.busy()
            && !matches!(
                &inbound.message,
                Incoming::Notice(n) if matches!(**n, Notice::Block(_))
            )
        {
            self.defer(source, inbound);
            return;
        }
        if let Incoming::Request(query, reply) = inbound.message {
            return self.serve(source, query, reply);
        }
        let Incoming::Notice(notice) = &inbound.message else {
            unreachable!()
        };
        match notice.as_ref() {
            Notice::Tx(tx) => self.transaction(tx, notice),
            Notice::Block(_) => {
                self.announce_block(source, inbound);
                if self.sync.is_none() {
                    self.head_update_pending = true;
                }
            }
            Notice::Ext(ext) => {
                if self.peers[&source]
                    .capabilities
                    .extensions
                    .contains(&ext.id())
                {
                    if let Some(policy) = self.policy {
                        if let Err(error) = policy.receive_extension(source, ext) {
                            self.node.report_runtime_error(&error);
                        }
                    }
                }
            }
            Notice::Status(_) => unreachable!("status handled before business dispatch"),
        }
    }
}
