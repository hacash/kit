//! Choose a synchronization peer and discover a common ancestor above the stable root.

use std::hash::{BuildHasher, RandomState};
use std::time::Instant;

use super::calls::Received;
use super::download::ProbeState;
use super::{
    NetworkChain, NodeConfig, ParentBind, Query, Router, SendError, SourceId, Sync, DEFERRED_POLL,
    RETRY_SEND,
};
use crate::network::Answer;

impl<N: NodeConfig> Router<'_, N>
where
    N::Chain: NetworkChain,
{
    /// A new status or a block announcement is independent of the previous request.
    pub(super) fn start_sync(&mut self, source: SourceId, target_height: u64) {
        let Some(peer) = self.peers.get_mut(&source) else {
            return;
        };
        let Some(remote) = &mut peer.remote else {
            return;
        };
        self.await_event = false;
        *remote = (*remote).max(target_height);
        let target = self.node.download_target(*remote);
        // Heights learned from another source are candidates for the next
        // round, never a promise that the active source can serve them.
        match &mut self.sync {
            Some(Sync::Probe {
                source: owner,
                remote_height,
                ..
            }) if *owner == source => *remote_height = (*remote_height).max(target),
            Some(Sync::Download(dl)) if dl.source == source => {
                dl.remote_height = dl.remote_height.max(target)
            }
            _ => {}
        }
        self.plan_sync();
    }

    pub(super) fn plan_sync(&mut self) {
        if self.await_event || self.sync.is_some() {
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
                peer.remote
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
            }
        }
        let Some(head) = self.read(self.node.chain().head()) else {
            return;
        };
        let Some(stable) = self.read(self.node.chain().stable()) else {
            return;
        };
        let now = Instant::now();
        let tie_break = RandomState::new();
        let candidate = self
            .peers
            .iter()
            .filter_map(|(&source, peer)| {
                let remote = peer.remote?;
                (peer.capabilities.history.is_some()
                    && self.node.download_target(remote) > head.height
                    && peer.retry_at.is_none_or(|retry| retry <= now))
                .then_some((source, remote))
            })
            .max_by_key(|(source, height)| (*height, tie_break.hash_one(source)));
        let Some((source, remote)) = candidate else {
            return;
        };
        let remote_height = self.node.download_target(remote);
        if head.height == 0 {
            self.start_download(source, head, remote_height);
        } else {
            self.start_probe(source, remote_height, head.height, stable);
        }
    }

    fn start_probe(&mut self, source: SourceId, remote_height: u64, end: u64, stable: ParentBind) {
        let Some(history) = self.download_limits(source) else {
            self.end_sync(source, "no compatible block download capacity", true);
            return;
        };
        let capacity = self.inbox.options.hash_capacity().min(history.max_hashes);
        // Request the whole unstable suffix including both endpoints. A
        // smaller negotiated capacity or a short reply can require paging.
        let limit = end
            .checked_sub(stable.height)
            .map_or(0, |n| n.saturating_add(1).min(u64::from(capacity)) as u16);
        if limit == 0 {
            self.end_sync(source, "insufficient hash reply capacity", true);
            return;
        }
        self.send_probe(source, remote_height, end, stable, limit);
    }

    pub(super) fn send_probe(
        &mut self,
        source: SourceId,
        remote_height: u64,
        end: u64,
        stable: ParentBind,
        limit: u16,
    ) {
        let state = match self.ask(source, Query::Hashes { end, limit }) {
            Ok(pending) => ProbeState::Waiting {
                pending,
                started: Instant::now(),
            },
            Err(SendError::Full) => ProbeState::Backpressured {
                retry_at: Instant::now() + RETRY_SEND,
            },
            Err(_) => {
                self.end_sync(source, "cannot request fork hashes", true);
                return;
            }
        };
        self.sync = Some(Sync::Probe {
            state,
            limit,
            source,
            remote_height,
            end,
            stable,
        });
    }

    pub(super) fn receive_hashes(&mut self, source: SourceId, inbound: Received<N::Chain>) {
        let Some(Sync::Probe {
            limit,
            remote_height,
            end,
            stable,
            ..
        }) = self.sync.take()
        else {
            unreachable!()
        };
        let Answer::Hashes {
            end: reply_end,
            hashes,
        } = inbound.response.answer.as_ref()
        else {
            self.protocol_violation(source);
            return;
        };
        let reply_end = *reply_end;
        if reply_end != end {
            self.protocol_violation(source);
            return;
        }
        if hashes.is_empty() || hashes.len() > usize::from(limit) {
            self.protocol_violation(source);
            return;
        }
        let comparable = hashes.len();
        let Some(local) = self.read(self.node.chain().block_hashes(reply_end, comparable)) else {
            return;
        };
        let Some(current_stable) = self.read(self.node.chain().stable()) else {
            return;
        };
        if current_stable != stable {
            // Release this page before the next router poll replans the probe.
            return;
        }
        let match_offset = local
            .iter()
            .zip(hashes.iter())
            .position(|(local, remote)| local == remote)
            .filter(|offset| reply_end - *offset as u64 >= stable.height);
        let count = hashes.len() as u64;
        let matched = match_offset.map(|i| (i, hashes[i]));
        drop(inbound);
        if let Some((offset, block_hash)) = matched {
            self.start_download(
                source,
                ParentBind {
                    height: reply_end - offset as u64,
                    block_hash,
                },
                remote_height,
            );
        } else {
            if stable.height == 0 && count == reply_end {
                // Status has already verified the genesis hash. A page ending
                // at height one needs no extra request for height zero.
                self.start_download(source, stable, remote_height);
            } else if count <= reply_end - stable.height {
                self.start_probe(source, remote_height, reply_end - count, stable);
            } else {
                self.end_sync(source, "no common ancestor at or above stable root", true);
            }
        }
    }
}
