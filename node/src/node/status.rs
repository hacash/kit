//! Combine local head state with the active network worker’s progress.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use chain::{ChainApi, HeadPosition};
use sys::{errc, Ret};

use super::{Node, NodeConfig};
use crate::network::NetworkChain;
use crate::HeadChanges;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncStatus {
    LocalReady,
    NetworkPending,
    NetworkReady,
    Synchronizing,
    Synced,
    HeightLimited,
    Publishing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeStatus {
    pub sync: SyncStatus,
    /// Highest advertised history height among active, usable peers, capped
    /// by the node's download limit. An observation, not a verified tip.
    pub sync_target: Option<u64>,
    pub production_allowed: bool,
}

#[derive(Default)]
pub(crate) struct NetworkProgress {
    pub stopped: bool,
    pub working: bool,
    pub peers: Vec<(Arc<AtomicBool>, u64, bool)>,
    pub check_orphans: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl NetworkProgress {
    fn target(&self, limit: impl Fn(u64) -> u64) -> Option<u64> {
        if self.stopped {
            return None;
        }
        self.peers
            .iter()
            .filter(|(active, _, history)| *history && active.load(Ordering::Acquire))
            .map(|(_, remote, _)| limit(*remote))
            .max()
    }

    fn snapshot(
        &self,
        height: u64,
        applying: bool,
        limit: impl Fn(u64) -> u64,
    ) -> (SyncStatus, Option<u64>) {
        if self.stopped {
            return (SyncStatus::NetworkPending, None);
        }
        let target = self.target(&limit);
        let sync = if self.working || applying || target.is_some_and(|t| t > height) {
            SyncStatus::Synchronizing
        } else if target.is_some()
            || self.peers.iter().any(|(active, remote, _)| {
                active.load(Ordering::Acquire) && limit(*remote) <= height
            })
        {
            SyncStatus::Synced
        } else {
            SyncStatus::NetworkReady
        };
        (sync, target)
    }
}

impl<N: NodeConfig> Node<N> {
    fn active_progress(&self) -> Option<Arc<Mutex<NetworkProgress>>> {
        self.network_progress
            .lock()
            .expect("network registration")
            .clone()
    }

    fn sync_status_at(&self, height: u64) -> (SyncStatus, Option<u64>) {
        if self.chain.height_max().is_some_and(|max| height >= max) {
            return (SyncStatus::HeightLimited, None);
        }
        let Some(active) = self.active_progress() else {
            let sync = if self.requires_network_for_production {
                SyncStatus::NetworkPending
            } else {
                SyncStatus::LocalReady
            };
            return (sync, None);
        };
        let progress = active.lock().expect("network progress");
        progress.snapshot(
            height,
            self.network_applies.load(Ordering::Acquire) != 0,
            |h| self.download_target(h),
        )
    }

    pub(super) fn status_at(&self, head: HeadPosition) -> Ret<NodeStatus> {
        if self.failed() {
            return Err(errc("node_failed", "node has failed"));
        }
        let (sync, sync_target) = self.sync_status_at(head.parent.height);
        Ok(NodeStatus {
            sync,
            sync_target,
            production_allowed: matches!(sync, SyncStatus::LocalReady | SyncStatus::Synced),
        })
    }
}

impl<N: NodeConfig> Node<N>
where
    N::Chain: NetworkChain,
{
    pub fn status(&self) -> Ret<NodeStatus> {
        match self.chain.checkpointed_head_position() {
            Ok(head) => self.status_at(head),
            Err(error) if error.is(chain::codes::READ_PUBLISHING) => {
                if self.failed() {
                    return Err(errc("node_failed", "node has failed"));
                }
                Ok(NodeStatus {
                    sync: SyncStatus::Publishing,
                    // Peer advertisements are independent of the database
                    // publication fence. Keep the target visible during writes.
                    sync_target: self.active_progress().and_then(|active| {
                        active
                            .lock()
                            .expect("network progress")
                            .target(|h| self.download_target(h))
                    }),
                    production_allowed: false,
                })
            }
            Err(error) => Err(error),
        }
    }

    pub fn head_changes(&self) -> Ret<HeadChanges> {
        let changes = self.head_changes.get_or_init(HeadChanges::default);
        if changes.latest().is_none() {
            changes.publish(self.chain.checkpointed_head_position()?);
        }
        Ok(changes.clone())
    }

    /// Completed live admission heads, excluding range synchronization and initialization.
    pub fn live_head_changes(&self) -> HeadChanges {
        self.live_head_changes.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_tracks_only_live_history_peers() {
        let mut progress = NetworkProgress::default();
        let active = Arc::new(AtomicBool::new(true));
        let highest = Arc::new(AtomicBool::new(true));
        progress.peers = vec![
            (active.clone(), 300, false),
            (highest.clone(), 200, true),
            (active.clone(), 100, true),
        ];
        let snapshot = |h| progress.snapshot(h, false, |n| n.min(150));
        assert_eq!(snapshot(100), (SyncStatus::Synchronizing, Some(150)));
        assert_eq!(progress.target(|n| n), Some(200));
        highest.store(false, Ordering::Release);
        assert_eq!(snapshot(100), (SyncStatus::Synced, Some(100)));
        active.store(false, Ordering::Release);
        assert_eq!(snapshot(100), (SyncStatus::NetworkReady, None));
        progress.working = true;
        assert_eq!(
            progress.snapshot(100, false, |n| n),
            (SyncStatus::Synchronizing, None)
        );
    }
}
