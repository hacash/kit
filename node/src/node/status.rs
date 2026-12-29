//! Combine local head state with the active network worker’s progress.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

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
    pub production_allowed: bool,
}

#[derive(Default)]
pub(crate) struct NetworkProgress {
    pub stopped: bool,
    pub working: bool,
    pub peers: Vec<(Arc<AtomicBool>, u64, bool)>,
    pub check_orphans: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl<N: NodeConfig> Node<N> {
    fn sync_status_at(&self, height: u64) -> SyncStatus {
        if self.chain.height_max().is_some_and(|max| height >= max) {
            return SyncStatus::HeightLimited;
        }
        let active = self
            .network_progress
            .lock()
            .expect("network registration")
            .clone();
        let Some(active) = active else {
            return if self.requires_network_for_production {
                SyncStatus::NetworkPending
            } else {
                SyncStatus::LocalReady
            };
        };
        let progress = active.lock().expect("network progress");
        if progress.stopped {
            return SyncStatus::NetworkPending;
        }
        if progress.working || self.network_applies.load(Ordering::Acquire) != 0 {
            return SyncStatus::Synchronizing;
        }
        let mut valid = false;
        for (active, target, usable) in &progress.peers {
            if active.load(Ordering::Acquire) {
                if !usable && self.download_target(*target) > height {
                    continue;
                }
                valid = true;
                if self.download_target(*target) > height {
                    return SyncStatus::Synchronizing;
                }
            }
        }
        if valid {
            SyncStatus::Synced
        } else {
            SyncStatus::NetworkReady
        }
    }

    pub(super) fn status_at(&self, head: HeadPosition) -> Ret<NodeStatus> {
        if self.failed() {
            return Err(errc("node_failed", "node has failed"));
        }
        let sync = self.sync_status_at(head.parent.height);
        Ok(NodeStatus {
            sync,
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
