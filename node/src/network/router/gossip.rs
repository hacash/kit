//! Screen, deduplicate and relay notifications.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use chain::TxPrecheck;
use field::Hash;

use super::{NetworkTxOf, Router};
use crate::network::{Broadcast, NetworkChain, Notice, SendError, SourceId, TxObject};
use crate::NodeConfig;

const TX_KNOWLEDGE: usize = 2_000;

/// Local relays and accepted inbound transactions share a FIFO window.
/// Repeated relays never refresh an entry's position.
#[derive(Default)]
pub(super) struct RecentTransactions {
    hashes: HashSet<Hash>,
    order: VecDeque<Hash>,
}

impl RecentTransactions {
    pub(super) fn remember(&mut self, hash: Hash) {
        if !self.hashes.insert(hash) {
            return;
        }
        self.order.push_back(hash);
        if self.order.len() > TX_KNOWLEDGE {
            let oldest = self.order.pop_front().expect("nonempty transaction window");
            self.hashes.remove(&oldest);
        }
    }
}

impl<N: NodeConfig> Router<'_, N>
where
    N::Chain: NetworkChain,
{
    pub(super) fn screen(&self, tx: &NetworkTxOf<N>) -> sys::Ret<TxPrecheck> {
        self.node.check_ingress_limit(tx.original_len())?;
        self.node.chain().precheck_network_tx(tx)
    }

    pub(super) fn transaction(&mut self, tx: &NetworkTxOf<N>, message: &Arc<Notice<N::Chain>>) {
        let hash = tx.hash();
        if self.recent_txs.hashes.contains(&hash) {
            return;
        }
        let Some(policy) = self.policy else {
            self.read(self.screen(tx));
            return;
        };
        if self.node.check_ingress_limit(tx.original_len()).is_err() {
            return;
        }
        match policy.submit_tx(self.node.chain(), tx) {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                self.node.report_runtime_error(&error);
                return;
            }
        }
        self.recent_txs.remember(hash);
        self.broadcast(Arc::clone(message));
    }

    pub(super) fn broadcast(&self, message: Arc<Notice<N::Chain>>) {
        if let Some(notice) = Broadcast::from_shared(message) {
            self.transport.broadcast(notice);
        }
    }

    pub(super) fn send(
        &self,
        source: SourceId,
        message: Notice<N::Chain>,
    ) -> Result<(), SendError> {
        if !self.inbox.active(source) {
            return Err(SendError::Disconnected);
        }
        self.transport.send(source, Arc::new(message))
    }
}
