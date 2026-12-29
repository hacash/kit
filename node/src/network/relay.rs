//! Enqueue local announcements without extending the network worker's lifetime.

use std::sync::{Arc, Weak};

use super::{BlockObject, Inbox, Message, NetworkChain, Notice, Work};
use crate::production::Announcement;
use crate::{Node, NodeConfig};

/// Capability to route a locally accepted block through this Node worker.
/// An outstanding capability does not keep the worker alive after shutdown.
pub struct BlockAnnouncements<C: NetworkChain + ?Sized> {
    pub(super) inbox: Weak<Inbox<C>>,
    pub(super) instance: Arc<()>,
}

impl<C: NetworkChain + ?Sized> Clone for BlockAnnouncements<C> {
    fn clone(&self) -> Self {
        Self {
            inbox: self.inbox.clone(),
            instance: Arc::clone(&self.instance),
        }
    }
}

impl<C: NetworkChain + ?Sized> BlockAnnouncements<C> {
    pub(crate) fn enqueue(&self, instance: &Arc<()>, block: C::BlockRef) -> Announcement {
        if !Arc::ptr_eq(&self.instance, instance) {
            return Announcement::WrongNode;
        }
        let Some(inbox) = self.inbox.upgrade() else {
            return Announcement::Stopped;
        };
        if block.original_len() > inbox.options.max_message_bytes {
            return Announcement::TooLarge;
        }
        let message = Arc::new(Notice::Block(block));
        let mut state = inbox.lock();
        if state.stopped {
            return Announcement::Stopped;
        }
        if state.has_announcement {
            return Announcement::Full;
        }
        state.has_announcement = true;
        state.queue.push_back(Work::Announce(message));
        drop(state);
        inbox.ready.notify_one();
        Announcement::Queued
    }
}

/// Outcome of one local transaction relay enqueue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayOutcome {
    Queued,
    Full,
    Stopped,
    TooLarge,
}

/// Capability to route a locally accepted transaction through this Node
/// worker. An outstanding capability does not keep the worker alive after
/// shutdown.
pub struct TxRelay<C: NetworkChain + ?Sized> {
    pub(super) inbox: Weak<Inbox<C>>,
    pub(super) instance: Arc<()>,
}

impl<C: NetworkChain + ?Sized> Clone for TxRelay<C> {
    fn clone(&self) -> Self {
        Self {
            inbox: self.inbox.clone(),
            instance: Arc::clone(&self.instance),
        }
    }
}

impl<C: NetworkChain + ?Sized> TxRelay<C> {
    pub fn belongs_to<N: NodeConfig<Chain = C>>(&self, node: &Node<N>) -> bool {
        Arc::ptr_eq(&self.instance, &node.instance)
    }

    /// Forward one locally accepted transaction to every peer that accepts
    /// transactions. Admission already happened; this only forwards. The
    /// capability dies with its worker: a stopped or dropped worker
    /// refuses the enqueue.
    pub fn enqueue(&self, tx: C::TxRef) -> RelayOutcome {
        let Some(inbox) = self.inbox.upgrade() else {
            return RelayOutcome::Stopped;
        };
        let message = Arc::new(Notice::Tx(tx));
        let bytes = message.retained_size();
        if bytes > inbox.options.max_message_bytes || bytes > inbox.options.max_relay_bytes {
            return RelayOutcome::TooLarge;
        }
        let mut state = inbox.lock();
        if state.stopped {
            return RelayOutcome::Stopped;
        }
        if state.local_txs >= inbox.options.max_relay_messages
            || bytes > inbox.options.max_relay_bytes - state.local_bytes
        {
            return RelayOutcome::Full;
        }
        state.local_txs += 1;
        state.local_bytes += bytes;
        state.queue.push_back(Work::RelayTx(message, bytes));
        drop(state);
        inbox.ready.notify_one();
        RelayOutcome::Queued
    }
}
