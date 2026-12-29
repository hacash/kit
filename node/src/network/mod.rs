//! Messaging for Hacash and compatible sidechains and L2s. Each Node serves
//! one chain with single-parent blocks and a selected canonical head.
//!
//! * [`Message`] describes the object and its scheduling and deduplication hints.
//! * [`MessageCodec`] translates business payloads for a session. An in-memory
//!   adapter may deliver objects directly, preserving chain-instance ownership.
//! * [`NodeHandler`] receives lifecycle and message callbacks on [`NetworkIngress`].
//! * [`Network`] sends to one source or selects recipients for a [`Broadcast`].
//!
//! Node owns chain identity checks, request lifetimes, synchronization and
//! admission. The adapter owns connections, reply matching and per-source knowledge.
//! [`SourceId`] names one local session. [`Pending`] and [`ReplyOnce`] keep
//! transport identifiers private. Use [`NetworkPolicy`] for
//! transaction admission and negotiated extensions.

mod attach;
mod options;
mod worker;
pub use options::NetworkOptions;
pub use worker::{NetworkWorker, PreparedNetwork};

mod inbox;
mod interface;
mod message;
mod relay;
mod request;
pub use request::{NetworkError, Pending, ReplyOnce, RequestError, Response};
pub mod payload;
mod router;
mod status;
mod transactions;

use std::thread::{self};
use std::time::Duration;

use chain::TxPrecheck;
pub use inbox::NetworkIngress;
use inbox::{Inbound, Inbox, Incoming, Work};
pub use interface::{
    BlockObject, Decoded, ExtensionObject, Message, MessageCodec, MessageTypes, Network,
    NetworkChain, NetworkPolicy, NodeHandler, TxObject,
};
pub use message::{
    Answer, Broadcast, DedupKey, ExtensionId, Failure, HistoryCapabilities, IngressError,
    IngressLease, Notice, PeerCapabilities, PeerInfo, Priority, Query, SendError, SourceId, Status,
};
pub use relay::{BlockAnnouncements, RelayOutcome, TxRelay};
use sys::Ret;

pub enum NoExtension {}

impl ExtensionObject for NoExtension {
    fn id(&self) -> ExtensionId {
        match *self {}
    }

    fn retained_size(&self) -> usize {
        match *self {}
    }
}

impl<C: NetworkChain + ?Sized, F> NetworkPolicy<C> for F
where
    F: Fn(&C::TxRef, TxPrecheck) -> Ret<bool> + Send + Sync,
{
    fn admit_tx(&self, tx: &C::TxRef, checked: TxPrecheck) -> Ret<bool> {
        self(tx, checked)
    }
}
