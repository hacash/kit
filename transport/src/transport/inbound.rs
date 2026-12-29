//! Ordered events. A frame owns its byte credits and a close event owns the connection slot.

use runtime::Permit;

use super::flow_control::{Budget, Credit};
use super::{CloseReason, ConnectionId};
use crate::Frame;

#[derive(Debug)]
pub enum InboundEvent {
    Registered {
        id: ConnectionId,
    },
    Message(InboundFrame),
    Closed {
        id: ConnectionId,
        reason: CloseReason,
    },
}

/// Holds the transport's frame and byte budget until dropped or consumed.
#[derive(Debug)]
pub struct InboundFrame {
    pub(super) id: ConnectionId,
    pub(super) frame: Frame,
    pub(super) credit: InboundCredit,
}

/// Owns the budget for an admitted incoming frame.
#[derive(Debug)]
pub struct InboundCredit {
    pub(super) _mount: Credit,
    pub(super) _peer: Credit,
}

impl InboundFrame {
    pub fn connection_id(&self) -> ConnectionId {
        self.id
    }

    pub fn frame(&self) -> &Frame {
        &self.frame
    }

    /// Transfer the body allocation to the consumer and release transport credit.
    pub fn into_frame(self) -> Frame {
        self.frame
    }

    /// Move the allocation while retaining its transport budget independently.
    pub fn into_parts(self) -> (Frame, InboundCredit) {
        (self.frame, self.credit)
    }
}

/// One FIFO stream for connection events and incoming frames.
pub struct Inbound {
    pub(super) receiver: async_channel::Receiver<QueuedInbound>,
}

impl Inbound {
    pub async fn recv(&mut self) -> Option<InboundEvent> {
        self.receiver.recv().await.ok().map(|queued| queued.event)
    }
}

pub(super) struct QueuedInbound {
    pub(super) event: InboundEvent,
    pub(super) _connection_slot: Option<Permit>,
}

#[derive(Clone)]
pub(super) struct Ingress {
    pub(super) events: async_channel::Sender<QueuedInbound>,
    pub(super) budget: Budget,
    pub(super) control: Budget,
}
