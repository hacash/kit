//! Nonblocking send path. Credits follow the queued body until the socket write completes.

use std::fmt;
use std::sync::{Arc, TryLockError};

use super::flow_control::Credit;
use super::{ConnectionId, Shared};
use crate::{Frame, FRAME_HEADER_SIZE};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendError {
    Full,
    Closed,
    TooLarge,
    UnknownConnection,
}

impl fmt::Display for SendError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Full => "transport send capacity is exhausted",
            Self::Closed => "transport or connection is closing",
            Self::TooLarge => "outbound frame exceeds the configured frame size",
            Self::UnknownConnection => "connection is not registered on this transport",
        })
    }
}

impl std::error::Error for SendError {}

pub(super) struct QueuedOutbound {
    pub(super) kind: u8,
    pub(super) length: usize,
    pub(super) body: Box<dyn AsRef<[u8]> + Send + Sync>,
    pub(super) _mount_credit: Credit,
    pub(super) _peer_credit: Credit,
}

/// Cloneable capability to enqueue messages or disconnect a connection.
#[derive(Clone)]
pub struct TransportSender {
    pub(super) state: Arc<Shared>,
}

impl TransportSender {
    /// Enqueue an owned frame without waiting for capacity or a socket write.
    pub fn try_send(&self, id: ConnectionId, frame: Frame) -> Result<(), SendError> {
        self.try_send_body(id, frame.kind, frame.body)
    }

    /// Enqueue an immutable body without copying it. Pass a cheaply cloned
    /// owning byte buffer to share a broadcast payload across connections.
    pub fn try_send_body(
        &self,
        id: ConnectionId,
        kind: u8,
        body: impl AsRef<[u8]> + Send + Sync + 'static,
    ) -> Result<(), SendError> {
        let length = body.as_ref().len();
        if length > self.state.config.max_frame_bytes {
            return Err(SendError::TooLarge);
        }
        if self.state.stopping.is_closed() {
            return Err(SendError::Closed);
        }
        let (send, budget) = {
            let connections = match self.state.connections.try_read() {
                Ok(connections) => connections,
                Err(TryLockError::WouldBlock) => return Err(SendError::Full),
                Err(TryLockError::Poisoned(_)) => return Err(SendError::Closed),
            };
            let peer = connections.get(&id).ok_or(SendError::UnknownConnection)?;
            if peer.stop.is_closed() || self.state.stopping.is_closed() {
                return Err(SendError::Closed);
            }
            let budget = if self.state.control.contains(kind, length) {
                &peer.control
            } else {
                &peer.budget
            };
            (peer.send.clone(), budget.clone())
        };
        let bytes = (length + FRAME_HEADER_SIZE) as u32;
        let peer_credit = budget.try_acquire(bytes).ok_or(SendError::Full)?;
        let budget = if self.state.control.contains(kind, length) {
            &self.state.control.outbound
        } else {
            &self.state.outbound
        };
        let mount_credit = budget.try_acquire(bytes).ok_or(SendError::Full)?;
        send.try_send(QueuedOutbound {
            kind,
            length,
            body: Box::new(body),
            _mount_credit: mount_credit,
            _peer_credit: peer_credit,
        })
        .map_err(|_| SendError::Closed)
    }

    /// Request connection-local cancellation. The ordered Closed event follows.
    pub fn disconnect(&self, id: ConnectionId) -> bool {
        let connections = self
            .state
            .connections
            .read()
            .expect("transport connections");
        if let Some(peer) = connections.get(&id) {
            return peer.stop.close();
        }
        false
    }
}
