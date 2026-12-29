//! Connection identity, registration errors and direct close notification.

use super::CloseReason;
use futures::{channel::oneshot, future::Shared};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegisterError {
    Closed,
    AtCapacity,
    IdExhausted,
}

impl fmt::Display for RegisterError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Closed => "transport ingress is closed",
            Self::AtCapacity => "transport connection capacity is exhausted",
            Self::IdExhausted => "connection ID range is exhausted",
        })
    }
}

impl std::error::Error for RegisterError {}

/// A process-wide identifier for a specific connection instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ConnectionId(u64);

impl ConnectionId {
    /// Convert a routing identifier previously issued by this library.
    pub const fn from_raw(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub(super) fn allocate() -> Result<Self, RegisterError> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map(Self)
            .map_err(|_| RegisterError::IdExhausted)
    }
}

/// A connection registration with optional direct observation of its exit.
pub struct Connection {
    pub(super) id: ConnectionId,
    pub(super) closed: Shared<oneshot::Receiver<CloseReason>>,
}

impl Connection {
    pub fn id(&self) -> ConnectionId {
        self.id
    }

    /// Ingress consumers should use the ordered event stream for lifecycle events.
    pub async fn closed(&self) -> CloseReason {
        self.closed
            .clone()
            .await
            .unwrap_or(CloseReason::TaskAborted)
    }
}
