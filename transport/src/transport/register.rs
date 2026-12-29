//! Reserve a slot, bind application state, publish registration and spawn the socket
//! task in that order.

use super::flow_control::Budget;
use super::{
    CloseReason, Connection, ConnectionId, InboundEvent, Peer, QueuedInbound, RegisterError,
    Session, Transport,
};
use futures::{channel::oneshot, FutureExt, StreamExt};
use runtime::TcpStream;

impl Transport {
    /// Hand over an already-handshaken stream registered on the mount's runtime.
    pub fn register(&self, stream: TcpStream) -> Result<Connection, RegisterError> {
        self.register_with(stream, |_| {})
    }

    /// Bind application state to the connection ID before publishing Registered
    /// and before starting socket I/O. The callback runs synchronously.
    pub fn register_with(
        &self,
        stream: TcpStream,
        bind: impl FnOnce(ConnectionId),
    ) -> Result<Connection, RegisterError> {
        if self.ingress.events.is_closed() {
            return Err(RegisterError::Closed);
        }
        let slot = self.slots.try_acquire(1).ok_or(RegisterError::AtCapacity)?;
        let id = ConnectionId::allocate()?;
        let (send, outbound) = async_channel::unbounded();
        let disconnected = super::Stop::new();
        let (status, closed) = oneshot::channel();
        let peer = Peer {
            send,
            stop: disconnected.clone(),
            budget: Budget::new(
                self.state.config.peer_outbound_frames,
                self.state.config.peer_outbound_bytes,
            ),
            control: self.state.control.peer(),
        };
        bind(id);
        self.state
            .connections
            .write()
            .expect("transport connections")
            .insert(id, peer);
        if self
            .ingress
            .events
            .try_send(QueuedInbound {
                event: InboundEvent::Registered { id },
                _connection_slot: None,
            })
            .is_err()
        {
            self.state
                .connections
                .write()
                .expect("transport connections")
                .remove(&id);
            return Err(RegisterError::Closed);
        }
        let session = Session {
            id,
            runtime: self.runtime.clone(),
            state: self.state.clone(),
            ingress: self.ingress.clone(),
            slot: Some(slot),
            status: Some(status),
            reason: CloseReason::TaskAborted,
        };
        let stopping = self.state.stopping.clone();
        let mut tasks = self.tasks.lock().expect("transport tasks");
        while let Some(Some(result)) = tasks.tasks.next().now_or_never() {
            tasks.record(result);
        }
        tasks.tasks.push(
            self.runtime
                .spawn(session.run(stream, outbound, disconnected, stopping)),
        );
        Ok(Connection {
            id,
            closed: closed.shared(),
        })
    }
}
