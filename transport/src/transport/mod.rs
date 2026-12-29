//! Mount and registration lifecycle. Start at [`Transport::register_with`].
//! Publish Registered before spawning the session, then drain tasks at shutdown.

mod flow_control;
mod lifecycle;
use flow_control::{Budget, ControlBudget};
mod config;
mod inbound;
mod outbound;
mod session;

mod connection;
mod register;
pub use connection::{Connection, ConnectionId, RegisterError};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use futures::stream::FuturesUnordered;
use runtime::{JoinError, JoinHandle, Runtime, Semaphore};

pub use config::{ConfigError, TransportConfig};
pub use inbound::{Inbound, InboundCredit, InboundEvent, InboundFrame};
pub use outbound::{SendError, TransportSender};
pub use session::CloseReason;

use inbound::{Ingress, QueuedInbound};
use outbound::QueuedOutbound;
use session::Session;

/// A mount of the transport on a runtime managed by its caller.
pub struct Transport {
    runtime: Runtime,
    state: Arc<Shared>,
    ingress: Ingress,
    slots: Semaphore,
    tasks: Mutex<SessionTasks>,
}

/// Closing the channel wakes every session observing this signal.
#[derive(Clone)]
struct Stop {
    sender: async_channel::Sender<()>,
    receiver: async_channel::Receiver<()>,
}

impl Stop {
    fn new() -> Self {
        let (sender, receiver) = async_channel::bounded(1);
        Self { sender, receiver }
    }

    fn close(&self) -> bool {
        self.sender.close()
    }

    fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    async fn wait(&self) {
        let _ = self.receiver.recv().await;
    }
}

struct Shared {
    config: TransportConfig,
    connections: RwLock<HashMap<ConnectionId, Peer>>,
    outbound: Budget,
    control: ControlBudget,
    stopping: Stop,
}

struct Peer {
    send: async_channel::Sender<QueuedOutbound>,
    stop: Stop,
    budget: Budget,
    control: Budget,
}

#[derive(Default)]
struct SessionTasks {
    tasks: FuturesUnordered<JoinHandle<()>>,
    first_error: Option<JoinError>,
}

impl SessionTasks {
    fn record(&mut self, result: Result<(), JoinError>) {
        if self.first_error.is_none() {
            self.first_error = result.err();
        }
    }
}
