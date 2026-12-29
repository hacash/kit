//! Start the routing thread, publish its ingress handle and unregister it on shutdown.

use super::inbox::Inbox;
use super::{
    router, thread, BlockAnnouncements, Network, NetworkChain, NetworkIngress, NetworkPolicy,
    TxRelay,
};
use crate::{Node, NodeConfig};
use std::sync::Arc;
use std::thread::JoinHandle;
use sys::{errc, Ret};

/// Owns the Node worker and signals shutdown on drop.
pub struct NetworkWorker<C: NetworkChain + ?Sized> {
    ingress: NetworkIngress<C>,
    transport: Arc<dyn Network<C>>,
    join: Option<JoinHandle<()>>,
    instance: Arc<()>,
}

impl<C: NetworkChain + ?Sized> NetworkWorker<C> {
    pub fn network(&self) -> &dyn Network<C> {
        self.transport.as_ref()
    }

    pub fn ingress(&self) -> NetworkIngress<C> {
        self.ingress.clone()
    }

    pub fn block_announcements(&self) -> BlockAnnouncements<C> {
        BlockAnnouncements {
            inbox: Arc::downgrade(&self.ingress.inbox),
            instance: Arc::clone(&self.instance),
        }
    }

    /// Capability to forward locally accepted transactions to the peers
    /// that accept transactions. This is the outbound half of a relay:
    /// admission stays in [crate::transactions]; the worker only forwards
    /// and records the knowledge so a peer echo never re-admits.
    pub fn tx_relay(&self) -> TxRelay<C> {
        TxRelay {
            inbox: Arc::downgrade(&self.ingress.inbox),
            instance: Arc::clone(&self.instance),
        }
    }

    pub fn begin_shutdown(&self) {
        for source in self.ingress.inbox.stop() {
            self.transport.disconnect(source);
        }
    }

    pub fn shutdown(&mut self) -> Ret<()> {
        self.begin_shutdown();
        if let Some(join) = self.join.take() {
            join.join()
                .map_err(|_| errc("node_network_worker", "network worker panicked"))?;
        }
        Ok(())
    }
}

impl<C: NetworkChain + ?Sized> Drop for NetworkWorker<C> {
    fn drop(&mut self) {
        self.begin_shutdown();
    }
}

/// Owns the prepared network inbox until it is transferred to the worker.
pub struct PreparedNetwork<N: NodeConfig>
where
    N::Chain: NetworkChain,
{
    pub(super) node: Arc<Node<N>>,
    pub(super) inbox: Arc<Inbox<N::Chain>>,
}

impl<N> PreparedNetwork<N>
where
    N: NodeConfig + 'static,
    N::Chain: NetworkChain + 'static,
{
    pub fn block_announcements(&self) -> BlockAnnouncements<N::Chain> {
        BlockAnnouncements {
            inbox: Arc::downgrade(&self.inbox),
            instance: Arc::clone(&self.node.instance),
        }
    }

    pub fn tx_relay(&self) -> TxRelay<N::Chain> {
        TxRelay {
            inbox: Arc::downgrade(&self.inbox),
            instance: Arc::clone(&self.node.instance),
        }
    }

    pub fn start(
        self,
        transport: Arc<dyn Network<N::Chain>>,
        policy: Option<Arc<dyn NetworkPolicy<N::Chain>>>,
    ) -> Ret<NetworkWorker<N::Chain>> {
        let Self { node, inbox } = self;
        let registration = NetworkRegistration::register(&node, &inbox)?;
        let instance = Arc::clone(&node.instance);
        let outgoing = Arc::clone(&transport);
        let join = thread::Builder::new()
            .name("node-network".to_owned())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    router::run(
                        &registration.node,
                        &registration.inbox,
                        outgoing.as_ref(),
                        policy.as_deref(),
                    )
                }));
                if let Err(panic) = result {
                    registration
                        .node
                        .report_failure(errc("node_network_worker", "network worker panicked"));
                    std::panic::resume_unwind(panic);
                }
            })
            .map_err(|error| errc("node_network_worker", error.to_string()))?;
        Ok(NetworkWorker {
            ingress: NetworkIngress::new(inbox),
            transport,
            join: Some(join),
            instance,
        })
    }
}

/// Keeps the inbox registered for the worker lifetime, including a failed spawn.
struct NetworkRegistration<N: NodeConfig>
where
    N::Chain: NetworkChain,
{
    node: Arc<Node<N>>,
    inbox: Arc<Inbox<N::Chain>>,
}

impl<N: NodeConfig> NetworkRegistration<N>
where
    N::Chain: NetworkChain,
{
    fn register(node: &Arc<Node<N>>, inbox: &Arc<Inbox<N::Chain>>) -> Ret<Self>
    where
        N::Chain: 'static,
    {
        let mut active = node.network_progress.lock().expect("network registration");
        if active.is_some() {
            return Err(errc(
                "node_network_active",
                "node already has an active network worker",
            ));
        }
        let weak = Arc::downgrade(inbox);
        let wake = Arc::new(move || {
            if let Some(inbox) = weak.upgrade() {
                inbox.check_orphans();
            }
        });
        inbox
            .progress
            .lock()
            .expect("network progress")
            .check_orphans = Some(wake);
        *active = Some(Arc::clone(&inbox.progress));
        Ok(Self {
            node: Arc::clone(node),
            inbox: Arc::clone(inbox),
        })
    }
}

impl<N: NodeConfig> Drop for NetworkRegistration<N>
where
    N::Chain: NetworkChain,
{
    fn drop(&mut self) {
        self.inbox.stop_admission();
        *self
            .node
            .network_progress
            .lock()
            .expect("network registration") = None;
    }
}
