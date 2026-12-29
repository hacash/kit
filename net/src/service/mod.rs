//! Prepare resources, launch the transport and join each worker during shutdown.

use std::net::SocketAddr;
use std::sync::Arc;

use chain::ChainConfig;
use node::network::{
    BlockAnnouncements, Network, NetworkIngress, NetworkPolicy, NoExtension, Notice,
    PreparedNetwork, SendError, SourceId, TxRelay,
};
use node::{LocalChain, NodeConfig};
use p2p::TransportConfig;
use sys::{Error, Rerr};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::handshake::LocalVersion;
use crate::peers::PeerBook;
use crate::workers::Shared;
use crate::{failure, Config, WireExtension};

mod prepare;
mod start;

pub struct Service<C: ChainConfig + 'static, X: WireExtension = NoExtension> {
    local: Option<SocketAddr>,
    outbound: bool,
    stop: watch::Sender<bool>,
    ingress: NetworkIngress<LocalChain<C, X>>,
    shared: Arc<Shared<C, X>>,
    join: Option<JoinHandle<Rerr>>,
    announcements: BlockAnnouncements<LocalChain<C, X>>,
    relay: TxRelay<LocalChain<C, X>>,
}

impl<C: ChainConfig + 'static, X: WireExtension> Service<C, X> {
    /// Session operations, including disconnect and timed bans by source.
    pub fn network(&self) -> &dyn Network<LocalChain<C, X>> {
        self.shared.as_ref()
    }

    /// Queue a typed message only for a peer which negotiated its kind.
    pub fn send_extension(&self, peer: SourceId, message: X) -> Result<(), SendError> {
        self.shared.send(peer, Arc::new(Notice::Ext(message)))
    }

    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local
    }
    pub fn has_outbound(&self) -> bool {
        self.outbound
    }
    pub fn is_active(&self) -> bool {
        self.local.is_some() || self.outbound
    }

    pub fn block_announcements(&self) -> BlockAnnouncements<LocalChain<C, X>> {
        self.announcements.clone()
    }

    pub fn tx_relay(&self) -> TxRelay<LocalChain<C, X>> {
        self.relay.clone()
    }

    pub fn stop(&self) {
        self.ingress.stop_admission();
        self.stop.send_replace(true);
    }

    pub async fn shutdown(mut self) -> Rerr {
        self.stop();
        match self.join.take() {
            Some(join) => join.await.map_err(|e| failure("network service", e))?,
            None => Ok(()),
        }
    }
}

impl<C: ChainConfig + 'static, X: WireExtension> Drop for Service<C, X> {
    fn drop(&mut self) {
        self.stop();
    }
}

pub struct Prepared<C, N, X: WireExtension = NoExtension>
where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
{
    config: Config,
    protocol: crate::message_codec::WireProtocol<C>,
    peers: Arc<PeerBook>,
    version: LocalVersion,
    outbound: bool,
    transport_config: TransportConfig,
    worker: PreparedNetwork<N>,
    policy: Arc<dyn NetworkPolicy<LocalChain<C, X>>>,
    on_error: Box<dyn Fn(Error) + Send + Sync>,
}

impl<C, N, X: WireExtension> Prepared<C, N, X>
where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
{
    pub fn block_announcements(&self) -> BlockAnnouncements<LocalChain<C, X>> {
        self.worker.block_announcements()
    }

    pub fn tx_relay(&self) -> TxRelay<LocalChain<C, X>> {
        self.worker.tx_relay()
    }

    pub fn peer_count(&self) -> impl Fn() -> usize + Send + Sync + 'static {
        let peers = Arc::downgrade(&self.peers);
        move || peers.upgrade().map_or(0, |book| book.count())
    }

    pub fn peer_list(&self) -> impl Fn() -> Vec<node::network::PeerInfo> + Send + Sync + 'static {
        let peers = Arc::downgrade(&self.peers);
        move || {
            peers
                .upgrade()
                .map_or_else(Vec::new, |book| book.snapshot())
        }
    }
}
