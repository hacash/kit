#![forbid(unsafe_code)]

mod handshake;
mod message_codec;
mod peers;
mod workers;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chain::{ChainCodec, ChainConfig};
use node::network::{
    BlockAnnouncements, ExtensionId, NetworkIngress, NetworkOptions, NetworkPolicy,
    NetworkTransport, NoExtension, NodeMessage, PreparedNetwork, SendError, SourceId, TxRelay,
};
use node::{LocalChain, Node, NodeConfig};
use p2p::{Transport, TransportConfig};
use sys::{errc, Error, Rerr, Ret};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};

use handshake::LocalVersion;
use peers::{Peer, PeerBook};
use workers::{Binding, Shared};

#[derive(Clone, Debug)]
pub struct Config {
    pub enable: bool,
    pub listen_ip: IpAddr,
    pub listen_port: u16,
    pub node_name: String,
    pub user_agent: &'static str,
    pub boot_nodes: Vec<String>,
    pub find_nodes: bool,
    pub accept_nodes: bool,
    pub use_stable_nodes: bool,
    pub backbone_peers: usize,
    pub offshoot_peers: usize,
    pub block_queue_cap: usize,
    pub max_ancestor_num: u8,
    pub fast_sync: bool,
    pub sync_window: usize,
    pub sync_max_blocks: u32,
    pub sync_max_bytes: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            enable: true,
            listen_ip: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            listen_port: 3337,
            node_name: String::new(),
            user_agent: "",
            boot_nodes: Vec::new(),
            find_nodes: true,
            accept_nodes: true,
            use_stable_nodes: true,
            backbone_peers: 4,
            offshoot_peers: 200,
            block_queue_cap: 8,
            max_ancestor_num: 80,
            fast_sync: false,
            sync_window: 3,
            sync_max_blocks: 10_000,
            sync_max_bytes: 20 * 1024 * 1024,
        }
    }
}

impl Config {
    /// The legacy queue retains its two-slot minimum. An explicitly smaller
    /// download window is still honored.
    pub fn effective_sync_window(&self) -> usize {
        self.sync_window.min(self.block_queue_cap.max(2))
    }

    fn has_inbound(&self) -> bool {
        self.listen_port != 0
            && self.accept_nodes
            && (self.backbone_peers > 0 || self.offshoot_peers > 0)
    }

    fn has_outbound(&self, stable_nodes_available: bool) -> bool {
        self.backbone_peers > 0 && (!self.boot_nodes.is_empty() || stable_nodes_available)
    }

    fn validate_route(&self, outbound: bool) -> Rerr {
        if self.enable && !self.has_inbound() && !outbound {
            return Err(errc(
                "p2p_config",
                "enabled P2P requires an accepting listener with peer capacity or outbound peers with boot or usable stable nodes",
            ));
        }
        Ok(())
    }

    /// Static configuration check, without reading persistent stable nodes.
    pub fn validate(self, data_dir: Option<&Path>) -> Ret<ValidatedConfig> {
        self.validate_values()?;
        self.validate_route(self.has_outbound(self.use_stable_nodes && data_dir.is_some()))?;
        Ok(ValidatedConfig {
            config: self,
            data_dir: data_dir.map(Path::to_path_buf),
        })
    }

    fn validate_values(&self) -> Rerr {
        if self.user_agent.len() > u8::MAX as usize {
            return Err(errc("p2p_config", "P2P user agent exceeds 255 bytes"));
        }
        if self
            .backbone_peers
            .checked_add(self.offshoot_peers)
            .is_none_or(|n| n > 4096)
        {
            return Err(errc("p2p_config", "P2P peer capacities exceed 4096"));
        }
        if !(1..=8).contains(&self.sync_window) {
            return Err(errc(
                "p2p_config",
                "P2P sync_window must be between 1 and 8",
            ));
        }
        if !(1..=message_codec::MAX_BLOCKS as u32).contains(&self.sync_max_blocks) {
            return Err(errc(
                "p2p_config",
                "P2P sync_max_blocks must be between 1 and 10000",
            ));
        }
        let max_payload = message_codec::max_block_bytes(p2p::MAX_FRAME_BYTES);
        if !(message_codec::LEGACY_MIN_BLOCK_BYTES..=max_payload)
            .contains(&(self.sync_max_bytes as usize))
        {
            return Err(errc(
                "p2p_config",
                format!("P2P sync_max_bytes must be between 65536 and {max_payload}"),
            ));
        }
        for node in &self.boot_nodes {
            if !valid_boot_address(node) {
                return Err(errc(
                    "p2p_config",
                    format!("invalid P2P boot address {node}"),
                ));
            }
        }
        Ok(())
    }
}

/// Statically validated P2P configuration for the chosen storage location.
#[derive(Debug)]
pub struct ValidatedConfig {
    config: Config,
    data_dir: Option<PathBuf>,
}

impl ValidatedConfig {
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Resolve the network configuration and load the stable-node cache before
    /// opening local chain storage. This does not write files or start workers.
    pub fn resolve(self) -> Ret<Option<NetworkPlan>> {
        let Self { config, data_dir } = self;
        if !config.enable {
            return Ok(None);
        }
        let stable_file = data_dir
            .as_deref()
            .filter(|_| config.use_stable_nodes)
            .map(|dir| dir.join("stable.nodes"));
        let seeds = stable_file
            .as_deref()
            .map(peers::read_stable_nodes)
            .unwrap_or_default();
        let outbound = config.has_outbound(!seeds.is_empty());
        config.validate_route(outbound)?;
        Ok(Some(NetworkPlan {
            config,
            data_dir,
            stable_file,
            seeds,
            outbound,
        }))
    }
}

fn valid_boot_address(address: &str) -> bool {
    if let Ok(addr) = address.parse::<SocketAddr>() {
        return addr.port() != 0;
    }
    let Some((host, port)) = address.rsplit_once(':') else {
        return false;
    };
    if !port.parse::<u16>().is_ok_and(|port| port != 0) {
        return false;
    }
    let domain = host.strip_suffix('.').unwrap_or(host);
    !domain.is_empty()
        && domain.len() <= 253
        && domain.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
}

/// Extension kinds are negotiated per session. Kind numbers (101..=255)
/// and their payload encoding are part of the chain's network protocol.
pub trait WireExtension: node::network::ExtensionObject + Sized {
    const TYPES: &'static [(u8, ExtensionId)];
    /// Cheap length for admission before the codec worker serializes the body.
    fn encoded_len(&self) -> usize;
    fn encode(&self) -> sys::Bytes;
    fn decode(kind: u8, body: sys::Bytes) -> Ret<Self>;
}

impl WireExtension for NoExtension {
    const TYPES: &'static [(u8, ExtensionId)] = &[];
    fn encoded_len(&self) -> usize {
        match *self {}
    }
    fn encode(&self) -> sys::Bytes {
        match *self {}
    }
    fn decode(_: u8, _: sys::Bytes) -> Ret<Self> {
        Err(errc("p2p_extension", "extensions disabled"))
    }
}

fn extension_kinds<X: WireExtension>() -> Ret<Vec<u8>> {
    let mut kinds = BTreeSet::new();
    let mut ids = HashSet::new();
    for &(kind, id) in X::TYPES {
        if kind <= 100 || !kinds.insert(kind) || !ids.insert(id.0) {
            return Err(errc(
                "p2p_extension",
                "invalid or duplicate extension mapping",
            ));
        }
    }
    Ok(kinds.into_iter().collect())
}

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
    /// Queue a typed message only for a peer which negotiated its kind.
    pub fn send_extension(&self, peer: SourceId, message: X) -> Result<(), SendError> {
        self.shared
            .try_send(peer, Arc::new(NodeMessage::Ext(message)))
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
    codec: ChainCodec<C>,
    peers: Arc<PeerBook>,
    version: LocalVersion,
    heads: node::HeadChanges,
    outbound: bool,
    transport_config: TransportConfig,
    worker: PreparedNetwork<N>,
    policy: Arc<dyn NetworkPolicy<LocalChain<C, X>>>,
    on_error: Box<dyn Fn(Error) + Send + Sync>,
}

/// Resolved P2P configuration with the cached initial stable peers.
pub struct NetworkPlan {
    config: Config,
    data_dir: Option<PathBuf>,
    stable_file: Option<PathBuf>,
    seeds: BTreeSet<SocketAddr>,
    outbound: bool,
}

impl NetworkPlan {
    /// Prepare local identity and relay capabilities against an opened node,
    /// without listening, dialing, or starting network workers.
    pub fn prepare<C, N, X: WireExtension>(
        self,
        node: Arc<Node<N>>,
        policy: Arc<dyn NetworkPolicy<LocalChain<C, X>>>,
        services: u64,
        on_error: impl Fn(Error) + Send + Sync + 'static,
    ) -> Ret<Prepared<C, N, X>>
    where
        C: ChainConfig + 'static,
        N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
    {
        let Self {
            config,
            data_dir,
            stable_file,
            seeds,
            outbound,
        } = self;
        let codec = node.codec();
        let key = node_key(data_dir.as_deref(), &config.node_name)?;
        let name = if config.node_name.is_empty() {
            format!("hn{}", &encode_hex(&key)[..8])
        } else {
            config.node_name.clone()
        };
        let heads = node.head_changes()?;
        let height = heads.latest().map_or(0, |head| head.parent.height);
        let version = LocalVersion {
            user_agent: config.user_agent,
            key,
            name,
            genesis: codec.identity().1,
            chain_id: codec.identity().0,
            kinds: extension_kinds::<X>()?,
            height,
            listen_port: config.listen_port,
            services: services
                | 1
                | 4
                | if config.listen_port != 0 && config.accept_nodes {
                    2
                } else {
                    0
                },
        };
        let peers = Arc::new(PeerBook::new(key, &config, stable_file, seeds));
        let max_connections = (config.backbone_peers + config.offshoot_peers).max(1) + 1;
        let window = config.effective_sync_window();
        let frame_bytes = p2p::MAX_FRAME_BYTES + p2p::FRAME_HEADER_SIZE;
        let total_payload = window * config.sync_max_bytes as usize;
        let mut transport_config = TransportConfig {
            max_connections,
            ..TransportConfig::default()
        };
        // Decoded input reserves four times the wire payload plus metadata. Its
        // capacity is eight times these raw budgets. Leave space for a control or
        // standalone business message alongside the entire download window.
        transport_config.peer_inbound_bytes = transport_config
            .peer_inbound_bytes
            .max(total_payload.div_ceil(2) + frame_bytes);
        transport_config.inbound_bytes = transport_config
            .inbound_bytes
            .max(transport_config.peer_inbound_bytes + frame_bytes);
        // A legacy peer can have three maximum-sized replies outstanding even if
        // our own configured download window is smaller.
        transport_config.peer_outbound_bytes = transport_config
            .peer_outbound_bytes
            .max(window.max(3) * frame_bytes + frame_bytes);
        transport_config.outbound_bytes = transport_config
            .outbound_bytes
            .max(2 * transport_config.peer_outbound_bytes);
        let mut options = NetworkOptions {
            max_sources: max_connections,
            max_ancestor_num: config.max_ancestor_num,
            fast_sync: config.fast_sync,
            download_window: window,
            download_batch_size: config.sync_max_blocks,
            download_batch_bytes: config.sync_max_bytes,
            ..NetworkOptions::default()
        };
        options.max_source_inbound_bytes = options
            .max_source_inbound_bytes
            .max(total_payload + frame_bytes);
        options.max_inbound_bytes = options
            .max_inbound_bytes
            .max(options.max_source_inbound_bytes + frame_bytes);
        let worker = node.prepare_network(options)?;
        Ok(Prepared {
            config,
            codec,
            peers,
            version,
            heads,
            outbound,
            transport_config,
            worker,
            policy,
            on_error: Box::new(on_error),
        })
    }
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

    pub async fn start(self) -> Ret<Service<C, X>> {
        let Self {
            config,
            codec,
            peers,
            mut version,
            heads,
            outbound,
            transport_config,
            worker,
            policy,
            on_error,
        } = self;
        let listener = if config.listen_port == 0 {
            None
        } else {
            Some(
                TcpListener::bind(SocketAddr::new(config.listen_ip, config.listen_port))
                    .await
                    .map_err(|e| failure("bind P2P listener", e))?,
            )
        };
        let local = listener
            .as_ref()
            .map(TcpListener::local_addr)
            .transpose()
            .map_err(|e| failure("P2P listener address", e))?;
        version.listen_port = local.map_or(0, |addr| addr.port());
        let window = config.effective_sync_window();
        let (transport, inbound) = Transport::with_control_frames(
            tokio::runtime::Handle::current(),
            transport_config.clone(),
            &[1, 2, 18, 19, 20, 22],
            message_codec::MAX_STATUS_LEN,
        )
        .map_err(|e| failure("P2P transport", e))?;
        let shared = Arc::new(Shared::new(
            transport_config,
            transport.sender(),
            codec,
            peers.clone(),
        ));
        let mut worker = match worker.start(shared.clone(), Some(policy)) {
            Ok(worker) => worker,
            Err(error) => {
                let _ = transport.shutdown().await;
                return Err(error);
            }
        };
        let announcements = worker.block_announcements();
        let relay = worker.tx_relay();
        let ingress = worker.ingress();
        let (queue, codecs) = match workers::start(shared.clone(), ingress.clone()) {
            Ok(value) => value,
            Err((error, codecs)) => {
                worker.begin_shutdown();
                let _ = transport.shutdown().await;
                let _ = codecs.join().await;
                let _ = tokio::task::spawn_blocking(move || worker.shutdown()).await;
                return Err(failure("P2P codec workers", error));
            }
        };
        let mut delivery = tokio::spawn(workers::deliver(
            inbound,
            ingress.clone(),
            shared.clone(),
            queue,
        ));
        let (stop, stop_rx) = watch::channel(false);
        sys::notice!(
            "[P2P] started: listener={local:?}, outbound={outbound}, sync_window={window}, sync_max_blocks={}, sync_max_bytes={}",
            config.sync_max_blocks, config.sync_max_bytes
        );
        let supervisor_stop = stop.clone();
        let service_shared = shared.clone();
        let join = tokio::spawn(async move {
            let transport = Arc::new(transport);
            let mut sessions = tokio::spawn(run_sessions(
                config,
                listener,
                transport.clone(),
                shared.clone(),
                version,
                heads,
                stop_rx,
            ));
            let mut worker_check = tokio::time::interval(Duration::from_secs(1));
            let mut delivery_finished = false;
            let result = loop {
                tokio::select! {
                    result = &mut sessions => break result.map_err(|e| failure("P2P sessions", e)).and_then(|r|r),
                    result = &mut delivery => {
                        delivery_finished = true;
                        supervisor_stop.send_replace(true);
                        let _ = sessions.await;
                        break Err(match result {
                            Ok(()) => errc("p2p_service", "P2P delivery stopped unexpectedly"),
                            Err(error) => failure("P2P delivery", error),
                        });
                    }
                    _ = worker_check.tick() => {
                        if codecs.worker_exited() {
                            supervisor_stop.send_replace(true);
                            let _ = sessions.await;
                            break Err(errc("p2p_service", "P2P codec worker stopped unexpectedly"));
                        }
                    }
                }
            };
            if let Err(error) = &result {
                on_error(error.clone());
            }
            shared.peers.stop_saving();
            worker.begin_shutdown();
            let transport_result = match wait_transport(transport).await {
                Ok(transport) => transport
                    .shutdown()
                    .await
                    .map_err(|e| failure("P2P transport shutdown", e)),
                Err(error) => {
                    delivery.abort();
                    Err(error)
                }
            };
            let delivery_result = if delivery_finished {
                Ok(())
            } else {
                delivery
                    .await
                    .map_err(|e| failure("P2P delivery shutdown", e))
            };
            let codec_result = codecs
                .join()
                .await
                .map_err(|e| failure("P2P codec shutdown", e));
            let worker_result = tokio::task::spawn_blocking(move || worker.shutdown())
                .await
                .map_err(|e| failure("P2P node shutdown", e))?;
            sys::notice!("[P2P] stopped");
            result
                .and(transport_result)
                .and(delivery_result)
                .and(codec_result)
                .and(worker_result)
        });
        Ok(Service {
            local,
            outbound,
            stop,
            ingress,
            join: Some(join),
            shared: service_shared,
            announcements,
            relay,
        })
    }
}

async fn wait_transport(mut transport: Arc<Transport>) -> Ret<Transport> {
    // Normal teardown already joined every session-registration job. A
    // panicked manager may have aborted jobs that still need to be dropped.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match Arc::try_unwrap(transport) {
                Ok(transport) => return transport,
                Err(shared) => transport = shared,
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| errc("p2p_shutdown", "transport sessions still alive"))
}

async fn run_sessions<C: ChainConfig + 'static, X: WireExtension>(
    config: Config,
    listener: Option<TcpListener>,
    transport: Arc<Transport>,
    shared: Arc<Shared<C, X>>,
    version: LocalVersion,
    heads: node::HeadChanges,
    mut stop: watch::Receiver<bool>,
) -> Rerr {
    let mut jobs = JoinSet::<Option<String>>::new();
    let mut dialing = HashSet::new();
    let mut attempted = HashMap::<String, Instant>::new();
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    let mut discovery = Instant::now() - Duration::from_secs(60);
    let max_jobs = (config.backbone_peers + config.offshoot_peers).clamp(4, 64);
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            result = jobs.join_next(), if !jobs.is_empty() => {
                match result {
                    Some(Ok(Some(address))) => { dialing.remove(&address); }
                    Some(Err(error)) => {
                        jobs.abort_all();
                        while jobs.join_next().await.is_some() {}
                        return Err(failure("P2P session",error));
                    }
                    _ => {}
                }
            }
            result = accept(&listener), if jobs.len() < max_jobs => {
                let (stream, addr) = match result {
                    Ok(value) => value,
                    Err(error) => {
                        jobs.abort_all();
                        while jobs.join_next().await.is_some() {}
                        return Err(failure("P2P accept", error));
                    }
                };
                let shared = shared.clone();
                let transport = transport.clone();
                let mut version = version.clone();
                version.height = heads.latest().map_or(version.height, |head| head.parent.height);
                let accept = config.accept_nodes;
                jobs.spawn(async move {
                    register(stream, addr, false, accept, &version, &transport, &shared).await;
                    None
                });
            }
            _ = tick.tick() => {
                let find = config.find_nodes && discovery.elapsed() >= Duration::from_secs(60);
                if find { discovery = Instant::now(); }
                for (id, idle, backbone) in shared.peers.clocks() {
                    if idle >= Duration::from_secs(20 * 60) { shared.close(id); continue; }
                    if idle >= Duration::from_secs(5 * 60) { shared.control(id, 18); }
                    if find && backbone { shared.control(id, 20); }
                }
                let (dial_limit, mut candidates) = shared.peers.dial_candidates(&config.boot_nodes);
                let available: HashSet<_> = candidates.iter().map(String::as_str).collect();
                attempted.retain(|addr, time| available.contains(addr.as_str()) || time.elapsed() < Duration::from_secs(30));
                candidates.sort_by_key(|addr| attempted.get(addr).copied());
                for address in candidates {
                    if jobs.len() >= max_jobs || dialing.len() >= dial_limit { break; }
                    if dialing.contains(&address) || attempted.get(&address).is_some_and(|time| time.elapsed() < Duration::from_secs(30)) { continue; }
                    if attempted.len() >= 8192 && !attempted.contains_key(&address) {
                        let oldest = attempted.iter().min_by_key(|(_, time)| **time).map(|(addr, time)| (addr.clone(), *time));
                        let Some((old, time)) = oldest else { break; };
                        if time.elapsed() < Duration::from_secs(30) { break; }
                        attempted.remove(&old);
                    }
                    attempted.insert(address.clone(), Instant::now());
                    dialing.insert(address.clone());
                    let shared = shared.clone();
                    let transport = transport.clone();
                    let mut version = version.clone();
                    version.height = heads.latest().map_or(version.height, |head| head.parent.height);
                    jobs.spawn(async move {
                        if let Ok(Ok(stream)) = tokio::time::timeout(Duration::from_secs(6), TcpStream::connect(&address)).await {
                            if let Ok(addr) = stream.peer_addr() {
                                if !shared.peers.contains(addr) {
                                    register(stream, addr, true, false, &version, &transport, &shared).await;
                                }
                            }
                        }
                        Some(address)
                    });
                }
            }
        }
    }
    jobs.abort_all();
    while jobs.join_next().await.is_some() {}
    Ok(())
}

async fn accept(listener: &Option<TcpListener>) -> std::io::Result<(TcpStream, SocketAddr)> {
    match listener {
        Some(listener) => listener.accept().await,
        None => std::future::pending().await,
    }
}

async fn register<C: ChainConfig + 'static, X: WireExtension>(
    mut stream: TcpStream,
    addr: SocketAddr,
    outbound: bool,
    accept: bool,
    version: &LocalVersion,
    transport: &Transport,
    shared: &Shared<C, X>,
) {
    let Ok(Some(mode)) =
        handshake::exchange(&mut stream, outbound, version, &shared.peers, accept).await
    else {
        return;
    };
    let mut peer_addr = addr;
    if !outbound {
        peer_addr.set_port(mode.listen_port);
    }
    let public = if outbound {
        peers::is_public(addr)
    } else {
        handshake::probe(peer_addr, mode.key).await
    };
    if !public && !outbound {
        peer_addr = addr;
    }
    let registered = shared
        .peers
        .register(Peer::new(&mode, peer_addr, public, outbound), || {
            let mut bound = None;
            let result = transport.register_with(stream, |id| {
                shared.bind(id, Binding::new::<X>(&shared.config, &mode));
                bound = Some(id);
            });
            if let Ok(connection) = result {
                let id = connection.id();
                return Some(id);
            }
            // A stopped transport can fail after binding but before publishing.
            if let Some(id) = bound {
                shared.remove_binding(id);
            }
            None
        });
    if let Some((id, previous)) = registered {
        for previous in previous {
            shared.close(previous);
        }
        sys::notice!("[P2P] connected {peer_addr}");
        if version.listen_port != 0 {
            shared.control(id, 18);
        }
    }
}

fn failure(context: &str, error: impl std::fmt::Display) -> Error {
    errc("p2p_service", format!("{context}: {error}"))
}

fn node_key(dir: Option<&Path>, name: &str) -> Ret<[u8; 16]> {
    let path = dir.map(|dir| dir.join("node.id"));
    if let Some(path) = &path {
        match std::fs::read_to_string(path) {
            Ok(text) => {
                if let Some(key) = decode_key(text.trim()) {
                    return Ok(key);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(failure("read node.id", error)),
        }
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let hash = sys::calculate_hash(format!("{dir:?}-{name}-{nanos}-{}", std::process::id()));
    let key: [u8; 16] = hash[..16].try_into().unwrap();
    if let Some(path) = &path {
        let tmp = path.with_extension("id.tmp");
        std::fs::write(&tmp, encode_hex(&key))
            .and_then(|()| std::fs::rename(&tmp, path))
            .map_err(|error| failure("write node.id", error))?;
    }
    Ok(key)
}

fn encode_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn decode_key(text: &str) -> Option<[u8; 16]> {
    if text.len() != 32 || !text.is_ascii() {
        return None;
    }
    let mut key = [0; 16];
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok()?;
    }
    (key != [0; 16]).then_some(key)
}
