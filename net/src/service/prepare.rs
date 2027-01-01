//! Convert a validated network plan into a configured transport, peer book and prepared Node worker.

use std::path::Path;
use std::sync::Arc;

use chain::ChainConfig;
use node::network::{NetworkOptions, NetworkPolicy};
use node::{LocalChain, Node, NodeConfig};
use sys::{Error, Ret};
use transport::TransportConfig;

use super::Prepared;
use crate::handshake::LocalVersion;
use crate::peers::PeerBook;
use crate::{extension_kinds, failure, NetworkPlan, WireExtension};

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
            quiet,
            config,
            data_dir,
            stable_file,
            seeds,
            outbound,
        } = self;
        let protocol = crate::message_codec::WireProtocol::for_node(node.as_ref())?;
        let key = node_key(data_dir.as_deref(), &config.node_name)?;
        let name = if config.node_name.is_empty() {
            format!("hn{}", &encode_hex(&key)[..8])
        } else {
            config.node_name.clone()
        };
        let heads = protocol.heads();
        let height = heads.latest().map_or(0, |head| head.parent.height);
        let version = LocalVersion {
            user_agent: config.user_agent,
            key,
            name,
            genesis: protocol.identity().1,
            chain_id: protocol.identity().0,
            kinds: extension_kinds::<X>()?,
            height,
            listen_port: config.listen_port,
            services: services
                | crate::message_codec::SYNC_SERVICE
                | 1
                | 4
                | if config.listen_port != 0 && config.accept_nodes {
                    2
                } else {
                    0
                },
        };
        let mut peers = PeerBook::new(key, &config, stable_file, seeds);
        peers.quiet = quiet;
        let peers = Arc::new(peers);
        let max_connections = (config.backbone_peers + config.offshoot_peers).max(1) + 1;
        let window = config.effective_sync_window();
        let frame_bytes = transport::MAX_FRAME_BYTES + transport::FRAME_HEADER_SIZE;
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
            fast_sync: config.fast_sync,
            download_window: window,
            download_batch_size: config.sync_max_blocks,
            download_batch_bytes: config.sync_max_bytes,
            serve_max_blocks: config.serve_max_blocks,
            serve_max_bytes: config.serve_max_bytes,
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
            protocol,
            peers,
            version,
            outbound,
            transport_config,
            worker,
            policy,
            on_error: Box::new(on_error),
        })
    }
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
