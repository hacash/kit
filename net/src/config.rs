//! Validate resource bounds before resolving boot peers and stable addresses.

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use sys::{errc, Rerr, Ret};

use crate::{message_codec, peers};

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
    pub fast_sync: bool,
    pub sync_window: usize,
    pub sync_max_blocks: u32,
    pub sync_max_bytes: u32,
    pub serve_max_blocks: u32,
    pub serve_max_bytes: u32,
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
            fast_sync: false,
            sync_window: 3,
            sync_max_blocks: 10_000,
            sync_max_bytes: 20 * 1024 * 1024,
            serve_max_blocks: 10_000,
            serve_max_bytes: 20 * 1024 * 1024,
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
            quiet: false,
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
        for (key, n) in [
            ("sync_max_blocks", self.sync_max_blocks),
            ("serve_max_blocks", self.serve_max_blocks),
        ] {
            if n == 0 {
                return Err(errc("p2p_config", format!("P2P {key} must be positive")));
            }
        }
        let max_payload = message_codec::max_block_bytes(transport::MAX_FRAME_BYTES);
        for (key, n) in [
            ("sync_max_bytes", self.sync_max_bytes),
            ("serve_max_bytes", self.serve_max_bytes),
        ] {
            if !(message_codec::MIN_BLOCK_REPLY_BYTES..=max_payload).contains(&(n as usize)) {
                return Err(errc(
                    "p2p_config",
                    format!("P2P {key} must be between 65536 and {max_payload}"),
                ));
            }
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
    quiet: bool,
    config: Config,
    data_dir: Option<PathBuf>,
}

impl ValidatedConfig {
    /// Silence routine network messages for this node only.
    pub fn with_quiet(mut self, quiet: bool) -> Self {
        self.quiet = quiet;
        self
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Resolve the network configuration and load the stable-node cache before
    /// opening local chain storage. This does not write files or start workers.
    pub fn resolve(self) -> Ret<Option<NetworkPlan>> {
        let Self {
            config,
            data_dir,
            quiet,
        } = self;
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
            quiet,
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

/// Resolved P2P configuration with the cached initial stable peers.
pub struct NetworkPlan {
    pub(super) quiet: bool,
    pub(super) config: Config,
    pub(super) data_dir: Option<PathBuf>,
    pub(super) stable_file: Option<PathBuf>,
    pub(super) seeds: BTreeSet<SocketAddr>,
    pub(super) outbound: bool,
}
