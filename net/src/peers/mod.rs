//! Register peers, maintain the backbone and expose active connection snapshots.

use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use transport::ConnectionId;

mod admission;
mod candidates;
mod discovery;

pub(crate) use discovery::{is_public, read_stable_nodes};

pub(crate) struct Peer {
    pub key: [u8; 16],
    pub addr: SocketAddr,
    pub public: bool,
    pub outbound: bool,
    name: String,
    connected: Instant,
    active: Instant,
    backbone: bool,
}

struct Ban {
    addr: SocketAddr,
    since: Instant,
    duration: Duration,
}

struct State {
    bans: HashMap<[u8; 16], Ban>,
    peers: HashMap<ConnectionId, Peer>,
    candidates: candidates::Candidates,
    seeds: BTreeSet<SocketAddr>,
}

pub(crate) struct PeerBook {
    pub(crate) quiet: bool,
    local: [u8; 16],
    discover: bool,
    backbone: usize,
    offshoot: usize,
    file: Option<PathBuf>,
    saving: Mutex<()>,
    stopping: AtomicBool,
    state: Mutex<State>,
}

impl PeerBook {
    pub fn new(
        local: [u8; 16],
        config: &crate::Config,
        file: Option<PathBuf>,
        seeds: BTreeSet<SocketAddr>,
    ) -> Self {
        Self {
            local,
            quiet: false,
            discover: config.find_nodes,
            backbone: config.backbone_peers,
            offshoot: config.offshoot_peers,
            file,
            saving: Mutex::new(()),
            stopping: AtomicBool::new(false),
            state: Mutex::new(State {
                bans: HashMap::new(),
                peers: HashMap::new(),
                candidates: Default::default(),
                seeds,
            }),
        }
    }

    /// Only the negotiated peer identity is banned. Unrelated nodes behind
    /// the same NAT remain eligible. Deadlines use the monotonic clock.
    pub fn ban(&self, id: ConnectionId, duration: Duration) {
        let mut state = self.state.lock().expect("peer table");
        let Some(peer) = state.peers.get(&id) else {
            return;
        };
        let (key, addr) = (peer.key, peer.addr);
        state
            .bans
            .retain(|_, ban| ban.since.elapsed() < ban.duration);
        if !duration.is_zero() {
            state.bans.insert(
                key,
                Ban {
                    addr,
                    since: Instant::now(),
                    duration,
                },
            );
        }
    }

    pub fn retire(&self, id: ConnectionId) {
        let mut state = self.state.lock().expect("peer table");
        let before = Self::stable_addresses(&state);
        if state.peers.remove(&id).is_none() {
            return;
        }
        self.promote(&mut state);
        let changed = before != Self::stable_addresses(&state);
        drop(state);
        if changed {
            self.save();
        }
    }

    fn promote(&self, state: &mut State) {
        while state.peers.values().filter(|p| p.backbone).count() < self.backbone {
            let next = state
                .peers
                .iter()
                .filter(|(_, p)| !p.backbone && p.public)
                .min_by_key(|(_, p)| self.distance(&p.key))
                .map(|(&id, _)| id);
            let Some(next) = next else {
                break;
            };
            state.peers.get_mut(&next).unwrap().backbone = true;
        }
    }

    pub fn touch(&self, id: ConnectionId) {
        if let Some(peer) = self.state.lock().expect("peer table").peers.get_mut(&id) {
            peer.active = Instant::now();
        }
    }

    pub fn contains(&self, addr: SocketAddr) -> bool {
        self.state
            .lock()
            .expect("peer table")
            .peers
            .values()
            .any(|peer| peer.addr == addr)
    }

    pub fn connection_counts(&self) -> (usize, usize) {
        let state = self.state.lock().expect("peer table");
        let public = state.peers.values().filter(|peer| peer.public).count();
        (public, state.peers.len() - public)
    }

    pub fn count(&self) -> usize {
        self.state.lock().expect("peer table").peers.len()
    }

    pub fn name(&self, id: ConnectionId) -> Option<String> {
        self.state
            .lock()
            .expect("peer table")
            .peers
            .get(&id)
            .map(|p| p.name.clone())
    }

    pub fn snapshot(&self) -> Vec<node::network::PeerInfo> {
        use node::network::{PeerInfo, SourceId};
        let state = self.state.lock().expect("peer table");
        let now = Instant::now();
        state
            .peers
            .iter()
            .map(|(id, p)| PeerInfo {
                source: SourceId(id.get()),
                name: p.name.clone(),
                address: p.public.then_some(p.addr),
                outbound: p.outbound,
                backbone: p.backbone,
                connected: now.duration_since(p.connected),
                idle: now.duration_since(p.active),
            })
            .collect()
    }

    pub fn clocks(&self) -> Vec<(ConnectionId, Duration, bool)> {
        self.state
            .lock()
            .expect("peer table")
            .peers
            .iter()
            .map(|(&id, peer)| (id, peer.active.elapsed(), peer.backbone))
            .collect()
    }
}

impl Peer {
    pub fn new(
        mode: &crate::handshake::PeerVersion,
        addr: SocketAddr,
        public: bool,
        outbound: bool,
    ) -> Self {
        Self {
            key: mode.key,
            name: String::from_utf8_lossy(&mode.name)
                .trim_matches(|c: char| c.is_whitespace() || c == '\0')
                .chars()
                .filter(|c| !c.is_control())
                .collect(),
            connected: Instant::now(),
            addr,
            public,
            outbound,
            backbone: false,
            active: Instant::now(),
        }
    }
}
