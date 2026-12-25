use std::collections::{BTreeSet, HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use p2p::ConnectionId;
use sys::{errf, Ret};

const MAX_DISCOVERED: usize = 4096;
const MAX_ADDRS: usize = 200;

pub(crate) fn read_stable_nodes(path: &Path) -> BTreeSet<SocketAddr> {
    let fresh = std::fs::metadata(path)
        .and_then(|meta| meta.modified())
        .ok()
        .and_then(|time| SystemTime::now().duration_since(time).ok())
        .is_some_and(|age| age < Duration::from_secs(24 * 60 * 60));
    if fresh {
        if let Ok(text) = std::fs::read_to_string(path) {
            return text
                .lines()
                .filter_map(|line| line.parse::<SocketAddr>().ok())
                .filter(|addr| is_public(*addr))
                .take(MAX_DISCOVERED)
                .collect();
        }
    }
    BTreeSet::new()
}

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

struct State {
    peers: HashMap<ConnectionId, Peer>,
    candidates: HashMap<[u8; 16], SocketAddr>,
    seeds: BTreeSet<SocketAddr>,
}

pub(crate) struct PeerBook {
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
            discover: config.find_nodes,
            backbone: config.backbone_peers,
            offshoot: config.offshoot_peers,
            file,
            saving: Mutex::new(()),
            stopping: AtomicBool::new(false),
            state: Mutex::new(State {
                peers: HashMap::new(),
                candidates: HashMap::new(),
                seeds,
            }),
        }
    }

    fn distance(&self, key: &[u8; 16]) -> [u8; 16] {
        std::array::from_fn(|i| {
            let d = self.local[i].abs_diff(key[i]) as u16;
            d.min(256 - d) as u8
        })
    }

    pub fn register(
        &self,
        mut peer: Peer,
        register: impl FnOnce() -> Option<ConnectionId>,
    ) -> Option<(ConnectionId, Vec<ConnectionId>)> {
        let mut state = self.state.lock().expect("peer table");
        // A handshake overrides an unverified address advertisement, even if admission fails.
        state
            .candidates
            .retain(|key, addr| *addr != peer.addr || *key == peer.key);
        if peer.key == self.local {
            return None;
        }
        if state
            .peers
            .values()
            .any(|other| other.addr == peer.addr && other.key != peer.key)
        {
            return None;
        }
        let duplicate = state
            .peers
            .iter()
            .find(|(_, other)| other.key == peer.key || other.addr == peer.addr);
        let replaced = if let Some((&id, other)) = duplicate {
            // Both ends prefer the connection dialed by the smaller key.
            if other.key != peer.key
                || other.outbound == peer.outbound
                || peer.outbound != (self.local < peer.key)
            {
                return None;
            }
            Some(id)
        } else {
            None
        };
        let mut backbone_count = 0;
        let mut offshoot_count = 0;
        let mut far_backbone = None;
        let mut far_offshoot = None;
        for (&id, p) in &state.peers {
            if Some(id) == replaced {
                continue;
            }
            let slot = if p.backbone {
                backbone_count += 1;
                &mut far_backbone
            } else {
                offshoot_count += 1;
                &mut far_offshoot
            };
            let distance = self.distance(&p.key);
            if slot.as_ref().is_none_or(|(_, d)| distance > *d) {
                *slot = Some((id, distance));
            }
        }
        let distance = self.distance(&peer.key);
        let in_backbone = (peer.public || peer.outbound)
            && (backbone_count < self.backbone || far_backbone.is_some_and(|(_, d)| distance < d));
        let demote = if in_backbone && backbone_count >= self.backbone {
            far_backbone.map(|(id, _)| id)
        } else {
            None
        };
        // An inbound displaced backbone can compete for an offshoot slot.
        let offshoot_new = !in_backbone;
        if offshoot_new && peer.outbound {
            return None;
        }
        let mut closing = Vec::new();
        let mut demoted = demote;
        if let Some(id) = demote {
            if state.peers[&id].outbound {
                closing.push(id);
                demoted = None;
            }
        }
        let extra = usize::from(offshoot_new || demoted.is_some());
        if offshoot_count + extra > self.offshoot {
            let newcomer_distance = if offshoot_new {
                distance
            } else {
                self.distance(&state.peers[&demoted.unwrap()].key)
            };
            if let Some((far, d)) = far_offshoot {
                if newcomer_distance < d {
                    closing.push(far);
                } else if let Some(id) = demoted {
                    closing.push(id);
                    demoted = None;
                } else {
                    return None;
                }
            } else if let Some(id) = demoted {
                closing.push(id);
                demoted = None;
            } else {
                return None;
            }
        }
        let id = register()?;
        let before = Self::stable_addresses(&state);
        if let Some(old) = replaced {
            closing.push(old);
        }
        for old in &closing {
            state.peers.remove(old);
        }
        if let Some(old) = demoted {
            state.peers.get_mut(&old).unwrap().backbone = false;
        }
        peer.backbone = in_backbone;
        peer.active = Instant::now();
        if peer.backbone && peer.public && self.discover {
            if !state.candidates.contains_key(&peer.key) && state.candidates.len() >= MAX_DISCOVERED
            {
                if let Some(farthest) = state
                    .candidates
                    .keys()
                    .max_by_key(|key| self.distance(key))
                    .copied()
                {
                    state.candidates.remove(&farthest);
                }
            }
            state.candidates.insert(peer.key, peer.addr);
            state.seeds.remove(&peer.addr);
        }
        state.peers.insert(id, peer);
        self.promote(&mut state);
        let changed = before != Self::stable_addresses(&state);
        drop(state);
        if changed {
            self.save();
        }
        Some((id, closing))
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

    pub fn dial_candidates(&self, boots: &[String]) -> (usize, Vec<String>) {
        let state = self.state.lock().expect("peer table");
        if self.backbone == 0 {
            return (0, Vec::new());
        }
        let backbone: Vec<_> = state.peers.values().filter(|p| p.backbone).collect();
        let farthest = backbone.iter().map(|p| self.distance(&p.key)).max();
        let connected_keys: HashSet<_> = state.peers.values().map(|p| p.key).collect();
        let connected_addrs: HashSet<_> = state.peers.values().map(|p| p.addr).collect();
        let mut known: Vec<_> = state
            .candidates
            .iter()
            .filter(|(key, addr)| {
                !connected_keys.contains(*key)
                    && !connected_addrs.contains(*addr)
                    && (backbone.len() < self.backbone
                        || farthest.is_some_and(|d| self.distance(key) < d))
            })
            .map(|(&key, &addr)| (key, addr))
            .collect();
        known.sort_by_key(|(key, _)| self.distance(key));
        let mut result = Vec::new();
        if backbone.len() < self.backbone {
            result.extend(
                boots
                    .iter()
                    .filter(|addr| {
                        !addr
                            .parse::<SocketAddr>()
                            .is_ok_and(|a| connected_addrs.contains(&a))
                    })
                    .cloned(),
            );
        }
        result.extend(known.into_iter().map(|(_, addr)| addr.to_string()));
        if backbone.len() < self.backbone {
            result.extend(
                state
                    .seeds
                    .iter()
                    .filter(|addr| !connected_addrs.contains(addr))
                    .map(ToString::to_string),
            );
        }
        let mut seen = HashSet::new();
        result.retain(|addr| seen.insert(addr.clone()));
        (
            self.backbone.saturating_sub(backbone.len()).clamp(1, 16),
            result,
        )
    }

    pub fn count(&self) -> usize {
        self.state.lock().expect("peer table").peers.len()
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

    pub fn addresses(&self) -> Vec<u8> {
        let state = self.state.lock().expect("peer table");
        let mut body = vec![0, 0];
        let mut count = 0u16;
        for peer in state
            .peers
            .values()
            .filter(|p| p.backbone)
            .chain(state.peers.values().filter(|p| !p.backbone))
            .filter(|peer| peer.public && is_public(peer.addr))
            .take(100)
        {
            match peer.addr.ip() {
                IpAddr::V4(ip) => {
                    body.push(4);
                    body.extend_from_slice(&ip.octets());
                }
                IpAddr::V6(ip) => {
                    body.push(6);
                    body.extend_from_slice(&ip.octets());
                }
            }
            body.extend_from_slice(&peer.addr.port().to_be_bytes());
            body.extend_from_slice(&peer.key);
            count += 1;
        }
        body[..2].copy_from_slice(&count.to_be_bytes());
        body
    }

    pub fn learn(&self, body: &[u8]) {
        if !self.discover {
            return;
        }
        let Ok(addresses) = decode_addresses(body) else {
            return;
        };
        let mut state = self.state.lock().expect("peer table");
        for (key, addr) in addresses {
            if key == self.local
                || key == [0; 16]
                || !is_public(addr)
                || state
                    .peers
                    .values()
                    .any(|peer| peer.key == key || peer.addr == addr)
                || state.candidates.contains_key(&key)
                || state.candidates.values().any(|a| *a == addr)
            {
                continue;
            }
            if state.candidates.len() >= MAX_DISCOVERED {
                let farthest = state
                    .candidates
                    .keys()
                    .max_by_key(|k| self.distance(k))
                    .copied();
                let Some(farthest) = farthest else {
                    continue;
                };
                if self.distance(&key) >= self.distance(&farthest) {
                    continue;
                }
                state.candidates.remove(&farthest);
            }
            state.candidates.insert(key, addr);
        }
    }

    fn stable_addresses(state: &State) -> BTreeSet<SocketAddr> {
        state
            .peers
            .values()
            .filter(|peer| peer.backbone && peer.public && is_public(peer.addr))
            .map(|peer| peer.addr)
            .collect()
    }

    pub fn stop_saving(&self) {
        let _saving = self.saving.lock().expect("stable peer cache");
        self.stopping.store(true, Ordering::Release);
    }

    fn save(&self) {
        let Some(file) = &self.file else {
            return;
        };
        let _saving = self.saving.lock().expect("stable peer cache");
        if self.stopping.load(Ordering::Acquire) {
            return;
        }
        let addresses = Self::stable_addresses(&self.state.lock().expect("peer table"));
        let mut data = String::new();
        for addr in addresses {
            data.push_str(&format!("{addr}\n"));
        }
        let tmp = file.with_extension("nodes.tmp");
        if let Err(error) = std::fs::write(&tmp, data).and_then(|()| std::fs::rename(&tmp, file)) {
            sys::notice!("[P2P] stable.nodes update failed: {error}");
        }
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

pub(crate) fn is_public(addr: SocketAddr) -> bool {
    if addr.port() == 0 {
        return false;
    }
    match addr.ip() {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            a > 0
                && a < 224
                && !ip.is_private()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && !ip.is_broadcast()
                && !ip.is_documentation()
                && !(a == 100 && (64..=127).contains(&b))
                && !(a == 198 && (b == 18 || b == 19))
                && !(a == 192 && b == 0 && c == 0)
        }
        IpAddr::V6(ip) => {
            let words = ip.segments();
            (words[0] & 0xe000) == 0x2000 && !(words[0] == 0x2001 && words[1] == 0x0db8)
        }
    }
}

fn decode_addresses(body: &[u8]) -> Ret<Vec<([u8; 16], SocketAddr)>> {
    let Some((count, mut rest)) = body.split_first_chunk::<2>() else {
        return Err(errf!("ADDR count missing"));
    };
    let count = u16::from_be_bytes(*count) as usize;
    if count > MAX_ADDRS {
        return Err(errf!("ADDR count too large"));
    }
    let mut addresses = Vec::with_capacity(count);
    for _ in 0..count {
        let Some((&family, remain)) = rest.split_first() else {
            return Err(errf!("ADDR family missing"));
        };
        rest = remain;
        let ip = match family {
            4 => {
                let Some((ip, tail)) = rest.split_first_chunk::<4>() else {
                    return Err(errf!("ADDR truncated"));
                };
                rest = tail;
                IpAddr::from(*ip)
            }
            6 => {
                let Some((ip, tail)) = rest.split_first_chunk::<16>() else {
                    return Err(errf!("ADDR truncated"));
                };
                rest = tail;
                IpAddr::from(*ip)
            }
            _ => return Err(errf!("ADDR invalid family")),
        };
        let Some((port, tail)) = rest.split_first_chunk::<2>() else {
            return Err(errf!("ADDR port missing"));
        };
        let Some((key, tail)) = tail.split_first_chunk::<16>() else {
            return Err(errf!("ADDR key missing"));
        };
        rest = tail;
        addresses.push((*key, SocketAddr::new(ip, u16::from_be_bytes(*port))));
    }
    if !rest.is_empty() {
        return Err(errf!("ADDR trailing bytes"));
    }
    Ok(addresses)
}
