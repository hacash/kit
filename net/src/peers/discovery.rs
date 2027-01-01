//! Select outbound candidates and exchange and persist public addresses.

use std::collections::{BTreeSet, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use sys::{errf, Ret};

use super::candidates::MAX_DISCOVERED;
use super::{PeerBook, State};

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

impl PeerBook {
    pub fn dial_candidates(&self, boots: &[String]) -> (usize, Vec<String>) {
        let mut state = self.state.lock().expect("peer table");
        if self.backbone == 0 {
            return (0, Vec::new());
        }
        let mut backbone = 0;
        let mut farthest = None;
        let mut connected_keys = HashSet::with_capacity(state.peers.len());
        let mut connected_addrs = HashSet::with_capacity(state.peers.len());
        state
            .bans
            .retain(|_, ban| ban.since.elapsed() < ban.duration);
        for (&key, ban) in &state.bans {
            connected_keys.insert(key);
            connected_addrs.insert(ban.addr);
        }
        for peer in state.peers.values() {
            connected_keys.insert(peer.key);
            connected_addrs.insert(peer.addr);
            if peer.backbone {
                backbone += 1;
                farthest = farthest.max(Some(self.distance(&peer.key)));
            }
        }
        let has_room = backbone < self.backbone;
        let mut known: Vec<_> = state
            .candidates
            .iter()
            .filter(|(key, addr, distance)| {
                !connected_keys.contains(key)
                    && !connected_addrs.contains(addr)
                    && (has_room || farthest.is_some_and(|d| *distance < d))
            })
            .map(|(_, addr, distance)| (distance, addr))
            .collect();
        let seeds: Vec<_> = if has_room {
            state
                .seeds
                .iter()
                .filter(|addr| !connected_addrs.contains(addr))
                .copied()
                .collect()
        } else {
            Vec::new()
        };
        drop(state);

        // Stable sorting preserves the candidate map's order for equal distances.
        known.sort_by_key(|(distance, _)| *distance);
        let mut result = Vec::with_capacity(known.len() + seeds.len());
        if has_room {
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
        result.extend(seeds.into_iter().map(|addr| addr.to_string()));
        let mut seen = HashSet::new();
        result.retain(|addr| seen.insert(addr.clone()));
        (self.backbone.saturating_sub(backbone).clamp(1, 16), result)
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
            {
                continue;
            }
            state.candidates.learn(key, addr, self.distance(&key));
        }
    }

    pub(super) fn stable_addresses(state: &State) -> BTreeSet<SocketAddr> {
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

    pub(super) fn save(&self) {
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
            sys::display::warning(format_args!("[P2P] stable.nodes update failed: {error}"));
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
