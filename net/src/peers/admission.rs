//! Choose a peer slot and resolve duplicate connections before registering a session.

use super::{Peer, PeerBook};
use std::time::Instant;
use transport::ConnectionId;

impl PeerBook {
    pub(super) fn distance(&self, key: &[u8; 16]) -> [u8; 16] {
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
        if let Some(ban) = state.bans.get(&peer.key) {
            if ban.since.elapsed() < ban.duration {
                return None;
            }
            state.bans.remove(&peer.key);
        }
        // A handshake overrides an unverified address advertisement, even if admission fails.
        state.candidates.forget_conflict(peer.key, peer.addr);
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
            state.candidates.confirm(peer.key, peer.addr, distance);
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
}
