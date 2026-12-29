//! Bounded discovery cache. All three indexes are updated under the peer table lock.

use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;

pub(super) const MAX_DISCOVERED: usize = 4096;
type Key = [u8; 16];
type Distance = [u8; 16];

struct Candidate {
    addr: SocketAddr,
    distance: Distance,
}

#[derive(Default)]
pub(super) struct Candidates {
    by_key: HashMap<Key, Candidate>,
    by_addr: HashMap<SocketAddr, Key>,
    ranked: BTreeSet<(Distance, Key)>,
}

impl Candidates {
    pub(super) fn iter(&self) -> impl Iterator<Item = (Key, SocketAddr, Distance)> + '_ {
        self.by_key
            .iter()
            .map(|(&key, c)| (key, c.addr, c.distance))
    }

    pub(super) fn learn(&mut self, key: Key, addr: SocketAddr, distance: Distance) {
        if self.by_key.contains_key(&key) || self.by_addr.contains_key(&addr) {
            return;
        }
        if self.by_key.len() == MAX_DISCOVERED
            && distance >= self.ranked.last().expect("full candidate table").0
        {
            return;
        }
        self.insert_new(key, addr, distance);
    }

    pub(super) fn forget_conflict(&mut self, key: Key, addr: SocketAddr) {
        if let Some(&other) = self.by_addr.get(&addr) {
            if other != key {
                self.remove(other);
            }
        }
    }

    // Admission has already cleared any conflicting advertisement for this address.
    // Verified backbone peers may replace a closer unverified candidate.
    pub(super) fn confirm(&mut self, key: Key, addr: SocketAddr, distance: Distance) {
        if let Some(current) = self.by_key.get_mut(&key) {
            if current.addr != addr {
                self.by_addr.remove(&current.addr);
                self.by_addr.insert(addr, key);
                current.addr = addr;
            }
            return;
        }
        self.insert_new(key, addr, distance);
    }

    fn insert_new(&mut self, key: Key, addr: SocketAddr, distance: Distance) {
        if self.by_key.len() == MAX_DISCOVERED {
            self.remove(self.farthest());
        }
        self.by_key.insert(key, Candidate { addr, distance });
        self.by_addr.insert(addr, key);
        self.ranked.insert((distance, key));
    }

    fn farthest(&self) -> Key {
        let mut ranked = self.ranked.iter().rev();
        let &(max, key) = ranked.next().expect("full candidate table");
        // Cyclic distance is not unique. Preserve max_by_key's last-in-map
        // tie break instead of using the key as a second priority.
        if ranked.next().is_some_and(|&(d, _)| d == max) {
            self.by_key
                .iter()
                .max_by_key(|(_, c)| c.distance)
                .map(|(&k, _)| k)
                .expect("indexed candidate")
        } else {
            key
        }
    }

    fn remove(&mut self, key: Key) {
        let old = self.by_key.remove(&key).expect("indexed candidate");
        self.by_addr.remove(&old.addr);
        self.ranked.remove(&(old.distance, key));
    }
}
