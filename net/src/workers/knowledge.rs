//! Bounded per-session knowledge. A burst of low-priority keys cannot
//! displace higher-priority objects. Keys have no protocol meaning here.
use node::network::Priority;
use std::collections::{HashSet, VecDeque};
use std::hash::Hash;

struct Cache<K> {
    set: HashSet<K>,
    order: VecDeque<K>,
}

pub(super) struct KnownObjects<K> {
    lanes: [Cache<K>; 4],
}

impl<K> Default for KnownObjects<K> {
    fn default() -> Self {
        Self {
            lanes: std::array::from_fn(|_| Cache {
                set: HashSet::new(),
                order: VecDeque::new(),
            }),
        }
    }
}

impl<K: Clone + Hash + Eq> KnownObjects<K> {
    pub fn contains(&self, priority: Priority, key: &K) -> bool {
        self.lanes[priority as usize].set.contains(key)
    }
    pub fn remember(&mut self, priority: Priority, key: K) {
        let lane = &mut self.lanes[priority as usize];
        if !lane.set.insert(key.clone()) {
            return;
        }
        lane.order.push_back(key);
        let limit = if priority == Priority::Low {
            2000
        } else {
            1024
        };
        if lane.order.len() > limit {
            lane.set.remove(&lane.order.pop_front().unwrap());
        }
    }
}
