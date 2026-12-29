//! Schedule one decode per source at a time, giving control frames priority.

use std::collections::{HashMap, VecDeque};
use std::sync::{Condvar, Mutex};

use chain::ChainConfig;
use transport::ConnectionId;

use super::decode::Decode;
use crate::WireExtension;
use node::network::{Priority, SendError};

/// A source is listed once while it is runnable. A worker returns its source
/// to the tail after each message, preserving FIFO within each lane without pinning other
/// sources to the same worker.
pub(crate) struct DecodeQueue<C: ChainConfig + 'static, X: WireExtension> {
    state: Mutex<DecodeState<C, X>>,
    ready: Condvar,
}

struct DecodeState<C: ChainConfig + 'static, X: WireExtension> {
    stopped: bool,
    runnable: VecDeque<ConnectionId>,
    sources: HashMap<ConnectionId, Lanes<Decode<C, X>>>,
}

impl<C: ChainConfig + 'static, X: WireExtension> Default for DecodeQueue<C, X> {
    fn default() -> Self {
        Self {
            state: Mutex::new(DecodeState {
                stopped: false,
                runnable: VecDeque::new(),
                sources: HashMap::new(),
            }),
            ready: Condvar::new(),
        }
    }
}

// Weighted service guarantees progress for every nonempty lane.
struct Lanes<T> {
    queues: [VecDeque<T>; 4],
    cursor: usize,
}
impl<T> Default for Lanes<T> {
    fn default() -> Self {
        Self {
            queues: std::array::from_fn(|_| VecDeque::new()),
            cursor: 0,
        }
    }
}
impl<T> Lanes<T> {
    fn push(&mut self, p: Priority, item: T) {
        self.queues[p as usize].push_back(item);
    }
    fn retry(&mut self, p: Priority, item: T) {
        self.queues[p as usize].push_front(item);
    }
    fn is_empty(&self) -> bool {
        self.queues.iter().all(VecDeque::is_empty)
    }
    fn next(&mut self) -> Option<T> {
        const ORDER: [usize; 15] = [3, 2, 3, 1, 3, 2, 3, 0, 3, 2, 3, 1, 3, 2, 3];
        for _ in 0..ORDER.len() {
            let lane = ORDER[self.cursor];
            self.cursor = (self.cursor + 1) % ORDER.len();
            if let Some(item) = self.queues[lane].pop_front() {
                return Some(item);
            }
        }
        None
    }
}

// Capacity is reserved in frames and bytes before push, globally and per peer.
pub(super) struct SendQueue<T> {
    state: Mutex<Option<Lanes<T>>>,
    ready: Condvar,
}
impl<T> Default for SendQueue<T> {
    fn default() -> Self {
        Self {
            state: Mutex::new(Some(Lanes::default())),
            ready: Condvar::new(),
        }
    }
}
impl<T> SendQueue<T> {
    pub fn push(&self, priority: Priority, item: T) -> Result<(), SendError> {
        let mut state = self.state.lock().expect("encode queue");
        state
            .as_mut()
            .ok_or(SendError::Stopped)?
            .push(priority, item);
        drop(state);
        self.ready.notify_one();
        Ok(())
    }
    pub fn next(&self) -> Option<T> {
        let mut state = self.state.lock().expect("encode queue");
        loop {
            let lanes = state.as_mut()?;
            // Opening control frames must precede requests generated as soon
            // as the remote Status arrives, regardless of the weight cursor.
            if let Some(item) = lanes.queues[Priority::High as usize]
                .pop_front()
                .or_else(|| lanes.next())
            {
                return Some(item);
            }
            state = self.ready.wait(state).expect("encode queue");
        }
    }
    pub fn stop(&self) {
        let jobs = self.state.lock().expect("encode queue").take();
        self.ready.notify_all();
        drop(jobs);
    }
}

impl<C: ChainConfig + 'static, X: WireExtension> DecodeQueue<C, X> {
    pub(super) fn push(&self, job: Decode<C, X>) {
        let mut state = self.state.lock().expect("P2P decode queue");
        if state.stopped {
            return;
        }
        let id = job.id;
        if !state.sources.contains_key(&id) {
            state.runnable.push_back(id);
            self.ready.notify_one();
        }
        let source = state.sources.entry(id).or_default();
        source.push(job.priority, job);
    }

    pub(super) fn next(&self) -> Option<Decode<C, X>> {
        let mut state = self.state.lock().expect("P2P decode queue");
        while !state.stopped {
            if let Some(id) = state.runnable.pop_front() {
                return Some(
                    state
                        .sources
                        .get_mut(&id)
                        .and_then(Lanes::next)
                        .expect("runnable source has a frame"),
                );
            }
            state = self.ready.wait(state).expect("P2P decode queue");
        }
        None
    }

    pub(super) fn completed(&self, id: ConnectionId, retry: Option<Decode<C, X>>) {
        let mut state = self.state.lock().expect("P2P decode queue");
        if let Some(job) = retry {
            if let Some(source) = state.sources.get_mut(&id) {
                source.retry(job.priority, job);
            }
        }
        if let Some(queue) = state.sources.get(&id) {
            if queue.is_empty() {
                state.sources.remove(&id);
            } else {
                state.runnable.push_back(id);
                self.ready.notify_one();
            }
        }
    }

    pub(super) fn retire(&self, id: ConnectionId) {
        let mut state = self.state.lock().expect("P2P decode queue");
        state.runnable.retain(|queued| *queued != id);
        let retired = state.sources.remove(&id);
        drop(state);
        drop(retired);
    }

    pub(super) fn stop(&self) {
        let mut state = self.state.lock().expect("P2P decode queue");
        state.stopped = true;
        state.runnable.clear();
        let pending = std::mem::take(&mut state.sources);
        drop(state);
        self.ready.notify_all();
        drop(pending);
    }
}
