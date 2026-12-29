//! Bound message count and bytes per source and globally. Inbound owns the capacity until drop.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

use super::{
    router, IngressError, IngressLease, Message, MessageTypes, NetworkOptions, Notice,
    PeerCapabilities, Priority, Query, ReplyOnce, SourceId,
};

/// Nonblocking-capacity delivery. The metadata lock never covers callbacks,
/// object destruction, transport sends or chain calls.
pub struct NetworkIngress<C: MessageTypes + ?Sized> {
    pub(super) inbox: Arc<Inbox<C>>,
}

mod capacity;
mod ingress;

pub(super) enum Work<C: MessageTypes + ?Sized> {
    Open(SourceId, PeerCapabilities, Arc<AtomicBool>),
    Message(SourceId, Inbound<C>),
    Announce(Arc<Notice<C>>),
    RelayTx(Arc<Notice<C>>, usize),
    Applied(router::ApplyResult),
    CheckOrphans,
}

impl<C: MessageTypes + ?Sized> Work<C> {
    fn priority(&self) -> Priority {
        match self {
            // Keep the first Status ahead of all later work, including blocks.
            Self::Message(_, inbound) if inbound._capacity.status => Priority::Critical,
            Self::Message(_, inbound) => inbound.message.priority(),
            Self::RelayTx(..) => Priority::Low,
            _ => Priority::Critical,
        }
    }

    fn source(&self) -> Option<SourceId> {
        match self {
            Self::Open(source, ..) | Self::Message(source, _) => Some(*source),
            Self::Announce(_) | Self::RelayTx(..) | Self::Applied(_) | Self::CheckOrphans => None,
        }
    }
}

pub(super) enum Incoming<C: MessageTypes + ?Sized> {
    Notice(Arc<Notice<C>>),
    Request(Query, ReplyOnce<C>),
}

impl<C: MessageTypes + ?Sized> Incoming<C> {
    fn priority(&self) -> Priority {
        match self {
            Self::Notice(value) => value.priority(),
            Self::Request(..) => Priority::Normal,
        }
    }
}

pub(super) struct Inbound<C: MessageTypes + ?Sized> {
    pub(super) message: Incoming<C>,
    _lease: Option<IngressLease>,
    pub(super) _capacity: Capacity<C>,
}

pub(super) struct Capacity<C: MessageTypes + ?Sized> {
    inbox: Weak<Inbox<C>>,
    lifetime: u64,
    source: SourceId,
    pub(super) bytes: usize,
    status: bool,
}

pub(super) struct Inbox<C: MessageTypes + ?Sized> {
    pub(super) options: NetworkOptions,
    pub(super) progress: Arc<Mutex<crate::node::NetworkProgress>>,
    max_tx_bytes: usize,
    state: Mutex<InboxState<C>>,
    pub(super) ready: Condvar,
}

/// Only compare the four queue heads. Open precedes all work for its source
/// in both priority and admission order. Periodically serve the oldest item.
pub(super) struct WorkQueue<C: MessageTypes + ?Sized> {
    lanes: [VecDeque<(u64, Work<C>)>; 4],
    sequence: u64,
    bypasses: u8,
}

impl<C: MessageTypes + ?Sized> Default for WorkQueue<C> {
    fn default() -> Self {
        Self {
            lanes: std::array::from_fn(|_| VecDeque::new()),
            sequence: 0,
            bypasses: 0,
        }
    }
}

impl<C: MessageTypes + ?Sized> WorkQueue<C> {
    pub(super) fn push_back(&mut self, work: Work<C>) {
        self.lanes[work.priority() as usize].push_back((self.sequence, work));
        self.sequence += 1;
    }

    fn is_empty(&self) -> bool {
        self.lanes.iter().all(VecDeque::is_empty)
    }

    fn pop(&mut self) -> Option<Work<C>> {
        let oldest = self
            .lanes
            .iter()
            .enumerate()
            .filter_map(|(lane, q)| q.front().map(|(seq, _)| (*seq, lane)))
            .min()?
            .1;
        let lane = if self.bypasses >= 8 {
            oldest
        } else {
            self.lanes.iter().rposition(|q| !q.is_empty())?
        };
        self.bypasses = if lane == oldest { 0 } else { self.bypasses + 1 };
        self.lanes[lane].pop_front().map(|(_, work)| work)
    }
}

pub(super) struct InboxState<C: MessageTypes + ?Sized> {
    pub(super) queue: WorkQueue<C>,
    pub(super) sources: BTreeMap<SourceId, Source>,
    // Only scan unconfirmed sources for deadlines. A timely Status clears
    // its entry at admission even if the router is still busy.
    waiting: BTreeMap<SourceId, Instant>,
    next_lifetime: u64,
    usage: Usage,
    pub(super) stopped: bool,
    pub(super) retired: bool,
    pub(super) local_txs: usize,
    pub(super) local_bytes: usize,
    pub(super) has_announcement: bool,
    has_check_orphans: bool,
    responses: bool,
}

pub(super) struct InboxPoll<C: MessageTypes + ?Sized> {
    pub(super) work: Option<Work<C>>,
    pub(super) expired: Vec<SourceId>,
    pub(super) responses: bool,
    pub(super) retired: bool,
}

pub(super) struct Source {
    active: Arc<AtomicBool>,
    lifetime: u64,
    usage: Usage,
}

#[derive(Default)]
struct Usage {
    status: usize,
    messages: usize,
    pub(super) bytes: usize,
}

impl<C: MessageTypes + ?Sized> Inbox<C> {
    pub(super) fn new(options: NetworkOptions, max_tx_bytes: usize) -> Self {
        Self {
            options,
            progress: Arc::new(Mutex::new(Default::default())),
            max_tx_bytes,
            state: Mutex::new(InboxState {
                queue: WorkQueue::default(),
                sources: BTreeMap::new(),
                waiting: BTreeMap::new(),
                next_lifetime: 0,
                usage: Usage::default(),
                stopped: false,
                retired: false,
                local_txs: 0,
                local_bytes: 0,
                has_announcement: false,
                has_check_orphans: false,
                responses: false,
            }),
            ready: Condvar::new(),
        }
    }

    pub(super) fn check_orphans(&self) {
        let mut state = self.lock();
        if !state.stopped && !state.has_check_orphans {
            state.has_check_orphans = true;
            state.queue.push_back(Work::CheckOrphans);
            self.ready.notify_one();
        }
    }

    pub(super) fn applied(&self, result: router::ApplyResult) {
        let mut state = self.lock();
        if !state.stopped {
            state.queue.push_back(Work::Applied(result));
            self.ready.notify_one();
        }
    }

    pub(super) fn lock(&self) -> std::sync::MutexGuard<'_, InboxState<C>> {
        self.state.lock().expect("network inbox")
    }

    pub(super) fn next(&self, wait: Option<Duration>) -> Option<InboxPoll<C>> {
        let mut state = self.lock();
        if state.queue.is_empty() && !state.stopped && !state.retired && !state.responses {
            let status_wait = state
                .waiting
                .values()
                .min()
                .map(|start| self.options.status_timeout.saturating_sub(start.elapsed()));
            let wait = wait.into_iter().chain(status_wait).min();
            state = match wait {
                Some(wait) => {
                    self.ready
                        .wait_timeout(state, wait)
                        .expect("network inbox")
                        .0
                }
                None => self.ready.wait(state).expect("network inbox"),
            };
        }
        if state.stopped {
            return None;
        }
        let now = Instant::now();
        let expired = state
            .waiting
            .iter()
            .filter_map(|(&id, &start)| {
                (now.duration_since(start) >= self.options.status_timeout).then_some(id)
            })
            .collect();
        let work = state.queue.pop();
        if let Some(Work::RelayTx(_, bytes)) = &work {
            state.local_txs -= 1;
            state.local_bytes -= bytes;
        }
        if matches!(work, Some(Work::Announce(_))) {
            state.has_announcement = false;
        }
        if matches!(work, Some(Work::CheckOrphans)) {
            state.has_check_orphans = false;
        }
        Some(InboxPoll {
            work,
            expired,
            responses: std::mem::take(&mut state.responses),
            retired: std::mem::take(&mut state.retired),
        })
    }

    pub(super) fn active(&self, source: SourceId) -> bool {
        self.lock().sources.contains_key(&source)
    }

    pub(super) fn retire(&self, source: SourceId) -> Result<(), IngressError> {
        let mut state = self.lock();
        if state.stopped {
            return Err(IngressError::Stopped);
        }
        let Some(lifetime) = state.sources.remove(&source) else {
            return Ok(());
        };
        state.waiting.remove(&source);
        lifetime.active.store(false, Ordering::Release);
        state.retired = true;
        let mut dropped = Vec::new();
        // Capacity::drop takes the inbox lock. Only discard inert placeholders here.
        for lane in &mut state.queue.lanes {
            lane.retain_mut(|(_, work)| {
                if work.source() != Some(source) {
                    return true;
                }
                dropped.push(std::mem::replace(work, Work::CheckOrphans));
                false
            });
        }
        drop(state);
        self.ready.notify_one();
        drop(dropped);
        Ok(())
    }

    fn mark_stopped(&self, state: &mut InboxState<C>) {
        state.stopped = true;
        state.waiting.clear();
        let mut progress = self
            .progress
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        progress.stopped = true;
        progress.peers.clear();
    }

    pub(super) fn stop_admission(&self) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        self.mark_stopped(&mut state);
        drop(state);
        self.ready.notify_all();
    }

    pub(super) fn stop(&self) -> Vec<SourceId> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        self.mark_stopped(&mut state);
        let queue = std::mem::take(&mut state.queue);
        let sources = std::mem::take(&mut state.sources)
            .into_iter()
            .map(|(id, source)| {
                source.active.store(false, Ordering::Release);
                id
            })
            .collect();
        drop(state);
        self.ready.notify_all();
        drop(queue);
        sources
    }
}

// One coalesced wake for the router. Register under the same lock as the
// condvar predicate so completions arriving just before sleep cannot be lost.
impl<C: MessageTypes + ?Sized> std::task::Wake for Inbox<C> {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.lock().responses = true;
        self.ready.notify_one();
    }
}
