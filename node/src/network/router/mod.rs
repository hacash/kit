//! Route decoded events on one worker. The router owns peer state.
//! Ordered block application runs on a separate worker (apply).

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::AtomicBool;
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use chain::{ChainApi, ParentBind};

use super::{
    BlockObject, Inbound, Inbox, Incoming, Network, NetworkChain, NetworkPolicy, PeerCapabilities,
    Query, SendError, SourceId, TxObject, Work,
};
use crate::{unix_now as now, HeadChanges, Node, NodeConfig};

const ORPHAN_LIMIT: usize = 4_096;
const RETRY_SEND: Duration = Duration::from_millis(10);
const PEER_RETRY: Duration = Duration::from_secs(5);
const DEFERRED_POLL: Duration = Duration::from_secs(5);
const DEFERRED_MESSAGES: usize = 16;

mod calls;
mod event_loop;
pub(super) use event_loop::run;
mod ancestor;
mod apply;
mod download;
mod gossip;
mod orphans;
mod routing;
mod timers;

pub(super) use apply::ApplyResult;
use download::Sync;
use orphans::Orphans;

type NetworkTxOf<N> = <<N as NodeConfig>::Chain as NetworkChain>::TxRef;

struct Router<'a, N: NodeConfig>
where
    N::Chain: NetworkChain,
{
    node: &'a Node<N>,
    head_changes: Option<HeadChanges>,
    inbox: &'a Arc<Inbox<N::Chain>>,
    transport: &'a dyn Network<N::Chain>,
    policy: Option<&'a dyn NetworkPolicy<N::Chain>>,
    peers: BTreeMap<SourceId, Peer>,
    /// Explicit remote errors suspend planning until a fresh sync event.
    await_event: bool,
    orphans: Orphans<N::Chain>,
    orphan_check_pending: bool,
    head_update_pending: bool,
    sync: Option<Sync<N::Chain>>,
    waker: std::task::Waker,
    retry_reply: Option<calls::QueuedReply<N::Chain>>,
    recent_txs: gossip::RecentTransactions,
    send_apply: mpsc::SyncSender<apply::Job<N::Chain>>,
    held: Option<(SourceId, ParentBind, Instant, Instant)>,
    last_status: Option<crate::SyncStatus>,
    progress_dirty: bool,
    deferred: VecDeque<(SourceId, Inbound<N::Chain>)>,
}

struct Peer {
    capabilities: PeerCapabilities,
    active: Arc<AtomicBool>,
    /// Present only after the first valid Status. Valid for this session.
    remote: Option<u64>,
    status_retry: Option<Instant>,
    retry_at: Option<Instant>,
    failures: u32,
    ready_pending: bool,
}

impl<N: NodeConfig> Router<'_, N>
where
    N::Chain: NetworkChain,
{
    fn publish_progress(&mut self) {
        let mut progress = self.inbox.progress.lock().expect("network progress");
        let working = self.sync.is_some() || self.held.is_some();
        if !self.progress_dirty && progress.working == working {
            return;
        }
        self.progress_dirty = false;
        progress.working = working;
        if progress.stopped {
            return;
        }
        progress.peers.clear();
        progress
            .peers
            .extend(self.peers.values().filter_map(|peer| {
                if peer.failures != 0 {
                    return None;
                }
                let usable = peer.capabilities.history.is_some();
                Some((Arc::clone(&peer.active), peer.remote?, usable))
            }));
        drop(progress);
        if let Ok(status) = self.node.status() {
            if self.last_status != Some(status.sync) {
                sync_log(format_args!("[Sync] status={:?}", status.sync));
                self.last_status = Some(status.sync);
            }
        }
    }

    fn read<T>(&self, result: sys::Ret<T>) -> Option<T> {
        match result {
            Ok(value) => Some(value),
            Err(error) => {
                self.node.report_runtime_error(&error);
                None
            }
        }
    }

    fn height_limited(&self) -> bool {
        self.node.chain().height_max().is_some_and(|max| {
            self.read(self.node.chain().head())
                .is_some_and(|head| head.height >= max)
        })
    }
}

fn valid_blocks(
    start: u64,
    remote_tip: u64,
    blocks: &[impl BlockObject],
    max_blocks: usize,
    mut bytes: usize,
) -> Option<u64> {
    if start == 0 || blocks.is_empty() || blocks.len() > max_blocks {
        return None;
    }
    let end = start.checked_add(blocks.len() as u64 - 1)?;
    if end > remote_tip {
        return None;
    }
    let mut previous = None;
    for (height, block) in (start..=end).zip(blocks) {
        if previous.is_some_and(|hash| block.parent_hash() != hash) {
            return None;
        }
        previous = Some(block.bind().block_hash);
        if block.bind().height != height {
            return None;
        }
        let len = block.original_len();
        if len == 0 {
            return None;
        }
        bytes = bytes.checked_sub(len)?;
    }
    Some(end)
}

fn sync_log(args: std::fmt::Arguments<'_>) {
    sys::display::error(args);
}
