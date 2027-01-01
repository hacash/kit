//! Drive the router until shutdown, alternating inbound work, apply results and timer
//! deadlines.

use super::download::Sync;
use super::orphans::Orphans;
use super::{
    apply, now, Inbox, Incoming, Network, NetworkChain, NetworkPolicy, Peer, Router, TxObject, Work,
};
use crate::network::Notice;
use crate::{Node, NodeConfig};
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{mpsc, Arc};

pub(in crate::network) fn run<N: NodeConfig>(
    node: &Node<N>,
    inbox: &Arc<Inbox<N::Chain>>,
    transport: &dyn Network<N::Chain>,
    policy: Option<&dyn NetworkPolicy<N::Chain>>,
) where
    N::Chain: NetworkChain + 'static,
{
    let mut last_applied = None;
    let show_progress = transport.show_sync_progress();
    let interrupted = std::thread::scope(|scope| {
        let (send_apply, jobs) = mpsc::sync_channel(1);
        scope.spawn(|| apply::run(node, inbox, jobs, show_progress, &mut last_applied));
        let head_changes = match node.head_changes() {
            Ok(changes) => Some(changes),
            Err(error) => {
                node.report_runtime_error(&error);
                None
            }
        };
        let mut router = Router {
            node,
            head_changes,
            inbox,
            transport,
            policy,
            peers: BTreeMap::new(),
            await_event: false,
            orphans: Orphans::new(inbox.options.max_orphan_bytes),
            orphan_check_pending: false,
            head_update_pending: false,
            sync: None,
            waker: std::task::Waker::from(inbox.clone()),
            retry_reply: None,
            recent_txs: Default::default(),
            send_apply,
            held: None,
            progress_dirty: true,
            batch_report: None,
            deferred: VecDeque::new(),
        };
        while !node.failed() {
            let Some(poll) = inbox.next(router.wait()) else {
                break;
            };
            for source in &poll.expired {
                let _ = inbox.retire(*source);
                router.transport.disconnect(*source);
            }
            if poll.retired || !poll.expired.is_empty() {
                router.progress_dirty = true;
                router
                    .peers
                    .retain(|_, peer| peer.active.load(Ordering::Acquire));
                router
                    .deferred
                    .retain(|(source, _)| router.peers.contains_key(source));
            }
            match poll.work {
                Some(Work::Open(source, capabilities, active))
                    if active.load(Ordering::Acquire) =>
                {
                    router.progress_dirty = true;
                    router.peers.insert(
                        source,
                        Peer {
                            capabilities,
                            active,
                            remote: None,
                            status_retry: None,
                            retry_at: None,
                            failures: 0,
                            ready_pending: false,
                        },
                    );
                    router.send_status(source);
                }
                Some(Work::Message(source, inbound)) => {
                    if matches!(
                        &inbound.message,
                        Incoming::Notice(n) if matches!(**n, Notice::Status(_) | Notice::Block(_))
                    ) {
                        router.progress_dirty = true;
                        inbox.progress.lock().expect("network progress").working = true;
                    }
                    router.route(source, inbound);
                }
                Some(Work::Applied(result)) => {
                    router.progress_dirty = true;
                    router.orphan_check_pending = true;
                    router.applied(result);
                }
                Some(Work::CheckOrphans) => router.orphan_check_pending = true,
                Some(Work::Announce(message)) => {
                    router.orphan_check_pending = true;
                    router.broadcast(message);
                }
                Some(Work::RelayTx(message, _)) => {
                    // A locally accepted transaction leaves this node once;
                    // record the knowledge so a peer echo never re-admits or
                    // re-forwards it, and forward only to transaction-capable
                    // peers.
                    if let Notice::Tx(tx) = message.as_ref() {
                        router.recent_txs.remember(tx.hash());
                    }
                    router.broadcast(message);
                }
                _ => {}
            }
            if poll.responses {
                router.poll_response();
            }
            router.poll();
            router.check_orphans();
            if !router.busy() && std::mem::take(&mut router.head_update_pending) {
                node.head_updated(now(), true);
            }
            router.publish_progress();
            // Finishing one peer may immediately start another download.
            // Check the published network state after replanning and orphan replay.
            if let Some(batch) = router.batch_report.take().filter(|_| show_progress) {
                batch.print(node);
            }
        }
        if let Some(Sync::Download(dl)) = router.sync.as_ref() {
            dl.cancel.store(true, Ordering::Release);
            return dl.interrupted();
        }
        None
    });
    // The scoped apply worker has stopped, including any last in-flight segment.
    if let Err(error) = node.flush() {
        node.report_failure(error);
    } else if show_progress && !node.failed() {
        if let (Some(batch), Some(applied)) = (interrupted, last_applied) {
            batch.print(node, applied);
        }
    }
}
