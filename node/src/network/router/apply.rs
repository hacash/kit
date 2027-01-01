use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::Receiver,
    Arc,
};

use chain::{sync::HeldBlock, ParentBind};
use sys::{errc, Ret, ToHex};

use super::{now, BlockObject, Inbox, NetworkChain, Node, NodeConfig, SourceId};
use crate::network::Answer;

const SEGMENT: usize = 64;

pub(super) struct Job<C: NetworkChain + ?Sized> {
    pub source: SourceId,
    pub peer_name: Arc<str>,
    pub active: Arc<AtomicBool>,
    pub cancel: Arc<AtomicBool>,
    pub parent: ParentBind,
    pub target: u64,
    pub inbound: super::calls::Received<C>,
}

pub(in crate::network) struct ApplyResult {
    pub source: SourceId,
    pub parent: ParentBind,
    pub applied: ParentBind,
    pub outcome: Ret<Option<HeldBlock>>,
    pub cancelled: bool,
    pub published: Option<ParentBind>,
}

pub(super) fn run<N: NodeConfig>(
    node: &Node<N>,
    inbox: &Inbox<N::Chain>,
    jobs: Receiver<Job<N::Chain>>,
    show_progress: bool,
    last_applied: &mut Option<ParentBind>,
) where
    N::Chain: NetworkChain,
{
    while let Ok(job) = jobs.recv() {
        let mut result = ApplyResult {
            source: job.source,
            parent: job.parent,
            applied: job.parent,
            outcome: Ok(None),
            cancelled: false,
            published: None,
        };
        // Keep production inhibited between the writer's execution segments.
        let applying = node.begin_network_apply();
        let executed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            execute(
                node,
                &job,
                &mut result,
                inbox.options.fast_sync,
                show_progress,
            )
        }));
        result.outcome = match executed {
            Ok(outcome) => outcome,
            Err(_) => {
                let error = errc("node_sync_worker", "synchronization apply worker panicked");
                node.report_failure(error.clone());
                Err(error)
            }
        };
        if let Err(error) = &result.outcome {
            node.report_runtime_error(error);
        }
        match node.chain().head() {
            Ok(head) => result.published = Some(head),
            Err(error) => node.report_runtime_error(&error),
        }
        // Shutdown can discard Work::Applied. The scoped caller reads this
        // only after the worker joins and only for an unacknowledged batch.
        *last_applied = Some(result.applied);
        drop(applying);
        // Release the inbound lease before handing control back to the router.
        drop(job);
        inbox.applied(result);
    }
}

fn execute<N: NodeConfig>(
    node: &Node<N>,
    job: &Job<N::Chain>,
    result: &mut ApplyResult,
    fast: bool,
    show_progress: bool,
) -> Ret<Option<HeldBlock>>
where
    N::Chain: NetworkChain,
{
    let Answer::Range {
        blocks, remote_tip, ..
    } = job.inbound.response.answer.as_ref()
    else {
        return Err(errc("node_sync_worker", "apply job is not a block range"));
    };
    let end = blocks.last().expect("range is nonempty").bind().height;
    let start = job.parent.height + 1;
    let progress = sys::display::Progress::default();
    // A new tip may arrive during insertion. Only the router commits the
    // final percentage, using its latest target when the batch returns.
    if show_progress {
        if end == job.target {
            progress.preview(format_args!(
                "sync blocks from {} {start}...{end} inserting...",
                job.peer_name
            ));
        } else {
            progress.preview(format_args!(
                "{}",
                batch_message(&job.peer_name, start, end, job.target)
            ));
        }
    }
    for segment in blocks.chunks(SEGMENT) {
        if !job.active.load(Ordering::Acquire)
            || job.cancel.load(Ordering::Acquire)
            || node.failed()
        {
            result.cancelled = true;
            return Ok(None);
        }
        let mut expected = result.applied;
        for block in segment {
            let bind = block.bind();
            if expected.height.checked_add(1) != Some(bind.height)
                || expected.block_hash != block.parent_hash()
            {
                return Err(errc(
                    "node_sync_parent",
                    format!(
                        "block {} {} does not extend downloaded parent {} {}",
                        bind.height,
                        bind.block_hash.to_hex(),
                        expected.height,
                        expected.block_hash.to_hex()
                    ),
                ));
            }
            expected = bind;
        }
        let time = now();
        // A segment boundary or a local height limit need not be the peer's tip.
        let outcome = if fast && expected.height == *remote_tip && expected.height == job.target {
            node.chain()
                .sync_fast_network_tip(segment, time, job.inbound.response.received_at)
        } else {
            node.chain()
                .sync_network_blocks_with_mode(segment, time, fast)
        };
        if outcome
            .as_ref()
            .is_err_and(|error| error.is("node_stopping"))
        {
            result.cancelled = true;
            return Ok(None);
        }
        node.head_updated(time, false);
        match outcome? {
            Some(held) => return Ok(Some(held)),
            None => result.applied = expected,
        }
    }
    Ok(None)
}

pub(super) struct BatchReport {
    pub peer: Arc<str>,
    pub start: u64,
    pub end: u64,
    pub target: u64,
    pub flushed: bool,
}

impl BatchReport {
    pub(super) fn print<N: NodeConfig>(&self, node: &Node<N>)
    where
        N::Chain: NetworkChain,
    {
        let status = node.status().ok();
        let target = status
            .and_then(|s| s.sync_target)
            .unwrap_or(0)
            .max(self.target);
        let batch = batch_message(&self.peer, self.start, self.end, target);
        if self.flushed
            && self.end >= target
            && status.is_some_and(|s| s.sync == crate::SyncStatus::Synced)
            && node.chain().head().is_ok_and(|head| head.height >= target)
        {
            sys::display::line(&format!("{batch}ok.\nall blocks sync finished."));
        } else {
            sys::display::line(&format!("{batch}ok."));
        }
    }
}

pub(super) struct InterruptedBatch {
    pub peer: Arc<str>,
    pub start: u64,
    pub target: u64,
}

impl InterruptedBatch {
    pub(super) fn print<N: NodeConfig>(&self, node: &Node<N>, applied: ParentBind)
    where
        N::Chain: NetworkChain,
    {
        match node.chain().head() {
            Ok(head) => sys::display::line(&self.message(head, applied)),
            Err(error) => sys::notice!("[Sync] Cannot read final chain height: {error}"),
        }
    }

    fn message(&self, head: ParentBind, applied: ParentBind) -> String {
        // A competing branch may not have become canonical. Never attribute
        // the existing head or an empty range to the interrupted download.
        if head != applied || head.height < self.start {
            return format!(
                "sync blocks from {} stopped at chain height {}.",
                self.peer, head.height
            );
        }
        if head.height >= self.target {
            return format!(
                "sync blocks from {} {}...{} stopped.",
                self.peer, self.start, head.height
            );
        }
        let percent = batch_percent(head.height, self.target);
        format!(
            "sync blocks from {} {}...{}({percent:.2}%) stopped.",
            self.peer, self.start, head.height
        )
    }
}

fn batch_percent(end: u64, target: u64) -> f64 {
    if end < target {
        (end as f64 / target as f64 * 100.0).min(99.99)
    } else {
        100.0
    }
}

fn batch_message(peer: &str, start: u64, end: u64, target: u64) -> String {
    let percent = batch_percent(end, target);
    format!("sync blocks from {peer} {start}...{end}({percent:.2}%) inserting...")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stopped_batch_only_reports_a_confirmed_range() {
        let batch = InterruptedBatch {
            peer: "local_1".into(),
            start: 101,
            target: 200,
        };
        let head = ParentBind {
            height: 164,
            block_hash: [1; 32].into(),
        };
        assert_eq!(
            batch.message(head, head),
            "sync blocks from local_1 101...164(82.00%) stopped."
        );
        let tip = ParentBind {
            height: 200,
            ..head
        };
        assert_eq!(
            batch.message(tip, tip),
            "sync blocks from local_1 101...200 stopped."
        );
        let other = ParentBind {
            block_hash: [2; 32].into(),
            ..head
        };
        assert_eq!(
            batch.message(head, other),
            "sync blocks from local_1 stopped at chain height 164."
        );
        let parent = ParentBind {
            height: 100,
            ..head
        };
        assert_eq!(
            batch.message(parent, parent),
            "sync blocks from local_1 stopped at chain height 100."
        );
    }

    #[test]
    fn only_the_last_batch_reaches_one_hundred_percent() {
        assert_eq!(
            batch_message("local_1", 806204, 813425, 813426),
            "sync blocks from local_1 806204...813425(99.99%) inserting..."
        );
        assert_eq!(
            batch_message("local_1", 813426, 813426, 813426),
            "sync blocks from local_1 813426...813426(100.00%) inserting..."
        );
    }

    #[test]
    fn batch_progress_uses_end_height() {
        assert_eq!(
            batch_message("NodeA", 169001, 170000, 813400),
            "sync blocks from NodeA 169001...170000(20.90%) inserting..."
        );
        assert_eq!(
            batch_message("peer 3", 9, 9, 9),
            "sync blocks from peer 3 9...9(100.00%) inserting..."
        );
    }
}
