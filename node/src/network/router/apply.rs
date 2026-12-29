use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::Receiver,
    Arc,
};
use std::time::{Duration, Instant};

use chain::{sync::HeldBlock, ParentBind};
use sys::{errc, Ret};

use super::{now, BlockObject, Inbox, NetworkChain, Node, NodeConfig, SourceId};
use crate::network::Answer;

const SEGMENT: usize = 64;

pub(super) struct Job<C: NetworkChain + ?Sized> {
    pub source: SourceId,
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
            execute(node, &job, &mut result, inbox.options.fast_sync)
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
    let mut logged = Instant::now();
    let progress = sys::display::Progress::default();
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
                        "block {} {:?} does not extend downloaded parent {:?}",
                        bind.height, bind.block_hash, expected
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
        let done = expected == blocks.last().expect("range is nonempty").bind();
        if logged.elapsed() >= Duration::from_secs(1) || done {
            match node.chain().head() {
                Ok(head) => progress.update(
                    done,
                    format_args!(
                        "[Sync] peer={:?} applied={} head={} target={}",
                        job.source, expected.height, head.height, job.target
                    ),
                ),
                Err(error) => node.report_runtime_error(&error),
            }
            logged = Instant::now();
        }
    }
    Ok(None)
}
