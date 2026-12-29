//! Each outstanding operation owns its future. Cancellation is just dropping
//! the operation, including any response buffered by the transport.
use super::download::ProbeState;
use super::{NetworkChain, NodeConfig, Query, Router, SendError, SourceId, Sync, RETRY_SEND};
use crate::network::{
    inbox::Capacity, Answer, Failure, IngressError, Notice, Pending, ReplyOnce, RequestError,
    Response, Status,
};
use crate::HeadChanges;
use chain::ChainApi;
use std::{
    sync::Arc,
    task::{Context, Waker},
    time::Instant,
};

type History<C> = (u64, Vec<<C as NetworkChain>::BlockRef>);

pub(super) struct Waiting<C: NetworkChain + ?Sized> {
    future: Pending<C>,
    reservation: Option<Capacity<C>>,
}

pub(super) struct Received<C: NetworkChain + ?Sized> {
    pub response: Response<C>,
    _capacity: Capacity<C>,
}

impl<C: NetworkChain + ?Sized> Waiting<C> {
    pub(super) fn poll(&mut self, waker: &Waker) -> Option<Result<Received<C>, RequestError>> {
        let result = self.future.as_mut().poll(&mut Context::from_waker(waker));
        let std::task::Poll::Ready(result) = result else {
            return None;
        };
        let capacity = self.reservation.take().expect("completed once");
        // receive_hashes and receive_range enforce the original count and
        // byte limits before retaining data. A local bounds failure must
        // never be interpreted as a remote ErrorResponse.
        Some(result.map(|response| Received {
            response,
            _capacity: capacity,
        }))
    }
}

pub(super) struct QueuedReply<C: NetworkChain + ?Sized> {
    source: SourceId,
    reply: ReplyOnce<C>,
    result: Result<Arc<Answer<C>>, Failure>,
    pub(super) retry_at: Instant,
}

impl<N: NodeConfig> Router<'_, N>
where
    N::Chain: NetworkChain,
{
    pub(super) fn ask(
        &self,
        source: SourceId,
        query: Query,
    ) -> Result<Waiting<N::Chain>, SendError> {
        let bytes = match query {
            Query::Hashes { limit, .. } => usize::from(limit) * std::mem::size_of::<field::Hash>(),
            Query::Range { max_bytes, .. } => max_bytes as usize,
        };
        let capacity = self
            .inbox
            .reserve_response(source, bytes)
            .map_err(|err| match err {
                IngressError::Full => SendError::Full,
                IngressError::Stopped => SendError::Stopped,
                IngressError::MessageTooLarge => SendError::BudgetTooSmall,
                IngressError::UnknownSource => SendError::Disconnected,
            })?;
        let future = self.transport.request(source, query)?;
        // Arrange the initial poll even for an immediately ready response.
        self.waker.wake_by_ref();
        Ok(Waiting {
            future,
            reservation: Some(capacity),
        })
    }

    pub(super) fn send_status(&mut self, source: SourceId) {
        let head = if self.busy() {
            None
        } else {
            self.read(self.node.chain().head())
        }
        .or_else(|| {
            self.head_changes
                .as_ref()
                .and_then(HeadChanges::latest)
                .map(|head| head.parent)
        });
        let retry = if let Some(head) = head {
            let (chain_id, genesis) = self.node.chain().identity();
            matches!(
                self.send(
                    source,
                    Notice::Status(Status {
                        chain_id,
                        genesis,
                        head,
                    }),
                ),
                Err(SendError::Full)
            )
        } else {
            true
        };
        if let Some(peer) = self.peers.get_mut(&source) {
            peer.status_retry = retry.then(|| Instant::now() + RETRY_SEND);
        }
    }

    /// Consume one ready call per turn so control events cannot starve.
    /// A wake can represent several completions. Recheck after consuming one.
    pub(super) fn poll_response(&mut self) {
        let waker = &self.waker;
        // Retirement and completion can wake the router together. In that
        // case the lifecycle path cancels the whole window without applying it.
        if self
            .sync
            .as_ref()
            .is_some_and(|sync| !self.inbox.active(sync.owner_progress().0))
        {
            return;
        }
        match self.sync.as_mut() {
            Some(Sync::Probe {
                source,
                state: ProbeState::Waiting { pending, .. },
                ..
            }) => {
                let source = *source;
                let Some(result) = pending.poll(waker) else {
                    return;
                };
                self.response_ready();
                match result {
                    Ok(received) => self.receive_hashes(source, received),
                    Err(reason) => self.reject_reply(source, reason),
                }
            }
            Some(Sync::Download(dl)) if !dl.abandoned => {
                let source = dl.source;
                let Some((start, result)) = dl.poll_ready(waker) else {
                    return;
                };
                self.response_ready();
                match result {
                    Ok(received) => self.receive_range(source, start, received),
                    Err(reason) => self.reject_reply(source, reason),
                }
            }
            _ => {}
        }
    }

    fn response_ready(&mut self) {
        self.progress_dirty = true;
        self.inbox
            .progress
            .lock()
            .expect("network progress")
            .working = true;
        self.waker.wake_by_ref();
    }

    pub(super) fn protocol_violation(&mut self, source: SourceId) {
        self.end_sync(source, "reply violated request bounds", false);
        let _ = self.inbox.retire(source);
        self.peers.remove(&source);
        self.transport.disconnect(source);
    }

    fn reject_reply(&mut self, source: SourceId, reason: RequestError) {
        self.await_event = matches!(reason, RequestError::Remote(_));
        self.end_sync(
            source,
            &format!("request failed: {reason:?}"),
            !self.await_event,
        );
    }

    pub(super) fn serve(&mut self, source: SourceId, query: Query, reply: ReplyOnce<N::Chain>) {
        let result = self.answer(query).map(Arc::new);
        self.send_reply(
            QueuedReply {
                source,
                reply,
                result,
                retry_at: Instant::now() + RETRY_SEND,
            },
            true,
        );
    }

    fn send_reply(&mut self, queued: QueuedReply<N::Chain>, retry: bool) {
        if !self.inbox.active(queued.source) {
            return;
        }
        match queued.reply.send(queued.result.clone()) {
            Err((SendError::Full, reply)) if retry && self.retry_reply.is_none() => {
                self.retry_reply = Some(QueuedReply { reply, ..queued });
            }
            Err((SendError::Full, reply)) => {
                let _ = reply.send(Err(Failure::Busy));
            }
            Err((SendError::BudgetTooSmall | SendError::FrameTooLarge, reply)) => {
                let _ = reply.send(Err(Failure::BudgetTooSmall));
            }
            _ => {}
        }
    }

    pub(super) fn retry_response(&mut self) {
        if let Some(reply) = self.retry_reply.take_if(|r| r.retry_at <= Instant::now()) {
            self.send_reply(reply, false);
        }
    }

    fn answer(&self, query: Query) -> Result<Answer<N::Chain>, Failure> {
        let opts = self.inbox.options;
        match query {
            Query::Hashes { end, limit } => {
                if limit == 0 {
                    return Err(Failure::InvalidRequest);
                }
                let count = end.saturating_add(1).min(u64::from(
                    limit.min(opts.hash_capacity()).min(opts.serve_max_hashes),
                )) as usize;
                if count == 0 {
                    return Err(Failure::BudgetTooSmall);
                }
                let hashes = self
                    .read(self.node.chain().block_hashes(end, count))
                    .ok_or(Failure::Busy)?;
                if hashes.is_empty() || hashes.len() > count {
                    return Err(Failure::NotFound);
                }
                Ok(Answer::Hashes {
                    end,
                    hashes: hashes.into(),
                })
            }
            Query::Range {
                start,
                max_blocks,
                max_bytes,
            } => {
                let (remote_tip, blocks) = self.history(start, max_blocks, max_bytes)?;
                Ok(Answer::Range {
                    start,
                    max_blocks,
                    max_bytes,
                    remote_tip,
                    blocks: blocks.into(),
                })
            }
        }
    }

    fn history(&self, start: u64, count: u32, bytes: u32) -> Result<History<N::Chain>, Failure> {
        if start == 0 || count == 0 || bytes == 0 {
            return Err(Failure::InvalidRequest);
        }
        let opts = self.inbox.options;
        let count = count.min(opts.serve_max_blocks);
        let limit = (bytes.min(opts.serve_max_bytes) as usize).min(opts.max_message_bytes);
        let (tip, blocks) = self
            .read(
                self.node
                    .chain()
                    .network_blocks(start, count as usize, limit),
            )
            .ok_or(Failure::Busy)?;
        if super::valid_blocks(start, tip.height, &blocks, count as usize, limit).is_none() {
            return Err(if start > tip.height {
                Failure::NotFound
            } else {
                Failure::BudgetTooSmall
            });
        }
        Ok((tip.height, blocks))
    }
}
