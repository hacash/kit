//! Reserve capacity at admission. All recipients of a broadcast on the
//! same protocol share the sealed message and one encoding.
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use chain::ChainConfig;
use node::network::{
    Broadcast, MessageCodec, Network, NetworkError, Notice, Pending, Priority, Query, RequestError,
    SendError, SourceId,
};
use node::LocalChain;
use sys::Bytes;
use transport::ConnectionId;

use super::{Binding, Credit, Shared};
use crate::message_codec::{CodecError, WireMessage};
use crate::WireExtension;

type Object<C, X> = WireMessage<LocalChain<C, X>>;

impl<C: ChainConfig + 'static, X: WireExtension> Shared<C, X> {
    pub(super) fn enqueue(
        &self,
        targets: impl Iterator<Item = (ConnectionId, Arc<Binding<C, X>>)>,
        message: Object<C, X>,
    ) -> Result<(), SendError> {
        let priority = message.priority();
        let key = message.dedup_key();
        let mut targets = targets
            .filter(|(_, b)| b.active.load(Ordering::Acquire))
            .peekable();
        let first = &targets.peek().ok_or(SendError::Disconnected)?.1;
        let estimated = first.codec.estimate(&message).map_err(map_codec_error)?;
        let charge = estimated + transport::FRAME_HEADER_SIZE;
        let control = priority == Priority::High && charge <= super::CONTROL_FRAME_BYTES;
        let budget = if control {
            &self.control_out
        } else {
            &self.outbound
        };
        let credit = budget
            .reserve_for(priority, charge)
            .ok_or(SendError::Full)?;
        let mut recipients = Vec::new();
        let mut result = Err(SendError::Disconnected);
        for (id, binding) in targets {
            if !binding.codec.accepts(&message) {
                result = Err(SendError::Unsupported);
                continue;
            }
            if key.as_ref().is_some_and(|key| {
                binding
                    .known
                    .lock()
                    .expect("peer knowledge")
                    .contains(priority, key)
            }) {
                result = Ok(());
                continue;
            }
            let budget = if control {
                &binding.control_out
            } else {
                &binding.outbound
            };
            let Some(credit) = budget.reserve_for(priority, charge) else {
                result = Err(SendError::Full);
                continue;
            };
            recipients.push(Recipient {
                id,
                binding,
                _credit: credit,
            });
        }
        if recipients.is_empty() {
            return result;
        }
        self.encode.push(
            priority,
            Encode {
                recipients,
                message,
                estimated,
                credit,
            },
        )
    }
}

impl<C: ChainConfig + 'static, X: WireExtension> Network<LocalChain<C, X>> for Shared<C, X> {
    fn show_sync_progress(&self) -> bool {
        !self.peers.quiet
    }

    fn peer_name(&self, source: SourceId) -> Option<String> {
        self.peers.name(ConnectionId::from_raw(source.0))
    }

    fn send(&self, to: SourceId, notice: Arc<Notice<LocalChain<C, X>>>) -> Result<(), SendError> {
        let id = ConnectionId::from_raw(to.0);
        let binding = self.binding(id).ok_or(SendError::Disconnected)?;
        self.enqueue(std::iter::once((id, binding)), WireMessage::Notice(notice))
    }

    fn request(&self, to: SourceId, query: Query) -> Result<Pending<LocalChain<C, X>>, SendError> {
        let id = ConnectionId::from_raw(to.0);
        let binding = self.binding(id).ok_or(SendError::Disconnected)?;
        let (sender, receiver) = futures::channel::oneshot::channel();
        let (request, cancel) = match binding.codec.calls.begin(query, sender) {
            Ok(call) => call,
            Err(error) => {
                // A cancelled unnumbered request may still receive a late reply.
                // Reusing that key requires a fresh session.
                if error == SendError::Disconnected {
                    self.close(id);
                }
                return Err(error);
            }
        };
        self.enqueue(
            std::iter::once((id, binding)),
            WireMessage::Request(request),
        )?;
        Ok(Box::pin(async move {
            let _cancel = cancel;
            receiver
                .await
                .map_err(|_| RequestError::Transport(NetworkError::Disconnected))?
                .map_err(RequestError::Remote)
        }))
    }

    fn broadcast(&self, message: Broadcast<LocalChain<C, X>>) {
        let targets: Vec<_> = self
            .bindings
            .lock()
            .expect("P2P bindings")
            .iter()
            .filter(|(_, b)| b.codec.matched_status())
            .map(|(&id, b)| (id, b.clone()))
            .collect();
        let _ = self.enqueue(targets.into_iter(), WireMessage::Notice(message.into()));
    }
    fn disconnect(&self, source: SourceId) {
        self.close(ConnectionId::from_raw(source.0));
    }
    fn ban(&self, source: SourceId, duration: Duration) {
        let id = ConnectionId::from_raw(source.0);
        self.peers.ban(id, duration);
        self.close(id);
    }
}

struct Recipient<C: ChainConfig + 'static, X: WireExtension> {
    id: ConnectionId,
    binding: Arc<Binding<C, X>>,
    _credit: Credit,
}

pub(super) struct Encode<C: ChainConfig + 'static, X: WireExtension> {
    recipients: Vec<Recipient<C, X>>,
    message: Object<C, X>,
    estimated: usize,
    credit: Credit,
}

#[derive(Clone)]
struct EncodedBody {
    bytes: Bytes,
    _credit: Arc<Credit>,
}
impl AsRef<[u8]> for EncodedBody {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

pub(super) fn encode<C: ChainConfig + 'static, X: WireExtension>(
    shared: &Shared<C, X>,
    job: Encode<C, X>,
) {
    let Some(first) = job
        .recipients
        .iter()
        .find(|p| p.binding.active.load(Ordering::Acquire))
    else {
        return;
    };
    // Only broadcast notices can have several recipients. Correlated calls
    // always use the target's own codec instance.
    let frames = match first.binding.codec.encode(&job.message) {
        Ok(frames)
            if frames
                .iter()
                .all(|packet| packet.body.len() <= job.estimated) =>
        {
            frames
        }
        _ => {
            for peer in job.recipients {
                shared.close(peer.id);
            }
            return;
        }
    };
    let priority = job.message.priority();
    let key = job.message.dedup_key();
    let credit = Arc::new(job.credit);
    let mut recipients = job.recipients;
    for frame in frames {
        let body = EncodedBody {
            bytes: frame.body,
            _credit: credit.clone(),
        };
        let mut sent = Vec::new();
        for attempt in 0..3 {
            let mut retry = Vec::new();
            for peer in recipients {
                if !peer.binding.active.load(Ordering::Acquire) {
                    continue;
                }
                let mut known = peer.binding.known.lock().expect("peer knowledge");
                if key
                    .as_ref()
                    .is_some_and(|key| known.contains(priority, key))
                {
                    continue;
                }
                let result = shared
                    .socket
                    .try_send_body(peer.id, frame.kind, body.clone());
                if result.is_ok() {
                    if let Some(key) = key {
                        known.remember(priority, key);
                    }
                }
                drop(known);
                match result {
                    Ok(()) => sent.push(peer),
                    Err(transport::SendError::Full) if attempt < 2 => retry.push(peer),
                    Err(_) => shared.close(peer.id),
                }
            }
            recipients = retry;
            if recipients.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        recipients = sent;
    }
}
fn map_codec_error(error: CodecError) -> SendError {
    match error {
        CodecError::UnsupportedKind(_) | CodecError::UnsupportedExtension => SendError::Unsupported,
        CodecError::InsufficientBudget => SendError::BudgetTooSmall,
        _ => SendError::FrameTooLarge,
    }
}
