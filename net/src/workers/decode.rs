//! Schedule opaque packets under allocation budgets and dispatch decoded objects.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use chain::ChainConfig;
use node::network::{
    Decoded, IngressError, IngressLease, MessageCodec, NodeHandler, Priority, ReplyOnce, Response,
    SendError, SourceId,
};
use node::LocalChain;
use sys::Bytes;
use transport::{ConnectionId, InboundFrame};

use super::{Binding, Shared};
use crate::message_codec::{EncodedMessage, WireMessage};
use crate::WireExtension;

pub(crate) struct Decode<C: ChainConfig + 'static, X: WireExtension> {
    pub(super) id: ConnectionId,
    binding: Arc<Binding<C, X>>,
    pub(super) priority: Priority,
    packet: Option<EncodedMessage>,
    charge: usize,
    raw_credit: Option<transport::InboundCredit>,
    lease: Option<IngressLease>,
    message: Option<WireMessage<LocalChain<C, X>>>,
    reply: Option<ReplyOnce<LocalChain<C, X>>>,
}

pub(super) fn fail<C: ChainConfig + 'static, X: WireExtension>(
    shared: &Shared<C, X>,
    binding: &Binding<C, X>,
    id: ConnectionId,
) {
    binding.active.store(false, Ordering::Release);
    shared.close(id);
}

pub(super) fn decode<C: ChainConfig + 'static, X: WireExtension>(
    shared: &Arc<Shared<C, X>>,
    ingress: &dyn NodeHandler<LocalChain<C, X>>,
    mut job: Decode<C, X>,
) -> Option<Decode<C, X>> {
    if !job.binding.active.load(Ordering::Acquire) {
        return None;
    }
    if job.lease.is_none() {
        let control = job.priority == Priority::High && job.charge <= super::CONTROL_FRAME_BYTES;
        let credits = if control {
            shared
                .control_in
                .reserve(super::CONTROL_FRAME_BYTES)
                .zip(job.binding.control_in.reserve(super::CONTROL_FRAME_BYTES))
        } else {
            shared
                .decoded
                .reserve_for(job.priority, job.charge)
                .zip(job.binding.decoded.reserve_for(job.priority, job.charge))
        };
        let Some(credits) = credits else {
            return Some(job);
        };
        job.lease = Some(IngressLease::new(credits));
        drop(job.raw_credit.take());
    }
    if let Some(packet) = job.packet.take() {
        match job.binding.codec.decode(packet) {
            Ok(Decoded::Message(message)) => {
                // Commit knowledge before the callback. The router may
                // synchronously rebroadcast while this worker is still here.
                if let Some(key) = message.dedup_key() {
                    job.binding
                        .known
                        .lock()
                        .expect("peer knowledge")
                        .remember(message.priority(), key);
                }
                job.message = Some(message);
            }
            Ok(Decoded::Reply(packet)) => {
                if shared
                    .socket
                    .try_send_body(job.id, packet.kind, packet.body)
                    .is_err()
                {
                    fail(shared, &job.binding, job.id);
                }
                return None;
            }
            Ok(Decoded::Ignore) => return None,
            Err(_) => {
                fail(shared, &job.binding, job.id);
                return None;
            }
        }
    }
    if !job.binding.active.load(Ordering::Acquire) {
        return None;
    }
    let source = SourceId(job.id.get());
    let result = match job.message.as_ref()? {
        WireMessage::Notice(notice) => {
            ingress.on_notice(source, notice.clone(), job.lease.as_ref())
        }
        WireMessage::Request(request) => {
            let reply = job.reply.take().unwrap_or_else(|| {
                let adapter = Arc::downgrade(shared);
                let binding = Arc::downgrade(&job.binding);
                let peer = job.id;
                let id = request.id;
                ReplyOnce::new(move |result| {
                    let shared = adapter.upgrade().ok_or(SendError::Stopped)?;
                    let binding = binding.upgrade().ok_or(SendError::Disconnected)?;
                    let response = match result {
                        Ok(answer) => WireMessage::Response(id, answer),
                        Err(reason) if binding.codec.current => WireMessage::Error(id, reason),
                        Err(_) => return Ok(()), // no failure envelope on a legacy session
                    };
                    shared.enqueue(std::iter::once((peer, binding)), response)
                })
            });
            ingress
                .on_request(source, request.query, reply, job.lease.as_ref())
                .map_err(|(err, reply)| {
                    job.reply = Some(reply);
                    err
                })
        }
        WireMessage::Error(id, failure) => {
            if let Some(sender) = job.binding.codec.calls.take(*id) {
                let _ = sender.send(Err(*failure));
            }
            return None;
        }
        WireMessage::Response(id, answer) => {
            if let Some(sender) = job.binding.codec.calls.take(*id) {
                let _ = sender.send(Ok(Response::new(answer.clone(), job.lease.take())));
            }
            return None;
        }
    };
    match result {
        Ok(()) => None,
        Err(IngressError::Full) => Some(job),
        Err(_) => {
            fail(shared, &job.binding, job.id);
            None
        }
    }
}

pub(super) fn prepare_decode<C: ChainConfig + 'static, X: WireExtension>(
    shared: &Arc<Shared<C, X>>,
    message: InboundFrame,
    ingress: &dyn NodeHandler<LocalChain<C, X>>,
) -> Option<Decode<C, X>> {
    let id = message.connection_id();
    let binding = shared.binding(id)?;
    if !binding.active.load(Ordering::Acquire) {
        return None;
    }
    let frame = message.frame();
    shared.peers.touch(id);
    match frame.kind {
        18 if frame.body.is_empty() => {
            let _ = shared.socket.try_send_body(id, 19, []);
            return None;
        }
        20 if frame.body.is_empty() => {
            let _ = shared
                .socket
                .try_send_body(id, 21, shared.peers.addresses());
            return None;
        }
        21 => {
            let requested = binding
                .addr_requested
                .lock()
                .expect("peer discovery request")
                .take();
            if binding.codec.matched_status()
                && requested
                    .is_some_and(|time| time.elapsed() <= std::time::Duration::from_secs(30))
            {
                shared.peers.learn(&frame.body);
            }
            return None;
        }
        19 => return None,
        22 => {
            fail(shared, &binding, id);
            return None;
        }
        _ => {}
    }
    let (priority, objects) = match binding.codec.inspect(frame.kind, &frame.body) {
        Ok(value) => value?,
        Err(_) => {
            fail(shared, &binding, id);
            return None;
        }
    };
    let charge = frame
        .body
        .len()
        .saturating_mul(4)
        .saturating_add(objects.saturating_mul(256));
    let (frame, raw_credit) = message.into_parts();
    let body = Bytes::from_vec(frame.body);
    let job = Decode {
        id,
        binding,
        priority,
        packet: Some(EncodedMessage {
            kind: frame.kind,
            body,
        }),
        charge,
        raw_credit: Some(raw_credit),
        lease: None,
        message: None,
        reply: None,
    };
    // Before the first Status the codec admits only fixed-size handshake
    // packets. Deliver those in socket order so a following block or request
    // cannot overtake the Status in the weighted worker queues.
    if !job.binding.codec.matched_status() {
        return decode(shared, ingress, job);
    }
    Some(job)
}
