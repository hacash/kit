//! One task per stream. The first completed branch ends the session and Drop publishes Closed.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use futures::{
    channel::oneshot,
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    FutureExt,
};
use runtime::{Permit, Runtime, TcpStream};

use super::flow_control::Budget;
use super::inbound::{InboundCredit, InboundEvent, InboundFrame, Ingress, QueuedInbound};
use super::outbound::QueuedOutbound;
use super::{ConnectionId, ControlBudget, Shared, TransportConfig};
use crate::frame::{checksum, Frame, Header, FRAME_HEADER_SIZE};

// Small packets can complete without reaching an I/O wait. Bound each poll
// so the other direction and cancellation can make progress.
const FRAME_BATCH: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseReason {
    Disconnected,
    Shutdown,
    RemoteEof,
    InboundClosed,
    InvalidFrameLength,
    InvalidChecksum,
    ReadError(io::ErrorKind),
    ReadTimeout,
    WriteError(io::ErrorKind),
    WriteTimeout,
    InvalidOutboundBody,
    TaskAborted,
}

pub(super) struct Session {
    pub(super) id: ConnectionId,
    pub(super) runtime: Runtime,
    pub(super) state: Arc<Shared>,
    pub(super) ingress: Ingress,
    pub(super) slot: Option<Permit>,
    pub(super) status: Option<oneshot::Sender<CloseReason>>,
    pub(super) reason: CloseReason,
}

impl Session {
    pub(super) async fn run(
        mut self,
        stream: TcpStream,
        outbound: async_channel::Receiver<QueuedOutbound>,
        disconnected: super::Stop,
        stopping: super::Stop,
    ) {
        let (mut reader, mut writer) = stream.split();
        let config = &self.state.config;
        self.reason = futures::select_biased! {
            _ = stopping.wait().fuse() => CloseReason::Shutdown,
            _ = disconnected.wait().fuse() => CloseReason::Disconnected,
            _ = self.ingress.events.closed().fuse() => CloseReason::InboundClosed,
            reason = read_frames(&self.runtime, &mut reader, &self.ingress, self.id, config, &self.state.control).fuse() => reason,
            reason = write_frames(&self.runtime, &mut writer, outbound, config.write_timeout).fuse() => reason,
        };
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.state
            .connections
            .write()
            .expect("transport connections")
            .remove(&self.id);
        if let Some(status) = self.status.take() {
            let _ = status.send(self.reason);
        }
        // Each connection holds one slot until its final event is polled.
        // Thus close can always enqueue even when frame permits are exhausted.
        let _ = self.ingress.events.try_send(QueuedInbound {
            event: InboundEvent::Closed {
                id: self.id,
                reason: self.reason,
            },
            _connection_slot: self.slot.take(),
        });
    }
}

async fn read_frames(
    runtime: &Runtime,
    reader: &mut (impl AsyncRead + Unpin),
    ingress: &Ingress,
    id: ConnectionId,
    config: &TransportConfig,
    control: &ControlBudget,
) -> CloseReason {
    let peer = Budget::new(config.peer_inbound_frames, config.peer_inbound_bytes);
    let peer_control = control.peer();
    let mut delivered = 0;
    loop {
        let mut wire_header = [0; FRAME_HEADER_SIZE];
        match reader.read(&mut wire_header[..1]).await {
            Ok(0) => return CloseReason::RemoteEof,
            Ok(_) => {}
            Err(error) => return CloseReason::ReadError(error.kind()),
        }
        if let Err(reason) =
            read_fragment(runtime, reader, &mut wire_header[1..], config.read_timeout).await
        {
            return reason;
        }
        let header = Header::decode(wire_header);
        if header.length > config.max_frame_bytes {
            return CloseReason::InvalidFrameLength;
        }
        let (peer, mount) = if control.contains(header.kind, header.length) {
            (&peer_control, &ingress.control)
        } else {
            (&peer, &ingress.budget)
        };
        let bytes = (header.length + FRAME_HEADER_SIZE) as u32;
        let credit = InboundCredit {
            _peer: peer.acquire(bytes).await,
            _mount: mount.acquire(bytes).await,
        };
        let mut body = vec![0; header.length];
        if let Err(reason) = read_fragment(runtime, reader, &mut body, config.read_timeout).await {
            return reason;
        }
        if checksum(header.kind, &body).await != header.checksum {
            return CloseReason::InvalidChecksum;
        }
        let frame = Frame {
            kind: header.kind,
            body,
        };
        if ingress
            .events
            .try_send(QueuedInbound {
                event: InboundEvent::Message(InboundFrame { id, frame, credit }),
                _connection_slot: None,
            })
            .is_err()
        {
            return CloseReason::InboundClosed;
        }
        delivered += 1;
        if delivered == FRAME_BATCH {
            delivered = 0;
            runtime.yield_now().await;
        }
    }
}

async fn read_fragment(
    runtime: &Runtime,
    reader: &mut (impl AsyncRead + Unpin),
    bytes: &mut [u8],
    deadline: Duration,
) -> Result<(), CloseReason> {
    if bytes.is_empty() {
        return Ok(());
    }
    match runtime.timeout(deadline, reader.read_exact(bytes)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(CloseReason::ReadError(error.kind())),
        Err(_) => Err(CloseReason::ReadTimeout),
    }
}

pub(super) async fn write_frames(
    runtime: &Runtime,
    writer: &mut (impl AsyncWrite + Unpin),
    outbound: async_channel::Receiver<QueuedOutbound>,
    deadline: Duration,
) -> CloseReason {
    let mut written = 0;
    while let Ok(frame) = outbound.recv().await {
        let body: &[u8] = frame.body.as_ref().as_ref();
        if body.len() != frame.length {
            return CloseReason::InvalidOutboundBody;
        }
        let header = Header::encode(frame.kind, body.len(), checksum(frame.kind, body).await);
        let result = runtime
            .timeout(deadline, async {
                writer.write_all(&header).await?;
                writer.write_all(body).await
            })
            .await;
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return CloseReason::WriteError(error.kind()),
            Err(_) => return CloseReason::WriteTimeout,
        }
        written += 1;
        if written == FRAME_BATCH {
            written = 0;
            runtime.yield_now().await;
        }
    }
    CloseReason::Disconnected
}
