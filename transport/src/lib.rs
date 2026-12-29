//! Transport for established TCP connections on a host-provided runtime.
//!
//! [`Transport::new`] returns a mount and one [`Inbound`] stream.
//! Register a socket with [`Transport::register`], send through a cloned
//! [`TransportSender`], and join the socket tasks with [`Transport::shutdown`].
//! The host handles dialing, handshakes and application-level routing.

#![forbid(unsafe_code)]

mod frame;
mod transport;

pub use frame::{read_frame, write_frame, Frame, FRAME_HEADER_SIZE, MAX_FRAME_BYTES};
pub use transport::{
    CloseReason, ConfigError, Connection, ConnectionId, Inbound, InboundCredit, InboundEvent,
    InboundFrame, RegisterError, SendError, Transport, TransportConfig, TransportSender,
};
