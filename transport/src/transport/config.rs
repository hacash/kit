//! Per-mount and per-peer limits. Both must admit at least one maximum-sized frame.

use std::fmt;
use std::time::Duration;

use runtime::Semaphore;

use crate::frame::{FRAME_HEADER_SIZE, MAX_FRAME_BYTES};

/// The allocation limits of an independently mounted transport.
#[derive(Clone, Debug)]
pub struct TransportConfig {
    /// Active registrations plus closed registrations whose events are still queued.
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    pub inbound_frames: usize,
    pub inbound_bytes: usize,
    pub peer_inbound_frames: usize,
    pub peer_inbound_bytes: usize,
    pub outbound_frames: usize,
    pub outbound_bytes: usize,
    pub peer_outbound_frames: usize,
    pub peer_outbound_bytes: usize,
    /// Time to finish a started header or body, excluding time spent waiting
    /// for local ingress capacity.
    pub read_timeout: Duration,
    /// Time to write a frame header and body after the writer takes it from its queue.
    pub write_timeout: Duration,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            max_connections: 64,
            max_frame_bytes: MAX_FRAME_BYTES,
            inbound_frames: 128,
            inbound_bytes: 64 * 1024 * 1024,
            peer_inbound_frames: 16,
            peer_inbound_bytes: 64 * 1024 * 1024,
            outbound_frames: 256,
            outbound_bytes: 128 * 1024 * 1024,
            peer_outbound_frames: 16,
            peer_outbound_bytes: 64 * 1024 * 1024,
            read_timeout: Duration::from_secs(60),
            write_timeout: Duration::from_secs(10),
        }
    }
}

impl TransportConfig {
    pub(super) fn validate(&self) -> Result<(), ConfigError> {
        if self.max_frame_bytes > MAX_FRAME_BYTES {
            return Err(ConfigError("max_frame_bytes"));
        }
        if self.read_timeout.is_zero() {
            return Err(ConfigError("read_timeout"));
        }
        if self.write_timeout.is_zero() {
            return Err(ConfigError("write_timeout"));
        }
        for (name, limit) in [
            ("max_connections", self.max_connections),
            ("inbound_frames", self.inbound_frames),
            ("inbound_bytes", self.inbound_bytes),
            ("peer_inbound_frames", self.peer_inbound_frames),
            ("peer_inbound_bytes", self.peer_inbound_bytes),
            ("outbound_frames", self.outbound_frames),
            ("outbound_bytes", self.outbound_bytes),
            ("peer_outbound_frames", self.peer_outbound_frames),
            ("peer_outbound_bytes", self.peer_outbound_bytes),
        ] {
            if limit == 0 || limit > Semaphore::MAX_PERMITS {
                return Err(ConfigError(name));
            }
        }
        for (name, bytes) in [
            ("inbound_bytes", self.inbound_bytes),
            ("peer_inbound_bytes", self.peer_inbound_bytes),
            ("outbound_bytes", self.outbound_bytes),
            ("peer_outbound_bytes", self.peer_outbound_bytes),
        ] {
            if bytes < self.max_frame_bytes + FRAME_HEADER_SIZE {
                return Err(ConfigError(name));
            }
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct ConfigError(pub &'static str);

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid transport limit {}", self.0)
    }
}

impl std::error::Error for ConfigError {}
