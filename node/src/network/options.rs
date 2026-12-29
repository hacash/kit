//! Bounds for incoming messages, peers, synchronization requests and retries.

use super::Duration;

#[derive(Clone, Copy, Debug)]
pub struct NetworkOptions {
    /// Local serving policy, independent of our download page preference.
    pub serve_max_hashes: u16,
    pub serve_max_blocks: u32,
    pub serve_max_bytes: u32,
    pub max_relay_messages: usize,
    pub max_relay_bytes: usize,
    pub max_orphan_bytes: usize,
    pub max_sources: usize,
    pub max_inbound_messages: usize,
    pub max_inbound_bytes: usize,
    pub max_source_inbound_messages: usize,
    pub max_source_inbound_bytes: usize,
    pub max_message_bytes: usize,
    pub fast_sync: bool,
    pub download_window: usize,
    pub download_batch_size: u32,
    pub download_batch_bytes: u32,
    /// Deadline from connection admission to the first Status only.
    pub status_timeout: Duration,
    /// Maximum stall awaiting an admitted range or ancestor request.
    /// Local queue pressure alone does not count against the peer.
    pub progress_timeout: Duration,
}

impl Default for NetworkOptions {
    fn default() -> Self {
        Self {
            serve_max_hashes: u16::MAX,
            serve_max_blocks: 10_000,
            serve_max_bytes: 20 * 1024 * 1024,
            max_relay_messages: 1024,
            max_relay_bytes: 16 * 1024 * 1024,
            max_orphan_bytes: 64 * 1024 * 1024,
            max_sources: 64,
            max_inbound_messages: 64,
            max_inbound_bytes: 96 * 1024 * 1024,
            max_source_inbound_messages: 16,
            max_source_inbound_bytes: 96 * 1024 * 1024,
            max_message_bytes: 32 * 1024 * 1024,
            fast_sync: false,
            download_window: 3,
            download_batch_size: 10_000,
            download_batch_bytes: 20 * 1024 * 1024,
            status_timeout: Duration::from_secs(10),
            progress_timeout: Duration::from_secs(60),
        }
    }
}

impl NetworkOptions {
    pub(super) fn hash_capacity(&self) -> u16 {
        u16::try_from(self.max_message_bytes / std::mem::size_of::<field::Hash>())
            .unwrap_or(u16::MAX)
    }
}
