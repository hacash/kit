//! Bind a decoded canonical block to its source and select the body retention policy.

use crate::storage::{BodyTicket, Storage};
use crate::{codes, Engine, ExecutionConfig};
use base::BlockRefOf;
use field::Hash;
use std::sync::Arc;
use sys::{errc, Bytes, Ret};

/// Where the canonical body is retained after the import.
pub enum FastBody {
    /// Fetch once from this engine's block store.
    Stored,
    /// Persist a new body before publishing its stable height.
    Import(Bytes),
    /// State-only reconstruction against a separate immutable archive.
    /// No local bodies or stable index are built. Not for live node stores.
    External(Bytes),
}

/// A body decoded by this engine's codec, never constructed from a caller's
/// unsealed BlockRef.
pub struct FastBlock<K: ExecutionConfig> {
    pub(super) block: BlockRefOf<K>,
    pub(super) origin: Arc<dyn Storage>,
    pub(super) retention: Retention,
}

pub(super) enum Retention {
    Stored(Option<BodyTicket>),
    Import,
    External,
}

impl<K: ExecutionConfig> Engine<K> {
    pub fn decode_fast(&self, height: u64, hash: Hash, source: FastBody) -> Ret<FastBlock<K>> {
        let (bytes, retention) = match source {
            FastBody::Stored => {
                let (bytes, ticket) = self.storage().load_for_replay(height, &hash)?;
                (bytes, Retention::Stored(ticket))
            }
            FastBody::Import(bytes) => (bytes, Retention::Import),
            FastBody::External(bytes) => (bytes, Retention::External),
        };
        let block = self.decode_block(bytes)?;
        if block.block().header.height != height || block.hash() != hash {
            return Err(errc(
                codes::IDENTITY_MISMATCH,
                "fast sync body disagrees with its index",
            ));
        }
        Ok(FastBlock {
            block,
            origin: self.storage().clone(),
            retention,
        })
    }
}
