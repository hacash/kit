//! State changes, immutable bodies and marker published as a single generation.

use field::Hash;
use sys::{Bytes, Rerr};

use crate::state::VersionStep;

/// Commit marker carried with a state batch (spec section 9.3). `marker` is
/// chain-defined and opaque to the engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitMeta {
    pub height: u64,
    pub hash: Hash,
    pub marker: Vec<u8>,
}

/// The unit of atomic persistence. Moved by value into
/// [`crate::storage::Storage::commit_batch`].
pub struct StorageBatchData<B> {
    /// Ordered steps relative to the current durable base; may span many
    /// blocks (fast sync). Empty = metadata-only batch.
    pub steps: Vec<VersionStep>,
    /// Content-addressed block bodies `(height, hash, data)`; height 0 is
    /// rejected (genesis is never a stored body).
    pub bodies: Vec<(u64, Hash, B)>,
    /// Chain metadata / indexes (independent namespace).
    pub meta_puts: Vec<(Vec<u8>, Vec<u8>)>,
    pub meta_dels: Vec<Vec<u8>>,
    /// If present, atomically published with the rest of the batch.
    pub state_marker: Option<CommitMeta>,
}

/// A storage batch with owned vector bodies.
pub type StorageBatch = StorageBatchData<Vec<u8>>;
/// A storage batch that can retain existing immutable body buffers.
pub type SharedStorageBatch = StorageBatchData<Bytes>;

impl<B> StorageBatchData<B> {
    fn map_bodies<T>(self, convert: impl Fn(B) -> T) -> StorageBatchData<T> {
        StorageBatchData {
            steps: self.steps,
            bodies: self
                .bodies
                .into_iter()
                .map(|(height, hash, data)| (height, hash, convert(data)))
                .collect(),
            meta_puts: self.meta_puts,
            meta_dels: self.meta_dels,
            state_marker: self.state_marker,
        }
    }

    /// An empty batch is always rejected; metadata-only batches need at
    /// least one meta or marker change.
    pub fn validate_shape(&self) -> Rerr {
        if self.steps.is_empty()
            && self.bodies.is_empty()
            && self.meta_puts.is_empty()
            && self.meta_dels.is_empty()
            && self.state_marker.is_none()
        {
            return Err(sys::errc(
                crate::codes::COMMIT_REJECTED,
                "empty storage batch (no steps, no bodies, no meta, no marker)",
            ));
        }
        for (height, _, _) in &self.bodies {
            if *height == 0 {
                return Err(sys::errc(
                    crate::codes::COMMIT_REJECTED,
                    "genesis block (height 0) must not be stored as a body",
                ));
            }
        }
        Ok(())
    }
}

impl From<StorageBatch> for SharedStorageBatch {
    fn from(batch: StorageBatch) -> Self {
        batch.map_bodies(Bytes::from_vec)
    }
}

impl From<SharedStorageBatch> for StorageBatch {
    fn from(batch: SharedStorageBatch) -> Self {
        batch.map_bodies(Bytes::into_vec)
    }
}
