//! Write a completed batch and return the durable snapshot that the cursor may adopt.

use crate::codes;
use crate::state::StateSnapshot;
use crate::storage::{BodyTicket, SharedStorageBatch, Storage};
use std::sync::Arc;
use sys::{errc, Ret};

pub struct FastCommit {
    pub(super) storage: Arc<dyn Storage>,
    pub(super) base_generation: u64,
    pub(super) batch: SharedStorageBatch,
    pub(super) tickets: Vec<BodyTicket>,
}

pub struct FastReceipt {
    pub(super) storage: Arc<dyn Storage>,
    pub(super) snapshot: Arc<dyn StateSnapshot>,
}

impl FastCommit {
    pub fn write(self) -> Ret<FastReceipt> {
        let base = self.storage.durable_snapshot();
        // A stale metadata-only write can have the same snapshot id. Pin
        // both the planned generation and the first version's exact parent.
        if base.checkpoint_record().generation() != self.base_generation
            || self.batch.steps[0].parent() != base.id()
        {
            return Err(errc(
                codes::COMMIT_BASE_STALE,
                "fast sync write out of order",
            ));
        }
        let snapshot = self
            .storage
            .commit_replay(base.as_ref(), self.batch, &self.tickets)?;
        Ok(FastReceipt {
            storage: self.storage,
            snapshot,
        })
    }
}
