//! Overlay the active batch on its predecessor and the last durable generation.

use super::Changes;
use crate::state::{
    Checkpoint, MemOverlay, ParentBind, SnapshotId, StateOverlay, StateRead, StateSnapshot,
};
use std::sync::Arc;
use sys::Ret;

#[derive(Clone)]
pub(super) struct View {
    pub(super) durable: Arc<dyn StateSnapshot>,
    pub(super) previous: Arc<Changes>,
    pub(super) active: Arc<Changes>,
    pub(super) bind: ParentBind,
    pub(super) id: SnapshotId,
}

impl StateRead for View {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        match self.active.get(key).or_else(|| self.previous.get(key)) {
            Some(value) => Ok(value.clone()),
            None => self.durable.get(key),
        }
    }
}

// Private materialized read root, used solely to fork a fresh MemOverlay.
// It never escapes to Storage as a durable base.
impl StateSnapshot for View {
    fn fork(&self) -> Box<dyn StateOverlay> {
        Box::new(MemOverlay::new(Arc::new(self.clone())))
    }
    fn parent(&self) -> Option<Arc<dyn StateSnapshot>> {
        None
    }
    fn delta(&self) -> Option<&Arc<crate::state::FrozenDelta>> {
        None
    }
    fn depth(&self) -> u64 {
        0
    }
    fn id(&self) -> SnapshotId {
        self.id
    }
    fn bind(&self) -> ParentBind {
        self.bind
    }
    fn checkpoint_record(&self) -> Checkpoint {
        self.durable.checkpoint_record()
    }
}
