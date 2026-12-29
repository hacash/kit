//! Durable rows, read-through descendants and scoped in-memory writes.

use std::collections::BTreeMap;
use std::sync::Arc;

use field::Hash;
use sys::{Rerr, Ret};

use super::version::child_id_of;
use super::{
    empty_store_id, Checkpoint, FrozenDelta, ParentBind, SnapshotId, StateOverlay, StateRead,
    StateSnapshot,
};

/// The shared EMPTY placeholder snapshot both reference backends hand out
/// while uninitialized (empty rows, zero bind, zero checkpoint). Every
/// mutating path rejects until `initialize`, so the placeholder only has to
/// answer reads consistently.
pub(crate) fn empty_placeholder_snapshot() -> MemSnapshot {
    let id = empty_store_id();
    MemSnapshot::new(
        None,
        None,
        Some(Arc::new(BTreeMap::new())),
        ParentBind {
            height: 0,
            block_hash: Hash::default(),
        },
        id,
        0,
        Checkpoint::new(0, id, 0, Hash::default()),
    )
}

/// Both detached simulations and durable memory generations can serve
/// immutable base rows without converting or copying their maps.
pub(crate) trait DurableRows: Send + Sync {
    fn read_row(&self, key: &[u8]) -> Option<Vec<u8>>;
    fn visit_rows(&self, visit: &mut dyn FnMut(&[u8], &[u8]));
}

impl DurableRows for BTreeMap<Vec<u8>, Vec<u8>> {
    fn read_row(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.get(key).cloned()
    }
    fn visit_rows(&self, visit: &mut dyn FnMut(&[u8], &[u8])) {
        for (key, value) in self {
            visit(key, value);
        }
    }
}

impl DurableRows for crate::persist_map::PersistMap {
    fn read_row(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.get(key)
    }
    fn visit_rows(&self, visit: &mut dyn FnMut(&[u8], &[u8])) {
        self.visit(visit)
    }
}

/// An immutable in-memory state version.
///
/// Durable bases pin immutable rows (`rows = Some`); frozen children
/// and rebased handles are READ-THROUGH (`delta` first, then the parent
/// chain), so `rebase_onto` never needs to copy state bytes — only handles
/// are re-created, and every id is preserved.
#[derive(Clone)]
pub struct MemSnapshot {
    parent: Option<Arc<dyn StateSnapshot>>,
    delta: Option<Arc<FrozenDelta>>,
    rows: Option<Arc<dyn DurableRows>>,
    bind: ParentBind,
    id: SnapshotId,
    depth: u64,
    checkpoint: Checkpoint,
}

impl MemSnapshot {
    pub(crate) fn new(
        parent: Option<Arc<dyn StateSnapshot>>,
        delta: Option<Arc<FrozenDelta>>,
        rows: Option<Arc<dyn DurableRows>>,
        bind: ParentBind,
        id: SnapshotId,
        depth: u64,
        checkpoint: Checkpoint,
    ) -> Self {
        MemSnapshot {
            parent,
            delta,
            rows,
            bind,
            id,
            depth,
            checkpoint,
        }
    }
}

impl StateRead for MemSnapshot {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        if let Some(delta) = &self.delta {
            match delta.changes().get(key) {
                Some(Some(v)) => return Ok(Some(v.clone())),
                // Tombstone shadows the whole chain below (D24 discipline).
                Some(None) => return Ok(None),
                None => {}
            }
        }
        match (&self.parent, &self.rows) {
            (Some(parent), _) => parent.get(key),
            (None, Some(rows)) => Ok(rows.read_row(key)),
            (None, None) => Ok(None),
        }
    }
}

impl StateSnapshot for MemSnapshot {
    fn fork(&self) -> Box<dyn StateOverlay> {
        let me: Arc<dyn StateSnapshot> = Arc::new(self.clone());
        Box::new(MemOverlay::new(me))
    }

    fn parent(&self) -> Option<Arc<dyn StateSnapshot>> {
        self.parent.clone()
    }

    fn delta(&self) -> Option<&Arc<FrozenDelta>> {
        self.delta.as_ref()
    }

    fn depth(&self) -> u64 {
        self.depth
    }

    fn bind(&self) -> ParentBind {
        self.bind
    }

    fn id(&self) -> SnapshotId {
        self.id
    }

    fn checkpoint_record(&self) -> Checkpoint {
        self.checkpoint.clone()
    }

    fn visit_ordered(&self, f: &mut dyn FnMut(&[u8], &[u8])) -> bool {
        if self.parent.is_some() {
            return false;
        }
        let Some(rows) = &self.rows else {
            return false;
        };
        rows.visit_rows(f);
        true
    }
}

/// A writable overlay over one snapshot with a layered stack of
/// `BTreeMap` layers with `u64` depth tokens, following the
/// `base::state::LayeredState` discipline — the root layer (token 0) always
/// exists, `checkpoint` pushes a scope, `commit_to` merges scopes upward
/// (later writes win), `rollback_to` drops them. Tombstones shadow the base.
pub struct MemOverlay {
    base: Arc<dyn StateSnapshot>,
    layers: Vec<BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
    producing_bind: Option<ParentBind>,
}

impl MemOverlay {
    pub(crate) fn new(base: Arc<dyn StateSnapshot>) -> Self {
        MemOverlay {
            base,
            layers: vec![BTreeMap::new()],
            producing_bind: None,
        }
    }

    /// Validate a depth token; returns the target stack length (token + 1
    /// layers).
    fn token_target(&self, token: u64) -> Ret<usize> {
        if token as usize >= self.layers.len() {
            return Err(sys::errc(
                sys::codes::INVALID_FORMAT,
                format!(
                    "overlay token {} is above the current depth {}",
                    token,
                    self.layers.len() - 1
                ),
            ));
        }
        Ok(token as usize + 1)
    }
}

impl StateRead for MemOverlay {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        for layer in self.layers.iter().rev() {
            match layer.get(key) {
                Some(Some(v)) => return Ok(Some(v.clone())),
                Some(None) => return Ok(None),
                None => continue,
            }
        }
        self.base.get(key)
    }
}

impl StateOverlay for MemOverlay {
    fn set(&mut self, key: &[u8], value: Vec<u8>) {
        let top = self.layers.last_mut().expect("root overlay always present");
        top.insert(key.to_vec(), Some(value));
    }

    fn del(&mut self, key: &[u8]) {
        let top = self.layers.last_mut().expect("root overlay always present");
        top.insert(key.to_vec(), None);
    }

    fn checkpoint(&mut self) -> u64 {
        let token = (self.layers.len() - 1) as u64;
        self.layers.push(BTreeMap::new());
        token
    }

    fn commit_to(&mut self, token: u64) -> Rerr {
        let target = self.token_target(token)?;
        while self.layers.len() > target {
            let top = self.layers.pop().expect("target checked above");
            let parent = self.layers.last_mut().expect("parent layer exists");
            if parent.is_empty() {
                *parent = top;
            } else {
                parent.extend(top);
            }
        }
        Ok(())
    }

    fn rollback_to(&mut self, token: u64) -> Rerr {
        let target = self.token_target(token)?;
        self.layers.truncate(target);
        Ok(())
    }

    fn stamp_producing_bind(&mut self, bind: ParentBind) {
        self.producing_bind = Some(bind);
    }

    fn freeze(mut self: Box<Self>) -> Ret<(Arc<dyn StateSnapshot>, Arc<FrozenDelta>)> {
        if self.layers.len() != 1 {
            return Err(sys::errc(
                sys::codes::INVALID_FORMAT,
                format!(
                    "freeze with {} open scope(s); commit or roll back every scope first",
                    self.layers.len() - 1
                ),
            ));
        }
        let changes = std::mem::take(&mut self.layers[0]);
        let delta = Arc::new(FrozenDelta::from_changes(changes));
        let bind = self.producing_bind.unwrap_or_else(|| self.base.bind());
        let id = child_id_of(&self.base.id(), &bind.block_hash, &delta);
        let depth = self.base.depth() + 1;
        let checkpoint = self.base.checkpoint_record();
        let snapshot = MemSnapshot::new(
            Some(self.base),
            Some(Arc::clone(&delta)),
            None,
            bind,
            id,
            depth,
            checkpoint,
        );
        Ok((Arc::new(snapshot) as Arc<dyn StateSnapshot>, delta))
    }
}
