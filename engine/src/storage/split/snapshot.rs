//! Pinned state and metadata, with the on-disk checkpoint format.

use std::sync::Arc;

use field::Hash;
use sys::{errc, Rerr, Ret};

use super::{state_corrupt, SplitSnapshot, FORMAT, MANIFEST, META, STATE};
use crate::state::{
    genesis_snapshot_id, Checkpoint, FrozenDelta, MemOverlay, ParentBind, SnapshotId, StateOverlay,
    StateRead, StateSnapshot,
};
use crate::storage::DBRead;

/// Logical state rows and checkpoint from the same pinned database generation.
pub struct StoredState<'a> {
    policy: chain_policy::ChainPolicy,
    db: &'a dyn DBRead,
    checkpoint: Checkpoint,
}

impl<'a> StoredState<'a> {
    pub fn read(db: &'a dyn DBRead, ctx: chain_policy::DecodeContext) -> Ret<Self> {
        let raw = db
            .get(MANIFEST)?
            .ok_or_else(|| state_corrupt("missing state checkpoint"))?;
        Ok(Self {
            policy: ctx.address_policy.clone(),
            db,
            checkpoint: decode_manifest(&raw)?.0,
        })
    }

    pub fn verify_identity(&self, chain_id: u32, genesis: Hash) -> Rerr {
        crate::genesis::verify_identity(|key| self.db.get(&key_with(META, key)), chain_id, genesis)
    }

    pub fn checkpoint(&self) -> &Checkpoint {
        &self.checkpoint
    }

    pub fn scan(&self, mut visit: impl FnMut(&[u8], &[u8]) -> Rerr) -> Rerr {
        self.db
            .try_scan_prefix(&[STATE], &mut |key, value| visit(&key[1..], value))
    }

    /// Export only identity, checkpoint, requested lookup keys and logical state.
    /// Never expose private storage metadata or the writable backend.
    pub fn export(
        snapshot: &dyn StateSnapshot,
        lookups: &[&[u8]],
        mut header: impl FnMut(&[u8], Option<&[u8]>) -> Rerr,
        mut rows: impl FnMut(&[u8], &[u8]) -> Rerr,
    ) -> Rerr {
        use crate::genesis::{META_ENGINE_IDENTITY, META_GENESIS_FLAG};
        let pinned = snapshot
            .as_any()
            .and_then(|s| s.downcast_ref::<SplitSnapshot>())
            .ok_or_else(|| errc("snapshot_backend", "expected a durable split snapshot"))?;
        let db = &pinned.db;
        header(MANIFEST, db.get(MANIFEST)?.as_deref())?;
        for meta in [META_ENGINE_IDENTITY, META_GENESIS_FLAG] {
            let key = key_with(META, meta);
            header(&key, db.get(&key)?.as_deref())?;
        }
        for lookup in lookups {
            let key = key_with(STATE, lookup);
            header(&key, db.get(&key)?.as_deref())?;
        }
        db.try_scan_prefix(&[STATE], &mut rows)
    }
}

impl base::state::StateRead for StoredState<'_> {
    fn decode_context(&self) -> chain_policy::DecodeContext<'_> {
        self.policy.context()
    }
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.db.get(&key_with(STATE, key))
    }
}

impl StateRead for SplitSnapshot {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.db.get(&key_with(STATE, key))
    }
}

impl StateSnapshot for SplitSnapshot {
    fn fork(&self) -> Box<dyn StateOverlay> {
        Box::new(MemOverlay::new(Arc::new(self.clone())))
    }

    fn parent(&self) -> Option<Arc<dyn StateSnapshot>> {
        None
    }

    fn delta(&self) -> Option<&Arc<FrozenDelta>> {
        None
    }

    fn depth(&self) -> u64 {
        0
    }

    fn bind(&self) -> ParentBind {
        ParentBind {
            height: self.checkpoint.height(),
            block_hash: self.checkpoint.hash(),
        }
    }

    fn id(&self) -> SnapshotId {
        self.checkpoint.snapshot()
    }

    fn checkpoint_record(&self) -> Checkpoint {
        self.checkpoint.clone()
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
}

pub(super) fn key_with(namespace: u8, key: &[u8]) -> Vec<u8> {
    let mut physical = Vec::with_capacity(1 + key.len());
    physical.push(namespace);
    physical.extend_from_slice(key);
    physical
}

pub(super) fn encode_manifest(checkpoint: &Checkpoint, marker: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(84 + marker.len());
    bytes.extend_from_slice(FORMAT);
    bytes.extend_from_slice(&checkpoint.generation().to_be_bytes());
    bytes.extend_from_slice(&checkpoint.height().to_be_bytes());
    bytes.extend_from_slice(checkpoint.snapshot().as_bytes());
    bytes.extend_from_slice(checkpoint.hash().as_ref());
    bytes.extend_from_slice(marker);
    bytes
}

pub(super) fn decode_manifest(bytes: &[u8]) -> Ret<(Checkpoint, &[u8])> {
    let Some((format, rest)) = bytes.split_first_chunk::<4>() else {
        return Err(state_corrupt("truncated split-state manifest"));
    };
    if format != FORMAT {
        return Err(state_corrupt("unrecognized split-state manifest format"));
    }
    let (generation, rest) = take(rest)?;
    let (height, rest) = take(rest)?;
    let (id, rest) = take(rest)?;
    let (hash, marker) = take(rest)?;
    let generation = u64::from_be_bytes(generation);
    let height = u64::from_be_bytes(height);
    let id = SnapshotId::new(id);
    let hash = Hash::from(hash);
    if (generation == 0 && height != 0) || (height == 0 && id != genesis_snapshot_id(&hash)) {
        return Err(state_corrupt("inconsistent split-state checkpoint"));
    }
    Ok((Checkpoint::new(generation, id, height, hash), marker))
}

fn take<const N: usize>(bytes: &[u8]) -> Ret<([u8; N], &[u8])> {
    bytes
        .split_first_chunk()
        .map(|(field, rest)| (*field, rest))
        .ok_or_else(|| state_corrupt("truncated split-state manifest"))
}
