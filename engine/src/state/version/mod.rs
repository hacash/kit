//! Link a block to its parent snapshot and rebuild a path above a durable anchor.

mod rebase;
pub use rebase::rebase_onto;
#[cfg(feature = "execute")]
pub(crate) use rebase::snapshot_from_steps;

use std::sync::Arc;

use field::Hash;
use sys::{errc, Rerr, Ret};

use super::delta::decode_delta_bytes;
use super::{FrozenDelta, MemSnapshot, ParentBind, SnapshotId, StateSnapshot};
use crate::codes;

/// One link of the local version chain (spec section 9.2). Constructed only
/// by the execute success path; fields are private, accessor reads only.
#[derive(Clone, Debug)]
pub struct VersionStep {
    parent: SnapshotId,
    child: SnapshotId,
    block_hash: Hash,
    delta: Arc<FrozenDelta>,
    checked_child: bool,
    receipts: Option<Arc<crate::receipts::BlockReceipts>>,
}

impl VersionStep {
    /// Recomputes and stores `child = H(parent || block_hash || delta_bytes)`.
    ///
    /// Production construction stays in the `execute_block` success path
    /// (spec section 9.2); the constructor is public so storage drivers and
    /// tests can simulate exactly those steps. Hosts must never forge steps
    /// outside an executed block — `Storage::commit_batch` re-verifies every
    /// child id, so forged content is rejected at commit time.
    pub fn new(parent: SnapshotId, block_hash: Hash, delta: Arc<FrozenDelta>) -> Self {
        let child = child_id_of(&parent, &block_hash, &delta);
        VersionStep {
            parent,
            child,
            block_hash,
            delta,
            checked_child: true,
            receipts: None,
        }
    }

    // Only used after our own MemOverlay::freeze calculated child_id_of
    // from this exact parent, block and immutable delta. Never deserialize
    // or accept an external backend's unchecked child through this path.
    #[cfg(feature = "execute")]
    pub(crate) fn from_mem_freeze(
        parent: SnapshotId,
        child: SnapshotId,
        block_hash: Hash,
        delta: Arc<FrozenDelta>,
    ) -> Self {
        Self {
            parent,
            child,
            block_hash,
            delta,
            checked_child: true,
            receipts: None,
        }
    }

    pub(crate) fn ensure_child(&self) -> Rerr {
        if self.checked_child {
            Ok(())
        } else {
            self.verify_child()
        }
    }

    /// Reconstruction WITHOUT verification, for backends that persist steps
    /// and for storage tests that must simulate a FORGED step (every honest
    /// load path goes through [`VersionStep::decode`], which verifies).
    /// `Storage::commit_batch` re-verifies every child id, so anything built
    /// through this hatch is rejected at commit time unless it genuinely
    /// satisfies the id formula.
    pub fn from_parts_unchecked(
        parent: SnapshotId,
        child: SnapshotId,
        block_hash: Hash,
        delta: Arc<FrozenDelta>,
    ) -> Self {
        VersionStep {
            parent,
            child,
            block_hash,
            delta,
            checked_child: false,
            receipts: None,
        }
    }

    pub fn parent(&self) -> SnapshotId {
        self.parent
    }

    pub fn child(&self) -> SnapshotId {
        self.child
    }

    pub fn block_hash(&self) -> Hash {
        self.block_hash
    }

    pub fn delta(&self) -> &Arc<FrozenDelta> {
        &self.delta
    }

    /// Receipts are auxiliary execution data, independent of state identity.
    pub fn receipts(&self) -> Option<&Arc<crate::receipts::BlockReceipts>> {
        self.receipts.as_ref()
    }

    #[cfg(feature = "execute")]
    pub(crate) fn set_receipts(&mut self, receipts: crate::receipts::BlockReceipts) {
        self.receipts = Some(Arc::new(receipts));
    }

    /// Recompute `child` from the formula; `Err(COMMIT_STEP_MALFORMED)` on
    /// mismatch (forged or corrupted step).
    pub fn verify_child(&self) -> Rerr {
        let expected = child_id_of(&self.parent, &self.block_hash, &self.delta);
        if expected != self.child {
            return Err(errc(
                codes::COMMIT_STEP_MALFORMED,
                "version step child id does not match H(parent || block_hash || delta_bytes)",
            ));
        }
        Ok(())
    }

    /// Serialized form for backends that persist steps
    /// (parent || child || block_hash || u32 BE delta_len || delta_bytes).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(96 + self.delta.delta_bytes().len());
        out.extend_from_slice(self.parent.as_bytes());
        out.extend_from_slice(self.child.as_bytes());
        out.extend_from_slice(self.block_hash.as_ref());
        out.extend_from_slice(&(self.delta.delta_bytes().len() as u32).to_be_bytes());
        out.extend_from_slice(self.delta.delta_bytes());
        out
    }

    /// Decode + verify a persisted step. Errors on truncation, corruption
    /// or a forged child id.
    pub fn decode(data: &[u8]) -> Ret<Self> {
        if data.len() < 96 + 4 {
            return Err(errc(
                codes::COMMIT_STEP_MALFORMED,
                "version step bytes truncated",
            ));
        }
        let mut at = 0usize;
        let take32 = |at: &mut usize| -> [u8; 32] {
            let mut b = [0u8; 32];
            b.copy_from_slice(&data[*at..*at + 32]);
            *at += 32;
            b
        };
        let parent = SnapshotId::new(take32(&mut at));
        let child = SnapshotId::new(take32(&mut at));
        let block_hash = Hash::from(take32(&mut at));
        let dlen =
            u32::from_be_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]]) as usize;
        at += 4;
        if data.len() != at + dlen {
            return Err(errc(
                codes::COMMIT_STEP_MALFORMED,
                "version step delta length mismatch",
            ));
        }
        let changes = decode_delta_bytes(&data[at..at + dlen])?;
        let delta = Arc::new(FrozenDelta::from_changes(changes));
        let mut step = VersionStep::from_parts_unchecked(parent, child, block_hash, delta);
        step.verify_child()?;
        step.checked_child = true;
        Ok(step)
    }
}

/// Deterministic child id: `H(parent_id || block_hash || delta_bytes)`
/// (spec section 9.2; identical formula to [`VersionStep::new`]).
pub(super) fn child_id_of(
    parent_id: &SnapshotId,
    block_hash: &Hash,
    delta: &FrozenDelta,
) -> SnapshotId {
    let mut buf = Vec::with_capacity(64 + delta.delta_bytes().len());
    buf.extend_from_slice(parent_id.as_bytes());
    buf.extend_from_slice(block_hash.as_ref());
    buf.extend_from_slice(delta.delta_bytes());
    SnapshotId::new(sys::calculate_hash(&buf))
}
