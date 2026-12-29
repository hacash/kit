//! A snapshot can parent several independent forks. Its overlay accumulates
//! writes until a successful freeze produces a new snapshot and a sorted delta.
//!
//! - [`StateOverlay::checkpoint`] returns a temporary depth token for scoped rollback.
//!   [`Checkpoint`] records the durable generation.
//! - [`StateDelta`] merges in time order. Newer values and tombstones win.
//! - [`VersionStep`] binds a block and its delta to the parent snapshot.
//!   The child ID is local version metadata.
//! - A commit preserves that ID. [`rebase_onto`] rebuilds descendant handles
//!   above the new durable anchor without changing previously published handles.

use std::sync::Arc;

use field::Hash;
use sys::{Rerr, Ret};

mod delta;
mod memory;
mod version;

pub use delta::{FrozenDelta, StateDelta};
pub(crate) use memory::empty_placeholder_snapshot;
pub use memory::{MemOverlay, MemSnapshot};
#[cfg(feature = "execute")]
pub(crate) use version::snapshot_from_steps;
pub use version::{rebase_onto, VersionStep};

/// Block identity a snapshot is bound to: the block whose execution
/// produced this state. The genesis snapshot binds the genesis block at
/// height 0. `Engine::execute_block` requires
/// `parent.bind().block_hash == block.prev_hash` and
/// `parent.bind().height + 1 == block.height` (spec section 3.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParentBind {
    /// Height of the producing block (genesis: 0).
    pub height: u64,
    /// Hash of the producing block (sealed hasher identity).
    pub block_hash: Hash,
}

/// Local version-chain identity. Private bytes; only read through
/// [`SnapshotId::as_bytes`]. Construction is crate-internal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SnapshotId([u8; 32]);

impl SnapshotId {
    /// Construct from raw bytes. Public so that a `Storage` backend (and
    /// its test doubles) implemented OUTSIDE this crate can build the ids
    /// of the snapshots it returns; the engine still derives every id of
    /// the real version chain itself (`VersionStep::new`).
    pub fn new(bytes: [u8; 32]) -> Self {
        SnapshotId(bytes)
    }

    /// Raw identity bytes (local diagnostics / version-chain checks only;
    /// never a consensus commitment).
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// Durable checkpoint record (spec section 9.2): the generation, snapshot
/// identity, height and producing hash of the current durable state, as
/// reported by `Storage::checkpoint`. Fields are private; accessor reads
/// only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    generation: u64,
    snapshot: SnapshotId,
    height: u64,
    hash: Hash,
}

impl Checkpoint {
    /// Construct the durable checkpoint record. Public so that a `Storage`
    /// backend implemented OUTSIDE this crate can report the checkpoint of
    /// the generations it manages; the engine derives the records of the
    /// real version chain itself.
    pub fn new(generation: u64, snapshot: SnapshotId, height: u64, hash: Hash) -> Self {
        Checkpoint {
            generation,
            snapshot,
            height,
            hash,
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn snapshot(&self) -> SnapshotId {
        self.snapshot
    }

    pub fn height(&self) -> u64 {
        self.height
    }

    pub fn hash(&self) -> Hash {
        self.hash
    }
}

/// Read half shared by snapshots and overlays (three-layer spec section
/// 1.3). Read errors are errors — never masquerade as "key not found".
pub trait StateRead: Send + Sync {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>>;
}

/// An immutable state version. Snapshots are behind `Arc` everywhere; every
/// implementation must keep them safely shareable across forks.
pub trait StateSnapshot: StateRead {
    /// Create a writable overlay on top; the parent snapshot stays
    /// unchanged.
    fn fork(&self) -> Box<dyn StateOverlay>;

    /// The parent version, if this is not the durable base.
    fn parent(&self) -> Option<Arc<dyn StateSnapshot>>;

    /// This version's own net change relative to `parent()`; `None` on the
    /// durable base (zero delta).
    fn delta(&self) -> Option<&Arc<FrozenDelta>>;

    /// Overlay chain length above the durable base (durable base: 0).
    fn depth(&self) -> u64;

    /// The producing-block identity (spec section 3.3 parent binding).
    fn bind(&self) -> ParentBind;

    /// Local version-chain identity.
    fn id(&self) -> SnapshotId;

    /// The durable checkpoint record this version represents (equal to
    /// `Storage::checkpoint()` on the durable snapshot itself).
    fn checkpoint_record(&self) -> Checkpoint;

    /// Allows a backend to recognize its own snapshot handles.
    #[doc(hidden)]
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }

    /// Ordered visit of this snapshot's own durable rows. Default `false`
    /// means the caller must fall back to overlay merge. Durable backends
    /// that can iterate without cloning the live map override this.
    fn visit_ordered(&self, _f: &mut dyn FnMut(&[u8], &[u8])) -> bool {
        false
    }
}

pub(crate) fn durable_ancestor(snapshot: &dyn StateSnapshot) -> Option<Arc<dyn StateSnapshot>> {
    let mut parent = snapshot.parent()?;
    while let Some(next) = parent.parent() {
        parent = next;
    }
    Some(parent)
}

/// A writable overlay (three-layer spec section 1.3). Checkpoint tokens are
/// plain `u64` depth tokens (`LayeredState` discipline): valid only while
/// every scope opened after them is still open; a rolled-back token must
/// not be reused.
pub trait StateOverlay: StateRead {
    fn set(&mut self, key: &[u8], value: Vec<u8>);
    fn del(&mut self, key: &[u8]);

    /// Open a scope (tx / AST sub-scope); returns the depth token.
    fn checkpoint(&mut self) -> u64;
    /// Merge the scope opened at `token` into its parent scope.
    fn commit_to(&mut self, token: u64) -> Rerr;
    /// Discard the scope opened at `token` (and anything opened after it).
    fn rollback_to(&mut self, token: u64) -> Rerr;

    /// Freeze into an immutable version + its net delta; consumes the
    /// overlay (all scopes must be closed first — an open scope is an
    /// error).
    fn freeze(self: Box<Self>) -> Ret<(Arc<dyn StateSnapshot>, Arc<FrozenDelta>)>;

    /// Engine-internal (called by `Engine::execute_block` right before
    /// `freeze`): stamp the producing block's identity onto the overlay.
    ///
    /// The frozen child's [`ParentBind`] and its [`SnapshotId`] (through the
    /// child-id formula `H(parent_id || block_hash || delta_bytes)`) derive
    /// from this stamp; the stamped id equals the `VersionStep::child` that
    /// `execute_block` builds for the same block, which is what makes the
    /// post-commit identity equality of spec section 9.2 hold. The default
    /// implementation records nothing: an UNSTAMPED freeze inherits the base
    /// snapshot's bind, so its id will NOT match a real block step and the
    /// next `execute_block` / `commit_batch` on that chain fails loudly.
    fn stamp_producing_bind(&mut self, _bind: ParentBind) {}
}

/// Deterministic identity of the EMPTY placeholder store (used by backends
/// before `initialize`; every mutating path rejects until then).
pub(crate) fn empty_store_id() -> SnapshotId {
    SnapshotId::new(sys::calculate_hash(b"engine.empty.v1"))
}

/// Deterministic identity of the genesis snapshot of a store:
/// `H("engine.genesis.v1" || genesis_hash)`. Stable across reopen.
pub(crate) fn genesis_snapshot_id(genesis_hash: &Hash) -> SnapshotId {
    let mut buf = Vec::with_capacity(16 + 32);
    buf.extend_from_slice(b"engine.genesis.v1");
    buf.extend_from_slice(genesis_hash.as_ref());
    SnapshotId::new(sys::calculate_hash(&buf))
}
