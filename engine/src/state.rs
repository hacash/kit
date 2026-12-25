//! State version model (ENGINE-ARCH section 9.2, amending the three-layer
//! spec section 1.3): immutable `StateSnapshot` versions, writable
//! `StateOverlay`s, deterministic `FrozenDelta`s and `VersionStep`s.
//!
//! Hard conventions (spec, binding for every implementation here):
//! 1. A snapshot is immutable and may serve as parent for any number of
//!    concurrent forks; multi-level forking relies on nothing else.
//! 2. An overlay is a temporary in-block structure: tx / AST scopes use the
//!    depth-token checkpoint/rollback pair (same token discipline as
//!    `base::state::LayeredState`); a successful block freezes the overlay
//!    into a new snapshot, a failed block just drops it. NOTE: the overlay
//!    checkpoint token is a plain `u64` depth token — the name
//!    [`Checkpoint`] below is the DURABLE checkpoint record of section 9.2,
//!    not the overlay token.
//! 3. Deltas are deterministic ordered structures (`BTreeMap`), merge from
//!    old to new with the latter overriding the former, tombstones kept.
//! 4. `VersionStep` is constructed ONLY by `Engine::execute_block`'s success
//!    path. `child = H(parent_id || block_hash || delta_bytes)`; the id chain
//!    is local version metadata, never a consensus commitment.
//! 5. After a successful commit the new durable snapshot's
//!    [`SnapshotId`] EQUALS the just-submitted in-memory tip's id (same
//!    state). Rebase only re-handles strict descendants of the new durable
//!    anchor; already-published handles never change.

use std::collections::BTreeMap;
use std::sync::Arc;

use field::Hash;
use sys::{errc, Rerr, Ret};

use crate::codes;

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

/// A frozen (immutable, deterministic-order) state delta. The wire-stable
/// encoding (`delta_bytes`) feeds the child-id formula; the tombstone-aware
/// map feeds merges and snapshots.
#[derive(Clone, Debug, Default)]
pub struct FrozenDelta {
    changes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    delta_bytes: Vec<u8>,
}

impl FrozenDelta {
    /// Freeze a change map: encodes the deterministic `delta_bytes` form.
    ///
    /// Public so storage drivers, tests and `StateOverlay` implementations
    /// OUTSIDE this crate (test doubles, exotic backends) can produce
    /// exactly what the execute success path produces (`Engine::
    /// execute_block` remains the only PRODUCTION producer of deltas;
    /// hosts must never forge state).
    pub fn from_changes(changes: BTreeMap<Vec<u8>, Option<Vec<u8>>>) -> Self {
        let delta_bytes = encode_delta_bytes(&changes);
        FrozenDelta {
            changes,
            delta_bytes,
        }
    }

    /// Tombstone-aware change map (key order = byte order).
    pub fn changes(&self) -> &BTreeMap<Vec<u8>, Option<Vec<u8>>> {
        &self.changes
    }

    /// Deterministic stable encoding of this delta (section 9.2: "encoded
    /// as `delta_bytes` in stable key order").
    pub fn delta_bytes(&self) -> &[u8] {
        &self.delta_bytes
    }

    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }
}

/// Deterministic delta encoding, frozen here for id-chain stability:
/// per entry (key order): `u32 BE key_len || key || flag || payload` where
/// flag 0 = put (`u32 BE val_len || val`), flag 1 = tombstone.
pub(crate) fn encode_delta_bytes(changes: &BTreeMap<Vec<u8>, Option<Vec<u8>>>) -> Vec<u8> {
    let mut out = Vec::new();
    for (key, val) in changes {
        out.extend_from_slice(&(key.len() as u32).to_be_bytes());
        out.extend_from_slice(key);
        match val {
            Some(v) => {
                out.push(0u8);
                out.extend_from_slice(&(v.len() as u32).to_be_bytes());
                out.extend_from_slice(v);
            }
            None => out.push(1u8),
        }
    }
    out
}

/// Ordered net change relative to a parent (spec section 1.3). Merge order
/// old -> new, the latter wins, tombstones are preserved.
#[derive(Clone, Debug, Default)]
pub struct StateDelta {
    changes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

impl StateDelta {
    pub fn new() -> Self {
        StateDelta {
            changes: BTreeMap::new(),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn from_frozen(frozen: &FrozenDelta) -> Self {
        StateDelta {
            changes: frozen.changes.clone(),
        }
    }

    /// Record a write (`Some(value)`).
    pub fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.changes.insert(key, Some(value));
    }

    /// Record a tombstone delete.
    pub fn del(&mut self, key: Vec<u8>) {
        self.changes.insert(key, None);
    }

    /// Merge `older` then `self` semantics: `self` entries override
    /// `older`'s; tombstones win over older puts (call order: the OLDER
    /// delta consumes the NEWER one).
    pub fn merge_older(&mut self, older: &StateDelta) {
        for (k, v) in &older.changes {
            self.changes.entry(k.clone()).or_insert_with(|| v.clone());
        }
    }

    pub fn changes(&self) -> &BTreeMap<Vec<u8>, Option<Vec<u8>>> {
        &self.changes
    }

    pub fn into_changes(self) -> BTreeMap<Vec<u8>, Option<Vec<u8>>> {
        self.changes
    }

    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }
}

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

pub(crate) fn decode_delta_bytes(mut data: &[u8]) -> Ret<BTreeMap<Vec<u8>, Option<Vec<u8>>>> {
    let mut changes = BTreeMap::new();
    while !data.is_empty() {
        if data.len() < 4 {
            return Err(errc(
                codes::COMMIT_STEP_MALFORMED,
                "delta key length truncated",
            ));
        }
        let klen = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
        data = &data[4..];
        if data.len() < klen + 1 {
            return Err(errc(codes::COMMIT_STEP_MALFORMED, "delta key truncated"));
        }
        let key = data[..klen].to_vec();
        data = &data[klen..];
        match data[0] {
            0 => {
                if data.len() < 5 {
                    return Err(errc(
                        codes::COMMIT_STEP_MALFORMED,
                        "delta value length truncated",
                    ));
                }
                let vlen = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
                data = &data[5..];
                if data.len() < vlen {
                    return Err(errc(codes::COMMIT_STEP_MALFORMED, "delta value truncated"));
                }
                changes.insert(key, Some(data[..vlen].to_vec()));
                data = &data[vlen..];
            }
            1 => {
                changes.insert(key, None);
                data = &data[1..];
            }
            other => {
                return Err(errc(
                    codes::COMMIT_STEP_MALFORMED,
                    format!("unknown delta entry flag {other}"),
                ))
            }
        }
    }
    Ok(changes)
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

// ===== concrete Mem implementation (batch E-T1) ============================

/// Deterministic child id: `H(parent_id || block_hash || delta_bytes)`
/// (spec section 9.2; identical formula to [`VersionStep::new`]).
fn child_id_of(parent_id: &SnapshotId, block_hash: &Hash, delta: &FrozenDelta) -> SnapshotId {
    let mut buf = Vec::with_capacity(64 + delta.delta_bytes().len());
    buf.extend_from_slice(parent_id.as_bytes());
    buf.extend_from_slice(block_hash.as_ref());
    buf.extend_from_slice(delta.delta_bytes());
    SnapshotId::new(sys::calculate_hash(&buf))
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

/// An immutable in-memory state version (batch E-T1, unit-test backend).
///
/// Durable bases own full `BTreeMap` rows (`rows = Some`); frozen children
/// and rebased handles are READ-THROUGH (`delta` first, then the parent
/// chain), so `rebase_onto` never needs to copy state bytes — only handles
/// are re-created, and every id is preserved.
#[derive(Clone)]
pub struct MemSnapshot {
    parent: Option<Arc<dyn StateSnapshot>>,
    delta: Option<Arc<FrozenDelta>>,
    rows: Option<Arc<BTreeMap<Vec<u8>, Vec<u8>>>>,
    bind: ParentBind,
    id: SnapshotId,
    depth: u64,
    checkpoint: Checkpoint,
}

impl MemSnapshot {
    pub(crate) fn new(
        parent: Option<Arc<dyn StateSnapshot>>,
        delta: Option<Arc<FrozenDelta>>,
        rows: Option<Arc<BTreeMap<Vec<u8>, Vec<u8>>>>,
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

    /// Apply a frozen delta onto a row map (put overwrites, tombstone
    /// removes); backends use this to materialize the next generation.
    /// One clone + in-place application (see [`Self::apply_delta_in_place`]).
    #[allow(dead_code)]
    pub(crate) fn apply_delta(
        base: &BTreeMap<Vec<u8>, Vec<u8>>,
        delta: &FrozenDelta,
    ) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut out = base.clone();
        Self::apply_delta_in_place(&mut out, delta);
        out
    }

    /// Apply a frozen delta IN PLACE (put overwrites, tombstone removes):
    /// O(delta entries), no state copy. Multi-step batch materialization
    /// must clone the base ONCE and call this per step (the E-B2 finding:
    /// per-step cloning made an N-step batch O(N x full state)).
    pub(crate) fn apply_delta_in_place(
        state: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        delta: &FrozenDelta,
    ) {
        for (key, val) in delta.changes() {
            match val {
                Some(v) => {
                    state.insert(key.clone(), v.clone());
                }
                None => {
                    state.remove(key);
                }
            }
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
            (None, Some(rows)) => Ok(rows.get(key).cloned()),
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
        for (k, v) in rows.iter() {
            f(k.as_slice(), v.as_slice());
        }
        true
    }
}

/// A writable overlay over one snapshot (batch E-T1): a layered stack of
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
            for (key, val) in top {
                parent.insert(key, val);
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

/// Construct a temporary chain of snapshot handles over a pinned, durable
/// base. The handles share the base and the steps' immutable deltas.
#[cfg(feature = "execute")]
pub(crate) fn snapshot_from_steps(
    mut parent: Arc<dyn StateSnapshot>,
    steps: &[VersionStep],
) -> Ret<Arc<dyn StateSnapshot>> {
    if parent.depth() != 0 {
        return Err(errc(
            codes::COMMIT_BASE_STALE,
            "execution path must start at a durable snapshot",
        ));
    }
    let checkpoint = parent.checkpoint_record();
    for step in steps {
        if step.parent() != parent.id() {
            return Err(errc(
                codes::COMMIT_STEP_MALFORMED,
                "execution path does not chain from the pinned snapshot",
            ));
        }
        if !step.checked_child {
            step.verify_child()?;
        }
        let height = parent.bind().height.checked_add(1).ok_or_else(|| {
            errc(
                codes::COMMIT_STEP_MALFORMED,
                "execution path height overflow",
            )
        })?;
        let depth = parent.depth() + 1;
        parent = Arc::new(MemSnapshot::new(
            Some(parent),
            Some(Arc::clone(step.delta())),
            None,
            ParentBind {
                height,
                block_hash: step.block_hash(),
            },
            step.child(),
            depth,
            checkpoint.clone(),
        ));
    }
    Ok(parent)
}

/// Re-anchor an immutable snapshot chain onto a new durable parent
/// (spec section 9.2): only STRICT descendants of `new_parent`'s id chain
/// are accepted; every handle above the anchor is re-created with its parent
/// Arc pointing into the new anchor and its id, bind and delta preserved
/// (ids are content-derived, so re-hanging the same (parent id, block hash,
/// delta) chain reproduces them exactly). Old handles stay untouched and
/// readable through the old chain.
///
/// Errors (`COMMIT_BASE_STALE`) when `snapshot` is not a strict descendant
/// of `new_parent` (already-committed ancestors and the anchor itself are
/// not rebaseable); `COMMIT_STEP_MALFORMED` when a link fails its id
/// re-derivation (corrupted chain).
pub fn rebase_onto(
    snapshot: Arc<dyn StateSnapshot>,
    new_parent: Arc<dyn StateSnapshot>,
) -> Ret<Arc<dyn StateSnapshot>> {
    // Climb from the snapshot towards its durable base collecting the nodes
    // strictly above the anchor.
    let mut chain: Vec<(SnapshotId, Arc<FrozenDelta>, ParentBind)> = Vec::new();
    let mut cur = snapshot;
    loop {
        if cur.id() == new_parent.id() {
            if chain.is_empty() {
                return Err(sys::errc(
                    codes::COMMIT_BASE_STALE,
                    "rebase refused: snapshot is the anchor itself, not a strict descendant",
                ));
            }
            break;
        }
        let delta = match cur.delta() {
            Some(d) => Arc::clone(d),
            None => {
                return Err(sys::errc(
                    codes::COMMIT_BASE_STALE,
                    "rebase refused: snapshot is not a descendant of the new parent id chain",
                ))
            }
        };
        chain.push((cur.id(), delta, cur.bind()));
        match cur.parent() {
            Some(p) => cur = p,
            None => {
                return Err(sys::errc(
                    codes::COMMIT_BASE_STALE,
                    "rebase refused: snapshot chain has no common ancestor with the new parent",
                ))
            }
        }
    }

    // Rebuild the chain from the anchor upwards; verify every id on the way.
    let mut parent = new_parent;
    let checkpoint = parent.checkpoint_record();
    for (id, delta, bind) in chain.iter().rev() {
        let expected = child_id_of(&parent.id(), &bind.block_hash, delta);
        if expected != *id {
            return Err(sys::errc(
                codes::COMMIT_STEP_MALFORMED,
                "rebase chain identity mismatch: H(parent || block_hash || delta_bytes) does not reproduce the recorded id",
            ));
        }
        let depth = parent.depth() + 1;
        parent = Arc::new(MemSnapshot::new(
            Some(parent),
            Some(Arc::clone(delta)),
            None,
            *bind,
            *id,
            depth,
            checkpoint.clone(),
        )) as Arc<dyn StateSnapshot>;
    }
    Ok(parent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_roundtrip_and_child_formula() {
        let mut changes = BTreeMap::new();
        changes.insert(vec![1u8, 2], Some(vec![9u8; 5]));
        changes.insert(vec![3u8], None);
        let frozen = FrozenDelta::from_changes(changes.clone());
        let step = VersionStep::new(SnapshotId::new([7u8; 32]), Hash::from([8u8; 32]), {
            Arc::new(frozen.clone())
        });
        step.verify_child().unwrap();

        let decoded = VersionStep::decode(&step.encode()).unwrap();
        assert_eq!(decoded.parent(), step.parent());
        assert_eq!(decoded.child(), step.child());
        assert_eq!(decoded.block_hash(), step.block_hash());
        assert_eq!(decoded.delta().delta_bytes(), frozen.delta_bytes());

        // Forged child is rejected.
        let forged = VersionStep::from_parts_unchecked(
            step.parent(),
            SnapshotId::new([0u8; 32]),
            step.block_hash(),
            Arc::clone(&step.delta()),
        );
        assert!(forged.verify_child().is_err());
        assert!(VersionStep::decode(&forged.encode()).is_err());

        // Delta byte roundtrip.
        let rt = decode_delta_bytes(&frozen.delta_bytes()).unwrap();
        assert_eq!(rt.len(), 2);
        assert_eq!(rt.get(&[3u8][..]), Some(&None));
    }

    #[test]
    fn delta_merge_older_latter_wins() {
        let mut old = StateDelta::new();
        old.put(vec![1u8], vec![10u8]);
        old.del(vec![2u8]);
        let mut new = StateDelta::new();
        new.put(vec![1u8], vec![20u8]);
        new.put(vec![3u8], vec![30u8]);
        // merged = new view: old entries fill gaps, new overrides.
        new.merge_older(&old);
        assert_eq!(new.changes().get(&[1u8][..]).unwrap(), &Some(vec![20u8]));
        assert_eq!(new.changes().get(&[2u8][..]).unwrap(), &None);
        assert_eq!(new.changes().get(&[3u8][..]).unwrap(), &Some(vec![30u8]));
    }
}
