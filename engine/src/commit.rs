//! Shared commit-batch preparation (ENGINE-ARCH section 9.2 checks) and the
//! snapshot scan helper used by the storage backends.
//!
//! The checks here are backend-independent; each backend runs them under its
//! own lock against ITS current durable base, then publishes the new
//! generation with its own atomicity mechanism. Error classes:
//! - `COMMIT_REJECTED`: structural batch violations (empty batch, height-0
//!   bodies, metadata-only rules, marker identity tampering);
//! - `COMMIT_BASE_STALE`: the base is not the current durable snapshot;
//! - `COMMIT_STEP_MALFORMED`: step chain violations (does not chain from the
//!   base, gap / reorder / duplicate child, forged child id).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use sys::{errc, Ret};

use crate::codes;
use crate::state::{Checkpoint, FrozenDelta, ParentBind, SnapshotId, StateSnapshot};
use crate::storage::SharedStorageBatch;

/// Diagnostics counter (commit-complexity regression guard, E-T1
/// follow-up): number of FULL base-state clones performed by
/// `prepare_commit`. This is exactly one per
/// step-carrying commit_batch, independent of the step count — the
/// regression test asserts the counter delta, not wall time (a timing
/// bound would be brittle in debug builds / on loaded machines).
/// `#[doc(hidden)]`: diagnostics surface, not part of the engine's
/// conceptual API. One relaxed atomic add per commit: negligible.
#[doc(hidden)]
pub static COMMIT_BASE_STATE_CLONES: AtomicU64 = AtomicU64::new(0);

/// Everything a backend needs to publish the next generation. `state` and
/// `meta` are full row maps of the NEW generation (old generation maps are
/// never touched).
pub(crate) struct PreparedCommit {
    /// Id of the new durable snapshot (last step child, unchanged for
    /// metadata-only batches).
    pub id: SnapshotId,
    /// Producing-block bind of the new durable snapshot.
    pub bind: ParentBind,
    /// Durable checkpoint record of the new generation.
    pub checkpoint: Checkpoint,
    /// Full live state of the new generation.
    pub state: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Full live metadata of the new generation.
    pub meta: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Marker published with this generation.
    pub marker: Option<crate::storage::CommitMeta>,
}

/// Run every spec section 9.2 / 9.3 check and build the next generation's
/// content. `base_*` describe the CURRENT durable generation of the calling
/// backend. The supplied base must match that durable generation.
pub(crate) fn prepare_commit(
    base_id: SnapshotId,
    base_bind: ParentBind,
    base_generation: u64,
    base_state: &BTreeMap<Vec<u8>, Vec<u8>>,
    base_meta: &BTreeMap<Vec<u8>, Vec<u8>>,
    base: &dyn StateSnapshot,
    batch: &SharedStorageBatch,
) -> Ret<PreparedCommit> {
    let current = Checkpoint::new(
        base_generation,
        base_id,
        base_bind.height,
        base_bind.block_hash,
    );
    let checkpoint = next_checkpoint(&current, base, batch)?;
    if !batch.steps.is_empty() {
        COMMIT_BASE_STATE_CLONES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    let mut state = base_state.clone();
    for step in &batch.steps {
        crate::state::MemSnapshot::apply_delta_in_place(&mut state, step.delta());
    }
    Ok(PreparedCommit {
        id: checkpoint.snapshot(),
        bind: ParentBind {
            height: checkpoint.height(),
            block_hash: checkpoint.hash(),
        },
        checkpoint,
        state,
        meta: apply_meta(base_meta, batch),
        marker: batch.state_marker.clone(),
    })
}

/// Validate the batch and derive its publishable checkpoint without reading any rows.
pub(crate) fn next_checkpoint(
    current: &Checkpoint,
    base: &dyn StateSnapshot,
    batch: &SharedStorageBatch,
) -> Ret<Checkpoint> {
    batch.validate_shape()?;
    if base.id() != current.snapshot() || &base.checkpoint_record() != current {
        return Err(errc(
            codes::COMMIT_BASE_STALE,
            "commit base is not the current durable snapshot",
        ));
    }
    if batch.steps.is_empty()
        && batch.meta_puts.is_empty()
        && batch.meta_dels.is_empty()
        && batch.state_marker.is_none()
    {
        return Err(errc(
            codes::COMMIT_REJECTED,
            "batch carries no state steps and no metadata or marker change",
        ));
    }

    let height = current
        .height()
        .checked_add(batch.steps.len() as u64)
        .ok_or_else(|| errc(codes::COMMIT_REJECTED, "checkpoint height overflow"))?;
    let generation = current
        .generation()
        .checked_add(1)
        .ok_or_else(|| errc(codes::COMMIT_REJECTED, "checkpoint generation overflow"))?;
    let mut parent = current.snapshot();
    let mut hash = current.hash();
    let mut seen = BTreeSet::new();
    for step in &batch.steps {
        if step.parent() != parent || !seen.insert(step.child()) {
            return Err(errc(
                codes::COMMIT_STEP_MALFORMED,
                "version steps must chain from the current base with distinct child ids",
            ));
        }
        // Step fields are private and immutable. Only unverified
        // reconstruction needs to hash the entire delta at commit.
        step.ensure_child()?;
        parent = step.child();
        hash = step.block_hash();
    }
    if batch
        .state_marker
        .as_ref()
        .is_some_and(|marker| marker.height != height || marker.hash != hash)
    {
        return Err(errc(
            codes::COMMIT_REJECTED,
            "state marker contradicts the committed height or hash",
        ));
    }
    Ok(Checkpoint::new(generation, parent, height, hash))
}

/// Apply `meta_puts` then `meta_dels` (an explicit delete wins over a put of
/// the same key inside one batch; well-formed batches never overlap).
fn apply_meta(
    base_meta: &BTreeMap<Vec<u8>, Vec<u8>>,
    batch: &SharedStorageBatch,
) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut meta = base_meta.clone();
    for (key, value) in &batch.meta_puts {
        meta.insert(key.clone(), value.clone());
    }
    for key in &batch.meta_dels {
        meta.remove(key);
    }
    meta
}

/// Verify a batch body against an already-stored body with the same hash
/// (content-addressed idempotency: identical content is fine, a hash
/// collision on different bytes is corruption and rejects the batch).
pub(crate) fn check_body_conflict(
    existing: Option<(u64, &[u8])>,
    height: u64,
    data: &[u8],
) -> Ret<()> {
    match existing {
        None => Ok(()),
        Some((h, d)) if h == height && d == data => Ok(()),
        Some(_) => Err(body_conflict()),
    }
}

pub(crate) fn body_conflict() -> sys::Error {
    errc(
        codes::STORAGE_CORRUPT,
        "body hash collision: stored body differs from the submitted bytes",
    )
}

/// Full ordered scan of `snapshot` over durable `base_rows`: merges the
/// snapshot's overlay chain (deltas oldest -> newest), removes tombstones,
/// then visits live rows in key order. Never on consensus hot paths.
pub(crate) fn scan_snapshot(
    snapshot: &dyn StateSnapshot,
    base_rows: &BTreeMap<Vec<u8>, Vec<u8>>,
    f: &mut dyn FnMut(&[u8], &[u8]),
) -> Ret<()> {
    scan_snapshot_visit(
        snapshot,
        |visit| {
            for (key, val) in base_rows {
                visit(key, val);
            }
            Ok(())
        },
        f,
    )
}

/// Merge overlay changes into an ordered base scan without retaining base keys.
pub(crate) fn scan_snapshot_visit(
    snapshot: &dyn StateSnapshot,
    visit_base: impl FnOnce(&mut dyn FnMut(&[u8], &[u8])) -> Ret<()>,
    f: &mut dyn FnMut(&[u8], &[u8]),
) -> Ret<()> {
    let mut deltas: Vec<Arc<FrozenDelta>> = Vec::new();
    if let Some(delta) = snapshot.delta() {
        deltas.push(Arc::clone(delta));
    }
    let mut node = snapshot.parent();
    while let Some(parent) = node {
        if let Some(delta) = parent.delta() {
            deltas.push(Arc::clone(delta));
        }
        node = parent.parent();
    }
    if deltas.is_empty() {
        return visit_base(f);
    }

    let mut overlay = BTreeMap::new();
    for delta in deltas.iter().rev() {
        overlay.extend(delta.changes().iter());
    }
    let mut overlay = overlay.into_iter().peekable();
    visit_base(&mut |key, val| {
        while overlay.peek().is_some_and(|(k, _)| k.as_slice() < key) {
            if let Some((key, Some(value))) = overlay.next() {
                f(key, value);
            }
        }
        if overlay.peek().is_some_and(|(k, _)| k.as_slice() == key) {
            if let Some((_, Some(value))) = overlay.next() {
                f(key, value);
            }
        } else {
            f(key, val);
        }
    })?;
    for (key, value) in overlay {
        if let Some(value) = value {
            f(key, value);
        }
    }
    Ok(())
}
