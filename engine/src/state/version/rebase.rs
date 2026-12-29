//! Rebuild a snapshot chain from verified steps or change its durable anchor.

use super::{child_id_of, FrozenDelta, MemSnapshot, ParentBind, SnapshotId, StateSnapshot};
use crate::codes;
use std::sync::Arc;
use sys::Ret;

#[cfg(feature = "execute")]
use super::VersionStep;
#[cfg(feature = "execute")]
use sys::errc;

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
