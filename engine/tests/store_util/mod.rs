//! Shared helpers for the E-T1 storage / version-chain integration tests.
//! Simulates exactly what `Engine::execute_block` produces: fork the base,
//! write, stamp the producing bind, freeze, then build the `VersionStep`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use engine::state::{
    FrozenDelta, ParentBind, SnapshotId, StateOverlay, StateSnapshot, StateRead, VersionStep,
};
use engine::storage::{CommitMeta, Storage, StorageBatch};
use field::Hash;
use sys::Ret;

/// Unique deterministic temp root per call (process id + counter; no wall
/// clock anywhere).
pub fn temp_root(name: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "engine-et1-{name}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp root");
    dir
}

pub fn cleanup(dir: &PathBuf) {
    let _ = std::fs::remove_dir_all(dir);
}

/// Deterministic test block hash for `(height, salt)`.
pub fn block_hash(height: u64, salt: u8) -> Hash {
    let mut bytes = [0u8; 32];
    bytes[0..8].copy_from_slice(&height.to_be_bytes());
    bytes[8] = salt;
    Hash::from(bytes)
}

/// Install genesis (rows + marker) on a fresh store; returns the durable
/// genesis snapshot.
pub fn init_store(
    store: &Arc<dyn Storage>,
    genesis_hash: Hash,
    rows: &[(&[u8], &[u8])],
) -> Arc<dyn StateSnapshot> {
    let marker = CommitMeta {
        height: 0,
        hash: genesis_hash,
        marker: b"genesis".to_vec(),
    };
    let rows = rows.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
    store.initialize(rows, marker, Vec::new()).expect("initialize genesis")
}

/// Simulate one executed block: fork `base`, apply writes (None = delete),
/// stamp the producing bind, freeze. Returns the child snapshot + its delta.
pub fn child_snapshot(
    base: &Arc<dyn StateSnapshot>,
    height: u64,
    hash: Hash,
    writes: &[(&[u8], Option<&[u8]>)],
) -> (Arc<dyn StateSnapshot>, Arc<FrozenDelta>) {
    let mut overlay = base.fork();
    for (key, value) in writes {
        match value {
            Some(v) => overlay.set(key, v.to_vec()),
            None => overlay.del(key),
        }
    }
    overlay.stamp_producing_bind(ParentBind { height, block_hash: hash });
    let (snapshot, delta) = overlay.freeze().expect("freeze with closed scopes");
    (snapshot, delta)
}

/// Build the version step an executor would emit for one block.
pub fn step(parent_id: SnapshotId, hash: Hash, delta: &Arc<FrozenDelta>) -> VersionStep {
    VersionStep::new(parent_id, hash, Arc::clone(delta))
}

/// Step-carrying batch with no bodies / meta / marker.
pub fn steps_batch(steps: Vec<VersionStep>) -> StorageBatch {
    StorageBatch {
        steps,
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: None,
    }
}

/// Commit `steps` (built above `base`) with `base` as the commit base.
pub fn commit_steps(
    store: &Arc<dyn Storage>,
    base: &Arc<dyn StateSnapshot>,
    steps: Vec<VersionStep>,
) -> Ret<Arc<dyn StateSnapshot>> {
    store.commit_batch(base.as_ref(), steps_batch(steps))
}

/// Convenience read through `Arc<dyn StateSnapshot>`.
pub fn get(snapshot: &Arc<dyn StateSnapshot>, key: &[u8]) -> Option<Vec<u8>> {
    snapshot.get(key).expect("state read")
}

/// Collect a full `scan_state` into a sorted Vec of (key, value).
pub fn scan(snapshot: &dyn StateSnapshot, store: &Arc<dyn Storage>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut rows = Vec::new();
    store
        .scan_state(snapshot, &mut |k, v| rows.push((k.to_vec(), v.to_vec())))
        .expect("scan_state");
    rows
}

/// Extract the error from a `Ret` whose payload is not `Debug`
/// (snapshot handles carry no Debug impl by design).
pub trait RetExt<T> {
    /// `Result::unwrap_err` without the `T: Debug` bound.
    fn fail_err(self) -> sys::Error;
}

impl<T> RetExt<T> for Ret<T> {
    fn fail_err(self) -> sys::Error {
        match self {
            Ok(_) => panic!("expected an error, got Ok"),
            Err(e) => e,
        }
    }
}
