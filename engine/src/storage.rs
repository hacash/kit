//! Storage commit primitives (ENGINE-ARCH section 9.3): the atomically
//! published `StorageBatch`, the durable `Storage` trait and the commit
//! error taxonomy (`CommitRejected` / `CommitFailed` / `CommitUncertain` /
//! `StorageCorrupt`, classified through [`crate::codes`]).
//!
//! Binding rules for every backend:
//! - `commit_batch` publishes generations. Standalone `put_body` may
//!   prewrite content-addressed bodies. Executors never write.
//! - One generation's MANIFEST, state delta, `meta_puts`/`meta_dels` and
//!   `state_marker` become visible together or not at all.
//! - Bodies are content-addressed and idempotent; they do NOT participate
//!   in the atomic visibility of state (`state_marker` may only reference
//!   bodies accepted by the block database before the state publication).
//! - A metadata-only batch (empty `steps`) is legal when `base` is the
//!   current durable snapshot AND at least one meta or marker change is
//!   present; empty everything is `CommitRejected`.
//! - Snapshots pin generations: while any handle to a generation exists,
//!   its data must stay readable (Mem: Arc pinning; File: no deletion).
//!
//! The storage backend defines its power-loss durability. A successful commit
//! publishes a generation atomically to readers and may use buffered writes
//! when the host selects that policy. Strong crash durability requires both
//! the block, state and enabled receipt stores to flush their writes before returning success.
//! With buffered writes, a crash can lose recent commits, including bodies
//! or receipts referenced by a surviving state checkpoint. Opening such a store can fail
//! validation. Durable snapshot and checkpoint refer to the committed storage
//! generation throughout the API.

use std::sync::Arc;

use crate::receipts::{BlockReceipts, ReceiptConfig};
use field::Hash;
use sys::{Bytes, Rerr, Ret};

use crate::state::{Checkpoint, StateSnapshot, VersionStep};

mod kv_block;
pub(crate) mod receipts;
mod split;
pub use receipts::{KvReceiptStore, ReceiptStore};

pub use kv_block::KvBlockDB;
pub use split::{SplitStorage, StoredState};

/// An immutable view of one database generation. Prefix scans visit full
/// keys in ascending byte order and propagate any underlying read error.
pub trait DBRead: Send + Sync {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>>;
    fn scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8])) -> Rerr;

    /// A reader may stop the scan immediately on cancellation or a failed sink.
    fn try_scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8]) -> Rerr) -> Rerr {
        let mut result = Ok(());
        self.scan_prefix(prefix, &mut |key, value| {
            if result.is_ok() {
                result = visit(key, value)
            }
        })?;
        result
    }

    fn is_empty(&self) -> Ret<bool> {
        let mut empty = true;
        self.scan_prefix(&[], &mut |_, _| empty = false)?;
        Ok(empty)
    }
}

/// A put or delete in an atomic database batch.
pub struct DBWrite<'a> {
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
}

/// An ordered key-value database with immutable snapshots and atomic batches.
/// Apply entries in order, with the last entry for each key taking effect.
/// The backend's configured durability determines whether a successful
/// write is flushed before it returns. A failed write may already have committed.
pub trait StateDB: Send + Sync {
    fn snapshot(&self) -> Ret<Arc<dyn DBRead>>;
    fn write_sync(&self, writes: &[DBWrite<'_>]) -> Rerr;

    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.snapshot()?.get(key)
    }
}

/// A durable, append-only database of immutable block bodies keyed by hash.
pub trait BlockDB: Send + Sync {
    fn get(&self, hash: &Hash) -> Ret<Option<(u64, Vec<u8>)>>;

    /// Read a body with ownership suitable for decoding or sharing.
    fn get_shared(&self, hash: &Hash) -> Ret<Option<(u64, Bytes)>> {
        Ok(self
            .get(hash)?
            .map(|(height, data)| (height, Bytes::from_vec(data))))
    }

    fn is_empty(&self) -> Ret<bool>;
    /// Idempotent for identical records. Conflicting records must fail.
    /// Success makes every body readable under the backend's write policy.
    /// Use `COMMIT_REJECTED` or
    /// `STORAGE_CORRUPT` only for validation failures before writing. Other
    /// failures may have persisted bodies and require reopening.
    fn write_sync(&self, bodies: &[(u64, Hash, &[u8])]) -> Rerr;

    fn canonical_tip(&self) -> Ret<Option<u64>> {
        Ok(None)
    }

    fn canonical_hash(&self, _height: u64) -> Ret<Option<Hash>> {
        Ok(None)
    }

    fn load_canonical(&self, _height: u64, hash: &Hash) -> Ret<Option<(u64, Bytes)>> {
        self.get_shared(hash)
    }

    fn write_canonical_sync(
        &self,
        bodies: &[(u64, Hash, &[u8])],
        _base: crate::state::ParentBind,
        _canonical: &[(u64, Hash)],
        _truncate: bool,
    ) -> Rerr {
        self.write_sync(bodies)
    }
}

fn uncertain(operation: &str, error: sys::Error) -> sys::Error {
    let mut uncertain = sys::errc(
        crate::codes::COMMIT_UNCERTAIN,
        format!("{operation}: {error}; reopen storage"),
    );
    if error.is_fatal() {
        uncertain.code = error.code;
        uncertain.origin = error.origin;
    }
    uncertain
}

/// Commit marker carried with a state batch (spec section 9.3). `marker` is
/// chain-defined and opaque to the engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitMeta {
    pub height: u64,
    pub hash: Hash,
    pub marker: Vec<u8>,
}

/// The unit of atomic persistence. Moved by value into
/// [`Storage::commit_batch`].
pub struct StorageBatchData<B> {
    /// Ordered steps relative to the current durable base; may span many
    /// blocks (fast sync). Empty = metadata-only batch.
    pub steps: Vec<VersionStep>,
    /// Content-addressed block bodies `(height, hash, data)`; height 0 is
    /// rejected (genesis is never a stored body).
    pub bodies: Vec<(u64, Hash, B)>,
    /// Chain metadata / indexes (independent namespace).
    pub meta_puts: Vec<(Vec<u8>, Vec<u8>)>,
    pub meta_dels: Vec<Vec<u8>>,
    /// If present, atomically published with the rest of the batch.
    pub state_marker: Option<CommitMeta>,
}

/// A storage batch with owned vector bodies.
pub type StorageBatch = StorageBatchData<Vec<u8>>;
/// A storage batch that can retain existing immutable body buffers.
pub type SharedStorageBatch = StorageBatchData<Bytes>;

impl<B> StorageBatchData<B> {
    fn map_bodies<T>(self, convert: impl Fn(B) -> T) -> StorageBatchData<T> {
        StorageBatchData {
            steps: self.steps,
            bodies: self
                .bodies
                .into_iter()
                .map(|(height, hash, data)| (height, hash, convert(data)))
                .collect(),
            meta_puts: self.meta_puts,
            meta_dels: self.meta_dels,
            state_marker: self.state_marker,
        }
    }

    /// An empty batch is always rejected; metadata-only batches need at
    /// least one meta or marker change.
    pub fn validate_shape(&self) -> Rerr {
        if self.steps.is_empty()
            && self.bodies.is_empty()
            && self.meta_puts.is_empty()
            && self.meta_dels.is_empty()
            && self.state_marker.is_none()
        {
            return Err(sys::errc(
                crate::codes::COMMIT_REJECTED,
                "empty storage batch (no steps, no bodies, no meta, no marker)",
            ));
        }
        for (height, _, _) in &self.bodies {
            if *height == 0 {
                return Err(sys::errc(
                    crate::codes::COMMIT_REJECTED,
                    "genesis block (height 0) must not be stored as a body",
                ));
            }
        }
        Ok(())
    }
}

impl From<StorageBatch> for SharedStorageBatch {
    fn from(batch: StorageBatch) -> Self {
        batch.map_bodies(Bytes::from_vec)
    }
}

impl From<SharedStorageBatch> for StorageBatch {
    fn from(batch: SharedStorageBatch) -> Self {
        batch.map_bodies(Bytes::into_vec)
    }
}

/// Evidence that one immutable body has already been read at this height.
/// Only SplitStorage can issue it. A ticket cannot attest to another database.
pub struct BodyTicket {
    owner: Arc<()>,
    height: u64,
    hash: Hash,
}

pub trait BootStore: Send + Sync {
    fn open(&self, version: u32) -> Ret<Arc<dyn Storage>>;
    fn quarantine(&self, version: u32) -> Rerr;

    /// Rebuild receipts in an isolated temporary state against stored stable history.
    fn rebuild_receipts(
        &self,
        _version: u32,
        _replay: &mut dyn FnMut(Arc<dyn Storage>, u64) -> Rerr,
    ) -> Rerr {
        Err(sys::errc(
            "receipt_rebuild_unsupported",
            "this backend cannot rebuild receipts",
        ))
    }
    /// Retire legacy branch hints before publishing a shorter canonical history.
    fn discard_side_hints(&self) -> Rerr {
        Ok(())
    }
    fn side_hashes(&self) -> Ret<Vec<Hash>> {
        Ok(Vec::new())
    }
}

/// Committed state storage. Each backend synchronizes its own publications.
pub trait Storage: Send + Sync {
    fn receipt_config(&self) -> Option<ReceiptConfig> {
        None
    }

    fn load_receipts(&self, _height: u64, _hash: &Hash) -> Ret<Option<Arc<BlockReceipts>>> {
        Ok(None)
    }

    fn prune_receipts(&self, _before: u64) -> Rerr {
        Ok(())
    }

    fn delete_contract_logs(&self, _height: u64, _hash: &Hash) -> Ret<usize> {
        Err(sys::errc(
            "receipt_log_deletion_unsupported",
            "this backend cannot delete contract logs",
        ))
    }

    /// The current durable snapshot (disk/file-backed, zero delta,
    /// depth 0).
    fn durable_snapshot(&self) -> Arc<dyn StateSnapshot>;

    /// The durable checkpoint record (generation / snapshot id / height /
    /// hash).
    fn checkpoint(&self) -> Checkpoint;

    /// Initialize a FRESH store (spec section 9.4): legal only when
    /// uninitialized; creates a new empty generation with the given genesis
    /// state rows, engine metadata puts and the genesis marker — all
    /// atomically visible in that first generation. `marker.height` must
    /// be 0 and `marker.hash` the genesis hash.
    fn initialize(
        &self,
        rows: Vec<(Vec<u8>, Vec<u8>)>,
        marker: CommitMeta,
        meta_puts: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Ret<Arc<dyn StateSnapshot>>;

    /// Whether the store carries a committed genesis (identity marker).
    fn initialized(&self) -> Ret<bool>;

    /// Atomic batch commit. `base` MUST be the current durable snapshot
    /// (checked: stale bases are `COMMIT_BASE_STALE`); steps must chain
    /// `steps[0].parent == base.id()`, `steps[i].parent == steps[i-1].child`
    /// with every child id re-verified (mismatches are
    /// `COMMIT_STEP_MALFORMED`). Returns the NEW durable snapshot (whose
    /// `id()` equals the last step's child id, height/hash per marker when
    /// present).
    fn commit_batch(
        &self,
        base: &dyn StateSnapshot,
        batch: StorageBatch,
    ) -> Ret<Arc<dyn StateSnapshot>>;

    /// Commit using shared body buffers with the same publication contract.
    fn commit_batch_shared(
        &self,
        base: &dyn StateSnapshot,
        batch: SharedStorageBatch,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_batch(base, batch.into())
    }

    fn commit_canonical_shared(
        &self,
        base: &dyn StateSnapshot,
        batch: SharedStorageBatch,
        _canonical: &[(u64, Hash)],
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_batch_shared(base, batch)
    }

    fn canonical_tip(&self) -> Ret<Option<u64>> {
        Ok(None)
    }

    fn canonical_hash(&self, _height: u64) -> Ret<Option<Hash>> {
        Ok(None)
    }

    /// Read a block for trusted replay. Backends without immutable-body
    /// tickets keep their normal commit checks.
    fn load_for_replay(&self, _height: u64, hash: &Hash) -> Ret<(Bytes, Option<BodyTicket>)> {
        let data = self
            .read_body_shared(hash)?
            .ok_or_else(|| sys::errc(crate::codes::STORAGE_CORRUPT, "missing replay body"))?;
        Ok((data, None))
    }

    fn commit_replay(
        &self,
        base: &dyn StateSnapshot,
        batch: SharedStorageBatch,
        _tickets: &[BodyTicket],
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_batch_shared(base, batch)
    }

    /// Content-addressed body write (idempotent; height 0 rejected).
    fn put_body(&self, height: u64, hash: &Hash, data: Vec<u8>) -> Rerr;

    /// Write a body that may already share its wire buffer with a block.
    fn put_body_shared(&self, height: u64, hash: &Hash, data: Bytes) -> Rerr {
        self.put_body(height, hash, data.into_vec())
    }

    /// Body read by hash.
    fn read_body(&self, hash: &Hash) -> Ret<Option<Vec<u8>>>;

    /// Read a body into an immutable buffer that can be decoded in place.
    fn read_body_shared(&self, hash: &Hash) -> Ret<Option<Bytes>> {
        Ok(self.read_body(hash)?.map(Bytes::from_vec))
    }

    /// Check whether a body was prewritten. A file-backed implementation can
    /// avoid reading the whole body when publishing its recovery reference.
    fn contains_body(&self, hash: &Hash) -> Ret<bool> {
        Ok(self.read_body_shared(hash)?.is_some())
    }

    /// Read one metadata entry (independent namespace).
    fn read_meta(&self, key: &[u8]) -> Ret<Option<Vec<u8>>>;

    /// Read metadata from the durable generation pinned by a state snapshot.
    /// Legacy backends without a historical metadata view use the live index.
    fn read_meta_at(&self, _snapshot: &dyn StateSnapshot, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.read_meta(key)
    }

    /// Full ordered scan of the state AS SEEN THROUGH `snapshot` (durable
    /// rows + the snapshot's overlay chain merged, tombstones removed).
    /// Used by hosts for state export / comparison — never on consensus hot
    /// paths.
    fn scan_state(&self, snapshot: &dyn StateSnapshot, f: &mut dyn FnMut(&[u8], &[u8])) -> Rerr;
}
