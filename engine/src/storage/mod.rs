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

use field::Hash;
use sys::{Bytes, Rerr, Ret};

use crate::receipts::{BlockReceipts, ReceiptConfig};
use crate::state::{Checkpoint, StateSnapshot};

mod kv_block;
pub(crate) mod receipts;
mod split;

mod batch;
pub use batch::{CommitMeta, SharedStorageBatch, StorageBatch, StorageBatchData};
pub use kv_block::KvBlockDB;
pub use receipts::KvReceiptStore;
pub use split::{SplitStorage, StoredState};

mod database;
pub use database::{BlockDB, ReceiptStore};
pub use sys::kv::{DBRead, DBWrite, StateDB};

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
    /// Optional independent, disposable database for the query service.
    /// Execution, checkpoint publication and recovery must never depend on it.
    fn open_history_cache(&self) -> Ret<Option<Box<dyn StateDB>>> {
        Ok(None)
    }

    fn flush_interval(&self) -> Option<std::time::Duration> {
        None
    }

    /// Finish deferred commits in dependency order, without advancing the chain.
    fn flush(&self) -> Rerr {
        Ok(())
    }

    fn receipt_config(&self) -> Option<ReceiptConfig> {
        None
    }

    /// Receipt dataset revision and inclusive persisted prune boundary.
    fn receipt_revision(&self) -> Ret<([u8; 16], u64)> {
        Ok(([0; 16], 0))
    }

    fn load_receipts(&self, _height: u64, _hash: &Hash) -> Ret<Option<Arc<BlockReceipts>>> {
        Ok(None)
    }

    fn prune_receipts(&self, _before: u64) -> Rerr {
        Ok(())
    }

    fn delete_events(
        &self,
        _height: u64,
        _hash: &Hash,
        _selector: crate::receipts::Selector,
    ) -> Ret<usize> {
        Err(sys::errc(
            "receipt_event_deletion_unsupported",
            "this backend cannot delete receipt events",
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

    /// Visit a namespace of a pinned durable snapshot. Ordered databases can seek directly.
    fn visit_stable_prefix(
        &self,
        snapshot: &dyn StateSnapshot,
        prefix: &[u8],
        visit: &mut dyn FnMut(&[u8], &[u8]) -> Rerr,
    ) -> Rerr {
        let mut status = Ok(());
        self.scan_state(snapshot, &mut |k, v| {
            if status.is_ok() && k.starts_with(prefix) {
                status = visit(k, v);
            }
        })?;
        status
    }
}
