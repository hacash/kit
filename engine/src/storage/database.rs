//! Block and receipt database interfaces used by split storage.

use crate::receipts::BlockReceipts;
use field::Hash;
use std::sync::Arc;
use sys::{Bytes, Rerr, Ret};

/// A durable, append-only database of immutable block bodies keyed by hash.
pub trait BlockDB: Send + Sync {
    fn flush(&self) -> Rerr {
        Ok(())
    }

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

/// Independent storage, injected by a host. Batch writes must be atomic.
/// The prune floor distinguishes explicitly removed records from missing data.
pub trait ReceiptStore: Send + Sync {
    fn flush(&self) -> Rerr {
        Ok(())
    }

    /// Stable across append and prefix pruning, replaced on historical rewrites.
    fn revision(&self) -> Ret<[u8; 16]>;

    /// Heights are positive, optionally sparse and unordered. Each retained height occurs once.
    fn write_receipts(&self, records: &[(u64, Arc<BlockReceipts>)]) -> Rerr;
    fn load_receipt(&self, height: u64) -> Ret<Option<Arc<BlockReceipts>>>;
    /// Check a retained coverage endpoint without making it available to callers.
    fn verify_anchor(&self, height: u64, hash: &Hash) -> Rerr {
        let record = self
            .load_receipt(height)?
            .ok_or_else(|| sys::errc(crate::codes::STORAGE_CORRUPT, "missing committed receipt"))?;
        super::receipts::validate_receipt(record, hash).map(|_| ())
    }
    fn pruned_before(&self) -> Ret<u64>;
    fn prune_before(&self, before: u64) -> Rerr;
    fn truncate_after(&self, height: u64) -> Rerr;
}
