//! Publishes one state generation after all its new bodies have been written.
//! The block and state databases determine their crash-durability guarantees.

use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock};

use field::Hash;
use sys::{errc, Rerr, Ret};

use super::receipts::{validate_receipt, Coverage};
use super::{BlockDB, DBRead, DBWrite, ReceiptStore, StateDB};
use crate::codes;
use crate::receipts::{BlockReceipts, ReceiptConfig};
use crate::state::{Checkpoint, StateSnapshot};

mod commit_batch;
mod snapshot;
mod store;

pub use snapshot::StoredState;
use snapshot::{decode_manifest, encode_manifest, key_with};

const MANIFEST: &[u8] = b"\0split";
// Closing a buffered database may promote pending writes even after another
// file failed to sync. A promoted state is usable only after its dependencies.
const UNSEALED: &[u8] = b"\0split.pending";
// State-side height range encoding. Its version is independent of the
// event payload and receipt database formats.
const COVERAGE: &[u8] = b"\0receipts.v2";
const FORMAT: &[u8; 4] = b"HCS1";
const META: u8 = 1;
const STATE: u8 = 2;

type Rows<V> = Vec<(Vec<u8>, Option<V>)>;

type CacheFactory = Box<dyn Fn() -> Ret<Box<dyn StateDB>> + Send + Sync>;

/// Combines independent block and state databases into one Engine storage.
/// Owns both database writers exclusively. Readers keep their old state
/// snapshot alive across writes. Reopen both databases after any ambiguous
/// write or failure taking the snapshot of a just-written generation.
pub struct SplitStorage {
    history_cache: Option<CacheFactory>,
    block: Box<dyn BlockDB>,
    receipt_config: Option<ReceiptConfig>,
    receipts: Option<Box<dyn ReceiptStore>>,
    state: Box<dyn StateDB>,
    owner: Arc<()>,
    // Separate the writer lock from publication: readers can pin the last
    // published snapshot during database IO.
    frozen: Mutex<bool>,
    // A committed receipt is immutable except for pruning and log removal.
    // Writers take frozen first, then this lock only around destructive changes.
    // The prune floor belongs to this view, not to a published snapshot.
    receipt_view: RwLock<ReceiptView>,
    published: RwLock<Option<Arc<SplitSnapshot>>>,
}

// Both values belong to the receipt writer generation. Uncertain writes
// invalidate the affected value before touching storage, just like success.
#[derive(Default)]
struct ReceiptView {
    floor: OnceLock<u64>,
    revision: OnceLock<[u8; 16]>,
}

impl ReceiptView {
    fn floor(&self, store: &dyn ReceiptStore) -> Ret<u64> {
        if let Some(&floor) = self.floor.get() {
            return Ok(floor);
        }
        let floor = store.pruned_before()?;
        let _ = self.floor.set(floor);
        Ok(floor)
    }

    fn revision(&self, store: &dyn ReceiptStore) -> Ret<[u8; 16]> {
        if let Some(&revision) = self.revision.get() {
            return Ok(revision);
        }
        let revision = store.revision()?;
        let _ = self.revision.set(revision);
        Ok(revision)
    }
}

#[derive(Clone)]
struct SplitSnapshot {
    db: Arc<dyn DBRead>,
    coverage: OnceLock<Coverage>,
    owner: Arc<()>,
    checkpoint: Checkpoint,
    marker: Arc<[u8]>,
}

impl SplitSnapshot {
    fn covers(&self, height: u64) -> Ret<bool> {
        if let Some(coverage) = self.coverage.get() {
            return Ok(coverage.contains(height));
        }
        let coverage = Coverage::decode(self.db.get(COVERAGE)?)?;
        let hit = coverage.contains(height);
        // Only retain small, successfully decoded maps on this immutable generation.
        if coverage.ranges().len() <= 64 {
            let _ = self.coverage.set(coverage);
        }
        Ok(hit)
    }
}

impl SplitStorage {
    /// Check an offline state file before trusting its checkpoint.
    pub fn check_sealed(db: &dyn DBRead) -> Rerr {
        if db.get(UNSEALED)?.is_some() {
            return Err(state_corrupt(
                "state closed before its dependencies were durable",
            ));
        }
        Ok(())
    }

    /// Read only the formal checkpoint, independently of optional receipt storage.
    pub fn stored_checkpoint(db: &dyn StateDB) -> Ret<Checkpoint> {
        let db = db.snapshot()?;
        Self::check_sealed(db.as_ref())?;
        let manifest = db
            .get(MANIFEST)?
            .ok_or_else(|| state_corrupt("missing state checkpoint"))?;
        Ok(decode_manifest(&manifest)?.0)
    }

    /// Copy receipt metadata from a completed, isolated replay.
    pub fn receipt_coverage(&self) -> Ret<Vec<u8>> {
        let current = self
            .current()
            .ok_or_else(|| state_corrupt("missing state checkpoint"))?;
        Ok(Coverage::decode(current.db.get(COVERAGE)?)?.encode())
    }

    pub fn validate_receipt_coverage(raw: &[u8], height: u64) -> Rerr {
        let coverage = Coverage::decode(Some(raw.to_vec()))?;
        if coverage
            .ranges()
            .last()
            .is_some_and(|&(_, end)| end > height)
        {
            return Err(corrupt("receipt coverage is ahead of state"));
        }
        Ok(())
    }

    /// Publish only receipt metadata during an offline rebuild. The caller
    /// owns the database and must reconcile the separate receipt directory.
    pub fn replace_receipt_coverage(db: &dyn StateDB, raw: &[u8]) -> Rerr {
        Self::validate_receipt_coverage(raw, Self::stored_checkpoint(db)?.height())?;
        db.write_sync(&[DBWrite {
            key: COVERAGE,
            value: Some(raw),
        }])
    }

    pub fn open(block: Box<dyn BlockDB>, state: Box<dyn StateDB>) -> Ret<Arc<Self>> {
        Self::open_with_receipts(block, state, None, None)
    }

    pub fn open_with_receipts(
        block: Box<dyn BlockDB>,
        state: Box<dyn StateDB>,
        receipt_config: Option<ReceiptConfig>,
        receipts: Option<Box<dyn ReceiptStore>>,
    ) -> Ret<Arc<Self>> {
        let db = state.snapshot()?;
        Self::check_sealed(db.as_ref())?;
        let owner = Arc::new(());
        let canonical_tip = block.canonical_tip()?;
        let published = match db.get(MANIFEST)? {
            Some(raw) => {
                let (checkpoint, marker) = decode_manifest(&raw)?;
                let height = checkpoint.height();
                if height != 0 {
                    if let Some(tip) = canonical_tip {
                        if height > tip {
                            return Err(corrupt(
                                "state checkpoint is ahead of the canonical block cursor",
                            ));
                        }
                        let indexed = block.canonical_hash(height)?.ok_or_else(|| {
                            corrupt("missing canonical block index at state checkpoint")
                        })?;
                        if indexed != checkpoint.hash() {
                            if !block
                                .get_shared(&indexed)?
                                .is_some_and(|(stored, body)| stored == height && !body.is_empty())
                            {
                                return Err(corrupt(
                                    "canonical checkpoint body is missing or malformed",
                                ));
                            }
                            return Err(state_corrupt("state checkpoint is not canonical"));
                        }
                    }
                    match block.get_shared(&checkpoint.hash())? {
                        Some((stored, body)) if stored == height && !body.is_empty() => {}
                        _ => {
                            return Err(corrupt(
                                "published checkpoint block is missing or malformed",
                            ));
                        }
                    }
                }
                Some(Arc::new(SplitSnapshot {
                    db,
                    coverage: OnceLock::new(),
                    owner: Arc::clone(&owner),
                    checkpoint,
                    marker: Arc::from(marker),
                }))
            }
            None => {
                if !db.is_empty()? {
                    return Err(state_corrupt(
                        "missing split-state manifest in a nonempty state store",
                    ));
                }
                if canonical_tip.is_none() && !block.is_empty()? {
                    return Err(corrupt(
                        "unindexed block store cannot be reused with fresh state",
                    ));
                }
                None
            }
        };
        let coverage = Coverage::decode(match &published {
            Some(snapshot) => snapshot.db.get(COVERAGE)?,
            None => None,
        })?;
        let height = published
            .as_ref()
            .map_or(0, |state| state.checkpoint.height());
        if receipt_config.is_some() && receipts.is_none() {
            return Err(corrupt(
                "receipt collection enabled without receipt database",
            ));
        }
        if let Some(store) = &receipts {
            store.truncate_after(height)?;
            let floor = store.pruned_before()?;
            if floor > height.saturating_add(1) {
                return Err(corrupt("receipt prune floor is ahead of state"));
            }
            for &(start, end) in coverage.ranges() {
                if end > height {
                    return Err(corrupt("receipt coverage is ahead of state"));
                }
                for h in [start.max(floor), end]
                    .into_iter()
                    .filter(|h| *h >= floor && *h <= end)
                {
                    let hash = block
                        .canonical_hash(h)?
                        .or_else(|| {
                            published
                                .as_ref()
                                .filter(|s| s.checkpoint.height() == h)
                                .map(|s| s.checkpoint.hash())
                        })
                        .ok_or_else(|| corrupt("missing canonical hash for receipt"))?;
                    store.verify_anchor(h, &hash)?;
                }
            }
            if let Some(config) = receipt_config.as_ref().filter(|c| c.keep_blocks != 0) {
                store.prune_before(height.saturating_sub(config.keep_blocks).saturating_add(1))?;
            }
        } else if !coverage.ranges().is_empty() {
            return Err(corrupt("committed receipt database is missing"));
        }
        Ok(Arc::new(Self {
            history_cache: None,
            block,
            state,
            receipt_config,
            receipts,
            owner,
            frozen: Mutex::new(false),
            receipt_view: RwLock::default(),
            published: RwLock::new(published),
        }))
    }

    /// Installed only by the host before sharing the newly opened storage.
    pub fn set_history_cache(
        &mut self,
        open: impl Fn() -> Ret<Box<dyn StateDB>> + Send + Sync + 'static,
    ) {
        self.history_cache = Some(Box::new(open));
    }

    fn current(&self) -> Option<Arc<SplitSnapshot>> {
        self.published
            .read()
            .expect("split publication lock")
            .clone()
    }

    fn writer(&self) -> Ret<MutexGuard<'_, bool>> {
        let frozen = self.frozen.lock().map_err(|_| writes_frozen())?;
        if *frozen {
            return Err(writes_frozen());
        }
        Ok(frozen)
    }

    fn prune_floor(&self, height: u64) -> Option<u64> {
        self.receipt_config
            .as_ref()
            .filter(|config| config.keep_blocks != 0)
            .map(|config| height.saturating_sub(config.keep_blocks).saturating_add(1))
    }

    /// Keep the prune floor, log contents and pinned coverage in the same read view.
    /// Appends above the published checkpoint cannot affect this lookup.
    fn committed_receipt(
        &self,
        current: Option<&SplitSnapshot>,
        view: &ReceiptView,
        height: u64,
        hash: &Hash,
    ) -> Ret<Option<(&dyn ReceiptStore, Arc<BlockReceipts>)>> {
        let Some(current) = current else {
            return Ok(None);
        };
        let tip = current.checkpoint.height();
        if height == 0
            || height > tip
            || (self.state.flush_interval().is_some()
                && self.prune_floor(tip).is_some_and(|floor| height < floor))
        {
            return Ok(None);
        }
        if !current.covers(height)? {
            return Ok(None);
        }
        let store = self
            .receipts
            .as_deref()
            .ok_or_else(|| corrupt("committed receipt database is missing"))?;
        if height < view.floor(store)? {
            return Ok(None);
        }
        let record = store
            .load_receipt(height)?
            .ok_or_else(|| corrupt("missing committed receipt"))?;
        Ok(Some((store, validate_receipt(record, hash)?)))
    }

    fn pinned<'a>(&self, durable: &'a dyn StateSnapshot) -> Ret<&'a SplitSnapshot> {
        durable
            .as_any()
            .and_then(|handle| handle.downcast_ref::<SplitSnapshot>())
            .filter(|snapshot| Arc::ptr_eq(&snapshot.owner, &self.owner))
            .ok_or_else(|| corrupt("snapshot does not belong to this split storage"))
    }
}

fn corrupt(message: &str) -> sys::Error {
    errc(codes::STORAGE_CORRUPT, message)
}

fn state_corrupt(message: &str) -> sys::Error {
    errc(codes::STATE_CORRUPT, message)
}

fn writes_frozen() -> sys::Error {
    errc(
        codes::COMMIT_UNCERTAIN,
        "split storage writes are frozen; reopen storage",
    )
}
