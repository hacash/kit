//! In-memory [`Storage`] backend for forks and generation commits.
//! Each commit replaces the current root, sharing untouched subtrees with
//! live readers. Metadata and receipts have their own retention rules.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use field::Hash;
use sys::{errc, Bytes, Rerr, Ret};

use crate::persist_map::PersistMap;
use crate::receipts::{BlockReceipts, ReceiptConfig};
use crate::stable_index::key_height;
use crate::state::{
    empty_placeholder_snapshot, genesis_snapshot_id, Checkpoint, MemSnapshot, ParentBind,
    StateOverlay, StateRead, StateSnapshot,
};
use crate::storage::receipts::{collect_receipts, strip_events, validate_receipt};
use crate::storage::{CommitMeta, SharedStorageBatch, Storage, StorageBatch};
use crate::{codes, commit};

/// Only live snapshots pin earlier roots. They never pin metadata or receipts.
struct MemGen {
    state: Arc<PersistMap>,
    /// The opaque chain marker published atomically with this generation
    /// (read back through future host diagnostics; carried for parity with
    /// the file backend's MANIFEST).
    #[allow(dead_code)]
    marker: Option<CommitMeta>,
    checkpoint: Checkpoint,
    snapshot: MemSnapshot,
}

/// Stable height keys all have the same prefix and fixed-size value.
/// Keep the generic map for arbitrary keys and malformed index values so
/// that raw metadata reads (including corruption checks) remain exact.
#[derive(Default)]
struct Metadata {
    heights: BTreeMap<u64, [u8; 32]>,
    other: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl Metadata {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        if let Some(height) = key_height(&key) {
            if let Ok(hash) = value.as_slice().try_into() {
                self.other.remove(&key);
                self.heights.insert(height, hash);
                return;
            }
            self.heights.remove(&height);
        }
        self.other.insert(key, value);
    }

    fn remove(&mut self, key: &[u8]) {
        if let Some(height) = key_height(key) {
            self.heights.remove(&height);
        }
        self.other.remove(key);
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        key_height(key)
            .and_then(|height| self.heights.get(&height))
            .map(|hash| hash.to_vec())
            .or_else(|| self.other.get(key).cloned())
    }
}

/// In-memory and persistent history use exactly the same envelope.
struct StoredReceipt(Box<[u8]>);

impl StoredReceipt {
    fn new(record: &BlockReceipts) -> Ret<Self> {
        Ok(Self(record.storage_bytes()?.into_boxed_slice()))
    }

    fn load(&self, hash: &Hash) -> Ret<Arc<BlockReceipts>> {
        let record = Arc::new(BlockReceipts::decode(&self.0)?);
        validate_receipt(record, hash)
    }
}

#[derive(Default)]
struct Inner {
    generation: Option<Arc<MemGen>>,
    meta: Metadata,
    receipts: BTreeMap<u64, StoredReceipt>,
    bodies: BTreeMap<Hash, (u64, Bytes)>,
    revision: [u8; 16],
    receipt_floor: u64,
    history_floor: u64,
    retained: Option<u64>,
}

impl Inner {
    // Only used for small, opt-in simulation windows. State and arbitrary
    // metadata (including transaction replay protection) are never pruned.
    fn trim_history(&mut self) {
        let floor = self.history_floor;
        let retained = self.retained;
        let keep = |height: u64| height >= floor || Some(height) == retained;
        self.bodies.retain(|_, (height, _)| keep(*height));
        self.meta.heights.retain(|height, _| keep(*height));
        self.receipts.retain(|height, _| keep(*height));
    }

    fn prune_receipts(&mut self, before: u64) {
        self.receipt_floor = self.receipt_floor.max(before.saturating_sub(1));
        while self
            .receipts
            .first_key_value()
            .is_some_and(|(&height, _)| height < before)
        {
            self.receipts.pop_first();
        }
    }
}

/// Mem backend. Constructor returns an UNINITIALIZED store (no genesis).
pub struct MemStorage {
    inner: RwLock<Inner>,
    receipt_config: Option<ReceiptConfig>,
    history_blocks: u64,
}

impl MemStorage {
    pub fn new() -> Arc<dyn Storage> {
        Arc::new(Self::default())
    }

    pub fn with_receipts(receipt_config: Option<ReceiptConfig>) -> Arc<dyn Storage> {
        Arc::new(MemStorage {
            receipt_config,
            ..Self::default()
        })
    }

    /// For disposable linear simulations only. A nonzero window expires
    /// old block bodies, canonical height indexes and receipts together.
    /// A state reader does not extend the lifetime of query history.
    /// Zero preserves the ordinary store's retention policy.
    pub fn for_simulation(receipt_config: Option<ReceiptConfig>, history_blocks: u64) -> Arc<Self> {
        Arc::new(Self {
            receipt_config,
            history_blocks,
            ..Self::default()
        })
    }

    /// Reserve one exception to automatic expiry, replacing the previous one.
    /// The target must be in the live window or be the next block. None
    /// releases the exception and immediately trims expired data.
    pub fn retain_history(&self, height: Option<u64>) -> Rerr {
        let mut inner = self.inner.write().expect("mem storage lock");
        if let Some(h) = height {
            let tip = inner
                .generation
                .as_ref()
                .map_or(0, |g| g.checkpoint.height());
            if h == 0
                || h > tip.saturating_add(1)
                || (h < inner.history_floor && inner.retained != height)
            {
                return Err(sys::err("height outside simulation history window"));
            }
        }
        inner.retained = height;
        if inner.history_floor > 1 {
            inner.trim_history();
        }
        Ok(())
    }

    /// Counts for checking simulation memory bounds, in bodies, indexes and receipts.
    pub fn history_counts(&self) -> (usize, usize, usize) {
        let inner = self.inner.read().expect("mem storage lock");
        (
            inner.bodies.len(),
            inner.meta.heights.len(),
            inner.receipts.len(),
        )
    }

    /// The current generation (locked access; `None` while uninitialized).
    fn current_gen(&self) -> Option<Arc<MemGen>> {
        let inner = self.inner.read().expect("mem storage lock");
        inner.generation.clone()
    }
}

impl Default for MemStorage {
    fn default() -> Self {
        MemStorage {
            inner: RwLock::new(Inner {
                revision: crate::storage::receipts::new_revision(),
                ..Inner::default()
            }),
            history_blocks: 0,
            receipt_config: None,
        }
    }
}

impl Storage for MemStorage {
    fn receipt_config(&self) -> Option<ReceiptConfig> {
        self.receipt_config.clone()
    }

    fn receipt_revision(&self) -> Ret<([u8; 16], u64)> {
        let inner = self.inner.read().expect("mem storage lock");
        Ok((inner.revision, inner.receipt_floor))
    }

    fn load_receipts(&self, height: u64, hash: &Hash) -> Ret<Option<Arc<BlockReceipts>>> {
        self.inner
            .read()
            .expect("mem storage lock")
            .receipts
            .get(&height)
            .map(|record| record.load(hash))
            .transpose()
    }

    fn prune_receipts(&self, before: u64) -> Rerr {
        let mut inner = self.inner.write().expect("mem storage lock");
        let tip = inner
            .generation
            .as_ref()
            .map_or(0, |g| g.checkpoint.height());
        inner.prune_receipts(before.min(tip.saturating_add(1)));
        Ok(())
    }

    fn delete_events(
        &self,
        height: u64,
        hash: &Hash,
        selector: crate::receipts::Selector,
    ) -> Ret<usize> {
        let mut inner = self.inner.write().expect("mem storage lock");
        let Some(record) = inner.receipts.get_mut(&height) else {
            return Ok(0);
        };
        let Some((updated, removed)) = strip_events(record.load(hash)?, selector) else {
            return Ok(0);
        };
        *record = StoredReceipt::new(&updated)?;
        inner.revision = crate::storage::receipts::new_revision();
        Ok(removed)
    }

    fn durable_snapshot(&self) -> Arc<dyn StateSnapshot> {
        match self.current_gen() {
            Some(gen) => Arc::new(gen.snapshot.clone()) as Arc<dyn StateSnapshot>,
            None => Arc::new(empty_placeholder_snapshot()) as Arc<dyn StateSnapshot>,
        }
    }

    fn checkpoint(&self) -> Checkpoint {
        match self.current_gen() {
            Some(gen) => gen.checkpoint.clone(),
            None => empty_placeholder_snapshot().checkpoint_record(),
        }
    }

    fn initialize(
        &self,
        rows: Vec<(Vec<u8>, Vec<u8>)>,
        marker: CommitMeta,
        meta_puts: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        if marker.height != 0 {
            return Err(errc(
                codes::GENESIS_INVALID,
                "genesis marker height must be 0",
            ));
        }
        let mut inner = self.inner.write().expect("mem storage lock");
        if inner.generation.is_some() {
            return Err(errc(
                codes::ALREADY_INITIALIZED,
                "store already carries a committed genesis",
            ));
        }
        // Genesis state on a NEW EMPTY generation (never stacked on an
        // existing parent state); duplicate rows resolve last-wins in the
        // given order.
        let state = PersistMap::from_rows(rows);
        for (key, value) in meta_puts {
            inner.meta.put(key, value);
        }
        let id = genesis_snapshot_id(&marker.hash);
        let bind = ParentBind {
            height: 0,
            block_hash: marker.hash,
        };
        let checkpoint = Checkpoint::new(0, id, 0, marker.hash);
        let state = Arc::new(state);
        let snapshot = MemSnapshot::new(
            None,
            None,
            Some(state.clone()),
            bind,
            id,
            0,
            checkpoint.clone(),
        );
        let gen = Arc::new(MemGen {
            state,
            marker: Some(marker),
            checkpoint,
            snapshot: snapshot.clone(),
        });
        inner.generation = Some(gen);
        Ok(Arc::new(snapshot) as Arc<dyn StateSnapshot>)
    }

    fn initialized(&self) -> Ret<bool> {
        Ok(self.current_gen().is_some())
    }

    fn commit_batch(
        &self,
        base: &dyn StateSnapshot,
        batch: StorageBatch,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_batch_shared(base, batch.into())
    }

    fn commit_batch_shared(
        &self,
        base: &dyn StateSnapshot,
        batch: SharedStorageBatch,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        let mut inner = self.inner.write().expect("mem storage lock");
        let current = inner.generation.clone().ok_or_else(|| {
            errc(
                codes::COMMIT_BASE_STALE,
                "commit into an uninitialized store",
            )
        })?;

        // Full section 9.2 validation against the CURRENT generation.
        let prepared = commit::prepare_commit(
            current.checkpoint.snapshot(),
            current.snapshot.bind(),
            current.checkpoint.generation(),
            &current.state,
            base,
            &batch,
        )?;

        let records = collect_receipts(
            self.receipt_config.clone(),
            current.checkpoint.height(),
            &batch.steps,
        )?;

        let records = records
            .into_iter()
            .map(|(height, record)| Ok((height, StoredReceipt::new(&record)?)))
            .collect::<Ret<Vec<_>>>()?;

        // Bodies: content-addressed, idempotent, verified BEFORE anything is
        // published (a hash conflict rejects the whole batch, nothing was
        // written yet).
        {
            let bodies = &mut inner.bodies;
            for (height, hash, data) in &batch.bodies {
                let existing = bodies
                    .get(hash)
                    .map(|(height, data)| (*height, data.as_ref()));
                commit::check_body_conflict(existing, *height, data)?;
            }
            for (height, hash, data) in batch.bodies {
                bodies.insert(hash, (height, data.into_compact()));
            }
        }

        // All fallible checks passed. Publish under the same lock as the
        // generation. Metadata is read live, and deletes win over puts.
        for (key, value) in batch.meta_puts {
            inner.meta.put(key, value);
        }
        for key in batch.meta_dels {
            inner.meta.remove(&key);
        }
        inner.receipts.extend(records);
        if let Some(config) = self.receipt_config.as_ref().filter(|c| c.keep_blocks != 0) {
            let floor = prepared
                .bind
                .height
                .saturating_sub(config.keep_blocks)
                .saturating_add(1);
            inner.prune_receipts(floor);
        }

        if self.history_blocks != 0 {
            inner.history_floor = prepared.bind.height.saturating_sub(self.history_blocks - 1);
            if inner.history_floor > 1 {
                inner.trim_history();
            }
        }

        // Publish the new generation (single locked step: atomic in memory).
        let state = Arc::new(prepared.state);
        let snapshot = MemSnapshot::new(
            None,
            None,
            Some(state.clone()),
            prepared.bind,
            prepared.id,
            0,
            prepared.checkpoint.clone(),
        );
        let gen = Arc::new(MemGen {
            state,
            marker: prepared.marker,
            checkpoint: prepared.checkpoint,
            snapshot: snapshot.clone(),
        });
        inner.generation = Some(gen);
        Ok(Arc::new(snapshot) as Arc<dyn StateSnapshot>)
    }

    fn put_body(&self, height: u64, hash: &Hash, data: Vec<u8>) -> Rerr {
        self.put_body_shared(height, hash, Bytes::from_vec(data))
    }

    fn put_body_shared(&self, height: u64, hash: &Hash, data: Bytes) -> Rerr {
        if height == 0 {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "genesis block (height 0) must not be stored as a body",
            ));
        }
        let mut inner = self.inner.write().expect("mem storage lock");
        if height < inner.history_floor && Some(height) != inner.retained {
            return Err(sys::err("cannot prewrite expired simulation history"));
        }
        let bodies = &mut inner.bodies;
        let existing = bodies
            .get(hash)
            .map(|(height, data)| (*height, data.as_ref()));
        commit::check_body_conflict(existing, height, &data)?;
        bodies.insert(*hash, (height, data.into_compact()));
        Ok(())
    }

    fn read_body(&self, hash: &Hash) -> Ret<Option<Vec<u8>>> {
        Ok(self.read_body_shared(hash)?.map(Bytes::into_vec))
    }

    fn read_body_shared(&self, hash: &Hash) -> Ret<Option<Bytes>> {
        Ok(self
            .inner
            .read()
            .expect("mem storage lock")
            .bodies
            .get(hash)
            .map(|(_, data)| data.clone()))
    }

    fn contains_body(&self, hash: &Hash) -> Ret<bool> {
        Ok(self
            .inner
            .read()
            .expect("mem storage lock")
            .bodies
            .contains_key(hash))
    }

    fn read_meta(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        Ok(self.inner.read().expect("mem storage lock").meta.get(key))
    }

    fn read_meta_at(&self, _snapshot: &dyn StateSnapshot, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        let inner = self.inner.read().expect("mem storage lock");
        if let Some(height) = key_height(key) {
            if height != 0 && height < inner.history_floor && inner.retained != Some(height) {
                return Err(errc(
                    "simulation_history_pruned",
                    format!("simulation history expired at height {height}"),
                ));
            }
        }
        Ok(inner.meta.get(key))
    }

    fn scan_state(&self, snapshot: &dyn StateSnapshot, f: &mut dyn FnMut(&[u8], &[u8])) -> Rerr {
        let current = self
            .current_gen()
            .ok_or_else(|| errc(codes::STORAGE_CORRUPT, "scan on an uninitialized store"))?;
        let checkpoint = snapshot.checkpoint_record();
        if checkpoint == current.checkpoint {
            return commit::scan_snapshot(snapshot, &current.state, f);
        }
        // A fork may still be pinned to an older generation. The durable
        // ancestor owns its rows for exactly as long as a reader needs them.
        let ancestor = crate::state::durable_ancestor(snapshot);
        let durable = ancestor.as_deref().unwrap_or(snapshot);
        if checkpoint.generation() >= current.checkpoint.generation()
            || durable.checkpoint_record() != checkpoint
            || durable.id() != checkpoint.snapshot()
        {
            return Err(errc(codes::STORAGE_CORRUPT, "unknown memory snapshot base"));
        }
        commit::scan_snapshot_visit(
            snapshot,
            |visit| {
                if durable.visit_ordered(visit) {
                    Ok(())
                } else {
                    Err(errc(codes::STORAGE_CORRUPT, "missing memory snapshot rows"))
                }
            },
            f,
        )
    }
}

/// Compile-time usage of traits the implementation must satisfy.
#[allow(dead_code)]
fn _trait_shapes(_o: &dyn StateOverlay, _r: &dyn StateRead, _s: &dyn StateSnapshot) {}
