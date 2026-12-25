//! In-memory `Storage` backend (unit tests: forks, rebase, wrong batches).
//! Generation model: every commit creates a new immutable generation
//! (full `BTreeMap` copy is acceptable HERE by design); pinned generations
//! stay alive through `Arc` while any snapshot handle exists.
//!
//! IMPLEMENTATION OWNER: batch E-T1 (see docs/ENGINE-CONTRACTS.md).

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use field::Hash;
use sys::{errc, Bytes, Rerr, Ret};

use crate::codes;
use crate::commit;
use crate::receipts::{BlockReceipts, ReceiptConfig};
use crate::state::{
    empty_placeholder_snapshot, genesis_snapshot_id, Checkpoint, MemSnapshot, ParentBind,
    StateOverlay, StateRead, StateSnapshot,
};
use crate::storage::receipts::{collect_receipts, strip_contract_logs, validate_receipt};
use crate::storage::{CommitMeta, SharedStorageBatch, Storage, StorageBatch};

/// One durable generation: full live state + metadata + marker + checkpoint.
/// Generations are kept forever in the map (unit backend by design): every
/// `Arc<MemGen>` pins its generation for any snapshot handle ever handed
/// out, and old handles keep reading their own rows.
struct MemGen {
    state: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    meta: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    /// The opaque chain marker published atomically with this generation
    /// (read back through future host diagnostics; carried for parity with
    /// the file backend's MANIFEST).
    #[allow(dead_code)]
    marker: Option<CommitMeta>,
    checkpoint: Checkpoint,
    snapshot: MemSnapshot,
}

struct MemInner {
    /// Generation map indexed by generation number (`gens[n]` = generation
    /// n; generation 0 is the initialize/genesis generation).
    gens: Vec<Arc<MemGen>>,
    /// Current durable generation index.
    current: usize,
}

/// Mem backend. Constructor returns an UNINITIALIZED store (no genesis).
pub struct MemStorage {
    inner: RwLock<MemInner>,
    receipt_config: Option<ReceiptConfig>,
    receipts: RwLock<BTreeMap<u64, Arc<BlockReceipts>>>,
    bodies: RwLock<BTreeMap<Hash, (u64, Bytes)>>,
}

impl MemStorage {
    pub fn new() -> Arc<dyn Storage> {
        Self::with_receipts(None)
    }

    pub fn with_receipts(receipt_config: Option<ReceiptConfig>) -> Arc<dyn Storage> {
        Arc::new(MemStorage {
            receipt_config,
            ..Self::default()
        })
    }

    /// The current generation (locked access; `None` while uninitialized).
    fn current_gen(&self) -> Option<Arc<MemGen>> {
        let inner = self.inner.read().expect("mem storage lock");
        inner.gens.get(inner.current).cloned()
    }
}

impl Default for MemStorage {
    fn default() -> Self {
        MemStorage {
            inner: RwLock::new(MemInner {
                gens: Vec::new(),
                current: 0,
            }),
            bodies: RwLock::new(BTreeMap::new()),
            receipt_config: None,
            receipts: RwLock::new(BTreeMap::new()),
        }
    }
}

impl Storage for MemStorage {
    fn receipt_config(&self) -> Option<ReceiptConfig> {
        self.receipt_config
    }

    fn load_receipts(&self, height: u64, hash: &Hash) -> Ret<Option<Arc<BlockReceipts>>> {
        let _inner = self.inner.read().expect("mem storage lock");
        self.receipts
            .read()
            .expect("mem receipts lock")
            .get(&height)
            .cloned()
            .map(|record| validate_receipt(record, hash))
            .transpose()
    }

    fn prune_receipts(&self, before: u64) -> Rerr {
        let _inner = self.inner.write().expect("mem storage lock");
        self.receipts
            .write()
            .expect("mem receipts lock")
            .retain(|&height, _| height >= before);
        Ok(())
    }

    fn delete_contract_logs(&self, height: u64, hash: &Hash) -> Ret<usize> {
        let _inner = self.inner.write().expect("mem storage lock");
        let mut receipts = self.receipts.write().expect("mem receipts lock");
        let Some(record) = receipts.get_mut(&height) else {
            return Ok(0);
        };
        let Some((updated, removed)) = strip_contract_logs(validate_receipt(record.clone(), hash)?)
        else {
            return Ok(0);
        };
        *record = updated;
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
        if !inner.gens.is_empty() {
            return Err(errc(
                codes::ALREADY_INITIALIZED,
                "store already carries a committed genesis",
            ));
        }
        // Genesis state on a NEW EMPTY generation (never stacked on an
        // existing parent state); duplicate rows resolve last-wins in the
        // given order.
        let mut state = BTreeMap::new();
        for (key, value) in rows {
            state.insert(key, value);
        }
        let mut meta = BTreeMap::new();
        for (key, value) in meta_puts {
            meta.insert(key, value);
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
            Some(Arc::clone(&state)),
            bind,
            id,
            0,
            checkpoint.clone(),
        );
        let gen = Arc::new(MemGen {
            state,
            meta: Arc::new(meta),
            marker: Some(marker),
            checkpoint,
            snapshot: snapshot.clone(),
        });
        inner.gens.push(gen);
        inner.current = inner.gens.len() - 1;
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
        let current = inner.gens.get(inner.current).cloned().ok_or_else(|| {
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
            &current.meta,
            base,
            &batch,
        )?;

        let records = collect_receipts(
            self.receipt_config,
            current.checkpoint.height(),
            &batch.steps,
        )?;

        // Bodies: content-addressed, idempotent, verified BEFORE anything is
        // published (a hash conflict rejects the whole batch, nothing was
        // written yet).
        {
            let mut bodies = self.bodies.write().expect("mem bodies lock");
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

        {
            let mut receipts = self.receipts.write().expect("mem receipts lock");
            receipts.extend(records);
            if let Some(config) = self.receipt_config.filter(|c| c.keep_blocks != 0) {
                let floor = prepared
                    .bind
                    .height
                    .saturating_sub(config.keep_blocks)
                    .saturating_add(1);
                receipts.retain(|&height, _| height >= floor);
            }
        }

        // Publish the new generation (single locked step: atomic in memory).
        let state = Arc::new(prepared.state);
        let meta = Arc::new(prepared.meta);
        let snapshot = MemSnapshot::new(
            None,
            None,
            Some(Arc::clone(&state)),
            prepared.bind,
            prepared.id,
            0,
            prepared.checkpoint.clone(),
        );
        let gen = Arc::new(MemGen {
            state,
            meta,
            marker: prepared.marker,
            checkpoint: prepared.checkpoint,
            snapshot: snapshot.clone(),
        });
        inner.gens.push(gen);
        inner.current = inner.gens.len() - 1;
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
        let mut bodies = self.bodies.write().expect("mem bodies lock");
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
            .bodies
            .read()
            .expect("mem bodies lock")
            .get(hash)
            .map(|(_, data)| data.clone()))
    }

    fn contains_body(&self, hash: &Hash) -> Ret<bool> {
        Ok(self
            .bodies
            .read()
            .expect("mem bodies lock")
            .contains_key(hash))
    }

    fn read_meta(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        match self.current_gen() {
            Some(gen) => Ok(gen.meta.get(key).cloned()),
            None => Ok(None),
        }
    }

    fn scan_state(&self, snapshot: &dyn StateSnapshot, f: &mut dyn FnMut(&[u8], &[u8])) -> Rerr {
        let inner = self.inner.read().expect("mem storage lock");
        if inner.gens.is_empty() {
            return Err(errc(
                codes::STORAGE_CORRUPT,
                "scan on an uninitialized store",
            ));
        }
        // The snapshot's checkpoint record names the durable base generation
        // its chain terminates at (frozen children inherit it; durable
        // snapshots carry their own).
        let gen = snapshot.checkpoint_record().generation() as usize;
        let base = inner.gens.get(gen).ok_or_else(|| {
            errc(
                codes::STORAGE_CORRUPT,
                format!("snapshot pins generation {gen} unknown to this store"),
            )
        })?;
        commit::scan_snapshot(snapshot, &base.state, f)
    }
}

/// Compile-time usage of traits the implementation must satisfy.
#[allow(dead_code)]
fn _trait_shapes(_o: &dyn StateOverlay, _r: &dyn StateRead, _s: &dyn StateSnapshot) {}
