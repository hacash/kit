//! Publishes one state generation after all its new bodies have been written.
//! The block and state databases determine their crash-durability guarantees.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use field::Hash;
use sys::{errc, Bytes, Rerr, Ret};

use super::receipts::{collect_receipts, strip_contract_logs, validate_receipt, Coverage};
use crate::receipts::{BlockReceipts, ReceiptConfig};
use crate::state::{
    durable_ancestor, empty_placeholder_snapshot, genesis_snapshot_id, Checkpoint, FrozenDelta,
    MemOverlay, ParentBind, SnapshotId, StateOverlay, StateRead, StateSnapshot,
};
use crate::{codes, commit};

use super::{
    uncertain, BlockDB, BodyTicket, CommitMeta, DBRead, DBWrite, ReceiptStore, SharedStorageBatch,
    StateDB, Storage, StorageBatch,
};

const MANIFEST: &[u8] = b"\0split";
const COVERAGE: &[u8] = b"\0receipts.v2";
const FORMAT: &[u8; 4] = b"HCS1";
const META: u8 = 1;
const STATE: u8 = 2;

type Rows = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// Combines independent block and state databases into one Engine storage.
/// Owns both database writers exclusively. Readers keep their old state
/// snapshot alive across writes. Reopen both databases after any ambiguous
/// write or failure taking the snapshot of a just-written generation.
pub struct SplitStorage {
    block: Box<dyn BlockDB>,
    state: Box<dyn StateDB>,
    receipt_config: Option<ReceiptConfig>,
    receipts: Option<Box<dyn ReceiptStore>>,
    owner: Arc<()>,
    // Separate the writer lock from publication: readers can pin the last
    // published snapshot during database IO.
    frozen: Mutex<bool>,
    published: RwLock<Option<Arc<SplitSnapshot>>>,
}

#[derive(Clone)]
struct SplitSnapshot {
    db: Arc<dyn DBRead>,
    owner: Arc<()>,
    checkpoint: Checkpoint,
    marker: Arc<[u8]>,
}

/// Logical state rows and checkpoint from the same pinned database generation.
pub struct StoredState<'a> {
    db: &'a dyn DBRead,
    checkpoint: Checkpoint,
}

impl<'a> StoredState<'a> {
    pub fn read(db: &'a dyn DBRead) -> Ret<Self> {
        let raw = db
            .get(MANIFEST)?
            .ok_or_else(|| state_corrupt("missing state checkpoint"))?;
        Ok(Self {
            db,
            checkpoint: decode_manifest(&raw)?.0,
        })
    }

    pub fn verify_identity(
        &self,
        chain_id: u32,
        genesis: Hash,
    ) -> Rerr {
        crate::genesis::verify_identity(
            |key| self.db.get(&key_with(META, key)),
            chain_id,
            genesis,
        )
    }

    pub fn checkpoint(&self) -> &Checkpoint {
        &self.checkpoint
    }

    pub fn scan(&self, mut visit: impl FnMut(&[u8], &[u8]) -> Rerr) -> Rerr {
        self.db
            .try_scan_prefix(&[STATE], &mut |key, value| visit(&key[1..], value))
    }

    /// Export only identity, checkpoint, requested lookup keys and logical state.
    /// Never expose private storage metadata or the writable backend.
    pub fn export(
        snapshot: &dyn StateSnapshot,
        lookups: &[&[u8]],
        mut header: impl FnMut(&[u8], Option<&[u8]>) -> Rerr,
        mut rows: impl FnMut(&[u8], &[u8]) -> Rerr,
    ) -> Rerr {
        use crate::genesis::{META_ENGINE_IDENTITY, META_GENESIS_FLAG};
        let pinned = snapshot
            .as_any()
            .and_then(|s| s.downcast_ref::<SplitSnapshot>())
            .ok_or_else(|| errc("snapshot_backend", "expected a durable split snapshot"))?;
        let db = &pinned.db;
        header(MANIFEST, db.get(MANIFEST)?.as_deref())?;
        for meta in [META_ENGINE_IDENTITY, META_GENESIS_FLAG] {
            let key = key_with(META, meta);
            header(&key, db.get(&key)?.as_deref())?;
        }
        for lookup in lookups {
            let key = key_with(STATE, lookup);
            header(&key, db.get(&key)?.as_deref())?;
        }
        db.try_scan_prefix(&[STATE], &mut rows)
    }
}

impl base::state::StateRead for StoredState<'_> {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.db.get(&key_with(STATE, key))
    }
}

impl SplitStorage {
    /// Read only the formal checkpoint, independently of optional receipt storage.
    pub fn stored_checkpoint(db: &dyn StateDB) -> Ret<Checkpoint> {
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
                    let record = store
                        .load_receipt(h)?
                        .ok_or_else(|| corrupt("missing committed receipt"))?;
                    validate_receipt(record, &hash)?;
                }
            }
            if let Some(config) = receipt_config.filter(|c| c.keep_blocks != 0) {
                store.prune_before(height.saturating_sub(config.keep_blocks).saturating_add(1))?;
            }
        } else if !coverage.ranges().is_empty() {
            return Err(corrupt("committed receipt database is missing"));
        }
        Ok(Arc::new(Self {
            block,
            state,
            receipt_config,
            receipts,
            owner,
            frozen: Mutex::new(false),
            published: RwLock::new(published),
        }))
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

    /// Read the committed receipt and its store while the split writer lock is held.
    fn committed_receipt(
        &self,
        height: u64,
        hash: &Hash,
    ) -> Ret<Option<(&dyn ReceiptStore, Arc<BlockReceipts>)>> {
        let Some(current) = self.current() else {
            return Ok(None);
        };
        if height == 0 || height > current.checkpoint.height() {
            return Ok(None);
        }
        let coverage = Coverage::decode(current.db.get(COVERAGE)?)?;
        if !coverage.contains(height) {
            return Ok(None);
        }
        let store = self
            .receipts
            .as_deref()
            .ok_or_else(|| corrupt("committed receipt database is missing"))?;
        if height < store.pruned_before()? {
            return Ok(None);
        }
        let record = store
            .load_receipt(height)?
            .ok_or_else(|| corrupt("missing committed receipt"))?;
        Ok(Some((store, validate_receipt(record, hash)?)))
    }

    fn publish(
        &self,
        frozen: &mut bool,
        checkpoint: Checkpoint,
        marker: Arc<[u8]>,
        rows: Rows,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        let manifest = encode_manifest(&checkpoint, &marker);
        let writes: Vec<_> = rows
            .iter()
            .map(|(key, value)| DBWrite {
                key,
                value: value.as_deref(),
            })
            .chain(std::iter::once(DBWrite {
                key: MANIFEST,
                value: Some(&manifest),
            }))
            .collect();
        let publish = || {
            self.state.write_sync(&writes)?;
            let db = self.state.snapshot()?;
            if db.get(MANIFEST)?.as_deref() != Some(manifest.as_slice()) {
                return Err(corrupt(
                    "state database snapshot does not contain the published manifest",
                ));
            }
            Ok(db)
        };
        let db = publish().map_err(|error| {
            *frozen = true;
            uncertain("state database publish", error)
        })?;
        let next = Arc::new(SplitSnapshot {
            db,
            owner: Arc::clone(&self.owner),
            checkpoint,
            marker,
        });
        *self.published.write().expect("split publication lock") = Some(Arc::clone(&next));
        Ok(next)
    }

    fn write_bodies(
        &self,
        frozen: &mut bool,
        bodies: &[(u64, Hash, &[u8])],
        canonical: Option<(ParentBind, &[(u64, Hash)], bool)>,
    ) -> Rerr {
        if bodies.is_empty() && canonical.is_none() {
            return Ok(());
        }
        if bodies
            .iter()
            .any(|(height, _, data)| *height == 0 || data.is_empty())
        {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "block body has zero height or empty bytes",
            ));
        }
        let result = match canonical {
            Some((base, path, truncate)) => self
                .block
                .write_canonical_sync(bodies, base, path, truncate),
            None => self.block.write_sync(bodies),
        };
        result.map_err(|error| {
            // These classifications guarantee validation rejected the write.
            if error.is(codes::COMMIT_REJECTED) || error.is(codes::STORAGE_CORRUPT) {
                return error;
            }
            *frozen = true;
            if error.is(codes::COMMIT_UNCERTAIN) {
                error
            } else {
                uncertain("block database write", error)
            }
        })
    }

    fn pinned<'a>(&self, durable: &'a dyn StateSnapshot) -> Ret<&'a SplitSnapshot> {
        durable
            .as_any()
            .and_then(|handle| handle.downcast_ref::<SplitSnapshot>())
            .filter(|snapshot| Arc::ptr_eq(&snapshot.owner, &self.owner))
            .ok_or_else(|| corrupt("snapshot does not belong to this split storage"))
    }
}

impl Storage for SplitStorage {
    fn receipt_config(&self) -> Option<ReceiptConfig> {
        self.receipt_config
    }

    fn load_receipts(&self, height: u64, hash: &Hash) -> Ret<Option<Arc<BlockReceipts>>> {
        let _writer = self.frozen.lock().map_err(|_| writes_frozen())?;
        Ok(self
            .committed_receipt(height, hash)?
            .map(|(_, record)| record))
    }

    fn prune_receipts(&self, before: u64) -> Rerr {
        let mut frozen = self.writer()?;
        if let Some(store) = &self.receipts {
            let limit = before.min(self.checkpoint().height().saturating_add(1));
            store.prune_before(limit).map_err(|error| {
                *frozen = true;
                uncertain("receipt pruning", error)
            })?;
        }
        Ok(())
    }

    fn delete_contract_logs(&self, height: u64, hash: &Hash) -> Ret<usize> {
        let mut frozen = self.writer()?;
        let Some((store, record)) = self.committed_receipt(height, hash)? else {
            return Ok(0);
        };
        let Some((record, removed)) = strip_contract_logs(record) else {
            return Ok(0);
        };
        store.write_receipts(&[(height, record)]).map_err(|error| {
            *frozen = true;
            uncertain("contract log deletion", error)
        })?;
        Ok(removed)
    }

    fn durable_snapshot(&self) -> Arc<dyn StateSnapshot> {
        match self.current() {
            Some(snapshot) => snapshot,
            None => Arc::new(empty_placeholder_snapshot()),
        }
    }

    fn checkpoint(&self) -> Checkpoint {
        self.durable_snapshot().checkpoint_record()
    }

    fn initialize(
        &self,
        rows: Vec<(Vec<u8>, Vec<u8>)>,
        marker: CommitMeta,
        meta_puts: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        let mut frozen = self.writer()?;
        if self.current().is_some() {
            return Err(errc(
                codes::ALREADY_INITIALIZED,
                "store already carries a committed genesis",
            ));
        }
        if marker.height != 0 {
            return Err(errc(
                codes::GENESIS_INVALID,
                "genesis marker height must be 0",
            ));
        }
        let checkpoint = Checkpoint::new(0, genesis_snapshot_id(&marker.hash), 0, marker.hash);
        let rows = rows
            .into_iter()
            .map(|(key, value)| (key_with(STATE, &key), Some(value)))
            .chain(
                meta_puts
                    .into_iter()
                    .map(|(key, value)| (key_with(META, &key), Some(value))),
            )
            .collect();
        self.publish(&mut frozen, checkpoint, marker.marker.into(), rows)
    }

    fn initialized(&self) -> Ret<bool> {
        Ok(self.current().is_some())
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
        self.commit_inner(base, batch, &[], None, false)
    }

    fn commit_canonical_shared(
        &self,
        base: &dyn StateSnapshot,
        batch: SharedStorageBatch,
        canonical: &[(u64, Hash)],
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_inner(base, batch, &[], Some(canonical), false)
    }

    fn canonical_tip(&self) -> Ret<Option<u64>> {
        self.block.canonical_tip()
    }

    fn canonical_hash(&self, height: u64) -> Ret<Option<Hash>> {
        self.block.canonical_hash(height)
    }

    fn load_for_replay(&self, height: u64, hash: &Hash) -> Ret<(Bytes, Option<BodyTicket>)> {
        let (_, body) = self
            .block
            .load_canonical(height, hash)?
            .filter(|(stored, body)| *stored == height && !body.is_empty())
            .ok_or_else(|| corrupt("missing or malformed replay body"))?;
        Ok((
            body,
            Some(BodyTicket {
                owner: self.owner.clone(),
                height,
                hash: *hash,
            }),
        ))
    }

    fn commit_replay(
        &self,
        base: &dyn StateSnapshot,
        batch: SharedStorageBatch,
        tickets: &[BodyTicket],
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_inner(base, batch, tickets, None, true)
    }

    fn put_body(&self, height: u64, hash: &Hash, data: Vec<u8>) -> Rerr {
        self.put_body_shared(height, hash, Bytes::from_vec(data))
    }

    fn put_body_shared(&self, height: u64, hash: &Hash, data: Bytes) -> Rerr {
        let mut frozen = self.writer()?;
        if self.current().is_none() {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "initialize state before storing block bodies",
            ));
        }
        self.write_bodies(&mut frozen, &[(height, *hash, &data)], None)
    }

    fn read_body(&self, hash: &Hash) -> Ret<Option<Vec<u8>>> {
        Ok(self.block.get(hash)?.map(|(_, data)| data))
    }

    fn read_body_shared(&self, hash: &Hash) -> Ret<Option<Bytes>> {
        Ok(self.block.get_shared(hash)?.map(|(_, data)| data))
    }

    fn read_meta(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        match self.current() {
            Some(snapshot) => snapshot.db.get(&key_with(META, key)),
            None => Ok(None),
        }
    }

    fn read_meta_at(&self, snapshot: &dyn StateSnapshot, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        let ancestor = durable_ancestor(snapshot);
        let durable = ancestor.as_deref().unwrap_or(snapshot);
        self.pinned(durable)?.db.get(&key_with(META, key))
    }

    fn scan_state(
        &self,
        snapshot: &dyn StateSnapshot,
        visit: &mut dyn FnMut(&[u8], &[u8]),
    ) -> Rerr {
        let ancestor = durable_ancestor(snapshot);
        let durable = self.pinned(ancestor.as_deref().unwrap_or(snapshot))?;
        commit::scan_snapshot_visit(
            snapshot,
            |f| {
                durable
                    .db
                    .scan_prefix(&[STATE], &mut |key, value| f(&key[1..], value))
            },
            visit,
        )
    }
}

impl SplitStorage {
    fn commit_inner(
        &self,
        base: &dyn StateSnapshot,
        batch: SharedStorageBatch,
        tickets: &[BodyTicket],
        canonical: Option<&[(u64, Hash)]>,
        replay: bool,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        let mut frozen = self.writer()?;
        let current = self.current().ok_or_else(|| {
            errc(
                codes::COMMIT_BASE_STALE,
                "commit into an uninitialized store",
            )
        })?;
        if self.pinned(base).is_err() {
            return Err(errc(
                codes::COMMIT_BASE_STALE,
                "commit base belongs to a different store",
            ));
        }
        let checkpoint = commit::next_checkpoint(&current.checkpoint, base, &batch)?;
        let bodies: Vec<_> = batch
            .bodies
            .iter()
            .map(|(height, hash, data)| (*height, *hash, data.as_ref()))
            .collect();
        let supplied: BTreeMap<_, _> = bodies
            .iter()
            .map(|(height, hash, _)| (*hash, *height))
            .collect();
        let mut loaded = tickets.iter().peekable();
        let mut stored = 0;
        for (index, step) in batch.steps.iter().enumerate() {
            let height = current.checkpoint.height() + index as u64 + 1;
            let hash = step.block_hash();
            let height_matches = match supplied.get(&hash) {
                Some(stored) => *stored == height,
                None if loaded
                    .next_if(|t| {
                        Arc::ptr_eq(&t.owner, &self.owner) && t.height == height && t.hash == hash
                    })
                    .is_some() =>
                {
                    stored += 1;
                    true
                }
                None => self
                    .block
                    .get_shared(&hash)?
                    .is_some_and(|(stored, bytes)| stored == height && !bytes.is_empty()),
            };
            if !height_matches {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    format!("missing block body at height {height}"),
                ));
            }
        }
        if loaded.next().is_some() {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "unexpected stored body ticket",
            ));
        }
        let base_bind = base.bind();
        let stable_path: Vec<_> = batch
            .steps
            .iter()
            .enumerate()
            .map(|(index, step)| (base_bind.height + index as u64 + 1, step.block_hash()))
            .collect();
        let selection = match canonical {
            Some(path) => {
                if !path.starts_with(&stable_path) {
                    return Err(errc(
                        codes::COMMIT_REJECTED,
                        "canonical path does not include stable steps",
                    ));
                }
                Some((base_bind, path, true))
            }
            None if !stable_path.is_empty() && (!replay || stored != stable_path.len()) => {
                Some((base_bind, stable_path.as_slice(), !replay))
            }
            None => None,
        };
        let records = collect_receipts(self.receipt_config, base_bind.height, &batch.steps)
            .map_err(|error| {
                *frozen = true;
                error
            })?;
        let mut coverage = Coverage::decode(current.db.get(COVERAGE)?)?;
        self.write_bodies(&mut frozen, &bodies, selection)?;
        if !records.is_empty() {
            let store = self.receipts.as_ref().expect("configured receipt store");
            store.write_receipts(&records).map_err(|error| {
                *frozen = true;
                let mut failed = errc(
                    codes::COMMIT_FAILED,
                    format!("receipt database write: {error}; reopen storage"),
                );
                if error.is_fatal() {
                    failed.code = error.code;
                    failed.origin = error.origin;
                }
                failed
            })?;
            for (height, _) in &records {
                coverage.append(*height);
            }
        }
        // Only net changed keys reach the database.
        let mut changes = BTreeMap::new();
        for step in &batch.steps {
            changes.extend(step.delta().changes());
        }
        let mut rows: Rows = changes
            .into_iter()
            .map(|(key, value)| (key_with(STATE, key), value.clone()))
            .chain(
                batch
                    .meta_puts
                    .into_iter()
                    .map(|(key, value)| (key_with(META, &key), Some(value))),
            )
            .chain(
                batch
                    .meta_dels
                    .into_iter()
                    .map(|key| (key_with(META, &key), None)),
            )
            .collect();
        let marker = batch
            .state_marker
            .map(|marker| Arc::from(marker.marker))
            .unwrap_or_else(|| Arc::clone(&current.marker));
        if !records.is_empty() {
            rows.push((COVERAGE.to_vec(), Some(coverage.encode())));
        }
        let height = checkpoint.height();
        let snapshot = self.publish(&mut frozen, checkpoint, marker, rows)?;
        if let (Some(store), Some(config)) = (
            &self.receipts,
            self.receipt_config.filter(|c| c.keep_blocks != 0),
        ) {
            store
                .prune_before(height.saturating_sub(config.keep_blocks).saturating_add(1))
                .map_err(|error| {
                    *frozen = true;
                    uncertain("receipt pruning after state publication", error)
                })?;
        }
        Ok(snapshot)
    }
}

impl StateRead for SplitSnapshot {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.db.get(&key_with(STATE, key))
    }
}

impl StateSnapshot for SplitSnapshot {
    fn fork(&self) -> Box<dyn StateOverlay> {
        Box::new(MemOverlay::new(Arc::new(self.clone())))
    }

    fn parent(&self) -> Option<Arc<dyn StateSnapshot>> {
        None
    }

    fn delta(&self) -> Option<&Arc<FrozenDelta>> {
        None
    }

    fn depth(&self) -> u64 {
        0
    }

    fn bind(&self) -> ParentBind {
        ParentBind {
            height: self.checkpoint.height(),
            block_hash: self.checkpoint.hash(),
        }
    }

    fn id(&self) -> SnapshotId {
        self.checkpoint.snapshot()
    }

    fn checkpoint_record(&self) -> Checkpoint {
        self.checkpoint.clone()
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
}

fn key_with(namespace: u8, key: &[u8]) -> Vec<u8> {
    let mut physical = Vec::with_capacity(1 + key.len());
    physical.push(namespace);
    physical.extend_from_slice(key);
    physical
}

fn encode_manifest(checkpoint: &Checkpoint, marker: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(84 + marker.len());
    bytes.extend_from_slice(FORMAT);
    bytes.extend_from_slice(&checkpoint.generation().to_be_bytes());
    bytes.extend_from_slice(&checkpoint.height().to_be_bytes());
    bytes.extend_from_slice(checkpoint.snapshot().as_bytes());
    bytes.extend_from_slice(checkpoint.hash().as_ref());
    bytes.extend_from_slice(marker);
    bytes
}

fn decode_manifest(bytes: &[u8]) -> Ret<(Checkpoint, &[u8])> {
    let Some((format, rest)) = bytes.split_first_chunk::<4>() else {
        return Err(state_corrupt("truncated split-state manifest"));
    };
    if format != FORMAT {
        return Err(state_corrupt("unrecognized split-state manifest format"));
    }
    let (generation, rest) = take(rest)?;
    let (height, rest) = take(rest)?;
    let (id, rest) = take(rest)?;
    let (hash, marker) = take(rest)?;
    let generation = u64::from_be_bytes(generation);
    let height = u64::from_be_bytes(height);
    let id = SnapshotId::new(id);
    let hash = Hash::from(hash);
    if (generation == 0 && height != 0) || (height == 0 && id != genesis_snapshot_id(&hash)) {
        return Err(state_corrupt("inconsistent split-state checkpoint"));
    }
    Ok((Checkpoint::new(generation, id, height, hash), marker))
}

fn take<const N: usize>(bytes: &[u8]) -> Ret<([u8; N], &[u8])> {
    bytes
        .split_first_chunk()
        .map(|(field, rest)| (*field, rest))
        .ok_or_else(|| state_corrupt("truncated split-state manifest"))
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
