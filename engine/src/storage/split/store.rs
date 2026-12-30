//! Storage operations over the split block, state and receipt databases.

use std::sync::Arc;

use field::Hash;
use sys::{errc, Bytes, Rerr, Ret};

use super::{corrupt, key_with, writes_frozen, SplitStorage, META, STATE, UNSEALED};
use crate::receipts::{BlockReceipts, ReceiptConfig};
use crate::state::{
    durable_ancestor, empty_placeholder_snapshot, genesis_snapshot_id, Checkpoint, StateSnapshot,
};
use crate::storage::receipts::strip_events;
use crate::storage::{
    uncertain, BodyTicket, CommitMeta, SharedStorageBatch, Storage, StorageBatch,
};
use crate::{codes, commit};

impl SplitStorage {
    // The same writer guard covers publication, pruning and the entire barrier.
    // Only seal state once both dependencies are durable.
    fn flush_locked(&self, frozen: &mut bool) -> Rerr {
        let persist = || -> Rerr {
            self.block.flush()?;
            if let Some(store) = &self.receipts {
                store.flush()?;
            }
            if self.state.get(UNSEALED)?.is_some() {
                self.state.write_sync(&[super::DBWrite {
                    key: UNSEALED,
                    value: None,
                }])?;
            }
            self.state.flush()?;
            if let Some(store) = &self.receipts {
                if let Some(floor) = self.prune_floor(self.checkpoint().height()) {
                    let mut view = self.receipt_view.write().map_err(|_| writes_frozen())?;
                    view.floor.take();
                    store.prune_before(floor)?;
                    store.flush()?;
                }
            }
            Ok(())
        };
        persist().map_err(|error| {
            *frozen = true;
            uncertain("database flush", error)
        })
    }
}

impl Storage for SplitStorage {
    fn open_history_cache(&self) -> Ret<Option<Box<dyn sys::kv::StateDB>>> {
        self.history_cache.as_ref().map(|open| open()).transpose()
    }

    fn flush_interval(&self) -> Option<std::time::Duration> {
        self.state.flush_interval()
    }

    fn flush(&self) -> Rerr {
        if self.flush_interval().is_none() {
            return Ok(());
        }
        let mut frozen = self.writer()?;
        self.flush_locked(&mut frozen)
    }

    fn receipt_config(&self) -> Option<ReceiptConfig> {
        self.receipt_config.clone()
    }

    fn receipt_revision(&self) -> Ret<([u8; 16], u64)> {
        let view = self.receipt_view.read().map_err(|_| writes_frozen())?;
        match &self.receipts {
            Some(store) => {
                // A buffered publication can hide pruned rows before disk cleanup.
                let mut floor = view.floor(store.as_ref())?;
                if self.state.flush_interval().is_some() {
                    floor = floor.max(self.prune_floor(self.checkpoint().height()).unwrap_or(0));
                }
                Ok((view.revision(store.as_ref())?, floor.saturating_sub(1)))
            }
            None => Ok(([0; 16], 0)),
        }
    }

    fn load_receipts(&self, height: u64, hash: &Hash) -> Ret<Option<Arc<BlockReceipts>>> {
        let mut view = self.receipt_view.read().map_err(|_| writes_frozen())?;
        if self.frozen.is_poisoned() {
            return Err(writes_frozen());
        }
        // A request for an in-flight height still waits for the writer's outcome.
        // Never wait for the writer while holding a read view.
        let mut current = self.current();
        let _writer;
        if current
            .as_ref()
            .is_none_or(|s| height > s.checkpoint.height())
        {
            drop(view);
            _writer = self.frozen.lock().map_err(|_| writes_frozen())?;
            view = self.receipt_view.read().map_err(|_| writes_frozen())?;
            current = self.current();
        }
        Ok(self
            .committed_receipt(current.as_deref(), &view, height, hash)?
            .map(|(_, record)| record))
    }

    fn prune_receipts(&self, before: u64) -> Rerr {
        let mut frozen = self.writer()?;
        if let Some(store) = &self.receipts {
            if self.flush_interval().is_some() {
                self.flush_locked(&mut frozen)?;
            }
            let limit = before.min(self.checkpoint().height().saturating_add(1));
            let mut view = self.receipt_view.write().map_err(|_| writes_frozen())?;
            view.floor.take();
            store.prune_before(limit).map_err(|error| {
                *frozen = true;
                uncertain("receipt pruning", error)
            })?;
        }
        Ok(())
    }

    fn delete_events(
        &self,
        height: u64,
        hash: &Hash,
        selector: crate::receipts::Selector,
    ) -> Ret<usize> {
        let mut frozen = self.writer()?;
        let mut view = self.receipt_view.write().map_err(|_| writes_frozen())?;
        let Some((store, record)) =
            self.committed_receipt(self.current().as_deref(), &view, height, hash)?
        else {
            return Ok(0);
        };
        let Some((record, removed)) = strip_events(record, selector) else {
            return Ok(0);
        };
        view.revision.take();
        store.write_receipts(&[(height, record)]).map_err(|error| {
            *frozen = true;
            uncertain("receipt event deletion", error)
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
        self.publish(&mut frozen, checkpoint, marker.marker.into(), rows, None)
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

    fn visit_stable_prefix(
        &self,
        snapshot: &dyn StateSnapshot,
        prefix: &[u8],
        visit: &mut dyn FnMut(&[u8], &[u8]) -> Rerr,
    ) -> Rerr {
        self.pinned(snapshot)?
            .db
            .try_scan_prefix(&key_with(STATE, prefix), &mut |k, v| visit(&k[1..], v))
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
