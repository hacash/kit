//! Open the active stores, rebuild receipts and quarantine stale state under the same lock.

use std::fs::{self, File};
use std::io::Write;
use std::sync::Arc;

use engine::storage::{
    BlockDB, BootStore, KvBlockDB, KvReceiptStore, ReceiptStore, SplitStorage, Storage,
};
use sys::kv::{codes, DBRead, DBWrite, StateDB};
use sys::{errc, Rerr, Ret};

use super::layout::{check_entry, path_error, sync_dir, sync_file};
use super::{state_dir, Database, BLOCK_DB};

impl BootStore for Database {
    fn discard_side_hints(&self) -> Rerr {
        let path = self.root.join("side_hash_list");
        if self.exists(&path)? {
            check_entry(&path, false)?;
            fs::remove_file(&path).map_err(|e| path_error(&path, e))?;
            sync_dir(&self.root)?;
        }
        Ok(())
    }

    fn side_hashes(&self) -> Ret<Vec<field::Hash>> {
        self.read_side_hashes()
    }

    fn open(&self, version: u32) -> Ret<Arc<dyn Storage>> {
        let _operation = self
            .operation
            .lock()
            .map_err(|_| errc("database_locked", "database operation interrupted"))?;
        self.check_unused()?;
        let block_path = self.root.join(BLOCK_DB);
        self.check_block_present(&block_path)?;
        let block = KvBlockDB::new(self.open_member(&block_path, false)?);
        if let Some(height) = block.canonical_tip()?.filter(|height| *height != 0) {
            let hash = block.canonical_hash(height)?.ok_or_else(|| {
                errc(
                    codes::STORAGE_CORRUPT,
                    "missing canonical block cursor hash",
                )
            })?;
            if !block
                .get(&hash)?
                .is_some_and(|(stored, _)| stored == height)
            {
                return Err(errc(
                    codes::STORAGE_CORRUPT,
                    "missing or invalid canonical cursor block",
                ));
            }
        }
        let state_path = state_dir(&self.root, version);
        if !self.exists(&state_path)?
            && (self.exists(&self.receipt_path(version))?
                || self.exists(&self.receipt_pending_path(version))?)
        {
            // Do not move an incompatible receipt database behind the
            // operator's back when the state directory is absent.
            let active = self.receipt_path(version);
            if self.exists(&active)? {
                KvReceiptStore::verify_format(self.open_member(&active, false)?.as_ref())?;
            }
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|error| errc("database_backup", error.to_string()))?
                .as_nanos();
            self.quarantine_receipts(version, timestamp)?;
        }
        let state = self.open_member(&state_path, true)?;
        self.finish_receipt_rebuild(version, state.as_ref())?;
        let receipt_path = self.receipt_path(version);
        let receipts: Option<Box<dyn ReceiptStore>> =
            if self.receipt_config.is_some() || self.exists(&receipt_path)? {
                let db = self.open_member(&receipt_path, false).map_err(|error| {
                    errc(
                        "receipt_open_failed",
                        format!("{}: {error}", receipt_path.display()),
                    )
                })?;
                Some(Box::new(KvReceiptStore::open(db)?))
            } else {
                None
            };
        let mut storage = SplitStorage::open_with_receipts(
            Box::new(block),
            state,
            self.receipt_config.clone(),
            receipts,
        )?;
        // Keep the same layout lock. Do not create/open the optional member
        // during replay or boot. It has its own bounded cache and commits.
        let cache = Database {
            root: self.root.clone(),
            receipt_config: None,
            backend: self.backend,
            small_machine: true,
            #[cfg(feature = "redb")]
            cache: self.cache,
            sync: false,
            lock: self.lock.clone(),
            operation: Default::default(),
        };
        Arc::get_mut(&mut storage)
            .expect("unpublished split storage")
            .set_history_cache(move || {
                let _guard = cache
                    .operation
                    .lock()
                    .map_err(|_| errc("history_index_failed", "cache open interrupted"))?;
                cache.open_member(
                    &cache.root.join(format!("history_v1_state_v{version}")),
                    false,
                )
            });
        Ok(storage)
    }

    fn rebuild_receipts(
        &self,
        version: u32,
        replay: &mut dyn FnMut(Arc<dyn Storage>, u64) -> Rerr,
    ) -> Rerr {
        let _operation = self
            .operation
            .lock()
            .map_err(|_| errc("database_locked", "database operation interrupted"))?;
        self.check_unused()?;
        let config = self
            .receipt_config
            .clone()
            .ok_or_else(|| errc("receipt_rebuild_disabled", "receipt collection is disabled"))?;
        let state_path = state_dir(&self.root, version);
        if !self.exists(&state_path)? {
            return Err(errc(
                "receipt_rebuild_missing",
                "state database does not exist",
            ));
        }
        let state = self.open_member(&state_path, true)?;
        self.finish_receipt_rebuild(version, state.as_ref())?;
        let target = SplitStorage::stored_checkpoint(state.as_ref())?;
        let block_path = self.root.join(BLOCK_DB);
        if !self.exists(&block_path)? {
            return Err(errc(
                "receipt_rebuild_missing",
                "block database does not exist",
            ));
        }
        let block = KvBlockDB::new(Box::new(ReadOnlyDB(self.open_member(&block_path, false)?)));
        if target.height() != 0 && block.canonical_hash(target.height())? != Some(target.hash()) {
            return Err(errc(
                "receipt_rebuild_checkpoint",
                "state checkpoint is not in the stored canonical history",
            ));
        }
        let stage = tempfile::Builder::new()
            .prefix(".receipt-rebuild-")
            .tempdir_in(&self.root)
            .map_err(|error| path_error(&self.root, error))?;
        let temp_state = stage.path().join("state");
        let temp_receipts = stage.path().join("receipt");
        let replay_store = SplitStorage::open_with_receipts(
            Box::new(block),
            self.open_member(&temp_state, true)?,
            Some(config),
            Some(Box::new(KvReceiptStore::open(
                self.open_member(&temp_receipts, false)?,
            )?)),
        )?;
        replay(replay_store.clone(), target.height())?;
        let actual = replay_store.checkpoint();
        if actual.height() != target.height() || actual.hash() != target.hash() {
            return Err(errc(
                "receipt_rebuild_checkpoint",
                "receipt replay did not reach the requested stable checkpoint",
            ));
        }
        let coverage = replay_store.receipt_coverage()?;
        if Arc::strong_count(&replay_store) != 1 {
            return Err(errc(
                "receipt_rebuild_locked",
                "receipt replay retained temporary storage",
            ));
        }
        replay_store.flush()?;
        drop(replay_store);
        fs::remove_dir_all(&temp_state).map_err(|error| path_error(&temp_state, error))?;
        if self.sync_receipt_layout() {
            for entry in
                fs::read_dir(&temp_receipts).map_err(|error| path_error(&temp_receipts, error))?
            {
                let path = entry
                    .map_err(|error| path_error(&temp_receipts, error))?
                    .path();
                sync_file(&path)?;
            }
            sync_dir(&temp_receipts)?;
        }
        let manifest_path = stage.path().join("coverage");
        let mut manifest =
            File::create(&manifest_path).map_err(|error| path_error(&manifest_path, error))?;
        manifest
            .write_all(&target.height().to_be_bytes())
            .and_then(|()| manifest.write_all(target.hash().as_ref()))
            .and_then(|()| manifest.write_all(&coverage))
            .map_err(|error| path_error(&manifest_path, error))?;
        if self.sync_receipt_layout() {
            manifest
                .sync_all()
                .map_err(|error| path_error(&manifest_path, error))?;
        }
        drop(manifest);
        if self.sync_receipt_layout() {
            sync_dir(stage.path())?;
        }
        let pending = self.receipt_pending_path(version);
        fs::rename(stage.path(), &pending).map_err(|error| path_error(&pending, error))?;
        if self.sync_receipt_layout() {
            sync_dir(&self.root)?;
        }
        self.finish_receipt_rebuild(version, state.as_ref())
    }

    fn quarantine(&self, version: u32) -> Rerr {
        let _operation = self
            .operation
            .lock()
            .map_err(|_| errc("database_locked", "database operation interrupted"))?;
        self.check_unused()?;
        let state = state_dir(&self.root, version);
        check_entry(&state, true)?;
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| errc("database_backup", e.to_string()))?
            .as_nanos();
        let backup = self.root.join(format!("state_v{version}_bnk_{timestamp}"));
        if self.exists(&backup)? {
            return Err(errc(
                "database_backup",
                format!("backup already exists: {}", backup.display()),
            ));
        }
        fs::rename(&state, &backup).map_err(|e| path_error(&state, e))?;
        sync_dir(&self.root)?;
        // If interrupted between the renames, the next open finds a missing
        // state directory and archives any remaining receipt data.
        self.quarantine_receipts(version, timestamp)
    }
}

/// The isolated replay can reuse the canonical block index but cannot mutate it.
struct ReadOnlyDB(Box<dyn StateDB>);
impl StateDB for ReadOnlyDB {
    fn snapshot(&self) -> Ret<Arc<dyn DBRead>> {
        self.0.snapshot()
    }
    fn write_sync(&self, _writes: &[DBWrite<'_>]) -> Rerr {
        Err(errc(
            codes::COMMIT_REJECTED,
            "receipt rebuild cannot write the block database",
        ))
    }
}
