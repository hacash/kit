//! Recover interrupted receipt swaps and quarantine affected generations.

use std::fs;
use std::path::PathBuf;

use engine::storage::{KvReceiptStore, SplitStorage};
use sys::kv::StateDB;
use sys::{errc, Rerr};

use super::layout::{check_entry, path_error, sync_dir};
use super::{Database, RECEIPT_DB_VERSION};

impl Database {
    pub(super) fn receipt_path(&self, version: u32) -> PathBuf {
        self.root
            .join(format!("receipt_v{RECEIPT_DB_VERSION}_state_v{version}"))
    }

    pub(super) fn receipt_pending_path(&self, version: u32) -> PathBuf {
        self.root.join(format!(
            "receipt_v{RECEIPT_DB_VERSION}_state_v{version}_rebuild_pending"
        ))
    }

    /// A pending directory records an unfinished switch. Both startup and the
    /// offline rebuild finish the same sequence before opening receipts.
    pub(super) fn finish_receipt_rebuild(&self, version: u32, state: &dyn StateDB) -> Rerr {
        let pending = self.receipt_pending_path(version);
        if !self.exists(&pending)? {
            return Ok(());
        }
        check_entry(&pending, true)?;
        let manifest_path = pending.join("coverage");
        check_entry(&manifest_path, false)?;
        let manifest =
            fs::read(&manifest_path).map_err(|error| path_error(&manifest_path, error))?;
        let checkpoint = SplitStorage::stored_checkpoint(state)?;
        if manifest.get(..8) != Some(checkpoint.height().to_be_bytes().as_slice())
            || manifest.get(8..40) != Some(checkpoint.hash().as_ref())
        {
            return Err(errc(
                "receipt_rebuild_checkpoint",
                "pending receipt rebuild refers to a different state checkpoint",
            ));
        }
        SplitStorage::validate_receipt_coverage(&manifest[40..], checkpoint.height())?;
        let active = self.receipt_path(version);
        let staged = pending.join("receipt");
        let previous = pending.join("previous");
        // An interrupted switch may only publish a completed V3 generation.
        // Check it before moving the active store or replacing state metadata.
        let candidate = if self.exists(&staged)? {
            &staged
        } else {
            &active
        };
        if !self.exists(candidate)? {
            return Err(errc(
                "receipt_rebuild_missing",
                "pending receipt database is missing",
            ));
        }
        KvReceiptStore::verify_format(self.open_member(candidate, false)?.as_ref())?;
        if self.exists(&staged)? {
            if self.exists(&active)? {
                if self.exists(&previous)? {
                    return Err(errc(
                        "receipt_rebuild_conflict",
                        "receipt rebuild has conflicting active and backup directories",
                    ));
                }
                fs::rename(&active, &previous).map_err(|error| path_error(&active, error))?;
                if self.sync_receipt_layout() {
                    sync_dir(&pending)?;
                    sync_dir(&self.root)?;
                }
            }
            fs::rename(&staged, &active).map_err(|error| path_error(&staged, error))?;
            if self.sync_receipt_layout() {
                sync_dir(&pending)?;
                sync_dir(&self.root)?;
            }
        }
        SplitStorage::replace_receipt_coverage(state, &manifest[40..])?;
        // Keep the recovery journal until the new coverage is durable.
        state.flush()?;
        if self.exists(&previous)? {
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|error| errc("database_backup", error.to_string()))?
                .as_nanos();
            let backup = self.root.join(format!(
                "receipt_v{RECEIPT_DB_VERSION}_state_v{version}_bnk_{timestamp}"
            ));
            if self.exists(&backup)? {
                return Err(errc("database_backup", "receipt backup already exists"));
            }
            fs::rename(&previous, &backup).map_err(|error| path_error(&previous, error))?;
            if self.sync_receipt_layout() {
                sync_dir(&pending)?;
                sync_dir(&self.root)?;
            }
        }
        // Retire the journal with one rename; interrupted cleanup after this
        // point cannot cause startup to treat a partially deleted journal as pending.
        let retired = tempfile::Builder::new()
            .prefix(".receipt-rebuild-done-")
            .tempdir_in(&self.root)
            .map_err(|error| path_error(&self.root, error))?;
        fs::rename(&pending, retired.path().join("journal"))
            .map_err(|error| path_error(&pending, error))?;
        if self.sync_receipt_layout() {
            sync_dir(retired.path())?;
            sync_dir(&self.root)?;
        }
        Ok(())
    }

    pub(super) fn quarantine_receipts(&self, version: u32, timestamp: u128) -> Rerr {
        for (receipts, suffix) in [
            (self.receipt_path(version), ""),
            (self.receipt_pending_path(version), "_rebuild_pending"),
        ] {
            if self.exists(&receipts)? {
                check_entry(&receipts, true)?;
                let backup = self.root.join(format!(
                    "receipt_v{RECEIPT_DB_VERSION}_state_v{version}{suffix}_bnk_{timestamp}"
                ));
                if self.exists(&backup)? {
                    return Err(errc("database_backup", "receipt backup already exists"));
                }
                fs::rename(&receipts, &backup).map_err(|error| path_error(&receipts, error))?;
                if self.sync_receipt_layout() {
                    sync_dir(&self.root)?;
                }
            }
        }
        Ok(())
    }
}
