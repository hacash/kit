//! Storage selection precedes opening either storage backend.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::Backend;
use engine::memstore::MemStorage;
use engine::receipts::ReceiptConfig;
use engine::storage::{BootStore, Storage};
use sys::{errc, Rerr, Ret};

pub(super) fn require_data_dir(data_dir: &Path) -> Rerr {
    if data_dir.as_os_str().is_empty() {
        return Err(errc(
            "database_data_dir_required",
            "persistent storage needs an explicit data directory",
        ));
    }
    Ok(())
}

pub(super) fn validate_persistent(data_dir: &Path, backend: Backend, require_path: bool) -> Rerr {
    if require_path {
        require_data_dir(data_dir)?;
    }
    backend.require_available()
}

#[derive(Clone, Debug)]
pub enum StoragePlan {
    Memory {
        receipts: Option<ReceiptConfig>,
    },
    Persistent {
        data_dir: PathBuf,
        backend: Backend,
        small_machine: bool,
        sync: bool,
        receipts: Option<ReceiptConfig>,
    },
}

impl StoragePlan {
    pub fn persistent(data_dir: impl Into<PathBuf>, backend: Backend) -> Self {
        Self::Persistent {
            data_dir: data_dir.into(),
            backend,
            small_machine: false,
            sync: false,
            receipts: None,
        }
    }

    pub fn validate(&self, require_path: bool) -> Rerr {
        if let Self::Persistent {
            data_dir, backend, ..
        } = self
        {
            validate_persistent(data_dir, *backend, require_path)?;
        }
        Ok(())
    }

    pub fn receipt_config(&self) -> Option<ReceiptConfig> {
        match self {
            Self::Memory { receipts } | Self::Persistent { receipts, .. } => receipts.clone(),
        }
    }

    pub fn backend(&self) -> Option<&'static str> {
        match self {
            Self::Memory { .. } => None,
            Self::Persistent { backend, .. } => Some(backend.as_str()),
        }
    }

    pub fn name(&self) -> &'static str {
        self.backend().unwrap_or("memory")
    }

    pub fn data_dir(&self) -> Option<&std::path::Path> {
        match self {
            Self::Memory { .. } => None,
            Self::Persistent { data_dir, .. } => Some(data_dir),
        }
    }

    /// Use smaller per-file redb caches for a process that also owns an indexer.
    pub fn open_for_indexer(&self) -> Ret<Box<dyn BootStore>> {
        #[cfg(feature = "redb")]
        if let Self::Persistent {
            data_dir,
            backend: Backend::Redb,
            small_machine,
            sync,
            receipts,
        } = self
        {
            let store = crate::Database::new(data_dir, Backend::Redb, *small_machine, *sync)?
                .with_index_cache()
                .with_receipts(receipts.clone());
            return Ok(Box::new(store));
        }
        self.open()
    }

    pub fn open(&self) -> Ret<Box<dyn BootStore>> {
        match self {
            Self::Memory { receipts } => Ok(Box::new(MemoryStore(MemStorage::with_receipts(
                receipts.clone(),
            )))),
            Self::Persistent {
                data_dir,
                backend,
                small_machine,
                sync,
                receipts,
            } => open_persistent(data_dir, *backend, *small_machine, *sync, receipts.clone()),
        }
    }
}

struct MemoryStore(Arc<dyn Storage>);

impl BootStore for MemoryStore {
    fn open(&self, _: u32) -> Ret<Arc<dyn Storage>> {
        Ok(self.0.clone())
    }
    fn quarantine(&self, _: u32) -> Rerr {
        Err(errc("database_memory", "cannot quarantine memory storage"))
    }
}

#[cfg(any(feature = "leveldb", feature = "redb"))]
fn open_persistent(
    data_dir: &std::path::Path,
    backend: Backend,
    small_machine: bool,
    sync: bool,
    receipts: Option<ReceiptConfig>,
) -> Ret<Box<dyn BootStore>> {
    Ok(Box::new(
        crate::Database::new(data_dir, backend, small_machine, sync)?.with_receipts(receipts),
    ))
}

#[cfg(not(any(feature = "leveldb", feature = "redb")))]
fn open_persistent(
    data_dir: &Path,
    backend: Backend,
    _: bool,
    _: bool,
    _: Option<ReceiptConfig>,
) -> Ret<Box<dyn BootStore>> {
    validate_persistent(data_dir, backend, true)?;
    unreachable!("backend availability checked")
}
