//! Native C++ LevelDB backend for ordered key-value storage.

#![cfg(feature = "native")]

use std::path::Path;
use std::sync::Arc;

use sys::kv::{DBRead, DBWrite, StateDB};
use sys::{Rerr, Ret};

mod native;
#[cfg(target_os = "linux")]
pub use native::configure_node_process;
#[cfg(windows)]
mod windows_path;

/// One LevelDB database. Snapshots keep the database open independently.
pub struct LevelDB {
    database: Arc<native::Database>,
}

impl LevelDB {
    /// Create or open with an explicit per-database sync policy.
    /// Asynchronous writes keep the native WAL but do not wait for it to reach disk.
    pub fn open_with_sync(path: &Path, small_machine: bool, sync: bool) -> Ret<Self> {
        Self::open_with_options(path, small_machine, true, sync)
    }

    /// Open existing data with an explicit per-database sync policy.
    pub fn open_existing_with_sync(path: &Path, small_machine: bool, sync: bool) -> Ret<Self> {
        Self::open_with_options(path, small_machine, false, sync)
    }

    fn open_with_options(path: &Path, small_machine: bool, create: bool, sync: bool) -> Ret<Self> {
        Ok(Self {
            database: Arc::new(native::Database::open(path, small_machine, create, sync)?),
        })
    }
}

impl StateDB for LevelDB {
    fn snapshot(&self) -> Ret<Arc<dyn DBRead>> {
        Ok(Arc::new(native::Snapshot::new(self.database.clone())?))
    }

    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        // A one-shot read needs the same pinned snapshot, but no shared owner.
        native::Snapshot::new(self.database.clone())?.get(key)
    }

    fn write_sync(&self, writes: &[DBWrite<'_>]) -> Rerr {
        self.database.write_sync(writes)
    }
}
