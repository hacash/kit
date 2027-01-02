#![forbid(unsafe_code)]

//! Choose storage at startup through [`StoragePlan`].
//! Persistent backends implement the ordered key-value contracts in [`sys::kv`].
//! The versioned layout keeps the block archive across state rebuilds.
//! Use `with_existing_state` for read-only inspection of an existing directory.

use std::path::{Component, Path};
use std::sync::Arc;

use engine::storage::Storage;
use sys::{errc, Ret};

mod backend;
#[cfg(all(unix, any(feature = "leveldb", feature = "redb")))]
pub mod online;
#[cfg(any(feature = "leveldb", feature = "redb"))]
mod persistent;
#[cfg(feature = "redb")]
mod redb_backend;
mod storage;

pub use backend::Backend;
pub use engine::storage::StoredState;
#[cfg(all(target_os = "linux", feature = "leveldb"))]
pub use hacash_leveldb::configure_node_process;
#[cfg(any(feature = "leveldb", feature = "redb"))]
pub use persistent::{state_dir, with_existing_state, with_state_snapshot, Database};
pub use storage::StoragePlan;

/// Open both databases below a caller-selected layout directory.
pub fn open(
    data_dir: &Path,
    layout: &str,
    backend: Backend,
    small_machine: bool,
    sync: bool,
) -> Ret<Arc<dyn Storage>> {
    backend.require_available()?;
    let mut components = Path::new(layout).components();
    let normal = matches!(components.next(), Some(Component::Normal(name)) if name == layout);
    if !normal
        || components.next().is_some()
        || layout.contains(['/', '\\', ':', '\0'])
        || layout.ends_with(['.', ' '])
    {
        return Err(errc(
            "database_layout_invalid",
            "database layout must be a single ordinary directory name",
        ));
    }
    #[cfg(any(feature = "leveldb", feature = "redb"))]
    {
        Ok(persistent::open(
            data_dir,
            layout,
            backend,
            small_machine,
            sync,
        )?)
    }
    #[cfg(not(any(feature = "leveldb", feature = "redb")))]
    {
        let _ = (data_dir, small_machine, sync);
        unreachable!("no storage backend is available")
    }
}
