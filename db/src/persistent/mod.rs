//! Manage a versioned data directory. Keep block history across state rebuilds.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{self, Path, PathBuf};
use std::sync::Arc;

use engine::receipts::ReceiptConfig;
use sys::kv::{codes, StateDB};
use sys::{errc, Error, Rerr, Ret};

use crate::storage::validate_persistent;
use crate::Backend;

mod boot;
mod inspect;
mod layout;
mod locked;
mod pins;
#[cfg(unix)]
pub(crate) use pins::LONG_HOLD;
mod receipts;

pub use inspect::{with_existing_state, with_state_snapshot};
pub(super) use layout::open;
use layout::{check_entry, create_data_dir, open_db, open_lock, path_error, sync_dir, sync_file};
use locked::LockedDB;

/// Canonical state directory shared by the node and local inspection tools.
pub fn state_dir(root: &Path, version: u32) -> PathBuf {
    root.join(format!("state_v{version}"))
}

// Directory layout only. KvReceiptStore checks the format inside the store.
const RECEIPT_DB_VERSION: u32 = 1;
const STORE_DIR: &str = "store";
const BACKEND_FILE: &str = "backend";
const BLOCK_DB: &str = "block";
const STATE_DB: &str = "state";

/// Owns the lock for the versioned mainnet database directory. The block
/// database survives state version changes and rebuilding.
pub struct Database {
    root: PathBuf,
    receipt_config: Option<ReceiptConfig>,
    backend: Backend,
    small_machine: bool,
    #[cfg(feature = "redb")]
    cache: Option<CacheBudget>,
    sync: bool,
    lock: Arc<File>,
    operation: std::sync::Mutex<()>,
}

// Independent caches for state, block bodies, receipts and history. A None
// budget preserves the original standalone node's backend defaults.
#[cfg(feature = "redb")]
#[derive(Clone, Copy)]
struct CacheBudget {
    state: usize,
    archive: usize,
}

#[cfg(feature = "redb")]
impl CacheBudget {
    const SMALL: Self = Self {
        state: 8 << 20,
        archive: 2 << 20,
    };
    const INDEXER: Self = Self {
        state: 32 << 20,
        archive: 8 << 20,
    };
}

impl Database {
    #[cfg(feature = "redb")]
    pub(crate) fn with_index_cache(mut self) -> Self {
        self.cache.get_or_insert(CacheBudget::INDEXER);
        self
    }

    fn open_member_db(&self, path: &Path, state: bool, create: bool) -> Ret<Box<dyn StateDB>> {
        #[cfg(feature = "redb")]
        if let (Backend::Redb, Some(cache)) = (self.backend, self.cache) {
            let bytes = if state { cache.state } else { cache.archive };
            return Ok(Box::new(crate::redb_backend::RedbDB::open_cached(
                path, bytes, create, self.sync,
            )?));
        }
        let small_cache = self.small_machine || (self.backend == Backend::Redb && !state);
        open_db(path, self.backend, small_cache, create, self.sync)
    }

    pub fn new(data_dir: &Path, backend: Backend, small_machine: bool, sync: bool) -> Ret<Self> {
        validate_persistent(data_dir, backend, true)?;
        let root = path::absolute(data_dir).map_err(|e| path_error(data_dir, e))?;
        create_data_dir(&root)?;
        check_entry(&root, true)?;
        let lock = open_lock(&root.join("lock"))?;
        sync_dir(&root)?;
        Ok(Self {
            root,
            receipt_config: None,
            backend,
            small_machine,
            #[cfg(feature = "redb")]
            cache: small_machine.then_some(CacheBudget::SMALL),
            sync,
            lock,
            operation: std::sync::Mutex::new(()),
        })
    }

    pub fn with_receipts(mut self, receipts: Option<ReceiptConfig>) -> Self {
        self.receipt_config = receipts;
        self
    }

    // A receipt generation switch must survive independently of the next
    // periodic redb commit. Preserve LevelDB's configured sync policy.
    fn sync_receipt_layout(&self) -> bool {
        self.sync || self.backend == Backend::Redb
    }

    /// Legacy, best-effort side recovery hints. Absence is normal.
    fn read_side_hashes(&self) -> Ret<Vec<field::Hash>> {
        let path = self.root.join("side_hash_list");
        if !self.exists(&path)? {
            return Ok(Vec::new());
        }
        check_entry(&path, false)?;
        let bytes = fs::read(&path).map_err(|e| path_error(&path, e))?;
        if bytes.len() % 32 != 0 {
            return Ok(Vec::new());
        }
        Ok(bytes
            .chunks_exact(32)
            .map(|chunk| field::Hash::from(<[u8; 32]>::try_from(chunk).unwrap()))
            .collect())
    }

    fn exists(&self, path: &Path) -> Ret<bool> {
        match fs::symlink_metadata(path) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(path_error(path, error)),
        }
    }

    fn check_unused(&self) -> Rerr {
        if Arc::strong_count(&self.lock) != 1 {
            return Err(errc(
                "database_locked",
                "database still has open storage or snapshots",
            ));
        }
        Ok(())
    }

    fn check_block_present(&self, block: &Path) -> Rerr {
        if self.exists(block)? {
            return Ok(());
        }
        for entry in fs::read_dir(&self.root).map_err(|e| path_error(&self.root, e))? {
            let entry = entry.map_err(|e| path_error(&self.root, e))?;
            if entry.file_name().to_string_lossy().starts_with("state_v") {
                return Err(errc(
                    "database_block_missing",
                    "block database missing while state data exists",
                ));
            }
        }
        Ok(())
    }

    /// Inspect the archive without opening or creating a database. The locked
    /// open still validates each member against the selected backend.
    pub fn existing_backend(root: &Path) -> Ret<Option<Backend>> {
        let block = root.join(BLOCK_DB);
        if root.as_os_str().is_empty() || !block.try_exists().map_err(|e| path_error(&block, e))? {
            return Ok(None);
        }
        Self::member_backend(&block).map(Some)
    }

    fn member_backend(directory: &Path) -> Ret<Backend> {
        check_entry(directory, true)?;
        let marker = directory.join(".hacash-backend");
        match fs::symlink_metadata(&marker) {
            Ok(_) => {
                check_entry(&marker, false)?;
                let text = fs::read_to_string(&marker).map_err(|e| path_error(&marker, e))?;
                match text.as_str() {
                    "leveldb\n" => return Ok(Backend::LevelDb),
                    "redb\n" => return Ok(Backend::Redb),
                    _ => {}
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                // Legacy LevelDB archives predate the backend marker.
                if directory.join("CURRENT").is_file() {
                    return Ok(Backend::LevelDb);
                }
            }
            Err(e) => return Err(path_error(&marker, e)),
        }
        Err(errc(
            "database_backend_mismatch",
            format!("{} has no recognized backend", directory.display()),
        ))
    }

    fn open_member(&self, directory: &Path, state: bool) -> Ret<Box<dyn StateDB>> {
        if !self.exists(directory)? {
            self.initialize_member(directory, state)?;
        }
        let existing = Self::member_backend(directory)?;
        if existing != self.backend {
            return Err(errc(
                "database_backend_mismatch",
                format!(
                    "{} uses {existing}, configured backend is {}",
                    directory.display(),
                    self.backend
                ),
            ));
        }
        let path = match self.backend {
            Backend::LevelDb => directory.to_path_buf(),
            Backend::Redb => directory.join("data.redb"),
        };
        let expected = match self.backend {
            Backend::LevelDb => directory.join("CURRENT"),
            Backend::Redb => path.clone(),
        };
        if !self.exists(&expected)? {
            let code = if state {
                engine::codes::STATE_CORRUPT
            } else {
                codes::STORAGE_CORRUPT
            };
            return Err(errc(
                code,
                format!("database member is missing {}", expected.display()),
            ));
        }
        check_entry(&expected, false)?;
        let db = self
            .open_member_db(&path, state, false)
            .map_err(|error| classify_state(state, error))?;
        Ok(Box::new(LockedDB {
            pins: state.then(Default::default),
            db,
            state,
            lock: self.lock.clone(),
        }))
    }

    fn initialize_member(&self, directory: &Path, state: bool) -> Rerr {
        let staging = tempfile::Builder::new()
            .prefix(".initializing-")
            .tempdir_in(&self.root)
            .map_err(|e| path_error(&self.root, e))?;
        let path = match self.backend {
            Backend::LevelDb => staging.path().to_owned(),
            Backend::Redb => staging.path().join("data.redb"),
        };
        drop(self.open_member_db(&path, state, true)?);
        let marker = staging.path().join(".hacash-backend");
        let mut file = File::create(&marker).map_err(|e| path_error(&marker, e))?;
        writeln!(file, "{}", self.backend)
            .and_then(|()| file.sync_all())
            .map_err(|e| path_error(&marker, e))?;
        drop(file);
        for entry in fs::read_dir(staging.path()).map_err(|e| path_error(staging.path(), e))? {
            let entry = entry.map_err(|e| path_error(staging.path(), e))?;
            sync_file(&entry.path())?;
        }
        sync_dir(staging.path())?;
        fs::rename(staging.path(), directory).map_err(|e| path_error(directory, e))?;
        sync_dir(&self.root)
    }
}

fn classify_state(state: bool, error: Error) -> Error {
    if state && error.is(codes::STORAGE_CORRUPT) {
        errc(engine::codes::STATE_CORRUPT, error.msg)
    } else {
        error
    }
}
