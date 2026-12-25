use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{self, Path, PathBuf};
use std::sync::Arc;

use engine::storage::{
    BlockDB, BootStore, DBRead, DBWrite, KvBlockDB, SplitStorage, StateDB, Storage,
};
use fs2::FileExt;
use sys::{errc, Error, Rerr, Ret};

use crate::storage::{require_data_dir, validate_persistent};
use crate::Backend;
use engine::receipts::ReceiptConfig;
use engine::storage::{KvReceiptStore, ReceiptStore};

/// Canonical state directory shared by the node and local inspection tools.
pub fn state_dir(root: &Path, version: u32) -> PathBuf {
    root.join(format!("state_v{version}"))
}

const RECEIPT_DB_VERSION: u32 = 1;
const STORE_DIR: &str = "store";
const BACKEND_FILE: &str = "backend";
const BLOCK_DB: &str = "block";
const STATE_DB: &str = "state";

/// Open the layout using the same explicit sync policy for both databases.
/// Asynchronous mode keeps atomic in-process commits but does not guarantee
/// that both files reach the same generation after an abnormal exit.
pub(super) fn open(
    data_dir: &Path,
    layout: &str,
    backend: Backend,
    small_machine: bool,
    sync: bool,
) -> Ret<Arc<SplitStorage>> {
    require_data_dir(data_dir)?;

    let data_dir = path::absolute(data_dir).map_err(|e| path_error(data_dir, e))?;
    create_data_dir(&data_dir)?;
    let version = data_dir.join(layout);
    let new_version = match fs::create_dir(&version) {
        Ok(()) => true,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            check_entry(&version, true)?;
            false
        }
        Err(e) => return Err(path_error(&version, e)),
    };
    let lock = open_lock(&version.join("lock"))?;
    if sync || new_version {
        sync_dir(&data_dir)?;
    }
    let store = version.join(STORE_DIR);
    let new_layout = match fs::symlink_metadata(&store) {
        Ok(_) => {
            check_entry(&store, true)?;
            false
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if !sync && !new_version {
                // An interrupted first opener may have created the version
                // directory without making the parent directory durable yet.
                sync_dir(&data_dir)?;
            }
            initialize_layout(&version, &store, backend, small_machine, sync)?;
            true
        }
        Err(e) => return Err(path_error(&store, e)),
    };

    let marker_path = store.join(BACKEND_FILE);
    check_entry(&marker_path, false)?;
    let marker = fs::read_to_string(&marker_path).map_err(|e| path_error(&marker_path, e))?;
    if marker != format!("{backend}\n") {
        return Err(errc(
            "database_backend_mismatch",
            format!(
                "{} does not match configured backend {backend}",
                marker_path.display()
            ),
        ));
    }
    // Also finish publishing a rename left visible by an interrupted opener.
    if sync || new_layout {
        sync_dir(&version)?;
    }

    let block_path = store.join(BLOCK_DB);
    let state_path = store.join(STATE_DB);
    for path in [&block_path, &state_path] {
        check_entry(path, backend == Backend::LevelDb)?;
        if backend == Backend::LevelDb {
            check_entry(&path.join("CURRENT"), false)?;
        }
    }
    let block = LockedDB {
        db: open_db(&block_path, backend, small_machine, false, sync)?,
        state: false,
        lock: lock.clone(),
    };
    let state = LockedDB {
        db: open_db(&state_path, backend, small_machine, false, sync)?,
        state: false,
        lock,
    };
    SplitStorage::open(Box::new(KvBlockDB::new(Box::new(block))), Box::new(state))
}

fn initialize_layout(
    version: &Path,
    store: &Path,
    backend: Backend,
    small_machine: bool,
    sync: bool,
) -> Rerr {
    // Publish the complete pair in one directory rename. A process killed
    // during initialization can leave a staging directory, which is never opened.
    let staging = tempfile::Builder::new()
        .prefix(".initializing-")
        .tempdir_in(version)
        .map_err(|e| path_error(version, e))?;
    for side in [BLOCK_DB, STATE_DB] {
        let path = staging.path().join(side);
        drop(open_db(&path, backend, small_machine, true, sync)?);
        if backend == Backend::LevelDb {
            // The newly created CURRENT and other initial files must all survive
            // the layout rename, even if no logical data has been committed yet.
            for entry in fs::read_dir(&path).map_err(|e| path_error(&path, e))? {
                let entry = entry.map_err(|e| path_error(&path, e))?;
                sync_file(&entry.path())?;
            }
            sync_dir(&path)?;
        } else {
            sync_file(&path)?;
        }
    }
    let marker = staging.path().join(BACKEND_FILE);
    let mut file = File::create(&marker).map_err(|e| path_error(&marker, e))?;
    writeln!(file, "{backend}")
        .and_then(|()| file.sync_all())
        .map_err(|e| path_error(&marker, e))?;
    drop(file);
    sync_dir(staging.path())?;
    fs::rename(staging.path(), store).map_err(|e| path_error(store, e))
}

fn open_db(
    path: &Path,
    backend: Backend,
    small_machine: bool,
    create: bool,
    sync: bool,
) -> Ret<Box<dyn StateDB>> {
    match (backend, create) {
        #[cfg(feature = "leveldb")]
        (Backend::LevelDb, true) => Ok(Box::new(hacash_leveldb::LevelDB::open_with_sync(
            path,
            small_machine,
            sync,
        )?)),
        #[cfg(feature = "leveldb")]
        (Backend::LevelDb, false) => Ok(Box::new(
            hacash_leveldb::LevelDB::open_existing_with_sync(path, small_machine, sync)?,
        )),
        #[cfg(feature = "redb")]
        (Backend::Redb, true) => Ok(Box::new(crate::redb_backend::RedbDB::open_with_sync(
            path,
            small_machine,
            sync,
        )?)),
        #[cfg(feature = "redb")]
        (Backend::Redb, false) => Ok(Box::new(
            crate::redb_backend::RedbDB::open_existing_with_sync(path, small_machine, sync)?,
        )),
        #[allow(unreachable_patterns)]
        _ => unreachable!("backend checked before touching the data directory"),
    }
}

fn open_lock(path: &Path) -> Ret<Arc<File>> {
    match fs::symlink_metadata(path) {
        Ok(_) => check_entry(path, false)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(path_error(path, e)),
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(|e| path_error(path, e))?;
    FileExt::try_lock_exclusive(&file).map_err(|e| {
        if e.raw_os_error() == fs2::lock_contended_error().raw_os_error() {
            errc(
                "database_locked",
                format!("{} is already in use", path.display()),
            )
        } else {
            path_error(path, e)
        }
    })?;
    Ok(Arc::new(file))
}

fn create_data_dir(path: &Path) -> Rerr {
    if path.is_dir() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        create_data_dir(parent)?;
        match fs::create_dir(path) {
            Ok(()) => sync_dir(parent)?,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => (),
            Err(e) => return Err(path_error(path, e)),
        }
    }
    Ok(())
}

fn check_entry(path: &Path, directory: bool) -> Rerr {
    let metadata = fs::symlink_metadata(path).map_err(|e| path_error(path, e))?;
    if (directory && metadata.is_dir()) || (!directory && metadata.is_file()) {
        return Ok(());
    }
    Err(path_error(path, io::Error::other("unexpected file type")))
}

fn sync_file(path: &Path) -> Rerr {
    OpenOptions::new()
        .write(true)
        .open(path)
        .and_then(|file| file.sync_all())
        .map_err(|e| path_error(path, e))
}

#[cfg(unix)]
fn sync_dir(path: &Path) -> Rerr {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|e| path_error(path, e))
}

#[cfg(not(unix))]
fn sync_dir(_path: &Path) -> Rerr {
    Ok(())
}

fn path_error(path: &Path, error: io::Error) -> Error {
    errc(
        sys::codes::STORAGE_READ_FAILED,
        format!("database {}: {error}", path.display()),
    )
}

// Keep the layout locked while either backend or any snapshot remains live.
struct LockedDB {
    state: bool,
    db: Box<dyn StateDB>,
    lock: Arc<File>,
}

impl StateDB for LockedDB {
    fn snapshot(&self) -> Ret<Arc<dyn DBRead>> {
        Ok(Arc::new(LockedRead {
            snapshot: self
                .db
                .snapshot()
                .map_err(|e| classify_state(self.state, e))?,
            state: self.state,
            _lock: self.lock.clone(),
        }))
    }

    fn write_sync(&self, writes: &[DBWrite<'_>]) -> Rerr {
        self.db.write_sync(writes)
    }

    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.db.get(key).map_err(|e| classify_state(self.state, e))
    }
}

struct LockedRead {
    state: bool,
    snapshot: Arc<dyn DBRead>,
    _lock: Arc<File>,
}

impl DBRead for LockedRead {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.snapshot
            .get(key)
            .map_err(|e| classify_state(self.state, e))
    }

    fn scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8])) -> Rerr {
        self.try_scan_prefix(prefix, &mut |key, value| {
            visit(key, value);
            Ok(())
        })
    }

    fn try_scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8]) -> Rerr) -> Rerr {
        self.snapshot
            .try_scan_prefix(prefix, visit)
            .map_err(|e| classify_state(self.state, e))
    }

    fn is_empty(&self) -> Ret<bool> {
        self.snapshot
            .is_empty()
            .map_err(|e| classify_state(self.state, e))
    }
}

/// Owns the lock for the versioned mainnet database directory. The block
/// database survives state version changes and rebuilding.
pub struct Database {
    root: PathBuf,
    receipt_config: Option<ReceiptConfig>,
    backend: Backend,
    small_machine: bool,
    sync: bool,
    lock: Arc<File>,
    operation: std::sync::Mutex<()>,
}

impl Database {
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
            sync,
            lock,
            operation: std::sync::Mutex::new(()),
        })
    }

    pub fn with_receipts(mut self, receipts: Option<ReceiptConfig>) -> Self {
        self.receipt_config = receipts;
        self
    }

    fn receipt_path(&self, version: u32) -> PathBuf {
        self.root
            .join(format!("receipt_v{RECEIPT_DB_VERSION}_state_v{version}"))
    }

    fn receipt_pending_path(&self, version: u32) -> PathBuf {
        self.root.join(format!(
            "receipt_v{RECEIPT_DB_VERSION}_state_v{version}_rebuild_pending"
        ))
    }

    /// A pending directory records an unfinished switch. Both startup and the
    /// offline rebuild finish the same sequence before opening receipts.
    fn finish_receipt_rebuild(&self, version: u32, state: &dyn StateDB) -> Rerr {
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
        if self.exists(&staged)? {
            if self.exists(&active)? {
                if self.exists(&previous)? {
                    return Err(errc(
                        "receipt_rebuild_conflict",
                        "receipt rebuild has conflicting active and backup directories",
                    ));
                }
                fs::rename(&active, &previous).map_err(|error| path_error(&active, error))?;
                if self.sync {
                    sync_dir(&pending)?;
                    sync_dir(&self.root)?;
                }
            }
            fs::rename(&staged, &active).map_err(|error| path_error(&staged, error))?;
            if self.sync {
                sync_dir(&pending)?;
                sync_dir(&self.root)?;
            }
        } else if !self.exists(&active)? {
            return Err(errc(
                "receipt_rebuild_missing",
                "pending receipt database is missing",
            ));
        }
        SplitStorage::replace_receipt_coverage(state, &manifest[40..])?;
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
            if self.sync {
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
        if self.sync {
            sync_dir(retired.path())?;
            sync_dir(&self.root)?;
        }
        Ok(())
    }

    fn quarantine_receipts(&self, version: u32, timestamp: u128) -> Rerr {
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
                if self.sync {
                    sync_dir(&self.root)?;
                }
            }
        }
        Ok(())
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

    fn open_member(&self, directory: &Path, state: bool) -> Ret<Box<dyn StateDB>> {
        if !self.exists(directory)? {
            self.initialize_member(directory)?;
        }
        check_entry(directory, true)?;
        let marker = directory.join(".hacash-backend");
        if self.exists(&marker)? {
            check_entry(&marker, false)?;
            let text = fs::read_to_string(&marker).map_err(|e| path_error(&marker, e))?;
            if text != format!("{}\n", self.backend) {
                return Err(errc(
                    "database_backend_mismatch",
                    format!(
                        "{} does not match configured backend {}",
                        directory.display(),
                        self.backend
                    ),
                ));
            }
        } else {
            // The older LevelDB layout has the native CURRENT and no backend marker.
            if self.backend != Backend::LevelDb || !self.exists(&directory.join("CURRENT"))? {
                return Err(errc(
                    "database_backend_mismatch",
                    format!("{} has no recognized backend", directory.display()),
                ));
            }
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
                engine::codes::STORAGE_CORRUPT
            };
            return Err(errc(
                code,
                format!("database member is missing {}", expected.display()),
            ));
        }
        check_entry(&expected, false)?;
        let db = open_db(&path, self.backend, self.small_machine, false, self.sync)
            .map_err(|error| classify_state(state, error))?;
        Ok(Box::new(LockedDB {
            db,
            state,
            lock: self.lock.clone(),
        }))
    }

    fn initialize_member(&self, directory: &Path) -> Rerr {
        let staging = tempfile::Builder::new()
            .prefix(".initializing-")
            .tempdir_in(&self.root)
            .map_err(|e| path_error(&self.root, e))?;
        let path = match self.backend {
            Backend::LevelDb => staging.path().to_owned(),
            Backend::Redb => staging.path().join("data.redb"),
        };
        drop(open_db(
            &path,
            self.backend,
            self.small_machine,
            true,
            self.sync,
        )?);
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
                    engine::codes::STORAGE_CORRUPT,
                    "missing canonical block cursor hash",
                )
            })?;
            if !block
                .get(&hash)?
                .is_some_and(|(stored, _)| stored == height)
            {
                return Err(errc(
                    engine::codes::STORAGE_CORRUPT,
                    "missing or invalid canonical cursor block",
                ));
            }
        }
        let state_path = state_dir(&self.root, version);
        if !self.exists(&state_path)?
            && (self.exists(&self.receipt_path(version))?
                || self.exists(&self.receipt_pending_path(version))?)
        {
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
                Some(Box::new(KvReceiptStore::new(db)))
            } else {
                None
            };
        Ok(SplitStorage::open_with_receipts(
            Box::new(block),
            state,
            self.receipt_config,
            receipts,
        )?)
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
            Some(Box::new(KvReceiptStore::new(
                self.open_member(&temp_receipts, false)?,
            ))),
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
        drop(replay_store);
        fs::remove_dir_all(&temp_state).map_err(|error| path_error(&temp_state, error))?;
        if self.sync {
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
        if self.sync {
            manifest
                .sync_all()
                .map_err(|error| path_error(&manifest_path, error))?;
        }
        drop(manifest);
        if self.sync {
            sync_dir(stage.path())?;
        }
        let pending = self.receipt_pending_path(version);
        fs::rename(stage.path(), &pending).map_err(|error| path_error(&pending, error))?;
        if self.sync {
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

fn classify_state(state: bool, error: Error) -> Error {
    if state && error.is(engine::codes::STORAGE_CORRUPT) {
        errc(engine::codes::STATE_CORRUPT, error.msg)
    } else {
        error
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
            engine::codes::COMMIT_REJECTED,
            "receipt rebuild cannot write the block database",
        ))
    }
}

/// Inspect an offline data directory without entering boot, recovery or migration.
/// The directory lock also excludes concurrent writers during a LevelDB copy.
pub fn with_existing_state<T>(
    root: &Path,
    version: u32,
    inspect: impl FnOnce(&crate::StoredState<'_>) -> Ret<T>,
) -> Ret<T> {
    check_entry(root, true)?;
    check_entry(&root.join("lock"), false)?;
    inspect_state(&state_dir(root, version), false, inspect)
}

/// Read a detached state directory or a running node’s pinned Unix snapshot.
pub fn with_state_snapshot<T>(
    dir: &Path,
    inspect: impl FnOnce(&crate::StoredState<'_>) -> Ret<T>,
) -> Ret<T> {
    inspect_state(dir, true, inspect)
}

fn inspect_state<T>(
    dir: &Path,
    _online: bool,
    inspect: impl FnOnce(&crate::StoredState<'_>) -> Ret<T>,
) -> Ret<T> {
    check_entry(dir, true)?;
    let canonical = dir.canonicalize().map_err(|e| path_error(dir, e))?;
    let dir = canonical.as_path();
    let root = dir
        .parent()
        .ok_or_else(|| errc("database_path", "missing state directory parent"))?;
    let lock_path = root.join("lock");
    let _lock = if lock_path
        .try_exists()
        .map_err(|e| path_error(&lock_path, e))?
    {
        check_entry(&lock_path, false)?;
        let lock = File::open(&lock_path).map_err(|e| path_error(&lock_path, e))?;
        if let Err(e) = FileExt::try_lock_shared(&lock) {
            #[cfg(unix)]
            if _online && e.kind() == io::ErrorKind::WouldBlock {
                return crate::online::inspect(dir, inspect);
            }
            return Err(errc(
                "database_locked",
                format!("offline state required: {e}"),
            ));
        }
        Some(lock)
    } else {
        None
    };
    let marker = dir.join(".hacash-backend");
    check_entry(&marker, false)?;
    let backend: Backend = fs::read_to_string(&marker)
        .map_err(|e| path_error(&marker, e))?
        .trim()
        .parse()?;
    backend.require_available()?;
    #[cfg(feature = "leveldb")]
    let temporary;
    let snapshot = match backend {
        #[cfg(feature = "redb")]
        Backend::Redb => {
            let file = dir.join("data.redb");
            check_entry(&file, false)?;
            crate::redb_backend::read_only(&file)?
        }
        #[cfg(feature = "leveldb")]
        Backend::LevelDb => {
            // Native LevelDB may recover its WAL even on open. Never let it touch the source.
            check_entry(&dir.join("CURRENT"), false)?;
            temporary = tempfile::tempdir().map_err(|e| path_error(dir, e))?;
            for entry in fs::read_dir(dir).map_err(|e| path_error(dir, e))? {
                let entry = entry.map_err(|e| path_error(dir, e))?;
                let path = entry.path();
                check_entry(&path, false)?;
                fs::copy(&path, temporary.path().join(entry.file_name()))
                    .map_err(|e| path_error(&path, e))?;
            }
            open_db(temporary.path(), backend, true, false, false)?.snapshot()?
        }
        #[allow(unreachable_patterns)]
        _ => unreachable!("availability checked above"),
    };
    inspect(&crate::StoredState::read(snapshot.as_ref())?)
}
