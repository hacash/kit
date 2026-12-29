//! Create, lock and initialize the legacy two-database layout.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{self, Path};
use std::sync::Arc;

use engine::storage::{KvBlockDB, SplitStorage};
use fs2::FileExt;
use sys::kv::StateDB;
use sys::{errc, Error, Rerr, Ret};

use super::{LockedDB, BACKEND_FILE, BLOCK_DB, STATE_DB, STORE_DIR};
use crate::storage::require_data_dir;
use crate::Backend;

/// Open the layout using the same explicit sync policy for both databases.
/// Asynchronous mode keeps atomic in-process commits but does not guarantee
/// that both files reach the same generation after an abnormal exit.
pub(crate) fn open(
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
        pins: None,
        db: open_db(&block_path, backend, small_machine, false, sync)?,
        state: false,
        lock: lock.clone(),
    };
    let state = LockedDB {
        pins: Some(Default::default()),
        db: open_db(&state_path, backend, small_machine, false, sync)?,
        state: false,
        lock,
    };
    SplitStorage::open(Box::new(KvBlockDB::new(Box::new(block))), Box::new(state))
}

pub(super) fn initialize_layout(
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

pub(super) fn open_db(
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

pub(super) fn open_lock(path: &Path) -> Ret<Arc<File>> {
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

pub(super) fn create_data_dir(path: &Path) -> Rerr {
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

pub(super) fn check_entry(path: &Path, directory: bool) -> Rerr {
    let metadata = fs::symlink_metadata(path).map_err(|e| path_error(path, e))?;
    if (directory && metadata.is_dir()) || (!directory && metadata.is_file()) {
        return Ok(());
    }
    Err(path_error(path, io::Error::other("unexpected file type")))
}

pub(super) fn sync_file(path: &Path) -> Rerr {
    OpenOptions::new()
        .write(true)
        .open(path)
        .and_then(|file| file.sync_all())
        .map_err(|e| path_error(path, e))
}

#[cfg(unix)]
pub(super) fn sync_dir(path: &Path) -> Rerr {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|e| path_error(path, e))
}

#[cfg(not(unix))]
pub(super) fn sync_dir(_path: &Path) -> Rerr {
    Ok(())
}

pub(super) fn path_error(path: &Path, error: io::Error) -> Error {
    errc(
        sys::codes::STORAGE_READ_FAILED,
        format!("database {}: {error}", path.display()),
    )
}
