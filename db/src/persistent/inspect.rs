//! Inspect an existing state snapshot without creating databases or performing recovery.

use std::fs::{self, File};
use std::io;
use std::path::Path;

use fs2::FileExt;
use sys::{errc, Ret};

use super::layout::{check_entry, path_error};
use super::state_dir;
use crate::Backend;

/// Inspect an offline data directory without entering boot, recovery or migration.
/// The directory lock also excludes concurrent writers during a LevelDB copy.
pub fn with_existing_state<T>(
    root: &Path,
    version: u32,
    ctx: chain_policy::DecodeContext,
    inspect: impl FnOnce(&crate::StoredState<'_>) -> Ret<T>,
) -> Ret<T> {
    check_entry(root, true)?;
    check_entry(&root.join("lock"), false)?;
    inspect_state(&state_dir(root, version), false, ctx, inspect)
}

/// Read a detached state directory or a running node’s pinned Unix snapshot.
pub fn with_state_snapshot<T>(
    dir: &Path,
    ctx: chain_policy::DecodeContext,
    inspect: impl FnOnce(&crate::StoredState<'_>) -> Ret<T>,
) -> Ret<T> {
    inspect_state(dir, true, ctx, inspect)
}

fn inspect_state<T>(
    dir: &Path,
    _online: bool,
    ctx: chain_policy::DecodeContext,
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
                return crate::online::inspect(dir, ctx, inspect);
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
            let snapshot = crate::redb_backend::read_only(&file)?;
            engine::storage::SplitStorage::check_sealed(snapshot.as_ref())?;
            snapshot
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
            super::layout::open_db(temporary.path(), backend, true, false, false)?.snapshot()?
        }
        #[allow(unreachable_patterns)]
        _ => unreachable!("availability checked above"),
    };
    inspect(&crate::StoredState::read(snapshot.as_ref(), ctx)?)
}
