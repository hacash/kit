use std::fmt::Display;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use redb::{
    Database, Durability, ReadOnlyTable, ReadableDatabase, ReadableTable, ReadableTableMetadata,
    TableDefinition,
};
use sys::kv::{codes, DBRead, DBWrite, StateDB};
use sys::{errc, Error, Rerr, Ret};

const KV: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");
const DEFAULT_CACHE: usize = 128 * 1024 * 1024;
const SMALL_MACHINE_CACHE: usize = 32 * 1024 * 1024;

/// Byte-ordered KV database backed by redb read and write transactions.
pub struct RedbDB {
    db: Arc<Database>,
    durability: Durability,
    dirty: AtomicBool,
}

impl RedbDB {
    /// Create or open with an explicit per-database sync policy. Non-durable
    /// commits are visible immediately but can be lost after an abnormal exit.
    pub fn open_with_sync(path: &Path, small_machine: bool, sync: bool) -> Ret<Self> {
        Self::open_file(path, small_machine, true, sync)
    }

    /// Open existing data with an explicit per-database sync policy.
    pub fn open_existing_with_sync(path: &Path, small_machine: bool, sync: bool) -> Ret<Self> {
        Self::open_file(path, small_machine, false, sync)
    }

    fn open_file(path: &Path, small_machine: bool, create: bool, sync: bool) -> Ret<Self> {
        let bytes = if small_machine {
            SMALL_MACHINE_CACHE
        } else {
            DEFAULT_CACHE
        };
        Self::open_cached(path, bytes, create, sync)
    }

    pub(crate) fn open_cached(path: &Path, bytes: usize, create: bool, sync: bool) -> Ret<Self> {
        let mut builder = Database::builder();
        builder.set_cache_size(bytes);
        let db = if create {
            builder.create(path)
        } else {
            builder.open(path)
        }
        .map_err(read_error)?;
        let store = Self {
            db: Arc::new(db),
            dirty: AtomicBool::new(false),
            durability: if sync {
                Durability::Immediate
            } else {
                Durability::None
            },
        };
        if create {
            // The initial table belongs to the database layout, which must
            // survive even when subsequent transactions are asynchronous.
            store.write_batch(&[], Durability::Immediate)?;
        } else {
            store.read_table()?;
        }
        Ok(store)
    }

    fn read_table(&self) -> Ret<RedbRead> {
        let transaction = self.db.begin_read().map_err(read_error)?;
        // The table's reference-counted guard pins the read transaction.
        let table = transaction.open_table(KV).map_err(read_error)?;
        Ok(RedbRead {
            table,
            _db: self.db.clone(),
        })
    }

    fn write_batch(&self, writes: &[DBWrite<'_>], durability: Durability) -> Rerr {
        let mut transaction = self.db.begin_write().map_err(write_error)?;
        transaction
            .set_durability(durability)
            .map_err(write_error)?;
        {
            let mut table = transaction.open_table(KV).map_err(write_error)?;
            for item in writes {
                match item.value {
                    Some(value) => {
                        table.insert(item.key, value).map_err(write_error)?;
                    }
                    None => {
                        table.remove(item.key).map_err(write_error)?;
                    }
                }
            }
        }
        transaction.commit().map_err(write_error)
    }
}

impl StateDB for RedbDB {
    fn snapshot(&self) -> Ret<Arc<dyn DBRead>> {
        Ok(Arc::new(self.read_table()?))
    }

    fn write_sync(&self, writes: &[DBWrite<'_>]) -> Rerr {
        self.write_batch(writes, self.durability)?;
        if matches!(self.durability, Durability::None) {
            self.dirty.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn flush_interval(&self) -> Option<Duration> {
        matches!(self.durability, Durability::None).then_some(Duration::from_secs(300))
    }

    fn flush(&self) -> Rerr {
        if !self.dirty.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        // An Immediate commit covers all prior None transactions in this file.
        self.write_batch(&[], Durability::Immediate)
            .inspect_err(|_| {
                self.dirty.store(true, Ordering::Release);
            })
    }

    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.read_table()?.get(key)
    }
}

pub(super) fn read_only(path: &Path) -> Ret<Arc<dyn DBRead>> {
    let db = Database::builder()
        .open_read_only(path)
        .map_err(read_error)?;
    let table = db
        .begin_read()
        .map_err(read_error)?
        .open_table(KV)
        .map_err(read_error)?;
    Ok(Arc::new(RedbRead {
        table,
        _db: Arc::new(db),
    }))
}

struct RedbRead {
    table: ReadOnlyTable<&'static [u8], &'static [u8]>,
    // Database::drop closes the file, even if a read table still exists.
    _db: Arc<dyn Send + Sync>,
}

impl DBRead for RedbRead {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        Ok(self
            .table
            .get(key)
            .map_err(read_error)?
            .map(|value| value.value().to_vec()))
    }

    fn scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8])) -> Rerr {
        self.try_scan_prefix(prefix, &mut |key, value| {
            visit(key, value);
            Ok(())
        })
    }

    fn try_scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8]) -> Rerr) -> Rerr {
        for entry in self.table.range(prefix..).map_err(read_error)? {
            let (key, value) = entry.map_err(read_error)?;
            let key = key.value();
            if !key.starts_with(prefix) {
                break;
            }
            visit(key, value.value())?;
        }
        Ok(())
    }

    fn prefix_bounds(&self, prefix: &[u8]) -> Ret<Option<(Vec<u8>, Vec<u8>)>> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let end = sys::kv::prefix_end(prefix);
        let bounds = (Included(prefix), end.as_deref().map_or(Unbounded, Excluded));
        let mut range = self.table.range(bounds).map_err(read_error)?;
        let Some((key, _)) = range.next().transpose().map_err(read_error)? else {
            return Ok(None);
        };
        let first = key.value().to_vec();
        let last = match range.next_back().transpose().map_err(read_error)? {
            Some((key, _)) => key.value().to_vec(),
            None => first.clone(),
        };
        Ok(Some((first, last)))
    }

    fn is_empty(&self) -> Ret<bool> {
        self.table.is_empty().map_err(read_error)
    }
}

fn read_error(error: impl Into<redb::Error>) -> Error {
    let error = error.into();
    let code = if matches!(&error, redb::Error::Corrupted(_)) {
        codes::STORAGE_CORRUPT
    } else {
        sys::codes::STORAGE_READ_FAILED
    };
    errc(code, format!("redb: {error}"))
}

fn write_error(error: impl Display) -> Error {
    errc(codes::COMMIT_UNCERTAIN, format!("redb write: {error}"))
}

#[test]
fn receipt_revision_survives_append_and_prune_but_not_rewrite_or_replacement() {
    use engine::receipts::{BlockReceipts, Features};
    use engine::storage::{KvReceiptStore, ReceiptStore};
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str| {
        KvReceiptStore::open(Box::new(
            RedbDB::open_with_sync(&dir.path().join(name), true, true).unwrap(),
        ))
        .unwrap()
    };
    let store = open("a");
    let first = store.revision().unwrap();
    let receipt = Arc::new(BlockReceipts {
        block_hash: field::Hash::from([7; 32]),
        features: Features::new([]),
        transactions: vec![],
        block_events: vec![],
    });
    store.write_receipts(&[(1, receipt.clone())]).unwrap();
    store.write_receipts(&[(2, receipt.clone())]).unwrap();
    store.prune_before(2).unwrap();
    assert_eq!(store.revision().unwrap(), first);
    drop(store);
    let store = open("a");
    assert_eq!(store.revision().unwrap(), first);
    assert_ne!(open("b").revision().unwrap(), first);
    store.write_receipts(&[(2, receipt)]).unwrap();
    let second = store.revision().unwrap();
    assert_ne!(second, first);
    store.truncate_after(1).unwrap();
    assert_ne!(store.revision().unwrap(), second);
}
