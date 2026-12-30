//! Keep the data directory locked until the last snapshot is released.

use std::fs::File;
use std::sync::{Arc, Mutex};

use sys::kv::{DBRead, DBWrite, StateDB};
use sys::{Rerr, Ret};

use super::classify_state;
use super::pins::{Pin, Pins};

// Keep the layout locked while either backend or any snapshot remains live.
pub(super) struct LockedDB {
    pub(super) pins: Option<Arc<Mutex<Pins>>>,
    pub(super) state: bool,
    pub(super) db: Box<dyn StateDB>,
    pub(super) lock: Arc<File>,
}

impl StateDB for LockedDB {
    fn snapshot(&self) -> Ret<Arc<dyn DBRead>> {
        Ok(Arc::new(LockedRead {
            snapshot: self
                .db
                .snapshot()
                .map_err(|e| classify_state(self.state, e))?,
            state: self.state,
            _pin: self.pins.as_ref().map(Pin::new),
            _lock: self.lock.clone(),
        }))
    }

    fn write_sync(&self, writes: &[DBWrite<'_>]) -> Rerr {
        self.db.write_sync(writes)
    }

    fn flush_interval(&self) -> Option<std::time::Duration> {
        self.db.flush_interval()
    }

    fn flush(&self) -> Rerr {
        self.db.flush()
    }

    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        self.db.get(key).map_err(|e| classify_state(self.state, e))
    }
}

struct LockedRead {
    state: bool,
    snapshot: Arc<dyn DBRead>,
    _pin: Option<Pin>,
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

    fn prefix_bounds(&self, prefix: &[u8]) -> Ret<Option<(Vec<u8>, Vec<u8>)>> {
        self.snapshot
            .prefix_bounds(prefix)
            .map_err(|e| classify_state(self.state, e))
    }

    fn is_empty(&self) -> Ret<bool> {
        self.snapshot
            .is_empty()
            .map_err(|e| classify_state(self.state, e))
    }
}
