//! Reserve frame and byte permits together and return both when a queued job drops.
use node::network::Priority;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) struct Budget {
    all: Limits,
    low: Limits,
}

struct Limits {
    frames: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

pub(super) struct Credit {
    _all: Permits,
    _low: Option<Permits>,
}

struct Permits {
    _frame: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

impl Limits {
    fn new(frames: usize, bytes: usize) -> Self {
        Self {
            frames: Arc::new(Semaphore::new(frames.min(Semaphore::MAX_PERMITS))),
            bytes: Arc::new(Semaphore::new(bytes.min(Semaphore::MAX_PERMITS))),
        }
    }

    fn reserve(&self, bytes: usize) -> Option<Permits> {
        Some(Permits {
            _frame: self.frames.clone().try_acquire_owned().ok()?,
            _bytes: self
                .bytes
                .clone()
                .try_acquire_many_owned(u32::try_from(bytes).ok()?)
                .ok()?,
        })
    }
}

impl Budget {
    pub(super) fn new(frames: usize, bytes: usize) -> Self {
        Self {
            all: Limits::new(frames, bytes),
            low: Limits::new((frames - frames.div_ceil(4)).max(1), bytes - bytes / 4),
        }
    }

    pub(super) fn reserve_for(&self, priority: Priority, bytes: usize) -> Option<Credit> {
        let low = if priority == Priority::Low {
            Some(self.low.reserve(bytes)?)
        } else {
            None
        };
        Some(Credit {
            _all: self.all.reserve(bytes)?,
            _low: low,
        })
    }

    pub(super) fn reserve(&self, bytes: usize) -> Option<Credit> {
        self.reserve_for(Priority::Normal, bytes)
    }
}

// Charge both the original backing buffer and the parser's expanded objects.
// The object component covers small references and fixed-cost metadata.
pub(super) fn expanded_budget(bytes: usize) -> usize {
    bytes.saturating_mul(8)
}
