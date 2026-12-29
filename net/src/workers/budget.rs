//! Reserve frame and byte permits together and return both when a queued job drops.
use node::network::Priority;
use runtime::{Permit, Semaphore};

pub(super) struct Budget {
    all: Limits,
    low: Limits,
}

struct Limits {
    frames: Semaphore,
    bytes: Semaphore,
}

pub(super) struct Credit {
    _all: Permits,
    _low: Option<Permits>,
}

struct Permits {
    _frame: Permit,
    _bytes: Permit,
}

impl Limits {
    fn new(frames: usize, bytes: usize) -> Self {
        Self {
            frames: Semaphore::new(frames.min(Semaphore::MAX_PERMITS)),
            bytes: Semaphore::new(bytes.min(Semaphore::MAX_PERMITS)),
        }
    }

    fn reserve(&self, bytes: usize) -> Option<Permits> {
        Some(Permits {
            _frame: self.frames.try_acquire(1)?,
            _bytes: self.bytes.try_acquire(bytes)?,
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
