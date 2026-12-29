//! Charge a frame slot and its bytes together. Control traffic has independent limits.

use crate::frame::FRAME_HEADER_SIZE;
use runtime::{Permit, Semaphore};

#[derive(Clone)]
pub(crate) struct Budget {
    frames: Semaphore,
    bytes: Semaphore,
}

#[derive(Debug)]
pub(crate) struct Credit {
    _frame: Permit,
    _bytes: Permit,
}

impl Budget {
    pub(crate) fn new(frames: usize, bytes: usize) -> Self {
        Self {
            frames: Semaphore::new(frames),
            bytes: Semaphore::new(bytes),
        }
    }

    pub(crate) async fn acquire(&self, bytes: u32) -> Credit {
        let frame = self.frames.acquire(1).await;
        let bytes = self.bytes.acquire(bytes as usize).await;
        Credit {
            _frame: frame,
            _bytes: bytes,
        }
    }

    pub(crate) fn try_acquire(&self, bytes: u32) -> Option<Credit> {
        let frame = self.frames.try_acquire(1)?;
        let bytes = self.bytes.try_acquire(bytes as usize)?;
        Some(Credit {
            _frame: frame,
            _bytes: bytes,
        })
    }
}

pub(super) struct ControlBudget {
    pub(super) kinds: &'static [u8],
    pub(super) max_body_bytes: usize,
    pub(super) outbound: Budget,
}

impl ControlBudget {
    pub(super) const FRAMES_PER_PEER: usize = 4;

    pub(super) fn contains(&self, kind: u8, bytes: usize) -> bool {
        bytes <= self.max_body_bytes && self.kinds.contains(&kind)
    }

    pub(super) fn peer(&self) -> Budget {
        Budget::new(
            Self::FRAMES_PER_PEER,
            Self::FRAMES_PER_PEER * (self.max_body_bytes + FRAME_HEADER_SIZE),
        )
    }
}
