//! Input, concurrency bounds and prefix reports shared by synchronization paths.

use std::sync::atomic::AtomicBool;
use std::thread;

use sys::{Bytes, Ret};

use crate::{AdmissionDeferral, ParentBind};

/// Complete wire frames in attachment order. A source that waits for I/O
/// should observe `stop` so a failed or deferred block ends the run.
pub trait BlockSource: Send {
    fn next_block(&mut self, stop: &AtomicBool) -> Ret<Option<Bytes>>;
}

#[derive(Clone, Copy, Debug)]
pub struct SyncOptions {
    pub precheck_workers: usize,
    /// Total frames reserved across the source, workers and reorder buffer.
    pub max_in_flight: usize,
    /// Maximum attachments between commit requests. One write may be in flight.
    pub checkpoint_every: usize,
}

impl Default for SyncOptions {
    fn default() -> Self {
        Self {
            precheck_workers: thread::available_parallelism().map_or(1, |n| n.get().min(8)),
            max_in_flight: 16,
            checkpoint_every: 64,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldBlock {
    pub block: ParentBind,
    pub deferral: AdmissionDeferral,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncReport {
    pub connected: u64,
    pub already_known: u64,
    pub head: ParentBind,
    pub checkpoint: ParentBind,
    pub stable: ParentBind,
    /// The source stopped before attaching this block or any later input.
    pub held: Option<HeldBlock>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryReport {
    pub id: u64,
    pub accepted_candidate: Option<usize>,
    pub connected: u64,
}
