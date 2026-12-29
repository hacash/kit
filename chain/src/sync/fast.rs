//! Explicit trusted, linear bootstrap. Never used by network admission.

use std::sync::{mpsc, Arc};
use std::thread;

use engine::cap::TrustedLinearSource;
use engine::fast_sync::{FastCommit, FastCursor};
use engine::{Engine, ExecutionConfig};
use field::Hash;
use sys::{errc, Ret};

use super::{ParentBind, SyncOptions};
pub use engine::fast_sync::FastBody;

#[derive(Debug)]
pub struct FastSyncReport {
    pub durable: ParentBind,
    pub blocks: u64,
    pub transactions: u64,
    pub commits: u64,
}

/// Bootstrap a trusted canonical range before opening the live Chain.
/// The host must own the writer and trust BOTH the index and full bodies.
/// Header hashes alone do not validate transactions. The reader can be
/// called concurrently and out of order. On failure, reopen at the last
/// durable boundary; never infer the durable height from read progress.
pub fn fast_sync<K: ExecutionConfig>(
    engine: &Arc<Engine<K>>,
    source: TrustedLinearSource,
    options: SyncOptions,
    read: impl Fn(u64, Hash) -> Ret<FastBody> + Sync,
) -> Ret<FastSyncReport> {
    fast_sync_with_progress(engine, source, options, read, |_| {})
}

/// As fast_sync, notifying the caller only after storage publication.
/// The storage backend determines the power-loss durability of that checkpoint.
pub fn fast_sync_with_progress<K: ExecutionConfig>(
    engine: &Arc<Engine<K>>,
    source: TrustedLinearSource,
    options: SyncOptions,
    read: impl Fn(u64, Hash) -> Ret<FastBody> + Sync,
    published: impl FnMut(ParentBind),
) -> Ret<FastSyncReport> {
    let result = fast_sync_segment(engine, source, options, read, published);
    engine.storage().flush()?;
    result
}

// Boot owns a single replay session spanning multiple bounded ranges.
pub(crate) fn fast_sync_segment<K: ExecutionConfig>(
    engine: &Arc<Engine<K>>,
    source: TrustedLinearSource,
    options: SyncOptions,
    read: impl Fn(u64, Hash) -> Ret<FastBody> + Sync,
    mut published: impl FnMut(ParentBind),
) -> Ret<FastSyncReport> {
    let first = source.start_height;
    let hashes = source.hashes.clone();
    let n = hashes.len();
    let workers = options.precheck_workers.min(options.max_in_flight).min(n);
    if workers == 0 || options.checkpoint_every == 0 {
        return Err(errc(
            "chain_sync_options",
            "empty coverage or zero sync capacity",
        ));
    }
    let mut cursor = FastCursor::new(engine.clone(), source)?;
    thread::scope(|scope| {
        // One bounded lane per worker. Receiving in round-robin order
        // bounds reordering even when the first block is expensive.
        let mut lanes = Vec::with_capacity(workers);
        for lane in 0..workers {
            let capacity = options.max_in_flight / workers
                + usize::from(lane < options.max_in_flight % workers);
            let (tx, rx) = mpsc::sync_channel(capacity - 1);
            lanes.push(rx);
            let read = &read;
            let hashes = &hashes;
            scope.spawn(move || {
                for index in (lane..n).step_by(workers) {
                    let height = first + index as u64;
                    let hash = hashes[index];
                    let block = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        engine.decode_fast(height, hash, read(height, hash)?)
                    }))
                    .unwrap_or_else(|_| {
                        Err(errc(
                            "chain_sync_decode_panic",
                            "trusted block reader panicked",
                        ))
                    });
                    let failed = block.is_err();
                    if tx.send(block).is_err() || failed {
                        break;
                    }
                }
            });
        }

        // Bound scheduled but unacknowledged blocks separately from decode.
        // Small batches may run ahead, but still get one acknowledged write each.
        let depth = (options.max_in_flight / options.checkpoint_every).clamp(1, 16);
        let (jobs, writes) = mpsc::sync_channel::<FastCommit>(depth);
        let (results, receipts) = mpsc::channel();
        scope.spawn(move || {
            for job in writes {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job.write()))
                    .unwrap_or_else(|_| {
                        Err(errc(
                            engine::codes::COMMIT_UNCERTAIN,
                            "fast sync writer panicked; reopen storage",
                        ))
                    });
                let failed = result.is_err();
                if results.send(result).is_err() || failed {
                    break;
                }
            }
        });
        let receive = || {
            receipts.recv().map_err(|_| {
                errc(
                    engine::codes::COMMIT_UNCERTAIN,
                    "fast sync writer stopped; reopen storage",
                )
            })?
        };
        let mut pending = 0;
        let mut transactions = 0;
        let mut commits = 0;
        let mut durable = None;
        let mut apply = Ok(());
        for i in 0..n {
            let result = lanes[i % workers]
                .recv()
                .map_err(|_| super::pipeline_closed())
                .and_then(|frame| cursor.apply(frame?));
            match result {
                Ok(count) => transactions += count as u64,
                Err(error) => {
                    apply = Err(error);
                    break;
                }
            }
            if (i + 1) % options.checkpoint_every != 0 && i + 1 != n && !cursor.receipt_batch_full()
            {
                continue;
            }
            // Take available receipts without making the execution thread
            // wait for I/O until the lead bound is reached.
            while pending > 0 {
                let receipt = if pending == depth {
                    receive()?
                } else {
                    match receipts.try_recv() {
                        Ok(result) => result?,
                        Err(mpsc::TryRecvError::Empty) => break,
                        Err(mpsc::TryRecvError::Disconnected) => {
                            return Err(errc(
                                engine::codes::COMMIT_UNCERTAIN,
                                "fast sync writer stopped; reopen storage",
                            ))
                        }
                    }
                };
                pending -= 1;
                published(cursor.published(receipt)?);
            }
            let job = match cursor.take_commit() {
                Ok(job) => job,
                Err(error) => {
                    apply = Err(error);
                    break;
                }
            };
            if jobs.send(job).is_err() {
                // The writer sends its original error before dropping the queue.
                apply = Err(super::pipeline_closed());
                break;
            }
            pending += 1;
            commits += 1;
        }
        // On source failure, commit the complete prefix. Never attempt
        // the next queued write after a failed or ambiguous publication.
        drop(lanes);
        drop(jobs);
        for _ in 0..pending {
            let bind = cursor.published(receive()?)?;
            published(bind);
            durable = Some(bind);
        }
        apply?;
        Ok(FastSyncReport {
            durable: durable.ok_or_else(super::pipeline_closed)?,
            blocks: n as u64,
            transactions,
            commits,
        })
    })
}
