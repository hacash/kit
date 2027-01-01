//! Select finality, check the durable anchor and orchestrate startup or rebuilding.

use std::sync::Arc;

use ::engine::cap::TrustedLinearSource;
use ::engine::state::ParentBind;
use ::engine::storage::{BootStore, Storage};
use ::engine::{Engine, ExecutionConfig};
use field::Hash;
use sys::{errc, Rerr, Ret};

use super::recovery::recovery_error;
use super::{Chain, ChainConfig, ChainOptions};
use crate::sync::{fast_sync_segment, FastBody, SyncOptions};

/// Fixed-depth chains derive stability from height. External chains supply
/// the last verified, locally applied anchor from their settlement history
/// on every boot, including reconstruction into an empty state version.
#[derive(Clone, Copy, Debug)]
pub enum Finality {
    Window(u64),
    External(ParentBind),
}

impl From<u64> for Finality {
    fn from(window: u64) -> Self {
        Self::Window(window)
    }
}

const REPLAY_SEGMENT: u64 = 4096;

/// Canonical recovery work, delivered on the boot caller's thread.
/// Heights describe completed work, not a promise that startup succeeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryPhase {
    Rebuild,
    Replay,
    Receipts,
    Rewind,
}

#[derive(Clone, Copy, Debug)]
pub struct RecoveryProgress {
    pub phase: RecoveryPhase,
    /// Height already available when this phase began.
    pub start: u64,
    pub height: u64,
    pub target: u64,
}

impl<C: ChainConfig> Chain<C> {
    /// Rebuild stable receipts using a disposable state store and the
    /// existing canonical block archive.
    pub fn rebuild_receipts(
        store: &dyn BootStore,
        version: u32,
        config: impl Fn() -> C::Engine,
        stopping: impl Fn() -> bool + Sync,
        notify: impl Fn(RecoveryProgress),
    ) -> Rerr {
        check_stopping(&stopping)?;
        store.rebuild_receipts(version, &mut |storage, target| {
            check_stopping(&stopping)?;
            let engine = Engine::open(config(), storage)?;
            let start = engine.durable_snapshot().bind().height;
            let report = |height| {
                notify(RecoveryProgress {
                    phase: RecoveryPhase::Receipts,
                    start,
                    height,
                    target,
                })
            };
            report(start);
            replay_prefix(&engine, target, &stopping, &report)?;
            check_stopping(&stopping)
        })
    }

    /// Open the selected state version and recover the canonical block index.
    /// An explicitly corrupt state store may be quarantined once. Block and
    /// I/O errors still fail startup without moving the state directory.
    pub fn boot(
        store: &dyn BootStore,
        version: u32,
        config: impl Fn() -> C::Engine,
        validator: C::Validator,
        admission: C::Admission,
        choice: C::Choice,
        finality: impl Into<Finality>,
        stopping: impl Fn() -> bool + Sync,
    ) -> Ret<Self>
    where
        C::Validator: Clone,
        C::Admission: Clone,
        C::Choice: Clone,
    {
        Self::boot_with_options(
            store,
            version,
            config,
            validator,
            admission,
            choice,
            finality,
            stopping,
            ChainOptions::default(),
            |_| {},
        )
    }

    pub fn boot_with_options(
        store: &dyn BootStore,
        version: u32,
        config: impl Fn() -> C::Engine,
        validator: C::Validator,
        admission: C::Admission,
        choice: C::Choice,
        finality: impl Into<Finality>,
        stopping: impl Fn() -> bool + Sync,
        options: ChainOptions,
        notify: impl Fn(RecoveryProgress),
    ) -> Ret<Self>
    where
        C::Validator: Clone,
        C::Admission: Clone,
        C::Choice: Clone,
    {
        let finality = finality.into();
        let open = || -> Ret<Self> {
            check_stopping(&stopping)?;
            let engine = Engine::open(config(), store.open(version)?)?;
            check_stopping(&stopping)?;
            let mut chain = Self::new(engine, validator.clone(), admission.clone(), choice.clone());
            if let Finality::Window(window) = finality {
                chain = chain.with_confirmation_window(window);
            }
            chain.options = options;
            Ok(chain)
        };
        let attempt = || -> Ret<Self> {
            let mut chain = open()?;
            let stored_tip = chain.engine.storage().canonical_tip()?;
            let limit = options.rewind_to.or(options.height_max);
            if let Some(target) = options.rewind_to {
                if stored_tip.is_none_or(|tip| target > tip) {
                    return Err(errc(
                        "chain_rewind_target",
                        "rewind target exceeds the stored chain height",
                    ));
                }
            } else if let (Some(tip), Some(max)) = (stored_tip, limit) {
                if tip > max {
                    return Err(errc("chain_height_limit", format!(
                        "stored height {tip} exceeds [chain].height_max={max}. Raise or remove the limit, or explicitly run --rewind-to {max} offline."
                    )));
                }
            }
            if let Finality::External(anchor) = finality {
                let tip = stored_tip.unwrap_or(0);
                let root = chain.engine.durable_snapshot().bind();
                if anchor.height < root.height
                    || anchor.height > limit.unwrap_or(tip).min(tip)
                    || canonical_hash(
                        chain.engine.storage().as_ref(),
                        chain.engine.identity().1,
                        anchor.height,
                    )? != anchor.block_hash
                {
                    return Err(errc(
                        "chain_invalid_stable",
                        "external anchor conflicts with local history",
                    ));
                }
            }
            let Some(tip) = stored_tip else {
                chain
                    .restore(false, &stopping, &|_| {})
                    .map_err(recovery_error)?;
                check_stopping(&stopping)?;
                return Ok(chain);
            };
            let target = options.rewind_to.unwrap_or(tip);
            if target < tip {
                notify(RecoveryProgress {
                    phase: RecoveryPhase::Rewind,
                    start: tip,
                    height: tip,
                    target,
                });
                canonical_hash(
                    chain.engine.storage().as_ref(),
                    chain.engine.identity().1,
                    target,
                )?;
                let root = chain.engine.durable_snapshot().bind().height;
                if root > target {
                    // Release all state snapshots before moving the state and VM log stores.
                    drop(chain);
                    check_stopping(&stopping)?;

                    store.quarantine(version)?;
                    chain = open()?;
                }
            }
            chain.boot_canonical(
                target,
                match finality {
                    Finality::Window(window) => target.saturating_sub(window),
                    Finality::External(anchor) => anchor.height,
                },
                &stopping,
                (target < tip).then_some(store),
                &notify,
            )?;
            // A normal restart may have a newer settlement signal than the checkpoint.
            if let Finality::External(anchor) = finality {
                chain.confirm_external(anchor)?;
            }
            if target == tip && chain.restore_legacy_sides(store, &stopping)? {
                check_stopping(&stopping)?;
                chain.save_checkpoint()?;
            }
            chain.live()?.refresh_stats(true);
            check_stopping(&stopping)?;
            Ok(chain)
        };
        let chain = match attempt() {
            Err(error) if error.is(::engine::codes::STATE_CORRUPT) => {
                check_stopping(&stopping)?;
                store.quarantine(version)?;
                attempt()
            }
            result => result,
        }?;
        chain.flush()?;
        Ok(chain)
    }
}

pub(super) fn replay_prefix<K: ExecutionConfig>(
    engine: &Arc<Engine<K>>,
    target: u64,
    stopping: &(impl Fn() -> bool + Sync),
    report_height: &impl Fn(u64),
) -> Rerr {
    let (chain_id, genesis) = engine.identity();
    loop {
        check_stopping(stopping)?;
        let height = engine.durable_snapshot().bind().height;
        if height >= target {
            return Ok(());
        }
        let end = target.min(height.saturating_add(REPLAY_SEGMENT));
        let hashes = (height + 1..=end)
            .map(|height| {
                check_stopping(stopping)?;
                canonical_hash(engine.storage().as_ref(), genesis, height)
            })
            .collect::<Ret<Vec<_>>>()?;
        let source = TrustedLinearSource::covering(chain_id, genesis, height + 1, hashes.into())?;
        let report = fast_sync_segment(
            engine,
            source,
            SyncOptions::default(),
            |_, _| {
                check_stopping(stopping)?;
                Ok(FastBody::Stored)
            },
            |bind| report_height(bind.height),
        )?;
        if report.durable.height != end {
            return Err(errc(
                ::engine::codes::COMMIT_REJECTED,
                "canonical replay did not reach its segment end",
            ));
        }
    }
}

pub(super) fn canonical_hash(storage: &dyn Storage, genesis: Hash, height: u64) -> Ret<Hash> {
    if height == 0 {
        return Ok(genesis);
    }
    storage.canonical_hash(height)?.ok_or_else(|| {
        errc(
            ::engine::codes::STORAGE_CORRUPT,
            format!("missing canonical index at height {height}"),
        )
    })
}

pub(super) fn check_stopping(stopping: &impl Fn() -> bool) -> Rerr {
    if stopping() {
        return Err(errc(crate::codes::BOOT_CANCELLED, "chain boot cancelled"));
    }
    Ok(())
}
