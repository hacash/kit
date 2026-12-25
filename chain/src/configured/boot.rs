use ::engine::cap::TrustedLinearSource;
use ::engine::storage::{BootStore, Storage};
use ::engine::RecoveryState;

use super::*;
use crate::sync::{fast_sync_with_progress, FastBody, SyncOptions};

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
            if let Finality::External(anchor) = finality {
                let tip = stored_tip.unwrap_or(0);
                let root = chain.engine.durable_snapshot().bind();
                if anchor.height < root.height
                    || anchor.height > options.height_max.unwrap_or(tip).min(tip)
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
            let target = options.height_max.map_or(tip, |limit| tip.min(limit));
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
        match attempt() {
            Err(error) if error.is(::engine::codes::STATE_CORRUPT) => {
                check_stopping(&stopping)?;
                store.quarantine(version)?;
                attempt()
            }
            result => result,
        }
    }

    fn boot_canonical(
        &mut self,
        tip: u64,
        confirmed: u64,
        stopping: &(impl Fn() -> bool + Sync),
        rewind: Option<&dyn BootStore>,
        notify: &impl Fn(RecoveryProgress),
    ) -> Rerr {
        let engine = Arc::clone(&self.engine);
        let storage = engine.storage();
        let durable = engine.durable_snapshot();
        let root = durable.bind();
        let genesis = engine.identity().1;
        if root.height > tip
            || canonical_hash(storage.as_ref(), genesis, root.height)? != root.block_hash
        {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "state root is outside the stored canonical history",
            ));
        }
        let tip_hash = canonical_hash(storage.as_ref(), genesis, tip)?;
        let recovery = engine.recovery_at(durable.as_ref())?;
        let marker = if recovery.marker.is_empty() && recovery.blocks.is_empty() {
            None
        } else {
            let marker = RecoveryMarker::decode(&recovery.marker, recovery.blocks.len())
                .map_err(recovery_error)?;
            if marker.checkpoint.height < root.height
                || (marker.checkpoint.height == root.height
                    && marker.checkpoint.block_hash != root.block_hash)
                || marker
                    .validations
                    .iter()
                    .any(|(_, validation_root)| *validation_root > root.height)
                || recovery.blocks.iter().collect::<HashSet<_>>().len() != recovery.blocks.len()
            {
                return Err(recovery_error(invalid_marker()));
            }
            Some(marker)
        };
        let current = marker.as_ref().map_or(tip == root.height, |marker| {
            marker.checkpoint.height == tip && marker.checkpoint.block_hash == tip_hash
        });
        let phase = if root.height == 0 && !current {
            RecoveryPhase::Rebuild
        } else {
            RecoveryPhase::Replay
        };
        let report = |height| {
            notify(RecoveryProgress {
                phase,
                start: root.height,
                height,
                target: tip,
            })
        };
        if root.height < tip {
            report(root.height);
        }
        if current && rewind.is_none() {
            self.restore(true, stopping, &report)
                .map_err(recovery_error)?;
            self.verify_canonical_tail(tip, stopping)?;
            self.report_limit(tip);
            return Ok(());
        }

        // The block index was published before the state checkpoint, or this
        // state version is new. Resume from the last durable state boundary.
        if marker.is_some() {
            engine.record_recoverable(durable.as_ref(), &RecoveryState::default())?;
        }
        let stable_target = root.height.max(confirmed);
        replay_prefix(&engine, stable_target, stopping, &report)?;
        self.restore(false, stopping, &|_| {})
            .map_err(recovery_error)?;
        let tree = self.live()?.clone();
        let stable = tree.positions().stable.height;
        let now = unix_now();
        for height in stable + 1..=tip {
            check_stopping(stopping)?;
            let hash = canonical_hash(storage.as_ref(), genesis, height)?;
            let block = engine
                .read_block(&hash)?
                .filter(|block| block.header().height == height)
                .ok_or_else(|| {
                    errc(
                        ::engine::codes::STORAGE_CORRUPT,
                        format!("missing canonical block at height {height}"),
                    )
                })?;
            // Previously accepted canonical bodies are historical inputs. The
            // tail gets full execution preparation, without live admission.
            self.connect(
                &tree,
                AdmissionBlock::unbound(block),
                now,
                ConnectMode::Recover {
                    root: stable,
                    replay: true,
                },
            )?;
            report(height);
        }
        if let Some(marker) = marker.filter(|_| rewind.is_none()) {
            // Restore surviving branches from the old checkpoint. Branches
            // below the newly stable path no longer belong to the tree.
            for (hash, (time, validation_root)) in recovery.blocks.iter().zip(marker.validations) {
                check_stopping(stopping)?;
                if tree.find(hash).is_some() || validation_root > stable {
                    continue;
                }
                let Some(block) = optional_side(engine.read_block(hash))?.flatten() else {
                    continue;
                };
                if self.check_height(block.header().height).is_err() {
                    continue;
                }
                if block.header().height > stable && tree.find(&block.header().prev_hash).is_some()
                {
                    optional_side(self.connect(
                        &tree,
                        AdmissionBlock::unbound(block),
                        time,
                        ConnectMode::Recover {
                            root: validation_root,
                            replay: false,
                        },
                    ))?;
                }
            }
        }
        self.select_head(&tip_hash)?;
        self.verify_canonical_tail(tip, stopping)?;
        check_stopping(stopping)?;
        if let Some(store) = rewind {
            store.discard_side_hints()?;
        }
        self.save_checkpoint()?;
        if stable == tip {
            self.report_limit(tip);
        }
        Ok(())
    }

    fn verify_canonical_tail(&self, tip: u64, stopping: &impl Fn() -> bool) -> Rerr {
        let tree = self.live()?;
        let positions = tree.positions();
        if positions.head.height != tip {
            return Err(errc(
                ::engine::codes::STORAGE_CORRUPT,
                "recovered head disagrees with canonical cursor",
            ));
        }
        let branch = tree.capture(None)?;
        let history = branch.history(&self.engine, positions.stable.height);
        for height in positions.stable.height + 1..=tip {
            check_stopping(stopping)?;
            let expected = canonical_hash(
                self.engine.storage().as_ref(),
                self.engine.identity().1,
                height,
            )?;
            if history.block_at_height(height)?.map(|block| block.hash()) != Some(expected) {
                return Err(errc(
                    ::engine::codes::STORAGE_CORRUPT,
                    format!("recovered branch disagrees with canonical index at height {height}"),
                ));
            }
        }
        Ok(())
    }

    fn restore_legacy_sides(
        &self,
        store: &dyn BootStore,
        stopping: &impl Fn() -> bool,
    ) -> Ret<bool> {
        let tree = self.live()?;
        let stable = tree.positions().stable.height;
        let hints = match store.side_hashes() {
            Ok(hints) => hints,
            Err(error) => {
                sys::notice!("[Chain] cannot read legacy side hints: {error}");
                return Ok(false);
            }
        };
        let mut candidates = Vec::new();
        let mut seen = HashSet::new();
        for hash in hints {
            check_stopping(stopping)?;
            if tree.find(&hash).is_some() || !seen.insert(hash) {
                continue;
            }
            if let Some(block) = optional_side(self.engine.read_block(&hash))?.flatten() {
                if block.header().height > stable
                    && self.check_height(block.header().height).is_ok()
                {
                    candidates.push(block);
                }
            }
        }
        candidates.sort_unstable_by_key(|block| (block.header().height, block.hash()));
        let mut restored = false;
        let now = unix_now();
        for block in candidates {
            check_stopping(stopping)?;
            if tree.find(&block.header().prev_hash).is_some()
                && optional_side(self.connect(
                    tree,
                    AdmissionBlock::unbound(block),
                    now,
                    ConnectMode::Recover {
                        root: stable,
                        replay: false,
                    },
                ))?
                .is_some()
            {
                restored = true;
            }
        }
        tree.enforce_side_capacity();
        Ok(restored)
    }
}

fn optional_side<T>(result: Ret<T>) -> Ret<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error)
            if error.is_fatal()
                || error.is(codes::STORAGE_READ_FAILED)
                || error.is(codes::STATE_DECODE_FAILED)
                || error.is(::engine::codes::STATE_CORRUPT) =>
        {
            Err(error)
        }
        Err(error) => {
            sys::notice!("[Chain] skipping side recovery entry: {error}");
            Ok(None)
        }
    }
}

fn recovery_error(error: sys::Error) -> sys::Error {
    if error.is("chain_invalid_recovery") {
        errc(::engine::codes::STATE_CORRUPT, error.msg)
    } else {
        error
    }
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn replay_prefix<K: ExecutionConfig>(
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
        let report = fast_sync_with_progress(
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

fn canonical_hash(storage: &dyn Storage, genesis: Hash, height: u64) -> Ret<Hash> {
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
