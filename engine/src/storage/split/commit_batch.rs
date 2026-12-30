//! Validate the batch and publish state after the corresponding block and receipt writes.

use std::collections::BTreeMap;
use std::sync::Arc;

use field::Hash;
use sys::{errc, Rerr, Ret};

use super::{
    corrupt, encode_manifest, key_with, Rows, SplitSnapshot, SplitStorage, COVERAGE, MANIFEST,
    META, STATE, UNSEALED,
};
use crate::state::{Checkpoint, ParentBind, StateSnapshot, VersionStep};
use crate::storage::kv_block::checked::CommitScope;
use crate::storage::receipts::{collect_receipts, Coverage};
use crate::storage::{uncertain, BodyTicket, DBWrite, SharedStorageBatch};
use crate::{codes, commit};

impl SplitStorage {
    pub(super) fn publish<V: AsRef<[u8]>>(
        &self,
        frozen: &mut bool,
        checkpoint: Checkpoint,
        marker: Arc<[u8]>,
        rows: Rows<V>,
        prune_before: Option<u64>,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        let manifest = encode_manifest(&checkpoint, &marker);
        let writes: Vec<_> = rows
            .iter()
            .map(|(key, value)| DBWrite {
                key,
                value: value.as_ref().map(AsRef::as_ref),
            })
            .chain(std::iter::once(DBWrite {
                key: MANIFEST,
                value: Some(&manifest),
            }))
            .chain(self.state.flush_interval().map(|_| DBWrite {
                key: UNSEALED,
                value: Some(&[]),
            }))
            .collect();
        let publish = || {
            self.state.write_sync(&writes)?;
            let db = self.state.snapshot()?;
            if db.get(MANIFEST)?.as_deref() != Some(manifest.as_slice()) {
                return Err(corrupt(
                    "state database snapshot does not contain the published manifest",
                ));
            }
            Ok(db)
        };
        let db = publish().map_err(|error| {
            *frozen = true;
            uncertain("state database publish", error)
        })?;
        let next = Arc::new(SplitSnapshot {
            db,
            coverage: Default::default(),
            owner: Arc::clone(&self.owner),
            checkpoint,
            marker,
        });
        // Exclude receipt readers only for publication followed by automatic
        // pruning. Never expose the new checkpoint with an obsolete prune floor.
        let prune = self.receipts.as_deref().zip(prune_before);
        let _view = prune.map(|_| {
            let mut view = self.receipt_view.write().unwrap_or_else(|e| e.into_inner());
            // Invalidate before the first deletion, including partial failures.
            view.floor.take();
            view
        });
        *self.published.write().expect("split publication lock") = Some(Arc::clone(&next));
        if let Some((store, before)) = prune {
            store.prune_before(before).map_err(|error| {
                *frozen = true;
                uncertain("receipt pruning after state publication", error)
            })?;
        }
        Ok(next)
    }

    pub(super) fn write_bodies(
        &self,
        frozen: &mut bool,
        bodies: &[(u64, Hash, &[u8])],
        canonical: Option<(ParentBind, &[(u64, Hash)], bool)>,
    ) -> Rerr {
        if bodies.is_empty() && canonical.is_none() {
            return Ok(());
        }
        if bodies
            .iter()
            .any(|(height, _, data)| *height == 0 || data.is_empty())
        {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "block body has zero height or empty bytes",
            ));
        }
        let result = match canonical {
            Some((base, path, truncate)) => self
                .block
                .write_canonical_sync(bodies, base, path, truncate),
            None => self.block.write_sync(bodies),
        };
        result.map_err(|error| {
            // These classifications guarantee validation rejected the write.
            if error.is(codes::COMMIT_REJECTED) || error.is(codes::STORAGE_CORRUPT) {
                return error;
            }
            *frozen = true;
            if error.is(codes::COMMIT_UNCERTAIN) {
                error
            } else {
                uncertain("block database write", error)
            }
        })
    }
}
impl SplitStorage {
    pub(super) fn commit_inner(
        &self,
        base: &dyn StateSnapshot,
        batch: SharedStorageBatch,
        tickets: &[BodyTicket],
        canonical: Option<&[(u64, Hash)]>,
        replay: bool,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        let mut frozen = self.writer()?;
        let current = self.current().ok_or_else(|| {
            errc(
                codes::COMMIT_BASE_STALE,
                "commit into an uninitialized store",
            )
        })?;
        if self.pinned(base).is_err() {
            return Err(errc(
                codes::COMMIT_BASE_STALE,
                "commit base belongs to a different store",
            ));
        }
        let checkpoint = commit::next_checkpoint(&current.checkpoint, base, &batch)?;
        let bodies: Vec<_> = batch
            .bodies
            .iter()
            .map(|(height, hash, data)| (*height, *hash, data.as_ref()))
            .collect();
        let supplied: BTreeMap<_, _> = bodies
            .iter()
            .map(|(height, hash, _)| (*hash, *height))
            .collect();
        let mut loaded = tickets.iter().peekable();
        let mut stored = 0;
        let mut checked = None;
        for (index, step) in batch.steps.iter().enumerate() {
            let height = current.checkpoint.height() + index as u64 + 1;
            let hash = step.block_hash();
            let height_matches = match supplied.get(&hash) {
                Some(stored) => *stored == height,
                None if loaded
                    .next_if(|t| {
                        Arc::ptr_eq(&t.owner, &self.owner) && t.height == height && t.hash == hash
                    })
                    .is_some() =>
                {
                    stored += 1;
                    true
                }
                None => {
                    checked.get_or_insert_with(|| CommitScope::enter(self.block.as_ref()));
                    self.block
                        .get_shared(&hash)?
                        .is_some_and(|(stored, bytes)| stored == height && !bytes.is_empty())
                }
            };
            if !height_matches {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    format!("missing block body at height {height}"),
                ));
            }
        }
        if loaded.next().is_some() {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "unexpected stored body ticket",
            ));
        }
        let base_bind = base.bind();
        let stable_path: Vec<_> = batch
            .steps
            .iter()
            .enumerate()
            .map(|(index, step)| (base_bind.height + index as u64 + 1, step.block_hash()))
            .collect();
        let selection = match canonical {
            Some(path) => {
                if !path.starts_with(&stable_path) {
                    return Err(errc(
                        codes::COMMIT_REJECTED,
                        "canonical path does not include stable steps",
                    ));
                }
                Some((base_bind, path, true))
            }
            None if !stable_path.is_empty() && (!replay || stored != stable_path.len()) => {
                Some((base_bind, stable_path.as_slice(), !replay))
            }
            None => None,
        };
        let records = collect_receipts(self.receipt_config.clone(), base_bind.height, &batch.steps)
            .map_err(|error| {
                *frozen = true;
                error
            })?;
        let mut coverage = Coverage::decode(current.db.get(COVERAGE)?)?;
        self.write_bodies(&mut frozen, &bodies, selection)?;
        drop(checked);
        if !records.is_empty() {
            let store = self.receipts.as_ref().expect("configured receipt store");
            store.write_receipts(&records).map_err(|error| {
                *frozen = true;
                let mut failed = errc(
                    codes::COMMIT_FAILED,
                    format!("receipt database write: {error}; reopen storage"),
                );
                if error.is_fatal() {
                    failed.code = error.code;
                    failed.origin = error.origin;
                }
                failed
            })?;
            for (height, _) in &records {
                coverage.append(*height);
            }
        }
        let encoded_coverage = (!records.is_empty()).then(|| coverage.encode());
        let extra =
            batch.meta_puts.len() + batch.meta_dels.len() + usize::from(encoded_coverage.is_some());
        let mut rows = state_rows(&batch.steps, extra);
        rows.extend(
            batch
                .meta_puts
                .iter()
                .map(|(key, value)| (key_with(META, key), Some(value.as_slice()))),
        );
        rows.extend(
            batch
                .meta_dels
                .iter()
                .map(|key| (key_with(META, key), None)),
        );
        let marker = batch
            .state_marker
            .map(|marker| Arc::from(marker.marker))
            .unwrap_or_else(|| Arc::clone(&current.marker));
        if let Some(encoded) = encoded_coverage.as_deref() {
            rows.push((COVERAGE.to_vec(), Some(encoded)));
        }
        // Buffered stores enforce the read floor immediately but cannot delete
        // rows needed by the previous on-disk checkpoint until the barrier.
        let prune_before = self
            .prune_floor(checkpoint.height())
            .filter(|_| self.state.flush_interval().is_none());
        self.publish(&mut frozen, checkpoint, marker, rows, prune_before)
    }
}

// A single frozen delta is already sorted. Across steps, merge in order so
// only the last value (including a tombstone) for each key is published.
fn state_rows(steps: &[VersionStep], extra: usize) -> Rows<&[u8]> {
    if let [step] = steps {
        let changes = step.delta().changes();
        let mut rows = Vec::with_capacity(changes.len() + extra);
        rows.extend(
            changes
                .iter()
                .map(|(k, v)| (key_with(STATE, k), v.as_deref())),
        );
        return rows;
    }
    let mut merged = BTreeMap::new();
    for step in steps {
        merged.extend(step.delta().changes());
    }
    let mut rows = Vec::with_capacity(merged.len() + extra);
    rows.extend(
        merged
            .into_iter()
            .map(|(k, v)| (key_with(STATE, k), v.as_deref())),
    );
    rows
}
