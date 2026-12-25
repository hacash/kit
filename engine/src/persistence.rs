//! Engine entries for durable state and replayable block bodies.

use std::collections::BTreeSet;
use std::sync::Arc;

use base::BlockRefOf;
use field::Hash;
use sys::{errc, Bytes, Rerr, Ret};

use crate::codes;
use crate::kit::{BlockHasher, ExecutionConfig};
use crate::stable_index::{decode_hash, height_key, stable_hash_at};
use crate::state::{ParentBind, StateSnapshot, VersionStep};
use crate::storage::{CommitMeta, SharedStorageBatch};
use crate::Engine;

pub(crate) const RECOVERY: &[u8] = b"_engine.recovery.v1";

/// An executed block selected for the stable prefix.
pub struct StableBlockData<B> {
    pub step: VersionStep,
    /// Full wire body. `None` uses the body already saved under the step hash.
    pub body: Option<B>,
}

/// An executed stable block with an optional owned vector for its wire body.
pub type StableBlock = StableBlockData<Vec<u8>>;
/// An executed stable block that can retain the existing wire buffer.
pub type SharedStableBlock = StableBlockData<Bytes>;

impl From<StableBlock> for SharedStableBlock {
    fn from(block: StableBlock) -> Self {
        Self {
            step: block.step,
            body: block.body.map(Bytes::from_vec),
        }
    }
}

/// Replay inputs above the durable checkpoint and the caller's own metadata.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryState {
    /// Prewritten block hashes in parent-before-child replay order.
    pub blocks: Vec<Hash>,
    /// Opaque caller data saved alongside the replay inputs.
    pub marker: Vec<u8>,
}

impl<K: ExecutionConfig> Engine<K> {
    /// Save a block body by hash. This operation leaves the durable
    /// checkpoint, stable index and recovery record unchanged.
    pub fn prewrite_block(&self, block: &BlockRefOf<K>) -> Rerr {
        let (height, hash, bytes) = Self::checked_prewrite(block)?;
        self.storage().put_body_shared(height, &hash, bytes)
    }

    /// Read a block body by hash, including prewritten bodies. The caller
    /// decides branch membership. Genesis is returned from the configuration.
    pub fn read_block(&self, hash: &Hash) -> Ret<Option<BlockRefOf<K>>> {
        if *hash == self.identity().1 {
            return self.genesis_block().map(Some);
        }
        self.storage()
            .read_body_shared(hash)?
            .map(|bytes| self.decode_persisted(hash, bytes))
            .transpose()
    }

    /// Read the stable block hash at a height. A legacy checkpoint can
    /// identify its own block even when its earlier heights were unindexed.
    pub fn stable_hash(&self, height: u64) -> Ret<Option<Hash>> {
        let snapshot = self.durable_snapshot();
        self.stable_hash_at(snapshot.as_ref(), height)
    }

    /// Read a stable index from the same generation as a captured state.
    pub fn stable_hash_at(&self, snapshot: &dyn StateSnapshot, height: u64) -> Ret<Option<Hash>> {
        stable_hash_at(self.storage().as_ref(), snapshot, self.identity().1, height)
    }

    /// Read the last published recovery record. A fresh or legacy store
    /// starts with no recorded replay inputs.
    pub fn recovery(&self) -> Ret<RecoveryState> {
        let snapshot = self.durable_snapshot();
        self.recovery_at(snapshot.as_ref())
    }

    /// Read the recovery record published with a captured state.
    pub fn recovery_at(&self, snapshot: &dyn StateSnapshot) -> Ret<RecoveryState> {
        let Some(raw) = self.storage().read_meta_at(snapshot, RECOVERY)? else {
            return Ok(RecoveryState::default());
        };
        let corrupt = || errc(codes::STATE_CORRUPT, "malformed engine recovery record");
        let count = u32::from_be_bytes(
            raw.get(..4)
                .ok_or_else(corrupt)?
                .try_into()
                .expect("four-byte recovery header"),
        ) as usize;
        let hash_bytes = count
            .checked_mul(32)
            .and_then(|len| len.checked_add(4))
            .and_then(|end| raw.get(4..end))
            .ok_or_else(corrupt)?;
        let blocks = hash_bytes
            .chunks_exact(32)
            .map(|bytes| decode_hash(bytes).map_err(|_| corrupt()))
            .collect::<Ret<Vec<_>>>()?;
        Ok(RecoveryState {
            blocks,
            marker: raw[4 + hash_bytes.len()..].to_vec(),
        })
    }

    /// Replace the checkpoint's replay record. All listed bodies must have
    /// been saved already. Returns the new durable generation of the same
    /// state version. The caller supplies replay order and membership.
    /// On `COMMIT_UNCERTAIN`, reopen the store before another write.
    pub fn record_recoverable(
        &self,
        base: &dyn StateSnapshot,
        recovery: &RecoveryState,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_with_recovery_shared_bodies(base, Vec::new(), recovery, std::iter::empty())
    }

    /// Publish a consecutive range of executed blocks from the current
    /// durable checkpoint, along with stable height indices and the new
    /// replay record. Bodies are written before the generation that
    /// references them, so a rejected or failed commit can leave unindexed
    /// bodies behind. On `COMMIT_UNCERTAIN`, reopen storage and reconcile
    /// the checkpoint and replay record before attempting another write.
    pub fn commit_stable(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<StableBlock>,
        recovery: &RecoveryState,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_stable_shared(
            base,
            blocks.into_iter().map(SharedStableBlock::from).collect(),
            recovery,
        )
    }

    /// Publish stable blocks while retaining the original body buffers.
    pub fn commit_stable_shared(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<SharedStableBlock>,
        recovery: &RecoveryState,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        if blocks.is_empty() {
            return Err(errc(codes::COMMIT_REJECTED, "empty stable block range"));
        }
        self.commit_with_recovery_shared_bodies(base, blocks, recovery, std::iter::empty())
    }

    /// Publish stable steps and the recovery record together, with one batch
    /// of their new bodies. The Chain supplies already validated replay
    /// inputs, including those whose stable parent did not advance.
    pub fn commit_with_recovery_bodies<'a>(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<StableBlock>,
        recovery: &RecoveryState,
        replay: impl IntoIterator<Item = &'a BlockRefOf<K>>,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_with_recovery_shared_bodies(
            base,
            blocks.into_iter().map(SharedStableBlock::from).collect(),
            recovery,
            replay,
        )
    }

    /// Publish stable steps and the recovery record using shared wire buffers.
    pub fn commit_with_recovery_shared_bodies<'a>(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<SharedStableBlock>,
        recovery: &RecoveryState,
        replay: impl IntoIterator<Item = &'a BlockRefOf<K>>,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_recovery(base, blocks, recovery, replay, None)
    }

    pub fn commit_canonical_shared<'a>(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<SharedStableBlock>,
        recovery: &RecoveryState,
        replay: impl IntoIterator<Item = &'a BlockRefOf<K>>,
        canonical: &[(u64, Hash)],
    ) -> Ret<Arc<dyn StateSnapshot>> {
        self.commit_recovery(base, blocks, recovery, replay, Some(canonical))
    }

    fn commit_recovery<'a>(
        &self,
        base: &dyn StateSnapshot,
        blocks: Vec<SharedStableBlock>,
        recovery: &RecoveryState,
        replay: impl IntoIterator<Item = &'a BlockRefOf<K>>,
        canonical: Option<&[(u64, Hash)]>,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        let mut bind = base.bind();
        let mut parent = base.id();
        let mut steps = Vec::with_capacity(blocks.len());
        let mut bodies = Vec::new();
        let indexed = self.storage().canonical_tip()?.is_some();
        let mut index = Vec::new();
        let mut stable = BTreeSet::new();
        for SharedStableBlock { step, body } in blocks {
            let hash = step.block_hash();
            if step.parent() != parent || !stable.insert(hash) {
                return Err(errc(
                    codes::COMMIT_STEP_MALFORMED,
                    "stable blocks must have consecutive versions and distinct hashes",
                ));
            }
            let decoded = match &body {
                Some(bytes) => self.decode_checked(&hash, bytes.clone()).map_err(|err| {
                    errc(
                        codes::COMMIT_REJECTED,
                        format!("supplied block body: {err}"),
                    )
                })?,
                None => self.read_block(&hash)?.ok_or_else(|| {
                    errc(
                        codes::COMMIT_REJECTED,
                        "missing prewritten stable block body",
                    )
                })?,
            };
            let header = &decoded.block().header;
            if bind.height.checked_add(1) != Some(header.height)
                || bind.block_hash != header.prev_hash
            {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    "stable block body does not extend the preceding block",
                ));
            }
            bind = ParentBind {
                height: header.height,
                block_hash: hash,
            };
            if let Some(bytes) = body {
                bodies.push((bind.height, hash, bytes));
            }
            if !indexed {
                index.push((height_key(bind.height), hash.as_bytes().to_vec()));
            }
            parent = step.child();
            steps.push(step);
        }
        let mut supplied = BTreeSet::new();
        for block in replay {
            let (height, hash, bytes) = Self::checked_prewrite(block)?;
            if !supplied.insert(hash) {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    "duplicate supplied recovery block",
                ));
            }
            bodies.push((height, hash, bytes));
        }
        let mut batch = self.recovery_batch(bind, recovery, &stable, &supplied)?;
        if let Some(path) = canonical {
            let mut height = base.bind().height;
            let mut hashes = BTreeSet::new();
            let recoverable: BTreeSet<_> = recovery.blocks.iter().copied().collect();
            for (position, &(next, hash)) in path.iter().enumerate() {
                if height.checked_add(1) != Some(next)
                    || !hashes.insert(hash)
                    || (position < steps.len() && steps[position].block_hash() != hash)
                    || (position >= steps.len() && !recoverable.contains(&hash))
                {
                    return Err(errc(codes::COMMIT_REJECTED, "invalid canonical block path"));
                }
                height = next;
            }
            if path.len() < steps.len() {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    "canonical path omits stable blocks",
                ));
            }
        }
        batch.steps = steps;
        batch.bodies = bodies;
        batch.meta_puts.extend(index);
        match canonical {
            Some(path) => self.storage().commit_canonical_shared(base, batch, path),
            None => self.storage().commit_batch_shared(base, batch),
        }
    }

    fn recovery_batch(
        &self,
        bind: ParentBind,
        recovery: &RecoveryState,
        stable: &BTreeSet<Hash>,
        supplied: &BTreeSet<Hash>,
    ) -> Ret<SharedStorageBatch> {
        let count = u32::try_from(recovery.blocks.len())
            .map_err(|_| errc(codes::COMMIT_REJECTED, "too many recovery block references"))?;
        let mut bytes = count.to_be_bytes().to_vec();
        let mut seen = BTreeSet::new();
        for hash in &recovery.blocks {
            if *hash == self.identity().1
                || *hash == bind.block_hash
                || stable.contains(hash)
                || !seen.insert(*hash)
            {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    "recovery references must be distinct and exclude the newly stable blocks",
                ));
            }
            if !supplied.contains(hash) && !self.storage().contains_body(hash)? {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    "missing prewritten recovery block body",
                ));
            }
            bytes.extend_from_slice(hash.as_ref());
        }
        if !supplied.is_subset(&seen) {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "unexpected supplied recovery block",
            ));
        }
        bytes.extend_from_slice(&recovery.marker);
        Ok(SharedStorageBatch {
            steps: Vec::new(),
            bodies: Vec::new(),
            meta_puts: vec![(RECOVERY.to_vec(), bytes)],
            meta_dels: Vec::new(),
            state_marker: Some(CommitMeta {
                height: bind.height,
                hash: bind.block_hash,
                marker: recovery.marker.clone(),
            }),
        })
    }

    fn checked_prewrite(block: &BlockRefOf<K>) -> Ret<(u64, Hash, Bytes)> {
        let header = &block.block().header;
        let hash = block.hash();
        if header.height == 0 {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "genesis block must not be stored as a body",
            ));
        }
        if (K::Hasher::HASH)(header.height, &header.encode_intro()) != hash {
            return Err(errc(
                codes::IDENTITY_MISMATCH,
                "block hash does not match the configured hasher",
            ));
        }
        Ok((header.height, hash, block.bytes()))
    }

    fn decode_persisted(&self, hash: &Hash, bytes: Bytes) -> Ret<BlockRefOf<K>> {
        self.decode_checked(hash, bytes)
            .map_err(|err| errc(codes::STORAGE_CORRUPT, format!("stored block body: {err}")))
    }

    fn decode_checked(&self, hash: &Hash, bytes: Bytes) -> Ret<BlockRefOf<K>> {
        let block = BlockRefOf::<K>::decode_exact_owned(bytes, K::Hasher::HASH)?;
        if block.hash() != *hash || block.block().header.height == 0 {
            return Err(errc(
                codes::IDENTITY_MISMATCH,
                "block body does not match its non-genesis hash",
            ));
        }
        Ok(block)
    }
}
