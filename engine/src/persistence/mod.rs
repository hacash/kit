//! Engine entries for durable state and replayable block bodies.

mod publish;
mod recovery;

use base::BlockRefOf;
use field::Hash;
use sys::{errc, Bytes, Rerr, Ret};

use crate::codes;
use crate::config::{BlockHasher, ExecutionConfig};
use crate::stable_index::stable_hash_at;
use crate::state::{StateSnapshot, VersionStep};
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

    pub(super) fn checked_prewrite(block: &BlockRefOf<K>) -> Ret<(u64, Hash, Bytes)> {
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
        let block = BlockRefOf::<K>::decode_exact_owned(
            bytes,
            K::Hasher::HASH,
            self.address_policy().context(),
        )?;
        if block.hash() != *hash || block.block().header.height == 0 {
            return Err(errc(
                codes::IDENTITY_MISMATCH,
                "block body does not match its non-genesis hash",
            ));
        }
        Ok(block)
    }
}
