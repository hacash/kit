//! Connect blocks through weak parents and owned children. Walk from a tip to a root or
//! enumerate all descendants.

use crate::codes::READ_BRANCH_DISCONNECTED;
use base::consensus::ForkChoiceKey;
use base::types::BlockView;
use base::{BlockRefOf, ProtocolTypes};
use engine::state::{ParentBind, SnapshotId, StateSnapshot, VersionStep};
use std::sync::{Arc, Mutex, Weak};
use sys::errc;

pub(super) type Chunk<E> = Arc<BlockChunk<E>>;

pub(crate) struct BlockChunk<E: ProtocolTypes> {
    pub(crate) block: BlockRefOf<E>,
    pub(crate) score: ForkChoiceKey,
    pub(crate) step: Option<VersionStep>,
    pub(crate) validation_time: u64,
    pub(crate) validation_root: u64,
    pub(super) order: u64,
    pub(super) parent: Weak<BlockChunk<E>>,
    pub(super) children: Mutex<Vec<Chunk<E>>>,
}

impl<E: ProtocolTypes> BlockChunk<E> {
    pub(crate) fn bind(&self) -> ParentBind {
        ParentBind {
            height: self.block.header().height,
            block_hash: self.block.hash(),
        }
    }

    pub(crate) fn snapshot_id(&self, durable: &dyn StateSnapshot) -> SnapshotId {
        self.step
            .as_ref()
            .map_or_else(|| durable.id(), VersionStep::child)
    }
}

pub(super) fn descendants<E: ProtocolTypes>(root: &Chunk<E>) -> Vec<Chunk<E>> {
    let mut chunks = root.children.lock().expect("child lock poisoned").clone();
    let mut index = 0;
    while let Some(chunk) = chunks.get(index) {
        let children = chunk.children.lock().expect("child lock poisoned").clone();
        chunks.extend(children);
        index += 1;
    }
    chunks
}

pub(super) fn ancestry<E: ProtocolTypes>(
    mut tip: Chunk<E>,
    root: &Chunk<E>,
) -> Option<Vec<Chunk<E>>> {
    let mut ancestors = Vec::new();
    while tip.bind().height >= root.bind().height {
        ancestors.push(Arc::clone(&tip));
        if Arc::ptr_eq(&tip, root) {
            return Some(ancestors);
        }
        tip = tip.parent.upgrade()?;
    }
    None
}

pub(super) fn disconnected() -> sys::Error {
    errc(
        READ_BRANCH_DISCONNECTED,
        "requested branch is disconnected from the live tree",
    )
}
