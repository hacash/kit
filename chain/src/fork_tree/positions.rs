//! Read the canonical tip, checkpoint and stable block together with the head epoch.

use super::ForkTree;
use crate::codes::READ_PUBLISHING;
use engine::state::ParentBind;
use engine::ExecutionConfig;
use sys::{errc, Ret};

/// Hash-bound positions of the live and persistent views.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChainPositions {
    pub head: ParentBind,
    pub checkpoint: ParentBind,
    pub stable: ParentBind,
    pub head_epoch: u64,
}

/// Canonical tip and its selection epoch. Returning to an earlier tip
/// advances the epoch even when the height and hash match an older read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadPosition {
    pub parent: ParentBind,
    pub head_epoch: u64,
}

impl<E: ExecutionConfig> ForkTree<E> {
    pub fn positions(&self) -> ChainPositions {
        let inner = self.lock();
        ChainPositions {
            head: inner.head.bind(),
            checkpoint: inner.checkpoint,
            stable: inner.root.bind(),
            head_epoch: inner.head_epoch,
        }
    }

    pub(crate) fn head_position(&self) -> Ret<HeadPosition> {
        let inner = self.lock();
        inner.ensure_ready()?;
        Ok(HeadPosition {
            parent: inner.head.bind(),
            head_epoch: inner.head_epoch,
        })
    }

    pub(crate) fn checkpointed_head_position(&self) -> Ret<HeadPosition> {
        let inner = self.lock();
        inner.ensure_ready()?;
        let parent = inner.head.bind();
        if parent != inner.checkpoint {
            return Err(errc(
                READ_PUBLISHING,
                "canonical head checkpoint is pending",
            ));
        }
        Ok(HeadPosition {
            parent,
            head_epoch: inner.head_epoch,
        })
    }
}
