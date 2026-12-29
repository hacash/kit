//! Read state and history at one captured head, with publication checks before
//! returning.

use super::{ChainBlock, ChainConfig, ChainReader, HeadTrial};
use crate::fork_tree::HeadPosition;
use ::engine::overlay::SnapshotReader;
use base::consensus::BlockHistory;
use base::corestate::CoreStateRead;
use base::state::StateRead;
use base::types::BlockHeader;
use field::Hash;
use sys::Ret;

impl<C: ChainConfig> ChainReader<C> {
    /// Inspect one captured canonical state without holding the writer or
    /// the tree lock. Publish the result only after this function succeeds.
    pub fn with_head_state<T>(
        &self,
        read: impl FnOnce(HeadPosition, &dyn StateRead) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.live()?.read_head(|head| {
            let position = head.head_position();
            let snapshot = SnapshotReader::new(
                head.snapshot(),
                self.codec.engine.decode_context(),
            );
            Ok(HeadTrial {
                parent: position.parent,
                head_epoch: position.head_epoch,
                result: read(position, &snapshot)?,
            })
        })
    }

    /// Inspect ONE captured canonical view: the verified head position, the
    /// view's state and typed blocks read from the same head. The block
    /// callback returns `None` above the view tip and reports storage
    /// failures like [Self::block]. Consumers needing a candidate height
    /// from state and its block from one view (transaction lookups) must
    /// use this instead of separate reads.
    pub fn with_head_view<T>(
        &self,
        read: impl FnOnce(
            HeadPosition,
            &dyn StateRead,
            &mut dyn FnMut(u64) -> Ret<Option<ChainBlock<C>>>,
        ) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.live()?.read_head(|head| {
            let position = head.head_position();
            let snapshot = SnapshotReader::new(
                head.snapshot(),
                self.codec.engine.decode_context(),
            );
            let mut block = |height: u64| head.typed_block_at_height(height);
            Ok(HeadTrial {
                parent: position.parent,
                head_epoch: position.head_epoch,
                result: read(position, &snapshot, &mut block)?,
            })
        })
    }

    /// Inspect a canonical parent and its captured branch history. The
    /// callback runs outside the chain writer and tree locks.
    pub fn with_head_history<T>(
        &self,
        read: impl FnOnce(HeadPosition, &BlockHeader, &dyn BlockHistory) -> Ret<T>,
    ) -> Ret<HeadTrial<T>> {
        self.live()?.read_head(|head| {
            let position = head.head_position();
            Ok(HeadTrial {
                parent: position.parent,
                head_epoch: position.head_epoch,
                result: read(position, head.header(), &head.history())?,
            })
        })
    }

    /// Find the supplied transaction IDs in the current canonical
    /// state. A connected side branch leaves this result unchanged.
    pub fn confirmed_transactions(&self, tx_ids: &[Hash]) -> Ret<HeadTrial<Vec<Hash>>> {
        self.with_head_state(|_, state| {
            let state = CoreStateRead::wrap(state);
            let mut confirmed = Vec::new();
            for tx_id in tx_ids {
                if state.tx_exist(tx_id)?.is_some() {
                    confirmed.push(*tx_id);
                }
            }
            Ok(confirmed)
        })
    }
}
