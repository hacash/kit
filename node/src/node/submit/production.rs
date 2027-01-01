//! Capture a production parent and submit locally produced blocks against it.

use super::{LocalChain, Node, NodeConfig};
use crate::network::{BlockAnnouncements, ExtensionObject};
use crate::production::{Announcement, ProductionOutcome};
use chain::{ChainConfig, HeadPosition, NetworkBlock, SubmitOutcome};
use std::sync::TryLockError;
use sys::{errc, Ret};

impl<N, C, X> Node<N>
where
    N: NodeConfig<Chain = LocalChain<C, X>>,
    C: ChainConfig + 'static,
    X: ExtensionObject,
{
    /// Try to capture the production anchor without waiting for a live writer.
    /// The returned position still has to be checked again when submitting.
    pub fn production_parent(&self) -> Ret<Option<HeadPosition>> {
        match self.chain.writer.try_lock() {
            Ok(chain) => {
                let parent = chain.checkpointed_head_position()?;
                if !self.status_at(parent)?.production_allowed {
                    return Ok(None);
                }
                Ok(Some(parent))
            }
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Poisoned(_)) => {
                Err(errc("node_chain_writer", "chain writer lock poisoned"))
            }
        }
    }

    /// Submit a sealed result of local production against its original head.
    /// The writer checks the anchor and performs the strict Chain submission
    /// together. Notification, maintenance and relay run after releasing it.
    pub fn submit_produced_block(
        &self,
        parent: HeadPosition,
        block: NetworkBlock<C>,
        now: u64,
        network: Option<&BlockAnnouncements<LocalChain<C, X>>>,
    ) -> Ret<ProductionOutcome> {
        let _hold = self.chain.hold_write()?;
        let height = block.bind().height;
        let result = self.submit_produced(parent, block, now, network);
        if let Err(error) = &result {
            self.report_runtime_error(error);
            self.report_block_error(height, error);
        }
        result
    }

    fn submit_produced(
        &self,
        parent: HeadPosition,
        block: NetworkBlock<C>,
        now: u64,
        network: Option<&BlockAnnouncements<LocalChain<C, X>>>,
    ) -> Ret<ProductionOutcome> {
        let bind = block.bind();
        if block.parent_hash() != parent.parent.block_hash
            || parent.parent.height.checked_add(1) != Some(bind.height)
        {
            return Err(errc(
                "node_production_parent",
                "produced block does not extend its template parent",
            ));
        }
        let head = {
            let mut chain = match self.chain.writer.try_lock() {
                Ok(chain) => chain,
                Err(TryLockError::WouldBlock) => return Ok(ProductionOutcome::Busy),
                Err(TryLockError::Poisoned(_)) => {
                    return Err(errc("node_chain_writer", "chain writer lock poisoned"));
                }
            };
            let current = chain.checkpointed_head_position()?;
            if chain.known_block(bind)? {
                return Ok(ProductionOutcome::AlreadyKnown(bind));
            }
            // A competing tip can win between issuing work and receiving it.
            // Older stable ancestors are indexed but no longer executable.
            if parent != current
                && (parent.parent.height < chain.stable()?.height
                    || !chain.known_block(parent.parent)?)
            {
                return Ok(ProductionOutcome::Stale {
                    expected: parent,
                    current,
                });
            }
            if !self.status_at(current)?.production_allowed {
                return Ok(ProductionOutcome::Busy);
            }
            match chain.submit_network_block(&block, now)? {
                SubmitOutcome::Deferred(admission) => {
                    self.defer_announcement(admission.id, block, network);
                    return Ok(ProductionOutcome::Deferred(admission));
                }
                SubmitOutcome::AlreadyKnown(known) => {
                    return Ok(ProductionOutcome::AlreadyKnown(known));
                }
                SubmitOutcome::Connected(_) => chain.checkpointed_head_position()?,
            }
        };
        self.head_updated(now, true);
        if head.parent != bind {
            return Ok(ProductionOutcome::SideBranch { block: bind, head });
        }
        let announcement = network.map_or(Announcement::NoNetwork, |network| {
            network.enqueue(&self.instance, block)
        });
        Ok(ProductionOutcome::Canonical {
            block: bind,
            head,
            announcement,
        })
    }
}
