//! Recheck pool entries after a head change and remove only current entries.

use chain::{ChainConfig, HeadPosition, TrialOutcome};
use sys::{errc, Rerr, Ret};
use txpool::TxGroupId;

use super::NodeTransactions;
use crate::network::ExtensionObject;

const MAINTENANCE_PAGE: usize = 64;

impl<C: ChainConfig, X: ExtensionObject> NodeTransactions<C, X> {
    /// Process each checkpointed epoch once, with bounded confirmation pages.
    pub fn maintain(&self, now: u64) -> Rerr {
        let _maintenance = self
            .maintenance
            .lock()
            .map_err(|_| errc("node_pool_maintenance", "maintenance lock poisoned"))?;
        let writer = self.chain.writer()?;
        let current = writer.checkpointed_head_position()?;
        let previous = self.maintained.latest();
        if previous.is_some_and(|previous| previous.head_epoch >= current.head_epoch) {
            return Ok(());
        }
        if self.pool.is_empty()? {
            drop(writer);
            self.maintained.publish(current);
            return Ok(());
        }
        drop(writer);
        let mut after = None;
        loop {
            let page = self.pool.page(after, MAINTENANCE_PAGE)?;
            if page.is_empty() {
                break;
            }
            let ids: Vec<_> = page.iter().map(|entry| entry.id()).collect();
            let confirmed = self.chain.reader().confirmed_transactions(&ids)?;
            if confirmed.position() != current {
                return Ok(());
            }
            let writer = self.chain.writer()?;
            if writer.checkpointed_head_position()? != current {
                return Ok(());
            }
            let versions: Vec<_> = page
                .iter()
                .filter(|entry| confirmed.result.contains(&entry.id()))
                .map(|entry| (entry.id(), entry.hash()))
                .collect();
            self.pool.remove_if_current(&versions)?;
            after = ids.last().copied();
            if page.len() < MAINTENANCE_PAGE {
                break;
            }
        }
        for group in self.pool.groups() {
            if self.pool.count(group.id)? == 0 {
                continue;
            }
            if self
                .policy
                .recheck_interval(group.id)
                .is_some_and(|interval| {
                    interval != 0
                        && (current.parent.height % interval == 0
                            || previous.is_some_and(|previous| {
                                previous.parent.height / interval
                                    != current.parent.height / interval
                                    || previous.parent.height == current.parent.height
                            }))
                })
            {
                if !self.recheck(group.id, group.max_transactions, current, now)? {
                    return Ok(());
                }
            }
            if self.policy.should_prune(group.id, previous, current) {
                let entries = self.pool.candidates(group.id, group.max_transactions)?;
                if entries.is_empty() {
                    continue;
                }
                let removed = self.policy.prune(group.id, current, &entries)?;
                let writer = self.chain.writer()?;
                if writer.checkpointed_head_position()? != current {
                    return Ok(());
                }
                self.pool.remove_if_current(&removed)?;
            }
        }
        let writer = self.chain.writer()?;
        if writer.checkpointed_head_position()? == current {
            drop(writer);
            self.maintained.publish(current);
        }
        Ok(())
    }

    fn recheck(
        &self,
        group: TxGroupId,
        limit: usize,
        current: HeadPosition,
        now: u64,
    ) -> Ret<bool> {
        let entries = self.pool.candidates(group, limit)?;
        if entries.is_empty() {
            return Ok(true);
        }
        let mut rejected = Vec::new();
        let head =
            self.chain
                .reader()
                .with_head_trial(self.policy.trial_author(), now, |draft| {
                    for entry in &entries {
                        if let TrialOutcome::Rejected(_) = draft.try_ref(entry)? {
                            if !self.policy.can_remove_after_recheck(entry) {
                                break;
                            }
                            rejected.push((entry.id(), entry.hash()));
                        }
                    }
                    Ok(())
                })?;
        if head.position() != current {
            return Ok(false);
        }
        let writer = self.chain.writer()?;
        if writer.checkpointed_head_position()? != current {
            return Ok(false);
        }
        self.pool.remove_if_current(&rejected)?;
        Ok(true)
    }
}
