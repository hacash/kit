//! Recover missing parents and retry orphaned blocks in parent-first order.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;

use chain::{ParentBind, SubmitOutcome};
use field::Hash;

use super::{Inbound, Incoming, Router, ORPHAN_LIMIT};
use crate::network::{BlockObject, NetworkChain, Notice, SourceId};
use crate::{unix_now as now, NodeConfig};

// Retain only the decoded message. Inbound capacity and transport leases
// must be released before requesting an ancestor.
struct Orphan<C: NetworkChain + ?Sized> {
    message: Arc<Notice<C>>,
}

pub(super) struct Orphans<C: NetworkChain + ?Sized> {
    by_parent: BTreeMap<Hash, Vec<Orphan<C>>>,
    order: VecDeque<(Hash, Hash)>,
    hashes: HashSet<Hash>,
    bytes: usize,
    max_bytes: usize,
}

impl<C: NetworkChain + ?Sized> Orphans<C> {
    pub(super) fn new(max_bytes: usize) -> Self {
        Self {
            by_parent: BTreeMap::new(),
            order: VecDeque::new(),
            hashes: HashSet::new(),
            bytes: 0,
            max_bytes,
        }
    }

    fn insert(&mut self, message: Arc<Notice<C>>) {
        let Notice::Block(block) = message.as_ref() else {
            unreachable!()
        };
        let hash = block.bind().block_hash;
        let parent = block.parent_hash();
        let size = block.original_len();
        if size > self.max_bytes || !self.hashes.insert(hash) {
            return;
        }
        while self.order.len() >= ORPHAN_LIMIT || size > self.max_bytes - self.bytes {
            if let Some((old_parent, old_hash)) = self.order.pop_front() {
                self.hashes.remove(&old_hash);
                if let Some(group) = self.by_parent.get_mut(&old_parent) {
                    group.retain(|orphan| {
                        if orphan.hash() == old_hash {
                            self.bytes -= orphan.block().original_len();
                            false
                        } else {
                            true
                        }
                    });
                    if group.is_empty() {
                        self.by_parent.remove(&old_parent);
                    }
                }
            }
        }
        self.bytes += size;
        self.order.push_back((parent, hash));
        self.by_parent
            .entry(parent)
            .or_default()
            .push(Orphan { message });
    }

    fn take_parent(&mut self, parent: Hash) -> Vec<Orphan<C>> {
        let group = self.by_parent.remove(&parent).unwrap_or_default();
        if !group.is_empty() {
            for orphan in &group {
                self.bytes -= orphan.block().original_len();
                self.hashes.remove(&orphan.hash());
            }
            self.order.retain(|(key, _)| *key != parent);
        }
        group
    }
}

impl<C: NetworkChain + ?Sized> Orphan<C> {
    fn block(&self) -> &C::BlockRef {
        let Notice::Block(block) = self.message.as_ref() else {
            unreachable!()
        };
        block
    }

    fn hash(&self) -> Hash {
        self.block().bind().block_hash
    }
}

impl<N: NodeConfig> Router<'_, N>
where
    N::Chain: NetworkChain,
{
    pub(super) fn announce_block(&mut self, source: SourceId, inbound: Inbound<N::Chain>) {
        let Incoming::Notice(message) = &inbound.message else {
            unreachable!()
        };
        let Notice::Block(block) = message.as_ref() else {
            unreachable!()
        };
        let bind = block.bind();
        let target = self.node.download_target(bind.height);
        if target < bind.height || self.height_limited() {
            return;
        }
        self.await_event = false;
        let message = message.clone();
        // A live announcement can race the last response for an older tip.
        // Save it under the orphan budget and retry after ordered apply.
        if self.sync.is_some() {
            drop(inbound);
            self.hold_announcement(source, message, bind.height);
            return;
        }
        match self.node.chain().submit_network_block(block, now()) {
            Ok(SubmitOutcome::Connected(_)) => {
                self.broadcast(Arc::clone(&message));
                self.retry_children(bind.block_hash);
            }
            Ok(SubmitOutcome::AlreadyKnown(_)) => self.retry_children(bind.block_hash),
            Ok(SubmitOutcome::Deferred(d)) => sys::display::warning(format_args!(
                "[Block] Deferred {}: {}",
                block.bind().height,
                d.reason
            )),
            Err(error) if error.is("chain_parent_missing") => {
                drop(inbound);
                self.hold_announcement(source, message, bind.height);
            }
            Err(error) => {
                self.node.report_runtime_error(&error);
                self.node.report_block_error(block.bind().height, &error);
            }
        }
    }

    fn hold_announcement(&mut self, source: SourceId, message: Arc<Notice<N::Chain>>, height: u64) {
        self.orphans.insert(message);
        self.orphan_check_pending = true;
        let local = self
            .head_changes
            .as_ref()
            .and_then(crate::HeadChanges::latest)
            .map(|head| head.parent.height)
            .or_else(|| self.read(self.node.chain().head()).map(|head| head.height));
        if local.is_some_and(|known| height > known) {
            self.start_sync(source, height);
        }
    }

    // Replay every branch waiting for this parent, including descendants
    // connected by the replay itself. A failed sibling does not stop others.
    pub(super) fn retry_children(&mut self, parent: Hash) {
        let mut ready = VecDeque::from([parent]);
        while let Some(parent) = ready.pop_front() {
            for orphan in self.orphans.take_parent(parent) {
                if self.height_limited() {
                    return;
                }
                self.retry_orphan(orphan, &mut ready);
            }
        }
    }

    fn retry_orphan(&mut self, orphan: Orphan<N::Chain>, ready: &mut VecDeque<Hash>) {
        let block = orphan.block();
        let hash = block.bind().block_hash;
        match self.node.chain().submit_network_block(block, now()) {
            Ok(SubmitOutcome::Connected(_)) => {
                self.head_update_pending = true;
                self.broadcast(orphan.message);
                ready.push_back(hash);
            }
            Ok(SubmitOutcome::AlreadyKnown(_)) => ready.push_back(hash),
            Ok(SubmitOutcome::Deferred(d)) => sys::display::warning(format_args!(
                "[Block] Deferred {}: {}",
                block.bind().height,
                d.reason
            )),
            Err(error) if error.is("chain_parent_missing") => {
                self.orphans.insert(orphan.message);
            }
            Err(error) => {
                self.node.report_runtime_error(&error);
                self.node.report_block_error(block.bind().height, &error);
            }
        }
    }

    pub(super) fn check_orphans(&mut self) {
        if self.busy() || self.sync.is_some() {
            return;
        }
        if self.height_limited() {
            self.orphans = Orphans::new(self.inbox.options.max_orphan_bytes);
            self.orphan_check_pending = false;
            return;
        }
        if !std::mem::take(&mut self.orphan_check_pending) {
            return;
        }
        // Maintenance and sync batches may connect a parent on a side branch.
        let parents: Vec<_> = self
            .orphans
            .by_parent
            .values()
            .filter_map(|group| {
                let block = group.first()?.block();
                Some(ParentBind {
                    height: block.bind().height.checked_sub(1)?,
                    block_hash: block.parent_hash(),
                })
            })
            .collect();
        for parent in parents {
            if self
                .read(self.node.chain().known_network_block(parent))
                .unwrap_or(false)
            {
                self.retry_children(parent.block_hash);
            }
        }
    }
}
