//! Choose a head from connected branches and look up its confirmation ancestor.

use super::{Chain, ChainConfig};
use crate::fork_tree::ForkCandidate;
use ::engine::state::ParentBind;
use field::Hash;
use sys::Ret;

impl<C: ChainConfig> Chain<C> {
    /// Select the greatest stored branch score, retaining the current head on ties.
    pub fn select_best(&mut self) -> Ret<ParentBind> {
        let tree = self.live()?;
        let head = tree.select_best()?;
        tree.enforce_side_capacity();
        Ok(head)
    }

    /// Apply a policy decision using the current head and connected candidates.
    pub fn reselect(
        &mut self,
        select: impl FnOnce(ParentBind, &[ForkCandidate]) -> Ret<Hash>,
    ) -> Ret<ParentBind> {
        let tree = self.live()?;
        tree.ensure_ready()?;
        let head = tree.positions().head;
        let head = tree.select_head(&select(head, &tree.candidates())?)?;
        tree.enforce_side_capacity();
        Ok(head)
    }

    /// Apply a policy's explicit head hash. Only branches above stable are eligible.
    pub fn select_head(&mut self, hash: &Hash) -> Ret<ParentBind> {
        let tree = self.live()?;
        let head = tree.select_head(hash)?;
        tree.enforce_side_capacity();
        Ok(head)
    }

    /// The current head ancestor selected by a fixed-depth confirmation rule.
    pub fn window_stable(&self, window: u64) -> Ret<Option<ParentBind>> {
        self.live()?.window_stable(window)
    }
}
