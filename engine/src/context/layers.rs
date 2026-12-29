//! Buffer AST writes above the open transaction scope and merge or discard them by depth.

use base::state::{MemDB as _, MemKV, StateLayer, StateRead};
use sys::{codes, errc, Rerr, Ret};

use crate::state::StateOverlay;

/// Each AST scope buffers writes above the transaction's block overlay.
pub struct TxLayers {
    policy: chain_policy::ChainPolicy,
    pub(super) overlay: Option<Box<dyn StateOverlay>>,
    /// Open AST sub-scopes above the overlay. Empty at the tx top level.
    pub(super) scopes: Vec<MemKV>,
}

impl TxLayers {
    /// New per-tx state owning `overlay` (with the driver's tx scope
    /// already open on it). The overlay comes back out via
    /// the transaction context.
    pub(crate) fn new(overlay: Box<dyn StateOverlay>, ctx: chain_policy::DecodeContext) -> Self {
        TxLayers {
            policy: ctx.address_policy.clone(),
            overlay: Some(overlay),
            scopes: Vec::new(),
        }
    }

    /// Push an AST sub-scope; returns the depth token (the number of scopes
    /// below it — a stale token is
    /// an error on commit/rollback).
    pub(super) fn push_scope(&mut self) -> u64 {
        let token = self.scopes.len() as u64;
        self.scopes.push(MemKV::new());
        token
    }

    /// Merge scopes down to `token` (parent depth count): each merge flushes
    /// the top scope into its parent scope, or into the overlay when it is
    /// the outermost scope. Stale tokens (above the current stack) error.
    pub(super) fn commit_scopes_to(&mut self, token: u64) -> Rerr {
        if token as usize > self.scopes.len() {
            return Err(errc(
                codes::INVALID_FORMAT,
                format!(
                    "overlay token {token} is above the current depth {}",
                    self.scopes.len()
                ),
            ));
        }
        while self.scopes.len() as u64 > token {
            self.commit_top_scope()?;
        }
        Ok(())
    }

    /// Discard scopes down to `token`. Stale tokens error.
    pub(super) fn discard_scopes_to(&mut self, token: u64) -> Rerr {
        if token as usize > self.scopes.len() {
            return Err(errc(
                codes::INVALID_FORMAT,
                format!(
                    "overlay token {token} is above the current depth {}",
                    self.scopes.len()
                ),
            ));
        }
        while self.scopes.len() as u64 > token {
            self.scopes.pop();
        }
        Ok(())
    }

    /// Merge the top scope into its parent scope, or flush it into the
    /// overlay when it is the outermost scope.
    pub(super) fn commit_top_scope(&mut self) -> Rerr {
        let top = self.scopes.pop().ok_or_else(|| {
            errc(
                codes::INVALID_FORMAT,
                "no overlay above the open scope to commit",
            )
        })?;
        match self.scopes.last_mut() {
            Some(parent) => {
                absorb_kv(parent, &top);
                Ok(())
            }
            None => {
                let overlay = self.overlay.as_mut().ok_or_else(|| {
                    errc(codes::INVALID_FORMAT, "tx state has no executing overlay")
                })?;
                flush_kv(overlay.as_mut(), &top);
                Ok(())
            }
        }
    }
}

impl StateRead for TxLayers {
    fn decode_context(&self) -> chain_policy::DecodeContext<'_> {
        self.policy.context()
    }
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        for scope in self.scopes.iter().rev() {
            match scope.get(key) {
                Some(Some(v)) => return Ok(Some(v.clone())),
                // Tombstone: the delete shadows every older layer including
                // the overlay (base MemKV discipline).
                Some(None) => return Ok(None),
                None => continue,
            }
        }
        self.overlay
            .as_ref()
            .ok_or_else(|| errc(codes::INVALID_FORMAT, "tx state has no executing overlay"))?
            .get(key)
    }
}

impl StateLayer for TxLayers {
    fn set(&mut self, key: &[u8], val: Vec<u8>) {
        match self.scopes.last_mut() {
            Some(top) => top.put(key.to_vec(), val),
            None => {
                if let Some(overlay) = self.overlay.as_mut() {
                    overlay.set(key, val);
                }
            }
        }
    }

    fn del(&mut self, key: &[u8]) {
        match self.scopes.last_mut() {
            Some(top) => top.del(key.to_vec()),
            None => {
                if let Some(overlay) = self.overlay.as_mut() {
                    overlay.del(key);
                }
            }
        }
    }
}

/// Merge `top` into `parent` (newer entries win, tombstones carry).
fn absorb_kv(parent: &mut MemKV, top: &MemKV) {
    top.for_each(&mut |k, v| match v {
        Some(val) => parent.put(k.to_vec(), val.to_vec()),
        None => parent.del(k.to_vec()),
    });
}

/// Flush a scope into the overlay (set/del per entry; tombstones delete).
fn flush_kv(overlay: &mut dyn StateOverlay, kv: &MemKV) {
    kv.for_each(&mut |k, v| match v {
        Some(val) => overlay.set(k, val.to_vec()),
        None => overlay.del(k),
    });
}
