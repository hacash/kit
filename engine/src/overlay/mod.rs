//! State adapters and per-transaction execution.

use std::sync::Arc;

use base::state::{StateLayer, StateRead};
use sys::Ret;

use crate::state::{StateOverlay, StateRead as EngineStateRead, StateSnapshot};

mod transaction;
pub use transaction::TxOutcome;
pub(crate) use transaction::{execute_tx_on_overlay, open_tx_scope, TxExecution};

/// Mutable facade over the executing block overlay implementing base's
/// `StateRead` + `StateLayer` (the driver's balance settlement and the
/// chain extension read and write the block scope through it).
pub struct BlockOverlayWrite<'a> {
    policy: chain_policy::ChainPolicy,
    overlay: &'a mut dyn StateOverlay,
}

impl<'a> BlockOverlayWrite<'a> {
    /// Facade over an overlay reference.
    pub fn new(overlay: &'a mut dyn StateOverlay, ctx: chain_policy::DecodeContext) -> Self {
        BlockOverlayWrite {
            overlay,
            policy: ctx.address_policy.clone(),
        }
    }
}

impl StateRead for BlockOverlayWrite<'_> {
    fn decode_context(&self) -> chain_policy::DecodeContext<'_> {
        self.policy.context()
    }
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        EngineStateRead::get(self.overlay, key)
    }
}

impl StateLayer for BlockOverlayWrite<'_> {
    fn set(&mut self, key: &[u8], val: Vec<u8>) {
        StateOverlay::set(self.overlay, key, val);
    }
    fn del(&mut self, key: &[u8]) {
        StateOverlay::del(self.overlay, key);
    }
}

/// Read-only facade over a frozen snapshot implementing base's `StateRead`.
pub struct SnapshotReader {
    policy: chain_policy::ChainPolicy,
    snapshot: Arc<dyn StateSnapshot>,
}

impl SnapshotReader {
    /// Facade over a snapshot handle.
    pub fn new(snapshot: Arc<dyn StateSnapshot>, ctx: chain_policy::DecodeContext) -> Self {
        Self {
            snapshot,
            policy: ctx.address_policy.clone(),
        }
    }
}

impl StateRead for SnapshotReader {
    fn decode_context(&self) -> chain_policy::DecodeContext<'_> {
        self.policy.context()
    }
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        EngineStateRead::get(self.snapshot.as_ref(), key)
    }
}
