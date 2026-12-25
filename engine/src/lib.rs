//! Engine core layer (three-layer spec: `Node -> Chain -> Engine`, phase 1
//! per `docs/ENGINE-ARCH.md`). The engine owns block/tx/action decoding with
//! a sealed hasher, transaction precheck, deterministic execution
//! over an immutable-snapshot state version model, and the generation-atomic
//! storage commit primitives.
//!
//! The engine MUST NOT know about the block tree, fork choice, canonical
//! head, consensus validation, reorg, root windows, P2P, txpool, threads,
//! Tokio or the wall clock.
//!
//! Module map (phase 1):
//! - [`state`]: immutable snapshots / writable overlays / version steps.
//! - [`storage`]: the `Storage` trait, batches and commit metadata.
//! - [`kit`]: the `EngineConfig` a chain leaf implements.
//! - `execute`-gated: [`engine`] (the `Engine<K>` entries), [`cap`]
//!   (ExecCap/trust credentials), [`overlay`] (block/tx/AST overlays),
//!   [`context`] (per-tx ledger extracted from chain's `ChainContext`),
//!   [`bridge`] (generic Ext-A host bridge), [`receipts`].

#![forbid(unsafe_code)]

mod commit;
#[doc(hidden)]
pub use commit::COMMIT_BASE_STATE_CLONES;

pub mod cap;
pub mod codes;
pub mod genesis;
pub mod kit;
mod stable_index;
pub mod state;
pub mod storage;
pub use stable_index::stable_hash_at;

#[cfg(feature = "execute")]
pub mod bridge;
#[cfg(feature = "execute")]
pub mod context;
#[cfg(feature = "execute")]
pub mod engine;
#[cfg(feature = "execute")]
pub mod fast_sync;
#[cfg(feature = "execute")]
mod persistence;
#[cfg(feature = "execute")]
pub mod overlay;
pub mod receipts;

#[cfg(feature = "execute")]
pub use engine::{
    Engine, RecoveryState, SharedStableBlock, StableBlock, Trial, TrialOutcome,
};
pub use kit::{BlockHasher, EngineConfig, EngineKit};
#[cfg(feature = "execute")]
pub use kit::{ExecutionConfig, NoContractVm, VmFactory};
#[cfg(feature = "execute")]
pub use overlay::TxOutcome;

pub mod memstore;
pub mod persist_map;
