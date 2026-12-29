//! Execute a block on an immutable parent and return a candidate state version.
//! The caller decides whether and when to commit it.
//!
//! 1. Implement [`EngineConfig`] in the host for block hashing, chain identity and parameters.
//!    With `execute`, `ExecutionConfig` also selects the execution policy and transaction extension.
//! 2. Open `Engine` on a [`storage::Storage`] backend. The engine checks the
//!    execution configuration and store identity before accepting work.
//! 3. Use a `Trial` to test pending transactions, or `Engine::execute_block`
//!    to produce a child snapshot, version step and optional receipts.
//! 4. Publish an ordered batch through [`storage`]. Outstanding [`state`]
//!    snapshots keep their pinned generation across commits.
//!
//! Fork choice, admission, peer traffic and time sources belong to the caller.

#![forbid(unsafe_code)]

mod commit;
#[doc(hidden)]
pub use commit::COMMIT_BASE_STATE_CLONES;

pub mod cap;
pub mod codes;
pub mod config;
pub mod genesis;
mod stable_index;
pub mod state;
pub mod storage;
pub use stable_index::stable_hash_at;

#[cfg(feature = "execute")]
mod context;
#[cfg(feature = "execute")]
pub mod engine;
#[cfg(feature = "execute")]
pub mod fast_sync;
#[cfg(feature = "execute")]
pub mod overlay;
#[cfg(feature = "execute")]
mod persistence;
pub mod receipts;
#[cfg(feature = "execute")]
pub mod simulation;

#[cfg(feature = "execute")]
pub use config::ExecutionConfig;
pub use config::{BlockHasher, EngineConfig};
#[cfg(feature = "execute")]
pub use engine::{Engine, RecoveryState, SharedStableBlock, StableBlock, Trial, TrialOutcome};
#[cfg(feature = "execute")]
pub use overlay::TxOutcome;

pub mod memstore;
pub mod persist_map;
