//! Engine error classes (stable classification codes; messages are
//! diagnostics only and must never be used for cross-layer decisions).

pub use sys::kv::codes::{COMMIT_FAILED, COMMIT_REJECTED, COMMIT_UNCERTAIN, STORAGE_CORRUPT};

pub const STATE_CORRUPT: &str = "engine_state_corrupt";
/// The commit `base` is not the current durable snapshot (stale handle).
pub const COMMIT_BASE_STALE: &str = "engine_commit_base_stale";
/// A `VersionStep` chain is malformed (gap / reorder / forged child id).
pub const COMMIT_STEP_MALFORMED: &str = "engine_commit_step_malformed";
/// The store's permanent identity (chain_id + genesis hash) does not match
/// the configuration supplied when opening the engine.
pub const IDENTITY_MISMATCH: &str = "engine_identity_mismatch";
/// A trust credential does not cover the block being executed, does not
/// belong to this engine, or is otherwise invalid.
pub const TRUST_CRED_INVALID: &str = "engine_trust_cred_invalid";
/// Genesis state rows failed validation.
pub const GENESIS_INVALID: &str = "engine_genesis_invalid";
/// The store already carries a committed genesis; re-initializing is a no-op
/// error path used only when identity also differs.
pub const ALREADY_INITIALIZED: &str = "engine_already_initialized";
/// A transaction trial was invalidated by an execution infrastructure failure.
pub const TRIAL_UNAVAILABLE: &str = "engine_trial_unavailable";
