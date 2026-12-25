//! Stable classes for errors returned from live chain reads.

pub const HEIGHT_LIMIT: &str = "chain_height_limit";
pub const BOOT_CANCELLED: &str = "chain_boot_cancelled";

/// The canonical tip changed during the read.
pub const READ_HEAD_CHANGED: &str = "chain_read_head_changed";
/// The requested branch is no longer connected to the live tree.
pub const READ_BRANCH_DISCONNECTED: &str = "chain_read_branch_disconnected";
/// The durable state changed during the read.
pub const READ_ROOT_CHANGED: &str = "chain_read_root_changed";
/// A relevant storage publication is in progress.
pub const READ_PUBLISHING: &str = "chain_read_publishing";
/// A canonical commit failed and the engine needs recovery.
pub const READ_PUBLICATION_FAILED: &str = "chain_read_publication_failed";

/// Runtime failures that must stop live processing for recovery.
#[cfg(feature = "execute")]
pub fn is_runtime_error(error: &sys::Error) -> bool {
    use engine::codes::*;
    error.is_fatal()
        || [
            COMMIT_REJECTED,
            COMMIT_FAILED,
            COMMIT_UNCERTAIN,
            STORAGE_CORRUPT,
            STATE_CORRUPT,
            COMMIT_BASE_STALE,
            COMMIT_STEP_MALFORMED,
            BUDGET_INVARIANT,
            READ_PUBLICATION_FAILED,
            "chain_commit_mismatch",
            "chain_sync_stopped",
        ]
        .iter()
        .any(|code| error.is(code))
}

/// A read raced another canonical selection or durable publication.
pub fn is_read_race(error: &sys::Error) -> bool {
    [
        READ_HEAD_CHANGED,
        READ_BRANCH_DISCONNECTED,
        READ_ROOT_CHANGED,
        READ_PUBLISHING,
    ]
    .iter()
    .any(|code| error.is(code))
}
