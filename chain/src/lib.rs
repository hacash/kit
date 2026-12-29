#![forbid(unsafe_code)]

//! Validate blocks against one parent branch, attach candidates and publish a canonical checkpoint.
//!
//! Start with [`BlockValidator`] for deterministic rules and [`AdmissionHooks`]
//! for local policy. With `execute`, `ChainConfig` selects both and the fork
//! choice. The live `Chain` serializes writes. `ChainReader` pins a view for
//! queries or trials and detects concurrent publication.
//!
//! Follow `Chain::submit_and_checkpoint` for a live block or
//! `Chain::sync_blocks` for a stream of parent-ordered frames.

pub mod codes;

#[cfg(feature = "execute")]
mod chain;
#[cfg(feature = "execute")]
pub use chain::{
    BlockPreparer, Branch, Candidate, Chain, ChainApi, ChainBlock, ChainBlockBody, ChainCodec,
    ChainConfig, ChainOptions, ChainReader, ChainTx, Finality, HeadTrial, HistoricalMode,
    HistoricalSync, NetworkBlock, NetworkTx, PendingTrial, PreparedBlock, RecoveryPhase,
    RecoveryProgress, StableBlocks, SubmitOutcome, TxPrecheck,
};

#[cfg(feature = "execute")]
mod checkpoint_commit;
#[cfg(feature = "execute")]
pub use ::engine::{state::ParentBind, TrialOutcome, TxOutcome};
#[cfg(feature = "execute")]
pub use checkpoint_commit::{ChainCommit, CommitReceipt};
#[cfg(feature = "execute")]
pub mod fork_tree;
#[cfg(feature = "execute")]
pub use fork_tree::{
    ChainPositions, FeeSample, ForkCandidate, ForkRead, ForkTree, HeadPosition, RecentBlock,
};

#[cfg(feature = "execute")]
pub mod indexer;
#[cfg(feature = "execute")]
pub use indexer::{catch_up, Indexer};

#[cfg(feature = "execute")]
pub mod sync;
pub mod validation;

pub use validation::{
    AdmissionBlock, AdmissionDecision, AdmissionDeferral, AdmissionHooks, BlockValidation,
    BlockValidator, DeferredBatch, NoAdmission,
};
