#![forbid(unsafe_code)]

//! Block validation, admission and fork choice over a versioned engine.
//! Enable `execute` for the live Chain and its optimistic read handles.

pub mod codes;

#[cfg(feature = "execute")]
mod configured;
#[cfg(feature = "execute")]
pub use configured::{
    BlockPreparer, Branch, Candidate, Chain, ChainApi, ChainBlock, ChainBlockBody, ChainCodec,
    ChainConfig, ChainOptions, ChainReader, ChainTx, Finality, HeadTrial, HistoricalMode,
    HistoricalSync, NetworkBlock, NetworkTx, PendingTrial, PreparedBlock, RecoveryPhase,
    RecoveryProgress, StableBlocks, SubmitOutcome, TxPrecheck,
};

#[cfg(feature = "execute")]
mod configured_commit;
#[cfg(feature = "execute")]
pub use ::engine::{state::ParentBind, TrialOutcome, TxOutcome};
#[cfg(feature = "execute")]
pub use configured_commit::{ChainCommit, CommitReceipt};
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
