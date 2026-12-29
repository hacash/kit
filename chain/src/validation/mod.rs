//! Consensus determines validity. Local admission decides when to connect a valid block.

mod block;
mod validator;
pub use block::BlockValidation;
pub use validator::BlockValidator;

mod admission;
mod deferred;
pub use admission::AdmissionHooks;
pub use deferred::{
    AdmissionBlock, AdmissionDecision, AdmissionDeferral, DeferredBatch, NoAdmission,
};
