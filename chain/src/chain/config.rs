//! Consensus choices, typed aliases and the node-facing read contract.

use ::engine::ExecutionConfig;
use base::consensus::{ForkChoice, ForkChoiceKey};
use base::types::BlockPkgView;
use base::{ActionOf, BlockOf, BlockRefOf, PreludeOf, TxRefOf};
use field::Hash;
use sys::{errc, Bytes, Ret};

use crate::validation::{AdmissionHooks, BlockValidator};

/// Consensus components selected by the chain assembly.
pub trait ChainConfig {
    type Engine: ExecutionConfig;
    type Validator: BlockValidator<ActionOf<Self::Engine>, PreludeOf<Self::Engine>>;
    type Admission: AdmissionHooks<BlockRefOf<Self::Engine>>;
    type Choice: ForkChoice;

    /// Starting score on a store that does not yet have a Chain checkpoint.
    fn initial_score(root: &dyn BlockPkgView) -> ForkChoiceKey {
        ForkChoiceKey::from_height(root.header().height)
    }
}

/// Local runtime policies for chain recovery and live operation.
#[derive(Clone, Copy, Debug)]
pub struct ChainOptions {
    /// Inclusive limit for normal synchronization. Never authorizes a rewind.
    pub height_max: Option<u64>,
    /// Explicit offline operation. Never populated from persistent settings.
    pub rewind_to: Option<u64>,
    pub side_tree_capacity: usize,
    pub recent_blocks: bool,
    pub average_fee_purity: bool,
}

impl Default for ChainOptions {
    fn default() -> Self {
        Self {
            height_max: None,
            rewind_to: None,
            side_tree_capacity: 256,
            recent_blocks: false,
            average_fee_purity: false,
        }
    }
}

pub type ChainBlock<C> = BlockRefOf<<C as ChainConfig>::Engine>;
pub type ChainBlockBody<C> = BlockOf<<C as ChainConfig>::Engine>;
pub type ChainTx<C> = TxRefOf<<C as ChainConfig>::Engine>;

/// Pool identity and relay identity differ when a user replaces the fee.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxPrecheck {
    pub id: Hash,
    pub hash: Hash,
}

/// Node-facing surface. No chain-specific transaction, state or VM types.
pub trait ChainApi: Send + Sync {
    fn height_max(&self) -> Option<u64> {
        None
    }

    fn identity(&self) -> (u32, Hash);

    /// Precheck for the next block on the current live head.
    fn precheck_transaction(&self, _raw: Bytes) -> Ret<TxPrecheck> {
        Err(errc(
            "chain_precheck_unavailable",
            "next-height precheck is unavailable",
        ))
    }
}
