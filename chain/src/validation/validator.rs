//! Consensus callbacks shared by live validation and historical replay.

use base::consensus::{BlockHistory, MintParams};
use base::state::StateRead;
use base::types::{BlockHeader, BlockPkgView, BlockRef};
use base::upgrade::UpgradeFlags;
use sys::Rerr;
/// Deterministic validation rules. The full candidate path calls each stage
/// once and returns on the first failure.
/// - `validate_stateless`: early intrinsic + deterministic structure.
/// - `validate_block_time`: after parent linkage and before transaction timestamps.
/// - `validate_against_parent`: after structure, time and Merkle checks, the
///   mainnet ASERT/difficulty/coinbase checks (history is the candidate
///   parent's branch). `validation_time` is caller-injected; implementations
///   must not read the clock.
/// - `verify_after_state`: deterministic consensus rules on the executed state.
pub trait BlockValidator<A, T0>: Send + Sync {
    fn validate_stateless(&self, block: &BlockRef<A, T0>, mint: &MintParams) -> Rerr;

    /// Deterministic rules for a historical block. Chains with a historical
    /// exception must authenticate the block before applying it.
    fn validate_archive_stateless(&self, block: &BlockRef<A, T0>, mint: &MintParams) -> Rerr {
        self.validate_stateless(block, mint)
    }

    /// The chain controls timestamp ordering and admissible clock skew.
    /// The supplied clock is fixed for this validation attempt.
    fn validate_block_time(
        &self,
        header: &BlockHeader,
        parent: &BlockHeader,
        validation_time: u64,
    ) -> Rerr;

    fn validate_against_parent(
        &self,
        block: &BlockRef<A, T0>,
        parent: &dyn BlockPkgView,
        history: &dyn BlockHistory,
        validation_time: u64,
        flags: UpgradeFlags,
    ) -> Rerr;

    fn verify_after_state(
        &self,
        block: &BlockRef<A, T0>,
        new_state: &dyn StateRead,
        parent_state: &dyn StateRead,
    ) -> Rerr;
}
