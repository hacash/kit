//! Select protocol types, hash function, execution rules and extension for one chain.
//! The host owns the concrete chain configuration and passes an instance to the engine.

use base::consensus::MintParams;
use base::params::ParamTable;
use base::tx_view::ProtocolRules;
use base::upgrade::UpgradeFlags;
use base::{BlockHashFn, BlockRefOf, ProtocolTypes};
use sys::Ret;

/// A chain selects one block identity function. Its type is independent
/// of the database backend used to store blocks.
pub trait BlockHasher {
    const HASH: BlockHashFn;
}

/// The engine owns one immutable configuration. Configuration methods must
/// be deterministic and side-effect free.
pub trait EngineConfig: ProtocolTypes + Send + Sync + 'static {
    type Hasher: BlockHasher;
    fn address_policy(&self) -> chain_policy::ChainPolicy;

    /// The chain's parameter table.
    fn params(&self) -> Ret<ParamTable>;

    /// Permanent identity component 1.
    fn chain_id(&self) -> u32;

    /// Mint parameters shared with transaction execution and the Chain.
    fn mint_params(&self) -> MintParams;

    /// Upgrade flags at `height` (callers never pass flags themselves).
    fn flags_at(&self, height: u64) -> UpgradeFlags;

    /// Protocol compatibility rules evaluated at the candidate height.
    fn protocol_rules_at(&self, _height: u64) -> ProtocolRules {
        ProtocolRules::default()
    }

    /// The genesis block (height 0), decoded/built under the sealed hasher.
    fn genesis(&self) -> Ret<BlockRefOf<Self>>;

    /// Deterministic genesis state rows installed by
    /// [`crate::genesis::init_genesis`] on a fresh store. Empty is legal
    /// (genesis state may be produced purely by consensus rules).
    fn genesis_state_rows(&self) -> Ret<Vec<(Vec<u8>, Vec<u8>)>>;

    /// Check immutable store options before recovery, rewind or block execution.
    fn validate_state(&self, _state: &dyn crate::state::StateRead) -> sys::Rerr {
        Ok(())
    }
}

/// Implemented only by chains that can open an execution engine.
/// A downstream crate enabling execution must not change the requirements
/// on wire-only implementations of `EngineConfig` via Cargo feature unification.
#[cfg(feature = "execute")]
pub trait ExecutionConfig:
    EngineConfig<Action: base::ActionDispatch<TxExt = Self::TxExt>, Prelude: base::types::TxExec>
{
    /// Resources shared by this engine. Stateless chains use the unit type.
    type Shared: Send + Sync;
    type TxExt: base::TxExtension;

    fn bind_execution(
        &self,
        params: &ParamTable,
        policy: &chain_policy::ChainPolicy,
    ) -> Ret<Self::Shared>;
    fn new_extension(shared: &Self::Shared) -> Self::TxExt;

    /// Called once for every block or detached trial, before its first transaction.
    fn begin_block(
        _shared: &Self::Shared,
        _layer: &mut dyn base::state::StateLayer,
        _height: u64,
    ) -> sys::Rerr {
        Ok(())
    }

    /// Only applied blocks are settled, after fees and before freezing the overlay.
    fn end_block(
        _shared: &Self::Shared,
        _layer: &mut dyn base::state::StateLayer,
        _height: u64,
        _fast: bool,
    ) -> sys::Rerr {
        Ok(())
    }

    /// Deterministic rules for standard transaction preparation on this chain.
    fn tx_rules(&self) -> &dyn protocol::exec::TxRules {
        &protocol::exec::RejectDuplicateTxs
    }
}
