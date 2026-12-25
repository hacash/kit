//! The chain configuration (ENGINE-ARCH section 3.1). Its associated
//! types fix the executable block format. Values such as the
//! chain ID and parameter table belong to the configuration instance.
//!
//! Leaves live OUTSIDE the engine (engine never depends on mint / x16rs /
//! chain): the mainnet kit is provided by a host crate that wires the
//! mint crate's `CoinbaseTx` + x16rs block hasher + the mainnet action
//! groups; the second-chain kit (A12) is defined in this crate's tests.

#[cfg(feature = "execute")]
use std::sync::Arc;

use base::consensus::MintParams;
use base::params::ParamTable;
use base::tx_view::ProtocolRules;
use base::upgrade::UpgradeFlags;
use base::{BlockHashFn, BlockRefOf, ProtocolTypes};
use sys::Ret;
use vmwire::HostCatalog;

#[cfg(feature = "execute")]
use crate::bridge::HostRowSet;

/// A chain selects one block identity function. Its type is independent
/// of the database backend used to store blocks.
pub trait BlockHasher {
    const HASH: BlockHashFn;
}

/// Install the contract VM once, after the engine has verified the host
/// catalog. Type erasure at this boundary keeps VM types out of Ledger.
#[cfg(feature = "execute")]
pub trait VmFactory {
    fn build(
        params: &ParamTable,
        catalog: Arc<HostCatalog>,
        bridge: Arc<dyn base::hostbridge::HostBridge>,
    ) -> Ret<Arc<dyn base::port::VmFactory>>;
}

/// A chain without a VM rejects VM entry without constructing an interpreter.
#[cfg(feature = "execute")]
pub struct NoContractVm;

#[cfg(feature = "execute")]
impl VmFactory for NoContractVm {
    fn build(
        _: &ParamTable,
        _: Arc<HostCatalog>,
        _: Arc<dyn base::hostbridge::HostBridge>,
    ) -> Ret<Arc<dyn base::port::VmFactory>> {
        Ok(Arc::new(Self))
    }
}

#[cfg(feature = "execute")]
impl base::port::VmFactory for NoContractVm {
    fn create(&self, _: &dyn base::TxView) -> Ret<Box<dyn base::port::Vm>> {
        Err(sys::errc(sys::codes::UNSUPPORTED, "contract VM disabled"))
    }
}

/// The engine owns one immutable configuration. Configuration methods must
/// be deterministic and side-effect free.
pub trait EngineConfig: ProtocolTypes + Send + Sync + 'static {
    type Hasher: BlockHasher;

    /// The sealed Ext-A host catalog (assembled + sealed at kit build).
    fn host_catalog(&self) -> HostCatalog;

    /// The chain's parameter table.
    fn params(&self) -> ParamTable;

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
}

/// Implemented only by chains that can open an execution engine.
/// A downstream crate enabling execution must not change the requirements
/// on wire-only implementations of `EngineConfig` via Cargo feature unification.
#[cfg(feature = "execute")]
pub trait ExecutionConfig:
    EngineConfig<Action: base::action::ActionExec, Prelude: base::types::TxExec>
{
    type HostRows: HostRowSet;
    type Vm: VmFactory;
    fn host_rows(&self) -> Arc<Self::HostRows>;

    /// Deterministic rules for standard transaction preparation on this chain.
    fn tx_rules(&self) -> &dyn protocol::exec::TxRules {
        &protocol::exec::RejectDuplicateTxs
    }
}

pub use EngineConfig as EngineKit;
