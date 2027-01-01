//! Open and seal the chain configuration, decode inputs and precheck transactions.
//! Trials and block execution share overlay initialization and a transaction driver.
//! The block and trial modules implement the two entry paths on the same Engine.

use std::sync::Arc;

use base::consensus::MintParams;
use base::params::{ParamSection, ParamTable};
use base::upgrade::UpgradeFlags;
use base::BlockRefOf;
use field::Hash;
use protocol::params::ProtocolParams;
use sys::{errc, Ret};

use crate::cap::{ExecCap, TrustCred};
use crate::config::{BlockHasher, ExecutionConfig};

pub use crate::persistence::{RecoveryState, SharedStableBlock, StableBlock};
use crate::state::{StateSnapshot, VersionStep};
use crate::storage::Storage;
use crate::{codes, genesis};

mod block;
mod execution;
mod flush;
mod input;
mod trial;
pub use trial::{Trial, TrialOutcome};

/// The engine specialized to one chain configuration type.
pub struct Engine<K: ExecutionConfig> {
    config: K,
    policy: chain_policy::ChainPolicy,
    params: ParamTable,
    mint_params: MintParams,
    shared: K::Shared,
    identity: Arc<(u32, Hash)>,
    _flush: Option<flush::Worker>,
    storage: Arc<dyn Storage>,
}

impl<K: ExecutionConfig> Engine<K> {
    pub fn shared(&self) -> &K::Shared {
        &self.shared
    }

    /// Seal the configuration, then initialize genesis or verify the
    /// chain ID and genesis hash of a ready store.
    pub fn open(config: K, storage: Arc<dyn Storage>) -> Ret<Arc<Self>> {
        let policy = config.address_policy();
        let hasher = K::Hasher::HASH;
        let genesis_hash = genesis::checked_genesis_hash(&config, hasher, &policy)?;
        let chain_id = config.chain_id();
        let params = config.params()?;
        let identity = Arc::new((chain_id, genesis_hash));

        let mint_params = config.mint_params();
        if params.has(ProtocolParams::SECTION_NAME) {
            let protocol = params.get_shared::<ProtocolParams>()?;
            if u64::try_from(mint_params.max_tx_size) != Ok(protocol.max_tx_size) {
                return Err(errc(
                    sys::codes::INVALID_FORMAT,
                    format!(
                        "protocol max_tx_size {} differs from mint max_tx_size {}",
                        protocol.max_tx_size, mint_params.max_tx_size
                    ),
                ));
            }
        }
        let shared = config.bind_execution(&params, &policy)?;
        genesis::initialize_or_verify(storage.as_ref(), chain_id, genesis_hash, || {
            config.genesis_state_rows()
        })?;
        config.validate_state(storage.durable_snapshot().as_ref())?;

        Ok(Arc::new(Engine {
            config,
            policy,
            params,
            mint_params,
            shared,
            identity,
            _flush: flush::Worker::start(&storage)?,
            storage,
        }))
    }

    // ----- surfaces -------------------------------------------------------

    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    /// Fingerprint of the parameter table and wire policy. Storage identity is unchanged.
    pub fn params_digest(&self) -> field::Hash {
        let mut bytes = self.params.encode_all();
        bytes.extend_from_slice(&self.policy.bits().to_be_bytes());
        bytes.extend_from_slice(self.policy.identity());
        field::Hash::from(sys::calculate_hash(bytes))
    }
    pub fn decode_context(&self) -> chain_policy::DecodeContext<'_> {
        self.policy.context()
    }
    pub fn address_policy(&self) -> chain_policy::ChainPolicy {
        self.policy.clone()
    }
    pub fn params(&self) -> &ParamTable {
        &self.params
    }

    pub fn mint_params(&self) -> MintParams {
        self.mint_params
    }

    pub fn flags_at(&self, height: u64) -> UpgradeFlags {
        self.config.flags_at(height)
    }

    /// Permanent identity: `(chain_id, genesis_hash)`.
    pub fn identity(&self) -> (u32, Hash) {
        *self.identity.as_ref()
    }

    /// The current durable snapshot (convenience passthrough).
    pub fn durable_snapshot(&self) -> Arc<dyn StateSnapshot> {
        self.storage.durable_snapshot()
    }

    /// Build a temporary execution or read view from a pinned durable root
    /// and consecutive steps from that root to the requested block.
    /// Each new handle shares its delta with the step that produced it.
    pub fn snapshot_from_steps(
        &self,
        durable: Arc<dyn StateSnapshot>,
        steps: &[VersionStep],
    ) -> Ret<Arc<dyn StateSnapshot>> {
        crate::state::snapshot_from_steps(durable, steps)
    }

    /// The configured genesis has no body in the store.
    pub fn genesis_block(&self) -> Ret<BlockRefOf<K>> {
        self.config.genesis()
    }

    /// The default, credential-free capability: full preparation.
    pub fn cap_strict(&self) -> ExecCap {
        ExecCap::strict(Arc::clone(&self.identity))
    }

    /// Trusted capability from a credential bound to this engine. Missing,
    /// foreign or non-covering credentials are REFUSED (never downgraded
    /// to a silent trusted path).
    pub fn cap_trusted(&self, cred: TrustCred) -> Ret<ExecCap> {
        let (chain_id, genesis_hash) = cred.identity();
        if chain_id != self.identity.0 || genesis_hash != self.identity.1 {
            return Err(sys::errc(
                codes::TRUST_CRED_INVALID,
                "trust credential identity does not match this engine",
            ));
        }
        let cap = ExecCap::trusted(Arc::clone(&self.identity), cred)?;
        Ok(cap)
    }
}
