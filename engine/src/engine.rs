//! The engine core (ENGINE-ARCH sections 3 + 6): one generic `Engine<K>`
//! per chain leaf. `open` seals the kit (hasher / catalog / params /
//! identity) and validates the store identity. The engine exposes codecs,
//! transaction precheck and block execution over versioned storage.

use std::sync::Arc;

use base::consensus::MintParams;
use base::params::{ParamSection, ParamTable};
use base::receipt::{ActionPath, Event, EventData, CONTRACT_LOG, GAS};
use base::tx_view::{Env, ExecMode, TxEnv};
use base::types::{Transaction, TxProtocol as _};
use base::upgrade::UpgradeFlags;
use base::{BlockRefOf, TxRefOf};
use field::{Address, Hash};
use protocol::exec::TxRules;
use protocol::params::ProtocolParams;
use sys::{errc, Bytes, Error, Rerr, Ret};
use vmwire::HostCatalog;

use crate::bridge::EngineBridge;
use crate::cap::{ExecCap, TrustCred};
use crate::codes;
use crate::genesis;
use crate::kit::{BlockHasher, ExecutionConfig, VmFactory};
use crate::overlay::{
    self, storage_fee_config, BlockOverlayWrite, ContractStorageFeeConfig, OverlayReader,
    TxExecution, TxOutcome,
};
use crate::receipts::{BlockReceipts, ExecuteProduct, TxReceipt};
use crate::state::{ParentBind, StateOverlay, StateSnapshot, VersionStep};
use crate::storage::Storage;

pub use crate::persistence::{RecoveryState, SharedStableBlock, StableBlock};

/// The engine specialized to one chain configuration type.
pub struct Engine<K: ExecutionConfig> {
    config: K,
    params: ParamTable,
    mint_params: MintParams,
    catalog: Arc<HostCatalog>,
    /// The one host bridge built from the sealed catalog + `K::HostRows`.
    bridge: Arc<EngineBridge>,
    /// Shared configuration for lazy transaction VM creation.
    vm_factory: Arc<dyn base::port::VmFactory>,
    identity: Arc<(u32, Hash)>,
    storage: Arc<dyn Storage>,
}

/// A detached next-block draft. Only successful trials contribute state or
/// consume the shared draft budget. Dropping it discards all trial effects.
pub struct Trial<'a, K: ExecutionConfig> {
    engine: &'a Engine<K>,
    overlay: Option<Box<dyn StateOverlay>>,
    env: Env,
    proto: Arc<ProtocolParams>,
    now: u64,
    next_index: usize,
}

/// A fully executed transaction, or a transaction rejected with its draft
/// effects rolled back.
#[derive(Debug)]
pub enum TrialOutcome {
    Applied(TxOutcome),
    Rejected(Error),
}

impl<K: ExecutionConfig> Trial<'_, K> {
    pub fn height(&self) -> u64 {
        self.env.height
    }

    pub fn gas_cap(&self) -> u8 {
        self.proto.tx_gas_budget_cap_byte
    }

    /// Consume the detached draft. No scope or state handle escapes this call.
    pub fn simulate_main(
        mut self,
        tx: &TxRefOf<K>,
        call: base::contract_vm::ContractMainCallLeg,
        gas_max: u8,
        credit: Option<field::Amount>,
    ) -> Ret<base::port::VmSimulation> {
        use base::{ledger::Ledger, port::VmSlot, tx_view::GasMeter};
        let budget = self.proto.effective_tx_gas_budget(gas_max);
        if budget <= 0 {
            return Err(sys::errf!("simulation gas_max is zero"));
        }
        let main = tx.tx().main();
        self.env.tx = TxEnv {
            ty: tx.tx().ty(),
            main,
            addrs: tx.tx().addrs(),
            fee: tx.tx().fee().clone(),
        };
        overlay::open_tx_scope(&mut self.overlay)?;
        let mut ctx = crate::context::EngineContext::<K>::new(
            self.env,
            &self.engine.params,
            self.overlay.take().ok_or_else(|| errc(codes::TRIAL_UNAVAILABLE, "draft unavailable"))?,
            GasMeter::new(budget),
            tx,
            VmSlot::empty(),
        );
        if let Some(amount) = credit {
            base::corestate::hac_add(ctx.layer(), &main, &amount)?;
        }
        self.engine.vm_factory.simulate_main(&mut *ctx, call)
    }

    /// Execute one candidate in the next available transaction position.
    /// An engine failure invalidates the draft and is returned as `Err`.
    pub fn try_tx(&mut self, tx: &TxRefOf<K>) -> Ret<TrialOutcome> {
        Ok(match self.run_candidate(tx, CONTRACT_LOG)? {
            TxExecution::Applied { gas_used, events, .. } => TrialOutcome::Applied(TxOutcome {
                gas_used,
                logs: events.into_iter().filter_map(|event| match event.data {
                    EventData::ContractLog(log) => Some(log),
                    _ => None,
                }).collect(),
            }),
            TxExecution::Rejected(error) => TrialOutcome::Rejected(error),
        })
    }

    /// Execute the complete signed transaction once and discard its draft.
    /// Diagnostic receipt collection is independent of on-disk retention.
    pub fn simulate_tx(mut self, tx: &TxRefOf<K>, features: u64)
        -> Ret<Result<crate::receipts::TxReceipt, Error>> {
        Ok(match self.run_candidate(tx, features)? {
            TxExecution::Applied { gas_used, gas_charged, events } => Ok(crate::receipts::TxReceipt {
                gas_used, gas_charged, events: events.into(),
            }),
            TxExecution::Rejected(error) => Err(error),
        })
    }

    fn run_candidate(&mut self, tx: &TxRefOf<K>, features: u64) -> Ret<TxExecution> {
        if self.overlay.is_none() {
            return Err(errc(
                codes::TRIAL_UNAVAILABLE,
                "transaction trial is no longer usable",
            ));
        }
        if let Err(error) = self.check_candidate(tx) {
            return Ok(TxExecution::Rejected(error));
        }
        match self.engine.execute_in_overlay(
            &mut self.overlay,
            tx,
            self.next_index,
            &self.env,
            self.engine.config.tx_rules(),
            false,
            features,
        ) {
            Ok(applied @ TxExecution::Applied { .. }) => {
                self.next_index += 1;
                Ok(applied)
            }
            Ok(rejected) => Ok(rejected),
            Err(error) => {
                self.overlay = None;
                Err(error)
            }
        }
    }

    fn check_candidate(&self, tx: &TxRefOf<K>) -> Rerr {
        if tx.tx().is_block_prelude() {
            return Err(errc(
                sys::codes::INVALID_FORMAT,
                "prelude cannot enter a transaction trial",
            ));
        }
        let limit = self.engine.mint_params.max_tx_size;
        if limit > 0 && tx.bytes().len() > limit {
            return Err(sys::errf!(
                "tx size {} exceeds max {}",
                tx.bytes().len(),
                limit
            ));
        }
        if tx.tx().timestamp().value() > self.now {
            return Err(sys::errf!(
                "tx timestamp {} is in the future",
                tx.tx().timestamp().value()
            ));
        }
        if self.next_index == usize::MAX {
            return Err(sys::errf!("transaction trial has no remaining positions"));
        }
        Ok(())
    }
}

impl<K: ExecutionConfig> Engine<K> {
    pub fn read_contract_state(
        &self,
        state: &dyn base::state::StateRead,
        height: u64,
        query: base::port::ContractStateQuery<'_>,
    ) -> Ret<base::port::ContractStateValue> {
        self.vm_factory.read_contract_state(state, height, query)
    }

    /// Seal the configuration, then initialize genesis or verify the
    /// chain ID and genesis hash of a ready store.
    pub fn open(config: K, storage: Arc<dyn Storage>) -> Ret<Arc<Self>> {
        let hasher = K::Hasher::HASH;
        let genesis_hash = genesis::checked_genesis_hash(&config, hasher)?;
        let chain_id = config.chain_id();
        let params = config.params();
        storage_fee_config(&params)?;
        base::contract_vm::ContractStorageFreeBytes::read(&params)?;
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
        // Seal check (section 3.1 step 2): the leaf host table must agree
        // with the sealed catalog row-by-row before anything is built.
        let catalog = Arc::new(config.host_catalog());
        let rows = config.host_rows();
        EngineBridge::catalog_agrees_with(&catalog, rows.as_ref())?;
        let bridge = Arc::new(EngineBridge::new(Arc::clone(&catalog), rows));
        let vm_factory = K::Vm::build(
            &params,
            Arc::clone(&catalog),
            Arc::clone(&bridge) as Arc<dyn base::hostbridge::HostBridge>,
        )?;


        genesis::initialize_or_verify(storage.as_ref(), chain_id, genesis_hash, || {
            config.genesis_state_rows()
        })?;

        Ok(Arc::new(Engine {
            config,
            params,
            mint_params,
            catalog,
            bridge,
            vm_factory,
            identity,
            storage,
        }))
    }

    // ----- surfaces -------------------------------------------------------

    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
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

    pub fn catalog(&self) -> &HostCatalog {
        &self.catalog
    }

    /// The engine's host bridge (the one built at `open`; handed to every
    /// per-tx machine).
    pub fn bridge(&self) -> &Arc<EngineBridge> {
        &self.bridge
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

    // ----- decode entries (spec section 3.2) ------------------------------
    //
    // Decoding uses the SEALED hasher; callers never pass one.

    /// Decode exactly one block (trailing bytes are an error).
    pub fn decode_block(&self, bytes: Bytes) -> Ret<BlockRefOf<K>> {
        BlockRefOf::<K>::decode_exact_owned(bytes, K::Hasher::HASH)
    }

    /// Decode one block from the front of `buf`, returning the consumed
    /// length (batch slicing; callers judge whether the tail is the next
    /// block or trailing garbage).
    pub fn decode_block_prefix(&self, buf: &[u8]) -> Ret<(BlockRefOf<K>, usize)> {
        BlockRefOf::<K>::decode(buf, K::Hasher::HASH)
    }

    /// Decode one self-delimiting block while retaining its original bytes.
    pub fn decode_block_owned_prefix(&self, bytes: Bytes) -> Ret<(BlockRefOf<K>, usize)> {
        BlockRefOf::<K>::decode_owned(bytes, K::Hasher::HASH)
    }

    /// Decode one transaction (identity hashes computed at construction).
    pub fn decode_tx(&self, bytes: Bytes) -> Ret<TxRefOf<K>> {
        TxRefOf::<K>::decode(bytes)
    }

    // ----- capability entries (spec section 3.4) --------------------------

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

    /// Stateless transaction precheck (no state access). Port of the old
    /// stateless tx precheck through `protocol::exec::precheck_tx` (the
    /// ONLY transaction-semantics source; the engine never re-implements
    /// the §8.6 step-1 checks).
    pub fn precheck_tx(&self, tx: &TxRefOf<K>, height: u64) -> Rerr {
        let limit = self.mint_params.max_tx_size;
        if limit > 0 && tx.bytes().len() > limit {
            return Err(sys::errf!(
                "tx size {} exceeds max {}",
                tx.bytes().len(),
                limit
            ));
        }
        match tx.tx() {
            Transaction::Prelude(_) => {
                // The prelude body carries no actions and no signer rules;
                // its consensus checks (reward, author) are the injected
                // rules' business, not a stateless precheck.
                Ok(())
            }
            Transaction::Standard(std) => {
                let params = self
                    .params
                    .get_shared::<protocol::params::ProtocolParams>()?;
                // The standalone entry runs the FULL precheck (strict
                // semantics); the TrustedSkip path re-enters it inside
                // execute_standard with the Sync env, where the protocol
                // keeps the fee cap, type-3 signer cap and opt-in chain ID authorization.
                let env = Env {
                    chain_id: self.identity.0,
                    height,
                    flags: self.config.flags_at(height),
                    protocol_rules: self.config.protocol_rules_at(height),
                    mint_params: self.mint_params,
                    mode: ExecMode::Rebuild,
                    ..Env::default()
                };
                protocol::exec::precheck_tx(std, &params, &env)
            }
        }
    }

    /// Start strict, detached transaction execution on the supplied parent.
    /// `now` is the caller's timestamp for the pending transaction time check.
    /// The draft has no producing hash, executes no prelude, and cannot be
    /// frozen or committed through this interface.
    pub fn begin_trial(
        &self,
        parent: Arc<dyn StateSnapshot>,
        author: Option<Address>,
        now: u64,
    ) -> Ret<Trial<'_, K>> {
        let height = parent.bind().height.checked_add(1).ok_or_else(|| {
            errc(
                sys::codes::INVALID_FORMAT,
                "transaction trial height overflow",
            )
        })?;
        let env = self.block_env(height, Hash::default(), author, ExecMode::Pending);
        let proto = self.params.get_shared::<ProtocolParams>()?;
        let fee_cfg = storage_fee_config(&self.params)?;
        let overlay =
            Self::open_execution_overlay(parent.as_ref(), None, fee_cfg.as_ref(), height)?;
        Ok(Trial {
            engine: self,
            overlay: Some(overlay),
            env,
            proto,
            now,
            // A real block reserves position zero for its prelude.
            next_index: 1,
        })
    }

    /// Seed a detached packing draft with the actual transaction at index zero.
    /// A rejected prelude drops the whole draft. Fee settlement stays block-only.
    pub fn begin_candidate_trial(
        &self,
        parent: Arc<dyn StateSnapshot>,
        prelude: &TxRefOf<K>,
        now: u64,
    ) -> Ret<Trial<'_, K>> {
        let Transaction::Prelude(first) = prelude.tx() else {
            return Err(sys::errf!("candidate requires a prelude transaction"));
        };
        let mut trial = self.begin_trial(parent, first.author(), now)?;
        match self.execute_in_overlay(
            &mut trial.overlay,
            prelude,
            0,
            &trial.env,
            self.config.tx_rules(),
            false,
            CONTRACT_LOG,
        )? {
            TxExecution::Applied { .. } => Ok(trial),
            TxExecution::Rejected(error) => Err(error),
        }
    }

    fn block_env(
        &self,
        height: u64,
        block_hash: Hash,
        block_author: Option<Address>,
        mode: ExecMode,
    ) -> Env {
        Env {
            chain_id: self.identity.0,
            height,
            flags: self.config.flags_at(height),
            protocol_rules: self.config.protocol_rules_at(height),
            mint_params: self.mint_params,
            mode,
            block_hash,
            block_author,
            tx: TxEnv::default(),
        }
    }

    fn open_execution_overlay(
        parent: &dyn StateSnapshot,
        child: Option<ParentBind>,
        fee_cfg: Option<&ContractStorageFeeConfig>,
        height: u64,
    ) -> Ret<Box<dyn StateOverlay>> {
        let mut overlay = parent.fork();
        if let Some(bind) = child {
            overlay.stamp_producing_bind(bind);
        }
        if let Some(cfg) = fee_cfg {
            // Every transaction in the block or draft prices off this one
            // block-start budget. Each tx scope rolls its own usage back.
            let mut writer = BlockOverlayWrite::new(overlay.as_mut());
            overlay::init_block_contract_storage_budget(&mut writer, cfg, height)?;
        }
        Ok(overlay)
    }

    fn execute_in_overlay(
        &self,
        slot: &mut Option<Box<dyn StateOverlay>>,
        tx_ref: &TxRefOf<K>,
        index: usize,
        env: &Env,
        tx_rules: &dyn TxRules,
        fast: bool,
        receipt_features: u64,
    ) -> Ret<TxExecution> {
        let tx = tx_ref.tx();
        let mut env = env.clone();
        env.tx = TxEnv {
            ty: tx.ty(),
            main: tx.main(),
            addrs: tx.addrs(),
            fee: tx.fee().clone(),
        };
        let tx_token = overlay::open_tx_scope(slot)?;
        overlay::execute_tx_on_overlay::<K>(
            slot,
            tx_token,
            tx_ref,
            index,
            tx_rules,
            env,
            &self.params,
            self.vm_factory.as_ref(),
            fast,
            receipt_features,
        )
    }

    /// Pure deterministic execution on `parent` (spec section 6.3 order).
    /// Parent identity comes ONLY from `parent.bind()`:
    /// `parent.bind().block_hash == block.header().prev_hash` and
    /// `parent.bind().height + 1 == block.header().height`, else error.
    /// The cap must belong to this engine and cover `(height, block_hash)`
    /// (strict caps cover everything; trusted caps refuse outside
    /// coverage). On any failure the parent is untouched and nothing is
    /// written to storage.
    pub fn execute_block(
        &self,
        parent: Arc<dyn StateSnapshot>,
        block: &BlockRefOf<K>,
        cap: &ExecCap,
    ) -> Ret<ExecuteProduct> {
        self.execute_inner(parent, block, cap, false)
    }

    // Only the engine's own typed decoder + trusted cursor can select this
    // specialization. Public execute_block still accepts caller-built refs.
    pub(crate) fn execute_inner(
        &self,
        parent: Arc<dyn StateSnapshot>,
        block: &BlockRefOf<K>,
        cap: &ExecCap,
        fast: bool,
    ) -> Ret<ExecuteProduct> {
        let height = block.block().header.height;
        let block_hash = block.hash();
        if cap.owner != self.identity {
            return Err(sys::errc(
                codes::TRUST_CRED_INVALID,
                "exec cap was issued by a different engine identity",
            ));
        }
        if !cap.covers(height, &block_hash)? {
            return Err(sys::errc(
                codes::TRUST_CRED_INVALID,
                format!("block (height {height}) is outside the cap coverage"),
            ));
        }
        let bind: ParentBind = parent.bind();
        if bind.block_hash != block.block().header.prev_hash
            || bind.height.checked_add(1) != Some(height)
        {
            return Err(sys::errc(
                sys::codes::INVALID_FORMAT,
                format!(
                    "parent bind (height {}, hash {:?}) does not match block prev (height {}, hash {:?})",
                    bind.height,
                    bind.block_hash,
                    height,
                    block.block().header.prev_hash
                ),
            ));
        }
        let skip_prepare = cap.skip_prepare();

        // ----- env derivation (spec section 3.3) --------------------------
        let blk = block.block();
        let header = &blk.header;
        let txs = &blk.txs;
        // Identity re-check: the sealed hash must equal the recomputed one.
        if !fast && (K::Hasher::HASH)(height, &header.encode_intro()) != block_hash {
            return Err(sys::errc(
                codes::IDENTITY_MISMATCH,
                "block hash does not match the sealed hasher image",
            ));
        }
        // Prelude position (§6.3, old apply.rs): first AND only.
        let Some(prelude_ref) = txs.first() else {
            return Err(sys::errf!(
                "block has no transactions; a prelude transaction is required"
            ));
        };
        let prelude = match prelude_ref.tx() {
            Transaction::Prelude(t0) => t0,
            Transaction::Standard(_) => {
                return Err(sys::errf!(
                    "block first transaction must be a prelude transaction"
                ));
            }
        };
        if !fast {
            for (idx, tx) in txs.iter().enumerate().skip(1) {
                if tx.tx().is_block_prelude() {
                    return Err(sys::errf!(
                        "prelude transaction cannot appear at index {}",
                        idx
                    ));
                }
            }
        }
        let fee_receiver = prelude.fee_receiver();
        // The trusted path is the only execution path that skips prepare.
        let mode = if skip_prepare {
            ExecMode::Sync
        } else {
            ExecMode::Rebuild
        };
        let env = self.block_env(height, block_hash, prelude.author(), mode);
        let fee_cfg = storage_fee_config(&self.params)?;

        // ----- the executing block overlay --------------------------------
        // The child snapshot's producing-block bind and its deterministic
        // version id derive from the stamp (state.rs `stamp_producing_bind`
        // + the child-id formula); unstamped freezes would inherit the
        // parent bind and fail the next link check loudly.
        let child_bind = ParentBind { height, block_hash };
        let mut slot = Some(Self::open_execution_overlay(
            parent.as_ref(),
            Some(child_bind),
            fee_cfg.as_ref(),
            height,
        )?);

        // ----- per-tx sub-transactions ------------------------------------
        let tx_rules = self.config.tx_rules();
        let mut total_fee = field::Amount::zero();
        let receipt_config = self.storage.receipt_config().filter(|cfg| cfg.active(height));
        let features = receipt_config.map_or(0, |cfg| cfg.features);
        let mut records = receipt_config.map(|_| Vec::with_capacity(txs.len()));
        let mut block_events = Vec::new();
        for (idx, txref) in txs.iter().enumerate() {
            let (gas_used, gas_charged, events) = match self.execute_in_overlay(
                &mut slot,
                txref,
                idx,
                &env,
                tx_rules,
                fast,
                features,
            )? {
                TxExecution::Applied {
                    gas_used,
                    gas_charged,
                    events,
                } => (gas_used, gas_charged, events),
                // Dropping the block overlay discards all earlier writes too.
                TxExecution::Rejected(error) => return Err(error),
            };
            total_fee = total_fee.add_mode_u64(&txref.tx().fee_got())?;
            if let Some(records) = &mut records {
                records.push(TxReceipt {
                    gas_used: if features & GAS != 0 { gas_used } else { 0 },
                    gas_charged: if features & GAS != 0 { gas_charged } else { 0 },
                    events: events.into(),
                });
            }
        }

        // Fee settlement (§6.3): the fee_got sum goes to the prelude's
        // fee_receiver when positive. The credit rides the composite
        // corestate hac leg — the same record the execution fee debit
        // (protocol §8.6 step 7) moves, so settled fees stay in one layout.
        if total_fee.is_positive() {
            if let Some(receiver) = fee_receiver {
                let mut writer =
                    BlockOverlayWrite::new(slot.as_mut().expect("overlay present").as_mut());
                base::corestate::hac_add(&mut writer, &receiver, &total_fee)?;
                if features & base::receipt::FEE != 0 {
                    block_events.push(Event {
                        path: ActionPath::from_slice(&[]),
                        data: EventData::FeeCredit {
                            receiver,
                            amount: total_fee.clone(),
                        },
                    });
                }
                if features & base::receipt::BURN != 0 && receiver == base::corestate::BLACKHOLE_ADDR {
                    block_events.push(Event {
                        path: ActionPath::from_slice(&[]),
                        data: EventData::Burn {
                            owner: receiver,
                            asset: base::action::TransferAsset::Hac(total_fee.clone()),
                            kind: base::receipt::BURN_FEE_CREDIT_KIND,
                        },
                    });
                }
            }
        }

        // ----- budget settlement + post-state verification ----------------
        if let Some(cfg) = &fee_cfg {
            let mut writer =
                BlockOverlayWrite::new(slot.as_mut().expect("overlay present").as_mut());
            overlay::settle_block_contract_storage_budget(&mut writer, cfg, height)?;
        }

        // Check the ledger's transient budget records before freezing.
        if let Some(cfg) = fee_cfg.as_ref().filter(|_| !fast) {
            let ov_ref = slot.as_ref().expect("overlay present").as_ref();
            overlay::verify_block_contract_storage_state(&OverlayReader::new(ov_ref), cfg, height)?;
        }

        // ----- freeze + VersionStep + receipts ----------------------------
        let overlay = slot.take().expect("overlay present");
        let (snapshot, delta) = overlay.freeze()?;
        let mut step = if fast {
            VersionStep::from_mem_freeze(parent.id(), snapshot.id(), block_hash, delta)
        } else {
            VersionStep::new(parent.id(), block_hash, delta)
        };
        // The stamped child id MUST equal the step's child id (section 9.2
        // identity equality; a foreign or unstamped overlay breaks it).
        if snapshot.id() != step.child() {
            return Err(errc(
                sys::codes::INVALID_FORMAT,
                "frozen child id does not match the version-step child id",
            ));
        }
        if let Some(transactions) = records {
            step.set_receipts(BlockReceipts {
                block_hash,
                features,
                transactions,
                block_events,
            });
        }
        let child_id = step.child();
        Ok(ExecuteProduct {
            snapshot,
            step,
            height,
            block_hash,
            child_id,
            mode: env.mode,
        })
    }
}
