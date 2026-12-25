#![cfg(feature = "execute")]
//! The A12 second-chain leaf, test doubles and host-sequence helpers for
//! the engine execution tests (ENGINE-ARCH section 12.5; docs/
//! ENGINE-CONTRACTS.md E-T2 test assignment).
//!
//! Contents:
//! - the SECOND-CHAIN configuration ([`LeafKit`]): custom
//!   shared T0 ([`protocol::prelude::DefaultPreludeTx`]), a couple of
//!   shared actions (HAC transfer + payload guards) and NEW kinds
//!   ([`Note`] 0x0A01 / [`SkipProbe`] 0x0A02) under a deterministic sys
//!   hasher;
//! - [`TestStorage`] / [`TestSnapshot`] / [`TestOverlay`]: a
//!   MemStorage-STYLE generation-map backend built on the pinned state
//!   traits (the real Mem backend lands via the E-T1 merge; these doubles
//!   drive the tests through the same trait surface);
//! - [`TestRules`] / [`TestHooks`]: probe rules and admission hooks with
//!   call counters (section 7.3 probes);
//! - the section-8 HOST sequence helper ([`host_strict_sequence`]).

use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use base::action::{ActOut, HookList};
use base::consensus::{BlockHistory, ForkChoiceKey, LongestHeightForkChoice, MintParams};
use base::ledger::Ledger;
use base::params::ParamTable;
use base::registry::sys_block_hasher;
use base::tx_view::ProtocolRules;
use base::types::{
    calculate_mrklroot, Block, BlockHeader, BlockPkgView, BlockRef, BlockView, Transaction,
    TxBuilder, TxRef,
};
use base::upgrade::UpgradeFlags;
use field::{
    AddrOrPtr, Address, Amount, BytesW1, BytesW2, Decode as _, Encode as _, Fixed16, Hash,
    Timestamp, Uint1,
};
use protocol::guard::{Blob, Message};
use protocol::params::ProtocolParams;
use protocol::prelude::DefaultPreludeTx;
use protocol::transfer::TransferHacTo;
use sys::{Account, Rerr, Ret};
use vmwire::HostCatalog;

use chain::{
    AdmissionBlock, AdmissionDecision, AdmissionHooks, BlockValidator, Branch, Chain, ChainConfig,
    DeferredBatch,
};

use engine::overlay::{
    ContractStorageFeeConfig, BLOCK_BUDGET_START_KEY, BLOCK_BUDGET_USED_KEY,
    KEY_CONTRACT_STORAGE_BUDGET,
};
use engine::state::{Checkpoint, FrozenDelta, ParentBind, SnapshotId, StateOverlay, StateSnapshot};
use engine::storage::{CommitMeta, Storage, StorageBatch};
use engine::EngineConfig;

// --- the leaf central list ---------------------------------------------------

protocol::compose_actions! {
    groups: [protocol::action_sets::Transfers, protocol::action_sets::Guards],
    exec_params: protocol::exec::exec_params,
    enum: Action,
    items: {
        ast AstSelect,
        ast AstIf,
        // The NEW second-chain kinds.
        action Note,
        action SkipProbe,
        action StateProbe,
    },
}

/// The second-chain's NEW kind 0x0A01: records a marker byte under a
/// private key and emits a log — a deterministic, engine-visible state
/// effect that needs no store tables. STRICT-ONLY: rejects under the
/// TrustedSkip switches (the section 7.3 no-downgrade probe).
#[action_derive::action(
    kind = 0x0A01,
    tx_min = 1,
    scope = CALL,
    validate = |_: &Note| -> Rerr {
        NOTE_DECODES.set(NOTE_DECODES.get() + 1);
        Ok(())
    }
)]
pub struct Note {
    pub marker: Uint1,
}

thread_local! {
    static NOTE_DECODES: Cell<usize> = const { Cell::new(0) };
}

pub fn take_note_decodes() -> usize {
    NOTE_DECODES.replace(0)
}

/// State key namespace of [`Note`] writes: `0xF0 ‖ marker`.
pub fn note_key(marker: u8) -> [u8; 2] {
    [0xF0, marker]
}

#[cfg(feature = "execute")]
impl base::action::ActionExec for Note {
    fn execute(&self, ctx: &mut dyn Ledger) -> Ret<ActOut> {
        if ctx.env().mode == base::tx_view::ExecMode::Sync {
            return Err(sys::errf!(
                "strict-only action {} executed under the TrustedSkip switches",
                Note::KIND
            ));
        }
        ctx.layer().set(&note_key(self.marker.uint()), vec![1u8]);
        ctx.emit_log("note", &[self.marker.uint()]);
        Ok(ActOut {
            gas: 0,
            ret: vec![self.marker.uint()],
            hooks: HookList::empty(),
        })
    }
}

/// New kind 0x0A02: the TrustedSkip probe — succeeds ONLY under the Sync
/// switches (proves a trusted cap really flips the switches, and that a
/// strict cap never does).
#[action_derive::action(kind = 0x0A02, tx_min = 1, scope = CALL)]
pub struct SkipProbe {
    pub reserved: Uint1,
}

#[cfg(feature = "execute")]
impl base::action::ActionExec for SkipProbe {
    fn execute(&self, ctx: &mut dyn Ledger) -> Ret<ActOut> {
        if ctx.env().mode != base::tx_view::ExecMode::Sync {
            return Err(sys::errf!(
                "skip-probe action {} executed under full preparation",
                SkipProbe::KIND
            ));
        }
        ctx.emit_log("skip-probe", &[self.reserved.uint()]);
        Ok(ActOut {
            gas: 0,
            ret: Vec::new(),
            hooks: HookList::empty(),
        })
    }
}

pub const STATE_PROBE_KEY: &[u8] = b"\xf1fast-sync-probe";

thread_local! {
    static STATE_PROBE_SIGNAL: Cell<Option<(usize, std::sync::mpsc::Sender<()>)>> =
        const { Cell::new(None) };
}

pub fn signal_state_probe_after(visits: usize, signal: std::sync::mpsc::Sender<()>) {
    assert!(visits > 0);
    STATE_PROBE_SIGNAL.set(Some((visits, signal)));
}

#[action_derive::action(kind = 0x0A03, tx_min = 2, scope = CALL)]
pub struct StateProbe {
    pub expected: Uint1,
    pub next: Uint1,
}

impl base::action::ActionExec for StateProbe {
    fn execute(&self, ctx: &mut dyn Ledger) -> Ret<ActOut> {
        let expected = self.expected.uint();
        let expected = (expected != 0).then(|| vec![expected]);
        let actual = ctx.layer().get(STATE_PROBE_KEY)?;
        if actual != expected {
            return Err(sys::errf!("state probe expected {expected:?}, got {actual:?}"));
        }
        let next = self.next.uint();
        if next == 0 {
            ctx.layer().del(STATE_PROBE_KEY);
        } else {
            ctx.layer().set(STATE_PROBE_KEY, vec![next]);
        }
        STATE_PROBE_SIGNAL.with(|signal| {
            if let Some((remaining, sender)) = signal.take() {
                if remaining == 1 {
                    let _ = sender.send(());
                } else {
                    signal.set(Some((remaining - 1, sender)));
                }
            }
        });
        Ok(ActOut::none())
    }
}

// --- the leaf host-row table -------------------------------------------------

pub struct LeafRows;
impl engine::bridge::HostRowSet for LeafRows {}

// --- the sealed kits ---------------------------------------------------------

/// Chain id of the test second chain.
pub const LEAF_CHAIN_ID: u32 = 0xA12;

pub fn test_params_table(with_fee_budget: bool) -> ParamTable {
    let mut table = ParamTable::new();
    table
        .put(ProtocolParams::default())
        .expect("protocol params section");
    if with_fee_budget {
        table
            .put(ContractStorageFeeConfig {
                rule_version: engine::overlay::CONTRACT_STORAGE_RULE_V1,
                target_capacity_blocks: 10,
                curve_steps: 1000,
                period_floor: 10,
                max_block_discount_bytes: 1024,
                store_perm_periods_max: 10_000,
                supplement_schedule: vec![(0, 10)],
            })
            .expect("storage fee section");
    }
    table
}

fn leaf_mint_params() -> MintParams {
    MintParams {
        max_block_txs: 8,
        max_block_size: 64 * 1024,
        max_tx_size: 16 * 1024,
        each_block_target_time: 10,
        difficulty_adjust_blocks: 100,
        difficulty_group_blocks: 10,
    }
}

fn leaf_genesis_block() -> Ret<BlockRef<Action, DefaultPreludeTx>> {
    // The genesis is the leaf-assembled block at height 0: prelude only.
    let tx: TxRef<Action, DefaultPreludeTx> =
        TxRef::from_transaction(Transaction::Prelude(DefaultPreludeTx::new(
            leaf_miner_address(),
            Amount::mei(1),
            Fixed16::DEFAULT,
            Hash::DEFAULT,
        )));
    let mut header = BlockHeader::default();
    header.height = 0;
    header.timestamp = Timestamp::from(0);
    header.tx_count = 1;
    header.mrkl_root = calculate_mrklroot(&[tx.hash_with_fee()]);
    let block = Block {
        header,
        txs: vec![tx],
    };
    Ok(BlockRef::from_block(block, sys_block_hasher))
}

fn leaf_genesis_state_rows() -> Ret<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut rows = Vec::new();
    for (acc, zhu) in leaf_funded_accounts() {
        // Genesis funding rides the composite corestate record
        // (`0x0B ‖ address`, field::Balance value) — the layout the
        // consensus transfer legs move.
        let row = field::Balance {
            hacash: Amount::zhu(zhu),
            ..Default::default()
        };
        rows.push((base::corestate::numeric_state_key(0x0b, &acc), row.encode()));
    }
    Ok(rows)
}

/// Second-chain instances can share executable types and supply independent values.
pub struct LeafKit {
    pub chain_id: u32,
    pub require_chain_id: bool,
    pub require_chain_id_from: Option<u64>,
    pub with_budget: bool,
    pub mint: MintParams,
}

impl LeafKit {
    pub fn new() -> Self {
        Self {
            chain_id: LEAF_CHAIN_ID,
            require_chain_id: false,
            require_chain_id_from: None,
            with_budget: false,
            mint: leaf_mint_params(),
        }
    }
}

pub struct TestHasher;

impl engine::BlockHasher for TestHasher {
    const HASH: base::BlockHashFn = sys_block_hasher;
}

impl base::ProtocolTypes for LeafKit {
    type Action = Action;
    type Prelude = DefaultPreludeTx;
}

impl EngineConfig for LeafKit {
    type Hasher = TestHasher;

    fn host_catalog(&self) -> HostCatalog {
        HostCatalog::default()
    }

    fn params(&self) -> ParamTable {
        test_params_table(self.with_budget)
    }

    fn chain_id(&self) -> u32 {
        self.chain_id
    }

    fn mint_params(&self) -> MintParams {
        self.mint
    }

    fn flags_at(&self, _height: u64) -> UpgradeFlags {
        UpgradeFlags(0)
    }

    fn protocol_rules_at(&self, height: u64) -> ProtocolRules {
        ProtocolRules {
            require_chain_id: self.require_chain_id
                || self
                    .require_chain_id_from
                    .is_some_and(|from| height >= from),
            ..ProtocolRules::default()
        }
    }

    fn genesis(&self) -> Ret<BlockRef<Action, DefaultPreludeTx>> {
        leaf_genesis_block()
    }

    fn genesis_state_rows(&self) -> Ret<Vec<(Vec<u8>, Vec<u8>)>> {
        leaf_genesis_state_rows()
    }
}

impl engine::ExecutionConfig for LeafKit {
    type HostRows = LeafRows;
    type Vm = engine::NoContractVm;

    fn host_rows(&self) -> Arc<Self::HostRows> {
        Arc::new(LeafRows)
    }
}

// --- accounts ----------------------------------------------------------------

pub fn leaf_account(n: u8) -> Account {
    Account::create_by_secret_key_value([n; 32]).expect("deterministic account")
}

pub fn leaf_miner_address() -> Address {
    Address::from(*leaf_account(200).address())
}

/// Funded accounts at genesis: `(address, zhu)`.
pub fn leaf_funded_accounts() -> Vec<(Address, u64)> {
    vec![
        (Address::from(*leaf_account(1).address()), 10_000_000),
        (Address::from(*leaf_account(2).address()), 5_000_000),
    ]
}

// --- probe rules and hooks ---------------------------------------------------

/// Deterministic test rules with call counters and probe reject switches.
#[derive(Default)]
pub struct TestRules {
    pub allow_same_second: bool,
    pub stateless_calls: AtomicU64,
    pub parent_calls: AtomicU64,
    pub after_calls: AtomicU64,
    pub reject_stateless: AtomicBool,
    pub reject_parent: AtomicBool,
    pub reject_after: AtomicBool,
}

impl TestRules {
    pub fn new() -> Arc<Self> {
        Arc::new(TestRules::default())
    }

    /// (stateless, parent, after-state) call counters.
    pub fn calls(&self) -> (u64, u64, u64) {
        (
            self.stateless_calls.load(Ordering::SeqCst),
            self.parent_calls.load(Ordering::SeqCst),
            self.after_calls.load(Ordering::SeqCst),
        )
    }
}

impl BlockValidator<Action, DefaultPreludeTx> for Arc<TestRules> {
    fn validate_stateless(
        &self,
        _block: &BlockRef<Action, DefaultPreludeTx>,
        _mint: &MintParams,
    ) -> Rerr {
        self.stateless_calls.fetch_add(1, Ordering::SeqCst);
        if self.reject_stateless.load(Ordering::SeqCst) {
            return Err(sys::errf!("probe rules reject stateless"));
        }
        Ok(())
    }

    fn validate_block_time(
        &self,
        header: &BlockHeader,
        parent: &BlockHeader,
        validation_time: u64,
    ) -> Rerr {
        let time = header.timestamp.value();
        if time > validation_time {
            return Err(sys::errf!("test block in the future"));
        }
        let prev = parent.timestamp.value();
        if time < prev || (time == prev && !self.allow_same_second) {
            return Err(sys::errf!("test block must be later than parent timestamp"));
        }
        Ok(())
    }

    fn validate_against_parent(
        &self,
        _block: &BlockRef<Action, DefaultPreludeTx>,
        _parent: &dyn BlockPkgView,
        _history: &dyn BlockHistory,
        _validation_time: u64,
        _flags: UpgradeFlags,
    ) -> Rerr {
        self.parent_calls.fetch_add(1, Ordering::SeqCst);
        if self.reject_parent.load(Ordering::SeqCst) {
            return Err(sys::errf!("probe rules reject parent"));
        }
        Ok(())
    }

    fn verify_after_state(
        &self,
        _block: &BlockRef<Action, DefaultPreludeTx>,
        _new_state: &dyn base::state::StateRead,
        _parent_state: &dyn base::state::StateRead,
    ) -> Rerr {
        self.after_calls.fetch_add(1, Ordering::SeqCst);
        if self.reject_after.load(Ordering::SeqCst) {
            return Err(sys::errf!("probe rules reject after-state"));
        }
        Ok(())
    }
}

/// Probe admission hooks with call counters (the ENGINE never calls these;
/// the host sequence in the tests does).
#[derive(Clone, Default)]
pub struct TestHooks {
    pub probes: Arc<AdmissionProbes>,
}

#[derive(Default)]
pub struct AdmissionProbes {
    pub arrive_calls: AtomicU64,
    pub admission_calls: AtomicU64,
    pub before_calls: AtomicU64,
    pub after_calls: AtomicU64,
    pub reject_arrive: AtomicBool,
    pub fail_arrive: AtomicBool,
    pub reject_admission: AtomicBool,
    pub reject_before: AtomicBool,
    pub reject_after: AtomicBool,
    pub defer_after_height: AtomicU64,
    pub held_blocks: std::sync::Mutex<Vec<AdmissionBlock<TestBlock>>>,
    pub retry_batch: std::sync::Mutex<Option<DeferredBatch<TestBlock>>>,
    pub retry_finishes: std::sync::Mutex<Vec<(u64, bool)>>,
}

type TestBlock = BlockRef<Action, DefaultPreludeTx>;

impl TestHooks {
    pub fn new() -> Self {
        Self::default()
    }

    /// (arrive, admission, before, after) call counters.
    pub fn counts(&self) -> (u64, u64, u64, u64) {
        (
            self.probes.arrive_calls.load(Ordering::SeqCst),
            self.probes.admission_calls.load(Ordering::SeqCst),
            self.probes.before_calls.load(Ordering::SeqCst),
            self.probes.after_calls.load(Ordering::SeqCst),
        )
    }
}

impl AdmissionHooks<TestBlock> for TestHooks {
    fn arrive(
        &self,
        _block: &AdmissionBlock<TestBlock>,
        _fast_sync: bool,
        _now: u64,
        _canonical_history: Option<&dyn BlockHistory>,
    ) -> Rerr {
        self.probes.arrive_calls.fetch_add(1, Ordering::SeqCst);
        if self.probes.fail_arrive.load(Ordering::SeqCst) {
            return Err(sys::errc(
                sys::codes::STORAGE_READ_FAILED,
                "probe hooks failed during arrive",
            ));
        }
        if self.probes.reject_arrive.load(Ordering::SeqCst) {
            return Err(sys::errf!("probe hooks reject arrive"));
        }
        Ok(())
    }

    fn admission(
        &self,
        _block: &AdmissionBlock<TestBlock>,
        _fast_sync: bool,
        _now: u64,
    ) -> Ret<AdmissionDecision> {
        self.probes.admission_calls.fetch_add(1, Ordering::SeqCst);
        if self.probes.reject_admission.load(Ordering::SeqCst) {
            return Ok(AdmissionDecision::Reject(
                "probe hooks reject admission".into(),
            ));
        }
        Ok(AdmissionDecision::Accept)
    }

    fn defer_orphan(
        &self,
        block: &AdmissionBlock<TestBlock>,
        now: u64,
    ) -> Ret<Option<chain::AdmissionDeferral>> {
        let id = self.probes.defer_after_height.load(Ordering::SeqCst);
        let mut held = self.probes.held_blocks.lock().unwrap();
        let parent = block.block().header().prev_hash;
        if id == 0
            || !held
                .iter()
                .any(|candidate| candidate.block().hash() == parent)
        {
            return Ok(None);
        }
        held.push(block.clone());
        Ok(Some(chain::AdmissionDeferral {
            id,
            retry_at: now.saturating_add(1),
            reason: "probe deferred this block's parent".into(),
        }))
    }

    fn before_execute(
        &self,
        _block: &AdmissionBlock<TestBlock>,
        _parent: &dyn BlockPkgView,
        _history: &dyn BlockHistory,
        _fast_sync: bool,
    ) -> Rerr {
        self.probes.before_calls.fetch_add(1, Ordering::SeqCst);
        if self.probes.reject_before.load(Ordering::SeqCst) {
            return Err(sys::errf!("probe hooks reject before_execute"));
        }
        Ok(())
    }

    fn after_execute(
        &self,
        block: &AdmissionBlock<TestBlock>,
        _new_state: &dyn base::state::StateRead,
        _parent_state: &dyn base::state::StateRead,
        _fast_sync: bool,
        now: u64,
    ) -> Ret<AdmissionDecision> {
        self.probes.after_calls.fetch_add(1, Ordering::SeqCst);
        if self.probes.reject_after.load(Ordering::SeqCst) {
            return Err(sys::errf!("probe hooks reject after_execute"));
        }
        let height = block.block().header().height;
        if height != 0 && height == self.probes.defer_after_height.load(Ordering::SeqCst) {
            self.probes.held_blocks.lock().unwrap().push(block.clone());
            return Ok(AdmissionDecision::Defer(chain::AdmissionDeferral {
                id: height,
                retry_at: now.saturating_add(1),
                reason: "probe deferred this block".into(),
            }));
        }
        Ok(AdmissionDecision::Accept)
    }

    fn take_deferred_batch(
        &self,
        min_height: u64,
        max_height: u64,
        _now: u64,
    ) -> Ret<Option<DeferredBatch<TestBlock>>> {
        let next = self.probes.retry_batch.lock().unwrap();
        let Some(batch) = next
            .as_ref()
            .filter(|batch| (min_height..=max_height).contains(&batch.id))
        else {
            return Ok(None);
        };
        self.probes.defer_after_height.store(0, Ordering::SeqCst);
        Ok(Some(DeferredBatch {
            id: batch.id,
            candidates: batch.candidates.clone(),
        }))
    }

    fn finish_deferred_batch(&self, id: u64, retry: bool) {
        self.probes.retry_finishes.lock().unwrap().push((id, retry));
        if !retry {
            self.probes.retry_batch.lock().unwrap().take();
        }
    }
}

/// Deterministic history: the genesis block at height 0, nothing above.
pub struct TestHistory {
    pub genesis: Arc<dyn BlockPkgView>,
}

impl BlockHistory for TestHistory {
    fn stable_height(&self) -> Ret<u64> {
        Ok(0)
    }

    fn block_at_height(&self, height: u64) -> Ret<Option<Arc<dyn BlockPkgView>>> {
        Ok((height == 0).then(|| Arc::clone(&self.genesis)))
    }
}

// --- MemStorage-style test backend -------------------------------------------

/// One durable generation of [`TestStorage`].
pub(crate) struct TestGen {
    /// Full state of this generation (tombstones applied).
    state: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    meta: BTreeMap<Vec<u8>, Vec<u8>>,
    bodies: BTreeMap<Hash, (u64, Vec<u8>)>,
    marker: Option<CommitMeta>,
    id: SnapshotId,
    ckpt: Checkpoint,
    bind: ParentBind,
}

/// An immutable state version of the test backend: either the durable base
/// (flat map, zero delta) or an in-memory child over a base snapshot.
#[derive(Clone)]
pub struct TestSnapshot {
    parent: Option<Arc<dyn StateSnapshot>>,
    delta: Option<Arc<FrozenDelta>>,
    flat: Option<Arc<BTreeMap<Vec<u8>, Vec<u8>>>>,
    bind: ParentBind,
    id: SnapshotId,
    depth: u64,
    ckpt: Checkpoint,
}

impl TestSnapshot {
    /// The durable base of one generation.
    fn durable(gen: &TestGen) -> Arc<dyn StateSnapshot> {
        Arc::new(TestSnapshot {
            parent: None,
            delta: None,
            flat: Some(Arc::clone(&gen.state)),
            bind: gen.bind,
            id: gen.id,
            depth: 0,
            ckpt: gen.ckpt.clone(),
        })
    }
}

impl engine::state::StateRead for TestSnapshot {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        if let Some(flat) = &self.flat {
            return Ok(flat.get(key).cloned());
        }
        if let Some(delta) = &self.delta {
            match delta.changes().get(key) {
                Some(Some(v)) => return Ok(Some(v.clone())),
                // Tombstone shadows everything below.
                Some(None) => return Ok(None),
                None => {}
            }
        }
        match &self.parent {
            Some(p) => p.get(key),
            None => Ok(None),
        }
    }
}

impl StateSnapshot for TestSnapshot {
    fn fork(&self) -> Box<dyn StateOverlay> {
        Box::new(TestOverlay {
            base: Arc::new(self.clone()),
            layers: vec![BTreeMap::new()],
            producing_bind: None,
        })
    }

    fn parent(&self) -> Option<Arc<dyn StateSnapshot>> {
        self.parent.clone()
    }

    fn delta(&self) -> Option<&Arc<FrozenDelta>> {
        self.delta.as_ref()
    }

    fn depth(&self) -> u64 {
        self.depth
    }

    fn bind(&self) -> ParentBind {
        self.bind
    }

    fn id(&self) -> SnapshotId {
        self.id
    }

    fn checkpoint_record(&self) -> Checkpoint {
        self.ckpt.clone()
    }
}

/// The writable overlay of the test backend (layered tombstone maps over a
/// base snapshot; LayeredState token discipline; open scope = freeze
/// error). The stamp semantics mirror the merged MemOverlay: the frozen
/// child's bind and id derive from the LAST stamp; an unstamped freeze
/// inherits the base bind (and its id will not match a real block step).
pub struct TestOverlay {
    base: Arc<dyn StateSnapshot>,
    layers: Vec<BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
    producing_bind: Option<ParentBind>,
}

impl TestOverlay {
    fn token_target(&self, token: u64) -> Ret<usize> {
        if token as usize >= self.layers.len() {
            return Err(sys::errc(
                sys::codes::INVALID_FORMAT,
                format!(
                    "overlay token {} is above the current depth {}",
                    token,
                    self.layers.len() - 1
                ),
            ));
        }
        Ok(token as usize + 1)
    }
}

impl engine::state::StateRead for TestOverlay {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        for layer in self.layers.iter().rev() {
            match layer.get(key) {
                Some(Some(v)) => return Ok(Some(v.clone())),
                Some(None) => return Ok(None),
                None => continue,
            }
        }
        self.base.get(key)
    }
}

impl StateOverlay for TestOverlay {
    fn set(&mut self, key: &[u8], value: Vec<u8>) {
        let top = self.layers.last_mut().expect("root layer always present");
        top.insert(key.to_vec(), Some(value));
    }

    fn del(&mut self, key: &[u8]) {
        let top = self.layers.last_mut().expect("root layer always present");
        top.insert(key.to_vec(), None);
    }

    fn checkpoint(&mut self) -> u64 {
        let token = (self.layers.len() - 1) as u64;
        self.layers.push(BTreeMap::new());
        token
    }

    fn commit_to(&mut self, token: u64) -> Rerr {
        let target = self.token_target(token)?;
        while self.layers.len() > target {
            let top = self.layers.pop().expect("len checked");
            let parent = self.layers.last_mut().expect("len >= 1");
            for (k, v) in top {
                parent.insert(k, v);
            }
        }
        Ok(())
    }

    fn rollback_to(&mut self, token: u64) -> Rerr {
        let target = self.token_target(token)?;
        while self.layers.len() > target {
            self.layers.pop();
        }
        Ok(())
    }

    fn stamp_producing_bind(&mut self, bind: ParentBind) {
        self.producing_bind = Some(bind);
    }

    fn freeze(mut self: Box<Self>) -> Ret<(Arc<dyn StateSnapshot>, Arc<FrozenDelta>)> {
        if self.layers.len() != 1 {
            return Err(sys::errc(
                sys::codes::INVALID_FORMAT,
                format!(
                    "cannot freeze an overlay with {} open scopes",
                    self.layers.len() - 1
                ),
            ));
        }
        let root = self.layers.pop().expect("len == 1");
        let delta = Arc::new(FrozenDelta::from_changes(root));
        // Same discipline as the merged MemOverlay: bind from the stamp
        // (inheriting the base when unstamped), id from the shared child
        // formula H(base id || block_hash || delta_bytes).
        let bind = self.producing_bind.unwrap_or_else(|| self.base.bind());
        let mut buf = Vec::with_capacity(64 + delta.delta_bytes().len());
        buf.extend_from_slice(self.base.id().as_bytes());
        buf.extend_from_slice(bind.block_hash.as_ref());
        buf.extend_from_slice(delta.delta_bytes());
        let id = SnapshotId::new(sys::calculate_hash(&buf));
        let depth = self.base.depth() + 1;
        let ckpt = self.base.checkpoint_record();
        let snapshot = Arc::new(TestSnapshot {
            parent: Some(self.base),
            delta: Some(Arc::clone(&delta)),
            flat: None,
            bind,
            id,
            depth,
            ckpt,
        });
        Ok((snapshot, delta))
    }
}

/// Generation-map test backend (the MemStorage-STYLE double: every commit
/// creates a new immutable generation; pinned generations stay alive
/// through `Arc` while any snapshot handle exists).
pub struct TestStorage {
    inner: RwLock<TestStorageInner>,
    receipt_config: Option<engine::receipts::ReceiptConfig>,
}

struct TestStorageInner {
    gens: Vec<Arc<TestGen>>,
    current: usize,
}

impl TestStorage {
    /// Fresh UNINITIALIZED store.
    pub fn new() -> Arc<dyn Storage> {
        Self::with_receipts(None)
    }

    pub fn with_receipts(
        receipt_config: Option<engine::receipts::ReceiptConfig>,
    ) -> Arc<dyn Storage> {
        Arc::new(TestStorage {
            receipt_config,
            inner: RwLock::new(TestStorageInner {
                gens: Vec::new(),
                current: 0,
            }),
        })
    }

    fn current_gen(&self) -> Option<Arc<TestGen>> {
        let g = self.inner.read().expect("test storage lock");
        g.gens.get(g.current).cloned()
    }

    fn gen_by_id(&self, id: &SnapshotId) -> Option<Arc<TestGen>> {
        let g = self.inner.read().expect("test storage lock");
        g.gens.iter().find(|gen| &gen.id == id).cloned()
    }
}

impl Storage for TestStorage {
    fn receipt_config(&self) -> Option<engine::receipts::ReceiptConfig> {
        self.receipt_config
    }

    fn durable_snapshot(&self) -> Arc<dyn StateSnapshot> {
        match self.current_gen() {
            Some(gen) => TestSnapshot::durable(&gen),
            None => {
                // The empty store's base: an empty flat map at height 0.
                let empty: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
                let bind = ParentBind {
                    height: 0,
                    block_hash: Hash::DEFAULT,
                };
                let id = SnapshotId::new(sys::calculate_hash(b"test-storage-empty"));
                let ckpt = Checkpoint::new(0, id, 0, Hash::DEFAULT);
                Arc::new(TestSnapshot {
                    parent: None,
                    delta: None,
                    flat: Some(Arc::new(empty)),
                    bind,
                    id,
                    depth: 0,
                    ckpt,
                })
            }
        }
    }

    fn checkpoint(&self) -> Checkpoint {
        match self.current_gen() {
            Some(gen) => gen.ckpt.clone(),
            None => {
                let id = SnapshotId::new(sys::calculate_hash(b"test-storage-empty"));
                Checkpoint::new(0, id, 0, Hash::DEFAULT)
            }
        }
    }

    fn initialize(
        &self,
        rows: Vec<(Vec<u8>, Vec<u8>)>,
        marker: CommitMeta,
        meta_puts: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        if marker.height != 0 {
            return Err(sys::errc(
                engine::codes::GENESIS_INVALID,
                "genesis marker height must be 0",
            ));
        }
        let mut g = self.inner.write().expect("test storage lock");
        if !g.gens.is_empty() {
            return Err(sys::errc(
                engine::codes::ALREADY_INITIALIZED,
                "test store already carries a genesis",
            ));
        }
        let mut state = BTreeMap::new();
        for (k, v) in rows {
            state.insert(k, v);
        }
        let mut meta = BTreeMap::new();
        for (k, v) in meta_puts {
            meta.insert(k, v);
        }
        let id = SnapshotId::new(sys::calculate_hash(
            &[b"test-genesis", marker.hash.as_ref()].concat(),
        ));
        let bind = ParentBind {
            height: marker.height,
            block_hash: marker.hash,
        };
        let ckpt = Checkpoint::new(0, id, marker.height, marker.hash);
        let gen = Arc::new(TestGen {
            state: Arc::new(state),
            meta,
            bodies: BTreeMap::new(),
            marker: Some(marker),
            id,
            ckpt,
            bind,
        });
        g.gens.push(Arc::clone(&gen));
        g.current = 0;
        Ok(TestSnapshot::durable(&gen))
    }

    fn initialized(&self) -> Ret<bool> {
        Ok(self
            .current_gen()
            .map(|g| g.marker.is_some())
            .unwrap_or(false))
    }

    fn commit_batch(
        &self,
        base: &dyn StateSnapshot,
        batch: StorageBatch,
    ) -> Ret<Arc<dyn StateSnapshot>> {
        batch.validate_shape()?;
        let mut g = self.inner.write().expect("test storage lock");
        let current = g.gens.get(g.current).cloned().ok_or_else(|| {
            sys::errc(
                engine::codes::COMMIT_BASE_STALE,
                "no durable generation yet",
            )
        })?;
        if base.id() != current.id {
            return Err(sys::errc(
                engine::codes::COMMIT_BASE_STALE,
                "commit base is not the current durable snapshot",
            ));
        }
        // Step-chain verification (section 9.2): gap / reorder / forged
        // child ids are rejected before anything is applied.
        let mut prev = base.id();
        let mut children = Vec::new();
        for step in &batch.steps {
            if step.parent() != prev {
                return Err(sys::errc(
                    engine::codes::COMMIT_REJECTED,
                    "version step chain gap or reorder",
                ));
            }
            step.verify_child()?;
            children.push(step.child());
            prev = step.child();
        }
        {
            let mut sorted = children.clone();
            sorted.sort();
            sorted.dedup();
            if sorted.len() != children.len() {
                return Err(sys::errc(
                    engine::codes::COMMIT_REJECTED,
                    "duplicate child id in batch",
                ));
            }
        }
        // Apply the deltas oldest -> newest.
        let mut state = (*current.state).clone();
        for step in &batch.steps {
            for (k, v) in step.delta().changes() {
                match v {
                    Some(val) => {
                        state.insert(k.clone(), val.clone());
                    }
                    None => {
                        state.remove(k);
                    }
                }
            }
        }
        // Bodies (idempotent, content-addressed; height 0 already rejected
        // by validate_shape).
        let mut bodies = current.bodies.clone();
        for (height, hash, data) in batch.bodies {
            bodies.entry(hash).or_insert((height, data));
        }
        // Meta.
        let mut meta = current.meta.clone();
        for (k, v) in batch.meta_puts {
            meta.insert(k, v);
        }
        for k in batch.meta_dels {
            meta.remove(&k);
        }
        // Marker + identity of the new generation.
        let marker = batch.state_marker.or_else(|| current.marker.clone());
        let (new_height, new_hash) = marker
            .as_ref()
            .map(|m| (m.height, m.hash))
            .unwrap_or((current.bind.height, current.bind.block_hash));
        let new_id = batch.steps.last().map(|s| s.child()).unwrap_or(current.id);
        if batch.steps.is_empty()
            && (new_height != current.bind.height || new_hash != current.bind.block_hash)
        {
            return Err(sys::errc(
                engine::codes::COMMIT_REJECTED,
                "metadata-only batch may not rewrite the state marker height/hash",
            ));
        }
        let bind = ParentBind {
            height: new_height,
            block_hash: new_hash,
        };
        let ckpt = Checkpoint::new(current.ckpt.generation() + 1, new_id, new_height, new_hash);
        let gen = Arc::new(TestGen {
            state: Arc::new(state),
            meta,
            bodies,
            marker,
            id: new_id,
            ckpt,
            bind,
        });
        let new_index = g.gens.len();
        g.gens.push(Arc::clone(&gen));
        g.current = new_index;
        Ok(TestSnapshot::durable(&gen))
    }

    fn put_body(&self, height: u64, hash: &Hash, data: Vec<u8>) -> Rerr {
        if height == 0 {
            return Err(sys::errc(
                engine::codes::COMMIT_REJECTED,
                "genesis block (height 0) must not be stored as a body",
            ));
        }
        let mut g = self.inner.write().expect("test storage lock");
        let current =
            g.gens.get(g.current).cloned().ok_or_else(|| {
                sys::errc(engine::codes::COMMIT_FAILED, "no durable generation yet")
            })?;
        let mut bodies = current.bodies.clone();
        bodies.entry(*hash).or_insert((height, data));
        let gen = Arc::new(TestGen {
            state: Arc::clone(&current.state),
            meta: current.meta.clone(),
            bodies,
            marker: current.marker.clone(),
            id: current.id,
            ckpt: current.ckpt.clone(),
            bind: current.bind,
        });
        let idx = g.current;
        g.gens[idx] = gen;
        Ok(())
    }

    fn read_body(&self, hash: &Hash) -> Ret<Option<Vec<u8>>> {
        let g = self.inner.read().expect("test storage lock");
        for gen in g.gens.iter().rev() {
            if let Some((_, data)) = gen.bodies.get(hash) {
                return Ok(Some(data.clone()));
            }
        }
        Ok(None)
    }

    fn read_meta(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        let g = self.inner.read().expect("test storage lock");
        Ok(g.gens
            .get(g.current)
            .and_then(|gen| gen.meta.get(key).cloned()))
    }

    fn scan_state(&self, snapshot: &dyn StateSnapshot, f: &mut dyn FnMut(&[u8], &[u8])) -> Rerr {
        // Collect the parent chain (immediate parent first, durable root
        // last). Bound snapshots override only the TOP id, so the chain
        // root identifies the durable generation.
        let mut parents: Vec<Arc<dyn StateSnapshot>> = Vec::new();
        let mut cur = snapshot.parent();
        while let Some(p) = cur {
            let next = p.parent();
            parents.push(p);
            cur = next;
        }
        let apply_delta = |d: &FrozenDelta, merged: &mut BTreeMap<Vec<u8>, Vec<u8>>| {
            for (k, v) in d.changes() {
                match v {
                    Some(val) => {
                        merged.insert(k.clone(), val.clone());
                    }
                    None => {
                        merged.remove(k);
                    }
                }
            }
        };
        match parents.last() {
            Some(root) => {
                let gen = self.gen_by_id(&root.id()).ok_or_else(|| {
                    sys::errc(
                        engine::codes::STORAGE_CORRUPT,
                        "scan_state snapshot is not from this store",
                    )
                })?;
                let mut merged = (*gen.state).clone();
                // Ancestor deltas oldest -> newest.
                for snap in parents.iter().rev() {
                    if let Some(d) = snap.delta() {
                        apply_delta(d, &mut merged);
                    }
                }
                // The argument's own delta last.
                if let Some(d) = snapshot.delta() {
                    apply_delta(d, &mut merged);
                }
                for (k, v) in merged {
                    f(k.as_slice(), v.as_slice());
                }
                Ok(())
            }
            None => {
                // The argument itself is the durable base.
                let gen = self.gen_by_id(&snapshot.id()).ok_or_else(|| {
                    sys::errc(
                        engine::codes::STORAGE_CORRUPT,
                        "scan_state snapshot is not from this store",
                    )
                })?;
                for (k, v) in gen.state.iter() {
                    f(k.as_slice(), v.as_slice());
                }
                Ok(())
            }
        }
    }
}

// --- block / tx builders -----------------------------------------------------

/// The injected "now" of the test host (seconds; far above every block).
pub const VALIDATION_TIME: u64 = 1_000_000;

/// Build a signed type-2 HAC transfer tx.
pub fn transfer_tx(
    main: &Account,
    to: &Address,
    zhu: u64,
    fee_zhu: u64,
    ts: u64,
) -> Ret<TxRef<Action, DefaultPreludeTx>> {
    let mut b = TxBuilder::<Action, DefaultPreludeTx>::standard(
        base::types::TX_TYPE_2,
        Address::from(*main.address()),
        Amount::zhu(fee_zhu),
    )?;
    b.push_action(Action::TransferHacTo(TransferHacTo::new(
        AddrOrPtr::Addr(*to),
        Amount::zhu(zhu),
    )))?;
    b.set_timestamp(ts)?;
    b.fill_sign_account(main)?;
    let tx = b.build();
    match tx {
        Transaction::Standard(_) => Ok(TxRef::from_transaction(tx)),
        _ => unreachable!("standard builder yields a standard tx"),
    }
}

/// Build a signed type-3 `Note` tx (the second-chain's NEW kind).
pub fn note_tx(
    main: &Account,
    marker: u8,
    fee_zhu: u64,
    ts: u64,
) -> Ret<TxRef<Action, DefaultPreludeTx>> {
    let mut b = TxBuilder::<Action, DefaultPreludeTx>::standard(
        base::types::TX_TYPE_3,
        Address::from(*main.address()),
        Amount::zhu(fee_zhu),
    )?;
    b.push_action(Action::Note(Note {
        marker: Uint1::from(marker),
    }))?;
    b.set_gas_max(1)?;
    b.set_timestamp(ts)?;
    b.fill_sign_account(main)?;
    let tx = b.build();
    match tx {
        Transaction::Standard(_) => Ok(TxRef::from_transaction(tx)),
        _ => unreachable!("standard builder yields a standard tx"),
    }
}

/// Build a signed type-3 `SkipProbe` tx.
pub fn skip_probe_tx(
    main: &Account,
    fee_zhu: u64,
    ts: u64,
) -> Ret<TxRef<Action, DefaultPreludeTx>> {
    let mut b = TxBuilder::<Action, DefaultPreludeTx>::standard(
        base::types::TX_TYPE_3,
        Address::from(*main.address()),
        Amount::zhu(fee_zhu),
    )?;
    b.push_action(Action::SkipProbe(SkipProbe {
        reserved: Uint1::from(0),
    }))?;
    b.set_gas_max(1)?;
    b.set_timestamp(ts)?;
    b.fill_sign_account(main)?;
    let tx = b.build();
    match tx {
        Transaction::Standard(_) => Ok(TxRef::from_transaction(tx)),
        _ => unreachable!("standard builder yields a standard tx"),
    }
}

/// Build a guards-only tx (the all-GUARD topology probe).
pub fn guards_tx(main: &Account, ts: u64) -> Ret<TxRef<Action, DefaultPreludeTx>> {
    let mut b = TxBuilder::<Action, DefaultPreludeTx>::standard(
        base::types::TX_TYPE_2,
        Address::from(*main.address()),
        Amount::zhu(1),
    )?;
    b.push_action(Action::Message(Message {
        data: BytesW1::from(b"m".to_vec()).expect("message bytes"),
    }))?;
    b.push_action(Action::Blob(Blob {
        data: BytesW2::from(b"b".to_vec()).expect("blob bytes"),
    }))?;
    b.set_timestamp(ts)?;
    b.fill_sign_account(main)?;
    let tx = b.build();
    match tx {
        Transaction::Standard(_) => Ok(TxRef::from_transaction(tx)),
        _ => unreachable!("standard builder yields a standard tx"),
    }
}

/// Assemble a block over `txs` (prelude first) with the given header
/// facts; the merkle root is recomputed here (the builder discipline).
pub fn build_block(
    prev_hash: Hash,
    height: u64,
    timestamp: u64,
    prelude_body: DefaultPreludeTx,
    txs: Vec<TxRef<Action, DefaultPreludeTx>>,
) -> BlockRef<Action, DefaultPreludeTx> {
    let prelude_tx: TxRef<Action, DefaultPreludeTx> =
        TxRef::from_transaction(Transaction::Prelude(prelude_body));
    let mut all = vec![prelude_tx];
    all.extend(txs);
    let hashes: Vec<Hash> = all.iter().map(|t| t.hash_with_fee()).collect();
    let mut header = BlockHeader::default();
    header.height = height;
    header.timestamp = Timestamp::from(timestamp);
    header.prev_hash = prev_hash;
    header.tx_count = all.len() as u32;
    header.mrkl_root = calculate_mrklroot(&hashes);
    let block = Block { header, txs: all };
    BlockRef::from_block(block, sys_block_hasher)
}

/// A prelude body for `author` (reward 1 mei, per-block deterministic nonce).
pub fn prelude(author: Address, timestamp: u64) -> DefaultPreludeTx {
    DefaultPreludeTx::new(
        author,
        Amount::mei(1),
        Fixed16::DEFAULT,
        Hash::from(sys::calculate_hash(&timestamp.to_be_bytes())),
    )
}

/// Balance of `addr` as seen through `snapshot` (durable or in-memory): the
/// HAC segment of the composite corestate record.
pub fn balance_at(snapshot: &Arc<dyn StateSnapshot>, addr: &Address) -> Ret<Amount> {
    let key = base::corestate::numeric_state_key(0x0b, addr);
    match snapshot.get(&key)? {
        None => Ok(Amount::zero()),
        Some(raw) => {
            let (balance, used) = field::Balance::decode(&raw)?;
            debug_assert_eq!(used, raw.len());
            Ok(balance.hacash)
        }
    }
}

/// Read one key through `snapshot`.
pub fn read_at(snapshot: &Arc<dyn StateSnapshot>, key: &[u8]) -> Ret<Option<Vec<u8>>> {
    snapshot.get(key)
}

pub struct LeafChain;

impl ChainConfig for LeafChain {
    type Engine = LeafKit;
    type Validator = Arc<TestRules>;
    type Admission = TestHooks;
    type Choice = LongestHeightForkChoice;
}

pub fn configured_chain(
    engine: &Arc<engine::Engine<LeafKit>>,
    rules: Arc<TestRules>,
    hooks: TestHooks,
) -> Chain<LeafChain> {
    Chain::new(Arc::clone(engine), rules, hooks, LongestHeightForkChoice)
}

/// Evaluate a candidate through the chain's full live path.
pub fn host_strict_sequence(
    eng: &Arc<engine::Engine<LeafKit>>,
    block: &BlockRef<Action, DefaultPreludeTx>,
    parent_pkg: &Arc<dyn BlockPkgView>,
    parent_snapshot: Arc<dyn StateSnapshot>,
    history: &dyn BlockHistory,
    rules: &Arc<TestRules>,
    hooks: &TestHooks,
) -> Ret<engine::receipts::ExecuteProduct> {
    let mut chain = configured_chain(eng, Arc::clone(rules), hooks.clone());
    let score = ForkChoiceKey::from_height(parent_pkg.header().height);
    let branch = Branch {
        parent: parent_pkg.as_ref(),
        snapshot: parent_snapshot,
        history,
        score: &score,
    };
    Ok(chain
        .evaluate_block(block, branch, VALIDATION_TIME)?
        .outcome)
}

/// Submit one executed product to storage (host commit decision) and
/// return the NEW durable snapshot.
pub fn commit_product(
    storage: &Arc<dyn Storage>,
    product: engine::receipts::ExecuteProduct,
) -> Ret<Arc<dyn StateSnapshot>> {
    let base = storage.durable_snapshot();
    let batch = StorageBatch {
        steps: vec![product.step],
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: Some(CommitMeta {
            height: product.height,
            hash: product.block_hash,
            marker: b"block".to_vec(),
        }),
    };
    storage.commit_batch(base.as_ref(), batch)
}

/// Budget record reader: `(remaining B, applied capacity C)` when present.
pub fn budget_record_at(snapshot: &Arc<dyn StateSnapshot>) -> Ret<Option<(u128, u128)>> {
    match read_at(snapshot, &[KEY_CONTRACT_STORAGE_BUDGET])? {
        None => Ok(None),
        Some(raw) => {
            let (record, used) = engine::overlay::ContractStorageBudget::decode(&raw)?;
            debug_assert_eq!(used, raw.len());
            Ok(Some((
                record.remaining_bytes.uint(),
                record.applied_capacity_bytes.uint(),
            )))
        }
    }
}

/// Transient budget key probe: `(start leaked, used leaked)`.
pub fn budget_transients_at(snapshot: &Arc<dyn StateSnapshot>) -> Ret<(bool, bool)> {
    let start = read_at(snapshot, BLOCK_BUDGET_START_KEY)?;
    let used = read_at(snapshot, BLOCK_BUDGET_USED_KEY)?;
    Ok((start.is_some(), used.is_some()))
}

/// Full-state scan of a snapshot through the store (sorted by key).
pub fn scan_sorted(
    storage: &Arc<dyn Storage>,
    snapshot: &Arc<dyn StateSnapshot>,
) -> Ret<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    storage.scan_state(snapshot.as_ref(), &mut |k, v| {
        rows.push((k.to_vec(), v.to_vec()));
    })?;
    rows.sort();
    Ok(rows)
}

/// The leaf's sealed block hasher (test assembly).
pub fn leaf_hasher() -> base::BlockHashFn {
    sys_block_hasher
}

/// Assemble a block from a RAW transaction list (order kept verbatim; the
/// merkle root recomputed). Layout probes use this to place preludes in
/// illegal positions.
pub fn build_block_raw(
    prev_hash: Hash,
    height: u64,
    timestamp: u64,
    txs: Vec<TxRef<Action, DefaultPreludeTx>>,
) -> BlockRef<Action, DefaultPreludeTx> {
    let hashes: Vec<Hash> = txs.iter().map(|t| t.hash_with_fee()).collect();
    let mut header = BlockHeader::default();
    header.height = height;
    header.timestamp = Timestamp::from(timestamp);
    header.prev_hash = prev_hash;
    header.tx_count = txs.len() as u32;
    header.mrkl_root = calculate_mrklroot(&hashes);
    let block = Block { header, txs };
    BlockRef::from_block(block, sys_block_hasher)
}

/// The typed genesis of kit `K` under the sealed hasher.
pub fn genesis_ref() -> Ret<BlockRef<Action, DefaultPreludeTx>> {
    leaf_genesis_block()
}
