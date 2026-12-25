//! Block execution overlay machinery (ENGINE-ARCH section 6.2
//! `engine::overlay`): block-scope / tx-scope / AST-scope checkpointing on
//! top of the state version model, plus the block-level contract storage
//! budget lifecycle ported from old `base/src/ledger/contract_storage.rs` +
//! `chain/src/apply.rs` (`init_block_contract_storage_budget` / settle /
//! verify).
//!
//! Execution order per block (spec section 6.3, old `chain/src/apply.rs`):
//! derive env -> prelude position -> init_block_contract_storage_budget ->
//! per-tx sub-transaction -> `fee_got` sum -> settle/verify budget ->
//! verify ledger invariants -> freeze the overlay into the child snapshot.
//! Receipts are assembled AFTER the freeze by the executor (never inside
//! `StateOverlay::freeze`).
//!
//! The budget lifecycle's activation windows / schedule / quota come from
//! the kit's parameter table (`ContractStorageFeeConfig` section) — the
//! engine never hard-codes heights. A missing section means the mechanism
//! is not configured and the whole lifecycle is the legacy no-op.
//!
//! IMPLEMENTATION OWNER: batch E-T2 (see docs/ENGINE-CONTRACTS.md).

use std::sync::Arc;

use base::action::ActionExec;
use base::exec_session::SiblingActions;
use base::params::ParamTable;
use base::port::{VmFactory, VmSlot};
use base::state::{StateLayer, StateRead};
use base::tx_view::{Env, GasMeter};
use base::types::{TransactionView, TxExec, TxProtocol};
use base::{ProtocolTypes, TxRefOf};
use field::{Decode, Encode, Reader, Uint1, Uint12};
use protocol::exec::{execute_sealed_standard_with_rules, TxRules, TxSiblings};
use sys::{codes, errc, Error, Rerr, Ret};

use crate::context::EngineContext;
use crate::state::{StateOverlay, StateRead as EngineStateRead, StateSnapshot};

// ---------------------------------------------------------------------------
// Driver-level adapters between the engine overlay traits and base's
// StateRead / StateLayer (balance settlement, budget lifecycle, rules).
// ---------------------------------------------------------------------------

/// Mutable facade over the executing block overlay implementing base's
/// `StateRead` + `StateLayer` (the driver's balance settlement and the
/// budget lifecycle read and write the block scope through it).
pub struct BlockOverlayWrite<'a> {
    overlay: &'a mut dyn StateOverlay,
}

impl<'a> BlockOverlayWrite<'a> {
    /// Facade over an overlay reference.
    pub fn new(overlay: &'a mut dyn StateOverlay) -> Self {
        BlockOverlayWrite { overlay }
    }
}

impl StateRead for BlockOverlayWrite<'_> {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        EngineStateRead::get(self.overlay, key)
    }
}

impl StateLayer for BlockOverlayWrite<'_> {
    fn set(&mut self, key: &[u8], val: Vec<u8>) {
        StateOverlay::set(self.overlay, key, val);
    }
    fn del(&mut self, key: &[u8]) {
        StateOverlay::del(self.overlay, key);
    }
}

/// Read-only facade over a frozen snapshot implementing base's `StateRead`.
pub struct SnapshotReader {
    snapshot: Arc<dyn StateSnapshot>,
}

impl SnapshotReader {
    /// Facade over a snapshot handle.
    pub fn new(snapshot: Arc<dyn StateSnapshot>) -> Self {
        SnapshotReader { snapshot }
    }
}

impl StateRead for SnapshotReader {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        EngineStateRead::get(self.snapshot.as_ref(), key)
    }
}

/// Read-only facade over an executing overlay implementing base's
/// `StateRead` (post-execution checks that must see the unfrozen block
/// scope; no open scopes may remain).
pub struct OverlayReader<'a> {
    overlay: &'a dyn StateOverlay,
}

impl<'a> OverlayReader<'a> {
    /// Facade over an overlay reference.
    pub fn new(overlay: &'a dyn StateOverlay) -> Self {
        OverlayReader { overlay }
    }
}

impl StateRead for OverlayReader<'_> {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        EngineStateRead::get(self.overlay, key)
    }
}

// ---------------------------------------------------------------------------
// Contract storage fee configuration (kit parameter section)
// ---------------------------------------------------------------------------

pub use base::contract_vm::{
    ContractStorageFeeParams as ContractStorageFeeConfig, BLOCK_BUDGET_START_KEY,
    BLOCK_BUDGET_USED_KEY, CONTRACT_STORAGE_RULE_V1,
};

/// The kit's storage-fee configuration: `Ok(Some(..))` when the table
/// carries the section, `Ok(None)` when it does not (mechanism not
/// configured = legacy no-op lifecycle). A PRESENT section that fails
/// validation is an error, never silently disabled.
pub fn storage_fee_config(
    params: &base::params::ParamTable,
) -> Ret<Option<ContractStorageFeeConfig>> {
    match params.get_shared::<ContractStorageFeeConfig>() {
        Ok(cfg) => {
            cfg.validate()?;
            Ok(Some((*cfg).clone()))
        }
        Err(e) if e.is(codes::MISSING_PARAM_SECTION) => Ok(None),
        Err(e) => Err(e),
    }
}

// ---------------------------------------------------------------------------
// Budget lifecycle (port of old base/src/ledger/contract_storage.rs)
// ---------------------------------------------------------------------------

/// Persistent budget record: numeric namespace byte (unused: 0x12).
pub const KEY_CONTRACT_STORAGE_BUDGET: u8 = 0x12;

/// `state_version` of the persisted budget record encoding.
pub const CONTRACT_STORAGE_BUDGET_VERSION_V1: u8 = 1;

/// The persisted contract storage discount budget (old section 4.1). Field
/// order is a state codec boundary; extensions are append-only with a
/// bumped version.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ContractStorageBudget {
    pub state_version: Uint1,
    /// `B`: remaining discount capacity in bytes.
    pub remaining_bytes: Uint12,
    /// The capacity `C` this record has already been applied against.
    pub applied_capacity_bytes: Uint12,
}

impl Encode for ContractStorageBudget {
    fn size(&self) -> usize {
        self.state_version.size() + self.remaining_bytes.size() + self.applied_capacity_bytes.size()
    }

    fn encode_to(&self, out: &mut Vec<u8>) {
        self.state_version.encode_to(out);
        self.remaining_bytes.encode_to(out);
        self.applied_capacity_bytes.encode_to(out);
    }
}

impl Decode for ContractStorageBudget {
    fn decode(buf: &[u8]) -> Ret<(Self, usize)> {
        let mut reader = Reader::new(buf);
        let value = Self {
            state_version: reader.read()?,
            remaining_bytes: reader.read()?,
            applied_capacity_bytes: reader.read()?,
        };
        if reader.remaining() != 0 {
            return Err(errc(
                codes::INVALID_FORMAT,
                format!(
                    "contract storage budget decode: trailing {} bytes",
                    reader.remaining()
                ),
            ));
        }
        Ok((value, reader.used()))
    }
}

/// Budget state and lifecycle invariants use the legacy fatal decode class.
fn budget_fatal(msg: impl std::fmt::Display) -> Error {
    errc(
        codes::STATE_DECODE_FAILED,
        format!("contract storage budget: {msg}"),
    )
    .with_extra_class(crate::codes::BUDGET_INVARIANT)
}

/// Read the persisted budget record (state decode failures surface as
/// faults).
pub fn read_contract_storage_budget(read: &dyn StateRead) -> Ret<Option<ContractStorageBudget>> {
    match read.get(&[KEY_CONTRACT_STORAGE_BUDGET])? {
        None => Ok(None),
        Some(raw) => {
            let (record, used) = ContractStorageBudget::decode(&raw).map_err(|e| {
                errc(
                    codes::STATE_DECODE_FAILED,
                    format!("contract storage budget record failed decode: {}", e.msg),
                )
            })?;
            if used != raw.len() {
                return Err(budget_fatal(format!(
                    "budget record has {} trailing bytes",
                    raw.len() - used
                )));
            }
            Ok(Some(record))
        }
    }
}

/// Write the persisted budget record.
pub fn set_contract_storage_budget(layer: &mut dyn StateLayer, budget: &ContractStorageBudget) {
    let mut out = Vec::new();
    budget.encode_to(&mut out);
    layer.set(&[KEY_CONTRACT_STORAGE_BUDGET], out);
}

/// The block-level budget snapshot every contract storage fee in the block
/// reads (old section 4.2): `B_start` never moves within the block; `D`
/// aggregates through tx-layer commits; the block quota `K` is fixed at
/// `min(B_start, K_max)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContractStorageBlockSnapshot {
    /// `B_start`: remaining discount capacity at block start (parent state).
    pub remaining_start: u128,
    /// `D`: discount-consumed billed bytes so far in this block layer.
    pub used_discount: u128,
    /// `C = T × R` at the current height (after any expansion migration).
    pub capacity: u128,
    /// `R`: active per-block supplement rate.
    pub rate: u128,
    /// `K = min(B_start, K_max)`: total discount quota for the block.
    pub quota: u128,
}

impl ContractStorageBlockSnapshot {
    /// Quota still grantable in this block: `K - D`.
    pub fn remaining_quota(&self) -> u128 {
        self.quota.saturating_sub(self.used_discount)
    }
}

fn read_u128_transient(read: &dyn StateRead, key: &[u8]) -> Ret<Option<u128>> {
    match read.get(key)? {
        None => Ok(None),
        Some(raw) => {
            let (v, used) = Uint12::decode(&raw).map_err(|e| {
                budget_fatal(format!(
                    "transient budget key {} failed decode: {}",
                    String::from_utf8_lossy(key),
                    e.msg
                ))
            })?;
            if used != raw.len() {
                return Err(budget_fatal("transient budget value has trailing bytes"));
            }
            Ok(Some(v.uint()))
        }
    }
}

fn write_u128_transient(layer: &mut dyn StateLayer, key: &[u8], value: u128) -> Rerr {
    let encoded = Uint12::from_checked(value)
        .ok_or_else(|| budget_fatal(format!("transient value {value} overflows Uint12")))?;
    layer.set(key, encoded.encode());
    Ok(())
}

/// Block-start initialization (old section 4.2): read the parent budget,
/// apply the capacity-expansion migration if the active capacity grew,
/// install the transient `B_start`/`D=0` snapshot on the block layer.
/// Idempotent errors (a missing/extra record, shrink, or stale version) are
/// fatal lifecycle facts, not user errors. `Ok(None)` = mechanism inactive.
pub fn init_block_contract_storage_budget<L: StateLayer + StateRead>(
    layer: &mut L,
    cfg: &ContractStorageFeeConfig,
    height: u64,
) -> Ret<Option<ContractStorageBlockSnapshot>> {
    let snapshot = preview_contract_storage_budget(layer, cfg, height)?;
    if let Some(start) = snapshot {
        write_u128_transient(layer, BLOCK_BUDGET_START_KEY, start.remaining_start)?;
        write_u128_transient(layer, BLOCK_BUDGET_USED_KEY, 0)?;
    }
    Ok(snapshot)
}

/// Compute the same opening balance for block execution and wallet quotes.
pub fn preview_contract_storage_budget(
    state: &dyn StateRead,
    cfg: &ContractStorageFeeConfig,
    height: u64,
) -> Ret<Option<ContractStorageBlockSnapshot>> {
    if !cfg.is_active_at(height) {
        return Ok(None);
    }
    let Some((_, rate)) = cfg.active_entry(height) else {
        return Err(budget_fatal(format!(
            "no active schedule entry at {height}"
        )));
    };
    let capacity = cfg.capacity_at(height)?;
    let rate = u128::from(rate);
    let record = read_contract_storage_budget(state)?;
    let start = match record {
        None => {
            // Missing record: the bucket never spent anything (`B0 = C`).
            capacity
        }
        Some(record) => {
            if record.state_version.uint() != CONTRACT_STORAGE_BUDGET_VERSION_V1 {
                return Err(budget_fatal(format!(
                    "unsupported budget state version {}",
                    record.state_version.uint()
                )));
            }
            let applied = record.applied_capacity_bytes.uint();
            let remaining = record.remaining_bytes.uint();
            if capacity < applied {
                return Err(budget_fatal(format!(
                    "active capacity {capacity} shrank below applied capacity {applied}; \
                     capacity reduction requires a new rule version"
                )));
            }
            if remaining > applied {
                return Err(budget_fatal(format!(
                    "remaining budget {remaining} exceeds recorded capacity {applied}"
                )));
            }
            // Expansion migration: keep the absolutely used amount, credit
            // the whole capacity delta to remaining budget.
            remaining.checked_add(capacity - applied).ok_or_else(|| {
                budget_fatal(format!(
                    "capacity migration overflow: {remaining} + {}",
                    capacity - applied
                ))
            })?
        }
    };
    Ok(Some(ContractStorageBlockSnapshot {
        remaining_start: start,
        used_discount: 0,
        capacity,
        rate,
        quota: cfg.block_quota(start),
    }))
}

/// Read the live block snapshot from the current execution layer (used by
/// contract fee enforcement). A missing snapshot after activation is a
/// lifecycle bug on whichever execution path created this layer — fatal by
/// design.
pub fn read_block_contract_storage_snapshot(
    read: &dyn StateRead,
    cfg: &ContractStorageFeeConfig,
    height: u64,
) -> Ret<Option<ContractStorageBlockSnapshot>> {
    if !cfg.is_active_at(height) {
        return Ok(None);
    }
    let Some((_, rate)) = cfg.active_entry(height) else {
        return Err(budget_fatal(format!(
            "no active schedule entry at {height}"
        )));
    };
    let capacity = cfg.capacity_at(height)?;
    let start = read_u128_transient(read, BLOCK_BUDGET_START_KEY)?
        .ok_or_else(|| budget_fatal("block budget snapshot missing while active"))?;
    if start > capacity {
        return Err(budget_fatal(format!(
            "block budget start {start} exceeds capacity {capacity}"
        )));
    }
    let used = read_u128_transient(read, BLOCK_BUDGET_USED_KEY)?
        .ok_or_else(|| budget_fatal("block budget used key missing while active"))?;
    if used > cfg.block_quota(start) {
        return Err(budget_fatal(format!(
            "block discount usage {used} exceeds quota {}",
            cfg.block_quota(start)
        )));
    }
    Ok(Some(ContractStorageBlockSnapshot {
        remaining_start: start,
        used_discount: used,
        capacity,
        rate: u128::from(rate),
        quota: cfg.block_quota(start),
    }))
}

/// Consume `charge_bytes` of block discount quota for one whole transaction
/// (old section 4.3 step 4: all-or-nothing). The write lands on the calling
/// tx layer, so a tx-level rollback removes it together with the rest of
/// the transaction effects.
pub fn consume_block_contract_storage_discount(
    layer: &mut dyn StateLayer,
    snapshot: &ContractStorageBlockSnapshot,
    charge_bytes: usize,
) -> Ret<ContractStorageBlockSnapshot> {
    let charge = charge_bytes as u128;
    let remaining_quota = snapshot.remaining_quota();
    if charge > remaining_quota {
        return Err(sys::errf!(
            "contract storage discount quota exhausted: tx needs {charge} bytes, block has {remaining_quota} left (quota {}, used {})",
            snapshot.quota,
            snapshot.used_discount
        ));
    }
    let used = snapshot
        .used_discount
        .checked_add(charge)
        .ok_or_else(|| budget_fatal("block discount usage overflow"))?;
    write_u128_transient(layer, BLOCK_BUDGET_USED_KEY, used)?;
    let mut next = *snapshot;
    next.used_discount = used;
    Ok(next)
}

/// Facts returned by settlement for node observability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContractStorageSettlement {
    pub b_start: u128,
    pub discount_used: u128,
    pub b_next: u128,
    pub capacity: u128,
    pub rate: u128,
}

/// Block settlement (old section 4.4): `B_next = min(C, B_start - D + R)`;
/// write the persisted record and delete the transient snapshot. Called
/// exactly once per block execution on every path (strict, fast-sync,
/// replay). `Ok(None)` = mechanism inactive.
pub fn settle_block_contract_storage_budget<L: StateLayer + StateRead>(
    layer: &mut L,
    cfg: &ContractStorageFeeConfig,
    height: u64,
) -> Ret<Option<ContractStorageSettlement>> {
    let Some(snapshot) = read_block_contract_storage_snapshot(layer, cfg, height)? else {
        return Ok(None);
    };
    // Transaction admission guarantees D <= K <= B_start; anything else is a
    // double-settlement or aggregation leak and must never reach persisted
    // state.
    let remaining = snapshot
        .remaining_start
        .checked_sub(snapshot.used_discount)
        .ok_or_else(|| {
            budget_fatal(format!(
                "budget underflow: B_start {} < D {}",
                snapshot.remaining_start, snapshot.used_discount
            ))
        })?;
    let b_next = remaining
        .checked_add(snapshot.rate)
        .ok_or_else(|| {
            budget_fatal(format!(
                "budget refill overflow: {remaining} + {}",
                snapshot.rate
            ))
        })?
        .min(snapshot.capacity);
    let settlement = ContractStorageSettlement {
        b_start: snapshot.remaining_start,
        discount_used: snapshot.used_discount,
        b_next,
        capacity: snapshot.capacity,
        rate: snapshot.rate,
    };
    let record = ContractStorageBudget {
        state_version: Uint1::from(CONTRACT_STORAGE_BUDGET_VERSION_V1),
        remaining_bytes: Uint12::from_checked(b_next)
            .ok_or_else(|| budget_fatal(format!("B_next {b_next} overflows Uint12")))?,
        applied_capacity_bytes: Uint12::from_checked(snapshot.capacity)
            .ok_or_else(|| budget_fatal("capacity overflows Uint12"))?,
    };
    set_contract_storage_budget(layer, &record);
    layer.del(BLOCK_BUDGET_START_KEY);
    layer.del(BLOCK_BUDGET_USED_KEY);
    Ok(Some(settlement))
}

/// Post-block state verification (old section C6): the transient keys must
/// be gone. Disabled profiles must not persist a budget record; enabled
/// profiles must have a record that decodes and satisfies `B <= C` with
/// capacity matching the active schedule.
pub fn verify_block_contract_storage_state(
    read: &dyn StateRead,
    cfg: &ContractStorageFeeConfig,
    height: u64,
) -> Rerr {
    if read_u128_transient(read, BLOCK_BUDGET_START_KEY)?.is_some() {
        return Err(budget_fatal(
            "transient budget start key leaked into settled state",
        ));
    }
    if read_u128_transient(read, BLOCK_BUDGET_USED_KEY)?.is_some() {
        return Err(budget_fatal(
            "transient budget used key leaked into settled state",
        ));
    }
    if cfg.is_disabled() {
        if read_contract_storage_budget(read)?.is_some() {
            return Err(budget_fatal(
                "budget record exists while discount is disabled",
            ));
        }
        return Ok(());
    }
    let capacity = cfg.capacity_at(height)?;
    let record = read_contract_storage_budget(read)?
        .ok_or_else(|| budget_fatal("budget record missing after settlement"))?;
    if record.state_version.uint() != CONTRACT_STORAGE_BUDGET_VERSION_V1 {
        return Err(budget_fatal(format!(
            "unsupported budget state version {}",
            record.state_version.uint()
        )));
    }
    if record.applied_capacity_bytes.uint() != capacity {
        return Err(budget_fatal(format!(
            "settled record capacity {} does not match active capacity {capacity}",
            record.applied_capacity_bytes.uint()
        )));
    }
    if record.remaining_bytes.uint() > capacity {
        return Err(budget_fatal(format!(
            "remaining budget {} exceeds capacity {capacity}",
            record.remaining_bytes.uint()
        )));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Per-transaction execution (the tx half of the section-6.3 order)
// ---------------------------------------------------------------------------

/// Diagnostic outcome of a successful transaction trial.
#[derive(Debug)]
pub struct TxOutcome {
    pub gas_used: i64,
    pub logs: Vec<base::tx_view::LogEntry>,
}

pub(crate) enum TxExecution {
    Applied {
        gas_used: i64,
        gas_charged: i64,
        events: Vec<base::receipt::Event>,
    },
    Rejected(Error),
}

/// Execute ONE transaction inside the driver's tx scope on `slot` (the
/// executing block overlay with the tx scope opened at `tx_token`).
/// Create the ledger and lazy VM slot,
/// then run the prelude via `TxExec` / standard txs via
/// `protocol::exec::execute_sealed_standard_with_rules`,
/// then commit or roll back the tx scope. A real tx failure rolls back that
/// scope and returns the error. The block caller then drops the overlay.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_tx_on_overlay<P>(
    slot: &mut Option<Box<dyn StateOverlay>>,
    tx_token: u64,
    tx_ref: &TxRefOf<P>,
    tx_index: usize,
    tx_rules: &dyn TxRules,
    env: Env,
    params: &ParamTable,
    vm_factory: &dyn VmFactory,
    fast: bool,
    receipt_features: u64,
) -> Ret<TxExecution>
where
    P: ProtocolTypes<Action: ActionExec, Prelude: TxExec>,
{
    let overlay = slot
        .take()
        .ok_or_else(|| errc(codes::INVALID_FORMAT, "block overlay slot is empty"))?;
    let mut ctx = EngineContext::<P>::new(
        env,
        params,
        overlay,
        GasMeter::unstarted(),
        tx_ref,
        VmSlot::lazy(vm_factory),
    );

    ctx.collect_receipts(receipt_features);

    // The execution session ends before the transaction commits or rolls back.
    let run = {
        let mut session = ctx.session();
        match tx_ref.transaction_view() {
            TransactionView::Prelude(t0) => {
                // §8.7: the prelude credits its reward to its address (the
                // leaf's TxExec body).
                t0.execute(&mut session)
            }
            TransactionView::Standard(tx) => {
                // Sibling-content adapter (contract 5): envfunc-style
                // actions read message/blob bytes through the session.
                let siblings = TxSiblings::new(tx.tx().actions());
                session.set_siblings(Some(&siblings as &dyn SiblingActions));
                if fast {
                    protocol::exec::execute_trusted_standard(
                        tx,
                        &mut session,
                    )
                } else {
                    execute_sealed_standard_with_rules(
                        tx,
                        &mut session,
                        tx_rules,
                        Some(tx_index),
                    )
                }
            }
        }
    };
    match run {
        Ok(()) => {
            ctx.commit_tx()?;
            let gas_used = ctx.gas_used();
            let gas_charged = ctx.gas_charged();
            let events = ctx.take_receipt_events();
            let overlay = ctx.release_tx_state()?;
            *slot = Some(overlay);
            // Close the tx scope: the tx's whole effect merges into the
            // block scope.
            slot.as_mut()
                .expect("overlay just returned")
                .commit_to(tx_token)?;
            Ok(TxExecution::Applied {
                gas_used,
                gas_charged,
                events,
            })
        }
        Err(e) => {
            if let Err(discard_err) = ctx.discard_tx() {
                return Err(discard_err);
            }
            let mut overlay = ctx.release_tx_state()?;
            // Discard the tx scope: none of the failed tx (budget usage
            // included) can persist into the block scope.
            overlay.rollback_to(tx_token)?;
            *slot = Some(overlay);
            if e.is_fatal() {
                Err(e)
            } else {
                Ok(TxExecution::Rejected(e))
            }
        }
    }
}

/// Open a tx scope on the executing block overlay (the driver calls this
/// right before building the per-tx context).
pub(crate) fn open_tx_scope(slot: &mut Option<Box<dyn StateOverlay>>) -> Ret<u64> {
    match slot.as_mut() {
        Some(o) => Ok(o.checkpoint()),
        None => Err(errc(codes::INVALID_FORMAT, "block overlay slot is empty")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_fee_section_preserves_missing_and_invalid_profiles() {
        let mut params = ParamTable::new();
        assert_eq!(storage_fee_config(&params).unwrap(), None);
        let disabled = ContractStorageFeeConfig::disabled();
        params.put(disabled.clone()).unwrap();
        assert_eq!(storage_fee_config(&params).unwrap(), Some(disabled));

        params.put_replace(ContractStorageFeeConfig {
            rule_version: 2,
            supplement_schedule: vec![(1000, 5)],
            ..ContractStorageFeeConfig::disabled()
        });
        assert_eq!(
            storage_fee_config(&params).unwrap_err().msg,
            "unsupported contract storage rule version 2"
        );
    }

    #[test]
    fn storage_fee_schedule_must_preserve_capacity() {
        let mut params = ParamTable::new();
        let mut config = ContractStorageFeeConfig {
            target_capacity_blocks: 1000,
            curve_steps: 1000,
            period_floor: 10,
            max_block_discount_bytes: 16384,
            ..ContractStorageFeeConfig::disabled()
        };
        for schedule in [
            vec![(0, 10), (2, 5)],
            vec![(0, 10), (0, 20)],
            vec![(2, 10), (1, 20)],
            vec![(0, 0)],
        ] {
            config.supplement_schedule = schedule;
            params.put_replace(config.clone());
            assert!(storage_fee_config(&params).is_err());
        }
        config.supplement_schedule = vec![(0, 10), (2, 20), (3, 20)];
        params.put_replace(config.clone());
        assert_eq!(storage_fee_config(&params).unwrap(), Some(config.clone()));
        assert_eq!(config.capacity_at(1).unwrap(), 10_000);
        assert_eq!(config.capacity_at(2).unwrap(), 20_000);
        config.target_capacity_blocks = 0;
        assert!(config.validate().is_err());

        config.target_capacity_blocks = u64::MAX;
        config.supplement_schedule = vec![(0, 1), (2, u64::MAX)];
        assert!(config.validate().unwrap_err().msg.contains("overflows Uint12"));

        let mut fixed = ContractStorageFeeConfig::disabled();
        assert_eq!(fixed.store_perm_periods_max, 10_000);
        assert!(fixed.validate().is_ok());
        fixed.store_perm_periods_max = 0;
        assert!(fixed.validate().is_err());
    }

    #[test]
    fn storage_fee_quote_keeps_unclassified_curve_faults() {
        let cfg = ContractStorageFeeConfig {
            curve_steps: 1000,
            period_floor: 10,
            ..ContractStorageFeeConfig::disabled()
        };
        let error = cfg.discount_periods(0, u128::MAX, 10_000).unwrap_err();
        assert!(error.is_fault());
        assert_eq!(error.class(), None);
        assert!(error.msg.contains("price curve overflow"));
    }

    #[test]
    fn budget_fault_keeps_both_classes() {
        let error = budget_fatal("broken");
        assert!(error.is(codes::STATE_DECODE_FAILED));
        assert!(error.is(crate::codes::BUDGET_INVARIANT));
        assert!(error.is_fatal());
        assert!(error.value.is_none());
    }
}
