//! Own one ledger, one transaction meter and one chain-selected extension.

use std::collections::BTreeMap;

use crate::ExecutionConfig;
use base::action::ExecFrom;
use base::params::ParamTable;
use base::receipt::Event;
use base::tex_ledger::TexLedger;
use base::tx_view::{Env, GasMeter, LogEntry};
use base::{ProtocolTypes, TxRefOf};
use field::Address;
use sys::{codes, errc, Rerr, Ret};

use crate::state::StateOverlay;

mod layers;
mod ledger;

use layers::TxLayers;

/// The ledger retains transaction-local scratch data and signature caches.
struct EngineLedger<'tx, P: ProtocolTypes> {
    env: Env,
    params: &'tx ParamTable,
    state: TxLayers,
    logs: Vec<LogEntry>,
    diagnostic_logs: bool,
    ast_log_marks: Vec<(usize, usize)>,
    receipt_features: base::receipt::Features,
    receipt_events: Vec<Event>,
    action_path: Vec<u32>,
    exec_from_state: ExecFrom,
    /// The sealed transaction under execution, including its cached digests.
    tx_ref: &'tx TxRefOf<P>,
    /// Per-address signature-verification cache (old check_sign_cache):
    /// one ECDSA verification per address per transaction.
    check_sign_cache: BTreeMap<Address, Rerr>,
    /// TEX side table (Top-only scratch; see
    /// [`base::ledger::Ledger::tex_ledger_mut_top`]).
    tex: TexLedger,
    /// Per-transaction bundle signature cache: verified `(msg, pubkey,
    /// signature)` keys so a bundle repeated N times verifies once.
    sign_cache: Vec<[u8; sys::HASH_SIZE]>,
}

/// Owned execution context. Only a short session borrow reaches dispatch.
pub struct EngineContext<'tx, P: ExecutionConfig> {
    ledger: EngineLedger<'tx, P>,
    meter: GasMeter,
    ext: P::TxExt,
}

impl<'tx, P: ExecutionConfig> EngineContext<'tx, P> {
    /// New context for one transaction (engine crate-internal): the block
    /// driver supplies the env (consensus + tx + block facts), the spec
    /// parameter table, the executing block overlay
    /// with the tx scope already open, the meter and the sealed transaction.
    /// Only standalone simulations supply an already running meter.
    pub(crate) fn new(
        env: Env,
        params: &'tx ParamTable,
        overlay: Box<dyn StateOverlay>,
        gas: GasMeter,
        tx_ref: &'tx TxRefOf<P>,
        ext: P::TxExt,
    ) -> Self {
        EngineContext {
            ledger: EngineLedger {
                state: TxLayers::new(overlay, env.address_policy.context()),
                env,
                params,
                logs: Vec::new(),
                diagnostic_logs: true,
                ast_log_marks: Vec::new(),
                receipt_features: Default::default(),
                receipt_events: Vec::new(),
                action_path: Vec::new(),
                exec_from_state: ExecFrom::Top,
                tx_ref,
                check_sign_cache: BTreeMap::new(),
                tex: TexLedger::default(),
                sign_cache: Vec::new(),
            },
            meter: gas,
            ext,
        }
    }

    pub(crate) fn session(&mut self) -> base::ExecSession<'_, P::TxExt> {
        base::ExecSession::new(&mut self.ledger, &mut self.meter, &mut self.ext)
    }

    /// Commit the whole tx: collapse every remaining AST scope into the
    /// overlay (flushing the outermost into the overlay's open tx scope) so
    /// the tx's whole effect sits inside the driver's tx scope. The driver
    /// then closes the scope with `commit_to(tx_token)`.
    pub(crate) fn commit_tx(&mut self) -> Rerr {
        self.ledger.state.commit_scopes_to(0)
    }

    /// Discard the whole tx (whole-tx rollback): drop AST scopes top-down.
    /// Nothing of the failed tx can persist: the tx writes sat in scopes
    /// above the overlay (or inside the overlay's open tx scope, which the
    /// DRIVER rolls back right after).
    pub(crate) fn discard_tx(&mut self) -> Rerr {
        self.ledger.state.discard_scopes_to(0)
    }

    /// Take the executing overlay back (driver resumes ownership to commit
    /// / roll back the tx scope and run the next transaction). Every scope
    /// this context opened must already be closed (commit_tx / discard_tx).
    pub(crate) fn release_tx_state(&mut self) -> Ret<Box<dyn StateOverlay>> {
        self.ledger
            .state
            .overlay
            .take()
            .ok_or_else(|| errc(codes::INVALID_FORMAT, "tx state already released"))
    }

    /// Gas used so far (the driver reports it in the receipt).
    pub(crate) fn gas_used(&self) -> i64 {
        self.meter.used()
    }

    pub(crate) fn gas_charged(&self) -> i64 {
        if self.meter.settled() {
            self.meter.used_net()
        } else {
            0
        }
    }

    pub(crate) fn collect_outputs(
        &mut self,
        features: base::receipt::Features,
        diagnostic_logs: bool,
    ) {
        self.ledger.receipt_features = features;
        self.ledger.diagnostic_logs = diagnostic_logs;
    }

    /// A detached simulation reads the ledger after AST scopes have settled.
    pub(crate) fn take_logs(&mut self) -> Vec<LogEntry> {
        std::mem::take(&mut self.ledger.logs)
    }

    pub(crate) fn take_receipt_events(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.ledger.receipt_events)
    }
}
