//! Drive one transaction within a checkpoint and roll back rejected transactions.

use crate::ExecutionConfig;
use base::params::ParamTable;
use base::tx_view::{Env, GasMeter};
use base::types::{TransactionView, TxExec};
use base::TxRefOf;
use protocol::exec::{execute_sealed_standard_with_rules, TxRules};
use sys::{codes, errc, Error, Ret};

use crate::context::EngineContext;
use crate::state::StateOverlay;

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
/// Create the ledger and transaction extension,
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
    ext: P::TxExt,
    fast: bool,
    receipt_features: base::receipt::Features,
    simulation_logs: Option<&mut Vec<base::tx_view::LogEntry>>,
) -> Ret<TxExecution>
where
    P: ExecutionConfig,
{
    let overlay = slot
        .take()
        .ok_or_else(|| errc(codes::INVALID_FORMAT, "block overlay slot is empty"))?;
    let mut ctx = EngineContext::<P>::new(env, params, overlay, GasMeter::unstarted(), tx_ref, ext);

    ctx.collect_outputs(receipt_features, simulation_logs.is_some());

    // The execution session ends before the transaction commits or rolls back.
    let run = {
        let mut session = ctx.session();
        match tx_ref.transaction_view() {
            TransactionView::Prelude(t0) => {
                // §8.7: the prelude credits its reward to its address (the
                // leaf's TxExec body).
                t0.execute(session.ledger_mut()).map_err(Error::into_fault)
            }
            TransactionView::Standard(tx) => {
                if fast {
                    protocol::exec::execute_trusted_standard(tx, &mut session)
                } else {
                    execute_sealed_standard_with_rules(tx, &mut session, tx_rules, Some(tx_index))
                }
            }
        }
    };
    // Only detached execution requests the surviving logs. AST rollback has
    // already truncated them. A whole transaction rollback drops the ledger.
    if let Some(logs) = simulation_logs {
        *logs = ctx.take_logs();
    }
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
