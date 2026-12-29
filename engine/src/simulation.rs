//! Strict execution of one transaction on an isolated, caller-owned overlay.
//! There is no chain publication, receipt persistence or trusted execution path.
//! The caller owns block-level policy (rewards, fee credit and storage budget).

use crate::overlay::{execute_tx_on_overlay, open_tx_scope, TxExecution};
use crate::state::{Checkpoint, MemSnapshot, ParentBind, SnapshotId, StateOverlay, StateSnapshot};
use crate::ExecutionConfig;
use base::params::ParamTable;
use base::state::StateRead;
use base::tx_view::{Env, ExecMode, LogEntry, TxEnv};
use base::types::TxProtocol;
use base::TxRefOf;
use protocol::exec::TxRules;
use std::collections::BTreeMap;
use std::sync::Arc;
use sys::{Error, Ret};

/// A transaction rejection may still contain logs. Only a successful
/// transaction returns a writable overlay for the caller to settle or drop.
pub enum Attempt {
    Applied {
        state: Box<dyn StateOverlay>,
        logs: Vec<LogEntry>,
        gas_used: i64,
        gas_charged: i64,
    },
    Rejected {
        error: Error,
        logs: Vec<LogEntry>,
    },
}

/// Execute the same sealed transaction body as a block. Height, author and
/// chain rules come from the simulated environment. Transaction facts are
/// taken from the signed package. A fatal engine failure invalidates the draft.
pub fn execute_tx<P>(
    state: Box<dyn StateOverlay>,
    tx: &TxRefOf<P>,
    env: Env,
    params: &ParamTable,
    rules: &dyn TxRules,
    ext: P::TxExt,
) -> Ret<Attempt>
where
    P: ExecutionConfig,
{
    execute_tx_with_failure_logs::<P>(state, tx, env, params, rules, ext, &mut Vec::new())
}

/// As [execute_tx], additionally returning the surviving diagnostic logs on
/// a fatal transaction error. The error stays fatal and the draft is dropped.
/// On an ordinary rejection or success, the logs are part of [Attempt].
pub fn execute_tx_with_failure_logs<P>(
    state: Box<dyn StateOverlay>,
    tx: &TxRefOf<P>,
    mut env: Env,
    params: &ParamTable,
    rules: &dyn TxRules,
    ext: P::TxExt,
    failure_logs: &mut Vec<LogEntry>,
) -> Ret<Attempt>
where
    P: ExecutionConfig,
{
    failure_logs.clear();
    let body = tx.tx();
    field::Decode::validate(body, env.address_policy.context())?;
    env.mode = ExecMode::Pending;
    env.block_hash = field::Hash::default();
    env.tx = TxEnv {
        ty: body.ty(),
        main: body.main(),
        addrs: body.addrs(),
        fee: body.fee().clone(),
    };
    let mut slot = Some(state);
    let mark = open_tx_scope(&mut slot)?;
    let mut logs = Vec::new();
    let outcome = execute_tx_on_overlay::<P>(
        &mut slot,
        mark,
        tx,
        usize::from(!body.is_block_prelude()),
        rules,
        env,
        params,
        ext,
        false,
        Default::default(),
        Some(&mut logs),
    )
    .map_err(|error| {
        if error.is_fatal() {
            *failure_logs = std::mem::take(&mut logs);
        }
        error
    })?;
    Ok(match outcome {
        TxExecution::Applied {
            gas_used,
            gas_charged,
            ..
        } => Attempt::Applied {
            state: slot.ok_or_else(|| sys::err("missing simulation overlay"))?,
            logs,
            gas_used,
            gas_charged,
        },
        TxExecution::Rejected(error) => Attempt::Rejected { error, logs },
    })
}

/// One key touched by a committed draft. A missing final value is a deletion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Write {
    pub key: Vec<u8>,
    pub before: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

/// Detached in-memory state for long simulations. A fork or reader pins
/// the immutable row map. When a draft settles we drop its parent handle
/// before applying its delta, so an unshared map can be updated in place.
/// The read path has constant snapshot depth, independent of block count.
#[derive(Clone)]
pub struct Memory {
    policy: chain_policy::ChainPolicy,
    rows: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    id: SnapshotId,
}

impl Memory {
    pub fn new(ctx: chain_policy::DecodeContext) -> Self {
        Self {
            policy: ctx.address_policy.clone(),
            rows: Arc::default(),
            id: crate::state::empty_store_id(),
        }
    }
}

impl StateRead for Memory {
    fn decode_context(&self) -> chain_policy::DecodeContext<'_> {
        self.policy.context()
    }
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        Ok(self.rows.get(key).cloned())
    }
}

impl Memory {
    /// Open a standard engine overlay over this simulation's current head.
    pub fn fork(&self) -> Box<dyn StateOverlay> {
        let bind = ParentBind {
            height: 0,
            block_hash: field::Hash::default(),
        };
        MemSnapshot::new(
            None,
            None,
            Some(self.rows.clone()),
            bind,
            self.id,
            0,
            Checkpoint::new(0, self.id, 0, bind.block_hash),
        )
        .fork()
    }

    /// Install a fully settled draft. An outstanding reader keeps the old
    /// state unchanged. Return sorted changes, including tombstones.
    pub fn publish(&mut self, draft: Box<dyn StateOverlay>) -> Ret<Vec<Write>> {
        let (next, delta) = draft.freeze()?;
        if next.parent().as_ref().map(|p| p.id()) != Some(self.id) {
            return Err(sys::err("simulation draft does not extend current state"));
        }
        self.id = next.id();
        drop(next);
        if delta.is_empty() {
            return Ok(Vec::new());
        }

        // Move the settled changes into the report. Each update also yields
        // its old value, avoiding a second tree lookup and a copy of that value.
        let rows = Arc::make_mut(&mut self.rows);
        let writes = delta
            .into_changes()
            .into_iter()
            .map(|(key, value)| {
                let before = match &value {
                    Some(v) => rows.insert(key.clone(), v.clone()),
                    None => rows.remove(&key),
                };
                Write { key, before, value }
            })
            .collect();
        Ok(writes)
    }

    pub fn entries(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.rows
            .iter()
            .map(|(key, value)| (key.as_slice(), value.as_slice()))
    }
}
