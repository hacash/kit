//! A detached draft for admission checks and candidate packing.

use std::sync::Arc;

use base::tx_view::{Env, ExecMode, TxEnv};
use base::types::{Transaction, TxProtocol as _};
use base::TxRefOf;
use field::{Address, Hash};
use protocol::params::ProtocolParams;
use sys::{errc, Error, Rerr, Ret};

use super::Engine;
use crate::codes;
use crate::config::ExecutionConfig;
use crate::overlay::{self, TxExecution, TxOutcome};
use crate::state::{StateOverlay, StateSnapshot};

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
    pub fn with_draft<T>(
        mut self,
        tx: &TxRefOf<K>,
        gas_max: u8,
        credit: Option<field::Amount>,
        run: impl for<'a> FnOnce(&'a mut dyn base::Ledger, base::Gas<'a>, &'a mut K::TxExt) -> Ret<T>,
    ) -> Ret<T> {
        use base::tx_view::GasMeter;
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
            self.overlay
                .take()
                .ok_or_else(|| errc(codes::TRIAL_UNAVAILABLE, "draft unavailable"))?,
            GasMeter::new(budget),
            tx,
            K::new_extension(&self.engine.shared),
        );
        let mut session = ctx.session();
        let (ledger, gas, ext) = session.split();
        if let Some(amount) = credit {
            base::corestate::hac_add(ledger.layer(), &main, &amount)?;
        }
        run(ledger, gas, ext)
    }

    /// Execute one candidate in the next available transaction position.
    /// An engine failure invalidates the draft and is returned as `Err`.
    pub fn try_tx(&mut self, tx: &TxRefOf<K>) -> Ret<TrialOutcome> {
        let mut logs = Vec::new();
        Ok(
            match self.run_candidate(tx, Default::default(), Some(&mut logs))? {
                TxExecution::Applied { gas_used, .. } => {
                    TrialOutcome::Applied(TxOutcome { gas_used, logs })
                }
                TxExecution::Rejected(error) => TrialOutcome::Rejected(error),
            },
        )
    }

    /// Execute the complete signed transaction once and discard its draft.
    /// Diagnostic receipt collection is independent of on-disk retention.
    pub fn simulate_tx(
        mut self,
        tx: &TxRefOf<K>,
        features: base::receipt::Features,
    ) -> Ret<Result<crate::receipts::TxReceipt, Error>> {
        Ok(match self.run_candidate(tx, features, None)? {
            TxExecution::Applied {
                gas_used,
                gas_charged,
                events,
            } => Ok(crate::receipts::TxReceipt {
                gas_used,
                gas_charged,
                events: events.into(),
            }),
            TxExecution::Rejected(error) => Err(error),
        })
    }

    fn run_candidate(
        &mut self,
        tx: &TxRefOf<K>,
        features: base::receipt::Features,
        logs: Option<&mut Vec<base::tx_view::LogEntry>>,
    ) -> Ret<TxExecution> {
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
            logs,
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
        let overlay = self.open_execution_overlay(parent.as_ref(), None, height)?;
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
            Default::default(),
            None,
        )? {
            TxExecution::Applied { .. } => Ok(trial),
            TxExecution::Rejected(error) => Err(error),
        }
    }
}
