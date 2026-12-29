//! Create the execution environment and drive transactions for both trials and blocks.

use super::Engine;
use crate::config::ExecutionConfig;
use crate::overlay;
use crate::overlay::{BlockOverlayWrite, TxExecution};
use crate::state::{ParentBind, StateOverlay, StateSnapshot};
use base::tx_view::{Env, ExecMode, TxEnv};
use base::types::TxProtocol;
use base::TxRefOf;
use field::{Address, Hash};
use protocol::exec::TxRules;
use sys::Ret;

impl<K: ExecutionConfig> Engine<K> {
    pub(super) fn block_env(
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
            address_policy: self.address_policy(),
            protocol_rules: self.config.protocol_rules_at(height),
            mint_params: self.mint_params,
            mode,
            block_hash,
            block_author,
            tx: TxEnv::new(self.address_policy()),
        }
    }

    pub(super) fn open_execution_overlay(
        &self,
        parent: &dyn StateSnapshot,
        child: Option<ParentBind>,
        height: u64,
    ) -> Ret<Box<dyn StateOverlay>> {
        let mut overlay = parent.fork();
        if let Some(bind) = child {
            overlay.stamp_producing_bind(bind);
        }
        K::begin_block(
            &self.shared,
            &mut BlockOverlayWrite::new(overlay.as_mut(), self.address_policy().context()),
            height,
        )?;
        Ok(overlay)
    }

    pub(super) fn execute_in_overlay(
        &self,
        slot: &mut Option<Box<dyn StateOverlay>>,
        tx_ref: &TxRefOf<K>,
        index: usize,
        env: &Env,
        tx_rules: &dyn TxRules,
        fast: bool,
        receipt_features: base::receipt::Features,
        logs: Option<&mut Vec<base::tx_view::LogEntry>>,
    ) -> Ret<TxExecution> {
        tx_ref.validate_for(self.address_policy().context())?;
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
            K::new_extension(&self.shared),
            fast,
            receipt_features,
            logs,
        )
    }
}
