//! Expose the active ledger to actions, including logs and authorization checks.

use base::action::{ActionConf, AddrOrPtr, ExecFrom};
use base::ledger::{verify_standalone_sign, Ledger};
use base::params::ParamTable;
use base::receipt::{ActionPath, CoreEvent, Event, Features, Record, LOG};
use base::state::StateLayer;
use base::tex_ledger::TexLedger;
use base::tx_view::{Env, ExecMode, LogEntry, TxView};
use base::types::{verify_one_sign, TxProtocol};
use base::ProtocolTypes;
use field::Address;
use sys::{codes, errc, Rerr, Ret};

use super::EngineLedger;

impl<P: ProtocolTypes> TxView for EngineLedger<'_, P> {
    fn env(&self) -> &Env {
        &self.env
    }
    fn fee_purity_checked(&self) -> Ret<u64> {
        self.tx_ref
            .tx()
            .fee_purity_checked(&self.env().address_policy)
    }
    fn params(&self) -> &ParamTable {
        self.params
    }
    fn logs(&self) -> &[LogEntry] {
        &self.logs
    }
    fn resolve(&self, r: &AddrOrPtr) -> Ret<Address> {
        base::action::resolve_ptr(r, &self.env.tx.addrs)
    }
    fn exec_from(&self) -> ExecFrom {
        self.exec_from_state
    }
}

impl<P: ProtocolTypes> Ledger for EngineLedger<'_, P> {
    fn layer(&mut self) -> &mut dyn StateLayer {
        &mut self.state
    }
    fn begin_ast(&mut self) -> Rerr {
        self.state.push_scope();
        self.ast_log_marks
            .push((self.logs.len(), self.receipt_events.len()));
        Ok(())
    }
    fn end_ast(&mut self, commit: bool) -> Rerr {
        let (logs_len, events_len) = self
            .ast_log_marks
            .pop()
            .ok_or_else(|| errc(codes::INVALID_FORMAT, "no AST log mark to close"))?;
        if commit {
            self.state.commit_top_scope()
        } else {
            self.logs.truncate(logs_len);
            self.receipt_events.truncate(events_len);
            self.state
                .scopes
                .pop()
                .map(|_| ())
                .ok_or_else(|| errc(codes::INVALID_FORMAT, "no ast child to close"))
        }
    }
    fn emit_log(&mut self, topic: &str, data: &[u8]) {
        let entry = LogEntry {
            topic: topic.to_string(),
            data: data.to_vec(),
        };
        if self.receipt_features.any(LOG) {
            self.record_event(CoreEvent::Log(entry.clone()).into());
        }
        self.logs.push(entry);
    }
    fn wants_diagnostic_logs(&self) -> bool {
        self.diagnostic_logs
    }
    fn emit_diagnostic_log(&mut self, topic: &str, data: &[u8]) {
        self.logs.push(LogEntry {
            topic: topic.to_owned(),
            data: data.to_vec(),
        });
    }
    fn receipt_features(&self) -> Features {
        self.receipt_features.clone()
    }
    fn record_event(&mut self, data: Record) {
        if self.receipt_features.contains(data.kind.selector()) {
            self.receipt_events
                .push(Event::new(ActionPath::from_slice(&self.action_path), data));
        }
    }
    fn push_action_path(&mut self, index: u32) {
        if !self.receipt_features.is_empty() {
            self.action_path.push(index);
        }
    }
    fn pop_action_path(&mut self) {
        self.action_path.pop();
    }
    fn set_exec_from(&mut self, f: ExecFrom) {
        self.exec_from_state = f;
    }

    /// Admission gating check of the CURRENT tx against `adr` (spec §8.2
    /// check 4). Fast sync trusts the synced chain: the check is skipped.
    /// The early return stays before the cache so the mode-dependent `Ok`
    /// can never be observed by `check_sign_data` (old
    /// exec/context.rs check_sign).
    fn check_sign(&mut self, adr: &Address) -> Rerr {
        if self.env.mode == base::tx_view::ExecMode::Sync {
            return Ok(());
        }
        self.check_sign_cached(adr)
    }

    /// Consensus-visible signature query (result feeds state): REAL
    /// verification in every mode — a mode-dependent answer would write
    /// different state for one block under strict execution vs fast-sync
    /// replay (old exec/context.rs check_sign_data).
    fn check_sign_data(&mut self, adr: &Address) -> Rerr {
        self.check_sign_cached(adr)
    }

    /// Standalone bundle signature check with per-tx caching (old
    /// exec/context.rs check_bundle_sign): fast sync trusts the synced chain;
    /// strict mode caches verified `(msg, pubkey, signature)` keys so one
    /// bundle replayed N times runs one ECDSA verification.
    fn check_bundle_sign(&mut self, msg: &field::Hash, addr: &Address, sign: &field::Sign) -> Rerr {
        if self.env.mode == ExecMode::Sync {
            return Ok(());
        }
        let mut key_bytes = Vec::with_capacity(field::Hash::SIZE + 33 + 64);
        key_bytes.extend_from_slice(msg.as_ref());
        key_bytes.extend_from_slice(sign.publickey.as_ref());
        key_bytes.extend_from_slice(sign.signature.as_ref());
        let key = sys::calculate_hash(&key_bytes);
        if self.sign_cache.contains(&key) {
            return Ok(());
        }
        verify_standalone_sign(msg, addr, sign, &self.env().address_policy)?;
        self.sign_cache.push(key);
        Ok(())
    }

    /// TEX side table write entry (spec §8.1): Top-only, then the table.
    fn tex_ledger_mut_top(&mut self) -> Ret<&mut TexLedger> {
        if self.exec_from() != ExecFrom::Top {
            return Err(errc(
                codes::LEDGER_RULE,
                format!(
                    "tex ledger write only allowed in TOP context, got {}",
                    self.exec_from()
                ),
            ));
        }
        Ok(&mut self.tex)
    }

    fn sibling_messages(&self) -> Option<Vec<&[u8]>> {
        Some(
            self.tx_ref
                .tx()
                .actions()
                .iter()
                .filter_map(ActionConf::message_bytes)
                .collect(),
        )
    }

    fn sibling_blobs(&self) -> Option<Vec<&[u8]>> {
        Some(
            self.tx_ref
                .tx()
                .actions()
                .iter()
                .filter_map(ActionConf::blob_bytes)
                .collect(),
        )
    }
}

impl<P: ProtocolTypes> EngineLedger<'_, P> {
    /// Real signature verification with per-tx caching (old
    /// exec/context.rs check_sign_cached). Mode-independent by
    /// construction: both `check_sign` (non-sync) and `check_sign_data`
    /// resolve here, so admission gating and consensus-visible queries can
    /// never disagree in strict mode.
    fn check_sign_cached(&mut self, adr: &Address) -> Rerr {
        if let Some(cached) = self.check_sign_cache.get(adr) {
            return cached.clone();
        }
        let outcome: Rerr = (|| {
            if self.env().address_policy.is_unknown(&adr) {
                return Err(errc(
                    codes::LEDGER_RULE,
                    format!(
                        "address {} is a system address (value < u32::MAX) with unknown private key",
                        adr.to_readable()
                    ),
                ));
            }
            self.env().address_policy.must_signer(&adr)?;
            // Digest rule (spec §7.2): the main account in type 2/3 signs
            // hash(); every other signer signs id.
            let hx = self.tx_ref.sign_hash_for(adr);
            match verify_one_sign(
                &hx,
                adr,
                self.tx_ref.tx().signs(),
                &self.env().address_policy,
            ) {
                Ok(true) => Ok(()),
                Ok(false) => Err(errc(
                    codes::LEDGER_RULE,
                    format!(
                        "address {} signature verification failed",
                        adr.to_readable()
                    ),
                )),
                Err(e) => Err(e),
            }
        })();
        self.check_sign_cache.insert(*adr, outcome.clone());
        outcome
    }
}
