use std::collections::BTreeMap;
use std::ops::{Deref, DerefMut};

use base::action::{ActionConf, AddrOrPtr, ExecFrom};
use base::port::{P2shUnlock,VmSlot};
use base::ledger::{verify_standalone_sign, Ledger, SignCache, TexTable};
use base::params::ParamTable;
use base::receipt::{ActionPath, Event, EventData, CONTRACT_LOG};
use base::state::{MemDB as _, MemKV, StateLayer, StateRead};
use base::tx_view::{Env, ExecMode, GasMeter, LogEntry, TxView};
use base::types::{verify_one_sign, TxProtocol};
use base::{ProtocolTypes, TxOf, TxRefOf};
use field::Address;
use sys::{codes, errc, Rerr, Ret};

use crate::state::StateOverlay;

/// Each AST scope buffers writes above the transaction's block overlay.
pub struct TxLayers {
    overlay: Option<Box<dyn StateOverlay>>,
    /// Open AST sub-scopes above the overlay. Empty at the tx top level.
    scopes: Vec<MemKV>,
}

impl TxLayers {
    /// New per-tx state owning `overlay` (with the driver's tx scope
    /// already open on it). The overlay comes back out via
    /// [`Self::release`].
    pub(crate) fn new(overlay: Box<dyn StateOverlay>) -> Self {
        TxLayers {
            overlay: Some(overlay),
            scopes: Vec::new(),
        }
    }

    /// Push an AST sub-scope; returns the depth token (the number of scopes
    /// below it — a stale token is
    /// an error on commit/rollback).
    fn push_scope(&mut self) -> u64 {
        let token = self.scopes.len() as u64;
        self.scopes.push(MemKV::new());
        token
    }

    /// Merge scopes down to `token` (parent depth count): each merge flushes
    /// the top scope into its parent scope, or into the overlay when it is
    /// the outermost scope. Stale tokens (above the current stack) error.
    fn commit_scopes_to(&mut self, token: u64) -> Rerr {
        if token as usize > self.scopes.len() {
            return Err(errc(
                codes::INVALID_FORMAT,
                format!(
                    "overlay token {token} is above the current depth {}",
                    self.scopes.len()
                ),
            ));
        }
        while self.scopes.len() as u64 > token {
            self.commit_top_scope()?;
        }
        Ok(())
    }

    /// Discard scopes down to `token`. Stale tokens error.
    fn discard_scopes_to(&mut self, token: u64) -> Rerr {
        if token as usize > self.scopes.len() {
            return Err(errc(
                codes::INVALID_FORMAT,
                format!(
                    "overlay token {token} is above the current depth {}",
                    self.scopes.len()
                ),
            ));
        }
        while self.scopes.len() as u64 > token {
            self.scopes.pop();
        }
        Ok(())
    }

    /// Merge the top scope into its parent scope, or flush it into the
    /// overlay when it is the outermost scope.
    fn commit_top_scope(&mut self) -> Rerr {
        let top = self.scopes.pop().ok_or_else(|| {
            errc(
                codes::INVALID_FORMAT,
                "no overlay above the open scope to commit",
            )
        })?;
        match self.scopes.last_mut() {
            Some(parent) => {
                absorb_kv(parent, &top);
                Ok(())
            }
            None => {
                let overlay = self.overlay.as_mut().ok_or_else(|| {
                    errc(codes::INVALID_FORMAT, "tx state has no executing overlay")
                })?;
                flush_kv(overlay.as_mut(), &top);
                Ok(())
            }
        }
    }
}

impl StateRead for TxLayers {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        for scope in self.scopes.iter().rev() {
            match scope.get(key) {
                Some(Some(v)) => return Ok(Some(v.clone())),
                // Tombstone: the delete shadows every older layer including
                // the overlay (base MemKV discipline).
                Some(None) => return Ok(None),
                None => continue,
            }
        }
        self.overlay
            .as_ref()
            .ok_or_else(|| errc(codes::INVALID_FORMAT, "tx state has no executing overlay"))?
            .get(key)
    }
}

impl StateLayer for TxLayers {
    fn set(&mut self, key: &[u8], val: Vec<u8>) {
        match self.scopes.last_mut() {
            Some(top) => top.put(key.to_vec(), val),
            None => {
                if let Some(overlay) = self.overlay.as_mut() {
                    overlay.set(key, val);
                }
            }
        }
    }

    fn del(&mut self, key: &[u8]) {
        match self.scopes.last_mut() {
            Some(top) => top.del(key.to_vec()),
            None => {
                if let Some(overlay) = self.overlay.as_mut() {
                    overlay.del(key);
                }
            }
        }
    }
}

/// Merge `top` into `parent` (newer entries win, tombstones carry).
fn absorb_kv(parent: &mut MemKV, top: &MemKV) {
    top.for_each(&mut |k, v| match v {
        Some(val) => parent.put(k.to_vec(), val.to_vec()),
        None => parent.del(k.to_vec()),
    });
}

/// Flush a scope into the overlay (set/del per entry; tombstones delete).
fn flush_kv(overlay: &mut dyn StateOverlay, kv: &MemKV) {
    kv.for_each(&mut |k, v| match v {
        Some(val) => overlay.set(k, val.to_vec()),
        None => overlay.del(k),
    });
}

/// Ledger fields of [`EngineContext`], split from the port slot so
/// [`EngineContext::session`] can borrow both. TEX scratch, the signature
/// caches live on the ledger — they are execution
/// state, not [`Ledger`] methods.
pub struct EngineLedger<'tx, P: ProtocolTypes> {
    env: Env,
    params: &'tx ParamTable,
    state: TxLayers,
    gas: GasMeter,
    logs: Vec<LogEntry>,
    ast_log_marks: Vec<(usize, usize)>,
    receipt_features: u64,
    receipt_events: Vec<Event>,
    action_path: Vec<u32>,
    exec_from_state: ExecFrom,
    /// The sealed transaction under execution, including its cached digests.
    tx_ref: &'tx TxRefOf<P>,
    /// Per-address signature-verification cache (old check_sign_cache):
    /// one ECDSA verification per address per transaction.
    check_sign_cache: BTreeMap<Address, Rerr>,
    /// Transaction-scoped P2SH witness table (D25). Never written to the
    /// state layer. Dropped with this per-tx context.
    p2sh_unlocks: BTreeMap<Address, P2shUnlock>,
    /// TEX side table (Top-only scratch; see
    /// [`Ledger::tex_ledger_mut_top`]).
    tex: TexTable,
    /// Per-transaction bundle signature cache: verified `(msg, pubkey,
    /// signature)` keys so a bundle repeated N times verifies once.
    sign_cache: SignCache,
}

/// The engine-built per-transaction context (ENGINE-ARCH section 6.2).
/// Public construction is engine-only (`pub(crate)`); VM entry goes through
/// [`EngineContext::session`].
///
/// [`TexTable`] is Top-only scratch (reached through
/// [`Ledger::tex_ledger_mut_top`]). [`SignCache`] stays the flesh home for
/// bundle-verification caching; `check_sign`'s per-address cache is the
/// private map on [`EngineLedger`].
pub struct EngineContext<'a, 'tx, P: ProtocolTypes> {
    ledger: EngineLedger<'tx, P>,
    vm: VmSlot<'a>,
}

impl<'tx, P: ProtocolTypes> Deref for EngineContext<'_, 'tx, P> {
    type Target = EngineLedger<'tx, P>;
    fn deref(&self) -> &Self::Target {
        &self.ledger
    }
}

impl<P: ProtocolTypes> DerefMut for EngineContext<'_, '_, P> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.ledger
    }
}

impl<'a, 'tx, P: ProtocolTypes> EngineContext<'a, 'tx, P> {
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
        vm: VmSlot<'a>,
    ) -> Self {
        EngineContext {
            ledger: EngineLedger {
                env,
                params,
                state: TxLayers::new(overlay),
                gas,
                logs: Vec::new(),
                ast_log_marks: Vec::new(),
                receipt_features: 0,
                receipt_events: Vec::new(),
                action_path: Vec::new(),
                exec_from_state: ExecFrom::Top,
                tx_ref,
                check_sign_cache: BTreeMap::new(),
                p2sh_unlocks: BTreeMap::new(),
                tex: TexTable::default(),
                sign_cache: SignCache::default(),
            },
            vm,
        }
    }

    /// Split the owned ledger and VM for the transaction execution phase.
    pub(crate) fn session(&mut self) -> base::exec_session::ExecSession<'_, 'a> {
        base::exec_session::ExecSession::new(&mut self.ledger, &mut self.vm)
    }

    /// TEX side table (Top-only). Not a [`Ledger`] method read path; the
    /// ledger's `tex_ledger_mut_top` guards the write.
    #[allow(dead_code)]
    pub fn tex_table(&mut self) -> &mut TexTable {
        &mut self.ledger.tex
    }

    /// Bundle signature cache (verified bundle keys for this tx).
    #[allow(dead_code)]
    pub fn sign_cache(&mut self) -> &mut SignCache {
        &mut self.ledger.sign_cache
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
        self.ledger.gas.used()
    }

    pub(crate) fn gas_charged(&self) -> i64 {
        if self.ledger.gas.settled() {
            self.ledger.gas.used_net()
        } else {
            0
        }
    }

    pub(crate) fn collect_receipts(&mut self, features: u64) {
        self.ledger.receipt_features = features;
    }

    pub(crate) fn take_receipt_events(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.ledger.receipt_events)
    }

    /// The typed transaction under execution.
    pub fn transaction(&self) -> &TxOf<P> {
        self.ledger.tx_ref.tx()
    }

    /// The tx layers (test observability: budget usage rollback probes).
    #[allow(dead_code)]
    pub(crate) fn tx_layers(&mut self) -> &mut TxLayers {
        &mut self.ledger.state
    }
}

impl<P: ProtocolTypes> TxView for EngineLedger<'_, P> {
    fn env(&self) -> &Env {
        &self.env
    }
    fn fee_purity_checked(&self) -> Ret<u64> {
        self.tx_ref.tx().fee_purity_checked()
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
    fn p2sh_unlock(&self, addr: &Address) -> Ret<Option<P2shUnlock>> {
        Ok(self.p2sh_unlocks.get(addr).cloned())
    }
    fn p2sh_count(&self) -> usize {
        self.p2sh_unlocks.len()
    }
}

impl<P: ProtocolTypes> Ledger for EngineLedger<'_, P> {
    fn layer(&mut self) -> &mut dyn StateLayer {
        &mut self.state
    }
    fn checkpoint(&mut self) -> u64 {
        self.state.push_scope()
    }
    fn commit_to(&mut self, cp: u64) -> Rerr {
        self.state.commit_scopes_to(cp)
    }
    fn rollback_to(&mut self, cp: u64) -> Rerr {
        self.state.discard_scopes_to(cp)
    }
    fn begin_ast(&mut self) -> Rerr {
        self.state.push_scope();
        self.ast_log_marks.push((self.logs.len(), self.receipt_events.len()));
        Ok(())
    }
    fn end_ast(&mut self, commit: bool) -> Rerr {
        let (logs_len, events_len) = self.ast_log_marks.pop().ok_or_else(|| {
            errc(codes::INVALID_FORMAT, "no AST log mark to close")
        })?;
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
    fn gas(&mut self) -> &mut GasMeter {
        &mut self.gas
    }
    fn emit_log(&mut self, topic: &str, data: &[u8]) {
        let entry = LogEntry {
            topic: topic.to_string(),
            data: data.to_vec(),
        };
        if self.receipt_features & CONTRACT_LOG != 0 {
            self.record_event(EventData::ContractLog(entry.clone()));
        }
        self.logs.push(entry);
    }
    fn receipt_features(&self) -> u64 {
        self.receipt_features
    }
    fn record_event(&mut self, data: EventData) {
        if self.receipt_features != 0 {
            self.receipt_events.push(Event {
                path: ActionPath::from_slice(&self.action_path),
                data,
            });
        }
    }
    fn push_action_path(&mut self, index: u32) {
        if self.receipt_features != 0 {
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
        if self
            .sign_cache
            .blobs
            .iter()
            .any(|stored| stored.as_slice() == key.as_slice())
        {
            return Ok(());
        }
        verify_standalone_sign(msg, addr, sign)?;
        self.sign_cache.blobs.push(key.to_vec());
        Ok(())
    }

    /// TEX side table write entry (spec §8.1): Top-only, then the table.
    fn tex_ledger_mut_top(&mut self) -> Ret<&mut TexTable> {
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

    fn set_p2sh_unlock(&mut self, addr: Address, unlock: P2shUnlock) -> Rerr {
        if self.p2sh_unlocks.contains_key(&addr) {
            return Err(errc(
                codes::ALREADY_REGISTERED,
                format!("p2sh unlock already registered for {}", addr.to_readable()),
            ));
        }
        self.p2sh_unlocks.insert(addr, unlock);
        Ok(())
    }

    fn sibling_messages(&self) -> Option<Vec<Vec<u8>>> {
        Some(
            self.tx_ref.tx()
                .actions()
                .iter()
                .filter_map(|a| a.message_bytes().map(|b| b.to_vec()))
                .collect(),
        )
    }

    fn sibling_blobs(&self) -> Option<Vec<Vec<u8>>> {
        Some(
            self.tx_ref.tx()
                .actions()
                .iter()
                .filter_map(|a| a.blob_bytes().map(|b| b.to_vec()))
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
            if adr.is_privkey_unknown() {
                return Err(errc(
                    codes::LEDGER_RULE,
                    format!(
                        "address {} is a system address (value < u32::MAX) with unknown private key",
                        adr.to_readable()
                    ),
                ));
            }
            adr.must_privkey()?;
            // Digest rule (spec §7.2): the main account in type 2/3 signs
            // hash_with_fee; every other signer signs hash.
            let hx = self.tx_ref.sign_hash_for(adr);
            match verify_one_sign(&hx, adr, self.tx_ref.tx().signs()) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use base::types::TxBuilder;
    use field::Amount;
    use protocol::{DefaultPreludeTx, PreludeNoAction};

    use crate::memstore::MemStorage;

    struct WitnessTypes;

    impl ProtocolTypes for WitnessTypes {
        type Action = PreludeNoAction;
        type Prelude = DefaultPreludeTx;
    }

    #[test]
    fn p2sh_witness_count_is_transaction_scoped() {
        let params = ParamTable::new();
        let mut overlay = MemStorage::new().durable_snapshot().fork();
        let mut address_bytes = [0; Address::SIZE];
        address_bytes[0] = Address::VERSION_SCRIPTMH;
        let first_address = Address::from(address_bytes);
        let unlock = P2shUnlock {
            codeconf: 0, stuff: vec![],
            witness: Vec::new(),
        };

        // Reuse the block overlay after both a commit and a rollback.
        for (index, commit) in [true, false, true].into_iter().enumerate() {
            let tx: TxRefOf<WitnessTypes> = TxBuilder::standard_by(
                base::types::TX_TYPE_3,
                Address::default(),
                Amount::mei(1),
                index as u64,
            )
            .unwrap()
            .finalize();
            let token = overlay.checkpoint();
            let mut ctx = EngineContext::<WitnessTypes>::new(
                Env::default(),
                &params,
                overlay,
                GasMeter::unstarted(),
                &tx,
                VmSlot::empty(),
            );
            assert_eq!(ctx.session().ledger().p2sh_count(), 0);
            assert!(ctx.p2sh_unlock(&first_address).unwrap().is_none());

            for index in 0..128u8 {
                address_bytes[1] = index;
                ctx.set_p2sh_unlock(Address::from(address_bytes), unlock.clone())
                    .unwrap();
            }
            let duplicate = ctx
                .set_p2sh_unlock(first_address, unlock.clone())
                .unwrap_err();
            assert!(duplicate.is(codes::ALREADY_REGISTERED));
            assert_eq!(ctx.session().ledger().p2sh_count(), 128);

            if commit {
                ctx.commit_tx().unwrap();
                overlay = ctx.release_tx_state().unwrap();
                overlay.commit_to(token).unwrap();
            } else {
                ctx.discard_tx().unwrap();
                overlay = ctx.release_tx_state().unwrap();
                overlay.rollback_to(token).unwrap();
            }
        }
    }
}
