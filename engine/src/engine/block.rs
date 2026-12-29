//! Check the parent and execution capability before opening an overlay.
//! Run the prelude and transactions in order, settle fees and freeze a child.
//! A rejection drops all writes accumulated for this block.

use std::sync::Arc;

use crate::receipts::{ActionPath, Event, EventData, GAS};
use base::tx_view::ExecMode;
use base::types::{Transaction, TxProtocol as _};
use base::BlockRefOf;
use sys::{errc, Ret};

use super::Engine;
use crate::cap::ExecCap;
use crate::codes;
use crate::config::{BlockHasher, ExecutionConfig};
use crate::overlay::{BlockOverlayWrite, TxExecution};
use crate::receipts::{BlockReceipts, ExecuteProduct, TxReceipt};
use crate::state::{ParentBind, StateSnapshot, VersionStep};

impl<K: ExecutionConfig> Engine<K> {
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
        for (idx, tx) in txs.iter().enumerate().skip(1) {
            if tx.tx().is_block_prelude() {
                return Err(sys::errf!(
                    "prelude transaction cannot appear at index {}",
                    idx
                ));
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

        // ----- the executing block overlay --------------------------------
        // The child snapshot's producing-block bind and its deterministic
        // version id derive from the stamp (`StateOverlay::stamp_producing_bind`
        // + the child-id formula); unstamped freezes would inherit the
        // parent bind and fail the next link check loudly.
        let child_bind = ParentBind { height, block_hash };
        let mut slot =
            Some(self.open_execution_overlay(parent.as_ref(), Some(child_bind), height)?);

        // ----- per-tx sub-transactions ------------------------------------
        let tx_rules = self.config.tx_rules();
        let mut total_fee = field::Amount::zero();
        let receipt_config = self
            .storage
            .receipt_config()
            .filter(|cfg| cfg.active(height));
        let features = receipt_config
            .as_ref()
            .map(|cfg| cfg.features.clone())
            .unwrap_or_default();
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
                features.clone(),
                None,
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
                    gas_used: if features.any(GAS) { gas_used } else { 0 },
                    gas_charged: if features.any(GAS) { gas_charged } else { 0 },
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
                let mut writer = BlockOverlayWrite::new(
                    slot.as_mut().expect("overlay present").as_mut(),
                    self.address_policy().context(),
                );
                base::corestate::hac_add(&mut writer, &receiver, &total_fee)?;
                if features.contains(protocol::receipt::FEE_CREDIT.selector()) {
                    block_events.push(Event::new(
                        ActionPath::default(),
                        EventData::FeeCredit {
                            receiver,
                            amount: total_fee.clone(),
                        },
                    ));
                }
                if features.any(crate::receipts::BURN)
                    && receiver == base::corestate::BLACKHOLE_ADDR
                {
                    block_events.push(Event::new(
                        ActionPath::default(),
                        EventData::Burn {
                            owner: receiver,
                            asset: base::action::TransferAsset::Hac(total_fee.clone()),
                            kind: crate::receipts::BURN_FEE_CREDIT_KIND,
                        },
                    ));
                }
            }
        }

        // Finalize the extension after fee credit, before the state is frozen.
        K::end_block(
            &self.shared,
            &mut BlockOverlayWrite::new(
                slot.as_mut().expect("overlay present").as_mut(),
                self.address_policy().context(),
            ),
            height,
            fast,
        )?;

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
