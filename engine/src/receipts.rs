//! Non-consensus transaction and block receipts, plus execution products.
//!
//! A rejected transaction fails the block. Every receipt in an accepted
//! block describes a successful transaction.

pub(crate) const FORMAT_VERSION: u8 = 3;

pub use base::receipt::*;
use base::tx_view::ExecMode;
use field::Hash;
#[cfg(feature = "execute")]
pub use protocol::receipt::{
    EventData, TexValue, DEFAULT_FEATURES, FEE, FEE_CREDIT, FEE_PAID, GAS_FEE, GAS_FEE_KIND,
    REWARD, REWARD_KIND, TEX, TRANSFER,
};

use crate::state::{SnapshotId, StateSnapshot, VersionStep};
use std::sync::Arc;

/// A successful transaction's receipt, located by its position in the block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxReceipt {
    pub gas_used: i64,
    pub gas_charged: i64,
    pub events: Arc<[Event]>,
}

/// Pure product of `Engine::execute_block` (spec section 9.2). The step's
/// `child` id is recomputed and verified inside `execute_block`; hosts
/// submit `[step]` (or a range of steps from consecutive blocks) through
/// `Storage::commit_batch`.
pub struct ExecuteProduct {
    /// The child state version (immutable; safe to fork immediately).
    pub snapshot: Arc<dyn StateSnapshot>,
    /// The version-chain step linking parent -> child for this block.
    pub step: VersionStep,
    /// The block height (convenience copy of `block.header().height`).
    pub height: u64,
    /// The block hash (sealed-hasher identity).
    pub block_hash: Hash,
    /// Local version identity of the child (== `step.child()`).
    pub child_id: SnapshotId,
    /// Preparation mode that produced this product (diagnostics).
    pub mode: ExecMode,
}

/// Optional receipt collection and retention settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceiptConfig {
    pub open_height: u64,
    pub keep_blocks: u64,
    pub features: Features,
}

impl ReceiptConfig {
    pub fn active(&self, height: u64) -> bool {
        height >= self.open_height
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockReceipts {
    pub block_hash: Hash,
    pub features: Features,
    pub transactions: Vec<TxReceipt>,
    pub block_events: Vec<Event>,
}

impl BlockReceipts {
    /// Encoded size upper bound for queued fast replay batches.
    pub fn encoded_len_upper_bound(&self) -> usize {
        let mut len = 1usize + 32 + 10 + 10 + self.features.selectors().len() * 6;
        for tx in &self.transactions {
            if self.features.any(GAS) {
                len = len.saturating_add(21);
            }
            len = len.saturating_add(events_size(&tx.events));
        }
        len.saturating_add(events_size(&self.block_events))
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = vec![FORMAT_VERSION];
        bytes.extend_from_slice(self.block_hash.as_ref());
        self.features.encode(&mut bytes);
        put_var(&mut bytes, self.transactions.len() as u64);
        for tx in &self.transactions {
            if self.features.any(GAS) {
                let used = tx.gas_used as u64;
                let charged = tx.gas_charged as u64;
                if charged != 0 && charged != used {
                    put_var(&mut bytes, 1);
                    put_var(&mut bytes, used);
                    put_var(&mut bytes, charged);
                } else {
                    put_var(&mut bytes, (used << 1) | u64::from(charged != 0));
                }
            }
            encode_events(&mut bytes, &tx.events);
        }
        encode_events(&mut bytes, &self.block_events);
        bytes
    }

    /// Selection spans versions, including opaque producers.
    pub fn validate_selection(&self) -> sys::Rerr {
        let mut events = self
            .transactions
            .iter()
            .flat_map(|t| t.events.iter())
            .chain(&self.block_events);
        if events.any(|e| !self.features.contains(e.kind.selector())) {
            return Err(sys::errc(
                crate::codes::STORAGE_CORRUPT,
                "receipt event outside selection",
            ));
        }
        Ok(())
    }

    /// Never persist a record whose transaction metadata would be lost in V3.
    pub(crate) fn storage_bytes(&self) -> sys::Ret<Vec<u8>> {
        let gas = self.features.any(GAS);
        if self.transactions.iter().any(|tx| {
            tx.gas_charged < 0 || tx.gas_used < tx.gas_charged || (!gas && tx.gas_used != 0)
        }) {
            return Err(invalid_receipts());
        }
        self.validate_selection()?;
        Ok(self.encode())
    }

    pub fn decode(bytes: &[u8]) -> sys::Ret<Self> {
        let record = Self::decode_envelope(bytes)?;
        record.validate_selection()?;
        Ok(record)
    }

    // Startup may verify a legacy V3 anchor without publishing its events.
    // All normal reads and new writes still require a consistent selection.
    pub(crate) fn decode_envelope(mut bytes: &[u8]) -> sys::Ret<Self> {
        let (prefix, tail) = bytes.split_at_checked(33).ok_or_else(invalid_receipts)?;
        if prefix[0] != FORMAT_VERSION {
            return Err(sys::errc(
                crate::codes::STORAGE_CORRUPT,
                "unsupported block receipt format",
            ));
        }
        let block_hash = Hash::from(<[u8; 32]>::try_from(&prefix[1..]).unwrap());
        bytes = tail;
        let features = Features::decode(&mut bytes)?;
        let count = usize::try_from(get_var(&mut bytes)?).map_err(|_| invalid_receipts())?;
        let min_size = if features.any(GAS) { 2 } else { 1 };
        if count > bytes.len().saturating_sub(1) / min_size {
            return Err(invalid_receipts());
        }
        let mut transactions = Vec::with_capacity(count);
        for _ in 0..count {
            let (gas_used, gas_charged) = if features.any(GAS) {
                let code = get_var(&mut bytes)?;
                if code == 1 {
                    let used =
                        i64::try_from(get_var(&mut bytes)?).map_err(|_| invalid_receipts())?;
                    let charged =
                        i64::try_from(get_var(&mut bytes)?).map_err(|_| invalid_receipts())?;
                    if charged == 0 || charged >= used {
                        return Err(invalid_receipts());
                    }
                    (used, charged)
                } else {
                    let used = (code >> 1) as i64;
                    let charged = if code & 1 != 0 { used } else { 0 };
                    (used, charged)
                }
            } else {
                (0, 0)
            };
            transactions.push(TxReceipt {
                gas_used,
                gas_charged,
                events: decode_events(&mut bytes)?.into(),
            });
        }
        let block_events = decode_events(&mut bytes)?;
        if !bytes.is_empty() {
            return Err(invalid_receipts());
        }
        let record = Self {
            block_hash,
            features,
            transactions,
            block_events,
        };
        Ok(record)
    }
}

fn events_size(events: &[Event]) -> usize {
    events.iter().fold(10usize, |size, event| {
        size.saturating_add(event.encoded_len_upper_bound())
    })
}

fn invalid_receipts() -> sys::Error {
    sys::errc(crate::codes::STORAGE_CORRUPT, "invalid block receipts")
}
