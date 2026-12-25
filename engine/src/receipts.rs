//! Non-consensus transaction and block receipts, plus execution products.
//!
//! A rejected transaction fails the block. Every receipt in an accepted
//! block describes a successful transaction.

pub use base::receipt::*;
use base::tx_view::{ExecMode, LogEntry};
use field::Hash;

use crate::state::{SnapshotId, StateSnapshot, VersionStep};
use std::sync::Arc;

/// A successful transaction's receipt, located by its position in the block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxReceipt {
    pub gas_used: i64,
    pub gas_charged: i64,
    pub events: Arc<[Event]>,
}

impl TxReceipt {
    pub fn logs(&self) -> impl DoubleEndedIterator<Item = &LogEntry> {
        self.events.iter().filter_map(|event| match &event.data {
            EventData::ContractLog(log) => Some(log),
            _ => None,
        })
    }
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReceiptConfig {
    pub open_height: u64,
    pub keep_blocks: u64,
    pub features: u64,
}

impl ReceiptConfig {
    pub fn active(&self, height: u64) -> bool {
        height >= self.open_height
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockReceipts {
    pub block_hash: Hash,
    pub features: u64,
    pub transactions: Vec<TxReceipt>,
    pub block_events: Vec<Event>,
}

impl BlockReceipts {
    /// Encoded size upper bound for queued fast replay batches.
    pub fn encoded_len_upper_bound(&self) -> usize {
        let mut len = 1usize + 32 + 10 + 10;
        for tx in &self.transactions {
            if self.features & GAS != 0 {
                len = len.saturating_add(21);
            }
            len = len.saturating_add(events_size(&tx.events));
        }
        len.saturating_add(events_size(&self.block_events))
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = vec![2];
        bytes.extend_from_slice(self.block_hash.as_ref());
        put_var(&mut bytes, self.features);
        put_var(&mut bytes, self.transactions.len() as u64);
        let mut encoder = EventEncoder::default();
        for tx in &self.transactions {
            if self.features & GAS != 0 {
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
            encoder.encode_events(&mut bytes, &tx.events);
        }
        encoder.encode_events(&mut bytes, &self.block_events);
        bytes
    }

    pub fn decode(mut bytes: &[u8]) -> sys::Ret<Self> {
        let (prefix, tail) = bytes.split_at_checked(33).ok_or_else(invalid_receipts)?;
        if prefix[0] != 2 {
            return Err(invalid_receipts());
        }
        let block_hash = Hash::from(<[u8; 32]>::try_from(&prefix[1..]).unwrap());
        bytes = tail;
        let features = get_var(&mut bytes)?;
        let count = usize::try_from(get_var(&mut bytes)?).map_err(|_| invalid_receipts())?;
        let min_size = if features & GAS != 0 { 2 } else { 1 };
        if count > bytes.len().saturating_sub(1) / min_size {
            return Err(invalid_receipts());
        }
        let mut decoder = EventDecoder::default();
        let mut transactions = Vec::with_capacity(count);
        for _ in 0..count {
            let (gas_used, gas_charged) = if features & GAS != 0 {
                let code = get_var(&mut bytes)?;
                if code == 1 {
                    let used = i64::try_from(get_var(&mut bytes)?)
                        .map_err(|_| invalid_receipts())?;
                    let charged = i64::try_from(get_var(&mut bytes)?)
                        .map_err(|_| invalid_receipts())?;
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
                events: decoder.decode_events(&mut bytes)?.into(),
            });
        }
        let block_events = decoder.decode_events(&mut bytes)?;
        if !bytes.is_empty() {
            return Err(invalid_receipts());
        }
        Ok(Self {
            block_hash,
            features,
            transactions,
            block_events,
        })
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
