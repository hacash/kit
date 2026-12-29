//! State-side receipt coverage and the independent receipt database codec.

use std::sync::Arc;

use field::Hash;
use sys::{errc, Rerr, Ret};

use super::{DBWrite, ReceiptStore, StateDB};
use crate::codes;
use crate::receipts::{BlockReceipts, Event, ReceiptConfig, Selector};
use crate::state::VersionStep;

const FORMAT: &[u8] = b"\0format";
const VERSION: &[u8] = &[crate::receipts::FORMAT_VERSION];
const PRUNED: &[u8] = b"\0pruned";
const ROW: u8 = 1;
const BOUNDS: &[u8] = b"\0bounds";
const DELETE_BATCH: usize = 4096;

fn corrupt(message: &str) -> sys::Error {
    errc(codes::STORAGE_CORRUPT, message)
}

fn row_key(height: u64) -> [u8; 9] {
    let mut key = [ROW; 9];
    key[1..].copy_from_slice(&height.to_be_bytes());
    key
}

/// Inclusive ranges of heights for which receipts were committed in state.
/// Gaps reflect collection being disabled or starting at a later height.
#[derive(Default)]
pub(super) struct Coverage(Vec<(u64, u64)>);

impl Coverage {
    pub(super) fn decode(raw: Option<Vec<u8>>) -> Ret<Self> {
        let Some(raw) = raw else {
            return Ok(Self::default());
        };
        if raw.len() % 16 != 0 {
            return Err(corrupt("malformed receipt coverage"));
        }
        let mut ranges = Vec::new();
        for pair in raw.chunks_exact(16) {
            let start = u64::from_be_bytes(pair[..8].try_into().unwrap());
            let end = u64::from_be_bytes(pair[8..].try_into().unwrap());
            if start == 0 || start > end || ranges.last().is_some_and(|&(_, last)| last >= start) {
                return Err(corrupt("invalid receipt coverage range"));
            }
            ranges.push((start, end));
        }
        Ok(Self(ranges))
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let mut raw = Vec::with_capacity(self.0.len() * 16);
        for (start, end) in &self.0 {
            raw.extend_from_slice(&start.to_be_bytes());
            raw.extend_from_slice(&end.to_be_bytes());
        }
        raw
    }

    pub(super) fn contains(&self, height: u64) -> bool {
        self.0
            .iter()
            .any(|&(start, end)| start <= height && height <= end)
    }

    pub(super) fn ranges(&self) -> &[(u64, u64)] {
        &self.0
    }

    pub(super) fn append(&mut self, height: u64) {
        if let Some((_, end)) = self.0.last_mut() {
            if end.checked_add(1) == Some(height) {
                *end = height;
                return;
            }
        }
        self.0.push((height, height));
    }
}

pub(crate) fn collect_receipts(
    config: Option<ReceiptConfig>,
    base: u64,
    steps: &[VersionStep],
) -> Ret<Vec<(u64, Arc<BlockReceipts>)>> {
    let mut receipts = Vec::new();
    for (index, step) in steps.iter().enumerate() {
        let height = base + index as u64 + 1;
        let expected = config.as_ref().filter(|config| config.active(height));
        match (expected, step.receipts()) {
            (Some(config), Some(record))
                if record.block_hash == step.block_hash() && record.features == config.features =>
            {
                receipts.push((height, record.clone()))
            }
            (None, None) => {}
            _ => {
                return Err(errc(
                    codes::COMMIT_FAILED,
                    "receipt collection does not match stable step",
                ));
            }
        }
    }
    Ok(receipts)
}

/// ReceiptStore using a dedicated, ordered key-value database.
pub struct KvReceiptStore {
    db: Box<dyn StateDB>,
}

impl KvReceiptStore {
    /// Never initialize, truncate, or prune a nonempty unversioned store.
    /// The format marker is outside the row range and survives full pruning.
    pub fn open(db: Box<dyn StateDB>) -> Ret<Self> {
        let snapshot = db.snapshot()?;
        match snapshot.get(FORMAT)? {
            Some(version) if version == VERSION => (),
            None if snapshot.get(BOUNDS)?.is_none() && snapshot.is_empty()? => {
                drop(snapshot);
                db.write_sync(&[DBWrite {
                    key: FORMAT,
                    value: Some(VERSION),
                }])?;
            }
            _ => return Err(corrupt("unsupported receipt database format")),
        }
        Ok(Self { db })
    }

    /// Verify a previously initialized store before publishing a staged rebuild.
    pub fn verify_format(db: &dyn StateDB) -> Rerr {
        if db.get(FORMAT)?.as_deref() != Some(VERSION) {
            return Err(corrupt("unsupported receipt database format"));
        }
        Ok(())
    }

    fn bounds(&self) -> Ret<Option<(u64, u64)>> {
        self.db
            .get(BOUNDS)?
            .map(|raw| {
                if raw.len() != 16 {
                    return Err(corrupt("malformed receipt bounds"));
                }
                let first = u64::from_be_bytes(raw[..8].try_into().unwrap());
                let last = u64::from_be_bytes(raw[8..].try_into().unwrap());
                if first > last || first == 0 {
                    return Err(corrupt("invalid receipt bounds"));
                }
                Ok((first, last))
            })
            .transpose()
    }

    fn delete_range(&self, first: u64, end: u64, marker_key: &[u8], marker: Option<&[u8]>) -> Rerr {
        let keys: Vec<_> = (first..=end).map(row_key).collect();
        let mut writes: Vec<_> = keys
            .iter()
            .map(|key| DBWrite { key, value: None })
            .collect();
        writes.push(DBWrite {
            key: marker_key,
            value: marker,
        });
        self.db.write_sync(&writes)
    }
}

impl ReceiptStore for KvReceiptStore {
    fn flush(&self) -> Rerr {
        self.db.flush()
    }

    fn write_receipts(&self, records: &[(u64, Arc<BlockReceipts>)]) -> Rerr {
        let floor = self.pruned_before()?;
        let rows: Vec<_> = records
            .iter()
            .filter(|(height, _)| *height >= floor)
            .map(|(height, receipt)| Ok((row_key(*height), receipt.storage_bytes()?)))
            .collect::<Ret<Vec<_>>>()?;
        let Some((first, _)) = rows.first() else {
            return Ok(());
        };
        let start = u64::from_be_bytes(first[1..].try_into().unwrap());
        let end = u64::from_be_bytes(rows.last().unwrap().0[1..].try_into().unwrap());
        let (old_start, old_end) = self.bounds()?.unwrap_or((start, end));
        let bounds = [
            old_start.min(start).to_be_bytes(),
            old_end.max(end).to_be_bytes(),
        ]
        .concat();
        let mut writes: Vec<_> = rows
            .iter()
            .map(|(key, value)| DBWrite {
                key,
                value: Some(value),
            })
            .collect();
        writes.push(DBWrite {
            key: BOUNDS,
            value: Some(&bounds),
        });
        self.db.write_sync(&writes)
    }

    fn load_receipt(&self, height: u64) -> Ret<Option<Arc<BlockReceipts>>> {
        self.db
            .get(&row_key(height))?
            .map(|raw| BlockReceipts::decode(&raw).map(Arc::new))
            .transpose()
    }

    fn pruned_before(&self) -> Ret<u64> {
        self.db
            .get(PRUNED)?
            .map(|raw| {
                raw.as_slice()
                    .try_into()
                    .map(u64::from_be_bytes)
                    .map_err(|_| corrupt("malformed receipt prune floor"))
            })
            .transpose()
            .map(|floor| floor.unwrap_or(0))
    }

    fn prune_before(&self, before: u64) -> Rerr {
        let current = self.pruned_before()?;
        if before <= current {
            return Ok(());
        }
        if let Some((first, last)) = self.bounds()? {
            let mut pos = current.max(first);
            let end = before.saturating_sub(1).min(last);
            while pos <= end {
                let batch_end = end.min(pos.saturating_add(DELETE_BATCH as u64 - 1));
                let next = batch_end.saturating_add(1);
                self.delete_range(pos, batch_end, PRUNED, Some(&next.to_be_bytes()))?;
                pos = next;
                if next == before {
                    return Ok(());
                }
                if batch_end == u64::MAX {
                    break;
                }
            }
        }
        self.db.write_sync(&[DBWrite {
            key: PRUNED,
            value: Some(&before.to_be_bytes()),
        }])
    }

    fn truncate_after(&self, height: u64) -> Rerr {
        let Some((first, mut last)) = self.bounds()? else {
            return Ok(());
        };
        while last > height {
            let next = last
                .saturating_sub(DELETE_BATCH as u64)
                .max(height)
                .max(first - 1);
            let marker = [first.to_be_bytes(), next.to_be_bytes()].concat();
            self.delete_range(
                next + 1,
                last,
                BOUNDS,
                (next >= first).then_some(marker.as_slice()),
            )?;
            if next < first {
                break;
            }
            last = next;
        }
        Ok(())
    }
}

pub(crate) fn validate_receipt(record: Arc<BlockReceipts>, hash: &Hash) -> Ret<Arc<BlockReceipts>> {
    if &record.block_hash != hash {
        return Err(corrupt("receipt block hash mismatch"));
    }
    Ok(record)
}

pub(crate) fn strip_events(
    mut record: Arc<BlockReceipts>,
    selector: Selector,
) -> Option<(Arc<BlockReceipts>, usize)> {
    // Gas is transaction metadata, never a producer event.
    if crate::receipts::GAS.contains(&selector) {
        return None;
    }
    let receipt = Arc::make_mut(&mut record);
    let keep = |event: &Event| event.kind.selector() != selector;
    let mut removed = 0;
    for tx in &mut receipt.transactions {
        if tx.events.iter().any(|event| !keep(event)) {
            let events: Vec<_> = tx
                .events
                .iter()
                .filter(|event| keep(event))
                .cloned()
                .collect();
            removed += tx.events.len() - events.len();
            tx.events = events.into();
        }
    }
    let before = receipt.block_events.len();
    receipt.block_events.retain(keep);
    removed += before - receipt.block_events.len();
    if removed == 0 && !receipt.features.contains(selector) {
        return None;
    }
    receipt.features = receipt.features.without(selector);
    Some((record, removed))
}
