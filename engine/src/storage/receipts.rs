//! State-side receipt coverage and the independent receipt database codec.

use std::sync::{Arc, Mutex, MutexGuard};

use field::Hash;
use sys::{errc, Rerr, Ret};

use super::{DBWrite, ReceiptStore, StateDB};
use crate::codes;
use crate::receipts::{BlockReceipts, Event, ReceiptConfig, Selector};
use crate::state::VersionStep;

const FORMAT: &[u8] = b"\0format";
const VERSION: &[u8] = &[crate::receipts::FORMAT_VERSION];
const PRUNED: &[u8] = b"\0pruned";
const REVISION: &[u8] = b"\0revision";

// Opaque cache identity only. Two process-seeded, domain-separated labels
// avoid a time or path dependency when importing a database on another host.
pub(crate) fn new_revision() -> [u8; 16] {
    use std::hash::{BuildHasher, RandomState};
    let mut id = [0; 16];
    for (i, chunk) in id.chunks_exact_mut(8).enumerate() {
        chunk.copy_from_slice(&RandomState::new().hash_one(i).to_le_bytes());
    }
    id
}

const ROW: u8 = 1;
const BOUNDS: &[u8] = b"\0bounds";
// Older writers derived bounds from the first/last input rows. Check the
// physical keys once. This marker is separate from the V3 payload format.
const CHECKED: &[u8] = b"\0bounds.checked";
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
#[derive(Clone, Default)]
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
        // decode and append maintain non-overlapping ranges in height order.
        let i = self.0.partition_point(|&(_, end)| end < height);
        self.0.get(i).is_some_and(|&(start, _)| start <= height)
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
    // Older, unordered batches could leave rows below a committed prune floor.
    // The floor never moves backwards. Hide those remnants without deleting
    // historical bytes before the host has validated the state checkpoint.
    pruned_at_open: u64,
    writer: Mutex<()>,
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
        // Lazily upgrade already-versioned stores once, before exposing them.
        if db.get(REVISION)?.is_none() {
            db.write_sync(&[DBWrite {
                key: REVISION,
                value: Some(&new_revision()),
            }])?;
        }
        let store = Self {
            pruned_at_open: Self::read_floor(db.as_ref())?,
            db,
            writer: Mutex::new(()),
        };
        store.revision()?;
        store.upgrade_bounds()?;
        Ok(store)
    }

    /// Verify a previously initialized store before publishing a staged rebuild.
    pub fn verify_format(db: &dyn StateDB) -> Rerr {
        if db.get(FORMAT)?.as_deref() != Some(VERSION) {
            return Err(corrupt("unsupported receipt database format"));
        }
        Ok(())
    }

    fn writer(&self) -> Ret<MutexGuard<'_, ()>> {
        self.writer
            .lock()
            .map_err(|_| errc(codes::COMMIT_UNCERTAIN, "receipt writer interrupted"))
    }

    fn upgrade_bounds(&self) -> Rerr {
        let snapshot = self.db.snapshot()?;
        if snapshot.get(CHECKED)?.is_some() {
            return Ok(());
        }
        let actual = match snapshot.prefix_bounds(&[ROW])? {
            Some((first, last)) => {
                if first.len() != 9 || last.len() != 9 || first == row_key(0) || first > last {
                    return Err(corrupt("invalid receipt key range"));
                }
                Some([&first[1..], &last[1..]].concat())
            }
            None => None,
        };
        let old = snapshot.get(BOUNDS)?;
        drop(snapshot);
        let mut writes = vec![DBWrite {
            key: CHECKED,
            value: Some(&[1]),
        }];
        let revision;
        if old != actual {
            revision = new_revision();
            writes.push(DBWrite {
                key: BOUNDS,
                value: actual.as_deref(),
            });
            writes.push(DBWrite {
                key: REVISION,
                value: Some(&revision),
            });
        }
        self.db.write_sync(&writes)
    }

    fn read_floor(db: &dyn StateDB) -> Ret<u64> {
        db.get(PRUNED)?
            .map(|raw| {
                raw.as_slice()
                    .try_into()
                    .map(u64::from_be_bytes)
                    .map_err(|_| corrupt("malformed receipt prune floor"))
            })
            .transpose()
            .map(|floor| floor.unwrap_or(0))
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
        let revision;
        if marker_key == BOUNDS {
            revision = new_revision();
            writes.push(DBWrite {
                key: REVISION,
                value: Some(&revision),
            });
        }
        self.db.write_sync(&writes)
    }
}

impl ReceiptStore for KvReceiptStore {
    fn revision(&self) -> Ret<[u8; 16]> {
        self.db
            .get(REVISION)?
            .and_then(|v| v.try_into().ok())
            .ok_or_else(|| corrupt("invalid receipt revision"))
    }

    fn flush(&self) -> Rerr {
        self.db.flush()
    }

    fn write_receipts(&self, records: &[(u64, Arc<BlockReceipts>)]) -> Rerr {
        let _writer = self.writer()?;
        let floor = self.pruned_before()?;
        if records.iter().any(|(h, _)| *h == 0) {
            return Err(errc(codes::COMMIT_REJECTED, "invalid receipt height zero"));
        }
        let mut rows: Vec<_> = records
            .iter()
            .filter(|(height, _)| *height >= floor)
            .map(|(height, receipt)| Ok((row_key(*height), receipt.storage_bytes()?)))
            .collect::<Ret<Vec<_>>>()?;
        // Direct callers can submit sparse rows in any order. Big-endian keys
        // sort by height. Reject conflicting rows before modifying any metadata.
        rows.sort_unstable_by_key(|r| r.0);
        if rows.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(errc(codes::COMMIT_REJECTED, "duplicate receipt height"));
        }
        let Some((first, _)) = rows.first() else {
            return Ok(());
        };
        let start = u64::from_be_bytes(first[1..].try_into().unwrap());
        let end = u64::from_be_bytes(rows.last().unwrap().0[1..].try_into().unwrap());
        let previous = self.bounds()?;
        let (old_start, old_end) = previous.unwrap_or((start, end));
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
        // Publish event removals / overwrites and the new identity atomically.
        let revision;
        if previous.is_some() && records.iter().any(|(h, _)| *h >= floor && *h <= old_end) {
            revision = new_revision();
            writes.push(DBWrite {
                key: REVISION,
                value: Some(&revision),
            });
        }
        writes.push(DBWrite {
            key: BOUNDS,
            value: Some(&bounds),
        });
        self.db.write_sync(&writes)
    }

    fn load_receipt(&self, height: u64) -> Ret<Option<Arc<BlockReceipts>>> {
        if height < self.pruned_at_open {
            return Ok(None);
        }
        self.db
            .get(&row_key(height))?
            .map(|raw| BlockReceipts::decode(&raw).map(Arc::new))
            .transpose()
    }

    fn verify_anchor(&self, height: u64, hash: &Hash) -> Rerr {
        let raw = self
            .db
            .get(&row_key(height))?
            .ok_or_else(|| corrupt("missing committed receipt"))?;
        let record = BlockReceipts::decode_envelope(&raw)?;
        if &record.block_hash != hash {
            return Err(corrupt("receipt block hash mismatch"));
        }
        if let Err(error) = record.validate_selection() {
            // A legacy selector mismatch affects this projection only. Leave
            // the original bytes intact. Never serve this row as successful.
            sys::notice!(
                "Receipt at height {height} unavailable: {error}. Rebuild receipts offline."
            );
        }
        Ok(())
    }

    fn pruned_before(&self) -> Ret<u64> {
        Self::read_floor(self.db.as_ref())
    }

    fn prune_before(&self, before: u64) -> Rerr {
        let _writer = self.writer()?;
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
        let _writer = self.writer()?;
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
