//! Deterministic key ordering and tombstones for writes, deletes and merges.

use std::collections::BTreeMap;

use sys::{errc, Ret};

use crate::codes;

/// A frozen (immutable, deterministic-order) state delta. The wire-stable
/// encoding (`delta_bytes`) feeds the child-id formula; the tombstone-aware
/// map feeds merges and snapshots.
#[derive(Clone, Debug, Default)]
pub struct FrozenDelta {
    changes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    delta_bytes: Vec<u8>,
}

impl FrozenDelta {
    /// Freeze a change map: encodes the deterministic `delta_bytes` form.
    ///
    /// Storage drivers, custom overlays and tests use the same encoding.
    /// Production deltas must come from successful block execution.
    pub fn from_changes(changes: BTreeMap<Vec<u8>, Option<Vec<u8>>>) -> Self {
        let delta_bytes = encode_delta_bytes(&changes);
        FrozenDelta {
            changes,
            delta_bytes,
        }
    }

    /// Tombstone-aware change map (key order = byte order).
    pub fn changes(&self) -> &BTreeMap<Vec<u8>, Option<Vec<u8>>> {
        &self.changes
    }

    /// Simulations normally own the last reference after releasing the draft.
    #[cfg(feature = "execute")]
    pub(crate) fn into_changes(self: std::sync::Arc<Self>) -> BTreeMap<Vec<u8>, Option<Vec<u8>>> {
        match std::sync::Arc::try_unwrap(self) {
            Ok(delta) => delta.changes,
            Err(shared) => shared.changes.clone(),
        }
    }

    /// Deterministic stable encoding of this delta (section 9.2: "encoded
    /// as `delta_bytes` in stable key order").
    pub fn delta_bytes(&self) -> &[u8] {
        &self.delta_bytes
    }

    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }
}

/// Deterministic delta encoding, frozen here for id-chain stability:
/// per entry (key order): `u32 BE key_len || key || flag || payload` where
/// flag 0 = put (`u32 BE val_len || val`), flag 1 = tombstone.
pub(crate) fn encode_delta_bytes(changes: &BTreeMap<Vec<u8>, Option<Vec<u8>>>) -> Vec<u8> {
    let mut out = Vec::new();
    for (key, val) in changes {
        out.extend_from_slice(&(key.len() as u32).to_be_bytes());
        out.extend_from_slice(key);
        match val {
            Some(v) => {
                out.push(0u8);
                out.extend_from_slice(&(v.len() as u32).to_be_bytes());
                out.extend_from_slice(v);
            }
            None => out.push(1u8),
        }
    }
    out
}

/// Ordered net change relative to a parent (spec section 1.3). Merge order
/// old -> new, the latter wins, tombstones are preserved.
#[derive(Clone, Debug, Default)]
pub struct StateDelta {
    changes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

impl StateDelta {
    pub fn new() -> Self {
        StateDelta {
            changes: BTreeMap::new(),
        }
    }

    /// Record a write (`Some(value)`).
    pub fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.changes.insert(key, Some(value));
    }

    /// Record a tombstone delete.
    pub fn del(&mut self, key: Vec<u8>) {
        self.changes.insert(key, None);
    }

    /// Merge `older` then `self` semantics: `self` entries override
    /// `older`'s; tombstones win over older puts (call order: the OLDER
    /// delta consumes the NEWER one).
    pub fn merge_older(&mut self, older: &StateDelta) {
        for (k, v) in &older.changes {
            self.changes.entry(k.clone()).or_insert_with(|| v.clone());
        }
    }

    pub fn changes(&self) -> &BTreeMap<Vec<u8>, Option<Vec<u8>>> {
        &self.changes
    }

    pub fn into_changes(self) -> BTreeMap<Vec<u8>, Option<Vec<u8>>> {
        self.changes
    }

    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }
}

pub(crate) fn decode_delta_bytes(mut data: &[u8]) -> Ret<BTreeMap<Vec<u8>, Option<Vec<u8>>>> {
    let mut changes = BTreeMap::new();
    while !data.is_empty() {
        if data.len() < 4 {
            return Err(errc(
                codes::COMMIT_STEP_MALFORMED,
                "delta key length truncated",
            ));
        }
        let klen = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
        data = &data[4..];
        if data.len() < klen + 1 {
            return Err(errc(codes::COMMIT_STEP_MALFORMED, "delta key truncated"));
        }
        let key = data[..klen].to_vec();
        data = &data[klen..];
        match data[0] {
            0 => {
                if data.len() < 5 {
                    return Err(errc(
                        codes::COMMIT_STEP_MALFORMED,
                        "delta value length truncated",
                    ));
                }
                let vlen = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
                data = &data[5..];
                if data.len() < vlen {
                    return Err(errc(codes::COMMIT_STEP_MALFORMED, "delta value truncated"));
                }
                changes.insert(key, Some(data[..vlen].to_vec()));
                data = &data[vlen..];
            }
            1 => {
                changes.insert(key, None);
                data = &data[1..];
            }
            other => {
                return Err(errc(
                    codes::COMMIT_STEP_MALFORMED,
                    format!("unknown delta entry flag {other}"),
                ))
            }
        }
    }
    Ok(changes)
}
