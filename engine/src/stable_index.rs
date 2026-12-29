use field::Hash;
use sys::{errc, Ret};

use crate::state::StateSnapshot;
use crate::storage::Storage;

const STABLE_HEIGHT: &[u8] = b"_engine.stable_height.v1.";

/// Read the canonical hash at a stable height in a captured generation.
/// Available to hosts that only mount persistent chain history for reading.
pub fn stable_hash_at(
    storage: &dyn Storage,
    snapshot: &dyn StateSnapshot,
    genesis_hash: Hash,
    height: u64,
) -> Ret<Option<Hash>> {
    if height == 0 {
        return Ok(Some(genesis_hash));
    }
    let checkpoint = snapshot.checkpoint_record();
    if height > checkpoint.height() {
        return Ok(None);
    }
    if let Some(hash) = storage.canonical_hash(height)? {
        return Ok(Some(hash));
    }
    if storage.canonical_tip()?.is_some() {
        return Err(errc(
            crate::codes::STORAGE_CORRUPT,
            "missing canonical stable block index",
        ));
    }
    if let Some(raw) = storage.read_meta_at(snapshot, &height_key(height))? {
        return decode_hash(&raw).map(Some);
    }
    Ok((height == checkpoint.height()).then(|| checkpoint.hash()))
}

pub(crate) fn height_key(height: u64) -> Vec<u8> {
    let mut key = STABLE_HEIGHT.to_vec();
    key.extend_from_slice(&height.to_be_bytes());
    key
}

pub(crate) fn key_height(key: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(
        key.strip_prefix(STABLE_HEIGHT)?.try_into().ok()?,
    ))
}

pub(crate) fn decode_hash(bytes: &[u8]) -> Ret<Hash> {
    let array: [u8; 32] = bytes.try_into().map_err(|_| {
        errc(
            crate::codes::STORAGE_CORRUPT,
            "malformed block hash in engine metadata",
        )
    })?;
    Ok(Hash::from(array))
}
