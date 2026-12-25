use std::collections::BTreeMap;

use base::state::{StateLayer, StateRead};
use sys::{errc, Rerr, Ret};

use crate::codes;
use crate::kit::{BlockHasher, EngineConfig};
use crate::storage::{CommitMeta, Storage};

/// Metadata namespace keys (independent from consensus state keys).
pub const META_ENGINE_IDENTITY: &[u8] = b"_engine.identity.v1";
pub const META_GENESIS_FLAG: &[u8] = b"_engine.genesis.v1";
/// A fresh state layer for building a chain's genesis rows.
#[derive(Clone, Default)]
pub struct GenesisRows(BTreeMap<Vec<u8>, Vec<u8>>);

impl GenesisRows {
    /// Return the final live rows in ascending key order.
    pub fn into_rows(self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.0.into_iter().collect()
    }
}

impl StateRead for GenesisRows {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        Ok(self.0.get(key).cloned())
    }
}

impl StateLayer for GenesisRows {
    fn set(&mut self, key: &[u8], value: Vec<u8>) {
        self.0.insert(key.to_vec(), value);
    }

    fn del(&mut self, key: &[u8]) {
        self.0.remove(key);
    }
}

/// Outcome of [`init_genesis`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GenesisOutcome {
    /// Fresh store: genesis rows + identity marker were installed.
    Initialized,
    /// Ready store with matching identity / genesis flag:
    /// nothing written.
    Ready,
}

/// Encoded permanent identity record:
/// `u32 BE chain_id || genesis_hash`.
pub(crate) fn identity_bytes(chain_id: u32, genesis_hash: &field::Hash) -> Vec<u8> {
    let mut buf = Vec::with_capacity(4 + 32);
    buf.extend_from_slice(&chain_id.to_be_bytes());
    buf.extend_from_slice(genesis_hash.as_ref());
    buf
}

pub(crate) fn parse_identity(raw: &[u8]) -> Ret<(u32, field::Hash)> {
    if raw.len() != 4 + 32 {
        return Err(errc(codes::STATE_CORRUPT, "engine identity record malformed"));
    }
    let chain_id = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    let mut gh = [0u8; 32];
    gh.copy_from_slice(&raw[4..36]);
    Ok((chain_id, field::Hash::from(gh)))
}

/// Initialize or verify genesis without constructing an execution engine.
pub fn init_genesis<K: EngineConfig>(config: &K, storage: &dyn Storage) -> Ret<GenesisOutcome> {
    let genesis_hash = checked_genesis_hash(config, K::Hasher::HASH)?;
    let chain_id = config.chain_id();
    initialize_or_verify(storage, chain_id, genesis_hash, || config.genesis_state_rows())
}

pub(crate) fn checked_genesis_hash<K: EngineConfig>(
    config: &K,
    hasher: base::BlockHashFn,
) -> Ret<field::Hash> {
    let genesis = config.genesis()?;
    let header = &genesis.block().header;
    let hash = genesis.hash();
    if header.height != 0 || hasher(0, &header.encode_intro()) != hash {
        return Err(errc(
            codes::GENESIS_INVALID,
            "genesis must be at height zero and match the configured hasher",
        ));
    }
    Ok(hash)
}

pub(crate) fn initialize_or_verify(
    storage: &dyn Storage,
    chain_id: u32,
    genesis_hash: field::Hash,
    genesis_rows: impl FnOnce() -> Ret<Vec<(Vec<u8>, Vec<u8>)>>,
) -> Ret<GenesisOutcome> {
    if storage.initialized()? {
        verify_identity(|key| storage.read_meta(key), chain_id, genesis_hash)?;
        return Ok(GenesisOutcome::Ready);
    }

    // Uninitialized: install genesis rows + markers on a new empty
    // generation (never stacked on an existing parent state).
    let rows = genesis_rows()?;
    let marker = CommitMeta { height: 0, hash: genesis_hash, marker: b"genesis".to_vec() };
    let meta_puts = vec![
        (META_ENGINE_IDENTITY.to_vec(), identity_bytes(chain_id, &genesis_hash)),
        (META_GENESIS_FLAG.to_vec(), genesis_hash.as_bytes().to_vec()),
    ];
    let outcome = match storage.initialize(rows, marker, meta_puts) {
        Ok(_) => GenesisOutcome::Initialized,
        Err(e) if e.is(codes::ALREADY_INITIALIZED) => GenesisOutcome::Ready,
        Err(e) => return Err(e),
    };
    verify_identity(|key| storage.read_meta(key), chain_id, genesis_hash)?;
    Ok(outcome)
}

pub(crate) fn verify_identity(
    read_meta: impl Fn(&[u8]) -> Ret<Option<Vec<u8>>>,
    chain_id: u32,
    genesis_hash: field::Hash,
) -> Rerr {
    let stored = read_meta(META_ENGINE_IDENTITY)?
        .ok_or_else(|| errc(codes::STATE_CORRUPT, "initialized store without identity marker"))?;
    let (stored_chain_id, stored_genesis) = parse_identity(&stored)?;
    if stored_chain_id != chain_id || stored_genesis != genesis_hash {
        return Err(errc(
            codes::IDENTITY_MISMATCH,
            format!(
                "store identity (chain_id {stored_chain_id}, genesis {stored_genesis:?}) \
                 does not match config (chain_id {chain_id}, genesis {genesis_hash:?})"
            ),
        ));
    }
    if read_meta(META_GENESIS_FLAG)?.as_deref() != Some(genesis_hash.as_ref()) {
        return Err(errc(codes::STATE_CORRUPT, "inconsistent engine identity metadata"));
    }
    Ok(())
}

/// Read the store's identity as `(chain_id, genesis_hash)`;
/// `Ok(None)` when uninitialized.
pub fn read_identity(storage: &dyn Storage) -> Ret<Option<(u32, field::Hash)>> {
    match storage.read_meta(META_ENGINE_IDENTITY)? {
        Some(raw) => Ok(Some(parse_identity(&raw)?)),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_requires_exact_length_and_matching_genesis() {
        let genesis = field::Hash::from([1u8; 32]);
        let raw = identity_bytes(7, &genesis);
        assert_eq!(parse_identity(&raw).unwrap(), (7, genesis));
        for len in [35, 37, 68] {
            let mut invalid = raw.clone();
            invalid.resize(len, 0);
            assert!(parse_identity(&invalid).unwrap_err().is(codes::STATE_CORRUPT));
        }
        let err = verify_identity(
            |key| {
                assert_eq!(key, META_ENGINE_IDENTITY);
                Ok(Some(raw.clone()))
            },
            7,
            field::Hash::from([2u8; 32]),
        )
        .unwrap_err();
        assert!(err.is(codes::IDENTITY_MISMATCH));
    }
}
