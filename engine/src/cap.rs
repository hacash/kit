//! Execution capability (ENGINE-ARCH section 3.4): `ExecCap` is
//! engine-privately constructed; there is NO public `mode` field on any
//! environment. The default and only credential-free path is
//! `Engine::cap_strict()` (full preparation). Trusted paths require a
//! credential bound to THIS engine's permanent identity and to an explicit
//! per-block coverage; `Engine::cap_trusted` refuses (never silently
//! downgrades) when the credential is missing, foreign or does not cover
//! the block.
//!
//! Mapping (spec section 3.4): `PrepareMode::TrustedSkip` behaves like the
//! old `ExecMode::Sync` transaction switches (skip per-tx preparation /
//! admission-gating signature work); `PrepareMode::FullPrepare` is the
//! complete preparation. The global meaning of `base::tx_view::ExecMode`
//! is unchanged (`Rebuild` stays the full-preparation rebuild mode).

use std::collections::BTreeMap;
use std::sync::Arc;

use field::Hash;
use sys::{errc, Ret};

use crate::codes;

/// What the engine may skip for one block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrepareMode {
    /// Full preparation (strict / discover / side-branch recovery).
    FullPrepare,
    /// Trusted coverage: per-tx preparation and admission-gating signature
    /// work are skipped (old fast-sync semantics).
    TrustedSkip,
}

/// Credential binding a trusted path to this engine's permanent identity
/// (`chain_id` + genesis hash, checked by the engine at `cap_trusted`)
/// plus an explicit coverage set.
pub enum TrustCred {
    /// A declared linear range (fast sync over a contiguous block span).
    LinearSource(TrustedLinearSource),
    /// A host-replay credential over already-verified local block bodies
    /// (canonical replay / boot rebuild).
    HostReplay(HostReplayCredential),
}

impl TrustCred {
    /// Permanent identity this credential is bound to.
    pub fn identity(&self) -> (u32, Hash) {
        match self {
            TrustCred::LinearSource(src) => (src.chain_id, src.genesis_hash),
            TrustCred::HostReplay(cred) => (cred.chain_id, cred.genesis_hash),
        }
    }
}

/// Linear trusted source: heights `[start_height, end_height]`, `hashes[i]`
/// covering height `start_height + i`. The engine checks
/// `(height, hash)` membership in O(1) and rejects anything outside.
pub struct TrustedLinearSource {
    pub chain_id: u32,
    pub genesis_hash: Hash,
    pub start_height: u64,
    pub end_height: u64,
    pub hashes: Arc<[Hash]>,
}

impl TrustedLinearSource {
    pub fn covering(
        chain_id: u32,
        genesis_hash: Hash,
        start_height: u64,
        hashes: Arc<[Hash]>,
    ) -> Ret<Self> {
        if hashes.is_empty() {
            return Err(errc(codes::TRUST_CRED_INVALID, "empty linear coverage"));
        }
        let end_height = start_height
            .checked_add(hashes.len() as u64 - 1)
            .ok_or_else(|| errc(codes::TRUST_CRED_INVALID, "linear coverage height overflow"))?;
        Ok(TrustedLinearSource {
            chain_id,
            genesis_hash,
            start_height,
            end_height,
            hashes,
        })
    }

    fn covers(&self, height: u64, hash: &Hash) -> bool {
        if height < self.start_height || height > self.end_height {
            return false;
        }
        &self.hashes[(height - self.start_height) as usize] == hash
    }
}

/// Host-replay credential: the set of `(height, hash)` pairs of block
/// bodies whose bytes (and height-index hashes) were already verified
/// locally. One true credential never opens TrustedSkip for any block
/// outside the set.
pub struct HostReplayCredential {
    chain_id: u32,
    genesis_hash: Hash,
    covered: BTreeMap<u64, Hash>,
}

impl HostReplayCredential {
    pub fn from_pairs(
        chain_id: u32,
        genesis_hash: Hash,
        pairs: impl IntoIterator<Item = (u64, Hash)>,
    ) -> Ret<Self> {
        let covered: BTreeMap<u64, Hash> = pairs.into_iter().collect();
        if covered.is_empty() {
            return Err(errc(
                codes::TRUST_CRED_INVALID,
                "empty host-replay coverage",
            ));
        }
        Ok(HostReplayCredential {
            chain_id,
            genesis_hash,
            covered,
        })
    }

    fn covers(&self, height: u64, hash: &Hash) -> bool {
        self.covered
            .get(&height)
            .map(|h| h == hash)
            .unwrap_or(false)
    }
}

/// Execution capability for exactly one block. Fields are private; the
/// engine checks ownership + coverage at `execute_block` time.
#[derive(Clone)]
pub struct ExecCap {
    pub(crate) mode: PrepareMode,
    /// Permanent identity this cap belongs to: `(chain_id, genesis_hash)`;
    /// an `ExecCap` is only valid inside the engine that issued it.
    pub(crate) owner: Arc<(u32, Hash)>,
    coverage: Coverage,
}

#[derive(Clone)]
enum Coverage {
    /// Strict caps carry no coverage check (every block allowed, full prep).
    All,
    Linear(Arc<TrustedLinearSource>),
    Replay(Arc<HostReplayCredential>),
}

impl ExecCap {
    /// Strict capability: full preparation, engine-issued only.
    pub(crate) fn strict(owner: Arc<(u32, Hash)>) -> Self {
        ExecCap {
            mode: PrepareMode::FullPrepare,
            owner,
            coverage: Coverage::All,
        }
    }

    /// Trusted capability from a credential; refuses without downgrading
    /// when the credential is invalid (the engine additionally verifies the
    /// `owner` identity at issuance).
    pub(crate) fn trusted(owner: Arc<(u32, Hash)>, cred: TrustCred) -> Ret<Self> {
        let coverage = match cred {
            TrustCred::LinearSource(src) => Coverage::Linear(Arc::new(src)),
            TrustCred::HostReplay(cred) => Coverage::Replay(Arc::new(cred)),
        };
        Ok(ExecCap {
            mode: PrepareMode::TrustedSkip,
            owner,
            coverage,
        })
    }

    /// Engine-side check: is `(height, hash)` covered by this cap?
    pub(crate) fn covers(&self, height: u64, hash: &Hash) -> Ret<bool> {
        match &self.coverage {
            Coverage::All => Ok(true),
            Coverage::Linear(src) => Ok(src.covers(height, hash)),
            Coverage::Replay(cred) => Ok(cred.covers(height, hash)),
        }
    }

    /// Whether per-tx preparation may be skipped for a covered block.
    pub(crate) fn skip_prepare(&self) -> bool {
        self.mode == PrepareMode::TrustedSkip
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owner() -> Arc<(u32, Hash)> {
        Arc::new((1u32, Hash::from([9u8; 32])))
    }

    #[test]
    fn linear_coverage_membership() {
        let src = TrustedLinearSource::covering(
            1,
            Hash::from([9u8; 32]),
            10,
            vec![Hash::from([1u8; 32]), Hash::from([2u8; 32])].into(),
        )
        .unwrap();
        assert!(src.covers(10, &Hash::from([1u8; 32])));
        assert!(src.covers(11, &Hash::from([2u8; 32])));
        assert!(!src.covers(12, &Hash::from([2u8; 32])));
        assert!(!src.covers(10, &Hash::from([3u8; 32])));
    }

    #[test]
    fn replay_coverage_membership_and_empty_reject() {
        assert!(HostReplayCredential::from_pairs(1, Hash::from([9u8; 32]), Vec::new()).is_err());
        let cred = HostReplayCredential::from_pairs(
            1,
            Hash::from([9u8; 32]),
            vec![(5u64, Hash::from([5u8; 32]))],
        )
        .unwrap();
        assert!(cred.covers(5, &Hash::from([5u8; 32])));
        assert!(!cred.covers(5, &Hash::from([6u8; 32])));
        assert!(!cred.covers(6, &Hash::from([5u8; 32])));
        let _ = owner();
    }
}
