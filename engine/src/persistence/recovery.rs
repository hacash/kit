//! Read recovery metadata and assemble the replay portion of a durable batch.

use super::{RecoveryState, RECOVERY};
use crate::config::ExecutionConfig;
use crate::stable_index::decode_hash;
use crate::state::{ParentBind, StateSnapshot};
use crate::storage::{CommitMeta, SharedStorageBatch};
use crate::{codes, Engine};
use field::Hash;
use std::collections::BTreeSet;
use sys::{errc, Ret};

impl<K: ExecutionConfig> Engine<K> {
    /// Read the last published recovery record. A fresh or legacy store
    /// starts with no recorded replay inputs.
    pub fn recovery(&self) -> Ret<RecoveryState> {
        let snapshot = self.durable_snapshot();
        self.recovery_at(snapshot.as_ref())
    }

    /// Read the recovery record published with a captured state.
    pub fn recovery_at(&self, snapshot: &dyn StateSnapshot) -> Ret<RecoveryState> {
        let Some(raw) = self.storage().read_meta_at(snapshot, RECOVERY)? else {
            return Ok(RecoveryState::default());
        };
        let corrupt = || errc(codes::STATE_CORRUPT, "malformed engine recovery record");
        let count = u32::from_be_bytes(
            raw.get(..4)
                .ok_or_else(corrupt)?
                .try_into()
                .expect("four-byte recovery header"),
        ) as usize;
        let hash_bytes = count
            .checked_mul(32)
            .and_then(|len| len.checked_add(4))
            .and_then(|end| raw.get(4..end))
            .ok_or_else(corrupt)?;
        let blocks = hash_bytes
            .chunks_exact(32)
            .map(|bytes| decode_hash(bytes).map_err(|_| corrupt()))
            .collect::<Ret<Vec<_>>>()?;
        Ok(RecoveryState {
            blocks,
            marker: raw[4 + hash_bytes.len()..].to_vec(),
        })
    }

    pub(super) fn recovery_batch(
        &self,
        bind: ParentBind,
        recovery: &RecoveryState,
        stable: &BTreeSet<Hash>,
        supplied: &BTreeSet<Hash>,
    ) -> Ret<SharedStorageBatch> {
        let count = u32::try_from(recovery.blocks.len())
            .map_err(|_| errc(codes::COMMIT_REJECTED, "too many recovery block references"))?;
        let mut bytes = count.to_be_bytes().to_vec();
        let mut seen = BTreeSet::new();
        for hash in &recovery.blocks {
            if *hash == self.identity().1
                || *hash == bind.block_hash
                || stable.contains(hash)
                || !seen.insert(*hash)
            {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    "recovery references must be distinct and exclude the newly stable blocks",
                ));
            }
            if !supplied.contains(hash) && !self.storage().contains_body(hash)? {
                return Err(errc(
                    codes::COMMIT_REJECTED,
                    "missing prewritten recovery block body",
                ));
            }
            bytes.extend_from_slice(hash.as_ref());
        }
        if !supplied.is_subset(&seen) {
            return Err(errc(
                codes::COMMIT_REJECTED,
                "unexpected supplied recovery block",
            ));
        }
        bytes.extend_from_slice(&recovery.marker);
        Ok(SharedStorageBatch {
            steps: Vec::new(),
            bodies: Vec::new(),
            meta_puts: vec![(RECOVERY.to_vec(), bytes)],
            meta_dels: Vec::new(),
            state_marker: Some(CommitMeta {
                height: bind.height,
                hash: bind.block_hash,
                marker: recovery.marker.clone(),
            }),
        })
    }
}
