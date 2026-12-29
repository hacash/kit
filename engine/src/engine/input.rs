//! Decode blocks with the chain hasher and precheck transactions before accessing state.

use super::Engine;
use crate::config::{BlockHasher, ExecutionConfig};
use base::tx_view::{Env, ExecMode};
use base::types::Transaction;
use base::{BlockRefOf, TxRefOf};
use sys::{Bytes, Rerr, Ret};

impl<K: ExecutionConfig> Engine<K> {
    /// Decode exactly one block (trailing bytes are an error).
    pub fn decode_block(&self, bytes: Bytes) -> Ret<BlockRefOf<K>> {
        BlockRefOf::<K>::decode_exact_owned(bytes, K::Hasher::HASH, self.address_policy().context())
    }

    /// Decode one block from the front of `buf`, returning the consumed
    /// length (batch slicing; callers judge whether the tail is the next
    /// block or trailing garbage).
    pub fn decode_block_prefix(&self, buf: &[u8]) -> Ret<(BlockRefOf<K>, usize)> {
        BlockRefOf::<K>::decode(buf, K::Hasher::HASH, self.address_policy().context())
    }

    /// Decode one self-delimiting block while retaining its original bytes.
    pub fn decode_block_owned_prefix(&self, bytes: Bytes) -> Ret<(BlockRefOf<K>, usize)> {
        BlockRefOf::<K>::decode_owned(bytes, K::Hasher::HASH, self.address_policy().context())
    }

    /// Decode one transaction (identity hashes computed at construction).
    pub fn decode_tx(&self, bytes: Bytes) -> Ret<TxRefOf<K>> {
        TxRefOf::<K>::decode(bytes, self.address_policy().context())
    }

    /// Stateless transaction precheck (no state access). Port of the old
    /// stateless tx precheck through `protocol::exec::precheck_tx` (the
    /// ONLY transaction-semantics source; the engine never re-implements
    /// the §8.6 step-1 checks).
    pub fn precheck_tx(&self, tx: &TxRefOf<K>, height: u64) -> Rerr {
        tx.validate_for(self.address_policy().context())?;
        let limit = self.mint_params.max_tx_size;
        if limit > 0 && tx.bytes().len() > limit {
            return Err(sys::errf!(
                "tx size {} exceeds max {}",
                tx.bytes().len(),
                limit
            ));
        }
        match tx.tx() {
            Transaction::Prelude(_) => {
                // The prelude body carries no actions and no signer rules;
                // its consensus checks (reward, author) are the injected
                // rules' business, not a stateless precheck.
                Ok(())
            }
            Transaction::Standard(std) => {
                let params = self
                    .params
                    .get_shared::<protocol::params::ProtocolParams>()?;
                // The standalone entry runs the FULL precheck (strict
                // semantics); the TrustedSkip path re-enters it inside
                // execute_standard with the Sync env, where the protocol
                // keeps the fee cap, type-3 signer cap and opt-in chain ID authorization.
                let env = Env {
                    chain_id: self.identity.0,
                    height,
                    flags: self.config.flags_at(height),
                    protocol_rules: self.config.protocol_rules_at(height),
                    mint_params: self.mint_params,
                    mode: ExecMode::Rebuild,
                    ..Env::new(self.address_policy())
                };
                protocol::exec::precheck_tx(std, &params, &env)
            }
        }
    }
}
