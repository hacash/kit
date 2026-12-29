//! Decode and seal objects. Binding identifies a codec, while preparation checks intrinsic rules.

use std::sync::Arc;

use ::engine::state::ParentBind;
use ::engine::{BlockHasher, Engine, EngineConfig};
use base::types::header::BLOCK_VERSION;
use base::types::{BlockView, TxProtocol, BLOCK_INTRO_SIZE};
use field::{Amount, Hash, Uint5};
use sys::{codes, errc, Bytes, Rerr, Ret};

use super::{Chain, ChainBlock, ChainBlockBody, ChainConfig, ChainTx};
use crate::validation::AdmissionBlock;

/// Decoded objects bound to one Chain. Binding identifies their codec, and
/// does not express any validity or admission decision.
pub struct NetworkTx<C: ChainConfig> {
    pub(super) tx: ChainTx<C>,
    pub(super) origin: Arc<()>,
}

impl<C: ChainConfig> Clone for NetworkTx<C> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            origin: Arc::clone(&self.origin),
        }
    }
}

impl<C: ChainConfig> NetworkTx<C> {
    pub fn transaction(&self) -> &ChainTx<C> {
        &self.tx
    }

    pub fn hash(&self) -> Hash {
        self.tx.hash()
    }

    pub fn id(&self) -> Hash {
        self.tx.id()
    }

    pub fn fee(&self) -> &Amount {
        self.tx.tx().fee()
    }

    pub fn fee_purity(&self) -> u64 {
        self.tx.fee_purity()
    }

    pub fn bytes(&self) -> Bytes {
        self.tx.bytes()
    }
}

pub struct NetworkBlock<C: ChainConfig> {
    pub(super) candidate: AdmissionBlock<ChainBlock<C>>,
}

impl<C: ChainConfig> NetworkBlock<C> {
    pub const INTRO_SIZE: usize = BLOCK_INTRO_SIZE;
    pub fn block(&self) -> &ChainBlock<C> {
        self.candidate.block()
    }

    pub fn bind(&self) -> ParentBind {
        ParentBind {
            height: self.block().header().height,
            block_hash: self.block().hash(),
        }
    }

    pub fn parent_hash(&self) -> Hash {
        self.block().header().prev_hash
    }

    pub fn bytes(&self) -> Bytes {
        self.block().bytes()
    }
}

/// A lightweight instance-bound reference to the configured Engine codecs.
pub struct ChainCodec<C: ChainConfig> {
    pub(super) engine: Arc<Engine<C::Engine>>,
    pub(super) origin: Arc<()>,
}

impl<C: ChainConfig> Clone for ChainCodec<C> {
    fn clone(&self) -> Self {
        Self {
            engine: Arc::clone(&self.engine),
            origin: Arc::clone(&self.origin),
        }
    }
}

impl<C: ChainConfig> ChainCodec<C> {
    pub fn address_policy(&self) -> chain_policy::ChainPolicy {
        self.engine.address_policy()
    }
    /// Limits and difficulty settings from this codec's immutable engine.
    pub fn mint_params(&self) -> base::consensus::MintParams {
        self.engine.mint_params()
    }
    pub fn identity(&self) -> (u32, Hash) {
        self.engine.identity()
    }

    pub fn decode_tx(&self, raw: Bytes) -> Ret<NetworkTx<C>> {
        let max = self.engine.mint_params().max_tx_size;
        if max > 0 && raw.len() > max {
            return Err(errc(
                codes::INVALID_FORMAT,
                "transaction wire size exceeds the ingress limit",
            ));
        }
        Ok(self.bind_decoded_tx(self.engine.decode_tx(raw)?))
    }

    /// Bind an already sealed local transaction for delivery by this Chain.
    pub fn bind_tx(&self, tx: ChainTx<C>) -> Ret<NetworkTx<C>> {
        tx.validate_for(self.address_policy().context())?;
        Ok(self.bind_decoded_tx(tx))
    }
    fn bind_decoded_tx(&self, tx: ChainTx<C>) -> NetworkTx<C> {
        NetworkTx {
            tx,
            origin: Arc::clone(&self.origin),
        }
    }

    /// Recover a transaction only from this codec's own network binding.
    pub fn network_tx<'a>(&self, tx: &'a NetworkTx<C>) -> Ret<&'a ChainTx<C>> {
        check_codec_origin(&self.origin, &tx.origin)?;
        Ok(&tx.tx)
    }

    pub fn decode_block(&self, raw: Bytes) -> Ret<NetworkBlock<C>> {
        self.check_block_size(raw.len())?;
        Ok(self.bind_block(self.engine.decode_block(raw)?))
    }

    /// Seal a locally assembled block with this Chain's configured hasher.
    /// The count and Merkle root are derived from the supplied transactions.
    pub fn seal_block(&self, mut block: ChainBlockBody<C>) -> Ret<NetworkBlock<C>> {
        if block.header.version != BLOCK_VERSION || block.header.height > Uint5::MAX {
            return Err(errc(codes::INVALID_FORMAT, "invalid local block intro"));
        }
        let size = block.txs.iter().try_fold(BLOCK_INTRO_SIZE, |size, tx| {
            size.checked_add(tx.bytes().len())
                .ok_or_else(|| errc(codes::INVALID_FORMAT, "block size overflow"))
        })?;
        self.check_block_size(size)?;
        block.header.tx_count = u32::try_from(block.txs.len())
            .map_err(|_| errc(codes::INVALID_FORMAT, "block transaction count overflow"))?;
        block.header.mrkl_root = base::types::calculate_mrklroot(&block.tx_hashes());
        let hasher = <<C::Engine as EngineConfig>::Hasher as BlockHasher>::HASH;
        Ok(self.bind_block(ChainBlock::<C>::from_block(
            block,
            hasher,
            self.address_policy().context(),
        )?))
    }

    pub fn decode_block_prefix(&self, raw: Bytes) -> Ret<(NetworkBlock<C>, usize)> {
        let limit = self.block_size_limit().min(raw.len());
        let (block, used) = self.engine.decode_block_owned_prefix(raw.slice(0, limit))?;
        Ok((self.bind_block(block), used))
    }

    pub(super) fn bind_block(&self, block: ChainBlock<C>) -> NetworkBlock<C> {
        NetworkBlock {
            candidate: AdmissionBlock::bound(block, &self.origin),
        }
    }

    pub fn block_size_limit(&self) -> usize {
        let max = self.engine.mint_params().max_block_size;
        if max == 0 {
            usize::MAX
        } else {
            max.saturating_add(100)
        }
    }

    pub(super) fn check_block_size(&self, len: usize) -> Rerr {
        if len > self.block_size_limit() {
            return Err(errc(
                codes::INVALID_FORMAT,
                "block wire size exceeds the ingress limit",
            ));
        }
        Ok(())
    }
}

pub(super) fn check_codec_origin(expected: &Arc<()>, supplied: &Arc<()>) -> Rerr {
    if !Arc::ptr_eq(expected, supplied) {
        return Err(errc(
            "chain_foreign_codec",
            "object belongs to another Chain codec",
        ));
    }
    Ok(())
}

impl<C: ChainConfig> Chain<C> {
    pub fn codec(&self) -> ChainCodec<C> {
        ChainCodec {
            engine: Arc::clone(&self.engine),
            origin: Arc::clone(&self.codec_origin),
        }
    }
}
