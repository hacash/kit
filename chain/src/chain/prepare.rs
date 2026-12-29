//! Check codec ownership and block structure before the writer looks up a parent.

use std::sync::Arc;

use ::engine::state::ParentBind;
use base::types::BlockView;
use field::Hash;
use sys::{errc, Bytes, Rerr, Ret};

use super::{Chain, ChainBlock, ChainConfig};
use super::{ChainCodec, NetworkBlock};
use crate::validation::{AdmissionBlock, BlockValidation};
/// Shareable, stateless stage of live block ingress.
pub struct BlockPreparer<C: ChainConfig> {
    codec: ChainCodec<C>,
    validation: Arc<BlockValidation<C::Validator>>,
}

impl<C: ChainConfig> Clone for BlockPreparer<C> {
    fn clone(&self) -> Self {
        Self {
            codec: self.codec.clone(),
            validation: Arc::clone(&self.validation),
        }
    }
}

/// A decoded block that passed the originating Chain's intrinsic rules.
pub struct PreparedBlock<C: ChainConfig> {
    pub(super) candidate: AdmissionBlock<ChainBlock<C>>,
}

impl<C: ChainConfig> PreparedBlock<C> {
    pub fn bind(&self) -> ParentBind {
        ParentBind {
            height: self.candidate.block().header().height,
            block_hash: self.candidate.block().hash(),
        }
    }

    pub fn parent_hash(&self) -> Hash {
        self.candidate.block().header().prev_hash
    }
}

impl<C: ChainConfig> BlockPreparer<C> {
    pub fn prepare_block(&self, raw: Bytes) -> Ret<PreparedBlock<C>> {
        let NetworkBlock { candidate } = self.codec.decode_block(raw)?;
        self.validate_candidate(candidate)
    }

    pub fn prepare_network_block(&self, object: &NetworkBlock<C>) -> Ret<PreparedBlock<C>> {
        self.prepare_admission_block(object.candidate.clone())
    }

    pub(crate) fn prepare_fast_network_block(
        &self,
        object: &NetworkBlock<C>,
    ) -> Ret<PreparedBlock<C>> {
        let candidate = object.candidate.clone();
        self.check_admission_block(&candidate)?;
        Ok(PreparedBlock { candidate })
    }

    fn prepare_admission_block(
        &self,
        candidate: AdmissionBlock<ChainBlock<C>>,
    ) -> Ret<PreparedBlock<C>> {
        self.check_admission_block(&candidate)?;
        self.validate_candidate(candidate)
    }

    fn check_admission_block(&self, candidate: &AdmissionBlock<ChainBlock<C>>) -> Rerr {
        if !candidate.belongs_to(&self.codec.origin) {
            return Err(errc(
                "chain_foreign_codec",
                "object belongs to another Chain codec",
            ));
        }
        self.codec.check_block_size(candidate.block().bytes().len())
    }

    fn validate_candidate(
        &self,
        candidate: AdmissionBlock<ChainBlock<C>>,
    ) -> Ret<PreparedBlock<C>> {
        self.validation.validate_stateless(candidate.block())?;
        Ok(PreparedBlock { candidate })
    }
}

impl<C: ChainConfig> Chain<C> {
    pub fn block_preparer(&self) -> BlockPreparer<C> {
        BlockPreparer {
            codec: self.codec(),
            validation: Arc::clone(&self.validation),
        }
    }

    pub(crate) fn prepare_admission_block(
        &self,
        candidate: AdmissionBlock<ChainBlock<C>>,
    ) -> Ret<PreparedBlock<C>> {
        self.block_preparer().prepare_admission_block(candidate)
    }
}
