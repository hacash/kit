//! Adapt a local Chain to the transport-independent network interface.

use std::marker::PhantomData;
use std::sync::{Mutex, MutexGuard};

use chain::sync::SyncOptions;
use chain::{
    Chain, ChainApi, ChainCodec, ChainConfig, ChainReader, HeadPosition, NetworkBlock, NetworkTx,
    ParentBind, SubmitOutcome, TxPrecheck,
};
use field::Hash;
use sys::shutdown::HoldGuard;
use sys::{errc, Bytes, Ret};

use crate::network::{BlockObject, ExtensionObject, NetworkChain, NoExtension, TxObject};

/// Command handle for an in-process live Chain. Reads use the Chain's
/// independent read handle, while block submission and retries serialize.
pub struct LocalChain<C: ChainConfig, X: ExtensionObject = NoExtension> {
    pub(super) writer: Mutex<Chain<C>>,
    reader: ChainReader<C>,
    try_hold: Option<Box<dyn Fn() -> Option<HoldGuard> + Send + Sync>>,
    extension: PhantomData<X>,
}

impl<C: ChainConfig> LocalChain<C> {
    pub fn new(chain: Chain<C>) -> Ret<Self> {
        Self::with_extensions(chain)
    }
}

impl<C: ChainConfig, X: ExtensionObject> LocalChain<C, X> {
    pub fn with_extensions(chain: Chain<C>) -> Ret<Self> {
        chain.head()?;
        Ok(Self {
            reader: chain.reader(),
            writer: Mutex::new(chain),
            try_hold: None,
            extension: PhantomData,
        })
    }

    /// Install admission before sharing this local chain with the node.
    pub fn with_admission(
        mut self,
        try_hold: Box<dyn Fn() -> Option<HoldGuard> + Send + Sync>,
    ) -> Self {
        self.try_hold = Some(try_hold);
        self
    }

    pub(crate) fn hold_write(&self) -> Ret<Option<HoldGuard>> {
        match &self.try_hold {
            Some(try_hold) => try_hold()
                .map(Some)
                .ok_or_else(|| errc("node_stopping", "node is stopping")),
            None => Ok(None),
        }
    }

    pub fn codec(&self) -> ChainCodec<C> {
        self.reader.codec()
    }

    pub fn reader(&self) -> &ChainReader<C> {
        &self.reader
    }

    pub(crate) fn writer(&self) -> Ret<MutexGuard<'_, Chain<C>>> {
        self.writer
            .lock()
            .map_err(|_| errc("node_chain_writer", "chain writer lock poisoned"))
    }
}

impl<C: ChainConfig, X: ExtensionObject> ChainApi for LocalChain<C, X> {
    fn height_max(&self) -> Option<u64> {
        self.reader.height_max()
    }

    fn identity(&self) -> (u32, Hash) {
        self.reader.identity()
    }

    fn precheck_transaction(&self, raw: Bytes) -> Ret<TxPrecheck> {
        self.reader.precheck_transaction(raw)
    }
}

impl<C: ChainConfig + 'static> TxObject for NetworkTx<C> {
    fn original_len(&self) -> usize {
        self.bytes().len()
    }

    fn hash(&self) -> Hash {
        self.hash()
    }
}

impl<C: ChainConfig + 'static> BlockObject for NetworkBlock<C> {
    fn original_len(&self) -> usize {
        self.bytes().len()
    }

    fn bind(&self) -> ParentBind {
        self.bind()
    }

    fn parent_hash(&self) -> Hash {
        self.parent_hash()
    }
}

impl<C: ChainConfig + 'static, X: ExtensionObject> NetworkChain for LocalChain<C, X> {
    type TxRef = NetworkTx<C>;
    type BlockRef = NetworkBlock<C>;
    type Ext = X;

    fn flush(&self) -> sys::Rerr {
        self.writer()?.flush()
    }

    fn max_network_block_bytes(&self) -> Option<usize> {
        let max = self.codec().block_size_limit();
        (max != usize::MAX).then_some(max)
    }

    fn head(&self) -> Ret<ParentBind> {
        Ok(self.reader.checkpointed_head_position()?.parent)
    }

    fn stable(&self) -> Ret<ParentBind> {
        self.reader.stable()
    }

    fn precheck_network_tx(&self, tx: &Self::TxRef) -> Ret<TxPrecheck> {
        self.reader.precheck_network_tx(tx)
    }

    fn known_network_block(&self, bind: ParentBind) -> Ret<bool> {
        self.writer()?.known_block(bind)
    }

    fn submit_network_block(&self, block: &Self::BlockRef, now: u64) -> Ret<SubmitOutcome> {
        let _hold = self.hold_write()?;
        self.writer()?.submit_network_block(block, now)
    }

    fn sync_network_blocks(
        &self,
        blocks: &[Self::BlockRef],
        now: u64,
    ) -> Ret<Option<chain::sync::HeldBlock>> {
        let _hold = self.hold_write()?;
        Ok(self
            .writer()?
            .sync_network_blocks(blocks, SyncOptions::default(), || now)?
            .held)
    }

    fn sync_network_blocks_with_mode(
        &self,
        blocks: &[Self::BlockRef],
        now: u64,
        fast: bool,
    ) -> Ret<Option<chain::sync::HeldBlock>> {
        let _hold = self.hold_write()?;
        Ok(self
            .writer()?
            .sync_network_blocks_with_mode(blocks, SyncOptions::default(), || now, fast)?
            .held)
    }

    fn sync_fast_network_tip(
        &self,
        blocks: &[Self::BlockRef],
        now: u64,
        received_at: u64,
    ) -> Ret<Option<chain::sync::HeldBlock>> {
        use chain::AdmissionHooks;
        let _hold = self.hold_write()?;
        let mut chain = self.writer()?;
        let report =
            chain.sync_network_blocks_with_mode(blocks, SyncOptions::default(), || now, true)?;
        if let Some(tip) = blocks.last() {
            if report.connected == blocks.len() as u64 && report.head == tip.bind() {
                chain
                    .admission()
                    .accepted_network_tip(tip.block(), received_at);
            }
        }
        Ok(report.held)
    }

    fn checkpointed_head_position(&self) -> Ret<HeadPosition> {
        self.reader.checkpointed_head_position()
    }

    fn network_blocks(
        &self,
        start: u64,
        max_blocks: usize,
        max_bytes: usize,
    ) -> Ret<(ParentBind, Vec<Self::BlockRef>)> {
        self.reader.network_blocks(start, max_blocks, max_bytes)
    }

    fn block_hashes(&self, end: u64, count: usize) -> Ret<Vec<Hash>> {
        self.reader.block_hashes(end, count)
    }
}
