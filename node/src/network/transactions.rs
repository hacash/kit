use chain::{ChainConfig, NetworkTx};
use sys::{errc, Ret};

use super::{ExtensionObject, NetworkPolicy, PeerCapabilities, SourceId};
use crate::{
    transactions::{NodeTransactions, SubmissionMode},
    unix_now, LocalChain,
};

impl<C: ChainConfig + 'static, X: ExtensionObject> NetworkPolicy<LocalChain<C, X>>
    for NodeTransactions<C, X>
{
    fn submit_tx(&self, chain: &LocalChain<C, X>, tx: &NetworkTx<C>) -> Ret<bool> {
        if !std::ptr::eq(chain, self.chain()) {
            return Err(errc(
                "node_chain_mismatch",
                "transaction policy belongs to another Chain",
            ));
        }
        let codec = chain.codec();
        let tx = codec.network_tx(tx)?;
        Ok(self
            .submit_transaction(tx, SubmissionMode::Relay, unix_now())?
            .relay)
    }

    fn peer_ready(
        &self,
        _source: SourceId,
        capabilities: &PeerCapabilities,
    ) -> Ret<Option<NetworkTx<C>>> {
        if !capabilities.accepts_transactions {
            return Ok(None);
        }
        self.peer_ready_transaction()?
            .map(|tx| self.chain().codec().bind_tx(tx))
            .transpose()
    }
}
