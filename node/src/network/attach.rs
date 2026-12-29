//! Attach a transport and choose the application policy before starting the router.

use super::inbox::Inbox;
use super::{Network, NetworkChain, NetworkOptions, NetworkPolicy, NetworkWorker, PreparedNetwork};
use crate::{Node, NodeConfig};
use chain::TxPrecheck;
use std::sync::Arc;
use sys::{errc, Ret};

impl<N> Node<N>
where
    N: NodeConfig + 'static,
    N::Chain: NetworkChain + 'static,
{
    pub fn attach_network(
        self: &Arc<Self>,
        transport: Arc<dyn Network<N::Chain>>,
        options: NetworkOptions,
    ) -> Ret<NetworkWorker<N::Chain>> {
        self.start_network(transport, options, None)
    }

    pub fn attach_network_with_tx_admission(
        self: &Arc<Self>,
        transport: Arc<dyn Network<N::Chain>>,
        options: NetworkOptions,
        admit_tx: impl Fn(&<N::Chain as NetworkChain>::TxRef, TxPrecheck) -> Ret<bool>
            + Send
            + Sync
            + 'static,
    ) -> Ret<NetworkWorker<N::Chain>> {
        self.attach_network_with_policy(transport, options, Arc::new(admit_tx))
    }

    pub fn attach_network_with_policy(
        self: &Arc<Self>,
        transport: Arc<dyn Network<N::Chain>>,
        options: NetworkOptions,
        policy: Arc<dyn NetworkPolicy<N::Chain>>,
    ) -> Ret<NetworkWorker<N::Chain>> {
        self.start_network(transport, options, Some(policy))
    }

    fn start_network(
        self: &Arc<Self>,
        transport: Arc<dyn Network<N::Chain>>,
        options: NetworkOptions,
        policy: Option<Arc<dyn NetworkPolicy<N::Chain>>>,
    ) -> Ret<NetworkWorker<N::Chain>> {
        self.prepare_network(options)?.start(transport, policy)
    }

    /// Prepare local relay capabilities without starting a worker.
    pub fn prepare_network(self: &Arc<Self>, options: NetworkOptions) -> Ret<PreparedNetwork<N>> {
        if options.max_sources == 0
            || options.max_inbound_messages == 0
            || options.max_source_inbound_messages == 0
            || options.max_message_bytes == 0
            || options.max_inbound_bytes < options.max_message_bytes
            || options.max_source_inbound_bytes < options.max_message_bytes
            || options.download_window == 0
            || options.download_batch_size == 0
            || options.serve_max_blocks == 0
            || options.serve_max_bytes == 0
            || options.serve_max_hashes == 0
            || options.download_batch_bytes == 0
            || options.status_timeout.is_zero()
            || options.progress_timeout.is_zero()
        {
            return Err(errc(
                "node_network_options",
                "invalid network capacities or timeout",
            ));
        }

        if let Some(min) = self.chain().max_network_block_bytes() {
            for (name, n) in [
                (
                    "download_batch_bytes",
                    options.download_batch_bytes as usize,
                ),
                ("serve_max_bytes", options.serve_max_bytes as usize),
                ("max_message_bytes", options.max_message_bytes),
            ] {
                if n < min {
                    return Err(errc(
                        "node_network_options",
                        format!("{name} must fit a legal block ({min} bytes)"),
                    ));
                }
            }
        }
        let inbox = Arc::new(Inbox::new(options, self.max_tx_bytes()));

        Ok(PreparedNetwork {
            node: Arc::clone(self),
            inbox,
        })
    }
}
