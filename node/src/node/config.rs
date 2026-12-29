//! Identity and ingress limits selected by the node host.

use chain::ChainApi;
use field::Hash;

pub trait NodeConfig {
    type Chain: ChainApi + ?Sized;
    /// Chain id and genesis hash expected by this network.
    fn identity(&self) -> (u32, Hash);
    /// Local ingress limit before allocating decoded transaction data.
    fn max_tx_bytes(&self) -> usize;
    fn requires_network_for_production(&self) -> bool {
        false
    }
}
