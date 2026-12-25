#![forbid(unsafe_code)]

//! The configured Node and its network, production, and transaction services.

#[cfg(feature = "execute")]
mod configured;
#[cfg(feature = "execute")]
pub use configured::{LocalChain, Node, NodeConfig, NodeStatus, SyncStatus, is_runtime_error};
#[cfg(feature = "execute")]
mod head;
#[cfg(feature = "execute")]
pub use head::{HeadChanges, HeadSubscription, HeadWait};
#[cfg(feature = "execute")]
mod maintenance;
#[cfg(feature = "execute")]
pub use maintenance::MaintenanceService;
#[cfg(feature = "execute")]
pub mod network;
#[cfg(feature = "execute")]
pub mod production;
#[cfg(feature = "execute")]
pub mod transactions;

#[cfg(feature = "execute")]
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
