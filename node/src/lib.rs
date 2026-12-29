#![forbid(unsafe_code)]

//! Run transaction admission, production and network services over a Chain.
//!
//! With `execute`, `NodeConfig` declares the expected chain identity.
//! `LocalChain` provides read handles and serializes access to the writer.
//! `Node::open_with_pool` wires pool maintenance to head changes.
//! The optional `network` module receives typed messages through an inbox.
//! The TCP implementation lives in the separate `hacash-net` crate.

#[cfg(feature = "execute")]
mod node;
#[cfg(feature = "execute")]
pub use node::{is_runtime_error, LocalChain, Node, NodeConfig, NodeStatus, SyncStatus};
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
