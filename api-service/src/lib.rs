#![forbid(unsafe_code)]

//! Chain query primitives shared by node and VM handlers. No listener or node required.

pub mod events;
mod history;
mod input;
mod page;
mod query;

pub use hacash_api::{decimal, wire, PageBudget, Query};
pub use history::{read_history, History, ReceiptCursor, ScanRange};
pub use input::TxInput;
pub use page::Page;
pub use query::{hash_from_hex, ChainQuery};

pub fn now() -> sys::Ret<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .map_err(|e| sys::errf!("{e}"))
}
