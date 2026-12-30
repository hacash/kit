#![forbid(unsafe_code)]

//! Chain query primitives shared by node and VM handlers. No listener or node required.

pub mod events;
mod history;
mod history_index;
mod input;
mod page;
mod query;
mod receipt_check;

pub use hacash_api::{decimal, wire, PageBudget, Query};
pub use history::{
    read_history, read_history_checked, ExtensionCheck, History, ReceiptCursor, ScanRange,
};
pub use history_index::{ExactFees, HistoryIndex};
pub use input::TxInput;
pub use page::Page;
pub use query::{hash_from_hex, ChainQuery};
pub use receipt_check::{validate_block_receipts, validate_with_extensions};

pub fn now() -> sys::Ret<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .map_err(|e| sys::errf!("{e}"))
}
