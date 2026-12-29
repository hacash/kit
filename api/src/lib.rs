#![forbid(unsafe_code)]

//! Reusable HTTP handlers. Query and Page decode request options and budget
//! response bytes. Hosts register the routes supported by their chain.

pub mod accounts;
pub mod blocks;
pub mod console;
pub mod events;
pub mod operations;
mod receipts;
pub mod transactions;

mod node_routes;
mod response;

use std::sync::Arc;

pub use api_service::{
    decimal, hash_from_hex, read_history, wire, ChainQuery, History, Page, PageBudget, Query,
    ReceiptCursor, ScanRange,
};
pub use node_routes::{latest, pool, status, submit_block};
pub use operations::{submission_response, TxInput, Wallet};
pub use receipts::EventProfile;
use serde_json::json;
use server::http::{Output, Routes};
pub use transactions::action_json;

pub fn routes() -> Routes {
    Routes::with_policy(
        |e| chain::codes::is_read_race(e) || e.is("node_tx_stale_head"),
        response::POLICY,
    )
}

pub type SubmitGate = Arc<dyn Fn() -> sys::Rerr + Send + Sync>;

pub fn deferred(d: chain::AdmissionDeferral) -> Output {
    Output::Json(json!({"ret":2,"status":"deferred","retry_at":d.retry_at,"err":d.reason}))
}
