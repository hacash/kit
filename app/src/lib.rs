//! Coordinate shutdown and supervise services on a host-provided runtime.

mod app;
pub mod cli;
pub mod config;
pub use runtime;
mod service;
pub mod shutdown;
pub use app::App;
pub use service::ServiceTask;

#[cfg(feature = "full-node")]
pub mod host;
