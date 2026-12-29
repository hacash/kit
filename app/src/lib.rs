//! Own the process runtime and coordinate shutdown.
//! Use [`App::new`] to install signal handlers or [`App::from_runtime`] for an
//! embedded node. [`App::start_service`] supervises a service after preparation.

mod app;
pub mod cli;
pub mod config;
pub mod runtime;
mod service;
pub mod shutdown;
pub use app::App;
pub use service::ServiceTask;

#[cfg(feature = "full-node")]
pub mod host;
