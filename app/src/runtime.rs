//! Shared asynchronous runtime construction for node hosts.

use sys::{errc, Ret};
use tokio::runtime::{Builder, Runtime};

use crate::config::RuntimeConfig;

pub fn build(config: &RuntimeConfig) -> Ret<Runtime> {
    Builder::new_multi_thread()
        .worker_threads(config.worker_threads())
        .max_blocking_threads(config.max_blocking_threads())
        .enable_all()
        .build()
        .map_err(|error| errc("app_runtime", format!("start runtime: {error}")))
}
