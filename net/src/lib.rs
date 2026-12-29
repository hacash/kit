#![forbid(unsafe_code)]

//! TCP adapter for the typed node network. Validate a Config, resolve
//! boot peers, prepare the worker and start the Service. Handshake and
//! codec details stay private so callers only handle typed messages.

mod handshake;
mod message_codec;
mod peers;
mod workers;

mod config;
mod extension;
mod service;
mod sessions;

pub use config::{Config, NetworkPlan, ValidatedConfig};
use extension::extension_kinds;
pub use service::{Prepared, Service};
use sys::{errc, Error};

pub use message_codec::WireExtension;

fn failure(context: &str, error: impl std::fmt::Display) -> Error {
    errc("p2p_service", format!("{context}: {error}"))
}
