//! Host-provided execution, timers and TCP. Each runtime is an explicit capability.

#![forbid(unsafe_code)]

mod net;
mod semaphore;
mod task;

pub use net::{Listener, Stream, TcpListener, TcpStream};
pub use semaphore::{Permit, Semaphore};
pub use task::{JoinError, JoinHandle};

use futures::future::{select, BoxFuture, Either};
use std::{future::Future, io, net::SocketAddr, sync::Arc, time::Duration};

/// Implementations must schedule work independently of the calling thread's context.
pub trait Executor: Send + Sync + 'static {
    fn block_on(&self, task: std::pin::Pin<&mut dyn Future<Output = ()>>);
    fn spawn(&self, task: BoxFuture<'static, ()>);
    fn spawn_blocking(&self, task: Box<dyn FnOnce() + Send>);
}

pub trait Timer: Send + Sync + 'static {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;
}

pub trait Network: Send + Sync + 'static {
    fn bind(&self, address: SocketAddr) -> BoxFuture<'static, io::Result<TcpListener>>;
    fn connect(&self, address: SocketAddr) -> BoxFuture<'static, io::Result<TcpStream>>;
}

/// The same instance supplies all capabilities to each clone of a runtime.
pub trait Driver: Executor + Timer + Network {}
impl<T: Executor + Timer + Network> Driver for T {}

#[derive(Clone)]
pub struct Runtime(Arc<dyn Driver>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed;

impl std::fmt::Display for Elapsed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("deadline elapsed")
    }
}

impl std::error::Error for Elapsed {}

impl Runtime {
    pub fn new(driver: impl Driver) -> Self {
        Self(Arc::new(driver))
    }

    /// Drive a future on the calling thread. The host must keep its driver running.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let mut result = None;
        self.0
            .block_on(std::pin::pin!(async { result = Some(future.await) }));
        result.expect("driver returned before completion")
    }

    pub fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        self.0.sleep(duration)
    }

    pub async fn timeout<F: Future>(
        &self,
        duration: Duration,
        future: F,
    ) -> Result<F::Output, Elapsed> {
        match select(std::pin::pin!(future), self.sleep(duration)).await {
            Either::Left((value, _)) => Ok(value),
            Either::Right(_) => Err(Elapsed),
        }
    }

    pub async fn yield_now(&self) {
        yield_now().await
    }

    pub fn bind(&self, address: SocketAddr) -> BoxFuture<'static, io::Result<TcpListener>> {
        self.0.bind(address)
    }

    pub fn connect(&self, address: SocketAddr) -> BoxFuture<'static, io::Result<TcpStream>> {
        self.0.connect(address)
    }
}

pub async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return std::task::Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await
}
