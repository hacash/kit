//! Single-worker example using an independent async-executor and async-net.
#![forbid(unsafe_code)]

use async_executor::Executor as Worker;
use futures::{channel::oneshot, future::BoxFuture};
use runtime::{Executor, Listener, Network, Runtime, Stream, TcpListener, TcpStream, Timer};
use std::{future::Future, io, net::SocketAddr, pin::Pin, sync::Arc, time::Duration};

struct Backend {
    executor: Arc<Worker<'static>>,
    // Dropping the final runtime handle wakes the worker and releases the executor.
    _stop: oneshot::Sender<()>,
}

pub fn runtime() -> Runtime {
    let executor = Arc::new(Worker::new());
    let worker = executor.clone();
    let (stop, stopped) = oneshot::channel();
    std::thread::spawn(move || futures::executor::block_on(worker.run(stopped)));
    Runtime::new(Backend {
        executor,
        _stop: stop,
    })
}

impl Executor for Backend {
    fn block_on(&self, task: Pin<&mut dyn Future<Output = ()>>) {
        futures::executor::block_on(task)
    }

    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.executor.spawn(task).detach();
    }

    fn spawn_blocking(&self, task: Box<dyn FnOnce() + Send>) {
        self.executor.spawn(blocking::unblock(task)).detach();
    }
}

impl Timer for Backend {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        let timer = async_io::Timer::after(duration);
        Box::pin(async move {
            timer.await;
        })
    }
}

impl Network for Backend {
    fn bind(&self, address: SocketAddr) -> BoxFuture<'static, io::Result<TcpListener>> {
        Box::pin(async move {
            async_net::TcpListener::bind(address)
                .await
                .map(|socket| TcpListener::new(SocketListener(socket)))
        })
    }

    fn connect(&self, address: SocketAddr) -> BoxFuture<'static, io::Result<TcpStream>> {
        Box::pin(async move {
            async_net::TcpStream::connect(address)
                .await
                .map(|socket| TcpStream::new(Socket(socket)))
        })
    }
}

struct SocketListener(async_net::TcpListener);

impl Listener for SocketListener {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    fn accept(&self) -> BoxFuture<'_, io::Result<(TcpStream, SocketAddr)>> {
        Box::pin(async move {
            let (stream, address) = self.0.accept().await?;
            Ok((TcpStream::new(Socket(stream)), address))
        })
    }
}

struct Socket(async_net::TcpStream);

impl Stream for Socket {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr()
    }

    fn set_nodelay(&self, enabled: bool) -> io::Result<()> {
        self.0.set_nodelay(enabled)
    }
}

impl futures::io::AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut [u8],
    ) -> std::task::Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl futures::io::AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_close(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_close(cx)
    }
}
