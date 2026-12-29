//! HTTP/1 serving on the caller's network, timer and task drivers.
#![forbid(unsafe_code)]

pub use bytes::Bytes as Body;
pub use http::{Method, StatusCode, Uri, header};
pub type Request = http::Request<Body>;
pub type Response = http::Response<Body>;

use futures::channel::oneshot;
use futures::future::{BoxFuture, FutureExt, Shared, select};
use futures::stream::{FuturesUnordered, StreamExt};
use runtime::{Runtime, TcpListener};
use std::{future::Future, io, panic::AssertUnwindSafe, sync::Arc, time::Duration};

mod connection;

type Handler = Arc<dyn Fn(Request) -> BoxFuture<'static, Response> + Send + Sync>;
type Stop = Shared<oneshot::Receiver<()>>;
const MAX_CONNECTIONS: usize = 128;

/// Serve until shutdown, allowing up to three seconds to finish admitted requests.
/// Idle connections close immediately. Dropping the server also drops all sockets.
///
/// ```compile_fail,E0061
/// http1::serve();
/// ```
pub async fn serve(
    runtime: Runtime,
    listener: TcpListener,
    handler: impl Fn(Request) -> BoxFuture<'static, Response> + Send + Sync + 'static,
    shutdown: impl Future<Output = ()> + Send,
) -> io::Result<()> {
    let handler: Handler = Arc::new(handler);
    let (stop, stopped) = oneshot::channel();
    let stopped = stopped.shared();
    let mut clients = FuturesUnordered::new();
    let mut shutdown = std::pin::pin!(shutdown.fuse());
    let result = loop {
        let full = clients.len() == MAX_CONNECTIONS;
        let accept = async {
            if full {
                std::future::pending().await
            } else {
                listener.accept().await
            }
        };
        let ready = futures::select_biased! {
            _ = shutdown => break Ok(()),
            _ = clients.select_next_some() => continue,
            accepted = accept.fuse() => accepted,
        };
        match ready {
            Ok((stream, peer)) => clients.push(
                AssertUnwindSafe(connection::run(
                    runtime.clone(),
                    stream,
                    peer,
                    handler.clone(),
                    stopped.clone(),
                ))
                .catch_unwind(),
            ),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => break Err(error),
        }
    };
    drop(listener);
    let _ = stop.send(());
    let drain = async { while clients.next().await.is_some() {} };
    let _ = select(std::pin::pin!(drain), runtime.sleep(Duration::from_secs(3))).await;
    result
}
