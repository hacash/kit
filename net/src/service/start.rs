//! Start socket acceptance, outbound dialing and the session event loop. Join the
//! transport on exit.

use super::{Prepared, Service};
use crate::sessions::run_sessions;
use crate::workers::Shared;
use crate::{failure, message_codec, workers, WireExtension};
use chain::ChainConfig;
use futures::FutureExt;
use node::{LocalChain, NodeConfig};
use runtime::{Runtime, TcpListener};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use sys::{errc, Ret};
use transport::Transport;

impl<C, N, X: WireExtension> Prepared<C, N, X>
where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
{
    /// Start using the caller's network and execution drivers.
    ///
    /// ```compile_fail,E0061
    /// fn missing_runtime<C, N>(node: hacash_net::Prepared<C, N>)
    /// where C: chain::ChainConfig + 'static,
    ///       N: node::NodeConfig<Chain = node::LocalChain<C>> + 'static
    /// {
    ///     node.start();
    /// }
    /// ```
    pub async fn start(self, runtime: Runtime) -> Ret<Service<C, X>> {
        let Self {
            config,
            protocol,
            peers,
            mut version,
            outbound,
            transport_config,
            worker,
            policy,
            on_error,
        } = self;
        let listener = bind_listener(&runtime, &config).await?;
        let local = listener
            .as_ref()
            .map(TcpListener::local_addr)
            .transpose()
            .map_err(|e| failure("P2P listener address", e))?;
        version.listen_port = local.map_or(0, |addr| addr.port());
        let window = config.effective_sync_window();
        let (transport, inbound) = Transport::with_control_frames(
            runtime.clone(),
            transport_config.clone(),
            message_codec::CONTROL_KINDS,
            message_codec::MAX_STATUS_LEN,
        )
        .map_err(|e| failure("P2P transport", e))?;
        let heads = protocol.heads().clone();
        let shared = Arc::new(Shared::new(
            transport_config,
            transport.sender(),
            protocol,
            peers.clone(),
        ));
        let mut worker = match worker.start(shared.clone(), Some(policy)) {
            Ok(worker) => worker,
            Err(error) => {
                let _ = transport.shutdown().await;
                return Err(error);
            }
        };
        let announcements = worker.block_announcements();
        let relay = worker.tx_relay();
        let ingress = worker.ingress();
        let handler = Arc::new(ingress.clone());
        let (queue, codecs) = match workers::start(shared.clone(), handler.clone()) {
            Ok(value) => value,
            Err((error, codecs)) => {
                worker.begin_shutdown();
                let _ = transport.shutdown().await;
                let _ = codecs.join(&runtime).await;
                let _ = runtime.spawn_blocking(move || worker.shutdown()).await;
                return Err(failure("P2P codec workers", error));
            }
        };
        let mut delivery = runtime.spawn(workers::deliver(inbound, handler, shared.clone(), queue));
        let (stop, stop_rx) = async_channel::bounded(1);
        let quiet = peers.quiet;
        if !quiet {
            let listen = local.map_or_else(|| "off".to_owned(), |addr| addr.to_string());
            let dialing = if outbound { "on" } else { "off" };
            let bytes = config.sync_max_bytes;
            let limit = if bytes.is_multiple_of(1024 * 1024) {
                format!("{} MiB", bytes / (1024 * 1024))
            } else {
                format!("{bytes} bytes")
            };
            sys::display::line(&format!(
            "[P2P] Listener {listen} | outbound {dialing}\n[Sync] Window {window} | up to {} blocks or {limit} per batch",
            config.sync_max_blocks
        ));
        }
        let supervisor_stop = stop.clone();
        let service_shared = shared.clone();
        let join = runtime.clone().spawn(async move {
            let transport = Arc::new(transport);
            let mut sessions = runtime.spawn(run_sessions(
                runtime.clone(),
                config,
                listener,
                transport.clone(),
                shared.clone(),
                version,
                heads,
                stop_rx,
            )).fuse();
            let mut worker_check = runtime.sleep(Duration::from_secs(1)).fuse();
            let mut delivery_finished = false;
            let result = loop {
                futures::select! {
                    result = &mut sessions => break result.map_err(|e| failure("P2P sessions", e)).and_then(|r|r),
                    result = (&mut delivery).fuse() => {
                        delivery_finished = true;
                        supervisor_stop.close();
                        let _ = sessions.await;
                        break Err(match result {
                            Ok(()) => errc("p2p_service", "P2P delivery stopped unexpectedly"),
                            Err(error) => failure("P2P delivery", error),
                        });
                    }
                    _ = worker_check => {
                        worker_check = runtime.sleep(Duration::from_secs(1)).fuse();
                        if codecs.worker_exited() {
                            supervisor_stop.close();
                            let _ = sessions.await;
                            break Err(errc("p2p_service", "P2P codec worker stopped unexpectedly"));
                        }
                    }
                }
            };
            if let Err(error) = &result {
                on_error(error.clone());
            }
            shared.peers.stop_saving();
            worker.begin_shutdown();
            let transport_result = match wait_transport(&runtime, transport).await {
                Ok(transport) => transport
                    .shutdown()
                    .await
                    .map_err(|e| failure("P2P transport shutdown", e)),
                Err(error) => {
                    if !delivery_finished {
                        delivery.abort();
                    }
                    Err(error)
                }
            };
            let delivery_result = if delivery_finished {
                Ok(())
            } else {
                delivery
                    .await
                    .map_err(|e| failure("P2P delivery shutdown", e))
            };
            let codec_result = codecs
                .join(&runtime)
                .await
                .map_err(|e| failure("P2P codec shutdown", e));
            let worker_result = runtime.spawn_blocking(move || worker.shutdown())
                .await
                .map_err(|e| failure("P2P node shutdown", e))?;
            if !quiet { sys::display::line("[P2P] stopped"); }
            result
                .and(transport_result)
                .and(delivery_result)
                .and(codec_result)
                .and(worker_result)
        });
        Ok(Service {
            local,
            outbound,
            stop,
            ingress,
            join: Some(join),
            shared: service_shared,
            announcements,
            relay,
        })
    }
}

async fn wait_transport(runtime: &Runtime, mut transport: Arc<Transport>) -> Ret<Transport> {
    // Normal teardown already joined every session-registration job. A
    // panicked manager may have aborted jobs that still need to be dropped.
    runtime
        .timeout(Duration::from_secs(5), async {
            loop {
                match Arc::try_unwrap(transport) {
                    Ok(transport) => return transport,
                    Err(shared) => transport = shared,
                }
                runtime.yield_now().await;
            }
        })
        .await
        .map_err(|_| errc("p2p_shutdown", "transport sessions still alive"))
}

async fn bind_listener(runtime: &Runtime, config: &crate::Config) -> Ret<Option<TcpListener>> {
    if !config.accept_nodes || config.listen_port == 0 {
        return Ok(None);
    }
    runtime
        .bind(SocketAddr::new(config.listen_ip, config.listen_port))
        .await
        .map(Some)
        .map_err(|e| failure("bind P2P listener", e))
}
