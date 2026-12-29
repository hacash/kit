//! Start socket acceptance, outbound dialing and the session event loop. Join the
//! transport on exit.

use super::{Prepared, Service};
use crate::sessions::run_sessions;
use crate::workers::Shared;
use crate::{failure, message_codec, workers, WireExtension};
use chain::ChainConfig;
use node::{LocalChain, NodeConfig};
use p2p::Transport;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use sys::{errc, Ret};
use tokio::net::TcpListener;
use tokio::sync::watch;

impl<C, N, X: WireExtension> Prepared<C, N, X>
where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
{
    pub async fn start(self) -> Ret<Service<C, X>> {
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
        let listener = bind_listener(&config).await?;
        let local = listener
            .as_ref()
            .map(TcpListener::local_addr)
            .transpose()
            .map_err(|e| failure("P2P listener address", e))?;
        version.listen_port = local.map_or(0, |addr| addr.port());
        let window = config.effective_sync_window();
        let (transport, inbound) = Transport::with_control_frames(
            tokio::runtime::Handle::current(),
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
                let _ = codecs.join().await;
                let _ = tokio::task::spawn_blocking(move || worker.shutdown()).await;
                return Err(failure("P2P codec workers", error));
            }
        };
        let mut delivery = tokio::spawn(workers::deliver(inbound, handler, shared.clone(), queue));
        let (stop, stop_rx) = watch::channel(false);
        sys::notice!(
            "[P2P] started: listener={local:?}, outbound={outbound}, sync_window={window}, sync_max_blocks={}, sync_max_bytes={}",
            config.sync_max_blocks, config.sync_max_bytes
        );
        let supervisor_stop = stop.clone();
        let service_shared = shared.clone();
        let join = tokio::spawn(async move {
            let transport = Arc::new(transport);
            let mut sessions = tokio::spawn(run_sessions(
                config,
                listener,
                transport.clone(),
                shared.clone(),
                version,
                heads,
                stop_rx,
            ));
            let mut worker_check = tokio::time::interval(Duration::from_secs(1));
            let mut delivery_finished = false;
            let result = loop {
                tokio::select! {
                    result = &mut sessions => break result.map_err(|e| failure("P2P sessions", e)).and_then(|r|r),
                    result = &mut delivery => {
                        delivery_finished = true;
                        supervisor_stop.send_replace(true);
                        let _ = sessions.await;
                        break Err(match result {
                            Ok(()) => errc("p2p_service", "P2P delivery stopped unexpectedly"),
                            Err(error) => failure("P2P delivery", error),
                        });
                    }
                    _ = worker_check.tick() => {
                        if codecs.worker_exited() {
                            supervisor_stop.send_replace(true);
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
            let transport_result = match wait_transport(transport).await {
                Ok(transport) => transport
                    .shutdown()
                    .await
                    .map_err(|e| failure("P2P transport shutdown", e)),
                Err(error) => {
                    delivery.abort();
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
                .join()
                .await
                .map_err(|e| failure("P2P codec shutdown", e));
            let worker_result = tokio::task::spawn_blocking(move || worker.shutdown())
                .await
                .map_err(|e| failure("P2P node shutdown", e))?;
            sys::notice!("[P2P] stopped");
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

async fn wait_transport(mut transport: Arc<Transport>) -> Ret<Transport> {
    // Normal teardown already joined every session-registration job. A
    // panicked manager may have aborted jobs that still need to be dropped.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match Arc::try_unwrap(transport) {
                Ok(transport) => return transport,
                Err(shared) => transport = shared,
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| errc("p2p_shutdown", "transport sessions still alive"))
}

async fn bind_listener(config: &crate::Config) -> Ret<Option<TcpListener>> {
    if !config.accept_nodes || config.listen_port == 0 {
        return Ok(None);
    }
    TcpListener::bind(SocketAddr::new(config.listen_ip, config.listen_port))
        .await
        .map(Some)
        .map_err(|e| failure("bind P2P listener", e))
}
