//! Dial, accept and register sessions. Complete the handshake before exposing a source to Node.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chain::ChainConfig;
use p2p::Transport;
use sys::Rerr;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::handshake::LocalVersion;
use crate::peers::Peer;
use crate::workers::{Binding, Shared};
use crate::{failure, handshake, peers, Config, WireExtension};

pub(super) async fn run_sessions<C: ChainConfig + 'static, X: WireExtension>(
    config: Config,
    listener: Option<TcpListener>,
    transport: Arc<Transport>,
    shared: Arc<Shared<C, X>>,
    version: LocalVersion,
    heads: node::HeadChanges,
    mut stop: watch::Receiver<bool>,
) -> Rerr {
    let mut jobs = JoinSet::<Option<String>>::new();
    let mut dialing = HashSet::new();
    let mut attempted = HashMap::<String, Instant>::new();
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    let mut discovery = Instant::now() - Duration::from_secs(60);
    let max_jobs = (config.backbone_peers + config.offshoot_peers).clamp(4, 64);
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            result = jobs.join_next(), if !jobs.is_empty() => {
                match result {
                    Some(Ok(Some(address))) => { dialing.remove(&address); }
                    Some(Err(error)) => {
                        jobs.abort_all();
                        while jobs.join_next().await.is_some() {}
                        return Err(failure("P2P session",error));
                    }
                    _ => {}
                }
            }
            result = accept(&listener), if jobs.len() < max_jobs => {
                let (stream, addr) = match result {
                    Ok(value) => value,
                    Err(error) => {
                        jobs.abort_all();
                        while jobs.join_next().await.is_some() {}
                        return Err(failure("P2P accept", error));
                    }
                };
                let shared = shared.clone();
                let transport = transport.clone();
                let mut version = version.clone();
                version.height = heads.latest().map_or(version.height, |head| head.parent.height);
                let accept = config.accept_nodes;
                jobs.spawn(async move {
                    register(stream, addr, false, accept, &version, &transport, &shared).await;
                    None
                });
            }
            _ = tick.tick() => {
                let find = config.find_nodes && discovery.elapsed() >= Duration::from_secs(60);
                if find { discovery = Instant::now(); }
                for (id, idle, backbone) in shared.peers.clocks() {
                    if idle >= Duration::from_secs(20 * 60) { shared.close(id); continue; }
                    if idle >= Duration::from_secs(5 * 60) { shared.control(id, 18); }
                    if find && backbone { shared.control(id, 20); }
                }
                let (dial_limit, mut candidates) = shared.peers.dial_candidates(&config.boot_nodes);
                let available: HashSet<_> = candidates.iter().map(String::as_str).collect();
                attempted.retain(|addr, time| available.contains(addr.as_str()) || time.elapsed() < Duration::from_secs(30));
                candidates.sort_by_key(|addr| attempted.get(addr).copied());
                for address in candidates {
                    if jobs.len() >= max_jobs || dialing.len() >= dial_limit { break; }
                    if dialing.contains(&address) || attempted.get(&address).is_some_and(|time| time.elapsed() < Duration::from_secs(30)) { continue; }
                    if attempted.len() >= 8192 && !attempted.contains_key(&address) {
                        let oldest = attempted.iter().min_by_key(|(_, time)| **time).map(|(addr, time)| (addr.clone(), *time));
                        let Some((old, time)) = oldest else { break; };
                        if time.elapsed() < Duration::from_secs(30) { break; }
                        attempted.remove(&old);
                    }
                    attempted.insert(address.clone(), Instant::now());
                    dialing.insert(address.clone());
                    let shared = shared.clone();
                    let transport = transport.clone();
                    let mut version = version.clone();
                    version.height = heads.latest().map_or(version.height, |head| head.parent.height);
                    jobs.spawn(async move {
                        if let Ok(Ok(stream)) = tokio::time::timeout(Duration::from_secs(6), TcpStream::connect(&address)).await {
                            if let Ok(addr) = stream.peer_addr() {
                                if !shared.peers.contains(addr) {
                                    register(stream, addr, true, false, &version, &transport, &shared).await;
                                }
                            }
                        }
                        Some(address)
                    });
                }
            }
        }
    }
    jobs.abort_all();
    while jobs.join_next().await.is_some() {}
    Ok(())
}

async fn accept(listener: &Option<TcpListener>) -> std::io::Result<(TcpStream, SocketAddr)> {
    match listener {
        Some(listener) => listener.accept().await,
        None => std::future::pending().await,
    }
}

async fn register<C: ChainConfig + 'static, X: WireExtension>(
    mut stream: TcpStream,
    addr: SocketAddr,
    outbound: bool,
    accept: bool,
    version: &LocalVersion,
    transport: &Transport,
    shared: &Shared<C, X>,
) {
    let Ok(Some(mode)) =
        handshake::exchange(&mut stream, outbound, version, &shared.peers, accept).await
    else {
        return;
    };
    let mut peer_addr = addr;
    if !outbound {
        peer_addr.set_port(mode.listen_port);
    }
    let public = if outbound {
        peers::is_public(addr)
    } else {
        handshake::probe(peer_addr, mode.key).await
    };
    if !public && !outbound {
        peer_addr = addr;
    }
    let registered = shared
        .peers
        .register(Peer::new(&mode, peer_addr, public, outbound), || {
            let mut bound = None;
            let result = transport.register_with(stream, |id| {
                shared.bind(id, Binding::new(shared, &mode));
                bound = Some(id);
            });
            if let Ok(connection) = result {
                let id = connection.id();
                return Some(id);
            }
            // A stopped transport can fail after binding but before publishing.
            if let Some(id) = bound {
                shared.remove_binding(id);
            }
            None
        });
    if let Some((id, previous)) = registered {
        for previous in previous {
            shared.close(previous);
        }
        sys::notice!("[P2P] connected {peer_addr}");
        if version.listen_port != 0 {
            shared.control(id, 18);
        }
    }
}
