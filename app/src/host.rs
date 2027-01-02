//! Optional typed full-node assembly. The caller supplies chain and pool
//! policies; the host owns preparation, readiness and reverse-order shutdown.
//! Drive these synchronous methods outside the runtime.

use std::collections::VecDeque;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::Arc;

use crate::shutdown::{ShutdownHandle, StopReason};
use crate::{App, ServiceTask};
use chain::indexer::{BoxIndexer, IndexService, PreparedIndex};
use chain::{Chain, ChainConfig};
use node::transactions::NodeTransactions;
use node::{LocalChain, Node, NodeConfig};
use sys::{errc, Rerr, Ret};

pub type IndexFactory<C> = Box<dyn FnOnce() -> Ret<BoxIndexer<C>>>;
type Service =
    Box<dyn FnOnce(ShutdownHandle) -> Ret<Pin<Box<dyn Future<Output = Rerr> + Send>>> + Send>;

/// Storage and peer configuration are validated before acquiring a database
/// lock. Service bits describe extra, chain-specific relay capabilities.
pub struct Plan<'a, C: ChainConfig> {
    pub storage: &'a db::StoragePlan,
    pub network: hacash_net::ValidatedConfig,
    pub service_bits: u64,
    pub indexer: Option<IndexFactory<C>>,
}

impl<C: ChainConfig + 'static> Plan<'_, C> {
    /// The chain factory owns the typed consensus selection. The final factory
    /// returns the network-facing components and any chain-specific handles.
    pub fn open<N, P, T>(
        self,
        app: App,
        recover: impl FnOnce(&dyn engine::storage::BootStore, &ShutdownHandle) -> Ret<Chain<C>>,
        pool: impl FnOnce() -> Ret<P>,
        assemble: impl FnOnce(
            Chain<C>,
            P,
            bool,
            &ShutdownHandle,
        ) -> Ret<(Arc<Node<N>>, Arc<NodeTransactions<C>>, T)>,
    ) -> Ret<(Prepared<C, N>, T)>
    where
        N: NodeConfig<Chain = LocalChain<C>> + 'static,
    {
        let stop = app.handle();
        let result = catch_unwind(AssertUnwindSafe(|| {
            check_running(&stop)?;
            self.storage.validate(true)?;
            let network = self.network.resolve()?;
            check_running(&stop)?;
            let store = if self.indexer.is_some() {
                self.storage.open_for_indexer()?
            } else {
                self.storage.open()?
            };
            check_running(&stop)?;
            let chain = recover(store.as_ref(), &stop)?;
            check_running(&stop)?;
            let index = self
                .indexer
                .map(|factory| {
                    IndexService::prepare(chain.reader(), factory()?, &|| stop.is_stopping())?
                        .ok_or_else(cancelled)
                })
                .transpose()?;
            check_running(&stop)?;
            let pool = pool()?;
            check_running(&stop)?;
            let (node, transactions, extra) = assemble(chain, pool, network.is_some(), &stop)?;
            check_running(&stop)?;
            let failure = stop.clone();
            let network = network
                .map(|plan| {
                    plan.prepare(
                        node.clone(),
                        transactions.clone(),
                        self.service_bits,
                        move |error| failure.report_failure("p2p", error),
                    )
                })
                .transpose()?;
            check_running(&stop)?;
            Ok((
                Prepared {
                    app,
                    index,
                    network,
                    node,
                    transactions,
                    services: VecDeque::new(),
                },
                extra,
            ))
        }));
        report_start(result, &stop).ok_or_else(|| startup_error(&stop))
    }
}

/// Optional synchronous extensions. Use add_service for ordinary supervised
/// async servers. Host callbacks are only required for ordering-sensitive
/// components that interact with the started network or own other workers.
pub trait Extensions<C: ChainConfig + 'static> {
    fn indexed(&mut self, _app: &App) -> Rerr {
        Ok(())
    }
    fn connected(&mut self, _app: &App, _network: Option<&hacash_net::Service<C>>) -> Rerr {
        Ok(())
    }
    fn ready(
        &self,
        _network: Option<&hacash_net::Service<C>>,
        _index: bool,
        _external: bool,
    ) -> Rerr {
        Ok(())
    }
    fn stop(&mut self) {}
    /// Release resources acquired by connected(), before generic services.
    fn join(&mut self, _app: &App) {}
    /// Release resources acquired by indexed(), after networking and maintenance.
    fn join_indexed(&mut self, _app: &App) {}
    fn stopped(&mut self) {}
}

impl<C: ChainConfig + 'static> Extensions<C> for () {}

pub struct Prepared<C, N>
where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C>> + 'static,
{
    node: Arc<Node<N>>,
    transactions: Arc<NodeTransactions<C>>,
    index: Option<PreparedIndex<C>>,
    network: Option<hacash_net::Prepared<C, N>>,
    services: VecDeque<Service>,
    app: App,
}

impl<C, N> Prepared<C, N>
where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C>> + 'static,
{
    pub fn node(&self) -> &Arc<Node<N>> {
        &self.node
    }
    pub fn transactions(&self) -> &Arc<NodeTransactions<C>> {
        &self.transactions
    }
    pub fn network(&self) -> Option<&hacash_net::Prepared<C, N>> {
        self.network.as_ref()
    }
    #[cfg(feature = "http")]
    pub fn http(&self) -> Ret<Arc<dyn server::http::Server>> {
        self.app.http()
    }
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        self.app.handle()
    }
    pub fn add_service<F>(
        &mut self,
        service: impl FnOnce(ShutdownHandle) -> Ret<F> + Send + 'static,
    ) where
        F: Future<Output = Rerr> + Send + 'static,
    {
        self.services
            .push_back(Box::new(move |stop| Ok(Box::pin(service(stop)?))));
    }

    pub fn start(self) -> Ret<Running<C, N>> {
        self.start_with(())
    }

    pub fn start_with<X: Extensions<C>>(self, extensions: X) -> Ret<Running<C, N, X>> {
        let handle = self.shutdown_handle();
        let mut running = Running {
            handle: handle.clone(),
            host: Some(self),
            extensions,
            index: None,
            maintenance: None,
            network: None,
            external: Vec::new(),
        };
        let result = catch_unwind(AssertUnwindSafe(|| running.launch()));
        if report_start(result, &handle).is_some() {
            return Ok(running);
        }
        running.shutdown()?;
        Err(cancelled())
    }
}

impl<C, N> Drop for Prepared<C, N>
where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C>> + 'static,
{
    fn drop(&mut self) {
        self.shutdown_handle().request_stop();
        while let Some(pending) = self.services.pop_back() {
            drop(pending);
        }
    }
}

/// Always owns every worker started so far, including during partial startup.
pub struct Running<C, N, X = ()>
where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C>> + 'static,
    X: Extensions<C>,
{
    handle: ShutdownHandle,
    host: Option<Prepared<C, N>>,
    extensions: X,
    index: Option<IndexService>,
    maintenance: Option<node::MaintenanceService>,
    network: Option<hacash_net::Service<C>>,
    external: Vec<ServiceTask>,
}

impl<C, N, X> Running<C, N, X>
where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C>> + 'static,
    X: Extensions<C>,
{
    fn launch(&mut self) -> Rerr {
        let host = self.host.as_mut().expect("prepared host");
        let handle = &self.handle;
        check_running(handle)?;
        if let Some(prepared) = host.index.take() {
            let failure = handle.clone();
            let index = prepared.start(move |error| failure.report_failure("indexer", error))?;
            if !self
                .index
                .insert(index)
                .wait_ready(|| handle.is_stopping())?
            {
                check_running(handle)?;
                return Err(sys::errf!("indexer stopped before becoming ready"));
            }
        }
        check_running(handle)?;
        self.extensions.indexed(&host.app)?;
        check_running(handle)?;
        self.maintenance = host.node.start_maintenance()?;
        check_running(handle)?;
        if let Some(network) = host.network.take() {
            self.network = Some(
                host.app
                    .runtime()
                    .block_on(network.start(host.app.runtime().clone()))?,
            );
        }
        loop {
            check_running(handle)?;
            let Some(service) = host.services.pop_front() else {
                break;
            };
            self.external
                .push(host.app.start_service("service", service)?);
        }
        self.extensions
            .connected(&host.app, self.network.as_ref())?;
        check_running(handle)?;
        host.node.status()?;
        self.extensions.ready(
            self.network.as_ref(),
            self.index.is_some(),
            !self.external.is_empty(),
        )?;
        check_running(handle)
    }

    pub fn network(&self) -> Option<&hacash_net::Service<C>> {
        self.network.as_ref()
    }
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        self.handle.clone()
    }
    pub fn wait(mut self) -> Rerr {
        self.handle.wait();
        self.finish()
    }
    pub fn shutdown(mut self) -> Rerr {
        self.finish()
    }

    fn finish(&mut self) -> Rerr {
        let Some(mut host) = self.host.take() else {
            return Ok(());
        };
        let handle = &self.handle;
        handle.request_stop();
        if failed(handle) {
            if let Some(index) = &self.index {
                index.stop();
            }
        }
        self.extensions.stop();
        if let Some(network) = &self.network {
            network.stop();
        }
        if let Some(maintenance) = &self.maintenance {
            maintenance.stop();
        }
        while let Some(pending) = host.services.pop_back() {
            drop(pending);
        }
        self.extensions.join(&host.app);
        let runtime = host.app.runtime();
        while let Some(task) = self.external.pop() {
            report_cleanup(handle, "service shutdown", runtime.block_on(task.join()));
        }
        if let Some(network) = self.network.take() {
            report_cleanup(handle, "p2p shutdown", runtime.block_on(network.shutdown()));
        }
        if let Some(maintenance) = self.maintenance.take() {
            report_cleanup(handle, "node maintenance shutdown", maintenance.join());
        }
        self.extensions.join_indexed(&host.app);
        handle.wait_for_work();
        report_cleanup(handle, "storage flush", host.node.flush());
        if let Some(index) = self.index.take() {
            let result = if failed(handle) {
                index.join()
            } else {
                index.drain_and_join()
            };
            report_cleanup(handle, "indexer shutdown", result);
        }
        let result = host.app.finish();
        drop(host);
        self.extensions.stopped();
        result
    }
}

impl<C, N, X> Drop for Running<C, N, X>
where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C>> + 'static,
    X: Extensions<C>,
{
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

fn cancelled() -> sys::Error {
    errc("host_start_cancelled", "startup cancelled")
}

pub fn check_running(handle: &ShutdownHandle) -> Rerr {
    if handle.is_stopping() {
        return Err(cancelled());
    }
    Ok(())
}

fn startup_error(handle: &ShutdownHandle) -> sys::Error {
    handle
        .reason()
        .and_then(|reason| reason.result().err())
        .unwrap_or_else(cancelled)
}

pub fn report_start<T>(result: std::thread::Result<Ret<T>>, handle: &ShutdownHandle) -> Option<T> {
    match result {
        Ok(Ok(value)) => return Some(value),
        Ok(Err(error))
            if handle.is_stopping()
                && (error.is("host_start_cancelled") || error.is("chain_boot_cancelled")) => {}
        Ok(Err(_)) if failed(handle) => {}
        Ok(Err(error)) => handle.report_failure("startup", error),
        Err(_) => handle.report_failure("startup", sys::errf!("startup panicked")),
    }
    None
}
fn failed(handle: &ShutdownHandle) -> bool {
    matches!(handle.reason(), Some(StopReason::BackgroundFailure { .. }))
}
pub fn report_cleanup(handle: &ShutdownHandle, component: &'static str, result: Rerr) {
    if let Err(error) = result {
        if !failed(handle) {
            handle.report_failure(component, error);
        }
    }
}
