//! Runtime and cooperative process shutdown owned by the application.

use std::future::Future;

use crate::shutdown::{Shutdown, ShutdownHandle};
use crate::ServiceTask;
use runtime::Runtime;
use sys::{errc, Rerr, Ret};

pub struct App {
    runtime: Runtime,
    shutdown: Option<Shutdown>,
    handle: ShutdownHandle,
    #[cfg(feature = "http")]
    http: Option<std::sync::Arc<dyn server::http::Server>>,
}

impl App {
    /// The caller supplies the execution, timer and network drivers.
    ///
    /// ```compile_fail,E0061
    /// app::App::new();
    /// ```
    pub fn new(runtime: Runtime) -> Self {
        let shutdown = Shutdown::new();
        let handle = shutdown.handle();
        Self {
            runtime,
            shutdown: Some(shutdown),
            handle,
            #[cfg(feature = "http")]
            http: None,
        }
    }

    #[cfg(feature = "http")]
    pub fn with_http(mut self, server: std::sync::Arc<dyn server::http::Server>) -> Self {
        self.http = Some(server);
        self
    }

    #[cfg(feature = "http")]
    pub fn http(&self) -> Ret<std::sync::Arc<dyn server::http::Server>> {
        self.http
            .clone()
            .ok_or_else(|| errc("app_http", "HTTP server required"))
    }

    /// Supervise a shutdown source supplied by the host.
    pub fn listen_for_stop(
        &mut self,
        signal: impl Future<Output = std::io::Result<()>> + Send + 'static,
    ) -> sys::Rerr {
        self.shutdown
            .as_mut()
            .ok_or_else(|| errc("app_shutdown", "application already finished"))?
            .start_signal_listener(&self.runtime, signal)
    }

    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    pub fn handle(&self) -> ShutdownHandle {
        self.handle.clone()
    }

    /// Prepare a service on the calling thread, then supervise it on the host runtime.
    /// Startup errors are returned directly to the caller.
    pub fn start_service<F>(
        &self,
        component: &'static str,
        prepare: impl FnOnce(ShutdownHandle) -> Ret<F>,
    ) -> Ret<ServiceTask>
    where
        F: Future<Output = Rerr> + Send + 'static,
    {
        let handle = self.handle();
        let future = prepare(handle.clone())?;
        Ok(ServiceTask::start(&self.runtime, component, handle, future))
    }

    pub fn finish(&mut self) -> Rerr {
        match self.shutdown.take() {
            Some(shutdown) => shutdown.finish(&self.runtime),
            None => Ok(()),
        }
    }
}

impl Drop for App {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}
