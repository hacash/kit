//! Runtime and cooperative process shutdown owned by the application.

use std::future::Future;

use crate::config::RuntimeConfig;
use crate::shutdown::{Shutdown, ShutdownHandle};
use crate::ServiceTask;
use sys::{errc, Rerr, Ret};
use tokio::runtime::{Runtime, RuntimeFlavor};

pub struct App {
    runtime: Runtime,
    shutdown: Option<Shutdown>,
    handle: ShutdownHandle,
}

impl App {
    pub fn new(config: &RuntimeConfig) -> Ret<Self> {
        let runtime = crate::runtime::build(config)?;
        let shutdown = Shutdown::with_signals(&runtime)?;
        Ok(Self::with_shutdown(runtime, shutdown))
    }

    /// Take ownership of a host-provided multi-threaded runtime with I/O and
    /// timer drivers enabled. The host controls shutdown through `handle()`;
    /// process signal handlers are not installed. Drive the synchronous host
    /// lifecycle, including finish and drop, from outside the runtime.
    pub fn from_runtime(runtime: Runtime) -> Ret<Self> {
        if runtime.handle().runtime_flavor() != RuntimeFlavor::MultiThread {
            return Err(errc("app_runtime", "host runtime must be multi-threaded"));
        }
        Ok(Self::with_shutdown(runtime, Shutdown::new()))
    }

    fn with_shutdown(runtime: Runtime, shutdown: Shutdown) -> Self {
        let handle = shutdown.handle();
        Self {
            runtime,
            shutdown: Some(shutdown),
            handle,
        }
    }

    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    pub fn handle(&self) -> ShutdownHandle {
        self.handle.clone()
    }

    /// Prepare a service within the app's runtime, then supervise its execution.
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
        let future = {
            let _enter = self.runtime.enter();
            prepare(handle.clone())?
        };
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
