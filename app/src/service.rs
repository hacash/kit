use std::future::Future;

use sys::{errf, Error, Rerr};
use tokio::{runtime::Runtime, task::JoinHandle};

use crate::shutdown::ShutdownHandle;

/// Owns a supervised service. Request shutdown through the application and
/// join the task to let its cooperative cleanup finish. Dropping this handle
/// without joining cancels the task.
#[must_use = "join the service after requesting shutdown"]
pub struct ServiceTask(JoinHandle<Rerr>);

impl ServiceTask {
    pub(crate) fn start(
        runtime: &Runtime,
        component: &'static str,
        handle: ShutdownHandle,
        future: impl Future<Output = Rerr> + Send + 'static,
    ) -> Self {
        let service = handle.clone();
        Self(spawn_supervised(
            runtime,
            component,
            handle,
            errf!("service task terminated unexpectedly"),
            async move {
                future.await?;
                if !service.is_stopping() {
                    return Err(errf!("service stopped unexpectedly"));
                }
                Ok(())
            },
        ))
    }

    pub async fn join(mut self) -> Rerr {
        (&mut self.0)
            .await
            .map_err(|error| errf!("service monitor failed: {error}"))?
    }
}

impl Drop for ServiceTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) fn spawn_supervised(
    runtime: &Runtime,
    component: &'static str,
    handle: ShutdownHandle,
    termination_error: Error,
    future: impl Future<Output = Rerr> + Send + 'static,
) -> JoinHandle<Rerr> {
    // Capture the guard before spawning so cancellation before the first poll
    // also reports a failure and wakes the host.
    let completion = ServiceCompletion {
        handle: handle.clone(),
        component,
        termination_error: Some(termination_error),
    };
    runtime.spawn(async move {
        let result = future.await;
        if let Err(error) = &result {
            handle.report_failure(component, error.clone());
        }
        completion.complete();
        result
    })
}

struct ServiceCompletion {
    handle: ShutdownHandle,
    component: &'static str,
    termination_error: Option<Error>,
}

impl ServiceCompletion {
    fn complete(mut self) {
        self.termination_error = None;
    }
}

impl Drop for ServiceCompletion {
    fn drop(&mut self) {
        if let Some(error) = self.termination_error.take() {
            self.handle.report_failure(self.component, error);
        }
    }
}
