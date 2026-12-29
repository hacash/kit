//! Keep a deadline even when a sync source stalls and submits no more writes.

use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};

use crate::storage::Storage;
use sys::{errc, Ret};

pub(super) struct Worker {
    stop: mpsc::Sender<()>,
    task: Option<JoinHandle<()>>,
}

impl Worker {
    pub(super) fn start(storage: &Arc<dyn Storage>) -> Ret<Option<Self>> {
        let Some(interval) = storage.flush_interval() else {
            return Ok(None);
        };
        let storage = Arc::clone(storage);
        let (stop, rx) = mpsc::channel();
        let task = thread::Builder::new()
            .name("storage-flush".into())
            .spawn(move || loop {
                let stopping = !matches!(
                    rx.recv_timeout(interval),
                    Err(mpsc::RecvTimeoutError::Timeout)
                );
                // Also cover cancellation during boot, before a host exists.
                if let Err(error) = storage.flush() {
                    sys::notice!("[Storage] flush failed: {error}");
                    break;
                }
                if stopping {
                    break;
                }
            })
            .map_err(|error| errc("storage_flush_worker", error.to_string()))?;
        Ok(Some(Self {
            stop,
            task: Some(task),
        }))
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}
