//! Start bounded codec workers and stop or join them as a group.

use super::decode::decode;
use super::encode::encode;
use super::queue::DecodeQueue;
use super::Shared;
use crate::WireExtension;
use chain::ChainConfig;
use node::network::NodeHandler;
use node::LocalChain;
use runtime::{JoinError, Runtime};
use std::sync::Arc;
use std::{io, thread};

pub(crate) struct StopWorkers<C: ChainConfig + 'static, X: WireExtension> {
    shared: Arc<Shared<C, X>>,
    decode: Arc<DecodeQueue<C, X>>,
    workers: Vec<thread::JoinHandle<()>>,
}

impl<C: ChainConfig + 'static, X: WireExtension> StopWorkers<C, X> {
    pub(crate) fn worker_exited(&self) -> bool {
        self.workers.iter().any(thread::JoinHandle::is_finished)
    }

    pub(crate) async fn join(mut self, runtime: &Runtime) -> Result<(), JoinError> {
        self.stop();
        let workers = std::mem::take(&mut self.workers);
        runtime
            .spawn_blocking(move || {
                let mut panicked = false;
                for worker in workers {
                    panicked |= worker.join().is_err();
                }
                assert!(!panicked, "P2P codec worker panicked");
            })
            .await
    }

    fn stop(&self) {
        self.decode.stop();
        self.shared.encode.stop();
    }
}

impl<C: ChainConfig + 'static, X: WireExtension> Drop for StopWorkers<C, X> {
    fn drop(&mut self) {
        self.stop();
    }
}

pub(crate) fn start<C: ChainConfig + 'static, X: WireExtension>(
    shared: Arc<Shared<C, X>>,
    ingress: Arc<dyn NodeHandler<LocalChain<C, X>>>,
) -> Result<(Arc<DecodeQueue<C, X>>, StopWorkers<C, X>), (io::Error, StopWorkers<C, X>)> {
    let workers = thread::available_parallelism().map_or(2, |limit| limit.get().clamp(2, 4));
    let queue = Arc::new(DecodeQueue::default());
    let mut stop = StopWorkers {
        shared: shared.clone(),
        decode: queue.clone(),
        workers: Vec::new(),
    };
    for index in 0..workers {
        let queue = queue.clone();
        let shared = shared.clone();
        let ingress = ingress.clone();
        let worker = match thread::Builder::new()
            .name(format!("p2p-decode-{index}"))
            .spawn(move || {
                while let Some(job) = queue.next() {
                    let id = job.id;
                    let retry = decode(&shared, ingress.as_ref(), job);
                    if retry.is_some() {
                        thread::sleep(std::time::Duration::from_millis(5));
                    }
                    queue.completed(id, retry);
                }
            }) {
            Ok(worker) => worker,
            Err(error) => return Err((error, stop)),
        };
        stop.workers.push(worker);
    }
    let worker = match thread::Builder::new()
        .name("p2p-encode".to_owned())
        .spawn(move || {
            while let Some(job) = shared.encode.next() {
                encode(&shared, job);
            }
        }) {
        Ok(worker) => worker,
        Err(error) => return Err((error, stop)),
    };
    stop.workers.push(worker);
    Ok((queue, stop))
}
