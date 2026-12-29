//! Allocate the mount, expose its sender and join all socket tasks on shutdown.

use super::{
    Budget, ConfigError, ControlBudget, Inbound, Ingress, SessionTasks, Shared, Transport,
    TransportConfig, TransportSender,
};
use crate::frame::{FRAME_HEADER_SIZE, MAX_FRAME_BYTES};
use futures::StreamExt;
use runtime::{JoinError, Runtime, Semaphore};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

impl Transport {
    /// A runtime must be supplied explicitly.
    ///
    /// ```compile_fail,E0061
    /// transport::Transport::new(transport::TransportConfig::default());
    /// ```
    pub fn new(runtime: Runtime, config: TransportConfig) -> Result<(Self, Inbound), ConfigError> {
        Self::with_control_frames(runtime, config, &[], 0)
    }

    /// Reserve a small independent budget for application-selected frame kinds.
    /// Frame delivery and writes remain FIFO. A control frame above the given
    /// size uses the ordinary budget.
    pub fn with_control_frames(
        runtime: Runtime,
        config: TransportConfig,
        kinds: &'static [u8],
        max_body_bytes: usize,
    ) -> Result<(Self, Inbound), ConfigError> {
        config.validate()?;
        let control_frames = if kinds.is_empty() {
            0
        } else {
            config
                .max_connections
                .checked_mul(ControlBudget::FRAMES_PER_PEER)
                .ok_or(ConfigError("control_frames"))?
        };
        let control_bytes = max_body_bytes
            .checked_add(FRAME_HEADER_SIZE)
            .and_then(|bytes| control_frames.checked_mul(bytes))
            .filter(|&bytes| bytes <= Semaphore::MAX_PERMITS && max_body_bytes <= MAX_FRAME_BYTES)
            .ok_or(ConfigError("control_bytes"))?;
        let (events, receiver) = async_channel::unbounded();
        let ingress = Ingress {
            events,
            budget: Budget::new(config.inbound_frames, config.inbound_bytes),
            control: Budget::new(control_frames, control_bytes),
        };
        let slots = Semaphore::new(config.max_connections);
        let state = Arc::new(Shared {
            outbound: Budget::new(config.outbound_frames, config.outbound_bytes),
            control: ControlBudget {
                kinds,
                max_body_bytes,
                outbound: Budget::new(control_frames, control_bytes),
            },
            config,
            connections: RwLock::new(HashMap::new()),
            stopping: super::Stop::new(),
        });
        Ok((
            Self {
                runtime,
                state,
                ingress,
                slots,
                tasks: Mutex::new(SessionTasks::default()),
            },
            Inbound { receiver },
        ))
    }

    pub fn sender(&self) -> TransportSender {
        TransportSender {
            state: self.state.clone(),
        }
    }

    /// Stop and join every session belonging to this mount.
    pub async fn shutdown(mut self) -> Result<(), JoinError> {
        self.state.stopping.close();
        let tasks = self.tasks.get_mut().expect("transport tasks");
        while let Some(result) = tasks.tasks.next().await {
            tasks.record(result);
        }
        tasks.first_error.take().map_or(Ok(()), Err)
    }
}

impl Drop for Transport {
    fn drop(&mut self) {
        self.state.stopping.close();
        for task in self.tasks.get_mut().expect("transport tasks").tasks.iter() {
            task.abort();
        }
    }
}
