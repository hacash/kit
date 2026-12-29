use event_listener::Event;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Clone, Debug)]
pub struct Semaphore(Arc<Capacity>);

#[derive(Debug)]
struct Capacity {
    total: usize,
    available: AtomicUsize,
    changed: Event,
    queue: async_lock::Mutex<()>,
}

#[derive(Debug)]
pub struct Permit {
    capacity: Arc<Capacity>,
    count: usize,
}

impl Semaphore {
    pub const MAX_PERMITS: usize = usize::MAX >> 3;

    pub fn new(total: usize) -> Self {
        assert!(total <= Self::MAX_PERMITS);
        Self(Arc::new(Capacity {
            total,
            available: AtomicUsize::new(total),
            changed: Event::new(),
            queue: async_lock::Mutex::new(()),
        }))
    }

    pub fn try_acquire(&self, count: usize) -> Option<Permit> {
        self.0
            .available
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                n.checked_sub(count)
            })
            .ok()?;
        Some(Permit {
            capacity: self.0.clone(),
            count,
        })
    }

    pub async fn acquire(&self, count: usize) -> Permit {
        assert!(count <= self.0.total);
        // Only the head waiter competes for returned capacity. Subscribe before
        // checking the counter so a concurrent release cannot be missed.
        let _turn = self.0.queue.lock().await;
        loop {
            let changed = self.0.changed.listen();
            if let Some(permit) = self.try_acquire(count) {
                return permit;
            }
            changed.await;
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.capacity
            .available
            .fetch_add(self.count, Ordering::Release);
        self.capacity.changed.notify(1);
    }
}
