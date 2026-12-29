//! Observe state generations without keeping a database or its snapshots alive.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(crate) const LONG_HOLD: Duration = Duration::from_secs(30);
const REPORT_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(super) struct Pins {
    live: BTreeMap<Instant, usize>,
    last_report: Option<Instant>,
}

impl Pins {
    fn register(&mut self, now: Instant) -> Option<Duration> {
        // The current published generation normally lives until the next write.
        // Only flag a reader that has survived at least one newer generation.
        let oldest = self.live.first_key_value().map(|(&t, _)| t);
        let has_newer = self.live.len() > 1;
        *self.live.entry(now).or_default() += 1;
        let age = now.saturating_duration_since(oldest?);
        if !has_newer
            || age < LONG_HOLD
            || self
                .last_report
                .is_some_and(|t| now.saturating_duration_since(t) < REPORT_INTERVAL)
        {
            return None;
        }
        self.last_report = Some(now);
        Some(age)
    }
}

pub(super) struct Pin {
    pins: Arc<Mutex<Pins>>,
    start: Instant,
}

impl Pin {
    pub(super) fn new(pins: &Arc<Mutex<Pins>>) -> Self {
        let start = Instant::now();
        let report = pins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .register(start);
        if let Some(age) = report {
            sys::notice!("[Snapshot] oldest pinned state age_ms={}", age.as_millis());
        }
        Self {
            pins: Arc::clone(pins),
            start,
        }
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        let mut state = self.pins.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = state.live.get_mut(&self.start) {
            *count -= 1;
            if *count == 0 {
                state.live.remove(&self.start);
            }
        }
    }
}
