//! Reserve per-source and global capacity. Dropping a lease returns credits to the
//! matching peer lifetime.

use super::{Capacity, Inbox, InboxState, IngressError, MessageTypes, SourceId, Usage};

impl<C: MessageTypes + ?Sized> Drop for Capacity<C> {
    fn drop(&mut self) {
        if let Some(inbox) = self.inbox.upgrade() {
            let mut state = inbox.lock();
            state.usage.release(self.status, self.bytes);
            if let Some(source) = state.sources.get_mut(&self.source) {
                if self.lifetime == source.lifetime {
                    source.usage.release(self.status, self.bytes);
                }
            }
        }
    }
}

impl Usage {
    pub(super) fn reserve(&mut self, status: bool, bytes: usize) {
        if status {
            self.status += 1;
        } else {
            self.messages += 1;
            self.bytes += bytes;
        }
    }

    pub(super) fn release(&mut self, status: bool, bytes: usize) {
        if status {
            self.status -= 1;
        } else {
            self.messages -= 1;
            self.bytes -= bytes;
        }
    }
}

impl<C: MessageTypes + ?Sized> Inbox<C> {
    /// Reserve the reply before starting a request. A ready future, a
    /// reordered batch and the apply worker share this single reservation.
    pub(in crate::network) fn reserve_response(
        self: &std::sync::Arc<Self>,
        source: SourceId,
        bytes: usize,
    ) -> Result<Capacity<C>, IngressError> {
        let lifetime = self.reserve(
            &mut self.lock(),
            source,
            super::Priority::Normal,
            false,
            bytes,
        )?;
        Ok(Capacity {
            inbox: std::sync::Arc::downgrade(self),
            lifetime,
            source,
            bytes,
            status: false,
        })
    }

    pub(super) fn reserve(
        &self,
        state: &mut InboxState<C>,
        source: SourceId,
        priority: super::Priority,
        status: bool,
        bytes: usize,
    ) -> Result<u64, IngressError> {
        const STATUS_PER_SOURCE: usize = 4;
        // Low-priority traffic cannot occupy the final slot or byte reserve.
        let limit = |n: usize| {
            if priority == super::Priority::Low && n > 1 {
                n - (n / 4).max(1)
            } else {
                n
            }
        };
        if state.stopped {
            return Err(IngressError::Stopped);
        }
        let opts = self.options;
        let source = state
            .sources
            .get_mut(&source)
            .ok_or(IngressError::UnknownSource)?;
        let usage = &mut source.usage;
        if status {
            if usage.status >= STATUS_PER_SOURCE
                || state.usage.status >= opts.max_sources.saturating_mul(STATUS_PER_SOURCE)
            {
                return Err(IngressError::Full);
            }
        } else {
            if bytes > opts.max_message_bytes
                || bytes > limit(opts.max_source_inbound_bytes)
                || bytes > limit(opts.max_inbound_bytes)
            {
                return Err(IngressError::MessageTooLarge);
            }
            if usage.messages >= limit(opts.max_source_inbound_messages)
                || bytes > limit(opts.max_source_inbound_bytes).saturating_sub(usage.bytes)
                || state.usage.messages >= limit(opts.max_inbound_messages)
                || bytes > limit(opts.max_inbound_bytes).saturating_sub(state.usage.bytes)
            {
                return Err(IngressError::Full);
            }
        }
        state.usage.reserve(status, bytes);
        usage.reserve(status, bytes);
        Ok(source.lifetime)
    }
}
