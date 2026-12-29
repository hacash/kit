//! Thread-safe callbacks transfer work to the serial owner of the chain state.
//! Capacity is held until completion, even across out-of-order range buffering.
use super::*;
use crate::network::NodeHandler;

impl<C: MessageTypes + ?Sized> Clone for NetworkIngress<C> {
    fn clone(&self) -> Self {
        Self {
            inbox: self.inbox.clone(),
        }
    }
}

impl<C: MessageTypes + ?Sized> NetworkIngress<C> {
    pub(in crate::network) fn new(inbox: Arc<Inbox<C>>) -> Self {
        Self { inbox }
    }
    pub fn stop_admission(&self) {
        self.inbox.stop_admission();
    }
}

impl<C: MessageTypes + ?Sized> NodeHandler<C> for NetworkIngress<C> {
    fn on_connected(
        &self,
        source: SourceId,
        mut caps: PeerCapabilities,
    ) -> Result<(), IngressError> {
        caps.history = caps.history.filter(|h| {
            h.max_hashes > 0
                && h.max_blocks > 0
                && h.max_inflight > 0
                && h.max_reply_bytes > 0
                && h.min_reply_bytes <= h.max_reply_bytes
        });
        let mut state = self.inbox.lock();
        if state.stopped {
            return Err(IngressError::Stopped);
        }
        if state.sources.contains_key(&source) {
            return Ok(());
        }
        if state.sources.len() >= self.inbox.options.max_sources {
            return Err(IngressError::Full);
        }
        let lifetime = state.next_lifetime;
        state.next_lifetime = lifetime.checked_add(1).ok_or(IngressError::Stopped)?;
        let active = Arc::new(AtomicBool::new(true));
        state.sources.insert(
            source,
            Source {
                active: active.clone(),
                lifetime,
                usage: Usage::default(),
            },
        );
        state.waiting.insert(source, Instant::now());
        state.queue.push_back(Work::Open(source, caps, active));
        drop(state);
        self.inbox.ready.notify_one();
        Ok(())
    }

    fn on_disconnected(&self, source: SourceId) {
        let _ = self.inbox.retire(source);
    }

    fn on_notice(
        &self,
        source: SourceId,
        notice: Arc<Notice<C>>,
        lease: Option<&IngressLease>,
    ) -> Result<(), IngressError> {
        self.admit(source, Incoming::Notice(notice), lease)
            .map_err(|(error, _)| error)
    }

    fn on_request(
        &self,
        source: SourceId,
        query: Query,
        reply: ReplyOnce<C>,
        lease: Option<&IngressLease>,
    ) -> Result<(), (IngressError, ReplyOnce<C>)> {
        self.admit(source, Incoming::Request(query, reply), lease)
            .map_err(|(error, message)| {
                let Incoming::Request(_, reply) = message else {
                    unreachable!()
                };
                (error, reply)
            })
    }
}

impl<C: MessageTypes + ?Sized> NetworkIngress<C> {
    fn admit(
        &self,
        source: SourceId,
        message: Incoming<C>,
        lease: Option<&IngressLease>,
    ) -> Result<(), (IngressError, Incoming<C>)> {
        let priority = message.priority();
        let (bytes, status, tx) = match &message {
            Incoming::Notice(n) => (
                n.retained_size(),
                matches!(**n, Notice::Status(_)),
                matches!(**n, Notice::Tx(_)),
            ),
            Incoming::Request(..) => (0, false, false),
        };
        let mut state = self.inbox.lock();
        if state.stopped {
            return Err((IngressError::Stopped, message));
        }
        // Gate by arrival order, before scheduling or reserving any credits.
        if let Some(start) = state.waiting.get(&source) {
            if !status || start.elapsed() >= self.inbox.options.status_timeout {
                return Ok(());
            }
        }
        if tx && bytes > self.inbox.max_tx_bytes {
            return Err((IngressError::MessageTooLarge, message));
        }
        let lifetime = match self
            .inbox
            .reserve(&mut state, source, priority, status, bytes)
        {
            Ok(lifetime) => lifetime,
            Err(error) => return Err((error, message)),
        };
        if status {
            state.waiting.remove(&source);
        }
        state.queue.push_back(Work::Message(
            source,
            Inbound {
                message,
                _lease: lease.cloned(),
                _capacity: Capacity {
                    inbox: Arc::downgrade(&self.inbox),
                    source,
                    lifetime,
                    bytes,
                    status,
                },
            },
        ));
        drop(state);
        self.inbox.ready.notify_one();
        Ok(())
    }
}
