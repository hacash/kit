//! Per-connection pending replies. An unnumbered request cancelled after
//! encoding leaves only its matching key until a late reply drains it.
use super::{
    estimate_decode, BlockReply, CallId, CodecError, Query, Request, BLOCKS, HASHES_RESPONSE,
};
use futures::channel::oneshot;
use node::network::SendError;
use std::sync::{Arc, Mutex, Weak};

pub(crate) struct Calls<T> {
    state: Mutex<State<T>>,
    numbered_hashes: bool,
}
struct State<T> {
    next: Option<CallId>,
    entries: Vec<Entry<T>>,
}
struct Entry<T> {
    request: Request,
    sent: bool,
    deliver: Option<oneshot::Sender<T>>,
}

impl<T> Default for Calls<T> {
    fn default() -> Self {
        Self::new(false)
    }
}

/// The future holds this guard even before it is first polled.
pub(crate) struct Cancel<T>(Weak<Calls<T>>, CallId);
impl<T> Drop for Cancel<T> {
    fn drop(&mut self) {
        if let Some(calls) = self.0.upgrade() {
            let mut state = calls.state.lock().expect("TCP calls");
            if let Some(i) = state.entries.iter().position(|e| e.request.id == self.1) {
                let entry = &mut state.entries[i];
                let sender = entry.deliver.take();
                if calls.numbered_hashes
                    || !entry.sent
                    || matches!(entry.request.query, Query::Range { .. })
                {
                    state.entries.swap_remove(i);
                }
                // Dropping the sender can invoke an arbitrary executor's waker.
                drop(state);
                drop(sender);
            }
        }
    }
}

impl<T> Calls<T> {
    pub fn new(numbered: bool) -> Self {
        Self {
            state: Mutex::new(State {
                next: Some(1),
                entries: vec![],
            }),
            numbered_hashes: numbered,
        }
    }

    pub fn lookup_numbered(&self, id: CallId) -> Option<Request> {
        self.state
            .lock()
            .expect("TCP calls")
            .entries
            .iter()
            .find(|e| e.sent && e.request.id == id && e.deliver.is_some())
            .map(|e| e.request)
    }

    pub fn begin(
        self: &Arc<Self>,
        query: Query,
        deliver: oneshot::Sender<T>,
    ) -> Result<(Request, Cancel<T>), SendError> {
        let mut state = self.state.lock().expect("TCP calls");
        for entry in &state.entries {
            let ambiguous = match (entry.request.query, query) {
                (Query::Hashes { end: a, .. }, Query::Hashes { end: b, .. }) => a == b,
                _ => false,
            };
            if ambiguous && !self.numbered_hashes {
                return Err(if entry.deliver.is_none() {
                    SendError::Disconnected
                } else {
                    SendError::Full
                });
            }
        }
        if state.entries.len() >= 64 {
            return Err(if state.entries.iter().any(|e| e.deliver.is_none()) {
                SendError::Disconnected
            } else {
                SendError::Full
            });
        }
        let id = state.next.ok_or(SendError::Disconnected)?;
        state.next = id.checked_add(1);
        let request = Request { id, query };
        state.entries.push(Entry {
            request,
            sent: false,
            deliver: Some(deliver),
        });
        Ok((request, Cancel(Arc::downgrade(self), id)))
    }

    pub fn activate(&self, id: CallId) -> bool {
        let mut state = self.state.lock().expect("TCP calls");
        let Some(entry) = state.entries.iter_mut().find(|e| e.request.id == id) else {
            return false;
        };
        entry.sent = true;
        true
    }

    pub fn lookup(&self, kind: u8, body: &[u8]) -> Result<Option<Request>, CodecError> {
        let batch = estimate_decode(kind, body)?.batch;
        let mut state = self.state.lock().expect("TCP calls");
        let found = state.entries.iter().position(|e| {
            e.sent
                && match (kind, e.request.query) {
                    (HASHES_RESPONSE, Query::Hashes { end, .. }) => {
                        body.starts_with(&end.to_be_bytes())
                    }
                    (BLOCKS, Query::Range { .. }) => {
                        batch.is_some_and(|b| b.reply_to == BlockReply::Range(e.request.id))
                    }
                    _ => false,
                }
        });
        let Some(i) = found else { return Ok(None) };
        if state.entries[i].deliver.is_none() {
            state.entries.swap_remove(i);
            return Ok(None);
        }
        Ok(Some(state.entries[i].request))
    }

    pub fn take(&self, id: CallId) -> Option<oneshot::Sender<T>> {
        let mut state = self.state.lock().expect("TCP calls");
        let i = state
            .entries
            .iter()
            .position(|e| e.sent && e.request.id == id)?;
        state.entries.swap_remove(i).deliver
    }

    pub fn close(&self) {
        let mut state = self.state.lock().expect("TCP calls");
        state.next = None;
        let entries = std::mem::take(&mut state.entries);
        drop(state);
        drop(entries);
    }
}
