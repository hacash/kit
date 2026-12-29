//! A call has two independent ends. Only the adapter knows how to match them.
use std::{future::Future, pin::Pin, sync::Arc};

use super::{Answer, Failure, IngressLease, MessageTypes, SendError};

/// A remote business rejection can be encoded in a reply. A transport
/// failure is local to this request and never travels as an ErrorResponse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestError {
    Remote(Failure),
    Transport(NetworkError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetworkError {
    /// The session owning this call ended.
    Disconnected,
    /// The adapter lost this call while its session was still active.
    Undeliverable,
}

/// The adapter owns cancellation and any resources held while the call is live.
pub type Pending<C> = Pin<Box<dyn Future<Output = Result<Response<C>, RequestError>> + Send>>;

/// An incoming answer retains its transport credits until the consumer is done.
pub struct Response<C: MessageTypes + ?Sized> {
    pub answer: Arc<Answer<C>>,
    // The adapter hands over the decoded response before router and apply queues.
    pub(crate) received_at: u64,
    _lease: Option<IngressLease>,
}
impl<C: MessageTypes + ?Sized> Response<C> {
    pub fn new(answer: Arc<Answer<C>>, lease: Option<IngressLease>) -> Self {
        Self {
            answer,
            received_at: crate::unix_now(),
            _lease: lease,
        }
    }
}

type SendReply<C> = dyn FnMut(Result<Arc<Answer<C>>, Failure>) -> Result<(), SendError> + Send;

/// Bound to the original requester by its adapter. Success consumes the handle.
/// No response was accepted on error, so the caller may retry the same value.
pub struct ReplyOnce<C: MessageTypes + ?Sized>(Box<SendReply<C>>);

impl<C: MessageTypes + ?Sized> ReplyOnce<C> {
    pub fn new(
        send: impl FnMut(Result<Arc<Answer<C>>, Failure>) -> Result<(), SendError> + Send + 'static,
    ) -> Self {
        Self(Box::new(send))
    }
    pub fn send(
        mut self,
        result: Result<Arc<Answer<C>>, Failure>,
    ) -> Result<(), (SendError, Self)> {
        (self.0)(result).map_err(|error| (error, self))
    }
}

impl<C: MessageTypes + ?Sized> std::fmt::Debug for ReplyOnce<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplyOnce")
    }
}
