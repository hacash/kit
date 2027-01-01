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

impl std::fmt::Display for RequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Transport(NetworkError::Disconnected) => "peer disconnected",
            Self::Transport(NetworkError::Undeliverable) => "request could not be delivered",
            Self::Remote(Failure::InvalidRequest) => "peer rejected invalid request",
            Self::Remote(Failure::Unknown(code)) => return write!(f, "peer returned error {code}"),
            Self::Remote(Failure::NotFound) => "peer did not find the requested data",
            Self::Remote(Failure::Pruned) => "peer has pruned the requested data",
            Self::Remote(Failure::Busy) => "peer busy",
            Self::Remote(Failure::BudgetTooSmall) => "response size limit too small",
            Self::Remote(Failure::BranchChanged) => "peer switched branches",
            Self::Remote(Failure::Unsupported) => "peer does not support this request",
        })
    }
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

#[cfg(test)]
mod display_tests {
    use super::*;

    #[test]
    fn request_failures_are_readable() {
        assert_eq!(
            RequestError::Remote(Failure::NotFound).to_string(),
            "peer did not find the requested data"
        );
        assert_eq!(
            RequestError::Remote(Failure::Unknown(77)).to_string(),
            "peer returned error 77"
        );
        assert_eq!(
            RequestError::Transport(NetworkError::Disconnected).to_string(),
            "peer disconnected"
        );
    }
}
