//! Business bodies carried by an already-negotiated TCP session.

mod calls;
mod current;
pub(crate) use current::SYNC_SERVICE;
mod decode;
mod encode;
mod size;
mod status;
use decode::decode_budget;
use encode::encode;
pub use size::estimate_decode;
use size::estimate_encode;
use status::StatusFormat;

use std::fmt;

use node::network::{Answer, DedupKey, Message, MessageTypes, Notice, Priority, Query};
use std::sync::Arc;
pub(crate) type CallId = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Request {
    pub id: CallId,
    pub query: Query,
}

/// Only TCP sees the transport envelope. Notices and sealed answers remain shared.
pub(crate) enum WireMessage<C: MessageTypes + ?Sized> {
    Notice(Arc<Notice<C>>),
    Request(Request),
    Response(CallId, Arc<Answer<C>>),
    Error(CallId, node::network::Failure),
}
impl<C: MessageTypes + ?Sized> WireMessage<C> {
    pub fn priority(&self) -> Priority {
        match self {
            Self::Notice(n) => n.priority(),
            _ => Priority::Normal,
        }
    }
    pub fn dedup_key(&self) -> Option<DedupKey> {
        match self {
            Self::Notice(n) => n.dedup_key(),
            _ => None,
        }
    }
}
use node::network::{ExtensionId, NoExtension};
use sys::{errc, Ret};
mod session;

pub use session::{SessionCodec, WireProtocol};
use transport::MAX_FRAME_BYTES;
/// Extension kinds are negotiated per session. Kind numbers (101..=254)
/// and their payload encoding are part of the chain's network protocol.
pub trait WireExtension: node::network::ExtensionObject + Sized {
    const TYPES: &'static [(u8, ExtensionId)];
    /// Cheap length for admission before the codec worker serializes the body.
    fn encoded_len(&self) -> usize;
    fn encode(&self) -> sys::Bytes;
    fn decode(kind: u8, body: sys::Bytes) -> Ret<Self>;
}

impl WireExtension for NoExtension {
    const TYPES: &'static [(u8, ExtensionId)] = &[];
    fn encoded_len(&self) -> usize {
        match *self {}
    }
    fn encode(&self) -> sys::Bytes {
        match *self {}
    }
    fn decode(_: u8, _: sys::Bytes) -> Ret<Self> {
        Err(errc("p2p_extension", "extensions disabled"))
    }
}

use sys::Bytes;

/// Legacy has a dedicated zero ID for a single parent. Keep it inside the adapter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BlockReply {
    Parent,
    Range(CallId),
}

/// Unnumbered inbound queries are answered by kind. Never put these local IDs on the wire.
fn local_request(query: Query) -> Request {
    Request { id: 0, query }
}

mod blocks;
use blocks::{
    batch_end, batch_info, check_reply_budget, decode_blocks, decode_request, reply_number,
    request_fields,
};

/// Advertised in VERSION.custom_types. Only an intersection selects this format.
pub(crate) const STATUS: u8 = 255;
const STATUS_REQUEST: u8 = 1;
const STATUS_RESPONSE: u8 = 2;
/// Status and link control share reserved transport capacity.
pub const CONTROL_KINDS: &[u8] = &[STATUS_REQUEST, STATUS_RESPONSE, STATUS, 18, 19, 20, 22];
pub const HASHES_REQUEST: u8 = 3;
pub const HASHES_RESPONSE: u8 = 4;
pub const TX: u8 = 7;
pub const BLOCK: u8 = 8;
pub const GET_BLOCKS: u8 = 25;
pub const BLOCKS: u8 = 26;

pub const MAX_BLOCKS: usize = 10_000;
pub const MIN_BLOCK_REPLY_BYTES: usize = 64 * 1024;
pub const BLOCKS_HEADER_BYTES: usize = 44;

const MAX_BLOCK_REPLY_BYTES: usize = MAX_FRAME_BYTES - BLOCKS_HEADER_BYTES;
const MAX_HASHES: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedMessage {
    pub kind: u8,
    pub body: Bytes,
}

/// Wire bytes backing the message and number of top-level decoded objects.
/// The session applies its expansion limits before scheduling chain decoding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodeSize {
    pub sealed_bytes: usize,
    pub objects: usize,
    pub(super) batch: Option<BatchInfo>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BatchInfo {
    pub reply_to: BlockReply,
    pub start: u64,
    pub remote_tip: u64,
    pub count: usize,
}

#[derive(Debug)]
pub enum CodecError {
    UnsupportedKind(u8),
    UnsupportedExtension,
    InvalidLength,
    InvalidHeight,
    InvalidCount,
    InvalidBatchVersion,
    InvalidRange,
    RequestMismatch,
    FrameTooLarge,
    InsufficientBudget,
    Payload(sys::Error),
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedKind(kind) => write!(f, "unsupported message kind {kind}"),
            Self::UnsupportedExtension => f.write_str("unsupported extension"),
            Self::InvalidLength => f.write_str("invalid business body length"),
            Self::InvalidHeight => f.write_str("invalid height"),
            Self::InvalidCount => f.write_str("invalid object count"),
            Self::InvalidBatchVersion => f.write_str("unsupported Legacy batch header version"),
            Self::InvalidRange => f.write_str("invalid block range"),
            Self::RequestMismatch => f.write_str("batch does not match the request"),
            Self::FrameTooLarge => f.write_str("business body exceeds the frame limit"),
            Self::InsufficientBudget => f.write_str("insufficient block payload budget"),
            Self::Payload(err) => write!(f, "invalid sealed payload: {err}"),
        }
    }
}

impl std::error::Error for CodecError {}

pub use status::MAX_STATUS_LEN;
const HASH_REQUEST_LEN: usize = 9;
const HASH_RESPONSE_HEADER: usize = 8;

/// Payload budget after the fixed block batch header.
pub fn max_block_bytes(frame_bytes: usize) -> usize {
    frame_bytes
        .min(MAX_FRAME_BYTES)
        .saturating_sub(BLOCKS_HEADER_BYTES)
}

fn hash_response_count(body: &[u8]) -> Result<usize, CodecError> {
    let mut reader = BodyReader::new(body);
    let end = reader.u64()?;
    let count = reader.remaining.len() / 32;
    exact_len(reader.remaining, count * 32)?;
    check_hash_count(end, count)?;
    Ok(count)
}

fn exact_len(body: &[u8], len: usize) -> Result<(), CodecError> {
    if body.len() != len {
        return Err(CodecError::InvalidLength);
    }
    Ok(())
}

fn nonempty(body: &[u8]) -> Result<usize, CodecError> {
    if body.is_empty() {
        return Err(CodecError::InvalidLength);
    }
    Ok(body.len())
}

fn check_frame_len(len: usize) -> Result<(), CodecError> {
    if len > MAX_FRAME_BYTES {
        return Err(CodecError::FrameTooLarge);
    }
    Ok(())
}

fn check_hash_request(end: u64, limit: u16) -> Result<(), CodecError> {
    if end == 0 {
        return Err(CodecError::InvalidHeight);
    }
    if !(1..=MAX_HASHES).contains(&usize::from(limit)) {
        return Err(CodecError::InvalidCount);
    }
    Ok(())
}

fn check_hash_count(end: u64, count: usize) -> Result<(), CodecError> {
    if end == 0 {
        return Err(CodecError::InvalidHeight);
    }
    if !(1..=MAX_HASHES).contains(&count) || count as u64 > end {
        return Err(CodecError::InvalidCount);
    }
    Ok(())
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

struct BodyReader<'a> {
    remaining: &'a [u8],
}

impl<'a> BodyReader<'a> {
    fn new(body: &'a [u8]) -> Self {
        Self { remaining: body }
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N], CodecError> {
        let (field, remaining) = self
            .remaining
            .split_first_chunk()
            .ok_or(CodecError::InvalidLength)?;
        self.remaining = remaining;
        Ok(*field)
    }

    fn u64(&mut self) -> Result<u64, CodecError> {
        Ok(u64::from_be_bytes(self.take()?))
    }
}
