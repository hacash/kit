//! Business bodies carried by an already-negotiated TCP session.

use std::fmt;
use std::num::NonZeroU64;

use crate::WireExtension;
use chain::{ChainCodec, ChainConfig, ParentBind};
use field::Hash;
use node::network::{BlockReply, BlockRequest, NodeMessage};
use node::LocalChain;
use p2p::MAX_FRAME_BYTES;
use sys::Bytes;

pub const STATUS_REQUEST: u8 = 1;
pub const STATUS_RESPONSE: u8 = 2;
pub const HASHES_REQUEST: u8 = 3;
pub const HASHES_RESPONSE: u8 = 4;
pub const TX: u8 = 7;
pub const BLOCK: u8 = 8;
pub const GET_BLOCKS: u8 = 25;
pub const BLOCKS: u8 = 26;

pub const MAX_BLOCKS: usize = 10_000;
pub const LEGACY_MIN_BLOCK_BYTES: usize = 64 * 1024;
pub const LEGACY_BLOCKS_HEADER: usize = 44;

const LEGACY_MAX_BLOCK_BYTES: usize = MAX_FRAME_BYTES - LEGACY_BLOCKS_HEADER;
const LEGACY_STATUS_FIELDS: [u8; 9] = [1, 2, 0, 12, 0, 1, 0, 0, 0];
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
    pub batch: Option<BatchInfo>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchInfo {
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

const STATUS_LEN: usize = 78;
pub(crate) const MAX_STATUS_LEN: usize = STATUS_LEN + 4;
const HASH_REQUEST_LEN: usize = 9;
const HASH_RESPONSE_HEADER: usize = 8;

/// Payload budget after the fixed block batch header.
pub fn max_block_bytes(frame_bytes: usize) -> usize {
    frame_bytes
        .min(MAX_FRAME_BYTES)
        .saturating_sub(LEGACY_BLOCKS_HEADER)
}

pub fn estimate_decode(kind: u8, body: &[u8]) -> Result<DecodeSize, CodecError> {
    check_frame_len(body.len())?;
    let mut size = DecodeSize {
        sealed_bytes: body.len(),
        objects: 1,
        batch: None,
    };
    match kind {
        STATUS_REQUEST => exact_len(body, 0)?,
        STATUS_RESPONSE if body.len() == MAX_STATUS_LEN => {}
        STATUS_RESPONSE => exact_len(body, STATUS_LEN)?,
        HASHES_REQUEST => exact_len(body, HASH_REQUEST_LEN)?,
        HASHES_RESPONSE => size.objects = hash_response_count(body)?,
        GET_BLOCKS => exact_len(body, 24)?,
        BLOCKS => {
            let batch = batch_info(body)?;
            size.sealed_bytes -= LEGACY_BLOCKS_HEADER;
            size.objects = batch.count;
            size.batch = Some(batch);
        }
        TX | BLOCK => {
            nonempty(body)?;
        }
        101..=255 => {}
        _ => return Err(CodecError::UnsupportedKind(kind)),
    }
    Ok(size)
}

/// Check a matched request's limits before expanding block objects.
pub fn decode_budget<C: ChainConfig + 'static, X: WireExtension>(
    codec: &ChainCodec<C>,
    kind: u8,
    body: Bytes,
    request: Option<BlockRequest>,
) -> Result<NodeMessage<LocalChain<C, X>>, CodecError> {
    let size = estimate_decode(kind, &body)?;
    Ok(match kind {
        STATUS_REQUEST => NodeMessage::StatusRequest,
        STATUS_RESPONSE => {
            let mut reader = BodyReader::new(&body);
            let genesis = Hash::from(reader.take::<32>()?);
            reader.take::<9>()?;
            let mut height = [0u8; 8];
            height[3..].copy_from_slice(&reader.take::<5>()?);
            let height = u64::from_be_bytes(height);
            let block_hash = Hash::from(reader.take::<32>()?);
            let chain_id = if body.len() == MAX_STATUS_LEN {
                let id = u32::from_be_bytes(reader.take::<4>()?);
                if id == 0 {
                    return Err(CodecError::InvalidLength);
                }
                id
            } else {
                0
            };
            NodeMessage::StatusResponse {
                chain_id,
                genesis,
                head: ParentBind { height, block_hash },
            }
        }
        HASHES_REQUEST => {
            let mut reader = BodyReader::new(&body);
            let [num] = reader.take::<1>()?;
            let (end, limit) = (reader.u64()?, u16::from(num) + 1);
            check_hash_request(end, limit)?;
            NodeMessage::HashesRequest { end, limit }
        }
        HASHES_RESPONSE => {
            let end = BodyReader::new(&body).u64()?;
            let hashes = body[HASH_RESPONSE_HEADER..]
                .chunks_exact(32)
                .map(|bytes| Hash::from(<[u8; 32]>::try_from(bytes).expect("hash width")))
                .collect();
            NodeMessage::HashesResponse { end, hashes }
        }
        TX => NodeMessage::Tx(codec.decode_tx(body).map_err(CodecError::Payload)?),
        BLOCK => NodeMessage::Block(codec.decode_block(body).map_err(CodecError::Payload)?),
        GET_BLOCKS => NodeMessage::GetBlocks(decode_request(&body)?),
        BLOCKS => {
            let batch = size.batch.expect("batch preflight");
            if let Some(request) = request {
                check_reply_budget(batch, size.sealed_bytes, request)?;
            }
            decode_blocks(codec, batch, body)?
        }
        101..=255 => NodeMessage::Ext(decode_extension(kind, body)?),
        _ => return Err(CodecError::UnsupportedKind(kind)),
    })
}

pub fn estimate_encode<C: ChainConfig + 'static, X: WireExtension>(
    message: &NodeMessage<LocalChain<C, X>>,
) -> Result<usize, CodecError> {
    let len = match message {
        NodeMessage::StatusRequest => 0,
        NodeMessage::StatusResponse { chain_id, head, .. } => {
            if head.height >= 1u64 << 40 {
                return Err(CodecError::InvalidHeight);
            }
            if *chain_id == 0 {
                STATUS_LEN
            } else {
                MAX_STATUS_LEN
            }
        }
        NodeMessage::HashesRequest { end, limit } => {
            check_hash_request(*end, *limit)?;
            HASH_REQUEST_LEN
        }
        NodeMessage::HashesResponse { end, hashes } => {
            check_hash_count(*end, hashes.len())?;
            HASH_RESPONSE_HEADER + hashes.len() * 32
        }
        NodeMessage::Tx(tx) => nonempty(&tx.bytes())?,
        NodeMessage::Block(block) => nonempty(&block.bytes())?,
        NodeMessage::GetBlocks(request) => {
            request_fields(*request)?;
            24
        }
        NodeMessage::Blocks {
            reply_to,
            start,
            remote_tip,
            blocks,
        } => {
            batch_end(*reply_to, *start, *remote_tip, blocks.len())?;
            let mut len = LEGACY_BLOCKS_HEADER;
            for (index, block) in blocks.iter().enumerate() {
                if block.bind().height != *start + index as u64 {
                    return Err(CodecError::InvalidRange);
                }
                len = len
                    .checked_add(nonempty(&block.bytes())?)
                    .ok_or(CodecError::FrameTooLarge)?;
                check_frame_len(len)?;
            }
            len
        }
        NodeMessage::Ext(ext) => ext.encoded_len(),
    };
    check_frame_len(len)?;
    Ok(len)
}

fn decode_extension<X: WireExtension>(kind: u8, body: Bytes) -> Result<X, CodecError> {
    let ext = X::decode(kind, body).map_err(CodecError::Payload)?;
    if !X::TYPES.contains(&(kind, ext.id())) {
        return Err(CodecError::UnsupportedExtension);
    }
    Ok(ext)
}

fn encode_extension<X: WireExtension>(ext: &X, len: usize) -> Result<EncodedMessage, CodecError> {
    let &(kind, _) = X::TYPES
        .iter()
        .find(|(_, id)| *id == ext.id())
        .ok_or(CodecError::UnsupportedExtension)?;
    let body = ext.encode();
    if body.len() != len {
        return Err(CodecError::InvalidLength);
    }
    Ok(EncodedMessage { kind, body })
}

pub fn encode<C: ChainConfig + 'static, X: WireExtension>(
    message: &NodeMessage<LocalChain<C, X>>,
) -> Result<EncodedMessage, CodecError> {
    let len = estimate_encode(message)?;
    // Standalone transactions and blocks reuse the shared sealed body.
    match message {
        NodeMessage::Ext(ext) => return encode_extension(ext, len),
        NodeMessage::Tx(tx) => {
            return Ok(EncodedMessage {
                kind: TX,
                body: tx.bytes(),
            });
        }
        NodeMessage::Block(block) => {
            return Ok(EncodedMessage {
                kind: BLOCK,
                body: block.bytes(),
            });
        }
        _ => {}
    }

    let mut out = Vec::with_capacity(len);
    let kind = match message {
        NodeMessage::StatusRequest => STATUS_REQUEST,
        NodeMessage::StatusResponse {
            chain_id,
            genesis,
            head,
        } => {
            out.extend_from_slice(genesis.as_ref());
            let height = head.height.to_be_bytes();
            out.extend_from_slice(&LEGACY_STATUS_FIELDS);
            out.extend_from_slice(&height[3..]);
            out.extend_from_slice(head.block_hash.as_ref());
            if *chain_id != 0 {
                out.extend_from_slice(&chain_id.to_be_bytes());
            }
            STATUS_RESPONSE
        }
        NodeMessage::HashesRequest { end, limit } => {
            out.push((*limit - 1) as u8);
            put_u64(&mut out, *end);
            HASHES_REQUEST
        }
        NodeMessage::HashesResponse { end, hashes } => {
            put_u64(&mut out, *end);
            for hash in hashes.iter() {
                out.extend_from_slice(hash.as_ref());
            }
            HASHES_RESPONSE
        }
        NodeMessage::GetBlocks(request) => {
            let (id, start, max_blocks, max_bytes) = request_fields(*request)?;
            put_u64(&mut out, id);
            put_u64(&mut out, start);
            out.extend_from_slice(&max_blocks.to_be_bytes());
            out.extend_from_slice(&max_bytes.to_be_bytes());
            GET_BLOCKS
        }
        NodeMessage::Blocks {
            reply_to,
            start,
            remote_tip,
            blocks,
        } => {
            let id = reply_number(*reply_to);
            let count = blocks.len() as u64;
            let end = *start + (count - 1);
            for value in [*remote_tip, *start, end, count, id] {
                put_u64(&mut out, value);
            }
            out.extend_from_slice(&[u8::from(end < *remote_tip), 0, 0, 1]);
            for block in blocks.iter() {
                let bytes = block.bytes();
                out.extend_from_slice(&bytes);
            }
            BLOCKS
        }
        NodeMessage::Tx(_) | NodeMessage::Block(_) | NodeMessage::Ext(_) => unreachable!(),
    };
    debug_assert_eq!(out.len(), len);
    Ok(EncodedMessage {
        kind,
        body: Bytes::from_vec(out),
    })
}

fn hash_response_count(body: &[u8]) -> Result<usize, CodecError> {
    let mut reader = BodyReader::new(body);
    let end = reader.u64()?;
    let count = reader.remaining.len() / 32;
    exact_len(reader.remaining, count * 32)?;
    check_hash_count(end, count)?;
    Ok(count)
}

fn decode_request(body: &[u8]) -> Result<BlockRequest, CodecError> {
    let mut reader = BodyReader::new(body);
    let id = NonZeroU64::new(reader.u64()?);
    let start = reader.u64()?;
    let max_blocks = u32::from_be_bytes(reader.take()?);
    let max_bytes = u32::from_be_bytes(reader.take()?);
    check_request(id, start, max_blocks)?;
    let max_bytes = legacy_budget(max_bytes) as u32;
    Ok(match id {
        None => BlockRequest::Parent {
            height: start,
            max_bytes,
        },
        Some(id) => BlockRequest::Range {
            id,
            start,
            max_blocks,
            max_bytes,
        },
    })
}

fn request_fields(request: BlockRequest) -> Result<(u64, u64, u32, u32), CodecError> {
    let (id, start, max_blocks, max_bytes) = request_parts(request);
    check_request(id, start, max_blocks)?;
    let min_bytes = LEGACY_MIN_BLOCK_BYTES;
    if (max_bytes as usize) < min_bytes {
        return Err(CodecError::InsufficientBudget);
    }
    // Keep the advertised budget verbatim. The Legacy peer and batch
    // matcher both apply the old effective upper limit.
    Ok((id.map_or(0, NonZeroU64::get), start, max_blocks, max_bytes))
}

fn batch_info(body: &[u8]) -> Result<BatchInfo, CodecError> {
    let mut reader = BodyReader::new(body);
    let remote_tip = reader.u64()?;
    let start = reader.u64()?;
    let declared_end = reader.u64()?;
    let declared_count = reader.u64()?;
    let id = reader.u64()?;
    reader.take::<2>()?;
    if u16::from_be_bytes(reader.take()?) != 1 {
        return Err(CodecError::InvalidBatchVersion);
    }
    let count = usize::try_from(declared_count).map_err(|_| CodecError::InvalidCount)?;
    let reply_to = NonZeroU64::new(id).map_or(BlockReply::Parent, BlockReply::Range);
    // The old handler samples its tip before collecting blocks. A block
    // committed between those reads can make the reported tip stale.
    let tip = remote_tip.max(declared_end);
    let end = batch_end(reply_to, start, tip, count)?;
    if declared_end != end {
        return Err(CodecError::InvalidRange);
    }
    if body.len() < LEGACY_BLOCKS_HEADER + count {
        return Err(CodecError::InvalidLength);
    }
    Ok(BatchInfo {
        reply_to,
        start,
        remote_tip: tip,
        count,
    })
}

fn check_reply_budget(
    batch: BatchInfo,
    sealed_bytes: usize,
    request: BlockRequest,
) -> Result<(), CodecError> {
    let (id, start, max_blocks, max_bytes) = request_parts(request);
    if batch.reply_to != id.map_or(BlockReply::Parent, BlockReply::Range) || batch.start != start {
        return Err(CodecError::RequestMismatch);
    }
    if batch.count > max_blocks as usize {
        return Err(CodecError::InvalidCount);
    }
    if (max_bytes as usize) < LEGACY_MIN_BLOCK_BYTES {
        return Err(CodecError::InsufficientBudget);
    }
    let budget = legacy_budget(max_bytes);
    if sealed_bytes > budget {
        return Err(CodecError::InsufficientBudget);
    }
    Ok(())
}

fn decode_blocks<C: ChainConfig + 'static, X: WireExtension>(
    codec: &ChainCodec<C>,
    batch: BatchInfo,
    body: Bytes,
) -> Result<NodeMessage<LocalChain<C, X>>, CodecError> {
    let mut offset = LEGACY_BLOCKS_HEADER;
    let mut blocks = Vec::with_capacity(batch.count);
    for index in 0..batch.count {
        let (block, len) = codec
            .decode_block_prefix(body.slice(offset, body.len() - offset))
            .map_err(CodecError::Payload)?;
        if len == 0 || len > body.len() - offset {
            return Err(CodecError::InvalidLength);
        }
        if block.bind().height != batch.start + index as u64 {
            return Err(CodecError::InvalidRange);
        }
        blocks.push(block);
        offset += len;
    }
    exact_len(&body, offset)?;
    Ok(NodeMessage::Blocks {
        reply_to: batch.reply_to,
        start: batch.start,
        remote_tip: batch.remote_tip,
        blocks: blocks.into(),
    })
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

fn check_request(id: Option<NonZeroU64>, start: u64, max_blocks: u32) -> Result<(), CodecError> {
    if start == 0 {
        return Err(CodecError::InvalidHeight);
    }
    if !(1..=MAX_BLOCKS as u32).contains(&max_blocks) || (id.is_none() && max_blocks != 1) {
        return Err(CodecError::InvalidCount);
    }
    Ok(())
}

fn request_parts(request: BlockRequest) -> (Option<NonZeroU64>, u64, u32, u32) {
    match request {
        BlockRequest::Parent { height, max_bytes } => (None, height, 1, max_bytes),
        BlockRequest::Range {
            id,
            start,
            max_blocks,
            max_bytes,
        } => (Some(id), start, max_blocks, max_bytes),
    }
}

fn reply_number(reply: BlockReply) -> u64 {
    match reply {
        BlockReply::Parent => 0,
        BlockReply::Range(id) => id.get(),
    }
}

fn legacy_budget(max_bytes: u32) -> usize {
    // The old cap of 32 MiB is above the maximum framed Legacy payload.
    (max_bytes as usize).clamp(LEGACY_MIN_BLOCK_BYTES, LEGACY_MAX_BLOCK_BYTES)
}

fn batch_end(reply: BlockReply, start: u64, tip: u64, count: usize) -> Result<u64, CodecError> {
    if start == 0 {
        return Err(CodecError::InvalidHeight);
    }
    if !(1..=MAX_BLOCKS).contains(&count) || (reply == BlockReply::Parent && count != 1) {
        return Err(CodecError::InvalidCount);
    }
    let end = start
        .checked_add(count as u64 - 1)
        .ok_or(CodecError::InvalidRange)?;
    if end > tip {
        return Err(CodecError::InvalidRange);
    }
    Ok(end)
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

#[cfg(test)]
mod tests {
    use super::*;
    use node::network::{ExtensionId, ExtensionObject};

    const VOTE: ExtensionId = ExtensionId("vote");

    struct Vote(u8);
    impl ExtensionObject for Vote {
        fn id(&self) -> ExtensionId {
            VOTE
        }
        fn retained_size(&self) -> usize {
            1
        }
    }
    impl WireExtension for Vote {
        const TYPES: &'static [(u8, ExtensionId)] = &[(107, VOTE)];
        fn encoded_len(&self) -> usize {
            1
        }
        fn encode(&self) -> Bytes {
            Bytes::from_vec(vec![self.0])
        }
        fn decode(_: u8, body: Bytes) -> sys::Ret<Self> {
            if body.len() != 1 {
                return Err(sys::errf!("bad vote length"));
            }
            Ok(Self(body[0]))
        }
    }

    #[tokio::test]
    async fn two_peers_exchange_versions_and_a_negotiated_extension_frame() {
        use crate::handshake::{exchange, LocalVersion};
        use crate::peers::PeerBook;
        let a = LocalVersion {
            key: [1; 16],
            name: String::new(),
            user_agent: "test",
            listen_port: 0,
            services: 0,
            genesis: Hash::from([1; 32]),
            chain_id: 81,
            kinds: crate::extension_kinds::<Vote>().unwrap(),
            height: 0,
        };
        let b = LocalVersion { key: [2; 16], kinds: vec![105, 107], ..a.clone() };
        let book = |key| PeerBook::new(key, &crate::Config::default(), None, Default::default());
        let (peers_a, peers_b) = (book(a.key), book(b.key));
        let (mut dial, mut accept) = tokio::io::duplex(256);
        let (remote_b, remote_a) = tokio::join!(
            exchange(&mut dial, true, &a, &peers_a, true),
            exchange(&mut accept, false, &b, &peers_b, true),
        );
        for remote in [remote_a, remote_b] {
            assert_eq!(remote.unwrap().unwrap().kinds, [107]);
        }
        let msg = encode_extension(&Vote(42), 1).unwrap();
        p2p::write_frame(&mut dial, msg.kind, &msg.body).await.unwrap();
        let frame = p2p::read_frame(&mut accept, 1).await.unwrap();
        let value = decode_extension::<Vote>(frame.kind, Bytes::from_vec(frame.body)).unwrap();
        assert_eq!(value.0, 42);
    }

    #[test]
    fn extension_round_trip_checks_kind_and_payload() {
        assert_eq!(crate::extension_kinds::<Vote>().unwrap(), [107]);
        let vote = Vote(42);
        let frame = encode_extension(&vote, vote.encoded_len()).unwrap();
        assert_eq!(frame.kind, 107);
        assert_eq!(
            estimate_decode(frame.kind, &frame.body)
                .unwrap()
                .sealed_bytes,
            1
        );
        assert!(decode_extension::<Vote>(108, frame.body.clone()).is_err());
        assert_eq!(
            decode_extension::<Vote>(frame.kind, frame.body).unwrap().0,
            42
        );
        assert!(decode_extension::<Vote>(107, Bytes::from_vec(vec![1, 2])).is_err());
        assert!(encode_extension(&vote, 2).is_err());
    }
}
