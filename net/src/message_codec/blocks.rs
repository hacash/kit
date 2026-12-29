//! Block request and range formats, matched reply bounds and ordered block decoding.

use super::BlockReply;
use super::{Request, WireMessage};
use chain::{ChainCodec, ChainConfig};
use node::network::{Answer, Query};
use node::LocalChain;
use sys::Bytes;

use super::WireExtension;
use super::{
    exact_len, BatchInfo, BodyReader, CodecError, BLOCKS_HEADER_BYTES, MAX_BLOCKS,
    MAX_BLOCK_REPLY_BYTES, MIN_BLOCK_REPLY_BYTES,
};

pub(super) fn decode_request(body: &[u8]) -> Result<Request, CodecError> {
    let mut reader = BodyReader::new(body);
    let id = reader.u64()?;
    let start = reader.u64()?;
    let max_blocks = u32::from_be_bytes(reader.take()?);
    let max_bytes = u32::from_be_bytes(reader.take()?);
    check_request(id, start, max_blocks)?;
    let max_bytes = clamp_reply_budget(max_bytes) as u32;
    Ok(Request {
        id,
        query: Query::Range {
            start,
            max_blocks,
            max_bytes,
        },
    })
}

pub(super) fn request_fields(request: Request) -> Result<(u64, u64, u32, u32), CodecError> {
    let (id, start, max_blocks, max_bytes) = request_parts(request)?;
    check_request(id, start, max_blocks)?;
    let min_bytes = MIN_BLOCK_REPLY_BYTES;
    if (max_bytes as usize) < min_bytes {
        return Err(CodecError::InsufficientBudget);
    }
    // Keep the advertised budget verbatim. The Legacy peer and batch
    // matcher both apply the old effective upper limit.
    Ok((id, start, max_blocks, max_bytes))
}

pub(super) fn batch_info(body: &[u8]) -> Result<BatchInfo, CodecError> {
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
    let reply_to = BlockReply::from(id);
    // The old handler samples its tip before collecting blocks. A block
    // committed between those reads can make the reported tip stale.
    let tip = remote_tip.max(declared_end);
    let end = batch_end(reply_to, start, tip, count)?;
    if declared_end != end {
        return Err(CodecError::InvalidRange);
    }
    if body.len() < BLOCKS_HEADER_BYTES + count {
        return Err(CodecError::InvalidLength);
    }
    Ok(BatchInfo {
        reply_to,
        start,
        remote_tip: tip,
        count,
    })
}

pub(super) fn check_reply_budget(
    batch: BatchInfo,
    sealed_bytes: usize,
    request: Request,
) -> Result<(), CodecError> {
    let (id, start, max_blocks, max_bytes) = request_parts(request)?;
    if batch.reply_to != BlockReply::from(id) || batch.start != start {
        return Err(CodecError::RequestMismatch);
    }
    if batch.count > max_blocks as usize {
        return Err(CodecError::InvalidCount);
    }
    if (max_bytes as usize) < MIN_BLOCK_REPLY_BYTES {
        return Err(CodecError::InsufficientBudget);
    }
    let budget = clamp_reply_budget(max_bytes);
    if sealed_bytes > budget {
        return Err(CodecError::InsufficientBudget);
    }
    Ok(())
}

pub(super) fn decode_blocks<C: ChainConfig + 'static, X: WireExtension>(
    codec: &ChainCodec<C>,
    batch: BatchInfo,
    request: Request,
    body: Bytes,
) -> Result<WireMessage<LocalChain<C, X>>, CodecError> {
    let mut offset = BLOCKS_HEADER_BYTES;
    let mut blocks: Vec<chain::NetworkBlock<C>> = Vec::with_capacity(batch.count);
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
        if let Some(previous) = blocks.last() {
            if block.parent_hash() != previous.bind().block_hash {
                return Err(CodecError::InvalidRange);
            }
        }
        blocks.push(block);
        offset += len;
    }
    exact_len(&body, offset)?;
    let remote_tip = batch.remote_tip;
    let Query::Range {
        start,
        max_blocks,
        max_bytes,
    } = request.query
    else {
        return Err(CodecError::RequestMismatch);
    };
    let answer = Answer::Range {
        start,
        max_blocks,
        max_bytes,
        remote_tip,
        blocks: blocks.into(),
    };
    Ok(WireMessage::Response(
        request.id,
        std::sync::Arc::new(answer),
    ))
}

pub(super) fn check_request(id: u64, start: u64, max_blocks: u32) -> Result<(), CodecError> {
    if start == 0 {
        return Err(CodecError::InvalidHeight);
    }
    if !(1..=MAX_BLOCKS as u32).contains(&max_blocks) || (id == 0 && max_blocks != 1) {
        return Err(CodecError::InvalidCount);
    }
    Ok(())
}

fn request_parts(request: Request) -> Result<(u64, u64, u32, u32), CodecError> {
    match request.query {
        Query::Range {
            start,
            max_blocks,
            max_bytes,
        } => Ok((request.id, start, max_blocks, max_bytes)),
        _ => Err(CodecError::RequestMismatch),
    }
}

impl From<u64> for BlockReply {
    fn from(id: u64) -> Self {
        if id == 0 {
            Self::Parent
        } else {
            Self::Range(id)
        }
    }
}

pub(super) fn reply_number(reply: BlockReply) -> u64 {
    match reply {
        BlockReply::Parent => 0,
        BlockReply::Range(id) => id,
    }
}

pub(super) fn clamp_reply_budget(max_bytes: u32) -> usize {
    // The old cap of 32 MiB is above the maximum framed Legacy payload.
    (max_bytes as usize).clamp(MIN_BLOCK_REPLY_BYTES, MAX_BLOCK_REPLY_BYTES)
}

pub(super) fn batch_end(
    reply: BlockReply,
    start: u64,
    tip: u64,
    count: usize,
) -> Result<u64, CodecError> {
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
