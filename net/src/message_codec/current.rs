//! Negotiated sync dialect. The first eight bytes are a TCP call number.
//! The payload that follows is independent of that number.
use super::session::{Object, SessionCodec};
use super::{BodyReader, CodecError, EncodedMessage, Request, WireMessage};
use chain::{ChainConfig, NetworkBlock};
use field::{Encode, ListW2, Reader};
use node::network::{payload::*, Answer, Decoded, Query};
use std::sync::Arc;
use sys::Bytes;

use super::WireExtension;

pub(crate) const SYNC_SERVICE: u64 = 1 << 32;
const GET_HASHES: u8 = 27;
const HASHES: u8 = 28;
const GET_RANGE: u8 = 29;
const RANGE: u8 = 30;
const ERROR: u8 = 31;
const ID: usize = 8;
pub(super) const RANGE_HEADER: usize = ID + 28;

pub(super) fn is_kind(kind: u8) -> bool {
    matches!(kind, GET_HASHES | HASHES | GET_RANGE | RANGE | ERROR)
}

fn range_request(start: u64, max_blocks: u32, max_bytes: u32) -> RangeRequest {
    RangeRequest {
        start_height: start.into(),
        max_blocks: max_blocks.into(),
        max_bytes: max_bytes.into(),
    }
}

fn range_query(req: RangeRequest) -> Query {
    Query::Range {
        start: req.start_height.uint(),
        max_blocks: req.max_blocks.uint(),
        max_bytes: req.max_bytes.uint(),
    }
}

/// Bound the queue charge before materializing a hash or block list.
pub(super) fn inspect<C: ChainConfig>(kind: u8, body: &[u8]) -> Result<usize, CodecError> {
    super::check_frame_len(body.len())?;
    let mut reader = BodyReader::new(body);
    if reader.u64()? == 0 {
        return Err(CodecError::RequestMismatch);
    }
    let count = match kind {
        GET_HASHES => {
            super::exact_len(body, ID + 10)?;
            1
        }
        GET_RANGE => {
            super::exact_len(body, ID + 16)?;
            1
        }
        ERROR => {
            super::exact_len(body, ID + 1)?;
            1
        }
        HASHES => {
            let end = reader.u64()?;
            let n = u16::from_be_bytes(reader.take()?) as usize;
            if n == 0 || n as u64 > end.saturating_add(1) {
                return Err(CodecError::InvalidCount);
            }
            super::exact_len(body, ID + 10 + 32 * n)?;
            n
        }
        RANGE => {
            let start = reader.u64()?;
            let limit = u32::from_be_bytes(reader.take()?);
            let budget = u32::from_be_bytes(reader.take()?) as usize;
            let tip = reader.u64()?;
            let n = u32::from_be_bytes(reader.take()?);
            if n == 0
                || n > limit
                || start == 0
                || start
                    .checked_add(u64::from(n) - 1)
                    .is_none_or(|end| end > tip)
            {
                return Err(CodecError::InvalidRange);
            }
            let n = n as usize;
            // Reject impossible counts before allocating decoder state.
            if n > reader.remaining.len() / (4 + NetworkBlock::<C>::INTRO_SIZE) {
                return Err(CodecError::InvalidCount);
            }
            if reader.remaining.len() - 4 * n > budget {
                return Err(CodecError::InsufficientBudget);
            }
            n
        }
        _ => return Err(CodecError::UnsupportedKind(kind)),
    };
    Ok(count)
}

// Length prefixes consume frame space but never the requested raw-byte budget.
// If framing is limiting, emit the longest complete prefix.
fn range_size<C: ChainConfig>(
    blocks: &[NetworkBlock<C>],
    frame: usize,
) -> Result<(usize, usize), CodecError> {
    let mut size = RANGE_HEADER;
    let mut count = 0;
    for block in blocks {
        let n = super::nonempty(&block.bytes())?;
        let next = size.checked_add(4 + n).ok_or(CodecError::FrameTooLarge)?;
        if next > frame {
            break;
        }
        size = next;
        count += 1;
    }
    if count == 0 {
        return Err(CodecError::InsufficientBudget);
    }
    Ok((size, count))
}

pub(super) fn estimate<C: ChainConfig + 'static, X: WireExtension>(
    message: &Object<C, X>,
    frame: usize,
) -> Result<usize, CodecError> {
    Ok(match message {
        WireMessage::Request(req) => {
            ID + match req.query {
                Query::Hashes { .. } => 10,
                Query::Range { .. } => 16,
            }
        }
        WireMessage::Response(_, answer) => match answer.as_ref() {
            Answer::Hashes { hashes, .. } => {
                if hashes.is_empty() || hashes.len() > u16::MAX as usize {
                    return Err(CodecError::InvalidCount);
                }
                ID + 10 + 32 * hashes.len()
            }
            Answer::Range { blocks, .. } => range_size(blocks, frame)?.0,
        },
        WireMessage::Error(..) => ID + 1,
        WireMessage::Notice(_) => unreachable!(),
    })
}

pub(super) fn encode<C: ChainConfig + 'static, X: WireExtension>(
    message: &Object<C, X>,
    frame: usize,
) -> Result<EncodedMessage, CodecError> {
    let mut out = Vec::new();
    let kind = match message {
        WireMessage::Request(request) => {
            super::put_u64(&mut out, request.id);
            match request.query {
                Query::Hashes { end, limit } => {
                    HashesRequest {
                        end_height: end.into(),
                        count: limit.into(),
                    }
                    .encode_to(&mut out);
                    GET_HASHES
                }
                Query::Range {
                    start,
                    max_blocks,
                    max_bytes,
                } => {
                    range_request(start, max_blocks, max_bytes).encode_to(&mut out);
                    GET_RANGE
                }
            }
        }
        WireMessage::Error(id, reason) => {
            super::put_u64(&mut out, *id);
            ErrorResponse::from_failure(*reason).encode_to(&mut out);
            ERROR
        }
        WireMessage::Response(id, answer) => {
            super::put_u64(&mut out, *id);
            match answer.as_ref() {
                Answer::Hashes { end, hashes } => {
                    HashesResponse {
                        end_height: (*end).into(),
                        hashes: ListW2::from(hashes.to_vec()).map_err(CodecError::Payload)?,
                    }
                    .encode_to(&mut out);
                    HASHES
                }
                Answer::Range {
                    start,
                    max_blocks,
                    max_bytes,
                    remote_tip,
                    blocks,
                } => {
                    let (len, n) = range_size(blocks, frame)?;
                    out.reserve_exact(len - ID);
                    RangeResponseHeader {
                        request: range_request(*start, *max_blocks, *max_bytes),
                        latest_height: (*remote_tip).into(),
                        block_count: (n as u32).into(),
                    }
                    .encode_to(&mut out);
                    for block in &blocks[..n] {
                        let bytes = block.bytes();
                        out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
                        out.extend_from_slice(&bytes);
                    }
                    RANGE
                }
            }
        }
        WireMessage::Notice(_) => unreachable!(),
    };
    Ok(EncodedMessage {
        kind,
        body: Bytes::from_vec(out),
    })
}

pub(super) fn decode<C: ChainConfig + 'static, X: WireExtension>(
    session: &SessionCodec<C, X>,
    kind: u8,
    body: Bytes,
) -> Result<Decoded<Object<C, X>, EncodedMessage>, CodecError> {
    let count = inspect::<C>(kind, &body)?;
    let id = BodyReader::new(&body).u64()?;
    let mut reader = Reader::new(&body[ID..], ());
    let query = match kind {
        GET_HASHES => {
            let req = reader
                .read::<HashesRequest>()
                .map_err(CodecError::Payload)?;
            Some(Query::Hashes {
                end: req.end_height.uint(),
                limit: req.count.uint(),
            })
        }
        GET_RANGE => Some(range_query(reader.read().map_err(CodecError::Payload)?)),
        _ => None,
    };
    if let Some(query) = query {
        return Ok(Decoded::Message(WireMessage::Request(Request {
            id,
            query,
        })));
    }
    let Some(pending) = session.calls.lookup_numbered(id) else {
        return Ok(Decoded::Ignore);
    };
    let answer = match (kind, pending.query) {
        (ERROR, _) => {
            let error = reader
                .read::<ErrorResponse>()
                .map_err(CodecError::Payload)?;
            return Ok(Decoded::Message(WireMessage::Error(id, error.failure())));
        }
        (HASHES, Query::Hashes { end, limit }) => {
            if count > usize::from(limit) {
                return Err(CodecError::InvalidCount);
            }
            let response = reader
                .read::<HashesResponse>()
                .map_err(CodecError::Payload)?;
            if response.end_height.uint() != end {
                return Err(CodecError::RequestMismatch);
            }
            Answer::Hashes {
                end,
                hashes: response.hashes.into_vec().into(),
            }
        }
        (
            RANGE,
            Query::Range {
                start,
                max_blocks,
                max_bytes,
            },
        ) => {
            let header = reader
                .read::<RangeResponseHeader>()
                .map_err(CodecError::Payload)?;
            if range_query(header.request) != pending.query {
                return Err(CodecError::RequestMismatch);
            }
            let mut blocks: Vec<NetworkBlock<C>> = Vec::with_capacity(count);
            let mut offset = RANGE_HEADER;
            for index in 0..count {
                let length = u32::from_be_bytes(BodyReader::new(&body[offset..]).take()?) as usize;
                offset += 4;
                if length == 0 || length > body.len() - offset {
                    return Err(CodecError::InvalidLength);
                }
                let block = session
                    .chain
                    .decode_block(body.slice(offset, length))
                    .map_err(CodecError::Payload)?;
                if block.bind().height != start + index as u64
                    || blocks
                        .last()
                        .is_some_and(|prev| prev.bind().block_hash != block.parent_hash())
                {
                    return Err(CodecError::InvalidRange);
                }
                blocks.push(block);
                offset += length;
            }
            super::exact_len(&body, offset)?;
            Answer::Range {
                start,
                max_blocks,
                max_bytes,
                remote_tip: header.latest_height.uint(),
                blocks: blocks.into(),
            }
        }
        _ => return Err(CodecError::RequestMismatch),
    };
    Ok(Decoded::Message(WireMessage::Response(
        id,
        Arc::new(answer),
    )))
}
