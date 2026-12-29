//! Estimate frames and expanded object sizes before allocating queue capacity.

use super::BlockReply;
use super::WireExtension;
use super::{
    batch_end, batch_info, check_frame_len, check_hash_count, check_hash_request, exact_len,
    hash_response_count, nonempty, request_fields, CodecError, DecodeSize, BLOCK, BLOCKS,
    BLOCKS_HEADER_BYTES, GET_BLOCKS, HASHES_REQUEST, HASHES_RESPONSE, HASH_REQUEST_LEN,
    HASH_RESPONSE_HEADER, TX,
};
use super::{Request, WireMessage};
use chain::ChainConfig;
use node::network::{Answer, Notice, Query};
use node::LocalChain;

pub fn estimate_decode(kind: u8, body: &[u8]) -> Result<DecodeSize, CodecError> {
    check_frame_len(body.len())?;
    let mut size = DecodeSize {
        sealed_bytes: body.len(),
        objects: 1,
        batch: None,
    };
    match kind {
        HASHES_REQUEST => exact_len(body, HASH_REQUEST_LEN)?,
        HASHES_RESPONSE => size.objects = hash_response_count(body)?,
        GET_BLOCKS => exact_len(body, 24)?,
        BLOCKS => {
            let batch = batch_info(body)?;
            size.sealed_bytes -= BLOCKS_HEADER_BYTES;
            size.objects = batch.count;
            size.batch = Some(batch);
        }
        TX | BLOCK => {
            nonempty(body)?;
        }
        101..=254 => {}
        _ => return Err(CodecError::UnsupportedKind(kind)),
    }
    Ok(size)
}

pub fn estimate_encode<C: ChainConfig + 'static, X: WireExtension>(
    message: &WireMessage<LocalChain<C, X>>,
) -> Result<usize, CodecError> {
    let len = match message {
        WireMessage::Notice(notice) => match notice.as_ref() {
            Notice::Status(_) => unreachable!("session handles Status"),
            Notice::Tx(tx) => nonempty(&tx.bytes())?,
            Notice::Block(block) => nonempty(&block.bytes())?,
            Notice::Ext(ext) => ext.encoded_len(),
        },
        WireMessage::Request(Request {
            query: Query::Hashes { end, limit },
            ..
        }) => {
            check_hash_request(*end, *limit)?;
            HASH_REQUEST_LEN
        }
        WireMessage::Request(request) => {
            request_fields(*request)?;
            24
        }
        WireMessage::Error(..) => return Err(CodecError::RequestMismatch),
        WireMessage::Response(id, answer) => {
            let (reply_to, start, remote_tip, blocks) = match answer.as_ref() {
                Answer::Hashes { end, hashes } => {
                    check_hash_count(*end, hashes.len())?;
                    let len = HASH_RESPONSE_HEADER + hashes.len() * 32;
                    check_frame_len(len)?;
                    return Ok(len);
                }
                Answer::Range {
                    start,
                    remote_tip,
                    blocks,
                    ..
                } => (BlockReply::from(*id), *start, *remote_tip, blocks.as_ref()),
            };
            batch_end(reply_to, start, remote_tip, blocks.len())?;
            let mut len = BLOCKS_HEADER_BYTES;
            for (index, block) in blocks.iter().enumerate() {
                if block.bind().height != start + index as u64 {
                    return Err(CodecError::InvalidRange);
                }
                len = len
                    .checked_add(nonempty(&block.bytes())?)
                    .ok_or(CodecError::FrameTooLarge)?;
                check_frame_len(len)?;
            }
            len
        }
    };
    check_frame_len(len)?;
    Ok(len)
}
