//! Validate a received message against its request budget and decode the body.

use super::WireExtension;
use super::WireMessage;
use super::{
    check_hash_request, check_reply_budget, decode_blocks, decode_request, estimate_decode,
    BodyReader, CodecError, BLOCK, BLOCKS, GET_BLOCKS, HASHES_REQUEST, HASHES_RESPONSE,
    HASH_RESPONSE_HEADER, TX,
};
use chain::{ChainCodec, ChainConfig};
use field::Hash;
use node::network::{Answer, Notice, Query};
use node::LocalChain;
use std::sync::Arc;
use sys::Bytes;

/// Check a matched request's limits before expanding block objects.
pub fn decode_budget<C: ChainConfig + 'static, X: WireExtension>(
    codec: &ChainCodec<C>,
    kind: u8,
    body: Bytes,
    request: Option<super::Request>,
) -> Result<WireMessage<LocalChain<C, X>>, CodecError> {
    let size = estimate_decode(kind, &body)?;
    Ok(match kind {
        HASHES_REQUEST => {
            let mut reader = BodyReader::new(&body);
            let [num] = reader.take::<1>()?;
            let (end, limit) = (reader.u64()?, u16::from(num) + 1);
            check_hash_request(end, limit)?;
            let limit = u64::from(limit).min(end) as u16;
            WireMessage::Request(super::local_request(Query::Hashes { end, limit }))
        }
        HASHES_RESPONSE => {
            let end = BodyReader::new(&body).u64()?;
            let request = request.ok_or(CodecError::RequestMismatch)?;
            let Query::Hashes {
                end: expected,
                limit,
            } = request.query
            else {
                return Err(CodecError::RequestMismatch);
            };
            if end != expected || size.objects > limit as usize {
                return Err(CodecError::RequestMismatch);
            }
            let mut hashes: Vec<Hash> = body[HASH_RESPONSE_HEADER..]
                .as_chunks::<32>()
                .0
                .iter()
                .copied()
                .map(Hash::from)
                .collect();
            // The legacy list stops at height one. Genesis was already
            // authenticated by VERSION and Status on this connection.
            if hashes.len() as u64 == end && u64::from(limit) > end {
                hashes.push(codec.identity().1);
            }
            WireMessage::Response(
                request.id,
                Arc::new(Answer::Hashes {
                    end,
                    hashes: hashes.into(),
                }),
            )
        }
        TX => WireMessage::Notice(Arc::new(Notice::Tx(
            codec.decode_tx(body).map_err(CodecError::Payload)?,
        ))),
        BLOCK => WireMessage::Notice(Arc::new(Notice::Block(
            codec.decode_block(body).map_err(CodecError::Payload)?,
        ))),
        GET_BLOCKS => WireMessage::Request(decode_request(&body)?),
        BLOCKS => {
            let batch = size.batch.expect("batch preflight");
            let request = request.ok_or(CodecError::RequestMismatch)?;
            check_reply_budget(batch, size.sealed_bytes, request)?;
            decode_blocks(codec, batch, request, body)?
        }
        101..=254 => WireMessage::Notice(Arc::new(Notice::Ext(decode_extension(kind, body)?))),
        _ => return Err(CodecError::UnsupportedKind(kind)),
    })
}

pub fn decode_extension<X: WireExtension>(kind: u8, body: Bytes) -> Result<X, CodecError> {
    let ext = X::decode(kind, body).map_err(CodecError::Payload)?;
    if !X::TYPES.contains(&(kind, ext.id())) {
        return Err(CodecError::UnsupportedExtension);
    }
    Ok(ext)
}
