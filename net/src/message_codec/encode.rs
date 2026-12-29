//! Serialize an outbound message after computing its exact size.

use super::BlockReply;
use super::WireExtension;
use super::{
    estimate_encode, put_u64, reply_number, request_fields, CodecError, EncodedMessage, BLOCK,
    BLOCKS, GET_BLOCKS, HASHES_REQUEST, HASHES_RESPONSE, TX,
};
use super::{Request, WireMessage};
use chain::ChainConfig;
use node::network::{Answer, Notice, Query};
use node::LocalChain;
use sys::Bytes;

pub fn encode_extension<X: WireExtension>(
    ext: &X,
    len: usize,
) -> Result<EncodedMessage, CodecError> {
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
    message: &WireMessage<LocalChain<C, X>>,
) -> Result<EncodedMessage, CodecError> {
    let len = estimate_encode(message)?;
    // Standalone transactions and blocks reuse the shared sealed body.
    if let WireMessage::Notice(notice) = message {
        return match notice.as_ref() {
            Notice::Ext(ext) => encode_extension(ext, len),
            Notice::Tx(tx) => Ok(EncodedMessage {
                kind: TX,
                body: tx.bytes(),
            }),
            Notice::Block(block) => Ok(EncodedMessage {
                kind: BLOCK,
                body: block.bytes(),
            }),
            Notice::Status(_) => unreachable!("session handles Status"),
        };
    }

    let mut out = Vec::with_capacity(len);
    let kind = match message {
        WireMessage::Request(Request {
            query: Query::Hashes { end, limit },
            ..
        }) => {
            out.push((*limit - 1) as u8);
            put_u64(&mut out, *end);
            HASHES_REQUEST
        }
        WireMessage::Request(request) => {
            let (id, start, max_blocks, max_bytes) = request_fields(*request)?;
            put_u64(&mut out, id);
            put_u64(&mut out, start);
            out.extend_from_slice(&max_blocks.to_be_bytes());
            out.extend_from_slice(&max_bytes.to_be_bytes());
            GET_BLOCKS
        }
        WireMessage::Error(..) => return Err(CodecError::RequestMismatch),
        WireMessage::Response(id, answer) => {
            let (reply_to, start, remote_tip, blocks) = match answer.as_ref() {
                Answer::Range {
                    start,
                    remote_tip,
                    blocks,
                    ..
                } => (BlockReply::from(*id), *start, *remote_tip, blocks.as_ref()),
                Answer::Hashes { end, hashes } => {
                    put_u64(&mut out, *end);
                    for hash in hashes.iter() {
                        out.extend_from_slice(hash.as_ref());
                    }
                    return Ok(EncodedMessage {
                        kind: HASHES_RESPONSE,
                        body: Bytes::from_vec(out),
                    });
                }
            };
            let id = reply_number(reply_to);
            let count = blocks.len() as u64;
            let end = start + (count - 1);
            for value in [remote_tip, start, end, count, id] {
                put_u64(&mut out, value);
            }
            out.extend_from_slice(&[u8::from(end < remote_tip), 0, 0, 1]);
            for block in blocks.iter() {
                let bytes = block.bytes();
                out.extend_from_slice(&bytes);
            }
            BLOCKS
        }
        WireMessage::Notice(_) => unreachable!(),
    };
    debug_assert_eq!(out.len(), len);
    Ok(EncodedMessage {
        kind,
        body: Bytes::from_vec(out),
    })
}
