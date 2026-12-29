//! A session selects its Status format at VERSION. Never guess from body length.
use super::{exact_len, CodecError, EncodedMessage, STATUS, STATUS_REQUEST, STATUS_RESPONSE};
use chain::ParentBind;
use field::{Encode, FieldCodec, Fixed9, Hash, Reader, Uint4, Uint5};
use node::network::Status;
use sys::Bytes;

const LEGACY_LEN: usize = 78;
pub const MAX_STATUS_LEN: usize = LEGACY_LEN + 4;

#[derive(Clone, FieldCodec)]
#[field_codec(schema = false)]
struct LegacyStatus {
    genesis: Hash,
    versions: Fixed9,
    height: Uint5,
    block_hash: Hash,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StatusFormat {
    Current,
    Legacy,
    LegacyWithChainId,
}

impl StatusFormat {
    pub fn negotiate(common: &[u8], chain_id: u32) -> Self {
        if common.contains(&STATUS) {
            Self::Current
        } else if chain_id == 0 {
            Self::Legacy
        } else {
            Self::LegacyWithChainId
        }
    }

    pub fn check(self, kind: u8, body: &[u8]) -> Result<(), CodecError> {
        let len = match (self, kind) {
            (Self::Current, STATUS) => Status::WIRE_SIZE,
            (Self::Legacy, STATUS_RESPONSE) => LEGACY_LEN,
            (Self::LegacyWithChainId, STATUS_RESPONSE) => MAX_STATUS_LEN,
            (Self::Legacy | Self::LegacyWithChainId, STATUS_REQUEST) => 0,
            _ => return Err(CodecError::UnsupportedKind(kind)),
        };
        exact_len(body, len)
    }

    pub fn size(self, status: &Status) -> Result<usize, CodecError> {
        if self == Self::Current {
            return Ok(Status::WIRE_SIZE);
        }
        if status.head.height > Uint5::MAX {
            return Err(CodecError::InvalidHeight);
        }
        match (self, status.chain_id) {
            (Self::Legacy, 0) => Ok(LEGACY_LEN),
            (Self::LegacyWithChainId, 1..) => Ok(MAX_STATUS_LEN),
            _ => Err(CodecError::InvalidRange),
        }
    }

    /// Legacy nodes query on connect and can request blocks immediately
    /// on receipt of our Status. Ask first, before any possible reply.
    pub fn opening(self) -> Option<EncodedMessage> {
        (self != Self::Current).then(|| EncodedMessage {
            kind: STATUS_REQUEST,
            body: Bytes::from_vec(vec![]),
        })
    }

    pub fn packet(self, status: &Status) -> Result<EncodedMessage, CodecError> {
        if self == Self::Current {
            return Ok(EncodedMessage {
                kind: STATUS,
                body: Bytes::from_vec(status.encode()),
            });
        }
        let mut body = Vec::with_capacity(self.size(status)?);
        LegacyStatus {
            genesis: status.genesis,
            versions: Fixed9::from([1, 2, 0, 12, 0, 1, 0, 0, 0]),
            height: Uint5::from(status.head.height),
            block_hash: status.head.block_hash,
        }
        .encode_to(&mut body);
        if self == Self::LegacyWithChainId {
            Uint4::from(status.chain_id).encode_to(&mut body);
        }
        Ok(EncodedMessage {
            kind: STATUS_RESPONSE,
            body: Bytes::from_vec(body),
        })
    }

    pub fn decode(self, body: &[u8]) -> Result<Status, CodecError> {
        if self == Self::Current {
            return Status::decode_exact(body).map_err(CodecError::Payload);
        }
        let mut reader = Reader::new(body, ());
        let status: LegacyStatus = reader.read().map_err(CodecError::Payload)?;
        let chain_id = if self == Self::LegacyWithChainId {
            let id = reader.read::<Uint4>().map_err(CodecError::Payload)?.uint();
            if id == 0 {
                return Err(CodecError::InvalidLength);
            }
            id
        } else {
            0
        };
        if reader.remaining() != 0 {
            return Err(CodecError::InvalidLength);
        }
        Ok(Status {
            chain_id,
            genesis: status.genesis,
            head: ParentBind {
                height: status.height.uint(),
                block_hash: status.block_hash,
            },
        })
    }
}
