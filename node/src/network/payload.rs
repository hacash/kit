//! Current sync payloads. The session owns correlation and block framing.
use field::{FieldCodec, Hash, ListW2, Uint1, Uint2, Uint4, Uint8};

use super::Failure;

#[derive(Clone, FieldCodec)]
#[field_codec(schema = false)]
pub struct HashesRequest {
    pub end_height: Uint8,
    pub count: Uint2,
}

#[derive(Clone, FieldCodec)]
#[field_codec(schema = false)]
pub struct HashesResponse {
    pub end_height: Uint8,
    pub hashes: ListW2<Hash>,
}

#[derive(Clone, FieldCodec)]
#[field_codec(schema = false)]
pub struct RangeRequest {
    pub start_height: Uint8,
    pub max_blocks: Uint4,
    pub max_bytes: Uint4,
}

#[derive(Clone, FieldCodec)]
#[field_codec(schema = false)]
pub struct RangeResponseHeader {
    pub request: RangeRequest,
    pub latest_height: Uint8,
    pub block_count: Uint4,
}

#[derive(Clone, FieldCodec)]
#[field_codec(schema = false)]
pub struct ErrorResponse {
    pub code: Uint1,
}

impl ErrorResponse {
    pub fn from_failure(reason: Failure) -> Self {
        let code: u8 = match reason {
            Failure::InvalidRequest => 1,
            Failure::Unsupported => 2,
            Failure::NotFound => 3,
            Failure::Pruned => 4,
            Failure::Busy => 5,
            Failure::BudgetTooSmall => 6,
            Failure::BranchChanged => 7,
            Failure::Unknown(n) => n,
        };
        Self { code: code.into() }
    }

    pub fn failure(&self) -> Failure {
        match self.code.uint() {
            1 => Failure::InvalidRequest,
            2 => Failure::Unsupported,
            3 => Failure::NotFound,
            4 => Failure::Pruned,
            5 => Failure::Busy,
            6 => Failure::BudgetTooSmall,
            7 => Failure::BranchChanged,
            n => Failure::Unknown(n),
        }
    }
}
