//! Canonical Status payload. Reserved bytes never enter chain state.
use super::Status;
use chain::ParentBind;
use field::{decode_exact, Encode, FieldCodec, Fixed4, Hash, Uint4, Uint8};
use sys::{errc, Ret};

#[derive(Clone, FieldCodec)]
#[field_codec(schema = false)]
struct StatusWire {
    chain_id: Uint4,
    genesis: Hash,
    height: Uint8,
    block_hash: Hash,
    reserved: Fixed4,
}

impl Status {
    /// Payload only, excluding the transport frame.
    pub const WIRE_SIZE: usize = 80;

    pub fn encode(&self) -> Vec<u8> {
        StatusWire {
            chain_id: Uint4::from(self.chain_id),
            genesis: self.genesis,
            height: Uint8::from(self.head.height),
            block_hash: self.head.block_hash,
            reserved: Fixed4::default(),
        }
        .encode()
    }

    pub fn decode_exact(body: &[u8]) -> Ret<Self> {
        let wire: StatusWire = decode_exact(body, (), |_, _| {
            errc(sys::codes::INVALID_FORMAT, "trailing status bytes")
        })?;
        Ok(Self {
            chain_id: wire.chain_id.uint(),
            genesis: wire.genesis,
            head: ParentBind {
                height: wire.height.uint(),
                block_hash: wire.block_hash,
            },
        })
    }
}
