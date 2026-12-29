//! Bound and decode transaction input using the host chain's codec and policy.
use crate::Query;
use chain::{ChainConfig, ChainTx};
use serde_json::Value;
use sys::{errf, Ret};

pub struct TxInput<C: ChainConfig> {
    codec: chain::ChainCodec<C>,
    max: usize,
    validate: fn(&ChainTx<C>) -> sys::Rerr,
}

impl<C: ChainConfig + 'static> TxInput<C> {
    pub fn new(
        codec: chain::ChainCodec<C>,
        max: usize,
        validate: fn(&ChainTx<C>) -> sys::Rerr,
    ) -> Self {
        Self {
            codec,
            max,
            validate,
        }
    }

    pub fn max_bytes(&self) -> usize {
        self.max
    }

    pub fn codec(&self) -> &chain::ChainCodec<C> {
        &self.codec
    }

    pub fn validate(&self, tx: &ChainTx<C>) -> sys::Rerr {
        (self.validate)(tx)
    }

    pub fn decode(&self, raw: Vec<u8>) -> Ret<ChainTx<C>> {
        let bound = self.codec.decode_tx(sys::Bytes::from_vec(raw))?;
        let tx = self.codec.network_tx(&bound)?;
        (self.validate)(tx)?;
        Ok(tx.clone())
    }

    pub fn wire(&self, p: &Query, body: &[u8]) -> Ret<ChainTx<C>> {
        self.decode_wire(p.get("encoding").unwrap_or("raw"), body)
    }

    pub fn decode_wire(&self, encoding: &str, body: &[u8]) -> Ret<ChainTx<C>> {
        let raw = match encoding {
            "raw" if body.len() <= self.max => body.to_vec(),
            "hex" if body.len() <= self.max * 2 => sys::bytes_from_hex(body, body.len() / 2)?,
            "raw" | "hex" => return Err(errf!("transaction exceeds ingress byte limit")),
            _ => return Err(errf!("expected raw or hex transaction")),
        };
        self.decode(raw)
    }

    // The VM tools also send plain hex and {"hex":"..."} without an encoding.
    pub fn simulation_tx(&self, p: &Query, body: &[u8]) -> Ret<ChainTx<C>> {
        let text = body.trim_ascii();
        let input;
        let hex = match p.get("encoding") {
            Some("raw") => return self.decode_wire("raw", body),
            Some("json") | None if text.starts_with(b"{") => {
                input = serde_json::from_slice::<Value>(text)
                    .map_err(|e| errf!("invalid JSON: {e}"))?;
                input["hex"]
                    .as_str()
                    .ok_or_else(|| errf!("missing hex"))?
                    .as_bytes()
            }
            Some("hex") => text,
            None if text.starts_with(b"0x") || text.iter().all(u8::is_ascii_hexdigit) => text,
            None => return self.decode_wire("raw", body),
            _ => return Err(errf!("expected raw, hex or JSON transaction")),
        };
        self.decode_wire("hex", hex.trim_prefix(b"0x"))
    }
}
