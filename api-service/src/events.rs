//! Filter receipt events without depending on node-specific rendering.
use crate::Query;
use engine::receipts::{BlockReceipts, Event};
use field::Address;
use serde_json::Value;
use sys::{Ret, ToHex};

pub struct Filter<'a> {
    types: Vec<&'a str>,
    namespace: Option<u16>,
    code: Option<u16>,
    version: Option<u8>,
    kind: Option<u16>,
    asset: Option<&'a str>,
    address_fields: &'static [&'static str],
    fields: Vec<(&'static str, String)>,
}
impl<'a> Filter<'a> {
    pub fn parse(
        q: &'a Query,
        address_fields: &'static [&'static str],
        ctx: chain_policy::DecodeContext,
    ) -> Ret<Self> {
        let mut fields = Vec::new();
        for key in ["address", "from", "to"] {
            if let Some(s) = q.get(key) {
                fields.push((key, Address::from_readable(s, ctx)?.to_readable()))
            }
        }
        for key in ["topic0", "topic1", "topic2", "topic3"] {
            if let Some(s) = q.get(key) {
                let s = s.trim_prefix("0x");
                fields.push((
                    key,
                    sys::bytes_from_hex(s.as_bytes(), s.len() / 2)?.to_hex(),
                ))
            }
        }
        Ok(Self {
            address_fields,
            types: q
                .get("type")
                .map(|s| s.split(',').collect())
                .unwrap_or_default(),
            namespace: q.parse("namespace")?,
            code: q.parse("code")?,
            version: q.parse("version")?,
            kind: q.parse("kind")?,
            asset: q.get("asset"),
            fields,
        })
    }
    // Producer-defined names and business fields are matched after rendering.
    pub fn candidate(&self, event: &Event) -> bool {
        self.namespace.is_none_or(|n| n == event.kind.namespace)
            && self.code.is_none_or(|n| n == event.kind.code)
            && self.version.is_none_or(|n| n == event.kind.version)
    }

    pub fn matches(&self, v: &Value) -> bool {
        (self.types.is_empty() || self.types.iter().any(|ty| v["type"] == *ty))
            && self.kind.is_none_or(|k| v["kind"] == k)
            && self.asset.is_none_or(|a| v["asset"]["type"] == a)
            && self.fields.iter().all(|(key, s)| {
                if *key == "address" {
                    ["address", "from", "to", "owner", "payer", "receiver"]
                        .iter()
                        .chain(self.address_fields)
                        .any(|field| v[*field] == *s)
                } else {
                    v[*key] == *s
                }
            })
    }
}

// The block ordinal includes all events, independent of filters. Settlement
// follows transaction events and has no transaction identity.
pub fn entries(record: &BlockReceipts) -> impl Iterator<Item = (Option<usize>, usize, &Event)> {
    record
        .transactions
        .iter()
        .enumerate()
        .flat_map(|(tx, r)| {
            r.events
                .iter()
                .enumerate()
                .map(move |(i, e)| (Some(tx), i, e))
        })
        .chain(
            record
                .block_events
                .iter()
                .enumerate()
                .map(|(i, e)| (None, i, e)),
        )
}
