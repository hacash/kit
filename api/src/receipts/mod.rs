//! Only persisted execution products are reported. Never infer an event from a declaration.
use base::action::{ActionDescribe, TransferAsset};
use base::tx_view::LogEntry;
use base::types::TxProtocol;
use base::ActionOf;
use chain::{ChainConfig, ChainTx};
use engine::receipts::{self as r, BlockReceipts};
use serde_json::{json, Value};
use server::http::Output;
use sys::{errf, Ret, ToHex};

#[derive(serde::Serialize)]
struct Receipt {
    status: &'static str,
    events: Vec<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    gas_used: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    gas_charged: Option<i64>,
}

pub struct EventProfile<C: ChainConfig> {
    pub address_fields: &'static [&'static str],
    pub features: &'static [(&'static str, &'static [r::Selector])],
    /// Diagnostic log rendering for noncommitting trials only.
    pub log: fn(&LogEntry) -> Ret<Value>,
    /// Return None for an unrecognized producer or schema version.
    pub extension:
        fn(r::EventKind, &[u8], &str, Option<&ActionOf<C::Engine>>) -> Ret<Option<Value>>,
}

const COMMON: &[(&str, &[r::Selector])] = &[
    ("gas", r::GAS),
    ("ast", r::AST),
    ("transfer", r::TRANSFER),
    ("log", r::LOG),
    ("tex", r::TEX),
    ("fee", r::FEE),
    ("gas_fee", r::GAS_FEE),
    ("reward", r::REWARD),
    ("burn", r::BURN),
];

impl<C: ChainConfig> Copy for EventProfile<C> {}
impl<C: ChainConfig> Clone for EventProfile<C> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<C: ChainConfig> Default for EventProfile<C> {
    fn default() -> Self {
        Self {
            address_fields: &[],
            features: &[],
            log: |log| Ok(json!({"topic":log.topic,"data":log.data.to_hex()})),
            extension: |_, _, _, _| Ok(None),
        }
    }
}

impl<C: ChainConfig> EventProfile<C> {
    pub(super) fn selection(self) -> r::Features {
        r::Features::from_groups(COMMON.iter().chain(self.features).map(|&(_, group)| group))
    }

    pub fn names(self, features: &r::Features) -> Vec<&'static str> {
        COMMON
            .iter()
            .chain(self.features)
            .filter_map(|&(name, group)| {
                (!group.is_empty() && group.iter().all(|&s| features.contains(s))).then_some(name)
            })
            .collect()
    }

    /// Keep complete groups in features. Describe partial or custom
    /// selections exactly without enlarging ordinary full-coverage pages.
    pub(super) fn coverage(self, out: &mut Value, features: &r::Features) {
        let names = self.names(features);
        let groups = COMMON.iter().chain(self.features);
        if features.selectors().iter().any(|s| {
            !groups
                .clone()
                .any(|(name, group)| names.contains(name) && group.contains(s))
        }) {
            out["selectors"] = json!(features
                .selectors()
                .iter()
                .map(|s| [s.namespace, s.code])
                .collect::<Vec<_>>());
        }
        out["features"] = json!(names);
    }

    pub(super) fn status(self, config: Option<r::ReceiptConfig>) -> Value {
        match config {
            None => json!({"enabled":false}),
            Some(c) => {
                let mut v =
                    json!({"enabled":true,"open_height":c.open_height,"keep_blocks":c.keep_blocks});
                self.coverage(&mut v, &c.features);
                v
            }
        }
    }
}

pub(super) fn asset(a: &TransferAsset, unit: &str) -> Value {
    match a {
        TransferAsset::Hac(v) => json!({"type":"hac","amount":v.to_unit_string(unit)}),
        TransferAsset::Sat(v) => json!({"type":"sat","amount":v.uint().to_string()}),
        TransferAsset::Diamond(v) => json!({"type":"hacd","diamonds":v.readable()}),
        TransferAsset::Asset(v) => {
            json!({"type":"asset","serial":v.serial.uint().to_string(),"amount":v.amount.uint().to_string()})
        }
    }
}

// IF paths include the branch's implicit SELECT before the action index.
mod events;
impl<C: ChainConfig> EventProfile<C>
where
    ActionOf<C::Engine>: ActionDescribe,
{
    pub fn block_events(
        self,
        r: &BlockReceipts,
        unit: &str,
        ctx: chain_policy::DecodeContext,
    ) -> Ret<Value> {
        Ok(Value::Array(
            r.block_events
                .iter()
                .enumerate()
                .map(|(i, e)| self.event(e, i, &[], unit, ctx))
                .collect::<Ret<_>>()?,
        ))
    }

    pub(super) fn block(
        self,
        block: &chain::ChainBlock<C>,
        record: Option<&BlockReceipts>,
        stable: bool,
        unit: &str,
        ctx: chain_policy::DecodeContext,
        size: usize,
    ) -> Ret<Output> {
        let mut v = json!({
            "ret":0,"height":block.block().header.height,"block_hash":block.hash().as_ref().to_hex(),
            "timestamp":block.block().header.timestamp.value(),"stable":stable,"available":record.is_some()
        });
        if let Some(r) = record {
            self.coverage(&mut v, &r.features);
            let mut rows = Vec::with_capacity(r.transactions.len());
            v["transactions"] = json!([]);
            v["block_events"] = self.block_events(r, unit, ctx)?;
            let mut used = server::encoded_len(&v);
            if used > size {
                return Err(errf!("block receipts exceed size; use cursor"));
            }
            for (i, t) in block.block().txs.iter().enumerate() {
                let mut row = self.tx_fields(r, t, i, unit, ctx)?;
                row["tx_id"] = json!(t.id().as_ref().to_hex());
                row["tx_index"] = json!(i);
                used += server::encoded_len(&row) + usize::from(i > 0);
                if used > size {
                    return Err(errf!("block receipts exceed size; use cursor"));
                }
                rows.push(row);
            }
            v["transactions"] = Value::Array(rows);
        }
        if record.is_none() && server::encoded_len(&v) > size {
            return Err(errf!("block receipts exceed size; use cursor"));
        }
        Ok(Output::Json(v))
    }

    pub(super) fn receipt(
        self,
        block: Option<&BlockReceipts>,
        tx: &ChainTx<C>,
        index: usize,
        unit: &str,
        ctx: chain_policy::DecodeContext,
    ) -> Ret<Value> {
        let Some(block) = block else {
            return Ok(json!({"available":false}));
        };
        let mut v = self.tx_fields(block, tx, index, unit, ctx)?;
        v["available"] = json!(true);
        self.coverage(&mut v, &block.features);
        Ok(v)
    }

    fn tx_fields(
        self,
        block: &BlockReceipts,
        tx: &ChainTx<C>,
        index: usize,
        unit: &str,
        ctx: chain_policy::DecodeContext,
    ) -> Ret<Value> {
        let r = block
            .transactions
            .get(index)
            .ok_or_else(|| errf!("missing transaction receipt"))?;
        self.tx_events(r, tx, &block.features, unit, ctx)
    }

    pub fn tx_events(
        self,
        r: &r::TxReceipt,
        tx: &ChainTx<C>,
        features: &r::Features,
        unit: &str,
        ctx: chain_policy::DecodeContext,
    ) -> Ret<Value> {
        let events = r
            .events
            .iter()
            .enumerate()
            .map(|(i, e)| self.event(e, i, tx.tx().actions(), unit, ctx))
            .collect::<Ret<Vec<_>>>()?;
        let gas = features.any(r::GAS);
        Ok(json!(Receipt {
            status: "applied",
            events,
            gas_used: gas.then_some(r.gas_used),
            gas_charged: gas.then_some(r.gas_charged),
        }))
    }
}
