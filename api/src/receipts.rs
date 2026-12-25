//! Only persisted execution products are reported. Never infer an event from a declaration.
use super::*;
use base::{
    action::{ActionConf, TransferAsset},
    tx_view::LogEntry,
    types::TxProtocol,
};
use engine::receipts::{self as r, BlockReceipts, Event, EventData, TexValue};

pub struct EventProfile<C: ChainConfig> {
    pub address_fields: &'static [&'static str],
    pub features: &'static [(&'static str, u64)],
    pub protocol: fn(u16, &[u8], &str, Option<&ActionOf<C::Engine>>) -> Ret<Value>,
}

const COMMON: &[(&str, u64)] = &[
    ("gas", r::GAS),
    ("ast", r::AST),
    ("maincall_return", r::MAINCALL_RETURN),
    ("transfer", r::TRANSFER),
    ("contract_log", r::CONTRACT_LOG),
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
            protocol: |_, data, _, _| Ok(json!({"type":"protocol","data":data.to_hex()})),
        }
    }
}

impl<C: ChainConfig> EventProfile<C> {
    pub(super) fn mask(self) -> u64 {
        COMMON
            .iter()
            .chain(self.features)
            .fold(0, |mask, (_, bit)| mask | bit)
    }
    pub(super) fn names(self, mask: u64) -> Vec<&'static str> {
        COMMON
            .iter()
            .chain(self.features)
            .filter_map(|&(name, bit)| (mask & bit != 0).then_some(name))
            .collect()
    }

    pub(super) fn status(self, config: Option<r::ReceiptConfig>) -> Value {
        match config {
            None => json!({"enabled":false}),
            Some(c) => {
                json!({"enabled":true,"open_height":c.open_height,"keep_blocks":c.keep_blocks,"features":self.names(c.features)})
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

pub(super) fn log_json(log: &LogEntry) -> Ret<Value> {
    #[cfg(feature = "hvm")]
    if log.topic == "vm.log" {
        return contracts::log_json(log);
    }
    Ok(json!({"topic":log.topic,"data":log.data.to_hex()}))
}

// IF paths include the branch's implicit SELECT before the action index.
fn source<'a, A: ActionConf>(actions: &'a [A], path: &[u32]) -> Option<&'a A> {
    let (index, mut tail) = path.split_first()?;
    let mut action = actions.get(*index as usize)?;
    while !tail.is_empty() {
        let nested = action.nested()?;
        let branch = if nested.branches.len() == 1 {
            0
        } else {
            let (b, rest) = tail.split_first()?;
            tail = rest;
            *b as usize
        };
        let (i, rest) = tail.split_first()?;
        action = *nested.branches.get(branch)?.get(*i as usize)?;
        tail = rest;
    }
    Some(action)
}

impl<C: ChainConfig> EventProfile<C>
where
    ActionOf<C::Engine>: ActionDescribe,
{
    pub(super) fn event(
        self,
        e: &Event,
        index: usize,
        actions: &[ActionOf<C::Engine>],
        unit: &str,
    ) -> Ret<Value> {
        use EventData::*;
        let mut v = match &e.data {
            AstSelect { count, selected } => {
                let indexes = (0..*count as usize)
                    .filter(|i| selected[i / 8] & (1 << (i % 8)) != 0)
                    .collect::<Vec<_>>();
                json!({"type":"ast_select","count":count,"selected":indexes})
            }
            AstIf { condition } => {
                json!({"type":"ast_if","condition":condition,"branch":if *condition{"then"}else{"else"}})
            }
            MainCallReturn { value } => {
                #[cfg(feature = "hvm")]
                let result = contracts::returned(value)?;
                #[cfg(not(feature = "hvm"))]
                let result = json!({"type":"raw","value":value.to_hex()});
                json!({"type":"maincall_return","return_value":result,"encoded":value.to_hex()})
            }
            Transfer { transfer: t } => {
                json!({"type":"transfer","kind":t.action_kind,"from":t.from.to_readable(),"to":t.to.to_readable(),"asset":asset(&t.asset,unit)})
            }
            ContractLog(log) => {
                let mut data = log_json(log)?;
                data["type"] = json!("contract_log");
                data
            }
            TexDirected {
                kind,
                repeat,
                cell,
                from,
                to,
                asset: a,
            } => {
                json!({"type":"tex_directed","kind":kind,"repeat":repeat,"cell":cell,"from":from.to_readable(),"to":to.to_readable(),"asset":asset(a,unit)})
            }
            TexEscrow {
                kind,
                repeat,
                cell,
                owner,
                pay,
                value,
            } => {
                let a = match value {
                    TexValue::Asset(a) => asset(a, unit),
                    TexValue::DiamondCount(n) => json!({"type":"hacd","count":n}),
                };
                json!({"type":"tex_escrow","kind":kind,"repeat":repeat,"cell":cell,"owner":owner.to_readable(),"pay":pay,"asset":a})
            }
            TexDelivery { from, to, asset: a } => {
                json!({"type":"tex_delivery","from":from.to_readable(),"to":to.to_readable(),"asset":asset(a,unit)})
            }
            Fee {
                payer,
                paid,
                received,
            } => {
                json!({"type":"fee","payer":payer.to_readable(),"paid":paid.to_unit_string(unit),"received":received.to_unit_string(unit)})
            }
            GasFee {
                payer,
                escrow,
                refund,
                burned,
            } => {
                json!({"type":"gas_fee","payer":payer.to_readable(),"escrow":escrow.to_unit_string(unit),"refund":refund.to_unit_string(unit),"burned":burned.to_unit_string(unit)})
            }
            Reward { receiver, amount } => {
                json!({"type":"reward","receiver":receiver.to_readable(),"amount":amount.to_unit_string(unit)})
            }
            Burn {
                owner,
                asset: a,
                kind,
            } => {
                json!({"type":"burn","kind":kind,"owner":owner.to_readable(),"asset":asset(a,unit)})
            }
            FeeCredit { receiver, amount } => {
                json!({"type":"fee_credit","receiver":receiver.to_readable(),"amount":amount.to_unit_string(unit)})
            }
            Protocol { kind, data } => {
                let action = source(actions, e.path.as_slice()).filter(|a| a.kind() == *kind);
                let mut fields = (self.protocol)(*kind, data, unit, action)?;
                fields["kind"] = json!(kind);
                if let Some(action) = action {
                    fields["action"] = transactions::action_json(action)?;
                }
                fields
            }
        };
        v["event_index"] = json!(index);
        v["path"] = json!(e.path.as_slice());
        Ok(v)
    }

    pub(super) fn block_events(self, r: &BlockReceipts, unit: &str) -> Ret<Value> {
        Ok(Value::Array(
            r.block_events
                .iter()
                .enumerate()
                .map(|(i, e)| self.event(e, i, &[], unit))
                .collect::<Ret<_>>()?,
        ))
    }

    pub(super) fn block(
        self,
        block: &chain::ChainBlock<C>,
        record: Option<&BlockReceipts>,
        stable: bool,
        unit: &str,
        size: usize,
    ) -> Ret<Output> {
        let mut v = json!({
            "ret":0,"height":block.block().header.height,"block_hash":block.hash().as_ref().to_hex(),
            "timestamp":block.block().header.timestamp.value(),"stable":stable,"available":record.is_some()
        });
        if let Some(r) = record {
            v["features"] = json!(self.names(r.features));
            let mut rows = Vec::with_capacity(r.transactions.len());
            let mut used = 0;
            for (i, t) in block.block().txs.iter().enumerate() {
                let mut row = self.tx_fields(r, t, i, unit)?;
                row["tx_hash"] = json!(t.hash().as_ref().to_hex());
                row["tx_index"] = json!(i);
                used += row.to_string().len();
                if used > size {
                    return Err(errf!("block receipts exceed size; use cursor"));
                }
                rows.push(row);
            }
            v["transactions"] = Value::Array(rows);
            v["block_events"] = self.block_events(r, unit)?;
        }
        if v.to_string().len() > size {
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
    ) -> Ret<Value> {
        let Some(block) = block else {
            return Ok(json!({"available":false}));
        };
        let mut v = self.tx_fields(block, tx, index, unit)?;
        v["available"] = json!(true);
        v["features"] = json!(self.names(block.features));
        Ok(v)
    }

    fn tx_fields(
        self,
        block: &BlockReceipts,
        tx: &ChainTx<C>,
        index: usize,
        unit: &str,
    ) -> Ret<Value> {
        let r = block
            .transactions
            .get(index)
            .ok_or_else(|| errf!("missing transaction receipt"))?;
        self.tx_events(r, tx, block.features, unit)
    }

    pub(super) fn tx_events(
        self,
        r: &r::TxReceipt,
        tx: &ChainTx<C>,
        features: u64,
        unit: &str,
    ) -> Ret<Value> {
        let events = r
            .events
            .iter()
            .enumerate()
            .map(|(i, e)| self.event(e, i, tx.tx().actions(), unit))
            .collect::<Ret<Vec<_>>>()?;
        let mut v = json!({"status":"applied"});
        v["events"] = Value::Array(events);
        if features & r::GAS != 0 {
            v["gas_used"] = json!(r.gas_used);
            v["gas_charged"] = json!(r.gas_charged);
        }
        Ok(v)
    }
}
