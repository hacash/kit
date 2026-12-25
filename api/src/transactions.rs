use super::*;
use base::{
    action::{intent_against, ActionConf, TransferAsset},
    corestate::CoreStateRead,
    types::{tx::verify_one_sign, TxProtocol, TxSign},
};
use chain::ChainReader;
use field::Json;

pub fn action_json(a: &impl ActionDescribe) -> Ret<Value> {
    let mut out = Json::new();
    a.to_json(&mut out);
    serde_json::from_str(&out.into_string()).map_err(|e| errf!("invalid action JSON: {e}"))
}

pub(super) fn describe<C: ChainConfig>(
    p: &Query,
    t: &ChainTx<C>,
    deploy: fn(&ChainTx<C>) -> Option<Address>,
) -> Ret<Value>
where
    ActionOf<C::Engine>: ActionDescribe,
{
    let tx = t.tx();
    let unit = p.unit()?;
    let mut v = json!({
        "hash": t.hash().as_ref().to_hex(),
        "hash_with_fee": t.hash_with_fee().as_ref().to_hex(),
        "type": tx.ty(),
        "timestamp": tx.timestamp().value(),
        "main_address": tx.main().to_readable(),
        "addresses": tx.addrs().iter().map(Address::to_readable).collect::<Vec<_>>(),
        "fee": tx.fee().to_unit_string(unit),
        "fee_got": tx.fee_got().to_unit_string(unit),
        "billing_size": tx.billing_size()?,
        "action_count": tx.actions().len()
    });
    if let Some(reward) = tx.block_reward() {
        v["reward"] = json!(reward.to_unit_string(unit));
    }
    if let Some(message) = tx.block_message() {
        v["message"] = json!(sys::left_readable_string(message.as_ref()));
    }
    if let Some(addr) = deploy(t) {
        v["contract_address"] = json!(addr.to_readable())
    }
    if let Some(gas) = tx.gas_max_byte() {
        v["gas_max"] = json!(gas)
    }
    if p.include("body") {
        v["body"] = json!(t.bytes().as_ref().to_hex());
    }
    if p.include("actions") {
        v["actions"] = Value::Array(
            tx.actions()
                .iter()
                .map(|a| action_json(a))
                .collect::<Ret<_>>()?,
        );
    }
    if p.include("description") {
        v["description"] = json!(format!(
            "Main account {} pay {} HAC tx fee",
            tx.main().to_readable(),
            tx.fee().to_unit_string(unit)
        ));
        v["descriptions"] = json!(tx
            .actions()
            .iter()
            .map(ActionDescribe::description)
            .collect::<Vec<_>>());
    }
    if p.include("signatures") {
        let signatures = tx
            .req_sign()?
            .into_iter()
            .map(|addr| {
                let digest = t.sign_hash_for(&addr);
                json!({
                    "address": addr.to_readable(),
                    "sign_hash": digest.as_ref().to_hex(),
                    "complete": verify_one_sign(&digest, &addr, tx.signs()).is_ok()
                })
            })
            .collect();
        v["signatures"] = Value::Array(signatures);
    }
    Ok(v)
}

// Select declarations only. Executed branches and VM transfers belong to receipts.
struct TransferFilter {
    from: Option<Address>,
    to: Option<Address>,
    coins: String,
    serials: Vec<u64>,
}

impl TransferFilter {
    fn parse(p: &Query) -> Ret<Self> {
        let (coins, serials) = p.coins("hsda")?;
        Ok(Self {
            from: p.get("from").map(Address::from_readable).transpose()?,
            to: p.get("to").map(Address::from_readable).transpose()?,
            coins,
            serials,
        })
    }
    fn scan<C: ChainConfig>(&self, t: &ChainTx<C>, unit: &str) -> Ret<Value>
    where
        ActionOf<C::Engine>: ActionDescribe,
    {
        let tx = t.tx();
        let addrs = tx.addrs();
        let coins = &self.coins;
        let serials = &self.serials;
        let mut transfers = Vec::new();
        for (index, a) in tx.actions().iter().enumerate() {
            let Some(intent) = a.declared_intent() else {
                continue;
            };
            let selected = match &intent.asset {
                TransferAsset::Hac(_) => coins.contains('h'),
                TransferAsset::Sat(_) => coins.contains('s'),
                TransferAsset::Diamond(_) => coins.contains('d'),
                TransferAsset::Asset(v) => {
                    coins.contains('a')
                        && (serials.is_empty() || serials.contains(&v.serial.uint()))
                }
            };
            if !selected {
                continue;
            }
            let (src, dst) = intent_against(&intent, &tx.main(), &addrs)?;
            if self.from.is_some_and(|x| x != src) || self.to.is_some_and(|x| x != dst) {
                continue;
            }
            let row = json!({
                "action_index": index, "from":src.to_readable(),"to":dst.to_readable(),
                "asset":receipts::asset(&intent.asset,unit),"action":action_json(a)?
            });
            transfers.push(row);
        }
        Ok(json!({
            "hash": t.hash().as_ref().to_hex(),
            "timestamp": tx.timestamp().value(),
            "main_address": tx.main().to_readable(),
            "transfers": transfers
        }))
    }
}

pub fn register<C: ChainConfig + 'static, X: ExtensionObject>(
    routes: &mut Routes,
    reader: ChainReader<C>,
    pool: Arc<NodeTransactions<C, X>>,
    deploy: fn(&ChainTx<C>) -> Option<Address>,
    max_size: usize,
    events: EventProfile<C>,
) where
    ActionOf<C::Engine>: ActionDescribe,
{
    for path in ["/transaction", "/transfer", "/receipt"] {
        let r = reader.clone();
        let pool = pool.clone();
        routes.register(path, false, move |params, _| {
            let p = Query(params);
            let only = path == "/receipt";
            let include = only || (path == "/transaction" && p.include("receipt"));
            let hash = p.hash()?;
            let height = p.parse::<u64>("height")?;
            let index = p.parse::<usize>("tx_index")?;
            let transfers = (path == "/transfer")
                .then(|| TransferFilter::parse(&p))
                .transpose()?;
            let unit = p.unit()?;
            let render = |tx: &ChainTx<C>| {
                if only {
                    Ok(json!({"tx_hash":tx.hash().as_ref().to_hex()}))
                } else if let Some(filter) = &transfers {
                    filter.scan::<C>(tx, unit)
                } else {
                    describe::<C>(&p, tx, deploy)
                }
            };
            let stable_only = p.flag("confirm")?;
            read_history(&r, stable_only && hash.is_none(), |head, state| {
                let load = |height: u64,
                            count: usize|
                 -> Ret<Option<Arc<engine::receipts::BlockReceipts>>> {
                    if !include {
                        return Ok(None);
                    }
                    let record = head.receipts(height)?;
                    if record
                        .as_ref()
                        .is_some_and(|r| r.transactions.len() != count)
                    {
                        return Err(errf!("receipt transaction count mismatch"));
                    }
                    Ok(record)
                };
                let confirmed = |block: &chain::ChainBlock<C>,
                                 index: usize,
                                 record: Option<&engine::receipts::BlockReceipts>|
                 -> Ret<Value> {
                    let height = block.block().header.height;
                    let tx = &block.block().txs[index];
                    let mut v = if only { Value::Null } else { render(tx)? };
                    if include {
                        let receipt = events.receipt(record, tx, index, unit)?;
                        if only {
                            v = receipt;
                            v["tx_hash"] = json!(tx.hash().as_ref().to_hex());
                        } else {
                            v["receipt"] = receipt
                        }
                    }
                    v["stable"] = json!(height <= head.stable);
                    v["pending"] = json!(false);
                    v["block"] = json!({
                        "height": height,
                        "hash": block.hash().as_ref().to_hex(),
                        "timestamp": block.block().header.timestamp.value(),
                        "tx_index": index
                    });
                    v["confirmations"] = json!(head.latest - height);
                    Ok(v)
                };
                if stable_only && height.is_some_and(|h| h > head.stable && h <= head.latest) {
                    return Ok(Output::Json(json!({"unstable":true})));
                }
                if let (true, Some(h), None, None, None) =
                    (only, height, hash, index, p.get("cursor"))
                {
                    let block = head.block(h)?;
                    let stable = h <= head.stable;
                    let record = load(h, block.block().txs.len())?;
                    return events.block(
                        &block,
                        record.as_deref(),
                        stable,
                        unit,
                        p.size(max_size)?,
                    );
                }
                if p.get("cursor").is_some() {
                    if hash.is_some() || height.is_some() || index.is_some() {
                        return Err(errf!("cursor conflicts with transaction selector"));
                    }
                    let (mut h, mut i) = p.scan_cursor(None)?;
                    let limit = p.limit(usize::MAX)?;
                    let tip = head.latest;
                    let end = head.end.min(p.parse("end_height")?.unwrap_or(head.end));
                    let mut page = Page::new(tip, p.size(max_size)?);
                    while h <= end {
                        let b = head.block(h)?;
                        let len = b.block().txs.len();
                        if i >= len {
                            return Err(errf!("cursor index out of range"));
                        }
                        let record = load(h, len)?;
                        while i < len {
                            let next = if i + 1 < len {
                                json!(format!("{h}:{}", i + 1))
                            } else if h < end {
                                json!(format!("{}:0", h + 1))
                            } else {
                                Value::Null
                            };
                            let mut item = confirmed(&b, i, record.as_deref())?;
                            // Emit settlement exactly once, on the final receipt of this block.
                            if include && i + 1 == len {
                                if let Some(r) = record.as_deref() {
                                    item["block_events"] = events.block_events(r, unit)?;
                                }
                            }
                            if !page.push(item, next)? || page.len() == limit {
                                return page.finish();
                            }
                            i += 1;
                        }
                        h += 1;
                        i = 0;
                    }
                    return page.finish();
                }
                let height = match (hash, height, index) {
                    (None, Some(h), Some(_)) => h,
                    (Some(id), None, None) => match CoreStateRead::wrap(state).tx_exist(&id)? {
                        Some(h) => h.uint(),
                        None => {
                            let t = pool
                                .pool()
                                .get(&id)?
                                .ok_or_else(|| errf!("transaction not found"))?;
                            if stable_only {
                                return Ok(Output::Json(json!({"pending":true,"unstable":true})));
                            }
                            let mut v = render(&t)?;
                            if only {
                                v["available"] = json!(false)
                            } else if include {
                                v["receipt"] = json!({"available":false})
                            }
                            v["pending"] = json!(true);
                            return Ok(Output::Json(v));
                        }
                    },
                    _ => return Err(errf!("provide hash or height and tx_index")),
                };
                let block = head.block(height)?;
                let txs = &block.block().txs;
                let index = index
                    .or_else(|| txs.iter().position(|tx| Some(tx.hash()) == hash))
                    .ok_or_else(|| errf!("transaction not found in block"))?;
                txs.get(index)
                    .ok_or_else(|| errf!("tx_index out of range"))?;
                if stable_only && height > head.stable {
                    return Ok(Output::Json(json!({"unstable":true})));
                }
                let record = load(height, txs.len())?;
                Ok(Output::Json(confirmed(&block, index, record.as_deref())?))
            })
        });
    }
}
