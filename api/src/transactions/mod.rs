mod transfer_filter;
use api_service::ChainQuery;
use transfer_filter::TransferFilter;

use std::sync::Arc;

use base::action::ActionDescribe;
use base::corestate::CoreStateRead;

use base::ActionOf;
use chain::{ChainConfig, ChainReader, ChainTx};
use node::network::ExtensionObject;
use node::transactions::NodeTransactions;
use serde_json::{json, Value};
use server::http::{Output, Routes};
use sys::{errf, Ret, ToHex};

use crate::{EventProfile, Page, Query};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Selector {
    Id(field::Hash),
    Position(u64, usize),
    Block(u64),
    Scan(u64, usize),
}
impl Selector {
    fn parse(p: &Query, only: bool) -> Ret<Self> {
        if p.get("resume").is_some() && p.get("cursor").is_none() {
            return Err(sys::errc("cursor_invalidated", "resume requires cursor"));
        }
        let fields = (p.tx_id()?, p.parse("height")?, p.parse("tx_index")?);
        if p.get("cursor").is_some() {
            if fields != (None, None, None) {
                return Err(sys::errc(
                    "invalid_selector",
                    "cursor conflicts with transaction selector",
                ));
            }
            let (h, i) = p.scan_cursor(None)?;
            return Ok(Self::Scan(h, i));
        }
        match fields {
            (Some(id), None, None) => Ok(Self::Id(id)),
            (None, Some(h), Some(i)) => Ok(Self::Position(h, i)),
            (None, Some(h), None) if only => Ok(Self::Block(h)),
            _ => Err(sys::errc(
                "invalid_selector",
                "provide id or height and tx_index",
            )),
        }
    }
}

#[derive(serde::Serialize)]
struct TxLocation {
    height: u64,
    hash: String,
    timestamp: u64,
    tx_index: usize,
}

mod describe;
pub use describe::action_json;
pub(crate) use describe::describe;

pub(crate) enum RewardLookup {
    At(u64),
    Reply(Output),
}

pub(crate) fn reward_lookup<C: ChainConfig + 'static>(
    index: &Arc<api_service::HistoryIndex<C>>,
    head: &crate::History<'_, C>,
    id: field::Hash,
    query: &Query,
    route: &str,
) -> Ret<RewardLookup> {
    let mut heights = index.reward_heights(head, &id)?;
    if heights.is_empty() {
        return Err(sys::errc("transaction_not_found", "transaction not found"));
    }
    if query.flag("confirm")? {
        heights.retain(|&h| h <= head.stable);
    }
    Ok(match heights.as_slice() {
        [] => RewardLookup::Reply(head.single(query, route, json!({"unstable":true}))?),
        [height] => RewardLookup::At(*height),
        _ => RewardLookup::Reply(head.single(
            query,
            route,
            json!({
                "ret":1, "code":"ambiguous_transaction",
                "err":"repeated reward ID, select a height and tx_index=0",
                "tx_id":id.as_ref().to_hex(),"tx_index":0,"heights":heights
            }),
        )?),
    })
}

pub fn register<C: ChainConfig + 'static, X: ExtensionObject>(
    routes: &mut Routes,
    reader: ChainReader<C>,
    pool: Arc<NodeTransactions<C, X>>,
    annotate: fn(&ChainTx<C>, &mut Value),
    max_size: usize,
    events: EventProfile<C>,
) where
    ActionOf<C::Engine>: ActionDescribe,
{
    register_indexed(
        routes,
        api_service::HistoryIndex::new(reader),
        pool,
        annotate,
        max_size,
        events,
    );
}

pub fn register_indexed<C: ChainConfig + 'static, X: ExtensionObject>(
    routes: &mut Routes,
    history: Arc<api_service::HistoryIndex<C>>,
    pool: Arc<NodeTransactions<C, X>>,
    annotate: fn(&ChainTx<C>, &mut Value),
    max_size: usize,
    events: EventProfile<C>,
) where
    ActionOf<C::Engine>: ActionDescribe,
{
    for path in ["/transaction", "/transfer", "/receipt"] {
        let history = history.clone();
        let r = history.reader().clone();
        let pool = pool.clone();
        routes.register(path, false, move |params, _| {
            let p = Query(params);
            let only = path == "/receipt";
            let include = only || (path == "/transaction" && p.include("receipt"));
            let selector = Selector::parse(&p, only)?;
            let (tx_id, height, index) = match selector {
                Selector::Id(id) => (Some(id), None, None),
                Selector::Position(h, i) => (None, Some(h), Some(i)),
                Selector::Block(h) => (None, Some(h), None),
                Selector::Scan(..) => (None, None, None),
            };
            let transfers = (path == "/transfer")
                .then(|| TransferFilter::parse(&p, r.codec().address_policy().context()))
                .transpose()?;
            let unit = p.unit()?;
            let render = |tx: &ChainTx<C>| {
                if only {
                    Ok(json!({"tx_id":tx.id().as_ref().to_hex()}))
                } else if let Some(filter) = &transfers {
                    filter.scan::<C>(tx, unit)
                } else {
                    describe::<C>(&p, tx, annotate, &r.codec().address_policy())
                }
            };
            let stable_only = p.flag("confirm")?;
            history.read_history(stable_only && tx_id.is_none(), |head, state| {
                let load = |h| if include { head.receipts(h) } else { Ok(None) };
                let confirmed = |block: &chain::ChainBlock<C>,
                                 index: usize,
                                 record: Option<&engine::receipts::BlockReceipts>|
                 -> Ret<Value> {
                    let height = block.block().header.height;
                    let tx = &block.block().txs[index];
                    let mut v = if only { Value::Null } else { render(tx)? };
                    if include {
                        let receipt =
                            events.receipt(record, tx, index, unit, state.decode_context())?;
                        if only {
                            v = receipt;
                            v["tx_id"] = json!(tx.id().as_ref().to_hex());
                        } else {
                            v["receipt"] = receipt
                        }
                    }
                    v["stable"] = json!(height <= head.stable);
                    v["pending"] = json!(false);
                    v["block"] = json!(TxLocation {
                        height,
                        hash: block.hash().as_ref().to_hex(),
                        timestamp: block.block().header.timestamp.value(),
                        tx_index: index,
                    });
                    v["confirmations"] = json!(head.latest - height);
                    Ok(v)
                };
                if stable_only && height.is_some_and(|h| h > head.stable && h <= head.latest) {
                    return head.single(&p, path, json!({"unstable":true}));
                }
                if let Selector::Block(h) = selector {
                    let block = head.block(h)?;
                    let stable = h <= head.stable;
                    let record = load(h)?;
                    let result = events.block(
                        &block,
                        record.as_deref(),
                        stable,
                        unit,
                        state.decode_context(),
                        p.size(max_size)?,
                    )?;
                    if let Output::Json(v) = result {
                        let output = head.single(&p, path, v)?;
                        if p.include("context") {
                            return p.enforce_budget(output, max_size);
                        }
                        return Ok(output);
                    }
                    return Ok(result);
                }
                if let Selector::Scan(mut h, mut i) = selector {
                    let limit = p.limit(usize::MAX)?;
                    let tip = head.latest;
                    let end = head.end.min(p.parse("end_height")?.unwrap_or(head.end));
                    let cursor = if include {
                        crate::ReceiptCursor::Height
                    } else {
                        crate::ReceiptCursor::None
                    };
                    return head.paged(&p, path, end, cursor, p.size(max_size)?, |end, size| {
                        let mut page = Page::new(tip, size);
                        while h <= end {
                            let b = head.block(h)?;
                            let len = b.block().txs.len();
                            if i >= len {
                                return Err(errf!("cursor index out of range"));
                            }
                            let record = load(h)?;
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
                                        item["block_events"] =
                                            events.block_events(r, unit, state.decode_context())?;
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
                        page.finish()
                    });
                }
                let height = match selector {
                    Selector::Position(h, _) => h,
                    Selector::Id(id) => match CoreStateRead::wrap(state).tx_exist(&id)? {
                        Some(h) => h.uint(),
                        None => {
                            if let Some(t) = pool.pool().get(&id)? {
                                if stable_only {
                                    return head.single(
                                        &p,
                                        path,
                                        json!({"pending":true,"unstable":true}),
                                    );
                                }
                                let mut v = render(&t)?;
                                if only {
                                    v["available"] = json!(false)
                                } else if include {
                                    v["receipt"] = json!({"available":false})
                                }
                                v["pending"] = json!(true);
                                return head.single(&p, path, v);
                            }
                            match reward_lookup(&history, head, id, &p, path)? {
                                RewardLookup::At(h) => h,
                                RewardLookup::Reply(out) => return p.enforce_budget(out, max_size),
                            }
                        }
                    },
                    _ => unreachable!("scan and block handled above"),
                };
                let block = head.block(height)?;
                let txs = &block.block().txs;
                if stable_only && height > head.stable {
                    return head.single(&p, path, json!({"unstable":true}));
                }
                let index = if let Some(id) = tx_id {
                    let positions = api_service::events::positions(txs, id)?;
                    if positions.len() > 1 {
                        let conflict = json!({
                            "ret":1, "code":"ambiguous_transaction",
                            "err":"multiple executions, select height and tx_index",
                            "tx_id":id.as_ref().to_hex(),"height":height,
                            "block_hash":block.hash().as_ref().to_hex(),"tx_indexes":positions
                        });
                        return p.enforce_budget(Output::Json(conflict), max_size);
                    }
                    positions[0]
                } else {
                    index
                        .filter(|&i| i < txs.len())
                        .ok_or_else(|| errf!("tx_index out of range"))?
                };
                let record = load(height)?;
                head.single(&p, path, confirmed(&block, index, record.as_deref())?)
            })
        });
    }
}
