use api_service::ChainQuery;
use base::action::ActionDescribe;
use base::corestate::CoreStateRead;
use base::state::StateRead;
use base::types::TxProtocol;
use base::ActionOf;
use chain::{ChainConfig, ChainReader};
use serde_json::{json, Value};
use server::http::{Output, Routes};
use sys::{errf, Ret, ToHex};

use crate::{read_history, EventProfile, History, Page, Query, ScanRange};

pub use api_service::events::{entries, Filter};

fn cursor(height: u64, ordinal: usize, end: u64) -> Value {
    if height > end {
        Value::Null
    } else {
        json!(format!("{height}:{ordinal}"))
    }
}

pub fn register<C: ChainConfig + 'static>(
    routes: &mut Routes,
    reader: ChainReader<C>,
    profile: EventProfile<C>,
    max_size: usize,
) where
    ActionOf<C::Engine>: ActionDescribe,
{
    routes.register("/events", false, move |params, _| {
        let q = Query(params);
        read_history(
            &reader,
            q.flag("confirm")? && q.get("id").is_none(),
            |head, state| scan(&q, head, state, profile, max_size),
        )
    });
}

fn scan<C: ChainConfig>(
    q: &Query,
    head: &History<'_, C>,
    state: &dyn StateRead,
    profile: EventProfile<C>,
    max_size: usize,
) -> Ret<Output>
where
    ActionOf<C::Engine>: ActionDescribe,
{
    let filter = Filter::parse(q, profile.address_fields, state.decode_context())?;
    let tx_id = q.tx_id()?;
    let height = q.parse::<u64>("height")?;
    let tx = q.parse::<usize>("tx_index")?;
    if tx_id.is_some() && (height.is_some() || tx.is_some()) || tx.is_some() && height.is_none() {
        return Err(errf!("provide id or height with optional tx_index"));
    }
    let limit = q.limit(usize::MAX)?;
    let unit = q.unit()?;
    let size = q.size(max_size)?;

    let tip = head.latest;
    let stable = head.stable;
    let single = if let Some(tx_id) = tx_id {
        Some(
            CoreStateRead::wrap(state)
                .tx_exist(&tx_id)?
                .ok_or_else(|| errf!("transaction not confirmed"))?
                .uint(),
        )
    } else {
        height
    };
    let Some(ScanRange {
        start: mut h,
        mut offset,
        stop,
        end,
    }) = head.scan_range(q, single)?
    else {
        return head.single(q, "/events", json!({"unstable":true}));
    };
    head.paged(
        q,
        "/events",
        end,
        crate::ReceiptCursor::Height,
        size,
        |end, size| {
            let stop = stop.min(end);
            // A page has one selection, so gaps and feature changes are visible.
            let mut record = if h <= end { head.receipts(h)? } else { None };
            let features = record.as_ref().map(|r| r.features.clone());
            let mut envelope = json!({
                "start_height":h, "target_height":end,
                "ret":0,"latest_height":tip,"stable_height":stable,"available":features.is_some(),
                "features":profile.names(&features.clone().unwrap_or_default()),"list":[],"next_cursor":null
            });
            if q.include("context") {
                envelope["coverage"] = json!(if features.is_some() {
                    "collected"
                } else {
                    "not_collected"
                });
            }
            let mut page = Page::with_response(envelope, size);
            while h <= stop {
                if record.as_ref().map(|r| r.features.clone()) != features {
                    break;
                }
                if let Some(r) = &record {
                    let block = head.block(h)?;
                    let txs = &block.block().txs;
                    if r.transactions.len() != txs.len() {
                        return Err(errf!("receipt transaction count mismatch"));
                    }
                    let selected = if let Some(tx_id) = tx_id {
                        Some(
                            txs.iter()
                                .position(|t| t.id() == tx_id)
                                .ok_or_else(|| errf!("transaction not in indexed block"))?,
                        )
                    } else {
                        tx
                    };
                    if selected.is_some_and(|i| i >= txs.len()) {
                        return Err(errf!("tx_index out of range"));
                    }
                    let total = r.transactions.iter().map(|t| t.events.len()).sum::<usize>()
                        + r.block_events.len();
                    if offset > total {
                        return Err(errf!("event cursor out of range"));
                    }
                    for (ordinal, (pos, i, event)) in entries(r).enumerate().skip(offset) {
                        if (selected.is_some() && pos != selected) || !filter.candidate(event) {
                            continue;
                        }
                        let t = pos.map(|p| &txs[p]);
                        let mut row = profile.event(
                            event,
                            i,
                            t.map_or(&[][..], |t| t.tx().actions()),
                            unit,state.decode_context(),
                        )?;
                        if !filter.matches(&row) {
                            continue;
                        }
                        row["height"] = json!(h);
                        row["block_hash"] = json!(r.block_hash.as_ref().to_hex());
                        row["timestamp"] = json!(block.block().header.timestamp.value());
                        row["tx_index"] = json!(pos);
                        row["tx_id"] = json!(t.map(|t| t.id().as_ref().to_hex()));
                        row["ordinal"] = json!(ordinal);
                        let next = if ordinal + 1 < total {
                            cursor(h, ordinal + 1, end)
                        } else {
                            cursor(h + 1, 0, end)
                        };
                        if !page.push(row, next)? || page.len() == limit {
                            return page.finish();
                        }
                    }
                }
                h += 1;
                offset = 0;
                if h <= stop {
                    record = head.receipts(h)?;
                }
            }
            page.finish_at(cursor(h, 0, end))
        },
    )
}
