use api_service::ChainQuery;
use base::action::ActionDescribe;
use base::corestate::CoreStateRead;
use base::state::StateRead;
use base::types::TxProtocol;
use base::ActionOf;
use chain::{ChainConfig, ChainReader};
use serde_json::{json, Value};
use server::http::{Output, Routes};
use std::sync::Arc;
use sys::{errf, Ret, ToHex};

use crate::transactions::{reward_lookup, RewardLookup};
use crate::{EventProfile, History, Page, Query, ScanRange};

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
    register_indexed(
        routes,
        api_service::HistoryIndex::new(reader),
        profile,
        max_size,
    );
}

pub fn register_indexed<C: ChainConfig + 'static>(
    routes: &mut Routes,
    index: Arc<api_service::HistoryIndex<C>>,
    profile: EventProfile<C>,
    max_size: usize,
) where
    ActionOf<C::Engine>: ActionDescribe,
{
    routes.register("/events", false, move |params, _| {
        let q = Query(params);
        index.read_history(
            q.flag("confirm")? && q.get("id").is_none(),
            |head, state| scan(&q, head, state, profile, max_size, &index),
        )
    });
}

fn scan<C: ChainConfig + 'static>(
    q: &Query,
    head: &History<'_, C>,
    state: &dyn StateRead,
    profile: EventProfile<C>,
    max_size: usize,
    index: &Arc<api_service::HistoryIndex<C>>,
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
        Some(match CoreStateRead::wrap(state).tx_exist(&tx_id)? {
            Some(h) => h.uint(),
            // A continuation already resolved this ID on the original
            // branch. Losing it invalidates the scan, not the original ID.
            None => match reward_lookup(index, head, tx_id, q, "/events").map_err(|e| {
                if q.get("resume").is_some() && e.is("transaction_not_found") {
                    sys::errc("cursor_invalidated", "transaction left the scanned branch")
                } else {
                    e
                }
            })? {
                RewardLookup::At(h) => h,
                RewardLookup::Reply(out) => return q.enforce_budget(out, max_size),
            },
        })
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
    // Validate positions against the body even when receipts were pruned.
    let positions = if let Some(id) = tx_id {
        Some(api_service::events::positions(
            &head.block(h)?.block().txs,
            id,
        )?)
    } else if let Some(i) = tx {
        if i >= head.block(h)?.block().txs.len() {
            return Err(errf!("tx_index out of range"));
        }
        Some(vec![i])
    } else {
        None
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
                "list":[],"next_cursor":null
            });
            profile.coverage(&mut envelope, &features.clone().unwrap_or_default());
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
                    let total = r.transactions.iter().map(|t| t.events.len()).sum::<usize>()
                        + r.block_events.len();
                    if offset > total {
                        return Err(errf!("event cursor out of range"));
                    }
                    for (ordinal, (pos, i, event)) in entries(r).enumerate().skip(offset) {
                        if positions.as_ref().is_some_and(|selected| {
                            !pos.is_some_and(|p| selected.binary_search(&p).is_ok())
                        }) || !filter.candidate(event)
                        {
                            continue;
                        }
                        let t = pos.map(|p| &txs[p]);
                        let mut row = profile.event(
                            event,
                            i,
                            t.map_or(&[][..], |t| t.tx().actions()),
                            unit,
                            state.decode_context(),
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
                } else if offset != 0 {
                    return Err(errf!("event cursor unavailable at this height"));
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
