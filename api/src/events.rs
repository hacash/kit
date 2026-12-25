use super::*;
use base::{corestate::CoreStateRead, types::TxProtocol};
use chain::ChainReader;
use engine::receipts::{BlockReceipts, Event};

pub(super) struct Filter<'a> {
    types: Vec<&'a str>,
    kind: Option<u16>,
    asset: Option<&'a str>,
    address_fields: &'static [&'static str],
    fields: Vec<(&'static str, String)>,
}
impl<'a> Filter<'a> {
    pub(super) fn parse(q: &'a Query, address_fields: &'static [&'static str]) -> Ret<Self> {
        let mut fields = Vec::new();
        for key in ["address", "from", "to"] {
            if let Some(s) = q.get(key) {
                fields.push((key, Address::from_readable(s)?.to_readable()))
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
            kind: q.parse("kind")?,
            asset: q.get("asset"),
            fields,
        })
    }
    pub(super) fn matches(&self, v: &Value) -> bool {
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
pub(super) fn entries(
    record: &BlockReceipts,
) -> impl Iterator<Item = (Option<usize>, usize, &Event)> {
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
            q.flag("confirm")? && q.get("hash").is_none(),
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
    let filter = Filter::parse(q, profile.address_fields)?;
    let hash = q.hash()?;
    let height = q.parse::<u64>("height")?;
    let tx = q.parse::<usize>("tx_index")?;
    if hash.is_some() && (height.is_some() || tx.is_some()) || tx.is_some() && height.is_none() {
        return Err(errf!("provide hash or height with optional tx_index"));
    }
    let limit = q.limit(usize::MAX)?;
    let unit = q.unit()?;
    let size = q.size(max_size)?;

    let tip = head.latest;
    let stable = head.stable;
    let single = if let Some(hash) = hash {
        Some(
            CoreStateRead::wrap(state)
                .tx_exist(&hash)?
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
        return Ok(Output::Json(json!({"unstable":true})));
    };
    // A page has one collection mask, so gaps and feature changes are visible.
    let mut record = if h <= end { head.receipts(h)? } else { None };
    let features = record.as_ref().map(|r| r.features);
    let mut page = Page::with_response(
        json!({
            "start_height":h, "target_height":end,
            "ret":0,"latest_height":tip,"stable_height":stable,"available":features.is_some(),
            "features":profile.names(features.unwrap_or(0)),"list":[],"next_cursor":null
        }),
        size,
    );
    while h <= stop {
        if record.as_ref().map(|r| r.features) != features {
            break;
        }
        if let Some(r) = &record {
            let block = head.block(h)?;
            let txs = &block.block().txs;
            if r.transactions.len() != txs.len() {
                return Err(errf!("receipt transaction count mismatch"));
            }
            let selected = if let Some(hash) = hash {
                Some(
                    txs.iter()
                        .position(|t| t.hash() == hash)
                        .ok_or_else(|| errf!("transaction not in indexed block"))?,
                )
            } else {
                tx
            };
            if selected.is_some_and(|i| i >= txs.len()) {
                return Err(errf!("tx_index out of range"));
            }
            let total =
                r.transactions.iter().map(|t| t.events.len()).sum::<usize>() + r.block_events.len();
            if offset > total {
                return Err(errf!("event cursor out of range"));
            }
            for (ordinal, (pos, i, event)) in entries(r).enumerate().skip(offset) {
                if selected.is_some() && pos != selected {
                    continue;
                }
                let t = pos.map(|p| &txs[p]);
                let mut row =
                    profile.event(event, i, t.map_or(&[][..], |t| t.tx().actions()), unit)?;
                if !filter.matches(&row) {
                    continue;
                }
                row["height"] = json!(h);
                row["block_hash"] = json!(r.block_hash.as_ref().to_hex());
                row["timestamp"] = json!(block.block().header.timestamp.value());
                row["tx_index"] = json!(pos);
                row["tx_hash"] = json!(t.map(|t| t.hash().as_ref().to_hex()));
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
}
