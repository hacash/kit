use api_service::ChainQuery;
use base::types::TxProtocol;
use base::{BlockRefOf, ProtocolTypes};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use chain::{ChainConfig, ChainReader};
use serde_json::{json, Value};
use server::http::{Output, Routes};
use sys::{errf, Ret, ToHex};

use crate::{read_history, Page, Query};

fn summary<P: ProtocolTypes>(block: &BlockRefOf<P>, unit: &str) -> Ret<Value> {
    let b = block.block();
    let h = &b.header;
    let coin = b
        .txs
        .first()
        .ok_or_else(|| errf!("missing block prelude"))?
        .tx();
    Ok(json!({
        "height": h.height,
        "hash": block.hash().as_ref().to_hex(),
        "prev_hash": h.prev_hash.as_ref().to_hex(),
        "timestamp": h.timestamp.value(),
        "tx_count": b.txs.len() - 1,
        "miner": coin.author().map(|a| a.to_readable()),
        "message": coin.block_message().map(|m| sys::left_readable_string(m.as_ref())),
        "reward": coin.block_reward().map(|v| v.to_unit_string(unit))
    }))
}

pub fn register<C: ChainConfig + 'static>(
    routes: &mut Routes,
    reader: ChainReader<C>,
    max_size: usize,
) {
    let r = reader.clone();
    routes.register("/block", false, move |params, _| {
        let q = Query(params);
        let block = match (q.hash()?, q.parse("height")?) {
            (Some(hash), None) => r.block_by_hash(&hash)?,
            (None, height) => r.block(height)?,
            _ => return Err(errf!("specify hash or height")),
        }
        .ok_or_else(|| sys::errc("not_found", "block not found"))?;
        let mut v = summary::<C::Engine>(&block, q.unit()?)?;
        let h = &block.block().header;
        v["version"] = json!(h.version);
        v["merkle_root"] = json!(h.mrkl_root.as_ref().to_hex());
        v["nonce"] = json!(h.nonce);
        v["difficulty"] = json!(h.difficulty);
        v["size"] = json!(block.bytes().len());
        if q.include("header") {
            v["header"] = json!(h.encode_intro().as_slice().to_hex());
        }
        // The header commits to fee-inclusive hashes, including the prelude at index 0.
        if let Some(index) = q.parse::<usize>("proof_index")? {
            let leaves = block.block().tx_hashes();
            let path = base::types::merkle::transaction_path(&leaves, index)
                .ok_or_else(|| sys::errc("invalid_parameter", "proof_index out of range"))?;
            v["tx_proof"] = json!({
                "index": index,
                "count": leaves.len(),
                "hash": leaves[index].as_ref().to_hex(),
                "siblings": path.iter().map(|h| h.as_ref().to_hex()).collect::<Vec<_>>(),
            });
        }
        if q.include("tx_ids") {
            v["tx_ids"] = json!(block
                .block()
                .txs
                .iter()
                .skip(1)
                .map(|t| t.id().as_ref().to_hex())
                .collect::<Vec<_>>());
        }
        Ok(Output::Json(v))
    });
    let r = reader.clone();
    routes.register("/block/recent", false, move |params, _| {
        let q = Query(params);
        let unit = q.unit()?;
        let list = r
            .recent_blocks()?
            .into_iter()
            .map(|b| {
                json!({
                    "height": b.height,
                    "hash": b.hash.as_ref().to_hex(),
                    "prev_hash": b.prev.as_ref().to_hex(),
                    "tx_count": b.txs.saturating_sub(1),
                    "miner": b.miner.to_readable(),
                    "message": b.message,
                    "reward": b.reward.to_unit_string(unit),
                    "timestamp": b.timestamp,
                    "arrival_time": b.arrive
                })
            })
            .collect::<Vec<_>>();
        Ok(Output::Json(json!({"list":list})))
    });
    for binary in [false, true] {
        let r = reader.clone();
        routes.register(
            if binary { "/block/data" } else { "/block/list" },
            false,
            move |params, _| {
                let q = Query(params);
                let size = q.size(max_size)?;
                let unit = q.unit()?;
                let desc = q.order_desc()?;
                if desc && binary {
                    return Err(errf!("binary blocks require ascending order"));
                }
                let encoding = q.get("encoding").unwrap_or("raw");
                let limit = q.limit(if binary { usize::MAX } else { 20 })?;
                let stable = q.flag("confirm")?;
                read_history(&r, stable, |head, _| {
                    let height = head.latest;
                    let end = head.end.min(q.parse("end_height")?.unwrap_or(head.end));
                    let scan = |end: u64, budget: crate::PageBudget| {
                        let mut cursor = q.parse("cursor")?.unwrap_or(if desc {
                            end
                        } else if binary {
                            0
                        } else {
                            1
                        });
                        let mut data = Vec::new();
                        let mut page = Page::new(height, budget);
                        let mut count = 0;
                        if binary && !matches!(encoding, "raw" | "base64" | "hex") {
                            return Err(errf!("invalid encoding"));
                        }
                        let valid = |h: u64| h <= end && (binary || h > 0);
                        while valid(cursor) && count < limit {
                            let b = head.block(cursor)?;
                            let next = if desc { cursor - 1 } else { cursor + 1 };
                            if binary {
                                let raw = b.bytes();
                                let len = data.len() + raw.len();
                                let encoded = match encoding {
                                    "raw" => len,
                                    "hex" => len * 2,
                                    "base64" => len.div_ceil(3) * 4,
                                    _ => return Err(errf!("invalid encoding")),
                                };
                                if encoded > size {
                                    break;
                                }
                                data.extend_from_slice(raw.as_ref());
                            } else {
                                let item = summary::<C::Engine>(&b, unit)?;
                                if !page.push(item, json!(valid(next).then_some(next)))? {
                                    break;
                                }
                            }
                            count += 1;
                            cursor = next;
                        }
                        if count == 0 && valid(cursor) {
                            return Err(errf!("size too small for one block"));
                        }
                        let next = valid(cursor).then_some(cursor);
                        if binary {
                            let bytes = match encoding {
                                "hex" => data.to_hex().into_bytes(),
                                "base64" => STANDARD.encode(data).into_bytes(),
                                _ => data,
                            };
                            Ok(Output::Data {
                                bytes,
                                binary: encoding == "raw",
                                next,
                            })
                        } else {
                            page.finish()
                        }
                    };
                    if binary {
                        scan(end, size.into())
                    } else {
                        head.paged(
                            &q,
                            "/block/list",
                            end,
                            crate::ReceiptCursor::None,
                            size,
                            scan,
                        )
                    }
                })
            },
        );
    }
}
