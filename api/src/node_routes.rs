//! Status, tip, transaction pool and block submission routes.

use api_service::ChainQuery;
use std::sync::Arc;
use std::time::Instant;

use base::state::StateRead;
use chain::{ChainConfig, SubmitOutcome};
use node::network::{BlockAnnouncements, ExtensionObject};
use node::transactions::NodeTransactions;
use node::{LocalChain, Node, NodeConfig};
use serde_json::{json, Value};
use server::http::{Output, Routes};
use sys::{Ret, ToHex};

use crate::{deferred, operations, wire, EventProfile, Page, Query, SubmitGate};

#[derive(serde::Serialize)]
struct NodeStatus {
    chain_id: u32,
    height: u64,
    stable_height: u64,
    uptime: u64,
    block_target_seconds: u64,
    peers: usize,
    sync: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    sync_target: Option<u64>,
    production_allowed: bool,
    receipt: Value,
    max_size: usize,
}

#[derive(serde::Serialize)]
struct Latest {
    height: u64,
    block_hash: String,
    stable_height: u64,
    #[serde(flatten)]
    extra: Value,
}

#[derive(serde::Serialize)]
struct PoolGroup {
    id: u16,
    count: usize,
    capacity: usize,
    max_bytes: usize,
}

#[derive(serde::Serialize)]
struct PoolSummary {
    groups: Vec<PoolGroup>,
    #[serde(serialize_with = "crate::decimal")]
    min_fee_purity: u64,
}

#[derive(serde::Serialize)]
struct PoolTx {
    group: u16,
    id: String,
    hash: String,
    main_address: String,
    fee: String,
    #[serde(serialize_with = "crate::decimal")]
    fee_purity: u64,
    size: usize,
    timestamp: u64,
}

impl From<PoolTx> for Value {
    fn from(tx: PoolTx) -> Self {
        json!(tx)
    }
}

pub fn status<C, N, X: ExtensionObject>(
    routes: &mut Routes,
    node: Arc<Node<N>>,
    target_seconds: u64,
    events: EventProfile<C>,
    max_size: usize,
    peers: impl Fn() -> usize + Send + Sync + 'static,
    extra: impl Fn(&base::params::ParamTable, &dyn StateRead, u64) -> Ret<Value> + Send + Sync + 'static,
) where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
{
    let start = Instant::now();
    let status = node;
    routes.register("/status", false, move |_, _| {
        status.reader().read_canonical(|head, state| {
            // The canonical read revalidates its head and root after sampling
            // the checkpoint and computing the response.
            let status_info = status.status()?;
            let sync = match status_info.sync {
                node::SyncStatus::LocalReady => "local_ready",
                node::SyncStatus::NetworkPending => "network_pending",
                node::SyncStatus::NetworkReady => "network_ready",
                node::SyncStatus::Synchronizing => "synchronizing",
                node::SyncStatus::Synced => "synced",
                node::SyncStatus::HeightLimited => "height_limited",
                node::SyncStatus::Publishing => "publishing",
            };
            let mut v = json!(NodeStatus {
                chain_id: status.codec().identity().0,
                height: head.tip().height,
                stable_height: head.stable_height(),
                uptime: start.elapsed().as_secs(),
                block_target_seconds: target_seconds,
                peers: peers(),
                sync,
                sync_target: status_info.sync_target,
                production_allowed: status_info.production_allowed,
                receipt: events.status(status.reader().receipt_config()),
                max_size,
            });
            if let Value::Object(fields) = extra(head.params(), state, head.tip().height + 1)? {
                for (key, value) in fields {
                    if v.get(&key).is_some() || key == "ret" {
                        return Err(sys::errc(
                            "status_conflict",
                            format!("duplicate status field {key}"),
                        ));
                    }
                    v[key] = value;
                }
            }
            Ok(Output::Json(v))
        })
    });
}

pub fn latest<C: ChainConfig + 'static>(
    routes: &mut Routes,
    reader: chain::ChainReader<C>,
    fields: fn(&dyn StateRead) -> Ret<Value>,
) {
    routes.register("/latest", false, move |_, _| {
        reader.read_canonical(|head, state| {
            let mut extra = fields(state)?;
            if extra.is_null() {
                extra = json!({});
            }
            let map = extra
                .as_object_mut()
                .ok_or_else(|| sys::errc("status_conflict", "expected latest fields"))?;
            for key in ["height", "block_hash", "stable_height", "ret"] {
                map.remove(key);
            }
            Ok(Output::Json(json!(Latest {
                height: head.tip().height,
                block_hash: head.tip().block_hash.as_ref().to_hex(),
                stable_height: head.stable_height(),
                extra,
            })))
        })
    });
}

pub fn pool<C: ChainConfig + 'static, X: ExtensionObject>(
    routes: &mut Routes,
    t: Arc<NodeTransactions<C, X>>,
    max_size: usize,
) {
    routes.register("/txpool", false, move |params, _| {
        let q = Query(params);
        let pool = t.pool();
        if q.include("transactions") {
            use base::types::TxProtocol;
            let mut page = Page::with_response(
                json!({"ret":0,"list":[],"next_cursor":null}),
                q.size(max_size)?,
            );
            let unit = q.unit()?;
            let limit = q.limit(200)?;
            let skip = q.parse::<usize>("cursor")?.unwrap_or(0);
            let select = q.parse::<u16>("group")?;
            let mut entries = Vec::new();
            let need = skip.saturating_add(limit).saturating_add(1);
            for group in pool.groups() {
                if select.is_some_and(|id| id != group.id.0) {
                    continue;
                }
                let candidates = pool.candidates(group.id, need - entries.len())?;
                entries.extend(candidates.into_iter().map(|tx| (group.id.0, tx)));
                if entries.len() >= need {
                    break;
                }
            }
            let total = entries.len();
            for (i, (group, tx)) in entries.into_iter().enumerate().skip(skip) {
                let item = PoolTx {
                    group,
                    id: tx.id().as_ref().to_hex(),
                    hash: tx.hash().as_ref().to_hex(),
                    main_address: tx.tx().main().to_readable(),
                    fee: tx.tx().fee().to_unit_string(unit),
                    fee_purity: tx.fee_purity(),
                    size: tx.bytes().len(),
                    timestamp: tx.tx().timestamp().value(),
                };
                if !page.push(item, (i + 1 < total).then_some(i + 1))? || page.len() == limit {
                    break;
                }
            }
            return page.finish();
        }
        let mut groups = Vec::new();
        let capacity = |n| if n == usize::MAX { 0 } else { n };
        for g in pool.groups() {
            groups.push(PoolGroup {
                id: g.id.0,
                count: pool.count(g.id)?,
                capacity: capacity(g.max_transactions),
                max_bytes: capacity(g.max_bytes),
            });
        }
        Ok(Output::Json(json!(PoolSummary {
            groups,
            min_fee_purity: t.minimum_fee_purity()
        })))
    });
}

pub fn submit_block<C, N, X: ExtensionObject>(
    routes: &mut Routes,
    node: Arc<Node<N>>,
    network: Option<BlockAnnouncements<LocalChain<C, X>>>,
    gate: Option<SubmitGate>,
) where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
{
    routes.submit("/submit/block", true, move |params, body| {
        if let Some(check) = &gate {
            check()?
        }
        let data = wire(&Query(params), &body)?.into_owned();
        let block = node.codec().decode_block(sys::Bytes::from_vec(data))?;
        let hash = block.block().hash();
        let (outcome, relay) =
            node.submit_and_announce(block, operations::now()?, network.as_ref())?;
        let (status, bind) = match outcome {
            SubmitOutcome::Connected(b) => ("connected", b),
            SubmitOutcome::AlreadyKnown(b) => ("already_known", b),
            SubmitOutcome::Deferred(d) => return Ok(deferred(d)),
        };
        Ok(Output::Json(
            json!({"hash":hash.as_ref().to_hex(),"height":bind.height,"status":status,
            "relay_queued":relay==node::production::Announcement::Queued}),
        ))
    });
}
