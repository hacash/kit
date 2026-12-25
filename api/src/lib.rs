#![forbid(unsafe_code)]

pub mod accounts;
pub mod blocks;
pub mod console;
#[cfg(feature = "hvm")]
pub mod contracts;
pub mod events;
mod history;
pub mod operations;
mod receipts;
pub mod transactions;
use base::{action::ActionDescribe, state::StateRead, ActionOf};
use chain::{ChainConfig, ChainTx, SubmitOutcome};
use field::{Address, Hash};
pub use history::{read_history, History, ScanRange};
use node::{
    network::{BlockAnnouncements, ExtensionObject},
    transactions::NodeTransactions,
    LocalChain, Node, NodeConfig,
};
pub use operations::{submission_response, TxInput, Wallet};
pub use receipts::EventProfile;
use serde_json::{json, Value};
use server::http::{Output, Params, Routes};
use std::{str::FromStr, sync::Arc, time::Instant};
use sys::{errf, Ret, ToHex};
pub use transactions::action_json;

pub fn routes() -> Routes {
    Routes::new(|e| chain::codes::is_read_race(e) || e.is("node_tx_stale_head"))
}

pub fn hash_from_hex(s: &str) -> Ret<Hash> {
    let bytes: [u8; Hash::SIZE] = sys::bytes_from_hex(s.as_bytes(), Hash::SIZE)?
        .try_into()
        .map_err(|_| errf!("expected 32-byte hash"))?;
    Ok(Hash::from(bytes))
}

pub fn wire<'a>(q: &Query, body: &'a [u8]) -> Ret<std::borrow::Cow<'a, [u8]>> {
    match q.get("encoding").unwrap_or("raw") {
        "raw" => Ok(body.into()),
        "hex" => Ok(sys::bytes_from_hex(body, body.len() / 2)?.into()),
        _ => Err(errf!("expected raw or hex encoding")),
    }
}

pub type SubmitGate = Arc<dyn Fn() -> sys::Rerr + Send + Sync>;

pub fn deferred(d: chain::AdmissionDeferral) -> Output {
    Output::Json(json!({"ret":2,"status":"deferred","retry_at":d.retry_at,"err":d.reason}))
}
pub struct Query(pub Params);
impl Query {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }
    pub fn required(&self, key: &str) -> Ret<&str> {
        self.get(key).ok_or_else(|| errf!("missing {key}"))
    }
    pub fn parse<T: FromStr>(&self, key: &str) -> Ret<Option<T>> {
        self.get(key)
            .map(|s| s.parse().map_err(|_| errf!("invalid {key}")))
            .transpose()
    }
    pub fn flag(&self, key: &str) -> Ret<bool> {
        match self.get(key) {
            None | Some("0" | "false") => Ok(false),
            Some("1" | "true") => Ok(true),
            _ => Err(errf!("invalid {key}")),
        }
    }
    fn add_include(&mut self, key: &str) {
        if !self.include(key) {
            let fields = self.0.entry("include".into()).or_default();
            if !fields.is_empty() {
                fields.push(',')
            }
            fields.push_str(key);
        }
    }
    pub fn include(&self, key: &str) -> bool {
        self.get("include")
            .is_some_and(|s| s.split(',').any(|k| k == key))
    }
    fn coins(&self, default: &str) -> Ret<(String, Vec<u64>)> {
        let mut coins = self.get("coinkind").unwrap_or(default).to_ascii_lowercase();
        if coins == "all" || coins.is_empty() {
            coins = "hsda".into();
        }
        let mut serials = Vec::new();
        if let Some((prefix, rest)) = coins.split_once("a(") {
            let (ids, suffix) = rest
                .split_once(')')
                .ok_or_else(|| errf!("invalid asset filter"))?;
            for id in ids.split(',') {
                serials.push(
                    id.trim()
                        .parse()
                        .map_err(|_| errf!("invalid asset serial"))?,
                );
            }
            coins = format!("{prefix}a{suffix}");
        }
        if !coins.chars().all(|c| "hsda,;| ".contains(c)) {
            return Err(errf!("invalid coinkind"));
        }
        Ok((coins, serials))
    }
    pub fn unit(&self) -> Ret<&str> {
        let u = self.get("unit").unwrap_or("fin");
        if matches!(u, "fin" | "mei" | "zhu" | "shuo" | "ai" | "miao")
            || u.parse::<u8>().is_ok_and(|v| v > 0)
        {
            Ok(u)
        } else {
            Err(errf!("invalid unit"))
        }
    }
    fn hash(&self) -> Ret<Option<Hash>> {
        self.get("hash").map(hash_from_hex).transpose()
    }
    pub fn limit(&self, default: usize) -> Ret<usize> {
        match self.parse("limit")?.unwrap_or(default) {
            0 => Err(errf!("limit must be positive")),
            n => Ok(n),
        }
    }
    pub fn order_desc(&self) -> Ret<bool> {
        match self.get("order").unwrap_or("asc") {
            "asc" => Ok(false),
            "desc" => Ok(true),
            _ => Err(errf!("invalid order")),
        }
    }
    pub fn scan_cursor(&self, height: Option<u64>) -> Ret<(u64, usize)> {
        let Some(cursor) = self.get("cursor") else {
            return Ok((height.unwrap_or(1), 0));
        };
        let (h, i) = cursor.split_once(':').unwrap_or((cursor, "0"));
        Ok((
            h.parse().map_err(|_| errf!("invalid cursor height"))?,
            i.parse().map_err(|_| errf!("invalid cursor ordinal"))?,
        ))
    }
    pub fn size(&self, max: usize) -> Ret<usize> {
        match self.parse::<usize>("size")? {
            Some(0) => Err(errf!("size must be positive")),
            s => Ok(s.unwrap_or(max).min(max)),
        }
    }
}

// Count the compact JSON envelope, delimiters and continuation token as wire bytes.
pub struct Page {
    response: Value,
    items: Vec<Value>,
    used: usize,
    size: usize,
}
impl Page {
    pub fn new(height: u64, size: usize) -> Self {
        let response = json!({"ret":0,"latest_height":height,"list":[],"next_cursor":null});
        Self::with_response(response, size)
    }
    fn with_response(response: Value, size: usize) -> Self {
        let used = response.to_string().len() - "null".len();
        Self {
            response,
            items: Vec::new(),
            used,
            size,
        }
    }
    pub fn len(&self) -> usize {
        self.items.len()
    }
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
    pub fn push(&mut self, item: Value, next: Value) -> Ret<bool> {
        let used = self.used + item.to_string().len() + usize::from(!self.items.is_empty());
        if used + next.to_string().len() > self.size {
            if self.items.is_empty() {
                return Err(errf!("size too small for one item"));
            }
            return Ok(false);
        }
        self.used = used;
        self.items.push(item);
        self.response["next_cursor"] = next;
        Ok(true)
    }
    // Sparse scans can advance to a block with no emitted rows.
    pub fn finish_at(mut self, next: Value) -> Ret<Output> {
        if self.used + next.to_string().len() <= self.size {
            self.response["next_cursor"] = next;
        } else if self.items.is_empty() {
            return Err(errf!("size too small"));
        }
        self.finish()
    }

    pub fn finish(mut self) -> Ret<Output> {
        if self.items.is_empty() && self.response.to_string().len() > self.size {
            return Err(errf!("size too small"));
        }
        self.response["list"] = Value::Array(self.items);
        Ok(Output::Json(self.response))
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
            let mut v = json!({
                "chain_id": status.codec().identity().0,
                "height": head.tip().height,
                "stable_height": head.stable_height(),
                "uptime": start.elapsed().as_secs(),
                "block_target_seconds": target_seconds,
                "peers": peers(),
                "sync": sync,
                "production_allowed": status_info.production_allowed,
                "receipt": events.status(status.reader().receipt_config()),
                "max_size": max_size
            });
            if let Value::Object(fields) = extra(head.params(), state, head.tip().height + 1)? {
                for (key, value) in fields {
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
            let mut v = fields(state)?;
            v["height"] = json!(head.tip().height);
            v["block_hash"] = json!(head.tip().block_hash.as_ref().to_hex());
            v["stable_height"] = json!(head.stable_height());
            Ok(Output::Json(v))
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
                json!({"ret":0,"list":[],"next_cursor":null}), q.size(max_size)?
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
                let item = json!({
                    "group":group, "hash":tx.hash().as_ref().to_hex(),
                    "hash_with_fee":tx.hash_with_fee().as_ref().to_hex(),
                    "main_address":tx.tx().main().to_readable(),"fee":tx.tx().fee().to_unit_string(unit),
                    "fee_purity":tx.fee_purity().to_string(), "size":tx.bytes().len(),
                    "timestamp":tx.tx().timestamp().value()
                });
                if !page.push(item, json!((i + 1 < total).then_some(i + 1)))? || page.len() == limit {
                    break;
                }
            }
            return page.finish();
        }
        let mut groups = Vec::new();
        let capacity = |n| if n == usize::MAX { 0 } else { n };
        for g in pool.groups() {
            groups.push(json!({
                "id": g.id.0,
                "count": pool.count(g.id)?,
                "capacity": capacity(g.max_transactions),
                "max_bytes": capacity(g.max_bytes)
            }));
        }
        Ok(Output::Json(json!({
            "groups": groups,
            "min_fee_purity": t.minimum_fee_purity().to_string()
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
