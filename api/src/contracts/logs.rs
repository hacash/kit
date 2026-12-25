use super::*;
use crate::events::{entries, Filter};
use engine::receipts::{BlockReceipts, EventData, CONTRACT_LOG};

fn log_at(
    record: Option<&BlockReceipts>,
    height: u64,
    index: usize,
    filter: &Filter<'_>,
) -> Ret<Output> {
    let Some(r) = record.filter(|r| r.features & CONTRACT_LOG != 0) else {
        return Ok(Output::Json(
            json!({"height":height,"available":false,"end":true}),
        ));
    };
    let mut logs = entries(r).filter_map(|(tx, i, e)| match &e.data {
        EventData::ContractLog(log) => Some((tx, i, e, log)),
        _ => None,
    });
    let Some((tx, i, e, log)) = logs.nth(index) else {
        return Ok(Output::Json(
            json!({"height":height,"available":true,"end":true}),
        ));
    };
    let mut v = receipts::log_json(log)?;
    v["type"] = json!("contract_log");
    if log.topic != "vm.log" || !filter.matches(&v) {
        return Ok(Output::Json(json!({"ignore":true})));
    }
    v["height"] = json!(height);
    v["index"] = json!(index);
    v["tx_index"] = json!(tx);
    v["event_index"] = json!(i);
    v["path"] = json!(e.path.as_slice());
    Ok(Output::Json(v))
}

pub(super) fn register<C: ChainConfig + 'static>(routes: &mut Routes, logs: ChainReader<C>) {
    routes.register("/contract/logs", false, move |params, _| {
        let q = Query(params);
        let height = q.parse("height")?.unwrap_or(0);
        let index = q.parse("index")?.unwrap_or(0);
        let filter = Filter::parse(&q, &[])?;
        read_history(&logs, true, |head, _| {
            if height > head.stable {
                return Ok(Output::Json(json!({"unstable":true})));
            }
            log_at(head.receipts(height)?.as_deref(), height, index, &filter)
        })
    });
}

pub fn register_delete(
    routes: &mut Routes,
    auth: String,
    delete: impl Fn(u64) -> Ret<usize> + Send + Sync + 'static,
) {
    if auth.is_empty() {
        return;
    }
    routes.submit("/contract/logs/delete", true, move |params, body| {
        if !params.is_empty() {
            return Err(errf!("expected height and auth in the JSON body"));
        }
        let input: Value =
            serde_json::from_slice(&body).map_err(|_| errf!("invalid log deletion JSON"))?;
        if input.get("auth").and_then(Value::as_str) != Some(auth.as_str()) {
            return Err(errf!("auth failed"));
        }
        let height = input
            .get("height")
            .and_then(Value::as_u64)
            .filter(|&height| height > 0)
            .ok_or_else(|| errf!("expected a positive integer height"))?;
        let deleted = delete(height)?;
        Ok(Output::Json(json!({"height": height, "deleted": deleted})))
    });
}
