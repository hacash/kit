//! Render signed transactions and their declared actions for the API.

use crate::Query;
use api_service::ChainQuery;
use base::action::ActionDescribe;
use base::types::{verify_one_sign, TxProtocol, TxSign};
use base::ActionOf;
use chain::{ChainConfig, ChainTx};
use field::{Address, Json};
use serde_json::{json, Value};
use sys::{errf, Ret, ToHex};

pub fn action_json(a: &impl ActionDescribe) -> Ret<Value> {
    let mut out = Json::new();
    a.to_json(&mut out);
    serde_json::from_str(&out.into_string()).map_err(|e| errf!("invalid action JSON: {e}"))
}

pub(crate) fn describe<C: ChainConfig>(
    p: &Query,
    t: &ChainTx<C>,
    annotate: fn(&ChainTx<C>, &mut Value),
    policy: &chain_policy::ChainPolicy,
) -> Ret<Value>
where
    ActionOf<C::Engine>: ActionDescribe,
{
    let tx = t.tx();
    let unit = p.unit()?;
    let mut v = json!({
        "id": t.id().as_ref().to_hex(),
        "hash": t.hash().as_ref().to_hex(),
        "type": tx.ty(),
        "timestamp": tx.timestamp().value(),
        "main_address": tx.main().to_readable(),
        "addresses": tx.addrs().iter().map(Address::to_readable).collect::<Vec<_>>(),
        "fee": tx.fee().to_unit_string(unit),
        "fee_got": tx.fee_got().to_unit_string(unit),
        "size": t.bytes().len(),
        "billing_size": tx.billing_size(policy)?,
        "action_count": tx.actions().len()
    });
    if let Some(reward) = tx.block_reward() {
        v["reward"] = json!(reward.to_unit_string(unit));
    }
    if let Some(message) = tx.block_message() {
        v["message"] = json!(sys::left_readable_string(message.as_ref()));
    }
    annotate(t, &mut v);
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
            .req_sign(policy)?
            .into_iter()
            .map(|addr| {
                let digest = t.sign_hash_for(&addr);
                json!({
                    "address": addr.to_readable(),
                    "sign_hash": digest.as_ref().to_hex(),
                    "complete": verify_one_sign(&digest, &addr, tx.signs(), policy).is_ok()
                })
            })
            .collect();
        v["signatures"] = Value::Array(signatures);
    }
    Ok(v)
}
