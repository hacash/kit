//! Return full execution receipts or a noncommitting pool preflight result.

use api_service::ChainQuery;
use base::action::ActionDescribe;
use base::ActionOf;
use chain::{ChainConfig, ChainTx, TrialOutcome};
use node::network::ExtensionObject;
use node::transactions::NodeTransactions;
use serde_json::{json, Value};
use server::http::Output;
use sys::{errf, Ret, ToHex};

use super::now;
use crate::{EventProfile, Query};

pub(super) fn trial<C: ChainConfig + 'static, X: ExtensionObject>(
    reader: &chain::ChainReader<C>,
    txs: &NodeTransactions<C, X>,
    tx: &ChainTx<C>,
    q: &Query,
    events: EventProfile<C>,
    simulate: bool,
    override_route: Option<&str>,
) -> Ret<Output>
where
    ActionOf<C::Engine>: ActionDescribe,
{
    let now = now()?;
    let (head, result) = if simulate {
        if q.get("gas_max").is_some() {
            let reason = "full simulation uses the signed gas_max";
            return Err(match override_route {
                Some(path) => errf!("{reason}; use {path} for an override"),
                None => errf!("{reason}"),
            });
        }
        reader.read_canonical(|head, _| {
            let draft = head.sandbox(txs.trial_author(), now)?;
            let features = events.selection();
            let output = match draft.simulate_tx(tx, features.clone())? {
                Ok(receipt) => Ok(events.tx_events(
                    &receipt,
                    tx,
                    &features,
                    q.unit()?,
                    reader.codec().address_policy().context(),
                )?),
                Err(e) => Err(e),
            };
            Ok((head.tip(), output))
        })?
    } else {
        let trial = txs.preflight(tx, now)?;
        let output = match trial.result {
            TrialOutcome::Applied(out) => {
                let mut v = json!({"gas_used":out.gas_used});
                if q.include("logs") {
                    v["logs"] = Value::Array(out.logs.iter().map(events.log).collect::<Ret<_>>()?);
                }
                Ok(v)
            }
            TrialOutcome::Rejected(e) => Err(e),
        };
        (trial.parent, output)
    };
    let mut v = match result {
        Ok(mut v) => {
            v["status"] = json!("applied");
            v
        }
        Err(e) if chain::codes::is_read_race(&e) => return Err(e),
        Err(e) => json!({"ret":1,"status":"rejected","code":e.class(),"err":e.to_string()}),
    };
    v["id"] = json!(tx.id().as_ref().to_hex());
    v["head_hash"] = json!(head.block_hash.as_ref().to_hex());
    v["head_height"] = json!(head.height);
    v["execution_height"] = json!(head.height + 1);
    Ok(Output::Json(v))
}
