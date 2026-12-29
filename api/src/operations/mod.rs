//! Transaction operations, from the host wallet to pool submission and relay.

use std::sync::Arc;

use base::action::ActionDescribe;
use base::types::{TxBuilder, TxProtocol};
use base::ActionOf;
use chain::{ChainConfig, ChainTx};
use field::{Address, Amount, Hash};
use node::network::{ExtensionObject, RelayOutcome, TxRelay};
use node::transactions::{NodeTransactions, SubmissionMode};
use node::LocalChain;
use serde_json::{json, Value};
use server::http::Output;
use sys::{errf, Ret, ToHex};
use txpool::{PoolRejection, StoreOutcome};

use crate::{transactions, Query};

mod routes;
pub use routes::{register, register_submission};
mod input;
mod trial;

pub use api_service::{now, TxInput};
use input::{hex, sign};

struct PoolResult {
    stored: StoreOutcome,
    queued: bool,
}

impl PoolResult {
    fn render(self, mut v: Value) -> Value {
        let (status, present) = match self.stored {
            StoreOutcome::Stored => ("stored", true),
            StoreOutcome::Replaced => ("replaced", true),
            StoreOutcome::Duplicate => ("duplicate", true),
            StoreOutcome::NotStored(PoolRejection::Capacity) => ("capacity", false),
            StoreOutcome::NotStored(PoolRejection::UnderpricedReplacement) => {
                ("underpriced_replacement", false)
            }
        };
        v["status"] = json!(status);
        v["relay_queued"] = json!(self.queued);
        v["pool_accepted"] = json!(present);
        if !present {
            v["check_by"] = if v.get("tx_id").is_some() {
                json!("tx_id")
            } else {
                json!("hash")
            };
            if !self.queued {
                v["ret"] = json!(1);
                v["err"] = json!(status);
                v["code"] = json!("pool_rejected");
            }
        }
        v
    }
}

pub fn submission_response(v: Value, stored: StoreOutcome, queued: bool) -> Ret<Output> {
    Ok(Output::Json(PoolResult { stored, queued }.render(v)))
}

/// The host's SDK produces wire data. Only the chain codec seals it for Node.
pub struct Wallet<C: ChainConfig + 'static, X: ExtensionObject = node::network::NoExtension> {
    pub relay: Option<TxRelay<LocalChain<C, X>>>,
    pub local_keys: bool,
    pub build: fn(&Value, bool, u64) -> Result<Vec<u8>, Value>,
}

struct Operations<C: ChainConfig + 'static, X: ExtensionObject> {
    input: Arc<TxInput<C>>,
    txs: Arc<NodeTransactions<C, X>>,
    wallet: Wallet<C, X>,
    annotate: fn(&ChainTx<C>, &mut Value),
}

impl<C: ChainConfig + 'static, X: ExtensionObject> Operations<C, X>
where
    ActionOf<C::Engine>: ActionDescribe,
{
    fn json(&self, p: &Query, body: &[u8]) -> Ret<Value> {
        let decoded;
        let data = match p.get("encoding").unwrap_or("json") {
            "json" => body,
            "hex" => {
                decoded = sys::bytes_from_hex(body, body.len() / 2)?;
                &decoded
            }
            _ => return Err(errf!("expected JSON or hex encoded JSON")),
        };
        let input: Value =
            serde_json::from_slice(data).map_err(|e| errf!("invalid transaction JSON: {e}"))?;
        if !input.is_object() {
            return Err(errf!("expected JSON object"));
        }
        if !self.wallet.local_keys
            && [
                "private_key",
                "main_private_key",
                "from_private_key",
                "main_password",
                "from_password",
                "password",
            ]
            .iter()
            .any(|key| input.get(*key).is_some())
        {
            return Err(errf!("private keys require a loopback listener"));
        }
        Ok(input)
    }

    fn describe(&self, mut p: Query, t: &ChainTx<C>) -> Ret<Value> {
        if t.bytes().len() > self.input.max_bytes() {
            return Err(errf!("transaction exceeds ingress byte limit"));
        }
        p.add_include("body");
        let mut v = transactions::describe::<C>(
            &p,
            t,
            self.annotate,
            &self.input.codec().address_policy(),
        )?;
        v["size"] = json!(t.bytes().len());
        v["fee_purity"] = json!(t.fee_purity().to_string());
        if let Some(addr) = p.get("sign_address") {
            v["sign_hash"] = json!(t
                .sign_hash_for(&Address::from_readable(
                    addr,
                    self.input.codec().address_policy().context()
                )?)
                .as_ref()
                .to_hex())
        }
        Ok(v)
    }

    fn signed(&self, p: Query, input: Value, raise: bool) -> Ret<Output> {
        let mut t = if raise && input.get("id").is_some() {
            if input.get("body").is_some() {
                return Err(errf!("provide id or body"));
            }
            let tx_id = Hash::from(hex::<32>(&input, "id")?);
            let tx = self
                .txs
                .pool()
                .get(&tx_id)?
                .ok_or_else(|| errf!("transaction not found in pool"))?;
            self.input.validate(&tx)?;
            tx
        } else {
            let body = input["body"]
                .as_str()
                .ok_or_else(|| errf!("missing body"))?;
            self.input.decode_wire("hex", body.as_bytes())?
        };
        if raise {
            let fee = Amount::from(input["fee"].as_str().ok_or_else(|| errf!("missing fee"))?)?;
            if fee < *t.tx().fee() {
                return Err(errf!("fee below previous fee"));
            }
            let mut builder = TxBuilder::from_tx_ref(&t);
            builder.set_fee(fee)?;
            t = builder.finalize(self.input.codec().address_policy().context())?;
        }
        let (signed, info) = sign::<C>(
            &t,
            &input,
            raise,
            self.input.codec().address_policy().context(),
        )?;
        let local = p.flag("only_insert_txpool")?;
        let mut v = self.describe(p, &signed)?;
        v["sign_data"] = info;
        if raise {
            submit(
                &self.input,
                &self.txs,
                self.wallet.relay.as_ref(),
                signed,
                local,
                v,
            )
        } else {
            Ok(Output::Json(v))
        }
    }
}

fn submit<C: ChainConfig + 'static, X: ExtensionObject>(
    input: &TxInput<C>,
    txs: &NodeTransactions<C, X>,
    relay: Option<&TxRelay<LocalChain<C, X>>>,
    t: ChainTx<C>,
    local: bool,
    v: Value,
) -> Ret<Output> {
    let mode = if local {
        SubmissionMode::LocalOnly
    } else {
        SubmissionMode::Relay
    };
    let submitted = match txs.submit_transaction(&t, mode, now()?) {
        Ok(outcome) => outcome,
        Err(e) if e.is("node_tx_policy") || e.is("node_tx_fee") => {
            // Explicit pre-admission rejections have no relay side effects.
            // Return identifiers only, even when this is a fee raise.
            return Ok(Output::Json(
                json!({"ret":1,"err":e.to_string(),"status":"rejected",
                    "code":if e.is("node_tx_fee") {"node_tx_fee"} else {"node_tx_policy"},
                    "id":t.id().as_ref().to_hex(),"hash":t.hash().as_ref().to_hex(),
                    "pool_accepted":false,"relay_queued":false}),
            ));
        }
        Err(e) => return Err(e),
    };
    let queued = match relay {
        Some(relay) if submitted.relay => {
            relay.enqueue(input.codec().bind_tx(t)?) == RelayOutcome::Queued
        }
        _ => false,
    };
    submission_response(v, submitted.stored, queued)
}
