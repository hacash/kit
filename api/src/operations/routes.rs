//! Register transaction construction, simulation, signing and submission endpoints.

use super::trial::trial;
use super::{now, Operations, TxInput, Wallet};
use crate::{accounts, EventProfile, Query};
use base::action::ActionDescribe;
use base::types::TxBuilder;
use base::ActionOf;
use chain::{ChainConfig, ChainTx};
use field::Amount;
use node::network::ExtensionObject;
use node::transactions::NodeTransactions;
use node::{LocalChain, Node, NodeConfig};
use serde_json::{json, Value};
use server::http::{Output, Routes};
use std::sync::Arc;
use sys::ToHex;

pub fn register<C, N, X: ExtensionObject>(
    routes: &mut Routes,
    node: Arc<Node<N>>,
    txs: Arc<NodeTransactions<C, X>>,
    input: Arc<TxInput<C>>,
    wallet: Wallet<C, X>,
    events: EventProfile<C>,
    annotate: fn(&ChainTx<C>, &mut Value),
    run_trial: fn(
        std::time::Instant,
        &dyn Fn(Option<&str>) -> sys::Ret<Output>,
    ) -> sys::Ret<Output>,
) where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
    ActionOf<C::Engine>: ActionDescribe,
{
    let ops = Arc::new(Operations {
        input,
        txs,
        wallet,
        annotate,
    });
    if ops.wallet.local_keys {
        accounts::register_creation(routes);
    }
    for (path, quick) in [("/create/transaction", false), ("/create/transfer", true)] {
        let ops = ops.clone();
        routes.register(path, true, move |params, body| {
            let p = Query(params);
            let input = match ops.json(&p, &body) {
                Ok(input) => input,
                Err(e) => {
                    let error = json!({
                        "ret":1,
                        "stage":"parse_body",
                        "code":"create_transaction_invalid_json_body",
                        "err":e.to_string()
                    });
                    return Ok(Output::Json(error));
                }
            };
            let raw = match (ops.wallet.build)(&input, quick, now()?) {
                Ok(raw) => raw,
                Err(error) => return Ok(Output::Json(error)),
            };
            let t = ops.input.decode(raw)?;
            Ok(Output::Json(ops.describe(p, &t)?))
        });
    }
    for (path, raise) in [("/transaction/sign", false), ("/fee/raise", true)] {
        let ops = ops.clone();
        let handler = move |params, body: server::http::Body| {
            let p = Query(params);
            let input = ops.json(&p, &body)?;
            ops.signed(p, input, raise)
        };
        if raise {
            routes.submit(path, true, handler)
        } else {
            routes.register(path, true, handler)
        }
    }
    let parse = ops.clone();
    routes.register("/transaction/parse", true, move |params, body| {
        let mut p = Query(params);
        let mut t = parse.input.wire(&p, &body)?;
        if let Some(text) = p.get("set_fee") {
            let mut builder = TxBuilder::from_tx_ref(&t);
            builder.set_fee(Amount::from(text)?)?;
            t = builder.finalize(parse.input.codec().address_policy().context())?;
        }
        p.add_include("actions");
        Ok(Output::Json(parse.describe(p, &t)?))
    });
    for (path, simulate) in [
        ("/transaction/preflight", false),
        ("/transaction/simulate", true),
    ] {
        let ops = ops.clone();
        let reader = node.reader().clone();
        routes.sandbox_post(path, move |params, body, deadline| {
            let p = Query(params);
            let t = if simulate {
                ops.input.simulation_tx(&p, &body)?
            } else {
                ops.input.wire(&p, &body)?
            };
            let run =
                |route: Option<&str>| trial(&reader, &ops.txs, &t, &p, events, simulate, route);
            run_trial(deadline, &run)
        });
    }
    register_submission(
        routes,
        ops.input.clone(),
        ops.txs.clone(),
        ops.wallet.relay.clone(),
    );
}

/// Wire submission for hosts that delegate all wallet operations to clients.
pub fn register_submission<C: ChainConfig + 'static, X: ExtensionObject>(
    routes: &mut Routes,
    input: Arc<TxInput<C>>,
    txs: Arc<NodeTransactions<C, X>>,
    relay: Option<node::network::TxRelay<LocalChain<C, X>>>,
) {
    routes.submit("/submit/transaction", true, move |params, body| {
        let p = Query(params);
        let t = input.wire(&p, &body)?;
        let v = json!({
            "id": t.id().as_ref().to_hex(),
            "hash": t.hash().as_ref().to_hex()
        });
        super::submit(
            &input,
            &txs,
            relay.as_ref(),
            t,
            p.flag("only_insert_txpool")?,
            v,
        )
    });
}
