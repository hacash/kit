use super::*;
use base::types::{tx::sign_address, TxBuilder, TxProtocol};
use chain::TrialOutcome;
use field::{Amount, Sign};
use node::{
    network::{RelayOutcome, TxRelay},
    transactions::SubmissionMode,
};
use sys::Account;
use txpool::{PoolRejection, StoreOutcome};

pub fn submission_response(mut v: Value, stored: StoreOutcome, queued: bool) -> Ret<Output> {
    let status = match stored {
        StoreOutcome::Stored => "stored",
        StoreOutcome::Replaced => "replaced",
        StoreOutcome::Duplicate => "duplicate",
        StoreOutcome::NotStored(PoolRejection::Capacity) => "capacity",
        StoreOutcome::NotStored(PoolRejection::UnderpricedReplacement) => "underpriced_replacement",
    };
    v["status"] = json!(status);
    v["relay_queued"] = json!(queued);
    if matches!(stored, StoreOutcome::NotStored(_)) && !queued {
        v["ret"] = json!(1);
        v["err"] = json!(status);
    }
    Ok(Output::Json(v))
}

/// The host's SDK produces wire data. Only the chain codec seals it for Node.
pub struct Wallet<C: ChainConfig + 'static, X: ExtensionObject = node::network::NoExtension> {
    pub relay: Option<TxRelay<LocalChain<C, X>>>,
    pub local_keys: bool,
    pub build: fn(&Value, bool, u64) -> Result<Vec<u8>, Value>,
}

fn hex<const N: usize>(v: &Value, key: &str) -> Ret<[u8; N]> {
    let text = v[key].as_str().ok_or_else(|| errf!("missing {key}"))?;
    sys::bytes_from_hex(text.as_bytes(), N)?
        .try_into()
        .map_err(|_| errf!("invalid {key}"))
}

fn sign<C: ChainConfig>(t: &ChainTx<C>, input: &Value, raise: bool) -> Ret<(ChainTx<C>, Value)> {
    let mut builder = TxBuilder::from_tx_ref(t);
    let sign = if input.get("private_key").is_some() || input.get("password").is_some() {
        if input.get("public_key").is_some() || input.get("signature").is_some() {
            return Err(errf!("provide either private_key or an external signature"));
        }
        let account = match (input.get("private_key"), input.get("password")) {
            (Some(_), None) => Account::create_by_secret_key_value(hex(input, "private_key")?)?,
            (None, Some(Value::String(password))) if !password.is_empty() => {
                Account::create_by_password(password)?
            }
            _ => return Err(errf!("provide private_key or password")),
        };
        builder.fill_sign_account(&account)?
    } else {
        let sign = Sign {
            publickey: hex::<33>(input, "public_key")?.into(),
            signature: hex::<64>(input, "signature")?.into(),
        };
        builder.push_sign_checked(sign.clone())?;
        sign
    };
    let address = sign_address(&sign);
    if raise && address != t.tx().main() {
        return Err(errf!("fee must be signed by main_address"));
    }
    let info = json!({
        "address": address.to_readable(),
        "public_key": sign.publickey.as_ref().to_hex(),
        "signature": sign.signature.as_ref().to_hex()
    });
    Ok((builder.finalize(), info))
}

fn trial<C: ChainConfig + 'static, X: ExtensionObject>(
    reader: &chain::ChainReader<C>,
    txs: &NodeTransactions<C, X>,
    tx: &ChainTx<C>,
    q: &Query,
    events: EventProfile<C>,
    simulate: bool,
) -> Ret<Output>
where
    ActionOf<C::Engine>: ActionDescribe,
{
    let now = now()?;
    let (head, result) = if simulate {
        if q.get("gas_max").is_some() {
            return Err(errf!(
                "full simulation uses the signed gas_max; use /contract/simulate for an override"
            ));
        }
        reader.read_canonical(|head, _| {
            let draft = head.sandbox(txs.trial_author(), now)?;
            let features = events.mask();
            let output = match draft.simulate_tx(tx, features)? {
                Ok(receipt) => Ok(events.tx_events(&receipt, tx, features, q.unit()?)?),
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
                    v["logs"] = Value::Array(
                        out.logs
                            .iter()
                            .map(receipts::log_json)
                            .collect::<Ret<_>>()?,
                    );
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
    v["hash"] = json!(tx.hash().as_ref().to_hex());
    v["head_hash"] = json!(head.block_hash.as_ref().to_hex());
    v["head_height"] = json!(head.height);
    v["execution_height"] = json!(head.height + 1);
    Ok(Output::Json(v))
}

pub fn now() -> Ret<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .map_err(|e| errf!("{e}"))
}

pub struct TxInput<C: ChainConfig> {
    codec: chain::ChainCodec<C>,
    max: usize,
    validate: fn(&ChainTx<C>) -> sys::Rerr,
}

impl<C: ChainConfig + 'static> TxInput<C> {
    pub fn new(
        codec: chain::ChainCodec<C>,
        max: usize,
        validate: fn(&ChainTx<C>) -> sys::Rerr,
    ) -> Self {
        Self {
            codec,
            max,
            validate,
        }
    }

    fn decode(&self, raw: Vec<u8>) -> Ret<ChainTx<C>> {
        let bound = self.codec.decode_tx(sys::Bytes::from_vec(raw))?;
        let tx = self.codec.network_tx(&bound)?;
        (self.validate)(tx)?;
        Ok(tx.clone())
    }

    fn wire(&self, p: &Query, body: &[u8]) -> Ret<ChainTx<C>> {
        self.decode_wire(p.get("encoding").unwrap_or("raw"), body)
    }

    fn decode_wire(&self, encoding: &str, body: &[u8]) -> Ret<ChainTx<C>> {
        let raw = match encoding {
            "raw" if body.len() <= self.max => body.to_vec(),
            "hex" if body.len() <= self.max * 2 => sys::bytes_from_hex(body, body.len() / 2)?,
            "raw" | "hex" => return Err(errf!("transaction exceeds ingress byte limit")),
            _ => return Err(errf!("expected raw or hex transaction")),
        };
        self.decode(raw)
    }

    // The VM tools also send plain hex and {"hex":"..."} without an encoding.
    pub(super) fn simulation_tx(&self, p: &Query, body: &[u8]) -> Ret<ChainTx<C>> {
        let text = body.trim_ascii();
        let input;
        let hex = match p.get("encoding") {
            Some("raw") => return self.decode_wire("raw", body),
            Some("json") | None if text.starts_with(b"{") => {
                input = serde_json::from_slice::<Value>(text)
                    .map_err(|e| errf!("invalid JSON: {e}"))?;
                input["hex"]
                    .as_str()
                    .ok_or_else(|| errf!("missing hex"))?
                    .as_bytes()
            }
            Some("hex") => text,
            None if text.starts_with(b"0x") || text.iter().all(u8::is_ascii_hexdigit) => text,
            None => return self.decode_wire("raw", body),
            _ => return Err(errf!("expected raw, hex or JSON transaction")),
        };
        self.decode_wire("hex", hex.trim_prefix(b"0x"))
    }
}

struct Operations<C: ChainConfig + 'static, X: ExtensionObject> {
    input: Arc<TxInput<C>>,
    txs: Arc<NodeTransactions<C, X>>,
    wallet: Wallet<C, X>,
    deploy: fn(&ChainTx<C>) -> Option<Address>,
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
        if t.bytes().len() > self.input.max {
            return Err(errf!("transaction exceeds ingress byte limit"));
        }
        p.add_include("body");
        let mut v = transactions::describe::<C>(&p, t, self.deploy)?;
        v["size"] = json!(t.bytes().len());
        v["fee_purity"] = json!(t.fee_purity().to_string());
        if let Some(addr) = p.get("sign_address") {
            v["sign_hash"] = json!(t
                .sign_hash_for(&Address::from_readable(addr)?)
                .as_ref()
                .to_hex())
        }
        Ok(v)
    }

    fn submit(&self, t: ChainTx<C>, local: bool, v: Value) -> Ret<Output> {
        let mode = if local {
            SubmissionMode::LocalOnly
        } else {
            SubmissionMode::Relay
        };
        let submitted = self.txs.submit_transaction(&t, mode, now()?)?;
        let queued =
            submitted.relay
                && self.wallet.relay.as_ref().is_some_and(|r| {
                    r.enqueue(self.input.codec.bind_tx(t)) == RelayOutcome::Queued
                });
        submission_response(v, submitted.stored, queued)
    }

    fn signed(&self, p: Query, input: Value, raise: bool) -> Ret<Output> {
        let mut t = if raise && input.get("hash").is_some() {
            if input.get("body").is_some() {
                return Err(errf!("provide hash or body"));
            }
            let hash = Hash::from(hex::<32>(&input, "hash")?);
            let tx = self
                .txs
                .pool()
                .get(&hash)?
                .ok_or_else(|| errf!("transaction not found in pool"))?;
            (self.input.validate)(&tx)?;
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
            t = builder.finalize();
        }
        let (signed, info) = sign::<C>(&t, &input, raise)?;
        let local = p.flag("only_insert_txpool")?;
        let mut v = self.describe(p, &signed)?;
        v["sign_data"] = info;
        if raise {
            self.submit(signed, local, v)
        } else {
            Ok(Output::Json(v))
        }
    }
}

pub fn register<C, N, X: ExtensionObject>(
    routes: &mut Routes,
    node: Arc<Node<N>>,
    txs: Arc<NodeTransactions<C, X>>,
    input: Arc<TxInput<C>>,
    wallet: Wallet<C, X>,
    events: EventProfile<C>,
    deploy: fn(&ChainTx<C>) -> Option<Address>,
) where
    C: ChainConfig + 'static,
    N: NodeConfig<Chain = LocalChain<C, X>> + 'static,
    ActionOf<C::Engine>: ActionDescribe,
{
    let ops = Arc::new(Operations {
        input,
        txs,
        wallet,
        deploy,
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
            t = builder.finalize();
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
            let run = || trial(&reader, &ops.txs, &t, &p, events, simulate);
            #[cfg(feature = "hvm")]
            return hvm::exec::with_sandbox_deadline(deadline, run);
            #[cfg(not(feature = "hvm"))]
            {
                let _ = deadline;
                run()
            }
        });
    }
    routes.submit("/submit/transaction", true, move |params, body| {
        let p = Query(params);
        let t = ops.input.wire(&p, &body)?;
        let v = json!({
            "hash": t.hash().as_ref().to_hex(),
            "hash_with_fee": t.hash_with_fee().as_ref().to_hex()
        });
        ops.submit(t, p.flag("only_insert_txpool")?, v)
    });
}
