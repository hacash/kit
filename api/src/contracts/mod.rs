mod fees;
pub use fees::status;
mod logs;
pub use logs::register_delete;
mod query;
mod values;

use super::*;
use base::{
    contract_vm::ContractMainCallLeg,
    types::{TxBuilder, TxProtocol, TxSign},
};
use chain::ChainReader;
use field::{AddrOrList, Amount};
use vmwire::rt::{ContractAddress, Value as VmValue};

pub struct CallConfig<C: ChainConfig + 'static> {
    pub debug_routes: bool,
    pub call_fee: Amount,
    pub call_credit: Amount,
    pub main_call: fn(&ChainTx<C>) -> Option<ContractMainCallLeg>,
}

fn address(s: &str) -> Ret<ContractAddress> {
    ContractAddress::from_addr(Address::from_readable(s)?)
}

fn response(deadline: Instant, run: impl FnOnce() -> Ret<Value>) -> Ret<Output> {
    hvm::exec::with_sandbox_deadline(deadline, run).map(Output::Json)
}

fn sandbox<C: ChainConfig + 'static>(
    reader: &ChainReader<C>,
    author: Option<Address>,
    requested: Option<u8>,
    call: ContractMainCallLeg,
    credit: Option<Amount>,
    transaction: impl FnOnce(u64, u8) -> Ret<ChainTx<C>>,
) -> Ret<Value> {
    reader.read_canonical(|head, _| {
        let tip = head.tip();
        let trial = head.sandbox(author, operations::now()?)?;
        let height = trial.height();
        let gas_max = requested.unwrap_or(trial.gas_cap()).min(trial.gas_cap());
        let tx = transaction(height, gas_max)?;
        let out = trial.simulate_main(&tx, call, gas_max, credit)?;
        let gas = out
            .compute
            .saturating_add(out.resource)
            .saturating_add(out.storage);
        Ok(json!({
            "status":"executed",
            "head_height": tip.height,
            "head_hash": tip.block_hash.as_ref().to_hex(),
            "execution_height": height,
            "caller": tx.tx().main().to_readable(),
            "gas_max": gas_max,
            "gas_used": gas,
            "gas_use": {"compute": out.compute, "resource": out.resource, "storage": out.storage},
            "return_value": values::typed(&out.value)?
        }))
    })
}

pub fn register<C: ChainConfig + 'static>(
    routes: &mut Routes,
    reader: ChainReader<C>,
    author: Option<Address>,
    profile: CallConfig<C>,
    input: Arc<TxInput<C>>,
) {
    logs::register(routes, reader.clone());
    fees::register(routes, reader.clone());
    query::register(routes, reader.clone(), profile.debug_routes);
    let r = reader.clone();
    routes.sandbox_get("/contract/call", move |params, _, deadline| {
        response(deadline, || {
            let p = Query(params);
            let contract = address(p.required("address")?)?;
            let caller = p
                .get("caller")
                .map(Address::from_readable)
                .transpose()?
                .or(author)
                .unwrap_or_default();
            let code = values::call_code(p.required("function")?, p.get("params").unwrap_or(""))?;
            sandbox(
                &r,
                author,
                p.parse("gas_max")?,
                code,
                Some(profile.call_credit.clone()),
                |height, gas_max| {
                    let mut b =
                        TxBuilder::<ActionOf<C::Engine>, base::PreludeOf<C::Engine>>::standard_by(
                            3,
                            caller,
                            profile.call_fee.clone(),
                            height,
                        )?;
                    b.set_addrlist(AddrOrList::from_list(vec![caller, contract.to_addr()])?)?;
                    b.set_gas_max(gas_max)?;
                    Ok(b.finalize())
                },
            )
        })
    });
    routes.sandbox_post("/contract/simulate", move |params, body, deadline| {
        response(deadline, || {
            let p = Query(params);
            let tx = input.simulation_tx(&p, &body)?;
            if tx.tx().ty() != 3 {
                return Err(errf!("simulation requires a type 3 transaction"));
            }
            tx.tx().verify_signature()?;
            let call = (profile.main_call)(&tx)
                .ok_or_else(|| errf!("missing top-level ContractMainCall"))?;
            let requested = p.parse("gas_max")?.or(tx.tx().gas_max_byte());
            let hash = tx.hash();
            let mut result = sandbox(&reader, author, requested, call, None, |_, _| Ok(tx))?;
            result["hash"] = json!(hash.as_ref().to_hex());
            Ok(result)
        })
    });
}

use base::tx_view::LogEntry;
use field::Decode;
use vmwire::rt::value::Value as Scalar;
fn scalar(input: &mut &[u8]) -> Ret<Scalar> {
    let (v, n) = Scalar::decode(input)?;
    *input = &input[n..];
    Ok(v)
}

fn raw(v: &Scalar) -> Ret<String> {
    v.scalar_bytes()
        .map(|b| b.to_hex())
        .ok_or_else(|| errf!("expected scalar VM value"))
}

pub(crate) fn log_json(log: &LogEntry) -> Ret<Value> {
    let (address, n) = Address::decode(&log.data)?;
    let mut bytes = &log.data[n..];
    let mut out = json!({"topic":log.topic,"address":address.to_readable()});
    let mut types = Vec::new();
    for key in ["topic0", "topic1", "topic2", "topic3", "data"] {
        let value = scalar(&mut bytes)?;
        types.push(value.ty().name());
        out[key] = json!(raw(&value)?);
    }
    if !bytes.is_empty() {
        return Err(errf!("trailing VM log data"));
    }
    out["value_types"] = json!(types);
    Ok(out)
}

pub(crate) fn returned(value: &[u8]) -> Ret<Value> {
    let mut bytes = value;
    let result = scalar(&mut bytes)?;
    if !bytes.is_empty() {
        return Err(errf!("trailing maincall result"));
    }
    values::typed(&result)
}
