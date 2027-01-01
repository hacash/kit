use api_service::ChainQuery;
use base::corestate::CoreStateRead;
use chain::{ChainConfig, ChainReader};
use field::{Address, Fold64};
use serde_json::{json, Value};
use server::http::{Output, Routes};
use sys::{errf, Ret, ToHex};

use crate::Query;

fn asset(core: &CoreStateRead<'_>, serial: Fold64) -> Ret<Value> {
    let mut v = json!({"serial":serial.uint().to_string(),"metadata":false});
    if let Some(meta) = core.asset(&serial)?.filter(|m| m.decimal.uint() <= 16) {
        v = json!({
            "serial": serial.uint().to_string(),
            "metadata": true,
            "decimal": meta.decimal.uint(),
            "name": meta.name.to_readable_or_hex(),
            "ticket": meta.ticket.to_readable_or_hex(),
            "supply": meta.supply.uint().to_string(),
            "issuer": meta.issuer.to_readable()
        });
    }
    Ok(v)
}

/// Only mount key creation on a local wallet listener.
pub fn register_creation(routes: &mut Routes) {
    routes.register("/create/account", true, move |params, _| {
        let count = Query(params).parse::<usize>("quantity")?.unwrap_or(1);
        if !(1..=200).contains(&count) {
            return Err(errf!("quantity must be 1..200"));
        }
        let mut list = Vec::with_capacity(count);
        for _ in 0..count {
            let key = sys::Account::create_randomly(&|buf| {
                getrandom::getrandom(buf).map_err(|e| errf!("{e}"))
            })?;
            list.push(json!({
                "address":key.readable(),
                "public_key":key.public_key().serialize_compressed().to_hex(),
                "private_key":key.secret_key().serialize().to_hex()
            }));
        }
        Ok(Output::Json(json!({"list":list})))
    });
}

pub fn register<C: ChainConfig + 'static>(routes: &mut Routes, r: ChainReader<C>) {
    let reader = r.clone();
    routes.register("/asset", false, move |params, _| {
        let p = Query(params);
        let serial = Fold64::from(p.parse("serial")?.ok_or_else(|| errf!("missing serial"))?)?;
        reader.read_canonical(|head, state| {
            let meta = asset(&CoreStateRead::wrap(state), serial)?;
            Ok(Output::Json(
                json!({"height": head.tip().height,"asset": meta}),
            ))
        })
    });
    let max = routes.response_limit();
    routes.register("/balance", false, move |params, _| {
        let p = Query(params);
        let unit = p.unit()?;
        let addresses = p
            .required("address")?
            .split(',')
            .map(str::trim)
            .map(|s| Address::from_readable(s, r.codec().address_policy().context()))
            .collect::<Ret<Vec<_>>>()?;
        if addresses.len() > 200 {
            return Err(errf!("at most 200 addresses"));
        }
        let (coins, serials) = p.coins("hsd")?;
        let names = p.include("diamonds");
        let metadata = p.include("asset_meta");
        let all = p.include("assets") || coins.contains('a');
        let serial = p.parse::<u64>("asset")?;
        // A ranking client must never combine balances from different generations.
        // Read the stable bind and the state through the same pinned snapshot.
        let render = |state: &dyn base::state::StateRead| -> Ret<Vec<Value>> {
            if names
                && coins.contains('d')
                && state.get(base::corestate::DIAMOND_FORM_KEY)?.as_deref() == Some(&[0])
            {
                return Err(errf!(
                    "diamond names unavailable: [chain].diamond_form is disabled"
                ));
            }
            let core = CoreStateRead::wrap(state);
            let mut metas = std::collections::HashMap::new();
            let mut list = Vec::new();
            for addr in &addresses {
                let b = core.balance(addr)?.unwrap_or_default();
                let mut v = json!({"address":addr.to_readable()});
                if coins.contains('h') {
                    v["hacash"] = json!(b.hacash.to_unit_string(unit));
                }
                if coins.contains('s') {
                    v["satoshi"] = json!(b.satoshi.uint().to_string());
                }
                if coins.contains('d') {
                    v["diamond_count"] = json!(b.diamond.uint());
                    if names {
                        v["diamonds"] = json!(core
                            .diamond_owned(addr)?
                            .map(|d| d.readable())
                            .unwrap_or_default());
                    }
                }
                if all || serial.is_some() || metadata {
                    let mut assets = Vec::new();
                    for item in b.assets.as_list() {
                        if serial.is_some_and(|s| s != item.serial.uint())
                            || !serials.is_empty() && !serials.contains(&item.serial.uint())
                        {
                            continue;
                        }
                        let mut entry = if metadata {
                            use std::collections::hash_map::Entry;
                            match metas.entry(item.serial.uint()) {
                                Entry::Vacant(slot) => {
                                    slot.insert(asset(&core, item.serial)?).clone()
                                }
                                Entry::Occupied(slot) => slot.get().clone(),
                            }
                        } else {
                            json!({"serial":item.serial.uint().to_string()})
                        };
                        entry["amount"] = json!(item.amount.uint().to_string());
                        assets.push(entry);
                    }
                    v["assets"] = Value::Array(assets);
                }
                list.push(v);
            }
            Ok(list)
        };
        if p.flag("confirm")? {
            let blocks = r.stable_blocks()?;
            let tip = blocks.tip();
            let list = blocks.with_state(render)?;
            return p.bounded(
                Output::Json(json!({
                    "height": tip.height, "hash": tip.block_hash.as_ref().to_hex(),
                    "stable": true, "list": list
                })),
                max,
            );
        }
        r.read_canonical(|head, state| {
            let list = render(state)?;
            let mut v = json!({"height":head.tip().height,"list":list});
            if p.include("context") {
                v["hash"] = json!(head.tip().block_hash.as_ref().to_hex());
            }
            p.bounded(Output::Json(v), max)
        })
    });
}
