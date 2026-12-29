//! Handle explicit signing requests.

use base::types::sign_address;
use base::types::{TxBuilder, TxProtocol};
use chain::{ChainConfig, ChainTx};
use field::Sign;
use serde_json::{json, Value};
use sys::{errf, Account, Ret, ToHex};

pub(super) fn hex<const N: usize>(v: &Value, key: &str) -> Ret<[u8; N]> {
    let text = v[key].as_str().ok_or_else(|| errf!("missing {key}"))?;
    sys::fixed_from_hex(text.as_bytes())
}

pub(super) fn sign<C: ChainConfig>(
    t: &ChainTx<C>,
    input: &Value,
    raise: bool,
    ctx: chain_policy::DecodeContext,
) -> Ret<(ChainTx<C>, Value)> {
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
        builder.fill_sign_account(&account, ctx.address_policy)?
    } else {
        let sign = Sign {
            publickey: hex::<33>(input, "public_key")?.into(),
            signature: hex::<64>(input, "signature")?.into(),
        };
        builder.push_sign_checked(sign.clone(), ctx.address_policy)?;
        sign
    };
    let address = sign_address(&sign, ctx.address_policy)?;
    if raise && address != t.tx().main() {
        return Err(errf!("fee must be signed by main_address"));
    }
    let info = json!({
        "address": address.to_readable(),
        "public_key": sign.publickey.as_ref().to_hex(),
        "signature": sign.signature.as_ref().to_hex()
    });
    Ok((builder.finalize(ctx)?, info))
}
