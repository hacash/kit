use super::*;
use vmwire::rt::{calc_func_sign, MAX_FUNC_PARAM_LEN};

pub(super) fn hex(input: &str) -> Ret<Vec<u8>> {
    let s = input.trim_prefix("0x");
    sys::bytes_from_hex(s.as_bytes(), s.len() / 2)
}

pub(super) fn scalar(input: &str) -> Ret<VmValue> {
    if input.trim() == "nil" {
        return Ok(VmValue::Nil);
    }
    let (raw, ty) = input
        .split_once(':')
        .ok_or_else(|| errf!("expected value:type"))?;
    let raw = raw.trim();
    macro_rules! parse {
        ($t:ident) => {
            VmValue::$t(raw.parse().map_err(|_| errf!("invalid {ty} value"))?)
        };
    }
    Ok(match ty.trim() {
        "nil" if raw.is_empty() || raw == "nil" => VmValue::Nil,
        "bool" => parse!(Bool),
        "u8" => parse!(U8),
        "u16" => parse!(U16),
        "u32" => parse!(U32),
        "u64" => parse!(U64),
        "u128" => parse!(U128),
        "address" => VmValue::Address(Address::from_readable(raw)?),
        "bytes" => VmValue::Bytes(hex(raw)?),
        _ => return Err(errf!("unsupported argument type {ty}")),
    })
}

pub(super) fn typed(v: &VmValue) -> Ret<Value> {
    use VmValue::*;
    let mut ty = v.ty().name();
    let data = match v {
        Nil => Value::Null,
        Bool(v) => json!(v),
        U8(v) => json!(v),
        U16(v) => json!(v),
        U32(v) => json!(v),
        U64(v) => json!(v.to_string()),
        U128(v) => json!(v.to_string()),
        Bytes(v) => json!(v.to_hex()),
        Address(v) => json!(v.to_readable()),
        Tuple(v) => Value::Array(v.as_slice().iter().map(typed).collect::<Ret<_>>()?),
        Compo(v) if v.is_list() => {
            ty = "list";
            Value::Array(v.with_list(|list| Ok(list.iter().map(typed).collect::<Ret<_>>()))??)
        }
        Compo(v) => {
            ty = "map";
            Value::Object(v.with_map(|map| {
                Ok(map
                    .iter()
                    .map(|(k, v)| Ok((k.to_hex(), typed(v)?)))
                    .collect::<Ret<_>>())
            })??)
        }
        Handle(_) => return Err(errf!("cannot return VM handle")),
    };
    Ok(json!({"type":ty,"value":data}))
}

// The synthetic transaction places the caller at index 0 and the callee at 1.
pub(super) fn call_code(function: &str, params: &str) -> Ret<ContractMainCallLeg> {
    let function = function.trim();
    if function.is_empty() {
        return Err(errf!("empty function"));
    }
    let sign = if function.starts_with("0x") {
        vmwire::rt::checked_func_sign(&hex(function)?)?
    } else {
        calc_func_sign(function)
    };
    let args = params
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .take(MAX_FUNC_PARAM_LEN + 1)
        .map(scalar)
        .collect::<Ret<Vec<_>>>()?;
    hvm::call::external_call(1, sign, &args)
}

#[test]
fn hex_accepts_one_optional_lowercase_prefix() {
    for input in ["af01", "0xaf01"] {
        assert_eq!(hex(input).unwrap(), [0xaf, 1]);
    }
    for input in ["0x0xaf01", "0Xaf01", "0xaf0", "0xgg"] {
        assert!(hex(input).is_err(), "{input}");
    }
}
