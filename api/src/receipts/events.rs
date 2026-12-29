//! Resolve an event path to its source action and render one receipt event.

use super::{asset, EventProfile};
use base::action::{ActionConf, ActionDescribe};
use base::ActionOf;
use chain::ChainConfig;
use engine::receipts::{Event, EventData, TexValue};
use serde_json::{json, Value};
use sys::{Ret, ToHex};

fn source<'a, A: ActionConf>(actions: &'a [A], path: &[u32]) -> Option<&'a A> {
    let (index, mut tail) = path.split_first()?;
    let mut action = actions.get(*index as usize)?;
    while !tail.is_empty() {
        let nested = action.nested()?;
        let branch = if nested.branches.len() == 1 {
            0
        } else {
            let (b, rest) = tail.split_first()?;
            tail = rest;
            *b as usize
        };
        let (i, rest) = tail.split_first()?;
        action = *nested.branches.get(branch)?.get(*i as usize)?;
        tail = rest;
    }
    Some(action)
}

impl<C: ChainConfig> EventProfile<C>
where
    ActionOf<C::Engine>: ActionDescribe,
{
    /// Resolve nested receipt paths using the same branch rules as the JSON API.
    pub fn source_action<'a>(
        self,
        actions: &'a [ActionOf<C::Engine>],
        event: &Event,
    ) -> Option<&'a ActionOf<C::Engine>> {
        source(actions, event.path.as_slice())
    }

    pub(crate) fn event(
        self,
        e: &Event,
        index: usize,
        actions: &[ActionOf<C::Engine>],
        unit: &str,
        ctx: chain_policy::DecodeContext,
    ) -> Ret<Value> {
        use EventData::*;
        let mut v = match &EventData::decode(e, ctx)? {
            AstSelect { count, selected } => {
                let indexes = (0..*count as usize)
                    .filter(|i| selected[i / 8] & (1 << (i % 8)) != 0)
                    .collect::<Vec<_>>();
                json!({"type":"ast_select","count":count,"selected":indexes})
            }
            AstIf { condition } => {
                json!({"type":"ast_if","condition":condition,"branch":if *condition{"then"}else{"else"}})
            }
            Transfer { transfer: t } => {
                json!({"type":"transfer","kind":t.action_kind,"from":t.from.to_readable(),"to":t.to.to_readable(),"asset":asset(&t.asset,unit)})
            }
            Log(log) => json!({"type":"log","topic":log.topic,"data":log.data.to_hex()}),
            TexDirected {
                kind,
                repeat,
                cell,
                from,
                to,
                asset: a,
            } => {
                json!({"type":"tex_directed","kind":kind,"repeat":repeat,"cell":cell,"from":from.to_readable(),"to":to.to_readable(),"asset":asset(a,unit)})
            }
            TexEscrow {
                kind,
                repeat,
                cell,
                owner,
                pay,
                value,
            } => {
                let a = match value {
                    TexValue::Asset(a) => asset(a, unit),
                    TexValue::DiamondCount(n) => json!({"type":"hacd","count":n}),
                };
                json!({"type":"tex_escrow","kind":kind,"repeat":repeat,"cell":cell,"owner":owner.to_readable(),"pay":pay,"asset":a})
            }
            TexDelivery { from, to, asset: a } => {
                json!({"type":"tex_delivery","from":from.to_readable(),"to":to.to_readable(),"asset":asset(a,unit)})
            }
            Fee {
                payer,
                paid,
                received,
            } => {
                json!({"type":"fee","payer":payer.to_readable(),"paid":paid.to_unit_string(unit),"received":received.to_unit_string(unit)})
            }
            GasFee {
                payer,
                escrow,
                refund,
                burned,
            } => {
                json!({"type":"gas_fee","payer":payer.to_readable(),"escrow":escrow.to_unit_string(unit),"refund":refund.to_unit_string(unit),"burned":burned.to_unit_string(unit)})
            }
            Reward { receiver, amount } => {
                json!({"type":"reward","receiver":receiver.to_readable(),"amount":amount.to_unit_string(unit)})
            }
            Burn {
                owner,
                asset: a,
                kind,
            } => {
                json!({"type":"burn","kind":kind,"owner":owner.to_readable(),"asset":asset(a,unit)})
            }
            FeeCredit { receiver, amount } => {
                json!({"type":"fee_credit","receiver":receiver.to_readable(),"amount":amount.to_unit_string(unit)})
            }
            Extension { kind, data } => {
                let action = self.source_action(actions, e);
                (self.extension)(*kind, data, unit, action)?
                    .unwrap_or_else(|| json!({"type":"raw","data":data.to_hex()}))
            }
        };
        v["namespace"] = json!(e.kind.namespace);
        v["code"] = json!(e.kind.code);
        v["version"] = json!(e.kind.version);
        v["event_index"] = json!(index);
        v["path"] = json!(e.path.as_slice());
        Ok(v)
    }
}
