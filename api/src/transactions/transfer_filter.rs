//! Filter transfers declared by a transaction without replaying its actions.

use super::action_json;
use crate::{receipts, Query};
use api_service::ChainQuery;
use base::action::{intent_against, ActionConf, ActionDescribe, TransferAsset};
use base::types::TxProtocol;
use base::ActionOf;
use chain::{ChainConfig, ChainTx};
use field::Address;
use serde_json::{json, Value};
use sys::{Ret, ToHex};

// Select declarations only. Executed branches and VM transfers belong to receipts.
pub(super) struct TransferFilter {
    from: Option<Address>,
    to: Option<Address>,
    coins: String,
    serials: Vec<u64>,
}

impl TransferFilter {
    pub(super) fn parse(p: &Query, ctx: chain_policy::DecodeContext) -> Ret<Self> {
        let (coins, serials) = p.coins("hsda")?;
        Ok(Self {
            from: p
                .get("from")
                .map(|s| Address::from_readable(s, ctx))
                .transpose()?,
            to: p
                .get("to")
                .map(|s| Address::from_readable(s, ctx))
                .transpose()?,
            coins,
            serials,
        })
    }
    pub(super) fn scan<C: ChainConfig>(&self, t: &ChainTx<C>, unit: &str) -> Ret<Value>
    where
        ActionOf<C::Engine>: ActionDescribe,
    {
        let tx = t.tx();
        let addrs = tx.addrs();
        let coins = &self.coins;
        let serials = &self.serials;
        let mut transfers = Vec::new();
        for (index, a) in tx.actions().iter().enumerate() {
            let Some(intent) = a.declared_intent() else {
                continue;
            };
            let selected = match &intent.asset {
                TransferAsset::Hac(_) => coins.contains('h'),
                TransferAsset::Sat(_) => coins.contains('s'),
                TransferAsset::Diamond(_) => coins.contains('d'),
                TransferAsset::Asset(v) => {
                    coins.contains('a')
                        && (serials.is_empty() || serials.contains(&v.serial.uint()))
                }
            };
            if !selected {
                continue;
            }
            let (src, dst) = intent_against(&intent, &tx.main(), &addrs)?;
            if self.from.is_some_and(|x| x != src) || self.to.is_some_and(|x| x != dst) {
                continue;
            }
            let row = json!({
                "action_index": index, "from":src.to_readable(),"to":dst.to_readable(),
                "asset":receipts::asset(&intent.asset,unit),"action":action_json(a)?
            });
            transfers.push(row);
        }
        Ok(json!({
            "id": t.id().as_ref().to_hex(),
            "timestamp": tx.timestamp().value(),
            "main_address": tx.main().to_readable(),
            "transfers": transfers
        }))
    }
}
