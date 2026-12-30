//! Cross-check the stored projection against the canonical block before any
//! endpoint filters it. This code is never used to accept or execute blocks.
use base::types::{TxProtocol, TxRef, TxSign, TX_TYPE_3};
use base::ActionConf;
use engine::receipts::{
    BlockReceipts, EventData, AST_SELECT, BURN_FEE_CREDIT_KIND, BURN_GAS_FEE_KIND, BURN_KIND,
    BURN_LEGACY_FEE_KIND, BURN_MINER_PRECISION_KIND, BURN_REWARD_KIND, FEE_CREDIT, FEE_PAID,
    GAS_FEE_KIND, REWARD_KIND,
};
use field::{Amount, Hash};
use sys::{errc, Rerr};

fn corrupt(why: &str) -> sys::Error {
    errc(engine::codes::STORAGE_CORRUPT, why)
}

pub fn validate_block_receipts<A: ActionConf, P: TxSign>(
    hash: Hash,
    txs: &[TxRef<A, P>],
    record: &BlockReceipts,
    ctx: chain_policy::DecodeContext,
) -> Rerr {
    validate_with_extensions(hash, txs, record, ctx, None)
}

fn valid_miner_burn(
    kind: u16,
    owner: field::Address,
    asset: &base::TransferAsset,
    gross: &Amount,
    blackhole_kind: u16,
) -> bool {
    let base::TransferAsset::Hac(amount) = asset else {
        return false;
    };
    amount.is_positive()
        && if owner == base::BLACKHOLE_ADDR {
            kind == blackhole_kind && amount.cmp(gross).is_eq()
        } else {
            kind == BURN_MINER_PRECISION_KIND && amount <= gross
        }
}

pub fn validate_with_extensions<A: ActionConf, P: TxSign>(
    hash: Hash,
    txs: &[TxRef<A, P>],
    record: &BlockReceipts,
    ctx: chain_policy::DecodeContext,
    extension: Option<crate::ExtensionCheck>,
) -> Rerr {
    if record.block_hash != hash {
        return Err(corrupt("receipt block hash mismatch"));
    }
    if txs.len() != record.transactions.len() || txs.is_empty() {
        return Err(corrupt("receipt transaction count mismatch"));
    }
    record.validate_selection()?;
    let mut credit = Amount::zero();
    let receiver = txs[0].tx().fee_receiver();
    let want_credit = record.features.contains(FEE_CREDIT.selector());
    let check_credit = want_credit || record.block_events.iter().any(|e| e.kind == BURN_KIND);
    for (i, (t, row)) in txs.iter().zip(&record.transactions).enumerate() {
        let tx = t.tx();
        let mut saw_fee = false;
        let mut saw_gas = false;
        let mut saw_reward = false;
        let mut saw_settlement_burn = false;
        let mut gas_burn = None;
        let mut gas_paid = None;
        if check_credit {
            credit = credit.add_exact(&tx.fee_got())?;
        }
        for event in row.events.iter() {
            let path = event.path.as_slice();
            let data = EventData::decode(event, ctx)?;
            if matches!(data, EventData::Extension { .. }) {
                // Only a registered adapter may interpret this producer/version.
                if let Some(check) = extension {
                    if check(event, ctx)?
                        && (i == 0
                            || (!path.is_empty()
                                && super::events::source(tx.actions(), path).is_none()))
                    {
                        return Err(corrupt("invalid extension transaction or action path"));
                    }
                }
                continue;
            }
            // Empty paths are valid at transaction finalization. An IF can
            // emit a SELECT for its implicit branch before a child is entered.
            if !path.is_empty() && super::events::source(tx.actions(), path).is_none() {
                let (&branch, parent) = path.split_last().unwrap();
                if event.kind != AST_SELECT
                    || !super::events::source(tx.actions(), parent)
                        .and_then(|a| a.nested())
                        .is_some_and(|a| {
                            a.branches.len() > 1 && (branch as usize) < a.branches.len()
                        })
                {
                    return Err(corrupt("invalid receipt action path"));
                }
            }
            let valid = match data {
                EventData::Fee {
                    payer,
                    paid,
                    received,
                } => {
                    i != 0
                        && path.is_empty()
                        && !std::mem::replace(&mut saw_fee, true)
                        && payer == tx.main()
                        && paid.cmp(tx.fee()).is_eq()
                        && received.cmp(&tx.fee_got()).is_eq()
                }
                EventData::GasFee { payer, burned, .. } => {
                    gas_paid = Some(burned);
                    i != 0
                        && tx.ty() == TX_TYPE_3
                        && path.is_empty()
                        && !std::mem::replace(&mut saw_gas, true)
                        && payer == tx.main()
                }
                EventData::Reward { receiver, amount } => {
                    i == 0
                        && path.is_empty()
                        && !std::mem::replace(&mut saw_reward, true)
                        && tx.author() == Some(receiver)
                        && tx.block_reward().is_some_and(|v| amount.cmp(v).is_eq())
                }
                EventData::FeeCredit { .. } => false,
                EventData::Burn { owner, asset, kind } => match kind {
                    BURN_FEE_CREDIT_KIND => false,
                    BURN_MINER_PRECISION_KIND | BURN_REWARD_KIND => {
                        i == 0
                            && path.is_empty()
                            && !std::mem::replace(&mut saw_settlement_burn, true)
                            && tx.author() == Some(owner)
                            && tx.block_reward().is_some_and(|gross| {
                                valid_miner_burn(kind, owner, &asset, gross, BURN_REWARD_KIND)
                            })
                    }
                    BURN_LEGACY_FEE_KIND => {
                        i != 0
                            && tx.ty() != TX_TYPE_3
                            && path.is_empty()
                            && owner == tx.main()
                            && !std::mem::replace(&mut saw_settlement_burn, true)
                            && matches!(asset,base::TransferAsset::Hac(ref value) if value.is_positive()
                            && value.cmp(&tx.fee().sub_exact(&tx.fee_got())?).is_eq())
                    }
                    BURN_GAS_FEE_KIND => {
                        i != 0
                            && tx.ty() == TX_TYPE_3
                            && path.is_empty()
                            && owner == tx.main()
                            && matches!(asset,base::TransferAsset::Hac(value) if value.is_positive() && gas_burn.replace(value.clone()).is_none())
                    }
                    _ => i != 0,
                },
                _ => i != 0,
            };
            if !valid {
                return Err(corrupt("receipt event does not match transaction"));
            }
        }
        if let (Some(burned), Some(charged)) = (&gas_burn, &gas_paid) {
            if !burned.cmp(charged).is_eq() {
                return Err(corrupt("gas burn does not match gas settlement"));
            }
        }
        // Required producers can be deliberately removed, including on
        // individual historical blocks. A future schema counts as present.
        let missing = |kind: engine::receipts::EventKind| {
            let selector = kind.selector();
            record.features.contains(selector)
                && !row.events.iter().any(|e| e.kind.selector() == selector)
        };
        if (i > 0 && !saw_fee && missing(FEE_PAID))
            || (i == 0
                && !saw_reward
                && tx.block_reward().is_some_and(Amount::is_positive)
                && missing(REWARD_KIND))
            || (row.gas_charged > 0 && !saw_gas && missing(GAS_FEE_KIND))
        {
            return Err(corrupt("missing selected transaction settlement"));
        }
    }
    let mut saw_credit = false;
    let mut saw_burn = false;
    for event in &record.block_events {
        let valid = match EventData::decode(event, ctx)? {
            EventData::Extension { .. } => {
                if let Some(check) = extension {
                    if check(event, ctx)? {
                        return Err(corrupt("transaction extension in block settlement"));
                    }
                }
                continue;
            }
            EventData::FeeCredit {
                receiver: to,
                amount,
            } => {
                !std::mem::replace(&mut saw_credit, true)
                    && Some(to) == receiver
                    && amount.is_positive()
                    && amount.cmp(&credit).is_eq()
            }
            EventData::Burn { owner, kind, asset } => {
                !std::mem::replace(&mut saw_burn, true)
                    && Some(owner) == receiver
                    && valid_miner_burn(kind, owner, &asset, &credit, BURN_FEE_CREDIT_KIND)
            }
            _ => false,
        };
        if !valid || !event.path.as_slice().is_empty() {
            return Err(corrupt("invalid block settlement event"));
        }
    }
    if want_credit
        && credit.is_positive()
        && receiver.is_some()
        && !saw_credit
        && !record
            .block_events
            .iter()
            .any(|e| e.kind.selector() == FEE_CREDIT.selector())
    {
        return Err(corrupt("missing block fee credit"));
    }
    Ok(())
}
