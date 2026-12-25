#![cfg(feature = "execute")]

//! `ChainReader::with_head_view`: one captured canonical view that serves
//! the head position, state reads and typed block reads from the SAME head
//! (the transaction-lookup view the node query routes build on).

#[allow(dead_code)]
mod leaf;

use base::consensus::{BlockHistory, LongestHeightForkChoice, MintParams};
use base::corestate::CoreStateRead;
use base::state::StateRead;
use base::upgrade::UpgradeFlags;
use chain::{BlockValidator, Chain, ChainConfig, NoAdmission, SubmitOutcome};
use engine::memstore::MemStorage;
use engine::Engine;
use field::Address;
use protocol::prelude::DefaultPreludeTx;
use sys::Rerr;

use leaf::{
    build_block, genesis_ref, leaf_account, leaf_funded_accounts, leaf_miner_address, prelude,
    transfer_tx, LeafKit, VALIDATION_TIME,
};

struct LiveChain;
impl ChainConfig for LiveChain {
    type Engine = LeafKit;
    type Validator = LiveRules;
    type Admission = NoAdmission;
    type Choice = LongestHeightForkChoice;
}

struct LiveRules;
impl BlockValidator<leaf::Action, DefaultPreludeTx> for LiveRules {
    fn validate_stateless(
        &self,
        _: &base::types::BlockRef<leaf::Action, DefaultPreludeTx>,
        _: &MintParams,
    ) -> Rerr {
        Ok(())
    }

    fn validate_block_time(
        &self,
        header: &base::types::BlockHeader,
        parent: &base::types::BlockHeader,
        _: u64,
    ) -> Rerr {
        assert!(
            header.timestamp > parent.timestamp,
            "block time must increase"
        );
        Ok(())
    }

    fn validate_against_parent(
        &self,
        _: &base::types::BlockRef<leaf::Action, DefaultPreludeTx>,
        _: &dyn base::types::BlockPkgView,
        _: &dyn BlockHistory,
        _: u64,
        _: UpgradeFlags,
    ) -> Rerr {
        Ok(())
    }

    fn verify_after_state(
        &self,
        _: &base::types::BlockRef<leaf::Action, DefaultPreludeTx>,
        _: &dyn StateRead,
        _: &dyn StateRead,
    ) -> Rerr {
        Ok(())
    }
}

fn open() -> Chain<LiveChain> {
    let engine = Engine::open(LeafKit::new(), MemStorage::new()).unwrap();
    Chain::open(engine, LiveRules, NoAdmission, LongestHeightForkChoice).unwrap()
}

#[test]
fn head_view_serves_position_state_and_blocks_from_one_capture() {
    let mut chain = open();
    let reader = chain.reader();
    let alice = Address::from(*leaf_account(1).address());
    let bob = Address::from(*leaf_account(2).address());
    let (alice_funded, bob_funded) = {
        let funded = leaf_funded_accounts();
        (funded[0].1, funded[1].1)
    };

    // Genesis view: height 0, the genesis hash as head, block 0 present.
    let (position, head_balance, genesis_hash, above_tip) = reader
        .with_head_view(|position, state, block| {
            let balance = CoreStateRead::wrap(state).balance_hac(&alice)?;
            let genesis = block(0)?;
            let hash = genesis.as_ref().map(|b| b.hash());
            let above = block(1)?;
            Ok((position, balance, hash, above.is_none()))
        })
        .unwrap()
        .result;
    assert_eq!(position.parent.height, 0);
    assert_eq!(position.parent.block_hash, genesis_ref().unwrap().hash());
    assert!(genesis_hash.is_some());
    assert!(above_tip);
    assert_eq!(
        head_balance.to_zhu_u128_exact().unwrap(),
        u128::from(alice_funded),
        "the view reads the composite HAC record"
    );

    // Submit a funded transfer block and re-read: the SAME view must show
    // the new head, the moved balances and the block at its height.
    let tx = transfer_tx(&leaf_account(1), &bob, 25, 10, VALIDATION_TIME + 10).unwrap();
    let block = build_block(
        position.parent.block_hash,
        1,
        VALIDATION_TIME + 10,
        prelude(leaf_miner_address(), VALIDATION_TIME + 10),
        vec![tx.clone()],
    );
    let decoded = chain.codec().decode_block(block.bytes()).unwrap();
    let expected = decoded.bind();
    assert!(matches!(
        chain
            .submit_network_block(&decoded, VALIDATION_TIME + 10)
            .unwrap(),
        SubmitOutcome::Connected(bind) if bind == expected
    ));

    let (position, after, block_one, tx_seen) = reader
        .with_head_view(|position, state, block| {
            let state = CoreStateRead::wrap(state);
            let a = state.balance_hac(&alice)?;
            let b = state.balance_hac(&bob)?;
            let block = block(1)?;
            let seen = state.tx_exist(&tx.hash())?;
            Ok((position, (a, b), block, seen))
        })
        .unwrap()
        .result;
    assert_eq!(position.parent, expected);
    assert_eq!(
        after.0.to_zhu_u128_exact().unwrap(),
        u128::from(alice_funded - 25 - 10),
        "alice paid the transfer and the fee"
    );
    assert_eq!(
        after.1.to_zhu_u128_exact().unwrap(),
        u128::from(bob_funded + 25),
        "bob received the transfer"
    );
    let block_one = block_one.expect("block at height 1 in the same view");
    assert_eq!(block_one.hash(), expected.block_hash);
    assert_eq!(
        tx_seen,
        Some(field::BlockHeight::from(expected.height)),
        "tx_exist mapping is visible in the same capture"
    );
    assert!(
        block_one
            .block()
            .txs
            .iter()
            .any(|sealed| sealed.hash() == tx.hash()),
        "the looked-up transaction is a member of the candidate block"
    );
}
