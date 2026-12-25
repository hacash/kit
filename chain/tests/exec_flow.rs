#![cfg(feature = "execute")]
//! Engine execution FLOW tests (E-T2): the section-6.3 block order, the
//! §8.6 transaction order through `protocol::exec`, fee settlement,
//! receipts, the storage-budget lifecycle (E6 port), the stateless /
//! parent validation entries, precheck, and the section-3.4 / section-7.3
//! capability and hook probes — driven against the A12 second-chain leaf
//! (`mod leaf`) on MemStorage-style test doubles.

mod leaf;

use std::sync::Arc;

use base::consensus::ForkChoiceKey;
use base::tx_view::ExecMode;
use base::types::{Transaction, TxRef};
use chain::{Branch, HistoricalMode};
use field::{Address, Amount, Encode as _, Hash};

use engine::cap::{HostReplayCredential, TrustCred};
use engine::overlay::{
    consume_block_contract_storage_discount, init_block_contract_storage_budget,
    read_block_contract_storage_snapshot, settle_block_contract_storage_budget,
    verify_block_contract_storage_state, ContractStorageFeeConfig, BLOCK_BUDGET_START_KEY,
    BLOCK_BUDGET_USED_KEY,
};
use engine::receipts::{
    EventData, ReceiptConfig, BURN, DEFAULT_FEATURES, FEE, GAS_FEE, REWARD,
};
use engine::storage::StorageBatch;

use leaf::{
    balance_at, budget_record_at, budget_transients_at, build_block, build_block_raw,
    commit_product, genesis_ref, guards_tx, leaf_account, leaf_funded_accounts, leaf_hasher,
    leaf_miner_address, note_tx, prelude, read_at, skip_probe_tx, transfer_tx,
    LeafKit, TestHistory, TestHooks, TestRules, VALIDATION_TIME,
};

fn alice() -> Address {
    leaf_funded_accounts()[0].0
}

fn bob() -> Address {
    leaf_funded_accounts()[1].0
}

fn carol() -> Address {
    // A distinct unfunded RECIPIENT (recipients need no balance).
    Address::from(*leaf_account(3).address())
}

fn miner() -> Address {
    leaf_miner_address()
}

/// Fresh engine + genesis handles for a kit.
fn setup(
    config: LeafKit,
) -> (
    Arc<engine::Engine<LeafKit>>,
    Arc<dyn engine::storage::Storage>,
    Arc<dyn base::types::BlockPkgView>,
) {
    let storage = leaf::TestStorage::with_receipts(Some(ReceiptConfig {
        open_height: 1,
        keep_blocks: 0,
        features: DEFAULT_FEATURES | FEE | GAS_FEE | REWARD | BURN,
    }));
    let eng = engine::Engine::open(config, Arc::clone(&storage)).expect("engine open");
    let genesis_view = genesis_ref().expect("leaf genesis").as_view();
    (eng, storage, genesis_view)
}

// --- 1. the section-6.3 order: receipts, fee settlement, state effects ----

#[test]
fn block_execution_order_fee_settlement_and_receipts() {
    let rules = TestRules::new();
    let (eng, storage, genesis_view) = setup(LeafKit::new());
    let parent = storage.durable_snapshot();
    let parent_id = parent.id();
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };
    let hooks = TestHooks::new();

    let ts = 10u64;
    let t1 = transfer_tx(&leaf_account(1), &bob(), 100, 2, ts).unwrap();
    let t2 = transfer_tx(&leaf_account(1), &carol(), 50, 3, ts).unwrap();
    let block = build_block(
        genesis_view.hash(),
        1,
        ts,
        prelude(miner(), ts),
        vec![t1, t2],
    );
    let hash = block.hash();

    let product = leaf::host_strict_sequence(
        &eng,
        &block,
        &genesis_view,
        parent,
        &history,
        &rules,
        &hooks,
    )
    .expect("block 1 executes");

    let receipts = product.step.receipts().expect("block receipts enabled");
    assert_eq!(receipts.block_hash, hash);
    assert_eq!(receipts.transactions.len(), block.block().txs.len());
    assert!(!receipts.transactions[0]
        .events
        .iter()
        .any(|event| matches!(event.data, EventData::Fee { .. })));
    for (receipt, fee) in receipts.transactions[1..].iter().zip([2, 3]) {
        assert!(receipt.events.iter().any(|event| matches!(
            &event.data,
            EventData::Fee { payer, paid, .. }
                if *payer == alice() && paid.to_fin_string() == Amount::zhu(fee).to_fin_string()
        )));
    }

    // The deterministic rules ran EXACTLY once each (ASERT exactly once).
    assert_eq!(rules.calls(), (1, 1, 1));

    let balance = |snapshot: &Arc<dyn engine::state::StateSnapshot>, address: Address| {
        balance_at(snapshot, &address).unwrap().to_fin_string()
    };
    for features in [None, Some(DEFAULT_FEATURES)] {
        let comparison_store = leaf::TestStorage::with_receipts(features.map(|features| {
            ReceiptConfig {
                open_height: 1,
                keep_blocks: 0,
                features,
            }
        }));
        let comparison_engine = engine::Engine::open(LeafKit::new(), comparison_store).unwrap();
        let comparison = comparison_engine
            .execute_block(
                comparison_engine.durable_snapshot(),
                &block,
                &comparison_engine.cap_strict(),
            )
            .unwrap();
        assert_eq!(
            comparison.step.receipts().map(|receipts| receipts.features),
            features
        );
        assert_eq!(
            comparison.step.delta().delta_bytes(),
            product.step.delta().delta_bytes()
        );
        assert_eq!(comparison.child_id, product.child_id);
        // Sender debit includes the two transfer amounts and both fees.
        // The miner credit includes the reward and the two credited fees.
        for address in [alice(), miner()] {
            assert_eq!(
                balance(&comparison.snapshot, address),
                balance(&product.snapshot, address)
            );
        }
    }

    // Child bind + version identity.
    assert_eq!(product.height, 1);
    assert_eq!(product.block_hash, hash);
    assert_eq!(product.snapshot.bind().height, 1);
    assert_eq!(product.snapshot.bind().block_hash, hash);
    assert_eq!(product.child_id, product.step.child());
    assert_eq!(product.step.parent(), parent_id);
    product.step.verify_child().expect("version step verifies");

    // Commit and check the settled balances (fee_got -> the prelude's
    // fee receiver, the miner).
    let child = commit_product(&storage, product).expect("commit block 1");
    assert_eq!(child.bind().height, 1);
    let total_fees = Amount::zhu(2 + 3);
    // Balances compare by fin string: a computed Amount and a constructed
    // literal can carry different (equivalent) encodings.
    let amt = |a: Amount| a.to_fin_string();
    assert_eq!(
        amt(balance_at(&child, &alice()).unwrap()),
        amt(Amount::zhu(10_000_000 - 100 - 2 - 50 - 3)),
        "alice pays two transfers plus fees"
    );
    assert_eq!(
        amt(balance_at(&child, &bob()).unwrap()),
        amt(Amount::zhu(5_000_000 + 100))
    );
    // Carol is an unfunded recipient: she holds exactly what she received.
    assert_eq!(
        amt(balance_at(&child, &carol()).unwrap()),
        amt(Amount::zhu(50))
    );
    assert_eq!(
        amt(balance_at(&child, &miner()).unwrap()),
        amt(Amount::mei(1).add_mode_u128(&total_fees).unwrap()),
        "miner receives the reward plus the fee_got sum"
    );

    // The prelude reward rode the §8.7 TxExec leg (counted above: 1 mei
    // for the miner) and the tx-existence keys are marked at the OLD
    // mainnet layout `0x0a ‖ hash` (E-T3 deleted the provisional 0xB5 keys).
    for tx in &block.block().txs[1..] {
        let key = base::corestate::numeric_state_key(0x0a, &tx.hash());
        assert!(
            read_at(&child, &key).unwrap().is_some(),
            "tx existence key marked"
        );
    }
}

#[test]
fn replay_protection_rejects_the_same_block_twice() {
    let rules = TestRules::new();
    let (eng, storage, genesis_view) = setup(LeafKit::new());
    let parent = storage.durable_snapshot();
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };
    let hooks = TestHooks::new();

    let ts = 10u64;
    let t1 = transfer_tx(&leaf_account(1), &bob(), 1, 1, ts).unwrap();
    let duplicate_block = build_block(
        genesis_view.hash(),
        1,
        ts,
        prelude(miner(), ts),
        vec![t1.clone(), t1.clone()],
    );
    let checkpoint = storage.checkpoint();
    let Err(err) = eng.execute_block(Arc::clone(&parent), &duplicate_block, &eng.cap_strict())
    else {
        panic!("same-block duplicate must fail the block");
    };
    assert!(
        err.msg.contains("already exists in height 1"),
        "{}",
        err.msg
    );
    let seen_key = base::corestate::numeric_state_key(0x0a, &t1.hash());
    assert_eq!(read_at(&parent, &seen_key).unwrap(), None);
    assert_eq!(storage.checkpoint(), checkpoint);

    let (chain_id, genesis_hash) = eng.identity();
    let cred =
        HostReplayCredential::from_pairs(chain_id, genesis_hash, [(1, duplicate_block.hash())])
            .unwrap();
    let cap = eng.cap_trusted(TrustCred::HostReplay(cred)).unwrap();
    let trusted = eng
        .execute_block(Arc::clone(&parent), &duplicate_block, &cap)
        .unwrap();
    assert_eq!(trusted.mode, ExecMode::Sync);
    assert_eq!(trusted.step.receipts().unwrap().transactions.len(), 3);

    let block = build_block(genesis_view.hash(), 1, ts, prelude(miner(), ts), vec![t1]);
    let product = leaf::host_strict_sequence(
        &eng,
        &block,
        &genesis_view,
        parent,
        &history,
        &rules,
        &hooks,
    )
    .expect("first execution succeeds");
    let child = commit_product(&storage, product).expect("commit");

    // Re-executing the same transactions in the next block hits the
    // tx-existence replay gate (prepare stage, old mark_tx_exist). The
    // prelude credit of the failed block vanishes with its overlay.
    let t2 = transfer_tx(&leaf_account(1), &bob(), 1, 1, ts).unwrap();
    assert_eq!(
        t2.hash(),
        block.block().txs[1].hash(),
        "identical tx bytes produce the identity hash"
    );
    let block2 = build_block(
        child.bind().block_hash,
        2,
        ts + 10,
        prelude(miner(), ts + 10),
        vec![t2],
    );
    let Err(dup_err) = eng.execute_block(child, &block2, &eng.cap_strict()) else {
        panic!("duplicate tx must fail the block");
    };
    assert!(
        dup_err.msg.contains("already exists"),
        "got {}",
        dup_err.msg
    );
}

// --- 2. block layout enforcement ------------------------------------------

#[test]
fn prelude_position_is_enforced() {
    let (eng, storage, genesis_view) = setup(LeafKit::new());
    let parent = storage.durable_snapshot();

    let t1 = transfer_tx(&leaf_account(1), &bob(), 1, 1, 10).unwrap();
    let prelude_ref: TxRef<leaf::Action, protocol::prelude::DefaultPreludeTx> =
        TxRef::from_transaction(Transaction::Prelude(prelude(miner(), 10)));
    // Standard tx first, prelude second: layout error.
    let swapped = build_block_raw(genesis_view.hash(), 1, 10, vec![t1, prelude_ref]);
    let Err(e) = eng.execute_block(parent, &swapped, &eng.cap_strict()) else {
        panic!("misplaced prelude must fail the block");
    };
    assert!(
        e.msg.contains("first transaction must be a prelude"),
        "got {}",
        e.msg
    );
}

#[test]
fn prelude_cannot_reappear_later_in_the_block() {
    let (eng, storage, genesis_view) = setup(LeafKit::new());
    let parent = storage.durable_snapshot();

    let t1 = transfer_tx(&leaf_account(1), &bob(), 1, 1, 10).unwrap();
    let prelude_ref: TxRef<leaf::Action, protocol::prelude::DefaultPreludeTx> =
        TxRef::from_transaction(Transaction::Prelude(prelude(miner(), 10)));
    let prelude_ref2: TxRef<leaf::Action, protocol::prelude::DefaultPreludeTx> =
        TxRef::from_transaction(Transaction::Prelude(prelude(miner(), 10)));
    let twice = build_block_raw(
        genesis_view.hash(),
        1,
        10,
        vec![prelude_ref, t1, prelude_ref2],
    );
    let Err(e) = eng.execute_block(parent, &twice, &eng.cap_strict()) else {
        panic!("repeated prelude must fail the block");
    };
    assert!(
        e.msg.contains("prelude transaction cannot appear at index"),
        "got {}",
        e.msg
    );
}

// --- 3. validation entries -------------------------------------------------

#[test]
fn validate_parent_rejects_bad_links_and_timestamps() {
    let rules = TestRules::new();
    let (eng, _storage, genesis_view) = setup(LeafKit::new());
    let chain = leaf::configured_chain(&eng, Arc::clone(&rules), TestHooks::new());
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };

    let ok = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);
    chain
        .validate_parent(&ok, genesis_view.as_ref(), &history, VALIDATION_TIME)
        .expect("a correct block validates against its parent");

    // prev_hash mismatch.
    let wrong_prev = build_block(Hash::from([9u8; 32]), 1, 10, prelude(miner(), 10), vec![]);
    let e = chain
        .validate_parent(
            &wrong_prev,
            genesis_view.as_ref(),
            &history,
            VALIDATION_TIME,
        )
        .unwrap_err();
    assert!(e.msg.contains("does not match parent"), "got {}", e.msg);

    // Height gap.
    let wrong_height = build_block(genesis_view.hash(), 2, 10, prelude(miner(), 10), vec![]);
    let e = chain
        .validate_parent(
            &wrong_height,
            genesis_view.as_ref(),
            &history,
            VALIDATION_TIME,
        )
        .unwrap_err();
    assert!(
        e.msg.contains("does not extend parent height"),
        "got {}",
        e.msg
    );

    // Same-second block (must be strictly later than the parent; the
    // genesis sits at timestamp 0).
    let same_ts = build_block(genesis_view.hash(), 1, 0, prelude(miner(), 0), vec![]);
    let e = chain
        .validate_parent(&same_ts, genesis_view.as_ref(), &history, VALIDATION_TIME)
        .unwrap_err();
    assert!(
        e.msg.contains("later than parent timestamp"),
        "got {}",
        e.msg
    );

    // An independent rollup can accept several blocks per L1 timestamp.
    let fast_rules = TestRules {
        allow_same_second: true,
        ..Default::default()
    };
    let fast = leaf::configured_chain(&eng, Arc::new(fast_rules), TestHooks::new());
    fast.validate_parent(&same_ts, genesis_view.as_ref(), &history, VALIDATION_TIME)
        .expect("the chosen validator permits a same-second child");

    // Future block (validation_time is the injected now).
    let future = build_block(
        genesis_view.hash(),
        1,
        VALIDATION_TIME + 5,
        prelude(miner(), 10),
        vec![],
    );
    let e = chain
        .validate_parent(&future, genesis_view.as_ref(), &history, VALIDATION_TIME)
        .unwrap_err();
    assert!(e.msg.contains("in the future"), "got {}", e.msg);
}

#[test]
fn validate_parent_rejects_merkle_and_tx_size_violations() {
    let rules = TestRules::new();
    let (eng, _storage, genesis_view) = setup(LeafKit::new());
    let chain = leaf::configured_chain(&eng, Arc::clone(&rules), TestHooks::new());
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };

    // A guards tx carrying a 17 KiB blob payload (max_tx_size 16 KiB).
    let big = {
        let mut b =
            base::types::TxBuilder::<leaf::Action, protocol::prelude::DefaultPreludeTx>::standard(
                base::types::TX_TYPE_2,
                alice(),
                Amount::zhu(1),
            )
            .unwrap();
        b.push_action(leaf::Action::Blob(protocol::guard::Blob {
            data: field::BytesW2::from(vec![0u8; 17 * 1024]).unwrap(),
        }))
        .unwrap();
        b.set_timestamp(10).unwrap();
        b.fill_sign_account(&leaf_account(1)).unwrap();
        TxRef::from_transaction(b.build())
    };

    let err = eng.precheck_tx(&big, 1).unwrap_err();
    assert!(err.msg.contains("exceeds max"), "{err}");

    // Oversized tx (the merkle root is correct; the size rule fires).
    let oversized = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![big]);
    let e = chain
        .validate_parent(&oversized, genesis_view.as_ref(), &history, VALIDATION_TIME)
        .unwrap_err();
    assert!(e.msg.contains("exceeds max"), "got {}", e.msg);

    // Tampered merkle root over an otherwise-valid block.
    let valid = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let mut tampered = valid.block().clone();
    tampered.header.mrkl_root = Hash::from([7u8; 32]);
    let tampered_ref = base::types::BlockRef::from_block(tampered, leaf_hasher());
    let e = chain
        .validate_parent(
            &tampered_ref,
            genesis_view.as_ref(),
            &history,
            VALIDATION_TIME,
        )
        .unwrap_err();
    assert!(
        e.msg.contains("merkle root does not match"),
        "got {}",
        e.msg
    );
}

#[test]
fn validate_stateless_rejects_overcount_and_calls_rules_once() {
    let rules = TestRules::new();
    let (eng, _storage, genesis_view) = setup(LeafKit::new());
    let chain = leaf::configured_chain(&eng, Arc::clone(&rules), TestHooks::new());

    // max_block_txs = 8 (incl. prelude): a 9-tx block is rejected early.
    let mut txs = Vec::new();
    for n in 0..8u64 {
        txs.push(transfer_tx(&leaf_account(1), &bob(), 1, 1, 10 + n).unwrap());
    }
    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), txs);
    let e = chain.validate_stateless(&block).unwrap_err();
    assert!(e.msg.contains("tx count"), "got {}", e.msg);
    // The intrinsic check fires BEFORE the injected rules see the block.
    assert_eq!(
        rules.calls().0,
        0,
        "stateless rules not called on intrinsic failure"
    );

    // A small block reaches the rules exactly once.
    let ok = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);
    chain.validate_stateless(&ok).expect("small block passes");
    assert_eq!(rules.calls().0, 1);
}

#[test]
fn archive_runs_deterministic_validation_and_full_preparation_without_admission() {
    let rules = TestRules::new();
    let hooks = TestHooks::new();
    let (engine, storage, genesis) = setup(LeafKit::new());
    let mut chain = leaf::configured_chain(&engine, rules.clone(), hooks.clone());
    let history = TestHistory {
        genesis: genesis.clone(),
    };
    let score = ForkChoiceKey::from_height(0);
    let branch = || Branch {
        parent: genesis.as_ref(),
        snapshot: storage.durable_snapshot(),
        history: &history,
        score: &score,
    };

    let valid = build_block(genesis.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let candidate = chain
        .evaluate_historical_block(&valid, branch(), VALIDATION_TIME, HistoricalMode::Archive)
        .unwrap();
    assert_eq!(candidate.outcome.snapshot.bind().block_hash, valid.hash());
    assert_eq!(rules.calls(), (1, 1, 1));
    assert_eq!(hooks.counts(), (0, 0, 0, 0));

    let mut tampered = valid.block().clone();
    tampered.header.mrkl_root = Hash::from([7u8; 32]);
    let tampered = base::types::BlockRef::from_block(tampered, leaf_hasher());
    let Err(err) = chain.evaluate_historical_block(
        &tampered,
        branch(),
        VALIDATION_TIME,
        HistoricalMode::Archive,
    ) else {
        panic!("archive must verify Merkle roots");
    };
    assert!(err.msg.contains("merkle root does not match"));

    let probe = skip_probe_tx(&leaf_account(1), 1, 10).unwrap();
    let prepare = build_block(genesis.hash(), 1, 10, prelude(miner(), 10), vec![probe]);
    let Err(err) = chain.evaluate_historical_block(
        &prepare,
        branch(),
        VALIDATION_TIME,
        HistoricalMode::Archive,
    ) else {
        panic!("archive must run full preparation");
    };
    assert!(err.msg.contains("executed under full preparation"));
    assert_eq!(storage.durable_snapshot().bind().height, 0);
}

#[test]
fn probe_rule_rejection_discards_the_product_without_commit() {
    let rules = TestRules::new();
    let (eng, storage, genesis_view) = setup(LeafKit::new());
    let parent = storage.durable_snapshot();

    rules
        .reject_after
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };
    let hooks = TestHooks::new();
    let Err(e) = leaf::host_strict_sequence(
        &eng,
        &block,
        &genesis_view,
        parent,
        &history,
        &rules,
        &hooks,
    ) else {
        panic!("probe rule rejection must fail the block");
    };
    assert!(e.msg.contains("reject after-state"), "got {}", e.msg);
    assert_eq!(hooks.counts(), (1, 1, 1, 0));
    // Nothing was written: the durable base is unchanged (still genesis).
    let durable = storage.durable_snapshot();
    assert_eq!(durable.bind().height, 0);
    assert_eq!(durable.bind().block_hash, genesis_view.hash());
}

// --- 4. capability + hook probes (section 3.4 / section 7.3) ---------------

#[test]
fn strict_cap_never_flips_the_trusted_switches() {
    let (eng, _storage, genesis_view) = setup(LeafKit::new());
    let parent = eng.durable_snapshot();

    // SkipProbe succeeds ONLY under the Sync switches -> strict fails.
    let probe = skip_probe_tx(&leaf_account(1), 1, 10).unwrap();
    let block = build_block(
        genesis_view.hash(),
        1,
        10,
        prelude(miner(), 10),
        vec![probe],
    );
    let Err(e) = eng.execute_block(parent, &block, &eng.cap_strict()) else {
        panic!("SkipProbe must reject full preparation");
    };
    assert!(
        e.msg.contains("executed under full preparation"),
        "strict must run full preparation: got {}",
        e.msg
    );
}

#[test]
fn trusted_cap_flips_the_switches_but_never_outside_coverage() {
    let (eng, _storage, genesis_view) = setup(LeafKit::new());
    let parent = eng.durable_snapshot();

    let probe = skip_probe_tx(&leaf_account(1), 1, 10).unwrap();
    let block = build_block(
        genesis_view.hash(),
        1,
        10,
        prelude(miner(), 10),
        vec![probe],
    );
    let hash = block.hash();

    // Coverage refusal first: a credential for a DIFFERENT block.
    let (cid, ghash) = eng.identity();
    let wrong_cred = TrustCred::HostReplay(
        HostReplayCredential::from_pairs(cid, ghash, vec![(1u64, Hash::from([8u8; 32]))]).unwrap(),
    );
    let wrong_cap = eng
        .cap_trusted(wrong_cred)
        .expect("well-formed credential accepted");
    let Err(e) = eng.execute_block(parent.clone(), &block, &wrong_cap) else {
        panic!("non-covering cap must be refused");
    };
    assert!(
        e.msg.contains("outside the cap coverage"),
        "non-covering credential must be refused: got {}",
        e.msg
    );

    // The covering credential executes with the TrustedSkip switches.
    let cred = TrustCred::HostReplay(
        HostReplayCredential::from_pairs(cid, ghash, vec![(1u64, hash)]).unwrap(),
    );
    let cap = eng.cap_trusted(cred).expect("covering credential accepted");
    let product = eng
        .execute_block(parent, &block, &cap)
        .expect("covered trusted execution succeeds");
    assert_eq!(
        product.mode,
        ExecMode::Sync,
        "TrustedSkip maps to the Sync switches"
    );
    let receipts = product.step.receipts().expect("block receipts enabled");
    assert!(receipts.transactions[1]
        .logs()
        .any(|log| log.topic == "skip-probe"));
}

#[test]
fn strict_only_actions_reject_the_trusted_path() {
    let (eng, _storage, genesis_view) = setup(LeafKit::new());
    let parent = eng.durable_snapshot();

    let note = note_tx(&leaf_account(1), 5, 1, 10).unwrap();
    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![note]);
    let (cid, ghash) = eng.identity();
    let cred = TrustCred::HostReplay(
        HostReplayCredential::from_pairs(cid, ghash, vec![(1u64, block.hash())]).unwrap(),
    );
    let cap = eng.cap_trusted(cred).expect("covering credential accepted");
    let foreign = TrustCred::HostReplay(
        HostReplayCredential::from_pairs(cid ^ 1, ghash, vec![(1u64, block.hash())]).unwrap(),
    );
    let Err(e) = eng.cap_trusted(foreign) else {
        panic!("foreign-identity credential must be refused");
    };
    assert!(
        e.msg.contains("identity"),
        "foreign credential must fail identity binding: got {}",
        e.msg
    );
    let Err(e) = eng.execute_block(parent, &block, &cap) else {
        panic!("strict-only action must reject the trusted path");
    };
    assert!(
        e.msg.contains("TrustedSkip switches"),
        "strict-only action must reject the trusted path: got {}",
        e.msg
    );
}

#[test]
fn independent_validation_and_execution_stages_leave_admission_untouched() {
    let rules = TestRules::new();
    let (eng, _storage, genesis_view) = setup(LeafKit::new());
    let parent = eng.durable_snapshot();
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };
    let hooks = TestHooks::new();
    let validation = chain::BlockValidation::new(Arc::clone(&rules), eng.mint_params());

    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);
    validation.validate_stateless(&block).unwrap();
    validation
        .validate_parent(
            &block,
            genesis_view.as_ref(),
            &history,
            VALIDATION_TIME,
            eng.flags_at(1),
        )
        .unwrap();
    let outcome = eng
        .execute_block(Arc::clone(&parent), &block, &eng.cap_strict())
        .unwrap();
    assert_eq!(rules.calls(), (1, 1, 0));
    validation
        .verify_after_state(
            &block,
            &engine::overlay::SnapshotReader::new(outcome.snapshot),
            &engine::overlay::SnapshotReader::new(parent),
        )
        .unwrap();
    assert_eq!(rules.calls(), (1, 1, 1));
    assert_eq!(hooks.counts(), (0, 0, 0, 0));
}

#[test]
fn host_sequence_probe_rejection_blocks_the_commit() {
    let rules = TestRules::new();
    let (eng, storage, genesis_view) = setup(LeafKit::new());
    let parent = storage.durable_snapshot();
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };
    let hooks = TestHooks::new();

    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);

    // arrive rejection: the host stops before any execution.
    hooks
        .probes
        .reject_arrive
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let Err(e) = leaf::host_strict_sequence(
        &eng,
        &block,
        &genesis_view,
        parent.clone(),
        &history,
        &rules,
        &hooks,
    ) else {
        panic!("arrive rejection must stop the host sequence");
    };
    assert!(e.msg.contains("arrive"), "got {}", e.msg);
    assert_eq!(
        hooks.counts(),
        (1, 0, 0, 0),
        "arrive rejection stops the sequence"
    );
    hooks
        .probes
        .reject_arrive
        .store(false, std::sync::atomic::Ordering::SeqCst);

    // after_execute rejection: the tentative product is discarded and the
    // durable base never moves.
    hooks
        .probes
        .reject_after
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let Err(e) = leaf::host_strict_sequence(
        &eng,
        &block,
        &genesis_view,
        parent.clone(),
        &history,
        &rules,
        &hooks,
    ) else {
        panic!("after_execute rejection must discard the product");
    };
    assert!(e.msg.contains("after_execute"), "got {}", e.msg);
    assert_eq!(
        hooks.counts(),
        (2, 1, 1, 1),
        "the after probe saw every earlier phase"
    );
    assert_eq!(storage.durable_snapshot().bind().height, 0);
    hooks
        .probes
        .reject_after
        .store(false, std::sync::atomic::Ordering::SeqCst);

    // The clean pass calls all four hooks once (fresh probe counters).
    let hooks = TestHooks::new();
    let product = leaf::host_strict_sequence(
        &eng,
        &block,
        &genesis_view,
        parent,
        &history,
        &rules,
        &hooks,
    )
    .expect("clean pass");
    assert_eq!(hooks.counts(), (1, 1, 1, 1));
    commit_product(&storage, product).expect("commit after the clean pass");
    assert_eq!(storage.durable_snapshot().bind().height, 1);
}

// --- 5. the contract storage budget lifecycle (E6 port) --------------------

#[test]
fn budget_is_a_legacy_noop_without_the_param_section() {
    let (eng, storage, genesis_view) = setup(LeafKit::new());
    let parent = storage.durable_snapshot();
    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let product = eng
        .execute_block(parent, &block, &eng.cap_strict())
        .expect("block executes");
    assert!(budget_record_at(&product.snapshot).unwrap().is_none());
    assert_eq!(
        budget_transients_at(&product.snapshot).unwrap(),
        (false, false)
    );
}

#[test]
fn budget_settles_and_verifies_when_configured() {
    let mut config = LeafKit::new();
    config.with_budget = true;
    let (eng, storage, genesis_view) = setup(config);
    let parent = storage.durable_snapshot();

    // C = T x R = 10 x 10 = 100; idle block: B_next = min(C, B0 - 0 + R) = 100.
    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let product = eng
        .execute_block(parent, &block, &eng.cap_strict())
        .expect("block executes");
    assert_eq!(
        budget_record_at(&product.snapshot).unwrap(),
        Some((100, 100))
    );
    assert_eq!(
        budget_transients_at(&product.snapshot).unwrap(),
        (false, false)
    );

    // The next block keeps the record at capacity and never leaks.
    let child = commit_product(&storage, product).expect("commit");
    let block2 = build_block(child.bind().block_hash, 2, 20, prelude(miner(), 20), vec![]);
    let product2 = eng
        .execute_block(child, &block2, &eng.cap_strict())
        .expect("block 2 executes");
    assert_eq!(
        budget_record_at(&product2.snapshot).unwrap(),
        Some((100, 100))
    );
    assert_eq!(
        budget_transients_at(&product2.snapshot).unwrap(),
        (false, false)
    );
}

#[test]
fn budget_lifecycle_consume_quota_and_tx_rollback() {
    // Direct unit drive of the ported lifecycle over a base LayeredState
    // (old base/src/ledger/contract_storage.rs semantics).
    use base::state::{LayeredState, MemState, StateLayer as _, StateRead as BaseRead};
    let cfg = ContractStorageFeeConfig {
        rule_version: engine::overlay::CONTRACT_STORAGE_RULE_V1,
        target_capacity_blocks: 10,
        curve_steps: 1000,
        period_floor: 10,
        max_block_discount_bytes: 1024,
        store_perm_periods_max: 10_000,
        supplement_schedule: vec![(0, 10)],
    };
    let mut layer = LayeredState::new(Arc::new(MemState::new()));
    let snap = init_block_contract_storage_budget(&mut layer, &cfg, 5)
        .unwrap()
        .expect("active at height 5");
    assert_eq!(
        snap.remaining_start, 100,
        "missing record starts full (B0 = C)"
    );
    assert_eq!(snap.quota, 100);

    // Consume inside a tx scope; reads see the usage.
    let token = layer.push();
    let snap_tx = read_block_contract_storage_snapshot(&layer, &cfg, 5)
        .unwrap()
        .unwrap();
    let consumed = consume_block_contract_storage_discount(&mut layer, &snap_tx, 60).unwrap();
    assert_eq!(consumed.used_discount, 60);
    // Rollback removes the usage with the scope (old section C2).
    layer.discard_to(token).unwrap();
    let after = read_block_contract_storage_snapshot(&layer, &cfg, 5)
        .unwrap()
        .unwrap();
    assert_eq!(after.used_discount, 0);

    // Quota cap: 60 + 50 > 100 rejects (all-or-nothing).
    let s = read_block_contract_storage_snapshot(&layer, &cfg, 5)
        .unwrap()
        .unwrap();
    consume_block_contract_storage_discount(&mut layer, &s, 60).unwrap();
    let s = read_block_contract_storage_snapshot(&layer, &cfg, 5)
        .unwrap()
        .unwrap();
    assert!(consume_block_contract_storage_discount(&mut layer, &s, 50).is_err());

    // Settlement: B_next = min(C, 100 - 60 + 10) = 50; transients deleted.
    let settlement = settle_block_contract_storage_budget(&mut layer, &cfg, 5)
        .unwrap()
        .expect("settled");
    assert_eq!(settlement.discount_used, 60);
    assert_eq!(settlement.b_next, 50);
    verify_block_contract_storage_state(&layer, &cfg, 5).expect("no leaks");
    assert_eq!(
        (
            BaseRead::get(&layer, BLOCK_BUDGET_START_KEY)
                .unwrap()
                .is_some(),
            BaseRead::get(&layer, BLOCK_BUDGET_USED_KEY)
                .unwrap()
                .is_some()
        ),
        (false, false)
    );

    // A re-installed start key is a leak the verifier must catch.
    layer.set(BLOCK_BUDGET_START_KEY, field::Uint12::from(1u128).encode());
    assert!(verify_block_contract_storage_state(&layer, &cfg, 5).is_err());
    layer.del(BLOCK_BUDGET_START_KEY);

    // Disabled profile: no lifecycle at all.
    let off = ContractStorageFeeConfig::disabled();
    let mut l2 = LayeredState::new(Arc::new(MemState::new()));
    assert!(init_block_contract_storage_budget(&mut l2, &off, 5)
        .unwrap()
        .is_none());
    assert!(settle_block_contract_storage_budget(&mut l2, &off, 5)
        .unwrap()
        .is_none());
    verify_block_contract_storage_state(&l2, &off, 5).expect("disabled profile verifies");
}

// --- 6. precheck -----------------------------------------------------------

#[test]
fn precheck_tx_runs_the_stateless_rules() {
    let (eng, _storage, _genesis_view) = setup(LeafKit::new());

    let good = transfer_tx(&leaf_account(1), &bob(), 1, 1, 10).unwrap();
    eng.precheck_tx(&good, 1)
        .expect("a normal transfer prechecks");

    // All-GUARD topology is a precheck finding.
    let guards = guards_tx(&leaf_account(1), 10).unwrap();
    let e = eng.precheck_tx(&guards, 1).unwrap_err();
    assert!(e.msg.contains("cannot be all GUARD"), "got {}", e.msg);

    // Empty action list is a precheck finding.
    let empty = {
        let mut b =
            base::types::TxBuilder::<leaf::Action, protocol::prelude::DefaultPreludeTx>::standard(
                base::types::TX_TYPE_2,
                alice(),
                Amount::zhu(1),
            )
            .unwrap();
        b.set_timestamp(10).unwrap();
        b.fill_sign_account(&leaf_account(1)).unwrap();
        TxRef::from_transaction(b.build())
    };
    let e = eng.precheck_tx(&empty, 1).unwrap_err();
    assert!(e.msg.contains("actions cannot be empty"), "got {}", e.msg);

    // The prelude body carries no stateless precheck.
    let prelude_ref: TxRef<leaf::Action, protocol::prelude::DefaultPreludeTx> =
        TxRef::from_transaction(Transaction::Prelude(prelude(miner(), 10)));
    eng.precheck_tx(&prelude_ref, 1)
        .expect("prelude prechecks trivially");
}

// --- 7. failure atomicity + storage discipline ------------------------------

#[test]
fn a_failing_tx_fails_the_whole_block_and_leaves_the_parent_untouched() {
    let (eng, storage, genesis_view) = setup(LeafKit::new());
    let parent = storage.durable_snapshot();

    // A transfer FROM an unfunded account fails (insufficient balance), so
    // the whole block — including the good first transfer and the prelude
    // reward — must vanish.
    let good = transfer_tx(&leaf_account(1), &bob(), 1, 1, 10).unwrap();
    let bad = transfer_tx(&leaf_account(99), &bob(), 1, 1, 10).unwrap();
    let block = build_block(
        genesis_view.hash(),
        1,
        10,
        prelude(miner(), 10),
        vec![good, bad],
    );
    let Err(e) = eng.execute_block(parent.clone(), &block, &eng.cap_strict()) else {
        panic!("an underfunded transfer must fail the whole block");
    };
    assert!(
        e.msg.contains("insufficient balance") || e.msg.contains("balance"),
        "got {}",
        e.msg
    );
    // The parent is untouched and nothing was committed.
    let durable = storage.durable_snapshot();
    assert_eq!(durable.bind().height, 0);
    assert_eq!(
        balance_at(&durable, &alice()).unwrap(),
        Amount::zhu(10_000_000)
    );
}

#[test]
fn storage_rejects_stale_bases_and_broken_chains() {
    let rules = TestRules::new();
    let (eng, storage, genesis_view) = setup(LeafKit::new());
    let parent = storage.durable_snapshot();
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };
    let hooks = TestHooks::new();

    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let sibling = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let product = leaf::host_strict_sequence(
        &eng,
        &block,
        &genesis_view,
        parent,
        &history,
        &rules,
        &hooks,
    )
    .expect("executes");
    let sibling_product = eng
        .execute_block(storage.durable_snapshot(), &sibling, &eng.cap_strict())
        .expect("sibling executes");

    // Committing against a STALE base fails.
    let stale = storage.durable_snapshot();
    let committed = commit_product(&storage, product).expect("first commit ok");
    let Err(e) = storage.commit_batch(
        stale.as_ref(),
        StorageBatch {
            steps: Vec::new(),
            bodies: Vec::new(),
            meta_puts: vec![(b"k".to_vec(), b"v".to_vec())],
            meta_dels: Vec::new(),
            state_marker: None,
        },
    ) else {
        panic!("stale base must be rejected");
    };
    assert!(e.msg.contains("not the current durable"), "got {}", e.msg);

    // A broken chain: the sibling step's parent is the GENESIS id, not the
    // committed tip — rejected before anything is applied.
    let Err(e) = storage.commit_batch(
        committed.as_ref(),
        StorageBatch {
            steps: vec![sibling_product.step],
            bodies: Vec::new(),
            meta_puts: Vec::new(),
            meta_dels: Vec::new(),
            state_marker: None,
        },
    ) else {
        panic!("a broken step chain must be rejected");
    };
    assert!(e.msg.contains("chain gap"), "got {}", e.msg);

    // Metadata-only batch on the CURRENT base is legal.
    storage
        .commit_batch(
            committed.as_ref(),
            StorageBatch {
                steps: Vec::new(),
                bodies: Vec::new(),
                meta_puts: vec![(b"k".to_vec(), b"v".to_vec())],
                meta_dels: Vec::new(),
                state_marker: None,
            },
        )
        .expect("metadata-only batch accepted");
    // And an EMPTY batch is rejected.
    let Err(e) = storage.commit_batch(
        committed.as_ref(),
        StorageBatch {
            steps: Vec::new(),
            bodies: Vec::new(),
            meta_puts: Vec::new(),
            meta_dels: Vec::new(),
            state_marker: None,
        },
    ) else {
        panic!("an empty batch must be rejected");
    };
    assert!(e.msg.contains("empty storage batch"), "got {}", e.msg);
}

// --- 8. bodies -------------------------------------------------------------

#[test]
fn bodies_are_content_addressed_and_height0_rejected() {
    let (_eng, storage, _genesis_view) = setup(LeafKit::new());
    let data = b"block body bytes".to_vec();
    let hash = Hash::from(sys::calculate_hash(&data));
    storage
        .put_body(1, &hash, data.clone())
        .expect("body write");
    storage
        .put_body(1, &hash, data.clone())
        .expect("idempotent rewrite");
    assert_eq!(storage.read_body(&hash).unwrap(), Some(data));
    let Err(e) = storage.put_body(0, &hash, b"x".to_vec()) else {
        panic!("height 0 body must be rejected");
    };
    assert!(e.msg.contains("height 0"), "got {}", e.msg);
    assert!(storage.read_body(&Hash::from([1u8; 32])).unwrap().is_none());
}
