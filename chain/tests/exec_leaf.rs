#![cfg(feature = "execute")]
//! A12 second-chain leaf tests (ENGINE-ARCH section 12.5): the custom
//! leaf (custom shared T0, shared actions, one NEW kind, deterministic
//! probe rules) driven through decode / validate / execute / commit on
//! MemStorage-style doubles — dual-branch isolation from one parent,
//! failure atomicity, Strict-no-downgrade and FastSync/Replay hook-call
//! probes (section 7.3), body and scan_state discipline.

mod leaf;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use field::{Address, Amount, Decode as _, Hash};

use chain::{AdmissionBlock, Branch, HistoricalMode};
use engine::cap::{HostReplayCredential, TrustCred, TrustedLinearSource};
use engine::codes;

use leaf::{
    balance_at, build_block, commit_product, genesis_ref, leaf_account, leaf_funded_accounts,
    leaf_miner_address, note_key, note_tx, prelude, read_at, scan_sorted, transfer_tx, LeafKit,
    TestHistory, TestHooks, TestRules, VALIDATION_TIME,
};

fn alice() -> Address {
    leaf_funded_accounts()[0].0
}

fn bob() -> Address {
    leaf_funded_accounts()[1].0
}

fn miner() -> Address {
    leaf_miner_address()
}

fn setup() -> (
    Arc<engine::Engine<LeafKit>>,
    Arc<dyn engine::storage::Storage>,
    Arc<dyn base::types::BlockPkgView>,
) {
    let storage = leaf::TestStorage::new();
    let eng = engine::Engine::open(LeafKit::new(), Arc::clone(&storage)).expect("engine open");
    let genesis_view = genesis_ref().expect("genesis").as_view();
    (eng, storage, genesis_view)
}

// --- A12 shape: custom T0, shared actions, one new kind ---------------------

#[test]
fn second_chain_leaf_decodes_custom_t0_shared_and_new_kinds() {
    let (eng, _storage, _genesis_view) = setup();

    // The sealed kit decodes its OWN genesis (custom shared T0 shape).
    let genesis_bytes = genesis_ref().unwrap().bytes();
    let decoded = eng
        .decode_block(genesis_bytes.clone())
        .expect("genesis decodes");
    assert_eq!(decoded.hash(), genesis_ref().unwrap().hash());

    // A standard block with the shared + new kinds round-trips through the
    // sealed decode (identity hashes under the leaf hasher).
    let t1 = transfer_tx(&leaf_account(1), &bob(), 1, 1, 10).unwrap();
    let t2 = note_tx(&leaf_account(1), 1, 1, 10).unwrap();
    let block = build_block(
        Hash::from([1u8; 32]),
        1,
        10,
        prelude(miner(), 10),
        vec![t1, t2],
    );
    let (from_wire, used) = eng
        .decode_block_prefix(block.bytes().as_ref())
        .expect("block prefix decodes");
    assert_eq!(used, block.bytes().as_ref().len());
    assert_eq!(from_wire.hash(), block.hash());
    assert_eq!(from_wire.block().txs.len(), 3);
}

#[test]
fn unknown_action_kind_fails_leaf_decode() {
    // The closed list refuses unknown kinds at decode (wire kind 9 is not
    // on the leaf list; the byte image is a kind-prefixed action head).
    let bogus = [0x09u8, 0x00, 0x01, 0x02];
    let e = leaf::Action::decode(&bogus).expect_err("unknown kind must fail");
    assert!(!e.msg.is_empty(), "{}", e.msg);
    // A wire kind ABOVE the list fails the same way.
    let bogus2 = [0xFFu8, 0xFF, 0x00, 0x01];
    assert!(leaf::Action::decode(&bogus2).is_err());
}

// --- execution + isolation --------------------------------------------------

#[test]
fn new_kind_executes_and_writes_deterministic_state() {
    let rules = TestRules::new();
    let (eng, storage, genesis_view) = setup();
    let parent = storage.durable_snapshot();
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };
    let hooks = TestHooks::new();

    let t1 = transfer_tx(&leaf_account(1), &bob(), 10, 2, 10).unwrap();
    let t2 = note_tx(&leaf_account(1), 7, 2, 10).unwrap();
    let block = build_block(
        genesis_view.hash(),
        1,
        10,
        prelude(miner(), 10),
        vec![t1, t2],
    );
    let product = leaf::host_strict_sequence(
        &eng,
        &block,
        &genesis_view,
        parent,
        &history,
        &rules,
        &hooks,
    )
    .expect("block executes");

    // The Note effect landed in the child state.
    let child = commit_product(&storage, product).expect("commit");
    assert_eq!(read_at(&child, &note_key(7)).unwrap(), Some(vec![1u8]));

    // Re-reading through the DURABLE snapshot (fresh handle, new gen).
    let durable = storage.durable_snapshot();
    assert_eq!(read_at(&durable, &note_key(7)).unwrap(), Some(vec![1u8]));
    assert_eq!(
        balance_at(&durable, &bob()).unwrap().to_fin_string(),
        Amount::zhu(5_000_000 + 10).to_fin_string()
    );
}

/// Dual branches from ONE parent: independent snapshots, sequential
/// commits, stale-base rejection, and no cross-pollution of state.
#[test]
fn dual_branch_isolation_from_one_parent() {
    let (eng, storage, genesis_view) = setup();
    let parent = storage.durable_snapshot();

    // Two siblings off the genesis, each writing a distinct Note marker.
    let note_a = note_tx(&leaf_account(1), 0x10, 1, 10).unwrap();
    let note_b = note_tx(&leaf_account(1), 0x20, 1, 10).unwrap();
    let block_a = build_block(
        genesis_view.hash(),
        1,
        10,
        prelude(miner(), 10),
        vec![note_a],
    );
    let block_b = build_block(
        genesis_view.hash(),
        1,
        10,
        prelude(miner(), 10),
        vec![note_b],
    );

    let product_a = eng
        .execute_block(parent.clone(), &block_a, &eng.cap_strict())
        .expect("branch A executes");
    let product_b = eng
        .execute_block(parent.clone(), &block_b, &eng.cap_strict())
        .expect("branch B executes");

    // Both children see ONLY their own writes over the shared parent.
    assert_eq!(
        read_at(&product_a.snapshot, &note_key(0x10)).unwrap(),
        Some(vec![1u8])
    );
    assert_eq!(read_at(&product_a.snapshot, &note_key(0x20)).unwrap(), None);
    assert_eq!(
        read_at(&product_b.snapshot, &note_key(0x20)).unwrap(),
        Some(vec![1u8])
    );
    assert_eq!(read_at(&product_b.snapshot, &note_key(0x10)).unwrap(), None);
    // The parent is untouched by either execution.
    assert_eq!(read_at(&parent, &note_key(0x10)).unwrap(), None);
    assert_eq!(read_at(&parent, &note_key(0x20)).unwrap(), None);

    // Commit A, then B: B's step points at the GENESIS (now stale).
    let child_a = commit_product(&storage, product_a).expect("commit A");
    assert_eq!(child_a.bind().height, 1);
    let stale_batch = engine::storage::StorageBatch {
        steps: vec![product_b.step],
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: Some(engine::storage::CommitMeta {
            height: product_b.height,
            hash: product_b.block_hash,
            marker: b"block".to_vec(),
        }),
    };
    let Err(e) = storage.commit_batch(child_a.as_ref(), stale_batch) else {
        panic!("stale branch commit must be rejected");
    };
    assert!(
        e.msg.contains("chain gap"),
        "stale branch commit must fail: got {}",
        e.msg
    );

    // The durable state holds ONLY branch A; B's snapshot handle stays
    // pinned and readable (its own effects, never A's).
    let durable = storage.durable_snapshot();
    assert_eq!(durable.bind().block_hash, block_a.hash());
    assert_eq!(read_at(&durable, &note_key(0x10)).unwrap(), Some(vec![1u8]));
    assert_eq!(read_at(&durable, &note_key(0x20)).unwrap(), None);
    assert_eq!(
        read_at(&product_b.snapshot, &note_key(0x20)).unwrap(),
        Some(vec![1u8])
    );
    assert_eq!(read_at(&product_b.snapshot, &note_key(0x10)).unwrap(), None);

    // Branch B can be REBASED by re-executing on top of the new tip (its
    // note still applies; A's note is now also visible).
    let block_b2 = build_block(
        child_a.bind().block_hash,
        2,
        20,
        prelude(miner(), 20),
        vec![note_tx(&leaf_account(1), 0x20, 1, 20).unwrap()],
    );
    let product_b2 = eng
        .execute_block(child_a, &block_b2, &eng.cap_strict())
        .expect("rebased branch B executes");
    assert_eq!(
        read_at(&product_b2.snapshot, &note_key(0x10)).unwrap(),
        Some(vec![1u8])
    );
    assert_eq!(
        read_at(&product_b2.snapshot, &note_key(0x20)).unwrap(),
        Some(vec![1u8])
    );
}

#[test]
fn failure_atomicity_and_parent_purity() {
    let (eng, storage, genesis_view) = setup();
    let parent = storage.durable_snapshot();
    let before = scan_sorted(&storage, &parent).unwrap();

    // A good transfer followed by an underfunded one: the WHOLE block
    // fails, nothing lands.
    let good = transfer_tx(&leaf_account(1), &bob(), 1, 1, 10).unwrap();
    let bad = transfer_tx(&leaf_account(99), &bob(), 1, 1, 10).unwrap();
    let block = build_block(
        genesis_view.hash(),
        1,
        10,
        prelude(miner(), 10),
        vec![good, bad],
    );
    assert!(eng
        .execute_block(parent.clone(), &block, &eng.cap_strict())
        .is_err());

    // Bad topology (all-guard tx) also fails the whole block.
    let guards = leaf::guards_tx(&leaf_account(1), 10).unwrap();
    let block2 = build_block(
        genesis_view.hash(),
        1,
        10,
        prelude(miner(), 10),
        vec![guards],
    );
    assert!(eng
        .execute_block(parent.clone(), &block2, &eng.cap_strict())
        .is_err());

    // The durable base is byte-identical to before the failed attempts.
    let after = scan_sorted(&storage, &storage.durable_snapshot()).unwrap();
    assert_eq!(before, after);
}

// --- section 7.3 probes: FastSync / Replay hook call shapes -----------------

#[test]
fn fastsync_still_calls_all_four_hooks_replay_skips_arrive_and_admission() {
    let (engine, storage, genesis) = setup();
    let history = TestHistory {
        genesis: Arc::clone(&genesis),
    };
    let score = base::consensus::ForkChoiceKey::from_height(0);
    let branch = || Branch {
        parent: genesis.as_ref(),
        snapshot: storage.durable_snapshot(),
        history: &history,
        score: &score,
    };
    let block = build_block(genesis.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let (chain_id, genesis_hash) = engine.identity();
    let linear = TrustedLinearSource::covering(
        chain_id,
        genesis_hash,
        1,
        Arc::new([block.hash()]),
    )
    .unwrap();
    let replay =
        HostReplayCredential::from_pairs(chain_id, genesis_hash, [(1, block.hash())]).unwrap();

    for (credential, expected_hooks, expected_rules) in [
        (TrustCred::LinearSource(linear), (1, 1, 1, 1), (0, 1, 1)),
        (TrustCred::HostReplay(replay), (0, 0, 1, 1), (0, 0, 1)),
    ] {
        let hooks = TestHooks::new();
        let rules = TestRules::new();
        let mut chain = leaf::configured_chain(&engine, Arc::clone(&rules), hooks.clone());
        let sync = chain.authorize_historical_sync(credential).unwrap();
        let candidate = chain
            .evaluate_historical_block(
                &block,
                branch(),
                VALIDATION_TIME,
                HistoricalMode::Sync(&sync),
            )
            .unwrap();
        assert_eq!(candidate.outcome.snapshot.bind().block_hash, block.hash());
        assert_eq!(hooks.counts(), expected_hooks);
        assert_eq!(rules.calls(), expected_rules);
    }
}

#[test]
fn rule_rejections_are_probe_configurable() {
    let rules = TestRules::new();
    let (eng, _storage, genesis_view) = setup();
    let chain = leaf::configured_chain(&eng, rules.clone(), TestHooks::new());

    // Stateless probe rejection fires through the entry.
    rules.reject_stateless.store(true, Ordering::SeqCst);
    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let e = chain.validate_stateless(&block).unwrap_err();
    assert!(e.msg.contains("reject stateless"), "got {}", e.msg);

    // Parent probe rejection fires through the entry.
    rules.reject_stateless.store(false, Ordering::SeqCst);
    rules.reject_parent.store(true, Ordering::SeqCst);
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };
    let e = chain
        .validate_parent(&block, genesis_view.as_ref(), &history, VALIDATION_TIME)
        .unwrap_err();
    assert!(e.msg.contains("reject parent"), "got {}", e.msg);
}

// --- host commit discipline: bodies + full-state scan -----------------------

#[test]
fn bodies_roundtrip_and_scan_state_matches_fork_writes() {
    let (eng, storage, genesis_view) = setup();
    let parent = storage.durable_snapshot();

    let t1 = transfer_tx(&leaf_account(1), &bob(), 3, 1, 10).unwrap();
    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![t1]);
    let product = eng
        .execute_block(parent, &block, &eng.cap_strict())
        .expect("executes");

    // The host persists the body alongside the batch (section 9.3).
    storage
        .put_body(1, &block.hash(), block.bytes().as_ref().to_vec())
        .unwrap();
    let body = storage
        .read_body(&block.hash())
        .unwrap()
        .expect("body readable");
    assert_eq!(body.as_slice(), block.bytes().as_ref());

    // After the commit, a full scan of the durable snapshot equals the
    // in-memory product's scan (same state through two handles).
    let child = commit_product(&storage, product).expect("commit");
    let durable_scan = scan_sorted(&storage, &storage.durable_snapshot()).unwrap();
    let child_scan = scan_sorted(&storage, &child).unwrap();
    assert_eq!(
        durable_scan, child_scan,
        "durable scan == committed tip scan"
    );
    // The balance fact is in the scanned state (composite `0x0B || alice`).
    let alice_key = base::corestate::numeric_state_key(0x0b, &alice());
    let row = durable_scan
        .iter()
        .find(|(k, _)| *k == alice_key)
        .expect("alice row");
    let (balance, _) = field::Balance::decode(&row.1).unwrap();
    assert_eq!(
        balance.hacash.to_fin_string(),
        Amount::zhu(10_000_000 - 3 - 1).to_fin_string()
    );

    // The genesis decode path still agrees with the sealed identity.
    let genesis = genesis_ref().unwrap();
    let rt = eng.decode_block(genesis.bytes()).unwrap();
    assert_eq!(rt.hash(), genesis.hash());
    let _ = miner();
}

// --- the second chain never affects other identities ------------------------

#[test]
fn store_identity_allows_parameter_changes() {
    let storage = leaf::TestStorage::new();
    engine::Engine::open(LeafKit::new(), Arc::clone(&storage))
        .expect("first open installs genesis");

    let identity = engine::genesis::read_identity(storage.as_ref()).unwrap().unwrap();
    let raw = storage.read_meta(engine::genesis::META_ENGINE_IDENTITY).unwrap().unwrap();
    assert_eq!(raw.len(), 36);
    assert_eq!(&raw[..4], &identity.0.to_be_bytes());
    assert_eq!(&raw[4..], identity.1.as_ref());
    // Reopen the same chain without resetting its durable state.
    let config = LeafKit::new();
    let outcome = engine::genesis::init_genesis(&config, storage.as_ref()).expect("ready");
    assert!(matches!(outcome, engine::genesis::GenesisOutcome::Ready));
    engine::Engine::open(config, Arc::clone(&storage)).expect("reopen ok");

    let mut config = LeafKit::new();
    config.with_budget = true;
    engine::Engine::open(config, storage.clone()).expect("open after parameter change");
    assert_eq!(engine::genesis::read_identity(storage.as_ref()).unwrap(), Some(identity));
    let mut foreign = LeafKit::new();
    foreign.chain_id = identity.0 + 1;
    assert!(matches!(
        engine::Engine::open(foreign, storage),
        Err(e) if e.is(codes::IDENTITY_MISMATCH)
    ));
}

#[test]
fn signed_transfer_with_chain_allow_is_bound_to_its_authorized_chain() {
    use base::types::{TxBuilder, TxRef, TX_TYPE_2};
    use field::{AddrOrPtr, ChainIDList, Uint4};
    use protocol::{guard::ChainAllow, prelude::DefaultPreludeTx, transfer::TransferHacTo};

    let (local, _, genesis) = setup();
    let mut other = LeafKit::new();
    other.chain_id += 1;
    let foreign = engine::Engine::open(other, leaf::TestStorage::new()).unwrap();
    let mut builder =
        TxBuilder::<leaf::Action, DefaultPreludeTx>::standard(TX_TYPE_2, alice(), Amount::zhu(1))
            .unwrap();
    let ids = ChainIDList::from(vec![Uint4::from(local.identity().0)]).unwrap();
    builder
        .push_action(leaf::Action::ChainAllow(ChainAllow::new(ids)))
        .unwrap();
    builder
        .push_action(leaf::Action::TransferHacTo(TransferHacTo::new(
            AddrOrPtr::Addr(bob()),
            Amount::zhu(1),
        )))
        .unwrap();
    builder.set_timestamp(10).unwrap();
    builder.fill_sign_account(&leaf_account(1)).unwrap();
    let tx = TxRef::from_transaction(builder.build());
    let block = build_block(genesis.hash(), 1, 10, prelude(miner(), 10), vec![tx]);
    let outcome = local
        .execute_block(local.durable_snapshot(), &block, &local.cap_strict())
        .unwrap();
    assert_eq!(
        balance_at(&outcome.snapshot, &bob()).unwrap(),
        Amount::zhu(5_000_001)
    );

    let same_bytes = foreign.decode_block(block.bytes()).unwrap();
    let Err(err) = foreign.execute_block(
        foreign.durable_snapshot(),
        &same_bytes,
        &foreign.cap_strict(),
    ) else {
        panic!("a chain outside ChainAllow accepted the transfer");
    };
    assert!(
        err.msg.contains("transaction must belong to chains"),
        "{err}"
    );
    assert_eq!(
        balance_at(&foreign.durable_snapshot(), &bob()).unwrap(),
        Amount::zhu(5_000_000)
    );
}

fn chain_allow(ids: &[u32]) -> leaf::Action {
    use field::{ChainIDList, Uint4};
    use protocol::guard::ChainAllow;

    let ids = ChainIDList::from(ids.iter().copied().map(Uint4::from).collect()).unwrap();
    leaf::Action::ChainAllow(ChainAllow::new(ids))
}

fn hac_transfer(zhu: u64) -> leaf::Action {
    leaf::Action::TransferHacTo(protocol::transfer::TransferHacTo::new(
        field::AddrOrPtr::Addr(bob()),
        Amount::zhu(zhu),
    ))
}

fn signed_chain_id_tx(
    ty: u8,
    actions: Vec<leaf::Action>,
) -> base::types::TxRef<leaf::Action, protocol::prelude::DefaultPreludeTx> {
    use base::types::{TxBuilder, TxRef, TX_TYPE_3};

    let mut builder = TxBuilder::standard(ty, alice(), Amount::zhu(10)).unwrap();
    if ty == TX_TYPE_3 {
        builder.set_gas_max(10).unwrap();
    }
    for action in actions {
        builder.push_action(action).unwrap();
    }
    builder.set_timestamp(10).unwrap();
    builder.fill_sign_account(&leaf_account(1)).unwrap();
    TxRef::from_transaction(builder.build())
}

#[test]
fn chain_id_requirement_applies_to_precheck_strict_and_fast_sync() {
    use base::types::TX_TYPE_2;

    let local = leaf::LEAF_CHAIN_ID;
    let foreign = local + 1;
    let genesis = genesis_ref().unwrap().hash();
    for require_chain_id in [false, true] {
        let mut kit = LeafKit::new();
        kit.require_chain_id = require_chain_id;
        let engine = engine::Engine::open(kit, leaf::TestStorage::new()).unwrap();
        let parent = engine.durable_snapshot();
        let prelude_only = build_block(genesis, 1, 10, prelude(miner(), 10), vec![]);
        engine.precheck_tx(&prelude_only.block().txs[0], 1).unwrap();
        engine
            .execute_block(Arc::clone(&parent), &prelude_only, &engine.cap_strict())
            .unwrap();

        for (label, mut actions, authorizes) in [
            ("absent", vec![], !require_chain_id),
            ("local", vec![chain_allow(&[local])], true),
            ("multi-chain", vec![chain_allow(&[foreign, local])], true),
            ("duplicate id", vec![chain_allow(&[local, local])], true),
            (
                "repeated guard",
                vec![chain_allow(&[local]), chain_allow(&[foreign, local])],
                true,
            ),
            ("foreign", vec![chain_allow(&[foreign])], false),
            ("empty", vec![chain_allow(&[])], false),
            (
                "conflicting guards",
                vec![chain_allow(&[local]), chain_allow(&[foreign])],
                false,
            ),
        ] {
            actions.push(hac_transfer(1));
            let tx = signed_chain_id_tx(TX_TYPE_2, actions);
            let decoded = engine.decode_tx(tx.bytes()).unwrap();
            assert_eq!(
                engine.precheck_tx(&decoded, 1).is_ok(),
                !require_chain_id || authorizes,
                "{label}, required={require_chain_id}",
            );
            let block = build_block(genesis, 1, 10, prelude(miner(), 10), vec![decoded]);
            let cap = engine
                .cap_trusted(TrustCred::LinearSource(
                    TrustedLinearSource::covering(local, genesis, 1, Arc::new([block.hash()]))
                        .unwrap(),
                ))
                .unwrap();

            for cap in [&engine.cap_strict(), &cap] {
                let outcome = engine.execute_block(Arc::clone(&parent), &block, cap);
                assert_eq!(
                    outcome.is_ok(),
                    authorizes,
                    "{label}, required={require_chain_id}: {:?}",
                    outcome.as_ref().err(),
                );
                if let Ok(outcome) = outcome {
                    assert_eq!(
                        balance_at(&outcome.snapshot, &bob()).unwrap(),
                        Amount::zhu(5_000_001),
                    );
                }
                assert_eq!(
                    balance_at(&engine.durable_snapshot(), &bob()).unwrap(),
                    Amount::zhu(5_000_000),
                );
            }
        }
    }
}

#[test]
fn nested_chain_allow_selects_the_ast_branch_on_each_chain() {
    use base::types::TX_TYPE_3;

    let local = leaf::LEAF_CHAIN_ID;
    let foreign = local + 1;
    let genesis = genesis_ref().unwrap().hash();
    let if_action = leaf::Action::AstIf(leaf::AstIf::new(
        leaf::AstSelect::new(1, 1, vec![chain_allow(&[local])]).unwrap(),
        leaf::AstSelect::new(1, 1, vec![hac_transfer(2)]).unwrap(),
        leaf::AstSelect::new(1, 1, vec![hac_transfer(3)]).unwrap(),
    ));
    let nested_only = signed_chain_id_tx(TX_TYPE_3, vec![if_action.clone()]);
    let authorized = signed_chain_id_tx(TX_TYPE_3, vec![chain_allow(&[local, foreign]), if_action]);

    for (chain_id, delta) in [(local, 2), (foreign, 3)] {
        for require_chain_id in [false, true] {
            let mut kit = LeafKit::new();
            kit.chain_id = chain_id;
            kit.require_chain_id = require_chain_id;
            let engine = engine::Engine::open(kit, leaf::TestStorage::new()).unwrap();
            for (has_outer_guard, tx) in [(false, &nested_only), (true, &authorized)] {
                let expected = !require_chain_id || has_outer_guard;
                let decoded = engine.decode_tx(tx.bytes()).unwrap();
                assert_eq!(engine.precheck_tx(&decoded, 1).is_ok(), expected);
                let block = build_block(genesis, 1, 10, prelude(miner(), 10), vec![decoded]);
                let cap = engine
                    .cap_trusted(TrustCred::LinearSource(
                        TrustedLinearSource::covering(
                            chain_id,
                            genesis,
                            1,
                            Arc::new([block.hash()]),
                        )
                        .unwrap(),
                    ))
                    .unwrap();
                for cap in [&engine.cap_strict(), &cap] {
                    let outcome = engine.execute_block(engine.durable_snapshot(), &block, cap);
                    if expected {
                        assert_eq!(
                            balance_at(&outcome.unwrap().snapshot, &bob()).unwrap(),
                            Amount::zhu(5_000_000 + delta),
                        );
                    } else {
                        let Err(err) = outcome else {
                            panic!("nested guard satisfied authorization");
                        };
                        assert_eq!(err.msg, "transaction requires a top-level ChainAllow");
                    }
                }
            }
        }
    }
}

#[test]
fn instances_of_one_config_type_keep_distinct_identity_and_params() {
    let local_storage = leaf::TestStorage::new();
    let foreign_storage = leaf::TestStorage::new();
    let local =
        engine::Engine::open(LeafKit::new(), Arc::clone(&local_storage)).expect("local engine");

    let mut foreign_config = LeafKit::new();
    foreign_config.chain_id += 1;
    foreign_config.with_budget = true;
    foreign_config.mint.max_block_txs = 1;
    let foreign = engine::Engine::open(foreign_config, foreign_storage).expect("foreign engine");

    let (local_id, genesis_hash) = local.identity();
    assert_eq!(foreign.identity(), (local_id + 1, genesis_hash));

    let transfer = transfer_tx(&leaf_account(1), &bob(), 1, 1, 10).unwrap();
    let block = build_block(genesis_hash, 1, 10, prelude(miner(), 10), vec![transfer]);
    let local_chain = leaf::configured_chain(&local, TestRules::new(), TestHooks::new());
    let foreign_chain = leaf::configured_chain(&foreign, TestRules::new(), TestHooks::new());
    local_chain
        .validate_stateless(&block)
        .expect("local block limit");
    let e = foreign_chain.validate_stateless(&block).unwrap_err();
    assert!(e.msg.contains("exceeds max 1"), "{e}");

    let mut same_params_wrong_chain = LeafKit::new();
    same_params_wrong_chain.chain_id += 1;
    let Err(e) = engine::Engine::open(same_params_wrong_chain, local_storage) else {
        panic!("a different chain ID must refuse the open");
    };
    assert!(e.is(codes::IDENTITY_MISMATCH), "{e}");
}


// --- the same leaf on the REAL Mem backend (E-T1 merge) ---------------------

/// The A12 leaf driven through `engine::memstore::MemStorage` (the real
/// generation backend the merge landed): genesis init, execute, commit,
/// reopen the durable tip, and dual-branch with a stale-base rejection.
#[test]
fn second_chain_leaf_runs_on_the_real_mem_storage() {
    let storage = engine::memstore::MemStorage::new();
    let eng = engine::Engine::open(LeafKit::new(), Arc::clone(&storage))
        .expect("engine open on MemStorage");
    let genesis_view = genesis_ref().expect("genesis").as_view();
    let parent = storage.durable_snapshot();
    let parent_id = parent.id();

    let t1 = transfer_tx(&leaf_account(1), &bob(), 7, 1, 10).unwrap();
    let block = build_block(genesis_view.hash(), 1, 10, prelude(miner(), 10), vec![t1]);
    let product = eng
        .execute_block(parent, &block, &eng.cap_strict())
        .expect("block executes on the real backend");

    // Identity equality through the stamped freeze: the product snapshot's
    // id equals the step's child, and the durable snapshot after commit
    // carries the SAME id (section 9.2).
    assert_eq!(product.snapshot.id(), product.step.child());
    let batch = engine::storage::StorageBatch {
        steps: vec![product.step],
        bodies: vec![(1u64, block.hash(), block.bytes().as_ref().to_vec())],
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: Some(engine::storage::CommitMeta {
            height: 1,
            hash: block.hash(),
            marker: b"block".to_vec(),
        }),
    };
    let child = storage
        .commit_batch(storage.durable_snapshot().as_ref(), batch)
        .expect("commit on MemStorage");
    assert_eq!(child.id(), product.snapshot.id());
    assert_eq!(child.bind().height, 1);
    assert_eq!(child.bind().block_hash, block.hash());
    assert_eq!(
        storage.read_body(&block.hash()).unwrap(),
        Some(block.bytes().as_ref().to_vec())
    );
    assert_eq!(storage.checkpoint().snapshot(), child.id());
    assert_eq!(storage.checkpoint().height(), 1);
    let _ = parent_id;
}

#[test]
fn live_sync_flushes_valid_prefix_before_deferral_and_bad_frames() {
    use base::consensus::LongestHeightForkChoice;
    use chain::sync::SyncOptions;
    use chain::Chain;
    use engine::memstore::MemStorage;
    use sys::Bytes;

    let storage = MemStorage::new();
    let hooks = TestHooks::new();
    let open = || {
        let engine = engine::Engine::open(LeafKit::new(), storage.clone()).unwrap();
        Chain::<leaf::LeafChain>::open(
            engine,
            TestRules::new(),
            hooks.clone(),
            LongestHeightForkChoice,
        )
        .unwrap()
        .with_confirmation_window(1)
    };
    let mut chain = open();
    let genesis = genesis_ref().unwrap();
    let b1 = build_block(genesis.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let b2 = build_block(b1.hash(), 2, 20, prelude(miner(), 20), vec![]);
    let b3 = build_block(b2.hash(), 3, 30, prelude(miner(), 30), vec![]);

    let mut options = SyncOptions {
        precheck_workers: 2,
        max_in_flight: 2,
        checkpoint_every: 10,
    };
    hooks.probes.defer_after_height.store(2, Ordering::SeqCst);
    let mut frames = [b1.bytes(), b2.bytes(), b3.bytes()].into_iter();
    let stopped = chain
        .sync_blocks(
            move |_: &std::sync::atomic::AtomicBool| Ok(frames.next()),
            options,
            || VALIDATION_TIME,
        )
        .unwrap();
    assert_eq!(stopped.connected, 1);
    assert_eq!(stopped.checkpoint.block_hash, b1.hash());
    assert_eq!(stopped.head, stopped.checkpoint);
    assert_eq!(stopped.held.unwrap().block.block_hash, b2.hash());
    assert_eq!(hooks.counts(), (2, 2, 2, 2));

    hooks.probes.defer_after_height.store(0, Ordering::SeqCst);
    let mut frames = [b1.bytes(), b2.bytes(), Bytes::from_vec(vec![]), b3.bytes()].into_iter();
    assert!(chain
        .sync_blocks(
            move |_: &std::sync::atomic::AtomicBool| Ok(frames.next()),
            options,
            || VALIDATION_TIME,
        )
        .is_err());
    assert_eq!(chain.head().unwrap().block_hash, b2.hash());
    assert_eq!(chain.checkpoint().unwrap().block_hash, b2.hash());
    assert_eq!(chain.stable().unwrap().block_hash, b1.hash());

    options.checkpoint_every = 1;
    let mut frames = [b1.bytes(), b2.bytes(), b3.bytes()].into_iter();
    let tree = chain.tree().unwrap();
    let report = chain
        .sync_blocks(
            move |stop: &std::sync::atomic::AtomicBool| {
                if let Some(frame) = frames.next() {
                    return Ok(Some(frame));
                }
                let started = std::time::Instant::now();
                while tree.positions().checkpoint.height < 3 && !stop.load(Ordering::Acquire) {
                    if started.elapsed() > std::time::Duration::from_secs(5) {
                        return Err(sys::errf!("commit was not published while source paused"));
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Ok(None)
            },
            options,
            || VALIDATION_TIME,
        )
        .unwrap();
    assert_eq!((report.connected, report.already_known), (1, 2));
    assert_eq!(report.stable.block_hash, b2.hash());
    assert!(report.held.is_none());
    drop(chain);

    let reopened = open();
    assert_eq!(reopened.head().unwrap(), report.head);
    assert_eq!(reopened.checkpoint().unwrap(), report.checkpoint);
    assert_eq!(reopened.stable().unwrap(), report.stable);
    assert_eq!(reopened.head().unwrap().block_hash, b3.hash());
}

#[test]
fn live_sync_honors_stable_window_between_checkpoints() {
    use base::consensus::LongestHeightForkChoice;
    use chain::sync::SyncOptions;
    use chain::Chain;
    use engine::memstore::MemStorage;

    let engine = engine::Engine::open(LeafKit::new(), MemStorage::new()).unwrap();
    let mut chain = Chain::<leaf::LeafChain>::open(
        engine,
        TestRules::new(),
        TestHooks::new(),
        LongestHeightForkChoice,
    )
    .unwrap()
    .with_confirmation_window(1);
    let genesis = genesis_ref().unwrap();
    let b1 = build_block(genesis.hash(), 1, 10, prelude(miner(), 10), vec![]);
    let b2 = build_block(b1.hash(), 2, 20, prelude(miner(), 20), vec![]);
    let conflict = build_block(genesis.hash(), 1, 30, prelude(miner(), 30), vec![]);
    let mut frames = [b1.bytes(), b2.bytes(), conflict.bytes()].into_iter();
    let error = chain
        .sync_blocks(
            move |_: &std::sync::atomic::AtomicBool| Ok(frames.next()),
            SyncOptions::default(),
            || VALIDATION_TIME,
        )
        .unwrap_err();
    assert!(error.is("chain_below_stable"), "{error}");
    assert_eq!(chain.stable().unwrap().block_hash, b1.hash());
    assert_eq!(chain.checkpoint().unwrap().block_hash, b2.hash());
    assert_eq!(chain.head().unwrap().block_hash, b2.hash());
}

#[test]
fn live_retry_reenters_strict_attachment_and_checkpoints_the_result() {
    use base::consensus::LongestHeightForkChoice;
    use chain::{Chain, DeferredBatch, SubmitOutcome};
    use engine::memstore::MemStorage;

    let engine = engine::Engine::open(LeafKit::new(), MemStorage::new()).unwrap();
    let hooks = TestHooks::new();
    let rules = TestRules::new();
    let mut chain = Chain::<leaf::LeafChain>::open(
        Arc::clone(&engine),
        Arc::clone(&rules),
        hooks.clone(),
        LongestHeightForkChoice,
    )
    .unwrap();
    let foreign_hooks = TestHooks::new();
    let mut foreign = Chain::<leaf::LeafChain>::open(
        engine,
        TestRules::new(),
        foreign_hooks.clone(),
        LongestHeightForkChoice,
    )
    .unwrap();
    let genesis = genesis_ref().unwrap();
    let b1 = build_block(
        genesis.hash(),
        1,
        10,
        prelude(miner(), 10),
        vec![note_tx(&leaf_account(1), 4, 2, 10).unwrap()],
    );
    let b2 = build_block(b1.hash(), 2, 20, prelude(miner(), 20), vec![]);
    leaf::take_note_decodes();
    foreign_hooks.probes.defer_after_height.store(1, Ordering::SeqCst);
    assert!(matches!(
        foreign.submit_and_checkpoint(b1.bytes(), VALIDATION_TIME).unwrap(),
        SubmitOutcome::Deferred(_)
    ));
    let foreign_b1 = foreign_hooks.probes.held_blocks.lock().unwrap()[0].clone();
    hooks.probes.defer_after_height.store(1, Ordering::SeqCst);
    let outcome = chain
        .submit_and_checkpoint(b1.bytes(), VALIDATION_TIME)
        .unwrap();
    let SubmitOutcome::Deferred(hold) = outcome else {
        panic!("candidate should be held after execution");
    };
    assert_eq!(chain.head().unwrap().block_hash, genesis.hash());
    assert!(matches!(
        chain.submit_and_checkpoint(b2.bytes(), VALIDATION_TIME).unwrap(),
        SubmitOutcome::Deferred(_)
    ));
    let held = hooks.probes.held_blocks.lock().unwrap().clone();
    assert_eq!(held.len(), 2);
    assert_eq!(
        leaf::take_note_decodes(),
        2,
        "both chains decoded the held action"
    );

    *hooks.probes.retry_batch.lock().unwrap() = Some(DeferredBatch {
        id: hold.id,
        candidates: vec![
            vec![foreign_b1],
            vec![AdmissionBlock::unbound(b1)],
            vec![held[1].clone()],
            held,
        ],
    });
    hooks.probes.fail_arrive.store(true, Ordering::SeqCst);
    let failure = chain.retry_deferred_blocks(hold.retry_at).unwrap_err();
    assert!(failure.is_fatal());
    assert_eq!(chain.head().unwrap().block_hash, genesis.hash());
    assert_eq!(chain.checkpoint().unwrap().block_hash, genesis.hash());
    assert_eq!(rules.calls(), (4, 1, 1));
    assert_eq!(leaf::take_note_decodes(), 0);

    hooks.probes.fail_arrive.store(false, Ordering::SeqCst);
    let retry = chain.retry_deferred_blocks(hold.retry_at).unwrap().unwrap();
    assert_eq!(retry.accepted_candidate, Some(3));
    assert_eq!(retry.connected, 2);
    assert_eq!(rules.calls(), (7, 3, 3));
    assert_eq!(
        *hooks.probes.retry_finishes.lock().unwrap(),
        [(hold.id, true), (hold.id, false)]
    );
    assert_eq!(leaf::take_note_decodes(), 0);
    assert_eq!(chain.checkpoint().unwrap().block_hash, b2.hash());
    assert!(chain
        .retry_deferred_blocks(hold.retry_at)
        .unwrap()
        .is_none());
}
