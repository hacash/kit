#![cfg(feature = "execute")]
//! Redb host driver (ENGINE-ARCH section 12.4): the A12 leaf runs
//! the section-8 strict sequence, commits, and survives a store reopen.

mod leaf;

use std::sync::Arc;

use leaf::{
    build_block, commit_product, genesis_ref, host_strict_sequence, leaf_account,
    leaf_funded_accounts, leaf_miner_address, note_key, note_tx, prelude, read_at, transfer_tx,
    LeafKit, TestHistory, TestHooks, TestRules,
};

#[test]
fn host_linear_redb_commit_and_reopen() {
    let dir = std::env::temp_dir().join(format!("engine-host-linear-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temp dir");

    let storage = db::open(&dir, "test", db::Backend::Redb, false, true).expect("redb open");
    let rules = TestRules::new();
    let eng = engine::Engine::open(LeafKit::new(), Arc::clone(&storage)).expect("open leaf");
    let genesis_view = genesis_ref().expect("genesis").as_view();
    let history = TestHistory {
        genesis: Arc::clone(&genesis_view),
    };
    let hooks = TestHooks::new();

    let bob = leaf_funded_accounts()[1].0;
    let t1 = transfer_tx(&leaf_account(1), &bob, 4, 1, 10).unwrap();
    let t2 = note_tx(&leaf_account(1), 3, 2, 10).unwrap();
    let block = build_block(
        genesis_view.hash(),
        1,
        10,
        prelude(leaf_miner_address(), 10),
        vec![t1, t2],
    );
    let product = host_strict_sequence(
        &eng,
        &block,
        &genesis_view,
        storage.durable_snapshot(),
        &history,
        &rules,
        &hooks,
    )
    .expect("strict host sequence");
    storage
        .put_body(1, &block.hash(), block.bytes().as_ref().to_vec())
        .expect("put body");
    commit_product(&storage, product).expect("commit");
    assert_eq!(storage.checkpoint().height(), 1);
    drop(eng);
    drop(storage);

    let reopened = db::open(&dir, "test", db::Backend::Redb, false, true).expect("reopen");
    let eng = engine::Engine::open(LeafKit::new(), Arc::clone(&reopened)).expect("reopen engine");
    assert_eq!(eng.durable_snapshot().bind().height, 1);
    assert_eq!(
        read_at(&eng.durable_snapshot(), &note_key(3)).unwrap(),
        Some(vec![1u8])
    );
    assert_eq!(
        reopened.read_body(&block.hash()).unwrap().as_deref(),
        Some(block.bytes().as_ref())
    );
    let _ = std::fs::remove_dir_all(&dir);
}
