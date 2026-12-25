#![cfg(feature = "execute")]

#[allow(dead_code)]
mod store_util;

use std::sync::Arc;

use base::consensus::MintParams;
use base::params::ParamTable;
use base::registry::sys_block_hasher;
use base::types::{BlockBuilder, BlockHeader, BlockRef, Transaction, TxRef};
use base::upgrade::UpgradeFlags;
use engine::bridge::HostRowSet;
use engine::codes;
use engine::memstore::MemStorage;
use engine::receipts::ExecuteProduct;
use engine::state::StateSnapshot;
use engine::{Engine, EngineConfig, ExecutionConfig, RecoveryState, SharedStableBlock, StableBlock};
use field::{Address, Amount, Hash};
use protocol::params::ProtocolParams;
use protocol::prelude::DefaultPreludeTx;
use protocol::transfer::TransferHacTo;
use store_util::{cleanup, temp_root, RetExt};
use sys::{Bytes, Ret};
use vmwire::HostCatalog;

struct TestKit;
struct TestHasher;
struct NoRows;

type TestBlock = BlockRef<TransferHacTo, DefaultPreludeTx>;
const RECEIVER: Address = Address::from([
    0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
]);

impl engine::BlockHasher for TestHasher {
    const HASH: base::BlockHashFn = sys_block_hasher;
}

impl base::ProtocolTypes for TestKit {
    type Action = TransferHacTo;
    type Prelude = DefaultPreludeTx;
}

impl EngineConfig for TestKit {
    type Hasher = TestHasher;

    fn host_catalog(&self) -> HostCatalog {
        HostCatalog::default()
    }

    fn params(&self) -> ParamTable {
        let mut params = ParamTable::new();
        params.put(ProtocolParams {
            max_tx_size: 0,
            ..ProtocolParams::default()
        }).unwrap();
        params
    }

    fn chain_id(&self) -> u32 {
        2026
    }

    fn mint_params(&self) -> MintParams {
        MintParams::default()
    }

    fn flags_at(&self, _: u64) -> UpgradeFlags {
        UpgradeFlags(0)
    }

    fn genesis(&self) -> Ret<TestBlock> {
        Ok(block(0, Hash::DEFAULT, 0))
    }

    fn genesis_state_rows(&self) -> Ret<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(Vec::new())
    }
}

impl ExecutionConfig for TestKit {
    type HostRows = NoRows;
    type Vm = engine::NoContractVm;

    fn host_rows(&self) -> Arc<Self::HostRows> {
        Arc::new(NoRows)
    }
}

impl HostRowSet for NoRows {}

fn block(height: u64, prev_hash: Hash, nonce: u32) -> TestBlock {
    let mut builder = BlockBuilder::new(BlockHeader {
        height,
        prev_hash,
        nonce,
        ..BlockHeader::default()
    });
    builder
        .push_transaction(TxRef::from_transaction(Transaction::Prelude(
            DefaultPreludeTx {
                address: RECEIVER,
                reward: Amount::mei(1),
                ..DefaultPreludeTx::default()
            },
        )))
        .unwrap();
    builder.update_mrklroot();
    builder.finalize(sys_block_hasher)
}

fn execute(
    engine: &Engine<TestKit>,
    parent: &Arc<dyn StateSnapshot>,
    block: &TestBlock,
) -> ExecuteProduct {
    engine
        .execute_block(Arc::clone(parent), block, &engine.cap_strict())
        .unwrap()
}

#[test]
fn prewrite_and_batch_reuse_the_original_wire_buffers() {
    let engine = Engine::open(TestKit, MemStorage::new()).unwrap();
    let base = engine.durable_snapshot();
    let first = block(1, base.bind().block_hash, 1);
    let second = block(2, first.hash(), 2);
    let replay = block(3, second.hash(), 3);
    let first_result = execute(&engine, &base, &first);
    let second_result = execute(&engine, &first_result.snapshot, &second);
    engine.prewrite_block(&first).unwrap();

    let recovery = RecoveryState {
        blocks: vec![replay.hash()],
        marker: vec![],
    };
    engine
        .commit_with_recovery_shared_bodies(
            base.as_ref(),
            vec![
                SharedStableBlock {
                    step: first_result.step,
                    body: None,
                },
                SharedStableBlock {
                    step: second_result.step,
                    body: Some(second.bytes()),
                },
            ],
            &recovery,
            [&replay],
        )
        .unwrap();

    for block in [first, second, replay] {
        let original = block.bytes();
        let stored = engine
            .storage()
            .read_body_shared(&block.hash())
            .unwrap()
            .unwrap();
        let decoded = engine.read_block(&block.hash()).unwrap().unwrap();
        assert_eq!(stored.as_ptr(), original.as_ptr());
        assert_eq!(decoded.bytes().as_ptr(), original.as_ptr());
        let decoded_tx = decoded.block().txs[0].bytes();
        assert_eq!(
            decoded_tx.as_ptr(),
            original[base::types::BLOCK_INTRO_SIZE..].as_ptr()
        );
    }
}

#[test]
fn prewriting_a_block_slice_does_not_pin_the_input_batch() {
    let engine = Engine::open(TestKit, MemStorage::new()).unwrap();
    let first = block(1, engine.identity().1, 1);
    let second = block(2, first.hash(), 2);
    let mut raw = first.bytes().into_vec();
    raw.extend_from_slice(&second.bytes());
    let input = Bytes::from_vec(raw);
    let (first, used) = engine.decode_block_owned_prefix(input.clone()).unwrap();
    assert!(used < input.len());
    assert_eq!(first.bytes().as_ptr(), input.as_ptr());

    engine.prewrite_block(&first).unwrap();
    let stored = engine
        .storage()
        .read_body_shared(&first.hash())
        .unwrap()
        .unwrap();
    assert_eq!(stored, first.bytes());
    assert_ne!(stored.as_ptr(), input.as_ptr());
    let decoded = engine.read_block(&first.hash()).unwrap().unwrap();
    assert_eq!(decoded.bytes().as_ptr(), stored.as_ptr());
}

fn assert_balance(snapshot: &dyn StateSnapshot, amount: u64) {
    use field::Decode as _;
    let key = base::corestate::balance_key(&RECEIVER);
    let balance = snapshot.get(&key).unwrap().map(|data| {
        field::Balance::decode(&data)
            .unwrap()
            .0
            .hacash
            .to_mei_u64()
            .unwrap()
    });
    assert_eq!(balance.unwrap_or(0), amount);
}

#[test]
fn stable_range_shares_execution_deltas_and_reopens_with_replayable_suffix() {
    let dir = temp_root("stable-range");
    let engine = Engine::open(TestKit, db::open(&dir, "test", db::Backend::Redb, false, true).unwrap()).unwrap();
    let genesis = engine.durable_snapshot();
    let first = block(1, genesis.bind().block_hash, 1);
    let side = block(1, genesis.bind().block_hash, 2);
    let second = block(2, first.hash(), 1);
    let third = block(3, second.hash(), 1);
    let first_outcome = execute(&engine, &genesis, &first);
    drop(first_outcome.snapshot);
    let first_view = engine
        .snapshot_from_steps(genesis.clone(), std::slice::from_ref(&first_outcome.step))
        .unwrap();
    assert_eq!(first_view.id(), first_outcome.step.child());
    assert!(Arc::ptr_eq(
        first_view.delta().unwrap(),
        first_outcome.step.delta()
    ));
    assert!(Arc::ptr_eq(&first_view.parent().unwrap(), &genesis));
    let second_outcome = execute(&engine, &first_view, &second);
    assert_balance(genesis.as_ref(), 0);
    assert_balance(second_outcome.snapshot.as_ref(), 2);

    engine.prewrite_block(&first).unwrap();
    engine.prewrite_block(&side).unwrap();
    assert_eq!(engine.stable_hash(1).unwrap(), None);
    let initial_recovery = RecoveryState {
        blocks: vec![first.hash(), side.hash()],
        marker: b"fork".to_vec(),
    };
    let recorded = engine
        .record_recoverable(genesis.as_ref(), &initial_recovery)
        .unwrap();
    assert_eq!(recorded.id(), genesis.id());
    assert!(recorded.checkpoint_record().generation() > genesis.checkpoint_record().generation());
    drop((recorded,genesis,first_view,second_outcome.snapshot));
    drop(engine);
    let engine = Engine::open(TestKit, db::open(&dir, "test", db::Backend::Redb, false, true).unwrap()).unwrap();
    assert_eq!(engine.recovery().unwrap(), initial_recovery);
    assert_eq!(
        engine.read_block(&side.hash()).unwrap().unwrap().hash(),
        side.hash()
    );
    assert_eq!(engine.stable_hash(1).unwrap(), None);

    engine.prewrite_block(&third).unwrap();
    let recovery = RecoveryState {
        blocks: vec![third.hash()],
        marker: b"suffix".to_vec(),
    };
    let stable = engine
        .commit_stable(
            engine.durable_snapshot().as_ref(),
            vec![
                StableBlock {
                    step: first_outcome.step,
                    body: None,
                },
                StableBlock {
                    step: second_outcome.step,
                    body: Some(second.bytes().as_ref().to_vec()),
                },
            ],
            &recovery,
        )
        .unwrap();
    assert_eq!(stable.id(), second_outcome.child_id);
    assert_eq!(stable.depth(), 0);
    assert_balance(stable.as_ref(), 2);
    let stable_checkpoint=stable.checkpoint_record().clone();
    drop(stable);
    drop(engine);

    let reopened = Engine::open(TestKit, db::open(&dir, "test", db::Backend::Redb, false, true).unwrap()).unwrap();
    let root = reopened.durable_snapshot();
    assert_eq!(root.checkpoint_record(), stable_checkpoint);
    assert_eq!(reopened.stable_hash(1).unwrap(), Some(first.hash()));
    assert_eq!(reopened.stable_hash(2).unwrap(), Some(second.hash()));
    assert_eq!(reopened.stable_hash(3).unwrap(), None);
    assert_eq!(reopened.recovery().unwrap(), recovery);
    let third = reopened.read_block(&third.hash()).unwrap().unwrap();
    let replayed = execute(&reopened, &root, &third);
    assert_balance(replayed.snapshot.as_ref(), 3);
    cleanup(&dir);
}

#[test]
fn malformed_stable_and_recovery_references_do_not_publish() {
    let dir = temp_root("stable-rejection");
    let engine = Engine::open(TestKit, db::open(&dir, "test", db::Backend::Redb, false, true).unwrap()).unwrap();
    let base = engine.durable_snapshot();
    let first = block(1, base.bind().block_hash, 1);
    let other = block(1, base.bind().block_hash, 2);
    let executed = execute(&engine, &base, &first);
    let cap = engine.cap_strict();
    let side = engine.execute_block(base.clone(), &other, &cap).unwrap();
    let error = engine
        .snapshot_from_steps(base.clone(), &[executed.step.clone(), side.step])
        .fail_err();
    assert!(error.is(codes::COMMIT_STEP_MALFORMED), "{error}");
    let error = engine
        .commit_stable(
            base.as_ref(),
            vec![StableBlock {
                step: executed.step.clone(),
                body: Some(other.bytes().as_ref().to_vec()),
            }],
            &RecoveryState::default(),
        )
        .fail_err();
    assert!(error.is(codes::COMMIT_REJECTED), "{error}");
    let error = engine
        .record_recoverable(
            base.as_ref(),
            &RecoveryState {
                blocks: vec![first.hash()],
                marker: Vec::new(),
            },
        )
        .fail_err();
    assert!(error.is(codes::COMMIT_REJECTED), "{error}");
    assert_eq!(
        engine.durable_snapshot().checkpoint_record(),
        base.checkpoint_record()
    );
    assert_eq!(engine.stable_hash(1).unwrap(), None);
    assert_eq!(engine.recovery().unwrap(), RecoveryState::default());
    assert!(engine.read_block(&other.hash()).unwrap().is_none());
    cleanup(&dir);
}
