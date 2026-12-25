#![cfg(feature = "execute")]

#[allow(dead_code)]
mod leaf;

use std::sync::atomic::Ordering;
use std::sync::{mpsc, Arc};
use std::time::Duration;

use base::consensus::{BlockHistory, ForkChoice, ForkChoiceKey};
use base::state::StateRead;
use base::types::{BlockRef, BlockView, TxBuilder, TX_TYPE_3};
use chain::sync::SyncOptions;
use chain::{Chain, ChainConfig, SubmitOutcome, TrialOutcome};
use engine::memstore::MemStorage;
use engine::receipts::{ReceiptConfig, CONTRACT_LOG};
use engine::storage::{Storage, StorageBatch};
use engine::Engine;
use field::{Address, Amount, Hash, Uint1};
use protocol::prelude::DefaultPreludeTx;
use sys::Ret;

use leaf::{
    build_block, genesis_ref, leaf_account, leaf_miner_address, note_key, note_tx, prelude, Action,
    LeafKit, Note, SkipProbe, TestHooks, TestRules, VALIDATION_TIME,
};

type TestBlock = BlockRef<Action, DefaultPreludeTx>;

struct LiveChain;
impl ChainConfig for LiveChain {
    type Engine = LeafKit;
    type Validator = Arc<TestRules>;
    type Admission = TestHooks;
    type Choice = BranchScore;
}

struct BranchScore;
impl ForkChoice for BranchScore {
    fn fork_choice_key(
        &self,
        block: &dyn BlockView,
        parent_score: &ForkChoiceKey,
        history: &dyn BlockHistory,
    ) -> Ret<ForkChoiceKey> {
        let parent = history
            .block_at_height(block.header().height - 1)?
            .expect("parent in branch history");
        assert_eq!(parent.hash(), block.header().prev_hash);
        assert!(history.block_at_height(block.header().height)?.is_none());
        let parent_score = u64::from_be_bytes(parent_score.as_bytes().try_into().unwrap());
        let score =
            parent_score + block.header().timestamp.value() + history.stable_height()? * 100;
        Ok(ForkChoiceKey::from_height(score))
    }
}

fn block(parent: &TestBlock, time: u64, note: u8) -> TestBlock {
    build_block(
        parent.hash(),
        parent.header().height + 1,
        time,
        prelude(leaf_miner_address(), time),
        vec![note_tx(&leaf_account(1), note, 1, time).unwrap()],
    )
}

fn open(storage: Arc<dyn Storage>, hooks: TestHooks) -> Chain<LiveChain> {
    let engine = Engine::open(LeafKit::new(), storage).unwrap();
    Chain::open(engine, TestRules::new(), hooks, BranchScore).unwrap()
}

fn submit(chain: &mut Chain<LiveChain>, block: &TestBlock) {
    assert!(matches!(
        chain.submit_block(block.bytes(), VALIDATION_TIME).unwrap(),
        SubmitOutcome::Connected(bind) if bind.block_hash == block.hash()
    ));
}

fn score(chain: &mut Chain<LiveChain>, hash: Hash) -> ForkChoiceKey {
    let mut score = None;
    chain
        .reselect(|head, candidates| {
            score = candidates
                .iter()
                .find(|candidate| candidate.block.block_hash == hash)
                .map(|candidate| candidate.score.clone());
            Ok(head.block_hash)
        })
        .unwrap();
    score.unwrap()
}

#[test]
fn receipts_and_canonical_block_reads_follow_live_submission() {
    let enabled = ReceiptConfig {
        open_height: 1,
        keep_blocks: 0,
        features: CONTRACT_LOG,
    };
    for receipt_config in [None, Some(enabled)] {
        let storage = MemStorage::with_receipts(receipt_config);
        let mut chain = open(storage.clone(), TestHooks::new());
        let reader = chain.reader();
        let genesis = genesis_ref().unwrap();
        assert_eq!(reader.block(None).unwrap().unwrap().hash(), genesis.hash());
        assert!(reader.block(Some(1)).unwrap().is_none());

        let first = block(&genesis, 10, 1);
        let decoded = chain.codec().decode_block(first.bytes()).unwrap();
        let outcome = chain
            .submit_network_block(&decoded, VALIDATION_TIME)
            .unwrap();
        assert_eq!(outcome, SubmitOutcome::Connected(decoded.bind()));
        assert_eq!(chain.checkpoint().unwrap(), decoded.bind());
        let receipts = reader.receipts(1).unwrap();
        if receipt_config.is_some() {
            let record = receipts.as_ref().expect("block receipts enabled");
            assert_eq!(record.block_hash, first.hash());
            assert_eq!(record.transactions.len(), first.block().txs.len());
            assert_eq!(record.transactions[0].logs().count(), 0);
            let logs: Vec<_> = record.transactions[1].logs().collect();
            assert_eq!(logs.len(), 1);
            assert_eq!(logs[0].topic, "note");
            assert_eq!(logs[0].data, [1]);
        } else {
            assert!(receipts.is_none());
        }
        assert_eq!(reader.block(None).unwrap().unwrap().hash(), first.hash());
        assert_eq!(
            reader.block(Some(0)).unwrap().unwrap().hash(),
            genesis.hash()
        );
        assert!(reader.block(Some(2)).unwrap().is_none());

        let checkpoint = storage.checkpoint();
        let outcome = chain
            .submit_network_block(&decoded, VALIDATION_TIME)
            .unwrap();
        assert_eq!(outcome, SubmitOutcome::AlreadyKnown(decoded.bind()));
        assert_eq!(reader.receipts(1).unwrap(), receipts);
        assert_eq!(storage.checkpoint(), checkpoint);
    }
}

#[test]
fn fast_network_sync_uses_strict_execution_for_a_competing_branch() {
    let genesis = genesis_ref().unwrap();
    let candidate = block(&genesis, 20, 2);
    let options = SyncOptions {
        precheck_workers: 1,
        max_in_flight: 1,
        checkpoint_every: 1,
    };

    let mut linear = open(MemStorage::new(), TestHooks::new());
    let decoded = linear.codec().decode_block(candidate.bytes()).unwrap();
    let range = std::slice::from_ref(&decoded);
    let error = linear
        .sync_network_blocks_with_mode(range, options, || VALIDATION_TIME, true)
        .unwrap_err();
    assert!(error.to_string().contains("strict-only action"), "{error}");
    assert_eq!(linear.head().unwrap().block_hash, genesis.hash());

    let strict = linear
        .sync_network_blocks(range, options, || VALIDATION_TIME)
        .unwrap();
    assert_eq!(strict.connected, 1);
    assert_eq!(strict.head, decoded.bind());

    let mut forked = open(MemStorage::new(), TestHooks::new());
    let sibling = block(&genesis, 10, 1);
    submit(&mut forked, &sibling);
    forked.select_head(&sibling.hash()).unwrap();
    assert_eq!(forked.head().unwrap().block_hash, sibling.hash());

    let competing = forked.codec().decode_block(candidate.bytes()).unwrap();
    let fork_report = forked
        .sync_network_blocks_with_mode(
            std::slice::from_ref(&competing),
            options,
            || VALIDATION_TIME,
            true,
        )
        .unwrap();
    assert_eq!(fork_report.connected, 1);
    assert_eq!(fork_report.head, competing.bind());
    assert_eq!(
        forked.tree().unwrap().read_head(|head| head.get(&note_key(2))).unwrap(),
        Some(vec![1])
    );
}

#[test]
fn precheck_uses_selected_next_height_across_reselection() {
    let mut kit = LeafKit::new();
    kit.require_chain_id_from = Some(2);
    let engine = Engine::open(kit, MemStorage::new()).unwrap();
    let mut chain =
        Chain::<LiveChain>::open(engine, TestRules::new(), TestHooks::new(), BranchScore).unwrap();
    let genesis = genesis_ref().unwrap();
    let a1 = block(&genesis, 10, 1);
    let api = chain.api();
    let raw = note_tx(&leaf_account(1), 2, 1, 20).unwrap().bytes();
    assert!(api.precheck_transaction(raw.clone()).is_ok());
    submit(&mut chain, &a1);
    chain.select_head(&a1.hash()).unwrap();
    assert!(api.precheck_transaction(raw.clone()).is_err());
    chain.select_head(&genesis.hash()).unwrap();
    assert!(api.precheck_transaction(raw).is_ok());
}

#[test]
fn scoped_trial_preserves_successes_and_discards_rejections_and_the_draft() {
    let storage = MemStorage::new();
    let chain = open(storage.clone(), TestHooks::new());
    let reader = chain.reader();
    let position = reader.head_position().unwrap();
    let codec = reader.codec();
    let author = Some(leaf_miner_address());
    let account = leaf_account(1);
    let tx = codec.bind_tx(note_tx(&account, 70, 1, 20).unwrap());
    let mut broken = TxBuilder::<Action, DefaultPreludeTx>::standard_by(
        TX_TYPE_3,
        Address::from(*account.address()),
        Amount::zhu(1),
        20,
    )
    .unwrap();
    broken
        .push_action(Action::Note(Note {
            marker: Uint1::from(71),
        }))
        .unwrap();
    broken
        .push_action(Action::SkipProbe(SkipProbe {
            reserved: Uint1::from(0),
        }))
        .unwrap();
    broken.set_gas_max(1).unwrap();
    broken.fill_sign_account(&account).unwrap();
    let broken = codec.bind_tx(broken.finalize());
    let before = storage.checkpoint();

    let result = reader
        .with_head_trial(author, VALIDATION_TIME, |trial| {
            assert_eq!(trial.parent(), position.parent);
            assert_eq!(trial.height(), 1);
            for _ in 0..2 {
                let TrialOutcome::Rejected(reason) = trial.try_tx(&broken)? else {
                    panic!("strict-only failure must reject the whole transaction");
                };
                assert!(reason.to_string().contains("skip-probe"), "{reason}");
            }
            assert!(matches!(trial.try_tx(&tx)?, TrialOutcome::Applied(_)));
            let TrialOutcome::Rejected(reason) = trial.try_tx(&tx)? else {
                panic!("successful transactions must remain visible in this draft");
            };
            assert!(reason.to_string().contains("already exists"), "{reason}");
            Ok(())
        })
        .unwrap();

    assert_eq!(result.position(), position);
    assert_eq!(reader.head_position().unwrap(), position);
    assert_eq!(storage.checkpoint(), before);
    assert!(reader
        .confirmed_transactions(&[tx.hash(), broken.hash()])
        .unwrap()
        .result
        .is_empty());
    for marker in [70, 71] {
        assert_eq!(
            chain
                .tree()
                .unwrap()
                .read_head(|head| head.get(&note_key(marker)))
                .unwrap(),
            None
        );
    }
    assert!(matches!(
        reader
            .with_head_trial(author, VALIDATION_TIME, |trial| trial.try_tx(&tx))
            .unwrap()
            .result,
        TrialOutcome::Applied(_)
    ));
}

#[test]
fn trial_loses_optimistic_result_on_head_aba_and_root_publication() {
    let mut chain = open(MemStorage::new(), TestHooks::new());
    let genesis = genesis_ref().unwrap();
    let left = block(&genesis, 10, 1);
    let right = block(&genesis, 20, 2);
    submit(&mut chain, &left);
    submit(&mut chain, &right);
    chain.select_head(&left.hash()).unwrap();
    let reader = chain.reader();
    let before = reader.head_position().unwrap();
    let signed = note_tx(&leaf_account(1), 3, 1, 30).unwrap();

    let run = |chain: &mut Chain<LiveChain>, change: fn(&mut Chain<LiveChain>, Hash, Hash)| {
        let reader = chain.reader();
        let tx = reader.codec().bind_tx(signed.clone());
        let (entered, wait_for_trial) = mpsc::channel();
        let (resume, wait_for_writer) = mpsc::channel();
        let task = std::thread::spawn(move || {
            reader.with_head_trial(Some(leaf_miner_address()), VALIDATION_TIME, |trial| {
                let result = trial.try_tx(&tx)?;
                entered.send(()).unwrap();
                wait_for_writer
                    .recv_timeout(Duration::from_secs(3))
                    .unwrap();
                Ok(result)
            })
        });
        wait_for_trial.recv_timeout(Duration::from_secs(3)).unwrap();
        change(chain, left.hash(), right.hash());
        resume.send(()).unwrap();
        task.join().unwrap().unwrap_err()
    };
    let changed = run(&mut chain, |chain, left, right| {
        chain.select_head(&right).unwrap();
        chain.select_head(&left).unwrap();
    });
    assert!(changed.is(chain::codes::READ_HEAD_CHANGED));
    let after_aba = reader.head_position().unwrap();
    assert_eq!(before.parent, after_aba.parent);
    assert!(before.head_epoch < after_aba.head_epoch);
    let changed = run(&mut chain, |chain, left, _| {
        chain.advance_stable(&left).unwrap()
    });
    assert!(changed.is(chain::codes::READ_ROOT_CHANGED));
    assert_eq!(reader.head_position().unwrap(), after_aba);
}

#[test]
fn confirmations_follow_canonical_selection_and_trials_reject_foreign_objects() {
    let mut chain = open(MemStorage::new(), TestHooks::new());
    let genesis = genesis_ref().unwrap();
    let left = block(&genesis, 10, 1);
    let right = block(&genesis, 20, 2);
    let left_tx = left.block().txs[1].hash();
    let right_tx = right.block().txs[1].hash();
    let reader = chain.reader();
    submit(&mut chain, &left);
    chain.select_head(&left.hash()).unwrap();
    let left_only = reader.confirmed_transactions(&[left_tx, right_tx]).unwrap();
    assert_eq!(left_only.result, vec![left_tx]);
    submit(&mut chain, &right);
    let side_connected = reader.confirmed_transactions(&[left_tx, right_tx]).unwrap();
    assert_eq!(side_connected.position(), left_only.position());
    assert_eq!(side_connected.result, vec![left_tx]);
    chain.select_head(&right.hash()).unwrap();
    let right_only = reader.confirmed_transactions(&[left_tx, right_tx]).unwrap();
    assert!(right_only.head_epoch > left_only.head_epoch);
    assert_eq!(right_only.result, vec![right_tx]);

    let foreign = open(MemStorage::new(), TestHooks::new())
        .codec()
        .bind_tx(note_tx(&leaf_account(1), 3, 1, 30).unwrap());
    let failed = reader
        .with_head_trial(Some(leaf_miner_address()), VALIDATION_TIME, |trial| {
            let error = trial.try_tx(&foreign).unwrap_err();
            assert!(error.is("chain_foreign_codec"));
            Ok(())
        })
        .unwrap_err();
    assert!(failed.is("chain_foreign_codec"));
}

#[test]
fn typed_seal_uses_configured_hash_and_known_block_checks_the_published_index() {
    let mut chain = open(MemStorage::new(), TestHooks::new());
    let genesis = genesis_ref().unwrap();
    let first = block(&genesis, 10, 1);
    let successor = block(&first, 20, 2);
    let fork = block(&genesis, 30, 3);
    let mut candidate = first.block().clone();
    candidate.header.tx_count = 1;
    candidate.header.mrkl_root = Hash::default();
    let sealed = chain.codec().seal_block(candidate.clone()).unwrap();
    assert_eq!(sealed.bytes(), first.bytes());
    assert_eq!(sealed.bind().block_hash, first.hash());
    candidate.header.height = field::Uint5::MAX + 1;
    assert!(chain
        .codec()
        .seal_block(candidate)
        .err()
        .unwrap()
        .is(sys::codes::INVALID_FORMAT));
    assert!(!chain.known_block(sealed.bind()).unwrap());
    assert_eq!(
        chain
            .submit_network_block(&sealed, VALIDATION_TIME)
            .unwrap(),
        SubmitOutcome::Connected(sealed.bind())
    );
    assert!(chain.known_block(sealed.bind()).unwrap());
    assert_eq!(
        chain
            .submit_network_block(&sealed, VALIDATION_TIME)
            .unwrap(),
        SubmitOutcome::AlreadyKnown(sealed.bind())
    );
    assert!(!chain
        .known_block(chain::ParentBind {
            height: 2,
            ..sealed.bind()
        })
        .unwrap());

    let fork = chain.codec().seal_block(fork.block().clone()).unwrap();
    chain.submit_network_block(&fork, VALIDATION_TIME).unwrap();
    submit(&mut chain, &successor);
    chain.select_head(&successor.hash()).unwrap();
    let reader = chain.reader();
    assert!(reader
        .checkpointed_head_position()
        .unwrap_err()
        .is(chain::codes::READ_PUBLISHING));
    chain.advance_stable(&successor.hash()).unwrap();
    assert_eq!(
        reader.checkpointed_head_position().unwrap(),
        reader.head_position().unwrap()
    );
    assert!(chain.known_block(sealed.bind()).unwrap());
    assert!(!chain.known_block(fork.bind()).unwrap());
}

#[test]
fn template_history_stays_pinned_without_blocking_head_selection() {
    let mut chain = open(MemStorage::new(), TestHooks::new());
    let genesis = genesis_ref().unwrap();
    let left = block(&genesis, 10, 1);
    let right = block(&genesis, 20, 2);
    submit(&mut chain, &left);
    submit(&mut chain, &right);
    chain.select_head(&left.hash()).unwrap();
    let reader = chain.reader();
    let parent = chain.head_position().unwrap();
    let left_hash = left.hash();
    let left_header = left.header().clone();
    let (entered, ready) = mpsc::channel();
    let (resume, changed) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        reader.with_head_history(|position, header, history| {
            assert_eq!(position, parent);
            assert_eq!(header, &left_header);
            entered.send(()).unwrap();
            changed.recv_timeout(Duration::from_secs(3)).unwrap();
            assert_eq!(history.block_at_height(1)?.unwrap().hash(), left_hash);
            Ok(())
        })
    });
    ready.recv_timeout(Duration::from_secs(3)).unwrap();
    chain.select_head(&right.hash()).unwrap();
    chain.select_head(&left_hash).unwrap();
    resume.send(()).unwrap();
    assert!(worker
        .join()
        .unwrap()
        .unwrap_err()
        .is(chain::codes::READ_HEAD_CHANGED));
}

#[test]
fn failed_stable_commit_requires_recovery_and_leaves_positions_unpublished() {
    let storage = MemStorage::new();
    let mut chain = open(Arc::clone(&storage), TestHooks::new());
    let genesis = genesis_ref().unwrap();
    let a1 = block(&genesis, 10, 1);
    submit(&mut chain, &a1);
    chain.select_head(&a1.hash()).unwrap();
    chain.save_checkpoint().unwrap();

    let positions = chain.positions().unwrap();
    let job = chain.prepare_commit(Some(&a1.hash())).unwrap();
    let base = storage.durable_snapshot();
    storage
        .commit_batch(
            base.as_ref(),
            StorageBatch {
                steps: Vec::new(),
                bodies: Vec::new(),
                meta_puts: vec![(b"test-marker".to_vec(), vec![1])],
                meta_dels: Vec::new(),
                state_marker: None,
            },
        )
        .unwrap();

    let error = chain.publish_commit(job.write()).unwrap_err();
    assert!(error.is(engine::codes::COMMIT_BASE_STALE));
    assert_eq!(chain.positions().unwrap(), positions);
    assert!(chain
        .tree()
        .unwrap()
        .read_head(|_| Ok(()))
        .unwrap_err()
        .is(chain::codes::READ_PUBLICATION_FAILED));
    drop(chain);

    let reopened = open(storage, TestHooks::new());
    assert_eq!(reopened.head().unwrap(), positions.head);
    assert_eq!(reopened.stable().unwrap(), positions.stable);
}

#[test]
fn detached_checkpoint_reopens_both_branches_and_stable_prunes_conflicts() {
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let path = Cleanup(std::env::temp_dir().join(format!(
        "hacash-configured-chain-{}-{:?}",
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap(),
    )));
    let storage = db::open(&path.0, "test", db::Backend::Redb, false, true).unwrap();
    let genesis = genesis_ref().unwrap();
    let a1 = block(&genesis, 10, 1);
    let a2 = block(&a1, 20, 2);
    let b2 = block(&a1, 30, 3);
    let conflict = block(&genesis, 11, 4);
    let b3 = block(&b2, 40, 5);
    let hooks = TestHooks::new();
    let mut chain = open(Arc::clone(&storage), hooks.clone());
    for candidate in [&a1, &a2, &conflict, &b2] {
        submit(&mut chain, candidate);
    }
    assert_eq!(chain.head().unwrap().height, 0);
    assert_eq!(chain.select_best().unwrap().block_hash, b2.hash());
    assert_eq!(score(&mut chain, a2.hash()), ForkChoiceKey::from_height(30));

    let captured = chain.prepare_commit(None).unwrap();
    chain.select_head(&a2.hash()).unwrap();
    let receipt = std::thread::spawn(move || captured.write()).join().unwrap();
    chain.publish_commit(receipt).unwrap();
    let positions = chain.positions().unwrap();
    assert_eq!(positions.head.block_hash, a2.hash());
    assert_eq!(positions.checkpoint.block_hash, b2.hash());
    assert_eq!(positions.stable.block_hash, genesis.hash());
    assert!(chain.advance_stable(&conflict.hash()).is_err());
    let recovered = open(Arc::clone(&storage), TestHooks::new());
    assert_eq!(recovered.head().unwrap().block_hash, b2.hash());
    assert!(recovered
        .tree()
        .unwrap()
        .read_branch(&a2.hash(), |_| Ok(()))
        .is_ok());
    drop(recovered);

    let next = chain.prepare_commit(Some(&a1.hash())).unwrap();
    let tree = chain.tree().unwrap();
    assert!(tree
        .read_head(|_| Ok(()))
        .unwrap_err()
        .is(chain::codes::READ_PUBLISHING));
    assert!(chain.select_head(&b2.hash()).is_err());
    chain.publish_commit(next.write()).unwrap();
    assert_eq!(chain.stable().unwrap().block_hash, a1.hash());
    assert!(chain.select_head(&conflict.hash()).is_err());
    assert!(chain.advance_stable(&genesis.hash()).is_err());
    drop(tree);
    drop(chain);
    drop(storage);

    let pre_recovery_calls = hooks.counts();
    let storage = db::open(&path.0, "test", db::Backend::Redb, false, true).unwrap();
    let mut chain = open(storage, hooks.clone());
    assert_eq!(hooks.counts(), pre_recovery_calls);
    assert_eq!(chain.head().unwrap().block_hash, a2.hash());
    assert_eq!(chain.checkpoint().unwrap().block_hash, a2.hash());
    assert_eq!(chain.stable().unwrap().block_hash, a1.hash());
    assert!(chain.select_head(&conflict.hash()).is_err());
    assert_eq!(score(&mut chain, b2.hash()), ForkChoiceKey::from_height(40));
    assert_eq!(chain.select_best().unwrap().block_hash, b2.hash());
    let tree = chain.tree().unwrap();
    assert_eq!(
        tree.read_head(|view| {
            assert_eq!(view.block_at_height(0)?.unwrap().hash(), genesis.hash());
            assert_eq!(view.block_at_height(1)?.unwrap().hash(), a1.hash());
            assert_eq!(view.get(&note_key(1))?, Some(vec![1]));
            assert_eq!(view.get(&note_key(2))?, None);
            view.get(&note_key(3))
        })
        .unwrap(),
        Some(vec![1]),
    );

    hooks.probes.defer_after_height.store(3, Ordering::Relaxed);
    assert!(matches!(
        chain.submit_block(b3.bytes(), VALIDATION_TIME).unwrap(),
        SubmitOutcome::Deferred(deferred) if deferred.retry_at == VALIDATION_TIME + 1
    ));
    assert!(tree.read_branch(&b3.hash(), |_| Ok(())).is_err());
    assert_eq!(tree.read_head(|view| view.get(&note_key(5))).unwrap(), None);
    hooks.probes.defer_after_height.store(0, Ordering::Relaxed);
    submit(&mut chain, &b3);
    assert_eq!(
        score(&mut chain, b3.hash()),
        ForkChoiceKey::from_height(180)
    );
    assert!(matches!(
        chain.submit_block(a1.bytes(), VALIDATION_TIME).unwrap(),
        SubmitOutcome::AlreadyKnown(_),
    ));
}

#[test]
fn optimistic_reads_pin_ancestors_and_reject_changed_head_and_root() {
    let mut chain = open(MemStorage::new(), TestHooks::new());
    let genesis = genesis_ref().unwrap();
    let a1 = block(&genesis, 10, 1);
    let b1 = block(&genesis, 20, 2);
    let a2 = block(&a1, 30, 3);
    for candidate in [&a1, &b1, &a2] {
        submit(&mut chain, candidate);
    }
    chain.select_head(&a2.hash()).unwrap();
    let tree = chain.tree().unwrap();

    let read_during = |branch: Option<Hash>, change: &mut dyn FnMut()| {
        let tree = Arc::clone(&tree);
        let (started, entered) = mpsc::channel();
        let (resume, ready) = mpsc::channel();
        let read = std::thread::spawn(move || {
            let wait = |view: &chain::ForkRead<'_, LeafKit>| {
                let value = view.get(&note_key(3))?;
                started.send(()).unwrap();
                ready.recv().unwrap();
                Ok(value)
            };
            match branch {
                Some(hash) => tree.read_branch(&hash, wait),
                None => tree.read_head(wait),
            }
        });
        entered.recv().unwrap();
        change();
        resume.send(()).unwrap();
        read.join().unwrap()
    };

    let changed = read_during(None, &mut || {
        chain.select_head(&b1.hash()).unwrap();
        chain.select_head(&a2.hash()).unwrap();
    });
    assert!(changed.unwrap_err().is(chain::codes::READ_HEAD_CHANGED));

    let switched = read_during(Some(a2.hash()), &mut || {
        chain.select_head(&b1.hash()).unwrap();
    });
    assert_eq!(switched.unwrap(), Some(vec![1]));

    chain.select_head(&a2.hash()).unwrap();
    let root_changed = read_during(Some(a2.hash()), &mut || {
        chain.advance_stable(&a1.hash()).unwrap();
    });
    assert!(root_changed
        .unwrap_err()
        .is(chain::codes::READ_ROOT_CHANGED));
    assert!(tree
        .read_branch(&b1.hash(), |_| Ok(()))
        .unwrap_err()
        .is(chain::codes::READ_BRANCH_DISCONNECTED));
}
