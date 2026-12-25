#![cfg(feature = "execute")]

#[allow(dead_code)]
#[path = "../../chain/tests/leaf/mod.rs"]
mod leaf;

use std::sync::{mpsc, Arc};
use std::time::Duration;

use base::consensus::LongestHeightForkChoice;
use chain::{Chain, NetworkTx};
use engine::{memstore::MemStorage, Engine};
use field::{Address, Hash};
use leaf::{leaf_account, transfer_tx, LeafChain, LeafKit, TestHooks, TestRules, VALIDATION_TIME};
use node::network::{
    ExtensionId, ExtensionObject, NetworkChain, NetworkEvent, NetworkOptions, NetworkPolicy,
    NetworkTransport, NodeMessage, PeerCapabilities, SendError, SourceId,
};
use node::transactions::{NodeTransactions, PoolPolicy};
use node::{LocalChain, Node, NodeConfig};
use sys::Ret;
use txpool::{GroupConfig, MemTxPool, TxGroupId, TxOrdering};

const GROUP: TxGroupId = TxGroupId(0);
const EXTENSION: ExtensionId = ExtensionId("counter");

struct Counter(u32);

impl ExtensionObject for Counter {
    fn id(&self) -> ExtensionId {
        EXTENSION
    }

    fn retained_size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

type ExtendedChain = LocalChain<LeafChain, Counter>;

struct Config((u32, Hash));

impl NodeConfig for Config {
    type Chain = ExtendedChain;

    fn identity(&self) -> (u32, Hash) {
        self.0
    }

    fn max_tx_bytes(&self) -> usize {
        4096
    }
}

struct Pool;

impl PoolPolicy<LeafChain> for Pool {
    fn group(&self, _: &chain::ChainTx<LeafChain>) -> Ret<TxGroupId> {
        Ok(GROUP)
    }
}

struct Policy {
    transactions: Arc<NodeTransactions<LeafChain, Counter>>,
    handled: mpsc::Sender<(SourceId, u32)>,
}

impl NetworkPolicy<ExtendedChain> for Policy {
    fn submit_tx(&self, chain: &ExtendedChain, tx: &NetworkTx<LeafChain>) -> Ret<bool> {
        self.transactions.submit_tx(chain, tx)
    }

    fn receive_extension(&self, source: SourceId, extension: &Counter) -> Ret<()> {
        self.handled.send((source, extension.0)).unwrap();
        Ok(())
    }
}

struct Transport;

impl NetworkTransport<ExtendedChain> for Transport {
    fn try_send(&self, _: SourceId, _: Arc<NodeMessage<ExtendedChain>>) -> Result<(), SendError> {
        Ok(())
    }
}

#[test]
fn extended_local_chain_uses_its_pool_and_handles_typed_messages() {
    let chain = Chain::open(
        Engine::open(LeafKit::new(), MemStorage::new()).unwrap(),
        Arc::new(TestRules::default()),
        TestHooks::new(),
        LongestHeightForkChoice,
    )
    .unwrap();
    let local = Arc::new(ExtendedChain::with_extensions(chain).unwrap());
    let head = local.head().unwrap();
    let pool = Arc::new(
        MemTxPool::new(vec![GroupConfig {
            id: GROUP,
            ordering: TxOrdering::Fifo,
            max_transactions: 4,
            max_bytes: 4096,
        }])
        .unwrap(),
    );
    let (node, transactions) = Node::open_with_pool(
        Config(local.codec().identity()),
        local.clone(),
        pool,
        Arc::new(Pool),
    )
    .unwrap();

    let (handled, received) = mpsc::channel();
    let policy = Arc::new(Policy {
        transactions: transactions.clone(),
        handled,
    });
    let mut worker = Arc::new(node)
        .attach_network_with_policy(Arc::new(Transport), NetworkOptions::default(), policy)
        .unwrap();
    let source = SourceId(1);
    let ingress = worker.ingress();
    ingress
        .try_deliver(NetworkEvent::Opened(
            source,
            PeerCapabilities {
                accepts_transactions: true,
                extensions: Arc::from([EXTENSION]),
                ..Default::default()
            },
        ))
        .unwrap();
    let deliver = |message| {
        ingress
            .try_deliver(NetworkEvent::Message {
                source,
                message: Arc::new(message),
                lease: None,
            })
            .unwrap();
    };
    deliver(NodeMessage::StatusResponse {
        chain_id: local.codec().identity().0,
        genesis: head.block_hash,
        head,
    });
    let tx = transfer_tx(
        &leaf_account(1),
        &Address::from(*leaf_account(2).address()),
        10,
        10,
        VALIDATION_TIME,
    )
    .unwrap();
    deliver(NodeMessage::Tx(local.codec().bind_tx(tx.clone())));
    deliver(NodeMessage::Ext(Counter(7)));

    assert_eq!(
        received.recv_timeout(Duration::from_secs(3)).unwrap(),
        (source, 7)
    );
    let stored = transactions.pool().get(&tx.hash()).unwrap().unwrap();
    assert_eq!(stored.hash_with_fee(), tx.hash_with_fee());
    worker.shutdown().unwrap();
}

#[test]
fn status_sampled_inside_a_canonical_read_rejects_a_head_change() {
    let chain = Chain::open_with_options(
        Engine::open(LeafKit::new(), MemStorage::new()).unwrap(),
        Arc::new(TestRules::default()),
        TestHooks::new(),
        LongestHeightForkChoice,
        chain::ChainOptions {
            height_max: Some(1),
            ..Default::default()
        },
    )
    .unwrap();
    let local = Arc::new(ExtendedChain::with_extensions(chain).unwrap());
    let node = Node::open(Config(local.codec().identity()), local.clone()).unwrap();
    let genesis = local.head().unwrap();
    let timestamp = VALIDATION_TIME;
    let block = leaf::build_block(
        genesis.block_hash,
        1,
        timestamp,
        leaf::prelude(leaf::leaf_miner_address(), timestamp),
        Vec::new(),
    );

    let read_status = |head: &chain::ForkRead<'_, LeafKit>| {
        let status = node.status()?;
        Ok((
            head.tip().height,
            head.stable_height(),
            status.sync,
            status.production_allowed,
        ))
    };
    let reader = node.reader();
    assert_eq!(
        reader.read_canonical(|head, _| read_status(head)).unwrap(),
        (0, 0, node::SyncStatus::LocalReady, true)
    );
    let err = reader
        .read_canonical(|head, _| {
            assert_eq!(head.tip().height, 0);
            assert!(matches!(
                node.submit_block(block.bytes(), timestamp)?,
                chain::SubmitOutcome::Connected(_)
            ));
            read_status(head)
        })
        .unwrap_err();
    assert!(err.is(chain::codes::READ_HEAD_CHANGED));
    let (height, stable, sync, production_allowed) =
        reader.read_canonical(|head, _| read_status(head)).unwrap();
    assert_eq!(height, 1);
    assert_eq!(stable, reader.stable().unwrap().height);
    assert_eq!(sync, node::SyncStatus::HeightLimited);
    assert!(!production_allowed);
}

#[test]
fn packer_can_spend_a_real_prelude_without_changing_pending_state() {
    use node::transactions::{PackOptions, PackingGroup};
    let chain = Chain::open(
        Engine::open(LeafKit::new(), MemStorage::new()).unwrap(),
        TestRules::new(),
        TestHooks::new(),
        LongestHeightForkChoice,
    )
    .unwrap();
    let local = Arc::new(ExtendedChain::with_extensions(chain).unwrap());
    let pool = Arc::new(
        MemTxPool::new(vec![GroupConfig {
            id: GROUP,
            ordering: TxOrdering::Fifo,
            max_transactions: 4,
            max_bytes: 4096,
        }])
        .unwrap(),
    );
    let (node, txs) = Node::open_with_pool(
        Config(local.codec().identity()),
        local.clone(),
        pool,
        Arc::new(Pool),
    )
    .unwrap();
    let genesis = local.head().unwrap();
    let author = leaf::leaf_miner_address();
    let spend = transfer_tx(
        &leaf_account(200),
        &Address::from(*leaf_account(1).address()),
        10,
        10,
        10,
    )
    .unwrap();
    txs.pool().insert(GROUP, spend.clone()).unwrap();
    let candidate = leaf::build_block(
        genesis.block_hash,
        1,
        10,
        leaf::prelude(author, 10),
        vec![spend.clone()],
    );
    let first = &candidate.block().txs[0];
    let opts = PackOptions {
        groups: &[PackingGroup {
            id: GROUP,
            max_candidates: 4,
            max_included: 4,
        }],
        max_transactions: 2,
        max_bytes: 4096,
        reserved_transactions: 1,
        reserved_bytes: first.bytes().len(),
        author: None,
        now: VALIDATION_TIME,
    };
    let pack = |prelude| txs.pack_with_prelude(opts, prelude, |_, _, _| Ok(()));
    assert!(txs.pack(opts).unwrap().transactions.is_empty());
    assert!(pack(&spend).is_err());
    let (_, packed) = pack(first).unwrap();
    assert_eq!(packed.transactions.len(), 1);
    assert_eq!(packed.transactions[0].hash(), spend.hash());
    assert!(txs.pack(opts).unwrap().transactions.is_empty());
    assert_eq!(local.head().unwrap(), genesis);
    node.submit_block(candidate.bytes(), VALIDATION_TIME)
        .unwrap();
    let confirmed = local.head().unwrap();
    assert_eq!(confirmed.block_hash, candidate.hash());
    assert_eq!(local.stable().unwrap(), genesis);
    assert!(node
        .confirm_external(chain::ParentBind {
            height: 1,
            ..genesis
        })
        .is_err());
    node.confirm_external(confirmed).unwrap();
    node.confirm_external(confirmed).unwrap();
    assert_eq!(local.stable().unwrap(), confirmed);
    assert!(node.confirm_external(genesis).is_err());
}

#[test]
fn same_genesis_foreign_status_cannot_unlock_production() {
    struct Monitor(mpsc::Sender<SourceId>);
    impl NetworkTransport<ExtendedChain> for Monitor {
        fn try_send(
            &self,
            _: SourceId,
            _: Arc<NodeMessage<ExtendedChain>>,
        ) -> Result<(), SendError> {
            Ok(())
        }
        fn close_source(&self, peer: SourceId) {
            self.0.send(peer).unwrap();
        }
    }
    let chain = Chain::open(
        Engine::open(LeafKit::new(), MemStorage::new()).unwrap(),
        TestRules::new(),
        TestHooks::new(),
        LongestHeightForkChoice,
    )
    .unwrap();
    let local = Arc::new(ExtendedChain::with_extensions(chain).unwrap());
    let head = local.head().unwrap();
    let node = Arc::new(Node::open(Config(local.codec().identity()), local).unwrap());
    let (closed, rx) = mpsc::channel();
    let mut worker = node
        .attach_network(Arc::new(Monitor(closed)), NetworkOptions::default())
        .unwrap();
    let ingress = worker.ingress();
    for chain_id in [0, 82] {
        let source = SourceId(chain_id as u64 + 1);
        ingress
            .try_deliver(NetworkEvent::Opened(source, PeerCapabilities::default()))
            .unwrap();
        ingress
            .try_deliver(NetworkEvent::Message {
                source,
                lease: None,
                message: Arc::new(NodeMessage::StatusResponse {
                    chain_id,
                    genesis: head.block_hash,
                    head,
                }),
            })
            .unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), source);
        assert!(!node.status().unwrap().production_allowed);
    }
    worker.shutdown().unwrap();
}

#[test]
fn deferred_blocks_are_announced_only_after_becoming_head() {
    use node::production::{Announcement, ProductionOutcome};
    use std::sync::atomic::Ordering::SeqCst;

    struct Monitor(mpsc::Sender<Option<Hash>>);
    impl NetworkTransport<ExtendedChain> for Monitor {
        fn try_send(
            &self,
            _: SourceId,
            msg: Arc<NodeMessage<ExtendedChain>>,
        ) -> Result<(), SendError> {
            match msg.as_ref() {
                NodeMessage::Block(b) => self.0.send(Some(b.bind().block_hash)).unwrap(),
                NodeMessage::StatusResponse { .. } => self.0.send(None).unwrap(),
                _ => {}
            }
            Ok(())
        }
    }

    for (external, reject) in [(true, false), (true, true), (false, false), (false, true)] {
        let hooks = TestHooks::new();
        hooks.probes.defer_after_height.store(1, SeqCst);
        let chain = Chain::open(
            Engine::open(LeafKit::new(), MemStorage::new()).unwrap(),
            TestRules::new(),
            hooks.clone(),
            LongestHeightForkChoice,
        )
        .unwrap();
        let local = Arc::new(ExtendedChain::with_extensions(chain).unwrap());
        let head = local.head().unwrap();
        let node = Arc::new(Node::open(Config(local.codec().identity()), local.clone()).unwrap());
        let (tx, rx) = mpsc::channel();
        let mut worker = node
            .attach_network(Arc::new(Monitor(tx)), NetworkOptions::default())
            .unwrap();
        let network = worker.block_announcements();
        let source = SourceId(1);
        let ingress = worker.ingress();
        ingress
            .try_deliver(NetworkEvent::Opened(source, PeerCapabilities::default()))
            .unwrap();
        let deliver = |message| {
            ingress
                .try_deliver(NetworkEvent::Message {
                    source,
                    message: Arc::new(message),
                    lease: None,
                })
                .unwrap()
        };
        deliver(NodeMessage::StatusResponse {
            chain_id: local.codec().identity().0,
            genesis: head.block_hash,
            head,
        });
        // A status reply marks the end of all preceding work in the network FIFO.
        let check = |expected: Option<Hash>| {
            deliver(NodeMessage::StatusRequest);
            let next = || rx.recv_timeout(Duration::from_secs(3)).unwrap();
            if expected.is_some() {
                assert_eq!(next(), expected);
            }
            assert_eq!(next(), None);
        };
        check(None);
        let now = VALIDATION_TIME;
        let raw = leaf::build_block(
            head.block_hash,
            1,
            now,
            leaf::prelude(leaf::leaf_miner_address(), now),
            vec![],
        );
        let block = local.codec().decode_block(raw.bytes()).unwrap();
        let hash = block.bind().block_hash;
        let hold = if external {
            let (outcome, relay) = node
                .submit_and_announce(block, now, Some(&network))
                .unwrap();
            assert_ne!(relay, Announcement::Queued);
            let chain::SubmitOutcome::Deferred(hold) = outcome else {
                panic!("expected deferred submission")
            };
            hold
        } else {
            let parent = node.production_parent().unwrap().unwrap();
            let ProductionOutcome::Deferred(hold) = node
                .submit_produced_block(parent, block, now, Some(&network))
                .unwrap()
            else {
                panic!("expected deferred production")
            };
            hold
        };
        check(None);
        assert_eq!(local.head().unwrap(), head);
        let held = hooks.probes.held_blocks.lock().unwrap().clone();
        *hooks.probes.retry_batch.lock().unwrap() = Some(chain::DeferredBatch {
            id: hold.id,
            candidates: vec![held],
        });
        hooks.probes.reject_after.store(reject, SeqCst);
        let report = node.retry_deferred_blocks(hold.retry_at).unwrap().unwrap();
        assert_eq!(report.connected, u64::from(!reject));
        check((!reject).then_some(hash));
        assert_eq!(local.head().unwrap().height, u64::from(!reject));

        // Retry a rejected block with the gate open, then resubmit a known block.
        let submit = || {
            let block = local.codec().decode_block(raw.bytes()).unwrap();
            node.submit_and_announce(block, now, Some(&network))
                .unwrap()
        };
        if reject {
            hooks.probes.reject_after.store(false, SeqCst);
            let (outcome, relay) = submit();
            assert!(matches!(outcome, chain::SubmitOutcome::Connected(_)));
            assert_eq!(relay, Announcement::Queued);
            check(Some(hash));
        }
        let (outcome, relay) = submit();
        assert!(matches!(outcome, chain::SubmitOutcome::AlreadyKnown(_)));
        assert_ne!(relay, Announcement::Queued);
        check(None);
        worker.shutdown().unwrap();
    }
}
