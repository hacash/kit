#![cfg(feature = "execute")]

use std::assert_matches;
use std::cell::Cell;
use std::sync::Arc;

use base::action::{ActOut, ActScope, ActionConf, ActionExec, ActionWire};
use base::consensus::MintParams;
use base::ledger::Ledger;
use base::params::ParamTable;
use base::registry::sys_block_hasher;
use base::types::{
    BlockBuilder, BlockHeader, BlockRef, Transaction, TxBuilder, TxRef, TX_TYPE_1, TX_TYPE_2, TX_TYPE_3,
};
use base::upgrade::UpgradeFlags;
use engine::bridge::HostRowSet;
use engine::cap::{TrustCred, TrustedLinearSource};
use engine::memstore::MemStorage;
use engine::receipts::{ExecuteProduct, ReceiptConfig, TxReceipt, CONTRACT_LOG, GAS};
use engine::overlay::{
    consume_block_contract_storage_discount, read_block_contract_storage_snapshot,
    ContractStorageBudget, ContractStorageFeeConfig, BLOCK_BUDGET_START_KEY, BLOCK_BUDGET_USED_KEY,
    KEY_CONTRACT_STORAGE_BUDGET,
};
use engine::{BlockHasher, Engine, EngineConfig, ExecutionConfig, TrialOutcome};
use field::{AddrOrList, Address, Amount, Balance, Decode, Encode, Hash, Reader, Uint1, Uint2};
use protocol::params::ProtocolParams;
use protocol::prelude::DefaultPreludeTx;
use sys::{Account, Ret};
use vmwire::HostCatalog;

const AUTHOR: Address = Address::from([
    0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
]);

type TestBlock = BlockRef<Probe, DefaultPreludeTx>;
type TestTx = TxRef<Probe, DefaultPreludeTx>;

const CHECK_SIGNERS: u8 = 7;
const CHECK_GAS_LIMIT: u8 = 8;
thread_local! {
    static ACTION_ENCODES: Cell<usize> = const { Cell::new(0) };
}

#[derive(Clone)]
struct Probe {
    id: Uint1,
    charge: Uint1,
}

impl Encode for Probe {
    fn size(&self) -> usize {
        4
    }

    fn encode_to(&self, out: &mut Vec<u8>) {
        ACTION_ENCODES.set(ACTION_ENCODES.get() + 1);
        Uint2::from(Self::KIND).encode_to(out);
        self.id.encode_to(out);
        self.charge.encode_to(out);
    }
}

impl Decode for Probe {
    fn decode(body: &[u8]) -> Ret<(Self, usize)> {
        let mut reader = Reader::new(body);
        if reader.read::<Uint2>()?.uint() != Self::KIND {
            return Err(sys::errf!("unexpected trial probe kind"));
        }
        let id = reader.read()?;
        let charge = reader.read()?;
        Ok((Self { id, charge }, reader.used()))
    }
}

impl ActionWire for Probe {
    const NAME: &'static str = "trial_probe";
}

impl ActionConf for Probe {
    const KIND: u16 = 0x0a01;
    const SCOPE: ActScope = ActScope::TOP;
    const MIN_TX_TYPE: u8 = TX_TYPE_1;
}

impl ActionExec for Probe {
    fn execute(&self, ctx: &mut dyn Ledger) -> Ret<ActOut> {
        let id = self.id.uint();
        assert_eq!(ctx.env().block_author, Some(AUTHOR));
        if id == CHECK_SIGNERS {
            for address in ctx.env().tx.addrs.clone() {
                ctx.check_sign_data(&address)?;
            }
        }
        let height = ctx.env().height;
        let snapshot = read_block_contract_storage_snapshot(ctx.layer(), &budget(), height)?
            .expect("trial and block both initialize the discount budget");
        consume_block_contract_storage_discount(
            ctx.layer(),
            &snapshot,
            self.charge.uint() as usize,
        )?;
        if id == 3 {
            assert_eq!(ctx.layer().get(&[0xf0, 1])?, Some(vec![1]));
            assert_eq!(ctx.layer().get(&[0xf0, 2])?, None);
        }
        ctx.layer().set(&[0xf0, id], vec![1]);
        ctx.emit_log("trial", &[id]);
        if id == CHECK_GAS_LIMIT {
            ctx.gas().charge(21)?;
        }
        match id {
            2 => Err(sys::Error::revert(
                "reject after writing state and spending quota",
            )),
            4 => Err(sys::errc(
                sys::codes::STORAGE_READ_FAILED,
                "simulated storage failure",
            )),
            6 => {
                ctx.layer().del(BLOCK_BUDGET_USED_KEY);
                Ok(ActOut::none())
            }
            _ => Ok(ActOut::none()),
        }
    }
}

fn budget() -> ContractStorageFeeConfig {
    ContractStorageFeeConfig {
        rule_version: engine::overlay::CONTRACT_STORAGE_RULE_V1,
        target_capacity_blocks: 10,
        curve_steps: 1000,
        period_floor: 10,
        max_block_discount_bytes: 10,
        store_perm_periods_max: 10_000,
        supplement_schedule: vec![(0, 10)],
    }
}

struct TestKit {
    account: Address,
    protocol: ProtocolParams,
    mint: MintParams,
    storage_fee: ContractStorageFeeConfig,
}

impl TestKit {
    fn new(account: Address) -> Self {
        Self {
            account,
            protocol: ProtocolParams {
                max_tx_size: 0,
                ..ProtocolParams::default()
            },
            mint: MintParams::default(),
            storage_fee: budget(),
        }
    }
}

struct TestHasher;
struct NoRows;
struct GasProbeVm;

#[test]
fn engine_rejects_shrinking_storage_fee_schedule_and_executes_expansion() {
    let store = MemStorage::new();
    let mut invalid = TestKit::new(AUTHOR);
    invalid.storage_fee.supplement_schedule = vec![(0, 10), (2, 5)];
    let error = Engine::open(invalid, store.clone()).err().unwrap();
    assert!(error.msg.contains("supplement rate decreases at height 2"));
    assert!(!store.initialized().unwrap());

    let mut valid = TestKit::new(AUTHOR);
    valid.storage_fee.supplement_schedule = vec![(0, 10), (2, 20)];
    let engine = Engine::open(valid, store.clone()).unwrap();
    assert!(store.initialized().unwrap());
    let mut parent = engine.durable_snapshot();
    for (height, capacity) in [(1, 100), (2, 200)] {
        let block = block(height, parent.bind().block_hash, []);
        let result = engine.execute_block(parent, &block, &engine.cap_strict()).unwrap();
        let bytes = result.snapshot.get(&[KEY_CONTRACT_STORAGE_BUDGET]).unwrap().unwrap();
        let (record, _) = ContractStorageBudget::decode(&bytes).unwrap();
        assert_eq!(record.applied_capacity_bytes.uint(), capacity);
        assert_eq!(record.remaining_bytes.uint(), capacity);
        parent = result.snapshot;
    }
}

impl engine::VmFactory for GasProbeVm {
    fn build(
        _: &ParamTable,
        _: Arc<HostCatalog>,
        _: Arc<dyn base::hostbridge::HostBridge>,
    ) -> Ret<Arc<dyn base::port::VmFactory>> {
        Ok(Arc::new(Self))
    }
}

impl base::port::VmFactory for GasProbeVm {
    fn simulate_main(
        &self,
        ctx: &mut dyn Ledger,
        _: base::contract_vm::ContractMainCallLeg,
    ) -> Ret<base::port::VmSimulation> {
        Ok(base::port::VmSimulation {
            value: vmwire::rt::Value::Nil,
            compute: ctx.gas().remaining(),
            resource: 0,
            storage: 0,
        })
    }

    fn create(&self, _: &dyn base::TxView) -> Ret<Box<dyn base::port::Vm>> {
        Err(sys::errc(sys::codes::UNSUPPORTED, "contract VM disabled"))
    }
}

impl BlockHasher for TestHasher {
    const HASH: base::BlockHashFn = sys_block_hasher;
}

impl base::ProtocolTypes for TestKit {
    type Action = Probe;
    type Prelude = DefaultPreludeTx;
}

impl EngineConfig for TestKit {
    type Hasher = TestHasher;

    fn host_catalog(&self) -> HostCatalog {
        HostCatalog::default()
    }

    fn params(&self) -> ParamTable {
        let mut params = ParamTable::new();
        params.put(self.protocol.clone()).unwrap();
        params.put(self.storage_fee.clone()).unwrap();
        params
    }

    fn chain_id(&self) -> u32 {
        2026
    }

    fn mint_params(&self) -> MintParams {
        self.mint
    }

    fn flags_at(&self, _: u64) -> UpgradeFlags {
        UpgradeFlags(0)
    }

    fn genesis(&self) -> Ret<TestBlock> {
        Ok(block(0, Hash::default(), []))
    }

    fn genesis_state_rows(&self) -> Ret<Vec<(Vec<u8>, Vec<u8>)>> {
        let balance = Balance {
            hacash: Amount::mei(1000),
            ..Balance::default()
        };
        Ok(vec![(
            base::corestate::balance_key(&self.account).to_vec(),
            balance.encode(),
        )])
    }
}

impl ExecutionConfig for TestKit {
    type HostRows = NoRows;
    type Vm = GasProbeVm;

    fn host_rows(&self) -> Arc<Self::HostRows> {
        Arc::new(NoRows)
    }
}

impl HostRowSet for NoRows {}

fn block(height: u64, prev_hash: Hash, txs: impl IntoIterator<Item = TestTx>) -> TestBlock {
    let mut builder = BlockBuilder::new(BlockHeader {
        height,
        prev_hash,
        ..BlockHeader::default()
    });
    builder
        .push_transaction(TxRef::from_transaction(Transaction::Prelude(
            DefaultPreludeTx {
                address: AUTHOR,
                reward: Amount::mei(1),
                ..DefaultPreludeTx::default()
            },
        )))
        .unwrap();
    for tx in txs {
        builder.push_transaction(tx).unwrap();
    }
    builder.update_mrklroot();
    builder.finalize(sys_block_hasher)
}

fn signed_tx(account: &Account, id: u8, charge: u8, time: u64, sign: bool) -> TestTx {
    signed_tx_with_fee(account, id, charge, time, sign, Amount::mei(1), 0)
}

fn signed_tx_with_fee(
    account: &Account,
    id: u8,
    charge: u8,
    time: u64,
    sign: bool,
    fee: Amount,
    gas_max: u8,
) -> TestTx {
    let mut builder = TxBuilder::standard_by(
        if gas_max == 0 { TX_TYPE_2 } else { TX_TYPE_3 },
        Address::from(*account.address()),
        fee,
        time,
    )
    .unwrap();
    builder.set_gas_max(gas_max).unwrap();
    builder
        .push_action(Probe {
            id: Uint1::from(id),
            charge: Uint1::from(charge),
        })
        .unwrap();
    if sign {
        builder.fill_sign_account(account).unwrap();
    }
    builder.finalize()
}

fn receipt_storage() -> Arc<dyn engine::storage::Storage> {
    MemStorage::with_receipts(Some(ReceiptConfig {
        open_height: 1,
        keep_blocks: 0,
        features: GAS | CONTRACT_LOG,
    }))
}

fn block_receipts<'a>(product: &'a ExecuteProduct, block: &TestBlock) -> &'a [TxReceipt] {
    let receipts = product.step.receipts().expect("block receipts enabled");
    assert_eq!(receipts.block_hash, block.hash());
    assert_eq!(receipts.transactions.len(), block.block().txs.len());
    &receipts.transactions
}

#[test]
fn conflicting_transaction_size_caps_fail_before_initialization() {
    for (protocol_cap, mint_cap) in [(1024, 2048), (0, 2048), (1024, 0)] {
        let mut config = TestKit::new(AUTHOR);
        config.protocol.max_tx_size = protocol_cap;
        config.mint.max_tx_size = mint_cap;
        let storage = MemStorage::new();
        let error = Engine::open(config, storage.clone()).err().unwrap();
        assert!(
            error.msg.contains("differs from mint max_tx_size"),
            "{error}"
        );
        assert!(!storage.initialized().unwrap());
    }
}

#[test]
fn matching_transaction_size_caps_apply_at_the_encoded_boundary() {
    let account = Account::create_by_password("transaction size cap").unwrap();
    let tx = signed_tx(&account, 1, 0, 10, true);
    let size = tx.bytes().len();
    for limit in [size, size - 1] {
        let mut config = TestKit::new(Address::from(*account.address()));
        config.protocol.max_tx_size = limit as u64;
        config.mint.max_tx_size = limit;
        let engine = Engine::open(config, receipt_storage()).unwrap();
        let mut trial = engine
            .begin_trial(engine.durable_snapshot(), Some(AUTHOR), 10)
            .unwrap();
        assert_eq!(engine.precheck_tx(&tx, 1).is_ok(), size == limit);
        assert_eq!(
            matches!(trial.try_tx(&tx).unwrap(), TrialOutcome::Applied(_)),
            size == limit
        );
    }
}

#[test]
fn offered_fee_cap_agrees_in_precheck_trial_and_block() {
    let account = Account::create_by_password("transaction fee cap").unwrap();
    let mut config = TestKit::new(Address::from(*account.address()));
    config.protocol.max_fee = 2;
    let engine = Engine::open(config, receipt_storage()).unwrap();
    let parent = engine.durable_snapshot();
    // 1.9, 2.0 and 2.1 zhu exercise exact comparisons in the wire amount.
    for (amount, accepted) in [("19:239", true), ("2:240", true), ("21:239", false)] {
        let fee = Amount::from(amount).unwrap();
        let tx = signed_tx_with_fee(&account, 1, 0, 10, true, fee, 0);
        let block = block(1, parent.bind().block_hash, [tx.clone()]);
        let mut trial = engine
            .begin_trial(Arc::clone(&parent), Some(AUTHOR), 10)
            .unwrap();
        let precheck = engine.precheck_tx(&tx, 1);
        let trial_result = trial.try_tx(&tx).unwrap();
        let block_result = engine.execute_block(Arc::clone(&parent), &block, &engine.cap_strict());
        if accepted {
            assert!(precheck.is_ok());
            assert_matches!(trial_result, TrialOutcome::Applied(_));
            assert!(block_result.is_ok());
        } else {
            let TrialOutcome::Rejected(trial_error) = trial_result else {
                panic!("trial accepted a fee above the cap");
            };
            let (chain_id, genesis_hash) = engine.identity();
            let coverage =
                TrustedLinearSource::covering(chain_id, genesis_hash, 1, [block.hash()].into())
                    .unwrap();
            let cap = engine
                .cap_trusted(TrustCred::LinearSource(coverage))
                .unwrap();
            let sync_result = engine.execute_block(Arc::clone(&parent), &block, &cap);
            for error in [
                precheck.unwrap_err(),
                trial_error,
                block_result.err().unwrap(),
                sync_result.err().unwrap(),
            ] {
                assert!(error.msg.contains("exceeds max 2 zhu"), "{error}");
            }
        }
    }
}

#[test]
fn only_funded_type3_transactions_can_charge_gas() {
    let account = Account::create_by_password("transaction gas initialization").unwrap();
    let main = Address::from(*account.address());
    let mut config = TestKit::new(main);
    config.protocol.type1_deprecated_after_height = 10;
    let engine = Engine::open(config, receipt_storage()).unwrap();
    let parent = engine.durable_snapshot();
    for (ty, gas_max) in [
        (TX_TYPE_1, 0),
        (TX_TYPE_2, 0),
        (TX_TYPE_1, 1),
        (TX_TYPE_2, 1),
        (TX_TYPE_3, 0),
        (TX_TYPE_3, 1),
    ] {
        let mut builder = TxBuilder::standard_by(ty, main, Amount::mei(1), 10).unwrap();
        builder.set_gas_max(gas_max).unwrap();
        builder.push_action(Probe {
            id: Uint1::from(CHECK_GAS_LIMIT),
            charge: Uint1::from(0),
        }).unwrap();
        builder.fill_sign_account(&account).unwrap();
        let tx = builder.finalize();
        let candidate = block(1, parent.bind().block_hash, [tx.clone()]);
        let mut trial = engine.begin_trial(parent.clone(), Some(AUTHOR), 10).unwrap();
        let result = trial.try_tx(&tx).unwrap();
        let strict = engine.execute_block(parent.clone(), &candidate, &engine.cap_strict());
        if gas_max == 0 || ty != TX_TYPE_3 {
            let expected = if gas_max == 0 {
                "gas not initialized"
            } else {
                "gas_max must be zero"
            };
            assert_matches!(result, TrialOutcome::Rejected(e) if e.msg.contains(expected));
            let error = strict.err().unwrap();
            assert!(error.msg.contains(expected), "{error}");

            // Trusted sync skips the wire check but cannot grant a gas budget.
            let (chain_id, genesis_hash) = engine.identity();
            let coverage = TrustedLinearSource::covering(
                chain_id, genesis_hash, 1, [candidate.hash()].into(),
            ).unwrap();
            let cap = engine.cap_trusted(TrustCred::LinearSource(coverage)).unwrap();
            let sync = engine.execute_block(parent.clone(), &candidate, &cap);
            let error = sync.err().unwrap();
            assert!(error.msg.contains("gas not initialized"), "{error}");
        } else {
            assert_matches!(result, TrialOutcome::Applied(out) if out.gas_used == 21);
            let product = strict.unwrap();
            let receipts = block_receipts(&product, &candidate);
            assert_eq!(receipts[0].gas_used, 0);
            assert_eq!(receipts[1].gas_used, 21);
        }
    }
}

#[test]
fn nonmonotonic_gas_table_uses_same_cap_in_raw_trial_and_block() {
    let account = Account::create_by_password("nonmonotonic gas table").unwrap();
    let mut config = TestKit::new(Address::from(*account.address()));
    config.protocol.gas_budget_lookup[99] = 20;
    config.protocol.gas_budget_lookup[70] = 100;
    config.protocol.gas_budget_lookup[200] = 3;
    let engine = Engine::open(config, receipt_storage()).unwrap();
    let parent = engine.durable_snapshot();
    // Byte 70 exercises the decoded cap, and byte 200 exercises the index cap.
    for byte in [70, 200] {
        let tx = signed_tx_with_fee(&account, CHECK_GAS_LIMIT, 0, 10, true, Amount::mei(1), byte);
        let block = block(1, parent.bind().block_hash, [tx.clone()]);
        let trial = engine
            .begin_trial(Arc::clone(&parent), Some(AUTHOR), 10)
            .unwrap();
        let raw = trial
            .simulate_main(
                &tx,
                base::contract_vm::ContractMainCallLeg {
                    codeconf: 0,
                    codes: Vec::new(),
                },
                byte,
                None,
            )
            .unwrap();
        assert_eq!(raw.compute, 20);
        let mut trial = engine
            .begin_trial(Arc::clone(&parent), Some(AUTHOR), 10)
            .unwrap();
        let TrialOutcome::Rejected(trial_error) = trial.try_tx(&tx).unwrap() else {
            panic!("trial accepted a 21-gas charge on a 20-gas budget");
        };
        let block_error = engine
            .execute_block(Arc::clone(&parent), &block, &engine.cap_strict())
            .err()
            .unwrap();
        assert!(trial_error.msg.contains("gas"), "{trial_error}");
        assert!(block_error.msg.contains(&trial_error.msg), "{block_error}");
    }
}

#[test]
fn sealed_trial_and_block_execution_do_not_reencode_actions_for_digests() {
    let account = Account::create_by_password("cached digest main signer").unwrap();
    let other = Account::create_by_password("cached digest second signer").unwrap();
    let main = Address::from(*account.address());
    let second = Address::from(*other.address());
    let engine = Engine::open(TestKit::new(main), receipt_storage()).unwrap();
    let parent = engine.durable_snapshot();
    let mut builder = TxBuilder::standard_by(TX_TYPE_2, main, Amount::mei(1), 10).unwrap();
    builder
        .set_addrlist(AddrOrList::from_list(vec![main, second]).unwrap())
        .unwrap();
    builder
        .push_action(Probe {
            id: Uint1::from(CHECK_SIGNERS),
            charge: Uint1::from(0),
        })
        .unwrap();
    builder.fill_sign_account(&account).unwrap();
    builder.fill_sign_account(&other).unwrap();
    let tx = builder.finalize();
    let block = block(1, parent.bind().block_hash, [tx.clone()]);
    assert!(ACTION_ENCODES.replace(0) > 0);

    let mut trial = engine
        .begin_trial(Arc::clone(&parent), Some(AUTHOR), 10)
        .unwrap();
    let TrialOutcome::Applied(trial_outcome) = trial.try_tx(&tx).unwrap() else {
        panic!("trial must verify both signers and apply the transaction");
    };
    assert_eq!(ACTION_ENCODES.replace(0), 0, "trial encoded an action");
    drop(trial);

    let strict = engine
        .execute_block(Arc::clone(&parent), &block, &engine.cap_strict())
        .unwrap();
    assert_eq!(ACTION_ENCODES.replace(0), 0, "strict block encoded an action");
    assert_eq!(block.block().txs[1].hash(), tx.hash());
    let receipt = &block_receipts(&strict, &block)[1];
    assert!(receipt.logs().eq(&trial_outcome.logs));

    let (chain_id, genesis_hash) = engine.identity();
    let coverage = TrustedLinearSource::covering(chain_id, genesis_hash, 1, [block.hash()].into())
        .unwrap();
    let cap = engine.cap_trusted(TrustCred::LinearSource(coverage)).unwrap();
    let sync = engine.execute_block(parent, &block, &cap).unwrap();
    assert_eq!(ACTION_ENCODES.get(), 0, "trusted block encoded an action");
    let receipt = &block_receipts(&sync, &block)[1];
    assert!(receipt.logs().eq(&trial_outcome.logs));
    assert_eq!(sync.snapshot.id(), strict.snapshot.id());
}

#[test]
fn successful_transactions_accumulate_and_failed_writes_do_not_leak() {
    let account = Account::create_by_password("execution trial test").unwrap();
    let engine = Engine::open(
        TestKit::new(Address::from(*account.address())),
        receipt_storage(),
    )
    .unwrap();
    let parent = engine.durable_snapshot();
    let mut trial = engine
        .begin_trial(Arc::clone(&parent), Some(AUTHOR), 10)
        .unwrap();
    assert_eq!(trial.height(), 1);

    let unsigned = signed_tx(&account, 1, 3, 10, false);
    assert_matches!(
        trial.try_tx(&unsigned).unwrap(),
        TrialOutcome::Rejected(error) if error.msg.contains("signature"),
    );
    let future = signed_tx(&account, 1, 3, 11, true);
    assert_matches!(
        trial.try_tx(&future).unwrap(),
        TrialOutcome::Rejected(error) if error.msg.contains("future"),
    );

    let first = signed_tx(&account, 1, 3, 10, true);
    let failed = signed_tx(&account, 2, 7, 10, true);
    let third = signed_tx(&account, 3, 7, 10, true);
    let TrialOutcome::Applied(first_out) = trial.try_tx(&first).unwrap() else {
        panic!("first transaction should execute");
    };
    assert_matches!(
        trial.try_tx(&first).unwrap(),
        TrialOutcome::Rejected(error) if error.msg.contains("already exists"),
    );
    assert_matches!(
        trial.try_tx(&failed).unwrap(),
        TrialOutcome::Rejected(error) if error.is_revert(),
    );
    let TrialOutcome::Applied(third_out) = trial.try_tx(&third).unwrap() else {
        panic!("failed transaction must leave room for the next candidate");
    };
    let extra = signed_tx(&account, 5, 1, 10, true);
    assert_matches!(
        trial.try_tx(&extra).unwrap(),
        TrialOutcome::Rejected(error) if !error.is_fatal() && error.msg.contains("quota exhausted"),
    );
    let no_charge = signed_tx(&account, 5, 0, 10, true);
    assert_matches!(
        trial.try_tx(&no_charge).unwrap(),
        TrialOutcome::Applied(_),
    );
    drop(trial);

    let block = block(1, parent.bind().block_hash, [first, third]);
    let product = engine
        .execute_block(Arc::clone(&parent), &block, &engine.cap_strict())
        .unwrap();
    for (outcome, receipt) in [first_out, third_out]
        .into_iter()
        .zip(&block_receipts(&product, &block)[1..])
    {
        assert_eq!(outcome.gas_used, 0);
        assert_eq!(outcome.gas_used, receipt.gas_used);
        assert!(receipt.logs().eq(&outcome.logs));
    }
    assert_eq!(product.snapshot.get(&[0xf0, 1]).unwrap(), Some(vec![1]));
    assert_eq!(product.snapshot.get(&[0xf0, 3]).unwrap(), Some(vec![1]));
    assert!(product
        .snapshot
        .get(&[KEY_CONTRACT_STORAGE_BUDGET])
        .unwrap()
        .is_some());
    for key in [
        &[0xf0, 1][..],
        &[0xf0, 2],
        &[0xf0, 3],
        BLOCK_BUDGET_START_KEY,
    ] {
        assert_eq!(parent.get(key).unwrap(), None);
    }
    assert_eq!(engine.durable_snapshot().id(), parent.id());
}

#[test]
fn fatal_execution_invalidates_the_trial() {
    let account = Account::create_by_password("execution trial fatal test").unwrap();
    let engine = Engine::open(
        TestKit::new(Address::from(*account.address())),
        MemStorage::new(),
    )
    .unwrap();
    let parent = engine.durable_snapshot();
    let fatal = signed_tx(&account, 4, 1, 10, true);
    let regular = signed_tx(&account, 1, 10, 10, true);
    let mut trial = engine
        .begin_trial(Arc::clone(&parent), Some(AUTHOR), 10)
        .unwrap();
    assert_matches!(trial.try_tx(&fatal), Err(error) if error.is_fatal());
    assert_matches!(
        trial.try_tx(&regular),
        Err(error) if error.is(engine::codes::TRIAL_UNAVAILABLE)
    );

    let mut new_trial = engine
        .begin_trial(Arc::clone(&parent), Some(AUTHOR), 10)
        .unwrap();
    assert_matches!(
        new_trial.try_tx(&regular),
        Ok(TrialOutcome::Applied(_))
    );
    assert_eq!(parent.get(&[0xf0, 4]).unwrap(), None);
}

#[test]
fn budget_invariants_are_fatal_at_block_start_and_settlement() {
    let account = Account::create_by_password("execution budget invariant test").unwrap();
    let engine = Engine::open(
        TestKit::new(Address::from(*account.address())),
        MemStorage::new(),
    )
    .unwrap();
    let parent = engine.durable_snapshot();
    let assert_budget_fatal = |error: sys::Error, diagnostic: &str| {
        assert!(error.is_fatal(), "{error:?}");
        assert!(error.is(sys::codes::STATE_DECODE_FAILED), "{error:?}");
        assert!(error.is(engine::codes::BUDGET_INVARIANT), "{error:?}");
        assert!(error.msg.contains(diagnostic), "{error:?}");
    };

    // A structurally valid record with an unsupported version is fatal at block start.
    let mut corrupt = parent.fork();
    corrupt.set(
        &[KEY_CONTRACT_STORAGE_BUDGET],
        ContractStorageBudget::default().encode(),
    );
    let (corrupt, _) = corrupt.freeze().unwrap();
    let Err(error) = engine.begin_trial(Arc::clone(&corrupt), Some(AUTHOR), 10) else {
        panic!("trial started with an unsupported budget record");
    };
    assert_budget_fatal(error, "unsupported budget state version");
    let cap = engine.cap_strict();
    let empty = block(1, parent.bind().block_hash, []);
    let Err(error) = engine.execute_block(corrupt, &empty, &cap) else {
        panic!("block executed with an unsupported budget record");
    };
    assert_budget_fatal(error, "unsupported budget state version");

    // The test action deletes a transient key after the last valid budget read.
    let broken = signed_tx(&account, 6, 1, 10, true);
    let candidate = block(1, parent.bind().block_hash, [broken]);
    let Err(error) = engine.execute_block(Arc::clone(&parent), &candidate, &cap) else {
        panic!("block settled without the budget usage key");
    };
    assert_budget_fatal(error, "budget used key missing");
    assert_eq!(engine.durable_snapshot().id(), parent.id());
}
