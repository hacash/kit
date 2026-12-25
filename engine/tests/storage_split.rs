use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use base::types::BlockHeader;
use engine::codes;
use engine::state::{FrozenDelta, StateSnapshot, VersionStep};
use engine::storage::{
    BlockDB, CommitMeta, DBRead, DBWrite, KvBlockDB, SplitStorage, StateDB, Storage, StorageBatch,
};
use field::Hash;
use sys::{errc, Rerr, Ret};

const GENESIS: Hash = Hash::from([0; 32]);
const ONE: Hash = Hash::from([1; 32]);
const SIDE: Hash = Hash::from([2; 32]);

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone, Copy, Default)]
enum Fault {
    #[default]
    None,
    BeforeWrite,
    AfterWrite,
    AfterWriteBeforeSnapshot,
}

#[derive(Default)]
struct KVInner {
    rows: Arc<Rows>,
    writes: usize,
    fault: Fault,
    snapshot_fault: bool,
    scan_fault: bool,
}

#[derive(Clone, Default)]
struct TestKV(Arc<Mutex<KVInner>>);

struct TestRead {
    rows: Arc<Rows>,
    scan_fault: bool,
}

fn fault() -> sys::Error {
    errc(sys::codes::STORAGE_READ_FAILED, "injected database fault")
}

impl DBRead for TestRead {
    fn get(&self, key: &[u8]) -> Ret<Option<Vec<u8>>> {
        Ok(self.rows.get(key).cloned())
    }

    fn scan_prefix(&self, prefix: &[u8], visit: &mut dyn FnMut(&[u8], &[u8])) -> Rerr {
        for (key, value) in self.rows.iter().filter(|(key, _)| key.starts_with(prefix)) {
            visit(key, value);
            if self.scan_fault {
                return Err(fault());
            }
        }
        Ok(())
    }
}

impl StateDB for TestKV {
    fn snapshot(&self) -> Ret<Arc<dyn DBRead>> {
        let mut inner = self.0.lock().unwrap();
        if std::mem::take(&mut inner.snapshot_fault) {
            return Err(fault());
        }
        Ok(Arc::new(TestRead {
            rows: Arc::clone(&inner.rows),
            scan_fault: inner.scan_fault,
        }))
    }

    fn write_sync(&self, writes: &[DBWrite<'_>]) -> Rerr {
        let mut inner = self.0.lock().unwrap();
        let injection = std::mem::take(&mut inner.fault);
        if matches!(injection, Fault::BeforeWrite) {
            return Err(fault());
        }
        inner.writes += 1;
        let rows = Arc::make_mut(&mut inner.rows);
        for write in writes {
            if let Some(value) = write.value {
                rows.insert(write.key.to_vec(), value.to_vec());
            } else {
                rows.remove(write.key);
            }
        }
        if matches!(injection, Fault::AfterWrite) {
            return Err(fault());
        }
        inner.snapshot_fault = matches!(injection, Fault::AfterWriteBeforeSnapshot);
        Ok(())
    }
}

type BodyRows = BTreeMap<Hash, (u64, Vec<u8>)>;

/// A replacement block backend independent of StateDB and its encoding.
#[derive(Clone, Default)]
struct TestBlocks(Arc<Mutex<BodyRows>>);

impl BlockDB for TestBlocks {
    fn get(&self, hash: &Hash) -> Ret<Option<(u64, Vec<u8>)>> {
        Ok(self.0.lock().unwrap().get(hash).cloned())
    }

    fn is_empty(&self) -> Ret<bool> {
        Ok(self.0.lock().unwrap().is_empty())
    }

    fn write_sync(&self, bodies: &[(u64, Hash, &[u8])]) -> Rerr {
        let mut rows = self.0.lock().unwrap();
        let mut next = rows.clone();
        for &(height, hash, raw) in bodies {
            if let Some((old_height, old_raw)) = next.get(&hash) {
                if *old_height != height || old_raw != raw {
                    return Err(errc(codes::STORAGE_CORRUPT, "conflicting test block"));
                }
            } else {
                next.insert(hash, (height, raw.to_vec()));
            }
        }
        *rows = next;
        Ok(())
    }
}

fn open(blocks: &TestKV, state: &TestKV) -> Ret<Arc<SplitStorage>> {
    SplitStorage::open(
        Box::new(KvBlockDB::new(Box::new(blocks.clone()))),
        Box::new(state.clone()),
    )
}

fn initialize(store: &SplitStorage) -> Arc<dyn StateSnapshot> {
    store
        .initialize(
            vec![
                (b"b".to_vec(), b"old".to_vec()),
                (b"d".to_vec(), b"deleted".to_vec()),
            ],
            CommitMeta {
                height: 0,
                hash: GENESIS,
                marker: vec![],
            },
            vec![(b"b".to_vec(), b"meta-old".to_vec())],
        )
        .unwrap()
}

fn body(height: u64, prev_hash: Hash, nonce: u32) -> Vec<u8> {
    BlockHeader {
        height,
        prev_hash,
        nonce,
        ..BlockHeader::default()
    }
    .encode_intro()
    .to_vec()
}

fn batch(base: &dyn StateSnapshot) -> StorageBatch {
    let delta = FrozenDelta::from_changes(BTreeMap::from([
        (b"b".to_vec(), Some(b"new".to_vec())),
        (b"d".to_vec(), None),
    ]));
    StorageBatch {
        steps: vec![VersionStep::new(base.id(), ONE, Arc::new(delta))],
        bodies: vec![(1, ONE, body(1, GENESIS, 0)), (2, SIDE, body(2, ONE, 0))],
        meta_puts: vec![(b"b".to_vec(), b"meta-new".to_vec())],
        meta_dels: vec![],
        state_marker: Some(CommitMeta {
            height: 1,
            hash: ONE,
            marker: vec![],
        }),
    }
}

fn metadata_only() -> StorageBatch {
    StorageBatch {
        steps: vec![],
        bodies: vec![],
        meta_puts: vec![(b"b".to_vec(), b"meta-only".to_vec())],
        meta_dels: vec![],
        state_marker: None,
    }
}

#[test]
fn shared_bodies_preserve_wire_headers_and_canonical_index() {
    let blocks = TestKV::default();
    let state = TestKV::default();
    let storage = open(&blocks, &state).unwrap();
    let base = initialize(&storage);
    storage
        .commit_batch_shared(base.as_ref(), batch(base.as_ref()).into())
        .unwrap();
    let stable = body(1, GENESIS, 0);
    let block_db = KvBlockDB::new(Box::new(blocks.clone()));
    assert_eq!(block_db.get(&ONE).unwrap().unwrap(), (1, stable.clone()));
    assert_eq!(block_db.canonical_hash(1).unwrap(), Some(ONE));
    assert_eq!(block_db.canonical_tip().unwrap(), Some(1));
    assert_eq!(block_db.canonical_hash(2).unwrap(), None);
    assert_eq!(
        storage.read_body_shared(&ONE).unwrap().unwrap().as_ref(),
        stable.as_slice()
    );
    drop(storage);
    let reopened = open(&blocks, &state).unwrap();
    assert_eq!(reopened.read_body(&ONE).unwrap().unwrap(), stable);
}

#[test]
fn third_party_backends_pin_old_state_metadata_and_ordered_overlay() {
    let state = TestKV::default();
    let blocks = TestBlocks::default();
    let store = SplitStorage::open(Box::new(blocks.clone()), Box::new(state.clone())).unwrap();
    let old = initialize(&store);
    let mut overlay = old.fork();
    overlay.set(b"a", b"first".to_vec());
    overlay.del(b"b");
    overlay.set(b"c", b"middle".to_vec());
    overlay.set(b"e", b"last".to_vec());
    let (overlay, _) = overlay.freeze().unwrap();

    let stable = store
        .commit_batch(old.as_ref(), batch(old.as_ref()))
        .unwrap();
    let newer = store
        .commit_batch(stable.as_ref(), metadata_only())
        .unwrap();
    assert_eq!(stable.id(), newer.id());
    assert_eq!(newer.checkpoint_record().generation(), 2);
    let err = store
        .commit_batch(stable.as_ref(), metadata_only())
        .err()
        .unwrap();
    assert!(err.is(codes::COMMIT_BASE_STALE));
    assert_eq!(old.get(b"b").unwrap().as_deref(), Some(&b"old"[..]));
    assert_eq!(stable.get(b"b").unwrap().as_deref(), Some(&b"new"[..]));
    assert_eq!(stable.get(b"d").unwrap(), None);
    assert_eq!(
        store
            .read_meta_at(overlay.as_ref(), b"b")
            .unwrap()
            .as_deref(),
        Some(&b"meta-old"[..])
    );
    assert_eq!(
        store
            .read_meta_at(stable.as_ref(), b"b")
            .unwrap()
            .as_deref(),
        Some(&b"meta-new"[..])
    );
    assert_eq!(
        store.read_meta(b"b").unwrap().as_deref(),
        Some(&b"meta-only"[..])
    );

    let mut rows = Vec::new();
    store
        .scan_state(overlay.as_ref(), &mut |key, value| {
            rows.push((key.to_vec(), value.to_vec()))
        })
        .unwrap();
    assert_eq!(
        rows,
        [
            (b"a".to_vec(), b"first".to_vec()),
            (b"c".to_vec(), b"middle".to_vec()),
            (b"d".to_vec(), b"deleted".to_vec()),
            (b"e".to_vec(), b"last".to_vec()),
        ]
    );
    assert_eq!(blocks.get(&SIDE).unwrap().unwrap(), (2, body(2, ONE, 0)));
    let reopened = SplitStorage::open(Box::new(blocks), Box::new(state)).unwrap();
    assert_eq!(reopened.checkpoint(), newer.checkpoint_record());
}

#[test]
fn ambiguous_syncs_freeze_until_reconciliation() {
    for (block_fault, state_fault, block_written, next_height, stage) in [
        (Fault::BeforeWrite, Fault::None, false, 0, "block database sync"),
        (Fault::AfterWrite, Fault::None, true, 0, "block database sync"),
        (Fault::None, Fault::BeforeWrite, true, 0, "state database publish"),
        (Fault::None, Fault::AfterWrite, true, 1, "state database publish"),
        (Fault::None, Fault::AfterWriteBeforeSnapshot, true, 1, "state database publish"),
    ] {
        let state = TestKV::default();
        let blocks = TestKV::default();
        let store = open(&blocks, &state).unwrap();
        let old = initialize(&store);
        state.0.lock().unwrap().fault = state_fault;
        blocks.0.lock().unwrap().fault = block_fault;
        let err = store
            .commit_batch(old.as_ref(), batch(old.as_ref()))
            .err()
            .unwrap();
        assert!(err.is(codes::COMMIT_UNCERTAIN) && err.is_fatal(), "{err}");
        assert!(err.to_string().contains(stage), "{err}");
        assert_eq!(blocks.0.lock().unwrap().writes, usize::from(block_written));
        assert_eq!(store.read_body(&SIDE).unwrap().is_some(), block_written);
        assert_eq!(state.0.lock().unwrap().writes, 1 + next_height as usize);
        assert_eq!(store.checkpoint(), old.checkpoint_record());
        assert_eq!(
            store.read_meta(b"b").unwrap().as_deref(),
            Some(&b"meta-old"[..])
        );
        assert!(store
            .put_body(2, &SIDE, body(2, ONE, 0))
            .unwrap_err()
            .is(codes::COMMIT_UNCERTAIN));
        let err = store
            .commit_batch(old.as_ref(), metadata_only())
            .err()
            .unwrap();
        assert!(err.is(codes::COMMIT_UNCERTAIN));
        drop(store);

        let reopened = open(&blocks, &state).unwrap();
        let durable = reopened.durable_snapshot();
        assert_eq!(durable.bind().height, next_height);
        if next_height == 0 {
            reopened
                .commit_batch(durable.as_ref(), batch(durable.as_ref()))
                .unwrap();
        }
        assert_eq!(
            blocks.0.lock().unwrap().writes,
            1,
            "retry reuses durable body batch"
        );
        assert_eq!(
            reopened.read_body(&SIDE).unwrap(),
            Some(body(2, ONE, 0))
        );
    }
}

#[test]
fn invalid_block_and_state_records_do_not_publish_or_initialize() {
    let state = TestKV::default();
    let blocks = TestKV::default();
    let store = open(&blocks, &state).unwrap();
    let old = initialize(&store);
    let mut invalid = batch(old.as_ref());
    invalid.bodies.push((1, ONE, body(1, GENESIS, 1)));
    let err = store.commit_batch(old.as_ref(), invalid).err().unwrap();
    assert!(err.is(codes::STORAGE_CORRUPT));
    assert_eq!(store.read_body(&ONE).unwrap(), None);
    assert_eq!(store.checkpoint(), old.checkpoint_record());
    store
        .commit_batch(old.as_ref(), batch(old.as_ref()))
        .unwrap();
    assert!(store
        .put_body(2, &ONE, body(2, ONE, 0))
        .unwrap_err()
        .is(codes::STORAGE_CORRUPT));
    drop(store);
    let fresh_state = open(&blocks, &TestKV::default()).unwrap();
    assert_eq!(fresh_state.read_body(&ONE).unwrap(), Some(body(1, GENESIS, 0)));
    assert_eq!(fresh_state.checkpoint().height(), 0);
    assert!(open(&TestKV::default(), &state)
        .err()
        .unwrap()
        .is(codes::STORAGE_CORRUPT));

    for (key, expected) in [
        (b"\x02orphan".as_slice(), "missing split-state manifest"),
        (b"\0split".as_slice(), "unrecognized split-state manifest format"),
    ] {
        let orphan = TestKV::default();
        orphan
            .write_sync(&[DBWrite {
                key,
                value: Some(b"truncated"),
            }])
            .unwrap();
        let err = open(&TestKV::default(), &orphan).err().unwrap();
        assert!(err.is(codes::STATE_CORRUPT), "{err}");
        assert!(err.to_string().contains(expected), "{err}");
    }
}

#[test]
fn scan_propagates_a_driver_error_without_visiting_remaining_overlay_rows() {
    let state = TestKV::default();
    let blocks = TestKV::default();
    initialize(&open(&blocks, &state).unwrap());
    state.0.lock().unwrap().scan_fault = true;
    let store = open(&blocks, &state).unwrap();
    let mut overlay = store.durable_snapshot().fork();
    overlay.set(b"zz", vec![0]);
    let (overlay, _) = overlay.freeze().unwrap();
    let mut keys = Vec::new();
    let err = store
        .scan_state(overlay.as_ref(), &mut |key, _| keys.push(key.to_vec()))
        .unwrap_err();
    assert!(err.is(sys::codes::STORAGE_READ_FAILED));
    assert_eq!(keys, [b"b".to_vec()]);
}
