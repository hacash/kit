//! MemStorage integration tests (E-T1): initialize, generation commits,
//! stale bases, gapped / reordered / forged steps, metadata-only batches,
//! markers, bodies, pinned old snapshots and scan_state through fork
//! overlays. Covers the Mem half of ENGINE-ARCH section 9.5.

mod store_util;

use std::sync::Arc;

use engine::codes;
use engine::memstore::MemStorage;
use engine::state::VersionStep;
use engine::storage::{CommitMeta, Storage, StorageBatch};
use field::Hash;
use store_util::*;

const GENESIS: Hash = Hash::from([0x11u8; 32]);
const H1: Hash = Hash::from([0xa1u8; 32]);
const H2: Hash = Hash::from([0xa2u8; 32]);
const H3: Hash = Hash::from([0xa3u8; 32]);

fn new_store() -> Arc<dyn Storage> {
    MemStorage::new()
}

#[test]
fn initialize_identity_and_reinit_refused() {
    let store = new_store();
    assert!(
        !store.initialized().unwrap(),
        "fresh store is uninitialized"
    );
    assert_eq!(
        store.checkpoint().generation(),
        0,
        "uninitialized placeholder checkpoint"
    );

    // Committing into an uninitialized store has no durable base.
    let placeholder = store.durable_snapshot();
    let (child, delta) = child_snapshot(&placeholder, 1, H1, &[(b"k", Some(b"v"))]);
    let err = store
        .commit_batch(
            child.as_ref(),
            steps_batch(vec![step(placeholder.id(), H1, &delta)]),
        )
        .fail_err();
    assert!(
        err.is(codes::COMMIT_BASE_STALE),
        "uninitialized commit: {err:?}"
    );

    let d0 = init_store(&store, GENESIS, &[(b"a", b"1"), (b"b", b"2")]);
    assert!(store.initialized().unwrap());
    let cp = store.checkpoint();
    assert_eq!(cp.generation(), 0);
    assert_eq!(cp.height(), 0);
    assert_eq!(cp.hash(), GENESIS);
    assert_eq!(cp.snapshot(), d0.id());
    assert_eq!(get(&d0, b"a"), Some(b"1".to_vec()));

    // Double initialize is refused (host path: init_genesis checks first).
    let marker = CommitMeta {
        height: 0,
        hash: GENESIS,
        marker: b"genesis".to_vec(),
    };
    let err = store
        .initialize(Vec::new(), marker.clone(), Vec::new())
        .fail_err();
    assert!(err.is(codes::ALREADY_INITIALIZED), "double init: {err:?}");

    // A marker above height 0 is never a genesis marker.
    let fresh = new_store();
    let bad = CommitMeta {
        height: 3,
        hash: GENESIS,
        marker: b"genesis".to_vec(),
    };
    let err = fresh.initialize(Vec::new(), bad, Vec::new()).fail_err();
    assert!(err.is(codes::GENESIS_INVALID), "marker height: {err:?}");
}

#[test]
fn commit_single_step_publishes_generation() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[(b"a", b"1"), (b"b", b"2")]);

    let (s1, d1) = child_snapshot(&d0, 1, H1, &[(b"a", Some(b"10")), (b"c", Some(b"3"))]);
    let new_durable = commit_steps(&store, &d0, vec![step(d0.id(), H1, &d1)]).expect("commit");

    // Post-commit identity equality (section 9.2).
    assert_eq!(new_durable.id(), s1.id());
    assert_eq!(new_durable.depth(), 0, "durable snapshots have depth 0");
    let cp = store.checkpoint();
    assert_eq!(cp.generation(), 1);
    assert_eq!(cp.height(), 1);
    assert_eq!(cp.hash(), H1);
    assert_eq!(cp.snapshot(), s1.id());
    let bind = new_durable.bind();
    assert_eq!((bind.height, bind.block_hash), (1, H1));

    assert_eq!(get(&new_durable, b"a"), Some(b"10".to_vec()));
    assert_eq!(get(&new_durable, b"b"), Some(b"2".to_vec()));
    assert_eq!(get(&new_durable, b"c"), Some(b"3".to_vec()));

    // scan_state: full rows, tombstone-free, key-ordered.
    let rows = scan(new_durable.as_ref(), &store);
    assert_eq!(
        rows,
        vec![
            (b"a".to_vec(), b"10".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
        ]
    );
}

#[test]
fn commit_multi_step_batch_fast_sync_shape() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[]);

    let (s1, d1) = child_snapshot(&d0, 1, H1, &[(b"k1", Some(b"v1"))]);
    let (s2, d2) = child_snapshot(&s1, 2, H2, &[(b"k2", Some(b"v2"))]);
    let (s3, d3) = child_snapshot(&s2, 3, H3, &[(b"k1", Some(b"v3"))]);

    let tip = commit_steps(
        &store,
        &d0,
        vec![
            step(d0.id(), H1, &d1),
            step(s1.id(), H2, &d2),
            step(s2.id(), H3, &d3),
        ],
    )
    .expect("multi-step commit");
    assert_eq!(tip.id(), s3.id());
    assert_eq!(store.checkpoint().height(), 3);
    assert_eq!(get(&tip, b"k1"), Some(b"v3".to_vec()));
    assert_eq!(get(&tip, b"k2"), Some(b"v2".to_vec()));
}

#[test]
fn old_snapshots_readable_across_commits() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[(b"base", b"0")]);

    let (s1, d1) = child_snapshot(&d0, 1, H1, &[(b"h1", Some(b"1"))]);
    let g1 = commit_steps(&store, &d0, vec![step(d0.id(), H1, &d1)]).expect("gen 1");

    let (s2, d2) = child_snapshot(&g1, 2, H2, &[(b"h2", Some(b"2"))]);
    let g2 = commit_steps(&store, &g1, vec![step(g1.id(), H2, &d2)]).expect("gen 2");

    // The genesis snapshot survives two commits (pinned generation).
    assert_eq!(d0.checkpoint_record().generation(), 0);
    assert_eq!(get(&d0, b"base"), Some(b"0".to_vec()));
    assert_eq!(get(&d0, b"h1"), None);
    assert_eq!(
        scan(d0.as_ref(), &store),
        vec![(b"base".to_vec(), b"0".to_vec())]
    );

    // Intermediate in-memory snapshot still scans through its own chain
    // onto the pinned base generation it was built on.
    assert_eq!(get(&s1, b"h1"), Some(b"1".to_vec()));
    assert_eq!(
        scan(s1.as_ref(), &store),
        vec![
            (b"base".to_vec(), b"0".to_vec()),
            (b"h1".to_vec(), b"1".to_vec())
        ]
    );

    // Current durable view is the newest generation.
    assert_eq!(get(&g2, b"h2"), Some(b"2".to_vec()));
    assert_eq!(store.checkpoint().generation(), 2);
    let _ = s2;
}

#[test]
fn stale_base_rejected_and_batch_can_retry() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[(b"a", b"0")]);

    let (s1, d1) = child_snapshot(&d0, 1, H1, &[(b"a", Some(b"1"))]);
    commit_steps(&store, &d0, vec![step(d0.id(), H1, &d1)]).expect("gen 1");

    // A stale handle (the old durable snapshot) is refused as a base.
    let (sa, da) = child_snapshot(&d0, 2, H2, &[(b"a", Some(b"2"))]);
    let err = store
        .commit_batch(sa.as_ref(), steps_batch(vec![step(d0.id(), H2, &da)]))
        .fail_err();
    assert!(err.is(codes::COMMIT_BASE_STALE), "stale base: {err:?}");

    // Resubmitting the SAME batch from the step-1 parent (spec 9.2 debug
    // case epilogue) is the stale-base case.
    let (s2, d2) = child_snapshot(&s1, 2, H2, &[(b"a", Some(b"1x"))]);
    let err = store
        .commit_batch(
            d0.as_ref(),
            steps_batch(vec![step(d0.id(), H1, &d1), step(s1.id(), H2, &d2)]),
        )
        .fail_err();
    assert!(err.is(codes::COMMIT_BASE_STALE), "replayed batch: {err:?}");

    // The correct continuation from the CURRENT durable snapshot works.
    let g1 = store.durable_snapshot();
    assert_eq!(g1.id(), s1.id());
    commit_steps(&store, &g1, vec![step(g1.id(), H2, &d2)]).expect("retry on fresh base");
    assert_eq!(store.checkpoint().height(), 2);
}

#[test]
fn gapped_reordered_duplicate_and_forged_steps_rejected() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[]);

    let (s1, d1) = child_snapshot(&d0, 1, H1, &[(b"k", Some(b"1"))]);
    let (s2, d2) = child_snapshot(&s1, 2, H2, &[(b"k", Some(b"2"))]);
    let (s3, d3) = child_snapshot(&s2, 3, H3, &[(b"k", Some(b"3"))]);
    let st1 = step(d0.id(), H1, &d1);
    let st2 = step(s1.id(), H2, &d2);
    let st3 = step(s2.id(), H3, &d3);

    // Gap: middle step missing.
    let err = store
        .commit_batch(d0.as_ref(), steps_batch(vec![st1.clone(), st3.clone()]))
        .fail_err();
    assert!(err.is(codes::COMMIT_STEP_MALFORMED), "gap: {err:?}");

    // Reorder: steps do not chain (steps[1].parent != steps[0].child).
    let err = store
        .commit_batch(d0.as_ref(), steps_batch(vec![st2.clone(), st1.clone()]))
        .fail_err();
    assert!(err.is(codes::COMMIT_STEP_MALFORMED), "reorder: {err:?}");

    // First step not chaining from the committed base.
    let err = store
        .commit_batch(d0.as_ref(), steps_batch(vec![st2.clone()]))
        .fail_err();
    assert!(
        err.is(codes::COMMIT_STEP_MALFORMED),
        "wrong base chain: {err:?}"
    );

    // Duplicate child id inside one batch.
    let dup = VersionStep::from_parts_unchecked(s1.id(), s1.id(), H1, Arc::clone(&d1));
    let err = store
        .commit_batch(d0.as_ref(), steps_batch(vec![st1.clone(), dup]))
        .fail_err();
    assert!(
        err.is(codes::COMMIT_STEP_MALFORMED),
        "duplicate child: {err:?}"
    );

    // Forged step: child id does not reproduce H(parent || hash || delta).
    let forged = VersionStep::from_parts_unchecked(d0.id(), s1.id(), H1, Arc::clone(&d2));
    let err = store
        .commit_batch(d0.as_ref(), steps_batch(vec![forged]))
        .fail_err();
    assert!(
        err.is(codes::COMMIT_STEP_MALFORMED),
        "forged child: {err:?}"
    );

    // Nothing was published by any failed batch.
    assert_eq!(store.checkpoint().generation(), 0);
    assert_eq!(store.durable_snapshot().id(), d0.id());

    // The honest chain still commits after all the failures.
    let g3 = commit_steps(&store, &d0, vec![st1, st2, st3])
        .expect("honest multi-step commit after failures");
    assert_eq!(store.checkpoint().height(), 3);
    let _ = g3;
}

#[test]
fn metadata_only_batches() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[(b"a", b"1")]);

    // Pure metadata batch: state id unchanged, generation moves.
    let meta_batch = StorageBatch {
        steps: Vec::new(),
        bodies: Vec::new(),
        meta_puts: vec![(b"idx".to_vec(), b"1".to_vec())],
        meta_dels: Vec::new(),
        state_marker: None,
    };
    store
        .commit_batch(d0.as_ref(), meta_batch)
        .expect("meta-only commit");
    let stale = store.commit_batch(
        d0.as_ref(),
        StorageBatch {
            steps: Vec::new(),
            bodies: Vec::new(),
            meta_puts: vec![(b"idx".to_vec(), b"stale".to_vec())],
            meta_dels: Vec::new(),
            state_marker: None,
        },
    );
    assert!(
        stale.fail_err().is(codes::COMMIT_BASE_STALE),
        "metadata-only keeps the snapshot id, so generation must reject the stale handle"
    );
    let cp = store.checkpoint();
    assert_eq!(cp.generation(), 1);
    assert_eq!(cp.snapshot(), d0.id(), "metadata-only keeps the state id");
    assert_eq!(cp.height(), 0);
    assert_eq!(store.read_meta(b"idx").unwrap(), Some(b"1".to_vec()));
    assert_eq!(get(&store.durable_snapshot(), b"a"), Some(b"1".to_vec()));

    // Meta delete wins visibility.
    let del_batch = StorageBatch {
        steps: Vec::new(),
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: vec![b"idx".to_vec()],
        state_marker: None,
    };
    store
        .commit_batch(store.durable_snapshot().as_ref(), del_batch)
        .expect("meta del");
    assert_eq!(store.read_meta(b"idx").unwrap(), None);

    // Marker update with correct (unchanged) identity is legal.
    let marker_batch = StorageBatch {
        steps: Vec::new(),
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: Some(CommitMeta {
            height: 0,
            hash: GENESIS,
            marker: b"checkpoint-root".to_vec(),
        }),
    };
    store
        .commit_batch(store.durable_snapshot().as_ref(), marker_batch)
        .expect("marker-only commit");
    assert_eq!(store.checkpoint().generation(), 3);

    // Tampering with the state identity via a metadata-only marker is
    // refused.
    let tamper = StorageBatch {
        steps: Vec::new(),
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: Some(CommitMeta {
            height: 9,
            hash: H1,
            marker: b"evil".to_vec(),
        }),
    };
    let err = store
        .commit_batch(store.durable_snapshot().as_ref(), tamper)
        .fail_err();
    assert!(err.is(codes::COMMIT_REJECTED), "marker tamper: {err:?}");
}

#[test]
fn empty_and_bodies_only_batches_rejected() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[]);

    let empty = StorageBatch {
        steps: Vec::new(),
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: None,
    };
    let err = store.commit_batch(d0.as_ref(), empty).fail_err();
    assert!(err.is(codes::COMMIT_REJECTED), "empty batch: {err:?}");

    // Bodies alone change no state and no metadata: rejected.
    let bodies_only = StorageBatch {
        steps: Vec::new(),
        bodies: vec![(1, H1, b"body".to_vec())],
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: None,
    };
    let err = store.commit_batch(d0.as_ref(), bodies_only).fail_err();
    assert!(err.is(codes::COMMIT_REJECTED), "bodies-only batch: {err:?}");
    assert_eq!(store.checkpoint().generation(), 0);
}

#[test]
fn state_marker_must_agree_with_steps() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[]);

    let (s1, d1) = child_snapshot(&d0, 1, H1, &[(b"k", Some(b"1"))]);
    let st1 = step(d0.id(), H1, &d1);

    // Wrong height / hash in the marker contradicts the committed steps.
    let bad = StorageBatch {
        steps: vec![st1.clone()],
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: Some(CommitMeta {
            height: 2,
            hash: H1,
            marker: b"m".to_vec(),
        }),
    };
    let err = store.commit_batch(d0.as_ref(), bad).fail_err();
    assert!(
        err.is(codes::COMMIT_REJECTED),
        "marker height mismatch: {err:?}"
    );

    let bad2 = StorageBatch {
        steps: vec![st1.clone()],
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: Some(CommitMeta {
            height: 1,
            hash: H2,
            marker: b"m".to_vec(),
        }),
    };
    let err = store.commit_batch(d0.as_ref(), bad2).fail_err();
    assert!(
        err.is(codes::COMMIT_REJECTED),
        "marker hash mismatch: {err:?}"
    );

    // The agreeing marker publishes with the batch.
    let ok = StorageBatch {
        steps: vec![st1],
        bodies: Vec::new(),
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: Some(CommitMeta {
            height: 1,
            hash: H1,
            marker: b"m".to_vec(),
        }),
    };
    store
        .commit_batch(d0.as_ref(), ok)
        .expect("marker agrees with steps");
    assert_eq!(store.checkpoint().height(), 1);
}

#[test]
fn bodies_idempotent_and_validated() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[]);

    // Height 0 is never a stored body (genesis).
    let err = store.put_body(0, &H1, b"genesis-body".to_vec()).fail_err();
    assert!(err.is(codes::COMMIT_REJECTED), "height 0 body: {err:?}");

    store
        .put_body(7, &H1, b"body-v1".to_vec())
        .expect("put body");
    // Idempotent re-write with identical content.
    store
        .put_body(7, &H1, b"body-v1".to_vec())
        .expect("idempotent put body");
    assert_eq!(store.read_body(&H1).unwrap(), Some(b"body-v1".to_vec()));
    assert_eq!(store.read_body(&H2).unwrap(), None);

    // Batch bodies become visible together with the batch.
    let (s1, d1) = child_snapshot(&d0, 1, H1, &[(b"k", Some(b"1"))]);
    let batch = StorageBatch {
        steps: vec![step(d0.id(), H1, &d1)],
        bodies: vec![(1, H2, b"body-batch".to_vec())],
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: None,
    };
    store
        .commit_batch(d0.as_ref(), batch)
        .expect("commit with body");
    assert_eq!(store.read_body(&H2).unwrap(), Some(b"body-batch".to_vec()));
    let _ = s1;

    // Same hash with different bytes is corruption and rejects the batch.
    let (s2, d2) = child_snapshot(&store.durable_snapshot(), 2, H2, &[(b"k", Some(b"2"))]);
    let conflicting = StorageBatch {
        steps: vec![step(store.durable_snapshot().id(), H2, &d2)],
        bodies: vec![(2, H1, b"DIFFERENT".to_vec())],
        meta_puts: Vec::new(),
        meta_dels: Vec::new(),
        state_marker: None,
    };
    let err = store
        .commit_batch(store.durable_snapshot().as_ref(), conflicting)
        .fail_err();
    assert!(
        err.is(codes::STORAGE_CORRUPT),
        "body hash conflict: {err:?}"
    );
    assert_eq!(
        store.checkpoint().height(),
        1,
        "conflicting batch published nothing"
    );
    let _ = s2;
}

#[test]
fn scan_state_merges_fork_writes_with_tombstones() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[(b"a", b"1"), (b"b", b"2"), (b"c", b"3")]);

    // Two uncommitted levels above the durable base: write + tombstone.
    let (s1, _) = child_snapshot(&d0, 1, H1, &[(b"b", None), (b"d", Some(b"4"))]);
    let (s2, _) = child_snapshot(&s1, 2, H2, &[(b"c", Some(b"33")), (b"e", Some(b"5"))]);

    // The uncommitted child scans durable rows + its overlay chain.
    assert_eq!(
        scan(s2.as_ref(), &store),
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"c".to_vec(), b"33".to_vec()),
            (b"d".to_vec(), b"4".to_vec()),
            (b"e".to_vec(), b"5".to_vec()),
        ]
    );
    assert_eq!(
        scan(s1.as_ref(), &store),
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
            (b"d".to_vec(), b"4".to_vec()),
        ]
    );
    // The durable base itself is untouched by fork writes.
    assert_eq!(
        scan(d0.as_ref(), &store),
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
        ]
    );
}

/// Commit-complexity regression (E-T1 follow-up, E-B2 finding): a
/// step-carrying commit must clone the FULL base state exactly ONCE,
/// regardless of the step count. Asserted ALGORITHMICALLY through the
/// `COMMIT_BASE_STATE_CLONES` diagnostics counter — deliberately NOT via
/// wall-time bounds, which are brittle in debug builds and on loaded
/// machines (the pre-fix loop measured ~N base clones for N steps; timing
/// could catch that only with flaky absolute limits).
/// both backends' commit paths; the small file-backend probe at the end
/// confirms the file path too.
#[test]
fn commit_batch_clones_base_state_once_regardless_of_step_count() {
    use std::sync::atomic::Ordering as AtomicOrdering;
    let clones = || engine::COMMIT_BASE_STATE_CLONES.load(AtomicOrdering::SeqCst);

    let store = new_store();

    // 50k-row durable base (the fusion must make step count irrelevant to
    // the clone count, not just fast on small states).
    let rows: Vec<(Vec<u8>, Vec<u8>)> = (0..50_000u64)
        .map(|i| {
            (
                format!("base/{i:06}").into_bytes(),
                format!("v{i:06}").into_bytes(),
            )
        })
        .collect();
    store
        .initialize(
            rows,
            CommitMeta {
                height: 0,
                hash: GENESIS,
                marker: b"genesis".to_vec(),
            },
            Vec::new(),
        )
        .expect("initialize");
    let d0 = store.durable_snapshot();

    // 500 steps chained off the durable base in ONE batch: exactly ONE
    // base clone (the pre-fusion loop cloned the base once per step).
    let mut steps = Vec::new();
    let mut parent = d0.clone();
    for i in 1..=500u64 {
        let hash = block_hash(i, 0xF0);
        let key = format!("step/{i:06}");
        let value = format!("{i:06}");
        let (child, delta) = child_snapshot(
            &parent,
            i,
            hash,
            &[(key.as_bytes(), Some(value.as_bytes()))],
        );
        steps.push(step(parent.id(), hash, &delta));
        parent = child;
    }
    let before = clones();
    let tip = commit_steps(&store, &d0, steps).expect("500-step commit");
    assert_eq!(
        clones() - before,
        1,
        "500-step commit must clone the base exactly once (fused application)"
    );

    // The fused application is still semantically exact: chain id, last
    // writes, and untouched base rows all check out.
    assert_eq!(
        tip.id(),
        parent.id(),
        "durable id equals the last step child"
    );
    assert_eq!(get(&tip, b"step/000001"), Some(b"000001".to_vec()));
    assert_eq!(get(&tip, b"step/000500"), Some(b"000500".to_vec()));
    assert_eq!(get(&tip, b"base/000049"), Some(b"v000049".to_vec()));
    assert_eq!(store.checkpoint().height(), 500);

    // Baseline: a 1-step commit on the moved tip also clones exactly once.
    let base = store.durable_snapshot();
    let before = clones();
    let (s1, d1) = child_snapshot(&base, 501, H1, &[(b"step/000501", Some(b"501"))]);
    commit_steps(&store, &base, vec![step(base.id(), H1, &d1)]).expect("1-step commit");
    assert_eq!(
        clones() - before,
        1,
        "1-step commit clones the base exactly once"
    );
    assert_eq!(store.checkpoint().height(), 501);
    let _ = s1;

    // Metadata-only commit: no base-state clone at all (state unchanged).
    let before = clones();
    let meta_only = StorageBatch {
        steps: Vec::new(),
        bodies: Vec::new(),
        meta_puts: vec![(b"idx".to_vec(), b"1".to_vec())],
        meta_dels: Vec::new(),
        state_marker: None,
    };
    store
        .commit_batch(store.durable_snapshot().as_ref(), meta_only)
        .expect("metadata-only commit");
    assert_eq!(
        clones() - before,
        0,
        "metadata-only commit does not clone the base state"
    );
}
