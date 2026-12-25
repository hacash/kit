//! Version-chain integration tests (E-T1): overlay scope discipline,
//! tombstone shadowing, freeze id derivation, the rebase helper, and the
//! full rebase-after-partial-commit debug case from ENGINE-ARCH section
//! 9.2.

mod store_util;

use std::sync::Arc;

use engine::codes;
use engine::memstore::MemStorage;
use engine::state::{
    rebase_onto, ParentBind, StateOverlay, StateRead, StateSnapshot, VersionStep,
};
use field::Hash;
use store_util::*;

const GENESIS: Hash = Hash::from([0x21u8; 32]);
const H1: Hash = Hash::from([0xb1u8; 32]);
const H2: Hash = Hash::from([0xb2u8; 32]);
const H2B: Hash = Hash::from([0xbbu8; 32]);
const H3: Hash = Hash::from([0xb3u8; 32]);

fn new_store() -> Arc<dyn engine::storage::Storage> {
    MemStorage::new()
}

#[test]
fn overlay_scope_discipline() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[(b"base", b"0")]);

    let mut ov = d0.fork();
    let root = ov.checkpoint(); // token 0
    ov.set(b"root_key", b"r".to_vec());

    let tx1 = ov.checkpoint();
    ov.set(b"tx1", b"a".to_vec());
    let ast = ov.checkpoint(); // nested scope (tx -> AST)
    ov.set(b"ast", b"deep".to_vec());
    assert_eq!(ov.get(b"ast").unwrap(), Some(b"deep".to_vec()));
    // Roll back the AST scope; the tx scope keeps its own write.
    ov.rollback_to(ast).expect("rollback ast");
    assert_eq!(ov.get(b"ast").unwrap(), None);
    assert_eq!(ov.get(b"tx1").unwrap(), Some(b"a".to_vec()));

    // Tokens above the current depth are errors (a rolled-back token names
    // a live layer again — reuse is a caller-discipline violation, not a
    // structural one — but a never-issued token is structurally stale).
    let err = ov.commit_to(99).fail_err();
    assert!(format!("{err:?}").contains("above the current depth"));
    let err = ov.rollback_to(99).fail_err();
    assert!(format!("{err:?}").contains("above the current depth"));

    // Commit the tx scope into its parent, then merge everything into the
    // root layer (commit_to(root token 0) closes every scope).
    ov.commit_to(tx1).expect("commit tx scope");
    assert_eq!(ov.get(b"tx1").unwrap(), Some(b"a".to_vec()));
    assert_eq!(ov.get(b"root_key").unwrap(), Some(b"r".to_vec()));
    assert_eq!(ov.get(b"base").unwrap(), Some(b"0".to_vec()));

    // Freezing with an open scope is an error: probe with a separate
    // overlay (one open scope), then close the real overlay's scopes.
    let mut probe = d0.fork();
    let _open = probe.checkpoint();
    probe.set(b"leak", b"1".to_vec());
    let err = probe.freeze().fail_err();
    assert!(format!("{err:?}").contains("open scope"));

    ov.commit_to(root).expect("close the remaining scopes into the root layer");
    let (child, _) = ov.freeze().expect("freeze after closing scopes");
    assert_eq!(child.depth(), 1);
    assert_eq!(get(&child, b"tx1"), Some(b"a".to_vec()));
    let _ = root;
}

#[test]
fn tombstone_shadows_base_and_deltas_preserve_deletes() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[(b"a", b"1"), (b"b", b"2")]);

    let (child, delta) = child_snapshot(&d0, 1, H1, &[(b"a", None), (b"b", Some(b"22"))]);
    assert_eq!(get(&child, b"a"), None, "tombstone shadows the base value");
    assert_eq!(get(&child, b"b"), Some(b"22".to_vec()));
    // The frozen delta keeps the tombstone (deterministic delta_bytes).
    assert_eq!(delta.changes().get(&b"a".to_vec()), Some(&None));
    // The base snapshot is untouched.
    assert_eq!(get(&d0, b"a"), Some(b"1".to_vec()));

    // Revival in a grandchild: put over the tombstone.
    let (grand, _) = child_snapshot(&child, 2, H2, &[(b"a", Some(b"3"))]);
    assert_eq!(get(&grand, b"a"), Some(b"3".to_vec()));
}

#[test]
fn unstamped_freeze_inherits_bind_and_id_is_not_a_step_child() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[(b"a", b"1")]);

    // Simulate a careless executor: freeze WITHOUT stamping the bind.
    let mut ov = d0.fork();
    ov.set(b"k", b"v".to_vec());
    let (child, delta) = ov.freeze().expect("freeze");

    // Bind inherited from the parent (documented placeholder behavior).
    assert_eq!(child.bind(), d0.bind());
    // Its id is derived from the PARENT hash, so it does NOT match the step
    // the engine would build with the real block hash: the mismatch fails
    // loudly at execute/commit time instead of silently corrupting.
    let real_step = VersionStep::new(d0.id(), H1, Arc::clone(&delta));
    assert_ne!(child.id(), real_step.child());
}

#[test]
fn stamped_freeze_id_matches_version_step_child() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[]);

    let (child, delta) = child_snapshot(&d0, 1, H1, &[(b"k", Some(b"v"))]);
    let real_step = VersionStep::new(d0.id(), H1, Arc::clone(&delta));
    assert_eq!(child.id(), real_step.child(), "stamped id == step child id");
    assert_eq!(
        child.bind(),
        ParentBind { height: 1, block_hash: H1 },
        "stamped bind is the producing block"
    );
    assert_eq!(child.depth(), 1);
    assert_eq!(child.checkpoint_record().generation(), 0, "inherits the base checkpoint");
}

#[test]
fn forks_from_one_snapshot_do_not_cross_pollinate() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[(b"common", b"c")]);

    let (a, _) = child_snapshot(&d0, 1, H1, &[(b"only_a", Some(b"1"))]);
    let (b, _) = child_snapshot(&d0, 1, H2, &[(b"only_b", Some(b"2"))]);
    let (ab, _) = child_snapshot(&a, 2, H2, &[(b"deep", Some(b"3"))]);

    assert_eq!(get(&a, b"only_a"), Some(b"1".to_vec()));
    assert_eq!(get(&a, b"only_b"), None);
    assert_eq!(get(&b, b"only_b"), Some(b"2".to_vec()));
    assert_eq!(get(&b, b"only_a"), None);
    assert_eq!(get(&ab, b"only_a"), Some(b"1".to_vec()));
    assert_eq!(get(&ab, b"deep"), Some(b"3".to_vec()));
    assert_eq!(get(&ab, b"only_b"), None);
    // Depths: durable 0, children 1, grandchild 2.
    assert_eq!(d0.depth(), 0);
    assert_eq!(a.depth(), 1);
    assert_eq!(ab.depth(), 2);
}

/// Spec section 9.2 debug case: execute steps 1,2,3 in memory on the old
/// durable view plus a side branch from the not-yet-durable step 2; commit
/// steps 1,2; the old step 3 and the side branch must be REBASED onto the
/// new durable anchor, the pre-commit ancestor must refuse to rebase, and
/// resubmitting the committed batch from the step-1 parent must be refused.
#[test]
fn rebase_after_partial_commit_debug_case() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[(b"h", b"0")]);

    // In-memory execution on the OLD durable view: steps 1, 2, 3.
    let (s1, d1) = child_snapshot(&d0, 1, H1, &[(b"h", Some(b"1"))]);
    let (s2, d2) = child_snapshot(&s1, 2, H2, &[(b"h", Some(b"2"))]);
    let (s3, d3) = child_snapshot(&s2, 3, H3, &[(b"h", Some(b"3"))]);
    // Side branch executed from the not-yet-durable step 2.
    let (s2b, d2b) = child_snapshot(&s2, 2, H2B, &[(b"side", Some(b"s"))]);

    // Commit steps 1 and 2 (the side branch and step 3 are NOT in it).
    let anchor = commit_steps(
        &store,
        &d0,
        vec![step(d0.id(), H1, &d1), step(s1.id(), H2, &d2)],
    )
    .expect("commit steps 1,2");
    assert_eq!(anchor.id(), s2.id(), "durable id equals the in-memory tip id");
    assert_eq!(anchor.depth(), 0);

    // Rebase the old step-3 handle onto the new durable anchor.
    let r3 = rebase_onto(Arc::clone(&s3), Arc::clone(&anchor)).expect("rebase step 3");
    assert_eq!(r3.id(), s3.id(), "rebase preserves content-derived ids");
    assert_eq!(r3.depth(), 1, "depth bounded: one level above the anchor");
    assert_eq!(r3.parent().expect("reparented").id(), anchor.id());
    assert_eq!(get(&r3, b"h"), Some(b"3".to_vec()));
    assert_eq!(get(&r3, b"side"), None);

    // Rebase the side branch onto the new durable anchor.
    let r2b = rebase_onto(Arc::clone(&s2b), Arc::clone(&anchor)).expect("rebase side branch");
    assert_eq!(r2b.id(), s2b.id());
    assert_eq!(r2b.depth(), 1);
    assert_eq!(get(&r2b, b"side"), Some(b"s".to_vec()));
    assert_eq!(get(&r2b, b"h"), Some(b"2".to_vec()));

    // Old handles are unchanged and still fully readable. The old step-3
    // handle still hangs off the OLD step-2 handle (same id as the anchor
    // by design — same state, different Arc/handle).
    assert_eq!(s3.depth(), 3, "old handle keeps its old chain depth");
    assert!(!Arc::ptr_eq(s3.parent().as_ref().expect("old parent"), &anchor));
    assert_eq!(get(&s3, b"h"), Some(b"3".to_vec()));
    assert_eq!(get(&s2b, b"side"), Some(b"s".to_vec()));

    // The pre-commit ancestor refuses to rebase (not a strict descendant of
    // the new anchor).
    let err = rebase_onto(Arc::clone(&s1), Arc::clone(&anchor)).fail_err();
    assert!(err.is(codes::COMMIT_BASE_STALE), "ancestor rebase: {err:?}");
    // The anchor itself is not rebaseable either.
    let err = rebase_onto(Arc::clone(&anchor), Arc::clone(&anchor)).fail_err();
    assert!(err.is(codes::COMMIT_BASE_STALE), "anchor rebase: {err:?}");
    // Nor is the old durable base.
    let err = rebase_onto(Arc::clone(&d0), Arc::clone(&anchor)).fail_err();
    assert!(err.is(codes::COMMIT_BASE_STALE), "old durable rebase: {err:?}");

    // Resubmitting the same batch from the step-1 parent: refused (the
    // durable world has moved; a stale base can never publish).
    let replay = store.commit_batch(
        d0.as_ref(),
        steps_batch(vec![step(d0.id(), H1, &d1), step(s1.id(), H2, &d2)]),
    );
    let err = replay.fail_err();
    assert!(err.is(codes::COMMIT_BASE_STALE), "replayed batch: {err:?}");

    // The committed ancestors remain readable.
    assert_eq!(get(&d0, b"h"), Some(b"0".to_vec()));
    assert_eq!(get(&s1, b"h"), Some(b"1".to_vec()));
    assert_eq!(d0.checkpoint_record().generation(), 0);

    // The rebased handle is a valid parent for the continuation: step 3
    // rebuilt against the anchor reproduces the original child id and
    // commits cleanly.
    let step3 = VersionStep::new(anchor.id(), H3, Arc::clone(&d3));
    assert_eq!(step3.child(), s3.id(), "same (parent id, hash, delta) -> same child id");
    let tip = commit_steps(&store, &anchor, vec![step3]).expect("commit rebased continuation");
    assert_eq!(tip.id(), s3.id());
    assert_eq!(store.checkpoint().height(), 3);

    // The rebased side branch stays a CHILD of the gen-1 anchor; rebasing
    // it onto the moved tip is refused (it is a sibling of the tip, not a
    // descendant).
    let err = rebase_onto(Arc::clone(&r2b), Arc::clone(&tip)).fail_err();
    assert!(err.is(codes::COMMIT_BASE_STALE), "sibling rebase: {err:?}");

    // A true descendant of the moved tip rebases cleanly: a block executed
    // on the rebased step-3 handle re-anchors onto the new durable tip.
    let (s4, _) = child_snapshot(&r3, 4, block_hash(4, 7), &[(b"four", Some(b"4"))]);
    let r4 = rebase_onto(Arc::clone(&s4), Arc::clone(&tip)).expect("rebase true descendant");
    assert_eq!(r4.id(), s4.id());
    assert_eq!(r4.depth(), 1);
    assert_eq!(get(&r4, b"four"), Some(b"4".to_vec()));
    assert_eq!(get(&r4, b"h"), Some(b"3".to_vec()));
}

#[test]
fn rebase_chain_reproduces_intermediate_ids() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[]);

    // Four in-memory levels, only the first two get committed.
    let (s1, d1) = child_snapshot(&d0, 1, H1, &[(b"k", Some(b"1"))]);
    let (s2, d2) = child_snapshot(&s1, 2, H2, &[(b"k", Some(b"2"))]);
    let (s3, d3) = child_snapshot(&s2, 3, H3, &[(b"k", Some(b"3"))]);
    let (s4, d4) = child_snapshot(&s3, 4, block_hash(4, 9), &[(b"k", Some(b"4"))]);

    let anchor = commit_steps(
        &store,
        &d0,
        vec![step(d0.id(), H1, &d1), step(s1.id(), H2, &d2)],
    )
    .expect("commit 1,2");

    // Rebase the deep tip: the whole chain above the anchor is rebuilt,
    // every intermediate id is preserved.
    let r4 = rebase_onto(Arc::clone(&s4), Arc::clone(&anchor)).expect("rebase tip");
    assert_eq!(r4.id(), s4.id());
    assert_eq!(r4.depth(), 2, "two levels above the anchor (was 4)");

    let mid = r4.parent().expect("intermediate rebuilt");
    assert_eq!(mid.id(), s3.id());
    assert_eq!(mid.depth(), 1);
    assert_eq!(mid.parent().expect("rooted at anchor").id(), anchor.id());
    assert_eq!(get(&r4, b"k"), Some(b"4".to_vec()));

    // Old chain untouched: s4 still reads through four levels.
    assert_eq!(s4.depth(), 4);
    assert_eq!(get(&s4, b"k"), Some(b"4".to_vec()));

    // The rebased chain can commit: steps 3 and 4 against the anchor.
    let tip = commit_steps(
        &store,
        &anchor,
        vec![step(anchor.id(), H3, &d3), step(s3.id(), block_hash(4, 9), &d4)],
    )
    .expect("commit rebased continuation");
    assert_eq!(tip.id(), s4.id());
    assert_eq!(store.checkpoint().height(), 4);
}

#[test]
fn version_step_encode_decode_and_forgery() {
    let store = new_store();
    let d0 = init_store(&store, GENESIS, &[]);
    let _ = &store;

    let (c1, delta1) = child_snapshot(&d0, 1, H1, &[(b"k", Some(b"1")), (b"z", None)]);
    let (c2, delta2) = child_snapshot(&d0, 1, H1, &[(b"k", Some(b"2"))]);
    let st = step(d0.id(), H1, &delta1);

    let bytes = st.encode();
    let decoded = VersionStep::decode(&bytes).expect("roundtrip");
    assert_eq!(decoded.parent(), st.parent());
    assert_eq!(decoded.child(), st.child());
    assert_eq!(decoded.block_hash(), st.block_hash());
    assert_eq!(decoded.delta().delta_bytes(), delta1.delta_bytes());

    // Truncated bytes are rejected.
    assert!(VersionStep::decode(&bytes[..bytes.len() - 1]).is_err());

    // Forging (claiming c1's child id over c2's delta bytes) fails
    // verification; decode re-verifies and rejects.
    let forged = VersionStep::from_parts_unchecked(d0.id(), c1.id(), H1, Arc::clone(&delta2));
    assert!(forged.verify_child().is_err());
    assert!(VersionStep::decode(&forged.encode()).is_err());
    assert_eq!(c2.id(), VersionStep::new(d0.id(), H1, Arc::clone(&delta2)).child());
}
