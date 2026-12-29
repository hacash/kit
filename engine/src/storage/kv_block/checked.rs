//! Carry validated intros from the prewritten-body check to the canonical write.
//! The public BlockDB calls have no context parameter. Both run synchronously
//! under one split writer, and stored bodies are immutable. Keep neither the
//! body nor its snapshot alive. Other databases and other threads cannot hit.
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ptr;

use super::{BlockDB, BlockHeader, Hash, KvBlockDB};

struct Checked {
    // Identity only. The owning SplitStorage outlives the scope.
    owner: *const (),
    headers: BTreeMap<Hash, BlockHeader>,
}

thread_local! {
    static CURRENT: RefCell<Option<Checked>> = const { RefCell::new(None) };
}

#[must_use]
pub(in crate::storage) struct CommitScope(Option<Checked>);

impl CommitScope {
    pub(in crate::storage) fn enter(block: &dyn BlockDB) -> Self {
        let checked = Checked {
            owner: ptr::from_ref(block).cast(),
            headers: BTreeMap::new(),
        };
        Self(
            CURRENT
                .try_with(|slot| slot.replace(Some(checked)))
                .ok()
                .flatten(),
        )
    }
}

impl Drop for CommitScope {
    fn drop(&mut self) {
        // Restore an outer commit on reentry, including early returns and unwinds.
        let _ = CURRENT.try_with(|slot| slot.replace(self.0.take()));
    }
}

fn with_headers<T>(
    db: &KvBlockDB,
    f: impl FnOnce(&mut BTreeMap<Hash, BlockHeader>) -> T,
) -> Option<T> {
    // A call from a thread-local destructor can outlive CURRENT. In that case
    // the canonical writer simply validates the body from its own snapshot.
    CURRENT
        .try_with(|slot| {
            let mut slot = slot.borrow_mut();
            let c = slot
                .as_mut()
                .filter(|c| c.owner == ptr::from_ref(db).cast())?;
            Some(f(&mut c.headers))
        })
        .ok()
        .flatten()
}

pub(super) fn remember(db: &KvBlockDB, hash: Hash, header: BlockHeader) {
    with_headers(db, |headers| {
        headers.insert(hash, header);
    });
}

pub(super) fn take(db: &KvBlockDB, hash: &Hash) -> Option<BlockHeader> {
    with_headers(db, |headers| headers.remove(hash)).flatten()
}
