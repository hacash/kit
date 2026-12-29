//! Validate the mapping between application identifiers and negotiated wire kinds.

use std::collections::{BTreeSet, HashSet};

use sys::{errc, Ret};

use crate::{message_codec::STATUS, WireExtension};

pub(super) fn extension_kinds<X: WireExtension>() -> Ret<Vec<u8>> {
    // Reserve the negotiated Status kind even when no sidechain extensions are installed.
    let mut kinds = BTreeSet::from([STATUS]);
    let mut ids = HashSet::new();
    for &(kind, id) in X::TYPES {
        if kind == STATUS {
            return Err(errc("p2p_extension", "kind 255 is reserved for Status"));
        }
        if kind <= 100 || !kinds.insert(kind) || !ids.insert(id.0) {
            return Err(errc(
                "p2p_extension",
                "invalid or duplicate extension mapping",
            ));
        }
    }
    Ok(kinds.into_iter().collect())
}
