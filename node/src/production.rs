//! Outcomes of submitting locally produced blocks.

use chain::{AdmissionDeferral, HeadPosition, ParentBind};

pub use crate::{HeadChanges, HeadWait};

/// Local acceptance and outbound relay are separate operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Announcement {
    Queued,
    NoNetwork,
    WrongNode,
    Full,
    Stopped,
    TooLarge,
}

/// An outcome other than `Canonical` never reports a new successful mint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProductionOutcome {
    Canonical {
        block: ParentBind,
        head: HeadPosition,
        announcement: Announcement,
    },
    SideBranch {
        block: ParentBind,
        head: HeadPosition,
    },
    AlreadyKnown(ParentBind),
    Deferred(AdmissionDeferral),
    Stale {
        expected: HeadPosition,
        current: HeadPosition,
    },
    Busy,
}
