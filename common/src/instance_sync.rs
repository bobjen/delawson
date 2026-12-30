//! Shared decision rules for reconciling SN instance state at an EN.
//!
//! Storage and journaling stay in EN. This module decides whether an SN
//! correction can be applied, leaves the instance unchanged, or needs an
//! explicit mismatch report. The in-memory EN model used by SN tests calls the
//! same routine.

use crate::deletion::Flags;
use crate::offset::{ECoff, ELoff, ERoff};
use crate::time::TimeSec;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstanceState {
    pub created: TimeSec,
    /// Deletion bits are defined by `crate::deletion::Flags`.
    pub deletion: Flags,
    pub sealed: bool,
    pub logical: ELoff,
    pub compressed: ECoff,
    pub records: ERoff,
    /// Instance status bits are defined in `crate::instance`.
    pub flags: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Correction {
    CheckExists,
    Seal { logical: ELoff, compressed: ECoff, records: ERoff },
    Corrupt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Applied { state: InstanceState, changed: bool },
    Mismatch { actual: Option<InstanceState> },
}

/// Apply one SN correction to the current EN instance state.
///
/// `Mismatch` is reserved for state that EN cannot reconcile from the supplied
/// correction: the instance is absent, has a different creation identity, or
/// is incomplete/corrupt when SN asks it to confirm or seal it. Successful
/// corrections are acknowledged by the containing sync response; they do not
/// need an instance-level success row.
pub fn apply(
    expected_created: TimeSec,
    actual: Option<InstanceState>,
    correction: Correction,
) -> Outcome {
    let Some(mut state) = actual else {
        return Outcome::Mismatch { actual: None };
    };
    if state.deletion.retired() {
        return Outcome::Mismatch { actual: None };
    }
    if state.created != expected_created {
        return Outcome::Mismatch { actual: Some(state) };
    }

    let before = state;
    match correction {
        Correction::CheckExists => {
            if state.flags & (super::instance::CORRUPT | super::instance::INCOMPLETE) != 0 {
                return Outcome::Mismatch { actual: Some(state) };
            }
        }
        Correction::Seal { logical, compressed, records } => {
            if state.flags & (super::instance::CORRUPT | super::instance::INCOMPLETE) != 0 {
                return Outcome::Mismatch { actual: Some(state) };
            }
            if state.logical != logical
                || state.compressed != compressed
                || state.records != records
            {
                // SN's seal point is authoritative. If the local data doesn't
                // match it, retire this copy as unusable and report that state
                // through the normal warm-sync journal scan.
                state.flags |= super::instance::CORRUPT;
            } else if !state.sealed {
                state.sealed = true;
                state.flags |= super::instance::SEALED;
            }
        }
        Correction::Corrupt => state.flags |= super::instance::CORRUPT,
    }
    Outcome::Applied { changed: state != before, state }
}
