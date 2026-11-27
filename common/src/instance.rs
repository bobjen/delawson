//! Persistent status bits for an extent instance.

/// This EN has the instance in its append staging area.
pub const STAGED: u8 = 0x01;
/// This EN has a finalized extent instance.
pub const FINAL: u8 = 0x02;
/// The instance failed an integrity check and must not serve reads.
pub const CORRUPT: u8 = 0x04;
pub const ALL: u8 = STAGED | FINAL | CORRUPT;
