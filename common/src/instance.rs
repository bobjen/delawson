//! Persistent status bits for an extent instance.

/// This EN has the instance in its append staging area.
pub const STAGED: u8 = 0x01;
/// This EN has a finalized extent instance.
pub const FINAL: u8 = 0x02;
/// The instance failed an integrity check and must not serve reads.
pub const CORRUPT: u8 = 0x04;
/// The instance is not usable yet, but replication can make it usable.
pub const INCOMPLETE: u8 = 0x08;
/// This local instance has sealed, independently of SN's global seal decision.
pub const SEALED: u8 = 0x10;
/// This instance cannot accept more appends and is asking SN to seal the extent.
pub const NEEDS_SEAL: u8 = 0x20;
pub const ALL: u8 = STAGED | FINAL | CORRUPT | INCOMPLETE | SEALED | NEEDS_SEAL;
