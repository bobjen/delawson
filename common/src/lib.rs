//! Everything more than one DeLawson process needs: configuration, the wire
//! protocol, the daemon lifecycle, and the placement-rule report.

pub mod block;
pub mod config;
pub mod crc;
pub mod crypto;
pub mod deletion;
pub mod extent_tree;
/// Shared fixed-node B-tree implementation. `extent_tree` remains available
/// as a compatibility path for its existing SN and EN users.
pub mod btree {
    pub use crate::extent_tree::*;
}
pub mod framing;
pub mod ids;
pub mod info;
pub mod instance;
pub mod instance_sync;
pub mod log;
pub mod logread;
pub mod offset;
pub mod peer;
pub mod placement;
pub mod range;
pub mod reference_tree;
pub mod registry;
pub mod retry;
pub mod ring;
pub mod routing;
pub mod scn;
pub mod seal;
pub mod server;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod time;
mod wire;
pub use wire::*;

/// Maximum elapsed time for one EN journal write-and-sync batch.
pub const EN_JOURNAL_IO_TIMEOUT_SECS: u64 = 60;

#[derive(Debug)]
pub struct Error(String);

impl Error {
    pub fn new(message: impl Into<String>) -> Self {
        Error(message.into())
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

pub trait Context<T> {
    fn context(self, what: impl std::fmt::Display) -> Result<T>;
}

impl<T, E: std::fmt::Display> Context<T> for std::result::Result<T, E> {
    fn context(self, what: impl std::fmt::Display) -> Result<T> {
        self.map_err(|e| Error(format!("{what}: {e}")))
    }
}

pub mod shamir;

pub mod machine;
