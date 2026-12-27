//! Fixed-layout ordered reference trees for SN extents and DN streams.

#[path = "reference_tree_impl.rs"]
mod implementation;

pub use implementation::{
    DnReferenceTreePool, ExtentRefs, ExtentRefsCursor, REFERENCE_LEAF_CAPACITY, ReferenceCursor,
    ReferenceId, SnReferenceTreePool, StreamRefs, StreamRefsCursor,
};

/// Common fixed-layout pool type for both reference trees.
pub type ReferenceTreePool = SnReferenceTreePool;
