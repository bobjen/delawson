//! Fixed-layout ordered reference trees for SN extents and DN streams.

#[path = "reference_tree_impl.rs"]
mod implementation;

pub use implementation::{
    DnReferenceTreePool, ExtentRefs, REFERENCE_LEAF_CAPACITY, ReferenceId, SnReferenceTreePool,
    StreamRefs,
};

/// Common fixed-layout pool type for both reference trees.
pub type ReferenceTreePool = SnReferenceTreePool;
