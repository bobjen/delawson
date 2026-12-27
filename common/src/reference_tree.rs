//! Ordered extent or stream references, indexed by record and logical position.
//!
//! Small streams keep references inline or in a compact array. Larger streams
//! use a variable-sized sparse-prefix leaf, then a pooled B-tree. Every tree
//! branch stores cumulative child totals, so lookup descends by record or byte
//! position instead of scanning prior extents.

use crate::ids::{ExtentId, StreamId};
use crate::{Error, Result};
use pool::{Pool as FixedPool, PoolItem};
use std::mem::{ManuallyDrop, align_of, size_of};

/// All tuning values are logarithms: the actual capacity is `1 << value`.
/// SN and DN start with the same choices, but own separate knobs so each tree
/// can be tuned for its reference type and workload.
pub const SN_NODE_BYTES_LOG2: usize = 14;
/// Controls both the small-array capacity and the number of references between
/// cumulative prefixes in a sparse leaf.
pub const SN_INLINE_ARRAY_LOG2: usize = 4;
pub const SN_BRANCH_FANOUT_LOG2: usize = 9;
/// Maximum references stored in one sparse leaf before promotion to the tree.
pub const SN_MAX_LEAF_REFS_LOG2: usize = 11;
pub const SN_REFILL_BYTES_LOG2: usize = 16;

pub const DN_NODE_BYTES_LOG2: usize = 14;
/// Controls both the small-array capacity and the number of references between
/// cumulative prefixes in a sparse leaf.
pub const DN_INLINE_ARRAY_LOG2: usize = 4;
pub const DN_BRANCH_FANOUT_LOG2: usize = 9;
/// Maximum references stored in one sparse leaf before promotion to the tree.
pub const DN_MAX_LEAF_REFS_LOG2: usize = 11;
pub const DN_REFILL_BYTES_LOG2: usize = 16;

pub const SN_NODE_WORDS: usize = (1 << SN_NODE_BYTES_LOG2) / size_of::<u64>();
pub const SN_INLINE_CAPACITY: usize = 1 << SN_INLINE_ARRAY_LOG2;
pub const SN_PREFIXES_PER_NODE: usize = 1 << (SN_MAX_LEAF_REFS_LOG2 - SN_INLINE_ARRAY_LOG2);
pub const SN_BRANCH_CAPACITY: usize = 1 << SN_BRANCH_FANOUT_LOG2;
pub const SN_LEAF_CAPACITY: usize = 1 << SN_MAX_LEAF_REFS_LOG2;
pub const SN_REFILL_NODES: u32 = (1 << (SN_REFILL_BYTES_LOG2 - SN_NODE_BYTES_LOG2)) as u32;

pub const DN_NODE_WORDS: usize = (1 << DN_NODE_BYTES_LOG2) / size_of::<u64>();
pub const DN_INLINE_CAPACITY: usize = 1 << DN_INLINE_ARRAY_LOG2;
pub const DN_PREFIXES_PER_NODE: usize = 1 << (DN_MAX_LEAF_REFS_LOG2 - DN_INLINE_ARRAY_LOG2);
pub const DN_BRANCH_CAPACITY: usize = 1 << DN_BRANCH_FANOUT_LOG2;
pub const DN_LEAF_CAPACITY: usize = 1 << DN_MAX_LEAF_REFS_LOG2;
pub const DN_REFILL_NODES: u32 = (1 << (DN_REFILL_BYTES_LOG2 - DN_NODE_BYTES_LOG2)) as u32;

const LEAF_KIND: u8 = 1;
const BRANCH_KIND: u8 = 2;
const NONE: u32 = u32::MAX;

#[derive(Clone, Copy, Default)]
struct Prefix {
    records: u64,
    logical: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct Header {
    kind: u32,
    count: u32,
    references: u32,
    _pad: u32,
    /// Totals for this node's own subtree, starting from zero.
    records: u64,
    logical: u64,
    /// Compressed bytes when the referenced extents were added or this tree
    /// was built. Later changes to an existing extent may leave this stale.
    compressed: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct Child {
    index: u32,
    /// Cumulative totals through this child, relative to the containing branch.
    references: u32,
    records: u64,
    logical: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct LeafNode<const LEAF_CAPACITY: usize, const PREFIXES_PER_NODE: usize> {
    header: Header,
    references: [u32; LEAF_CAPACITY],
    /// Inclusive cumulative totals after each complete stride.
    prefixes: [Prefix; PREFIXES_PER_NODE],
}

#[repr(C)]
#[derive(Clone, Copy)]
struct BranchNode<const BRANCH_CAPACITY: usize> {
    header: Header,
    children: [Child; BRANCH_CAPACITY],
}

#[repr(C, align(64))]
#[derive(Clone, Copy)]
union Node<
    const NODE_WORDS: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
> {
    free_link: u32,
    leaf: ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>,
    branch: ManuallyDrop<BranchNode<BRANCH_CAPACITY>>,
    _size: [u64; NODE_WORDS],
}

impl<
    const NODE_WORDS: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
> Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>
{
    fn empty_leaf() -> LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE> {
        LeafNode::<LEAF_CAPACITY, PREFIXES_PER_NODE> {
            header: Header { kind: LEAF_KIND as u32, ..Header::default() },
            references: [NONE; LEAF_CAPACITY],
            prefixes: [Prefix::default(); PREFIXES_PER_NODE],
        }
    }

    fn empty_branch() -> BranchNode<BRANCH_CAPACITY> {
        BranchNode::<BRANCH_CAPACITY> {
            header: Header { kind: BRANCH_KIND as u32, ..Header::default() },
            children: [Child { index: NONE, ..Child::default() }; BRANCH_CAPACITY],
        }
    }

    fn from_leaf(leaf: LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>) -> Self {
        Self { leaf: ManuallyDrop::new(leaf) }
    }

    fn from_branch(branch: BranchNode<BRANCH_CAPACITY>) -> Self {
        Self { branch: ManuallyDrop::new(branch) }
    }
}

// SAFETY: a fresh slot is initialized with its free-list link before issue.
unsafe impl<
    const NODE_WORDS: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
> PoolItem for Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>
{
    unsafe fn init(slot: *mut Self) {
        // SAFETY: FixedPool supplies one aligned, fresh Node slot.
        unsafe { slot.write(Self { free_link: NONE }) };
    }
}

/// Shared virtual-array storage for ordered-reference B-tree nodes.
pub struct ReferenceTreePool<
    const NODE_WORDS: usize = SN_NODE_WORDS,
    const INLINE_CAPACITY: usize = SN_INLINE_CAPACITY,
    const PREFIXES_PER_NODE: usize = SN_PREFIXES_PER_NODE,
    const BRANCH_CAPACITY: usize = SN_BRANCH_CAPACITY,
    const LEAF_CAPACITY: usize = SN_LEAF_CAPACITY,
    const REFILL_NODES: u32 = SN_REFILL_NODES,
> {
    slots: FixedPool<Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>, 64>,
    base: usize,
    max_nodes: u32,
}

impl<
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>
    ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >
{
    /// `max_nodes` bounds the virtual array. The allocator only backs slots as
    /// they are issued and grows it by the configured refill batch.
    pub fn new(max_nodes: u32) -> Result<Self> {
        let node_bytes = NODE_WORDS * size_of::<u64>();
        if INLINE_CAPACITY == 0
            || !INLINE_CAPACITY.is_power_of_two()
            || LEAF_CAPACITY < INLINE_CAPACITY
            || LEAF_CAPACITY / INLINE_CAPACITY != PREFIXES_PER_NODE
            || !BRANCH_CAPACITY.is_power_of_two()
            || !LEAF_CAPACITY.is_power_of_two()
            || size_of::<Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>>()
                != node_bytes
            || align_of::<Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>>()
                > 64
            || LEAF_CAPACITY * size_of::<u32>()
                + PREFIXES_PER_NODE * size_of::<Prefix>()
                + size_of::<Header>()
                > node_bytes
            || BRANCH_CAPACITY * size_of::<Child>() + size_of::<Header>() > node_bytes
            || REFILL_NODES == 0
        {
            return Err(Error::new("invalid reference-tree layout parameters"));
        }
        let slots = FixedPool::with_refill_batch(max_nodes, 0, 2840, REFILL_NODES)
            .map_err(|error| Error::new(format!("create reference-tree pool: {error}")))?;
        let base = slots.base_ptr().as_ptr() as usize;
        Ok(Self { slots, base, max_nodes })
    }

    fn ptr(
        &self,
        index: u32,
    ) -> *mut Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE> {
        assert!(index < self.max_nodes, "reference-tree node index exceeds pool capacity");
        // SAFETY: the pool mapping stays fixed and index was allocated by it.
        unsafe {
            (self.base as *mut Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>)
                .add(index as usize)
        }
    }

    fn node(
        &self,
        index: u32,
    ) -> &Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE> {
        // SAFETY: callers only follow live references under the owning state lock.
        unsafe { &*self.ptr(index) }
    }

    fn node_mut(
        &self,
        index: u32,
    ) -> &mut Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE> {
        // SAFETY: each node has one owning reference list and callers hold the state
        // write lock, so this tree's node is exclusively accessed.
        unsafe { &mut *self.ptr(index) }
    }

    fn allocate(&self) -> Result<u32> {
        let block = self
            .slots
            .alloc()
            .map_err(|error| Error::new(format!("allocate reference-tree node: {error}")))?;
        let index = block.index();
        std::mem::forget(block);
        Ok(index)
    }

    fn release(&self, index: u32) {
        // SAFETY: tree cleanup first detaches every reference to this node.
        unsafe { self.slots.release_allocated(index) }
            .expect("release detached SN reference-tree node");
    }

    fn reserve(&self, count: usize) -> Result<Vec<u32>> {
        let mut indexes = Vec::new();
        indexes
            .try_reserve_exact(count)
            .map_err(|error| Error::new(format!("reserve reference-tree nodes: {error}")))?;
        for _ in 0..count {
            match self.allocate() {
                Ok(index) => indexes.push(index),
                Err(error) => {
                    for index in indexes.drain(..) {
                        self.release(index);
                    }
                    return Err(error);
                }
            }
        }
        Ok(indexes)
    }

    fn release_reserved(&self, indexes: &mut Vec<u32>) {
        for index in indexes.drain(..) {
            self.release(index);
        }
    }

    fn header(&self, index: u32) -> Header {
        // SAFETY: the header is the common initialized prefix of either node.
        unsafe { self.node(index).leaf.header }
    }

    fn summary(&self, index: u32) -> Child {
        let header = self.header(index);
        Child {
            index,
            references: header.references,
            records: header.records,
            logical: header.logical,
        }
    }

    fn clear_node(&self, index: u32) {
        let header = self.header(index);
        if header.kind == BRANCH_KIND as u32 {
            // SAFETY: this is a live branch node and the stream exclusively
            // owns the complete subtree while clearing it.
            let branch = unsafe {
                &*(&self.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
                    .cast::<BranchNode<BRANCH_CAPACITY>>()
            };
            for child in branch.children[..header.count as usize].iter() {
                self.clear_node(child.index);
            }
        }
        self.release(index);
    }
}

pub trait ReferenceId: Copy + Eq {
    fn raw(self) -> u32;
    fn from_raw(raw: u32) -> Self;
    fn is_none(self) -> bool;
}

impl ReferenceId for ExtentId {
    fn raw(self) -> u32 {
        self.get()
    }
    fn from_raw(raw: u32) -> Self {
        Self::new(raw)
    }
    fn is_none(self) -> bool {
        ExtentId::is_none(self)
    }
}

impl ReferenceId for StreamId {
    fn raw(self) -> u32 {
        self.get()
    }
    fn from_raw(raw: u32) -> Self {
        Self::new(raw)
    }
    fn is_none(self) -> bool {
        StreamId::is_none(self)
    }
}

enum Repr<I: ReferenceId> {
    Empty,
    One(I),
    Array(SmallArray<I>),
    Leaf(SparseLeaf<I>),
    Tree { root: u32 },
}

struct SmallArray<I: ReferenceId> {
    references: Vec<I>,
    capacity: usize,
}

impl<I: ReferenceId> SmallArray<I> {
    fn from_ids(ids: Vec<I>, inline_capacity: usize) -> Result<Self> {
        let capacity = ids.len().next_power_of_two().min(inline_capacity);
        let mut references = Vec::new();
        references
            .try_reserve_exact(capacity)
            .map_err(|error| Error::new(format!("reserve reference array: {error}")))?;
        references.extend(ids);
        Ok(Self { references, capacity })
    }

    fn push(&mut self, id: I, inline_capacity: usize) -> Result<()> {
        if self.references.len() == self.capacity {
            let capacity = (self.capacity * 2).min(inline_capacity);
            self.references
                .try_reserve_exact(capacity - self.references.len())
                .map_err(|error| Error::new(format!("grow reference array: {error}")))?;
            self.capacity = capacity;
        }
        self.references.push(id);
        Ok(())
    }
}

struct SparseLeaf<I: ReferenceId> {
    references: Vec<I>,
    prefixes: Vec<Prefix>,
    capacity: usize,
}

impl<I: ReferenceId> SparseLeaf<I> {
    fn from_ids(
        ids: Vec<I>,
        leaf_capacity: usize,
        cumulative_stride: usize,
        mut measure: impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<Self> {
        let capacity = ids.len().next_power_of_two().max(1).min(leaf_capacity);
        let mut references = Vec::new();
        references
            .try_reserve_exact(capacity)
            .map_err(|error| Error::new(format!("reserve sparse reference leaf: {error}")))?;
        references.extend(ids);
        let mut prefixes = Vec::new();
        prefixes
            .try_reserve_exact(capacity / cumulative_stride)
            .map_err(|error| Error::new(format!("reserve sparse reference prefixes: {error}")))?;
        let (mut records, mut logical) = (0u64, 0u64);
        for (index, id) in references.iter().copied().enumerate() {
            let (extent_records, extent_logical) = measure(id)?;
            records = checked_records(records, extent_records)?;
            logical = capped_total(logical, extent_logical);
            if (index + 1).is_multiple_of(cumulative_stride) {
                prefixes.push(Prefix { records, logical });
            }
        }
        Ok(Self { references, prefixes, capacity })
    }
}

/// An ordered reference sequence owned by a stream or object.
///
/// It is intentionally not `Clone`: a pooled tree has a single owner, and
/// concatenation builds a new tree rather than sharing mutable node ownership.
pub struct References<
    I: ReferenceId,
    const NODE_WORDS: usize = SN_NODE_WORDS,
    const INLINE_CAPACITY: usize = SN_INLINE_CAPACITY,
    const PREFIXES_PER_NODE: usize = SN_PREFIXES_PER_NODE,
    const BRANCH_CAPACITY: usize = SN_BRANCH_CAPACITY,
    const LEAF_CAPACITY: usize = SN_LEAF_CAPACITY,
    const REFILL_NODES: u32 = SN_REFILL_NODES,
> {
    repr: Repr<I>,
    len: u32,
    records: u64,
    logical: u64,
    compressed: u64,
}

pub type SnReferenceTreePool = ReferenceTreePool<
    SN_NODE_WORDS,
    SN_INLINE_CAPACITY,
    SN_PREFIXES_PER_NODE,
    SN_BRANCH_CAPACITY,
    SN_LEAF_CAPACITY,
    SN_REFILL_NODES,
>;
pub type DnReferenceTreePool = ReferenceTreePool<
    DN_NODE_WORDS,
    DN_INLINE_CAPACITY,
    DN_PREFIXES_PER_NODE,
    DN_BRANCH_CAPACITY,
    DN_LEAF_CAPACITY,
    DN_REFILL_NODES,
>;

pub type ExtentRefs = References<
    ExtentId,
    SN_NODE_WORDS,
    SN_INLINE_CAPACITY,
    SN_PREFIXES_PER_NODE,
    SN_BRANCH_CAPACITY,
    SN_LEAF_CAPACITY,
    SN_REFILL_NODES,
>;
pub type StreamRefs = References<
    StreamId,
    DN_NODE_WORDS,
    DN_INLINE_CAPACITY,
    DN_PREFIXES_PER_NODE,
    DN_BRANCH_CAPACITY,
    DN_LEAF_CAPACITY,
    DN_REFILL_NODES,
>;

impl<
    I: ReferenceId,
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
> Default
    for References<
        I,
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >
{
    fn default() -> Self {
        Self::new()
    }
}

impl<
    I: ReferenceId,
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>
    References<
        I,
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >
{
    pub fn new() -> Self {
        Self { repr: Repr::Empty, len: 0, records: 0, logical: 0, compressed: 0 }
    }

    pub fn len(&self) -> usize {
        self.len as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn records(&self) -> u64 {
        self.records
    }

    pub fn logical(&self) -> u64 {
        self.logical
    }

    pub fn compressed_total(&self) -> u64 {
        self.compressed
    }

    /// Compressed bytes for this stream tail. A one-reference or plain-array
    /// representation reads current extent sizes; sparse leaves and trees use
    /// cached totals, which may be stale after an existing extent changes.
    pub fn compressed(
        &self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        mut measure: impl FnMut(I) -> Result<u64>,
    ) -> Result<u64> {
        match &self.repr {
            Repr::Tree { root } => Ok(pool.header(*root).compressed),
            Repr::Leaf(_) => Ok(self.compressed),
            Repr::Empty => Ok(0),
            Repr::One(id) => measure(*id),
            Repr::Array(ids) => {
                let mut total = 0;
                for id in ids.references.iter().copied() {
                    total = capped_total(total, measure(id)?);
                }
                Ok(total)
            }
        }
    }

    pub fn from_ids(
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        ids: Vec<I>,
        mut measure: impl FnMut(I) -> Result<(u64, u64, u64)>,
    ) -> Result<Self> {
        let len = u32::try_from(ids.len())
            .map_err(|_| Error::new("SN stream extent-reference count exceeds u32"))?;
        let mut records = 0u64;
        let mut logical = 0u64;
        let mut compressed = 0u64;
        for &id in &ids {
            if id.is_none() {
                return Err(Error::new("reference sequence cannot contain a NONE id"));
            }
            let (extent_records, extent_logical, extent_compressed) = measure(id)?;
            records = checked_records(records, extent_records)?;
            logical = capped_total(logical, extent_logical);
            compressed = capped_total(compressed, extent_compressed);
        }
        let repr = if ids.is_empty() {
            Repr::Empty
        } else if ids.len() == 1 {
            Repr::One(ids[0])
        } else if ids.len() <= INLINE_CAPACITY {
            Repr::Array(SmallArray::from_ids(ids, INLINE_CAPACITY)?)
        } else if ids.len() <= LEAF_CAPACITY {
            Repr::Leaf(SparseLeaf::from_ids(ids, LEAF_CAPACITY, INLINE_CAPACITY, |id| {
                let (records, logical, _) = measure(id)?;
                Ok((records, logical))
            })?)
        } else {
            Repr::Tree { root: build_tree(pool, &ids, &mut measure)? }
        };
        Ok(Self { repr, len, records, logical, compressed })
    }

    pub fn push(
        &mut self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        id: I,
        records: u64,
        logical: u64,
        compressed: u64,
        mut measure: impl FnMut(I) -> Result<(u64, u64, u64)>,
    ) -> Result<()> {
        if id.is_none() {
            return Err(Error::new("reference sequence cannot contain a NONE id"));
        }
        let new_records = checked_records(self.records, records)?;
        let new_logical = capped_total(self.logical, logical);
        let new_compressed = if matches!(&self.repr, Repr::Tree { .. }) {
            self.compressed
        } else {
            capped_total(self.compressed, compressed)
        };
        let new_len =
            self.len.checked_add(1).ok_or_else(|| Error::new("reference count exceeds u32"))?;
        match &mut self.repr {
            Repr::Empty => self.repr = Repr::One(id),
            Repr::One(previous) => {
                self.repr = Repr::Array(SmallArray::from_ids(vec![*previous, id], INLINE_CAPACITY)?)
            }
            Repr::Array(items) if items.references.len() < INLINE_CAPACITY => {
                items.push(id, INLINE_CAPACITY)?
            }
            Repr::Array(items) => {
                let mut ids = items.references.clone();
                ids.push(id);
                self.repr =
                    Repr::Leaf(SparseLeaf::from_ids(ids, LEAF_CAPACITY, INLINE_CAPACITY, |id| {
                        let (records, logical, _) = measure(id)?;
                        Ok((records, logical))
                    })?);
            }
            Repr::Leaf(leaf) if leaf.references.len() < LEAF_CAPACITY => {
                if leaf.references.len() == leaf.capacity {
                    let capacity = (leaf.capacity * 2).min(LEAF_CAPACITY);
                    leaf.references.try_reserve_exact(capacity - leaf.references.len()).map_err(
                        |error| Error::new(format!("grow sparse reference leaf: {error}")),
                    )?;
                    leaf.prefixes
                        .try_reserve_exact(capacity / INLINE_CAPACITY - leaf.prefixes.len())
                        .map_err(|error| {
                            Error::new(format!("grow sparse reference prefixes: {error}"))
                        })?;
                    leaf.capacity = capacity;
                }
                if leaf.references.len().is_multiple_of(INLINE_CAPACITY) {
                    leaf.prefixes.push(Prefix { records: self.records, logical: self.logical });
                }
                leaf.references.push(id);
            }
            Repr::Leaf(leaf) => {
                let mut ids = leaf.references.clone();
                ids.push(id);
                let root = build_tree(pool, &ids, &mut measure)?;
                self.repr = Repr::Tree { root };
            }
            Repr::Tree { root } => append_tree(pool, root, id.raw(), records, logical, compressed)?,
        }
        self.len = new_len;
        self.records = new_records;
        self.logical = new_logical;
        if !matches!(&self.repr, Repr::Tree { .. }) {
            self.compressed = new_compressed;
        }
        Ok(())
    }

    pub fn clear(
        &mut self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
    ) {
        if let Repr::Tree { root } = self.repr {
            pool.clear_node(root);
        }
        *self = Self::new();
    }

    pub fn for_each(
        &self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        mut visit: impl FnMut(I),
    ) {
        match &self.repr {
            Repr::Empty => {}
            Repr::One(id) => visit(*id),
            Repr::Array(ids) => ids.references.iter().copied().for_each(visit),
            Repr::Leaf(leaf) => leaf.references.iter().copied().for_each(visit),
            Repr::Tree { root } => visit_node(pool, *root, &mut visit),
        }
    }

    pub fn get(
        &self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        index: usize,
    ) -> Option<I> {
        if index >= self.len() {
            return None;
        }
        match &self.repr {
            Repr::Empty => None,
            Repr::One(id) => (index == 0).then_some(*id),
            Repr::Array(ids) => ids.references.get(index).copied(),
            Repr::Leaf(leaf) => leaf.references.get(index).copied(),
            Repr::Tree { root } => get_node(pool, *root, index),
        }
    }

    /// Cumulative record and logical totals before the reference at `index`.
    /// Full totals are cached for sparse leaves and trees; smaller forms are
    /// measured from their extent references.
    pub fn prefix(
        &self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        index: usize,
        mut measure: impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<Option<(u64, u64)>> {
        if index > self.len() {
            return Ok(None);
        }
        if index == self.len() && matches!(&self.repr, Repr::Leaf(_) | Repr::Tree { .. }) {
            return Ok(Some((self.records, self.logical)));
        }
        match &self.repr {
            Repr::Empty => Ok(Some((0, 0))),
            Repr::One(id) => prefix_ids(std::slice::from_ref(id), index, &mut measure).map(Some),
            Repr::Array(ids) => prefix_ids(&ids.references, index, &mut measure).map(Some),
            Repr::Leaf(leaf) => prefix_sparse(
                &leaf.references,
                &leaf.prefixes,
                index,
                INLINE_CAPACITY,
                &mut measure,
            )
            .map(Some),
            Repr::Tree { root } => prefix_node(pool, *root, index, &mut measure).map(Some),
        }
    }

    /// Find the sealed extent holding `offset` records and return its reference
    /// index, extent ID, and stream-relative starting record and logical byte.
    pub fn find_record(
        &self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        offset: u64,
        mut measure: impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<Option<(usize, I, u64, u64)>> {
        match &self.repr {
            Repr::Tree { root } => find_node(pool, *root, offset, true, 0, 0, 0, &mut measure),
            Repr::Leaf(leaf) => find_sparse(
                &leaf.references,
                &leaf.prefixes,
                offset,
                true,
                0,
                0,
                0,
                INLINE_CAPACITY,
                &mut measure,
            ),
            Repr::Empty => Ok(None),
            Repr::One(id) => {
                find_ids(std::slice::from_ref(id), offset, true, 0, 0, 0, &mut measure)
            }
            Repr::Array(ids) => find_ids(&ids.references, offset, true, 0, 0, 0, &mut measure),
        }
    }

    /// Find the sealed extent holding `offset` logical bytes. This parallels
    /// `find_record`; callers can use it without scanning preceding extents.
    pub fn find_logical(
        &self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        offset: u64,
        mut measure: impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<Option<(usize, I, u64, u64)>> {
        match &self.repr {
            Repr::Tree { root } => find_node(pool, *root, offset, false, 0, 0, 0, &mut measure),
            Repr::Leaf(leaf) => find_sparse(
                &leaf.references,
                &leaf.prefixes,
                offset,
                false,
                0,
                0,
                0,
                INLINE_CAPACITY,
                &mut measure,
            ),
            Repr::Empty => Ok(None),
            Repr::One(id) => {
                find_ids(std::slice::from_ref(id), offset, false, 0, 0, 0, &mut measure)
            }
            Repr::Array(ids) => find_ids(&ids.references, offset, false, 0, 0, 0, &mut measure),
        }
    }
}

fn checked_records(total: u64, add: u64) -> Result<u64> {
    total.checked_add(add).ok_or_else(|| Error::new("reference-tree record total overflows"))
}

fn capped_total(total: u64, add: u64) -> u64 {
    total.saturating_add(add)
}

fn advance(total: u64, add: u64, by_records: bool) -> Result<u64> {
    if by_records { checked_records(total, add) } else { Ok(capped_total(total, add)) }
}

fn prefix_ids<I: ReferenceId>(
    ids: &[I],
    count: usize,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<(u64, u64)> {
    let mut total = Prefix::default();
    for &id in &ids[..count] {
        let (records, logical) = measure(id)?;
        total.records = checked_records(total.records, records)?;
        total.logical = capped_total(total.logical, logical);
    }
    Ok((total.records, total.logical))
}

fn prefix_sparse<I: ReferenceId>(
    ids: &[I],
    prefixes: &[Prefix],
    index: usize,
    cumulative_stride: usize,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<(u64, u64)> {
    let complete = index / cumulative_stride;
    let mut total = if complete == 0 { Prefix::default() } else { prefixes[complete - 1] };
    for &id in &ids[complete * cumulative_stride..index] {
        let (records, logical) = measure(id)?;
        total.records = checked_records(total.records, records)?;
        total.logical = capped_total(total.logical, logical);
    }
    Ok((total.records, total.logical))
}

fn build_tree<
    I: ReferenceId,
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>(
    pool: &ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    ids: &[I],
    measure: &mut impl FnMut(I) -> Result<(u64, u64, u64)>,
) -> Result<u32> {
    let mut node_count = ids.len().div_ceil(LEAF_CAPACITY);
    let mut total_nodes = node_count;
    while node_count > 1 {
        node_count = node_count.div_ceil(BRANCH_CAPACITY);
        total_nodes = total_nodes
            .checked_add(node_count)
            .ok_or_else(|| Error::new("SN reference-tree node count overflows"))?;
    }
    let mut allocated = Vec::new();
    allocated
        .try_reserve_exact(total_nodes)
        .map_err(|error| Error::new(format!("reserve SN reference-tree node list: {error}")))?;

    let result = (|| {
        let mut level = Vec::<Child>::new();
        let leaves = ids.len().div_ceil(LEAF_CAPACITY);
        level.try_reserve_exact(leaves).map_err(|error| {
            Error::new(format!("reserve SN reference-tree leaf index: {error}"))
        })?;
        for chunk in ids.chunks(LEAF_CAPACITY) {
            let mut leaf =
                Node::<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>::empty_leaf();
            let mut totals = Prefix::default();
            let mut compressed = 0u64;
            for (index, &id) in chunk.iter().enumerate() {
                let (records, logical, extent_compressed) = measure(id)?;
                totals.records = checked_records(totals.records, records)?;
                totals.logical = capped_total(totals.logical, logical);
                compressed = capped_total(compressed, extent_compressed);
                leaf.references[index] = id.raw();
                if (index + 1).is_multiple_of(INLINE_CAPACITY) {
                    leaf.prefixes[index / INLINE_CAPACITY] = totals;
                }
            }
            leaf.header.count = chunk.len() as u32;
            leaf.header.references = chunk.len() as u32;
            leaf.header.records = totals.records;
            leaf.header.logical = totals.logical;
            leaf.header.compressed = compressed;
            let index = pool.allocate()?;
            allocated.push(index);
            // SAFETY: this newly allocated node is not reachable yet.
            unsafe {
                pool.ptr(index).write(Node::<
                    NODE_WORDS,
                    BRANCH_CAPACITY,
                    LEAF_CAPACITY,
                    PREFIXES_PER_NODE,
                >::from_leaf(leaf))
            };
            level.push(Child {
                index,
                references: leaf.header.references,
                records: totals.records,
                logical: totals.logical,
            });
        }
        while level.len() > 1 {
            let parent_count = level.len().div_ceil(BRANCH_CAPACITY);
            let mut parents = Vec::new();
            parents.try_reserve_exact(parent_count).map_err(|error| {
                Error::new(format!("reserve SN reference-tree branch index: {error}"))
            })?;
            for children in level.chunks(BRANCH_CAPACITY) {
                let mut branch = Node::<
                    NODE_WORDS,
                    BRANCH_CAPACITY,
                    LEAF_CAPACITY,
                    PREFIXES_PER_NODE,
                >::empty_branch();
                let mut totals = Child::default();
                let mut compressed = 0u64;
                for (at, child) in children.iter().copied().enumerate() {
                    totals.references =
                        totals.references.checked_add(child.references).ok_or_else(|| {
                            Error::new("SN reference-tree reference count exceeds u32")
                        })?;
                    totals.records = checked_records(totals.records, child.records)?;
                    totals.logical = capped_total(totals.logical, child.logical);
                    compressed = capped_total(compressed, pool.header(child.index).compressed);
                    branch.children[at] = Child {
                        records: totals.records,
                        logical: totals.logical,
                        references: totals.references,
                        ..child
                    };
                }
                branch.header.count = children.len() as u32;
                branch.header.references = totals.references;
                branch.header.records = totals.records;
                branch.header.logical = totals.logical;
                branch.header.compressed = compressed;
                let index = pool.allocate()?;
                allocated.push(index);
                // SAFETY: this new branch is not reachable until its parent
                // level is finished, and owns the supplied child summaries.
                unsafe {
                    pool.ptr(index).write(Node::<
                        NODE_WORDS,
                        BRANCH_CAPACITY,
                        LEAF_CAPACITY,
                        PREFIXES_PER_NODE,
                    >::from_branch(branch))
                };
                parents.push(Child {
                    index,
                    references: totals.references,
                    records: totals.records,
                    logical: totals.logical,
                });
            }
            level = parents;
        }
        Ok(level[0].index)
    })();
    if result.is_err() {
        for index in allocated.drain(..) {
            pool.release(index);
        }
    }
    result
}

fn append_tree<
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>(
    pool: &ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    root: &mut u32,
    id: u32,
    records: u64,
    logical: u64,
    compressed: u64,
) -> Result<()> {
    let height = tree_height(pool, *root);
    let mut reserved = pool.reserve(height + 2)?;
    let result = append_node(pool, *root, id, records, logical, compressed, &mut reserved);
    match result {
        Ok((_, Some(overflow_child))) => {
            let new_root = reserved.pop().expect("reserved root overflow node");
            let left = pool.summary(*root);
            let left_compressed = pool.header(*root).compressed;
            let right_compressed = pool.header(overflow_child.index).compressed;
            let mut branch =
                Node::<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>::empty_branch(
                );
            let mut total = Child::default();
            total.references = left.references;
            total.records = left.records;
            total.logical = left.logical;
            branch.children[0] = Child { records: total.records, logical: total.logical, ..left };
            total.references += overflow_child.references;
            total.records = checked_records(total.records, overflow_child.records)?;
            total.logical = capped_total(total.logical, overflow_child.logical);
            branch.children[1] =
                Child { records: total.records, logical: total.logical, ..overflow_child };
            branch.header.count = 2;
            branch.header.references = total.references;
            branch.header.records = total.records;
            branch.header.logical = total.logical;
            branch.header.compressed = capped_total(left_compressed, right_compressed);
            // SAFETY: reserved node is exclusively owned and becomes the new root.
            unsafe {
                pool.ptr(new_root).write(Node::<
                    NODE_WORDS,
                    BRANCH_CAPACITY,
                    LEAF_CAPACITY,
                    PREFIXES_PER_NODE,
                >::from_branch(branch))
            };
            *root = new_root;
            pool.release_reserved(&mut reserved);
            Ok(())
        }
        Ok((_, None)) => {
            pool.release_reserved(&mut reserved);
            Ok(())
        }
        Err(error) => {
            pool.release_reserved(&mut reserved);
            Err(error)
        }
    }
}

fn tree_height<
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>(
    pool: &ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    root: u32,
) -> usize {
    let mut height = 0;
    let mut index = root;
    loop {
        let header = pool.header(index);
        if header.kind == LEAF_KIND as u32 {
            return height;
        }
        // SAFETY: the node header identifies a live branch.
        let branch = unsafe {
            &*(&pool.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
                .cast::<BranchNode<BRANCH_CAPACITY>>()
        };
        index = branch.children[header.count as usize - 1].index;
        height += 1;
    }
}

fn append_node<
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>(
    pool: &ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    index: u32,
    id: u32,
    records: u64,
    logical: u64,
    compressed: u64,
    reserved: &mut Vec<u32>,
) -> Result<(Child, Option<Child>)> {
    let header = pool.header(index);
    if header.kind == LEAF_KIND as u32 {
        if (header.count as usize) < LEAF_CAPACITY {
            // SAFETY: the stream write lock exclusively protects this leaf.
            let leaf = unsafe {
                &mut *(&mut pool.node_mut(index).leaf
                    as *mut ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
                    .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
            };
            let at = leaf.header.count as usize;
            if at.is_multiple_of(INLINE_CAPACITY) {
                leaf.prefixes[at / INLINE_CAPACITY] =
                    Prefix { records: leaf.header.records, logical: leaf.header.logical };
            }
            leaf.references[at] = id;
            leaf.header.count += 1;
            leaf.header.references += 1;
            leaf.header.records = checked_records(leaf.header.records, records)?;
            leaf.header.logical = capped_total(leaf.header.logical, logical);
            leaf.header.compressed = capped_total(leaf.header.compressed, compressed);
            return Ok((pool.summary(index), None));
        }
        let overflow_child = reserved.pop().expect("reserved leaf overflow node");
        let mut leaf =
            Node::<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>::empty_leaf();
        leaf.references[0] = id;
        leaf.header.count = 1;
        leaf.header.references = 1;
        leaf.header.records = records;
        leaf.header.logical = logical;
        leaf.header.compressed = compressed;
        // SAFETY: reserved node is exclusively owned and will be linked by the parent.
        unsafe {
            pool.ptr(overflow_child).write(Node::<
                NODE_WORDS,
                BRANCH_CAPACITY,
                LEAF_CAPACITY,
                PREFIXES_PER_NODE,
            >::from_leaf(leaf))
        };
        return Ok((pool.summary(index), Some(pool.summary(overflow_child))));
    }

    // SAFETY: header identifies a live branch and the owner lock excludes writers.
    let branch = unsafe {
        &*(&pool.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    let count = branch.header.count as usize;
    let child_index = branch.children[count - 1].index;
    let previous = if count > 1 { branch.children[count - 2] } else { Child::default() };
    let (child_summary, child_overflow) =
        append_node(pool, child_index, id, records, logical, compressed, reserved)?;
    // SAFETY: this branch remains exclusively owned by the current stream.
    let branch = unsafe {
        &mut *(&mut pool.node_mut(index).branch as *mut ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    let mut cumulative = Prefix { records: previous.records, logical: previous.logical };
    let mut references = previous.references;
    references += child_summary.references;
    cumulative.records = checked_records(cumulative.records, child_summary.records)?;
    cumulative.logical = capped_total(cumulative.logical, child_summary.logical);
    branch.children[count - 1] = Child {
        index: child_summary.index,
        references,
        records: cumulative.records,
        logical: cumulative.logical,
    };
    if let Some(overflow_child) = child_overflow {
        if count < BRANCH_CAPACITY {
            references += overflow_child.references;
            cumulative.records = checked_records(cumulative.records, overflow_child.records)?;
            cumulative.logical = capped_total(cumulative.logical, overflow_child.logical);
            branch.children[count] = Child {
                index: overflow_child.index,
                references,
                records: cumulative.records,
                logical: cumulative.logical,
            };
            branch.header.count += 1;
            branch.header.references = references;
            branch.header.records = cumulative.records;
            branch.header.logical = cumulative.logical;
            branch.header.compressed = capped_total(branch.header.compressed, compressed);
            return Ok((pool.summary(index), None));
        }
        branch.header.references = references;
        branch.header.records = cumulative.records;
        branch.header.logical = cumulative.logical;
        let overflow_index = reserved.pop().expect("reserved branch overflow node");
        let mut new_branch =
            Node::<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>::empty_branch();
        new_branch.children[0] = Child {
            index: overflow_child.index,
            references: overflow_child.references,
            records: overflow_child.records,
            logical: overflow_child.logical,
        };
        new_branch.header.count = 1;
        new_branch.header.references = overflow_child.references;
        new_branch.header.records = overflow_child.records;
        new_branch.header.logical = overflow_child.logical;
        new_branch.header.compressed = pool.header(overflow_child.index).compressed;
        // SAFETY: reserved node is exclusively owned and will be linked by the parent.
        unsafe {
            pool.ptr(overflow_index).write(Node::<
                NODE_WORDS,
                BRANCH_CAPACITY,
                LEAF_CAPACITY,
                PREFIXES_PER_NODE,
            >::from_branch(new_branch))
        };
        return Ok((pool.summary(index), Some(pool.summary(overflow_index))));
    }
    branch.header.references = references;
    branch.header.records = cumulative.records;
    branch.header.logical = cumulative.logical;
    branch.header.compressed = capped_total(branch.header.compressed, compressed);
    Ok((pool.summary(index), None))
}

fn visit_node<
    I: ReferenceId,
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>(
    pool: &ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    index: u32,
    visit: &mut impl FnMut(I),
) {
    let header = pool.header(index);
    if header.kind == LEAF_KIND as u32 {
        // SAFETY: header identifies a live leaf.
        let leaf = unsafe {
            &*(&pool.node(index).leaf
                as *const ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
                .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
        };
        for id in leaf.references[..header.count as usize].iter().copied() {
            visit(I::from_raw(id));
        }
    } else {
        // SAFETY: header identifies a live branch.
        let branch = unsafe {
            &*(&pool.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
                .cast::<BranchNode<BRANCH_CAPACITY>>()
        };
        for child in branch.children[..header.count as usize].iter() {
            visit_node(pool, child.index, visit);
        }
    }
}

fn get_node<
    I: ReferenceId,
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>(
    pool: &ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    index: u32,
    ordinal: usize,
) -> Option<I> {
    let header = pool.header(index);
    if header.kind == LEAF_KIND as u32 {
        // SAFETY: header identifies a live leaf.
        let leaf = unsafe {
            &*(&pool.node(index).leaf
                as *const ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
                .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
        };
        return leaf
            .references
            .get(ordinal)
            .copied()
            .filter(|_| ordinal < header.count as usize)
            .map(I::from_raw);
    }
    // SAFETY: header identifies a live branch.
    let branch = unsafe {
        &*(&pool.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    let slot = branch.children[..header.count as usize]
        .partition_point(|child| child.references as usize <= ordinal);
    if slot == header.count as usize {
        return None;
    }
    let before = if slot == 0 { 0 } else { branch.children[slot - 1].references as usize };
    get_node(pool, branch.children[slot].index, ordinal - before)
}

fn prefix_node<
    I: ReferenceId,
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>(
    pool: &ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    index: u32,
    ordinal: usize,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<(u64, u64)> {
    let header = pool.header(index);
    if header.kind == LEAF_KIND as u32 {
        // SAFETY: header identifies a live leaf.
        let leaf = unsafe {
            &*(&pool.node(index).leaf
                as *const ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
                .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
        };
        return prefix_pooled_leaf(leaf, ordinal, INLINE_CAPACITY, measure);
    }
    // SAFETY: header identifies a live branch.
    let branch = unsafe {
        &*(&pool.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    let slot = branch.children[..header.count as usize]
        .partition_point(|child| child.references as usize <= ordinal);
    let before = if slot == 0 { Child::default() } else { branch.children[slot - 1] };
    if slot == header.count as usize {
        return Ok((header.records, header.logical));
    }
    let sub = prefix_node(
        pool,
        branch.children[slot].index,
        ordinal - before.references as usize,
        measure,
    )?;
    Ok((checked_records(before.records, sub.0)?, capped_total(before.logical, sub.1)))
}

fn prefix_pooled_leaf<
    I: ReferenceId,
    const LEAF_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
>(
    leaf: &LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>,
    ordinal: usize,
    cumulative_stride: usize,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<(u64, u64)> {
    let complete = ordinal / cumulative_stride;
    let mut total = if complete == 0 { Prefix::default() } else { leaf.prefixes[complete - 1] };
    let start = complete * cumulative_stride;
    for id in leaf.references[start..ordinal].iter().copied() {
        let (records, logical) = measure(I::from_raw(id))?;
        total.records = checked_records(total.records, records)?;
        total.logical = capped_total(total.logical, logical);
    }
    Ok((total.records, total.logical))
}

fn find_ids<I: ReferenceId>(
    ids: &[I],
    target: u64,
    by_records: bool,
    base_index: usize,
    base_records: u64,
    base_logical: u64,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<Option<(usize, I, u64, u64)>> {
    let (mut records, mut logical) = (base_records, base_logical);
    for (at, id) in ids.iter().copied().enumerate() {
        let (extent_records, extent_logical) = measure(id)?;
        let begin = if by_records { records } else { logical };
        let size = if by_records { extent_records } else { extent_logical };
        let end = advance(begin, size, by_records)?;
        if size != 0 && target >= begin && target < end {
            return Ok(Some((base_index + at, id, records, logical)));
        }
        records = checked_records(records, extent_records)?;
        logical = capped_total(logical, extent_logical);
    }
    Ok(None)
}

fn find_sparse<I: ReferenceId>(
    ids: &[I],
    prefixes: &[Prefix],
    target: u64,
    by_records: bool,
    base_index: usize,
    base_records: u64,
    base_logical: u64,
    cumulative_stride: usize,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<Option<(usize, I, u64, u64)>> {
    let prefix_at = prefixes.partition_point(|prefix| {
        if by_records { prefix.records <= target } else { prefix.logical <= target }
    });
    let complete = prefix_at;
    let before = if complete == 0 { Prefix::default() } else { prefixes[complete - 1] };
    let records = checked_records(base_records, before.records)?;
    let logical = capped_total(base_logical, before.logical);
    let end = (complete * cumulative_stride + cumulative_stride).min(ids.len());
    find_ids(
        &ids[complete * cumulative_stride..end],
        target,
        by_records,
        base_index + complete * cumulative_stride,
        records,
        logical,
        measure,
    )
}

fn find_node<
    I: ReferenceId,
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>(
    pool: &ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    index: u32,
    target: u64,
    by_records: bool,
    base_index: usize,
    base_records: u64,
    base_logical: u64,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<Option<(usize, I, u64, u64)>> {
    let header = pool.header(index);
    if header.kind == LEAF_KIND as u32 {
        // SAFETY: header identifies a live leaf.
        let leaf = unsafe {
            &*(&pool.node(index).leaf
                as *const ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
                .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
        };
        return find_pooled_sparse(
            leaf,
            header.count as usize,
            target,
            by_records,
            base_index,
            base_records,
            base_logical,
            INLINE_CAPACITY,
            measure,
        );
    }
    // SAFETY: header identifies a live branch.
    let branch = unsafe {
        &*(&pool.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    let children = &branch.children[..header.count as usize];
    let selected = children.partition_point(|child| {
        if by_records { child.records <= target } else { child.logical <= target }
    });
    if selected == children.len() {
        return Ok(None);
    }
    let before = if selected == 0 { Child::default() } else { children[selected - 1] };
    let subtarget = target - if by_records { before.records } else { before.logical };
    // Carry the selected child's starting offset down; child nodes keep local totals.
    find_node(
        pool,
        children[selected].index,
        subtarget,
        by_records,
        base_index + before.references as usize,
        checked_records(base_records, before.records)?,
        capped_total(base_logical, before.logical),
        measure,
    )
}

fn find_pooled_sparse<
    I: ReferenceId,
    const LEAF_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
>(
    leaf: &LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>,
    count: usize,
    target: u64,
    by_records: bool,
    base_index: usize,
    base_records: u64,
    base_logical: u64,
    cumulative_stride: usize,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<Option<(usize, I, u64, u64)>> {
    let prefixes = &leaf.prefixes[..count / cumulative_stride];
    let complete = prefixes.partition_point(|prefix| {
        if by_records { prefix.records <= target } else { prefix.logical <= target }
    });
    let before = if complete == 0 { Prefix::default() } else { prefixes[complete - 1] };
    // `target` is local to this leaf. Keep the leaf-local running totals for
    // the search, and add the carried parent offset only to the result.
    let mut local_records = before.records;
    let mut local_logical = before.logical;
    let start = complete * cumulative_stride;
    let end = (start + cumulative_stride).min(count);
    for (at, raw_id) in leaf.references[start..end].iter().copied().enumerate() {
        let id = I::from_raw(raw_id);
        let (extent_records, extent_logical) = measure(id)?;
        let begin = if by_records { local_records } else { local_logical };
        let size = if by_records { extent_records } else { extent_logical };
        let end = advance(begin, size, by_records)?;
        if size != 0 && target >= begin && target < end {
            return Ok(Some((
                base_index + start + at,
                id,
                checked_records(base_records, local_records)?,
                capped_total(base_logical, local_logical),
            )));
        }
        local_records = checked_records(local_records, extent_records)?;
        local_logical = capped_total(local_logical, extent_logical);
    }
    Ok(None)
}
