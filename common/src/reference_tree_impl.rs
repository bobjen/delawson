//! Ordered extent or stream references, indexed by record and logical position.
//!
//! Small streams keep references inline or in a compact array. Larger streams
//! use a variable-sized sparse-prefix leaf, then a pooled B-tree. Every tree
//! branch stores cumulative child totals, so lookup descends by record or byte
//! position instead of scanning prior extents.

use crate::ids::{ExtentId, StreamId};
use crate::{Error, Result};
use pool::{Pool as FixedPool, PoolItem};
use std::mem::{ManuallyDrop, MaybeUninit, align_of, size_of};

/// The SN extent-reference and DN stream-reference trees share a fixed layout:
/// 16 entries between cumulative prefixes and 1,024 entries per leaf.
pub const REFERENCE_INLINE_CAPACITY: usize = 1 << 4;
pub const REFERENCE_LEAF_CAPACITY: usize = 1 << 10;
pub const REFERENCE_PREFIXES_PER_NODE: usize = REFERENCE_LEAF_CAPACITY / REFERENCE_INLINE_CAPACITY;

pub const SN_REFILL_BYTES_LOG2: usize = 16;
pub const DN_REFILL_BYTES_LOG2: usize = 16;

const LEAF_KIND: u8 = 1;
const BRANCH_KIND: u8 = 2;
const NONE: u32 = u32::MAX;

#[derive(Clone, Copy, Default)]
struct Prefix {
    records: u64,
    logical: u64,
    extent_count: u64,
    unknown_extent_count: u32,
    _extent_count_pad: u32,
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
    /// Total compressed bytes in this node's subtree. This is not a
    /// searchable offset; later extent changes may leave the total stale.
    compressed: u64,
    /// Known reference extent_count in this subtree. Each node starts at zero.
    extent_count: u64,
    /// References whose extent_count is not known yet. They count as one for routing.
    unknown_extent_count: u32,
    _extent_count_pad: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct Child {
    index: u32,
    /// Cumulative totals through this child, relative to the containing branch.
    references: u32,
    records: u64,
    logical: u64,
    /// Cumulative known extent_count through this child, relative to its parent.
    extent_count: u64,
    /// Cumulative unknown-extent_count references through this child.
    unknown_extent_count: u32,
    _extent_count_pad: u32,
}

const NODE_ALIGNMENT_BYTES: usize = 64;

const fn node_bytes_for_leaf(leaf_capacity: usize, prefixes: usize) -> usize {
    let bytes =
        size_of::<Header>() + leaf_capacity * size_of::<u32>() + prefixes * size_of::<Prefix>();
    (bytes + NODE_ALIGNMENT_BYTES - 1) & !(NODE_ALIGNMENT_BYTES - 1)
}

const fn branch_capacity_for_node(node_bytes: usize) -> usize {
    (node_bytes - size_of::<Header>()) / size_of::<Child>()
}

const fn refill_nodes_for_node(refill_bytes_log2: usize, node_bytes: usize) -> u32 {
    ((1usize << refill_bytes_log2) / node_bytes) as u32
}

pub const REFERENCE_NODE_BYTES: usize =
    node_bytes_for_leaf(REFERENCE_LEAF_CAPACITY, REFERENCE_PREFIXES_PER_NODE);
pub const REFERENCE_NODE_WORDS: usize = REFERENCE_NODE_BYTES / size_of::<u64>();
pub const REFERENCE_BRANCH_CAPACITY: usize = branch_capacity_for_node(REFERENCE_NODE_BYTES);
pub const SN_REFILL_NODES: u32 = refill_nodes_for_node(SN_REFILL_BYTES_LOG2, REFERENCE_NODE_BYTES);
pub const DN_REFILL_NODES: u32 = refill_nodes_for_node(DN_REFILL_BYTES_LOG2, REFERENCE_NODE_BYTES);

#[repr(C)]
#[derive(Clone, Copy)]
struct LeafNode<const LEAF_CAPACITY: usize, const PREFIXES_PER_NODE: usize> {
    header: Header,
    references: [u32; LEAF_CAPACITY],
    /// Inclusive cumulative totals after each full stride and the final partial stride.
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
    const NODE_WORDS: usize = REFERENCE_NODE_WORDS,
    const INLINE_CAPACITY: usize = REFERENCE_INLINE_CAPACITY,
    const PREFIXES_PER_NODE: usize = REFERENCE_PREFIXES_PER_NODE,
    const BRANCH_CAPACITY: usize = REFERENCE_BRANCH_CAPACITY,
    const LEAF_CAPACITY: usize = REFERENCE_LEAF_CAPACITY,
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
            || !LEAF_CAPACITY.is_power_of_two()
            || size_of::<Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>>()
                != node_bytes
            || align_of::<Node<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>>()
                > 64
            || LEAF_CAPACITY * size_of::<u32>()
                + PREFIXES_PER_NODE * size_of::<Prefix>()
                + size_of::<Header>()
                > node_bytes
            || BRANCH_CAPACITY != (node_bytes - size_of::<Header>()) / size_of::<Child>()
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
            extent_count: header.extent_count,
            unknown_extent_count: header.unknown_extent_count,
            _extent_count_pad: 0,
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
    compressed: u64,
}

impl<I: ReferenceId> SparseLeaf<I> {
    fn from_ids(
        ids: Vec<I>,
        leaf_capacity: usize,
        cumulative_stride: usize,
        mut measure: impl FnMut(I) -> Result<(u64, u64, u64)>,
        mut measure_extent_count: impl FnMut(I) -> Result<Option<u64>>,
    ) -> Result<Self> {
        let capacity = ids.len().next_power_of_two().max(1).min(leaf_capacity);
        let mut references = Vec::new();
        references
            .try_reserve_exact(capacity)
            .map_err(|error| Error::new(format!("reserve sparse reference leaf: {error}")))?;
        references.extend(ids);
        let mut prefixes = Vec::new();
        prefixes
            .try_reserve_exact(capacity.div_ceil(cumulative_stride))
            .map_err(|error| Error::new(format!("reserve sparse reference prefixes: {error}")))?;
        let (mut records, mut logical, mut compressed) = (0u64, 0u64, 0u64);
        let (mut extent_count, mut unknown_extent_count) = (0u64, 0u32);
        for (index, id) in references.iter().copied().enumerate() {
            let (extent_records, extent_logical, extent_compressed) = measure(id)?;
            records = checked_records(records, extent_records)?;
            logical = capped_total(logical, extent_logical);
            compressed = capped_total(compressed, extent_compressed);
            (extent_count, unknown_extent_count) = add_reference_extent_count(
                extent_count,
                unknown_extent_count,
                measure_extent_count(id)?,
            )?;
            if (index + 1).is_multiple_of(cumulative_stride) {
                prefixes.push(Prefix {
                    records,
                    logical,
                    extent_count,
                    unknown_extent_count,
                    _extent_count_pad: 0,
                });
            }
        }
        if !references.len().is_multiple_of(cumulative_stride) {
            // Keep a rounded-up final prefix for the partial tail. It serves
            // as the tail's upper bound in searches and caches the leaf total.
            prefixes.push(Prefix {
                records,
                logical,
                extent_count,
                unknown_extent_count,
                _extent_count_pad: 0,
            });
        }
        Ok(Self { references, prefixes, capacity, compressed })
    }
}

/// An ordered reference sequence owned by a stream or object.
///
/// It is intentionally not `Clone`: a pooled tree has a single owner, and
/// concatenation builds a new tree rather than sharing mutable node ownership.
pub struct References<
    I: ReferenceId,
    const NODE_WORDS: usize = REFERENCE_NODE_WORDS,
    const INLINE_CAPACITY: usize = REFERENCE_INLINE_CAPACITY,
    const PREFIXES_PER_NODE: usize = REFERENCE_PREFIXES_PER_NODE,
    const BRANCH_CAPACITY: usize = REFERENCE_BRANCH_CAPACITY,
    const LEAF_CAPACITY: usize = REFERENCE_LEAF_CAPACITY,
    const REFILL_NODES: u32 = SN_REFILL_NODES,
> {
    repr: Repr<I>,
    len: u32,
    records: u64,
    logical: u64,
    extent_count: u64,
    unknown_extent_count: u32,
}

pub type SnReferenceTreePool = ReferenceTreePool<
    REFERENCE_NODE_WORDS,
    REFERENCE_INLINE_CAPACITY,
    REFERENCE_PREFIXES_PER_NODE,
    REFERENCE_BRANCH_CAPACITY,
    REFERENCE_LEAF_CAPACITY,
    SN_REFILL_NODES,
>;
pub type DnReferenceTreePool = ReferenceTreePool<
    REFERENCE_NODE_WORDS,
    REFERENCE_INLINE_CAPACITY,
    REFERENCE_PREFIXES_PER_NODE,
    REFERENCE_BRANCH_CAPACITY,
    REFERENCE_LEAF_CAPACITY,
    DN_REFILL_NODES,
>;

pub type ExtentRefs = References<
    ExtentId,
    REFERENCE_NODE_WORDS,
    REFERENCE_INLINE_CAPACITY,
    REFERENCE_PREFIXES_PER_NODE,
    REFERENCE_BRANCH_CAPACITY,
    REFERENCE_LEAF_CAPACITY,
    SN_REFILL_NODES,
>;
pub type StreamRefs = References<
    StreamId,
    REFERENCE_NODE_WORDS,
    REFERENCE_INLINE_CAPACITY,
    REFERENCE_PREFIXES_PER_NODE,
    REFERENCE_BRANCH_CAPACITY,
    REFERENCE_LEAF_CAPACITY,
    DN_REFILL_NODES,
>;

#[cfg(test)]
mod tests {
    use super::{ExtentRefs, REFERENCE_LEAF_CAPACITY, SnReferenceTreePool};
    use crate::ids::ExtentId;

    #[test]
    fn tree_prefix_visits_requested_references_across_branch_children() {
        let pool = SnReferenceTreePool::new(64).unwrap();
        let ids: Vec<_> = (0..(REFERENCE_LEAF_CAPACITY * 4) as u32).map(ExtentId::new).collect();
        let references = ExtentRefs::from_ids(&pool, ids.clone(), |_| Ok((1, 2, 3))).unwrap();

        for count in [REFERENCE_LEAF_CAPACITY * 3, REFERENCE_LEAF_CAPACITY * 4] {
            let mut actual = Vec::new();
            references.for_each_prefix(&pool, count, |id| actual.push(id));
            assert_eq!(actual, ids[..count]);
        }

        let mut references = references;
        references.clear(&pool);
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
        Self {
            repr: Repr::Empty,
            len: 0,
            records: 0,
            logical: 0,
            extent_count: 0,
            unknown_extent_count: 0,
        }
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

    /// Sum known reference extent_counts and count references whose extent_count is unknown.
    pub fn extent_count_total(&self) -> (u64, u32) {
        (self.extent_count, self.unknown_extent_count)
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
            Repr::Leaf(leaf) => Ok(leaf.compressed),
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
        Self::from_ids_with_extent_count(pool, ids, &mut measure, |_| Ok(Some(1)))
    }

    /// Build a reference sequence whose references also carry a searchable extent_count.
    /// `None` extent_counts are counted separately and route as one reference.
    pub fn from_ids_with_extent_count(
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
        mut measure_extent_count: impl FnMut(I) -> Result<Option<u64>>,
    ) -> Result<Self> {
        let len = u32::try_from(ids.len())
            .map_err(|_| Error::new("SN stream extent-reference count exceeds u32"))?;
        let mut records = 0u64;
        let mut logical = 0u64;
        let (mut extent_count, mut unknown_extent_count) = (0u64, 0u32);
        for &id in &ids {
            if id.is_none() {
                return Err(Error::new("reference sequence cannot contain a NONE id"));
            }
            let (extent_records, extent_logical, _) = measure(id)?;
            records = checked_records(records, extent_records)?;
            logical = capped_total(logical, extent_logical);
            (extent_count, unknown_extent_count) = add_reference_extent_count(
                extent_count,
                unknown_extent_count,
                measure_extent_count(id)?,
            )?;
        }
        let repr = if ids.is_empty() {
            Repr::Empty
        } else if ids.len() == 1 {
            Repr::One(ids[0])
        } else if ids.len() <= INLINE_CAPACITY {
            Repr::Array(SmallArray::from_ids(ids, INLINE_CAPACITY)?)
        } else if ids.len() <= LEAF_CAPACITY {
            Repr::Leaf(SparseLeaf::from_ids(
                ids,
                LEAF_CAPACITY,
                INLINE_CAPACITY,
                |id| measure(id),
                |id| measure_extent_count(id),
            )?)
        } else {
            Repr::Tree { root: build_tree(pool, &ids, &mut measure, &mut measure_extent_count)? }
        };
        Ok(Self { repr, len, records, logical, extent_count, unknown_extent_count })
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
        self.push_with_extent_count(
            pool,
            id,
            records,
            logical,
            compressed,
            Some(1),
            &mut measure,
            |_| Ok(Some(1)),
        )
    }

    pub fn push_with_extent_count(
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
        extent_count: Option<u64>,
        mut measure: impl FnMut(I) -> Result<(u64, u64, u64)>,
        mut measure_extent_count: impl FnMut(I) -> Result<Option<u64>>,
    ) -> Result<()> {
        if id.is_none() {
            return Err(Error::new("reference sequence cannot contain a NONE id"));
        }
        let new_records = checked_records(self.records, records)?;
        let new_logical = capped_total(self.logical, logical);
        let new_len =
            self.len.checked_add(1).ok_or_else(|| Error::new("reference count exceeds u32"))?;
        let (new_extent_count, new_unknown_extent_count) =
            add_reference_extent_count(self.extent_count, self.unknown_extent_count, extent_count)?;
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
                self.repr = Repr::Leaf(SparseLeaf::from_ids(
                    ids,
                    LEAF_CAPACITY,
                    INLINE_CAPACITY,
                    |id| measure(id),
                    |id| measure_extent_count(id),
                )?);
            }
            Repr::Leaf(leaf) if leaf.references.len() < LEAF_CAPACITY => {
                if leaf.references.len() == leaf.capacity {
                    let capacity = (leaf.capacity * 2).min(LEAF_CAPACITY);
                    leaf.references.try_reserve_exact(capacity - leaf.references.len()).map_err(
                        |error| Error::new(format!("grow sparse reference leaf: {error}")),
                    )?;
                    leaf.prefixes
                        .try_reserve_exact(capacity.div_ceil(INLINE_CAPACITY) - leaf.prefixes.len())
                        .map_err(|error| {
                            Error::new(format!("grow sparse reference prefixes: {error}"))
                        })?;
                    leaf.capacity = capacity;
                }
                leaf.references.push(id);
                leaf.compressed = capped_total(leaf.compressed, compressed);
                let count = leaf.references.len();
                let prefix_index = count.div_ceil(INLINE_CAPACITY) - 1;
                let prefix = Prefix {
                    records: new_records,
                    logical: new_logical,
                    extent_count: new_extent_count,
                    unknown_extent_count: new_unknown_extent_count,
                    _extent_count_pad: 0,
                };
                if prefix_index == leaf.prefixes.len() {
                    leaf.prefixes.push(prefix);
                } else {
                    leaf.prefixes[prefix_index] = prefix;
                }
            }
            Repr::Leaf(leaf) => {
                let mut ids = leaf.references.clone();
                ids.push(id);
                let root = build_tree(pool, &ids, &mut measure, &mut measure_extent_count)?;
                self.repr = Repr::Tree { root };
            }
            Repr::Tree { root } => {
                append_tree(pool, root, id.raw(), records, logical, compressed, extent_count)?
            }
        }
        self.len = new_len;
        self.records = new_records;
        self.logical = new_logical;
        self.extent_count = new_extent_count;
        self.unknown_extent_count = new_unknown_extent_count;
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

    /// Visit the first count references without walking the remaining suffix.
    pub fn for_each_prefix(
        &self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        count: usize,
        mut visit: impl FnMut(I),
    ) {
        let count = count.min(self.len());
        match &self.repr {
            Repr::Empty => {}
            Repr::One(id) => {
                if count != 0 {
                    visit(*id);
                }
            }
            Repr::Array(ids) => ids.references[..count].iter().copied().for_each(visit),
            Repr::Leaf(leaf) => leaf.references[..count].iter().copied().for_each(visit),
            Repr::Tree { root } => visit_prefix_node(pool, *root, count, &mut visit),
        }
    }
    /// Add the final reference's newly known lengths when an open tail is sealed.
    pub fn increase_last(
        &mut self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        records: u64,
        logical: u64,
        compressed: u64,
    ) -> Result<()> {
        if self.len == 0 {
            return Err(Error::new("cannot update the tail of an empty reference list"));
        }
        let new_records = checked_records(self.records, records)?;
        let new_logical = capped_total(self.logical, logical);
        match &mut self.repr {
            Repr::Empty => unreachable!(),
            Repr::One(_) | Repr::Array(_) => {}
            Repr::Leaf(leaf) => {
                leaf.compressed = capped_total(leaf.compressed, compressed);
                let prefix = leaf.prefixes.last_mut().expect("nonempty leaf has a prefix");
                prefix.records = checked_records(prefix.records, records)?;
                prefix.logical = capped_total(prefix.logical, logical);
            }
            Repr::Tree { root } => {
                increase_tree_last(pool, *root, records, logical, compressed)?;
            }
        }
        self.records = new_records;
        self.logical = new_logical;
        Ok(())
    }
    /// Remove an open tail that was inserted with zero lengths and never finalized.
    pub fn pop_zero_tail(
        &mut self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
    ) -> Option<I> {
        if self.len == 0 {
            return None;
        }
        let id = self.get(pool, self.len() - 1).expect("tail index is in range");
        match &mut self.repr {
            Repr::Empty => unreachable!(),
            Repr::One(_) => self.repr = Repr::Empty,
            Repr::Array(items) => {
                items.references.pop();
            }
            Repr::Leaf(leaf) => {
                leaf.references.pop();
                leaf.prefixes.truncate(leaf.references.len().div_ceil(INLINE_CAPACITY));
            }
            Repr::Tree { root } => pop_tree_tail(pool, *root),
        }
        self.len -= 1;
        self.extent_count -= 1;
        Some(id)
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

    /// Known cumulative extent_count and unknown-extent_count reference count before `index`.
    /// A tree descends using its branch summaries and scans only one bounded leaf.
    pub fn prefix_extent_count(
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
        mut measure_extent_count: impl FnMut(I) -> Result<Option<u64>>,
    ) -> Result<Option<(u64, u32)>> {
        if index > self.len() {
            return Ok(None);
        }
        match &self.repr {
            Repr::Empty => Ok(Some((0, 0))),
            Repr::One(id) => {
                prefix_extent_count_ids(std::slice::from_ref(id), index, &mut measure_extent_count)
                    .map(Some)
            }
            Repr::Array(ids) => {
                prefix_extent_count_ids(&ids.references, index, &mut measure_extent_count).map(Some)
            }
            Repr::Leaf(leaf) => prefix_sparse_extent_count(
                &leaf.references,
                &leaf.prefixes,
                index,
                INLINE_CAPACITY,
                |id| id,
                &mut measure_extent_count,
            )
            .map(Some),
            Repr::Tree { root } => {
                prefix_extent_count_node(pool, *root, index, &mut measure_extent_count).map(Some)
            }
        }
    }

    /// Find the reference containing the extent-count ordinal. Unknown extent_counts route
    /// as one so an open tail remains addressable until its final count is known.
    pub fn index_by_extent_count(
        &self,
        pool: &ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        target: u64,
        mut measure_extent_count: impl FnMut(I) -> Result<Option<u64>>,
    ) -> Result<Option<usize>> {
        match &self.repr {
            Repr::Empty => Ok(None),
            Repr::One(id) => find_extent_count_ids(
                std::slice::from_ref(id),
                target,
                0,
                &mut measure_extent_count,
            ),
            Repr::Array(ids) => {
                find_extent_count_ids(&ids.references, target, 0, &mut measure_extent_count)
            }
            Repr::Leaf(leaf) => find_sparse_extent_count(
                &leaf.references,
                &leaf.prefixes,
                target,
                0,
                INLINE_CAPACITY,
                |id| id,
                &mut measure_extent_count,
            ),
            Repr::Tree { root } => {
                find_extent_count_node(pool, *root, target, 0, &mut measure_extent_count)
            }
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

const fn max_reference_tree_branches() -> usize {
    let mut nodes =
        ((u32::MAX as u64) + REFERENCE_LEAF_CAPACITY as u64 - 1) / REFERENCE_LEAF_CAPACITY as u64;
    let mut branches = 0;
    while nodes > 1 {
        nodes = (nodes + REFERENCE_BRANCH_CAPACITY as u64 - 1) / REFERENCE_BRANCH_CAPACITY as u64;
        branches += 1;
    }
    branches
}

const CURSOR_BRANCH_DEPTH: usize = max_reference_tree_branches();
const CURSOR_NEARBY_REFERENCES: usize = 16;

#[derive(Clone, Copy)]
struct CursorBranch {
    node: u32,
    child: u16,
}

type CursorPath = [MaybeUninit<CursorBranch>; CURSOR_BRANCH_DEPTH];

fn empty_cursor_path() -> CursorPath {
    [MaybeUninit::uninit(); CURSOR_BRANCH_DEPTH]
}

fn cursor_path_entry(path: &CursorPath, level: usize) -> CursorBranch {
    // SAFETY: cursor descent writes each branch before increasing depth, and
    // callers only read entries below the recorded depth.
    unsafe { path[level].assume_init() }
}

#[derive(Clone, Copy)]
enum CursorLocation {
    Flat { index: usize },
    Tree { branches: CursorPath, depth: usize, leaf: u32, leaf_slot: usize },
}

#[derive(Clone, Copy)]
enum CursorTarget {
    Ordinal(usize),
    Record(u64),
    Logical(u64),
}

struct LocatedCursor {
    ordinal: usize,
    records: u64,
    logical: u64,
    location: CursorLocation,
}

/// A stack-resident position in an immutable reference sequence.
///
/// Tree cursors retain the branch path, so nearby moves reuse it. Keep the
/// sequence and its pool immutable for the cursor's lifetime.
#[derive(Clone, Copy)]
pub struct ReferenceCursor<
    'a,
    I: ReferenceId,
    const NODE_WORDS: usize = REFERENCE_NODE_WORDS,
    const INLINE_CAPACITY: usize = REFERENCE_INLINE_CAPACITY,
    const PREFIXES_PER_NODE: usize = REFERENCE_PREFIXES_PER_NODE,
    const BRANCH_CAPACITY: usize = REFERENCE_BRANCH_CAPACITY,
    const LEAF_CAPACITY: usize = REFERENCE_LEAF_CAPACITY,
    const REFILL_NODES: u32 = SN_REFILL_NODES,
> {
    sequence: &'a References<
        I,
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    pool: &'a ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    location: CursorLocation,
    ordinal: usize,
    records: u64,
    logical: u64,
}

pub type ExtentRefsCursor<'a> = ReferenceCursor<
    'a,
    ExtentId,
    REFERENCE_NODE_WORDS,
    REFERENCE_INLINE_CAPACITY,
    REFERENCE_PREFIXES_PER_NODE,
    REFERENCE_BRANCH_CAPACITY,
    REFERENCE_LEAF_CAPACITY,
    SN_REFILL_NODES,
>;
pub type StreamRefsCursor<'a> = ReferenceCursor<
    'a,
    StreamId,
    REFERENCE_NODE_WORDS,
    REFERENCE_INLINE_CAPACITY,
    REFERENCE_PREFIXES_PER_NODE,
    REFERENCE_BRANCH_CAPACITY,
    REFERENCE_LEAF_CAPACITY,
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
    pub fn cursor_at_ordinal<'a>(
        &'a self,
        pool: &'a ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        ordinal: usize,
        mut measure: impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<
        Option<
            ReferenceCursor<
                'a,
                I,
                NODE_WORDS,
                INLINE_CAPACITY,
                PREFIXES_PER_NODE,
                BRANCH_CAPACITY,
                LEAF_CAPACITY,
                REFILL_NODES,
            >,
        >,
    > {
        Self::locate_cursor(self, pool, CursorTarget::Ordinal(ordinal), &mut measure)
    }

    pub fn cursor_at_record<'a>(
        &'a self,
        pool: &'a ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        record: u64,
        mut measure: impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<
        Option<
            ReferenceCursor<
                'a,
                I,
                NODE_WORDS,
                INLINE_CAPACITY,
                PREFIXES_PER_NODE,
                BRANCH_CAPACITY,
                LEAF_CAPACITY,
                REFILL_NODES,
            >,
        >,
    > {
        Self::locate_cursor(self, pool, CursorTarget::Record(record), &mut measure)
    }

    pub fn cursor_at_logical<'a>(
        &'a self,
        pool: &'a ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        logical: u64,
        mut measure: impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<
        Option<
            ReferenceCursor<
                'a,
                I,
                NODE_WORDS,
                INLINE_CAPACITY,
                PREFIXES_PER_NODE,
                BRANCH_CAPACITY,
                LEAF_CAPACITY,
                REFILL_NODES,
            >,
        >,
    > {
        Self::locate_cursor(self, pool, CursorTarget::Logical(logical), &mut measure)
    }

    fn locate_cursor<'a>(
        &'a self,
        pool: &'a ReferenceTreePool<
            NODE_WORDS,
            INLINE_CAPACITY,
            PREFIXES_PER_NODE,
            BRANCH_CAPACITY,
            LEAF_CAPACITY,
            REFILL_NODES,
        >,
        target: CursorTarget,
        measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<
        Option<
            ReferenceCursor<
                'a,
                I,
                NODE_WORDS,
                INLINE_CAPACITY,
                PREFIXES_PER_NODE,
                BRANCH_CAPACITY,
                LEAF_CAPACITY,
                REFILL_NODES,
            >,
        >,
    > {
        let located = match &self.repr {
            Repr::Empty => None,
            Repr::One(id) => locate_flat(std::slice::from_ref(id), target, 0, measure)?,
            Repr::Array(ids) => locate_flat(&ids.references, target, 0, measure)?,
            Repr::Leaf(leaf) => {
                locate_sparse(&leaf.references, &leaf.prefixes, target, INLINE_CAPACITY, measure)?
            }
            Repr::Tree { root } => {
                locate_cursor_node::<
                    I,
                    NODE_WORDS,
                    INLINE_CAPACITY,
                    PREFIXES_PER_NODE,
                    BRANCH_CAPACITY,
                    LEAF_CAPACITY,
                    REFILL_NODES,
                >(pool, *root, target, 0, 0, 0, empty_cursor_path(), 0, measure)?
            }
        };
        Ok(located.map(|located| ReferenceCursor {
            sequence: self,
            pool,
            location: located.location,
            ordinal: located.ordinal,
            records: located.records,
            logical: located.logical,
        }))
    }
}

fn locate_flat<I: ReferenceId>(
    ids: &[I],
    target: CursorTarget,
    base_ordinal: usize,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<Option<LocatedCursor>> {
    let found = match target {
        CursorTarget::Ordinal(ordinal) => {
            if ordinal >= ids.len() {
                return Ok(None);
            }
            let (records, logical) = prefix_ids(ids, ordinal, measure)?;
            Some((ordinal, ids[ordinal], records, logical))
        }
        CursorTarget::Record(record) => find_ids(ids, record, true, 0, 0, 0, measure)?,
        CursorTarget::Logical(logical) => find_ids(ids, logical, false, 0, 0, 0, measure)?,
    };
    Ok(found.map(|(index, _, records, logical)| LocatedCursor {
        ordinal: base_ordinal + index,
        records,
        logical,
        location: CursorLocation::Flat { index },
    }))
}

fn locate_sparse<I: ReferenceId>(
    ids: &[I],
    prefixes: &[Prefix],
    target: CursorTarget,
    stride: usize,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<Option<LocatedCursor>> {
    let found = match target {
        CursorTarget::Ordinal(ordinal) => {
            if ordinal >= ids.len() {
                return Ok(None);
            }
            let (records, logical) = prefix_sparse(ids, prefixes, ordinal, stride, measure)?;
            Some((ordinal, ids[ordinal], records, logical))
        }
        CursorTarget::Record(record) => {
            find_sparse(ids, prefixes, record, true, 0, 0, 0, stride, measure)?
        }
        CursorTarget::Logical(logical) => {
            find_sparse(ids, prefixes, logical, false, 0, 0, 0, stride, measure)?
        }
    };
    Ok(found.map(|(index, _, records, logical)| LocatedCursor {
        ordinal: index,
        records,
        logical,
        location: CursorLocation::Flat { index },
    }))
}

fn locate_cursor_node<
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
    target: CursorTarget,
    base_ordinal: usize,
    base_records: u64,
    base_logical: u64,
    mut branches: CursorPath,
    depth: usize,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<Option<LocatedCursor>> {
    let header = pool.header(index);
    if header.kind == LEAF_KIND as u32 {
        let leaf = leaf_ref(pool, index);
        let found = match target {
            CursorTarget::Ordinal(ordinal) => {
                let ordinal = ordinal;
                if ordinal >= header.count as usize {
                    return Ok(None);
                }
                let (records, logical) =
                    prefix_pooled_leaf(leaf, ordinal, INLINE_CAPACITY, measure)?;
                Some((ordinal, I::from_raw(leaf.references[ordinal]), records, logical))
            }
            CursorTarget::Record(record) => find_pooled_sparse(
                leaf,
                header.count as usize,
                record,
                true,
                0,
                0,
                0,
                INLINE_CAPACITY,
                measure,
            )?,
            CursorTarget::Logical(logical) => find_pooled_sparse(
                leaf,
                header.count as usize,
                logical,
                false,
                0,
                0,
                0,
                INLINE_CAPACITY,
                measure,
            )?,
        };
        let Some((local_ordinal, _, records, logical)) = found else {
            return Ok(None);
        };
        return Ok(Some(LocatedCursor {
            ordinal: base_ordinal + local_ordinal,
            records: checked_records(base_records, records)?,
            logical: capped_total(base_logical, logical),
            location: CursorLocation::Tree {
                branches,
                depth,
                leaf: index,
                leaf_slot: local_ordinal,
            },
        }));
    }

    if depth >= CURSOR_BRANCH_DEPTH {
        return Err(Error::new("reference-tree cursor path exceeds its fixed stack depth"));
    }
    let branch = branch_ref(pool, index);
    let children = &branch.children[..header.count as usize];
    let selected = children.partition_point(|child| match target {
        CursorTarget::Ordinal(ordinal) => child.references as usize <= ordinal,
        CursorTarget::Record(record) => child.records <= record,
        CursorTarget::Logical(logical) => child.logical <= logical,
    });
    if selected == children.len() {
        return Ok(None);
    }
    let before = if selected == 0 { Child::default() } else { children[selected - 1] };
    let child_target = match target {
        CursorTarget::Ordinal(ordinal) => {
            CursorTarget::Ordinal(ordinal.saturating_sub(before.references as usize))
        }
        CursorTarget::Record(record) => CursorTarget::Record(record.saturating_sub(before.records)),
        CursorTarget::Logical(logical) => {
            CursorTarget::Logical(logical.saturating_sub(before.logical))
        }
    };
    branches[depth].write(CursorBranch { node: index, child: selected as u16 });
    locate_cursor_node::<
        I,
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >(
        pool,
        children[selected].index,
        child_target,
        base_ordinal + before.references as usize,
        checked_records(base_records, before.records)?,
        capped_total(base_logical, before.logical),
        branches,
        depth + 1,
        measure,
    )
}

fn leaf_ref<
    'a,
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>(
    pool: &'a ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    index: u32,
) -> &'a LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE> {
    // SAFETY: callers reached this live node from the owning reference sequence.
    unsafe {
        &*(&pool.node(index).leaf
            as *const ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
            .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
    }
}

fn branch_ref<
    'a,
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>(
    pool: &'a ReferenceTreePool<
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >,
    index: u32,
) -> &'a BranchNode<BRANCH_CAPACITY> {
    // SAFETY: callers reached this live node from the owning reference sequence.
    unsafe {
        &*(&pool.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    }
}

impl<
    'a,
    I: ReferenceId,
    const NODE_WORDS: usize,
    const INLINE_CAPACITY: usize,
    const PREFIXES_PER_NODE: usize,
    const BRANCH_CAPACITY: usize,
    const LEAF_CAPACITY: usize,
    const REFILL_NODES: u32,
>
    ReferenceCursor<
        'a,
        I,
        NODE_WORDS,
        INLINE_CAPACITY,
        PREFIXES_PER_NODE,
        BRANCH_CAPACITY,
        LEAF_CAPACITY,
        REFILL_NODES,
    >
{
    pub fn current(&self) -> I {
        match (&self.sequence.repr, self.location) {
            (Repr::One(id), _) => *id,
            (Repr::Array(ids), CursorLocation::Flat { index }) => ids.references[index],
            (Repr::Leaf(leaf), CursorLocation::Flat { index }) => leaf.references[index],
            (Repr::Tree { .. }, CursorLocation::Tree { leaf, leaf_slot, .. }) => {
                I::from_raw(leaf_ref(self.pool, leaf).references[leaf_slot])
            }
            _ => unreachable!("cursor location matches its reference representation"),
        }
    }

    pub fn reference_ordinal(&self) -> usize {
        self.ordinal
    }

    /// Record number at the start of the current reference.
    pub fn record_number(&self) -> u64 {
        self.records
    }

    /// Logical byte offset at the start of the current reference.
    pub fn logical_offset(&self) -> u64 {
        self.logical
    }

    pub fn next(&mut self, mut measure: impl FnMut(I) -> Result<(u64, u64)>) -> Result<bool> {
        let Some(location) = self.next_location() else { return Ok(false) };
        let (records, logical) = measure(self.current())?;
        self.ordinal += 1;
        self.records = checked_records(self.records, records)?;
        self.logical = capped_total(self.logical, logical);
        self.location = location;
        Ok(true)
    }

    pub fn previous(&mut self, mut measure: impl FnMut(I) -> Result<(u64, u64)>) -> Result<bool> {
        let Some(location) = self.previous_location() else { return Ok(false) };
        let ordinal = self.ordinal - 1;
        let (records, logical) = self.prefix_for_location(location, ordinal, &mut measure)?;
        self.ordinal = ordinal;
        self.records = records;
        self.logical = logical;
        self.location = location;
        Ok(true)
    }

    pub fn reposition_by_ordinal(
        &mut self,
        ordinal: usize,
        mut measure: impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<bool> {
        if ordinal >= self.sequence.len() {
            return Ok(false);
        }
        let delta = ordinal.abs_diff(self.ordinal);
        if delta <= CURSOR_NEARBY_REFERENCES {
            let mut nearby = *self;
            while nearby.ordinal < ordinal {
                if !nearby.next(&mut measure)? {
                    return Ok(false);
                }
            }
            while nearby.ordinal > ordinal {
                if !nearby.previous(&mut measure)? {
                    return Ok(false);
                }
            }
            *self = nearby;
            return Ok(true);
        }
        self.reposition(CursorTarget::Ordinal(ordinal), &mut measure)
    }

    pub fn reposition_by_record(
        &mut self,
        record: u64,
        mut measure: impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<bool> {
        self.reposition_by_offset(record, true, &mut measure)
    }

    pub fn reposition_by_logical(
        &mut self,
        logical: u64,
        mut measure: impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<bool> {
        self.reposition_by_offset(logical, false, &mut measure)
    }

    fn reposition_by_offset(
        &mut self,
        target: u64,
        by_records: bool,
        measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<bool> {
        let mut nearby = *self;
        for _ in 0..=CURSOR_NEARBY_REFERENCES {
            let (records, logical) = measure(nearby.current())?;
            let (start, size) =
                if by_records { (nearby.records, records) } else { (nearby.logical, logical) };
            let end =
                if by_records { checked_records(start, size)? } else { capped_total(start, size) };
            if size != 0 && target >= start && target < end {
                *self = nearby;
                return Ok(true);
            }
            let moved = if target < start {
                nearby.previous(&mut *measure)?
            } else {
                nearby.next(&mut *measure)?
            };
            if !moved {
                break;
            }
        }
        self.reposition(
            if by_records { CursorTarget::Record(target) } else { CursorTarget::Logical(target) },
            measure,
        )
    }

    fn reposition(
        &mut self,
        target: CursorTarget,
        measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<bool> {
        let Some(cursor) = References::locate_cursor(self.sequence, self.pool, target, measure)?
        else {
            return Ok(false);
        };
        *self = cursor;
        Ok(true)
    }

    fn next_location(&self) -> Option<CursorLocation> {
        match self.location {
            CursorLocation::Flat { index } => (index + 1 < self.sequence.len())
                .then_some(CursorLocation::Flat { index: index + 1 }),
            CursorLocation::Tree { mut branches, depth, leaf, leaf_slot } => {
                let leaf_header = self.pool.header(leaf);
                if leaf_slot + 1 < leaf_header.count as usize {
                    return Some(CursorLocation::Tree {
                        branches,
                        depth,
                        leaf,
                        leaf_slot: leaf_slot + 1,
                    });
                }
                for level in (0..depth).rev() {
                    let path = cursor_path_entry(&branches, level);
                    let branch_header = self.pool.header(path.node);
                    if usize::from(path.child) + 1 >= branch_header.count as usize {
                        continue;
                    }
                    let next_path = CursorBranch { child: path.child + 1, ..path };
                    branches[level].write(next_path);
                    let next_child = branch_ref(self.pool, path.node).children
                        [usize::from(next_path.child)]
                    .index;
                    return self.descend_to_edge(branches, level + 1, next_child, false);
                }
                None
            }
        }
    }

    fn previous_location(&self) -> Option<CursorLocation> {
        match self.location {
            CursorLocation::Flat { index } => {
                index.checked_sub(1).map(|index| CursorLocation::Flat { index })
            }
            CursorLocation::Tree { mut branches, depth, leaf, leaf_slot } => {
                if leaf_slot != 0 {
                    return Some(CursorLocation::Tree {
                        branches,
                        depth,
                        leaf,
                        leaf_slot: leaf_slot - 1,
                    });
                }
                for level in (0..depth).rev() {
                    let path = cursor_path_entry(&branches, level);
                    if path.child == 0 {
                        continue;
                    }
                    let previous_path = CursorBranch { child: path.child - 1, ..path };
                    branches[level].write(previous_path);
                    let child = branch_ref(self.pool, path.node).children
                        [usize::from(previous_path.child)]
                    .index;
                    return self.descend_to_edge(branches, level + 1, child, true);
                }
                None
            }
        }
    }

    fn descend_to_edge(
        &self,
        mut branches: CursorPath,
        mut depth: usize,
        mut node: u32,
        rightmost: bool,
    ) -> Option<CursorLocation> {
        loop {
            let header = self.pool.header(node);
            if header.kind == LEAF_KIND as u32 {
                let slot = if rightmost { (header.count as usize).checked_sub(1)? } else { 0 };
                return Some(CursorLocation::Tree { branches, depth, leaf: node, leaf_slot: slot });
            }
            if depth >= CURSOR_BRANCH_DEPTH {
                return None;
            }
            let branch = branch_ref(self.pool, node);
            let child = if rightmost { (header.count as usize).checked_sub(1)? } else { 0 };
            branches[depth].write(CursorBranch { node, child: child as u16 });
            node = branch.children[child].index;
            depth += 1;
        }
    }

    fn prefix_for_location(
        &self,
        location: CursorLocation,
        ordinal: usize,
        measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
    ) -> Result<(u64, u64)> {
        match location {
            CursorLocation::Flat { index: _ } => Ok(self
                .sequence
                .prefix(self.pool, ordinal, measure)?
                .expect("cursor ordinal is within its sequence")),
            CursorLocation::Tree { branches, depth, leaf, leaf_slot } => {
                let (mut records, mut logical) = (0, 0);
                for level in 0..depth {
                    let path = cursor_path_entry(&branches, level);
                    if path.child == 0 {
                        continue;
                    }
                    let before =
                        branch_ref(self.pool, path.node).children[usize::from(path.child) - 1];
                    records = checked_records(records, before.records)?;
                    logical = capped_total(logical, before.logical);
                }
                let local = prefix_pooled_leaf(
                    leaf_ref(self.pool, leaf),
                    leaf_slot,
                    INLINE_CAPACITY,
                    measure,
                )?;
                Ok((checked_records(records, local.0)?, capped_total(logical, local.1)))
            }
        }
    }
}

fn checked_records(total: u64, add: u64) -> Result<u64> {
    total.checked_add(add).ok_or_else(|| Error::new("reference-tree record total overflows"))
}

fn capped_total(total: u64, add: u64) -> u64 {
    total.saturating_add(add)
}

fn add_reference_extent_count(
    known: u64,
    unknown: u32,
    extent_count: Option<u64>,
) -> Result<(u64, u32)> {
    match extent_count {
        Some(extent_count) => Ok((capped_total(known, extent_count), unknown)),
        None => Ok((
            known,
            unknown.checked_add(1).ok_or_else(|| {
                Error::new("reference-tree unknown-extent_count count exceeds u32")
            })?,
        )),
    }
}

fn add_extent_count_summaries(
    known: u64,
    unknown: u32,
    add_known: u64,
    add_unknown: u32,
) -> Result<(u64, u32)> {
    Ok((
        capped_total(known, add_known),
        unknown
            .checked_add(add_unknown)
            .ok_or_else(|| Error::new("reference-tree unknown-extent_count count exceeds u32"))?,
    ))
}

fn effective_extent_count(known: u64, unknown: u32) -> u64 {
    capped_total(known, u64::from(unknown))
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

fn prefix_extent_count_ids<I: ReferenceId>(
    ids: &[I],
    count: usize,
    measure_extent_count: &mut impl FnMut(I) -> Result<Option<u64>>,
) -> Result<(u64, u32)> {
    let (mut known, mut unknown) = (0, 0);
    for &id in &ids[..count] {
        (known, unknown) = add_reference_extent_count(known, unknown, measure_extent_count(id)?)?;
    }
    Ok((known, unknown))
}

fn find_extent_count_ids<I: ReferenceId>(
    ids: &[I],
    mut target: u64,
    base_index: usize,
    measure_extent_count: &mut impl FnMut(I) -> Result<Option<u64>>,
) -> Result<Option<usize>> {
    for (at, id) in ids.iter().copied().enumerate() {
        let extent_count = measure_extent_count(id)?.unwrap_or(1);
        if target < extent_count {
            return Ok(Some(base_index + at));
        }
        target -= extent_count;
    }
    Ok(None)
}

fn prefix_sparse_extent_count<R: Copy, I: ReferenceId>(
    ids: &[R],
    prefixes: &[Prefix],
    index: usize,
    cumulative_stride: usize,
    to_id: impl Fn(R) -> I,
    measure_extent_count: &mut impl FnMut(I) -> Result<Option<u64>>,
) -> Result<(u64, u32)> {
    if index == ids.len() && !index.is_multiple_of(cumulative_stride) {
        let total = prefixes.last().expect("partial tail has an extent-count prefix");
        return Ok((total.extent_count, total.unknown_extent_count));
    }
    let complete = index / cumulative_stride;
    let before = if complete == 0 { Prefix::default() } else { prefixes[complete - 1] };
    let start = complete * cumulative_stride;
    let (mut known, mut unknown) = (0, 0);
    for raw in ids[start..index].iter().copied() {
        (known, unknown) =
            add_reference_extent_count(known, unknown, measure_extent_count(to_id(raw))?)?;
    }
    add_extent_count_summaries(before.extent_count, before.unknown_extent_count, known, unknown)
}

fn find_sparse_extent_count<R: Copy, I: ReferenceId>(
    ids: &[R],
    prefixes: &[Prefix],
    target: u64,
    base_index: usize,
    cumulative_stride: usize,
    to_id: impl Fn(R) -> I,
    measure_extent_count: &mut impl FnMut(I) -> Result<Option<u64>>,
) -> Result<Option<usize>> {
    let complete = prefixes.partition_point(|prefix| {
        effective_extent_count(prefix.extent_count, prefix.unknown_extent_count) <= target
    });
    let before = if complete == 0 { Prefix::default() } else { prefixes[complete - 1] };
    let start = complete * cumulative_stride;
    if start >= ids.len() {
        return Ok(None);
    }
    let mut target = target
        .saturating_sub(effective_extent_count(before.extent_count, before.unknown_extent_count));
    for (at, raw) in
        ids[start..(start + cumulative_stride).min(ids.len())].iter().copied().enumerate()
    {
        let extent_count = measure_extent_count(to_id(raw))?.unwrap_or(1);
        if target < extent_count {
            return Ok(Some(base_index + start + at));
        }
        target -= extent_count;
    }
    Ok(None)
}

fn prefix_extent_count_node<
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
    measure_extent_count: &mut impl FnMut(I) -> Result<Option<u64>>,
) -> Result<(u64, u32)> {
    let header = pool.header(index);
    if header.kind == LEAF_KIND as u32 {
        let leaf = unsafe {
            &*(&pool.node(index).leaf
                as *const ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
                .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
        };
        return prefix_sparse_extent_count(
            &leaf.references[..header.count as usize],
            &leaf.prefixes[..(header.count as usize).div_ceil(INLINE_CAPACITY)],
            ordinal,
            INLINE_CAPACITY,
            I::from_raw,
            measure_extent_count,
        );
    }
    let branch = unsafe {
        &*(&pool.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    let slot = branch.children[..header.count as usize]
        .partition_point(|child| child.references as usize <= ordinal);
    if slot == header.count as usize {
        return Ok((header.extent_count, header.unknown_extent_count));
    }
    let before = if slot == 0 { Child::default() } else { branch.children[slot - 1] };
    let sub = prefix_extent_count_node(
        pool,
        branch.children[slot].index,
        ordinal - before.references as usize,
        measure_extent_count,
    )?;
    add_extent_count_summaries(before.extent_count, before.unknown_extent_count, sub.0, sub.1)
}

fn find_extent_count_node<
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
    base_index: usize,
    measure_extent_count: &mut impl FnMut(I) -> Result<Option<u64>>,
) -> Result<Option<usize>> {
    let header = pool.header(index);
    if target >= effective_extent_count(header.extent_count, header.unknown_extent_count) {
        return Ok(None);
    }
    if header.kind == LEAF_KIND as u32 {
        let leaf = unsafe {
            &*(&pool.node(index).leaf
                as *const ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
                .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
        };
        return find_sparse_extent_count(
            &leaf.references[..header.count as usize],
            &leaf.prefixes[..(header.count as usize).div_ceil(INLINE_CAPACITY)],
            target,
            base_index,
            INLINE_CAPACITY,
            I::from_raw,
            measure_extent_count,
        );
    }
    let branch = unsafe {
        &*(&pool.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    let slot = branch.children[..header.count as usize].partition_point(|child| {
        effective_extent_count(child.extent_count, child.unknown_extent_count) <= target
    });
    if slot == header.count as usize {
        return Ok(None);
    }
    let before = if slot == 0 { Child::default() } else { branch.children[slot - 1] };
    find_extent_count_node(
        pool,
        branch.children[slot].index,
        target.saturating_sub(effective_extent_count(
            before.extent_count,
            before.unknown_extent_count,
        )),
        base_index + before.references as usize,
        measure_extent_count,
    )
}

fn prefix_sparse<I: ReferenceId>(
    ids: &[I],
    prefixes: &[Prefix],
    index: usize,
    cumulative_stride: usize,
    measure: &mut impl FnMut(I) -> Result<(u64, u64)>,
) -> Result<(u64, u64)> {
    if index == ids.len() && !index.is_multiple_of(cumulative_stride) {
        let total = prefixes.last().copied().expect("partial tail has a cumulative prefix");
        return Ok((total.records, total.logical));
    }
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
    measure_extent_count: &mut impl FnMut(I) -> Result<Option<u64>>,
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
            let (mut extent_count, mut unknown_extent_count) = (0u64, 0u32);
            for (index, &id) in chunk.iter().enumerate() {
                let (records, logical, extent_compressed) = measure(id)?;
                totals.records = checked_records(totals.records, records)?;
                totals.logical = capped_total(totals.logical, logical);
                compressed = capped_total(compressed, extent_compressed);
                (extent_count, unknown_extent_count) = add_reference_extent_count(
                    extent_count,
                    unknown_extent_count,
                    measure_extent_count(id)?,
                )?;
                leaf.references[index] = id.raw();
                if (index + 1).is_multiple_of(INLINE_CAPACITY) {
                    leaf.prefixes[index / INLINE_CAPACITY] = Prefix {
                        records: totals.records,
                        logical: totals.logical,
                        extent_count,
                        unknown_extent_count,
                        _extent_count_pad: 0,
                    };
                }
            }
            if !chunk.len().is_multiple_of(INLINE_CAPACITY) {
                leaf.prefixes[chunk.len().div_ceil(INLINE_CAPACITY) - 1] = Prefix {
                    records: totals.records,
                    logical: totals.logical,
                    extent_count,
                    unknown_extent_count,
                    _extent_count_pad: 0,
                };
            }
            leaf.header.count = chunk.len() as u32;
            leaf.header.references = chunk.len() as u32;
            leaf.header.records = totals.records;
            leaf.header.logical = totals.logical;
            leaf.header.compressed = compressed;
            leaf.header.extent_count = extent_count;
            leaf.header.unknown_extent_count = unknown_extent_count;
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
                extent_count,
                unknown_extent_count,
                _extent_count_pad: 0,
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
                    (totals.extent_count, totals.unknown_extent_count) =
                        add_extent_count_summaries(
                            totals.extent_count,
                            totals.unknown_extent_count,
                            child.extent_count,
                            child.unknown_extent_count,
                        )?;
                    compressed = capped_total(compressed, pool.header(child.index).compressed);
                    branch.children[at] = Child {
                        records: totals.records,
                        logical: totals.logical,
                        references: totals.references,
                        extent_count: totals.extent_count,
                        unknown_extent_count: totals.unknown_extent_count,
                        ..child
                    };
                }
                branch.header.count = children.len() as u32;
                branch.header.references = totals.references;
                branch.header.records = totals.records;
                branch.header.logical = totals.logical;
                branch.header.compressed = compressed;
                branch.header.extent_count = totals.extent_count;
                branch.header.unknown_extent_count = totals.unknown_extent_count;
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
                    extent_count: totals.extent_count,
                    unknown_extent_count: totals.unknown_extent_count,
                    _extent_count_pad: 0,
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
    extent_count: Option<u64>,
) -> Result<()> {
    let height = tree_height(pool, *root);
    let mut reserved = pool.reserve(height + 2)?;
    let result =
        append_node(pool, *root, id, records, logical, compressed, extent_count, &mut reserved);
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
            total.extent_count = left.extent_count;
            total.unknown_extent_count = left.unknown_extent_count;
            branch.children[0] = Child { records: total.records, logical: total.logical, ..left };
            total.references += overflow_child.references;
            total.records = checked_records(total.records, overflow_child.records)?;
            total.logical = capped_total(total.logical, overflow_child.logical);
            (total.extent_count, total.unknown_extent_count) = add_extent_count_summaries(
                total.extent_count,
                total.unknown_extent_count,
                overflow_child.extent_count,
                overflow_child.unknown_extent_count,
            )?;
            branch.children[1] = Child {
                records: total.records,
                logical: total.logical,
                extent_count: total.extent_count,
                unknown_extent_count: total.unknown_extent_count,
                ..overflow_child
            };
            branch.header.count = 2;
            branch.header.references = total.references;
            branch.header.records = total.records;
            branch.header.logical = total.logical;
            branch.header.compressed = capped_total(left_compressed, right_compressed);
            branch.header.extent_count = total.extent_count;
            branch.header.unknown_extent_count = total.unknown_extent_count;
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
    extent_count: Option<u64>,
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
            leaf.references[at] = id;
            leaf.header.count += 1;
            leaf.header.references += 1;
            leaf.header.records = checked_records(leaf.header.records, records)?;
            leaf.header.logical = capped_total(leaf.header.logical, logical);
            leaf.header.compressed = capped_total(leaf.header.compressed, compressed);
            (leaf.header.extent_count, leaf.header.unknown_extent_count) =
                add_reference_extent_count(
                    leaf.header.extent_count,
                    leaf.header.unknown_extent_count,
                    extent_count,
                )?;
            let prefix_index = (at + 1).div_ceil(INLINE_CAPACITY) - 1;
            leaf.prefixes[prefix_index] = Prefix {
                records: leaf.header.records,
                logical: leaf.header.logical,
                extent_count: leaf.header.extent_count,
                unknown_extent_count: leaf.header.unknown_extent_count,
                _extent_count_pad: 0,
            };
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
        (leaf.header.extent_count, leaf.header.unknown_extent_count) =
            add_reference_extent_count(0, 0, extent_count)?;
        leaf.prefixes[0] = Prefix {
            records,
            logical,
            extent_count: leaf.header.extent_count,
            unknown_extent_count: leaf.header.unknown_extent_count,
            _extent_count_pad: 0,
        };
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
        append_node(pool, child_index, id, records, logical, compressed, extent_count, reserved)?;
    // SAFETY: this branch remains exclusively owned by the current stream.
    let branch = unsafe {
        &mut *(&mut pool.node_mut(index).branch as *mut ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    let mut cumulative =
        Prefix { records: previous.records, logical: previous.logical, ..Prefix::default() };
    let mut references = previous.references;
    let (mut cumulative_extent_count, mut cumulative_unknown_extent_count) =
        (previous.extent_count, previous.unknown_extent_count);
    references += child_summary.references;
    cumulative.records = checked_records(cumulative.records, child_summary.records)?;
    cumulative.logical = capped_total(cumulative.logical, child_summary.logical);
    (cumulative_extent_count, cumulative_unknown_extent_count) = add_extent_count_summaries(
        cumulative_extent_count,
        cumulative_unknown_extent_count,
        child_summary.extent_count,
        child_summary.unknown_extent_count,
    )?;
    branch.children[count - 1] = Child {
        index: child_summary.index,
        references,
        records: cumulative.records,
        logical: cumulative.logical,
        extent_count: cumulative_extent_count,
        unknown_extent_count: cumulative_unknown_extent_count,
        _extent_count_pad: 0,
    };
    if let Some(overflow_child) = child_overflow {
        if count < BRANCH_CAPACITY {
            references += overflow_child.references;
            cumulative.records = checked_records(cumulative.records, overflow_child.records)?;
            cumulative.logical = capped_total(cumulative.logical, overflow_child.logical);
            (cumulative_extent_count, cumulative_unknown_extent_count) =
                add_extent_count_summaries(
                    cumulative_extent_count,
                    cumulative_unknown_extent_count,
                    overflow_child.extent_count,
                    overflow_child.unknown_extent_count,
                )?;
            branch.children[count] = Child {
                index: overflow_child.index,
                references,
                records: cumulative.records,
                logical: cumulative.logical,
                extent_count: cumulative_extent_count,
                unknown_extent_count: cumulative_unknown_extent_count,
                _extent_count_pad: 0,
            };
            branch.header.count += 1;
            branch.header.references = references;
            branch.header.records = cumulative.records;
            branch.header.logical = cumulative.logical;
            branch.header.compressed = capped_total(branch.header.compressed, compressed);
            branch.header.extent_count = cumulative_extent_count;
            branch.header.unknown_extent_count = cumulative_unknown_extent_count;
            return Ok((pool.summary(index), None));
        }
        branch.header.references = references;
        branch.header.records = cumulative.records;
        branch.header.logical = cumulative.logical;
        branch.header.extent_count = cumulative_extent_count;
        branch.header.unknown_extent_count = cumulative_unknown_extent_count;
        let overflow_index = reserved.pop().expect("reserved branch overflow node");
        let mut new_branch =
            Node::<NODE_WORDS, BRANCH_CAPACITY, LEAF_CAPACITY, PREFIXES_PER_NODE>::empty_branch();
        new_branch.children[0] = Child {
            index: overflow_child.index,
            references: overflow_child.references,
            records: overflow_child.records,
            logical: overflow_child.logical,
            extent_count: overflow_child.extent_count,
            unknown_extent_count: overflow_child.unknown_extent_count,
            _extent_count_pad: 0,
        };
        new_branch.header.count = 1;
        new_branch.header.references = overflow_child.references;
        new_branch.header.records = overflow_child.records;
        new_branch.header.logical = overflow_child.logical;
        new_branch.header.extent_count = overflow_child.extent_count;
        new_branch.header.unknown_extent_count = overflow_child.unknown_extent_count;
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

fn visit_prefix_node<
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
    count: usize,
    visit: &mut impl FnMut(I),
) {
    if count == 0 {
        return;
    }
    let header = pool.header(index);
    if header.kind == LEAF_KIND as u32 {
        let leaf = unsafe {
            &*(&pool.node(index).leaf
                as *const ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
                .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
        };
        for id in leaf.references[..count.min(header.count as usize)].iter().copied() {
            visit(I::from_raw(id));
        }
        return;
    }
    let branch = unsafe {
        &*(&pool.node(index).branch as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    let mut remaining = count;
    let mut previous_references = 0usize;
    for child in branch.children[..header.count as usize].iter() {
        if remaining == 0 {
            break;
        }
        // Branch entries store a cumulative reference count, so recover this
        // child's own subtree size before deciding how much of it to visit.
        let child_references = child.references as usize - previous_references;
        let take = remaining.min(child_references);
        visit_prefix_node(pool, child.index, take, visit);
        remaining -= take;
        previous_references = child.references as usize;
    }
}
fn increase_tree_last<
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
    records: u64,
    logical: u64,
    compressed: u64,
) -> Result<()> {
    let header = pool.header(index);
    if header.kind == LEAF_KIND as u32 {
        let leaf = unsafe {
            &mut *(&mut pool.node_mut(index).leaf
                as *mut ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
                .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
        };
        leaf.header.records = checked_records(leaf.header.records, records)?;
        leaf.header.logical = capped_total(leaf.header.logical, logical);
        leaf.header.compressed = capped_total(leaf.header.compressed, compressed);
        let prefix = &mut leaf.prefixes[(leaf.header.count as usize - 1) / INLINE_CAPACITY];
        prefix.records = checked_records(prefix.records, records)?;
        prefix.logical = capped_total(prefix.logical, logical);
        return Ok(());
    }
    let count = header.count as usize;
    let child_index = unsafe {
        let branch = &*(&pool.node(index).branch
            as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>();
        branch.children[count - 1].index
    };
    increase_tree_last(pool, child_index, records, logical, compressed)?;
    let branch = unsafe {
        &mut *(&mut pool.node_mut(index).branch as *mut ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    let child = pool.summary(child_index);
    let previous = if count > 1 { branch.children[count - 2] } else { Child::default() };
    let cumulative_records = checked_records(previous.records, child.records)?;
    let cumulative_logical = capped_total(previous.logical, child.logical);
    let cumulative_references = previous.references + child.references;
    let (cumulative_extent_count, cumulative_unknown_extent_count) = add_extent_count_summaries(
        previous.extent_count,
        previous.unknown_extent_count,
        child.extent_count,
        child.unknown_extent_count,
    )?;
    branch.children[count - 1] = Child {
        index: child_index,
        references: cumulative_references,
        records: cumulative_records,
        logical: cumulative_logical,
        extent_count: cumulative_extent_count,
        unknown_extent_count: cumulative_unknown_extent_count,
        _extent_count_pad: 0,
    };
    branch.header.references = cumulative_references;
    branch.header.records = cumulative_records;
    branch.header.logical = cumulative_logical;
    branch.header.extent_count = cumulative_extent_count;
    branch.header.unknown_extent_count = cumulative_unknown_extent_count;
    branch.header.compressed = capped_total(branch.header.compressed, compressed);
    Ok(())
}
fn pop_tree_tail<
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
) {
    let header = pool.header(index);
    if header.kind == LEAF_KIND as u32 {
        let leaf = unsafe {
            &mut *(&mut pool.node_mut(index).leaf
                as *mut ManuallyDrop<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>)
                .cast::<LeafNode<LEAF_CAPACITY, PREFIXES_PER_NODE>>()
        };
        assert!(leaf.header.count != 0);
        leaf.header.count -= 1;
        leaf.header.references -= 1;
        leaf.header.extent_count -= 1;
        return;
    }
    let count = header.count as usize;
    let child_index = unsafe {
        let branch = &*(&pool.node(index).branch
            as *const ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>();
        branch.children[count - 1].index
    };
    pop_tree_tail(pool, child_index);
    let branch = unsafe {
        &mut *(&mut pool.node_mut(index).branch as *mut ManuallyDrop<BranchNode<BRANCH_CAPACITY>>)
            .cast::<BranchNode<BRANCH_CAPACITY>>()
    };
    branch.header.references -= 1;
    branch.children[count - 1].references -= 1;
    branch.header.extent_count -= 1;
    branch.children[count - 1].extent_count -= 1;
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
    if ordinal == leaf.header.count as usize {
        return Ok((leaf.header.records, leaf.header.logical));
    }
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
    let start = (complete * cumulative_stride).min(ids.len());
    let end = (start + cumulative_stride).min(ids.len());
    find_ids(&ids[start..end], target, by_records, base_index + start, records, logical, measure)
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
    let prefixes = &leaf.prefixes[..count.div_ceil(cumulative_stride)];
    let complete = prefixes.partition_point(|prefix| {
        if by_records { prefix.records <= target } else { prefix.logical <= target }
    });
    let before = if complete == 0 { Prefix::default() } else { prefixes[complete - 1] };
    // `target` is local to this leaf. Keep the leaf-local running totals for
    // the search, and add the carried parent offset only to the result.
    let mut local_records = before.records;
    let mut local_logical = before.logical;
    let start = (complete * cumulative_stride).min(count);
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
