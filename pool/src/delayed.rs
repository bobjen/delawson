//! Bitmap-backed indexes with a one-second quarantine before reuse.
use super::{Pool, PoolItem, Result};
use std::mem;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};

/// A pool item with an atomic link used only while its index is retired.
pub trait DelayedItem: PoolItem {
    fn retired_next(&self) -> &AtomicU32;
}

/// A bitmap pool that delays returning retired indexes to the allocator.
///
/// Retirements are pushed lock-free onto the `future` list. `advance` must be
/// called under the owning service's exclusive lock once a wall-clock second
/// has passed. It moves `future` to `current` in constant time and queues the
/// previous `current` list for later reclamation. `reclaim_ready` may run under
/// a shared service lock; it detaches and frees the expired list while ordinary
/// bitmap allocations continue concurrently.
pub struct DelayedPool<T: DelayedItem, const ALIGN: usize> {
    pool: Pool<T, ALIGN>,
    future_head: AtomicU32,
    future_tail: AtomicU32,
    current_head: AtomicU32,
    current_tail: AtomicU32,
    ready_head: AtomicU32,
    last_second: AtomicU64,
}

// SAFETY: the bitmap and list heads are atomic; list links are touched only
// while their index is allocated or after its next link has been read.
unsafe impl<T: DelayedItem + Send, const A: usize> Send for DelayedPool<T, A> {}
unsafe impl<T: DelayedItem + Send + Sync, const A: usize> Sync for DelayedPool<T, A> {}

impl<T: DelayedItem, const A: usize> DelayedPool<T, A> {
    pub fn new(max_blocks: u32, initial_blocks: u32) -> Result<Self> {
        Ok(Self {
            pool: Pool::new(max_blocks, initial_blocks)?,
            future_head: AtomicU32::new(u32::MAX),
            future_tail: AtomicU32::new(u32::MAX),
            current_head: AtomicU32::new(u32::MAX),
            current_tail: AtomicU32::new(u32::MAX),
            ready_head: AtomicU32::new(u32::MAX),
            last_second: AtomicU64::new(0),
        })
    }

    pub fn issued_blocks(&self) -> u32 {
        self.pool.issued_blocks()
    }

    pub fn base_ptr(&self) -> NonNull<T> {
        self.pool.base_ptr()
    }

    pub fn block_bytes(&self) -> usize {
        self.pool.block_bytes()
    }

    pub fn is_free(&self, index: u32) -> Result<bool> {
        self.pool.is_free(index)
    }

    pub fn allocate(&self) -> Result<u32> {
        let block = self.pool.alloc()?;
        let index = block.index();
        // SAFETY: this block is exclusively allocated and not on a retire list.
        unsafe { T::retired_next(&*block.as_ptr().cast::<T>()).store(u32::MAX, Ordering::SeqCst) };
        mem::forget(block);
        Ok(index)
    }

    /// Allocate a slot while publishing its initialized prefix to `len`.
    pub fn allocate_with_len(&self, len: &AtomicUsize) -> Result<u32> {
        let block = self.pool.alloc_with_len(len)?;
        let index = block.index();
        // SAFETY: this block is exclusively allocated and not on a retire list.
        unsafe { T::retired_next(&*block.as_ptr().cast::<T>()).store(u32::MAX, Ordering::SeqCst) };
        mem::forget(block);
        Ok(index)
    }

    /// Allocate a fresh slot without reusing an index from the bitmap.
    pub fn allocate_fresh(&self) -> Result<u32> {
        let block = self.pool.alloc_fresh()?;
        let index = block.index();
        // SAFETY: this block is exclusively allocated and not on a retire list.
        unsafe { T::retired_next(&*block.as_ptr().cast::<T>()).store(u32::MAX, Ordering::SeqCst) };
        mem::forget(block);
        Ok(index)
    }

    /// Allocate a fresh slot, avoiding all reusable indexes, while publishing
    /// its initialized prefix to `len`.
    pub fn allocate_fresh_with_len(&self, len: &AtomicUsize) -> Result<u32> {
        let block = self.pool.alloc_fresh_with_len(len)?;
        let index = block.index();
        // SAFETY: this block is exclusively allocated and not on a retire list.
        unsafe { T::retired_next(&*block.as_ptr().cast::<T>()).store(u32::MAX, Ordering::SeqCst) };
        mem::forget(block);
        Ok(index)
    }

    /// Claim an exact index, extending the issued prefix when needed. Returns
    /// `false` if the index is already allocated.
    pub fn claim_index(&self, index: u32) -> Result<bool> {
        let claimed = self.pool.claim_index(index)?;
        if claimed {
            // SAFETY: a successful claim gives this caller exclusive ownership.
            unsafe {
                T::retired_next(&*self.pool.base_ptr().as_ptr().add(index as usize))
                    .store(u32::MAX, Ordering::SeqCst)
            };
        }
        Ok(claimed)
    }

    /// Claim an exact index and publish every initialized slot through it to
    /// `len` before returning it to the caller.
    pub fn claim_index_with_len(&self, index: u32, len: &AtomicUsize) -> Result<bool> {
        let count =
            index.checked_add(1).ok_or_else(|| super::Error::new("pool index is out of range"))?;
        self.pool.ensure_issued_with_len(count, len)?;
        self.claim_index(index)
    }

    /// Advance the two one-second quarantine lists.
    ///
    /// The caller must hold the owning service's exclusive lock, which excludes
    /// concurrent `retire_index` calls. At most one step is taken per call even
    /// if the caller was delayed across multiple seconds; extra delay is safe.
    pub fn advance(&self, now_second: u64) -> bool {
        let last = self.last_second.load(Ordering::SeqCst);
        if now_second <= last {
            return false;
        }

        let future_head = self.future_head.swap(u32::MAX, Ordering::SeqCst);
        let future_tail = self.future_tail.swap(u32::MAX, Ordering::SeqCst);
        let current_head = self.current_head.swap(future_head, Ordering::SeqCst);
        let current_tail = self.current_tail.swap(future_tail, Ordering::SeqCst);
        if current_head != u32::MAX {
            debug_assert_ne!(current_tail, u32::MAX);
            let ready_head = self.ready_head.load(Ordering::SeqCst);
            // SAFETY: the old current list is no longer being pushed to or read;
            // its tail is known and exclusive service locking excludes reclaim.
            unsafe {
                T::retired_next(&*self.pool.base_ptr().as_ptr().add(current_tail as usize))
                    .store(ready_head, Ordering::SeqCst)
            };
            self.ready_head.store(current_head, Ordering::SeqCst);
        }
        self.last_second.store(now_second, Ordering::SeqCst);
        true
    }

    /// Return indexes whose one-second delay has elapsed. The caller may hold
    /// a shared service lock; multiple shared callers safely detach disjoint
    /// lists, and allocation is safe while the bitmap bits are restored.
    pub fn reclaim_ready(&self) -> Result<usize> {
        let mut count = 0;
        let mut at = self.ready_head.swap(u32::MAX, Ordering::SeqCst);
        while at != u32::MAX {
            // Read the link before making the current index reusable.
            let next = unsafe {
                T::retired_next(&*self.pool.base_ptr().as_ptr().add(at as usize))
                    .load(Ordering::SeqCst)
            };
            // SAFETY: retired indexes have no remaining users, and this list is
            // detached so each index is released exactly once.
            unsafe { self.pool.release_allocated(at)? };
            count += 1;
            at = next;
        }
        Ok(count)
    }

    /// Queue an allocated index for reuse after two list advances.
    ///
    /// # Safety
    /// The caller must have removed the item from all live structures and must
    /// not retire it more than once.
    pub unsafe fn retire_index(&self, index: u32) {
        assert!(index < self.pool.issued_blocks(), "retired index was never issued");
        let link = unsafe { T::retired_next(&*self.pool.base_ptr().as_ptr().add(index as usize)) };
        let mut head = self.future_head.load(Ordering::SeqCst);
        loop {
            link.store(head, Ordering::SeqCst);
            match self.future_head.compare_exchange_weak(
                head,
                index,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    if head == u32::MAX {
                        self.future_tail.store(index, Ordering::SeqCst);
                    }
                    return;
                }
                Err(actual) => head = actual,
            }
        }
    }

    /// Ensure the first `count` slots exist and are available for restore.
    pub fn prepare_restore(&self, count: u32) -> Result<()> {
        self.pool.ensure_issued(count)
    }

    /// Ensure the first `count` slots exist and are available for restore,
    /// publishing the initialized prefix to `len`.
    pub fn prepare_restore_with_len(&self, count: u32, len: &AtomicUsize) -> Result<()> {
        self.pool.ensure_issued_with_len(count, len)
    }
}
