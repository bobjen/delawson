//! SN, the Stream Node: the extents of a stream and the instances of an extent.
//!
//! A stream is named by the range that owns it, so SN looks one up by
//! `(RangeId, StreamId)` and allocates neither. An extent is named here: this SN, an
//! id it hands out, and the second it was created in, which is what selects the
//! key it is encrypted under.
//!
//! **The SN names an extent and chooses its instances, and then gets out of the
//! way.** Appends to a cached open extent go from FE to the primary EN directly;
//! when the extent fills, SN chooses the successor and routes its metadata to EN.
//!
//! State is in memory. Stream and extent state share one SN-wide lock so
//! request handling and Raft apply can synchronize.
//! Deleted extent slots remain tombstones; recycling them safely is a later step.

mod checkpoint;
#[allow(dead_code)]
use common::btree::{DiskExtentTree, ExtentTreePool};

use common::config::{SNConfig, ServiceKind};
use common::deletion::{Delete, Extra, Flags, ReferenceCounts, Target, bad, read_soft_deleted};
use common::ids::{
    DiskId, EnId, ExtentExtraId, ExtentId, RangeId, SnDiskId, SnEnDiskId, SnId, StageId,
    StreamExtraId, StreamId,
};
use common::info::{
    ExtentRow, ExtentRun, InfoMetric, InfoRange, Listing, StreamDone, StreamName, Totals,
};
use common::offset::{ECoff, ELoff, ERoff, SCoff, SLoff, SRoff};
use common::range::Filled;
use common::reference_tree::{
    ExtentRefs, ExtentRefsCursor, SnReferenceTreePool as ReferenceTreePool,
};
use common::scn::Scn;
use common::server::{self, Process, Reply, Service};
use common::time::{TimeIntSec32, TimeIntSec64, TimeSec};
use common::{
    AppendBlock, AppendIntent, AppendPayloadSource, Arg, EnReceipt, Op, Req, Resp, Status,
    StructReader, StructWriter, structure,
};
use common::{Error, Result};
use raft::runtime::{Host, Settings as RaftSettings};
use std::collections::{HashMap, HashSet, VecDeque};
use std::mem::align_of;
use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;
use std::sync::atomic::{
    AtomicBool, AtomicPtr, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering,
};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const SERVES: &[Op] = &[
    Op::Raft,
    Op::ForwardRequest,
    Op::SoftDeleteStream,
    Op::DeleteStream,
    Op::CreateStream,
    Op::ConcatStreams,
    Op::SealStream,
    Op::OpenExtent,
    Op::LocateRecord,
    Op::SealExtent,
    Op::ListExtents,
    Op::AppendIntent,
];

const STREAM_NAME_BYTES: usize = 20;
// FLAG GROUP: SnStream.localflags
const STREAM_SEAL_IN_PROGRESS: u8 = 0x1;
// FLAG GROUP: Extent.localflags
const EXTENT_SEAL_IN_PROGRESS: u8 = 0x1;
const EXTENT_RETIRED: u8 = 0x2;

fn stream_name(payload: &mut StructReader<'_>) -> common::Result<StreamName> {
    Ok(StreamName {
        range: payload.range_id()?,
        stream: payload.stream_id()?,
        created: payload.time_sec()?,
    })
}

fn read_names(payload: &mut StructReader<'_>, count: u64) -> Result<Vec<StreamName>> {
    let count = usize::try_from(count).map_err(|_| Error::new("stream name count overflow"))?;
    let bytes = count
        .checked_mul(STREAM_NAME_BYTES)
        .ok_or_else(|| Error::new("stream name count overflow"))?;
    if bytes > payload.remaining() {
        return Err(Error::new("stream name count exceeds message bytes"));
    }
    let mut names = payload.checked_vec(count)?;
    for _ in 0..count {
        names.push(read_name(payload)?);
    }
    Ok(names)
}

#[repr(C)]
struct SnStream {
    /// Next stream in its hash bucket while live, or next pool slot while free.
    link: u32,
    /// EXTRA clear: final ExtentId. EXTRA set: a compact StreamExtraId pool index.
    /// The sidecar's ordered extent list includes its final extent even while open.
    tail_or_extra: u32,
    /// Full key for chain lookup; live bucket chains are ordered by this name.
    name: StreamName,
    /// The SN that created this stream's extents, which is part of their name
    /// (§4.6.3) and what §7.3.3 requires key derivation to use — **the creating SN,
    /// never the serving one**, because a reassigned stream keeps its old extents'
    /// keys.
    ///
    /// ⚠️ **Held per stream rather than per extent, on §4.1.2's rule.** The two differ
    /// only after a reassignment, which does not exist yet, so per-extent storage
    /// would spend 4 bytes on every one of §14.1's 1.7 × 10^9 extent records — **6.8 GB
    /// of an SN's memory** — for a fact that is almost always the stream's own. When
    /// reassignment arrives, the exceptions want an override out of line, not a field
    /// inline on the rule.
    creator: SnId,
    /// Records in the sealed extents, which is where the open extent's numbering
    /// starts from. **Stream-local**, which is the space above the extent's and below
    /// the object's — see `offset` for why all three are separate types.
    sealed_records: SRoff,
    /// Bit definitions are in `common::deletion::Flags` (`common/src/deletion.rs`).
    deletion: Flags,
    /// Sealed: no more appends and no more concatenates, so the object this belongs
    /// to needs another stream for anything further.
    ///
    /// That is what sealed *means*; filling up is only why it happens here. An
    /// object is append-only, so only its last stream may take an append — every
    /// stream before it is sealed because appending to the middle of an object would
    /// renumber everything after it.
    sealed_stream: bool,
    /// Primary-local admission gate; it is deliberately absent from journals and
    /// checkpoints. The pending waiter list lives in `SNState::seal_gates`.
    /// Bit definitions are tagged `FLAG GROUP: SnStream.localflags` near module constants.
    localflags: AtomicU8,
}

const _: () = assert!(std::mem::size_of::<SnStream>() == 56);

impl SnStream {
    fn new(created: TimeSec, creator: SnId) -> Self {
        Self::with_flags(
            StreamName { range: RangeId::NONE, stream: StreamId::NONE, created },
            creator,
            Flags::live(),
        )
    }

    fn blank() -> Self {
        Self::with_flags(StreamName::default(), SnId::FIRST, Flags::default())
    }

    fn with_flags(name: StreamName, creator: SnId, deletion: Flags) -> Self {
        Self {
            link: StreamId::NONE.get(),
            name,
            deletion,
            creator,
            tail_or_extra: ExtentId::NONE.get(),
            sealed_records: SRoff::ZERO,
            sealed_stream: false,
            localflags: AtomicU8::new(0),
        }
    }

    /// Initialize a new slot while preserving its pool link.
    fn set(&mut self, name: StreamName, stream: SnStream) {
        self.name = name;
        self.deletion = stream.deletion;
        self.creator = stream.creator;
        self.tail_or_extra = stream.tail_or_extra;
        self.sealed_records = stream.sealed_records;
        self.sealed_stream = stream.sealed_stream;
        self.localflags.store(0, Ordering::Release);
        self.deletion.set_valid();
    }

    fn clear(&mut self) {
        self.link = StreamId::NONE.get();
        self.name = StreamName::default();
        self.deletion = Flags::default();
        self.creator = SnId::FIRST;
        self.tail_or_extra = ExtentId::NONE.get();
        self.sealed_records = SRoff::ZERO;
        self.sealed_stream = false;
        self.localflags.store(0, Ordering::Release);
    }

    fn seal_in_progress(&self) -> bool {
        self.localflags.load(Ordering::Acquire) & STREAM_SEAL_IN_PROGRESS != 0
    }

    fn extra_id(&self) -> Option<StreamExtraId> {
        self.deletion.extra().then(|| StreamExtraId::new(self.tail_or_extra))
    }

    fn tail(&self, extras: &StreamExtraTable) -> ExtentId {
        if let Some(id) = self.extra_id() {
            extras.get(id).map_or(ExtentId::NONE, |extra| extra.references.tail)
        } else {
            ExtentId::new(self.tail_or_extra)
        }
    }

    fn open_extent(&self, extras: &StreamExtraTable, extents: &ExtentTable) -> Option<ExtentId> {
        let tail = self.tail(extras);
        (!tail.is_none() && !extents[tail.get() as usize].sealed).then_some(tail)
    }

    fn sealed_len(&self, extras: &StreamExtraTable, extents: &ExtentTable) -> usize {
        if let Some(id) = self.extra_id() {
            let Some(extra) = extras.get(id) else { return 0 };
            let count = extra.references.extents.len();
            count.saturating_sub(usize::from(self.open_extent(extras, extents).is_some()))
        } else {
            let tail = ExtentId::new(self.tail_or_extra);
            usize::from(!tail.is_none() && extents[tail.get() as usize].sealed)
        }
    }
}

#[derive(Default)]
struct StreamExtra {
    /// The final extent is cached for O(1) open-tail checks and is also in extents.
    tail: ExtentId,
    /// Complete ordered extent references, including the open final extent.
    extents: ExtentRefs,
}

const MAX_STREAMS: u32 = u32::MAX;

#[repr(C)]
struct StreamExtraSlot {
    extra: Extra<StreamExtra>,
}

unsafe impl pool::PoolItem for StreamExtraSlot {
    unsafe fn init(slot: *mut Self) {
        // SAFETY: the pool supplies aligned, fresh storage for one stream-extra slot.
        unsafe { slot.write(Self { extra: Extra::default() }) };
    }
}

type StreamExtraPool = pool::Pool<StreamExtraSlot, { align_of::<StreamExtraSlot>() }>;

/// Process-local sidecars addressed directly by compact StreamExtraId values.
/// A slot is retained until checkpoint replay or process restart.
struct StreamExtraTable {
    slots: StreamExtraPool,
    base: NonNull<StreamExtraSlot>,
    len: AtomicUsize,
}

// SAFETY: the pool mapping is stable; global SN state locks protect slot contents.
unsafe impl Send for StreamExtraTable {}
unsafe impl Sync for StreamExtraTable {}

impl StreamExtraTable {
    fn new() -> Result<Self> {
        let slots = StreamExtraPool::new(MAX_STREAMS, 0)
            .map_err(|error| Error::new(format!("reserve SN stream-extra pool: {error}")))?;
        let base = slots.base_ptr();
        let len = AtomicUsize::new(slots.issued_blocks() as usize);
        Ok(Self { slots, base, len })
    }

    fn ptr(&self, id: StreamExtraId) -> Option<*mut StreamExtraSlot> {
        let index = id.get();
        if id.is_none() || index as usize >= self.len.load(Ordering::Acquire) {
            return None;
        }
        Some(unsafe { self.base.as_ptr().add(index as usize) })
    }

    fn get(&self, id: StreamExtraId) -> Option<&Extra<StreamExtra>> {
        let ptr = self.ptr(id)?;
        if self.slots.is_free(id.get()).ok()? {
            return None;
        }
        Some(unsafe { &(*ptr).extra })
    }

    fn get_mut(&mut self, id: StreamExtraId) -> Option<&mut Extra<StreamExtra>> {
        let ptr = self.ptr(id)?;
        if self.slots.is_free(id.get()).ok()? {
            return None;
        }
        Some(unsafe { &mut (*ptr).extra })
    }

    fn get_for(&self, stream: &SnStream) -> Option<&Extra<StreamExtra>> {
        self.get(stream.extra_id()?)
    }

    fn ensure_for_stream(
        &self,
        stream: &mut SnStream,
        extents: &ExtentTable,
        tree_pool: &ReferenceTreePool,
    ) -> Result<()> {
        if let Some(id) = stream.extra_id() {
            return self
                .get(id)
                .map(|_| ())
                .ok_or_else(|| Error::new("stream EXTRA flag has no StreamExtra slot"));
        }
        let tail = ExtentId::new(stream.tail_or_extra);
        let ids = if tail.is_none() { Vec::new() } else { vec![tail] };
        let references = ExtentRefs::from_ids(tree_pool, ids, |id| {
            let extent = extents
                .get(id.get() as usize)
                .ok_or_else(|| Error::new("stream reference names an unknown extent"))?;
            if !extent.sealed {
                return Ok((0, 0, 0));
            }
            Ok((
                extent.records.number(),
                extent.logical.number(),
                SCoff::from_extent(extent.compressed).number(),
            ))
        })?;
        self.install(
            stream,
            Extra {
                retain_until: TimeSec::EPOCH,
                references: StreamExtra { tail, extents: references },
            },
            tree_pool,
        )
    }

    fn transition(
        &mut self,
        stream: &mut SnStream,
        now: TimeSec,
        retention: Option<TimeIntSec64>,
        hard: bool,
        maximum: TimeIntSec64,
        extents: &ExtentTable,
        tree_pool: &ReferenceTreePool,
    ) -> Result<bool> {
        if stream.deletion.retired() {
            return Ok(false);
        }
        if retention.is_none() && !hard {
            return Err(Error::new("empty deletion request"));
        }
        if retention.is_some() && !stream.deletion.soft_deleted() {
            self.ensure_for_stream(stream, extents, tree_pool)?;
        }
        let id = stream
            .extra_id()
            .ok_or_else(|| Error::new("stream deletion has no retention sidecar"))?;
        self.get_mut(id)
            .ok_or_else(|| Error::new("stream deletion sidecar is missing"))?
            .transition(&mut stream.deletion, now, retention, hard, maximum)
    }

    fn remaining(&self, stream: &SnStream, now: TimeSec) -> Result<TimeIntSec64> {
        self.get_for(stream).ok_or_else(|| Error::new("missing retention metadata"))?.remaining(now)
    }

    fn reclaimable(&self, stream: &SnStream, now: TimeSec) -> bool {
        self.get_for(stream).is_some_and(|extra| extra.reclaimable(stream.deletion, now))
    }

    fn reclaim(
        &mut self,
        stream: &mut SnStream,
        now: TimeSec,
        tree_pool: &ReferenceTreePool,
    ) -> bool {
        let Some(id) = stream.extra_id() else { return false };
        let Some(extra) = self.get_mut(id) else { return false };
        if !extra.reclaimable(stream.deletion, now) {
            return false;
        }
        extra.references.extents.clear(tree_pool);
        extra.clear_extra(&mut stream.deletion);
        stream.tail_or_extra = ExtentId::NONE.get();
        true
    }

    fn allocate(
        &self,
        extra: Extra<StreamExtra>,
    ) -> std::result::Result<StreamExtraId, (Error, Extra<StreamExtra>)> {
        let block = match self.slots.alloc_with_len(&self.len) {
            Ok(block) => block,
            Err(error) => {
                return Err((Error::new(format!("allocate SN stream-extra slot: {error}")), extra));
            }
        };
        let id = StreamExtraId::new(block.index());
        unsafe { (*self.base.as_ptr().add(id.get() as usize)).extra = extra };
        std::mem::forget(block);
        Ok(id)
    }

    fn install(
        &self,
        stream: &mut SnStream,
        extra: Extra<StreamExtra>,
        tree_pool: &ReferenceTreePool,
    ) -> Result<()> {
        let id = match self.allocate(extra) {
            Ok(id) => id,
            Err((error, mut extra)) => {
                extra.references.extents.clear(tree_pool);
                return Err(error);
            }
        };
        stream.tail_or_extra = id.get();
        stream.deletion.set_extra();
        Ok(())
    }

    fn clear(&mut self, tree_pool: &ReferenceTreePool) {
        let len = self.len.load(Ordering::Acquire);
        for index in 0..len {
            let index = index as u32;
            if !self.slots.is_free(index).expect("issued stream-extra slot") {
                let slot = unsafe { &mut *self.base.as_ptr().add(index as usize) };
                slot.extra.references.extents.clear(tree_pool);
                slot.extra = Extra::default();
                unsafe { self.slots.release_allocated(index) }
                    .expect("release stream-extra slot during replay");
            }
        }
    }
}

impl Drop for StreamExtraTable {
    fn drop(&mut self) {
        for index in 0..self.len.load(Ordering::Acquire) {
            unsafe { std::ptr::drop_in_place(self.base.as_ptr().add(index)) };
        }
    }
}

#[repr(C)]
struct ExtentExtraSlot {
    extra: Extra<ReferenceCounts>,
}

unsafe impl pool::PoolItem for ExtentExtraSlot {
    unsafe fn init(slot: *mut Self) {
        // SAFETY: the pool supplies aligned, fresh storage for one extent-extra slot.
        unsafe { slot.write(Self { extra: Extra::default() }) };
    }
}

type ExtentExtraPool = pool::Pool<ExtentExtraSlot, { align_of::<ExtentExtraSlot>() }>;

/// Process-local extent sidecars addressed by compact IDs stored in `Extent.next` while
/// `deletion.EXTRA` is set. A slot is retained until checkpoint replay or process restart.
struct ExtentExtraTable {
    slots: ExtentExtraPool,
    base: NonNull<ExtentExtraSlot>,
    len: AtomicUsize,
}

// SAFETY: the pool mapping is stable; global SN state locks protect slot contents.
unsafe impl Send for ExtentExtraTable {}
unsafe impl Sync for ExtentExtraTable {}

impl ExtentExtraTable {
    fn new() -> Result<Self> {
        let slots = ExtentExtraPool::new(u32::MAX, 0)
            .map_err(|error| Error::new(format!("reserve SN extent-extra pool: {error}")))?;
        let base = slots.base_ptr();
        let len = AtomicUsize::new(slots.issued_blocks() as usize);
        Ok(Self { slots, base, len })
    }

    fn ptr(&self, id: ExtentExtraId) -> Option<*mut ExtentExtraSlot> {
        if id.is_none() || id.get() as usize >= self.len.load(Ordering::Acquire) {
            return None;
        }
        Some(unsafe { self.base.as_ptr().add(id.get() as usize) })
    }

    fn get_id(&self, id: ExtentExtraId) -> Option<&Extra<ReferenceCounts>> {
        let ptr = self.ptr(id)?;
        if self.slots.is_free(id.get()).ok()? {
            return None;
        }
        Some(unsafe { &(*ptr).extra })
    }

    fn get_id_mut(&mut self, id: ExtentExtraId) -> Option<&mut Extra<ReferenceCounts>> {
        let ptr = self.ptr(id)?;
        if self.slots.is_free(id.get()).ok()? {
            return None;
        }
        Some(unsafe { &mut (*ptr).extra })
    }

    fn get(&self, extent: &Extent) -> Option<&Extra<ReferenceCounts>> {
        extent.extra_id().and_then(|id| self.get_id(id))
    }

    fn get_mut(&mut self, extent: &Extent) -> Option<&mut Extra<ReferenceCounts>> {
        if !extent.deletion.extra() {
            return None;
        }
        let id = extent.extra_id()?;
        self.get_id_mut(id)
    }

    fn auxiliary(&self, extent: &Extent) -> Option<&[u8]> {
        self.get(extent)
            .and_then(|extra| extra.references.auxiliary.as_deref())
            .map(Vec::as_slice)
    }

    fn allocate(
        &self,
        extra: Extra<ReferenceCounts>,
    ) -> std::result::Result<ExtentExtraId, (Error, Extra<ReferenceCounts>)> {
        let block = match self.slots.alloc_with_len(&self.len) {
            Ok(block) => block,
            Err(error) => {
                return Err((Error::new(format!("allocate SN extent-extra slot: {error}")), extra));
            }
        };
        let id = ExtentExtraId::new(block.index());
        unsafe { (*self.base.as_ptr().add(id.get() as usize)).extra = extra };
        std::mem::forget(block);
        Ok(id)
    }

    fn install(&self, extent: &mut Extent, extra: Extra<ReferenceCounts>) -> Result<()> {
        if !extent.deletion.is_valid()
            || !extent.deletion.extra()
            || extent.extra_id().is_some()
        {
            return Err(Error::new("SN extent extra install has inconsistent flags or index"));
        }
        let id = match self.allocate(extra) {
            Ok(id) => id,
            Err((error, _extra)) => return Err(error),
        };
        extent.next.store(id.get(), Ordering::Release);
        Ok(())
    }

    fn ensure(&self, extent: &mut Extent) -> Result<ExtentExtraId> {
        if !extent.deletion.is_valid() {
            return Err(Error::new("cannot add EXTRA metadata to an invalid SN extent"));
        }
        if extent.deletion.extra() {
            if let Some(id) = extent.extra_id()
                && self.get_id(id).is_some()
            {
                return Ok(id);
            }
            // `from_data_with_overflow` marks EXTRA before the just-built Extent is
            // installed into this process-local sidecar table.
        }
        let id = self
            .allocate(Extra::default())
            .map_err(|(error, _extra)| error)?;
        extent.next.store(id.get(), Ordering::Release);
        extent.deletion.set_extra();
        Ok(id)
    }

    fn drop_if_unused(&self, extent: &mut Extent) {
        if extent.deletion.extra()
            && !extent.deletion.soft_deleted()
            && !extent.deletion.deleted()
            && self.get(extent).is_some_and(|extra| {
                extra.references.counts() == (1, 1)
                    && extra.references.max_retention == TimeIntSec32::MIN
                    && extra.references.auxiliary.is_none()
            })
        {
            extent.deletion.clear_extra();
            // With EXTRA clear this word is free for the delayed-pool link again.
            extent.next.store(u32::MAX, Ordering::Release);
        }
    }

    fn set_auxiliary(&mut self, extent: &mut Extent, payload: Vec<u8>) -> Result<()> {
        if payload.is_empty() {
            self.clear_auxiliary(extent);
            return Ok(());
        }
        let id = self.ensure(extent)?;
        let extra = self
            .get_id_mut(id)
            .ok_or_else(|| Error::new("SN extent EXTRA index is missing"))?;
        extra.references.auxiliary = Some(Box::new(payload));
        Ok(())
    }

    fn clear_auxiliary(&mut self, extent: &mut Extent) {
        if let Some(extra) = self.get_mut(extent) {
            extra.references.auxiliary = None;
        }
        self.drop_if_unused(extent);
    }

    fn counts(&self, extent: &Extent) -> (u32, u32) {
        if !extent.deletion.extra() {
            return (
                u32::from(!extent.deletion.soft_deleted()),
                u32::from(!extent.deletion.deleted()),
            );
        }
        self.get(extent).expect("extent EXTRA flag requires an extent-extra slot").references.counts()
    }

    fn retain(&mut self, extent: &mut Extent) -> Result<()> {
        let id = self.ensure(extent)?;
        self.get_id_mut(id)
            .ok_or_else(|| Error::new("SN extent EXTRA index is missing"))?
            .retain_reference(&mut extent.deletion)
    }

    fn observe_retention(
        &mut self,
        extent: &mut Extent,
        retention: TimeIntSec64,
        maximum: TimeIntSec64,
    ) -> Result<()> {
        let id = self.ensure(extent)?;
        self.get_id_mut(id)
            .ok_or_else(|| Error::new("SN extent EXTRA index is missing"))?
            .observe_retention(&mut extent.deletion, retention, maximum)?;
        self.drop_if_unused(extent);
        Ok(())
    }

    fn release_soft(
        &mut self,
        extent: &mut Extent,
        now: TimeSec,
        retention: TimeIntSec64,
        maximum: TimeIntSec64,
    ) -> Result<bool> {
        let id = self.ensure(extent)?;
        self.get_id_mut(id)
            .ok_or_else(|| Error::new("SN extent EXTRA index is missing"))?
            .release_soft(&mut extent.deletion, now, retention, maximum)
    }

    fn release_hard(&mut self, extent: &mut Extent) -> Result<bool> {
        if extent.deletion.deleted() {
            return Err(Error::new("retained reference count underflow"));
        }
        let (soft, hard) = self.counts(extent);
        if hard <= soft {
            return Err(Error::new("retained reference is still live"));
        }
        let last = if extent.deletion.extra() {
            self.get_mut(extent)
                .ok_or_else(|| Error::new("SN extent EXTRA index is missing"))?
                .release_hard(&mut extent.deletion)?
        } else {
            extent.deletion.set_deleted();
            true
        };
        self.drop_if_unused(extent);
        Ok(last)
    }

    fn release_reference(&mut self, extent: &mut Extent) -> Result<bool> {
        let (hard_last, has_auxiliary) = if extent.deletion.extra() {
            let extra = self
                .get_mut(extent)
                .ok_or_else(|| Error::new("SN extent EXTRA index is missing"))?;
            let has_auxiliary = extra.references.auxiliary.is_some();
            (extra.release_reference(&mut extent.deletion)?, has_auxiliary)
        } else {
            if extent.deletion.soft_deleted() || extent.deletion.deleted() {
                return Err(Error::new("live reference count underflow"));
            }
            extent.deletion.set_soft_deleted();
            extent.deletion.set_deleted();
            (true, false)
        };
        if hard_last && !has_auxiliary {
            extent.deletion.clear_extra();
            extent.next.store(u32::MAX, Ordering::Release);
        } else {
            self.drop_if_unused(extent);
        }
        Ok(hard_last)
    }

    fn remaining(&self, extent: &Extent, now: TimeSec) -> Result<TimeIntSec64> {
        self.get(extent)
            .ok_or_else(|| Error::new("missing retention metadata"))?
            .remaining(now)
    }

    fn delete(&mut self, extent: &mut Extent, now: TimeSec) -> Result<bool> {
        self.get_mut(extent)
            .ok_or_else(|| Error::new("missing retention metadata"))?
            .delete(&mut extent.deletion, now)
    }

    fn reclaimable(&self, extent: &Extent, now: TimeSec) -> bool {
        self.get(extent).is_some_and(|extra| extra.reclaimable(extent.deletion, now))
    }

    fn reclaim(&mut self, extent: &mut Extent, now: TimeSec) -> bool {
        if !self.reclaimable(extent, now) {
            return false;
        }
        if let Some(extra) = self.get_mut(extent) {
            extra.references.auxiliary = None;
            extra.clear_extra(&mut extent.deletion);
        }
        extent.next.store(u32::MAX, Ordering::Release);
        true
    }

    fn clear(&mut self) {
        let len = self.len.load(Ordering::Acquire);
        for index in 0..len {
            let index = index as u32;
            if !self.slots.is_free(index).expect("issued extent-extra slot") {
                let slot = unsafe { &mut *self.base.as_ptr().add(index as usize) };
                slot.extra = Extra::default();
                unsafe { self.slots.release_allocated(index) }
                    .expect("release extent-extra slot during replay");
            }
        }
    }
}

impl Drop for ExtentExtraTable {
    fn drop(&mut self) {
        for index in 0..self.len.load(Ordering::Acquire) {
            unsafe { std::ptr::drop_in_place(self.base.as_ptr().add(index)) };
        }
    }
}

type StreamTable = pool::LinearHash<
    'static,
    SnStream,
    { align_of::<SnStream>() },
    { std::mem::offset_of!(SnStream, link) },
>;

#[inline]
fn stream_hash(name: &StreamName) -> u64 {
    let mut words = [name.range.get(), name.stream.number(), name.created.number(), 0];
    spookyhash::short_end(&mut words);
    words[0]
}

impl pool::LinearEntry for SnStream {
    type Key = StreamName;

    fn key(&self) -> &Self::Key {
        &self.name
    }

    fn hash(key: &Self::Key) -> u64 {
        stream_hash(key)
    }

    fn next(&self) -> u32 {
        self.link
    }

    fn set_next(&mut self, next: u32) {
        self.link = next;
    }

    unsafe fn next_ptr(&mut self) -> *mut u32 {
        std::ptr::addr_of_mut!(self.link)
    }

    fn init(&mut self, key: &Self::Key, value: Self) {
        self.set(*key, value);
    }

    fn clear(&mut self) {
        SnStream::clear(self);
    }

    fn take(&mut self) -> Self {
        std::mem::replace(self, SnStream::blank())
    }
}

// SAFETY: a fresh slot receives an empty, invalid SN stream with its typed link sentinel.
unsafe impl pool::PoolItem for SnStream {
    unsafe fn init(slot: *mut Self) {
        // SAFETY: the pool provides aligned, fresh storage for one SN stream.
        unsafe { slot.write(SnStream::blank()) };
    }
}

// SAFETY: the stream link is the successor index in the pool/hash chain, and
// every allocation starts with an invalid stream and no successor.
unsafe impl pool::LockedItem for SnStream {
    const LINK_NONE: u32 = StreamId::NONE.get();

    unsafe fn on_alloc(slot: *mut Self) {
        // SAFETY: the pool calls this for an initialized, exclusively owned slot.
        unsafe {
            (*slot).link = StreamId::NONE.get();
            (*slot).deletion = Flags::default();
        }
    }
}

/// Where an extent is, under the name this SN gave it, and what it holds.
///
/// ⚠️ **No first record here** (Asserted, Bob, 2026-08-20), and the reason is not that it
/// was redundant: *"you can concatenate the same extent to multiple streams"*. One extent
/// has **as many first-records as there are streams referencing it**, so the field had no
/// single correct value to hold — it recorded whichever stream happened to create it and
/// was wrong for every other (§17.29.1).
const INLINE_EXTENT_INSTANCES: usize = 4;
const EXTENT_INSTANCE_BYTES: usize = 5;
/// Maximum inline stage membership. The active count comes from `stages.units`.
const STAGE_INSTANCES: usize = common::config::MAX_STAGE_UNITS;

/// An exponential average of extent creations per sync-loop interval.
#[derive(Default)]
struct ExtentRateEma {
    pending_creations: u64,
    average_creations: f64,
}

impl ExtentRateEma {
    fn record(&mut self) {
        self.pending_creations = self.pending_creations.saturating_add(1);
    }

    fn update(&mut self, sync_loop_interval_sec: u64, decay_interval_sec: u64) {
        let weight = sync_loop_interval_sec as f64 / decay_interval_sec as f64;
        let count = std::mem::take(&mut self.pending_creations) as f64;
        self.average_creations += weight * (count - self.average_creations);
    }
}

#[derive(Default)]
struct StagePlanner {
    creations: ExtentRateEma,
    /// EN stage-create requests and their preceding Raft reservations in flight.
    in_flight: HashSet<StageId>,
}

fn stage_count_for(value: f64, round_up: bool) -> usize {
    let value = if round_up { value.ceil() } else { value.floor() };
    if !value.is_finite() || value >= usize::MAX as f64 {
        usize::MAX
    } else {
        value.max(1.0) as usize
    }
}

fn target_stage_count(
    average_creations_per_loop: f64,
    live: usize,
    maximum: usize,
    sync_loop_interval_sec: u64,
    max_per_stage: f64,
    min_per_stage: f64,
) -> usize {
    if maximum == 0 {
        return 0;
    }
    let interval = sync_loop_interval_sec as f64;
    let required =
        stage_count_for(average_creations_per_loop / (max_per_stage * interval), true).min(maximum);
    let allowed = stage_count_for(average_creations_per_loop / (min_per_stage * interval), false)
        .min(maximum);
    if live < required {
        required
    } else if live > allowed {
        required.max(allowed)
    } else {
        live.max(1).min(maximum)
    }
}

/// One staging area is replicated, with the same contents and metadata, on each stage member.
/// Its extent-reference count is reconstructed from extents when a checkpoint is loaded.
#[repr(C)]
struct Stage {
    /// Intrusive link while this slot waits in DelayedPool's retirement lists.
    retired_next: AtomicU32,
    id: StageId,
    /// When its last extent reference was removed. Unreferenced stages remain reusable
    /// until StageDeletionDelay expires.
    empty_since: AtomicU64,
    extent_refs: AtomicU32,
    /// The four EN disks storing this stage, primary first. Checkpoints preserve this order.
    disks: [SnDiskId; STAGE_INSTANCES],
    /// Process-local confirmation that the primary EN has created this stage.
    ready: AtomicBool,
    /// Guard against retiring this persistent ID more than once.
    retired: AtomicBool,
    /// Active prefix length in `disks`; the remainder is unused capacity.
    member_count: u8,
}

const _: () = assert!(std::mem::size_of::<Stage>() == 40);

impl Stage {
    fn blank() -> Self {
        Self {
            id: StageId::NONE,
            disks: [SnDiskId::NONE; STAGE_INSTANCES],
            ready: AtomicBool::new(false),
            extent_refs: AtomicU32::new(0),
            empty_since: AtomicU64::new(u64::MAX),
            retired: AtomicBool::new(false),
            retired_next: AtomicU32::new(u32::MAX),
            member_count: 0,
        }
    }

    fn member_disks(&self) -> &[SnDiskId] {
        &self.disks[..usize::from(self.member_count)]
    }

    fn from_disks(
        id: StageId,
        disks: &[SnDiskId],
        extent_refs: u32,
        empty_since: Option<TimeSec>,
    ) -> Result<Self> {
        if id.is_none()
            || disks.is_empty()
            || disks.len() > STAGE_INSTANCES
            || disks.iter().any(|disk| disk.is_none())
        {
            return Err(Error::new("SN staging area needs an id and 1–4 disks"));
        }
        for (at, disk) in disks.iter().enumerate() {
            if disks[..at].contains(disk) {
                return Err(Error::new("SN staging area names one disk more than once"));
            }
        }
        let mut member_disks = [SnDiskId::NONE; STAGE_INSTANCES];
        member_disks[..disks.len()].copy_from_slice(disks);
        Ok(Self {
            id,
            disks: member_disks,
            ready: AtomicBool::new(false),
            extent_refs: AtomicU32::new(extent_refs),
            empty_since: AtomicU64::new(empty_since.map_or(u64::MAX, TimeSec::number)),
            retired: AtomicBool::new(false),
            retired_next: AtomicU32::new(u32::MAX),
            member_count: disks.len() as u8,
        })
    }

    fn empty_since(&self) -> Option<TimeSec> {
        match self.empty_since.load(Ordering::Acquire) {
            u64::MAX => None,
            seconds => Some(TimeSec::new(seconds)),
        }
    }

    fn init(&mut self) {
        self.id = StageId::NONE;
        self.disks = [SnDiskId::NONE; STAGE_INSTANCES];
        self.member_count = 0;
        self.ready.store(false, Ordering::Relaxed);
        self.extent_refs.store(0, Ordering::Relaxed);
        self.empty_since.store(u64::MAX, Ordering::Relaxed);
        self.retired.store(false, Ordering::Relaxed);
        self.retired_next.store(u32::MAX, Ordering::Relaxed);
    }
}

unsafe impl pool::PoolItem for Stage {
    unsafe fn init(slot: *mut Self) {
        // SAFETY: the pool provides aligned, fresh storage for one Stage.
        unsafe {
            slot.write(Self::blank());
            (*slot).init();
        }
    }
}

impl pool::DelayedItem for Stage {
    fn retired_next(&self) -> &AtomicU32 {
        &self.retired_next
    }
}

type StagePool = pool::DelayedPool<Stage, { align_of::<Stage>() }>;

#[repr(C)]
#[derive(Debug)]
struct Extent {
    /// For a valid extent with `Flags::EXTRA`, this is its ExtentExtraId; otherwise it is the
    /// delayed-pool link or its sentinel. `Flags::EXTRA` is defined in `common::deletion::Flags`.
    next: AtomicU32,
    /// Pairs with `next` so the 64-bit timestamp starts at an 8-byte boundary.
    id: ExtentId,
    created: TimeSec,
    logical: ELoff,
    compressed: ECoff,
    /// The staging area that owns the staged instances of this extent; its primary is first
    /// in `disks` below, matching the Stage's primary.
    stage: StageId,
    records: ERoff,
    /// Four common instances inline; overflow lives in this extent's EXTRA sidecar.
    /// Stage instance disks in primary-first order, so FE routes staged reads and appends to [0].
    disks: [SnDiskId; INLINE_EXTENT_INSTANCES],
    /// Per-instance state bits are defined in `common::instance`.
    instance_flags: [u8; INLINE_EXTENT_INSTANCES],
    /// Total instance count, including any overflow instances.
    instance_count: u8,
    /// Bit definitions are in `common::deletion::Flags` (`common/src/deletion.rs`).
    deletion: Flags,
    /// Finalized independently of any stream that references this extent.
    sealed: bool,
    /// Primary-local seal admission and delayed-ID retirement bits, absent from
    /// Raft state and checkpoints. Definitions are tagged `FLAG GROUP: Extent.localflags`.
    localflags: AtomicU8,
}

const _: () = assert!(std::mem::size_of::<Extent>() == 56);

struct ExtentInstances<'a> {
    disks: &'a [SnDiskId; INLINE_EXTENT_INSTANCES],
    /// Per-instance state bits from `common::instance`, parallel to `disks`.
    flags: &'a [u8; INLINE_EXTENT_INSTANCES],
    inline_count: usize,
    inline_at: usize,
    overflow: &'a [u8],
    overflow_at: usize,
}

impl Iterator for ExtentInstances<'_> {
    type Item = (SnDiskId, u8);

    fn next(&mut self) -> Option<Self::Item> {
        if self.inline_at < self.inline_count {
            let at = self.inline_at;
            self.inline_at += 1;
            return Some((self.disks[at], self.flags[at]));
        }
        if self.overflow_at >= self.overflow.len() {
            return None;
        }
        let at = self.overflow_at;
        self.overflow_at += EXTENT_INSTANCE_BYTES;
        let disk = u32::from_le_bytes(self.overflow[at..at + 4].try_into().unwrap());
        Some((SnDiskId::new(disk), self.overflow[at + 4]))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.inline_count - self.inline_at
            + (self.overflow.len() - self.overflow_at) / EXTENT_INSTANCE_BYTES;
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for ExtentInstances<'_> {}

fn encode_instance_overflow(
    count: usize,
    instances: impl IntoIterator<Item = (SnDiskId, u8)>,
) -> Result<Vec<u8>> {
    let overflow_count = count.saturating_sub(INLINE_EXTENT_INSTANCES);
    let bytes = overflow_count
        .checked_mul(EXTENT_INSTANCE_BYTES)
        .ok_or_else(|| Error::new("SN extent instance overflow is too large"))?;
    let mut encoded = Vec::new();
    encoded
        .try_reserve_exact(bytes)
        .map_err(|_| Error::new("SN extent instance overflow allocation failed"))?;
    for (disk, flags) in instances.into_iter().skip(INLINE_EXTENT_INSTANCES) {
        encoded.extend_from_slice(&disk.get().to_le_bytes());
        encoded.push(flags);
    }
    Ok(encoded)
}

impl Extent {
    /// `next` is the delayed-pool link while invalid. For a valid extent with EXTRA set,
    /// the same word stores its ExtentExtraId.
    fn extra_id(&self) -> Option<ExtentExtraId> {
        if !self.deletion.is_valid() || !self.deletion.extra() {
            return None;
        }
        let id = ExtentExtraId::new(self.next.load(Ordering::Acquire));
        (!id.is_none()).then_some(id)
    }

    fn blank() -> Self {
        Self {
            next: AtomicU32::new(u32::MAX),
            id: ExtentId::NONE,
            created: TimeSec::EPOCH,
            logical: ELoff::ZERO,
            compressed: ECoff::ZERO,
            stage: StageId::NONE,
            records: ERoff::ZERO,
            disks: [SnDiskId::NONE; INLINE_EXTENT_INSTANCES],
            instance_flags: [0; INLINE_EXTENT_INSTANCES],
            instance_count: 0,
            deletion: Flags::default(),
            sealed: false,
            localflags: AtomicU8::new(0),
        }
    }

    fn snapshot(&self, overflow: &[u8]) -> Result<ExtentData> {
        let mut disks = Vec::with_capacity(usize::from(self.instance_count));
        let mut instance_flags = Vec::with_capacity(usize::from(self.instance_count));
        for (disk, flags) in self.instances(overflow)? {
            disks.push(disk);
            instance_flags.push(flags);
        }
        Ok(ExtentData {
            deletion: self.deletion,
            sealed: self.sealed,
            logical: self.logical,
            compressed: self.compressed,
            id: self.id,
            stage: self.stage,
            records: self.records,
            created: self.created,
            disks,
            instance_flags,
        })
    }

    fn from_data(data: ExtentData) -> Self {
        let (extent, overflow) =
            Self::from_data_with_overflow(data).expect("valid extent data fits its instance count");
        assert!(
            overflow.is_empty(),
            "use from_data_with_overflow for an extent with EXTRA instances"
        );
        extent
    }

    fn from_data_with_overflow(data: ExtentData) -> Result<(Self, Vec<u8>)> {
        let count = u8::try_from(data.disks.len())
            .map_err(|_| Error::new("SN extent has more than 255 instances"))?;
        if data.disks.len() != data.instance_flags.len() {
            return Err(Error::new("SN extent instance flags do not match its disk list"));
        }
        let overflow = encode_instance_overflow(
            data.disks.len(),
            data.disks.iter().copied().zip(data.instance_flags.iter().copied()),
        )?;
        let mut disks = [SnDiskId::NONE; INLINE_EXTENT_INSTANCES];
        let mut instance_flags = [0; INLINE_EXTENT_INSTANCES];
        for (at, (&disk, &flags)) in
            data.disks.iter().zip(&data.instance_flags).take(INLINE_EXTENT_INSTANCES).enumerate()
        {
            disks[at] = disk;
            instance_flags[at] = flags;
        }
        let mut deletion = data.deletion;
        if !overflow.is_empty() {
            deletion.set_extra();
        }
        Ok((
            Self {
                next: AtomicU32::new(u32::MAX),
                id: data.id,
                created: data.created,
                logical: data.logical,
                compressed: data.compressed,
                stage: data.stage,
                records: data.records,
                disks,
                instance_flags,
                instance_count: count,
                deletion,
                sealed: data.sealed,
                localflags: AtomicU8::new(0),
            },
            overflow,
        ))
    }

    fn instances<'a>(&'a self, overflow: &'a [u8]) -> Result<ExtentInstances<'a>> {
        let count = usize::from(self.instance_count);
        let inline_count = count.min(INLINE_EXTENT_INSTANCES);
        let overflow_bytes = (count - inline_count) * EXTENT_INSTANCE_BYTES;
        if overflow.len() != overflow_bytes || (overflow_bytes != 0 && !self.deletion.extra()) {
            return Err(Error::new("SN extent overflow instances do not match its count"));
        }
        Ok(ExtentInstances {
            disks: &self.disks,
            flags: &self.instance_flags,
            inline_count,
            inline_at: 0,
            overflow,
            overflow_at: 0,
        })
    }

    fn set_instances(&mut self, instances: &[(SnDiskId, u8)]) -> Result<Vec<u8>> {
        let count = u8::try_from(instances.len())
            .map_err(|_| Error::new("SN extent has more than 255 instances"))?;
        let overflow = encode_instance_overflow(instances.len(), instances.iter().copied())?;
        self.disks = [SnDiskId::NONE; INLINE_EXTENT_INSTANCES];
        self.instance_flags = [0; INLINE_EXTENT_INSTANCES];
        for (at, &(disk, flags)) in instances.iter().take(INLINE_EXTENT_INSTANCES).enumerate() {
            self.disks[at] = disk;
            self.instance_flags[at] = flags;
        }
        self.instance_count = count;
        if !overflow.is_empty() {
            self.deletion.set_extra();
        }
        Ok(overflow)
    }

    fn replace_instances(
        &mut self,
        extras: &mut ExtentExtraTable,
        instances: &[(SnDiskId, u8)],
    ) -> Result<()> {
        let overflow = self.set_instances(instances)?;
        if overflow.is_empty() {
            extras.clear_auxiliary(self);
        } else {
            extras.set_auxiliary(self, overflow)?;
        }
        Ok(())
    }

    fn set_instance(
        &mut self,
        extras: &mut ExtentExtraTable,
        disk: SnDiskId,
        flags: u8,
    ) -> Result<()> {
        if disk.is_none() {
            return Err(Error::new("cannot add the NONE SN disk to an extent"));
        }
        let mut instances: Vec<_> = {
            let overflow = extras.auxiliary(self).unwrap_or(&[]);
            self.instances(overflow)?.collect()
        };
        if let Some((_, existing_flags)) =
            instances.iter_mut().find(|(existing, _)| *existing == disk)
        {
            *existing_flags = flags;
        } else {
            instances.push((disk, flags));
        }
        self.replace_instances(extras, &instances)
    }

    fn remove_instance(
        &mut self,
        extras: &mut ExtentExtraTable,
        disk: SnDiskId,
    ) -> Result<()> {
        let mut instances: Vec<_> = {
            let overflow = extras.auxiliary(self).unwrap_or(&[]);
            self.instances(overflow)?.collect()
        };
        let Some(at) = instances.iter().position(|&(existing, _)| existing == disk) else {
            return Err(Error::new("SN disk is not an instance of the extent"));
        };
        instances.remove(at);
        self.replace_instances(extras, &instances)
    }

    fn init(&mut self) {
        self.next.store(u32::MAX, Ordering::Release);
        self.deletion = Flags::default();
        self.sealed = false;
        self.localflags.store(0, Ordering::Release);
        self.stage = StageId::NONE;
        self.disks = [SnDiskId::NONE; INLINE_EXTENT_INSTANCES];
        self.instance_flags = [0; INLINE_EXTENT_INSTANCES];
        self.instance_count = 0;
    }

    fn seal_in_progress(&self) -> bool {
        self.localflags.load(Ordering::Acquire) & EXTENT_SEAL_IN_PROGRESS != 0
    }

    fn is_retired(&self) -> bool {
        self.localflags.load(Ordering::Acquire) & EXTENT_RETIRED != 0
    }

    fn clear_retired(&self) {
        self.localflags.fetch_and(!EXTENT_RETIRED, Ordering::Release);
    }

    fn mark_retired(&self) -> bool {
        self.localflags
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |flags| {
                ((flags & EXTENT_RETIRED) == 0).then_some(flags | EXTENT_RETIRED)
            })
            .is_ok()
    }
}

// SAFETY: init writes a complete Extent into fresh slot storage before it is used.
unsafe impl pool::PoolItem for Extent {
    unsafe fn init(slot: *mut Self) {
        // SAFETY: the pool provides aligned, fresh storage for one Extent.
        unsafe {
            slot.write(Self::blank());
            (*slot).init();
        }
    }
}

impl pool::DelayedItem for Extent {
    fn retired_next(&self) -> &AtomicU32 {
        &self.next
    }
}

type ExtentPool = pool::DelayedPool<Extent, { align_of::<Extent>() }>;

/// Per-EN grouping of the disk-specific extent indexes.
#[derive(Default)]
struct EnDiskExtentIndexes {
    disks: Vec<Option<DiskExtentTree>>,
}

impl EnDiskExtentIndexes {
    fn get(&self, id: DiskId) -> Option<&DiskExtentTree> {
        if id.is_none() {
            return None;
        }
        self.disks.get(id.get() as usize)?.as_ref()
    }

    fn get_mut(&mut self, id: DiskId) -> Option<&mut DiskExtentTree> {
        if id.is_none() {
            return None;
        }
        self.disks.get_mut(id.get() as usize)?.as_mut()
    }

    fn get_or_create(&mut self, id: DiskId) -> &mut DiskExtentTree {
        assert!(id.is_some(), "NONE is not an EN disk slot");
        let at = id.get() as usize;
        if self.disks.len() <= at {
            self.disks.resize_with(at + 1, || None);
        }
        self.disks[at].get_or_insert_with(DiskExtentTree::new)
    }

    fn insert(&mut self, id: DiskId, tree: DiskExtentTree) -> Option<DiskExtentTree> {
        assert!(id.is_some(), "NONE is not an EN disk slot");
        let at = id.get() as usize;
        if self.disks.len() <= at {
            self.disks.resize_with(at + 1, || None);
        }
        self.disks[at].replace(tree)
    }

    fn remove(&mut self, id: DiskId) -> Option<DiskExtentTree> {
        if id.is_none() {
            return None;
        }
        self.disks.get_mut(id.get() as usize)?.take()
    }

    fn is_empty(&self) -> bool {
        self.disks.iter().all(Option::is_none)
    }

    fn iter(&self) -> impl Iterator<Item = (DiskId, &DiskExtentTree)> {
        self.disks
            .iter()
            .enumerate()
            .filter_map(|(at, tree)| tree.as_ref().map(|tree| (DiskId::new(at as u16), tree)))
    }

    fn values_mut(&mut self) -> impl Iterator<Item = &mut DiskExtentTree> {
        self.disks.iter_mut().filter_map(Option::as_mut)
    }
}

/// Reverse index from EN disks to their extent instances. Extent rows remain
/// the source of truth; each instance contributes one ExtentId to its disk.
struct DiskExtentIndexes {
    ens: HashMap<EnId, EnDiskExtentIndexes>,
    pool: ExtentTreePool,
}

/// Disk-inventory request timing is process-local. Instance-sync due times are
/// persisted in Raft state; this bit only prevents overlapping requests.
#[derive(Default)]
struct EnSyncState {
    last_disk_sync: Option<Instant>,
    sync_in_flight: bool,
    /// Set only after this process has successfully applied a disk inventory
    /// response since startup; checkpointed timestamps do not satisfy this.
    initial_disk_sync_complete: bool,
}

/// EN-reported availability, with deletion tracked by the SN when a full disk
/// sync omits a disk that still has extent instances.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum EnDiskStatus {
    Ready = 0,
    Unavailable = 1,
    Deleted = 2,
}

impl EnDiskStatus {
    fn from_code(code: u8) -> Result<Self> {
        match code {
            0 => Ok(Self::Ready),
            1 => Ok(Self::Unavailable),
            2 => Ok(Self::Deleted),
            _ => Err(Error::new(format!("unknown EN disk status {code}"))),
        }
    }
}

#[derive(Clone)]
struct EnDiskInfo {
    total_bytes: f64,
    used_bytes: f64,
    status: EnDiskStatus,
    warm: EnInstanceSyncCursor,
    cold: EnInstanceSyncCursor,
    /// Ordered SN-owned changes awaiting acknowledgement from this EN disk.
    pending_updates: VecDeque<EnInstanceUpdate>,
    next_update: u64,
}

impl EnDiskInfo {
    #[cfg(test)]
    fn new(
        total_bytes: f64,
        used_bytes: f64,
        status: EnDiskStatus,
        now: TimeSec,
        scn: Scn,
    ) -> Self {
        let (warm, cold) = if status == EnDiskStatus::Ready {
            // A newly discovered disk has no trusted warm cursor yet. Establish
            // its inventory with cold sync, then begin the warm cadence.
            (inactive_instance_sync_cursor(scn), initial_instance_sync_cursor(now, scn))
        } else {
            (inactive_instance_sync_cursor(scn), inactive_instance_sync_cursor(scn))
        };
        Self {
            total_bytes,
            used_bytes,
            status,
            warm,
            cold,
            pending_updates: VecDeque::new(),
            next_update: 1,
        }
    }
}

#[derive(Clone, Copy)]
enum EnInstanceUpdateKind {
    CheckExists,
    Seal { logical: ELoff, compressed: ECoff, records: ERoff },
    Corrupt,
    Delete { interval: TimeIntSec64, hard: bool, at: TimeSec },
}

#[derive(Clone, Copy)]
struct EnInstanceUpdate {
    sequence: u64,
    id: ExtentId,
    created: TimeSec,
    kind: EnInstanceUpdateKind,
}

#[derive(Clone, Copy)]
struct EnInstanceSyncCursor {
    next_sync: TimeSec,
    scn: Scn,
    nonce: [u8; 16],
    // Inclusive next key. (u64::MAX, ExtentId::NONE) means every legal key
    // was read; ExtentId::NONE cannot occur in a journal-index key.
    start_frame: u64,
    scan_until: Option<u64>,
    start_extent: ExtentId,
}

const SYNC_NEVER: TimeSec = TimeSec::new(u64::MAX);

fn initial_instance_sync_cursor(now: TimeSec, scn: Scn) -> EnInstanceSyncCursor {
    EnInstanceSyncCursor {
        next_sync: now,
        scn,
        nonce: [0; 16],
        start_frame: 0,
        scan_until: None,
        start_extent: ExtentId::FIRST,
    }
}

fn inactive_instance_sync_cursor(scn: Scn) -> EnInstanceSyncCursor {
    EnInstanceSyncCursor {
        next_sync: SYNC_NEVER,
        scn,
        nonce: [0; 16],
        start_frame: 0,
        scan_until: None,
        start_extent: ExtentId::FIRST,
    }
}

#[derive(Clone, Copy)]
struct DiskUsage {
    id: SnEnDiskId,
    cumulative_usage: f64,
    cumulative_total_space: f64,
    cumulative_adjusted_free_space: f64,
}

/// Failure-domain levels supported by SN. Their effective ranking is derived
/// from the current number of unique domains, not from this enum's declaration order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum FailureDomainLevel {
    Disk,
    En,
}

impl FailureDomainLevel {
    /// Stable tie order, preferring the coarser level when domain counts match.
    const ALL: [Self; 2] = [Self::En, Self::Disk];

    fn code(self) -> u64 {
        match self {
            Self::Disk => 0,
            Self::En => 1,
        }
    }

    fn from_code(code: u64) -> Result<Self> {
        match code {
            0 => Ok(Self::Disk),
            1 => Ok(Self::En),
            _ => Err(Error::new(format!("unknown SN placement failure-domain level {code}"))),
        }
    }

    fn id(self, disk: SnEnDiskId) -> FailureDomainId {
        match self {
            Self::Disk => FailureDomainId::Disk(disk),
            Self::En => FailureDomainId::En(disk.en()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum FailureDomainId {
    Disk(SnEnDiskId),
    En(EnId),
}

/// Unique domains represented by the current disk-usage table. Disk count comes
/// directly from that table, avoiding a redundant set of disk IDs.
#[derive(Default)]
struct FailureDomainMap {
    domains: HashMap<FailureDomainLevel, HashSet<FailureDomainId>>,
    coarse_to_fine: Vec<FailureDomainLevel>,
}

impl FailureDomainMap {
    fn from_disk_usage(disk_usage: &[DiskUsage]) -> Self {
        let mut map = Self::default();
        let ens = map.domains.entry(FailureDomainLevel::En).or_default();
        for row in disk_usage {
            ens.insert(FailureDomainId::En(row.id.en()));
        }
        let disk_count = disk_usage.len();
        let en_count = map.domains.get(&FailureDomainLevel::En).map_or(0, HashSet::len);
        let mut levels = FailureDomainLevel::ALL
            .into_iter()
            .map(|level| {
                let count = match level {
                    FailureDomainLevel::Disk => disk_count,
                    FailureDomainLevel::En => en_count,
                };
                (count, level)
            })
            .collect::<Vec<_>>();
        levels.sort_by_key(|(count, _)| *count);
        map.coarse_to_fine = levels.into_iter().map(|(_, level)| level).collect();
        map
    }

    fn count(&self, level: FailureDomainLevel, disk_count: usize) -> usize {
        match level {
            FailureDomainLevel::Disk => disk_count,
            _ => self.domains.get(&level).map_or(0, HashSet::len),
        }
    }

    fn level_for_placement(
        &self,
        disk_count: usize,
        instances: usize,
        placement_slack: f64,
    ) -> FailureDomainLevel {
        let required_domains = placement_slack * instances as f64;
        self.coarse_to_fine
            .iter()
            .copied()
            .find(|&level| self.count(level, disk_count) as f64 >= required_domains)
            .unwrap_or(FailureDomainLevel::Disk)
    }

    fn level_rank(&self, level: FailureDomainLevel) -> usize {
        self.coarse_to_fine
            .iter()
            .position(|&candidate| candidate == level)
            .expect("SN has failure-domain level")
    }

    fn unique_level_rank(&self, candidate: SnEnDiskId, selected: &[SnEnDiskId]) -> Option<usize> {
        // Scan from coarsest to finest. A candidate that is unique at an earlier
        // level is preferable; collisions there may still be distinct at a finer level.
        for (rank, &level) in self.coarse_to_fine.iter().enumerate() {
            let candidate_id = level.id(candidate);
            if !selected.iter().any(|disk| level.id(*disk) == candidate_id) {
                return Some(rank);
            }
        }
        None
    }
}

#[derive(Default)]
struct EnInfo {
    last_disk_sync: Option<TimeSec>,
    next_warm_sync: Option<TimeSec>,
    next_cold_sync: Option<TimeSec>,
    disks: EnDiskTable,
}

/// Disk IDs within an EN are compact, so index directly by DiskId and leave
/// `None` in slots for removed disks while higher IDs are still present.
#[derive(Default)]
struct EnDiskTable {
    rows: Vec<Option<EnDiskInfo>>,
    /// Tombstones parallel to `rows`, preventing a removed ID from being reused.
    retired: Vec<bool>,
}

impl EnDiskTable {
    fn ensure_len(&mut self, len: usize) {
        if self.rows.len() < len {
            self.rows.resize_with(len, || None);
        }
        if self.retired.len() < len {
            self.retired.resize(len, false);
        }
    }

    fn get(&self, id: DiskId) -> Option<&EnDiskInfo> {
        if id.is_none() {
            return None;
        }
        self.rows.get(id.get() as usize)?.as_ref()
    }

    fn get_mut(&mut self, id: DiskId) -> Option<&mut EnDiskInfo> {
        if id.is_none() {
            return None;
        }
        self.rows.get_mut(id.get() as usize)?.as_mut()
    }

    fn contains_key(&self, id: DiskId) -> bool {
        self.get(id).is_some()
    }

    fn insert(&mut self, id: DiskId, info: EnDiskInfo) -> Option<EnDiskInfo> {
        assert!(id.is_some(), "NONE is not an EN disk slot");
        let at = id.get() as usize;
        if self.rows.len() <= at {
            self.ensure_len(at + 1);
        }
        self.rows[at].replace(info)
    }

    fn remove(&mut self, id: DiskId) -> Option<EnDiskInfo> {
        if id.is_none() {
            return None;
        }
        self.rows.get_mut(id.get() as usize)?.take()
    }

    fn iter(&self) -> impl Iterator<Item = (DiskId, &EnDiskInfo)> {
        self.rows
            .iter()
            .enumerate()
            .filter_map(|(at, info)| info.as_ref().map(|info| (DiskId::new(at as u16), info)))
    }

    fn values(&self) -> impl Iterator<Item = &EnDiskInfo> {
        self.rows.iter().filter_map(Option::as_ref)
    }

    fn is_retired(&self, id: DiskId) -> bool {
        self.retired.get(id.get() as usize).copied().unwrap_or(false)
    }

    fn activate(&mut self, id: DiskId) {
        assert!(id.is_some(), "NONE is not an EN disk slot");
        let at = id.get() as usize;
        if self.retired.len() <= at {
            self.ensure_len(at + 1);
        }
        self.retired[at] = false;
    }

    fn retire(&mut self, id: DiskId) -> bool {
        assert!(id.is_some(), "NONE is not an EN disk slot");
        let at = id.get() as usize;
        if self.retired.len() <= at {
            self.ensure_len(at + 1);
        }
        std::mem::replace(&mut self.retired[at], true)
    }

    fn retired_ids(&self) -> impl Iterator<Item = DiskId> + '_ {
        self.retired
            .iter()
            .enumerate()
            .filter_map(|(at, retired)| retired.then_some(DiskId::new(at as u16)))
    }
}

fn recompute_en_sync_due_times(en: &mut EnInfo) {
    en.next_warm_sync = en.disks.values().map(|disk| disk.warm.next_sync).min();
    en.next_cold_sync = en.disks.values().map(|disk| disk.cold.next_sync).min();
}

#[derive(Clone)]
struct EnDiskSyncRow {
    disk: DiskId,
    total_bytes: f64,
    used_bytes: f64,
    status: EnDiskStatus,
}

struct EnDiskSyncCmd {
    en: EnId,
    sync_time: TimeSec,
    sync_scn: Scn,
    disks: Vec<EnDiskSyncRow>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum EnSyncKind {
    Disks = 0,
    Warm = 1,
    Cold = 2,
}

impl EnSyncKind {
    fn from_code(code: u8) -> Result<Self> {
        match code {
            0 => Ok(Self::Disks),
            1 => Ok(Self::Warm),
            2 => Ok(Self::Cold),
            _ => Err(Error::new(format!("unknown EN sync kind {code}"))),
        }
    }
}

#[derive(Clone)]
struct EnInstanceSyncDisk {
    disk: DiskId,
    cursor: EnInstanceSyncCursor,
    updates: Vec<EnInstanceUpdate>,
}

struct EnInstanceSyncCmd {
    en: EnId,
    kind: EnSyncKind,
    sync_time: TimeSec,
    sync_scn: Scn,
    next_warm_sync: Option<TimeSec>,
    next_cold_sync: Option<TimeSec>,
    disks: Vec<DiskId>,
    cold_sync_required: Vec<DiskId>,
    requested: Vec<EnInstanceSyncDisk>,
    statuses: Vec<EnSyncDiskStatus>,
    partial: Option<(DiskId, u64, u64, ExtentId)>,
    extents: Vec<EnSyncExtent>,
    mismatches: Vec<EnInstanceSyncMismatch>,
}

#[derive(Clone, Copy)]
struct EnSyncDiskStatus {
    disk: DiskId,
    nonce: [u8; 16],
    highwater: u64,
    update_ack: u64,
}

#[derive(Clone, Copy)]
struct EnSyncExtent {
    disk: DiskId,
    frame: u64,
    updated: TimeSec,
    id: ExtentId,
    created: TimeSec,
    /// Bit definitions are in `common::deletion::Flags` (`common/src/deletion.rs`).
    deletion: Flags,
    sealed: bool,
    logical: ELoff,
    compressed: ECoff,
    records: ERoff,
    /// Per-instance state bits are defined in `common::instance`.
    instance_flags: u8,
}

type EnSyncInstanceState = common::instance_sync::InstanceState;

#[derive(Clone, Copy)]
struct EnInstanceSyncMismatch {
    disk: DiskId,
    id: ExtentId,
    created: TimeSec,
    actual: Option<EnSyncInstanceState>,
}

struct EnInstanceSyncResult {
    completed: Vec<DiskId>,
    cold_sync_required: Vec<DiskId>,
    /// (disk, next frame, fixed scan highwater, next extent ID).
    partial: Option<(DiskId, u64, u64, ExtentId)>,
    requested: Vec<EnInstanceSyncDisk>,
    statuses: Vec<EnSyncDiskStatus>,
    extents: Vec<EnSyncExtent>,
    mismatches: Vec<EnInstanceSyncMismatch>,
}

enum EnInstanceSyncPlan {
    None,
    Sync(EnSyncKind, Vec<EnInstanceSyncDisk>),
}

fn plan_en_instance_sync(
    en: Option<&EnInfo>,
    now: TimeSec,
    max_updates: usize,
) -> EnInstanceSyncPlan {
    let Some(en) = en else { return EnInstanceSyncPlan::None };
    let kind = if en.next_warm_sync.is_some_and(|due| due.past(now)) {
        Some(EnSyncKind::Warm)
    } else if en.next_cold_sync.is_some_and(|due| due.past(now)) {
        Some(EnSyncKind::Cold)
    } else {
        None
    };
    let Some(kind) = kind else { return EnInstanceSyncPlan::None };
    let mut update_budget = max_updates;
    let mut disks = Vec::new();
    for (id, info) in en.disks.iter() {
        if info.status != EnDiskStatus::Ready {
            continue;
        }
        let cursor = match kind {
            EnSyncKind::Warm => info.warm,
            EnSyncKind::Cold => info.cold,
            EnSyncKind::Disks => continue,
        };
        if !cursor.next_sync.past(now) {
            continue;
        }
        let updates = if kind == EnSyncKind::Warm {
            let count = info.pending_updates.len().min(update_budget);
            update_budget -= count;
            info.pending_updates.iter().take(count).copied().collect()
        } else {
            Vec::new()
        };
        disks.push(EnInstanceSyncDisk { disk: id, cursor, updates });
    }
    if disks.is_empty() { EnInstanceSyncPlan::None } else { EnInstanceSyncPlan::Sync(kind, disks) }
}

fn after_seconds(now: TimeSec, seconds: u64) -> TimeSec {
    TimeSec::new(now.number().saturating_add(seconds))
}

struct BuildDiskUsageCmd {
    capped_free_space_bits: u64,
    subtract_fraction_average_free_bits: u64,
    placement_slack_bits: u64,
    initial_instances: u64,
}
raft::wire_struct!(BuildDiskUsageCmd, SnBuildDiskUsage, { capped_free_space_bits, subtract_fraction_average_free_bits, placement_slack_bits, initial_instances });

impl DiskExtentIndexes {
    fn new(max_nodes: u32) -> Result<Self> {
        Ok(Self { ens: HashMap::new(), pool: ExtentTreePool::new(max_nodes)? })
    }

    fn insert_one(&mut self, disk: (EnId, DiskId), id: ExtentId) -> Result<bool> {
        let result = {
            let Self { ens, pool } = self;
            ens.entry(disk.0).or_default().get_or_create(disk.1).insert(pool, id)
        };
        if result.is_err() {
            let remove_en = if let Some(en_indexes) = self.ens.get_mut(&disk.0) {
                if en_indexes.get(disk.1).is_some_and(DiskExtentTree::is_empty) {
                    en_indexes.remove(disk.1);
                }
                en_indexes.is_empty()
            } else {
                false
            };
            if remove_en {
                self.ens.remove(&disk.0);
            }
        }
        result
    }

    fn insert_tree(&mut self, disk: (EnId, DiskId), tree: DiskExtentTree) -> Result<()> {
        let en_indexes = self.ens.entry(disk.0).or_default();
        if en_indexes.get(disk.1).is_some() {
            return Err(Error::new("duplicate SN disk extent index tree"));
        }
        en_indexes.insert(disk.1, tree);
        Ok(())
    }

    fn remove_one(&mut self, disk: (EnId, DiskId), id: ExtentId) -> Result<bool> {
        let Self { ens, pool } = self;
        let Some(en_indexes) = ens.get_mut(&disk.0) else {
            return Ok(false);
        };
        let Some(tree) = en_indexes.get_mut(disk.1) else {
            return Ok(false);
        };
        let (removed, empty) = {
            let removed = tree.remove(pool, id)?;
            (removed, tree.is_empty())
        };
        if empty {
            en_indexes.remove(disk.1);
        }
        if en_indexes.is_empty() {
            ens.remove(&disk.0);
        }
        Ok(removed)
    }

    fn contains(&self, disk: (EnId, DiskId), id: ExtentId) -> bool {
        self.ens
            .get(&disk.0)
            .and_then(|en_indexes| en_indexes.get(disk.1))
            .is_some_and(|tree| tree.contains(&self.pool, id))
    }

    fn tree(&self, disk: (EnId, DiskId)) -> Option<&DiskExtentTree> {
        self.ens.get(&disk.0).and_then(|en_indexes| en_indexes.get(disk.1))
    }

    fn has_instances(&self, disk: (EnId, DiskId)) -> bool {
        self.tree(disk).is_some_and(|tree| !tree.is_empty())
    }

    fn insert_extent(
        &mut self,
        id: ExtentId,
        extent_disks: &[SnDiskId],
        disk_roster: &[(EnId, DiskId)],
    ) -> Result<()> {
        let disks = extent_disk_names(extent_disks, disk_roster)?;
        let mut inserted = Vec::with_capacity(disks.len());
        for disk in disks {
            match self.insert_one(disk, id) {
                Ok(true) => inserted.push(disk),
                Ok(false) => {
                    self.rollback_insert(id, &inserted);
                    return Err(Error::new(format!(
                        "extent {} is already indexed for EN {} disk {}",
                        id.get(),
                        disk.0.get(),
                        disk.1.get()
                    )));
                }
                Err(error) => {
                    self.rollback_insert(id, &inserted);
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn rollback_insert(&mut self, id: ExtentId, inserted: &[(EnId, DiskId)]) {
        for &disk in inserted.iter().rev() {
            assert!(
                self.remove_one(disk, id).expect("remove an extent-index rollback"),
                "extent index rollback lost an inserted id"
            );
        }
    }

    fn remove_extent(
        &mut self,
        id: ExtentId,
        extent_disks: &[SnDiskId],
        disk_roster: &[(EnId, DiskId)],
    ) -> Result<()> {
        let disks = extent_disk_names(extent_disks, disk_roster)?;
        if let Some(&disk) = disks.iter().find(|&&disk| !self.contains(disk, id)) {
            return Err(Error::new(format!(
                "extent {} is missing from EN {} disk {} extent index",
                id.get(),
                disk.0.get(),
                disk.1.get()
            )));
        }
        for disk in disks {
            assert!(
                self.remove_one(disk, id).expect("remove an indexed extent"),
                "prechecked extent index entry disappeared"
            );
        }
        Ok(())
    }

    fn clear(&mut self) {
        let Self { ens, pool } = self;
        for en_indexes in ens.values_mut() {
            for tree in en_indexes.values_mut() {
                tree.clear(pool);
            }
        }
        ens.clear();
    }
}

fn extent_disk_names(
    extent_disks: &[SnDiskId],
    disk_roster: &[(EnId, DiskId)],
) -> Result<Vec<(EnId, DiskId)>> {
    let mut names = Vec::with_capacity(extent_disks.len());
    for &sn_disk in extent_disks {
        let &name = disk_roster
            .get(sn_disk.get() as usize)
            .ok_or_else(|| Error::new("SN extent disk index is outside its roster"))?;
        if names.contains(&name) {
            return Err(Error::new("SN extent names the same EN disk twice"));
        }
        names.push(name);
    }
    Ok(names)
}

/// A stable-index table backed by typed pool slots.
struct ExtentTable {
    pool: ExtentPool,
    base: NonNull<Extent>,
    /// Initialized pool prefix, including slots currently free in the bitmap.
    /// This can lag `pool.next` while a growth range is being initialized.
    len: AtomicUsize,
    max: u32,
    /// After restart, skip all free IDs for one second because retire queues are volatile.
    reuse_after_second: AtomicU64,
}

// SAFETY: base points into the owned pool's stable mapping; SN accesses the
// table under its shared state RwLock, len is atomic, and Extents are Send + Sync.
unsafe impl Send for ExtentTable {}
unsafe impl Sync for ExtentTable {}

impl ExtentTable {
    fn new(max_extents: u32) -> pool::Result<Self> {
        let pool = ExtentPool::new(max_extents, 0)?;
        let base = pool.base_ptr();
        let len = pool.issued_blocks() as usize;
        Ok(Self {
            pool,
            base,
            len: AtomicUsize::new(len),
            max: max_extents,
            reuse_after_second: AtomicU64::new(0),
        })
    }

    fn alloc_id(&self) -> pool::Result<ExtentId> {
        let reuse_after = self.reuse_after_second.load(Ordering::SeqCst);
        let fresh_only = reuse_after != 0 && TimeSec::now().number() <= reuse_after;
        if reuse_after != 0 && !fresh_only {
            let _ = self.reuse_after_second.compare_exchange(
                reuse_after,
                0,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
        let raw = if fresh_only {
            self.pool.allocate_fresh_with_len(&self.len)?
        } else {
            self.pool.allocate_with_len(&self.len)?
        };
        let id = ExtentId::new(raw);
        unsafe {
            (*self.base.as_ptr().add(raw as usize)).clear_retired();
        }
        Ok(id)
    }

    fn begin_recovery_window(&self) {
        self.reuse_after_second.store(TimeSec::now().number().saturating_add(1), Ordering::SeqCst);
    }

    fn is_free(&self, id: ExtentId) -> pool::Result<bool> {
        self.pool.is_free(id.get())
    }

    fn reserve_id(&self, id: ExtentId) -> pool::Result<()> {
        if !self.pool.claim_index_with_len(id.get(), &self.len)? {
            return Err(pool::Error::new("block pool index is already allocated"));
        }
        unsafe { (*self.base.as_ptr().add(id.get() as usize)).clear_retired() };
        Ok(())
    }

    fn restore(&self, wanted: ExtentId, extent: Extent) -> Result<()> {
        let index = wanted.get() as usize;
        if wanted.is_none() || index >= self.len() {
            return Err(Error::new("checkpoint extent slot is outside the initialized prefix"));
        }
        if extent.id != wanted || !extent.deletion.is_valid() {
            return Err(Error::new("checkpoint extent slot has an invalid extent"));
        }
        if !self.pool.claim_index(wanted.get()).map_err(|error| {
            Error::new(format!("reserve checkpoint extent {}: {error}", wanted.get()))
        })? {
            return Err(Error::new(format!(
                "checkpoint extent slot {} is already allocated",
                wanted.get()
            )));
        }
        let slot = unsafe { self.base.as_ptr().add(index) };
        // The bitmap claim gives this worker exclusive ownership of this slot.
        unsafe {
            if (*slot).deletion.bits() != 0 {
                return Err(Error::new("checkpoint extent slot was not vacant"));
            }
            *slot = extent;
        }
        Ok(())
    }

    fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    fn release_id(&self, id: ExtentId) -> pool::Result<()> {
        if self.pool.is_free(id.get())? {
            return Err(pool::Error::new("block pool index is already free"));
        }
        let slot = unsafe { &*self.base.as_ptr().add(id.get() as usize) };
        if !slot.mark_retired() {
            return Err(pool::Error::new("block pool index is already retired"));
        }
        // SAFETY: callers hold SN's exclusive state lock and have detached the
        // reserved, non-live extent slot from all application state.
        unsafe { self.pool.retire_index(id.get()) };
        Ok(())
    }

    fn advance(&self, now_second: u64) {
        self.pool.advance(now_second);
    }

    fn reclaim_ready(&self) {
        self.pool.reclaim_ready().expect("reclaiming delayed SN extent IDs");
    }

    fn finish_restore(&mut self, len: usize) -> Result<()> {
        let current = self.len();
        if len < current || len > self.max as usize {
            return Err(Error::new("invalid restored SN extent table length"));
        }
        let prefix =
            u32::try_from(len).map_err(|_| Error::new("restored SN extent table is too large"))?;
        self.pool
            .prepare_restore_with_len(prefix, &self.len)
            .map_err(|error| Error::new(format!("reserve SN extent table prefix: {error}")))?;
        if self.len() != len {
            return Err(Error::new("SN extent table length was not restored"));
        }
        self.begin_recovery_window();
        Ok(())
    }

    fn is_live(&self, id: ExtentId) -> bool {
        let index = id.get() as usize;
        index < self.len() && self[index].deletion.is_valid()
    }

    /// True while an ID is reserved for an operation that has not applied its
    /// extent-create Raft action yet. EN sync can observe the corresponding
    /// append before that action makes the extent live in SN.
    fn is_reserved(&self, id: ExtentId) -> bool {
        let index = id.get() as usize;
        if id.is_none() || index >= self.len() {
            return false;
        }
        let extent = &self[index];
        !extent.deletion.is_valid()
            && !extent.is_retired()
            && self.pool.is_free(id.get()).is_ok_and(|free| !free)
    }

    fn check_vacant(&self, id: ExtentId) -> Result<()> {
        let index = id.get() as usize;
        if id.is_none() || index >= self.max as usize {
            return Err(Error::new("extent slot is out of range"));
        }
        if index < self.len() {
            // Every slot in the published prefix is initialized, including
            // slots the bitmap currently considers free.
            let flags = unsafe { (*self.base.as_ptr().add(index)).deletion };
            if flags.is_valid() {
                return Err(Error::new("extent slot is already occupied"));
            }
            if flags.bits() != 0 {
                return Err(Error::new("extent slot flags are not clear"));
            }
        }
        Ok(())
    }

    /// Write an extent into a slot whose bitmap claim is already held.
    fn insert_reserved(&mut self, wanted: ExtentId, extent: Extent) -> Result<ExtentId> {
        self.check_vacant(wanted)?;
        if self.pool.is_free(wanted.get()).map_err(|error| Error::new(error.to_string()))? {
            return Err(Error::new("reserved extent slot is free"));
        }
        let index = wanted.get() as usize;
        let pointer = unsafe { self.base.as_ptr().add(index) };
        // SAFETY: exact reservation initialized this stable pool slot and it is
        // not currently a live extent.
        if !extent.deletion.is_valid() {
            return Err(Error::new("extent action is missing its valid flag"));
        }
        unsafe {
            let slot = &mut *pointer;
            let mut extent = extent;
            extent.id = wanted;
            *slot = extent;
        }
        Ok(wanted)
    }

    #[cfg(test)]
    fn insert(&mut self, extent: Extent) -> Result<ExtentId> {
        let id = self
            .alloc_id()
            .map_err(|error| Error::new(format!("allocate SN extent slot: {error}")))?;
        self.insert_reserved(id, extent)
    }

    fn reset(&mut self) {
        *self = Self::new(self.max).expect("rebuilding SN extent table");
    }
}

impl Deref for ExtentTable {
    type Target = [Extent];

    fn deref(&self) -> &Self::Target {
        // SAFETY: len covers only initialized, stationary slots in the pool.
        unsafe { std::slice::from_raw_parts(self.base.as_ptr(), self.len()) }
    }
}

impl DerefMut for ExtentTable {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: SN's state write lock serializes mutation and slots are stable.
        let len = self.len();
        unsafe { std::slice::from_raw_parts_mut(self.base.as_ptr(), len) }
    }
}

impl Drop for ExtentTable {
    fn drop(&mut self) {
        for index in 0..self.pool.issued_blocks() as usize {
            // PoolItem::init initialized every issued slot.
            // Use raw pointers so the slice does not retain references to values
            // after their individual lifetimes end.
            unsafe { std::ptr::drop_in_place(self.base.as_ptr().add(index)) };
        }
    }
}

/// Stable-index storage for SN staging areas. The pool is sized to the same
/// maximum as extents; empty stages remain in the table until their deletion delay expires.
struct StageTable {
    pool: StagePool,
    base: NonNull<Stage>,
    len: AtomicUsize,
    live: AtomicUsize,
    max: u32,
    /// After restart, skip free IDs for one second because retire queues are volatile.
    reuse_after_second: AtomicU64,
}

// SAFETY: base points into the owned pool's stable mapping; SN accesses the
// table under its shared state RwLock, len and per-stage reference counts are atomic.
unsafe impl Send for StageTable {}
unsafe impl Sync for StageTable {}

impl StageTable {
    fn new(max_stages: u32) -> pool::Result<Self> {
        let pool = StagePool::new(max_stages, 0)?;
        let base = pool.base_ptr();
        let len = pool.issued_blocks() as usize;
        Ok(Self {
            pool,
            base,
            len: AtomicUsize::new(len),
            live: AtomicUsize::new(0),
            max: max_stages,
            reuse_after_second: AtomicU64::new(0),
        })
    }

    fn alloc_id(&self) -> pool::Result<StageId> {
        let reuse_after = self.reuse_after_second.load(Ordering::SeqCst);
        let fresh_only = reuse_after != 0 && TimeSec::now().number() <= reuse_after;
        if reuse_after != 0 && !fresh_only {
            let _ = self.reuse_after_second.compare_exchange(
                reuse_after,
                0,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
        let raw = if fresh_only {
            self.pool.allocate_fresh_with_len(&self.len)?
        } else {
            self.pool.allocate_with_len(&self.len)?
        };
        let id = StageId::new(raw);
        unsafe { (*self.base.as_ptr().add(raw as usize)).retired.store(false, Ordering::Release) };
        Ok(id)
    }

    fn is_free(&self, id: StageId) -> pool::Result<bool> {
        self.pool.is_free(id.get())
    }

    fn reserve_id(&self, id: StageId) -> pool::Result<()> {
        if !self.pool.claim_index_with_len(id.get(), &self.len)? {
            return Err(pool::Error::new("block pool index is already allocated"));
        }
        unsafe {
            (*self.base.as_ptr().add(id.get() as usize)).retired.store(false, Ordering::Release)
        };
        Ok(())
    }

    fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    fn is_live(&self, id: StageId) -> bool {
        let index = id.get() as usize;
        index < self.len() && self[index].id == id
    }

    fn check_vacant(&self, id: StageId) -> Result<()> {
        let index = id.get() as usize;
        if id.is_none() || index >= self.max as usize {
            return Err(Error::new("staging area slot is out of range"));
        }
        if index < self.len() && !self[index].id.is_none() {
            return Err(Error::new("staging area slot is already occupied"));
        }
        Ok(())
    }

    fn insert_reserved(&mut self, wanted: StageId, stage: Stage) -> Result<()> {
        self.check_vacant(wanted)?;
        if self.pool.is_free(wanted.get()).map_err(|error| Error::new(error.to_string()))? {
            return Err(Error::new("reserved staging area slot is free"));
        }
        let empty = stage.extent_refs.load(Ordering::Acquire) == 0;
        if stage.id != wanted || empty != stage.empty_since().is_some() {
            return Err(Error::new("staging area action has inconsistent identity or references"));
        }
        unsafe { *self.base.as_ptr().add(wanted.get() as usize) = stage };
        self.live.fetch_add(1, Ordering::Release);
        Ok(())
    }

    fn restore(&self, wanted: StageId, stage: Stage) -> Result<()> {
        let index = wanted.get() as usize;
        if wanted.is_none() || index >= self.max as usize || stage.id != wanted {
            return Err(Error::new("checkpoint staging area slot is outside the table"));
        }
        if !self.pool.claim_index_with_len(wanted.get(), &self.len).map_err(|error| {
            Error::new(format!("reserve checkpoint staging area {}: {error}", wanted.get()))
        })? {
            return Err(Error::new(format!(
                "checkpoint staging area slot {} is already allocated",
                wanted.get()
            )));
        }
        let slot = unsafe { self.base.as_ptr().add(index) };
        unsafe {
            if !(*slot).id.is_none() {
                return Err(Error::new("checkpoint staging area slot was not vacant"));
            }
            (*slot).retired.store(false, Ordering::Release);
            *slot = stage;
        }
        self.live.fetch_add(1, Ordering::Release);
        Ok(())
    }

    fn add_extent_reference(&self, id: StageId, disks: &[SnDiskId]) -> Result<()> {
        let stage = self
            .get(id.get() as usize)
            .filter(|stage| stage.id == id)
            .ok_or_else(|| Error::new("extent refers to an unknown staging area"))?;
        if stage.member_disks() != disks {
            return Err(Error::new("staged extent instances do not match their staging area"));
        }
        stage
            .extent_refs
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| count.checked_add(1))
            .map_err(|_| Error::new("staging area extent reference count overflow"))?;
        stage.empty_since.store(u64::MAX, Ordering::Release);
        Ok(())
    }

    fn release_extent_reference(&mut self, id: StageId, now: TimeSec) -> Result<()> {
        let index = id.get() as usize;
        let stage = self
            .get(index)
            .filter(|stage| stage.id == id)
            .ok_or_else(|| Error::new("deleted extent refers to an unknown staging area"))?;
        let prior = stage
            .extent_refs
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| count.checked_sub(1))
            .map_err(|_| Error::new("staging area has no extent references to release"))?;
        if prior == 1 {
            stage.empty_since.store(now.number(), Ordering::Release);
        }
        Ok(())
    }

    fn live_ids(&self) -> Vec<StageId> {
        self.iter().filter(|stage| !stage.id.is_none()).map(|stage| stage.id).collect()
    }

    fn live_count(&self) -> usize {
        self.live.load(Ordering::Acquire)
    }

    fn expired_ids(&self, older_than: TimeSec) -> Vec<StageId> {
        self.iter()
            .filter(|stage| {
                !stage.id.is_none()
                    && stage.extent_refs.load(Ordering::Acquire) == 0
                    && stage.empty_since().is_some_and(|since| since <= older_than)
            })
            .map(|stage| stage.id)
            .collect()
    }

    fn delete_if_expired(&mut self, id: StageId, older_than: TimeSec) -> Result<()> {
        let index = id.get() as usize;
        let Some(stage) = self.get(index).filter(|stage| stage.id == id) else {
            return Ok(());
        };
        if stage.extent_refs.load(Ordering::Acquire) != 0
            || !stage.empty_since().is_some_and(|since| since <= older_than)
        {
            return Ok(());
        }
        let stage = &mut self[index];
        stage.id = StageId::NONE;
        stage.disks = [SnDiskId::NONE; STAGE_INSTANCES];
        stage.member_count = 0;
        stage.ready.store(false, Ordering::Release);
        stage.extent_refs.store(0, Ordering::Release);
        stage.empty_since.store(u64::MAX, Ordering::Release);
        self.live.fetch_sub(1, Ordering::Release);
        self.release_id(id)
            .map_err(|error| Error::new(format!("retire expired staging area {id}: {error}")))
    }

    fn release_id(&mut self, id: StageId) -> pool::Result<()> {
        if self.pool.is_free(id.get())? {
            return Err(pool::Error::new("block pool index is already free"));
        }
        let slot = unsafe { &*self.base.as_ptr().add(id.get() as usize) };
        slot.retired
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| pool::Error::new("block pool index is already retired"))?;
        // SAFETY: callers have detached this reserved or expired stage from all
        // live SN state while holding the exclusive state lock.
        unsafe { self.pool.retire_index(id.get()) };
        Ok(())
    }

    fn begin_recovery_window(&self) {
        self.reuse_after_second.store(TimeSec::now().number().saturating_add(1), Ordering::SeqCst);
    }

    fn advance(&self, now_second: u64) {
        self.pool.advance(now_second);
    }

    fn reclaim_ready(&self) {
        self.pool.reclaim_ready().expect("reclaiming delayed SN staging-area IDs");
    }

    fn finish_restore(&mut self, len: usize) -> Result<()> {
        let current = self.len();
        if len < current || len > self.max as usize {
            return Err(Error::new("invalid restored SN staging area table length"));
        }
        let prefix = u32::try_from(len)
            .map_err(|_| Error::new("restored SN staging area table is too large"))?;
        self.pool.prepare_restore_with_len(prefix, &self.len).map_err(|error| {
            Error::new(format!("reserve SN staging area table prefix: {error}"))
        })?;
        if self.len() != len {
            return Err(Error::new("SN staging area table length was not restored"));
        }
        self.begin_recovery_window();
        Ok(())
    }

    fn reset(&mut self) {
        *self = Self::new(self.max).expect("rebuilding SN staging area table");
    }
}

impl Deref for StageTable {
    type Target = [Stage];

    fn deref(&self) -> &Self::Target {
        unsafe { std::slice::from_raw_parts(self.base.as_ptr(), self.len()) }
    }
}

impl DerefMut for StageTable {
    fn deref_mut(&mut self) -> &mut Self::Target {
        let len = self.len();
        unsafe { std::slice::from_raw_parts_mut(self.base.as_ptr(), len) }
    }
}

impl Drop for StageTable {
    fn drop(&mut self) {
        for index in 0..self.pool.issued_blocks() as usize {
            unsafe { std::ptr::drop_in_place(self.base.as_ptr().add(index)) };
        }
    }
}
/// Persistent extent fields copied into Raft action payloads and held until replies are built.
/// Later lifecycle changes are separate Raft actions that update these flags.
#[derive(Clone, Debug)]
struct ExtentData {
    /// Bit definitions are in `common::deletion::Flags` (`common/src/deletion.rs`).
    deletion: Flags,
    sealed: bool,
    logical: ELoff,
    compressed: ECoff,
    /// The slot index in this SN's extent pool. The full extent name also includes
    /// the SN and creation second, but Raft members must agree on this slot.
    id: ExtentId,
    /// The SN-owned staging area for this extent's staged instances.
    stage: StageId,
    /// Final record count once sealed; it can be zero for a sealed empty extent.
    /// `ERoff`, so it cannot be handed to anything counting a stream's or an object's
    /// records — and 32-bit because an extent seals at 32 MB compressed, so even
    /// one-byte records do not reach 4.3 × 10^9.
    records: ERoff,
    /// The second it was made in, which selects its key (§7.3.3).
    created: TimeSec,
    /// The **disks** holding its instances as indexes into the SN's disk table, primary first.
    disks: Vec<SnDiskId>,
    /// Per-instance state bits from `common::instance`, parallel to `disks`.
    instance_flags: Vec<u8>,
}

fn initial_instance_flags(disks: &[SnDiskId]) -> Vec<u8> {
    vec![common::instance::STAGED; disks.len()]
}

struct CreateCmd {
    names: Vec<StreamName>,
    creator: SnId,
    /// Known totals for an empty stream sealed as part of its creation.
    done: Option<StreamDone>,
}

struct ConcatCmd {
    destination: StreamName,
    left: StreamName,
    right: StreamName,
    creator: SnId,
    require_exists: bool,
    require_absent: bool,
}

struct OpenCmd {
    name: StreamName,
    extent: ExtentRef,
    create_stream: bool,
    creator: SnId,
    sealed: Option<Filled>,
    per_stream: u64,
}

struct StageCreateCmd {
    id: StageId,
    disks: Vec<(EnId, DiskId)>,
}

struct SealCmd {
    name: StreamName,
    id: ExtentId,
    came_to: Filled,
    per_stream: u64,
    next: Option<ExtentRef>,
}

/// An extent description in a Raft action. Disk indexes are local to each SN member,
/// so the action carries the persistent `(EN, disk)` identity instead.
struct ExtentRef {
    /// Bit definitions are in `common::deletion::Flags` (`common/src/deletion.rs`).
    deletion: Flags,
    sealed: bool,
    logical: ELoff,
    compressed: ECoff,
    id: ExtentId,
    stage: StageId,
    records: ERoff,
    created: TimeSec,
    disks: Vec<(EnId, DiskId)>,
    /// Per-instance state bits from `common::instance`, parallel to `disks`.
    instance_flags: Vec<u8>,
}

impl ExtentRef {
    fn from_data(data: ExtentData, roster: &[(EnId, DiskId)]) -> Result<Self> {
        if data.disks.len() != data.instance_flags.len() {
            return Err(Error::new("SN extent instance flags do not match its disk list"));
        }
        let mut disks = Vec::with_capacity(data.disks.len());
        for id in data.disks {
            disks.push(
                *roster
                    .get(id.get() as usize)
                    .ok_or_else(|| Error::new("SN disk index is outside its roster"))?,
            );
        }
        Ok(Self {
            deletion: data.deletion,
            sealed: data.sealed,
            logical: data.logical,
            compressed: data.compressed,
            id: data.id,
            stage: data.stage,
            records: data.records,
            created: data.created,
            disks,
            instance_flags: data.instance_flags,
        })
    }

    fn into_data(self, roster: &[(EnId, DiskId)]) -> Result<ExtentData> {
        if self.disks.len() != self.instance_flags.len() {
            return Err(Error::new("SN extent action instance flags do not match its disks"));
        }
        let mut disks = Vec::with_capacity(self.disks.len());
        for name in self.disks {
            let at = roster
                .iter()
                .position(|&candidate| candidate == name)
                .ok_or_else(|| Error::new("SN extent action names an unknown EN disk"))?;
            disks.push(match u32::try_from(at) {
                Ok(index) if index != u32::MAX => SnDiskId::new(index),
                _ => return Err(Error::new("SN disk roster is too large")),
            });
        }
        Ok(ExtentData {
            deletion: self.deletion,
            sealed: self.sealed,
            logical: self.logical,
            compressed: self.compressed,
            id: self.id,
            stage: self.stage,
            records: self.records,
            created: self.created,
            disks,
            instance_flags: self.instance_flags,
        })
    }
}

struct SealStreamCmd {
    name: StreamName,
    id: ExtentId,
    came_to: Filled,
}

struct DeleteCmd {
    name: StreamName,
    retention: Option<i64>,
    hard: bool,
    now: TimeSec,
    maximum: i64,
}

#[derive(Clone, Debug)]
struct DeleteStagesCmd {
    ids: Vec<StageId>,
    older_than: TimeSec,
}

#[derive(Clone)]
struct DeleteWaiter {
    process: Arc<Process>,
    deletion: Delete,
    done: Respond,
}

#[derive(Default)]
struct DeleteQueue {
    active: HashSet<StreamName>,
    waiting: HashMap<StreamName, VecDeque<DeleteWaiter>>,
}

type ExtentActionKey = (u16, Vec<u8>);

#[derive(Clone, Copy)]
struct PendingSlots {
    extent: ExtentId,
}

fn extent_action_key(action: &raft::Action) -> ExtentActionKey {
    (action.op.code(), action.fields.clone())
}

fn release_extent_id(table: &mut ExtentTable, id: ExtentId) {
    if table.is_live(id) {
        common::logn!("SN extent slot rollback failed", "extent {:?} is live", id);
        return;
    }
    match table.is_free(id) {
        Ok(true) => {}
        Ok(false) => {
            if let Err(error) = table.release_id(id) {
                common::logn!("SN extent slot rollback failed", "extent {:?}, error {}", id, error);
            }
        }
        Err(error) => {
            common::logn!("SN extent slot rollback failed", "extent {:?}, error {}", id, error)
        }
    }
}

fn release_stage_id(table: &mut StageTable, id: StageId) {
    if table.is_live(id) {
        // Another pending create may already have installed this shared Stage.
        return;
    }
    match table.is_free(id) {
        Ok(true) => {}
        Ok(false) => {
            if let Err(error) = table.release_id(id) {
                common::logn!(
                    "SN staging area slot rollback failed",
                    "stage {:?}, error {}",
                    id,
                    error
                );
            }
        }
        Err(error) => {
            common::logn!("SN staging area slot rollback failed", "stage {:?}, error {}", id, error)
        }
    }
}

/// Claim one exact slot before changing any application state. On secondaries,
/// `reserve_id` claims the replicated index; the primary proves its earlier
/// allocation is still held. Any impossible mismatch is logged and fails the
/// whole action before its other fields are applied.
fn claim_extent_id(
    table: &mut ExtentTable,
    id: ExtentId,
    local_id: Option<ExtentId>,
) -> Result<()> {
    if let Some(local) = local_id {
        if local != id {
            common::logn!(
                "SN extent slot claim failed",
                "action extent {:?}, local extent {:?}",
                id,
                local
            );
            return Err(Error::new("local extent reservation does not match Raft action"));
        }
        match table.is_free(id) {
            Ok(false) => {}
            Ok(true) => {
                common::logn!("SN extent slot claim failed", "primary slot {:?} is free", id);
                return Err(Error::new("primary extent slot is free"));
            }
            Err(error) => {
                common::logn!(
                    "SN extent slot claim failed",
                    "primary slot {:?}, error {}",
                    id,
                    error
                );
                return Err(Error::new(error.to_string()));
            }
        }
    } else if let Err(error) = table.reserve_id(id) {
        common::logn!("SN extent slot claim failed", "secondary slot {:?}, error {}", id, error);
        return Err(Error::new(error.to_string()));
    }

    if let Err(error) = table.check_vacant(id) {
        if local_id.is_none() {
            release_extent_id(table, id);
        }
        common::logn!("SN extent slot claim failed", "occupied slot {:?}, error {}", id, error);
        return Err(Error::new(error.to_string()));
    }
    Ok(())
}

fn claim_stage_id(table: &mut StageTable, id: StageId, local_id: Option<StageId>) -> Result<()> {
    if let Some(local) = local_id {
        if local != id {
            return Err(Error::new("local staging area reservation does not match Raft action"));
        }
        match table.is_free(id) {
            Ok(false) => {}
            Ok(true) => return Err(Error::new("primary staging area slot is free")),
            Err(error) => return Err(Error::new(error.to_string())),
        }
    } else {
        table.reserve_id(id).map_err(|error| Error::new(error.to_string()))?;
    }
    if let Err(error) = table.check_vacant(id) {
        if local_id.is_none() {
            let _ = table.release_id(id);
        }
        return Err(error);
    }
    Ok(())
}

/// Add one extent reference to a previously created staging area.
fn add_stage_reference(table: &StageTable, id: StageId, disks: &[SnDiskId]) -> Result<()> {
    if id.is_none() {
        return Err(Error::new("staged extent has no staging area id"));
    }
    table.add_extent_reference(id, disks)
}

fn staged_instance_disks(extent: &ExtentData) -> Result<Vec<SnDiskId>> {
    if extent.disks.len() != extent.instance_flags.len() {
        return Err(Error::new("extent instance flags do not match its disk list"));
    }
    let disks: Vec<_> = extent
        .disks
        .iter()
        .zip(&extent.instance_flags)
        .filter_map(|(&disk, &flags)| (flags & common::instance::STAGED != 0).then_some(disk))
        .collect();
    if disks.is_empty() || disks.len() > STAGE_INSTANCES {
        return Err(Error::new("extent has an invalid number of staged instances for its Stage"));
    }
    Ok(disks)
}

fn write_name(w: &mut StructWriter, name: StreamName) {
    w.range_id(name.range);
    w.stream_id(name.stream);
    w.time_sec(name.created);
}

fn read_name(r: &mut StructReader<'_>) -> Result<StreamName> {
    Ok(StreamName { range: r.range_id()?, stream: r.stream_id()?, created: r.time_sec()? })
}

fn write_extent(w: &mut StructWriter, extent: &ExtentRef) {
    w.number_u8(extent.deletion.bits());
    w.flag(extent.sealed);
    w.extent_id(extent.id);
    w.stage_id(extent.stage);
    w.eloff(extent.logical);
    w.ecoff(extent.compressed);
    w.eroff(extent.records);
    w.time_sec(extent.created);
    w.number_u64(extent.disks.len() as u64);
    for (&(en, disk), &flags) in extent.disks.iter().zip(&extent.instance_flags) {
        w.nested(Op::SnDiskRef, |w| {
            w.en_id(en);
            w.disk_id(disk);
            w.number_u8(flags);
        });
    }
}

fn read_extent(r: &mut StructReader<'_>) -> Result<ExtentRef> {
    let deletion = Flags::from_bits(r.number_u8()?)?;
    let sealed = r.flag()?;
    let id = r.extent_id()?;
    let stage = r.stage_id()?;
    let logical = r.eloff()?;
    let compressed = r.ecoff()?;
    let records = r.eroff()?;
    let created = r.time_sec()?;
    let count =
        usize::try_from(r.number_u64()?).map_err(|_| Error::new("extent disk count overflow"))?;
    if count > r.remaining() / 5 {
        return Err(Error::new("extent disk count exceeds action"));
    }
    let mut disks = Vec::with_capacity(count);
    let mut instance_flags = Vec::with_capacity(count);
    for _ in 0..count {
        let (disk, flags) = r.nested(Op::SnDiskRef, "SN disk reference", |r| {
            let disk = (r.en_id()?, r.disk_id()?);
            let flags = r.number_u8()?;
            if flags & !common::instance::ALL != 0 {
                return Err(Error::new("SN disk reference has unknown instance flags"));
            }
            Ok((disk, flags))
        })?;
        disks.push(disk);
        instance_flags.push(flags);
    }
    Ok(ExtentRef {
        deletion,
        sealed,
        logical,
        compressed,
        id,
        stage,
        records,
        created,
        disks,
        instance_flags,
    })
}

fn write_filled(w: &mut StructWriter, filled: Filled) {
    w.eroff(filled.records);
    w.eloff(filled.logical);
    w.ecoff(filled.compressed);
}

fn read_filled(r: &mut StructReader<'_>) -> Result<Filled> {
    Ok(Filled { records: r.eroff()?, logical: r.eloff()?, compressed: r.ecoff()? })
}

macro_rules! sn_wire {
    ($type:ty, $tag:ident, $write:expr, $read:expr) => {
        impl raft::codec::Wire for $type {
            fn write(&self, w: &mut StructWriter) {
                w.nested(Op::$tag, |w| ($write)(self, w));
            }
            fn read(r: &mut StructReader<'_>) -> Result<Self> {
                r.nested(Op::$tag, stringify!($type), |r| ($read)(r))
            }
        }
    };
}

fn write_en_disk_sync_row(w: &mut StructWriter, row: &EnDiskSyncRow) {
    w.disk_id(row.disk);
    w.number_f64(row.total_bytes);
    w.number_f64(row.used_bytes);
    w.number_u8(row.status as u8);
}

fn read_en_disk_sync_row(r: &mut StructReader<'_>, double_fields: bool) -> Result<EnDiskSyncRow> {
    let disk = r.disk_id()?;
    let total_bytes = if double_fields { r.number_f64()? } else { r.number_u64()? as f64 };
    let used_bytes = if double_fields { r.number_f64()? } else { r.number_u64()? as f64 };
    if !total_bytes.is_finite() || total_bytes < 0.0 || !used_bytes.is_finite() || used_bytes < 0.0
    {
        return Err(Error::new("EN disk sync has an invalid space value"));
    }
    let status = EnDiskStatus::from_code(r.number_u8()?)?;
    if status == EnDiskStatus::Deleted {
        return Err(Error::new("EN cannot report an SN-deleted disk as present"));
    }
    Ok(EnDiskSyncRow { disk, total_bytes, used_bytes, status })
}

fn read_en_disk_sync_response(
    en: EnId,
    sync_time: TimeSec,
    sync_scn: Scn,
    response: Resp,
) -> Result<EnDiskSyncCmd> {
    if response.status != Status::Ok {
        return Err(Error::new(format!("EN returned {}", response.status)));
    }
    let args = response.args();
    let mut disks = Vec::with_capacity(args.len());
    let mut seen = HashSet::with_capacity(args.len());
    for arg in args {
        if arg.op == Op::EmptyResp {
            if args.len() == 1 {
                continue;
            }
            return Err(Error::new("EN disk sync has an empty row among disk records"));
        }
        let row_op = match arg.op {
            Op::EnSyncDisk | Op::EnSyncDiskDouble => arg.op,
            _ => return Err(Error::new("invalid EN disk sync response row")),
        };
        let (mut row, rest) =
            structure(std::slice::from_ref(arg), row_op, "an EN disk sync response row")?;
        if !rest.is_empty() {
            return Err(Error::new("EN disk sync response row has trailing arguments"));
        }
        let disk = read_en_disk_sync_row(&mut row, row_op == Op::EnSyncDiskDouble)?;
        row.done()?;
        if !seen.insert(disk.disk) {
            return Err(Error::new(format!("EN disk sync repeats disk {}", disk.disk)));
        }
        disks.push(disk);
    }
    Ok(EnDiskSyncCmd { en, sync_time, sync_scn, disks })
}

fn en_instance_sync_request(
    sn: SnId,
    kind: EnSyncKind,
    max_instances: u32,
    sync_time: TimeSec,
    sync_scn: Scn,
    disks: &[EnInstanceSyncDisk],
) -> Req {
    let mut payload = StructWriter::new();
    payload.sn_id(sn);
    payload.number_u8(kind as u8);
    payload.number_u32(max_instances);
    payload.time_sec(sync_time);
    payload.scn(sync_scn);
    payload.number_u64(disks.len() as u64);
    for disk in disks {
        payload.nested(Op::EnInstanceSyncDisk, |writer| {
            writer.disk_id(disk.disk);
            write_nonce(writer, disk.cursor.nonce);
            writer.number_u64(disk.cursor.start_frame);
            writer.flag(disk.cursor.scan_until.is_some());
            if let Some(frame) = disk.cursor.scan_until {
                writer.number_u64(frame);
            }
            writer.extent_id(disk.cursor.start_extent);
            writer.number_u64(disk.updates.len() as u64);
            for update in &disk.updates {
                write_en_instance_update(writer, *update);
            }
        });
    }
    Req::new(Op::EnSyncExtents).structure(payload)
}

fn write_en_instance_update(writer: &mut StructWriter, update: EnInstanceUpdate) {
    writer.nested(Op::EnInstanceSyncUpdate, |writer| {
        writer.number_u64(update.sequence);
        writer.extent_id(update.id);
        writer.time_sec(update.created);
        match update.kind {
            EnInstanceUpdateKind::CheckExists => writer.number_u8(4),
            EnInstanceUpdateKind::Seal { logical, compressed, records } => {
                writer.number_u8(1);
                writer.eloff(logical);
                writer.ecoff(compressed);
                writer.eroff(records);
            }
            EnInstanceUpdateKind::Corrupt => writer.number_u8(2),
            EnInstanceUpdateKind::Delete { interval, hard, at } => {
                writer.number_u8(3);
                writer.number_u64(interval.get() as u64);
                writer.flag(hard);
                writer.time_sec(at);
            }
        }
    });
}

fn read_en_instance_update(reader: &mut StructReader<'_>) -> Result<EnInstanceUpdate> {
    reader.nested(Op::EnInstanceSyncUpdate, "an SN instance correction", |reader| {
        let sequence = reader.number_u64()?;
        let id = reader.extent_id()?;
        let created = reader.time_sec()?;
        let kind = match reader.number_u8()? {
            4 => EnInstanceUpdateKind::CheckExists,
            1 => EnInstanceUpdateKind::Seal {
                logical: reader.eloff()?,
                compressed: reader.ecoff()?,
                records: reader.eroff()?,
            },
            2 => EnInstanceUpdateKind::Corrupt,
            3 => EnInstanceUpdateKind::Delete {
                interval: TimeIntSec64::new(reader.number_u64()? as i64),
                hard: reader.flag()?,
                at: reader.time_sec()?,
            },
            code => return Err(Error::new(format!("unknown SN instance correction {code}"))),
        };
        if sequence == 0 || id.is_none() {
            return Err(Error::new("SN instance correction has an invalid identity"));
        }
        Ok(EnInstanceUpdate { sequence, id, created, kind })
    })
}

fn write_en_sync_instance_state(writer: &mut StructWriter, state: EnSyncInstanceState) {
    writer.time_sec(state.created);
    writer.number_u8(state.deletion.bits());
    writer.flag(state.sealed);
    writer.eloff(state.logical);
    writer.ecoff(state.compressed);
    writer.eroff(state.records);
    writer.number_u8(state.flags);
}

fn read_en_sync_instance_state(reader: &mut StructReader<'_>) -> Result<EnSyncInstanceState> {
    let state = EnSyncInstanceState {
        created: reader.time_sec()?,
        deletion: Flags::from_bits(reader.number_u8()?)?,
        sealed: reader.flag()?,
        logical: reader.eloff()?,
        compressed: reader.ecoff()?,
        records: reader.eroff()?,
        flags: reader.number_u8()?,
    };
    if state.flags & !common::instance::ALL != 0
        || state.sealed != (state.flags & common::instance::SEALED != 0)
    {
        return Err(Error::new("EN sync mismatch has invalid instance state"));
    }
    Ok(state)
}

fn write_nonce(writer: &mut StructWriter, nonce: [u8; 16]) {
    writer.number_u64(u64::from_le_bytes(nonce[..8].try_into().unwrap()));
    writer.number_u64(u64::from_le_bytes(nonce[8..].try_into().unwrap()));
}

fn read_nonce(reader: &mut StructReader<'_>) -> Result<[u8; 16]> {
    let low = reader.number_u64()?.to_le_bytes();
    let high = reader.number_u64()?.to_le_bytes();
    let mut nonce = [0; 16];
    nonce[..8].copy_from_slice(&low);
    nonce[8..].copy_from_slice(&high);
    Ok(nonce)
}

fn read_en_instance_sync_response(
    kind: EnSyncKind,
    requested: &[EnInstanceSyncDisk],
    sync_time: TimeSec,
    sync_scn: Scn,
    response: Resp,
) -> Result<EnInstanceSyncResult> {
    if !matches!(kind, EnSyncKind::Warm | EnSyncKind::Cold) {
        return Err(Error::new("invalid EN instance sync response kind"));
    }
    if response.status != Status::Ok {
        let detail = response.message().map(|message| format!(": {message}")).unwrap_or_default();
        return Err(Error::new(format!("EN returned {}{}", response.status, detail)));
    }
    let mut result = EnInstanceSyncResult {
        completed: Vec::new(),
        cold_sync_required: Vec::new(),
        partial: None,
        requested: requested.to_vec(),
        statuses: Vec::new(),
        extents: Vec::new(),
        mismatches: Vec::new(),
    };
    let args = response.args();
    let mut done = Vec::new();
    let mut terminal = false;
    let mut mismatch_ids = HashSet::new();
    for arg in args {
        match arg.op {
            Op::EnInstanceSyncMismatch => {
                if terminal || kind != EnSyncKind::Warm {
                    return Err(Error::new("EN returned an unexpected instance-sync mismatch"));
                }
                let (mut row, rest) = structure(
                    std::slice::from_ref(arg),
                    Op::EnInstanceSyncMismatch,
                    "an EN instance-sync mismatch",
                )?;
                if !rest.is_empty() {
                    return Err(Error::new("EN instance-sync mismatch has trailing arguments"));
                }
                let disk = row.disk_id()?;
                let id = row.extent_id()?;
                let created = row.time_sec()?;
                let actual =
                    if row.flag()? { Some(read_en_sync_instance_state(&mut row)?) } else { None };
                row.done()?;
                if disk.is_none() || id.is_none() || !mismatch_ids.insert((disk, id)) {
                    return Err(Error::new(
                        "EN instance-sync mismatch has invalid or repeated identity",
                    ));
                }
                let request =
                    requested.iter().find(|request| request.disk == disk).ok_or_else(|| {
                        Error::new("EN instance-sync mismatch names an unrequested disk")
                    })?;
                if !request.updates.iter().any(|update| {
                    update.id == id
                        && update.created == created
                        && matches!(
                            update.kind,
                            EnInstanceUpdateKind::CheckExists
                                | EnInstanceUpdateKind::Seal { .. }
                                | EnInstanceUpdateKind::Corrupt
                        )
                }) {
                    return Err(Error::new("EN instance-sync mismatch has no matching SN update"));
                }
                result.mismatches.push(EnInstanceSyncMismatch { disk, id, created, actual });
            }
            Op::EnInstanceSyncExtent => {
                if terminal {
                    return Err(Error::new("EN returned extents after stopping its sync"));
                }
                let (mut row, rest) = structure(
                    std::slice::from_ref(arg),
                    Op::EnInstanceSyncExtent,
                    "an EN instance-sync extent",
                )?;
                if !rest.is_empty() {
                    return Err(Error::new("EN instance-sync extent has trailing arguments"));
                }
                let disk = row.disk_id()?;
                let frame = row.number_u64()?;
                let updated = row.time_sec()?;
                let id = row.extent_id()?;
                let created = row.time_sec()?;
                let deletion = Flags::from_bits(row.number_u8()?)?;
                let sealed = row.flag()?;
                let logical = row.eloff()?;
                let compressed = row.ecoff()?;
                let records = row.eroff()?;
                let instance_flags = row.number_u8()?;
                row.done()?;
                if disk.is_none()
                    || id.is_none()
                    || instance_flags & !common::instance::ALL != 0
                    || sealed != (instance_flags & common::instance::SEALED != 0)
                {
                    return Err(Error::new("EN instance-sync extent has invalid metadata"));
                }
                if result.extents.last().is_some_and(|previous| {
                    if kind == EnSyncKind::Cold {
                        (previous.disk, previous.id) >= (disk, id)
                    } else {
                        (previous.disk, previous.frame, previous.id) >= (disk, frame, id)
                    }
                }) {
                    return Err(Error::new(
                        "EN instance-sync extent rows are not strictly ordered",
                    ));
                }
                result.extents.push(EnSyncExtent {
                    disk,
                    frame,
                    updated,
                    id,
                    created,
                    deletion,
                    sealed,
                    logical,
                    compressed,
                    records,
                    instance_flags,
                });
            }
            Op::EnInstanceSyncDiskDone => {
                if terminal {
                    return Err(Error::new("EN returned disk status after stopping its sync"));
                }
                let (mut row, rest) = structure(
                    std::slice::from_ref(arg),
                    Op::EnInstanceSyncDiskDone,
                    "an EN instance-sync disk result",
                )?;
                if !rest.is_empty() {
                    return Err(Error::new("EN instance-sync disk result has trailing arguments"));
                }
                let disk = row.disk_id()?;
                let complete = row.flag()?;
                let has_next = row.flag()?;
                let next = if has_next || complete {
                    Some((row.number_u64()?, row.number_u64()?, row.extent_id()?))
                } else {
                    None
                };
                let cold_required = row.flag()?;
                let nonce = read_nonce(&mut row)?;
                let highwater = row.number_u64()?;
                let update_ack = row.number_u64()?;
                let acknowledged_time = row.time_sec()?;
                let acknowledged_scn = row.scn()?;
                row.done()?;
                let invalid_cursor = next.is_some_and(|(frame, _, extent)| {
                    if extent.is_none() { !complete || frame != u64::MAX } else { complete }
                });
                if disk.is_none()
                    || invalid_cursor
                    || complete && next.is_none()
                    || next.is_some_and(|(_, target_frame, _)| target_frame > highwater)
                    || (complete && (has_next || cold_required))
                    || (!complete && !has_next && !cold_required)
                    || cold_required && has_next
                {
                    return Err(Error::new("EN instance-sync disk result is invalid"));
                }
                if acknowledged_time != sync_time || acknowledged_scn != sync_scn {
                    return Err(Error::new("EN instance-sync disk result has the wrong watermark"));
                }
                if done.last().is_some_and(|previous: &DiskId| *previous >= disk) {
                    return Err(Error::new("EN instance-sync disk results are not ordered"));
                }
                let request = if requested.is_empty() {
                    let request = EnInstanceSyncDisk {
                        disk,
                        cursor: initial_instance_sync_cursor(sync_time, sync_scn),
                        updates: Vec::new(),
                    };
                    result.requested.push(request.clone());
                    request
                } else {
                    let request = requested
                        .get(done.len())
                        .cloned()
                        .ok_or_else(|| Error::new("EN instance sync returned an extra disk"))?;
                    if request.disk != disk {
                        return Err(Error::new(
                            "EN instance-sync results are not a request prefix",
                        ));
                    }
                    request
                };
                if kind == EnSyncKind::Warm && !cold_required && nonce != request.cursor.nonce {
                    return Err(Error::new(
                        "EN warm-sync nonce does not match the requested history",
                    ));
                }
                done.push(disk);
                if update_ack > request.updates.last().map_or(0, |update| update.sequence) {
                    return Err(Error::new("EN acknowledged an unsent instance correction"));
                }
                result.statuses.push(EnSyncDiskStatus { disk, nonce, highwater, update_ack });
                if complete {
                    result.completed.push(disk);
                } else if let Some((next_frame, target_frame, next_extent)) = next {
                    if kind == EnSyncKind::Warm {
                        let position = (next_frame, next_extent);
                        let start = (request.cursor.start_frame, request.cursor.start_extent);
                        let target = (target_frame, ExtentId::MAX);
                        if position < start
                            || position == start
                                && result.extents.iter().any(|extent| extent.disk == disk)
                            || position > target
                        {
                            return Err(Error::new(
                                "EN warm-sync cursor did not advance within its highwater",
                            ));
                        }
                    } else if next_extent < request.cursor.start_extent
                        || next_extent == request.cursor.start_extent
                            && result.extents.iter().any(|extent| extent.disk == disk)
                    {
                        return Err(Error::new("EN cold-sync cursor did not advance"));
                    }
                    result.partial = Some((disk, next_frame, target_frame, next_extent));
                    terminal = true;
                } else if cold_required {
                    result.cold_sync_required.push(disk);
                }
            }
            _ => return Err(Error::new("invalid EN instance-sync response row")),
        }
    }
    if !requested.is_empty() && !terminal && done.len() != requested.len() {
        return Err(Error::new("EN instance sync omitted a requested disk"));
    }
    let served: HashSet<_> = done.iter().copied().collect();
    if result.extents.iter().any(|extent| !served.contains(&extent.disk)) {
        return Err(Error::new("EN instance-sync extent has no disk result"));
    }
    if result.extents.iter().any(|extent| result.cold_sync_required.contains(&extent.disk)) {
        return Err(Error::new("EN returned extents for a disk requiring cold sync"));
    }
    if result.mismatches.iter().any(|mismatch| !served.contains(&mismatch.disk)) {
        return Err(Error::new("EN instance-sync mismatch has no disk result"));
    }
    Ok(result)
}

sn_wire!(
    EnDiskSyncCmd,
    SnEnDiskSync,
    |v: &EnDiskSyncCmd, w: &mut StructWriter| {
        w.en_id(v.en);
        w.time_sec(v.sync_time);
        w.scn(v.sync_scn);
        w.number_u64(v.disks.len() as u64);
        for row in &v.disks {
            w.nested(Op::EnSyncDiskDouble, |w| write_en_disk_sync_row(w, row));
        }
    },
    |r: &mut StructReader<'_>| {
        let en = r.en_id()?;
        let sync_time = r.time_sec()?;
        let sync_scn = r.scn()?;
        let count = usize::try_from(r.number_u64()?)
            .map_err(|_| Error::new("EN disk sync count overflow"))?;
        // Each nested row is a 2-byte Op plus 2 + 8 + 8 + 1 bytes of fields.
        if count > r.remaining() / 21 {
            return Err(Error::new("EN disk sync count exceeds the action"));
        }
        let mut disks = Vec::with_capacity(count);
        for _ in 0..count {
            disks.push(r.nested_any(|op, r| {
                let double_fields = match op {
                    Op::EnSyncDisk => false,
                    Op::EnSyncDiskDouble => true,
                    _ => return Err(Error::new("invalid EN disk sync row")),
                };
                read_en_disk_sync_row(r, double_fields)
            })?);
        }
        Ok(EnDiskSyncCmd { en, sync_time, sync_scn, disks })
    }
);

sn_wire!(
    EnInstanceSyncCmd,
    SnEnInstanceSync,
    |v: &EnInstanceSyncCmd, w: &mut StructWriter| {
        w.en_id(v.en);
        w.number_u8(v.kind as u8);
        w.time_sec(v.sync_time);
        w.scn(v.sync_scn);
        write_optional_time(w, v.next_warm_sync);
        write_optional_time(w, v.next_cold_sync);
        w.number_u64(v.disks.len() as u64);
        for disk in &v.disks {
            w.disk_id(*disk);
        }
        w.number_u64(v.cold_sync_required.len() as u64);
        for disk in &v.cold_sync_required {
            w.disk_id(*disk);
        }
        w.number_u64(v.requested.len() as u64);
        for request in &v.requested {
            w.nested(Op::EnInstanceSyncDisk, |w| {
                w.disk_id(request.disk);
                w.scn(request.cursor.scn);
                write_nonce(w, request.cursor.nonce);
                w.number_u64(request.cursor.start_frame);
                w.flag(request.cursor.scan_until.is_some());
                if let Some(frame) = request.cursor.scan_until {
                    w.number_u64(frame);
                }
                w.extent_id(request.cursor.start_extent);
                w.number_u64(request.updates.len() as u64);
                for update in &request.updates {
                    write_en_instance_update(w, *update);
                }
            });
        }
        w.number_u64(v.statuses.len() as u64);
        for status in &v.statuses {
            w.disk_id(status.disk);
            write_nonce(w, status.nonce);
            w.number_u64(status.highwater);
            w.number_u64(status.update_ack);
        }
        w.flag(v.partial.is_some());
        if let Some((disk, next_frame, highwater, extent)) = v.partial {
            w.disk_id(disk);
            w.number_u64(next_frame);
            w.number_u64(highwater);
            w.extent_id(extent);
        }
        w.number_u64(v.extents.len() as u64);
        for extent in &v.extents {
            w.nested(Op::EnInstanceSyncExtent, |w| {
                w.disk_id(extent.disk);
                w.number_u64(extent.frame);
                w.time_sec(extent.updated);
                w.extent_id(extent.id);
                w.time_sec(extent.created);
                w.number_u8(extent.deletion.bits());
                w.flag(extent.sealed);
                w.eloff(extent.logical);
                w.ecoff(extent.compressed);
                w.eroff(extent.records);
                w.number_u8(extent.instance_flags);
            });
        }
        w.number_u64(v.mismatches.len() as u64);
        for mismatch in &v.mismatches {
            w.nested(Op::EnInstanceSyncMismatch, |w| {
                w.disk_id(mismatch.disk);
                w.extent_id(mismatch.id);
                w.time_sec(mismatch.created);
                w.flag(mismatch.actual.is_some());
                if let Some(actual) = mismatch.actual {
                    write_en_sync_instance_state(w, actual);
                }
            });
        }
    },
    |r: &mut StructReader<'_>| {
        let en = r.en_id()?;
        let kind = EnSyncKind::from_code(r.number_u8()?)?;
        if kind == EnSyncKind::Disks {
            return Err(Error::new("disk inventory kind in instance sync action"));
        }
        let sync_time = r.time_sec()?;
        let sync_scn = r.scn()?;
        let next_warm_sync = read_optional_time(r)?;
        let next_cold_sync = read_optional_time(r)?;
        let count = usize::try_from(r.number_u64()?)
            .map_err(|_| Error::new("instance sync disk count overflow"))?;
        if count > r.remaining() / 2 {
            return Err(Error::new("instance sync disk count exceeds action"));
        }
        let mut disks = Vec::with_capacity(count);
        for _ in 0..count {
            disks.push(r.disk_id()?);
        }
        let cold_count = usize::try_from(r.number_u64()?)
            .map_err(|_| Error::new("cold-sync-required disk count overflow"))?;
        if cold_count > r.remaining() / 2 {
            return Err(Error::new("cold-sync-required disk count exceeds action"));
        }
        let mut cold_sync_required = Vec::with_capacity(cold_count);
        for _ in 0..cold_count {
            cold_sync_required.push(r.disk_id()?);
        }
        let requested_count = usize::try_from(r.number_u64()?)
            .map_err(|_| Error::new("instance sync request count overflow"))?;
        if requested_count > r.remaining() / 2 {
            return Err(Error::new("instance sync request count exceeds action"));
        }
        let mut requested = Vec::with_capacity(requested_count);
        for _ in 0..requested_count {
            requested.push(r.nested(Op::EnInstanceSyncDisk, "an instance-sync request", |r| {
                let disk = r.disk_id()?;
                let scn = r.scn()?;
                let nonce = read_nonce(r)?;
                let start_frame = r.number_u64()?;
                let scan_until = if r.flag()? { Some(r.number_u64()?) } else { None };
                let start_extent = r.extent_id()?;
                let update_count = usize::try_from(r.number_u64()?)
                    .map_err(|_| Error::new("instance-sync update count overflow"))?;
                if update_count > r.remaining() / 2 {
                    return Err(Error::new("instance-sync update count exceeds action"));
                }
                let mut updates = Vec::with_capacity(update_count);
                for _ in 0..update_count {
                    let update = read_en_instance_update(r)?;
                    if updates
                        .last()
                        .is_some_and(|old: &EnInstanceUpdate| old.sequence >= update.sequence)
                    {
                        return Err(Error::new("instance-sync updates are not ordered"));
                    }
                    updates.push(update);
                }
                if disk.is_none()
                    || (start_extent.is_none()
                        && (kind != EnSyncKind::Warm
                            || start_frame != u64::MAX
                            || scan_until.is_some()))
                    || scan_until.is_some_and(|frame| frame < start_frame)
                {
                    return Err(Error::new("instance-sync request has an invalid cursor"));
                }
                Ok(EnInstanceSyncDisk {
                    disk,
                    cursor: EnInstanceSyncCursor {
                        next_sync: TimeSec::EPOCH,
                        scn,
                        nonce,
                        start_frame,
                        scan_until,
                        start_extent,
                    },
                    updates,
                })
            })?);
        }
        let status_count = usize::try_from(r.number_u64()?)
            .map_err(|_| Error::new("instance-sync status count overflow"))?;
        if status_count > r.remaining() / 2 {
            return Err(Error::new("instance-sync status count exceeds action"));
        }
        let mut statuses = Vec::with_capacity(status_count);
        for _ in 0..status_count {
            let disk = r.disk_id()?;
            let nonce = read_nonce(r)?;
            let highwater = r.number_u64()?;
            let update_ack = r.number_u64()?;
            if disk.is_none()
                || statuses.last().is_some_and(|old: &EnSyncDiskStatus| old.disk >= disk)
            {
                return Err(Error::new("instance-sync statuses are invalid or unordered"));
            }
            statuses.push(EnSyncDiskStatus { disk, nonce, highwater, update_ack });
        }
        let partial = if r.flag()? {
            let disk = r.disk_id()?;
            let next_frame = r.number_u64()?;
            let highwater = r.number_u64()?;
            let extent = r.extent_id()?;
            if disk.is_none() || extent.is_none() || next_frame > highwater {
                return Err(Error::new("partial instance-sync cursor is invalid"));
            }
            Some((disk, next_frame, highwater, extent))
        } else {
            None
        };
        let extent_count = usize::try_from(r.number_u64()?)
            .map_err(|_| Error::new("instance sync extent count overflow"))?;
        if extent_count > r.remaining() / 2 {
            return Err(Error::new("instance sync extent count exceeds action"));
        }
        let mut extents = Vec::with_capacity(extent_count);
        for _ in 0..extent_count {
            extents.push(r.nested(Op::EnInstanceSyncExtent, "an instance-sync extent", |r| {
                let disk = r.disk_id()?;
                let frame = r.number_u64()?;
                let updated = r.time_sec()?;
                let id = r.extent_id()?;
                let created = r.time_sec()?;
                let deletion = Flags::from_bits(r.number_u8()?)?;
                let sealed = r.flag()?;
                let logical = r.eloff()?;
                let compressed = r.ecoff()?;
                let records = r.eroff()?;
                let instance_flags = r.number_u8()?;
                if disk.is_none() || id.is_none() || instance_flags & !common::instance::ALL != 0 {
                    return Err(Error::new("instance-sync extent has invalid identity or flags"));
                }
                Ok(EnSyncExtent {
                    disk,
                    frame,
                    updated,
                    id,
                    created,
                    deletion,
                    sealed,
                    logical,
                    compressed,
                    records,
                    instance_flags,
                })
            })?);
        }
        let mismatch_count = usize::try_from(r.number_u64()?)
            .map_err(|_| Error::new("instance sync mismatch count overflow"))?;
        if mismatch_count > r.remaining() / 2 {
            return Err(Error::new("instance sync mismatch count exceeds action"));
        }
        let mut mismatches = Vec::with_capacity(mismatch_count);
        for _ in 0..mismatch_count {
            mismatches.push(r.nested(
                Op::EnInstanceSyncMismatch,
                "an instance-sync mismatch",
                |r| {
                    let disk = r.disk_id()?;
                    let id = r.extent_id()?;
                    let created = r.time_sec()?;
                    let actual =
                        if r.flag()? { Some(read_en_sync_instance_state(r)?) } else { None };
                    if disk.is_none() || id.is_none() {
                        return Err(Error::new("instance-sync mismatch has invalid identity"));
                    }
                    Ok(EnInstanceSyncMismatch { disk, id, created, actual })
                },
            )?);
        }
        Ok(EnInstanceSyncCmd {
            en,
            kind,
            sync_time,
            sync_scn,
            next_warm_sync,
            next_cold_sync,
            disks,
            cold_sync_required,
            requested,
            statuses,
            partial,
            extents,
            mismatches,
        })
    }
);

fn write_optional_time(writer: &mut StructWriter, time: Option<TimeSec>) {
    writer.flag(time.is_some());
    if let Some(time) = time {
        writer.time_sec(time);
    }
}

fn read_optional_time(reader: &mut StructReader<'_>) -> Result<Option<TimeSec>> {
    if reader.flag()? { Ok(Some(reader.time_sec()?)) } else { Ok(None) }
}

sn_wire!(
    CreateCmd,
    SnCreate,
    |v: &CreateCmd, w: &mut StructWriter| {
        w.number_u64(v.names.len() as u64);
        for name in &v.names {
            write_name(w, *name);
        }
        w.sn_id(v.creator);
        w.flag(v.done.is_some());
        if let Some(done) = v.done {
            done.write(w);
        }
    },
    |r: &mut StructReader<'_>| {
        let count = r.number_u64()?;
        let names = read_names(r, count)?;
        let creator = r.sn_id()?;
        let done = if r.flag()? { Some(StreamDone::read(r)?) } else { None };
        Ok(CreateCmd { names, creator, done })
    }
);

sn_wire!(
    ConcatCmd,
    SnConcat,
    |v: &ConcatCmd, w: &mut StructWriter| {
        write_name(w, v.destination);
        write_name(w, v.left);
        write_name(w, v.right);
        w.sn_id(v.creator);
        w.flag(v.require_exists);
        w.flag(v.require_absent);
    },
    |r: &mut StructReader<'_>| {
        Ok(ConcatCmd {
            destination: read_name(r)?,
            left: read_name(r)?,
            right: read_name(r)?,
            creator: r.sn_id()?,
            require_exists: r.flag()?,
            require_absent: r.flag()?,
        })
    }
);

sn_wire!(
    OpenCmd,
    SnOpen,
    |v: &OpenCmd, w: &mut StructWriter| {
        write_name(w, v.name);
        write_extent(w, &v.extent);
        w.flag(v.create_stream);
        w.sn_id(v.creator);
        w.flag(v.sealed.is_some());
        if let Some(filled) = v.sealed {
            w.eroff(filled.records);
            w.eloff(filled.logical);
            w.ecoff(filled.compressed);
        }
        w.number_u64(v.per_stream);
    },
    |r: &mut StructReader<'_>| {
        let name = read_name(r)?;
        let extent = read_extent(r)?;
        let create_stream = r.flag()?;
        let creator = r.sn_id()?;
        let sealed = if r.flag()? {
            Some(Filled { records: r.eroff()?, logical: r.eloff()?, compressed: r.ecoff()? })
        } else {
            None
        };
        let per_stream = r.number_u64()?;
        Ok(OpenCmd { name, extent, create_stream, creator, sealed, per_stream })
    }
);

sn_wire!(
    StageCreateCmd,
    SnCreateStage,
    |v: &StageCreateCmd, w: &mut StructWriter| {
        w.stage_id(v.id);
        w.number_u32(v.disks.len() as u32);
        for &(en, disk) in &v.disks {
            w.nested(Op::SnDiskRef, |w| {
                w.en_id(en);
                w.disk_id(disk);
            });
        }
    },
    |r: &mut StructReader<'_>| {
        let id = r.stage_id()?;
        let count = r.number_u32()? as usize;
        if !(1..=STAGE_INSTANCES).contains(&count) || count > r.remaining() / 12 {
            return Err(Error::new("SN stage create must name 1–4 disks"));
        }
        let mut disks = Vec::with_capacity(count);
        for _ in 0..count {
            disks.push(
                r.nested(Op::SnDiskRef, "SN stage disk", |r| Ok((r.en_id()?, r.disk_id()?)))?,
            );
        }
        if id.is_none()
            || disks.iter().any(|(en, disk)| en.is_none() || disk.is_none())
            || disks.iter().enumerate().any(|(at, disk)| disks[..at].contains(disk))
        {
            return Err(Error::new("SN stage create has an invalid id or duplicate disks"));
        }
        Ok(StageCreateCmd { id, disks })
    }
);

sn_wire!(
    SealCmd,
    SnSeal,
    |v: &SealCmd, w: &mut StructWriter| {
        write_name(w, v.name);
        w.extent_id(v.id);
        write_filled(w, v.came_to);
        w.number_u64(v.per_stream);
        w.flag(v.next.is_some());
        if let Some(next) = &v.next {
            write_extent(w, next);
        }
    },
    |r: &mut StructReader<'_>| {
        let name = read_name(r)?;
        let id = r.extent_id()?;
        let came_to = read_filled(r)?;
        let per_stream = r.number_u64()?;
        let next = if r.flag()? { Some(read_extent(r)?) } else { None };
        Ok(SealCmd { name, id, came_to, per_stream, next })
    }
);

sn_wire!(
    SealStreamCmd,
    SnSealStream,
    |v: &SealStreamCmd, w: &mut StructWriter| {
        write_name(w, v.name);
        w.extent_id(v.id);
        write_filled(w, v.came_to);
    },
    |r: &mut StructReader<'_>| Ok(SealStreamCmd {
        name: read_name(r)?,
        id: r.extent_id()?,
        came_to: read_filled(r)?,
    })
);

sn_wire!(
    DeleteCmd,
    SnDelete,
    |v: &DeleteCmd, w: &mut StructWriter| {
        write_name(w, v.name);
        w.flag(v.retention.is_some());
        if let Some(retention) = v.retention {
            w.number_u64(retention as u64);
        }
        w.flag(v.hard);
        w.time_sec(v.now);
        w.number_u64(v.maximum as u64);
    },
    |r: &mut StructReader<'_>| {
        let name = read_name(r)?;
        let retention = if r.flag()? { Some(r.number_u64()? as i64) } else { None };
        Ok(DeleteCmd {
            name,
            retention,
            hard: r.flag()?,
            now: r.time_sec()?,
            maximum: r.number_u64()? as i64,
        })
    }
);

sn_wire!(
    DeleteStagesCmd,
    SnDeleteStages,
    |v: &DeleteStagesCmd, w: &mut StructWriter| {
        w.number_u32(v.ids.len() as u32);
        for id in &v.ids {
            w.stage_id(*id);
        }
        w.time_sec(v.older_than);
    },
    |r: &mut StructReader<'_>| {
        let count = r.number_u32()?;
        let mut ids = r.checked_vec(count)?;
        for _ in 0..count {
            ids.push(r.stage_id()?);
        }
        Ok(DeleteStagesCmd { ids, older_than: r.time_sec()? })
    }
);

fn sn_action<T: raft::codec::Wire>(op: Op, value: &T) -> Result<raft::Action> {
    Ok(raft::Action::new(op, raft::codec::encode(value)?))
}

fn en_stage_create_request(sn: SnId, id: StageId, disks: &[(EnId, DiskId)]) -> Req {
    let mut payload = StructWriter::new();
    payload.sn_id(sn);
    payload.stage_id(id);
    payload.number_u32(disks.len() as u32);
    for &(en, disk) in disks {
        payload.en_id(en);
        payload.disk_id(disk);
    }
    Req::new(Op::EnCreateStage).structure(payload)
}

/// An extent **as one stream holds it**: the extent, and where its records start in that
/// stream.
///
/// ⚠️ **The pair exists because the position is not the extent's** (Asserted, Bob,
/// 2026-08-20): *"you can concatenate the same extent to multiple streams"*, so one extent
/// has as many first-records as there are streams referencing it, and none of them is its
/// own (§17.29.1). Anything answering a question about an extent *in a stream* answers with
/// this; anything about the extent itself answers with `Extent`.
#[derive(Clone, Debug)]
#[cfg(test)]
struct Placed {
    extent: ExtentData,
    first: SRoff,
}

/// A stream that will hold no more extents, and how many records it came to. Not a
/// failure: whoever asked needs another stream, and the DN is what makes those.
#[derive(Debug)]
#[cfg(test)]
struct Full {
    records: SRoff,
    /// Set when the stream could not be extended for an ordinary reason instead.
    why: Option<Error>,
}

#[cfg(test)]
impl Full {
    fn records(records: SRoff) -> Full {
        Full { records, why: None }
    }
}

#[cfg(test)]
impl From<Error> for Full {
    fn from(why: Error) -> Full {
        Full { records: SRoff::ZERO, why: Some(why) }
    }
}

use std::cell::RefCell;

thread_local! {
    /// One generator per worker thread, so choosing disks needs no lock.
    static RNG: RefCell<random::Rng> = RefCell::new(random::Rng::new());
}

/// Instances for one extent, taken randomly from the available disks.
#[cfg(test)]
fn pick_disks(total_disks: usize, want: usize) -> Result<Vec<SnDiskId>> {
    if total_disks < want {
        return Err(Error::new(format!(
            "an extent wants {want} instances, and there are only {total_disks} disks",
        )));
    }
    let mut picked = Vec::with_capacity(want);
    RNG.with(|rng| {
        let mut rng = rng.borrow_mut();
        while picked.len() < want {
            let id = SnDiskId::new((rng.next_u64() % total_disks as u64) as u32);
            if !picked.contains(&id) {
                picked.push(id);
            }
        }
    });
    Ok(picked)
}

fn random_below(upper: f64) -> f64 {
    RNG.with(|rng| rng.borrow_mut().next_double() * upper)
}

#[cfg(test)]
fn pick_from_disk_usage(
    disk_usage: &[DiskUsage],
    available: usize,
    disk_ids: &HashMap<SnEnDiskId, SnDiskId>,
    want: usize,
    retries_allowed: u32,
    draw_below: impl FnMut(f64) -> f64,
) -> Result<Vec<SnDiskId>> {
    let failure_domains = FailureDomainMap::from_disk_usage(disk_usage);
    pick_from_disk_usage_with_domains(
        disk_usage,
        available,
        &failure_domains,
        disk_ids,
        want,
        failure_domains.level_for_placement(disk_usage.len(), want, 1.333),
        retries_allowed,
        draw_below,
    )
}

fn pick_from_disk_usage_with_domains(
    disk_usage: &[DiskUsage],
    available: usize,
    failure_domains: &FailureDomainMap,
    disk_ids: &HashMap<SnEnDiskId, SnDiskId>,
    want: usize,
    initial_placement_level: FailureDomainLevel,
    retries_allowed: u32,
    mut draw_below: impl FnMut(f64) -> f64,
) -> Result<Vec<SnDiskId>> {
    if available == 0 {
        return Err(Error::new("SN has no disks with adjusted free space"));
    }
    if available < want {
        return Err(Error::new(format!(
            "SN has {available} available disks, but an extent needs {want} instances"
        )));
    }
    if want == 0 {
        return Ok(Vec::new());
    }
    let mut picked = Vec::with_capacity(want.min(available));

    // If every usable disk is needed, use each exactly once instead of
    // doing weighted draws that would have to reject duplicates.
    if available == want {
        for row in disk_usage {
            picked.push(
                *disk_ids
                    .get(&row.id)
                    .ok_or_else(|| Error::new("SN disk usage names an unknown disk"))?,
            );
        }
        if picked.len() != want {
            return Err(Error::new("SN disk usage table size does not match available disks"));
        }
        return Ok(picked);
    }

    let required_rank = failure_domains.level_rank(initial_placement_level);
    let total = disk_usage.last().map_or(0.0, |row| row.cumulative_adjusted_free_space);
    if total <= 0.0 || !total.is_finite() {
        return Err(Error::new("SN has no adjusted free space"));
    }

    let mut selected = Vec::with_capacity(want);
    while picked.len() < want {
        let mut best: Option<(SnEnDiskId, usize)> = None;
        let mut accepted = None;
        // Include the initial draw plus the configured number of retries.
        for _ in 0..=retries_allowed {
            let byte = draw_below(total);
            let at = disk_usage.partition_point(|row| row.cumulative_adjusted_free_space <= byte);
            let row = disk_usage
                .get(at)
                .ok_or_else(|| Error::new("SN disk usage cumulative total is invalid"))?;
            let Some(rank) = failure_domains.unique_level_rank(row.id, &selected) else {
                continue;
            };
            if best.map_or(true, |(_, best_rank)| rank < best_rank) {
                best = Some((row.id, rank));
            }
            if rank <= required_rank {
                accepted = Some((row.id, rank));
                break;
            }
        }

        // If retries did not find the requested domain, use the best candidate
        // seen, provided it is still on a distinct disk.
        let (stable_disk, _) = accepted.or(best).ok_or_else(|| {
            Error::new(format!(
                "SN could not choose a distinct disk after {retries_allowed} retries"
            ))
        })?;
        let disk = *disk_ids
            .get(&stable_disk)
            .ok_or_else(|| Error::new("SN disk usage names an unknown disk"))?;
        selected.push(stable_disk);
        picked.push(disk);
    }
    Ok(picked)
}

struct SNState {
    /// Keyed by the whole name, `(RangeId, StreamId, CreateSec)`, not just the id (#109).
    /// A re-minted id in a later second is a different key, so stale references cannot
    /// silently find the new stream (`A-NAME-IS-NEVER-REMINTED-IN-ITS-OWN-SECOND`).
    /// Streams are keyed by their full name; IDs remain stable indexes in the extent table.
    stream_map: StreamTable,
    /// Shared pooled nodes for all large stream extent-reference trees.
    reference_tree_pool: ReferenceTreePool,
    /// Stable extent indexes, protected by the same lock as the stream table.
    extent_table: ExtentTable,
    /// Stable staging-area indexes; empty stages remain until their deletion delay expires.
    stage_table: StageTable,
    /// Per-disk indexes of ExtentIds represented in the extents' disk lists.
    disk_extent_indexes: DiskExtentIndexes,
    /// EN disk inventory and the last complete disk/extent sync applied by Raft.
    ens: HashMap<EnId, EnInfo>,
    /// Stable member-local indexes for the EN disks this SN can see. The global
    /// state lock protects this roster: actions extend it while applying under
    /// the write lock, and readers use the shared lock.
    disk_roster: Vec<(EnId, DiskId)>,
    /// Reverse lookup for placement candidates, derived from `disk_roster`.
    disk_ids: HashMap<SnEnDiskId, SnDiskId>,
    /// Cumulative disk usage/space, ordered by stable `(EnId, DiskId)` identity.
    disk_usage: Vec<DiskUsage>,
    disk_usage_available_disks: usize,
    failure_domains: FailureDomainMap,
    initial_placement_level: FailureDomainLevel,
    disk_usage_built_at: Option<TimeSec>,
    /// Side metadata whose lifetime follows its owning stream or extent.
    retired_streams: std::collections::HashSet<StreamName>,
    stream_extras: StreamExtraTable,
    extent_extras: ExtentExtraTable,
    /// Primary-only waiters for an extent that is being created by Raft.
    /// The global lock protects the map; each value has a lock-free waiter stack.
    pending_opens: HashMap<StreamName, PendingOpen>,
    /// Primary-local waiters parked while the tail stream is being sealed.
    seal_gates: HashMap<StreamName, SealGate>,
    /// Primary-local waiters parked while an open extent is being rolled forward.
    extent_seal_gates: HashMap<ExtentId, PendingOpen>,
    streams: u64,
    extents: u64,
    sealed: u64,
    sealed_streams: u64,
}

impl SNState {
    fn extent_instances<'a>(&'a self, extent: &'a Extent) -> Result<ExtentInstances<'a>> {
        let overflow = self.extent_extras.auxiliary(extent).unwrap_or(&[]);
        extent.instances(overflow)
    }

    fn extent_snapshot(&self, id: ExtentId) -> Result<ExtentData> {
        let extent = self
            .extent_table
            .get(id.get() as usize)
            .ok_or_else(|| Error::new("SN extent snapshot names an unknown extent"))?;
        let overflow = self.extent_extras.auxiliary(extent).unwrap_or(&[]);
        extent.snapshot(overflow)
    }

    fn set_extent_instance(&mut self, id: ExtentId, disk: SnDiskId, flags: u8) -> Result<()> {
        let extent = self
            .extent_table
            .get_mut(id.get() as usize)
            .ok_or_else(|| Error::new("SN extent instance update names an unknown extent"))?;
        extent.set_instance(&mut self.extent_extras, disk, flags)
    }

    fn new(max_extents: u32) -> Result<Self> {
        Self::with_stream_buckets(max_extents, 0)
    }

    fn with_stream_buckets(max_extents: u32, stream_buckets: u32) -> Result<Self> {
        let chunks = common::message_pool()
            .map_err(|error| Error::new(format!("get segmented-buffer pool: {error}")))?;
        let stream_map = StreamTable::with_buckets(chunks, MAX_STREAMS, stream_buckets)
            .map_err(|error| Error::new(format!("reserve SN stream table: {error}")))?;
        let tree_nodes = (max_extents
            .div_ceil(common::reference_tree::REFERENCE_LEAF_CAPACITY as u32))
        .saturating_mul(2)
        .max(32_768);
        let reference_tree_pool = ReferenceTreePool::new(tree_nodes)
            .map_err(|error| Error::new(format!("reserve SN stream reference trees: {error}")))?;
        let extent_table = ExtentTable::new(max_extents)
            .map_err(|error| Error::new(format!("reserve SN extent table: {error}")))?;
        let stage_table = StageTable::new(max_extents)
            .map_err(|error| Error::new(format!("reserve SN staging area table: {error}")))?;
        let disk_extent_indexes = DiskExtentIndexes::new(max_extents)
            .map_err(|error| Error::new(format!("reserve SN disk extent indexes: {error}")))?;
        let stream_extras = StreamExtraTable::new()?;
        Ok(Self {
            stream_map,
            reference_tree_pool,
            extent_table,
            stage_table,
            disk_extent_indexes,
            ens: HashMap::new(),
            disk_roster: Vec::new(),
            disk_ids: HashMap::new(),
            disk_usage: Vec::new(),
            disk_usage_available_disks: 0,
            failure_domains: FailureDomainMap::default(),
            initial_placement_level: FailureDomainLevel::Disk,
            disk_usage_built_at: None,
            retired_streams: std::collections::HashSet::new(),
            stream_extras,
            extent_extras: ExtentExtraTable::new()?,
            pending_opens: HashMap::new(),
            seal_gates: HashMap::new(),
            extent_seal_gates: HashMap::new(),
            streams: 0,
            extents: 0,
            sealed: 0,
            sealed_streams: 0,
        })
    }
}

enum OpenWaiter {
    Callback { workers: server::WorkerQueue, done: Respond },
    Forward(SyncSender<Resp>),
}

impl OpenWaiter {
    fn send(self, response: Resp) {
        match self {
            Self::Callback { workers, done } => workers.run(move || done.send(response)),
            Self::Forward(sender) => {
                let _ = sender.send(response);
            }
        }
    }
}

struct OpenDone {
    waiters: Vec<OpenWaiter>,
    extent: Option<(ExtentData, SRoff)>,
}

#[derive(Clone)]
struct Respond(Arc<Mutex<Option<Box<dyn FnOnce(Resp) + Send + 'static>>>>);

impl Respond {
    fn new(done: impl FnOnce(Resp) + Send + 'static) -> Self {
        Self(Arc::new(Mutex::new(Some(Box::new(done)))))
    }

    fn send(&self, response: Resp) {
        let done = self.0.lock().expect("response callback").take();
        if let Some(done) = done {
            done(response);
        }
    }
}

struct OpenNode {
    next: *mut OpenNode,
    waiter: OpenWaiter,
}

// The pointer is published only after the node is initialized. The global write
// lock drains it only after all readers that can push have left.
unsafe impl Send for OpenNode {}

struct PendingOpen {
    head: AtomicPtr<OpenNode>,
}

struct SealGate {
    extent: ExtentId,
    waiters: PendingOpen,
}

impl PendingOpen {
    fn new(waiter: OpenWaiter) -> Self {
        let pending = Self { head: AtomicPtr::new(std::ptr::null_mut()) };
        pending.push(waiter);
        pending
    }

    /// Push is lock-free. Callers hold the SN global read lock, which prevents the
    /// Raft writer from removing this entry while a push is in progress.
    fn push(&self, waiter: OpenWaiter) {
        let node = Box::into_raw(Box::new(OpenNode { next: std::ptr::null_mut(), waiter }));
        let mut head = self.head.load(Ordering::Acquire);
        loop {
            // SAFETY: this node is still private until its successful CAS.
            unsafe { (*node).next = head };
            match self.head.compare_exchange_weak(head, node, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(actual) => head = actual,
            }
        }
    }

    /// Only call while holding the SN global write lock, after all pushers leave.
    fn take(&self) -> Vec<OpenWaiter> {
        let mut node = self.head.swap(std::ptr::null_mut(), Ordering::AcqRel);
        let mut waiters = Vec::new();
        while !node.is_null() {
            // SAFETY: the exclusive global lock excludes pushers and other drainers;
            // this list was allocated by push and each node is reclaimed once.
            let boxed = unsafe { Box::from_raw(node) };
            node = boxed.next;
            waiters.push(boxed.waiter);
        }
        waiters
    }
}

impl Default for PendingOpen {
    fn default() -> Self {
        Self { head: AtomicPtr::new(std::ptr::null_mut()) }
    }
}

impl Drop for PendingOpen {
    fn drop(&mut self) {
        for waiter in self.take() {
            waiter.send(Resp::error(Status::Internal, "SN stopped before opening the extent"));
        }
    }
}

enum OpenCheck {
    Answer(Resp),
    Extent(ExtentData, SRoff),
    Create,
}

struct StreamRefs<'a> {
    inline: ExtentId,
    tail: Option<&'a ExtentRefs>,
    tail_len: usize,
    pool: &'a ReferenceTreePool,
}

enum StreamExtentCursorInner<'a> {
    Inline(ExtentId),
    Tree(ExtentRefsCursor<'a>),
}

/// Position in a stream's sealed extent list. The common tree cursor retains
/// its branch path; the common one-extent representation stays in these inline
/// fields and requires no allocation.
struct StreamExtentCursor<'a> {
    inner: StreamExtentCursorInner<'a>,
}

#[allow(dead_code)] // Full adapter API; current SN callers mostly walk forward.
impl StreamExtentCursor<'_> {
    fn current_id(&self) -> ExtentId {
        match &self.inner {
            StreamExtentCursorInner::Inline(id) => *id,
            StreamExtentCursorInner::Tree(cursor) => cursor.current(),
        }
    }

    fn current_extent<'a>(&self, extents: &'a ExtentTable) -> Option<&'a Extent> {
        extents.get(self.current_id().get() as usize)
    }

    fn reference_ordinal(&self) -> usize {
        match &self.inner {
            StreamExtentCursorInner::Inline(_) => 0,
            StreamExtentCursorInner::Tree(cursor) => cursor.reference_ordinal(),
        }
    }

    fn record_number(&self) -> u64 {
        match &self.inner {
            StreamExtentCursorInner::Inline(_) => 0,
            StreamExtentCursorInner::Tree(cursor) => cursor.record_number(),
        }
    }

    fn logical_offset(&self) -> u64 {
        match &self.inner {
            StreamExtentCursorInner::Inline(_) => 0,
            StreamExtentCursorInner::Tree(cursor) => cursor.logical_offset(),
        }
    }

    fn next(&mut self, measure: impl FnMut(ExtentId) -> Result<(u64, u64)>) -> Result<bool> {
        match &mut self.inner {
            StreamExtentCursorInner::Inline(_) => Ok(false),
            StreamExtentCursorInner::Tree(cursor) => cursor.next(measure),
        }
    }

    fn previous(&mut self, measure: impl FnMut(ExtentId) -> Result<(u64, u64)>) -> Result<bool> {
        match &mut self.inner {
            StreamExtentCursorInner::Inline(_) => Ok(false),
            StreamExtentCursorInner::Tree(cursor) => cursor.previous(measure),
        }
    }

    fn reposition_by_ordinal(
        &mut self,
        ordinal: usize,
        measure: impl FnMut(ExtentId) -> Result<(u64, u64)>,
    ) -> Result<bool> {
        match &mut self.inner {
            StreamExtentCursorInner::Inline(_) => Ok(ordinal == 0),
            StreamExtentCursorInner::Tree(cursor) => cursor.reposition_by_ordinal(ordinal, measure),
        }
    }

    fn reposition_by_record(
        &mut self,
        record: u64,
        mut measure: impl FnMut(ExtentId) -> Result<(u64, u64)>,
    ) -> Result<bool> {
        match &mut self.inner {
            StreamExtentCursorInner::Inline(id) => {
                let (records, _) = measure(*id)?;
                Ok(records != 0 && record < records)
            }
            StreamExtentCursorInner::Tree(cursor) => cursor.reposition_by_record(record, measure),
        }
    }

    fn reposition_by_logical(
        &mut self,
        logical: u64,
        mut measure: impl FnMut(ExtentId) -> Result<(u64, u64)>,
    ) -> Result<bool> {
        match &mut self.inner {
            StreamExtentCursorInner::Inline(id) => {
                let (_, bytes) = measure(*id)?;
                Ok(bytes != 0 && logical < bytes)
            }
            StreamExtentCursorInner::Tree(cursor) => cursor.reposition_by_logical(logical, measure),
        }
    }
}

impl StreamRefs<'_> {
    fn len(&self) -> usize {
        if self.inline.is_none() { self.tail_len } else { 1 }
    }

    fn for_each(&self, mut visit: impl FnMut(ExtentId)) {
        if !self.inline.is_none() {
            visit(self.inline);
        } else if let Some(tail) = self.tail {
            tail.for_each_prefix(self.pool, self.tail_len, visit);
        }
    }

    #[cfg(test)]
    fn get(&self, index: usize) -> Option<ExtentId> {
        if self.inline.is_none() {
            (index < self.tail_len).then(|| self.tail?.get(self.pool, index)).flatten()
        } else {
            (index == 0).then_some(self.inline)
        }
    }

    fn cursor_at_ordinal<'a>(
        &'a self,
        ordinal: usize,
        mut measure: impl FnMut(ExtentId) -> Result<(u64, u64)>,
    ) -> Result<Option<StreamExtentCursor<'a>>> {
        if ordinal >= self.len() {
            return Ok(None);
        }
        if !self.inline.is_none() {
            if ordinal != 0 {
                return Ok(None);
            }
            return Ok(Some(StreamExtentCursor {
                inner: StreamExtentCursorInner::Inline(self.inline),
            }));
        }
        let Some(tail) = self.tail else { return Ok(None) };
        Ok(tail
            .cursor_at_ordinal(self.pool, ordinal, &mut measure)?
            .map(|cursor| StreamExtentCursor { inner: StreamExtentCursorInner::Tree(cursor) }))
    }

    fn cursor_at_record<'a>(
        &'a self,
        record: u64,
        mut measure: impl FnMut(ExtentId) -> Result<(u64, u64)>,
    ) -> Result<Option<StreamExtentCursor<'a>>> {
        if !self.inline.is_none() {
            let (records, _) = measure(self.inline)?;
            return Ok((records != 0 && record < records).then_some(StreamExtentCursor {
                inner: StreamExtentCursorInner::Inline(self.inline),
            }));
        }
        let Some(tail) = self.tail else { return Ok(None) };
        Ok(tail
            .cursor_at_record(self.pool, record, &mut measure)?
            .map(|cursor| StreamExtentCursor { inner: StreamExtentCursorInner::Tree(cursor) }))
    }

    fn cursor_at_logical<'a>(
        &'a self,
        logical: u64,
        mut measure: impl FnMut(ExtentId) -> Result<(u64, u64)>,
    ) -> Result<Option<StreamExtentCursor<'a>>> {
        if !self.inline.is_none() {
            let (_, bytes) = measure(self.inline)?;
            return Ok((bytes != 0 && logical < bytes).then_some(StreamExtentCursor {
                inner: StreamExtentCursorInner::Inline(self.inline),
            }));
        }
        let Some(tail) = self.tail else { return Ok(None) };
        Ok(tail
            .cursor_at_logical(self.pool, logical, &mut measure)?
            .map(|cursor| StreamExtentCursor { inner: StreamExtentCursorInner::Tree(cursor) }))
    }

    fn prefix(
        &self,
        index: usize,
        mut measure: impl FnMut(ExtentId) -> Result<(u64, u64)>,
    ) -> Result<Option<(u64, u64)>> {
        if index > self.len() {
            return Ok(None);
        }
        if !self.inline.is_none() {
            return match index {
                0 => Ok(Some((0, 0))),
                1 => measure(self.inline).map(Some),
                _ => Ok(None),
            };
        }
        let Some(tail) = self.tail else {
            return Ok(Some((0, 0)));
        };
        tail.prefix(self.pool, index, &mut measure)
    }
}

fn stream_refs_with<'a>(
    stream: &SnStream,
    extras: &'a StreamExtraTable,
    pool: &'a ReferenceTreePool,
    extents: &ExtentTable,
) -> StreamRefs<'a> {
    let extra = extras.get_for(stream);
    let tail = extra.map(|extra| &extra.references.extents);
    let tail_len = tail.map_or(0, ExtentRefs::len).saturating_sub(usize::from(
        stream.open_extent(extras, extents).is_some() && tail.is_some(),
    ));
    let tail_id = stream.tail(extras);
    let inline = if tail.is_none() && !tail_id.is_none() && extents[tail_id.get() as usize].sealed {
        tail_id
    } else {
        ExtentId::NONE
    };
    StreamRefs { inline, tail, tail_len, pool }
}

fn stream_refs<'a>(state: &'a SNState, stream: &SnStream) -> StreamRefs<'a> {
    stream_refs_with(stream, &state.stream_extras, &state.reference_tree_pool, &state.extent_table)
}

fn stream_totals(state: &SNState, stream: &SnStream) -> Totals {
    let refs = stream_refs(state, stream);
    let extents = &state.extent_table;
    let count =
        refs.len() as u64 + u64::from(stream.open_extent(&state.stream_extras, extents).is_some());
    let logical = refs
        .prefix(refs.len(), |id| {
            let extent = extents
                .get(id.get() as usize)
                .ok_or_else(|| Error::new("stream reference names an unknown extent"))?;
            Ok((extent.records.number(), extent.logical.number()))
        })
        .expect("stream extent totals are valid")
        .expect("full stream extent prefix exists")
        .1;
    let compressed = if !refs.inline.is_none() {
        SCoff::from_extent(extents[refs.inline.get() as usize].compressed)
    } else {
        refs.tail.map_or(SCoff::ZERO, |tail| {
            SCoff::new(
                tail.compressed(&state.reference_tree_pool, |id| {
                    let extent = extents
                        .get(id.get() as usize)
                        .ok_or_else(|| Error::new("stream reference names an unknown extent"))?;
                    Ok(SCoff::from_extent(extent.compressed).number())
                })
                .expect("stream compressed total is valid"),
            )
        })
    };
    Totals {
        extents: ExtentId::of_number(count).expect("stream extent count fits"),
        logical: SLoff::new(logical),
        compressed,
    }
}

fn push_sealed_reference(
    stream: &mut SnStream,
    stream_extras: &mut StreamExtraTable,
    pool: &ReferenceTreePool,
    _extents: &ExtentTable,
    id: ExtentId,
    records: ERoff,
    logical: ELoff,
    compressed: ECoff,
) -> Result<()> {
    if stream.tail(stream_extras) != id {
        return Err(Error::new("sealed extent is not the stream tail"));
    }

    if records.number() == 0 && logical.number() == 0 {
        if let Some(extra_id) = stream.extra_id() {
            let extra = stream_extras.get_mut(extra_id).expect("stream EXTRA sidecar is installed");
            let removed = extra.references.extents.pop_zero_tail(pool);
            if removed != Some(id) {
                return Err(Error::new("zero-length sealed extent is not the sidecar tail"));
            }
            extra.references.tail = extra
                .references
                .extents
                .get(pool, extra.references.extents.len().saturating_sub(1))
                .unwrap_or(ExtentId::NONE);
            if extra.references.extents.len() <= 1 && !stream.deletion.soft_deleted() {
                let inline = extra.references.extents.get(pool, 0).unwrap_or(ExtentId::NONE);
                extra.references.extents.clear(pool);
                stream.tail_or_extra = inline.get();
                stream.deletion.clear_extra();
            }
        } else {
            stream.tail_or_extra = ExtentId::NONE.get();
        }
        return Ok(());
    }

    if let Some(extra_id) = stream.extra_id() {
        stream_extras
            .get_mut(extra_id)
            .expect("stream EXTRA sidecar is installed")
            .references
            .extents
            .increase_last(
                pool,
                records.number(),
                logical.number(),
                SCoff::from_extent(compressed).number(),
            )?;
    }
    Ok(())
}

/// Move an inline sealed tail into a sidecar before replacing it with a new open tail.
fn set_open_tail(
    stream: &mut SnStream,
    stream_extras: &mut StreamExtraTable,
    pool: &ReferenceTreePool,
    extents: &ExtentTable,
    id: ExtentId,
) -> Result<()> {
    let previous = stream.tail(stream_extras);
    if !previous.is_none() && !extents[previous.get() as usize].sealed {
        return Err(Error::new("stream already has an open extent"));
    }

    if let Some(extra_id) = stream.extra_id() {
        let extra = stream_extras.get_mut(extra_id).expect("stream EXTRA sidecar is installed");
        let references = &mut extra.references.extents;
        references.push(pool, id, 0, 0, 0, |reference| {
            if reference == id {
                Ok((0, 0, 0))
            } else {
                let extent = extents
                    .get(reference.get() as usize)
                    .ok_or_else(|| Error::new("stream reference names an unknown extent"))?;
                Ok((
                    extent.records.number(),
                    extent.logical.number(),
                    SCoff::from_extent(extent.compressed).number(),
                ))
            }
        })?;
        extra.references.tail = id;
        return Ok(());
    }

    if previous.is_none() {
        stream.tail_or_extra = id.get();
        return Ok(());
    }

    let references = ExtentRefs::from_ids(pool, vec![previous, id], |reference| {
        if reference == id {
            return Ok((0, 0, 0));
        }
        let extent = extents
            .get(reference.get() as usize)
            .ok_or_else(|| Error::new("stream reference names an unknown extent"))?;
        Ok((
            extent.records.number(),
            extent.logical.number(),
            SCoff::from_extent(extent.compressed).number(),
        ))
    })?;
    stream_extras.install(
        stream,
        Extra {
            retain_until: TimeSec::EPOCH,
            references: StreamExtra { tail: id, extents: references },
        },
        pool,
    )
}

fn sealed_reply(state: &SNState, stream: &SnStream, status: Status) -> Resp {
    let done = StreamDone { records: stream.sealed_records, totals: stream_totals(state, stream) };
    Resp::from_args(status, vec![done.arg()]).id(0)
}

fn append_placement(
    placement: &Arg,
) -> Result<(ExtentId, StageId, TimeSec, SRoff, ERoff, Vec<(EnId, DiskId)>)> {
    let (mut payload, rest) =
        structure(std::slice::from_ref(placement), Op::ExtentResp, "an extent placement")?;
    if !rest.is_empty() {
        return Err(Error::new("an extent placement has trailing arguments"));
    }
    let extent = payload.extent_id()?;
    let stage = payload.stage_id()?;
    let created = payload.time_sec()?;
    let first = payload.sroff()?;
    let records = payload.eroff()?;
    let count = payload.number_u32()?;
    if !(1..=STAGE_INSTANCES).contains(&(count as usize)) {
        return Err(Error::new("an extent placement must have 1–4 stage members"));
    }
    let mut members = payload.checked_vec(count)?;
    for _ in 0..count {
        let member = (payload.en_id()?, payload.disk_id()?);
        if members.contains(&member) {
            return Err(Error::new("an extent placement repeats a stage member"));
        }
        members.push(member);
    }
    payload.done()?;
    Ok((extent, stage, created, first, records, members))
}

fn open_check(state: &SNState, name: StreamName) -> OpenCheck {
    let Some(stream) = state.stream_map.get(&name) else {
        return OpenCheck::Answer(Resp::error(Status::NotFound, format!("no {name}")));
    };
    if !stream.deletion.readable(false) {
        return OpenCheck::Answer(bad("stream is deleted"));
    }
    if let Some(id) = stream.open_extent(&state.stream_extras, &state.extent_table) {
        return OpenCheck::Extent(
            state.extent_snapshot(id).expect("open extent has valid instance metadata"),
            stream.sealed_records,
        );
    }
    if stream.sealed_stream {
        return OpenCheck::Answer(sealed_reply(state, stream, Status::Sealed));
    }
    OpenCheck::Create
}

fn check_delete(
    state: &SNState,
    name: StreamName,
    retention: Option<TimeIntSec64>,
    hard: bool,
    now: TimeSec,
) -> Result<()> {
    let stream = state.stream_map.get(&name).ok_or_else(|| Error::new("no stream"))?;
    let flags = stream.deletion;
    if flags.retired() {
        return Ok(());
    }
    let old_until = state.stream_extras.get_for(stream).map(|extra| extra.retain_until);
    match (retention, hard) {
        (Some(interval), true) if !flags.soft_deleted() => {
            if interval.get() >= 0 {
                return Err(Error::new("combined deletion requires expired retention"));
            }
        }
        (Some(_), true) | (None, true) => {
            if !flags.soft_deleted()
                || !flags.extra()
                || !old_until.is_some_and(|until| until < now)
            {
                return Err(Error::new(
                    "hard delete requires soft deletion with expired retention",
                ));
            }
        }
        _ => {}
    }

    let first_soft = retention.is_some() && !flags.soft_deleted();
    let first_hard = hard && !flags.deleted();
    let add = retention.unwrap_or(TimeIntSec64::MIN);
    let mut copies = HashMap::<ExtentId, u32>::new();
    let mut reference_overflow = false;
    stream_refs(state, stream).for_each(|id| {
        let count = copies.entry(id).or_default();
        match count.checked_add(1) {
            Some(next) => *count = next,
            None => reference_overflow = true,
        }
    });
    if reference_overflow {
        return Err(Error::new("extent reference count overflow"));
    }
    if let Some(id) = stream.open_extent(&state.stream_extras, &state.extent_table) {
        let count = copies.entry(id).or_default();
        *count =
            count.checked_add(1).ok_or_else(|| Error::new("extent reference count overflow"))?;
    }
    for (id, count) in copies {
        let extent = state
            .extent_table
            .get(id.get() as usize)
            .ok_or_else(|| Error::new("stream names an unknown extent"))?;
        let (soft, retained) = state.extent_extras.counts(extent);
        let soft_after = if first_soft {
            if extent.deletion.soft_deleted() || soft < count {
                return Err(Error::new("live reference count underflow"));
            }
            soft - count
        } else {
            soft
        };
        if first_hard {
            if extent.deletion.deleted() || retained < count || retained - count < soft_after {
                return Err(Error::new("retained reference count underflow"));
            }
            if retained == count {
                let expired = if first_soft && soft_after == 0 {
                    let previous = state.extent_extras.get(extent).map_or(i64::MIN, |extra| {
                        i64::from(extra.references.max_retention.get())
                    });
                    previous.max(add.get()) < 0
                } else {
                    state.extent_extras.get(extent).is_some_and(|extra| extra.retain_until < now)
                };
                if !expired {
                    return Err(Error::new(
                        "hard delete requires soft deletion with expired retention",
                    ));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
fn test_disk_roster() -> Vec<(EnId, DiskId)> {
    (0..STAGE_INSTANCES).map(|disk| (EnId::FIRST, DiskId::new(disk as u16))).collect()
}

#[cfg(test)]
fn ensure_test_stage(state: &mut SNState, id: StageId) -> Result<()> {
    if state.stage_table.is_live(id) {
        return Ok(());
    }
    let disks: Vec<_> = (0..STAGE_INSTANCES).map(|disk| SnDiskId::new(disk as u32)).collect();
    let stage = Stage::from_disks(id, &disks, 0, Some(TimeSec::EPOCH))?;
    claim_stage_id(&mut state.stage_table, id, None)?;
    state.stage_table.insert_reserved(id, stage)
}

#[cfg(test)]
fn apply_sn_action(state: &mut SNState, index: u64, action: &raft::Action) -> Result<()> {
    let disks = test_disk_roster();
    apply_sn_action_with_disks(state, index, action, &disks)
}

#[cfg(test)]
fn apply_sn_action_with_disks(
    state: &mut SNState,
    index: u64,
    action: &raft::Action,
    disks: &[(EnId, DiskId)],
) -> Result<()> {
    let mut local_used = false;
    apply_sn_slot(state, index, TimeSec::EPOCH, action, disks, None, None, &mut local_used)
}

fn apply_en_disk_sync(
    state: &mut SNState,
    command: EnDiskSyncCmd,
    disk_roster: &[(EnId, DiskId)],
) -> Result<()> {
    let mut known = HashSet::new();
    for &(en, disk) in disk_roster {
        if en == command.en {
            known.insert(disk);
        }
    }
    let mut reported = HashMap::with_capacity(command.disks.len());
    for disk in command.disks {
        if disk.disk.is_none() {
            return Err(Error::new("EN disk sync reports the NONE disk ID"));
        }
        if disk.status == EnDiskStatus::Deleted {
            return Err(Error::new("EN disk sync reports an SN-deleted disk"));
        }
        if reported.insert(disk.disk, disk).is_some() {
            return Err(Error::new("EN disk sync contains a duplicate disk"));
        }
    }

    if let Some(en) = state.ens.get(&command.en) {
        known.extend(en.disks.iter().map(|(disk, _)| disk));
    }
    let removed: Vec<_> = known
        .into_iter()
        .filter(|disk| {
            !reported.contains_key(disk)
                && !state.ens.get(&command.en).is_some_and(|en| en.disks.is_retired(*disk))
        })
        .map(|disk| (disk, state.disk_extent_indexes.has_instances((command.en, disk))))
        .collect();

    let en = state.ens.entry(command.en).or_default();
    en.last_disk_sync = Some(command.sync_time);
    for (disk, record) in reported {
        let was_retired = en.disks.is_retired(disk);
        let previous = en.disks.get(disk).cloned();
        let (warm, cold) = if record.status == EnDiskStatus::Ready {
            match previous.as_ref() {
                Some(previous) if previous.status == EnDiskStatus::Ready && !was_retired => {
                    (previous.warm, previous.cold)
                }
                _ => (
                    inactive_instance_sync_cursor(command.sync_scn),
                    initial_instance_sync_cursor(command.sync_time, command.sync_scn),
                ),
            }
        } else {
            (
                inactive_instance_sync_cursor(command.sync_scn),
                inactive_instance_sync_cursor(command.sync_scn),
            )
        };
        en.disks.insert(
            disk,
            EnDiskInfo {
                total_bytes: record.total_bytes,
                used_bytes: record.used_bytes,
                status: record.status,
                warm,
                cold,
                pending_updates: previous
                    .as_ref()
                    .filter(|_| !was_retired)
                    .map_or_else(VecDeque::new, |previous| previous.pending_updates.clone()),
                next_update: previous.as_ref().map_or(1, |previous| previous.next_update),
            },
        );
        // A reused slot starts with the new disk's cold-sync cursor above.
        en.disks.activate(disk);
    }
    for (disk, has_instances) in removed {
        if has_instances {
            if en.disks.get(disk).is_none() {
                en.disks.insert(
                    disk,
                    EnDiskInfo {
                        total_bytes: 0.0,
                        used_bytes: 0.0,
                        status: EnDiskStatus::Deleted,
                        warm: inactive_instance_sync_cursor(command.sync_scn),
                        cold: inactive_instance_sync_cursor(command.sync_scn),
                        pending_updates: VecDeque::new(),
                        next_update: 1,
                    },
                );
            }
            let info = en.disks.get_mut(disk).expect("deleted disk state was inserted");
            info.status = EnDiskStatus::Deleted;
            info.warm.next_sync = SYNC_NEVER;
            info.cold.next_sync = SYNC_NEVER;
        } else {
            en.disks.remove(disk);
            en.disks.retire(disk);
        }
    }
    recompute_en_sync_due_times(en);
    Ok(())
}

fn sn_disk_index(disk_roster: &[(EnId, DiskId)], en: EnId, disk: DiskId) -> Result<SnDiskId> {
    let at = disk_roster
        .iter()
        .position(|&name| name == (en, disk))
        .ok_or_else(|| Error::new(format!("SN instance sync names unknown disk {en}/{disk}")))?;
    let index = u32::try_from(at).map_err(|_| Error::new("SN disk roster is too large"))?;
    if index == u32::MAX {
        return Err(Error::new("SN disk roster uses the reserved disk index"));
    }
    Ok(SnDiskId::new(index))
}

fn remove_extent_instance(
    state: &mut SNState,
    en: EnId,
    disk: DiskId,
    sn_disk: SnDiskId,
    id: ExtentId,
) -> Result<()> {
    if !state.extent_table.is_live(id) {
        state.disk_extent_indexes.remove_one((en, disk), id)?;
        return Ok(());
    }
    let extent = &state.extent_table[id.get() as usize];
    if !state.extent_instances(extent)?.any(|(candidate, _)| candidate == sn_disk) {
        return Err(Error::new("SN disk extent index has no matching extent instance"));
    }
    state.disk_extent_indexes.remove_one((en, disk), id)?;
    state.extent_table[id.get() as usize].remove_instance(&mut state.extent_extras, sn_disk)?;
    Ok(())
}

fn finalize_hard_deleted_extent_if_empty(
    state: &mut SNState,
    id: ExtentId,
    now: TimeSec,
) -> Result<()> {
    if !state.extent_table.is_live(id) {
        return Ok(());
    }
    let extent = &state.extent_table[id.get() as usize];
    if !extent.deletion.deleted() || extent.instance_count != 0 {
        return Ok(());
    }
    if extent.deletion.retired() && !extent.deletion.extra() {
        // A previous sync already retired this tombstone and released its Stage.
        return Ok(());
    }
    let stage_id = extent.stage;
    let extent = &mut state.extent_table[id.get() as usize];
    if extent.deletion.extra() && !state.extent_extras.reclaim(extent, now) {
        return Err(Error::new("hard-deleted extent retention has not expired"));
    }
    extent.disks = [SnDiskId::NONE; INLINE_EXTENT_INSTANCES];
    extent.instance_flags = [0; INLINE_EXTENT_INSTANCES];
    extent.instance_count = 0;
    extent.stage = StageId::NONE;
    extent.localflags.store(0, Ordering::Release);
    if !stage_id.is_none() {
        state.stage_table.release_extent_reference(stage_id, now)?;
    }
    Ok(())
}

fn acknowledge_hard_instance_delete(
    state: &mut SNState,
    en: EnId,
    disk: DiskId,
    sn_disk: SnDiskId,
    id: ExtentId,
    created: TimeSec,
    now: TimeSec,
) -> Result<()> {
    let indexed = state.disk_extent_indexes.contains((en, disk), id);
    let instance = if state.extent_table.is_live(id) {
        let extent = &state.extent_table[id.get() as usize];
        if extent.created != created {
            return Ok(()); // A stale queue item must not touch a reused slot.
        }
        state.extent_instances(extent)?.any(|(candidate, _)| candidate == sn_disk)
    } else {
        false
    };
    if indexed != instance {
        return Err(Error::new("SN disk index disagrees with extent instance during delete ack"));
    }
    if indexed {
        remove_extent_instance(state, en, disk, sn_disk, id)?;
    }
    finalize_hard_deleted_extent_if_empty(state, id, now)
}

fn queue_en_instance_update(
    state: &mut SNState,
    en: EnId,
    disk: DiskId,
    id: ExtentId,
    created: TimeSec,
    kind: EnInstanceUpdateKind,
    now: TimeSec,
    enabled: bool,
) -> Result<()> {
    queue_en_instance_update_in_ens(&mut state.ens, en, disk, id, created, kind, now, enabled)
}

fn queue_en_instance_update_in_ens(
    ens: &mut HashMap<EnId, EnInfo>,
    en: EnId,
    disk: DiskId,
    id: ExtentId,
    created: TimeSec,
    kind: EnInstanceUpdateKind,
    now: TimeSec,
    enabled: bool,
) -> Result<()> {
    if !enabled {
        return Ok(());
    }

    let en_info =
        ens.get_mut(&en).ok_or_else(|| Error::new("SN correction names an unknown EN"))?;
    let info = en_info
        .disks
        .get_mut(disk)
        .ok_or_else(|| Error::new("SN correction names an unknown EN disk"))?;
    let sequence = info.next_update;
    info.next_update =
        sequence.checked_add(1).ok_or_else(|| Error::new("SN EN correction sequence exhausted"))?;
    info.pending_updates.push_back(EnInstanceUpdate { sequence, id, created, kind });
    info.warm.next_sync = info.warm.next_sync.min(now);
    recompute_en_sync_due_times(en_info);
    Ok(())
}

fn ack_en_instance_updates(
    state: &mut SNState,
    command: &EnInstanceSyncCmd,
    disk_roster: &[(EnId, DiskId)],
) -> Result<()> {
    let mut acknowledged = Vec::new();
    for status in &command.statuses {
        let disk = state
            .ens
            .get(&command.en)
            .ok_or_else(|| Error::new("instance-sync update acknowledgment names unknown EN"))?
            .disks
            .get(status.disk)
            .ok_or_else(|| Error::new("instance-sync update acknowledgment names unknown disk"))?;
        if status.update_ack == 0 {
            continue;
        }
        let sent_through = command
            .requested
            .iter()
            .find(|request| request.disk == status.disk)
            .and_then(|request| request.updates.last())
            .map_or(0, |update| update.sequence);
        if status.update_ack > sent_through {
            return Err(Error::new("EN acknowledged an unsent SN correction"));
        }
        acknowledged.extend(
            disk.pending_updates
                .iter()
                .take_while(|update| update.sequence <= status.update_ack)
                .copied()
                .map(|update| (status.disk, update)),
        );
    }

    for (disk, update) in acknowledged {
        if let EnInstanceUpdateKind::Delete { hard: true, .. } = update.kind {
            let sn_disk = sn_disk_index(disk_roster, command.en, disk)?;
            acknowledge_hard_instance_delete(
                state,
                command.en,
                disk,
                sn_disk,
                update.id,
                update.created,
                command.sync_time,
            )?;
        }
    }

    {
        let en = state
            .ens
            .get_mut(&command.en)
            .ok_or_else(|| Error::new("instance-sync update acknowledgment names unknown EN"))?;
        for status in &command.statuses {
            let disk = en.disks.get_mut(status.disk).ok_or_else(|| {
                Error::new("instance-sync update acknowledgment names unknown disk")
            })?;
            while disk
                .pending_updates
                .front()
                .is_some_and(|update| update.sequence <= status.update_ack)
            {
                disk.pending_updates.pop_front();
            }
        }
    }
    let en = state
        .ens
        .get_mut(&command.en)
        .ok_or_else(|| Error::new("instance-sync update acknowledgment names unknown EN"))?;
    recompute_en_sync_due_times(en);
    Ok(())
}

fn enqueue_extent_seal_for_other_instances(
    state: &mut SNState,
    id: ExtentId,
    disk_roster: &[(EnId, DiskId)],
    source: SnDiskId,
    now: TimeSec,
    queue_warm_sync_updates: bool,
) -> Result<()> {
    if !queue_warm_sync_updates {
        return Ok(());
    }
    let (extent_id, created, kind, targets) = {
        let extent = &state.extent_table[id.get() as usize];
        let kind = EnInstanceUpdateKind::Seal {
            logical: extent.logical,
            compressed: extent.compressed,
            records: extent.records,
        };
        let targets = state
            .extent_instances(extent)?
            .filter_map(|(disk, flags)| {
                (disk != source && flags & common::instance::CORRUPT == 0).then_some(disk)
            })
            .collect::<Vec<_>>();
        (extent.id, extent.created, kind, targets)
    };
    for target in targets {
        let (en, disk) = *disk_roster.get(target.get() as usize).ok_or_else(|| {
            Error::new(format!(
                "SN extent {} references disk index {} outside roster length {}",
                extent_id.get(),
                target.get(),
                disk_roster.len()
            ))
        })?;
        queue_en_instance_update(state, en, disk, extent_id, created, kind, now, true)?;
    }
    Ok(())
}

fn enqueue_seal_in_ens(
    ens: &mut HashMap<EnId, EnInfo>,
    extent: &Extent,
    overflow: &[u8],
    source: Option<SnDiskId>,
    disk_roster: &[(EnId, DiskId)],
    now: TimeSec,
    queue_warm_sync_updates: bool,
) -> Result<()> {
    if !queue_warm_sync_updates {
        return Ok(());
    }
    let kind = EnInstanceUpdateKind::Seal {
        logical: extent.logical,
        compressed: extent.compressed,
        records: extent.records,
    };
    for (target, flags) in extent.instances(overflow)? {
        if source == Some(target) || flags & common::instance::CORRUPT != 0 {
            continue;
        }
        let (en, disk) = *disk_roster.get(target.get() as usize).ok_or_else(|| {
            Error::new(format!(
                "SN extent {} references disk index {} outside roster length {}",
                extent.id.get(),
                target.get(),
                disk_roster.len()
            ))
        })?;
        queue_en_instance_update_in_ens(ens, en, disk, extent.id, extent.created, kind, now, true)?;
    }
    Ok(())
}

fn enqueue_presence_in_ens(
    ens: &mut HashMap<EnId, EnInfo>,
    extent: &Extent,
    overflow: &[u8],
    disk_roster: &[(EnId, DiskId)],
    now: TimeSec,
    queue_warm_sync_updates: bool,
) -> Result<()> {
    if !queue_warm_sync_updates {
        return Ok(());
    }
    for (target, _) in extent.instances(overflow)? {
        let (en, disk) = *disk_roster.get(target.get() as usize).ok_or_else(|| {
            Error::new(format!(
                "SN extent {} references disk index {} outside roster length {}",
                extent.id.get(),
                target.get(),
                disk_roster.len()
            ))
        })?;
        queue_en_instance_update_in_ens(
            ens,
            en,
            disk,
            extent.id,
            extent.created,
            EnInstanceUpdateKind::CheckExists,
            now,
            true,
        )?;
    }
    Ok(())
}

fn reconcile_reported_instance(
    state: &mut SNState,
    command: &EnInstanceSyncCmd,
    row: &EnSyncExtent,
    sn_disk: SnDiskId,
    disk_roster: &[(EnId, DiskId)],
    queue_warm_sync_updates: bool,
) -> Result<()> {
    let (created, deletion, sealed, logical, compressed, records, flags) = {
        let extent = &state.extent_table[row.id.get() as usize];
        let flags = state
            .extent_instances(extent)?
            .find(|(disk, _)| *disk == sn_disk)
            .map(|(_, flags)| flags)
            .ok_or_else(|| Error::new("synced EN instance is missing from its extent"))?;
        (
            extent.created,
            extent.deletion,
            extent.sealed,
            extent.logical,
            extent.compressed,
            extent.records,
            flags,
        )
    };
    if created != row.created {
        return Err(Error::new("synced EN instance creation second changed"));
    }

    if row.deletion.retired() && deletion.deleted() {
        acknowledge_hard_instance_delete(
            state,
            command.en,
            row.disk,
            sn_disk,
            row.id,
            row.created,
            command.sync_time,
        )?;
        return Ok(());
    }

    let needs_delete = deletion.retired() && !row.deletion.retired()
        || deletion.deleted() && !row.deletion.deleted()
        || deletion.soft_deleted() && !row.deletion.soft_deleted();
    if needs_delete {
        let interval = if deletion.retired() {
            TimeIntSec64::MIN
        } else {
            state.extent_extras.remaining(
                &state.extent_table[row.id.get() as usize],
                command.sync_time,
            )?
        };
        let (en, disk) = *disk_roster
            .get(sn_disk.get() as usize)
            .ok_or_else(|| Error::new("SN extent references an unknown disk"))?;
        queue_en_instance_update(
            state,
            en,
            disk,
            row.id,
            row.created,
            EnInstanceUpdateKind::Delete {
                interval,
                hard: deletion.deleted(),
                at: command.sync_time,
            },
            command.sync_time,
            queue_warm_sync_updates,
        )?;
        return Ok(());
    }

    // An incomplete or corrupt instance is not a usable source of length or
    // seal information. Preserve the EN-owned flags and wait for repair rather
    // than repeatedly asking this copy to match SN's seal state.
    if row.instance_flags & (common::instance::INCOMPLETE | common::instance::CORRUPT) != 0 {
        let mut local_flags = row.instance_flags;
        if flags & common::instance::CORRUPT != 0 {
            local_flags |= common::instance::CORRUPT;
        }
        state.set_extent_instance(row.id, sn_disk, local_flags)?;
        if local_flags & common::instance::CORRUPT != 0
            && row.instance_flags & common::instance::CORRUPT == 0
        {
            let (en, disk) = *disk_roster
                .get(sn_disk.get() as usize)
                .ok_or_else(|| Error::new("SN extent references an unknown disk"))?;
            queue_en_instance_update(
                state,
                en,
                disk,
                row.id,
                row.created,
                EnInstanceUpdateKind::Corrupt,
                command.sync_time,
                queue_warm_sync_updates,
            )?;
        }
        return Ok(());
    }

    let lengths_match =
        row.logical == logical && row.compressed == compressed && row.records == records;
    let mut should_mark_corrupt = row.instance_flags & common::instance::CORRUPT != 0
        || flags & common::instance::CORRUPT != 0
        || (row.deletion.retired() && !deletion.retired());
    let mut should_seal = false;
    if sealed {
        if !lengths_match {
            should_mark_corrupt = true;
        } else if !row.sealed {
            should_seal = true;
        }
    } else if row.sealed {
        return Err(Error::new("sealed EN instance was not adopted as the extent seal"));
    }

    let mut local_flags = row.instance_flags;
    if flags & common::instance::CORRUPT != 0 {
        local_flags |= common::instance::CORRUPT;
    }
    if should_mark_corrupt {
        local_flags |= common::instance::CORRUPT;
    }
    state.set_extent_instance(row.id, sn_disk, local_flags)?;

    if should_mark_corrupt && row.instance_flags & common::instance::CORRUPT == 0 {
        let (en, disk) = *disk_roster
            .get(sn_disk.get() as usize)
            .ok_or_else(|| Error::new("SN extent references an unknown disk"))?;
        queue_en_instance_update(
            state,
            en,
            disk,
            row.id,
            row.created,
            EnInstanceUpdateKind::Corrupt,
            command.sync_time,
            queue_warm_sync_updates,
        )?;
    } else if should_seal {
        let (en, disk) = *disk_roster
            .get(sn_disk.get() as usize)
            .ok_or_else(|| Error::new("SN extent references an unknown disk"))?;
        queue_en_instance_update(
            state,
            en,
            disk,
            row.id,
            row.created,
            EnInstanceUpdateKind::Seal { logical, compressed, records },
            command.sync_time,
            queue_warm_sync_updates,
        )?;
    }
    Ok(())
}

fn validate_instance_sync_mismatches(
    state: &SNState,
    command: &EnInstanceSyncCmd,
    disk_roster: &[(EnId, DiskId)],
) -> Result<()> {
    if command.kind != EnSyncKind::Warm && !command.mismatches.is_empty() {
        return Err(Error::new("cold sync returned warm-sync mismatches"));
    }
    let mut seen = HashSet::new();
    for mismatch in &command.mismatches {
        if mismatch.disk.is_none()
            || mismatch.id.is_none()
            || !seen.insert((mismatch.disk, mismatch.id))
        {
            return Err(Error::new("instance-sync mismatch has invalid or repeated identity"));
        }
        if !command.statuses.iter().any(|status| status.disk == mismatch.disk) {
            return Err(Error::new("instance-sync mismatch has no disk status"));
        }
        let sn_disk = sn_disk_index(disk_roster, command.en, mismatch.disk)?;
        let current_created = state
            .extent_table
            .is_live(mismatch.id)
            .then(|| state.extent_table[mismatch.id.get() as usize].created);
        let current_instance = if current_created.is_some() {
            state
                .extent_instances(&state.extent_table[mismatch.id.get() as usize])?
                .any(|(disk, _)| disk == sn_disk)
        } else {
            false
        };
        let indexed = state.disk_extent_indexes.contains((command.en, mismatch.disk), mismatch.id);
        if current_created.is_some() && current_instance != indexed {
            return Err(Error::new(
                "SN disk index disagrees with extent during mismatch validation",
            ));
        }
        let requested = command
            .requested
            .iter()
            .find(|request| request.disk == mismatch.disk)
            .ok_or_else(|| Error::new("instance-sync mismatch names an unrequested disk"))?;
        if !requested.updates.iter().any(|update| {
            update.id == mismatch.id
                && update.created == mismatch.created
                && matches!(
                    update.kind,
                    EnInstanceUpdateKind::CheckExists
                        | EnInstanceUpdateKind::Seal { .. }
                        | EnInstanceUpdateKind::Corrupt
                )
        }) {
            return Err(Error::new("instance-sync mismatch has no matching SN update"));
        }
        if mismatch.actual.is_some_and(|actual| {
            actual.flags & !common::instance::ALL != 0
                || actual.sealed != (actual.flags & common::instance::SEALED != 0)
        }) {
            return Err(Error::new("instance-sync mismatch reports an invalid actual state"));
        }
    }
    Ok(())
}

fn is_reported_mismatch_row(
    state: &SNState,
    command: &EnInstanceSyncCmd,
    row: &EnSyncExtent,
) -> bool {
    command.mismatches.iter().any(|mismatch| {
        mismatch.disk == row.disk
            && mismatch.id == row.id
            && mismatch.actual.is_some_and(|actual| actual.created == row.created)
            && (!state.extent_table.is_live(row.id)
                || state.extent_table[row.id.get() as usize].created != row.created)
    })
}

fn reconcile_instance_sync_mismatches(
    state: &mut SNState,
    command: &EnInstanceSyncCmd,
    disk_roster: &[(EnId, DiskId)],
    queue_warm_sync_updates: bool,
) -> Result<()> {
    for mismatch in &command.mismatches {
        let sn_disk = sn_disk_index(disk_roster, command.en, mismatch.disk)?;
        let current_created = state
            .extent_table
            .is_live(mismatch.id)
            .then(|| state.extent_table[mismatch.id.get() as usize].created);
        let current_instance = if current_created.is_some() {
            state
                .extent_instances(&state.extent_table[mismatch.id.get() as usize])?
                .any(|(disk, _)| disk == sn_disk)
        } else {
            false
        };
        if current_created.is_some_and(|created| {
            command.extents.iter().any(|row| {
                row.disk == mismatch.disk && row.id == mismatch.id && row.created == created
            })
        }) {
            // The regular warm-sync row is the fresher authoritative report if
            // this generation was also in the journal scan.
            continue;
        }
        let indexed = state.disk_extent_indexes.contains((command.en, mismatch.disk), mismatch.id);
        if current_created.is_some() && current_instance != indexed {
            return Err(Error::new(
                "SN disk index disagrees with extent during mismatch reconciliation",
            ));
        }
        if let Some(actual) = mismatch.actual {
            if current_instance && current_created == Some(actual.created) {
                if actual.sealed
                    && actual.flags & common::instance::INCOMPLETE == 0
                    && !actual.deletion.retired()
                    && !state.extent_table[mismatch.id.get() as usize].sealed
                {
                    {
                        let extent = &mut state.extent_table[mismatch.id.get() as usize];
                        extent.sealed = true;
                        extent.logical = actual.logical;
                        extent.compressed = actual.compressed;
                        extent.records = actual.records;
                    }
                    state.sealed += 1;
                    enqueue_extent_seal_for_other_instances(
                        state,
                        mismatch.id,
                        disk_roster,
                        sn_disk,
                        command.sync_time,
                        queue_warm_sync_updates,
                    )?;
                }
                reconcile_reported_instance(
                    state,
                    command,
                    &EnSyncExtent {
                        disk: mismatch.disk,
                        frame: 0,
                        updated: command.sync_time,
                        id: mismatch.id,
                        created: actual.created,
                        deletion: actual.deletion,
                        sealed: actual.sealed,
                        logical: actual.logical,
                        compressed: actual.compressed,
                        records: actual.records,
                        instance_flags: actual.flags,
                    },
                    sn_disk,
                    disk_roster,
                    queue_warm_sync_updates,
                )?;
            } else {
                queue_en_instance_update(
                    state,
                    command.en,
                    mismatch.disk,
                    mismatch.id,
                    actual.created,
                    EnInstanceUpdateKind::Delete {
                        interval: TimeIntSec64::MIN,
                        hard: true,
                        at: command.sync_time,
                    },
                    command.sync_time,
                    queue_warm_sync_updates,
                )?;
                if current_created.is_none() && indexed {
                    remove_extent_instance(state, command.en, mismatch.disk, sn_disk, mismatch.id)?;
                }
                if current_instance {
                    remove_extent_instance(state, command.en, mismatch.disk, sn_disk, mismatch.id)?;
                    finalize_hard_deleted_extent_if_empty(state, mismatch.id, command.sync_time)?;
                }
                continue;
            }
        } else {
            if current_created.is_none() && indexed {
                remove_extent_instance(state, command.en, mismatch.disk, sn_disk, mismatch.id)?;
            }
            if current_instance {
                remove_extent_instance(state, command.en, mismatch.disk, sn_disk, mismatch.id)?;
                finalize_hard_deleted_extent_if_empty(state, mismatch.id, command.sync_time)?;
            }
        }
    }
    Ok(())
}

fn reconcile_cold_instance_sync(
    state: &mut SNState,
    command: &EnInstanceSyncCmd,
    disk_roster: &[(EnId, DiskId)],
    queue_warm_sync_updates: bool,
) -> Result<()> {
    if command.requested.windows(2).any(|pair| pair[0].disk >= pair[1].disk) {
        return Err(Error::new("cold-sync request disks are not strictly ordered"));
    }
    for request in &command.requested {
        sn_disk_index(disk_roster, command.en, request.disk)?;
    }
    if command.statuses.windows(2).any(|pair| pair[0].disk >= pair[1].disk) {
        return Err(Error::new("cold-sync disk statuses are not strictly ordered"));
    }
    let mut outcomes = HashSet::new();
    for &disk in &command.disks {
        if !outcomes.insert(disk) {
            return Err(Error::new("cold-sync repeats a completed disk"));
        }
    }
    for &disk in &command.cold_sync_required {
        if !outcomes.insert(disk) {
            return Err(Error::new("cold-sync repeats a cold-required disk"));
        }
    }
    let partial_disk = command.partial.map(|(disk, _, _, _)| disk);
    if let Some(disk) = partial_disk {
        if !outcomes.insert(disk) {
            return Err(Error::new("cold-sync partial disk has another outcome"));
        }
    }
    if command.statuses.len() != outcomes.len()
        || command.statuses.iter().any(|status| !outcomes.contains(&status.disk))
    {
        return Err(Error::new("cold-sync disk statuses do not match their outcomes"));
    }
    if outcomes.iter().any(|disk| !command.requested.iter().any(|request| request.disk == *disk)) {
        return Err(Error::new("cold-sync returned an unrequested disk"));
    }
    for (index, request) in command.requested.iter().enumerate() {
        let after_partial = partial_disk.is_some_and(|partial| {
            command.requested.iter().position(|row| row.disk == partial).unwrap() < index
        });
        if after_partial {
            if outcomes.contains(&request.disk) {
                return Err(Error::new("cold-sync returned disks after its partial cursor"));
            }
        } else if !outcomes.contains(&request.disk) {
            return Err(Error::new("cold-sync omitted disk statuses"));
        }
    }
    if let Some((disk, _, _, next)) = command.partial {
        let request = command
            .requested
            .iter()
            .find(|request| request.disk == disk)
            .ok_or_else(|| Error::new("cold-sync partial disk was not requested"))?;
        // A page can use its entire budget on a preceding disk, then encounter
        // the next disk with no room left to send its first instance. In that
        // case the next disk's cursor stays put, but the earlier disk completed
        // and the next message will have a fresh page budget.
        let no_prior_progress = !command.disks.iter().any(|completed| *completed < disk);
        let repeated_instance = command.extents.iter().any(|extent| extent.disk == disk);
        if next < request.cursor.start_extent
            || next == request.cursor.start_extent && (no_prior_progress || repeated_instance)
        {
            return Err(Error::new("cold-sync partial cursor did not advance"));
        }
    }

    let mut seen = HashSet::with_capacity(command.extents.len());
    let mut metadata: HashMap<ExtentId, EnSyncExtent> =
        HashMap::with_capacity(command.extents.len());
    let mut missing = Vec::new();
    let mut index_additions = Vec::new();
    for (index, extent) in command.extents.iter().enumerate() {
        if extent.id.is_none() {
            return Err(Error::new("EN cold sync reports ExtentId::NONE"));
        }
        let sn_disk = sn_disk_index(disk_roster, command.en, extent.disk)?;
        if !extent.deletion.is_valid() {
            return Err(Error::new("EN cold sync reports an invalid extent"));
        }
        if extent.instance_flags & !common::instance::ALL != 0 {
            return Err(Error::new("EN cold sync reports unknown instance flags"));
        }
        let request = command
            .requested
            .binary_search_by_key(&extent.disk, |request| request.disk)
            .ok()
            .map(|at| &command.requested[at])
            .ok_or_else(|| Error::new("EN cold sync reports an unrequested disk"))?;
        if extent.id < request.cursor.start_extent {
            return Err(Error::new("EN cold sync reports an extent before its cursor"));
        }
        let stop = if command.disks.contains(&extent.disk) {
            None
        } else if let Some((partial_disk, _, _, next)) = command.partial {
            if partial_disk == extent.disk {
                Some(next)
            } else {
                return Err(Error::new("EN cold sync reports an unserved disk"));
            }
        } else {
            return Err(Error::new("EN cold sync reports an unserved disk"));
        };
        if stop.is_some_and(|next| extent.id >= next) {
            return Err(Error::new("EN cold sync reports an extent beyond its stop cursor"));
        }
        if index != 0
            && (command.extents[index - 1].disk, command.extents[index - 1].id)
                >= (extent.disk, extent.id)
        {
            return Err(Error::new("EN cold-sync extent rows are not strictly ordered"));
        }
        if !seen.insert((extent.disk, extent.id)) {
            return Err(Error::new("EN cold sync repeats an extent instance"));
        }
        let indexed = state.disk_extent_indexes.contains((command.en, extent.disk), extent.id);
        if !state.extent_table.is_live(extent.id) && !extent.deletion.retired() {
            let previous = metadata.insert(extent.id, *extent);
            if let Some(previous) = previous {
                if previous.created != extent.created {
                    return Err(Error::new("EN cold sync reuses an unknown ExtentId"));
                }
                if extent.sealed && !previous.sealed {
                    metadata.insert(extent.id, *extent);
                }
            } else {
                missing.push(extent.id);
            }
        }
        if state.extent_table.is_live(extent.id) {
            let held = &state.extent_table[extent.id.get() as usize];
            if held.created != extent.created {
                return Err(Error::new("EN cold sync reuses a live ExtentId"));
            }
            let has_instance = state.extent_instances(held)?.any(|(disk, _)| disk == sn_disk);
            if indexed && !has_instance {
                return Err(Error::new("SN disk extent index has an unowned instance"));
            }
            if !indexed && !extent.deletion.retired() {
                index_additions.push((extent.disk, extent.id));
            }
        } else {
            if extent.deletion.retired() {
                continue;
            }
            if indexed {
                return Err(Error::new("SN disk extent index refers to an unknown extent"));
            }
            index_additions.push((extent.disk, extent.id));
        }
    }

    // Determine the exact stale instances before changing either index. Their
    // extent rows must agree with the EN-disk index so removal cannot fail in
    // the mutation phase.
    let mut removals = Vec::new();
    for request in &command.requested {
        let end = if command.disks.contains(&request.disk) {
            Some(ExtentId::new(u32::MAX - 1))
        } else if let Some((partial_disk, _, _, next)) = command.partial {
            if request.disk == partial_disk {
                next.get().checked_sub(1).map(ExtentId::new)
            } else {
                None
            }
        } else {
            None
        };
        let Some(end) = end.filter(|end| *end >= request.cursor.start_extent) else {
            continue;
        };
        let sn_disk = sn_disk_index(disk_roster, command.en, request.disk)?;
        if let Some(tree) = state.disk_extent_indexes.tree((command.en, request.disk)) {
            let mut invalid_instance = None;
            tree.for_each_range(
                &state.disk_extent_indexes.pool,
                request.cursor.start_extent,
                end,
                |id| {
                    if !seen.contains(&(request.disk, id)) {
                        if state.extent_table.is_live(id) {
                            let extent = &state.extent_table[id.get() as usize];
                            if !state.extent_instances(extent).is_ok_and(|mut instances| {
                                instances.any(|(disk, _)| disk == sn_disk)
                            }) {
                                invalid_instance = Some(id);
                                return false;
                            }
                        }
                        removals.push((request.disk, sn_disk, id));
                    }
                    true
                },
            );
            if let Some(id) = invalid_instance {
                return Err(Error::new(format!(
                    "SN disk extent index {}/{} has no matching instance for {}",
                    command.en.get(),
                    request.disk.get(),
                    id.get()
                )));
            }
        }
    }

    // Claim unknown slots before any application state changes, so every member
    // either owns the complete set of exact ExtentIds or applies no extent row.
    let mut reserved = Vec::with_capacity(missing.len());
    for &id in &missing {
        if let Err(error) = state.extent_table.check_vacant(id) {
            for held in reserved {
                state.extent_table.release_id(held).ok();
            }
            return Err(error);
        }
        if let Err(error) = state.extent_table.reserve_id(id) {
            for held in reserved {
                state.extent_table.release_id(held).ok();
            }
            return Err(Error::new(format!("reserve cold-sync ExtentId {id}: {error}")));
        }
        reserved.push(id);
    }

    for (disk, id) in index_additions {
        let inserted = state
            .disk_extent_indexes
            .insert_one((command.en, disk), id)
            .unwrap_or_else(|error| panic!("fatal: insert cold-sync extent index: {error}"));
        assert!(inserted, "cold-sync extent index was already present after validation");
    }

    // Materialize previously unknown Extents into their already-reserved slots.
    // Node-pool exhaustion is fatal; all ordinary input validation completed
    // above, before this action began mutating state.
    for &id in &missing {
        let row = metadata.get(&id).expect("missing extent has EN metadata");
        let sn_disk = sn_disk_index(disk_roster, command.en, row.disk)?;
        let data = ExtentData {
            deletion: Flags::live(),
            sealed: row.sealed,
            logical: row.logical,
            compressed: row.compressed,
            id,
            stage: StageId::NONE,
            records: row.records,
            created: row.created,
            disks: vec![sn_disk],
            instance_flags: vec![row.instance_flags],
        };
        state.extent_table.insert_reserved(id, Extent::from_data(data)).unwrap_or_else(|error| {
            panic!("fatal: install reserved cold-sync ExtentId {id}: {error}")
        });
    }
    reserved.clear();
    state.extents += missing.len() as u64;
    state.sealed +=
        missing.iter().filter(|id| metadata.get(id).is_some_and(|row| row.sealed)).count() as u64;

    // Add or update every instance reported by EN before removing absent ones.
    for row in &command.extents {
        let sn_disk = sn_disk_index(disk_roster, command.en, row.disk)
            .expect("cold-sync disk was validated before mutation");
        if !state.extent_table.is_live(row.id) && row.deletion.retired() {
            continue;
        }
        let (was_sealed, became_sealed) = {
            let extent = &mut state.extent_table[row.id.get() as usize];
            let overflow = state.extent_extras.auxiliary(extent).unwrap_or(&[]);
            let instances: Vec<_> = extent.instances(overflow)?.collect();
            if !instances.iter().any(|&(disk, _)| disk == sn_disk) && row.deletion.retired() {
                continue;
            }
            assert_eq!(
                extent.created, row.created,
                "cold-sync extent identity changed after validation"
            );
            let was_sealed = extent.sealed;
            if !extent.sealed && row.sealed {
                extent.sealed = true;
                extent.logical = row.logical;
                extent.compressed = row.compressed;
                extent.records = row.records;
            }
            let primary = instances
                .first()
                .map(|(disk, _)| *disk)
                .and_then(|primary| disk_roster.get(primary.get() as usize).copied());
            if !extent.sealed && primary == Some((command.en, row.disk)) {
                // While an extent is open, its primary EN owns the current length.
                extent.logical = row.logical;
                extent.compressed = row.compressed;
                extent.records = row.records;
            }
            (was_sealed, extent.sealed)
        };
        if !was_sealed && became_sealed {
            state.sealed += 1;
        }
        state.set_extent_instance(row.id, sn_disk, row.instance_flags)?;
        if !was_sealed && became_sealed {
            enqueue_extent_seal_for_other_instances(
                state,
                row.id,
                disk_roster,
                sn_disk,
                command.sync_time,
                queue_warm_sync_updates,
            )?;
        }
    }
    for row in &command.extents {
        let sn_disk = sn_disk_index(disk_roster, command.en, row.disk)
            .expect("cold-sync disk was validated before mutation");
        if !state.extent_table.is_live(row.id)
            || !state
                .extent_instances(&state.extent_table[row.id.get() as usize])?
                .any(|(disk, _)| disk == sn_disk)
        {
            continue;
        }
        reconcile_reported_instance(
            state,
            command,
            row,
            sn_disk,
            disk_roster,
            queue_warm_sync_updates,
        )?;
    }
    debug_assert!(reserved.is_empty());

    for (disk, sn_disk, id) in removals {
        remove_extent_instance(state, command.en, disk, sn_disk, id)
            .expect("cold-sync stale instance was validated before mutation");
        finalize_hard_deleted_extent_if_empty(state, id, command.sync_time)?;
    }
    Ok(())
}

fn reconcile_warm_instance_sync(
    state: &mut SNState,
    command: &EnInstanceSyncCmd,
    disk_roster: &[(EnId, DiskId)],
    queue_warm_sync_updates: bool,
) -> Result<()> {
    if command.requested.windows(2).any(|pair| pair[0].disk >= pair[1].disk) {
        return Err(Error::new("warm-sync request disks are not strictly ordered"));
    }
    for request in &command.requested {
        sn_disk_index(disk_roster, command.en, request.disk)?;
    }
    if command.statuses.windows(2).any(|pair| pair[0].disk >= pair[1].disk) {
        return Err(Error::new("warm-sync disk statuses are not strictly ordered"));
    }

    let mut outcomes = HashSet::new();
    for &disk in &command.disks {
        if !outcomes.insert(disk) {
            return Err(Error::new("warm-sync result repeats a completed disk"));
        }
    }
    for &disk in &command.cold_sync_required {
        if !outcomes.insert(disk) {
            return Err(Error::new("warm-sync result repeats a cold-required disk"));
        }
    }
    if let Some((disk, _, _, _)) = command.partial {
        if !outcomes.insert(disk) {
            return Err(Error::new("warm-sync partial disk has another result status"));
        }
    }
    let partial_at = command.partial.map(|(disk, _, _, _)| disk);
    if partial_at.is_some_and(|partial| !command.requested.iter().any(|row| row.disk == partial)) {
        return Err(Error::new("warm-sync partial cursor names an unrequested disk"));
    }
    if command.statuses.len() != outcomes.len() {
        return Err(Error::new("warm-sync disk status count does not match its outcomes"));
    }
    let mut status_disks = HashSet::new();
    for status in &command.statuses {
        if !status_disks.insert(status.disk) || !outcomes.contains(&status.disk) {
            return Err(Error::new("warm-sync disk status is repeated or has no outcome"));
        }
    }
    for (index, request) in command.requested.iter().enumerate() {
        let after_partial = partial_at.is_some_and(|partial| {
            command.requested.iter().position(|row| row.disk == partial).unwrap() < index
        });
        if after_partial {
            if outcomes.contains(&request.disk) {
                return Err(Error::new("warm-sync returned disks after its partial cursor"));
            }
        } else if !outcomes.contains(&request.disk) {
            return Err(Error::new("warm-sync omitted a requested disk status"));
        }
    }
    if outcomes.iter().any(|disk| !command.requested.iter().any(|row| row.disk == *disk)) {
        return Err(Error::new("warm-sync returned an unrequested disk"));
    }

    let mut seen = HashSet::with_capacity(command.extents.len());
    let mut metadata: HashMap<ExtentId, EnSyncExtent> =
        HashMap::with_capacity(command.extents.len());
    let mut index_additions = Vec::new();
    let mut removals = Vec::new();
    for (at, row) in command.extents.iter().enumerate() {
        if row.id.is_none()
            || !row.deletion.is_valid()
            || row.instance_flags & !common::instance::ALL != 0
        {
            return Err(Error::new("EN warm sync reports invalid extent metadata"));
        }
        let request = command
            .requested
            .binary_search_by_key(&row.disk, |request| request.disk)
            .ok()
            .map(|at| &command.requested[at])
            .ok_or_else(|| Error::new("EN warm sync reports an unrequested disk"))?;
        if !command.disks.contains(&row.disk)
            && command.partial.map(|(disk, _, _, _)| disk) != Some(row.disk)
        {
            return Err(Error::new("EN warm sync reports a disk without a successful status"));
        }
        if command.cold_sync_required.contains(&row.disk) {
            return Err(Error::new("EN warm sync reports extents for a disk requiring cold sync"));
        }
        let key = (row.frame, row.id);
        let start = (request.cursor.start_frame, request.cursor.start_extent);
        if key < start {
            return Err(Error::new("EN warm-sync extent precedes its requested cursor"));
        }
        let status = command
            .statuses
            .binary_search_by_key(&row.disk, |status| status.disk)
            .ok()
            .map(|at| &command.statuses[at])
            .ok_or_else(|| Error::new("EN warm sync extent has no disk highwater"))?;
        if row.frame > status.highwater {
            return Err(Error::new("EN warm-sync extent exceeds its disk highwater"));
        }
        if let Some((disk, next_frame, highwater, extent)) = command.partial
            && disk == row.disk
        {
            if row.frame > highwater {
                return Err(Error::new("EN warm-sync extent exceeds the partial highwater"));
            }
            let stop = (next_frame, extent);
            if key >= stop {
                return Err(Error::new("EN warm-sync extent reaches its exclusive stop cursor"));
            }
        }
        if at > 0
            && (
                command.extents[at - 1].disk,
                command.extents[at - 1].frame,
                command.extents[at - 1].id,
            ) >= (row.disk, row.frame, row.id)
        {
            return Err(Error::new("EN warm-sync extent rows are not strictly ordered"));
        }
        if !seen.insert((row.disk, row.id)) {
            return Err(Error::new("EN warm sync repeats an extent instance"));
        }
        let sn_disk = sn_disk_index(disk_roster, command.en, row.disk)?;
        if is_reported_mismatch_row(state, command, row) {
            continue;
        }
        let indexed = state.disk_extent_indexes.contains((command.en, row.disk), row.id);
        if !state.extent_table.is_live(row.id) {
            if row.deletion.retired() && indexed {
                removals.push((row.disk, sn_disk, row.id));
                continue;
            }
            if row.deletion.retired() {
                continue;
            }
            return Err(Error::new("EN warm sync reports an extent SN does not know"));
        }
        let extent = &state.extent_table[row.id.get() as usize];
        if extent.created != row.created {
            if is_reported_mismatch_row(state, command, row) {
                continue;
            }
            return Err(Error::new("EN warm sync reports a different extent identity"));
        }
        if is_reported_mismatch_row(state, command, row) {
            continue;
        }
        let has_instance = state.extent_instances(extent)?.any(|(disk, _)| disk == sn_disk);
        if has_instance != indexed {
            return Err(Error::new("SN warm-sync disk index disagrees with its extent"));
        }
        if row.deletion.retired() && extent.deletion.retired() {
            if indexed {
                removals.push((row.disk, sn_disk, row.id));
            }
            continue;
        }
        if !indexed {
            index_additions.push((row.disk, row.id));
        }
        let extent = &state.extent_table[row.id.get() as usize];
        if !extent.sealed {
            let is_primary = state
                .extent_instances(extent)?
                .next()
                .is_some_and(|(primary, _)| primary == sn_disk);
            if row.sealed || is_primary {
                match metadata.get(&row.id).copied() {
                    Some(previous) if previous.sealed || !row.sealed => {}
                    _ => {
                        metadata.insert(row.id, *row);
                    }
                }
            }
        }
    }

    for (disk, id) in index_additions {
        let inserted = state
            .disk_extent_indexes
            .insert_one((command.en, disk), id)
            .unwrap_or_else(|error| panic!("fatal: insert warm-sync extent index: {error}"));
        assert!(inserted, "warm-sync extent index was already present after validation");
    }
    for (&id, row) in &metadata {
        let extent = &mut state.extent_table[id.get() as usize];
        let was_sealed = extent.sealed;
        if !extent.sealed {
            extent.sealed = row.sealed;
            extent.logical = row.logical;
            extent.compressed = row.compressed;
            extent.records = row.records;
            if !was_sealed && row.sealed {
                state.sealed += 1;
            }
        }
        if !was_sealed && row.sealed {
            let source = sn_disk_index(disk_roster, command.en, row.disk)?;
            enqueue_extent_seal_for_other_instances(
                state,
                id,
                disk_roster,
                source,
                command.sync_time,
                queue_warm_sync_updates,
            )?;
        }
    }
    for (disk, sn_disk, id) in removals {
        remove_extent_instance(state, command.en, disk, sn_disk, id)
            .expect("warm-sync retired instance was validated before mutation");
        finalize_hard_deleted_extent_if_empty(state, id, command.sync_time)?;
    }
    for row in &command.extents {
        if is_reported_mismatch_row(state, command, row) {
            continue;
        }
        let sn_disk = sn_disk_index(disk_roster, command.en, row.disk)
            .expect("warm-sync disk was validated before mutation");
        if !state.extent_table.is_live(row.id)
            || !state
                .extent_instances(&state.extent_table[row.id.get() as usize])?
                .any(|(disk, _)| disk == sn_disk)
        {
            continue;
        }
        state.set_extent_instance(row.id, sn_disk, row.instance_flags)?;
    }
    for row in &command.extents {
        if is_reported_mismatch_row(state, command, row) {
            continue;
        }
        let sn_disk = sn_disk_index(disk_roster, command.en, row.disk)
            .expect("warm-sync disk was validated before mutation");
        if !state.extent_table.is_live(row.id)
            || !state
                .extent_instances(&state.extent_table[row.id.get() as usize])?
                .any(|(disk, _)| disk == sn_disk)
        {
            continue;
        }
        reconcile_reported_instance(
            state,
            command,
            row,
            sn_disk,
            disk_roster,
            queue_warm_sync_updates,
        )?;
    }
    reconcile_instance_sync_mismatches(state, command, disk_roster, queue_warm_sync_updates)?;
    Ok(())
}

fn validate_instance_sync_schedule(
    state: &SNState,
    command: &EnInstanceSyncCmd,
    disk_roster: &[(EnId, DiskId)],
) -> Result<()> {
    validate_instance_sync_mismatches(state, command, disk_roster)?;
    let en = state
        .ens
        .get(&command.en)
        .ok_or_else(|| Error::new("instance sync completion names an unknown EN"))?;
    if command.statuses.windows(2).any(|pair| pair[0].disk >= pair[1].disk) {
        return Err(Error::new("instance-sync statuses are not strictly ordered"));
    }
    let mut completed = HashSet::with_capacity(command.disks.len());
    for &disk_id in &command.disks {
        if !completed.insert(disk_id) {
            return Err(Error::new("instance sync completion repeats a disk"));
        }
        let disk = en
            .disks
            .get(disk_id)
            .ok_or_else(|| Error::new("instance sync completion names an unknown disk"))?;
        if disk.status != EnDiskStatus::Ready {
            return Err(Error::new("instance sync completed for a non-ready disk"));
        }
    }

    let mut cold_required = HashSet::with_capacity(command.cold_sync_required.len());
    for &disk_id in &command.cold_sync_required {
        if !cold_required.insert(disk_id) || completed.contains(&disk_id) {
            return Err(Error::new(
                "instance sync disk is repeated or both served and cold-required",
            ));
        }
    }
    if let Some((disk_id, _, _, _)) = command.partial {
        if completed.contains(&disk_id) || cold_required.contains(&disk_id) {
            return Err(Error::new("partial cold-sync disk has another status"));
        }
        let disk = en
            .disks
            .get(disk_id)
            .ok_or_else(|| Error::new("partial cold sync names an unknown disk"))?;
        if disk.status != EnDiskStatus::Ready {
            return Err(Error::new("partial cold sync names a non-ready disk"));
        }
    }
    let mut outcomes = completed;
    for disk in cold_required {
        if !outcomes.insert(disk) {
            return Err(Error::new("instance sync disk has multiple outcomes"));
        }
    }
    if let Some((disk, _, _, _)) = command.partial
        && !outcomes.insert(disk)
    {
        return Err(Error::new("instance sync partial disk has another outcome"));
    }
    if command.statuses.len() != outcomes.len() {
        return Err(Error::new("instance sync status count does not match outcomes"));
    }
    let mut status_disks = HashSet::new();
    for status in &command.statuses {
        if !status_disks.insert(status.disk) || !outcomes.contains(&status.disk) {
            return Err(Error::new("instance sync has a duplicate or unexpected disk status"));
        }
        let sent_through = command
            .requested
            .iter()
            .find(|request| request.disk == status.disk)
            .and_then(|request| request.updates.last())
            .map_or(0, |update| update.sequence);
        if status.update_ack > sent_through {
            return Err(Error::new("instance sync acknowledges an unsent correction"));
        }
    }
    if outcomes.iter().any(|disk| !command.requested.iter().any(|request| request.disk == *disk)) {
        return Err(Error::new("instance sync outcome names an unrequested disk"));
    }
    Ok(())
}

fn apply_en_instance_sync(
    state: &mut SNState,
    command: EnInstanceSyncCmd,
    disk_roster: &[(EnId, DiskId)],
    queue_warm_sync_updates: bool,
) -> Result<()> {
    let (next_warm, next_cold) = match command.kind {
        EnSyncKind::Warm => {
            let next = command
                .next_warm_sync
                .ok_or_else(|| Error::new("warm sync completion has no next warm time"))?;
            if command.next_cold_sync.is_some() {
                return Err(Error::new("warm sync completion changes the cold schedule"));
            }
            (Some(next), None)
        }
        EnSyncKind::Cold => (
            Some(
                command
                    .next_warm_sync
                    .ok_or_else(|| Error::new("cold sync completion has no next warm time"))?,
            ),
            Some(
                command
                    .next_cold_sync
                    .ok_or_else(|| Error::new("cold sync completion has no next cold time"))?,
            ),
        ),
        EnSyncKind::Disks => {
            return Err(Error::new("disk inventory kind in instance sync completion"));
        }
    };

    // Validate every schedule update before reconciliation mutates extent state.
    validate_instance_sync_schedule(state, &command, disk_roster)?;
    if command.kind == EnSyncKind::Cold {
        reconcile_cold_instance_sync(state, &command, disk_roster, queue_warm_sync_updates)?;
    } else {
        reconcile_warm_instance_sync(state, &command, disk_roster, queue_warm_sync_updates)?;
    }
    ack_en_instance_updates(state, &command, disk_roster)?;

    let en = state
        .ens
        .get_mut(&command.en)
        .expect("instance sync EN was validated before reconciliation");
    for &disk_id in &command.disks {
        let disk = en
            .disks
            .get_mut(disk_id)
            .expect("completed sync disk was validated before reconciliation");
        let status = command
            .statuses
            .binary_search_by_key(&disk_id, |status| status.disk)
            .ok()
            .map(|at| &command.statuses[at])
            .expect("completed sync has a validated disk status");
        if let Some(next) = next_warm {
            disk.warm.next_sync = match command.kind {
                EnSyncKind::Warm => next,
                EnSyncKind::Cold => disk.warm.next_sync.min(next),
                EnSyncKind::Disks => unreachable!("disk inventory is not an instance sync"),
            };
            disk.warm.scn = command.sync_scn;
            disk.warm.nonce = status.nonce;
            disk.warm.start_frame = status.highwater.saturating_add(1);
            disk.warm.scan_until = None;
            disk.warm.start_extent =
                if status.highwater == u64::MAX { ExtentId::NONE } else { ExtentId::FIRST };
        }
        if let Some(next) = next_cold {
            disk.cold.next_sync = next;
            disk.cold.scn = command.sync_scn;
            disk.cold.start_frame = status.highwater;
            disk.cold.scan_until = None;
            disk.cold.start_extent = ExtentId::FIRST;
        }
    }
    if let Some((disk_id, next_frame, highwater, next_extent)) = command.partial {
        let disk = en.disks.get_mut(disk_id).expect("partial sync disk was validated");
        match command.kind {
            EnSyncKind::Warm => {
                let status = command
                    .statuses
                    .binary_search_by_key(&disk_id, |status| status.disk)
                    .ok()
                    .map(|at| &command.statuses[at])
                    .expect("partial warm sync has a validated disk status");
                disk.warm.next_sync = command.sync_time;
                disk.warm.scn = command.sync_scn;
                disk.warm.nonce = status.nonce;
                disk.warm.start_frame = next_frame;
                disk.warm.scan_until = Some(highwater);
                disk.warm.start_extent = next_extent;
            }
            EnSyncKind::Cold => {
                disk.cold.next_sync = command.sync_time;
                disk.cold.start_extent = next_extent;
            }
            EnSyncKind::Disks => unreachable!("disk inventory is not an instance sync"),
        }
    }
    for disk_id in command.cold_sync_required {
        if let Some(disk) = en.disks.get_mut(disk_id) {
            match command.kind {
                EnSyncKind::Warm => {
                    disk.warm.next_sync = next_warm.expect("warm command has next warm time");
                    disk.cold.next_sync = command.sync_time;
                }
                EnSyncKind::Cold => disk.cold.next_sync = command.sync_time,
                EnSyncKind::Disks => unreachable!("disk inventory is not an instance sync"),
            }
        }
    }
    for request in &command.requested {
        if let Some(disk) = en.disks.get_mut(request.disk)
            && !disk.pending_updates.is_empty()
        {
            disk.warm.next_sync = disk.warm.next_sync.min(command.sync_time);
        }
    }
    recompute_en_sync_due_times(en);
    Ok(())
}

fn rebuild_disk_usage(
    state: &mut SNState,
    now: TimeSec,
    capped_free_space: f64,
    subtract_fraction_average_free: f64,
    placement_slack: f64,
    initial_instances: usize,
) -> Result<()> {
    if !capped_free_space.is_finite() || capped_free_space < 0.0 {
        return Err(Error::new("SN capped free space must be finite and nonnegative"));
    }
    if !subtract_fraction_average_free.is_finite() || subtract_fraction_average_free < 0.0 {
        return Err(Error::new("SN subtract fraction average free must be finite and nonnegative"));
    }
    if !placement_slack.is_finite() || placement_slack <= 0.0 {
        return Err(Error::new("SN placement_slack must be finite and positive"));
    }
    if initial_instances == 0 {
        return Err(Error::new("SN initial extent instance count must be positive"));
    }
    let mut disks: Vec<_> = state
        .ens
        .iter()
        .flat_map(|(&en_id, en)| {
            en.disks.iter().filter_map(move |(disk_id, disk)| {
                (disk.status == EnDiskStatus::Ready).then_some((
                    SnEnDiskId::new(en_id, disk_id),
                    disk.used_bytes,
                    disk.total_bytes,
                ))
            })
        })
        .collect();
    disks.sort_unstable_by_key(|(id, _, _)| *id);

    let fraction_free_sum: f64 = disks
        .iter()
        .map(|(_, usage, total_space)| {
            if *total_space == 0.0 { 0.0 } else { (*total_space - *usage).max(0.0) / *total_space }
        })
        .sum();
    let average_fraction_free =
        if disks.is_empty() { 0.0 } else { fraction_free_sum / disks.len() as f64 };

    let mut cumulative_usage = 0.0;
    let mut cumulative_total_space = 0.0;
    let mut cumulative_adjusted_free_space = 0.0;
    let mut available_disks = 0usize;
    let mut table = Vec::with_capacity(disks.len());
    for (id, usage, total_space) in disks {
        let actual_free = (total_space - usage).max(0.0);
        let average_free = average_fraction_free * total_space;
        let capped_free = capped_free_space * average_free;
        let adjusted_free =
            (actual_free.min(capped_free) - subtract_fraction_average_free * average_free).max(1.0);
        available_disks += 1;
        cumulative_usage += usage;
        cumulative_total_space += total_space;
        cumulative_adjusted_free_space += adjusted_free;
        table.push(DiskUsage {
            id,
            cumulative_usage,
            cumulative_total_space,
            cumulative_adjusted_free_space,
        });
    }
    state.disk_usage = table;
    state.disk_usage_available_disks = available_disks;
    state.failure_domains = FailureDomainMap::from_disk_usage(&state.disk_usage);
    state.initial_placement_level = state.failure_domains.level_for_placement(
        state.disk_usage.len(),
        initial_instances,
        placement_slack,
    );
    state.disk_usage_built_at = Some(now);
    let (used, total_space, adjusted_free) =
        state.disk_usage.last().map_or((0.0, 0.0, 0.0), |last| {
            (
                last.cumulative_usage,
                last.cumulative_total_space,
                last.cumulative_adjusted_free_space,
            )
        });
    common::logn!(
        "SN disk usage table built",
        "available disks {}, used {}, total space {}, adjusted free space {}",
        available_disks,
        used,
        total_space,
        adjusted_free
    );
    Ok(())
}

#[derive(Default)]
struct StageChanges {
    created: Option<StageId>,
    deleted: Vec<StageId>,
}

#[cfg(test)]
fn apply_sn_slot(
    state: &mut SNState,
    index: u64,
    now: TimeSec,
    action: &raft::Action,
    disks: &[(EnId, DiskId)],
    local_id: Option<ExtentId>,
    local_stage_id: Option<StageId>,
    local_used: &mut bool,
) -> Result<()> {
    let fallback_disks = test_disk_roster();
    let disks = if disks.is_empty() { &fallback_disks } else { disks };
    for &(en, disk) in disks {
        let en_info = state.ens.entry(en).or_default();
        if !en_info.disks.contains_key(disk) {
            en_info
                .disks
                .insert(disk, EnDiskInfo::new(0.0, 0.0, EnDiskStatus::Ready, now, Scn::new(1)));
            recompute_en_sync_due_times(en_info);
        }
    }
    if action.op == Op::SnOpen {
        let command: OpenCmd = raft::codec::decode(&action.fields)?;
        ensure_test_stage(state, command.extent.stage)?;
    } else if action.op == Op::SnSeal {
        let command: SealCmd = raft::codec::decode(&action.fields)?;
        if let Some(next) = command.next {
            ensure_test_stage(state, next.stage)?;
        }
    }
    apply_sn_slot_with_changes(
        state,
        index,
        now,
        action,
        disks,
        local_id,
        local_stage_id,
        local_used,
        true,
        true,
        &mut StageChanges::default(),
    )
}

fn apply_sn_slot_with_changes(
    state: &mut SNState,
    _index: u64,
    now: TimeSec,
    action: &raft::Action,
    disks: &[(EnId, DiskId)],
    local_id: Option<ExtentId>,
    local_stage_id: Option<StageId>,
    local_used: &mut bool,
    queue_warm_sync_updates: bool,
    queue_new_extent_instance_updates: bool,
    stage_changes: &mut StageChanges,
) -> Result<()> {
    match action.op {
        Op::SnCreateStage => {
            let cmd: StageCreateCmd = raft::codec::decode(&action.fields)?;
            if cmd.disks.is_empty() || cmd.disks.len() > STAGE_INSTANCES {
                return Err(Error::new("SN stage create must name 1–4 disks"));
            }
            let mut stage_disks = Vec::with_capacity(cmd.disks.len());
            for disk in cmd.disks {
                let local = disks
                    .iter()
                    .position(|&candidate| candidate == disk)
                    .ok_or_else(|| Error::new("stage create names a disk outside the SN roster"))?;
                stage_disks.push(SnDiskId::new(
                    u32::try_from(local)
                        .map_err(|_| Error::new("SN disk roster exceeds its index limit"))?,
                ));
            }
            let stage = Stage::from_disks(cmd.id, &stage_disks, 0, Some(now))?;
            claim_stage_id(&mut state.stage_table, cmd.id, local_stage_id)?;
            if let Err(error) = state.stage_table.insert_reserved(cmd.id, stage) {
                if local_stage_id.is_none() {
                    let _ = state.stage_table.release_id(cmd.id);
                }
                return Err(error);
            }
            *local_used = true;
            stage_changes.created = Some(cmd.id);
            Ok(())
        }
        Op::SnBuildDiskUsage => {
            let command: BuildDiskUsageCmd = raft::codec::decode(&action.fields)?;
            rebuild_disk_usage(
                state,
                now,
                f64::from_bits(command.capped_free_space_bits),
                f64::from_bits(command.subtract_fraction_average_free_bits),
                f64::from_bits(command.placement_slack_bits),
                usize::try_from(command.initial_instances)
                    .map_err(|_| Error::new("SN initial extent instance count is out of range"))?,
            )
        }
        Op::SnEnDiskSync => {
            let command: EnDiskSyncCmd = raft::codec::decode(&action.fields)?;
            apply_en_disk_sync(state, command, disks)
        }
        Op::SnEnInstanceSync => {
            let command: EnInstanceSyncCmd = raft::codec::decode(&action.fields)?;
            apply_en_instance_sync(state, command, disks, queue_warm_sync_updates)
        }
        Op::SnCreate => {
            let cmd: CreateCmd = raft::codec::decode(&action.fields)?;
            let SNState {
                stream_map,
                stream_extras,
                extent_table,
                retired_streams,
                streams,
                sealed_streams,
                ..
            } = state;
            if cmd.done.is_some_and(|done| done != StreamDone::empty()) {
                return Err(Error::new("stream create can only seal an empty stream"));
            }
            let mut added = Vec::new();
            let mut newly_sealed = 0;
            for name in cmd.names {
                if retired_streams.contains(&name) {
                    for name in added.iter().rev() {
                        assert!(stream_map.remove(name), "rollback lost inserted stream");
                    }
                    return Err(Error::new("stream identity has been retired"));
                }
                let (stream, inserted) = match stream_map
                    .find_or_create(&name, |name| SnStream::new(name.created, cmd.creator))
                {
                    Ok(result) => result,
                    Err(error) => {
                        for name in added.iter().rev() {
                            assert!(stream_map.remove(name), "rollback lost inserted stream");
                        }
                        return Err(Error::new(format!("insert SN stream: {error}")));
                    }
                };
                if inserted {
                    if cmd.done.is_some() {
                        stream.sealed_stream = true;
                        stream.sealed_records = cmd.done.expect("checked empty seal").records;
                        newly_sealed += 1;
                    }
                    if added.len() == added.capacity() {
                        if let Err(error) = added.try_reserve(1) {
                            assert!(stream_map.remove(&name), "rollback lost new stream");
                            for name in added.iter().rev() {
                                assert!(stream_map.remove(name), "rollback lost inserted stream");
                            }
                            return Err(Error::new(format!("reserve SN stream batch: {error}")));
                        }
                    }
                    added.push(name);
                } else if !stream.deletion.readable(false) {
                    for name in added.iter().rev() {
                        assert!(stream_map.remove(name), "rollback lost inserted stream");
                    }
                    return Err(Error::new("stream is deleted"));
                } else if let Some(done) = cmd.done
                    && (!stream.sealed_stream
                        || stream.open_extent(stream_extras, extent_table).is_some()
                        || stream.sealed_len(stream_extras, extent_table) != 0
                        || stream.sealed_records != done.records)
                {
                    for name in added.iter().rev() {
                        assert!(stream_map.remove(name), "rollback lost inserted stream");
                    }
                    return Err(Error::new(
                        "existing stream does not match the requested empty seal",
                    ));
                }
            }
            *streams += added.len() as u64;
            *sealed_streams += newly_sealed;
            Ok(())
        }
        Op::SnConcat => {
            let cmd: ConcatCmd = raft::codec::decode(&action.fields)?;
            let SNState {
                stream_map,
                stream_extras,
                extent_table,
                extent_extras,
                reference_tree_pool,
                retired_streams,
                streams,
                ..
            } = state;
            if retired_streams.contains(&cmd.destination) {
                return Err(Error::new("destination stream identity has been retired"));
            }
            if cmd.destination == cmd.left || cmd.destination == cmd.right {
                return Err(Error::new("concat destination must differ from its sources"));
            }
            if cmd.destination.range != cmd.left.range || cmd.destination.range != cmd.right.range {
                return Err(Error::new("concat streams have different ranges"));
            }
            let map = stream_map;
            if cmd.require_absent && map.contains_key(&cmd.destination) {
                return Err(Error::new("concat destination already exists"));
            }
            if cmd.require_exists && !map.contains_key(&cmd.destination) {
                return Err(Error::new("concat destination does not exist"));
            }
            if map.get(&cmd.destination).is_some_and(|stream| {
                !stream.deletion.readable(false)
                    || stream.sealed_stream
                    || stream.open_extent(stream_extras, extent_table).is_some()
                    || stream.sealed_len(stream_extras, extent_table) != 0
            }) {
                return Err(Error::new("concat destination is not empty and open"));
            }
            let (last, inline, sidecar_ids, records) = {
                let left = map
                    .get(&cmd.left)
                    .ok_or_else(|| Error::new("concat left stream is missing"))?;
                let right = map
                    .get(&cmd.right)
                    .ok_or_else(|| Error::new("concat right stream is missing"))?;
                if !left.deletion.readable(false) || !right.deletion.readable(false) {
                    return Err(Error::new("cannot concatenate deleted streams"));
                }
                if !left.sealed_stream
                    || left.open_extent(stream_extras, extent_table).is_some()
                    || !right.sealed_stream
                    || right.open_extent(stream_extras, extent_table).is_some()
                {
                    return Err(Error::new("only sealed streams may be concatenated"));
                }
                let left_refs =
                    stream_refs_with(left, stream_extras, reference_tree_pool, extent_table);
                let right_refs =
                    stream_refs_with(right, stream_extras, reference_tree_pool, extent_table);
                let count = left_refs
                    .len()
                    .checked_add(right_refs.len())
                    .ok_or_else(|| Error::new("concat extent reference count overflow"))?;
                let records = left.sealed_records.plus(right.sealed_records)?;
                let mut references = Vec::new();
                references.try_reserve_exact(count).map_err(|error| {
                    Error::new(format!("reserve SN concat references: {error}"))
                })?;
                left_refs.for_each(|id| references.push(id));
                right_refs.for_each(|id| references.push(id));
                if references.is_empty() {
                    (ExtentId::NONE, ExtentId::NONE, Vec::new(), records)
                } else if references.len() == 1 {
                    (references[0], references[0], Vec::new(), records)
                } else {
                    let last = *references.last().expect("nonempty concat references");
                    (last, ExtentId::NONE, references, records)
                }
            };
            if !last.is_none() {
                let extent = extent_table
                    .get(last.get() as usize)
                    .ok_or_else(|| Error::new("concat names an unknown extent"))?;
                if !extent.deletion.is_valid() || !extent.sealed {
                    return Err(Error::new("concat names an invalid or unsealed extent"));
                }
            }
            for &id in &sidecar_ids {
                let extent = extent_table
                    .get(id.get() as usize)
                    .ok_or_else(|| Error::new("concat names an unknown extent"))?;
                if !extent.deletion.is_valid() || !extent.sealed {
                    return Err(Error::new("concat names an invalid or unsealed extent"));
                }
            }
            let inserted = !map.contains_key(&cmd.destination);
            if inserted {
                let (_, created) = map
                    .find_or_create(&cmd.destination, |name| {
                        SnStream::new(name.created, cmd.creator)
                    })
                    .map_err(|error| Error::new(format!("insert SN stream: {error}")))?;
                assert!(created, "SN concat destination appeared under the exclusive lock");
            }
            let new_refs = match ExtentRefs::from_ids(reference_tree_pool, sidecar_ids, |id| {
                let extent = extent_table
                    .get(id.get() as usize)
                    .ok_or_else(|| Error::new("concat names an unknown extent"))?;
                Ok((
                    extent.records.number(),
                    extent.logical.number(),
                    SCoff::from_extent(extent.compressed).number(),
                ))
            }) {
                Ok(refs) => refs,
                Err(error) => {
                    if inserted {
                        map.remove(&cmd.destination);
                    }
                    return Err(error);
                }
            };
            let new_stream_refs = StreamRefs {
                inline,
                tail: (!new_refs.is_empty()).then_some(&new_refs),
                tail_len: new_refs.len(),
                pool: reference_tree_pool,
            };
            let mut retained = 0usize;
            let mut retain_error = None;
            new_stream_refs.for_each(|id| {
                if retain_error.is_some() {
                    return;
                }
                let extent = extent_table
                    .get_mut(id.get() as usize)
                    .expect("concat references were validated");
                if let Err(error) = extent_extras.retain(extent) {
                    retain_error = Some(error);
                } else {
                    retained += 1;
                }
            });
            if let Some(error) = retain_error {
                let mut at = 0usize;
                new_stream_refs.for_each(|id| {
                    if at < retained {
                        let extent = &mut extent_table[id.get() as usize];
                        extent_extras
                            .release_reference(extent)
                            .expect("rollback retained extent");
                    }
                    at += 1;
                });
                let mut new_refs = new_refs;
                new_refs.clear(reference_tree_pool);
                if inserted {
                    map.remove(&cmd.destination);
                }
                return Err(error);
            }
            let destination = map.get_mut(&cmd.destination).expect("concat destination exists");
            if new_refs.is_empty() {
                destination.tail_or_extra = inline.get();
            } else {
                let extra = Extra {
                    retain_until: TimeSec::EPOCH,
                    references: StreamExtra { tail: last, extents: new_refs },
                };
                match stream_extras.allocate(extra) {
                    Ok(id) => {
                        destination.tail_or_extra = id.get();
                        destination.deletion.set_extra();
                    }
                    Err((error, mut extra)) => {
                        extra.references.extents.for_each(reference_tree_pool, |id| {
                            let extent = &mut extent_table[id.get() as usize];
                            extent_extras
                                .release_reference(extent)
                                .expect("rollback retained concat extent");
                        });
                        extra.references.extents.clear(reference_tree_pool);
                        if inserted {
                            map.remove(&cmd.destination);
                        }
                        return Err(error);
                    }
                }
            }
            destination.sealed_records = records;
            // Concatenation fills an existing appendable stream. Its sources are
            // sealed, but the result remains open for later appends.
            if inserted {
                *streams += 1;
            }
            Ok(())
        }
        Op::SnOpen => {
            let cmd: OpenCmd = raft::codec::decode(&action.fields)?;
            if cmd.extent.id.is_none() {
                return Err(Error::new("open action has no extent id"));
            }
            if cmd.extent.stage.is_none() {
                return Err(Error::new("open action has no staging area id"));
            }
            if cmd.extent.sealed {
                return Err(Error::new("open action creates an already-sealed extent"));
            }
            let stage_id = cmd.extent.stage;
            let extent = cmd.extent.into_data(disks)?;
            let instance_disks = extent.disks.clone();
            let stage_disks = staged_instance_disks(&extent)?;
            let SNState {
                stream_map,
                stream_extras,
                extent_table,
                reference_tree_pool,
                stage_table,
                disk_extent_indexes,
                extent_extras,
                retired_streams,
                ens,
                streams,
                extents,
                sealed,
                sealed_streams,
                ..
            } = state;
            let prior = match stream_map.get(&cmd.name) {
                Some(held) => {
                    if !held.deletion.readable(false) || held.sealed_stream {
                        return Err(Error::new("open action names a deleted or sealed stream"));
                    }
                    if held.open_extent(stream_extras, extent_table).is_some() {
                        return Ok(());
                    }
                    held.sealed_records
                }
                None if cmd.create_stream => {
                    if retired_streams.contains(&cmd.name) {
                        return Err(Error::new("open action names a retired stream identity"));
                    }
                    SRoff::ZERO
                }
                None => return Err(Error::new("open action names no stream")),
            };
            if cmd.sealed.is_some() && cmd.per_stream == 0 {
                return Err(Error::new("open action has an invalid per-stream extent limit"));
            }
            let sealed_records = cmd
                .sealed
                .map(|filled| prior.plus(SRoff::from_extent(filled.records)))
                .transpose()?;
            let (stored, overflow) = Extent::from_data_with_overflow(extent)?;
            let id = stored.id;
            let inserted_stream = if stream_map.contains_key(&cmd.name) {
                false
            } else {
                match stream_map
                    .find_or_create(&cmd.name, |name| SnStream::new(name.created, cmd.creator))
                {
                    Ok((_, true)) => true,
                    Ok((_, false)) => {
                        return Err(Error::new("open stream appeared during Raft apply"));
                    }
                    Err(error) => {
                        return Err(Error::new(format!("insert SN stream: {error}")));
                    }
                }
            };
            if let Err(error) = claim_extent_id(extent_table, id, local_id) {
                if inserted_stream {
                    assert!(stream_map.remove(&cmd.name), "rollback lost newly opened stream");
                }
                return Err(error);
            }
            if let Err(error) = extent_table.insert_reserved(id, stored) {
                if local_id.is_none() {
                    release_extent_id(extent_table, id);
                }
                if inserted_stream {
                    assert!(stream_map.remove(&cmd.name), "rollback lost newly opened stream");
                }
                return Err(Error::new(error.to_string()));
            }
            if !overflow.is_empty() {
                if let Err(error) = extent_extras
                    .set_auxiliary(&mut extent_table[id.get() as usize], overflow)
                {
                    extent_table[id.get() as usize] = Extent::blank();
                    if local_id.is_none() {
                        release_extent_id(extent_table, id);
                    }
                    if inserted_stream {
                        assert!(stream_map.remove(&cmd.name), "rollback lost newly opened stream");
                    }
                    return Err(error);
                }
            }
            if let Err(error) = disk_extent_indexes.insert_extent(id, &instance_disks, disks) {
                extent_extras.clear_auxiliary(&mut extent_table[id.get() as usize]);
                extent_table[id.get() as usize] = Extent::blank();
                if local_id.is_none() {
                    release_extent_id(extent_table, id);
                }
                if inserted_stream {
                    assert!(stream_map.remove(&cmd.name), "rollback lost newly opened stream");
                }
                return Err(error);
            }
            let stage_result = add_stage_reference(stage_table, stage_id, &stage_disks);
            match stage_result {
                Ok(()) => {}
                Err(error) => {
                    disk_extent_indexes
                        .remove_extent(id, &instance_disks, disks)
                        .expect("rollback extent indexes after Stage installation failed");
                    extent_extras.clear_auxiliary(&mut extent_table[id.get() as usize]);
                    extent_table[id.get() as usize] = Extent::blank();
                    if local_id.is_none() {
                        release_extent_id(extent_table, id);
                    }
                    if inserted_stream {
                        assert!(stream_map.remove(&cmd.name), "rollback lost newly opened stream");
                    }
                    return Err(error);
                }
            }
            let held = stream_map.get_mut(&cmd.name).expect("opened stream exists");
            set_open_tail(held, stream_extras, reference_tree_pool, extent_table, id)?;
            *streams += u64::from(inserted_stream);
            *extents += 1;
            *local_used = true;
            if let Some(filled) = cmd.sealed {
                push_sealed_reference(
                    held,
                    stream_extras,
                    reference_tree_pool,
                    extent_table,
                    id,
                    filled.records,
                    filled.logical,
                    filled.compressed,
                )?;
                held.sealed_records = sealed_records.expect("sealed record total was checked");
                {
                    let data = &mut extent_table[id.get() as usize];
                    data.records = filled.records;
                    data.logical = filled.logical;
                    data.compressed = filled.compressed;
                    data.sealed = true;
                }
                let is_full = held.sealed_len(stream_extras, extent_table) as u64 >= cmd.per_stream;
                *sealed += 1;
                if is_full {
                    held.sealed_stream = true;
                    *sealed_streams += 1;
                }
                if queue_new_extent_instance_updates {
                    let overflow = extent_extras
                        .auxiliary(&extent_table[id.get() as usize])
                        .unwrap_or(&[]);
                    let data = &mut extent_table[id.get() as usize];
                    enqueue_seal_in_ens(
                        ens,
                        data,
                        overflow,
                        None,
                        disks,
                        now,
                        queue_warm_sync_updates,
                    )?;
                }
            } else {
                if queue_new_extent_instance_updates {
                    let data = &extent_table[id.get() as usize];
                    let overflow = extent_extras.auxiliary(data).unwrap_or(&[]);
                    enqueue_presence_in_ens(
                        ens,
                        data,
                        overflow,
                        disks,
                        now,
                        queue_warm_sync_updates,
                    )?;
                }
            }
            Ok(())
        }
        Op::SnSeal => {
            let cmd: SealCmd = raft::codec::decode(&action.fields)?;
            let SNState {
                stream_map,
                stream_extras,
                extent_table,
                reference_tree_pool,
                stage_table,
                disk_extent_indexes,
                extents,
                sealed,
                sealed_streams,
                ens,
                extent_extras,
                ..
            } = state;
            // Extents remain in the SN table after their stream reference is
            // removed. A repeated seal is a no-op even if that stream has moved
            // on or no longer contains the extent.
            if extent_table.is_live(cmd.id) && extent_table[cmd.id.get() as usize].sealed {
                return Ok(());
            }
            let held = stream_map
                .get_mut(&cmd.name)
                .ok_or_else(|| Error::new("seal action names no stream"))?;
            if held.open_extent(stream_extras, extent_table) != Some(cmd.id) {
                return Ok(());
            }
            if !extent_table.is_live(cmd.id) {
                return Err(Error::new("seal action names an invalid extent slot"));
            }
            if extent_table[cmd.id.get() as usize].sealed {
                return Ok(());
            }
            let next = cmd
                .next
                .map(|extent| {
                    let stage_id = extent.stage;
                    if stage_id.is_none() {
                        return Err(Error::new(
                            "seal action creates an extent with no staging area",
                        ));
                    }
                    extent.into_data(disks).map(|data| (data, stage_id))
                })
                .transpose()?;
            let sealed_records =
                held.sealed_records.plus(SRoff::from_extent(cmd.came_to.records))?;
            let is_full = held.sealed_len(stream_extras, extent_table) as u64 + 1 >= cmd.per_stream;
            let next_id = if let Some((next, stage_id)) = next {
                if is_full {
                    return Err(Error::new("seal action creates an extent for a full stream"));
                }
                if next.sealed {
                    return Err(Error::new("seal action creates an already-sealed extent"));
                }
                let id = next.id;
                let instance_disks = next.disks.clone();
                let stage_disks = staged_instance_disks(&next)?;
                let (stored, overflow) = Extent::from_data_with_overflow(next)?;
                if let Err(error) = claim_extent_id(extent_table, id, local_id) {
                    return Err(error);
                }
                if let Err(error) = extent_table.insert_reserved(id, stored) {
                    if local_id.is_none() {
                        release_extent_id(extent_table, id);
                    }
                    return Err(Error::new(error.to_string()));
                }
                if !overflow.is_empty() {
                    if let Err(error) = extent_extras
                        .set_auxiliary(&mut extent_table[id.get() as usize], overflow)
                    {
                        extent_table[id.get() as usize] = Extent::blank();
                        if local_id.is_none() {
                            release_extent_id(extent_table, id);
                        }
                        return Err(error);
                    }
                }
                if let Err(error) = disk_extent_indexes.insert_extent(id, &instance_disks, disks) {
                    extent_extras.clear_auxiliary(&mut extent_table[id.get() as usize]);
                    extent_table[id.get() as usize] = Extent::blank();
                    if local_id.is_none() {
                        release_extent_id(extent_table, id);
                    }
                    return Err(error);
                }
                let stage_result = add_stage_reference(stage_table, stage_id, &stage_disks);
                match stage_result {
                    Ok(()) => {}
                    Err(error) => {
                        disk_extent_indexes
                            .remove_extent(id, &instance_disks, disks)
                            .expect("rollback extent indexes after Stage installation failed");
                        extent_extras.clear_auxiliary(&mut extent_table[id.get() as usize]);
                        extent_table[id.get() as usize] = Extent::blank();
                        if local_id.is_none() {
                            release_extent_id(extent_table, id);
                        }
                        return Err(error);
                    }
                }
                *local_used = true;
                Some(id)
            } else if local_id.is_some() {
                return Err(Error::new("local extent reservation is absent from seal action"));
            } else {
                None
            };
            push_sealed_reference(
                held,
                stream_extras,
                reference_tree_pool,
                extent_table,
                cmd.id,
                cmd.came_to.records,
                cmd.came_to.logical,
                cmd.came_to.compressed,
            )?;
            held.sealed_records = sealed_records;
            let data = &mut extent_table[cmd.id.get() as usize];
            data.records = cmd.came_to.records;
            data.logical = cmd.came_to.logical;
            data.compressed = cmd.came_to.compressed;
            data.sealed = true;
            *sealed += 1;
            if is_full {
                held.sealed_stream = true;
                *sealed_streams += 1;
            } else if let Some(next_id) = next_id {
                set_open_tail(held, stream_extras, reference_tree_pool, extent_table, next_id)?;
                *extents += 1;
            }
            let extent = &mut extent_table[cmd.id.get() as usize];
            let overflow = extent_extras.auxiliary(extent).unwrap_or(&[]).to_vec();
            if extent.records.number() != 0 || extent.logical.number() != 0 {
                let source = extent
                    .instances(&overflow)?
                    .next()
                    .map(|(disk, _)| disk)
                    .ok_or_else(|| Error::new("sealed extent has no primary instance"))?;
                enqueue_seal_in_ens(
                    ens,
                    extent,
                    &overflow,
                    Some(source),
                    disks,
                    now,
                    queue_warm_sync_updates,
                )?;
            }
            Ok(())
        }
        Op::SnSealStream => {
            let cmd: SealStreamCmd = raft::codec::decode(&action.fields)?;
            let SNState {
                stream_map,
                stream_extras,
                extent_table,
                reference_tree_pool,
                sealed,
                sealed_streams,
                ens,
                extent_extras,
                ..
            } = state;
            // A concurrent extent rollover can move the stream's open pointer
            // after this seal was proposed. If the named extent is already sealed,
            // that action is complete regardless of the stream's current tail.
            if extent_table.is_live(cmd.id) && extent_table[cmd.id.get() as usize].sealed {
                return Ok(());
            }
            let held = stream_map
                .get_mut(&cmd.name)
                .ok_or_else(|| Error::new("seal-stream action names no stream"))?;
            if held.sealed_stream {
                return Ok(());
            }
            if held.open_extent(stream_extras, extent_table) != Some(cmd.id) {
                return Err(Error::new("seal-stream action names a stale extent"));
            }
            if !extent_table.is_live(cmd.id) {
                return Err(Error::new("seal-stream action names an invalid extent slot"));
            }
            let sealed_records =
                held.sealed_records.plus(SRoff::from_extent(cmd.came_to.records))?;
            push_sealed_reference(
                held,
                stream_extras,
                reference_tree_pool,
                extent_table,
                cmd.id,
                cmd.came_to.records,
                cmd.came_to.logical,
                cmd.came_to.compressed,
            )?;
            held.sealed_records = sealed_records;
            let data = &mut extent_table[cmd.id.get() as usize];
            data.records = cmd.came_to.records;
            data.logical = cmd.came_to.logical;
            data.compressed = cmd.came_to.compressed;
            data.sealed = true;
            held.sealed_stream = true;
            *sealed += 1;
            *sealed_streams += 1;
            let overflow = extent_extras.auxiliary(data).unwrap_or(&[]).to_vec();
            if data.records.number() != 0 || data.logical.number() != 0 {
                let source = data
                    .instances(&overflow)?
                    .next()
                    .map(|(disk, _)| disk)
                    .ok_or_else(|| Error::new("sealed extent has no primary instance"))?;
                enqueue_seal_in_ens(
                    ens,
                    data,
                    &overflow,
                    Some(source),
                    disks,
                    now,
                    queue_warm_sync_updates,
                )?;
            }
            Ok(())
        }
        Op::SnDelete => {
            let cmd: DeleteCmd = raft::codec::decode(&action.fields)?;
            let now = cmd.now;
            let maximum = TimeIntSec64::new(cmd.maximum);
            let Some(stream) = state.stream_map.get_mut(&cmd.name) else {
                if state.retired_streams.contains(&cmd.name) {
                    return Ok(());
                }
                return Err(Error::new("delete action names no stream"));
            };
            let first_hard = cmd.hard && !stream.deletion.deleted();
            let first = state.stream_extras.transition(
                stream,
                now,
                cmd.retention.map(TimeIntSec64::new),
                cmd.hard,
                maximum,
                &state.extent_table,
                &state.reference_tree_pool,
            )?;
            let interval = state.stream_extras.remaining(stream, now)?;
            let refs = stream_refs_with(
                stream,
                &state.stream_extras,
                &state.reference_tree_pool,
                &state.extent_table,
            );
            let open = stream.open_extent(&state.stream_extras, &state.extent_table);
            let mut ids = Vec::with_capacity(refs.len() + usize::from(open.is_some()));
            refs.for_each(|id| ids.push(id));
            drop(refs);
            ids.extend(open);
            for id in &ids {
                let extent = &mut state.extent_table[id.get() as usize];
                if first {
                    state.extent_extras.release_soft(
                        extent,
                        now,
                        cmd.retention.map(TimeIntSec64::new).unwrap_or(interval),
                        maximum,
                    )?;
                }
                if let Some(retention) = cmd.retention {
                    state.extent_extras.observe_retention(
                        extent,
                        TimeIntSec64::new(retention),
                        maximum,
                    )?;
                }
                if first_hard {
                    state.extent_extras.release_hard(extent)?;
                }
            }
            let mut seen = HashSet::new();
            let mut work = Vec::new();
            for id in ids {
                if !seen.insert(id) {
                    continue;
                }
                let extent = &mut state.extent_table[id.get() as usize];
                if !extent.deletion.soft_deleted() || extent.deletion.retired() {
                    continue;
                }
                let hard = cmd.hard && extent.deletion.deleted();
                if hard {
                    state.extent_extras.delete(extent, now)?;
                }
                let overflow = state.extent_extras.auxiliary(extent).unwrap_or(&[]);
                let targets: Vec<SnDiskId> =
                    extent.instances(overflow)?.map(|(disk, _)| disk).collect();
                work.push((
                    id,
                    extent.created,
                    state.extent_extras.remaining(extent, now)?,
                    hard,
                    targets,
                ));
            }

            for (id, created, interval, hard, targets) in work {
                for target in targets {
                    let (en, disk) = *disks
                        .get(target.get() as usize)
                        .ok_or_else(|| Error::new("SN extent references an unknown disk"))?;
                    queue_en_instance_update(
                        state,
                        en,
                        disk,
                        id,
                        created,
                        EnInstanceUpdateKind::Delete { interval, hard, at: now },
                        now,
                        queue_warm_sync_updates,
                    )?;
                }
                if hard {
                    finalize_hard_deleted_extent_if_empty(state, id, now)?;
                }
            }

            if cmd.hard {
                let was_sealed = {
                    let SNState { stream_map, stream_extras, reference_tree_pool, .. } =
                        &mut *state;
                    let stream = stream_map
                        .get_mut(&cmd.name)
                        .ok_or_else(|| Error::new("hard delete lost its stream during apply"))?;
                    let was_sealed = stream.sealed_stream;
                    if !stream_extras.reclaimable(stream, now) {
                        return Err(Error::new("hard-deleted stream retention has not expired"));
                    }
                    assert!(stream_extras.reclaim(stream, now, reference_tree_pool));
                    was_sealed
                };
                state.stream_map.remove(&cmd.name);
                state.retired_streams.insert(cmd.name);
                state.streams -= 1;
                if was_sealed {
                    state.sealed_streams -= 1;
                }
            }
            Ok(())
        }
        Op::SnDeleteStages => {
            let cmd: DeleteStagesCmd = raft::codec::decode(&action.fields)?;
            for id in cmd.ids {
                let was_live = state.stage_table.is_live(id);
                state
                    .stage_table
                    .delete_if_expired(id, cmd.older_than)
                    .expect("delete expired staging area slot");
                if was_live && !state.stage_table.is_live(id) {
                    stage_changes.deleted.push(id);
                }
            }
            Ok(())
        }
        _ => Err(Error::new(format!("unknown SN Raft action {}", action.op))),
    }
}

impl raft::execution::Application for SNState {
    fn reset(&mut self) {
        // The committed action history is the source of truth during a Raft restore.
        let pool = &self.reference_tree_pool;
        self.stream_extras.clear(pool);
        self.stream_map.clear();
        self.disk_extent_indexes.clear();
        self.extent_table.reset();
        self.extent_table.begin_recovery_window();
        self.stage_table.reset();
        self.stage_table.begin_recovery_window();
        self.ens.clear();
        self.disk_usage.clear();
        self.disk_usage_available_disks = 0;
        self.failure_domains = FailureDomainMap::default();
        self.initial_placement_level = FailureDomainLevel::Disk;
        self.disk_usage_built_at = None;
        self.retired_streams.clear();
        self.extent_extras.clear();
        self.seal_gates.clear();
        self.extent_seal_gates.clear();
        // pending_opens is process-local and must survive replay until SnOpen applies.
        self.streams = 0;
        self.extents = 0;
        self.sealed = 0;
        self.sealed_streams = 0;
    }

    fn reclaim(&mut self) {
        self.stream_map.reclaim();
    }
}

struct SN {
    common: raft::runtime::Runtime<SNState>,
    config: SNConfig,
    deleting: Mutex<()>,
    delete_queue: Mutex<DeleteQueue>,
    /// Primary-owned pool slots keyed by the exact serialized action that uses them.
    pending_extents: Mutex<HashMap<ExtentActionKey, PendingSlots>>,
    /// Stage slots reserved by local SnCreateStage actions until apply consumes them.
    pending_stage_creates: Mutex<HashMap<ExtentActionKey, StageId>>,
    /// Primary-side stage assignment is round-robin; the rate estimate is rebuilt from
    /// applied extent-create actions and naturally warms after a restart.
    stage_planner: Mutex<StagePlanner>,
    /// The rate estimate and round-robin cursor are atomic so reservation does not
    /// acquire the stage-creation planner mutex.
    stage_average_creations: AtomicU64,
    stage_cursor: AtomicUsize,
    /// Maximum sealed extents one stream may hold, including extent references made by
    /// concatenation rather than by appending.
    per_stream: usize,
    /// This SN's own number, which every extent it creates records as its creator.
    ///
    /// ⚠️ **Held here rather than threaded through**, because §8.1.6.1 flags `close`'s
    /// parameter list as the worst run of same-typed arguments in the code and passing
    /// this down would have made it one longer. An SN's identity is a property of the
    /// SN, not an argument to its methods.
    mine: SnId,
    /// Per-EN sync timestamps; these are process-local scheduling state, so a
    /// restarted SN immediately asks its ENs to reconcile again.
    en_sync: Mutex<HashMap<EnId, EnSyncState>>,
    initial_en_disk_sync_logged: AtomicBool,
    disk_usage_build_in_flight: AtomicBool,
    last_stage_cleanup: AtomicU64,
    sync_stop: AtomicBool,
    sync_thread: Mutex<Option<JoinHandle<()>>>,
    gc_stop: AtomicBool,
    gc_thread: Mutex<Option<JoinHandle<()>>>,
    streams: AtomicU64,
    extents: AtomicU64,
    sealed: AtomicU64,
    sealed_streams: AtomicU64,
    #[cfg(test)]
    _test_dir: Option<tempfile::TempDir>,
}

impl Deref for SN {
    type Target = raft::runtime::Runtime<SNState>;

    fn deref(&self) -> &Self::Target {
        &self.common
    }
}

impl Service for SN {
    fn start(self: &Arc<Self>) -> Result<()> {
        {
            let state = self.global_lock.read();
            state.extent_table.begin_recovery_window();
        }
        self.start_gc()?;
        if let Err(error) = self.start_raft() {
            let _ = self.stop_gc();
            return Err(error);
        }
        Ok(())
    }

    fn start_with_process(self: &Arc<Self>, process: &Arc<Process>) -> Result<()> {
        self.start()?;
        if let Err(error) = self.start_sync(Arc::clone(process)) {
            let _ = self.stop_gc();
            let _ = self.stop_raft();
            return Err(error);
        }
        Ok(())
    }

    fn stop(&self, _process: &Process) -> Result<()> {
        self.stop_sync()?;
        self.stop_gc()?;
        self.stop_raft()
    }

    fn serves(&self) -> &'static [Op] {
        SERVES
    }

    fn workers(&self) -> usize {
        self.config.knobs.workers
    }

    fn defers(&self, op: Op) -> bool {
        SERVES.contains(&op)
    }

    fn inline(&self, op: Op) -> bool {
        matches!(op, Op::Ping | Op::Status | Op::Shutdown | Op::Sites)
    }

    fn handle(self: &Arc<Self>, process: &Arc<Process>, request: Req, reply: Reply) {
        if request.op() == Op::Raft {
            self.raft_rpc_async(Arc::clone(process), request, move |answer| reply.send(answer));
        } else if request.op() == Op::ForwardRequest {
            self.receive_forward_async(Arc::clone(process), request, move |answer| {
                reply.send(answer)
            });
        } else if self.is_primary() && matches!(request.op(), Op::LocateRecord | Op::ListExtents) {
            reply.send(self.answer_local(process, &request));
        } else if SERVES.contains(&request.op()) {
            let sn = Arc::clone(self);
            let onward = Arc::clone(process);
            let local = request.clone();
            self.forward_async(Arc::clone(process), &request, move |answer| match answer {
                Some(answer) => reply.send(answer),
                None => {
                    let done = Respond::new(move |answer| reply.send(answer));
                    match local.op() {
                        Op::OpenExtent => sn.open_to(
                            &onward,
                            &local,
                            OpenWaiter::Callback { workers: onward.worker_queue(), done },
                        ),
                        Op::CreateStream => sn.create_async(onward.worker_queue(), &local, done),
                        Op::SoftDeleteStream | Op::DeleteStream => {
                            sn.delete_stream_async(&onward, &local, done)
                        }
                        Op::ConcatStreams => {
                            sn.concat_streams_async(onward.worker_queue(), &local, done)
                        }
                        Op::SealStream => sn.seal_stream_async(onward.worker_queue(), &local, done),
                        Op::SealExtent => sn.seal_async(&onward, &local, done),
                        Op::AppendIntent => {
                            sn.append_intent_async(Arc::clone(&onward), &local, done)
                        }
                        _ => done.send(sn.answer_local(&onward, &local)),
                    }
                }
            });
        } else {
            reply.send(self.answer(process, &request));
        }
    }

    fn answer(&self, process: &Process, request: &Req) -> Resp {
        if self.forwardable(request.op()) {
            if let Some(answer) = self.forward(request) {
                return answer;
            }
        }
        self.answer_local(process, request)
    }

    fn status(&self, _process: &Process) -> Vec<String> {
        vec![
            format!("streams {}", self.streams.load(Ordering::Relaxed)),
            format!("extents {}", self.extents.load(Ordering::Relaxed)),
            format!("sealed_extents {}", self.sealed.load(Ordering::Relaxed)),
            format!("sealed_streams {}", self.sealed_streams.load(Ordering::Relaxed)),
            format!("stream_share {}", self.config.stream_share),
            self.raft_status(),
        ]
    }
}

impl SN {
    fn service_arc(&self) -> Option<Arc<Self>> {
        self.common.host.get()?.upgrade()?.downcast::<SN>().ok()
    }

    fn answer_local(&self, process: &Process, request: &Req) -> Resp {
        match request.op() {
            Op::Raft => self.raft_rpc(process, request),
            Op::ForceCheckpoint => raft::runtime::handle_force_checkpoint(self, request),
            Op::SoftDeleteStream | Op::DeleteStream => self.delete_stream(process, request),
            Op::CreateStream => self.create(request),
            Op::ConcatStreams => self.concat_streams(request),
            Op::SealStream => self.seal_stream(request),
            Op::OpenExtent => self.open_extent(process, request),
            Op::LocateRecord => self.locate(request),
            Op::ListExtents => self.list(request),
            Op::SealExtent => self.seal(process, request),
            _ => server::unbuilt(process, SERVES, request),
        }
    }

    fn queue_action(&self, action: raft::Action) -> Result<raft::runtime::ClientTicket> {
        self.common.queue_client(action)
    }

    fn propose_action(&self, action: raft::Action) -> Result<u64> {
        self.queue_action(action)?.wait()
    }

    fn commit_action(&self, action: raft::Action) -> Result<u64> {
        let index = self.propose_action(action)?;
        self.wait_applied(index)?;
        Ok(index)
    }

    fn submit_action(
        self: &Arc<Self>,
        workers: server::WorkerQueue,
        action: raft::Action,
        done: impl FnOnce(Result<()>) + Send + 'static,
    ) {
        let sn = Arc::clone(self);
        self.common.queue_client_async(action, move |proposal| match proposal {
            Ok(index) => sn.common.when_applied(index, move |result| {
                workers.run(move || done(result));
            }),
            Err(error) => workers.run(move || done(Err(error))),
        });
    }

    fn remember_stage_create(&self, action: &raft::Action, id: StageId) -> Result<()> {
        let key = extent_action_key(action);
        let mut pending = self
            .pending_stage_creates
            .lock()
            .map_err(|_| Error::new("pending stage-create lock poisoned"))?;
        if pending.contains_key(&key) {
            return Err(Error::new("stage-create action already has a local reservation"));
        }
        pending.insert(key, id);
        Ok(())
    }

    /// Caller takes the global state lock before the pending-action map, like apply_client.
    fn cancel_stage_create(&self, key: &ExtentActionKey, id: StageId) {
        let mut state = self.global_lock.write();
        self.pending_stage_creates.lock().expect("pending stage creates").remove(key);
        if !state.stage_table.is_live(id) {
            release_stage_id(&mut state.stage_table, id);
        }
    }

    fn submit_stage_create_action(
        self: &Arc<Self>,
        process: Arc<Process>,
        action: raft::Action,
        id: StageId,
        disks: Vec<(EnId, DiskId)>,
    ) {
        let key = extent_action_key(&action);
        if let Err(error) = self.remember_stage_create(&action, id) {
            self.release_stage_id(id);
            self.finish_stage_create(id, false);
            common::logn!("SN stage-create reservation failed", "stage {}, error {}", id, error);
            return;
        }
        let sn = Arc::clone(self);
        let workers = process.worker_queue();
        self.common.queue_client_async(action, move |proposal| match proposal {
            Ok(index) => {
                let callback_sn = Arc::clone(&sn);
                sn.common.when_applied(index, move |result| {
                    workers.run(move || match result {
                        Ok(()) => callback_sn.request_stage_create(process, id, disks),
                        Err(error) => {
                            callback_sn.cancel_stage_create(&key, id);
                            callback_sn.finish_stage_create(id, false);
                            common::logn!(
                                "SN stage-create Raft action failed",
                                "stage {}, error {}",
                                id,
                                error
                            );
                        }
                    });
                })
            }
            Err(error) => workers.run(move || {
                sn.cancel_stage_create(&key, id);
                sn.finish_stage_create(id, false);
                common::logn!(
                    "SN stage-create Raft proposal failed",
                    "stage {}, error {}",
                    id,
                    error
                );
            }),
        });
    }

    fn request_stage_create(
        self: &Arc<Self>,
        process: Arc<Process>,
        id: StageId,
        disks: Vec<(EnId, DiskId)>,
    ) {
        let Some((primary, _)) = disks.first().copied() else {
            self.finish_stage_create(id, false);
            return;
        };
        let identity = format!("EN{primary}");
        let request = en_stage_create_request(self.mine, id, &disks);
        let sn = Arc::clone(self);
        if let Err(error) = process.ask(&identity, &request, move |response| {
            let succeeded = response.status == Status::Ok;
            sn.finish_stage_create(id, succeeded);
            if !succeeded {
                common::logn!(
                    "SN stage-create request failed",
                    "stage {}, primary {}, status {}",
                    id,
                    primary,
                    response.status
                );
            }
        }) {
            self.finish_stage_create(id, false);
            common::logn!(
                "SN could not send stage-create request",
                "stage {}, primary {}, error {}",
                id,
                primary,
                error
            );
        }
    }

    fn finish_stage_create(&self, id: StageId, succeeded: bool) {
        let state = self.global_lock.read();
        let became_ready =
            state.stage_table.get(id.get() as usize).filter(|stage| stage.id == id).is_some_and(
                |stage| {
                    let was_ready = stage.ready.swap(succeeded, Ordering::AcqRel);
                    succeeded && !was_ready
                },
            );
        drop(state);
        if became_ready {
            common::logi!("SN staging area ready", "stage {}", id);
        }
        let mut planner = self.stage_planner.lock().expect("SN stage planner");
        planner.in_flight.remove(&id);
    }

    fn drive_stage_creates(self: &Arc<Self>, process: &Arc<Process>) {
        if !self.is_primary() {
            return;
        }
        let _serial = self.deleting.lock().expect("SN mutation");
        let max_outstanding = self.config.max_outstanding_stage_creates as usize;

        let (existing, new_count) = {
            let state = self.global_lock.read();
            let disk_count = state.disk_roster.len();
            let stage_ids = state.stage_table.live_ids();
            let mut planner = self.stage_planner.lock().expect("SN stage planner");
            let new_in_flight =
                planner.in_flight.iter().filter(|id| !stage_ids.contains(id)).count();
            let target = target_stage_count(
                f64::from_bits(self.stage_average_creations.load(Ordering::Acquire)),
                stage_ids.len().saturating_add(new_in_flight),
                disk_count,
                self.config.sync_loop_interval_sec,
                self.config.max_stage_extents_per_second,
                self.config.min_stage_extents_per_second,
            );
            let mut room = max_outstanding.saturating_sub(planner.in_flight.len());
            let mut existing = Vec::new();
            for id in stage_ids.iter().take(target).copied() {
                if room == 0 {
                    break;
                }
                let stage = state.stage_table.get(id.get() as usize).expect("live stage slot");
                if stage.ready.load(Ordering::Acquire) || !planner.in_flight.insert(id) {
                    continue;
                }
                let members = stage
                    .member_disks()
                    .iter()
                    .map(|disk| state.disk_roster[disk.get() as usize])
                    .collect();
                existing.push((id, members));
                room -= 1;
            }
            let new_count = room.min(target.saturating_sub(stage_ids.len() + new_in_flight));
            (existing, new_count)
        };

        for (id, members) in existing {
            self.request_stage_create(Arc::clone(process), id, members);
        }

        for _ in 0..new_count {
            let disks = match self.pick_available_disks(process.cluster.stages.units) {
                Ok(disks) => disks,
                Err(error) => {
                    common::logn!("SN could not place a staging area", "{}", error);
                    break;
                }
            };
            let members: Vec<_> = {
                let state = self.global_lock.read();
                disks.iter().map(|disk| state.disk_roster[disk.get() as usize]).collect()
            };
            let id = {
                let state = self.global_lock.read();
                match state.stage_table.alloc_id() {
                    Ok(id) => id,
                    Err(error) => {
                        common::logn!("SN staging area table is full", "{}", error);
                        break;
                    }
                }
            };
            self.stage_planner.lock().expect("SN stage planner").in_flight.insert(id);
            let action = match sn_action(
                Op::SnCreateStage,
                &StageCreateCmd { id, disks: members.clone() },
            ) {
                Ok(action) => action,
                Err(error) => {
                    self.release_stage_id(id);
                    self.finish_stage_create(id, false);
                    common::logn!(
                        "SN stage-create encoding failed",
                        "stage {}, error {}",
                        id,
                        error
                    );
                    continue;
                }
            };
            self.submit_stage_create_action(Arc::clone(process), action, id, members);
        }
    }

    fn remember_ext(&self, action: &raft::Action, ids: PendingSlots) -> Result<()> {
        let key = extent_action_key(action);
        let mut pending =
            self.pending_extents.lock().map_err(|_| Error::new("pending extent lock poisoned"))?;
        if pending.contains_key(&key) {
            return Err(Error::new("extent action already has a local reservation"));
        }
        pending.insert(key, ids);
        Ok(())
    }

    /// Caller holds the global write lock before taking the pending map lock,
    /// matching Raft apply's lock order.
    fn cancel_ext_action(&self, key: &ExtentActionKey) {
        let mut state = self.global_lock.write();
        let id = self.pending_extents.lock().expect("pending extents").remove(key);
        if let Some(ids) = id {
            release_extent_id(&mut state.extent_table, ids.extent);
        }
    }

    fn release_extent_id(&self, id: ExtentId) {
        let mut state = self.global_lock.write();
        release_extent_id(&mut state.extent_table, id);
    }

    fn release_stage_id(&self, id: StageId) {
        let mut state = self.global_lock.write();
        release_stage_id(&mut state.stage_table, id);
    }

    fn commit_ext_action(&self, action: raft::Action, ids: PendingSlots) -> Result<u64> {
        let key = extent_action_key(&action);
        if let Err(error) = self.remember_ext(&action, ids) {
            self.release_extent_id(ids.extent);
            return Err(error);
        }
        let ticket = match self.queue_action(action) {
            Ok(ticket) => ticket,
            Err(error) => {
                self.cancel_ext_action(&key);
                return Err(error);
            }
        };
        let index = match ticket.wait() {
            Ok(index) => index,
            Err(error) => {
                self.cancel_ext_action(&key);
                return Err(error);
            }
        };
        // Once proposed, the action may still apply after a wait error, so keep
        // its slot reserved until apply consumes or rejects the exact action.
        self.wait_applied(index)?;
        Ok(index)
    }

    fn submit_ext_action(
        self: &Arc<Self>,
        workers: server::WorkerQueue,
        action: raft::Action,
        ids: PendingSlots,
        done: impl FnOnce(Result<()>) + Send + 'static,
    ) {
        let key = extent_action_key(&action);
        if let Err(error) = self.remember_ext(&action, ids) {
            self.release_extent_id(ids.extent);
            workers.run(move || done(Err(error)));
            return;
        }
        let sn = Arc::clone(self);
        self.common.queue_client_async(action, move |proposal| match proposal {
            Ok(index) => sn.common.when_applied(index, move |result| {
                workers.run(move || done(result));
            }),
            Err(error) => {
                workers.run(move || {
                    sn.cancel_ext_action(&key);
                    done(Err(error));
                });
            }
        });
    }

    fn start_gc(self: &Arc<Self>) -> Result<()> {
        let mut slot = self.gc_thread.lock().expect("GC thread");
        if slot.is_some() {
            return Err(Error::new("SN GC thread is already running"));
        }
        self.gc_stop.store(false, Ordering::Release);
        let sn = Arc::downgrade(self);
        let worker = thread::Builder::new()
            .name("sn-gc".into())
            .spawn(move || {
                let mut checked_second = 0;
                loop {
                    let Some(sn) = sn.upgrade() else { break };
                    if sn.gc_stop.load(Ordering::Acquire) {
                        break;
                    }
                    {
                        let state = sn.global_lock.read();
                        state.extent_table.reclaim_ready();
                        state.stage_table.reclaim_ready();
                    }
                    let now_second = TimeSec::now().number();
                    if now_second > checked_second {
                        let state = sn.global_lock.write();
                        state.extent_table.advance(now_second);
                        state.stage_table.advance(now_second);
                        checked_second = now_second;
                    }
                    thread::sleep(Duration::from_millis(10));
                    if sn.gc_stop.load(Ordering::Acquire) {
                        break;
                    }
                    thread::sleep(Duration::from_millis(10));
                }
            })
            .map_err(|error| Error::new(format!("starting SN GC thread: {error}")))?;
        *slot = Some(worker);
        Ok(())
    }

    fn stop_gc(&self) -> Result<()> {
        self.gc_stop.store(true, Ordering::Release);
        let worker = self.gc_thread.lock().expect("GC thread").take();
        if let Some(worker) = worker {
            worker.thread().unpark();
            worker.join().map_err(|_| Error::new("SN GC thread panicked"))?;
        }
        Ok(())
    }

    fn start_sync(self: &Arc<Self>, process: Arc<Process>) -> Result<()> {
        let mut slot = self.sync_thread.lock().expect("SN sync thread");
        if slot.is_some() {
            return Err(Error::new("SN sync thread is already running"));
        }
        self.sync_stop.store(false, Ordering::Release);
        let sn = Arc::downgrade(self);
        let interval = Duration::from_secs(self.config.sync_loop_interval_sec);
        let worker = thread::Builder::new()
            .name("sn-sync".into())
            .spawn(move || {
                if let Some(service) = sn.upgrade() {
                    if service.sync_stop.load(Ordering::Acquire) {
                        return;
                    }
                    service.sync_tick(&process);
                } else {
                    return;
                }
                'worker: loop {
                    let Some(service) = sn.upgrade() else { break };
                    if service.sync_stop.load(Ordering::Acquire) {
                        break;
                    }
                    let started = Instant::now();
                    loop {
                        if service.sync_stop.load(Ordering::Acquire) {
                            break 'worker;
                        }
                        let remaining = interval.saturating_sub(started.elapsed());
                        if remaining.is_zero() {
                            break;
                        }
                        thread::park_timeout(remaining);
                    }
                    service.sync_tick(&process);
                }
            })
            .map_err(|error| Error::new(format!("starting SN sync thread: {error}")))?;
        *slot = Some(worker);
        Ok(())
    }

    fn stop_sync(&self) -> Result<()> {
        self.sync_stop.store(true, Ordering::Release);
        let worker = self.sync_thread.lock().expect("SN sync thread").take();
        if let Some(worker) = worker {
            worker.thread().unpark();
            worker.join().map_err(|_| Error::new("SN sync thread panicked"))?;
        }
        Ok(())
    }

    fn delete_expired_stages(&self, now: TimeSec) {
        if !self.is_primary() {
            return;
        }
        let older_than =
            TimeSec::new(now.number().saturating_sub(self.config.stage_deletion_delay));
        // Extent creation and expiry share this mutex so a just-selected empty
        // Stage cannot be removed between choosing it and proposing its extent.
        let _serial = self.deleting.lock().expect("SN mutation");
        let ids = {
            let state = self.global_lock.read();
            let in_flight = self.stage_planner.lock().expect("SN stage planner").in_flight.clone();
            state
                .stage_table
                .expired_ids(older_than)
                .into_iter()
                .filter(|id| !in_flight.contains(id))
                .take(256)
                .collect::<Vec<_>>()
        };
        if ids.is_empty() {
            return;
        }
        let count = ids.len();
        let action = match sn_action(Op::SnDeleteStages, &DeleteStagesCmd { ids, older_than }) {
            Ok(action) => action,
            Err(error) => {
                common::logn!("SN staging area deletion encoding failed", "{}", error);
                return;
            }
        };
        if let Err(error) = self.commit_action(action) {
            common::logn!("SN staging area deletion failed", "count {}, error {}", count, error);
        }
    }

    fn sync_tick(self: &Arc<Self>, process: &Arc<Process>) {
        let now = Instant::now();
        let now_sec = TimeSec::now();
        let disk_interval = Duration::from_secs(self.config.en_disk_sync_interval_sec);

        let average_creations = {
            let mut planner = self.stage_planner.lock().expect("SN stage planner");
            planner.creations.update(
                self.config.sync_loop_interval_sec,
                self.config.extent_rate_decay_interval_sec,
            );
            planner.creations.average_creations
        };
        self.stage_average_creations.store(average_creations.to_bits(), Ordering::Release);

        let cleanup_interval = self.config.stage_deletion_delay.min(60).max(1);
        let last_cleanup = self.last_stage_cleanup.load(Ordering::Acquire);
        if self.is_primary()
            && now_sec.number().saturating_sub(last_cleanup) >= cleanup_interval
            && self
                .last_stage_cleanup
                .compare_exchange(
                    last_cleanup,
                    now_sec.number(),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
        {
            self.delete_expired_stages(now_sec);
        }

        self.drive_stage_creates(process);

        let assigned_ens: Vec<_> = process
            .assigned_of_kind(ServiceKind::En)
            .into_iter()
            .filter_map(|identity| {
                let entry = process.cluster.service(&identity)?;
                (entry.kind == ServiceKind::En).then_some((identity, EnId::new(entry.number())))
            })
            .collect();
        let has_assigned_en = !assigned_ens.is_empty();
        for (identity, en) in &assigned_ens {
            let en = *en;
            let plan = {
                let state = self.global_lock.read();
                if self.config.send_en_instance_sync {
                    plan_en_instance_sync(
                        state.ens.get(&en),
                        now_sec,
                        self.config.en_extent_sync_max_instances as usize,
                    )
                } else {
                    EnInstanceSyncPlan::None
                }
            };
            let request_kind = {
                let mut states = self.en_sync.lock().expect("SN EN sync state");
                let sync_state = states.entry(en).or_default();
                if sync_state.sync_in_flight {
                    None
                } else if sync_state
                    .last_disk_sync
                    .map_or(true, |last| now.duration_since(last) >= disk_interval)
                {
                    sync_state.sync_in_flight = true;
                    sync_state.last_disk_sync = Some(now);
                    Some(EnSyncKind::Disks)
                } else if !matches!(&plan, EnInstanceSyncPlan::None) {
                    sync_state.sync_in_flight = true;
                    Some(match &plan {
                        EnInstanceSyncPlan::Sync(kind, _) => *kind,
                        EnInstanceSyncPlan::None => unreachable!(),
                    })
                } else {
                    None
                }
            };

            match request_kind {
                Some(EnSyncKind::Disks) => self.send_en_sync(process, identity, en),
                Some(_) => match plan {
                    EnInstanceSyncPlan::Sync(kind, disks) => {
                        self.send_instance_sync(process, identity, en, kind, disks);
                    }
                    EnInstanceSyncPlan::None => self.finish_en_sync(en),
                },
                None => {}
            }
        }

        self.maybe_log_initial_en_disk_sync(&assigned_ens);

        let build_interval = u64::from(self.config.en_disk_sync_interval_sec);
        let due = {
            let state = self.global_lock.read();
            let inventory_known = !has_assigned_en || !state.ens.is_empty();
            inventory_known
                && state.disk_usage_built_at.map_or(true, |last| {
                    now_sec.number().saturating_sub(last.number()) >= build_interval
                })
        };
        if due
            && self
                .disk_usage_build_in_flight
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            let action = match sn_action(
                Op::SnBuildDiskUsage,
                &BuildDiskUsageCmd {
                    capped_free_space_bits: self.config.capped_free_space.to_bits(),
                    subtract_fraction_average_free_bits: self
                        .config
                        .subtract_fraction_average_free
                        .to_bits(),
                    placement_slack_bits: self.config.placement_slack.to_bits(),
                    initial_instances: process.cluster.extents.instances as u64,
                },
            ) {
                Ok(action) => action,
                Err(error) => {
                    common::logn!("SN disk usage build encoding failed", "{}", error);
                    self.disk_usage_build_in_flight.store(false, Ordering::Release);
                    return;
                }
            };
            let sn = Arc::downgrade(self);
            self.submit_action(process.worker_queue(), action, move |result| {
                if let Err(error) = result {
                    common::logn!("SN disk usage build failed", "{}", error);
                }
                if let Some(sn) = sn.upgrade() {
                    sn.disk_usage_build_in_flight.store(false, Ordering::Release);
                }
            });
        }
    }

    fn send_en_sync(self: &Arc<Self>, process: &Process, identity: &str, en: EnId) {
        let request = Req::new(Op::EnSyncDisks).number(self.mine.number());
        let sent_at = TimeSec::now();
        let sent_scn = match common::scn::current() {
            Ok(scn) => scn,
            Err(error) => {
                common::logn!(
                    "SN could not read SCN for EN disk sync",
                    "EN {}, error {}",
                    en,
                    error
                );
                self.finish_en_sync(en);
                return;
            }
        };
        let sn = Arc::downgrade(self);
        let workers = process.worker_queue();
        if process
            .ask(identity, &request, move |response| {
                if let Some(sn) = sn.upgrade() {
                    sn.receive_en_disk_sync(en, sent_at, sent_scn, response, workers);
                }
            })
            .is_err()
        {
            self.finish_en_sync(en);
        }
    }

    fn send_instance_sync(
        self: &Arc<Self>,
        process: &Process,
        identity: &str,
        en: EnId,
        kind: EnSyncKind,
        disks: Vec<EnInstanceSyncDisk>,
    ) {
        let sent_at = TimeSec::now();
        let sent_scn = match common::scn::current() {
            Ok(scn) => scn,
            Err(error) => {
                common::logn!(
                    "SN could not read SCN for EN instance sync",
                    "EN {}, error {}",
                    en,
                    error
                );
                self.finish_en_sync(en);
                return;
            }
        };
        let request = en_instance_sync_request(
            self.mine,
            kind,
            self.config.en_extent_sync_max_instances,
            sent_at,
            sent_scn,
            &disks,
        );
        let requested = disks;
        let sn = Arc::downgrade(self);
        let workers = process.worker_queue();
        if process
            .ask(identity, &request, move |response| {
                if let Some(sn) = sn.upgrade() {
                    sn.receive_instance_sync(
                        en, kind, sent_at, sent_scn, requested, response, workers,
                    );
                }
            })
            .is_err()
        {
            self.finish_en_sync(en);
        }
    }

    fn receive_en_disk_sync(
        self: &Arc<Self>,
        en: EnId,
        sent_at: TimeSec,
        sent_scn: Scn,
        response: Resp,
        workers: server::WorkerQueue,
    ) {
        let command = match read_en_disk_sync_response(en, sent_at, sent_scn, response) {
            Ok(command) => command,
            Err(error) => {
                self.finish_en_sync(en);
                common::logn!("SN EN disk sync response rejected", "EN {}, error {}", en, error);
                return;
            }
        };
        let action = match sn_action(Op::SnEnDiskSync, &command) {
            Ok(action) => action,
            Err(error) => {
                self.finish_en_sync(en);
                common::logn!(
                    "SN EN disk sync action encoding failed",
                    "EN {}, error {}",
                    en,
                    error
                );
                return;
            }
        };
        let sn = Arc::downgrade(self);
        self.submit_action(workers, action, move |result| {
            let succeeded = result.is_ok();
            if let Err(error) = result {
                common::logn!("SN EN disk sync Raft update failed", "EN {}, error {}", en, error);
            }
            if let Some(sn) = sn.upgrade() {
                if succeeded {
                    let mut states = sn.en_sync.lock().expect("SN EN sync state");
                    states.entry(en).or_default().initial_disk_sync_complete = true;
                }
                sn.finish_en_sync(en);
            }
        });
    }

    fn receive_instance_sync(
        self: &Arc<Self>,
        en: EnId,
        kind: EnSyncKind,
        sent_at: TimeSec,
        sync_scn: Scn,
        requested: Vec<EnInstanceSyncDisk>,
        response: Resp,
        workers: server::WorkerQueue,
    ) {
        let result =
            match read_en_instance_sync_response(kind, &requested, sent_at, sync_scn, response) {
                Ok(result) => result,
                Err(error) => {
                    self.finish_en_sync(en);
                    common::logn!(
                        "SN EN instance sync response rejected",
                        "EN {}, error {}",
                        en,
                        error
                    );
                    return;
                }
            };
        let has_reserved_extent = {
            let state = self.global_lock.read();
            result.extents.iter().any(|row| {
                !state.extent_table.is_live(row.id)
                    && state.extent_table.is_reserved(row.id)
                    && !result
                        .mismatches
                        .iter()
                        .any(|mismatch| mismatch.disk == row.disk && mismatch.id == row.id)
            })
        };
        if has_reserved_extent {
            // Leave the sync cursor untouched. The EN may have journaled the
            // append while the corresponding SnOpen action is still in flight;
            // retry after that action either publishes or releases the ID.
            self.finish_en_sync(en);
            return;
        }
        if result.completed.is_empty()
            && result.cold_sync_required.is_empty()
            && result.partial.is_none()
            && result.extents.is_empty()
            && result.mismatches.is_empty()
        {
            self.finish_en_sync(en);
            return;
        }
        let next_warm_sync = Some(after_seconds(sent_at, self.config.en_warm_sync_interval_sec));
        let next_cold_sync = if kind == EnSyncKind::Cold {
            Some(after_seconds(sent_at, self.config.en_cold_sync_interval_sec))
        } else {
            None
        };
        let action = match sn_action(
            Op::SnEnInstanceSync,
            &EnInstanceSyncCmd {
                en,
                kind,
                sync_time: sent_at,
                sync_scn,
                next_warm_sync,
                next_cold_sync,
                disks: result.completed,
                cold_sync_required: result.cold_sync_required,
                requested: result.requested,
                statuses: result.statuses,
                partial: result.partial,
                extents: result.extents,
                mismatches: result.mismatches,
            },
        ) {
            Ok(action) => action,
            Err(error) => {
                self.finish_en_sync(en);
                common::logn!(
                    "SN EN instance-sync action encoding failed",
                    "EN {}, error {}",
                    en,
                    error
                );
                return;
            }
        };
        let sn = Arc::downgrade(self);
        self.submit_action(workers, action, move |result| {
            if let Err(error) = result {
                common::logn!(
                    "SN EN instance-sync Raft update failed",
                    "EN {}, error {}",
                    en,
                    error
                );
            }
            if let Some(sn) = sn.upgrade() {
                sn.finish_en_sync(en);
            }
        });
    }

    fn finish_en_sync(&self, en: EnId) {
        let mut states = self.en_sync.lock().expect("SN EN sync state");
        let state = states.entry(en).or_default();
        state.sync_in_flight = false;
    }

    fn maybe_log_initial_en_disk_sync(&self, assigned_ens: &[(String, EnId)]) {
        if assigned_ens.is_empty() || self.initial_en_disk_sync_logged.load(Ordering::Acquire) {
            return;
        }
        let complete = {
            let states = self.en_sync.lock().expect("SN EN sync state");
            assigned_ens
                .iter()
                .all(|(_, en)| states.get(en).is_some_and(|state| state.initial_disk_sync_complete))
        };
        if complete
            && self
                .initial_en_disk_sync_logged
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            common::logi!("SN initial EN disk sync complete", "ENs {}", assigned_ens.len());
        }
    }

    fn pick_available_disks(&self, want: usize) -> Result<Vec<SnDiskId>> {
        let state = self.global_lock.read();
        pick_from_disk_usage_with_domains(
            &state.disk_usage,
            state.disk_usage_available_disks,
            &state.failure_domains,
            &state.disk_ids,
            want,
            state.initial_placement_level,
            self.config.placement_retries,
            random_below,
        )
    }

    fn delete_stream_async(self: &Arc<Self>, process: &Arc<Process>, request: &Req, done: Respond) {
        let deletion =
            match Delete::of_with_limit(request, process.cluster.max_soft_delete_retention_secs) {
                Ok(deletion) => deletion,
                Err(error) => return done.send(bad(error)),
            };
        let Target::Stream(name) = deletion.target else {
            return done.send(bad("expected a stream"));
        };
        let waiter = DeleteWaiter { process: Arc::clone(process), deletion, done };
        let first = {
            let mut queue = self.delete_queue.lock().expect("delete queue");
            if queue.active.insert(name) {
                true
            } else {
                queue.waiting.entry(name).or_default().push_back(waiter.clone());
                false
            }
        };
        if first {
            self.run_delete(name, waiter);
        }
    }

    fn run_delete(self: &Arc<Self>, name: StreamName, waiter: DeleteWaiter) {
        let DeleteWaiter { process, deletion, done } = waiter;
        let now = TimeSec::now();
        {
            let state = self.global_lock.read();
            if state.retired_streams.contains(&name) {
                return self.finish_delete_job(name, done, Resp::ok());
            }
            let Some(stream) = state.stream_map.get(&name) else {
                return self.finish_delete_job(
                    name,
                    done,
                    Resp::error(Status::NotFound, "no stream"),
                );
            };
            if stream.deletion.retired() {
                return self.finish_delete_job(name, done, Resp::ok());
            }
            if let Err(error) = check_delete(&state, name, deletion.retention, deletion.hard, now) {
                return self.finish_delete_job(name, done, bad(error));
            }
        }

        let cmd = DeleteCmd {
            name,
            retention: deletion.retention.map(TimeIntSec64::get),
            hard: deletion.hard,
            now,
            maximum: process.cluster.max_soft_delete_retention_secs.get(),
        };
        let action = match sn_action(Op::SnDelete, &cmd) {
            Ok(action) => action,
            Err(error) => {
                return self.finish_delete_job(
                    name,
                    done,
                    Resp::error(Status::Internal, error.to_string()),
                );
            }
        };
        let sn = Arc::clone(self);
        let workers = process.worker_queue();
        self.submit_action(workers, action, move |applied| {
            if let Err(error) = applied {
                return sn.finish_delete_job(
                    name,
                    done,
                    Resp::error(Status::Internal, error.to_string()),
                );
            }
            sn.finish_delete_job(name, done, Resp::ok());
        });
    }

    fn finish_delete_job(self: &Arc<Self>, name: StreamName, done: Respond, answer: Resp) {
        done.send(answer);
        let next = {
            let mut queue = self.delete_queue.lock().expect("delete queue");
            let next = queue.waiting.get_mut(&name).and_then(VecDeque::pop_front);
            if queue.waiting.get(&name).is_some_and(VecDeque::is_empty) {
                queue.waiting.remove(&name);
            }
            if next.is_none() {
                queue.active.remove(&name);
            }
            next
        };
        if let Some(next) = next {
            self.run_delete(name, next);
        }
    }

    fn delete_stream(&self, process: &Process, request: &Req) -> Resp {
        let deletion =
            Delete::of_with_limit(request, process.cluster.max_soft_delete_retention_secs)
                .map_err(bad);
        let deletion = match deletion {
            Ok(deletion) => deletion,
            Err(error) => return error,
        };
        let Target::Stream(name) = deletion.target else {
            return bad("expected a stream");
        };
        let _serial = self.deleting.lock().expect("deletion");
        let now = TimeSec::now();
        {
            let state = self.global_lock.read();
            if state.retired_streams.contains(&name) {
                return Resp::ok();
            }
            let Some(stream) = state.stream_map.get(&name) else {
                return Resp::error(Status::NotFound, "no stream");
            };
            if stream.deletion.retired() {
                return Resp::ok();
            }
            if let Err(error) = check_delete(&state, name, deletion.retention, deletion.hard, now) {
                return bad(error);
            }
        }

        let cmd = DeleteCmd {
            name,
            retention: deletion.retention.map(TimeIntSec64::get),
            hard: deletion.hard,
            now,
            maximum: process.cluster.max_soft_delete_retention_secs.get(),
        };
        let action = match sn_action(Op::SnDelete, &cmd) {
            Ok(action) => action,
            Err(error) => return Resp::error(Status::Internal, error.to_string()),
        };
        match self.commit_action(action) {
            Ok(_) => {}
            Err(error) => return Resp::error(Status::Internal, error.to_string()),
        }
        Resp::ok()
    }

    fn learn_action_disks(&self, state: &mut SNState, action: &raft::Action) -> Result<()> {
        let mut names = Vec::new();
        match action.op {
            Op::SnOpen => {
                let command: OpenCmd = raft::codec::decode(&action.fields)?;
                names.extend(command.extent.disks);
            }
            Op::SnCreateStage => {
                let command: StageCreateCmd = raft::codec::decode(&action.fields)?;
                names.extend(command.disks);
            }
            Op::SnSeal => {
                let command: SealCmd = raft::codec::decode(&action.fields)?;
                if let Some(next) = command.next {
                    names.extend(next.disks);
                }
            }
            Op::SnEnDiskSync => {
                let command: EnDiskSyncCmd = raft::codec::decode(&action.fields)?;
                names.extend(command.disks.into_iter().map(|disk| (command.en, disk.disk)));
            }
            _ => return Ok(()),
        }

        for name in names {
            let id = SnEnDiskId::new(name.0, name.1);
            if state.disk_ids.contains_key(&id) {
                continue;
            }
            let at = if let Some(at) =
                state.disk_roster.iter().position(|&candidate| candidate == name)
            {
                at
            } else {
                let at = state.disk_roster.len();
                state.disk_roster.push(name);
                at
            };
            let index = u32::try_from(at)
                .ok()
                .filter(|index| *index != u32::MAX)
                .ok_or_else(|| Error::new("SN disk roster exceeds its index limit"))?;
            state.disk_ids.insert(id, SnDiskId::new(index));
        }
        Ok(())
    }

    fn extent_ref(&self, extent: ExtentData) -> Result<ExtentRef> {
        let state = self.global_lock.read();
        ExtentRef::from_data(extent, &state.disk_roster)
    }

    fn desired_stage_count(&self, total_stages: usize, available_disks: usize) -> usize {
        let average = f64::from_bits(self.stage_average_creations.load(Ordering::Acquire));
        target_stage_count(
            average,
            total_stages,
            available_disks,
            self.config.sync_loop_interval_sec,
            self.config.max_stage_extents_per_second,
            self.config.min_stage_extents_per_second,
        )
    }

    fn pick_ready_stage(
        &self,
        state: &SNState,
        disk_count: usize,
    ) -> Result<(StageId, [SnDiskId; STAGE_INSTANCES], usize)> {
        let target = target_stage_count(
            f64::from_bits(self.stage_average_creations.load(Ordering::Acquire)),
            state.stage_table.live_count(),
            disk_count,
            self.config.sync_loop_interval_sec,
            self.config.max_stage_extents_per_second,
            self.config.min_stage_extents_per_second,
        );
        // Start within the low-id active prefix. If that slot is a hole or its
        // EN has not acknowledged creation, probe successive array slots.
        let table_len = state.stage_table.len();
        let start_limit = target.min(table_len);
        if start_limit == 0 {
            return Err(Error::new("SN has no ready staging area; stage creation is in progress"));
        }
        let attempts = (self.config.placement_retries as usize + 1).min(table_len);
        let start = self.stage_cursor.fetch_add(1, Ordering::Relaxed) % start_limit;
        for offset in 0..attempts {
            let slot = (start + offset) % table_len;
            let stage_id = StageId::new(slot as u32);
            let Some(stage) = state
                .stage_table
                .get(slot)
                .filter(|stage| stage.id == stage_id && stage.ready.load(Ordering::Acquire))
            else {
                continue;
            };
            return Ok((stage_id, stage.disks, usize::from(stage.member_count)));
        }
        Err(Error::new("SN found no ready staging area within the retry limit"))
    }

    fn reserve_new_staged_extent(&self) -> Result<(ExtentData, PendingSlots)> {
        let now = TimeSec::now();
        let (id, stage, disks, member_count) = {
            let state = self.global_lock.read();
            let disk_count = state.disk_roster.len();
            if disk_count == 0 {
                return Err(Error::new("SN has no EN disks for a staging area"));
            }
            let (stage, disks, member_count) = self.pick_ready_stage(&state, disk_count)?;
            let id = state
                .extent_table
                .alloc_id()
                .map_err(|error| Error::new(format!("SN extent table is full: {error}")))?;
            (id, stage, disks, member_count)
        };
        let disks = disks[..member_count].to_vec();
        let extent = ExtentData {
            deletion: Flags::live(),
            sealed: false,
            logical: ELoff::ZERO,
            compressed: ECoff::ZERO,
            id,
            stage,
            records: ERoff::ZERO,
            created: now,
            instance_flags: initial_instance_flags(&disks),
            disks,
        };
        Ok((extent, PendingSlots { extent: id }))
    }

    fn extent_data_args(&self, extent: &ExtentData, first: SRoff) -> Vec<Arg> {
        let state = self.global_lock.read();
        Self::extent_data_args_with_roster(extent, first, &state.disk_roster)
    }

    fn extent_data_args_with_roster(
        extent: &ExtentData,
        first: SRoff,
        disk_roster: &[(EnId, DiskId)],
    ) -> Vec<Arg> {
        Self::extent_fields_args(
            disk_roster,
            extent.id,
            extent.stage,
            extent.created,
            extent.records,
            &extent.disks,
            first,
        )
    }

    fn extent_fields_args(
        disk_roster: &[(EnId, DiskId)],
        id: ExtentId,
        stage: StageId,
        created: TimeSec,
        records: ERoff,
        extent_disks: &[SnDiskId],
        first: SRoff,
    ) -> Vec<Arg> {
        let mut payload = StructWriter::new();
        payload.extent_id(id);
        payload.stage_id(stage);
        payload.time_sec(created);
        payload.sroff(first);
        payload.eroff(records);
        payload.number_u32(extent_disks.len() as u32);
        for sn_disk in extent_disks {
            let (en, disk) = disk_roster[sn_disk.get() as usize];
            payload.en_id(en);
            payload.disk_id(disk);
        }
        vec![payload.finish(Op::ExtentResp)]
    }

    fn with_runtime(
        config: SNConfig,
        per_stream: usize,
        mine: SnId,
        disks: Vec<(EnId, DiskId)>,
        path: &std::path::Path,
        runtime: RaftSettings,
    ) -> Result<SN> {
        config.validate()?;
        runtime.validate(&config.raft)?;
        let mut initial = raft::State::initial(
            runtime.ring.clone(),
            if runtime.identities.is_empty() {
                Default::default()
            } else {
                runtime.members.clone()
            },
            runtime.identities.clone(),
        )?;
        initial.ignore_ring_identity = runtime.ignore_ring_identity;
        let mut journal = raft::journal::Journal::open_with_reader(
            path,
            initial,
            3,
            &runtime.name,
            checkpoint::read_raft,
        )?;
        let snapshot_path = journal.checkpoint_path();
        let snapshot_index = journal.state.snapshot.index;
        let snapshot_sequence = journal.checkpoint_sequence();
        let has_sn_ckpt = snapshot_path.exists() && checkpoint::is_sn_ckpt(&snapshot_path)?;
        let workers = config.raft.checkpoint_workers;
        let restored = match checkpoint::read_state_with_workers(
            &snapshot_path,
            config.max_extents,
            workers,
            config.repair_checkpoint_indexes,
        ) {
            Ok(saved) => Some(saved),
            Err(_) if snapshot_index == 0 && snapshot_sequence == 0 && !has_sn_ckpt => {
                let empty = SNState::new(config.max_extents)?;
                let (base, _, _, _) = raft::journal::read_checkpoint(
                    &snapshot_path,
                    snapshot_index,
                    &runtime.ring,
                    runtime.ignore_ring_identity,
                )?;
                let status = raft::checkpoint::RaftStatus::capture(&base, &base.snapshot)?;
                let second = TimeSec::now().number();
                let bytes = checkpoint::write_bootstrap(
                    &snapshot_path,
                    &status,
                    &empty,
                    &disks,
                    snapshot_sequence,
                    second,
                    workers,
                )?;
                journal.set_boot_ckpt(second, bytes)?;
                Some(checkpoint::read_state_with_workers(
                    &snapshot_path,
                    config.max_extents,
                    workers,
                    config.repair_checkpoint_indexes,
                )?)
            }
            Err(error) => return Err(error),
        };
        let generation = journal.state.generation;
        if restored.as_ref().is_some_and(|saved| saved.index != snapshot_index) {
            return Err(Error::new("SN application checkpoint boundary mismatch"));
        }
        let id =
            journal.state.membership().slot(&journal.identity.current).unwrap_or(raft::UNASSIGNED);
        let mut node = raft::Node::new_with_log2(id, journal, config.raft.log2_entries)?;
        node.merge_history_scn()?;
        node.identity = Some(node.journal.identity.current.clone());
        node.lease = raft::lease::Lease::configured(&config.raft);
        if node.state().membership().members().len() == 1
            && node.state().membership().members().contains(&id)
        {
            node.campaign()?;
        }
        let options = raft::runtime::Options {
            raft: config.raft.clone(),
            snapshot_min_log_bytes: 1024 * 1024,
            snapshot_interval_secs: 24 * 60 * 60,
            allow_stale_reads: config.knobs.allow_stale_reads,
        };
        let (mut state, saved_disks) = match restored {
            Some(saved) => (saved.state, Some(saved.disks)),
            None => (SNState::new(config.max_extents)?, None),
        };
        let has_saved_disks = saved_disks.is_some();
        state.disk_roster = saved_disks.unwrap_or(disks);
        state.disk_ids = HashMap::with_capacity(state.disk_roster.len());
        for (at, &(en, disk)) in state.disk_roster.iter().enumerate() {
            let index = u32::try_from(at)
                .ok()
                .filter(|index| *index != u32::MAX)
                .ok_or_else(|| Error::new("SN disk roster exceeds its index limit"))?;
            if state.disk_ids.insert(SnEnDiskId::new(en, disk), SnDiskId::new(index)).is_some() {
                return Err(Error::new("SN disk roster contains a duplicate disk"));
            }
        }
        let common = raft::runtime::Runtime::with_state(runtime, node, options, state);
        if has_saved_disks {
            *common.execution.lock().map_err(|_| Error::new("SN execution cursor poisoned"))? =
                raft::execution::Cursor::new(generation, snapshot_index);
            common.application_generation.store(generation, Ordering::SeqCst);
            common.publish_applied(snapshot_index);
        }
        let sn = SN {
            common,
            config,
            deleting: Mutex::new(()),
            delete_queue: Mutex::new(DeleteQueue::default()),
            pending_extents: Mutex::new(HashMap::new()),
            pending_stage_creates: Mutex::new(HashMap::new()),
            stage_planner: Mutex::new(StagePlanner::default()),
            stage_average_creations: AtomicU64::new(0.0f64.to_bits()),
            stage_cursor: AtomicUsize::new(0),
            per_stream,
            mine,
            en_sync: Mutex::new(HashMap::new()),
            initial_en_disk_sync_logged: AtomicBool::new(false),
            disk_usage_build_in_flight: AtomicBool::new(false),
            last_stage_cleanup: AtomicU64::new(0),
            sync_stop: AtomicBool::new(true),
            sync_thread: Mutex::new(None),
            gc_stop: AtomicBool::new(true),
            gc_thread: Mutex::new(None),
            streams: AtomicU64::new(0),
            extents: AtomicU64::new(0),
            sealed: AtomicU64::new(0),
            sealed_streams: AtomicU64::new(0),
            #[cfg(test)]
            _test_dir: None,
        };
        {
            let state = sn.global_lock.read();
            sn.streams.store(state.streams, Ordering::Relaxed);
            sn.extents.store(state.extents, Ordering::Relaxed);
            sn.sealed.store(state.sealed, Ordering::Relaxed);
            sn.sealed_streams.store(state.sealed_streams, Ordering::Relaxed);
        }
        sn.ready.store(true, Ordering::SeqCst);
        let commit = sn.on_raft(|host, node| {
            host.refresh_application(node)?;
            Ok(node.state().commit)
        })?;
        while sn.common.applied() < commit {
            sn.execute_pending()?;
        }
        Ok(sn)
    }

    #[cfg(test)]
    fn new(
        config: SNConfig,
        per_stream: usize,
        mine: SnId,
        disks: Vec<(EnId, DiskId)>,
    ) -> Result<SN> {
        let settings = RaftSettings::testing(&config.raft);
        let directory = tempfile::tempdir()
            .map_err(|error| Error::new(format!("create SN test directory: {error}")))?;
        raft::journal::provision_test_founder(
            directory.path(),
            &settings.ring,
            &settings.name,
            settings.identities[&0].identity.clone(),
        )?;
        let test_disks = disks.clone();
        let mut sn =
            Self::with_runtime(config, per_stream, mine, disks, directory.path(), settings)?;
        let capped_free_space = sn.config.capped_free_space;
        let subtract_fraction_average_free = sn.config.subtract_fraction_average_free;
        {
            let mut state = sn.global_lock.write();
            for &(en, disk) in &test_disks {
                state.ens.entry(en).or_default().disks.insert(
                    disk,
                    EnDiskInfo::new(
                        1_000_000_000.0,
                        0.0,
                        EnDiskStatus::Ready,
                        TimeSec::now(),
                        Scn::new(0),
                    ),
                );
            }
            for en in state.ens.values_mut() {
                recompute_en_sync_due_times(en);
            }
            rebuild_disk_usage(
                &mut state,
                TimeSec::now(),
                capped_free_space,
                subtract_fraction_average_free,
                sn.config.placement_slack,
                common::testing::extents().instances,
            )?;
        }
        sn._test_dir = Some(directory);
        Ok(sn)
    }

    /// A list of full stream names. Batch object creation assigns each object its own
    /// stream identity; the request must not infer later names from a first ID and count.
    fn create(&self, request: &Req) -> Resp {
        let (mut payload, rest) =
            match structure(&request.args(), Op::CreateStream, "a create-stream request") {
                Ok(value) => value,
                Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
            };
        if !rest.is_empty() {
            return Resp::error(
                Status::BadRequest,
                "a create-stream request has trailing arguments",
            );
        }
        let count = match payload.number_u64() {
            Ok(value) => value,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let names = match read_names(&mut payload, count) {
            Ok(names) => names,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let done = if payload.remaining() == 0 {
            None
        } else {
            match payload.flag() {
                Ok(true) => match StreamDone::read(&mut payload) {
                    Ok(done) => Some(done),
                    Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
                },
                Ok(false) => None,
                Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
            }
        };
        if let Err(e) = payload.done() {
            return Resp::error(Status::BadRequest, e.to_string());
        }
        if done.is_some_and(|done| done != StreamDone::empty()) {
            return bad("stream creation can only seal an empty stream");
        }
        if names.is_empty() {
            return Resp::ok();
        }

        let _serial = self.deleting.lock().expect("deletion");
        {
            let state = self.global_lock.read();
            let mut missing = false;
            for name in &names {
                if state.retired_streams.contains(name) {
                    return bad("stream identity has been retired");
                }
                match state.stream_map.get(name) {
                    Some(stream) if !stream.deletion.readable(false) => {
                        return bad("stream is deleted");
                    }
                    Some(_) => {}
                    None => missing = true,
                }
            }
            if !missing {
                if let Some(done) = done {
                    for name in &names {
                        let stream = state.stream_map.get(name).expect("checked stream exists");
                        if !stream.sealed_stream
                            || stream
                                .open_extent(&state.stream_extras, &state.extent_table)
                                .is_some()
                            || stream.sealed_len(&state.stream_extras, &state.extent_table) != 0
                            || stream.sealed_records != done.records
                        {
                            return bad("existing stream does not match the requested empty seal");
                        }
                    }
                    return Resp::from_args(Status::Ok, vec![done.arg()]).id(0);
                }
                return Resp::ok();
            }
        }
        let action = match sn_action(Op::SnCreate, &CreateCmd { names, creator: self.mine, done }) {
            Ok(action) => action,
            Err(error) => return Resp::error(Status::Internal, error.to_string()),
        };
        let ticket = match self.queue_action(action) {
            Ok(ticket) => ticket,
            Err(error) => {
                common::logn!("SN create queue failed", "error {}", error);
                return Resp::error(Status::Internal, error.to_string());
            }
        };
        drop(_serial);
        let index = match ticket.wait() {
            Ok(index) => index,
            Err(error) => {
                common::logn!("SN create proposal failed", "error {}", error);
                return Resp::error(Status::Internal, error.to_string());
            }
        };
        match self.wait_applied(index) {
            Ok(_) => done
                .map_or_else(Resp::ok, |done| Resp::from_args(Status::Ok, vec![done.arg()]).id(0)),
            Err(error) => {
                common::logn!("SN create did not apply", "index {},error {}", index, error);
                Resp::error(Status::Internal, error.to_string())
            }
        }
    }

    /// Create streams without holding a server worker across Raft persistence or
    /// application. The completion callback runs after the action is applied.
    fn create_async(self: &Arc<Self>, workers: server::WorkerQueue, request: &Req, reply: Respond) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::CreateStream, "a create-stream request") {
                Ok(value) => value,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
        if !rest.is_empty() {
            return reply.send(Resp::error(
                Status::BadRequest,
                "a create-stream request has trailing arguments",
            ));
        }
        let count = match payload.number_u64() {
            Ok(value) => value,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        let names = match read_names(&mut payload, count) {
            Ok(names) => names,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        let done = if payload.remaining() == 0 {
            None
        } else {
            match payload.flag() {
                Ok(true) => match StreamDone::read(&mut payload) {
                    Ok(done) => Some(done),
                    Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
                },
                Ok(false) => None,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            }
        };
        if let Err(e) = payload.done() {
            return reply.send(Resp::error(Status::BadRequest, e.to_string()));
        }
        if done.is_some_and(|done| done != StreamDone::empty()) {
            return reply.send(bad("stream creation can only seal an empty stream"));
        }
        if names.is_empty() {
            return reply.send(Resp::ok());
        }

        let serial = self.deleting.lock().expect("deletion");
        {
            let state = self.global_lock.read();
            let mut missing = false;
            for name in &names {
                if state.retired_streams.contains(name) {
                    return reply.send(bad("stream identity has been retired"));
                }
                match state.stream_map.get(name) {
                    Some(stream) if !stream.deletion.readable(false) => {
                        return reply.send(bad("stream is deleted"));
                    }
                    Some(_) => {}
                    None => missing = true,
                }
            }
            if !missing {
                if let Some(done) = done {
                    for name in &names {
                        let stream = state.stream_map.get(name).expect("checked stream exists");
                        if !stream.sealed_stream
                            || stream
                                .open_extent(&state.stream_extras, &state.extent_table)
                                .is_some()
                            || stream.sealed_len(&state.stream_extras, &state.extent_table) != 0
                            || stream.sealed_records != done.records
                        {
                            return reply.send(bad(
                                "existing stream does not match the requested empty seal",
                            ));
                        }
                    }
                    return reply.send(Resp::from_args(Status::Ok, vec![done.arg()]).id(0));
                }
                return reply.send(Resp::ok());
            }
        }
        let action = match sn_action(Op::SnCreate, &CreateCmd { names, creator: self.mine, done }) {
            Ok(action) => action,
            Err(error) => return reply.send(Resp::error(Status::Internal, error.to_string())),
        };
        let sn = Arc::clone(self);
        self.common.queue_client_async(action, move |proposal| match proposal {
            Ok(index) => sn.common.when_applied(index, move |applied| {
                workers.run(move || match applied {
                    Ok(()) => reply.send(done.map_or_else(Resp::ok, |done| {
                        Resp::from_args(Status::Ok, vec![done.arg()]).id(0)
                    })),
                    Err(error) => {
                        common::logn!("SN create did not apply", "index {},error {}", index, error);
                        reply.send(Resp::error(Status::Internal, error.to_string()));
                    }
                });
            }),
            Err(error) => {
                workers.run(move || {
                    common::logn!("SN create proposal failed", "error {}", error);
                    reply.send(Resp::error(Status::Internal, error.to_string()));
                });
            }
        });
        drop(serial);
    }

    /// Copy two sealed streams' extent references into an already-created destination
    /// stream. The destination remains open, so a caller can append after the copied
    /// data. Extents themselves are immutable references here; no EN data is copied.
    fn concat_streams(&self, request: &Req) -> Resp {
        self.concat_streams_with(request, |action| match self.commit_action(action) {
            Ok(_) => Resp::ok(),
            Err(error) => Resp::error(Status::Internal, error.to_string()),
        })
    }

    fn concat_streams_async(
        self: &Arc<Self>,
        workers: server::WorkerQueue,
        request: &Req,
        reply: Respond,
    ) {
        let sn = Arc::clone(self);
        let mut reply = Some(reply);
        let mut queued = false;
        let answer = self.concat_streams_with(request, |action| {
            queued = true;
            let reply = reply.take().expect("concat reply");
            sn.submit_action(workers, action, move |result| match result {
                Ok(()) => reply.send(Resp::ok()),
                Err(error) => reply.send(Resp::error(Status::Internal, error.to_string())),
            });
            Resp::ok()
        });
        if !queued {
            reply.expect("unanswered concat reply").send(answer);
        }
    }

    fn concat_streams_with(
        &self,
        request: &Req,
        finish: impl FnOnce(raft::Action) -> Resp,
    ) -> Resp {
        let (mut payload, rest) =
            match structure(&request.args(), Op::ConcatStreams, "a concat-streams request") {
                Ok(value) => value,
                Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
            };
        if !rest.is_empty() {
            return Resp::error(
                Status::BadRequest,
                "a concat-streams request has trailing arguments",
            );
        }
        let destination = match stream_name(&mut payload) {
            Ok(name) => name,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let left = match stream_name(&mut payload) {
            Ok(name) => name,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let right = match stream_name(&mut payload) {
            Ok(name) => name,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let require_exists = match payload.flag() {
            Ok(value) => value,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let require_absent = match payload.flag() {
            Ok(value) => value,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        if let Err(e) = payload.done() {
            return Resp::error(Status::BadRequest, e.to_string());
        }
        if require_exists && require_absent {
            return Resp::error(
                Status::BadRequest,
                "concat-streams cannot require both an existing and an absent destination",
            );
        }
        if destination == left || destination == right {
            return Resp::error(Status::BadRequest, "concat-streams needs a distinct destination");
        }
        if destination.range != left.range || destination.range != right.range {
            return Resp::error(Status::BadRequest, "concat-streams streams have different ranges");
        }
        if self.global_lock.read().retired_streams.contains(&destination) {
            return bad("destination stream identity has been retired");
        }

        let _serial = self.deleting.lock().expect("deletion");
        {
            let state = self.global_lock.read();
            let map = &state.stream_map;
            if let Some(destination_stream) = map.get(&destination) {
                if !destination_stream.deletion.readable(false)
                    || destination_stream.sealed_stream
                    || destination_stream
                        .open_extent(&state.stream_extras, &state.extent_table)
                        .is_some()
                    || destination_stream.sealed_len(&state.stream_extras, &state.extent_table) != 0
                {
                    return Resp::error(
                        Status::BadRequest,
                        "destination stream is not empty and open",
                    );
                }
            } else if require_exists {
                return Resp::error(Status::NotFound, format!("no {destination}"));
            } else if require_absent {
                // The destination is absent, which is exactly what this flag requires.
            }
        }
        // Copy source state before taking the global write lock for the destination.
        let state = self.global_lock.read();
        let left_stream = match state.stream_map.get(&left) {
            Some(stream) => (
                stream.deletion,
                stream.sealed_stream,
                stream.open_extent(&state.stream_extras, &state.extent_table).is_some(),
                stream.sealed_len(&state.stream_extras, &state.extent_table),
                stream.sealed_records,
            ),
            None => return Resp::error(Status::NotFound, format!("no {left}")),
        };
        let right_stream = match state.stream_map.get(&right) {
            Some(stream) => (
                stream.deletion,
                stream.sealed_stream,
                stream.open_extent(&state.stream_extras, &state.extent_table).is_some(),
                stream.sealed_len(&state.stream_extras, &state.extent_table),
                stream.sealed_records,
            ),
            None => return Resp::error(Status::NotFound, format!("no {right}")),
        };
        drop(state);
        if !left_stream.0.readable(false) || !right_stream.0.readable(false) {
            return bad("cannot concatenate deleted streams");
        }
        if !left_stream.1 || left_stream.2 || !right_stream.1 || right_stream.2 {
            return Resp::error(Status::BadRequest, "only sealed streams may be concatenated");
        }
        let extent_count = left_stream
            .3
            .checked_add(right_stream.3)
            .ok_or_else(|| Error::new("concat-streams extent reference count overflow"));
        match extent_count {
            Ok(count) if count <= self.per_stream && (count as u64) <= ExtentId::MAX.number() => {}
            Ok(_) => {
                return Resp::error(
                    Status::BadRequest,
                    "concat-streams would exceed the per-stream extent limit",
                );
            }
            Err(error) => return Resp::error(Status::BadRequest, error.to_string()),
        }
        if let Err(error) = left_stream.4.plus(right_stream.4) {
            return Resp::error(Status::BadRequest, error.to_string());
        }

        // Reject reference-count overflow before proposing the Raft action. In the
        // ordinary case, even the pessimistic assumption that every source reference
        // names the most-referenced extent proves this safe without allocating a map.
        // Only when that bound is inconclusive do we count repeated ExtentIds exactly.
        let state = self.global_lock.read();
        let mut total_references = 0u64;
        let mut maximum_references = 0u64;
        let mut invalid_reference = false;
        for source_name in [left, right] {
            let source = state.stream_map.get(&source_name).expect("validated concat source");
            stream_refs(&state, source).for_each(|id| {
                total_references += 1;
                let Some(extent) = state.extent_table.get(id.get() as usize) else {
                    invalid_reference = true;
                    return;
                };
                if !extent.deletion.readable(false) {
                    invalid_reference = true;
                    return;
                }
                let (soft, hard) = state.extent_extras.counts(extent);
                maximum_references = maximum_references.max(u64::from(soft.max(hard)));
            });
        }
        if invalid_reference {
            return Resp::error(Status::BadRequest, "concat source names an unavailable extent");
        }
        if maximum_references > u64::from(u32::MAX) - total_references {
            let mut added = HashMap::<ExtentId, u64>::new();
            for source_name in [left, right] {
                let source = state.stream_map.get(&source_name).expect("validated concat source");
                stream_refs(&state, source).for_each(|id| {
                    *added.entry(id).or_default() += 1;
                });
            }
            for (id, additional) in added {
                let extent = &state.extent_table[id.get() as usize];
                let (soft, hard) = state.extent_extras.counts(extent);
                if u64::from(soft) + additional > u64::from(u32::MAX)
                    || u64::from(hard) + additional > u64::from(u32::MAX)
                {
                    return Resp::error(
                        Status::BadRequest,
                        "concat would overflow an extent reference count",
                    );
                }
            }
        }
        drop(state);

        // The Raft command names the two sealed source streams. Each replica derives
        // the destination extent list from its own immutable source metadata, keeping
        // a large concat action small instead of serializing every extent ID again.
        let action = match sn_action(
            Op::SnConcat,
            &ConcatCmd {
                destination,
                left,
                right,
                creator: self.mine,
                require_exists,
                require_absent,
            },
        ) {
            Ok(action) => action,
            Err(error) => return Resp::error(Status::Internal, error.to_string()),
        };
        finish(action)
    }

    /// A stream's name, and back comes the extent to append to.
    fn open_extent(&self, process: &Process, request: &Req) -> Resp {
        let (send, receive) = sync_channel(1);
        self.open_to(process, request, OpenWaiter::Forward(send));
        receive.recv().unwrap_or_else(|_| {
            Resp::error(Status::Internal, "SN stopped before answering the append")
        })
    }

    /// Resolve the next extent for an append and have its primary EN fetch the
    /// payload from the FE. The FE only needs to learn the chosen extent after the
    /// EN has answered, so placement and writing stay on the SN→EN path.
    fn append_intent_async(self: &Arc<Self>, process: Arc<Process>, request: &Req, reply: Respond) {
        let intent = match AppendIntent::of(request) {
            Ok(intent) => intent,
            Err(error) => return reply.send(Resp::error(Status::BadRequest, error.to_string())),
        };
        if let Some((extent, filled)) = intent.sealed {
            let mut payload = StructWriter::new();
            payload.range_id(intent.stream.range);
            payload.stream_id(intent.stream.stream);
            payload.time_sec(intent.stream.created);
            payload.extent_id(extent);
            payload.eroff(filled.records);
            payload.eloff(filled.logical);
            payload.ecoff(filled.compressed);
            let seal = Req::new(Op::SealExtent).structure(payload);
            let sn = Arc::clone(self);
            let onward = Arc::clone(&process);
            self.seal_before_append_async(
                &process,
                &seal,
                Respond::new(move |answer| {
                    if answer.status == Status::Sealed {
                        return reply.send(answer);
                    }
                    if answer.status != Status::Ok {
                        return reply.send(answer);
                    }
                    if answer.args().first().is_some_and(|placement| placement.op == Op::ExtentResp)
                    {
                        sn.append_intent_successor(onward, intent, answer, 8, reply);
                    } else {
                        sn.append_intent_resolve(onward, intent, 8, reply);
                    }
                }),
            );
        } else {
            self.append_intent_resolve(process, intent, 8, reply);
        }
    }

    fn append_open_waiter(
        self: &Arc<Self>,
        process: &Arc<Process>,
        intent: AppendIntent,
        tries: u32,
        reply: Respond,
    ) -> OpenWaiter {
        let sn = Arc::clone(self);
        let onward = Arc::clone(process);
        OpenWaiter::Callback {
            workers: process.worker_queue(),
            done: Respond::new(move |answer| {
                if answer.status != Status::Ok {
                    reply.send(answer);
                } else if answer
                    .args()
                    .first()
                    .is_some_and(|placement| placement.op == Op::ExtentResp)
                {
                    sn.append_intent_successor(onward, intent, answer, tries, reply);
                } else {
                    sn.append_intent_resolve(onward, intent, tries, reply);
                }
            }),
        }
    }

    /// Use the extent carried by a completed seal if it is still the stream's open
    /// tail. If another seal has already advanced the stream, resolve against the
    /// current tail instead.
    fn append_intent_successor(
        self: &Arc<Self>,
        process: Arc<Process>,
        intent: AppendIntent,
        answer: Resp,
        tries: u32,
        reply: Respond,
    ) {
        let placement = answer.args().first().expect("successor response has a placement");
        let (extent, _, _, _, _, _) = match append_placement(placement) {
            Ok(placement) => placement,
            Err(error) => {
                return reply.send(Resp::error(Status::Internal, error.to_string()));
            }
        };
        let is_current_open = {
            let state = self.global_lock.read();
            state.stream_map.get(&intent.stream).is_some_and(|stream| {
                !stream.seal_in_progress()
                    && stream.open_extent(&state.stream_extras, &state.extent_table) == Some(extent)
                    && state
                        .extent_table
                        .get(extent.get() as usize)
                        .is_some_and(|data| data.id == extent && !data.seal_in_progress())
            })
        };
        if is_current_open {
            self.append_intent_opened(process, intent, answer, tries, None, reply);
        } else {
            self.append_intent_resolve(process, intent, tries, reply);
        }
    }

    /// Reserve an extent and its placement locally, write the first append to EN,
    /// then publish the stream and extent together through one SN Raft action.
    fn append_intent_resolve(
        self: &Arc<Self>,
        process: Arc<Process>,
        intent: AppendIntent,
        tries: u32,
        reply: Respond,
    ) {
        let name = intent.stream;
        let waiter = self.append_open_waiter(&process, intent.clone(), tries, reply.clone());

        {
            let state = self.global_lock.read();
            let stream = state.stream_map.get(&name);
            if stream.is_none() && !intent.new_stream {
                drop(state);
                return reply.send(Resp::error(Status::NotFound, format!("no {name}")));
            }
            if stream.is_some_and(SnStream::seal_in_progress) {
                if let Some(gate) = state.seal_gates.get(&name) {
                    gate.waiters.push(waiter);
                } else {
                    reply.send(Resp::error(Status::Internal, "stream seal gate has no waiters"));
                }
                return;
            }
            if stream.is_some() {
                match open_check(&state, name) {
                    OpenCheck::Answer(answer) => {
                        drop(state);
                        return reply.send(answer);
                    }
                    OpenCheck::Extent(extent, first) => {
                        if state
                            .extent_table
                            .get(extent.id.get() as usize)
                            .is_some_and(Extent::seal_in_progress)
                        {
                            if let Some(gate) = state.extent_seal_gates.get(&extent.id) {
                                gate.push(waiter);
                            } else {
                                reply.send(Resp::error(
                                    Status::Internal,
                                    "extent seal gate has no waiters",
                                ));
                            }
                            return;
                        }
                        drop(state);
                        let answer = self.extent_reply(extent, first);
                        return self
                            .append_intent_opened(process, intent, answer, tries, None, reply);
                    }
                    OpenCheck::Create => {}
                }
            }
            if let Some(pending) = state.pending_opens.get(&name) {
                pending.push(waiter);
                return;
            }
        }

        // The pending entry serializes appenders while EN receives the first write.
        // It is process-local and is removed when the SnOpen action applies.
        {
            let mut state = self.global_lock.write();
            let stream = state.stream_map.get(&name);
            if stream.is_none() && !intent.new_stream {
                drop(state);
                return reply.send(Resp::error(Status::NotFound, format!("no {name}")));
            }
            if stream.is_some_and(SnStream::seal_in_progress) {
                if let Some(gate) = state.seal_gates.get(&name) {
                    gate.waiters.push(waiter);
                } else {
                    reply.send(Resp::error(Status::Internal, "stream seal gate has no waiters"));
                }
                return;
            }
            if stream.is_some() {
                match open_check(&state, name) {
                    OpenCheck::Answer(answer) => {
                        drop(state);
                        return reply.send(answer);
                    }
                    OpenCheck::Extent(extent, first) => {
                        if state
                            .extent_table
                            .get(extent.id.get() as usize)
                            .is_some_and(Extent::seal_in_progress)
                        {
                            if let Some(gate) = state.extent_seal_gates.get(&extent.id) {
                                gate.push(waiter);
                            } else {
                                reply.send(Resp::error(
                                    Status::Internal,
                                    "extent seal gate has no waiters",
                                ));
                            }
                            return;
                        }
                        drop(state);
                        let answer = self.extent_reply(extent, first);
                        return self
                            .append_intent_opened(process, intent, answer, tries, None, reply);
                    }
                    OpenCheck::Create => {}
                }
            }
            if let Some(pending) = state.pending_opens.get(&name) {
                pending.push(waiter);
                return;
            }
            state.pending_opens.insert(name, PendingOpen::default());
        }

        let first = {
            let _serial = self.deleting.lock().expect("SN mutation");
            let state = self.global_lock.read();
            let stream = state.stream_map.get(&name);
            if stream.is_none() && !intent.new_stream {
                drop(state);
                let error = Resp::error(Status::NotFound, format!("no {name}"));
                self.fail_open(name, error.clone());
                return reply.send(error);
            }
            if let Some(stream) = stream {
                if stream.seal_in_progress() {
                    drop(state);
                    let error = Resp::error(Status::Sealed, "stream is sealing");
                    self.fail_open(name, error.clone());
                    return reply.send(error);
                }
                if let Some(id) = stream.open_extent(&state.stream_extras, &state.extent_table) {
                    let extent =
                        state.extent_snapshot(id).expect("open extent has valid instance metadata");
                    let first = stream.sealed_records;
                    drop(state);
                    let answer = self.extent_reply(extent, first);
                    self.finish_open(name, answer.clone());
                    return self.append_intent_opened(process, intent, answer, tries, None, reply);
                }
                if stream.sealed_stream || !stream.deletion.readable(false) {
                    let answer = if stream.sealed_stream {
                        sealed_reply(&state, stream, Status::Sealed)
                    } else {
                        bad("stream is deleted")
                    };
                    drop(state);
                    self.fail_open(name, answer.clone());
                    return reply.send(answer);
                }
                stream.sealed_records
            } else {
                SRoff::ZERO
            }
        };
        if self.config.bypass_extent_creation {
            return self.append_intent_bypass_extent(intent, first, reply);
        }
        let (extent, ids) = match self.reserve_new_staged_extent() {
            Ok(reserved) => reserved,
            Err(error) => {
                let answer = Resp::error(Status::Internal, error.to_string());
                self.fail_open(name, answer.clone());
                return reply.send(answer);
            }
        };
        let placement = Resp::from_args(Status::Ok, self.extent_data_args(&extent, first)).id(0);
        let extent_ref = match self.extent_ref(extent) {
            Ok(extent) => extent,
            Err(error) => {
                self.release_extent_id(ids.extent);
                let answer = Resp::error(Status::Internal, error.to_string());
                self.fail_open(name, answer.clone());
                return reply.send(answer);
            }
        };
        let pending = OpenCmd {
            name,
            extent: extent_ref,
            create_stream: intent.new_stream,
            creator: self.mine,
            sealed: None,
            per_stream: self.per_stream as u64,
        };
        self.append_intent_opened(process, intent, placement, tries, Some((pending, ids)), reply);
    }

    /// Temporary diagnostic path for the one-append, self-sealing benchmark.
    /// This skips extent-ID reservation, stage selection, placement, and the
    /// SnOpen action, returning synthetic routing metadata and sealed totals.
    fn append_intent_bypass_extent(&self, intent: AppendIntent, first: SRoff, reply: Respond) {
        let name = intent.stream;
        if !intent.new_stream || !intent.seal_after {
            let answer = Resp::error(
                Status::BadRequest,
                "SN extent-creation bypass only supports self-sealing new streams",
            );
            self.fail_open(name, answer.clone());
            return reply.send(answer);
        }
        let Some(piece) = intent.pieces.first() else {
            let answer = Resp::error(Status::BadRequest, "append intent has no payload pieces");
            self.fail_open(name, answer.clone());
            return reply.send(answer);
        };
        let mut total = piece.holds;
        for piece in &intent.pieces[1..] {
            total = match (|| -> Result<common::block::Holds> {
                Ok(common::block::Holds {
                    compressed: total.compressed.plus(piece.holds.compressed)?,
                    logical: total.logical.plus(piece.holds.logical)?,
                    records: total.records.plus(piece.holds.records)?,
                })
            })() {
                Ok(total) => total,
                Err(error) => {
                    let answer = Resp::error(Status::BadRequest, error.to_string());
                    self.fail_open(name, answer.clone());
                    return reply.send(answer);
                }
            };
        }
        let extent = ExtentId::FIRST;
        let created = TimeSec::now();
        let mut route = StructWriter::new();
        route.extent_id(extent);
        route.time_sec(created);
        route.sroff(first);
        route.eroff(ERoff::ZERO);
        route.en_id(EnId::FIRST);
        route.disk_id(DiskId::FIRST);
        let route = route.finish(Op::AppendRouteResp);
        let filled =
            Filled { records: total.records, logical: total.logical, compressed: total.compressed };
        let receipt = EnReceipt {
            sn: self.mine,
            logical: ELoff::ZERO,
            first_record: ERoff::ZERO,
            records: total.records,
            extent,
            created,
            length: total.logical,
        };
        let done = StreamDone {
            records: SRoff::from_extent(total.records),
            totals: Totals {
                extents: ExtentId::new(1),
                logical: SLoff::from_extent(total.logical),
                compressed: SCoff::from_extent(total.compressed),
            },
        };
        let mut args = Vec::new();
        if intent.return_metadata {
            args.push(route);
            args.extend(receipt.write_with_seal(Some(filled)));
        }
        args.push(done.arg());
        let answer = Resp::from_args(Status::Ok, args).id(0);
        self.finish_open(name, answer.clone());
        reply.send(answer);
    }

    fn append_intent_opened(
        self: &Arc<Self>,
        process: Arc<Process>,
        intent: AppendIntent,
        answer: Resp,
        tries: u32,
        pending_open: Option<(OpenCmd, PendingSlots)>,
        reply: Respond,
    ) {
        let mut pending_open = pending_open;
        if answer.status != Status::Ok {
            if let Some((command, ids)) = pending_open.take() {
                self.release_extent_id(ids.extent);
                self.fail_open(command.name, answer.clone());
            }
            return reply.send(answer);
        }
        let Some(placement) = answer.args().first().cloned() else {
            let failed = Resp::error(Status::Internal, "SN opened no extent");
            if let Some((command, ids)) = pending_open.take() {
                self.release_extent_id(ids.extent);
                self.fail_open(command.name, failed.clone());
            }
            return reply.send(failed);
        };
        let (extent, stage, created, first_record, records, members) =
            match append_placement(&placement) {
                Ok(placement) => placement,
                Err(error) => {
                    let failed = Resp::error(Status::Internal, error.to_string());
                    if let Some((command, ids)) = pending_open.take() {
                        self.release_extent_id(ids.extent);
                        self.fail_open(command.name, failed.clone());
                    }
                    return reply.send(failed);
                }
            };
        let (primary_en, primary_disk) = members[0];
        let mut route = StructWriter::new();
        route.extent_id(extent);
        route.time_sec(created);
        route.sroff(first_record);
        route.eroff(records);
        route.en_id(primary_en);
        route.disk_id(primary_disk);
        let route = route.finish(Op::AppendRouteResp);
        let mut total = intent.pieces[0].holds;
        for piece in &intent.pieces[1..] {
            total = match (|| -> Result<common::block::Holds> {
                Ok(common::block::Holds {
                    compressed: total.compressed.plus(piece.holds.compressed)?,
                    logical: total.logical.plus(piece.holds.logical)?,
                    records: total.records.plus(piece.holds.records)?,
                })
            })() {
                Ok(total) => total,
                Err(error) => {
                    let failed = Resp::error(Status::BadRequest, error.to_string());
                    if let Some((command, ids)) = pending_open.take() {
                        self.release_extent_id(ids.extent);
                        self.fail_open(command.name, failed.clone());
                    }
                    return reply.send(failed);
                }
            };
        }
        let append = AppendBlock {
            sn: self.mine,
            extent,
            stage_id: Some(stage),
            stage_members: None,
            created,
            framing: intent.framing.storage(),
            crc: intent.pieces[0].crc,
            holds: total,
            logical_offset: None,
            record_offset: None,
            bytes: Vec::new(),
            pieces: intent.pieces.clone(),
            seal_after: intent.seal_after,
        };
        let source = AppendPayloadSource { fe: intent.fe.clone(), ticket: intent.ticket };
        let (en, disk) = members[0];
        let request = append.request_from_fe(en, disk, &source);
        let sn = Arc::clone(self);
        let onward = Arc::clone(&process);
        let on_answer = move |answer: Resp| {
            if answer.status == Status::Sealed {
                if let Some((command, ids)) = pending_open.take() {
                    sn.release_extent_id(ids.extent);
                    let failed = Resp::error(
                        Status::Internal,
                        "a reserved empty extent was already sealed before its first append",
                    );
                    sn.fail_open(command.name, failed.clone());
                    return reply.send(failed);
                }
                let (filled, rest) = match Filled::of_args(answer.args()) {
                    Ok(result) => result,
                    Err(_) => {
                        return reply.send(Resp::error(
                            Status::Internal,
                            "EN sealed an extent without reporting its length",
                        ));
                    }
                };
                if !rest.is_empty() {
                    return reply.send(Resp::error(
                        Status::Internal,
                        "EN's seal response has trailing arguments",
                    ));
                }
                let mut payload = StructWriter::new();
                payload.range_id(intent.stream.range);
                payload.stream_id(intent.stream.stream);
                payload.time_sec(intent.stream.created);
                payload.extent_id(extent);
                payload.eroff(filled.records);
                payload.eloff(filled.logical);
                payload.ecoff(filled.compressed);
                let seal = Req::new(Op::SealExtent).structure(payload);
                let next_intent = intent.clone();
                let next_process = Arc::clone(&onward);
                let next_sn = Arc::clone(&sn);
                sn.seal_before_append_async(
                    &onward,
                    &seal,
                    Respond::new(move |next| {
                        if next.status != Status::Ok && next.status != Status::Sealed {
                            return reply.send(next);
                        }
                        if tries == 0 {
                            return reply.send(Resp::error(
                                Status::Internal,
                                "append kept finding sealed extents",
                            ));
                        }
                        next_sn.append_intent_resolve(next_process, next_intent, tries - 1, reply)
                    }),
                );
                return;
            }
            if answer.status != Status::Ok {
                if let Some((command, ids)) = pending_open.take() {
                    sn.release_extent_id(ids.extent);
                    sn.fail_open(command.name, answer.clone());
                }
                return reply.send(answer);
            }

            if let Some((mut command, ids)) = pending_open.take() {
                let (_, sealed) = match EnReceipt::read_with_seal(answer.args()) {
                    Ok(result) => result,
                    Err(error) => {
                        sn.release_extent_id(ids.extent);
                        let failed = Resp::error(Status::Internal, error.to_string());
                        sn.fail_open(command.name, failed.clone());
                        return reply.send(failed);
                    }
                };
                if intent.seal_after && sealed.is_none() {
                    sn.release_extent_id(ids.extent);
                    let failed = Resp::error(
                        Status::Internal,
                        "the EN append did not return its requested seal",
                    );
                    sn.fail_open(command.name, failed.clone());
                    return reply.send(failed);
                }
                command.sealed = sealed;
                // A self-sealing create has one extent and closes its stream in
                // this same Raft action. Otherwise FE's follow-up SealStream
                // would name an extent that SnOpen has already removed from
                // the stream's current tail.
                if intent.seal_after {
                    command.per_stream = 1;
                }
                let name = command.name;
                let action = match sn_action(Op::SnOpen, &command) {
                    Ok(action) => action,
                    Err(error) => {
                        sn.release_extent_id(ids.extent);
                        let failed = Resp::error(Status::Internal, error.to_string());
                        sn.fail_open(name, failed.clone());
                        return reply.send(failed);
                    }
                };
                let mut returned = Vec::new();
                if !intent.seal_after || intent.return_metadata {
                    returned.push(route.clone());
                }
                if intent.return_metadata {
                    returned.extend(answer.args().iter().cloned());
                }
                let success = Resp::from_args(Status::Ok, returned).id(0);
                let seal_after = intent.seal_after;
                let workers = onward.worker_queue();
                if let Some(primary) = sn.service_arc() {
                    let on_done = Arc::clone(&primary);
                    primary.submit_ext_action(workers, action, ids, move |result| match result {
                        Ok(()) => {
                            if seal_after {
                                let mut args = success.args().to_vec();
                                match on_done.stream_done_arg(name) {
                                    Ok(done) => args.push(done),
                                    Err(error) => {
                                        return reply.send(Resp::error(
                                            Status::Internal,
                                            error.to_string(),
                                        ));
                                    }
                                }
                                reply.send(Resp::from_args(Status::Ok, args).id(0));
                            } else {
                                reply.send(success);
                            }
                        }
                        Err(error) => {
                            on_done
                                .fail_open(name, Resp::error(Status::Internal, error.to_string()));
                            reply.send(Resp::error(Status::Internal, error.to_string()));
                        }
                    });
                } else if let Err(error) = sn.commit_ext_action(action, ids) {
                    sn.fail_open(name, Resp::error(Status::Internal, error.to_string()));
                    reply.send(Resp::error(Status::Internal, error.to_string()));
                } else if seal_after {
                    let mut args = success.args().to_vec();
                    match sn.stream_done_arg(name) {
                        Ok(done) => args.push(done),
                        Err(error) => {
                            return reply.send(Resp::error(Status::Internal, error.to_string()));
                        }
                    }
                    reply.send(Resp::from_args(Status::Ok, args).id(0));
                } else {
                    reply.send(success);
                }
                return;
            }

            let mut returned = Vec::new();
            if !intent.seal_after || intent.return_metadata {
                returned.push(route);
            }
            if intent.return_metadata {
                returned.extend(answer.args().iter().cloned());
            }
            let answer = Resp::from_args(Status::Ok, returned).id(0);
            if !intent.seal_after {
                return reply.send(answer);
            }
            let (receipt, sealed) = match EnReceipt::read_with_seal(&answer.args()[1..]) {
                Ok(result) => result,
                Err(error) => {
                    return reply.send(Resp::error(Status::Internal, error.to_string()));
                }
            };
            let Some(filled) = sealed else {
                return reply.send(Resp::error(
                    Status::Internal,
                    "the EN append did not return its requested seal",
                ));
            };
            let mut payload = StructWriter::new();
            payload.range_id(intent.stream.range);
            payload.stream_id(intent.stream.stream);
            payload.time_sec(intent.stream.created);
            payload.extent_id(receipt.extent);
            payload.eroff(filled.records);
            payload.eloff(filled.logical);
            payload.ecoff(filled.compressed);
            let seal = Req::new(Op::SealStream).structure(payload);
            let args = answer.args().to_vec();
            sn.seal_stream_async(
                onward.worker_queue(),
                &seal,
                Respond::new(move |seal_answer| {
                    if seal_answer.status == Status::Ok || seal_answer.status == Status::Sealed {
                        let Some(done) = seal_answer.args().first().cloned() else {
                            return reply.send(Resp::error(
                                Status::Internal,
                                "sealed stream response has no totals",
                            ));
                        };
                        let mut args = args;
                        args.push(done);
                        reply.send(Resp::from_args(Status::Ok, args).id(0));
                    } else {
                        reply.send(seal_answer);
                    }
                }),
            );
        };
        let answer = Respond::new(on_answer);
        let answer_on_error = answer.clone();
        let identity = format!("EN{en}");
        if let Err(error) = process.ask(&identity, &request, move |response| answer.send(response))
        {
            answer_on_error.send(Resp::error(Status::Internal, error.to_string()));
        }
    }

    fn extent_reply(&self, extent: ExtentData, first: SRoff) -> Resp {
        Resp::from_args(Status::Ok, self.extent_data_args(&extent, first)).id(0)
    }

    fn stream_done_arg(&self, name: StreamName) -> Result<Arg> {
        let state = self.global_lock.read();
        let stream = state.stream_map.get(&name).ok_or_else(|| Error::new(format!("no {name}")))?;
        if !stream.sealed_stream {
            return Err(Error::new("requested stream totals before the stream was sealed"));
        }
        sealed_reply(&state, stream, Status::Ok)
            .args()
            .first()
            .cloned()
            .ok_or_else(|| Error::new("sealed stream response has no totals"))
    }

    fn open_to(&self, process: &Process, request: &Req, waiter: OpenWaiter) {
        let workers = process.worker_queue();
        let (mut payload, rest) =
            match structure(&request.args(), Op::OpenExtent, "an open-extent request") {
                Ok(value) => value,
                Err(error) => {
                    return waiter.send(Resp::error(Status::BadRequest, error.to_string()));
                }
            };
        if !rest.is_empty() {
            return waiter.send(Resp::error(
                Status::BadRequest,
                "an open-extent request has trailing arguments",
            ));
        }
        let name = match stream_name(&mut payload).and_then(|name| payload.done().map(|()| name)) {
            Ok(name) => name,
            Err(error) => return waiter.send(Resp::error(Status::BadRequest, error.to_string())),
        };

        // Existing extents and pending creates are checked under the same read lock.
        // A pending entry cannot be removed while this waiter is being pushed.
        {
            let state = self.global_lock.read();
            if state.stream_map.get(&name).is_some_and(SnStream::seal_in_progress) {
                if let Some(gate) = state.seal_gates.get(&name) {
                    gate.waiters.push(waiter);
                } else {
                    waiter.send(Resp::error(Status::Internal, "stream seal gate has no waiters"));
                }
                return;
            }
            match open_check(&state, name) {
                OpenCheck::Answer(answer) => {
                    drop(state);
                    return waiter.send(answer);
                }
                OpenCheck::Extent(extent, first) => {
                    if state
                        .extent_table
                        .get(extent.id.get() as usize)
                        .is_some_and(Extent::seal_in_progress)
                    {
                        if let Some(gate) = state.extent_seal_gates.get(&extent.id) {
                            gate.push(waiter);
                        } else {
                            waiter.send(Resp::error(
                                Status::Internal,
                                "extent seal gate has no waiters",
                            ));
                        }
                        return;
                    }
                    drop(state);
                    return waiter.send(self.extent_reply(extent, first));
                }
                OpenCheck::Create => {}
            }
            if let Some(pending) = state.pending_opens.get(&name) {
                pending.push(waiter);
                return;
            }
        }

        // Elect one appender to create the entry. Other appends can join it as soon
        // as it is visible, even while the elected appender waits for the mutation
        // turn or the Raft commit.
        {
            let mut state = self.global_lock.write();
            if state.stream_map.get(&name).is_some_and(SnStream::seal_in_progress) {
                if let Some(gate) = state.seal_gates.get(&name) {
                    gate.waiters.push(waiter);
                } else {
                    waiter.send(Resp::error(Status::Internal, "stream seal gate has no waiters"));
                }
                return;
            }
            match open_check(&state, name) {
                OpenCheck::Answer(answer) => {
                    drop(state);
                    return waiter.send(answer);
                }
                OpenCheck::Extent(extent, first) => {
                    if state
                        .extent_table
                        .get(extent.id.get() as usize)
                        .is_some_and(Extent::seal_in_progress)
                    {
                        if let Some(gate) = state.extent_seal_gates.get(&extent.id) {
                            gate.push(waiter);
                        } else {
                            waiter.send(Resp::error(
                                Status::Internal,
                                "extent seal gate has no waiters",
                            ));
                        }
                        return;
                    }
                    drop(state);
                    return waiter.send(self.extent_reply(extent, first));
                }
                OpenCheck::Create => {}
            }
            if let Some(pending) = state.pending_opens.get(&name) {
                pending.push(waiter);
                return;
            }
            state.pending_opens.insert(name, PendingOpen::new(waiter));
        }

        let _serial = self.deleting.lock().expect("SN mutation");
        let (extent, ids) = {
            let state = self.global_lock.read();
            match open_check(&state, name) {
                OpenCheck::Answer(answer) => {
                    drop(state);
                    self.fail_open(name, answer);
                    return;
                }
                OpenCheck::Extent(extent, first) => {
                    drop(state);
                    self.finish_open(name, self.extent_reply(extent, first));
                    return;
                }
                OpenCheck::Create => {}
            }
            drop(state);
            match self.reserve_new_staged_extent() {
                Ok(reserved) => reserved,
                Err(error) => {
                    self.fail_open(name, Resp::error(Status::Internal, error.to_string()));
                    return;
                }
            }
        };
        let extent = match self.extent_ref(extent) {
            Ok(extent) => extent,
            Err(error) => {
                self.release_extent_id(ids.extent);
                self.fail_open(name, Resp::error(Status::Internal, error.to_string()));
                return;
            }
        };
        let action = match sn_action(
            Op::SnOpen,
            &OpenCmd {
                name,
                extent,
                create_stream: false,
                creator: self.mine,
                sealed: None,
                per_stream: self.per_stream as u64,
            },
        ) {
            Ok(action) => action,
            Err(error) => {
                self.release_extent_id(ids.extent);
                self.fail_open(name, Resp::error(Status::Internal, error.to_string()));
                return;
            }
        };
        if let Some(sn) = self.service_arc() {
            let on_done = Arc::clone(&sn);
            sn.submit_ext_action(workers, action, ids, move |result| {
                if let Err(error) = result {
                    on_done.fail_open(name, Resp::error(Status::Internal, error.to_string()));
                }
            });
        } else if let Err(error) = self.commit_ext_action(action, ids) {
            self.fail_open(name, Resp::error(Status::Internal, error.to_string()));
        }
    }

    /// Remove a failed create while excluding appenders that could join its waiters.
    fn fail_open(&self, name: StreamName, answer: Resp) {
        self.finish_open(name, answer);
    }

    fn finish_open(&self, name: StreamName, answer: Resp) {
        let waiters = {
            let mut state = self.global_lock.write();
            state.pending_opens.remove(&name).map(|pending| pending.take()).unwrap_or_default()
        };
        for waiter in waiters {
            waiter.send(answer.clone());
        }
    }

    /// `(RangeId, StreamId, record)`, and back comes the extent whose numbering
    /// starts at or before that record. Whether the record is actually there is
    /// the EN's to say: an SN keeps its byte and record totals lazily, so it
    /// routes a read and does not bound it.
    fn locate(&self, request: &Req) -> Resp {
        let (mut payload, rest) =
            match structure(&request.args(), Op::LocateRecord, "a locate-record request") {
                Ok(value) => value,
                Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
            };
        let name = match stream_name(&mut payload) {
            Ok(name) => name,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let record = match payload.sroff() {
            Ok(record) => record,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let include = match read_soft_deleted(&mut payload, rest) {
            Ok(value) => value,
            Err(error) => return bad(error),
        };
        let state = self.global_lock.read();
        let map = &state.stream_map;
        let Some(held) = map.get(&name) else {
            return Resp::error(Status::NotFound, format!("no {name}"));
        };
        if !held.deletion.readable(include) {
            return Resp::error(Status::NotFound, "stream is deleted");
        }
        let extents = &state.extent_table;
        let refs = stream_refs(&state, held);
        let mut references_deleted = false;
        refs.for_each(|id| {
            references_deleted |= extents[id.get() as usize].deletion.deleted();
        });
        if references_deleted
            || held
                .open_extent(&state.stream_extras, extents)
                .is_some_and(|id| extents[id.get() as usize].deletion.deleted())
        {
            return Resp::error(Status::NotFound, "extent is deleted");
        }
        let located = refs
            .cursor_at_record(record.number(), |id| {
                let extent = extents
                    .get(id.get() as usize)
                    .ok_or_else(|| Error::new("stream reference names an unknown extent"))?;
                Ok((extent.records.number(), extent.logical.number()))
            })
            .expect("sealed extent record totals are valid");
        if let Some(cursor) = located {
            let sealed = cursor.current_id();
            let extent =
                state.extent_snapshot(sealed).expect("listed extent has valid instance metadata");
            return Resp::from_args(
                Status::Ok,
                Self::extent_data_args_with_roster(
                    &extent,
                    SRoff::new(cursor.record_number()),
                    &state.disk_roster,
                ),
            )
            .id(0);
        }
        match held.open_extent(&state.stream_extras, extents) {
            // How far the open extent reaches is not known here — an SN keeps its
            // record totals lazily — so anything at or past its first record is
            // routed to it and the EN says whether it is there.
            Some(extent) if record >= held.sealed_records => Resp::from_args(
                Status::Ok,
                Self::extent_data_args_with_roster(
                    &state
                        .extent_snapshot(extent)
                        .expect("open extent has valid instance metadata"),
                    held.sealed_records,
                    &state.disk_roster,
                ),
            )
            .id(0),
            Some(_) | None => Resp::error(
                Status::NotFound,
                format!("{name} has no extent holding record {record}"),
            ),
        }
    }

    /// `list-extents`: runs of extents for **several** streams in one ask (§9.1.3.7).
    ///
    /// **Complete in counts and partial in detail** (§9.1.3.2): each stream's extent
    /// total is this SN's own, so it costs nothing and is always right, while the rows
    /// stop at the limit and `next` says where to carry on.
    ///
    /// ⚠️ **The limit is shared across the whole ask**, spent on the streams in the
    /// order given. A stream reached after it runs out is still answered — with
    /// `given` zero and `next` where it was asked to start — so a caller learns the
    /// count and where to resume rather than being left to infer that it was skipped.
    ///
    /// ⚠️ **Record numbers here are stream-local**, which is what an SN knows. The DN
    /// retains them alongside each stream's object-relative base.
    fn list(&self, request: &Req) -> Resp {
        let (mut payload, rest) =
            match structure(&request.args(), Op::ListExtents, "a list-extents request") {
                Ok(value) => value,
                Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
            };
        let asked = match Listing::read_payload(&mut payload) {
            Ok(asked) => asked,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let include = match read_soft_deleted(&mut payload, rest) {
            Ok(value) => value,
            Err(error) => return bad(error),
        };
        let mut args = Vec::new();
        let mut room = asked.limit;
        let state = self.global_lock.read();
        for (name, range) in &asked.at {
            let map = &state.stream_map;
            let Some(held) = map.get(name) else {
                return Resp::error(Status::NotFound, format!("no {name}"));
            };
            if !held.deletion.readable(include) {
                return Resp::error(Status::NotFound, "stream is deleted");
            }
            let (run, rows) = self.run_of(&state, held, name.stream, *range, room, asked.instances);
            room = room.saturating_sub(rows.len() as u64);
            args.extend(run.args());
            for row in rows {
                args.extend(row.args());
            }
        }
        Resp::group(Status::Ok, Op::ListExtentsResp, args)
    }

    /// One stream's run, up to `room` rows.
    fn run_of(
        &self,
        state: &SNState,
        held: &SnStream,
        stream: StreamId,
        range: InfoRange,
        room: u64,
        instances: bool,
    ) -> (ExtentRun, Vec<ExtentRow>) {
        let refs = stream_refs(state, held);
        let extents = &state.extent_table;
        let mut initial_cursor = None;
        let first = match range.metric {
            InfoMetric::Records => {
                let from = SRoff::new(range.start);
                if held.open_extent(&state.stream_extras, extents).is_some()
                    && from >= held.sealed_records
                {
                    refs.len()
                } else if range.start == 0 {
                    0
                } else if from >= held.sealed_records {
                    refs.len().saturating_sub(1)
                } else {
                    let cursor = refs
                        .cursor_at_record(from.number(), |id| {
                            let extent = extents.get(id.get() as usize).ok_or_else(|| {
                                Error::new("stream reference names an unknown extent")
                            })?;
                            Ok((extent.records.number(), extent.logical.number()))
                        })
                        .expect("sealed extent record totals are valid");
                    cursor.map_or(0, |cursor| {
                        let index = cursor.reference_ordinal();
                        initial_cursor = Some(cursor);
                        index
                    })
                }
            }
            InfoMetric::Logical => {
                let from = SLoff::new(range.start);
                if range.start == 0 {
                    0
                } else {
                    let cursor = refs
                        .cursor_at_logical(from.number(), |id| {
                            let extent = extents.get(id.get() as usize).ok_or_else(|| {
                                Error::new("stream reference names an unknown extent")
                            })?;
                            Ok((extent.records.number(), extent.logical.number()))
                        })
                        .expect("sealed extent logical totals are valid");
                    cursor.map_or_else(
                        || {
                            if held.open_extent(&state.stream_extras, extents).is_some() {
                                refs.len()
                            } else {
                                refs.len().saturating_sub(1)
                            }
                        },
                        |cursor| {
                            let index = cursor.reference_ordinal();
                            initial_cursor = Some(cursor);
                            index
                        },
                    )
                }
            }
            InfoMetric::Extents => {
                let index = usize::try_from(range.start).unwrap_or(usize::MAX).min(refs.len());
                if index < refs.len() {
                    initial_cursor = refs
                        .cursor_at_ordinal(index, |id| {
                            let extent = extents.get(id.get() as usize).ok_or_else(|| {
                                Error::new("stream reference names an unknown extent")
                            })?;
                            Ok((extent.records.number(), extent.logical.number()))
                        })
                        .expect("sealed extent ordinal is valid");
                }
                index
            }
        };
        let mut rows = Vec::new();
        let mut next = SRoff::NONE;
        let mut cursor = if first < refs.len() {
            initial_cursor.or_else(|| {
                refs.cursor_at_ordinal(first, |id| {
                    let extent = extents
                        .get(id.get() as usize)
                        .ok_or_else(|| Error::new("stream reference names an unknown extent"))?;
                    Ok((extent.records.number(), extent.logical.number()))
                })
                .expect("sealed extent cursor initialization is valid")
            })
        } else {
            None
        };
        for index in first..refs.len() {
            let cursor = cursor.as_mut().expect("sealed extent cursor is in range");
            let sealed = cursor.current_extent(extents).expect("listed extent is live");
            let first_record = SRoff::new(cursor.record_number());
            let first_logical = SLoff::new(cursor.logical_offset());
            let ordinal = cursor.reference_ordinal();
            let ordinal_number =
                u64::from(u32::try_from(ordinal).expect("per-stream extent ordinal fits in u32"));
            if range_selects_extent(
                range,
                ordinal_number,
                first_record,
                first_logical,
                sealed.records,
                sealed.logical,
            ) {
                if rows.len() as u64 == room {
                    next = first_record;
                    break;
                }
                rows.push(ExtentRow {
                    sn: held.creator,
                    id: sealed.id,
                    created: sealed.created,
                    first_record,
                    first_logical,
                    ordinal: u32::try_from(ordinal).expect("per-stream extent ordinal fits in u32"),
                    records: sealed.records,
                    logical: sealed.logical,
                    length: sealed.compressed,
                    disks: if instances {
                        sealed
                            .disks
                            .iter()
                            .map(|sn_disk| state.disk_roster[sn_disk.get() as usize])
                            .collect()
                    } else {
                        Vec::new()
                    },
                    selected: None,
                });
            }
            if extent_range_finished(
                range,
                ordinal_number,
                first_record,
                first_logical,
                sealed.records,
                sealed.logical,
            ) {
                break;
            }
            if index + 1 < refs.len() {
                let advanced = cursor
                    .next(|id| {
                        let extent = extents.get(id.get() as usize).ok_or_else(|| {
                            Error::new("stream reference names an unknown extent")
                        })?;
                        Ok((extent.records.number(), extent.logical.number()))
                    })
                    .expect("sealed extent cursor advance is valid");
                assert!(advanced, "next sealed extent exists in the requested range");
            }
        }

        // Include the open extent only when the requested range reaches it. The end of
        // an open extent is unknown, so a range beginning beyond its current base may
        // still be satisfied as it grows.
        let totals = stream_totals(state, held);
        if let Some(open) = held.open_extent(&state.stream_extras, extents) {
            let open = &extents[open.get() as usize];
            let first_record = held.sealed_records;
            let first_logical = totals.logical;
            if range_selects_extent(
                range,
                refs.len() as u64,
                first_record,
                first_logical,
                ERoff::NONE,
                ELoff::NONE,
            ) {
                if rows.len() as u64 == room {
                    if next.is_none() {
                        next = first_record;
                    }
                } else {
                    rows.push(ExtentRow {
                        sn: held.creator,
                        id: open.id,
                        created: open.created,
                        first_record,
                        first_logical,
                        ordinal: u32::try_from(refs.len())
                            .expect("per-stream extent ordinal fits in u32"),
                        records: ERoff::NONE,
                        logical: ELoff::NONE,
                        length: ECoff::NONE,
                        disks: if instances {
                            open.disks
                                .iter()
                                .map(|sn_disk| state.disk_roster[sn_disk.get() as usize])
                                .collect()
                        } else {
                            Vec::new()
                        },
                        selected: None,
                    });
                }
            }
        }

        // What the stream has come to, which only the SN can say: it owns the extent list.
        //
        // ⚠️ **Over the sealed extents, and the open one contributes nothing.** How far the
        // open extent reaches is not knowable here (§6.3), and adding a zero for it would
        // make the total read as complete when it is a stream short of its tail. So a
        // growing stream's totals are *behind*, which is exactly the staleness the DN's
        // cache is allowed (§17.25.1). A sealed stream's logical size is exact;
        // compressed size may change when its stored representation is rewritten.
        (
            ExtentRun {
                stream,
                totals,
                given: ExtentId::of_number(rows.len() as u64).expect("extent row count fits"),
                next,
            },
            rows,
        )
    }

    /// A stream's name, the sealed extent and what it came to: record it and open the next
    /// one, which is one round trip rather than two because whoever saw the seal wants both.
    fn seal_reply(&self, name: StreamName, id: ExtentId) -> Option<Resp> {
        let state = self.global_lock.read();
        // Check the SN-wide table first: sealed extents remain live after their
        // reference is removed from this stream, and sealing one again is a no-op.
        if state.extent_table.is_live(id) && state.extent_table[id.get() as usize].sealed {
            return Some(Resp::ok());
        }
        let Some(stream) = state.stream_map.get(&name) else {
            return Some(Resp::error(Status::NotFound, format!("no {name}")));
        };
        if !stream.deletion.readable(false) {
            return Some(bad("stream is deleted"));
        }
        if stream.open_extent(&state.stream_extras, &state.extent_table) == Some(id) {
            return None;
        }
        if stream.sealed_stream {
            return Some(sealed_reply(&state, stream, Status::Sealed));
        }
        let Some(open) = stream.open_extent(&state.stream_extras, &state.extent_table) else {
            let mut already_sealed = false;
            stream_refs(&state, stream).for_each(|sealed| already_sealed |= sealed == id);
            if already_sealed {
                return Some(Resp::error(Status::Sealed, "extent is already sealed"));
            }
            return Some(Resp::error(Status::BadRequest, "stream has no open extent"));
        };
        let extent = state
            .extent_snapshot(open)
            .expect("sealed stream's open extent has valid instance metadata");
        let first = stream.sealed_records;
        drop(state);
        Some(Resp::from_args(Status::Ok, self.extent_data_args(&extent, first)).id(0))
    }

    fn seal(&self, process: &Process, request: &Req) -> Resp {
        self.seal_with(process, request, |action, next_ids, name, id, next_error| {
            let result = match next_ids {
                Some(ids) => self.commit_ext_action(action, ids),
                None => self.commit_action(action),
            };
            if let Err(error) = result {
                let answer = Resp::error(Status::Internal, error.to_string());
                self.finish_extent_seal_gate(id, answer.clone());
                return answer;
            }
            let answer = self.seal_result(name, next_error);
            self.finish_extent_seal_gate(id, answer.clone());
            answer
        })
    }

    fn seal_async(self: &Arc<Self>, process: &Process, request: &Req, reply: Respond) {
        let sn = Arc::clone(self);
        let workers = process.worker_queue();
        let mut reply = Some(reply);
        let mut queued = false;
        let answer = self.seal_with(process, request, |action, next_ids, name, id, next_error| {
            queued = true;
            let reply = reply.take().expect("seal-extent reply");
            let result_sn = Arc::clone(&sn);
            let done = move |result: Result<()>| {
                let answer = match result {
                    Ok(()) => result_sn.seal_result(name, next_error),
                    Err(error) => Resp::error(Status::Internal, error.to_string()),
                };
                result_sn.finish_extent_seal_gate(id, answer.clone());
                reply.send(answer);
            };
            match next_ids {
                Some(ids) => sn.submit_ext_action(workers, action, ids, done),
                None => sn.submit_action(workers, action, done),
            }
            Resp::ok()
        });
        if !queued {
            reply.expect("unanswered seal-extent reply").send(answer);
        }
    }

    /// Seal a completed extent and publish its empty successor before waking any
    /// appenders waiting for the seal.
    fn seal_before_append_async(
        self: &Arc<Self>,
        process: &Process,
        request: &Req,
        reply: Respond,
    ) {
        let sn = Arc::clone(self);
        let workers = process.worker_queue();
        let mut reply = Some(reply);
        let mut queued = false;
        let answer = self.seal_with(process, request, |action, next_ids, name, id, next_error| {
            queued = true;
            let reply = reply.take().expect("seal-before-append reply");
            let result_sn = Arc::clone(&sn);
            let done = move |result: Result<()>| {
                let answer = match result {
                    Ok(()) => result_sn.seal_result(name, next_error),
                    Err(error) => Resp::error(Status::Internal, error.to_string()),
                };
                result_sn.finish_extent_seal_gate(id, answer.clone());
                reply.send(answer);
            };
            match next_ids {
                Some(ids) => sn.submit_ext_action(workers, action, ids, done),
                None => sn.submit_action(workers, action, done),
            }
            Resp::ok()
        });
        if !queued {
            reply.expect("unanswered seal-before-append reply").send(answer);
        }
    }

    fn seal_with(
        &self,
        process: &Process,
        request: &Req,
        finish: impl FnOnce(
            raft::Action,
            Option<PendingSlots>,
            StreamName,
            ExtentId,
            Option<String>,
        ) -> Resp,
    ) -> Resp {
        let (mut payload, rest) =
            match structure(&request.args(), Op::SealExtent, "a seal-extent request") {
                Ok(value) => value,
                Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
            };
        if !rest.is_empty() {
            return Resp::error(Status::BadRequest, "a seal-extent request has trailing arguments");
        }
        let name = match stream_name(&mut payload) {
            Ok(name) => name,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let id = match payload.extent_id() {
            Ok(id) => id,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        if payload.done().is_ok() {
            if !rest.is_empty() {
                return Resp::error(Status::BadRequest, "seal-stream has trailing arguments");
            }
            if id.is_none() {
                let state = self.global_lock.read();
                let open = state.stream_map.get(&name).and_then(|stream| {
                    stream.open_extent(&state.stream_extras, &state.extent_table)
                });
                if let Some(open) = open {
                    self.finish_extent_seal_gate(
                        open,
                        Resp::error(Status::Internal, "extent seal was aborted"),
                    );
                }
                return Resp::ok();
            }
            return match self.begin_extent_seal_gate(name, id) {
                Ok(_) => Resp::ok(),
                Err(answer) => answer,
            };
        }
        let came_to = match (payload.eroff(), payload.eloff(), payload.ecoff()) {
            (Ok(records), Ok(logical), Ok(compressed)) => Filled { records, logical, compressed },
            _ => {
                return Resp::error(Status::BadRequest, "seal-extent has invalid extent totals");
            }
        };
        if let Err(e) = payload.done() {
            return Resp::error(Status::BadRequest, e.to_string());
        }

        if let Some(answer) = self.seal_reply(name, id) {
            return answer;
        }
        let _serial = self.deleting.lock().expect("SN mutation");
        if let Some(answer) = self.seal_reply(name, id) {
            return answer;
        }
        match self.begin_extent_seal_gate(name, id) {
            Ok(true) => {}
            Ok(false) => {
                return self
                    .seal_reply(name, id)
                    .filter(|answer| answer.status != Status::BadRequest)
                    .unwrap_or_else(Resp::ok);
            }
            Err(answer) => return answer,
        }
        let is_full = {
            let state = self.global_lock.read();
            let stream = &state.stream_map[&name];
            if stream.sealed_records.plus(SRoff::from_extent(came_to.records)).is_err() {
                let answer = Resp::error(Status::BadRequest, "seal-extent record total overflows");
                self.finish_extent_seal_gate(id, answer.clone());
                return answer;
            }
            stream.sealed_len(&state.stream_extras, &state.extent_table) + 1
                >= process.cluster.extents.per_stream
        };

        let mut next = None;
        let mut next_error = None;
        let mut next_ids = None;
        // Choose and reserve placement before proposing SnSeal, so the seal action
        // installs the old extent's final totals and the new empty tail together.
        if !is_full {
            match self.reserve_new_staged_extent() {
                Ok((extent, ids)) => {
                    next_ids = Some(ids);
                    next = Some(extent);
                }
                Err(error) => next_error = Some(error.to_string()),
            }
        }
        let next = match next.map(|extent| self.extent_ref(extent)).transpose() {
            Ok(next) => next,
            Err(error) => {
                if let Some(ids) = next_ids {
                    self.release_extent_id(ids.extent);
                }
                let answer = Resp::error(Status::Internal, error.to_string());
                self.finish_extent_seal_gate(id, answer.clone());
                return answer;
            }
        };
        let action = match sn_action(
            Op::SnSeal,
            &SealCmd {
                name,
                id,
                came_to,
                per_stream: process.cluster.extents.per_stream as u64,
                next,
            },
        ) {
            Ok(action) => action,
            Err(error) => {
                if let Some(ids) = next_ids {
                    self.release_extent_id(ids.extent);
                }
                let answer = Resp::error(Status::Internal, error.to_string());
                self.finish_extent_seal_gate(id, answer.clone());
                return answer;
            }
        };
        finish(action, next_ids, name, id, next_error)
    }

    fn seal_result(&self, name: StreamName, next_error: Option<String>) -> Resp {
        let state = self.global_lock.read();
        let Some(stream) = state.stream_map.get(&name) else {
            return Resp::error(Status::Internal, "Raft removed stream while sealing extent");
        };
        if stream.sealed_stream {
            return sealed_reply(&state, stream, Status::Sealed);
        }
        let Some(open) = stream.open_extent(&state.stream_extras, &state.extent_table) else {
            return Resp::error(
                Status::Internal,
                next_error.unwrap_or_else(|| {
                    "Raft sealed extent without opening its successor".to_string()
                }),
            );
        };
        Resp::from_args(
            Status::Ok,
            Self::extent_data_args_with_roster(
                &state.extent_snapshot(open).expect("open extent has valid instance metadata"),
                stream.sealed_records,
                &state.disk_roster,
            ),
        )
        .id(0)
    }

    fn seal_stream_reply(&self, name: StreamName, id: ExtentId, came_to: Filled) -> Option<Resp> {
        let state = self.global_lock.read();
        let Some(stream) = state.stream_map.get(&name) else {
            return Some(Resp::error(Status::NotFound, format!("no {name}")));
        };
        if !stream.deletion.readable(false) {
            return Some(bad("stream is deleted"));
        }
        if stream.sealed_stream {
            return Some(sealed_reply(&state, stream, Status::Ok));
        }
        if stream.open_extent(&state.stream_extras, &state.extent_table) != Some(id) {
            return Some(Resp::error(Status::BadRequest, "seal-stream named a stale extent"));
        }
        if stream.sealed_records.plus(SRoff::from_extent(came_to.records)).is_err() {
            return Some(Resp::error(Status::BadRequest, "seal-stream record total overflows"));
        }
        None
    }

    fn seal_stream(&self, request: &Req) -> Resp {
        self.seal_stream_with(request, |action, name| {
            if let Err(error) = self.commit_action(action) {
                let answer = Resp::error(Status::Internal, error.to_string());
                self.finish_seal_gate(name, answer.clone());
                return answer;
            }
            let state = self.global_lock.read();
            let answer = sealed_reply(&state, &state.stream_map[&name], Status::Ok);
            let gate_answer = sealed_reply(&state, &state.stream_map[&name], Status::Sealed);
            drop(state);
            self.finish_seal_gate(name, gate_answer);
            answer
        })
    }

    fn seal_stream_async(
        self: &Arc<Self>,
        workers: server::WorkerQueue,
        request: &Req,
        reply: Respond,
    ) {
        let sn = Arc::clone(self);
        let mut reply = Some(reply);
        let mut queued = false;
        let answer = self.seal_stream_with(request, |action, name| {
            queued = true;
            let reply = reply.take().expect("seal-stream reply");
            let result_sn = Arc::clone(&sn);
            sn.submit_action(workers, action, move |result| match result {
                Ok(()) => {
                    let state = result_sn.global_lock.read();
                    let answer = sealed_reply(&state, &state.stream_map[&name], Status::Ok);
                    let gate_answer =
                        sealed_reply(&state, &state.stream_map[&name], Status::Sealed);
                    drop(state);
                    result_sn.finish_seal_gate(name, gate_answer);
                    reply.send(answer);
                }
                Err(error) => {
                    let answer = Resp::error(Status::Internal, error.to_string());
                    result_sn.finish_seal_gate(name, answer.clone());
                    reply.send(answer);
                }
            });
            Resp::ok()
        });
        if !queued {
            reply.expect("unanswered seal-stream reply").send(answer);
        }
    }

    fn seal_stream_with(
        &self,
        request: &Req,
        finish: impl FnOnce(raft::Action, StreamName) -> Resp,
    ) -> Resp {
        let (mut payload, rest) =
            match structure(&request.args(), Op::SealStream, "a seal-stream request") {
                Ok(value) => value,
                Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
            };
        let name = match stream_name(&mut payload) {
            Ok(name) => name,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let id = match payload.extent_id() {
            Ok(id) => id,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        if payload.done().is_ok() {
            if !rest.is_empty() {
                return Resp::error(Status::BadRequest, "seal-stream has trailing arguments");
            }
            if id.is_none() {
                self.finish_seal_gate(
                    name,
                    Resp::error(Status::Internal, "stream seal was aborted"),
                );
                return Resp::ok();
            }
            return self.begin_seal_gate(name, id);
        }
        let came_to = match (payload.eroff(), payload.eloff(), payload.ecoff()) {
            (Ok(records), Ok(logical), Ok(compressed)) => Filled { records, logical, compressed },
            _ => return Resp::error(Status::BadRequest, "seal-stream has invalid extent totals"),
        };
        if !rest.is_empty() || payload.done().is_err() {
            return Resp::error(Status::BadRequest, "seal-stream has trailing arguments");
        }

        if let Some(answer) = self.seal_stream_reply(name, id, came_to) {
            return answer;
        }
        let _serial = self.deleting.lock().expect("SN mutation");
        if let Some(answer) = self.seal_stream_reply(name, id, came_to) {
            return answer;
        }
        let action = match sn_action(Op::SnSealStream, &SealStreamCmd { name, id, came_to }) {
            Ok(action) => action,
            Err(error) => return Resp::error(Status::Internal, error.to_string()),
        };
        finish(action, name)
    }

    /// Returns whether the caller may proceed with the seal. An extent that has
    /// already stopped being open is a successful no-op; a pre-existing gate remains
    /// usable by the request that supplies the completed seal metadata.
    fn begin_extent_seal_gate(
        &self,
        name: StreamName,
        id: ExtentId,
    ) -> std::result::Result<bool, Resp> {
        let mut state = self.global_lock.write();
        let Some(stream) = state.stream_map.get(&name) else {
            return Err(Resp::error(Status::NotFound, format!("no {name}")));
        };
        if !stream.deletion.readable(false) {
            return Err(bad("stream is deleted"));
        }
        if stream.sealed_stream {
            return Ok(false);
        }
        if stream.seal_in_progress() {
            return Err(Resp::error(Status::BadRequest, "stream is already sealing"));
        }
        if stream.open_extent(&state.stream_extras, &state.extent_table) != Some(id) {
            return Ok(false);
        }
        let Some(extent) = state.extent_table.get(id.get() as usize) else {
            return Err(Resp::error(
                Status::Internal,
                "open extent is absent from the extent table",
            ));
        };
        if extent.id != id || extent.sealed {
            return Ok(false);
        }
        if extent.seal_in_progress() {
            return if state.extent_seal_gates.contains_key(&id) {
                Ok(true)
            } else {
                Err(Resp::error(Status::Internal, "extent seal gate has no waiters"))
            };
        }
        let SNState { extent_table, extent_seal_gates, .. } = &mut *state;
        extent_table[id.get() as usize]
            .localflags
            .fetch_or(EXTENT_SEAL_IN_PROGRESS, Ordering::Release);
        extent_seal_gates.insert(id, PendingOpen::default());
        Ok(true)
    }

    fn finish_extent_seal_gate(&self, id: ExtentId, answer: Resp) {
        if id.is_none() {
            return;
        }
        let waiters = {
            let mut state = self.global_lock.write();
            if let Some(extent) = state.extent_table.get(id.get() as usize) {
                extent.localflags.fetch_and(!EXTENT_SEAL_IN_PROGRESS, Ordering::Release);
            }
            state.extent_seal_gates.remove(&id).map_or_else(Vec::new, |pending| pending.take())
        };
        for waiter in waiters {
            waiter.send(answer.clone());
        }
    }

    fn begin_seal_gate(&self, name: StreamName, id: ExtentId) -> Resp {
        let mut state = self.global_lock.write();
        if let Some(stream) = state.stream_map.get(&name) {
            if !stream.deletion.readable(false) {
                return bad("stream is deleted");
            }
            if stream.sealed_stream {
                return sealed_reply(&state, stream, Status::Sealed);
            }
            if stream.open_extent(&state.stream_extras, &state.extent_table) != Some(id) {
                return Resp::error(Status::BadRequest, "seal-stream named a stale extent");
            }
            if stream.seal_in_progress() {
                return Resp::ok();
            }
        } else {
            return Resp::error(Status::NotFound, format!("no {name}"));
        }
        let Some(extent) = state.extent_table.get(id.get() as usize) else {
            return Resp::error(Status::Internal, "open extent is absent from the extent table");
        };
        if extent.id != id || extent.sealed {
            return Resp::error(Status::BadRequest, "seal-stream named a non-open extent");
        }
        if extent.seal_in_progress() {
            return Resp::error(Status::Internal, "extent seal gate has no stream gate");
        }
        let SNState { stream_map, extent_table, seal_gates, .. } = &mut *state;
        let stream = stream_map.get_mut(&name).expect("stream validated above");
        stream.localflags.fetch_or(STREAM_SEAL_IN_PROGRESS, Ordering::Release);
        extent_table[id.get() as usize]
            .localflags
            .fetch_or(EXTENT_SEAL_IN_PROGRESS, Ordering::Release);
        seal_gates.insert(name, SealGate { extent: id, waiters: PendingOpen::default() });
        Resp::ok()
    }

    fn finish_seal_gate(&self, name: StreamName, answer: Resp) {
        let waiters = {
            let mut state = self.global_lock.write();
            if let Some(stream) = state.stream_map.get(&name) {
                stream.localflags.fetch_and(!STREAM_SEAL_IN_PROGRESS, Ordering::Release);
            }
            state.seal_gates.remove(&name).map_or_else(Vec::new, |gate| {
                if let Some(extent) = state.extent_table.get(gate.extent.get() as usize) {
                    extent.localflags.fetch_and(!EXTENT_SEAL_IN_PROGRESS, Ordering::Release);
                }
                gate.waiters.take()
            })
        };
        for waiter in waiters {
            waiter.send(answer.clone());
        }
    }

    /// Seal the stream's open extent and name the next one, both under the shared
    /// lock, so a request that finds the extent already sealed gets the extent that
    /// replaced it rather than an error.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    fn close(
        &self,
        name: StreamName,
        id: ExtentId,
        came_to: Filled,
        second: TimeSec,
        instances: usize,
        per_stream: usize,
    ) -> std::result::Result<Placed, Full> {
        let disk_count = self.global_lock.read().disk_roster.len();
        let mut state = self.global_lock.write();
        let SNState {
            stream_map,
            stream_extras,
            extent_table,
            reference_tree_pool,
            extents,
            sealed,
            sealed_streams,
            ..
        } = &mut *state;
        let map = stream_map;
        let Some(held) = map.get_mut(&name) else {
            return Err(Full::from(Error::new(format!("no {name}"))));
        };
        // Only whoever names the open extent seals it. Two appends can find the same
        // extent full at once, and the second one has nothing left to do.
        if !held.deletion.readable(false) {
            return Err(Full::from(Error::new("stream is deleted")));
        }
        if held.open_extent(stream_extras, extent_table) == Some(id) {
            let extent = id;
            let sealed_records = held
                .sealed_records
                .plus(SRoff::from_extent(came_to.records))
                .expect("stream record position fits");
            push_sealed_reference(
                held,
                stream_extras,
                reference_tree_pool,
                extent_table,
                extent,
                came_to.records,
                came_to.logical,
                came_to.compressed,
            )
            .map_err(Full::from)?;
            held.sealed_records = sealed_records;
            {
                let data = &mut extent_table[extent.get() as usize];
                data.records = came_to.records;
                data.logical = came_to.logical;
                data.compressed = came_to.compressed;
                data.sealed = true;
            }
            *sealed += 1;
            self.sealed.fetch_add(1, Ordering::Relaxed);
            if held.sealed_len(stream_extras, extent_table) >= per_stream {
                held.sealed_stream = true;
                *sealed_streams += 1;
                self.sealed_streams.fetch_add(1, Ordering::Relaxed);
            }
        }
        if held.sealed_stream {
            return Err(Full::records(held.sealed_records));
        }
        self.appendable(
            extent_table,
            held,
            extents,
            stream_extras,
            reference_tree_pool,
            disk_count,
            second,
            instances,
        )
        .map_err(Full::from)
    }

    /// The stream's open extent, allocating one if it has none.
    #[cfg(test)]
    fn open(
        &self,
        name: StreamName,
        second: TimeSec,
        instances: usize,
    ) -> std::result::Result<Placed, Full> {
        let disk_count = self.global_lock.read().disk_roster.len();
        let mut state = self.global_lock.write();
        let SNState {
            stream_map, extent_table, extents, stream_extras, reference_tree_pool, ..
        } = &mut *state;
        let map = stream_map;
        let Some(held) = map.get_mut(&name) else {
            return Err(Full::from(Error::new(format!("no {name}"))));
        };
        if held.sealed_stream {
            return Err(Full::records(held.sealed_records));
        }
        self.appendable(
            extent_table,
            held,
            extents,
            stream_extras,
            reference_tree_pool,
            disk_count,
            second,
            instances,
        )
        .map_err(Full::from)
    }

    /// The extent this stream can be appended to, named here if there is not one.
    ///
    /// **The shared state write lock is held across allocation, so requests for one new
    /// extent produce one extent**: whoever gets the lock does the work and the rest
    /// wait and are handed the same answer. That is what stops a burst of
    /// appends to a fresh stream — or to one that has just sealed — from opening an
    /// extent apiece.
    ///
    /// ⚠️ When opening an extent has to be recorded durably, this becomes a wait on
    /// somebody else's round trip, and blocking a worker per waiter would be the wrong
    /// shape — the waiters must attach to the one in flight instead.
    #[cfg(test)]
    fn appendable(
        &self,
        extents: &mut ExtentTable,
        held: &mut SnStream,
        count: &mut u64,
        stream_extras: &mut StreamExtraTable,
        reference_tree_pool: &ReferenceTreePool,
        disk_count: usize,
        second: TimeSec,
        instances: usize,
    ) -> Result<Placed> {
        if !held.deletion.readable(false) {
            return Err(Error::new("stream is deleted"));
        }
        // Where the open extent starts is the stream's running total, whether the extent
        // was already there or is being made now.
        let first = held.sealed_records;
        if let Some(id) = held.open_extent(stream_extras, extents) {
            return Ok(Placed {
                extent: extents[id.get() as usize]
                    .snapshot(&[])
                    .expect("test append extent has no EXTRA instances"),
                first,
            });
        }
        let disks = pick_disks(disk_count, instances)?;
        let extent = ExtentData {
            deletion: Flags::live(),
            sealed: false,
            id: ExtentId::NONE,
            stage: StageId::NONE,
            created: second,
            records: ERoff::ZERO,
            logical: ELoff::ZERO,
            compressed: ECoff::ZERO,
            instance_flags: initial_instance_flags(&disks),
            disks,
        };
        let id = extents
            .insert(Extent::from_data(extent))
            .map_err(|error| Error::new(format!("allocate SN extent slot: {error}")))?;
        let extent = extents[id.get() as usize]
            .snapshot(&[])
            .expect("test append extent has no EXTRA instances");
        set_open_tail(held, stream_extras, reference_tree_pool, extents, id)?;
        *count += 1;
        self.extents.fetch_add(1, Ordering::Relaxed);
        Ok(Placed { extent, first })
    }
}

fn range_selects_extent(
    range: InfoRange,
    ordinal: u64,
    first_record: SRoff,
    first_logical: SLoff,
    records: ERoff,
    logical: ELoff,
) -> bool {
    if range.length == 0 {
        return false;
    }
    let (start, length) = match range.metric {
        InfoMetric::Records => {
            (first_record.number(), records.is_some().then_some(records.number()))
        }
        InfoMetric::Logical => {
            (first_logical.number(), logical.is_some().then_some(u64::from(logical.get())))
        }
        InfoMetric::Extents => (ordinal, Some(1)),
    };
    match length {
        Some(0) => false,
        Some(length) => {
            u128::from(start) < range.end()
                && u128::from(start) + u128::from(length) > u128::from(range.start)
        }
        None => range.end() > u128::from(start),
    }
}

fn extent_range_finished(
    range: InfoRange,
    ordinal: u64,
    first_record: SRoff,
    first_logical: SLoff,
    records: ERoff,
    logical: ELoff,
) -> bool {
    let (start, length) = match range.metric {
        InfoMetric::Records => (
            u128::from(first_record.number()),
            records.is_some().then(|| u128::from(records.number())),
        ),
        InfoMetric::Logical => (
            u128::from(first_logical.number()),
            logical.is_some().then(|| u128::from(logical.get())),
        ),
        InfoMetric::Extents => (u128::from(ordinal), Some(1)),
    };
    start >= range.end() || length.is_some_and(|length| start + length >= range.end())
}

impl Host for SN {
    type Application = SNState;
    type Done = OpenDone;

    fn apply_client(
        &self,
        state: &mut SNState,
        context: raft::execution::Context<'_>,
        action: &raft::Action,
        done: &mut Vec<Self::Done>,
    ) -> Result<()> {
        self.learn_action_disks(state, action)?;
        let local_ids = if matches!(action.op, Op::SnOpen | Op::SnSeal) {
            self.pending_extents
                .lock()
                .map_err(|_| Error::new("pending extent lock poisoned"))?
                .remove(&extent_action_key(action))
        } else {
            None
        };
        let local_stage_create = if action.op == Op::SnCreateStage {
            self.pending_stage_creates
                .lock()
                .map_err(|_| Error::new("pending stage-create lock poisoned"))?
                .remove(&extent_action_key(action))
        } else {
            None
        };
        let local_id = local_ids.map(|ids| ids.extent);
        let local_stage_id = local_stage_create;
        let disks = match action.op {
            Op::SnEnDiskSync => {
                let en = match action.op {
                    Op::SnEnDiskSync => {
                        let command: EnDiskSyncCmd = raft::codec::decode(&action.fields)?;
                        command.en
                    }
                    _ => unreachable!(),
                };
                state.disk_roster.iter().filter(|(disk_en, _)| *disk_en == en).copied().collect()
            }
            Op::SnEnInstanceSync
            | Op::SnCreateStage
            | Op::SnOpen
            | Op::SnSeal
            | Op::SnSealStream => state.disk_roster.clone(),
            _ => Vec::new(),
        };
        let mut local_used = false;
        let mut stage_changes = StageChanges::default();
        let open_before = if action.op == Op::SnOpen {
            let command: OpenCmd = raft::codec::decode(&action.fields)?;
            let first = state
                .stream_map
                .get(&command.name)
                .map_or(SRoff::ZERO, |stream| stream.sealed_records);
            Some((command.name, command.extent.id, first))
        } else {
            None
        };
        let result = apply_sn_slot_with_changes(
            state,
            context.index,
            context.now,
            action,
            &disks,
            local_id,
            local_stage_id,
            &mut local_used,
            self.config.queue_warm_sync_updates,
            self.config.queue_new_extent_instance_updates,
            &mut stage_changes,
        );
        if let Some(ids) = local_ids {
            if result.is_err() || !local_used {
                release_extent_id(&mut state.extent_table, ids.extent);
            }
        }
        if let Some(stage) = local_stage_create
            && (result.is_err() || !local_used)
        {
            release_stage_id(&mut state.stage_table, stage);
        }
        result?;
        if local_used && matches!(action.op, Op::SnOpen | Op::SnSeal) {
            self.stage_planner.lock().expect("SN stage planner").creations.record();
        }
        if let Some(stage) = stage_changes.created {
            let total = state.stage_table.live_count();
            let desired = self.desired_stage_count(total, state.disk_roster.len());
            common::logi!(
                "SN staging area created",
                "stage {}, total {}, desired {}",
                stage.get(),
                total,
                desired
            );
        }
        if !stage_changes.deleted.is_empty() {
            let total = state.stage_table.live_count();
            let desired = self.desired_stage_count(total, state.disk_roster.len());
            common::logi!(
                "SN staging areas deleted",
                "stages {:?}, total {}, desired {}",
                stage_changes.deleted,
                total,
                desired
            );
        }
        if action.op == Op::SnOpen {
            let (name, id, first) = open_before.expect("SnOpen captured its completion state");
            if let Some(pending) = state.pending_opens.remove(&name) {
                let extent = state
                    .extent_table
                    .is_live(id)
                    .then(|| state.extent_snapshot(id).expect("opened extent metadata is valid"))
                    .map(|extent| (extent, first));
                done.push(OpenDone { waiters: pending.take(), extent });
            }
        }
        Ok(())
    }

    fn finish_apply(&self, state: &SNState) {
        self.streams.store(state.streams, Ordering::Relaxed);
        self.extents.store(state.extents, Ordering::Relaxed);
        self.sealed.store(state.sealed, Ordering::Relaxed);
        self.sealed_streams.store(state.sealed_streams, Ordering::Relaxed);
    }

    fn complete_apply(&self, opened: Vec<Self::Done>) {
        // Do not write responses while holding the application write lock.
        for OpenDone { waiters, extent } in opened {
            let answer = extent.map_or_else(
                || Resp::error(Status::Internal, "Raft opened no extent"),
                |(extent, first)| self.extent_reply(extent, first),
            );
            for waiter in waiters {
                waiter.send(answer.clone());
            }
        }
    }

    fn prepare_primary(&self, _node: &mut raft::Node) -> Result<()> {
        Ok(())
    }

    fn checkpoint_actions(
        &self,
        _state: &raft::State,
        _application: &Self::Application,
    ) -> Result<Vec<raft::Entry>> {
        Ok(Vec::new())
    }

    fn can_checkpoint(&self, _state: &raft::State) -> bool {
        true
    }

    fn copy_ck_files(&self) -> bool {
        true
    }

    fn checkpoint_writer<'a>(
        &self,
        state: &raft::State,
        snapshot: &raft::Snapshot,
        application: &'a Self::Application,
        mark: raft::journal::CheckpointMark,
        now: u64,
    ) -> Result<Option<raft::journal::CheckpointWriter<'a>>> {
        let status = raft::checkpoint::RaftStatus::capture(state, snapshot)?;
        let disks = application.disk_roster.clone();
        let sequence = mark.sequence();
        let workers = self.config.raft.checkpoint_workers;
        Ok(Some(Box::new(move |file| {
            checkpoint::write(file, &status, application, &disks, sequence, now, workers)
        })))
    }

    fn peer_message(&self) -> Option<raft::Action> {
        None
    }

    fn receive_client(&self, _process: &Process, _action: raft::Action) -> Result<Resp> {
        Err(Error::new("SN has no Raft client actions yet"))
    }

    fn dispatch_forwarded(&self, process: &Process, request: &Req) -> Resp {
        self.answer_local(process, request)
    }

    fn dispatch_forwarded_async(
        &self,
        process: Arc<Process>,
        request: Req,
        done: Box<dyn FnOnce(Resp) + Send + 'static>,
    ) {
        let Some(sn) = self.service_arc() else {
            return done(Resp::error(Status::Internal, "SN Raft host stopped"));
        };
        let done = Respond::new(done);
        match request.op() {
            Op::CreateStream => sn.create_async(process.worker_queue(), &request, done),
            Op::SoftDeleteStream | Op::DeleteStream => {
                sn.delete_stream_async(&process, &request, done)
            }
            Op::OpenExtent => sn.open_to(
                &process,
                &request,
                OpenWaiter::Callback { workers: process.worker_queue(), done },
            ),
            Op::ConcatStreams => sn.concat_streams_async(process.worker_queue(), &request, done),
            Op::SealStream => sn.seal_stream_async(process.worker_queue(), &request, done),
            Op::SealExtent => sn.seal_async(&process, &request, done),
            _ => done.send(sn.answer_local(&process, &request)),
        }
    }

    fn forwardable(&self, op: Op) -> bool {
        !matches!(op, Op::Raft | Op::ForwardRequest) && SERVES.contains(&op)
    }

    fn registered_endpoint(&self, _name: &str) -> Option<std::net::SocketAddr> {
        None
    }
}

fn main() {
    let result = server::main(|process| {
        let config = SNConfig::load(&process.config.service_config)?;
        let runtime = RaftSettings::for_process(process, &config.raft)?;
        SN::with_runtime(
            config,
            process.cluster.extents.per_stream,
            SnId::new(process.entry.number()),
            Vec::new(),
            &process.config.data_dir.join("raft"),
            runtime,
        )
    });
    if let Err(e) = result {
        eprintln!("sn: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn extent_creation_ema_averages_loop_counts_and_resets_the_counter() {
        let mut ema = ExtentRateEma::default();
        for _ in 0..5 {
            ema.record();
        }
        ema.update(5, 60);
        assert_eq!(ema.pending_creations, 0);
        assert!((ema.average_creations - 5.0 / 12.0).abs() < 1e-12);

        for _ in 0..600 {
            for _ in 0..5 {
                ema.record();
            }
            ema.update(5, 60);
        }
        assert_eq!(ema.pending_creations, 0);
        assert!((ema.average_creations - 5.0).abs() < 1e-9);

        let before_empty_loop = ema.average_creations;
        ema.update(5, 60);
        assert_eq!(ema.pending_creations, 0);
        assert!((ema.average_creations - before_empty_loop * 11.0 / 12.0).abs() < 1e-12);
    }

    #[test]
    fn stage_target_compares_average_loop_count_with_total_stages() {
        // Five creates per five-second loop is one create per second, so one
        // stage is sufficient at the configured maximum rate of one per second.
        assert_eq!(target_stage_count(5.0, 0, 100, 5, 1.0, 0.01), 1);

        // Thirty creates per five-second loop needs six stages at one per second.
        assert_eq!(target_stage_count(30.0, 3, 100, 5, 1.0, 0.01), 6);
        // If total stages already satisfy the maximum and minimum rate limits,
        // preserve the current total; below the minimum, allow it to drain to one.
        assert_eq!(target_stage_count(30.0, 8, 100, 5, 1.0, 0.01), 8);
        assert_eq!(target_stage_count(0.0, 8, 100, 5, 1.0, 0.01), 1);
    }

    fn counts(extras: &ExtentExtraTable, extent: &Extent) -> (u32, u32) {
        extras.counts(extent)
    }

    fn retain(extras: &mut ExtentExtraTable, extent: &mut Extent) {
        extras.retain(extent).unwrap();
    }

    fn extent_refs(state: &SNState, ids: Vec<ExtentId>) -> ExtentRefs {
        ExtentRefs::from_ids(&state.reference_tree_pool, ids, |id| {
            let extent = state
                .extent_table
                .get(id.get() as usize)
                .ok_or_else(|| Error::new("test extent reference is unknown"))?;
            Ok((
                extent.records.number(),
                extent.logical.number(),
                SCoff::from_extent(extent.compressed).number(),
            ))
        })
        .unwrap()
    }

    fn set_stream_extent_ids(state: &mut SNState, stream: &mut SnStream, ids: Vec<ExtentId>) {
        for id in &ids {
            state.extent_table[id.get() as usize].sealed = true;
        }
        let tail = ids.last().copied().unwrap_or(ExtentId::NONE);
        if ids.len() > 1 {
            let references = extent_refs(state, ids);
            let SNState { stream_extras, reference_tree_pool, .. } = state;
            stream_extras
                .install(
                    stream,
                    Extra {
                        retain_until: TimeSec::EPOCH,
                        references: StreamExtra { tail, extents: references },
                    },
                    reference_tree_pool,
                )
                .unwrap();
        } else {
            stream.tail_or_extra = tail.get();
        }
    }

    fn extent_ref_ids(state: &SNState, stream: &SnStream) -> Vec<ExtentId> {
        let refs = stream_refs(state, stream);
        (0..refs.len()).map(|index| refs.get(index).expect("valid test reference index")).collect()
    }

    #[test]
    fn shared_extent_waits_for_retained_streams_after_all_live_references_are_gone() {
        use common::time::TimeIntSec64;
        let sn = sn_with_stream(0, 7);
        let source = named(0, 7);
        let other = named(0, 9);
        let placed = sn.open(source, TimeSec::new(1_000_000), 4).unwrap();
        let id = placed.extent.id;
        {
            let mut state = sn.global_lock.write();
            state.streams += 1;
            let original = &state.stream_map[&source];
            let mut snapshot = SnStream::with_flags(other, original.creator, original.deletion);
            snapshot.tail_or_extra = original.tail_or_extra;
            snapshot.sealed_records = original.sealed_records;
            snapshot.sealed_stream = original.sealed_stream;
            put_stream(&mut state.stream_map, other, snapshot);
        }
        sn.streams.fetch_add(1, Ordering::Relaxed);
        {
            let mut state = sn.global_lock.write();
            let SNState { extent_table, extent_extras, .. } = &mut *state;
            retain(extent_extras, &mut extent_table[id.get() as usize]);
            // No network in this unit test; the live test verifies instance fanout.
            let extent = &mut extent_table[id.get() as usize];
            extent.disks = [SnDiskId::NONE; INLINE_EXTENT_INSTANCES];
            extent.instance_flags = [0; INLINE_EXTENT_INSTANCES];
            extent.instance_count = 0;
        }
        let process = testing::process();
        let request = |name, retention, hard| {
            Delete { target: Target::Stream(name), retention, hard }.request().unwrap()
        };
        let before = sn.on_raft(|_, node| Ok(node.state().commit)).unwrap();
        assert_eq!(
            sn.delete_stream(&process, &request(source, None, true)).status,
            Status::BadRequest
        );
        assert_eq!(sn.on_raft(|_, node| Ok(node.state().commit)).unwrap(), before);
        assert_eq!(
            sn.delete_stream(&process, &request(source, Some(TimeIntSec64::MIN), false)).status,
            Status::Ok
        );
        assert_eq!(
            sn.delete_stream(&process, &request(other, Some(TimeIntSec64::MIN), true)).status,
            Status::Ok
        );
        {
            let state = sn.global_lock.read();
            let SNState { extent_table, extent_extras, .. } = &*state;
            let table = extent_table;
            let extent = &table[id.get() as usize];
            assert_eq!(counts(extent_extras, extent).0, 0);
            assert_eq!(counts(extent_extras, extent).1, 1);
            assert!(extent.deletion.soft_deleted());
            assert!(!extent.deletion.deleted());
        }
        assert_eq!(sn.delete_stream(&process, &request(source, None, true)).status, Status::Ok);
        assert_eq!(sn.delete_stream(&process, &request(source, None, true)).status, Status::Ok);
        let state = sn.global_lock.read();
        let SNState { extent_table, extent_extras, .. } = &*state;
        let table = extent_table;
        assert!(table[id.get() as usize].deletion.retired());
        assert_eq!(counts(extent_extras, &table[id.get() as usize]).1, 0);
    }
    #[test]
    fn concat_rolls_back_reference_increments_on_overflow() {
        let sn = sn_with_stream(0, 7);
        seal_for_concat(&sn, named(0, 7));
        let id = {
            let state = sn.global_lock.read();
            let stream = &state.stream_map[&named(0, 7)];
            stream.tail(&state.stream_extras)
        };
        {
            let mut state = sn.global_lock.write();
            let SNState { extent_table, extent_extras, .. } = &mut *state;
            retain(extent_extras, &mut extent_table[id.get() as usize]);
            extent_extras
                .get(&extent_table[id.get() as usize])
                .unwrap()
                .references
                .hard
                .store(u32::MAX - 1, Ordering::Relaxed);
        }
        let before = sn.on_raft(|_, node| Ok(node.state().commit)).unwrap();
        let response = sn.concat_streams(&concat_request(named(0, 9), named(0, 7), named(0, 7)));
        assert_eq!(response.status, Status::BadRequest);
        assert_eq!(sn.on_raft(|_, node| Ok(node.state().commit)).unwrap(), before);
        let state = sn.global_lock.read();
        let SNState { extent_table, extent_extras, .. } = &*state;
        let table = extent_table;
        let extent = &table[id.get() as usize];
        assert_eq!(counts(extent_extras, extent).1, u32::MAX - 1);
        assert_eq!(extent.records, ERoff::new(12));
    }

    #[test]
    fn extent_reference_counts_are_atomic() {
        let extent = &common::deletion::ReferenceCounts::default();
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(move || {
                    for _ in 0..1000 {
                        extent.retain().unwrap();
                        assert!(!extent.release().unwrap());
                    }
                });
            }
        });
        assert_eq!(extent.hard.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn extent_layout() {
        assert_eq!(std::mem::size_of::<Extent>(), 56);
        assert_eq!(align_of::<Extent>(), 8);
        assert!(!Flags::default().is_valid());
    }

    #[test]
    fn extent_instances_spill_to_extra_and_return_inline() {
        let mut extent = Extent::blank();
        extent.deletion = Flags::live();
        extent.id = ExtentId::FIRST;
        extent.created = TimeSec::new(42);
        let mut extras = ExtentExtraTable::new().unwrap();

        assert_eq!(extent.instance_count, 0);
        assert!(!extent.deletion.extra());
        assert!(extras.auxiliary(&extent).is_none());
        assert!(extent.instances(&[]).unwrap().next().is_none());

        for disk in 0..4 {
            extent
                .set_instance(&mut extras, SnDiskId::new(disk), common::instance::STAGED)
                .unwrap();
        }
        assert_eq!(extent.instance_count, 4);
        assert!(!extent.deletion.extra());
        assert!(extras.auxiliary(&extent).is_none());

        extent.set_instance(&mut extras, SnDiskId::new(4), common::instance::STAGED).unwrap();
        assert_eq!(extent.instance_count, 5);
        assert!(extent.deletion.extra());
        assert_eq!(extras.auxiliary(&extent).unwrap().len(), EXTENT_INSTANCE_BYTES);

        extent.set_instance(&mut extras, SnDiskId::new(5), common::instance::STAGED).unwrap();
        assert_eq!(extent.instance_count, 6);
        assert!(extent.deletion.extra());
        assert_eq!(extras.auxiliary(&extent).unwrap().len(), 2 * EXTENT_INSTANCE_BYTES);

        extent.remove_instance(&mut extras, SnDiskId::new(5)).unwrap();
        assert_eq!(extent.instance_count, 5);
        assert!(extent.deletion.extra());
        assert_eq!(extras.auxiliary(&extent).unwrap().len(), EXTENT_INSTANCE_BYTES);

        extent.remove_instance(&mut extras, SnDiskId::new(4)).unwrap();
        assert_eq!(extent.instance_count, 4);
        assert!(!extent.deletion.extra());
        assert!(extras.auxiliary(&extent).is_none());

        let instances: Vec<_> = extent.instances(&[]).unwrap().collect();
        assert_eq!(
            instances,
            (0..4).map(|disk| (SnDiskId::new(disk), common::instance::STAGED)).collect::<Vec<_>>()
        );
    }

    #[test]
    fn extent_id_reuse_waits_for_delayed_pool_reclamation() {
        let mut config = testing::sn_config();
        config.max_extents = 4;
        let sn = SN::new(config, 10, SnId::FIRST, default_disks()).unwrap();
        let mut stream = SnStream::new(TimeSec::new(100), SnId::FIRST);
        let disk_count = sn.global_lock.read().disk_roster.len();
        let live = {
            let mut state = sn.global_lock.write();
            let SNState { extent_table, extents, stream_extras, reference_tree_pool, .. } =
                &mut *state;
            sn.appendable(
                extent_table,
                &mut stream,
                extents,
                stream_extras,
                reference_tree_pool,
                disk_count,
                TimeSec::new(100),
                4,
            )
            .unwrap()
            .extent
            .id
        };

        let state = sn.global_lock.read();
        let table = &state.extent_table;
        assert!(table[live.get() as usize].deletion.is_valid());
        assert!(table.pool.issued_blocks() >= 2);
        let spare = table.alloc_id().unwrap();
        assert_ne!(spare, live);
        assert!(table.pool.issued_blocks() as usize > spare.get() as usize);
        let pointer = unsafe { table.base.as_ptr().add(spare.get() as usize) };
        assert!(!unsafe { (*pointer).deletion.is_valid() });
        // Model the extent's delete routine clearing Valid before the pool
        // sees the block. Pool reuse must leave it alone.
        unsafe {
            (*pointer).deletion.set_valid();
            (*pointer).deletion.clear_valid();
        }
        assert!(!unsafe { (*pointer).deletion.is_valid() });
        drop(state);
        {
            let state = sn.global_lock.write();
            state.extent_table.release_id(spare).unwrap();
            assert!(!state.extent_table.is_free(spare).unwrap());
            state.extent_table.advance(1);
            state.extent_table.reclaim_ready();
            assert!(!state.extent_table.is_free(spare).unwrap());
            state.extent_table.advance(2);
            state.extent_table.reclaim_ready();
            assert!(state.extent_table.is_free(spare).unwrap());
        }
        let state = sn.global_lock.read();
        state.extent_table.reserve_id(spare).unwrap();
        assert!(!unsafe {
            (*state.extent_table.base.as_ptr().add(spare.get() as usize)).deletion.is_valid()
        });
    }

    #[test]
    fn big_map() {
        let table = ExtentTable::new(1_073_741_824).unwrap();
        assert_eq!(table.pool.block_bytes(), std::mem::size_of::<Extent>());
        assert_eq!(table.pool.issued_blocks(), 1);
        assert!(!unsafe { (*table.base.as_ptr()).deletion.is_valid() });
    }

    #[test]
    fn extent_rows_keep_extent_measures_while_stream_totals_widen() {
        let sn = SN::new(testing::sn_config(), 10, SnId::FIRST, Vec::new()).unwrap();
        let mut state = sn.global_lock.write();
        let extent = state
            .extent_table
            .insert(Extent::from_data(ExtentData {
                deletion: Flags::live(),
                sealed: true,
                id: ExtentId::FIRST,
                stage: StageId::NONE,
                records: ERoff::new(7),
                created: TimeSec::new(100),
                disks: Vec::new(),
                instance_flags: Vec::new(),
                logical: ELoff::MAX,
                compressed: ECoff::new(123),
            }))
            .unwrap();
        let mut stream = SnStream::new(TimeSec::new(100), SnId::FIRST);
        set_stream_extent_ids(&mut state, &mut stream, vec![extent, extent]);
        stream.sealed_records = SRoff::new(14);
        stream.sealed_stream = true;
        drop(state);
        let state = sn.global_lock.read();
        let (run, rows) = sn.run_of(
            &state,
            &stream,
            StreamId::FIRST,
            InfoRange { metric: InfoMetric::Records, start: 0, length: u64::MAX },
            10,
            false,
        );
        assert_eq!(run.totals.extents, ExtentId::new(2));
        assert_eq!(run.given, ExtentId::new(2));
        assert_eq!(run.totals.logical, SLoff::new(2 * ELoff::MAX.number()));
        assert_eq!(run.totals.compressed, SCoff::new(246));
        let response = sealed_reply(&state, &stream, Status::Sealed);
        let (done, rest) = StreamDone::of_args(response.args()).unwrap();
        assert!(rest.is_empty());
        assert_eq!(done.records, SRoff::new(14));
        assert_eq!(done.totals, run.totals);
        for row in rows {
            assert_eq!(
                (row.records, row.logical, row.length),
                (ERoff::new(7), ELoff::MAX, ECoff::new(123))
            );
        }
    }

    #[test]
    fn object_info_range_lists_only_the_extents_it_intersects() {
        let sn = SN::new(testing::sn_config(), 10, SnId::FIRST, Vec::new()).unwrap();
        let mut stream = SnStream::new(TimeSec::new(100), SnId::FIRST);
        let ids = {
            let mut state = sn.global_lock.write();
            let mut ids = Vec::new();
            for (records, logical, compressed) in
                [(4, 10, 8), (4, 20, 15), (4, 30, 24), (4, 40, 32)]
            {
                ids.push(
                    state
                        .extent_table
                        .insert(Extent::from_data(ExtentData {
                            deletion: Flags::live(),
                            sealed: true,
                            id: ExtentId::FIRST,
                            stage: StageId::NONE,
                            records: ERoff::new(records),
                            created: TimeSec::new(100),
                            disks: Vec::new(),
                            instance_flags: Vec::new(),
                            logical: ELoff::new(logical),
                            compressed: ECoff::new(compressed),
                        }))
                        .unwrap(),
                );
            }
            set_stream_extent_ids(&mut state, &mut stream, ids.clone());
            ids
        };
        stream.sealed_records = SRoff::new(16);
        stream.sealed_stream = true;

        let cases = [
            (InfoRange { metric: InfoMetric::Records, start: 5, length: 3 }, vec![ids[1]]),
            (InfoRange { metric: InfoMetric::Records, start: 3, length: 6 }, ids[0..3].to_vec()),
            (InfoRange { metric: InfoMetric::Logical, start: 11, length: 19 }, vec![ids[1]]),
            (InfoRange { metric: InfoMetric::Logical, start: 25, length: 10 }, ids[1..3].to_vec()),
            (InfoRange { metric: InfoMetric::Extents, start: 1, length: 1 }, vec![ids[1]]),
        ];
        for (range, expected) in cases {
            let state = sn.global_lock.read();
            let (run, rows) = sn.run_of(&state, &stream, StreamId::FIRST, range, 10, false);
            assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), expected, "{range:?}");
            assert_eq!(run.given.number() as usize, expected.len(), "{range:?}");
        }
    }

    #[test]
    fn listing_continuation_advances_through_sealed_extents_and_into_the_open_one() {
        let sn = SN::new(testing::sn_config(), 10, SnId::FIRST, Vec::new()).unwrap();
        let mut stream = SnStream::new(TimeSec::new(100), SnId::FIRST);
        let mut ids = Vec::new();
        for _ in 0..4 {
            ids.push(
                sn.global_lock
                    .write()
                    .extent_table
                    .insert(Extent::from_data(ExtentData {
                        deletion: Flags::live(),
                        sealed: false,
                        id: ExtentId::FIRST,
                        stage: StageId::NONE,
                        records: ERoff::new(7),
                        created: TimeSec::new(100),
                        disks: Vec::new(),
                        instance_flags: Vec::new(),
                        logical: ELoff::new(100),
                        compressed: ECoff::new(80),
                    }))
                    .unwrap(),
            );
        }
        {
            let mut state = sn.global_lock.write();
            state.extent_table[ids[1].get() as usize].sealed = true;
            state.extent_table[ids[2].get() as usize].sealed = true;
            set_stream_extent_ids(&mut state, &mut stream, vec![ids[1], ids[2]]);
        }
        {
            let mut state = sn.global_lock.write();
            let SNState { stream_extras, reference_tree_pool, extent_table, .. } = &mut *state;
            set_open_tail(&mut stream, stream_extras, reference_tree_pool, extent_table, ids[3])
                .unwrap();
        }
        stream.sealed_records = SRoff::new(14);
        let mut from = 0;
        for (id, first, next) in [
            (ids[1], SRoff::ZERO, SRoff::new(7)),
            (ids[2], SRoff::new(7), SRoff::new(14)),
            (ids[3], SRoff::new(14), SRoff::NONE),
        ] {
            let state = sn.global_lock.read();
            let (run, rows) = sn.run_of(
                &state,
                &stream,
                StreamId::FIRST,
                InfoRange {
                    metric: InfoMetric::Records,
                    start: from,
                    length: u64::MAX.saturating_sub(from),
                },
                1,
                false,
            );
            assert_eq!(run.totals.extents, ExtentId::new(3));
            assert_eq!(rows.len(), 1);
            assert_eq!((rows[0].id, rows[0].first_record), (id, first));
            assert_eq!(run.next, next);
            from = run.next.number();
        }
        let state = sn.global_lock.read();
        let (run, rows) = sn.run_of(
            &state,
            &stream,
            StreamId::FIRST,
            InfoRange { metric: InfoMetric::Records, start: 7, length: u64::MAX - 7 },
            0,
            false,
        );
        assert!(rows.is_empty());
        assert_eq!(run.totals.extents, ExtentId::new(3));
        assert_eq!(run.next, SRoff::new(7));
    }

    /// What an extent came to, for a test that does not care about the difference between
    /// a logical length and a compressed one. Anything testing #94's distinction says both.
    fn came(records: u64, compressed: u64) -> Filled {
        Filled {
            records: ERoff::new(records as u32),
            logical: ELoff::new(compressed as u32),
            compressed: ECoff::new(compressed as u32),
        }
    }

    use std::mem::size_of;

    #[test]
    fn extent_references_are_four_bytes() {
        assert_eq!(size_of::<ExtentId>(), 4);
        assert_eq!(size_of::<Extent>(), 64);
    }

    #[test]
    fn cold_instance_sync_discovers_an_en_instance() {
        let (mut state, roster, id, mut modeled_en, now, scn, _) = sync_test_fixture(1);
        let en = EnId::FIRST;
        let append =
            Filled { records: ERoff::new(2), logical: ELoff::new(8), compressed: ECoff::new(6) };
        for disk in [DiskId::FIRST, DiskId::new(1)] {
            assert_eq!(modeled_en.append(disk, id, MADE, append, true, now).unwrap(), append);
        }
        let EnInstanceSyncPlan::Sync(kind, requests) =
            plan_en_instance_sync(state.ens.get(&en), now, 100)
        else {
            panic!("new EN disks should need cold sync");
        };
        assert!(matches!(kind, EnSyncKind::Cold));
        assert!(requests.iter().all(|request| request.updates.is_empty()));

        let response = modeled_en.receive_sync(kind, now, &requests, 100).unwrap();
        apply_modeled_sync(&mut state, &roster, en, kind, now, scn, response).unwrap();

        let extent = &state.extent_table[id.get() as usize];
        let instances: Vec<_> = state.extent_instances(extent).unwrap().collect();
        assert_eq!(
            instances.iter().map(|(disk, _)| *disk).collect::<Vec<_>>(),
            [SnDiskId::new(0), SnDiskId::new(1)]
        );
        assert!(state.disk_extent_indexes.contains((en, DiskId::new(1)), id));
        assert_eq!(
            (extent.logical, extent.compressed, extent.records),
            (append.logical, append.compressed, append.records)
        );
        assert!(instances.iter().all(|(_, flags)| flags & common::instance::STAGED != 0));
    }

    #[test]
    fn warm_instance_sync_applies_and_acknowledges_sn_seal_correction() {
        let (mut state, roster, id, mut modeled_en, cold_at, scn, name) = sync_test_fixture(2);
        let en = EnId::FIRST;
        let EnInstanceSyncPlan::Sync(cold_kind, cold_requests) =
            plan_en_instance_sync(state.ens.get(&en), cold_at, 100)
        else {
            panic!("new EN disks should need cold sync");
        };
        assert!(matches!(cold_kind, EnSyncKind::Cold));
        let cold_response =
            modeled_en.receive_sync(cold_kind, cold_at, &cold_requests, 100).unwrap();
        apply_modeled_sync(&mut state, &roster, en, cold_kind, cold_at, scn, cold_response)
            .unwrap();

        let warm_at = after_seconds(
            cold_at,
            testing::sn_config().en_warm_sync_interval_sec.saturating_add(1),
        );
        let appended =
            Filled { records: ERoff::new(3), logical: ELoff::new(12), compressed: ECoff::new(8) };
        for disk in [DiskId::FIRST, DiskId::new(1)] {
            modeled_en.append(disk, id, name.created, appended, true, warm_at).unwrap();
        }
        let EnInstanceSyncPlan::Sync(append_kind, append_requests) =
            plan_en_instance_sync(state.ens.get(&en), warm_at, 100)
        else {
            panic!("new EN appends should make warm sync due");
        };
        assert!(matches!(append_kind, EnSyncKind::Warm));
        let append_response =
            modeled_en.receive_sync(append_kind, warm_at, &append_requests, 100).unwrap();
        apply_modeled_sync(&mut state, &roster, en, append_kind, warm_at, scn, append_response)
            .unwrap();
        let extent = &state.extent_table[id.get() as usize];
        assert_eq!(
            (extent.logical, extent.compressed, extent.records),
            (appended.logical, appended.compressed, appended.records)
        );

        let seal_at = after_seconds(
            warm_at,
            testing::sn_config().en_warm_sync_interval_sec.saturating_add(1),
        );
        let totals = modeled_en.force_seal_local(DiskId::FIRST, id, name.created, seal_at).unwrap();
        assert_eq!(totals, appended);
        let seal = sn_action(
            Op::SnSeal,
            &SealCmd { name, id, came_to: totals, per_stream: 10, next: None },
        )
        .unwrap();
        let mut local_used = false;
        apply_sn_slot(&mut state, 3, seal_at, &seal, &roster, None, None, &mut local_used).unwrap();

        let secondary = state.ens.get(&en).unwrap().disks.get(DiskId::new(1)).unwrap();
        assert_eq!(secondary.pending_updates.len(), 1);
        let EnInstanceSyncPlan::Sync(warm_kind, warm_requests) =
            plan_en_instance_sync(state.ens.get(&en), seal_at, 100)
        else {
            panic!("seal correction should make warm sync due");
        };
        assert!(matches!(warm_kind, EnSyncKind::Warm));
        assert_eq!(warm_requests[1].updates.len(), 1);

        let warm_response =
            modeled_en.receive_sync(warm_kind, seal_at, &warm_requests, 100).unwrap();
        assert!(warm_response.cold_sync_required.is_empty());
        assert!(
            warm_response.mismatches.is_empty(),
            "EN-applied seal corrections need no mismatch row"
        );
        assert_eq!(warm_response.statuses[1].update_ack, warm_requests[1].updates[0].sequence);
        apply_modeled_sync(&mut state, &roster, en, warm_kind, seal_at, scn, warm_response)
            .unwrap();

        let extent = &state.extent_table[id.get() as usize];
        assert!(extent.sealed);
        assert_eq!(
            (extent.logical, extent.compressed, extent.records),
            (totals.logical, totals.compressed, totals.records)
        );
        assert!(
            state
                .extent_instances(extent)
                .unwrap()
                .all(|(_, flags)| flags & common::instance::SEALED != 0)
        );
        assert!(
            state
                .ens
                .get(&en)
                .unwrap()
                .disks
                .get(DiskId::new(1))
                .unwrap()
                .pending_updates
                .is_empty()
        );
        let secondary = modeled_en.disks.get(&DiskId::new(1)).unwrap();
        assert!(secondary.extents[0].sync.sealed);
        assert_eq!(secondary.extents[0].sync.logical, totals.logical);
    }

    #[test]
    fn unchanged_sync_nonce_allows_warm_sync() {
        let (mut state, roster, _, mut modeled_en, cold_at, scn, _) = sync_test_fixture(2);
        let en = EnId::FIRST;
        complete_modeled_cold_sync(&mut state, &roster, en, &mut modeled_en, cold_at, scn);

        let warm_at = after_seconds(
            cold_at,
            testing::sn_config().en_warm_sync_interval_sec.saturating_add(1),
        );
        let EnInstanceSyncPlan::Sync(kind, requests) =
            plan_en_instance_sync(state.ens.get(&en), warm_at, 100)
        else {
            panic!("unchanged nonce should leave warm sync due");
        };
        assert!(matches!(kind, EnSyncKind::Warm));
        for request in &requests {
            assert_eq!(request.cursor.nonce, modeled_en.disks.get(&request.disk).unwrap().nonce);
        }
        let response = modeled_en.receive_sync(kind, warm_at, &requests, 100).unwrap();
        assert!(response.cold_sync_required.is_empty());
        assert!(response.mismatches.is_empty(), "healthy instance checks should be silent");
        assert_eq!(response.completed, vec![DiskId::FIRST, DiskId::new(1)]);
        apply_modeled_sync(&mut state, &roster, en, kind, warm_at, scn, response).unwrap();
        assert!(matches!(
            plan_en_instance_sync(state.ens.get(&en), warm_at, 100),
            EnInstanceSyncPlan::None
        ));
    }

    #[test]
    fn warm_sync_reports_missing_and_incomplete_instances_only() {
        let (mut state, roster, id, mut modeled_en, cold_at, scn, name) = sync_test_fixture(2);
        let en = EnId::FIRST;
        complete_modeled_cold_sync(&mut state, &roster, en, &mut modeled_en, cold_at, scn);

        let warm_at = after_seconds(
            cold_at,
            testing::sn_config().en_warm_sync_interval_sec.saturating_add(1),
        );
        for disk in [DiskId::FIRST, DiskId::new(1)] {
            queue_en_instance_update(
                &mut state,
                en,
                disk,
                id,
                name.created,
                EnInstanceUpdateKind::CheckExists,
                warm_at,
                true,
            )
            .unwrap();
        }
        modeled_en.disks.get_mut(&DiskId::FIRST).unwrap().extents.clear();
        modeled_en
            .set_instance_flags(
                DiskId::new(1),
                id,
                name.created,
                common::instance::STAGED | common::instance::INCOMPLETE,
                warm_at,
            )
            .unwrap();

        let EnInstanceSyncPlan::Sync(kind, requests) =
            plan_en_instance_sync(state.ens.get(&en), warm_at, 100)
        else {
            panic!("warm sync should be due");
        };
        let response = modeled_en.receive_sync(kind, warm_at, &requests, 100).unwrap();
        assert_eq!(response.mismatches.len(), 2);
        assert!(
            response
                .mismatches
                .iter()
                .any(|row| { row.disk == DiskId::FIRST && row.id == id && row.actual.is_none() })
        );
        assert!(response.mismatches.iter().any(|row| {
            row.disk == DiskId::new(1)
                && row.id == id
                && row.actual.is_some_and(|actual| actual.flags & common::instance::INCOMPLETE != 0)
        }));
        apply_modeled_sync(&mut state, &roster, en, kind, warm_at, scn, response).unwrap();

        let sn_disk_0 = SnDiskId::new(0);
        let sn_disk_1 = SnDiskId::new(1);
        let extent = &state.extent_table[id.get() as usize];
        assert!(!state.extent_instances(extent).unwrap().any(|(disk, _)| disk == sn_disk_0));
        assert!(state.extent_instances(extent).unwrap().any(|(disk, flags)| {
            disk == sn_disk_1 && flags & common::instance::INCOMPLETE != 0
        }));
        assert!(!state.disk_extent_indexes.contains((en, DiskId::FIRST), id));
        assert!(state.disk_extent_indexes.contains((en, DiskId::new(1)), id));
    }

    #[test]
    fn en_nonce_change_forces_cold_sync() {
        let (mut state, roster, _, mut modeled_en, cold_at, scn, _) = sync_test_fixture(2);
        let en = EnId::FIRST;
        complete_modeled_cold_sync(&mut state, &roster, en, &mut modeled_en, cold_at, scn);

        let changed_disk = DiskId::FIRST;
        modeled_en.change_nonce(changed_disk, [0xa5; 16]);
        let warm_at = after_seconds(
            cold_at,
            testing::sn_config().en_warm_sync_interval_sec.saturating_add(1),
        );
        let EnInstanceSyncPlan::Sync(warm_kind, warm_requests) =
            plan_en_instance_sync(state.ens.get(&en), warm_at, 100)
        else {
            panic!("EN nonce change should be detected by the due warm sync");
        };
        assert!(matches!(warm_kind, EnSyncKind::Warm));
        assert_ne!(
            warm_requests.iter().find(|request| request.disk == changed_disk).unwrap().cursor.nonce,
            modeled_en.disks.get(&changed_disk).unwrap().nonce
        );
        let warm_response =
            modeled_en.receive_sync(warm_kind, warm_at, &warm_requests, 100).unwrap();
        assert_eq!(warm_response.cold_sync_required, vec![changed_disk]);
        assert_eq!(warm_response.completed, vec![DiskId::new(1)]);
        apply_modeled_sync(&mut state, &roster, en, warm_kind, warm_at, scn, warm_response)
            .unwrap();

        let EnInstanceSyncPlan::Sync(cold_kind, cold_requests) =
            plan_en_instance_sync(state.ens.get(&en), warm_at, 100)
        else {
            panic!("EN nonce mismatch should schedule an immediate cold sync");
        };
        assert!(matches!(cold_kind, EnSyncKind::Cold));
        assert_eq!(cold_requests.len(), 1);
        assert_eq!(cold_requests[0].disk, changed_disk);
    }

    #[test]
    fn sn_nonce_change_forces_cold_sync() {
        let (mut state, roster, _, mut modeled_en, cold_at, scn, _) = sync_test_fixture(2);
        let en = EnId::FIRST;
        complete_modeled_cold_sync(&mut state, &roster, en, &mut modeled_en, cold_at, scn);

        let changed_disk = DiskId::FIRST;
        let disk = state.ens.get_mut(&en).unwrap().disks.get_mut(changed_disk).unwrap();
        disk.warm.nonce = [0x5a; 16];
        let warm_at = after_seconds(
            cold_at,
            testing::sn_config().en_warm_sync_interval_sec.saturating_add(1),
        );
        let EnInstanceSyncPlan::Sync(warm_kind, warm_requests) =
            plan_en_instance_sync(state.ens.get(&en), warm_at, 100)
        else {
            panic!("SN nonce change should leave warm sync due");
        };
        assert!(matches!(warm_kind, EnSyncKind::Warm));
        assert_ne!(
            warm_requests.iter().find(|request| request.disk == changed_disk).unwrap().cursor.nonce,
            modeled_en.disks.get(&changed_disk).unwrap().nonce
        );
        let warm_response =
            modeled_en.receive_sync(warm_kind, warm_at, &warm_requests, 100).unwrap();
        assert_eq!(warm_response.cold_sync_required, vec![changed_disk]);
        assert_eq!(warm_response.completed, vec![DiskId::new(1)]);
        apply_modeled_sync(&mut state, &roster, en, warm_kind, warm_at, scn, warm_response)
            .unwrap();

        let EnInstanceSyncPlan::Sync(cold_kind, cold_requests) =
            plan_en_instance_sync(state.ens.get(&en), warm_at, 100)
        else {
            panic!("SN nonce mismatch should schedule an immediate cold sync");
        };
        assert!(matches!(cold_kind, EnSyncKind::Cold));
        assert_eq!(cold_requests.len(), 1);
        assert_eq!(cold_requests[0].disk, changed_disk);
    }

    #[test]
    fn cold_instance_sync_continues_across_pages() {
        const PAGE_SIZE: usize = 2;
        let (mut state, roster, _, mut modeled_en, cold_at, scn, _) = sync_test_fixture(2);
        let en = EnId::FIRST;
        let ids = [ExtentId::FIRST, ExtentId::new(1), ExtentId::new(2)];
        add_sync_test_extent(
            &mut state,
            &roster,
            &mut modeled_en,
            ExtentId::new(1),
            &[DiskId::FIRST, DiskId::new(1)],
        );
        add_sync_test_extent(
            &mut state,
            &roster,
            &mut modeled_en,
            ExtentId::new(2),
            &[DiskId::new(1)],
        );

        let mut pages = 0;
        loop {
            let EnInstanceSyncPlan::Sync(kind, requests) =
                plan_en_instance_sync(state.ens.get(&en), cold_at, PAGE_SIZE)
            else {
                panic!("cold sync should remain due until all pages are applied");
            };
            assert!(matches!(kind, EnSyncKind::Cold));
            let response = modeled_en.receive_sync(kind, cold_at, &requests, PAGE_SIZE).unwrap();
            assert!(response.extents.len() <= PAGE_SIZE);
            if pages == 0 {
                assert_eq!(response.completed.as_slice(), &[DiskId::FIRST]);
                assert_eq!(response.partial.map(|partial| partial.0), Some(DiskId::new(1)));
                assert!(!response.extents.iter().any(|extent| extent.disk == DiskId::new(1)));
            }
            let partial = response.partial.is_some();
            apply_modeled_sync(&mut state, &roster, en, kind, cold_at, scn, response).unwrap();
            pages += 1;
            if !partial {
                break;
            }
            assert_eq!(state.ens.get(&en).unwrap().next_cold_sync, Some(cold_at));
        }

        assert_eq!(pages, 3, "cold inventory should require three small pages");
        assert_eq!(
            state.ens.get(&en).unwrap().next_cold_sync,
            Some(after_seconds(cold_at, testing::sn_config().en_cold_sync_interval_sec))
        );
        for id in ids.into_iter().take(2) {
            assert!(state.disk_extent_indexes.contains((en, DiskId::FIRST), id));
            assert!(state.disk_extent_indexes.contains((en, DiskId::new(1)), id));
        }
        assert!(!state.disk_extent_indexes.contains((en, DiskId::FIRST), ids[2]));
        assert!(state.disk_extent_indexes.contains((en, DiskId::new(1)), ids[2]));
    }

    #[test]
    fn warm_instance_sync_continues_across_pages() {
        const PAGE_SIZE: usize = 2;
        let (mut state, roster, _, mut modeled_en, cold_at, scn, _) = sync_test_fixture(2);
        let en = EnId::FIRST;
        let ids = [ExtentId::FIRST, ExtentId::new(1), ExtentId::new(2)];
        add_sync_test_extent(
            &mut state,
            &roster,
            &mut modeled_en,
            ExtentId::new(1),
            &[DiskId::FIRST, DiskId::new(1)],
        );
        add_sync_test_extent(
            &mut state,
            &roster,
            &mut modeled_en,
            ExtentId::new(2),
            &[DiskId::new(1)],
        );
        complete_modeled_cold_sync(&mut state, &roster, en, &mut modeled_en, cold_at, scn);

        let warm_at = after_seconds(
            cold_at,
            testing::sn_config().en_warm_sync_interval_sec.saturating_add(1),
        );
        assert!(state.ens.get(&en).unwrap().next_warm_sync.unwrap().past(warm_at));
        let mut expected = HashMap::new();
        for (index, id) in ids.into_iter().enumerate() {
            let addition = Filled {
                records: ERoff::new(1),
                logical: ELoff::new(10 + index as u32),
                compressed: ECoff::new(7 + index as u32),
            };
            expected.insert(id, addition);
            let disks: &[DiskId] = if id == ExtentId::new(2) {
                &[DiskId::new(1)]
            } else {
                &[DiskId::FIRST, DiskId::new(1)]
            };
            for &disk in disks {
                modeled_en.append(disk, id, MADE, addition, true, warm_at).unwrap();
            }
        }

        let mut pages = 0;
        loop {
            let EnInstanceSyncPlan::Sync(kind, requests) =
                plan_en_instance_sync(state.ens.get(&en), warm_at, PAGE_SIZE)
            else {
                panic!("warm sync should remain due until all pages are applied");
            };
            assert!(matches!(kind, EnSyncKind::Warm));
            let response = modeled_en.receive_sync(kind, warm_at, &requests, PAGE_SIZE).unwrap();
            assert!(response.extents.len() <= PAGE_SIZE);
            if pages == 0 {
                assert_eq!(response.completed.as_slice(), &[DiskId::FIRST]);
                assert_eq!(response.partial.map(|partial| partial.0), Some(DiskId::new(1)));
                assert!(!response.extents.iter().any(|extent| extent.disk == DiskId::new(1)));
            }
            let partial = response.partial.is_some();
            apply_modeled_sync(&mut state, &roster, en, kind, warm_at, scn, response).unwrap();
            pages += 1;
            if !partial {
                break;
            }
            assert!(state.ens.get(&en).unwrap().next_warm_sync.unwrap().past(warm_at));
        }

        assert_eq!(pages, 3, "warm changes should require three small pages");
        assert_eq!(
            state.ens.get(&en).unwrap().next_warm_sync,
            Some(after_seconds(warm_at, testing::sn_config().en_warm_sync_interval_sec))
        );
        for (id, expected) in expected {
            let extent = &state.extent_table[id.get() as usize];
            assert_eq!(
                (extent.logical, extent.compressed, extent.records),
                (expected.logical, expected.compressed, expected.records)
            );
        }
    }

    #[test]
    fn modeled_en_tracks_marks_and_needs_seal_for_failure_mode_tests() {
        let (_, _, id, mut modeled_en, now, _, name) = sync_test_fixture(2);
        let disk = DiskId::new(1);
        let append =
            Filled { records: ERoff::new(4), logical: ELoff::new(16), compressed: ECoff::new(9) };
        modeled_en.append(disk, id, name.created, append, false, now).unwrap();
        assert_eq!(
            modeled_en.local_marks(disk, id, name.created).unwrap(),
            (append, Filled::default())
        );

        modeled_en
            .set_instance_flags(
                disk,
                id,
                name.created,
                common::instance::STAGED | common::instance::NEEDS_SEAL,
                after_seconds(now, 1),
            )
            .unwrap();
        assert!(
            modeled_en
                .append(disk, id, name.created, came(1, 1), false, after_seconds(now, 2))
                .is_err()
        );

        let force_sealed =
            modeled_en.force_seal_local(disk, id, name.created, after_seconds(now, 3)).unwrap();
        assert_eq!(force_sealed, append);
        let extent = &modeled_en.disks.get(&disk).unwrap().extents[0].sync;
        assert!(extent.sealed);
        assert_eq!(extent.instance_flags & common::instance::NEEDS_SEAL, 0);
        assert_ne!(extent.instance_flags & common::instance::SEALED, 0);

        let deleted_id = ExtentId::new(2);
        modeled_en.create_extent(disk, deleted_id, name.created, after_seconds(now, 4)).unwrap();
        modeled_en
            .set_deletion(
                disk,
                deleted_id,
                name.created,
                Flags::from_bits(0x0a).unwrap(),
                after_seconds(now, 5),
            )
            .unwrap();
        assert!(
            modeled_en
                .append(disk, deleted_id, name.created, came(1, 1), false, after_seconds(now, 6))
                .is_err()
        );
    }

    use super::*;
    use common::ids::RangeId;
    use common::offset::{ECoff, ELoff};
    use common::testing;

    struct ModeledEnDisk {
        nonce: [u8; 16],
        cold_sync_required: bool,
        highwater: u64,
        last_update: u64,
        extents: Vec<ModeledExtent>,
    }

    struct ModeledExtent {
        sync: EnSyncExtent,
        durable: Filled,
    }

    struct ModeledEn {
        disks: HashMap<DiskId, ModeledEnDisk>,
    }

    impl ModeledEn {
        fn new(disks: &[DiskId]) -> Self {
            Self {
                disks: disks
                    .iter()
                    .copied()
                    .map(|disk| {
                        (
                            disk,
                            ModeledEnDisk {
                                nonce: [disk.get() as u8 + 1; 16],
                                cold_sync_required: false,
                                highwater: 0,
                                last_update: 0,
                                extents: Vec::new(),
                            },
                        )
                    })
                    .collect(),
            }
        }

        fn change_nonce(&mut self, disk: DiskId, nonce: [u8; 16]) {
            let held = self.disks.get_mut(&disk).expect("modeled EN disk");
            held.nonce = nonce;
            held.cold_sync_required = true;
        }

        fn create_extent(
            &mut self,
            disk: DiskId,
            id: ExtentId,
            created: TimeSec,
            updated: TimeSec,
        ) -> Result<()> {
            let held = self.disks.get_mut(&disk).expect("modeled EN disk");
            if id.is_none() {
                return Err(Error::new("modeled EN cannot create ExtentId::NONE"));
            }
            if let Some(existing) = held.extents.iter().find(|row| row.sync.id == id) {
                return if existing.sync.created == created {
                    Ok(())
                } else {
                    Err(Error::new("modeled EN extent ID was reused while live"))
                };
            }
            held.highwater += 1;
            held.extents.push(ModeledExtent {
                sync: EnSyncExtent {
                    disk,
                    frame: held.highwater,
                    updated,
                    id,
                    created,
                    deletion: Flags::live(),
                    sealed: false,
                    logical: ELoff::ZERO,
                    compressed: ECoff::ZERO,
                    records: ERoff::ZERO,
                    instance_flags: common::instance::STAGED,
                },
                durable: Filled::default(),
            });
            held.extents.sort_by_key(|row| (row.sync.frame, row.sync.id));
            Ok(())
        }

        fn append(
            &mut self,
            disk: DiskId,
            id: ExtentId,
            created: TimeSec,
            addition: Filled,
            locally_durable: bool,
            updated: TimeSec,
        ) -> Result<Filled> {
            let held = self.disks.get_mut(&disk).expect("modeled EN disk");
            let at = held
                .extents
                .iter()
                .position(|row| row.sync.id == id && row.sync.created == created)
                .ok_or_else(|| Error::new("modeled EN append names no extent"))?;
            let current = &held.extents[at];
            if current.sync.sealed
                || !current.sync.deletion.readable(false)
                || current.sync.instance_flags
                    & (common::instance::CORRUPT
                        | common::instance::INCOMPLETE
                        | common::instance::NEEDS_SEAL)
                    != 0
            {
                return Err(Error::new("modeled EN extent is not appendable"));
            }
            let totals = Filled {
                records: current.sync.records.plus(addition.records)?,
                logical: current.sync.logical.plus(addition.logical)?,
                compressed: current.sync.compressed.plus(addition.compressed)?,
            };
            held.highwater += 1;
            let frame = held.highwater;
            let extent = &mut held.extents[at];
            extent.sync.frame = frame;
            extent.sync.updated = updated;
            extent.sync.logical = totals.logical;
            extent.sync.compressed = totals.compressed;
            extent.sync.records = totals.records;
            if locally_durable {
                extent.durable = totals;
            }
            Ok(totals)
        }

        fn local_marks(
            &self,
            disk: DiskId,
            id: ExtentId,
            created: TimeSec,
        ) -> Result<(Filled, Filled)> {
            let held = self.disks.get(&disk).expect("modeled EN disk");
            let extent = held
                .extents
                .iter()
                .find(|row| row.sync.id == id && row.sync.created == created)
                .ok_or_else(|| Error::new("modeled EN mark request names no extent"))?;
            let written = Filled {
                records: extent.sync.records,
                logical: extent.sync.logical,
                compressed: extent.sync.compressed,
            };
            Ok((written, extent.durable))
        }

        fn set_instance_flags(
            &mut self,
            disk: DiskId,
            id: ExtentId,
            created: TimeSec,
            flags: u8,
            updated: TimeSec,
        ) -> Result<()> {
            if flags & !common::instance::ALL != 0 {
                return Err(Error::new("modeled EN instance has unknown flags"));
            }
            let held = self.disks.get_mut(&disk).expect("modeled EN disk");
            let at = held
                .extents
                .iter()
                .position(|row| row.sync.id == id && row.sync.created == created)
                .ok_or_else(|| Error::new("modeled EN flag update names no extent"))?;
            held.highwater += 1;
            let frame = held.highwater;
            let extent = &mut held.extents[at].sync;
            extent.instance_flags = flags;
            extent.sealed = flags & common::instance::SEALED != 0;
            extent.frame = frame;
            extent.updated = updated;
            Ok(())
        }

        fn set_deletion(
            &mut self,
            disk: DiskId,
            id: ExtentId,
            created: TimeSec,
            deletion: Flags,
            updated: TimeSec,
        ) -> Result<()> {
            if !deletion.is_valid() {
                return Err(Error::new("modeled EN deletion flags are invalid"));
            }
            let held = self.disks.get_mut(&disk).expect("modeled EN disk");
            let at = held
                .extents
                .iter()
                .position(|row| row.sync.id == id && row.sync.created == created)
                .ok_or_else(|| Error::new("modeled EN deletion names no extent"))?;
            held.highwater += 1;
            let frame = held.highwater;
            let extent = &mut held.extents[at].sync;
            extent.deletion = deletion;
            extent.frame = frame;
            extent.updated = updated;
            Ok(())
        }

        /// Simulate the EN-local part of normal or failure-mode sealing. Callers
        /// can inspect written and durable marks before choosing the SN seal point.
        fn force_seal_local(
            &mut self,
            disk: DiskId,
            id: ExtentId,
            created: TimeSec,
            updated: TimeSec,
        ) -> Result<Filled> {
            let (written, _) = self.local_marks(disk, id, created)?;
            let held = self.disks.get_mut(&disk).expect("modeled EN disk");
            let at = held
                .extents
                .iter()
                .position(|row| row.sync.id == id && row.sync.created == created)
                .expect("EN extent was found for its marks");
            held.highwater += 1;
            let frame = held.highwater;
            let extent = &mut held.extents[at].sync;
            extent.sealed = true;
            extent.instance_flags &= !common::instance::NEEDS_SEAL;
            extent.instance_flags |= common::instance::SEALED;
            extent.frame = frame;
            extent.updated = updated;
            Ok(written)
        }

        /// In-memory EN action model: consume SN's per-disk cursors and corrections,
        /// apply them to EN-owned instance state, then derive the sync result from it.
        fn receive_sync(
            &mut self,
            kind: EnSyncKind,
            sync_time: TimeSec,
            requests: &[EnInstanceSyncDisk],
            maximum: usize,
        ) -> Result<EnInstanceSyncResult> {
            let mut result = EnInstanceSyncResult {
                completed: Vec::new(),
                cold_sync_required: Vec::new(),
                partial: None,
                requested: requests.to_vec(),
                statuses: Vec::new(),
                extents: Vec::new(),
                mismatches: Vec::new(),
            };
            let maximum = maximum.clamp(1, 10_000);
            let mut emitted = 0;

            for request in requests {
                let held = self
                    .disks
                    .get_mut(&request.disk)
                    .ok_or_else(|| Error::new("sync request names an unknown modeled EN disk"))?;
                if kind == EnSyncKind::Warm
                    && (request.cursor.nonce != held.nonce || held.cold_sync_required)
                {
                    result.cold_sync_required.push(request.disk);
                    result.statuses.push(EnSyncDiskStatus {
                        disk: request.disk,
                        nonce: held.nonce,
                        highwater: held.highwater,
                        update_ack: 0,
                    });
                    continue;
                }

                let mut update_ack = 0;
                if kind == EnSyncKind::Warm {
                    for update in &request.updates {
                        if update.sequence <= held.last_update {
                            update_ack = update.sequence;
                            continue;
                        }
                        let at = held.extents.iter().position(|row| row.sync.id == update.id);
                        let (changed, updated_state) = match update.kind {
                            EnInstanceUpdateKind::Delete { hard, .. } => {
                                let changed = at.is_some_and(|at| {
                                    let extent = &mut held.extents[at].sync;
                                    if extent.created != update.created || extent.deletion.retired()
                                    {
                                        return false;
                                    }
                                    let bits = if hard { 0x0c } else { 0x0b };
                                    let deletion =
                                        Flags::from_bits(bits).expect("valid delete flags");
                                    if extent.deletion == deletion {
                                        false
                                    } else {
                                        extent.deletion = deletion;
                                        true
                                    }
                                });
                                (changed, None)
                            }
                            kind => {
                                let actual = at.map(|at| {
                                    let extent = held.extents[at].sync;
                                    EnSyncInstanceState {
                                        created: extent.created,
                                        deletion: extent.deletion,
                                        sealed: extent.sealed,
                                        logical: extent.logical,
                                        compressed: extent.compressed,
                                        records: extent.records,
                                        flags: extent.instance_flags,
                                    }
                                });
                                let correction = match kind {
                                    EnInstanceUpdateKind::CheckExists => {
                                        common::instance_sync::Correction::CheckExists
                                    }
                                    EnInstanceUpdateKind::Seal { logical, compressed, records } => {
                                        common::instance_sync::Correction::Seal {
                                            logical,
                                            compressed,
                                            records,
                                        }
                                    }
                                    EnInstanceUpdateKind::Corrupt => {
                                        common::instance_sync::Correction::Corrupt
                                    }
                                    EnInstanceUpdateKind::Delete { .. } => unreachable!(),
                                };
                                match common::instance_sync::apply(
                                    update.created,
                                    actual,
                                    correction,
                                ) {
                                    common::instance_sync::Outcome::Applied { state, changed } => {
                                        (changed, Some(state))
                                    }
                                    common::instance_sync::Outcome::Mismatch { actual } => {
                                        result.mismatches.push(EnInstanceSyncMismatch {
                                            disk: request.disk,
                                            id: update.id,
                                            created: update.created,
                                            actual,
                                        });
                                        (false, None)
                                    }
                                }
                            }
                        };
                        if changed && let (Some(at), Some(state)) = (at, updated_state) {
                            let extent = &mut held.extents[at].sync;
                            extent.deletion = state.deletion;
                            extent.sealed = state.sealed;
                            extent.logical = state.logical;
                            extent.compressed = state.compressed;
                            extent.records = state.records;
                            extent.instance_flags = state.flags;
                        }
                        if changed {
                            held.highwater += 1;
                            let frame = held.highwater;
                            let extent = &mut held.extents
                                [at.expect("changed correction has instance")]
                            .sync;
                            extent.frame = frame;
                            extent.updated = sync_time;
                        }
                        held.last_update = update.sequence;
                        update_ack = update.sequence;
                    }
                } else if !request.updates.is_empty() {
                    return Err(Error::new("cold sync request unexpectedly has corrections"));
                }

                let target_frame = request.cursor.scan_until.unwrap_or(held.highwater);
                let mut extents: Vec<_> = held
                    .extents
                    .iter()
                    .map(|extent| extent.sync)
                    .filter(|extent| !extent.deletion.retired())
                    .filter(|extent| match kind {
                        EnSyncKind::Cold => extent.id >= request.cursor.start_extent,
                        EnSyncKind::Warm => {
                            !request.cursor.start_extent.is_none()
                                && (extent.frame, extent.id)
                                    >= (request.cursor.start_frame, request.cursor.start_extent)
                                && extent.frame <= target_frame
                        }
                        EnSyncKind::Disks => false,
                    })
                    .collect();
                match kind {
                    EnSyncKind::Cold => extents.sort_by_key(|extent| extent.id),
                    EnSyncKind::Warm => extents.sort_by_key(|extent| (extent.frame, extent.id)),
                    EnSyncKind::Disks => {
                        return Err(Error::new("disk sync is not an instance sync"));
                    }
                }
                let remaining = maximum.saturating_sub(emitted);
                let complete = extents.len() <= remaining;
                let served = extents.len().min(remaining);
                result.extents.extend(extents.iter().take(served).copied());
                emitted += served;
                result.statuses.push(EnSyncDiskStatus {
                    disk: request.disk,
                    nonce: held.nonce,
                    highwater: if kind == EnSyncKind::Warm { target_frame } else { held.highwater },
                    update_ack,
                });
                if complete {
                    result.completed.push(request.disk);
                } else {
                    let next = extents[served];
                    result.partial = Some(match kind {
                        EnSyncKind::Cold => (request.disk, 0, held.highwater, next.id),
                        EnSyncKind::Warm => (request.disk, next.frame, target_frame, next.id),
                        EnSyncKind::Disks => {
                            return Err(Error::new("disk sync is not an instance sync"));
                        }
                    });
                }
                if kind == EnSyncKind::Cold && complete {
                    held.cold_sync_required = false;
                }
                if !complete {
                    break;
                }
            }
            let mut seen_mismatches = HashSet::new();
            result
                .mismatches
                .retain(|mismatch| seen_mismatches.insert((mismatch.disk, mismatch.id)));
            Ok(result)
        }
    }

    fn sync_test_fixture(
        known_disks: usize,
    ) -> (SNState, Vec<(EnId, DiskId)>, ExtentId, ModeledEn, TimeSec, Scn, StreamName) {
        let en = EnId::FIRST;
        let disks = [DiskId::FIRST, DiskId::new(1)];
        let roster = vec![
            (en, disks[0]),
            (en, disks[1]),
            (EnId::new(1), DiskId::FIRST),
            (EnId::new(1), DiskId::new(1)),
        ];
        let sync_time = TimeSec::new(1_000_000);
        let sync_scn = Scn::new(11);
        let mut state = SNState::new(16).unwrap();
        apply_en_disk_sync(
            &mut state,
            EnDiskSyncCmd {
                en,
                sync_time,
                sync_scn,
                disks: disks
                    .iter()
                    .copied()
                    .map(|disk| EnDiskSyncRow {
                        disk,
                        total_bytes: 1024.0,
                        used_bytes: 0.0,
                        status: EnDiskStatus::Ready,
                    })
                    .collect(),
            },
            &roster,
        )
        .unwrap();

        let name = named(17, 23);
        put_stream(&mut state.stream_map, name, empty_stream());
        state.streams = 1;
        let known_sn_disks: Vec<_> = (0..known_disks).map(|at| SnDiskId::new(at as u32)).collect();
        let extent = ExtentData {
            deletion: Flags::live(),
            sealed: false,
            logical: ELoff::ZERO,
            compressed: ECoff::ZERO,
            id: ExtentId::FIRST,
            stage: StageId::FIRST,
            records: ERoff::ZERO,
            created: name.created,
            disks: known_sn_disks,
            instance_flags: vec![common::instance::STAGED; known_disks],
        };
        ensure_test_stage(&mut state, StageId::FIRST).unwrap();
        insert_sync_test_extent(&mut state, name, extent, &roster).unwrap();

        let id = ExtentId::FIRST;
        let mut modeled_en = ModeledEn::new(&disks);
        for disk in disks {
            modeled_en.create_extent(disk, id, name.created, name.created).unwrap();
        }
        (state, roster, id, modeled_en, sync_time, sync_scn, name)
    }

    fn add_sync_test_extent(
        state: &mut SNState,
        roster: &[(EnId, DiskId)],
        modeled_en: &mut ModeledEn,
        id: ExtentId,
        instance_disks: &[DiskId],
    ) {
        let name = named(1000 + id.get() as u64, 100 + id.get());
        put_stream(&mut state.stream_map, name, empty_stream());
        state.streams += 1;
        let disks: Vec<_> = instance_disks
            .iter()
            .map(|disk| {
                let at = roster.iter().position(|row| row.1 == *disk).expect("test EN disk");
                SnDiskId::new(at as u32)
            })
            .collect();
        let extent = ExtentData {
            deletion: Flags::live(),
            sealed: false,
            logical: ELoff::ZERO,
            compressed: ECoff::ZERO,
            id,
            stage: StageId::FIRST,
            records: ERoff::ZERO,
            created: name.created,
            disks: disks.clone(),
            instance_flags: vec![common::instance::STAGED; disks.len()],
        };
        insert_sync_test_extent(state, name, extent, roster).unwrap();
        for &disk in instance_disks {
            modeled_en.create_extent(disk, id, name.created, name.created).unwrap();
        }
    }

    fn apply_modeled_sync(
        state: &mut SNState,
        roster: &[(EnId, DiskId)],
        en: EnId,
        kind: EnSyncKind,
        sync_time: TimeSec,
        sync_scn: Scn,
        result: EnInstanceSyncResult,
    ) -> Result<()> {
        let config = testing::sn_config();
        let command = EnInstanceSyncCmd {
            en,
            kind,
            sync_time,
            sync_scn,
            next_warm_sync: Some(after_seconds(sync_time, config.en_warm_sync_interval_sec)),
            next_cold_sync: (kind == EnSyncKind::Cold)
                .then(|| after_seconds(sync_time, config.en_cold_sync_interval_sec)),
            disks: result.completed,
            cold_sync_required: result.cold_sync_required,
            requested: result.requested,
            statuses: result.statuses,
            partial: result.partial,
            extents: result.extents,
            mismatches: result.mismatches,
        };
        let action = sn_action(Op::SnEnInstanceSync, &command)?;
        apply_sn_action_with_disks(state, 2, &action, roster)
    }

    fn complete_modeled_cold_sync(
        state: &mut SNState,
        roster: &[(EnId, DiskId)],
        en: EnId,
        modeled_en: &mut ModeledEn,
        sync_time: TimeSec,
        sync_scn: Scn,
    ) {
        let EnInstanceSyncPlan::Sync(kind, requests) =
            plan_en_instance_sync(state.ens.get(&en), sync_time, 100)
        else {
            panic!("new EN disks should need cold sync");
        };
        assert!(matches!(kind, EnSyncKind::Cold));
        let response = modeled_en.receive_sync(kind, sync_time, &requests, 100).unwrap();
        assert!(response.cold_sync_required.is_empty());
        apply_modeled_sync(state, roster, en, kind, sync_time, sync_scn, response).unwrap();
    }

    /// Extents enough that a stream does not seal in the tests that are not about
    /// a stream sealing.
    const ROOMY: usize = 1000;

    /// A stream, so there is something to open an extent on.
    /// The name every test in here uses, so the second is one thing rather than sprinkled.
    const MADE: TimeSec = TimeSec::new(1_000_000);

    fn named(range: u64, stream: u32) -> StreamName {
        StreamName { range: RangeId::new(range), stream: StreamId::new(stream), created: MADE }
    }

    fn stream_table(max: u32) -> StreamTable {
        StreamTable::new(common::message_pool().unwrap(), max).unwrap()
    }

    fn empty_stream() -> SnStream {
        SnStream::new(MADE, SnId::FIRST)
    }

    fn action_extent(extent: ExtentData) -> ExtentRef {
        let mut extent = extent;
        extent.stage = StageId::FIRST;
        extent.disks = (0..STAGE_INSTANCES).map(|disk| SnDiskId::new(disk as u32)).collect();
        extent.instance_flags = vec![common::instance::STAGED; STAGE_INSTANCES];
        ExtentRef::from_data(extent, &test_disk_roster()).unwrap()
    }

    fn insert_sync_test_extent(
        state: &mut SNState,
        name: StreamName,
        extent: ExtentData,
        roster: &[(EnId, DiskId)],
    ) -> Result<()> {
        let id = extent.id;
        let stage = extent.stage;
        let disks = extent.disks.clone();
        let inserted = state.extent_table.insert(Extent::from_data(extent))?;
        if inserted != id {
            return Err(Error::new("sync test extent allocator returned an unexpected ID"));
        }
        state.disk_extent_indexes.insert_extent(id, &disks, roster)?;
        let stage = state
            .stage_table
            .get(stage.get() as usize)
            .filter(|held| held.id == stage)
            .ok_or_else(|| Error::new("sync test extent has no staging area"))?;
        stage.extent_refs.fetch_add(1, Ordering::AcqRel);
        stage.empty_since.store(u64::MAX, Ordering::Release);
        state.stream_map.get_mut(&name).expect("sync test stream").tail_or_extra = id.get();
        state.extents += 1;
        Ok(())
    }

    fn put_stream(table: &mut StreamTable, name: StreamName, stream: SnStream) {
        let (_, inserted) = table.find_or_create(&name, |_| stream).unwrap();
        assert!(inserted);
    }

    fn apply_create(state: &mut SNState, names: &[StreamName]) -> Result<()> {
        let action = sn_action(
            Op::SnCreate,
            &CreateCmd { names: names.to_vec(), creator: SnId::FIRST, done: None },
        )?;
        let mut local_used = false;
        apply_sn_slot(state, 0, TimeSec::EPOCH, &action, &[], None, None, &mut local_used)
    }

    #[test]
    fn stream_create_keeps_existing_and_is_idempotent() {
        let mut state = SNState::new(8).unwrap();
        let existing = named(42, 2);
        put_stream(&mut state.stream_map, existing, empty_stream());
        state.stream_map.get_mut(&existing).unwrap().sealed_stream = true;
        state.streams = 1;

        let names = [named(42, 1), named(42, 4), named(42, 9)];
        apply_create(&mut state, &names).unwrap();
        assert_eq!(state.streams, 4);
        assert_eq!(state.stream_map.len(), 4);
        assert!(state.stream_map.get(&existing).unwrap().sealed_stream);

        apply_create(&mut state, &names).unwrap();
        assert_eq!(state.streams, 4);
        assert_eq!(state.stream_map.len(), 4);
        assert!(state.stream_map.get(&existing).unwrap().sealed_stream);
    }

    #[test]
    fn stream_create_request_names_nonconsecutive_ids() {
        let sn = SN::new(
            testing::sn_config(),
            testing::extents().per_stream,
            SnId::FIRST,
            default_disks(),
        )
        .unwrap();
        let names = [named(42, 1), named(42, 4), named(42, 9)];
        let made = sn.create(&Req::new(Op::CreateStream).structure({
            let mut payload = StructWriter::new();
            payload.number_u64(names.len() as u64);
            for name in names {
                write_name(&mut payload, name);
            }
            payload
        }));

        assert_eq!(made.status, Status::Ok);
        let state = sn.global_lock.read();
        assert_eq!(state.stream_map.len(), names.len() as u64);
        for name in names {
            assert!(state.stream_map.contains_key(&name));
        }
    }

    #[test]
    fn stream_create_rolls_back_on_late_retired_name() {
        let mut state = SNState::new(8).unwrap();
        state.retired_streams.insert(named(42, 9));

        assert!(apply_create(&mut state, &[named(42, 1), named(42, 4), named(42, 9)]).is_err());
        assert_eq!(state.streams, 0);
        assert_eq!(state.stream_map.len(), 0);
        assert!(!state.stream_map.contains_key(&named(42, 1)));
        assert!(!state.stream_map.contains_key(&named(42, 4)));
    }

    #[test]
    fn stream_table_reuses_retired_slots() {
        let mut table = stream_table(8);
        let first = named(0, 1);
        let second = named(0, 2);
        put_stream(&mut table, first, empty_stream());
        assert_eq!(table.get(&first).unwrap().name.created, MADE);
        assert!(table.get(&first).unwrap().deletion.is_valid());
        assert_eq!(table.get(&first).unwrap().deletion.bits(), Flags::live().bits());
        assert_eq!(table.get(&first).unwrap().link, StreamId::NONE.get());

        assert!(table.remove(&first));
        assert!(!table.contains_key(&first));
        table.reclaim();
        put_stream(&mut table, second, empty_stream());

        assert!(table.get(&second).is_some());
        assert!(table.get(&second).unwrap().deletion.is_valid());
        assert_eq!(table.get(&second).unwrap().deletion.bits(), Flags::live().bits());
        assert_eq!(table.get(&second).unwrap().link, StreamId::NONE.get());
    }

    #[test]
    fn stream_chains() {
        let mut table = stream_table(128);
        let left = named(10, 7);
        let bucket = stream_hash(&left) & 63;
        let right = (10_000..20_000)
            .map(|range| named(range, 7))
            .find(|name| stream_hash(name) & 63 == bucket)
            .expect("find a stream-name hash collision");
        assert_eq!(stream_hash(&right) & 63, bucket);
        put_stream(&mut table, right, empty_stream());
        put_stream(&mut table, left, empty_stream());
        assert_eq!(table.get(&left).unwrap().name, left);
        assert_eq!(table.get(&right).unwrap().name, right);

        let names: Vec<_> = (0..65).map(|id| named(12, id)).collect();
        for name in &names {
            put_stream(&mut table, *name, empty_stream());
        }
        for name in &names {
            assert!(table.contains_key(name));
        }
        for name in &names {
            assert!(table.remove(name));
        }
        assert!(table.get(&left).is_some());
        assert!(table.get(&right).is_some());
        assert!(table.remove(&left));
        assert!(table.remove(&right));
        assert!(!table.contains_key(&left));
    }

    #[test]
    fn stream_batch_inserts_and_rolls_back() {
        let mut table = stream_table(128);
        let left = named(10, 7);
        let bucket = stream_hash(&left) & 63;
        let right = (10_000..20_000)
            .map(|range| named(range, 7))
            .find(|name| stream_hash(name) & 63 == bucket)
            .expect("find a stream-name hash collision");
        put_stream(&mut table, right, empty_stream());
        put_stream(&mut table, left, empty_stream());

        let mid: Vec<_> = (11..right.range.get())
            .map(|range| named(range, 7))
            .filter(|name| *name != named(500, 7) && stream_hash(name) & 63 == bucket)
            .take(2)
            .collect();
        assert_eq!(mid.len(), 2);
        assert!(left < mid[0] && mid[0] < mid[1] && mid[1] < right);

        let mut names: Vec<_> = (0..65).map(|id| named(500, id)).collect();
        names.extend(mid);
        for name in &names {
            put_stream(&mut table, *name, empty_stream());
        }

        assert_eq!(table.len(), 69);
        for name in &names {
            assert!(table.contains_key(name));
        }

        for name in names.iter().rev() {
            assert!(table.remove(name));
        }
        assert_eq!(table.len(), 2);
        for name in &names {
            assert!(!table.contains_key(name));
        }
        assert!(table.contains_key(&left));
        assert!(table.contains_key(&right));
    }

    #[test]
    fn hash_spread() {
        let mut buckets = std::collections::HashSet::new();
        for range in 0..64 {
            for stream in 1..=4 {
                buckets.insert(stream_hash(&named(range, stream)) & 63);
            }
        }
        assert!(buckets.len() >= 58, "only {} of 64 buckets used", buckets.len());
    }

    #[test]
    fn extent_init_clears_all_flags() {
        let mut extent = Extent::blank();
        extent.deletion = Flags::from_bits(15).unwrap();
        extent.init();
        assert_eq!(extent.deletion.bits(), 0);
    }

    #[test]
    fn extent_slot_requires_clear_flags() {
        let table = ExtentTable::new(8).unwrap();
        let id = table.alloc_id().unwrap();
        assert!(table.check_vacant(id).is_ok());

        // A slot with non-valid deletion bits is still not in the free state.
        unsafe {
            (*table.base.as_ptr().add(id.get() as usize)).deletion = Flags::vacant();
        }
        assert!(table.check_vacant(id).is_err());
    }

    #[test]
    fn extent_slots_include_free_pool_slots() {
        let table = ExtentTable::new(512).unwrap();
        for _ in 0..130 {
            table.alloc_id().unwrap();
        }

        assert_eq!(table.len(), table.pool.issued_blocks() as usize);
        let free = (0..table.len())
            .find(|&index| table.pool.is_free(index as u32).unwrap())
            .expect("the pool refills with a free slot");
        assert_eq!(table[free].deletion.bits(), 0);
    }

    #[test]
    fn same_extent_slot() {
        let name = named(3, 7);
        let mut primary = SNState::new(8).unwrap();
        let mut secondary = SNState::new(8).unwrap();
        put_stream(&mut primary.stream_map, name, empty_stream());
        put_stream(&mut secondary.stream_map, name, empty_stream());

        let id = primary.extent_table.alloc_id().unwrap();
        assert_eq!(primary.extent_table.len(), primary.extent_table.pool.issued_blocks() as usize);
        assert_eq!(
            secondary.extent_table.len(),
            secondary.extent_table.pool.issued_blocks() as usize
        );
        assert_eq!(primary.extent_table[id.get() as usize].deletion.bits(), 0);
        assert_eq!(secondary.extent_table[id.get() as usize].deletion.bits(), 0);
        let action = sn_action(
            Op::SnOpen,
            &OpenCmd {
                name,
                extent: action_extent(ExtentData {
                    deletion: Flags::live(),
                    sealed: false,
                    logical: ELoff::ZERO,
                    compressed: ECoff::ZERO,
                    id,
                    stage: StageId::NONE,
                    records: ERoff::ZERO,
                    created: MADE,
                    instance_flags: Vec::new(),
                    disks: Vec::new(),
                }),
                create_stream: false,
                creator: SnId::FIRST,
                sealed: None,
                per_stream: 100,
            },
        )
        .unwrap();

        let mut used = false;
        apply_sn_slot(&mut primary, 1, TimeSec::EPOCH, &action, &[], Some(id), None, &mut used)
            .unwrap();
        apply_sn_action(&mut secondary, 1, &action).unwrap();

        assert!(used);
        assert_eq!(
            primary.stream_map[&name].open_extent(&primary.stream_extras, &primary.extent_table),
            Some(id)
        );
        assert_eq!(
            secondary.stream_map[&name]
                .open_extent(&secondary.stream_extras, &secondary.extent_table),
            Some(id)
        );
        assert!(primary.extent_table.is_live(id));
        assert!(secondary.extent_table.is_live(id));
        assert_eq!(primary.extent_table[id.get() as usize].deletion.bits(), Flags::live().bits());
        assert_eq!(secondary.extent_table[id.get() as usize].deletion.bits(), Flags::live().bits());
        assert!(!primary.extent_table.is_free(id).unwrap());
        assert!(!secondary.extent_table.is_free(id).unwrap());
    }

    #[test]
    fn extent_action_reindexes_disks() {
        let name = named(3, 71);
        let old = [
            (EnId::new(4), DiskId::new(7)),
            (EnId::new(9), DiskId::new(2)),
            (EnId::new(4), DiskId::new(8)),
            (EnId::new(9), DiskId::new(3)),
        ];
        let new = [old[1], old[0], old[3], old[2]];
        let mut state = SNState::new(8).unwrap();
        put_stream(&mut state.stream_map, name, empty_stream());
        let stage_disks = [SnDiskId::new(1), SnDiskId::new(0), SnDiskId::new(3), SnDiskId::new(2)];
        let stage =
            Stage::from_disks(StageId::FIRST, &stage_disks, 0, Some(TimeSec::EPOCH)).unwrap();
        state.stage_table.reserve_id(StageId::FIRST).unwrap();
        state.stage_table.insert_reserved(StageId::FIRST, stage).unwrap();
        let action = sn_action(
            Op::SnOpen,
            &OpenCmd {
                name,
                extent: ExtentRef::from_data(
                    ExtentData {
                        deletion: Flags::live(),
                        sealed: false,
                        logical: ELoff::ZERO,
                        compressed: ECoff::ZERO,
                        id: ExtentId::FIRST,
                        stage: StageId::FIRST,
                        records: ERoff::ZERO,
                        created: MADE,
                        instance_flags: vec![common::instance::STAGED; STAGE_INSTANCES],
                        disks: (0..STAGE_INSTANCES)
                            .map(|disk| SnDiskId::new(disk as u32))
                            .collect(),
                    },
                    &old,
                )
                .unwrap(),
                create_stream: false,
                creator: SnId::FIRST,
                sealed: None,
                per_stream: 100,
            },
        )
        .unwrap();

        let mut used = false;
        apply_sn_slot(&mut state, 1, TimeSec::EPOCH, &action, &new, None, None, &mut used).unwrap();
        assert_eq!(state.extent_table[ExtentId::FIRST.get() as usize].disks, stage_disks);
    }

    #[test]
    fn extent_flags_round_trip_in_open_action() {
        let name = named(3, 70);
        let id = ExtentId::FIRST;
        let mut deletion = Flags::live();
        let mut extras = common::deletion::Extras::<_>::default();
        extras
            .soft_delete(
                (id, MADE),
                &mut deletion,
                MADE,
                TimeIntSec64::ZERO,
                TimeIntSec64::new(100),
            )
            .unwrap();
        let action = sn_action(
            Op::SnOpen,
            &OpenCmd {
                name,
                extent: action_extent(ExtentData {
                    deletion,
                    sealed: false,
                    logical: ELoff::ZERO,
                    compressed: ECoff::ZERO,
                    id,
                    stage: StageId::NONE,
                    records: ERoff::ZERO,
                    created: MADE,
                    instance_flags: Vec::new(),
                    disks: Vec::new(),
                }),
                create_stream: false,
                creator: SnId::FIRST,
                sealed: None,
                per_stream: 100,
            },
        )
        .unwrap();

        let decoded: OpenCmd = raft::codec::decode(&action.fields).unwrap();
        assert_eq!(decoded.extent.deletion.bits(), deletion.bits());
        assert!(decoded.extent.deletion.is_valid());
        assert!(decoded.extent.deletion.soft_deleted());
        assert!(Flags::from_bits(0x10).is_err());

        let mut truncated = action;
        truncated.fields.pop();
        assert!(raft::codec::decode::<OpenCmd>(&truncated.fields).is_err());
    }

    #[test]
    fn seal_slot_conflict() {
        let name = named(3, 8);
        let mut state = SNState::new(8).unwrap();
        put_stream(&mut state.stream_map, name, empty_stream());
        let current = ExtentId::FIRST;
        let open = sn_action(
            Op::SnOpen,
            &OpenCmd {
                name,
                extent: action_extent(ExtentData {
                    deletion: Flags::live(),
                    sealed: false,
                    logical: ELoff::ZERO,
                    compressed: ECoff::ZERO,
                    id: current,
                    stage: StageId::NONE,
                    records: ERoff::ZERO,
                    created: MADE,
                    instance_flags: Vec::new(),
                    disks: Vec::new(),
                }),
                create_stream: false,
                creator: SnId::FIRST,
                sealed: None,
                per_stream: 100,
            },
        )
        .unwrap();
        apply_sn_action(&mut state, 1, &open).unwrap();
        let taken = ExtentId::new(1);
        state.extent_table.reserve_id(taken).unwrap();

        let seal = sn_action(
            Op::SnSeal,
            &SealCmd {
                name,
                id: current,
                came_to: came(7, 90),
                per_stream: 10,
                next: Some(action_extent(ExtentData {
                    deletion: Flags::live(),
                    sealed: false,
                    logical: ELoff::ZERO,
                    compressed: ECoff::ZERO,
                    id: taken,
                    stage: StageId::NONE,
                    records: ERoff::ZERO,
                    created: MADE,
                    instance_flags: Vec::new(),
                    disks: Vec::new(),
                })),
            },
        )
        .unwrap();

        assert!(apply_sn_action(&mut state, 2, &seal).is_err());
        assert_eq!(
            state.stream_map[&name].open_extent(&state.stream_extras, &state.extent_table),
            Some(current)
        );
        assert_eq!(
            state.stream_map[&name].sealed_len(&state.stream_extras, &state.extent_table),
            0
        );
        assert_eq!(state.extent_table[current.get() as usize].records, ERoff::ZERO);
        assert!(!state.extent_table.is_free(taken).unwrap());
        assert!(!state.extent_table.is_live(taken));
    }

    fn default_disks() -> Vec<(EnId, DiskId)> {
        let mut disks = Vec::new();
        for en in 0..4 {
            for disk in 0..5 {
                disks.push((EnId::new(en), DiskId::new(disk)));
            }
        }
        disks
    }

    fn sn_with_stream(range: u64, stream: u32) -> SN {
        let sn = SN::new(
            testing::sn_config(),
            testing::extents().per_stream,
            SnId::new(0),
            default_disks(),
        )
        .unwrap();
        let made = sn.create(&Req::new(Op::CreateStream).structure({
            let mut payload = StructWriter::new();
            payload.number_u64(1);
            payload.range_id(RangeId::new(range));
            payload.stream_id(StreamId::new(stream));
            payload.time_sec(TimeSec::new(1_000_000));
            payload
        }));
        assert_eq!(made.status, Status::Ok);
        create_test_stage(&sn);
        sn
    }

    fn create_test_stage(sn: &SN) {
        create_test_stage_with_id(sn, StageId::FIRST);
    }

    fn create_test_stage_with_id(sn: &SN, id: StageId) {
        let disks: Vec<_> =
            sn.global_lock.read().disk_roster.iter().take(STAGE_INSTANCES).copied().collect();
        assert_eq!(disks.len(), STAGE_INSTANCES);
        let action = sn_action(Op::SnCreateStage, &StageCreateCmd { id, disks }).unwrap();
        sn.commit_action(action).unwrap();
        sn.finish_stage_create(id, true);
    }

    #[test]
    fn stage_picker_skips_low_id_holes() {
        let sn = SN::new(
            testing::sn_config(),
            testing::extents().per_stream,
            SnId::FIRST,
            default_disks(),
        )
        .unwrap();
        create_test_stage_with_id(&sn, StageId::new(1));
        let state = sn.global_lock.read();
        let disk_count = state.disk_roster.len();
        let picked = sn.pick_ready_stage(&state, disk_count).unwrap();
        assert_eq!(picked.0, StageId::new(1));
    }

    fn report_extent_reservation_phase(phase: &str, operations: usize, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        println!(
            "sn_extent_reservation_profile phase={phase} operations={operations} elapsed_ms={:.3} ns_per_op={:.1} operations_per_sec={:.0}",
            elapsed.as_secs_f64() * 1_000.0,
            elapsed.as_nanos() as f64 / operations as f64,
            operations as f64 / seconds,
        );
    }

    #[test]
    #[ignore = "manual release-mode profile; run with --ignored --nocapture"]
    fn profile_warm_sync_queue_four_instances() {
        const EXTENTS: usize = 250_000;
        const DISKS: usize = 4;
        let en = EnId::FIRST;
        let now = TimeSec::new(1_000_000);
        let created = TimeSec::new(999_999);
        let scn = Scn::new(1_000_000_000_000_000);
        let kind = EnInstanceUpdateKind::Seal {
            logical: ELoff::ZERO,
            compressed: ECoff::ZERO,
            records: ERoff::ZERO,
        };

        let make_queues = |reserve: bool| {
            let mut info = EnInfo::default();
            for disk in 0..DISKS {
                let id = DiskId::new(disk as u16);
                let mut disk_info =
                    EnDiskInfo::new(1_000_000_000.0, 0.0, EnDiskStatus::Ready, now, scn);
                if reserve {
                    disk_info.pending_updates.reserve(EXTENTS);
                }
                info.disks.insert(id, disk_info);
            }
            HashMap::from([(en, info)])
        };

        let mut grown = make_queues(false);
        let started = std::time::Instant::now();
        for extent in 0..EXTENTS {
            let id = ExtentId::new(extent as u32);
            for disk in 0..DISKS {
                queue_en_instance_update_in_ens(
                    &mut grown,
                    en,
                    DiskId::new(disk as u16),
                    id,
                    created,
                    kind,
                    now,
                    true,
                )
                .unwrap();
            }
        }
        let grown_elapsed = started.elapsed();
        let grown_bytes = grown[&en]
            .disks
            .values()
            .map(|disk| disk.pending_updates.capacity() * std::mem::size_of::<EnInstanceUpdate>())
            .sum::<usize>();
        std::hint::black_box(grown_bytes);
        report_extent_reservation_phase(
            "warm_sync_enqueue_vecdeque_growth",
            EXTENTS * DISKS,
            grown_elapsed,
        );
        println!(
            "sn_warm_sync_queue_profile extents={EXTENTS} disks={DISKS} update_size={}B queue_capacity_bytes={grown_bytes}",
            std::mem::size_of::<EnInstanceUpdate>()
        );

        let mut reserved = make_queues(true);
        let started = std::time::Instant::now();
        for extent in 0..EXTENTS {
            let id = ExtentId::new(extent as u32);
            for disk in 0..DISKS {
                queue_en_instance_update_in_ens(
                    &mut reserved,
                    en,
                    DiskId::new(disk as u16),
                    id,
                    created,
                    kind,
                    now,
                    true,
                )
                .unwrap();
            }
        }
        report_extent_reservation_phase(
            "warm_sync_enqueue_preallocated",
            EXTENTS * DISKS,
            started.elapsed(),
        );
        let lengths =
            reserved[&en].disks.values().map(|disk| disk.pending_updates.len()).sum::<usize>();
        std::hint::black_box(lengths);

        let mut push_only = make_queues(true);
        let started = std::time::Instant::now();
        for extent in 0..EXTENTS {
            let id = ExtentId::new(extent as u32);
            for disk in 0..DISKS {
                let disk_info = push_only
                    .get_mut(&en)
                    .unwrap()
                    .disks
                    .get_mut(DiskId::new(disk as u16))
                    .unwrap();
                let sequence = disk_info.next_update;
                disk_info.next_update += 1;
                disk_info.pending_updates.push_back(EnInstanceUpdate {
                    sequence,
                    id,
                    created,
                    kind,
                });
            }
        }
        report_extent_reservation_phase(
            "warm_sync_vecdeque_push_only",
            EXTENTS * DISKS,
            started.elapsed(),
        );
        let lengths =
            push_only[&en].disks.values().map(|disk| disk.pending_updates.len()).sum::<usize>();
        std::hint::black_box(lengths);
    }

    #[test]
    #[ignore = "manual release-mode profile; run with --ignored --nocapture"]
    fn profile_staged_extent_reservation() {
        const OPERATIONS: usize = 100_000;
        const STAGES: usize = 20;
        let mut config = testing::sn_config();
        // IDs are held out of reuse for one second after release. Reserve enough
        // fresh slots for the warm-up, allocation-only, and full-reservation phases.
        config.max_extents = (3 * OPERATIONS + 1) as u32;
        let sn =
            SN::new(config, testing::extents().per_stream, SnId::FIRST, default_disks()).unwrap();
        for raw in 0..STAGES {
            create_test_stage_with_id(&sn, StageId::new(raw as u32));
        }
        let disk_count = sn.global_lock.read().disk_roster.len();

        // Warm the bitmap pool to this size before comparing its steady-state
        // allocation cost with the complete reservation path.
        let mut ids = Vec::with_capacity(OPERATIONS);
        for _ in 0..OPERATIONS {
            let id = {
                let state = sn.global_lock.read();
                state.extent_table.alloc_id().unwrap()
            };
            ids.push(id);
        }
        {
            let mut state = sn.global_lock.write();
            for id in ids.drain(..) {
                release_extent_id(&mut state.extent_table, id);
            }
        }

        for ready_count in [1, 4, STAGES] {
            let average = sn.config.min_stage_extents_per_second
                * sn.config.sync_loop_interval_sec as f64
                * ready_count as f64;
            sn.stage_average_creations.store(average.to_bits(), Ordering::Release);
            {
                let state = sn.global_lock.read();
                for raw in 0..STAGES {
                    let stage = state.stage_table.get(raw).unwrap();
                    stage.ready.store(raw < ready_count, Ordering::Release);
                }
            }
            sn.stage_cursor.store(0, Ordering::Relaxed);
            let phase = format!("stage_pick_ready_{ready_count}");
            let started = std::time::Instant::now();
            for _ in 0..OPERATIONS {
                let state = sn.global_lock.read();
                let picked = sn.pick_ready_stage(&state, disk_count).unwrap();
                std::hint::black_box(picked);
            }
            report_extent_reservation_phase(&phase, OPERATIONS, started.elapsed());
        }

        let started = std::time::Instant::now();
        ids.reserve(OPERATIONS);
        for _ in 0..OPERATIONS {
            let id = {
                let state = sn.global_lock.read();
                state.extent_table.alloc_id().unwrap()
            };
            ids.push(id);
        }
        report_extent_reservation_phase("pool_alloc", OPERATIONS, started.elapsed());
        {
            let mut state = sn.global_lock.write();
            for id in ids.drain(..) {
                release_extent_id(&mut state.extent_table, id);
            }
        }

        sn.stage_cursor.store(0, Ordering::Relaxed);
        let started = std::time::Instant::now();
        for _ in 0..OPERATIONS {
            let (extent, pending) = sn.reserve_new_staged_extent().unwrap();
            std::hint::black_box(extent);
            ids.push(pending.extent);
        }
        report_extent_reservation_phase("reserve_total", OPERATIONS, started.elapsed());
        {
            let mut state = sn.global_lock.write();
            for id in ids.drain(..) {
                release_extent_id(&mut state.extent_table, id);
            }
        }
    }

    #[test]
    #[ignore = "manual release-mode profile; run with --ignored --nocapture"]
    fn profile_fresh_staged_extent_reservation_concurrency() {
        const OPERATIONS: usize = 100_000;
        for threads in [1, 4, 16] {
            let mut config = testing::sn_config();
            // Concurrent pool refills reserve unused slots ahead of the callers.
            config.max_extents = (4 * OPERATIONS + 1) as u32;
            let sn = Arc::new(
                SN::new(config, testing::extents().per_stream, SnId::FIRST, default_disks())
                    .unwrap(),
            );
            create_test_stage(&sn);
            let barrier = Arc::new(std::sync::Barrier::new(threads + 1));
            let per_thread = OPERATIONS / threads;
            let workers: Vec<_> = (0..threads)
                .map(|_| {
                    let sn = Arc::clone(&sn);
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        barrier.wait();
                        for _ in 0..per_thread {
                            let (extent, pending) = sn.reserve_new_staged_extent().unwrap();
                            std::hint::black_box((extent.id, pending.extent, extent.stage));
                        }
                    })
                })
                .collect();
            let started = std::time::Instant::now();
            barrier.wait();
            for worker in workers {
                worker.join().unwrap();
            }
            report_extent_reservation_phase(
                &format!("reserve_fresh_{threads}_threads"),
                per_thread * threads,
                started.elapsed(),
            );
        }
    }

    #[test]
    #[ignore = "manual release-mode profile; run with --ignored --nocapture"]
    fn profile_fresh_extent_id_allocation_concurrency() {
        const OPERATIONS: usize = 100_000;
        for threads in [1, 4, 16] {
            let mut config = testing::sn_config();
            config.max_extents = (4 * OPERATIONS + 1) as u32;
            let sn = Arc::new(
                SN::new(config, testing::extents().per_stream, SnId::FIRST, default_disks())
                    .unwrap(),
            );
            let barrier = Arc::new(std::sync::Barrier::new(threads + 1));
            let per_thread = OPERATIONS / threads;
            let workers: Vec<_> = (0..threads)
                .map(|_| {
                    let sn = Arc::clone(&sn);
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        barrier.wait();
                        for _ in 0..per_thread {
                            let id = {
                                let state = sn.global_lock.read();
                                state.extent_table.alloc_id().unwrap()
                            };
                            std::hint::black_box(id);
                        }
                    })
                })
                .collect();
            let started = std::time::Instant::now();
            barrier.wait();
            for worker in workers {
                worker.join().unwrap();
            }
            report_extent_reservation_phase(
                &format!("extent_id_only_fresh_{threads}_threads"),
                per_thread * threads,
                started.elapsed(),
            );
        }
    }

    #[test]
    #[ignore = "manual release-mode profile; run with --ignored --nocapture"]
    fn profile_warm_staged_extent_reservation_concurrency() {
        const OPERATIONS: usize = 100_000;
        const THREADS: usize = 16;
        for full_reservation in [false, true] {
            let mut config = testing::sn_config();
            config.max_extents = (4 * OPERATIONS + 1) as u32;
            let sn = Arc::new(
                SN::new(config, testing::extents().per_stream, SnId::FIRST, default_disks())
                    .unwrap(),
            );
            if full_reservation {
                create_test_stage(&sn);
            }

            let mut ids = Vec::with_capacity(OPERATIONS);
            for _ in 0..OPERATIONS {
                let id = {
                    let state = sn.global_lock.read();
                    state.extent_table.alloc_id().unwrap()
                };
                ids.push(id);
            }
            {
                let mut state = sn.global_lock.write();
                for id in ids.drain(..) {
                    release_extent_id(&mut state.extent_table, id);
                }
            }

            let barrier = Arc::new(std::sync::Barrier::new(THREADS + 1));
            let per_thread = OPERATIONS / THREADS;
            let workers: Vec<_> = (0..THREADS)
                .map(|_| {
                    let sn = Arc::clone(&sn);
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        barrier.wait();
                        for _ in 0..per_thread {
                            if full_reservation {
                                let (extent, pending) = sn.reserve_new_staged_extent().unwrap();
                                std::hint::black_box((extent.id, pending.extent, extent.stage));
                            } else {
                                let id = {
                                    let state = sn.global_lock.read();
                                    state.extent_table.alloc_id().unwrap()
                                };
                                std::hint::black_box(id);
                            }
                        }
                    })
                })
                .collect();
            let started = std::time::Instant::now();
            barrier.wait();
            for worker in workers {
                worker.join().unwrap();
            }
            let phase = if full_reservation {
                "reserve_warm_16_threads"
            } else {
                "extent_id_only_warm_16_threads"
            };
            report_extent_reservation_phase(phase, OPERATIONS, started.elapsed());
        }
    }

    #[test]
    #[ignore = "manual release-mode profile; run with --ignored --nocapture"]
    fn profile_three_groups_of_fresh_staged_extent_reservations() {
        const OPERATIONS: usize = 100_000;
        const THREADS: usize = 16;
        let mut config = testing::sn_config();
        config.max_extents = (12 * OPERATIONS + 1) as u32;
        let sn = Arc::new(
            SN::new(config, testing::extents().per_stream, SnId::FIRST, default_disks()).unwrap(),
        );
        create_test_stage(&sn);

        for group in 1..=3 {
            let barrier = Arc::new(std::sync::Barrier::new(THREADS + 1));
            let per_thread = OPERATIONS / THREADS;
            let workers: Vec<_> = (0..THREADS)
                .map(|_| {
                    let sn = Arc::clone(&sn);
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        barrier.wait();
                        for _ in 0..per_thread {
                            let (extent, pending) = sn.reserve_new_staged_extent().unwrap();
                            std::hint::black_box((extent.id, pending.extent, extent.stage));
                        }
                    })
                })
                .collect();
            let started = std::time::Instant::now();
            barrier.wait();
            for worker in workers {
                worker.join().unwrap();
            }
            report_extent_reservation_phase(
                &format!("reserve_growth_group_{group}"),
                OPERATIONS,
                started.elapsed(),
            );
        }
    }

    #[test]
    fn single_member_raft_runs_without_sn_actions() {
        let sn = Arc::new(SN::new(testing::sn_config(), 10, SnId::FIRST, Vec::new()).unwrap());
        sn.start().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        let mut ready = false;
        while std::time::Instant::now() < deadline {
            let (role, commit) =
                sn.on_raft(|_, node| Ok((node.role, node.state().commit))).unwrap();
            let applied = sn.common.applied();
            if role == raft::Role::Leader && commit != 0 && applied >= commit {
                ready = true;
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        let status = sn.raft_status();
        sn.stop_gc().unwrap();
        sn.stop_raft().unwrap();
        assert!(ready, "single-member SN Raft did not apply its no-op entry: {status}");
    }

    #[test]
    fn reject_wrong_ckpt() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("snapshot-1.bin");
        let mut file = std::fs::File::create(&path).unwrap();
        raft::checkpoint::write_footer(&mut file, Op::Raft, &[]).unwrap();
        assert!(checkpoint::read_state(&path, testing::sn_config().max_extents).is_err());
    }

    #[test]
    fn sn_checkpoint_recovers_state_and_replays_journal() {
        let config = testing::sn_config();
        let runtime = RaftSettings::testing(&config.raft);
        let directory = tempfile::tempdir().unwrap();
        raft::journal::provision_test_founder(
            directory.path(),
            &runtime.ring,
            &runtime.name,
            runtime.identities[&0].identity.clone(),
        )
        .unwrap();
        let disks = default_disks();
        let mut sn = SN::with_runtime(
            config.clone(),
            testing::extents().per_stream,
            SnId::FIRST,
            disks.clone(),
            directory.path(),
            runtime,
        )
        .unwrap();
        let initial_path = sn.on_raft(|_, node| Ok(node.journal.checkpoint_path())).unwrap();
        let initial = checkpoint::read_state(&initial_path, config.max_extents).unwrap();
        assert_eq!(initial.index, 0);
        assert_eq!(initial.state.streams, 0);
        assert_eq!(initial.state.extents, 0);
        assert_eq!(initial.disks, disks);
        {
            let mut state = sn.global_lock.write();
            for &(en, disk) in &disks {
                state.ens.entry(en).or_default().disks.insert(
                    disk,
                    EnDiskInfo::new(
                        1_000_000_000.0,
                        0.0,
                        EnDiskStatus::Ready,
                        TimeSec::new(123),
                        Scn::new(0),
                    ),
                );
            }
            for en in state.ens.values_mut() {
                recompute_en_sync_due_times(en);
            }
            rebuild_disk_usage(
                &mut state,
                TimeSec::new(123),
                config.capped_free_space,
                config.subtract_fraction_average_free,
                config.placement_slack,
                testing::extents().instances,
            )
            .unwrap();
        }
        sn.common.options.snapshot_min_log_bytes = u64::MAX;
        sn.common.options.snapshot_interval_secs = u64::MAX;
        let sn = Arc::new(sn);
        sn.start().unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        loop {
            let (role, commit) =
                sn.on_raft(|_, node| Ok((node.role, node.state().commit))).unwrap();
            if role == raft::Role::Leader && commit != 0 && sn.common.applied() >= commit {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "single-member SN did not become ready");
            thread::sleep(Duration::from_millis(5));
        }
        create_test_stage(&sn);

        let first = named(3, 19);
        add_stream(&sn, first.range.number(), first.stream.get());
        let process = testing::process();
        let open_req = Req::new(Op::OpenExtent).structure({
            let mut payload = StructWriter::new();
            payload.range_id(first.range);
            payload.stream_id(first.stream);
            payload.time_sec(first.created);
            payload
        });
        assert_eq!(sn.open_extent(&process, &open_req).status, Status::Ok);
        let state = sn.global_lock.read();
        let extent_id = state.stream_map[&first]
            .open_extent(&state.stream_extras, &state.extent_table)
            .unwrap();
        drop(state);
        let seal_req = Req::new(Op::SealExtent).structure({
            let mut payload = StructWriter::new();
            payload.range_id(first.range);
            payload.stream_id(first.stream);
            payload.time_sec(first.created);
            payload.extent_id(extent_id);
            payload.eroff(ERoff::new(7));
            payload.eloff(ELoff::new(90));
            payload.ecoff(ECoff::new(90));
            payload
        });
        assert_eq!(sn.seal(&process, &seal_req).status, Status::Ok);
        let before_checkpoint = sn.on_raft(|_, node| Ok(node.state().commit)).unwrap();

        sn.checkpoint_requested.store(true, Ordering::SeqCst);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let (checkpoint_index, checkpoint_path) = loop {
            let (index, sequence, path) = sn
                .on_raft(|_, node| {
                    Ok((
                        node.state().snapshot.index,
                        node.journal.checkpoint_sequence(),
                        node.journal.checkpoint_path(),
                    ))
                })
                .unwrap();
            if index >= before_checkpoint && sequence != 0 && path.exists() {
                break (index, path);
            }
            assert!(std::time::Instant::now() < deadline, "SN checkpoint was not written");
            thread::sleep(Duration::from_millis(10));
        };
        let mut file = std::fs::File::open(&checkpoint_path).unwrap();
        assert_eq!(raft::checkpoint::read_footer(&mut file).unwrap().op, Op::SnCkFooter);

        let later = named(3, 20);
        add_stream(&sn, later.range.number(), later.stream.get());
        let after_checkpoint = sn.on_raft(|_, node| Ok(node.state().commit)).unwrap();
        assert!(after_checkpoint > checkpoint_index);

        sn.stop_gc().unwrap();
        sn.stop_raft().unwrap();
        drop(sn);

        let config = testing::sn_config();
        let recovered = SN::with_runtime(
            config.clone(),
            testing::extents().per_stream,
            SnId::FIRST,
            Vec::new(),
            directory.path(),
            RaftSettings::testing(&config.raft),
        )
        .unwrap();
        let state = recovered.global_lock.read();
        assert_eq!(state.disk_roster.as_slice(), disks.as_slice());
        assert_eq!(state.streams, 2);
        assert_eq!(state.extents, 2);
        assert_eq!(state.sealed, 1);
        let stream = state.stream_map.get(&first).unwrap();
        assert_eq!(extent_ref_ids(&state, stream), vec![extent_id]);
        let extent = &state.extent_table[extent_id.get() as usize];
        assert!(extent.deletion.is_valid());
        assert!(extent.sealed);
        assert!(state.stream_map.get(&later).is_some());
        assert!(recovered.common.applied() >= after_checkpoint);
    }

    fn add_stream(sn: &SN, range: u64, stream: u32) {
        let made = sn.create(&Req::new(Op::CreateStream).structure({
            let mut payload = StructWriter::new();
            payload.number_u64(1);
            payload.range_id(RangeId::new(range));
            payload.stream_id(StreamId::new(stream));
            payload.time_sec(MADE);
            payload
        }));
        assert_eq!(made.status, Status::Ok);
    }

    #[test]
    fn extent_actions_replay_from_checkpoint_history() {
        let name = named(3, 19);
        let sn = sn_with_stream(name.range.number(), name.stream.get());
        let process = testing::process();
        let open_req = Req::new(Op::OpenExtent).structure({
            let mut payload = StructWriter::new();
            payload.range_id(name.range);
            payload.stream_id(name.stream);
            payload.time_sec(name.created);
            payload
        });

        assert_eq!(sn.open_extent(&process, &open_req).status, Status::Ok);
        let state = sn.global_lock.read();
        let id =
            state.stream_map[&name].open_extent(&state.stream_extras, &state.extent_table).unwrap();
        drop(state);
        let commit = sn.on_raft(|_, node| Ok(node.state().commit)).unwrap();
        assert_eq!(sn.open_extent(&process, &open_req).status, Status::Ok);
        assert_eq!(sn.on_raft(|_, node| Ok(node.state().commit)).unwrap(), commit);

        let seal = |op: Op, id: ExtentId, filled: Filled| {
            Req::new(op).structure({
                let mut payload = StructWriter::new();
                payload.range_id(name.range);
                payload.stream_id(name.stream);
                payload.time_sec(name.created);
                payload.extent_id(id);
                payload.eroff(filled.records);
                payload.eloff(filled.logical);
                payload.ecoff(filled.compressed);
                payload
            })
        };
        assert_eq!(sn.seal(&process, &seal(Op::SealExtent, id, came(7, 90))).status, Status::Ok);
        let state = sn.global_lock.read();
        let next =
            state.stream_map[&name].open_extent(&state.stream_extras, &state.extent_table).unwrap();
        drop(state);
        assert_eq!(sn.seal_stream(&seal(Op::SealStream, next, came(3, 50))).status, Status::Ok);

        let expected = sn.global_lock.read();
        let stream = &expected.stream_map[&name];
        assert!(stream.sealed_stream);
        assert_eq!(stream.sealed_len(&expected.stream_extras, &expected.extent_table), 2);
        assert_eq!(
            expected.extent_table.iter().filter(|extent| extent.deletion.is_valid()).count(),
            2
        );
        let expected_sealed = extent_ref_ids(&expected, stream);
        let history = sn.on_raft(|_, node| Ok(node.state().capture().application)).unwrap();
        let disks = expected.disk_roster.clone();
        drop(expected);

        let mut replay = SNState::new(sn.config.max_extents).unwrap();
        for &(en, disk) in &disks {
            replay.ens.entry(en).or_default().disks.insert(
                disk,
                EnDiskInfo::new(
                    1_000_000_000.0,
                    0.0,
                    EnDiskStatus::Ready,
                    TimeSec::EPOCH,
                    Scn::new(0),
                ),
            );
        }
        for entry in history {
            if matches!(&entry.command, raft::Command::Client(_)) {
                let actions = entry.client_actions().unwrap();
                for action in actions.iter() {
                    apply_sn_action_with_disks(&mut replay, entry.index, action, &disks).unwrap();
                }
            }
        }
        let restored = &replay.stream_map[&name];
        assert!(restored.sealed_stream);
        let restored_ids = extent_ref_ids(&replay, restored);
        assert_eq!(restored_ids, expected_sealed);
        assert_eq!(restored.sealed_records, SRoff::new(10));
        assert_eq!(
            replay.extent_table.iter().filter(|extent| extent.deletion.is_valid()).count(),
            2
        );
        assert_eq!(replay.extent_table[restored_ids[0].get() as usize].records, ERoff::new(7));
        assert_eq!(replay.extent_table[restored_ids[1].get() as usize].records, ERoff::new(3));
    }

    #[test]
    fn wait_push() {
        let name = named(1, 2);
        let state = Arc::new(parking_lot::RwLock::new(SNState::new(1).unwrap()));
        state.write().pending_opens.insert(name, PendingOpen::default());
        let mut receivers = Vec::new();
        let mut workers = Vec::new();
        for _ in 0..8 {
            let mut senders = Vec::new();
            for _ in 0..64 {
                let (sender, receive) = sync_channel(1);
                senders.push(sender);
                receivers.push(receive);
            }
            let state = Arc::clone(&state);
            workers.push(thread::spawn(move || {
                for sender in senders {
                    let held = state.read();
                    held.pending_opens
                        .get(&name)
                        .expect("pending stream")
                        .push(OpenWaiter::Forward(sender));
                }
            }));
        }
        for worker in workers {
            worker.join().unwrap();
        }
        let waiters = {
            let mut held = state.write();
            held.pending_opens.remove(&name).unwrap().take()
        };
        assert_eq!(waiters.len(), receivers.len());
        for waiter in waiters {
            waiter.send(Resp::ok());
        }
        for receive in receivers {
            assert_eq!(receive.recv().unwrap().status, Status::Ok);
        }
    }

    #[test]
    fn wait_fanout() {
        let name = named(3, 21);
        let sn = sn_with_stream(name.range.number(), name.stream.get());
        let (one, got_one) = sync_channel(1);
        let (two, got_two) = sync_channel(1);
        {
            let mut state = sn.global_lock.write();
            let waiters = PendingOpen::default();
            waiters.push(OpenWaiter::Forward(one));
            waiters.push(OpenWaiter::Forward(two));
            state.pending_opens.insert(name, waiters);
        }
        let extent = ExtentData {
            deletion: Flags::live(),
            sealed: false,
            id: ExtentId::FIRST,
            stage: StageId::FIRST,
            created: MADE,
            records: ERoff::ZERO,
            logical: ELoff::ZERO,
            compressed: ECoff::ZERO,
            instance_flags: vec![common::instance::STAGED; testing::extents().instances],
            disks: (0..testing::extents().instances)
                .map(|index| SnDiskId::new(index as u32))
                .collect(),
        };
        let extent = sn.extent_ref(extent).unwrap();
        let action = sn_action(
            Op::SnOpen,
            &OpenCmd {
                name,
                extent,
                create_stream: false,
                creator: SnId::FIRST,
                sealed: None,
                per_stream: 100,
            },
        )
        .unwrap();
        sn.commit_action(action).unwrap();
        let one = got_one.recv_timeout(Duration::from_secs(1)).unwrap();
        let two = got_two.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(one.status, Status::Ok);
        assert_eq!(one.payload, two.payload);
        assert!(!sn.global_lock.read().pending_opens.contains_key(&name));
    }

    fn concat_request(destination: StreamName, left: StreamName, right: StreamName) -> Req {
        concat_request_with_flags(destination, left, right, false, false)
    }

    fn concat_request_with_flags(
        destination: StreamName,
        left: StreamName,
        right: StreamName,
        require_exists: bool,
        require_absent: bool,
    ) -> Req {
        Req::new(Op::ConcatStreams).structure({
            let mut payload = StructWriter::new();
            for name in [destination, left, right] {
                payload.range_id(name.range);
                payload.stream_id(name.stream);
                payload.time_sec(name.created);
            }
            payload.flag(require_exists);
            payload.flag(require_absent);
            payload
        })
    }

    fn seal_for_concat(sn: &SN, name: StreamName) {
        let extent = sn.open(name, MADE, testing::extents().instances).unwrap();
        let sealed =
            sn.close(name, extent.extent.id, came(12, 400), MADE, testing::extents().instances, 1);
        assert!(sealed.is_err(), "a per-stream limit of one seals the source");
    }

    #[test]
    fn self_concat_copies_extent_references_and_leaves_destination_open() {
        let sn = sn_with_stream(0, 7);
        seal_for_concat(&sn, named(0, 7));

        let answer = sn.concat_streams(&concat_request(named(0, 9), named(0, 7), named(0, 7)));
        assert_eq!(answer.status, Status::Ok, "{}", answer.message().unwrap_or_default());

        let id = {
            let state = sn.global_lock.read();
            let destination = &state.stream_map[&named(0, 9)];
            let refs = stream_refs(&state, destination);
            assert_eq!(refs.len(), 2, "A || A has two extent references");
            assert_eq!(destination.sealed_records, SRoff::new(24));
            assert!(
                destination.open_extent(&state.stream_extras, &state.extent_table).is_none(),
                "concatenation does not open an extent"
            );
            assert!(!destination.sealed_stream, "the result remains appendable");
            let first = refs.get(0).unwrap();
            let second = refs.get(1).unwrap();
            assert_eq!(first, second, "self-concat shares the same immutable extent");
            first
        };
        let mut state = sn.global_lock.write();
        let SNState { extent_table, extent_extras, .. } = &mut *state;
        let extents = extent_table;
        assert_eq!(extents.iter().filter(|extent| extent.deletion.is_valid()).count(), 1);
        let extent = &mut extents[id.get() as usize];
        assert_eq!(counts(extent_extras, extent).1, 3);
        let extras = extent_extras;
        assert!(!extras.release_reference(extent).unwrap());
        assert!(!extras.release_reference(extent).unwrap());
        assert!(!extent.deletion.extra());
        assert!(extras.get(extent).is_none());
        assert_eq!(extras.counts(extent), (1, 1));
        assert!(extras.release_reference(extent).unwrap());
        assert!(extras.release_reference(extent).is_err());
    }

    #[test]
    fn stream_concat_rejects_the_configured_per_stream_limit() {
        let mut sn = sn_with_stream(0, 7);
        sn.per_stream = 1;
        seal_for_concat(&sn, named(0, 7));
        let answer = sn.concat_streams(&concat_request(named(0, 9), named(0, 7), named(0, 7)));
        assert_eq!(answer.status, Status::BadRequest);
        assert_eq!(
            answer.message().as_deref(),
            Some("concat-streams would exceed the per-stream extent limit")
        );
    }

    #[test]
    fn stream_concat_requires_sealed_sources() {
        let sn = sn_with_stream(0, 7);

        let answer = sn.concat_streams(&concat_request(named(0, 9), named(0, 7), named(0, 7)));
        assert_eq!(answer.status, Status::BadRequest, "{}", answer.message().unwrap_or_default());
        assert!(answer.message().unwrap_or_default().contains("sealed"));
    }

    #[test]
    fn stream_concat_rejects_a_nonempty_destination() {
        let sn = sn_with_stream(0, 7);
        add_stream(&sn, 0, 9);
        seal_for_concat(&sn, named(0, 7));
        seal_for_concat(&sn, named(0, 9));

        let answer = sn.concat_streams(&concat_request(named(0, 9), named(0, 7), named(0, 7)));
        assert_eq!(answer.status, Status::BadRequest);
        assert!(answer.message().unwrap_or_default().contains("destination"));
    }

    #[test]
    fn stream_concat_destination_flags_control_creation() {
        let sn = sn_with_stream(0, 7);
        seal_for_concat(&sn, named(0, 7));

        let missing_required = sn.concat_streams(&concat_request_with_flags(
            named(0, 9),
            named(0, 7),
            named(0, 7),
            true,
            false,
        ));
        assert_eq!(missing_required.status, Status::NotFound);

        let created = sn.concat_streams(&concat_request_with_flags(
            named(0, 9),
            named(0, 7),
            named(0, 7),
            false,
            true,
        ));
        assert_eq!(created.status, Status::Ok);

        let existing_required_absent = sn.concat_streams(&concat_request_with_flags(
            named(0, 9),
            named(0, 7),
            named(0, 7),
            false,
            true,
        ));
        assert_eq!(existing_required_absent.status, Status::BadRequest);
    }

    #[test]
    fn stream_concat_rejects_conflicting_destination_flags() {
        let sn = sn_with_stream(0, 7);
        let answer = sn.concat_streams(&concat_request_with_flags(
            named(0, 9),
            named(0, 7),
            named(0, 7),
            true,
            true,
        ));
        assert_eq!(answer.status, Status::BadRequest);
    }

    #[test]
    fn a_stream_opens_one_extent_however_often_it_is_asked() {
        let sn = sn_with_stream(0, 7);
        let want = testing::extents().instances;
        let first = sn.open(named(0, 7), TimeSec::new(1_000_000), want).unwrap();
        let again = sn.open(named(0, 7), TimeSec::new(1_000_001), want).unwrap();
        assert_eq!(first.extent.id, again.extent.id, "the second ask should find the open extent");
        assert_eq!(first.extent.created, again.extent.created);
        assert_eq!(sn.extents.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn extent_cap() {
        let mut config = testing::sn_config();
        config.max_extents = 2;
        let sn = SN::new(config, 10, SnId::FIRST, default_disks()).unwrap();
        let mut stream = SnStream::new(TimeSec::new(100), SnId::FIRST);
        let disk_count = sn.global_lock.read().disk_roster.len();
        let first = {
            let mut state = sn.global_lock.write();
            let SNState { extent_table, extents, stream_extras, reference_tree_pool, .. } =
                &mut *state;
            sn.appendable(
                extent_table,
                &mut stream,
                extents,
                stream_extras,
                reference_tree_pool,
                disk_count,
                TimeSec::new(100),
                4,
            )
        }
        .unwrap();
        assert!(first.extent.id.is_some());
        assert_eq!(sn.config.max_extents, 2);
        assert_eq!(sn.global_lock.read().extent_table.len(), 2);
        stream.tail_or_extra = ExtentId::NONE.get();
        let result = {
            let mut state = sn.global_lock.write();
            let SNState { extent_table, extents, stream_extras, reference_tree_pool, .. } =
                &mut *state;
            sn.appendable(
                extent_table,
                &mut stream,
                extents,
                stream_extras,
                reference_tree_pool,
                disk_count,
                TimeSec::new(101),
                4,
            )
        };
        assert!(result.is_err());
        assert_eq!(sn.global_lock.read().extent_table.len(), 2);
    }

    #[test]
    fn an_extent_on_a_stream_that_does_not_exist_is_refused() {
        let sn = SN::new(
            testing::sn_config(),
            testing::extents().per_stream,
            SnId::new(0),
            default_disks(),
        )
        .unwrap();
        assert!(sn.open(named(0, 7), TimeSec::new(1_000_000), 4).is_err());
    }

    /// Sealing records what the extent came to and names the next one, whose
    /// numbering starts where the last one stopped.
    #[test]
    fn sealing_starts_the_next_extent_where_the_last_one_stopped() {
        let sn = sn_with_stream(0, 7);
        let want = testing::extents().instances;
        // ⚠️ Asserted on the *stream*, because an extent no longer carries where it starts
        // (§17.29.1) — which is the point: the running total is the stream's, and testing it
        // there tests the thing that is actually maintained.
        let first = sn.open(named(0, 7), TimeSec::new(1_000_000), want).unwrap();
        assert_eq!(sn.starts_at(0, 7), SRoff::new(0));

        // Twelve records in it, and 400 bytes.
        let second = sn
            .close(
                named(0, 7),
                first.extent.id,
                came(12, 400),
                TimeSec::new(1_000_001),
                want,
                ROOMY,
            )
            .unwrap();
        assert_ne!(second.extent.id, first.extent.id, "a fresh extent");
        assert_eq!(sn.starts_at(0, 7), SRoff::new(12), "numbering carries on");

        let third = sn
            .close(named(0, 7), second.extent.id, came(5, 90), TimeSec::new(1_000_002), want, ROOMY)
            .unwrap();
        assert_eq!(sn.starts_at(0, 7), SRoff::new(17));
        assert_eq!(third.extent.records, ERoff::ZERO, "and the fresh one holds nothing yet");
        assert_eq!(sn.sealed.load(Ordering::Relaxed), 2);

        // And the positions the stream hands out are the running sum of what came before.
        assert_eq!(sn.firsts(0, 7), vec![SRoff::ZERO, SRoff::new(12)], "one per sealed extent");
    }

    /// Where the open extent starts, for a test.
    impl SN {
        fn starts_at(&self, range: u64, stream: u32) -> SRoff {
            self.global_lock.read().stream_map[&named(range, stream)].sealed_records
        }

        /// The stream-local first record of every sealed extent, recomputed by summing.
        fn firsts(&self, range: u64, stream: u32) -> Vec<SRoff> {
            let state = self.global_lock.read();
            let held = &state.stream_map[&named(range, stream)];
            let refs = stream_refs(&state, held);
            (0..refs.len())
                .map(|index| {
                    let (records, _) = refs
                        .prefix(index, |id| {
                            let extent =
                                state.extent_table.get(id.get() as usize).ok_or_else(|| {
                                    Error::new("stream reference names an unknown extent")
                                })?;
                            Ok((extent.records.number(), extent.logical.number()))
                        })
                        .unwrap()
                        .unwrap();
                    SRoff::new(records)
                })
                .collect()
        }
    }

    /// ⚠️ **The spot the `args(0)` bug was at** (§17.29.5). `open-extent` answers with the
    /// extent *and where it starts in this stream*, and the second one is easy to get wrong
    /// by passing a literal: the same argument used to mean "how many records" and now means
    /// "from which record", so `0` stayed correct-looking and became wrong. Nothing at this
    /// tier caught it, because `open` itself was right — the mistake was in the answer.
    #[test]
    fn the_open_extent_answers_with_where_it_starts_in_the_stream() {
        let sn = sn_with_stream(0, 7);
        let want = testing::extents().instances;
        let first = sn.open(named(0, 7), TimeSec::new(1_000_000), want).unwrap();
        assert_eq!(first.first, SRoff::ZERO, "the first extent starts the stream");

        // Seal it with twelve records, so the next one does not start at zero.
        sn.close(named(0, 7), first.extent.id, came(12, 400), TimeSec::new(1_000_001), want, ROOMY)
            .unwrap();
        let next = sn.open(named(0, 7), TimeSec::new(1_000_002), want).unwrap();
        assert_eq!(next.first, SRoff::new(12), "and the next carries on from what came before");

        // And the answer on the wire says so, which is the argument that was wrong: third
        // field is the first record, fourth is the count.
        let answer = sn.extent_data_args(&next.extent, next.first);
        let (mut payload, rest) = structure(&answer, Op::ExtentResp, "an extent").unwrap();
        assert!(rest.is_empty());
        let _id = payload.extent_id().unwrap();
        let _stage = payload.stage_id().unwrap();
        let _created = payload.time_sec().unwrap();
        let at = payload.sroff().unwrap();
        let records = payload.eroff().unwrap();
        assert_eq!((at, records), (SRoff::new(12), ERoff::ZERO), "starts at 12, holds nothing yet");
    }

    /// An extent already sealed by somebody else does not fail: the caller wanted
    /// somewhere to append, and the extent that replaced it is the answer. The shared
    /// state write lock makes concurrent seal requests serialize on that stream.
    #[test]
    fn sealing_an_extent_that_is_already_gone_gives_the_one_that_replaced_it() {
        let sn = sn_with_stream(0, 7);
        let want = testing::extents().instances;
        let first = sn.open(named(0, 7), TimeSec::new(1_000_000), want).unwrap();
        let second = sn
            .close(named(0, 7), first.extent.id, came(4, 100), TimeSec::new(1_000_001), want, ROOMY)
            .unwrap();
        // A request that saw the seal a moment later, naming the extent that is now
        // sealed, and one naming an extent this stream never had.
        assert_eq!(
            sn.close(
                named(0, 7),
                first.extent.id,
                came(4, 100),
                TimeSec::new(1_000_002),
                want,
                ROOMY
            )
            .unwrap()
            .extent
            .id,
            second.extent.id
        );
        assert_eq!(
            sn.close(
                named(0, 7),
                ExtentId::new(999),
                came(0, 0),
                TimeSec::new(1_000_003),
                want,
                ROOMY
            )
            .unwrap()
            .extent
            .id,
            second.extent.id
        );
        assert_eq!(sn.sealed.load(Ordering::Relaxed), 1, "sealed once");
        assert_eq!(sn.extents.load(Ordering::Relaxed), 2, "two extents, not four");
    }

    /// Two appends can find the same extent full at once, so sealing it twice must
    /// not open two extents. The second one gets whatever is open now.
    #[test]
    fn sealing_the_same_extent_twice_opens_one_extent() {
        let sn = sn_with_stream(0, 7);
        let want = testing::extents().instances;
        let first = sn.open(named(0, 7), TimeSec::new(1_000_000), want).unwrap();
        let second = sn
            .close(named(0, 7), first.extent.id, came(4, 100), TimeSec::new(1_000_001), want, ROOMY)
            .unwrap();
        let repeat = sn
            .close(named(0, 7), first.extent.id, came(4, 100), TimeSec::new(1_000_002), want, ROOMY)
            .unwrap();
        assert_eq!(repeat.extent.id, second.extent.id, "the extent that is open now");
        assert_eq!(sn.sealed.load(Ordering::Relaxed), 1, "sealed once");
    }

    /// A stream seals when it has all the extents it is allowed, and then it will
    /// take no more — which is the object's problem, not this stream's.
    #[test]
    fn a_stream_seals_once_it_has_its_extents() {
        let sn = sn_with_stream(0, 7);
        let want = testing::extents().instances;
        // Room for two extents, so the second seal fills the stream.
        let two = 2;
        let first = sn.open(named(0, 7), TimeSec::new(1_000_000), want).unwrap();
        let second = sn
            .close(named(0, 7), first.extent.id, came(10, 100), TimeSec::new(1_000_001), want, two)
            .unwrap();
        assert_eq!(sn.starts_at(0, 7), SRoff::new(10));

        let full = sn
            .close(named(0, 7), second.extent.id, came(7, 70), TimeSec::new(1_000_002), want, two)
            .expect_err("the stream should be full");
        assert!(full.why.is_none(), "full is not a failure");
        assert_eq!(full.records, SRoff::new(17), "what the whole stream came to");
        assert_eq!(sn.sealed_streams.load(Ordering::Relaxed), 1);

        // And it stays sealed: nothing opens another extent on it.
        let again = sn.open(named(0, 7), TimeSec::new(1_000_003), want).expect_err("sealed");
        assert_eq!(again.records, SRoff::new(17));
        assert!(again.why.is_none());
    }

    /// A record in a sealed extent is found there; one past everything sealed goes to
    /// the open extent, because how far that reaches is the EN's to say.
    #[test]
    fn a_record_is_found_in_the_extent_holding_it() {
        let sn = sn_with_stream(0, 7);
        let want = testing::extents().instances;
        let first = sn.open(named(0, 7), TimeSec::new(1_000_000), want).unwrap();
        let second = sn
            .close(named(0, 7), first.extent.id, came(3, 60), TimeSec::new(1_000_001), want, ROOMY)
            .unwrap();
        let third = sn
            .close(named(0, 7), second.extent.id, came(2, 40), TimeSec::new(1_000_002), want, ROOMY)
            .unwrap();

        let holds = |record: u64| {
            // The whole name, built from the shape rather than three numbers in a row (#109).
            let mut payload = StructWriter::new();
            payload.range_id(RangeId::new(0));
            payload.stream_id(StreamId::new(7));
            payload.time_sec(MADE);
            payload.sroff(SRoff::new(record));
            let ask = Req::new(Op::LocateRecord).structure(payload);
            let answer = sn.locate(&ask);
            assert_eq!(answer.status, Status::Ok, "record {record}");
            let (mut payload, rest) =
                structure(answer.args(), Op::ExtentResp, "an extent").expect("an extent");
            assert!(rest.is_empty());
            payload.extent_id().expect("an extent id").number()
        };
        // Records 0 to 2 are in the first extent, 3 and 4 in the second, and
        // anything from 5 on is routed to the one still open.
        assert_eq!(holds(0), first.extent.id.number());
        assert_eq!(holds(2), first.extent.id.number());
        assert_eq!(holds(3), second.extent.id.number());
        assert_eq!(holds(4), second.extent.id.number());
        assert_eq!(holds(5), third.extent.id.number());
        assert_eq!(holds(500), third.extent.id.number(), "the EN says whether it is really there");
    }

    /// A stream with no extent at all has nowhere to look.
    #[test]
    fn a_record_in_a_stream_with_no_extent_is_not_found() {
        let sn = sn_with_stream(0, 7);
        let answer = sn.locate(&{
            let mut payload = StructWriter::new();
            payload.range_id(RangeId::new(0));
            payload.stream_id(StreamId::new(7));
            payload.time_sec(MADE);
            payload.sroff(SRoff::ZERO);
            Req::new(Op::LocateRecord).structure(payload)
        });
        assert_eq!(answer.status, Status::NotFound);
    }

    #[test]
    fn instances_are_four_distinct_disks_chosen_randomly() {
        for _ in 0..20 {
            let picked = pick_disks(7, testing::extents().instances).unwrap();
            assert_eq!(picked.len(), testing::extents().instances);
            let mut sorted = picked.clone();
            sorted.sort();
            sorted.dedup();
            assert_eq!(sorted.len(), testing::extents().instances, "{picked:?} repeats a disk");
        }
    }

    /// Fewer ENs than an extent has instances cannot be papered over by repeating
    /// one: four instances on three machines is three failure domains.
    #[test]
    fn too_few_ens_is_an_error_not_a_repeat() {
        assert!(pick_disks(3, testing::extents().instances).is_err());
    }

    #[test]
    fn disks_are_chosen_from_all_available_nodes_and_disks() {
        // 10 disks total (e.g., 2 ENs with 5 disks each)
        let picked = pick_disks(10, 4).unwrap();
        assert_eq!(picked.len(), 4);
        let mut sorted = picked.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), 4, "should be distinct");
        // Verify they are within range
        for id in picked {
            assert!(id.get() < 10);
        }
    }

    /// The four ENs in the default roster are enough for an extent.
    #[test]
    fn the_test_roster_has_enough_disks_for_an_extent() {
        let cluster = testing::cluster();
        let mut disks = Vec::new();
        for en in cluster.services_of_kind(ServiceKind::En) {
            let en_id = EnId::new(en.number());
            for d in 0..5 {
                disks.push((en_id, DiskId::new(d)));
            }
        }
        assert!(disks.len() >= testing::extents().instances);
        assert!(pick_disks(disks.len(), testing::extents().instances).is_ok());
    }

    fn disk_usage_state(disks: &[(u64, u16, u64, u64, EnDiskStatus)]) -> SNState {
        let mut state = SNState::new(1).unwrap();
        for &(en, disk, total_bytes, used_bytes, status) in disks {
            state.ens.entry(EnId::new(en)).or_default().disks.insert(
                DiskId::new(disk),
                EnDiskInfo::new(
                    total_bytes as f64,
                    used_bytes as f64,
                    status,
                    TimeSec::new(123),
                    Scn::new(0),
                ),
            );
        }
        for en in state.ens.values_mut() {
            recompute_en_sync_due_times(en);
        }
        rebuild_disk_usage(
            &mut state,
            TimeSec::new(123),
            1.0,
            0.05,
            1.333,
            testing::extents().instances,
        )
        .unwrap();
        state
    }

    fn disk_usage_indexes(state: &SNState) -> HashMap<SnEnDiskId, SnDiskId> {
        state
            .disk_usage
            .iter()
            .enumerate()
            .map(|(at, row)| (row.id, SnDiskId::new(at as u32)))
            .collect()
    }

    #[test]
    fn disk_usage_table_omits_unavailable_disks_and_weights_ready_capacity() {
        let state = disk_usage_state(&[
            (0, 0, 100, 50, EnDiskStatus::Ready),
            (0, 1, 200, 100, EnDiskStatus::Ready),
            (1, 0, 100_000, 0, EnDiskStatus::Unavailable),
            (1, 1, 200_000, 0, EnDiskStatus::Deleted),
        ]);

        assert_eq!(state.disk_usage.len(), 2);
        assert_eq!(state.disk_usage_available_disks, 2);
        assert_eq!(state.disk_usage[0].id, SnEnDiskId::new(EnId::new(0), DiskId::new(0)));
        assert_eq!(state.disk_usage[0].cumulative_usage, 50.0);
        assert_eq!(state.disk_usage[0].cumulative_total_space, 100.0);
        assert_eq!(state.disk_usage[0].cumulative_adjusted_free_space, 47.5);
        assert_eq!(state.disk_usage[1].id, SnEnDiskId::new(EnId::new(0), DiskId::new(1)));
        assert_eq!(state.disk_usage[1].cumulative_usage, 150.0);
        assert_eq!(state.disk_usage[1].cumulative_total_space, 300.0);
        assert_eq!(state.disk_usage[1].cumulative_adjusted_free_space, 142.5);

        let indexes = disk_usage_indexes(&state);
        let first = pick_from_disk_usage(
            &state.disk_usage,
            state.disk_usage_available_disks,
            &indexes,
            1,
            10,
            |total| {
                assert_eq!(total, 142.5);
                0.0
            },
        )
        .unwrap();
        let second = pick_from_disk_usage(
            &state.disk_usage,
            state.disk_usage_available_disks,
            &indexes,
            1,
            10,
            |total| {
                assert_eq!(total, 142.5);
                47.5
            },
        )
        .unwrap();
        assert_eq!(first, [SnDiskId::new(0)]);
        assert_eq!(second, [SnDiskId::new(1)]);
    }

    #[test]
    fn cumulative_disk_capacity_can_exceed_u64() {
        let state = disk_usage_state(&[
            (0, 0, u64::MAX, 0, EnDiskStatus::Ready),
            (0, 1, u64::MAX, 0, EnDiskStatus::Ready),
        ]);
        let last = state.disk_usage.last().unwrap();
        assert!(last.cumulative_total_space > u64::MAX as f64);
        assert!(last.cumulative_adjusted_free_space > u64::MAX as f64);

        let indexes = disk_usage_indexes(&state);
        let picked = pick_from_disk_usage(
            &state.disk_usage,
            state.disk_usage_available_disks,
            &indexes,
            1,
            10,
            |total| {
                assert!(total > u64::MAX as f64);
                0.0
            },
        )
        .unwrap();
        assert_eq!(picked, [SnDiskId::new(0)]);
    }

    #[test]
    fn zero_reported_free_space_gives_ready_disks_equal_minimum_weight() {
        let state = disk_usage_state(&[
            (0, 0, 100, 100, EnDiskStatus::Ready),
            (0, 1, 200, 200, EnDiskStatus::Ready),
        ]);
        assert_eq!(state.disk_usage.len(), 2);
        assert_eq!(state.disk_usage[0].cumulative_adjusted_free_space, 1.0);
        assert_eq!(state.disk_usage[1].cumulative_adjusted_free_space, 2.0);

        let indexes = disk_usage_indexes(&state);
        for (byte, expected) in [(0.0, SnDiskId::new(0)), (1.0, SnDiskId::new(1))] {
            let picked = pick_from_disk_usage(
                &state.disk_usage,
                state.disk_usage_available_disks,
                &indexes,
                1,
                10,
                |total| {
                    assert_eq!(total, 2.0);
                    byte
                },
            )
            .unwrap();
            assert_eq!(picked, [expected]);
        }

        let all = pick_from_disk_usage(
            &state.disk_usage,
            state.disk_usage_available_disks,
            &indexes,
            2,
            10,
            |_| panic!("all available disks should be selected directly"),
        )
        .unwrap();
        assert_eq!(all, [SnDiskId::new(0), SnDiskId::new(1)]);
    }

    #[test]
    fn placement_uses_the_current_threads_seeded_rng() {
        let state = disk_usage_state(&[
            (0, 0, 100, 50, EnDiskStatus::Ready),
            (0, 1, 200, 100, EnDiskStatus::Ready),
            (0, 2, 300, 150, EnDiskStatus::Ready),
        ]);
        let indexes = disk_usage_indexes(&state);
        let select = || {
            pick_from_disk_usage(
                &state.disk_usage,
                state.disk_usage_available_disks,
                &indexes,
                2,
                10,
                random_below,
            )
            .unwrap()
        };

        RNG.with(|rng| *rng.borrow_mut() = random::Rng::from_seed(0x5eed));
        let first = select();
        RNG.with(|rng| *rng.borrow_mut() = random::Rng::from_seed(0x5eed));
        let second = select();
        assert_eq!(first, second);
    }

    #[test]
    fn placement_rejects_zero_or_insufficient_ready_disks_before_drawing() {
        let one_ready = disk_usage_state(&[
            (0, 0, 100, 0, EnDiskStatus::Ready),
            (0, 1, 100, 0, EnDiskStatus::Unavailable),
        ]);
        let indexes = disk_usage_indexes(&one_ready);
        assert!(
            pick_from_disk_usage(
                &one_ready.disk_usage,
                one_ready.disk_usage_available_disks,
                &indexes,
                2,
                10,
                |_| panic!("insufficient disks must fail before drawing"),
            )
            .is_err()
        );

        let none_ready = disk_usage_state(&[(0, 0, 100, 0, EnDiskStatus::Deleted)]);
        let indexes = disk_usage_indexes(&none_ready);
        assert!(
            pick_from_disk_usage(
                &none_ready.disk_usage,
                none_ready.disk_usage_available_disks,
                &indexes,
                1,
                10,
                |_| panic!("no available disks must fail before drawing"),
            )
            .is_err()
        );
    }

    #[test]
    fn placement_stops_after_the_configured_duplicate_retries() {
        let state = disk_usage_state(&[
            (0, 0, 100, 0, EnDiskStatus::Ready),
            (0, 1, 100, 0, EnDiskStatus::Ready),
            (0, 2, 100, 0, EnDiskStatus::Ready),
        ]);
        let indexes = disk_usage_indexes(&state);
        let mut draws = 0;
        let result = pick_from_disk_usage(
            &state.disk_usage,
            state.disk_usage_available_disks,
            &indexes,
            2,
            2,
            |_| {
                draws += 1;
                0.0
            },
        );
        assert!(result.is_err());
        assert_eq!(draws, 4, "one initial draw and three draws for the second instance");
    }
}
