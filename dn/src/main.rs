//! DN, the Directory Node: objects by name, and the streams they are made of.
//!
//! An object is indexed by name here, and it grows a stream at a time on the SNs
//! that record them — no inlining of small objects and no coalescing of several
//! objects into one stream, both of which come later and both of which would hide
//! what a create costs. DN owns the `StreamId`; the SN it picks records
//! `(RangeId, StreamId)`.
//!
//! ⚠️ **The linear hash by name is a stand-in for a B-tree.** Object and stream
//! metadata are protected by the Raft global lock; stream slots use StreamId as
//! their stable index and are reclaimed by the exclusive-lock pass after deletion.
//!
//! A create waits on an SN, and waits without holding a worker: the names are
//! taken, the streams are asked for, and the client's `Reply` travels with that
//! request to be answered when the SN says the streams exist.

mod checkpoint;

use common::config::{DNConfig, ServiceKind};
use common::deletion::{
    Delete, Extra, Flags, SharedExtras, Target, bad, forward, read_soft_deleted,
    with_read_soft_deleted,
};
use common::framing::Framing;
use common::ids::{
    DiskId, DnId, EnId, ExtentId, ObjectId, ObjectStreamListId, RangeId, SnId, StreamId,
};
use common::info::{
    AppendFlags, Batch, Described, Expecting, ExtentRow, ExtentRun, InfoMetric, InfoRange, Listing,
    ObjectName, PackedSlice, Shape, StreamDone, StreamName, StreamRow, Totals, UNKNOWN, Wanted,
    read_batch_ranges, write_batch_ranges,
};
use common::logw;
use common::offset::{ECoff, ELoff, ERoff, OCoff, OEoff, OLoff, ORoff, SCoff, SLoff, SRoff};
use common::range::{Detail, Filled, Start, Want};
use common::reference_tree::{
    DnReferenceTreePool as ReferenceTreePool, StreamRefs, StreamRefsCursor,
};
use common::routing;
use common::server::{self, Process, Reply, Service};
use common::time::TimeSec;
use common::{
    AppendBlock, AppendIntent, AppendPayloadMetadata, AppendPayloadSource, Arg, EnReceipt, Op, Req,
    Resp, Status, StructWriter, structure,
};
#[cfg(test)]
use parking_lot::{
    MappedRwLockReadGuard, MappedRwLockWriteGuard, RwLockReadGuard, RwLockWriteGuard,
};
use raft::codec::Wire;
use raft::runtime::{Host, Settings as RaftSettings};
use std::collections::{HashMap, VecDeque};
use std::mem::align_of;
use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const SERVES: &[Op] = &[
    Op::Raft,
    Op::ForwardRequest,
    Op::CreateObject,
    Op::BatchCreate,
    Op::ObjectInfo,
    Op::BatchInfo,
    Op::LocateStream,
    Op::ExtendObject,
    Op::MakeDirectory,
    Op::RemoveDirectory,
    Op::List,
    Op::Stat,
    Op::DeleteObject,
    Op::SoftDeleteObject,
    Op::UndeleteObject,
    Op::SetExpiry,
    Op::CloneObject,
    Op::ConcatObjects,
    Op::SealObject,
    Op::Count,
    Op::TimeRange,
];

/// A single open stream can grow to just under 2^62 records. Do not create one
/// above this point, so the object's record offset remains representable even
/// though the stream itself does not need to know the object's total.
const OPEN_STREAM_RECORD_LIMIT: u64 = 3 * (1u64 << 62);
const CREATE_REJECT_KEEP: u64 = 1 << 16;
// FLAG GROUP: Object.localflags
const APPEND_IN_PROGRESS: u8 = 0x1;
const SEAL_IN_PROGRESS: u8 = 0x2;
const OBJECT_BUSY: u8 = APPEND_IN_PROGRESS | SEAL_IN_PROGRESS;
const OBJECT_ID_RESERVED: u8 = 0x80;
const MAX_OBJECT_REFERENCE_NODES: u32 = 1 << 22;

type ExtentReply = (ExtentRun, Vec<ExtentRow>);
type ConcatTotals = Vec<(String, StreamName, Totals)>;

/// One original stream-row request. The index is a reply slot, not a stream identity.
#[derive(Debug, Clone)]
struct ExtentAsk {
    row: usize,
    name: StreamName,
    range: InfoRange,
}

const BATCH_ANSWERS: u64 = Detail::Streams.bit() | Detail::Counts.bit();

/// Which `Detail` bits this build actually answers.
///
/// **Streams and counts locally; extents and instances by asking the SNs** (§17.22). Capabilities
/// need the key of #82 and the stream flags of §4.1.1 do not exist — so a caller asking for those is
/// told which by name rather than handed an answer that quietly omits what it asked for.
/// The answer for a lookup: the plain row when a record was named or no detail was
/// asked for, and the levelled answer otherwise.
///
/// ⚠️ **`locate-stream` always gets the plain row.** It asks *which stream holds this
/// record*, an FE's question on the read path, and it must keep the shape `Located::of`
/// reads — so detail is an `object-info` feature and not a lookup feature.
fn describe_at(
    object: &Object,
    table: &[Stream],
    lists: &ObjectStreamListTable,
    pool: &ReferenceTreePool,
    range: RangeId,
    dn: DnId,
    record: Option<ORoff>,
    want: &Want,
    limit: u64,
) -> Option<Answering> {
    match record {
        Some(_) => object.args(table, lists, pool, range, dn, record).map(Answering::Plain),
        None => match detailed(object, table, lists, pool, range, dn, want, limit) {
            Some(levelled) => Some(Answering::Levelled(levelled)),
            // No detail asked for, so the row that predates the field, byte for byte.
            None => object.args(table, lists, pool, range, dn, None).map(Answering::Plain),
        },
    }
}

/// Which shape a lookup's answer takes, and whether SNs have to be asked first.
enum Answering {
    Plain(Vec<Arg>),
    Levelled(Levelled),
}

/// What an object says about itself at the level asked for.
///
/// ⚠️ **The counts are exact even when the detail is not** (§9.1.3.2), which is what lets a caller
/// compute the requests it has not made yet instead of discovering them one answer at a time. The
/// stream count is the DN's own, so it costs nothing to include and is always right.
fn detailed(
    object: &Object,
    table: &[Stream],
    lists: &ObjectStreamListTable,
    pool: &ReferenceTreePool,
    range: RangeId,
    dn: DnId,
    want: &Want,
    limit: u64,
) -> Option<Levelled> {
    let args = object.args(table, lists, pool, range, dn, None)?;
    if want.detail == 0 {
        return None;
    }

    let total = StreamId::of_number(object.streams.len(object.deletion, lists) as u64)
        .expect("object stream count fits");
    let prior_len = object.streams.prior_len(object.deletion, lists);
    let range = want.range;
    let from = if range.is_full() {
        want.from
    } else {
        match range.metric {
            InfoMetric::Records => Start::Record(ORoff::new(range.start)),
            InfoMetric::Logical => Start::Logical(OLoff::new(range.start)),
            InfoMetric::Extents => want.from,
        }
    };
    let first = match (range, from) {
        (range, _) if range.metric == InfoMetric::Extents => {
            if object.packed.is_some() {
                if range.start == 0 { 0 } else { prior_len }
            } else {
                object
                    .streams
                    .index_by_extent_count(object.deletion, lists, pool, range.start, |id| {
                        measure_object_stream_extent_count(id, table)
                    })
                    .ok()?
                    .unwrap_or(prior_len)
            }
        }
        (_, Start::Record(_)) if object.packed.is_some() => 0,
        (_, Start::Record(from)) => {
            let cursor = object.cursor_at_record(table, lists, pool, from.number()).ok()?;
            cursor.map_or(prior_len, |cursor| cursor.reference_ordinal())
        }
        (_, Start::Logical(offset)) => {
            if object.packed.is_some() {
                // A packed object occupies one extent. Its logical start is inside
                // that slice, while SN indexes the containing extent by stream record.
                0
            } else {
                let cursor = object.cursor_at_logical(table, lists, pool, offset.number()).ok()?;
                cursor.map_or(prior_len, |cursor| cursor.reference_ordinal())
            }
        }
        (_, Start::RecordThen(_, _)) => {
            unreachable!("unsupported ObjectInfo start passed validation")
        }
    };
    let range_empty = range.length == 0;
    let range_end_stream = if let Some(slice) = object.packed {
        let intersects = match range.metric {
            InfoMetric::Records => range.start < slice.records.number(),
            InfoMetric::Logical => range.start < slice.logical_length.number(),
            InfoMetric::Extents => range.start == 0,
        };
        intersects.then_some(0)
    } else {
        match range {
            range if range.length != 0 && range.metric == InfoMetric::Records => {
                let last =
                    range.end().saturating_sub(1).min(u128::from(ORoff::MAX.number())) as u64;
                object
                    .cursor_at_record(table, lists, pool, last)
                    .ok()?
                    .map(|cursor| cursor.reference_ordinal())
            }
            range if range.length != 0 && range.metric == InfoMetric::Logical => {
                let last =
                    range.end().saturating_sub(1).min(u128::from(OLoff::MAX.number())) as u64;
                object
                    .cursor_at_logical(table, lists, pool, last)
                    .ok()?
                    .map(|cursor| cursor.reference_ordinal())
            }
            range if range.length != 0 && range.metric == InfoMetric::Extents => {
                let end = range.end();
                if end == 0 {
                    None
                } else {
                    let target = end - 1;
                    let found = if target <= u128::from(u64::MAX) {
                        object
                            .streams
                            .index_by_extent_count(
                                object.deletion,
                                lists,
                                pool,
                                target as u64,
                                |id| measure_object_stream_extent_count(id, table),
                            )
                            .ok()?
                    } else {
                        None
                    };
                    found.or_else(|| object.streams.len(object.deletion, lists).checked_sub(1))
                }
            }
            _ => None,
        }
    };

    // One entry for the object, then one per stream, against whichever cap is smaller.
    let cap = match want.limit {
        0 => limit,
        asked => asked.min(limit),
    };
    let room = cap.saturating_sub(1);
    let mut rows = Vec::new();
    let counts_only = want.wants(Detail::Counts) && !want.wants(Detail::Streams);
    if want.wants(Detail::Streams) {
        let streams = object.streams_from_at(table, lists, pool, first);
        let stream_room = if range_empty {
            0
        } else {
            range_end_stream.map_or(room as usize, |last| {
                last.saturating_sub(first).saturating_add(1).min(room as usize)
            })
        };
        let streams = streams.take(stream_room);
        let mut position = object
            .streams
            .cursor_at_ordinal(object.deletion, lists, pool, first, |id| {
                let (records, logical, _) = measure_object_stream(id, table, object.framing)?;
                Ok((records, logical))
            })
            .ok()?;
        let mut first_extent = if object.packed.is_some() {
            OEoff::ZERO
        } else {
            let (known, unknown) = object
                .streams
                .prefix_extent_count(object.deletion, lists, pool, first, |id| {
                    measure_object_stream_extent_count(id, table)
                })
                .ok()??;
            if unknown != 0 { OEoff::NONE } else { OEoff::of_number(known).unwrap_or(OEoff::MAX) }
        };
        for (at, held) in streams {
            let packed = object.packed;
            let first_logical =
                OLoff::of_number(position.as_ref().map_or(0, ObjectStreamCursor::logical_offset))
                    .unwrap_or(OLoff::MAX);
            rows.push(StreamRow {
                stream: held.id,
                sn: held.sn,
                first_record: at,
                first_logical,
                first_extent,
                stream_record_offset: packed
                    .map_or(SRoff::ZERO, |slice| slice.stream_record_offset),
                // ⚠️ UNKNOWN, not zero: how far the stream being appended to reaches is
                // not the DN's to say (§6.3), and a sealed stream may hold nothing.
                records: packed.map_or(held.records, |slice| SRoff::from_extent(slice.records)),
                created: held.created,
                // Logical totals are exact once sealed; compressed totals can change later.
                // ObjectInfo reads SN totals for its reply without changing this cache.
                totals: packed.map_or_else(
                    || visible_totals(object.framing, held.totals(), held.records),
                    |slice| Totals {
                        extents: ExtentId::FIRST,
                        logical: SLoff::from_extent(slice.logical_length),
                        compressed: SCoff::from_extent(slice.compressed_length),
                    },
                ),
                given: ExtentId::FIRST,
            });
            if let Some(cursor) = position.as_mut() {
                cursor
                    .next(|id| {
                        let (records, logical, _) =
                            measure_object_stream(id, table, object.framing)?;
                        Ok((records, logical))
                    })
                    .ok()?;
            }
            if object.packed.is_none() {
                first_extent = if first_extent.is_none() || held.extents.is_none() {
                    OEoff::NONE
                } else {
                    first_extent.plus(OEoff::from_stream(held.extents)).unwrap_or(OEoff::MAX)
                };
            }
        }
    }

    // Where to carry on: the first record of the stream after the last one described,
    // and nothing when the last stream described is the object's last.
    let after = first + rows.len();
    let next = if range_empty || range_end_stream.is_some_and(|last| after > last) {
        ORoff::NONE
    } else {
        object.streams_from_at(table, lists, pool, after).next().map_or(ORoff::NONE, |(at, _)| at)
    };
    let shape = Shape {
        streams: if want.wants(Detail::Counts) { total } else { StreamId::NONE },
        given: StreamId::of_number(rows.len() as u64).expect("stream row count fits"),
        extents: if want.wants(Detail::Counts) {
            object.cached_extents(table, lists, pool)
        } else {
            OEoff::NONE
        },
        entries: 1 + rows.len() as u64,
        // ⚠️ **Wherever a stream count was given, not only where stream rows were.** A
        // summary — counts and no rows — is what a batch asks the DNs it is not leading
        // (§9.1.3.12), and one that says `nothing more` while holding undescribed streams
        // contradicts the batch header that sent the caller back to it. So this says where a
        // stream listing *would* resume, which is true of a summary and of a truncation
        // alike (§17.24.2).
        next: if want.wants(Detail::Counts) || want.wants(Detail::Streams) {
            next
        } else {
            ORoff::NONE
        },
        records: if want.wants(Detail::Counts) {
            object.cached_records(table, lists, pool)
        } else {
            ORoff::NONE
        },
        logical: if want.wants(Detail::Counts) {
            object.logical(table, lists, pool)
        } else {
            OLoff::NONE
        },
        compressed: if want.wants(Detail::Counts) {
            object.compressed(table, lists, pool)
        } else {
            OCoff::NONE
        },
    };

    // The shape first, then the object, then its streams — so a reader knows how many
    // rows follow before it starts reading them.
    let answer_range = if range.is_full() {
        match want.from {
            Start::Record(start) => InfoRange {
                metric: InfoMetric::Records,
                start: start.number(),
                length: u64::MAX.saturating_sub(start.number()),
            },
            Start::Logical(start) => InfoRange {
                metric: InfoMetric::Logical,
                start: start.number(),
                length: u64::MAX.saturating_sub(start.number()),
            },
            Start::RecordThen(_, _) => unreachable!("unsupported start passed validation"),
        }
    } else {
        range
    };
    Some(Levelled {
        shape,
        head: args,
        rows,
        range: answer_range,
        hide_rows: counts_only,
        instances: want.wants(Detail::Instances),
    })
}

/// What a lookup came to before any SN was asked.
struct Levelled {
    shape: Shape,
    head: Vec<Arg>,
    rows: Vec<StreamRow>,
    range: InfoRange,
    hide_rows: bool,
    instances: bool,
}

impl Levelled {
    /// The DN-only answer, before any extent rows have been requested.
    fn args(self) -> Vec<Arg> {
        let rows = if self.hide_rows { 0 } else { self.rows.len() };
        let mut out = Vec::with_capacity(1 + self.head.len() + rows);
        out.push(self.shape.arg());
        out.extend(self.head);
        if self.hide_rows {
            return out;
        }
        for mut row in self.rows {
            row.given = ExtentId::FIRST;
            out.push(row.arg());
        }
        out
    }
}

/// A process-local object sidecar. It combines stream-list storage and deletion retention,
/// because Object.deletion.extra() discriminates this ID from an inline StreamId.
struct ObjectStreamList {
    previous: StreamRefs,
    tail: StreamId,
    retention: Extra<()>,
}

impl ObjectStreamList {
    fn new(tail: StreamId) -> Self {
        Self { previous: StreamRefs::new(), tail, retention: Extra::default() }
    }
}

#[repr(C)]
struct ObjectStreamListSlot {
    list: ObjectStreamList,
}

unsafe impl pool::PoolItem for ObjectStreamListSlot {
    unsafe fn init(slot: *mut Self) {
        // SAFETY: the pool supplies aligned, fresh storage for one object sidecar.
        unsafe { slot.write(Self { list: ObjectStreamList::new(StreamId::NONE) }) };
    }
}

const MAX_OBJECT_STREAM_LISTS: u32 = ObjectId::NONE.get();
type ObjectStreamListPool =
    pool::Pool<ObjectStreamListSlot, { align_of::<ObjectStreamListSlot>() }>;

/// Process-local object stream-list sidecars in a virtual bitmap pool.
/// The sidecar ID is assigned at runtime and reconstructed from checkpoint references.
struct ObjectStreamListTable {
    slots: ObjectStreamListPool,
    base: NonNull<ObjectStreamListSlot>,
    len: AtomicUsize,
}

// SAFETY: the mapping is stable; the DN global lock protects sidecar contents.
unsafe impl Send for ObjectStreamListTable {}
unsafe impl Sync for ObjectStreamListTable {}

impl ObjectStreamListTable {
    fn new() -> common::Result<Self> {
        let slots = ObjectStreamListPool::new(MAX_OBJECT_STREAM_LISTS, 0).map_err(|error| {
            common::Error::new(format!("reserve DN object stream-list pool: {error}"))
        })?;
        let base = slots.base_ptr();
        let len = AtomicUsize::new(slots.issued_blocks() as usize);
        Ok(Self { slots, base, len })
    }

    fn ptr(&self, id: ObjectStreamListId) -> Option<*mut ObjectStreamListSlot> {
        let index = id.get();
        if id.is_none() || index as usize >= self.len.load(Ordering::Acquire) {
            return None;
        }
        // SAFETY: the virtual mapping covers every published index and never moves.
        Some(unsafe { self.base.as_ptr().add(index as usize) })
    }

    fn get(&self, id: ObjectStreamListId) -> Option<&ObjectStreamList> {
        let ptr = self.ptr(id)?;
        if self.slots.is_free(id.get()).ok()? {
            return None;
        }
        // SAFETY: the object stream-list ID keeps this allocated slot live.
        Some(unsafe { &(*ptr).list })
    }

    fn get_mut(&mut self, id: ObjectStreamListId) -> Option<&mut ObjectStreamList> {
        let ptr = self.ptr(id)?;
        if self.slots.is_free(id.get()).ok()? {
            return None;
        }
        // SAFETY: this exclusive table borrow and the owning object ID keep the slot live.
        Some(unsafe { &mut (*ptr).list })
    }

    fn allocate(
        &self,
        list: ObjectStreamList,
    ) -> std::result::Result<ObjectStreamListId, (common::Error, ObjectStreamList)> {
        let block = match self.slots.alloc_with_len(&self.len) {
            Ok(block) => block,
            Err(error) => {
                return Err((
                    common::Error::new(format!("allocate DN object stream-list sidecar: {error}")),
                    list,
                ));
            }
        };
        let id = ObjectStreamListId::new(block.index());
        // SAFETY: this allocation uniquely owns the sidecar slot.
        unsafe { (*self.base.as_ptr().add(id.get() as usize)).list = list };
        std::mem::forget(block);
        Ok(id)
    }

    fn release(&mut self, id: ObjectStreamListId, pool: &ReferenceTreePool) {
        let Some(list) = self.get_mut(id) else { return };
        list.previous.clear(pool);
        *list = ObjectStreamList::new(StreamId::NONE);
        // SAFETY: the owning Object detached this ID before release.
        unsafe { self.slots.release_allocated(id.get()) }
            .expect("release detached DN object stream-list sidecar");
    }

    fn clear(&mut self, pool: &ReferenceTreePool) {
        let len = self.len.load(Ordering::Acquire);
        for index in 0..len {
            let index = index as u32;
            if !self.slots.is_free(index).expect("issued object stream-list slot") {
                let id = ObjectStreamListId::new(index);
                self.release(id, pool);
            }
        }
    }
}

impl Drop for ObjectStreamListTable {
    fn drop(&mut self) {
        for index in 0..self.len.load(Ordering::Acquire) {
            // Every issued slot is initialized, including released slots.
            unsafe { std::ptr::drop_in_place(self.base.as_ptr().add(index)) };
        }
    }
}

/// One word: an inline stream ID, or an ObjectStreamListId when deletion.EXTRA is set.
#[repr(C)]
struct ObjectStreams {
    tail_or_sidecar: u32,
}

impl ObjectStreams {
    fn new() -> Self {
        Self { tail_or_sidecar: StreamId::NONE.get() }
    }

    fn with_tail(tail: StreamId) -> Self {
        Self { tail_or_sidecar: tail.get() }
    }

    fn sidecar_id(&self, flags: Flags) -> Option<ObjectStreamListId> {
        flags.extra().then(|| ObjectStreamListId::new(self.tail_or_sidecar))
    }

    fn sidecar<'a>(
        &self,
        flags: Flags,
        lists: &'a ObjectStreamListTable,
    ) -> Option<&'a ObjectStreamList> {
        self.sidecar_id(flags).map(|id| lists.get(id).expect("object stream-list sidecar exists"))
    }

    fn sidecar_mut<'a>(
        &self,
        flags: Flags,
        lists: &'a mut ObjectStreamListTable,
    ) -> Option<&'a mut ObjectStreamList> {
        let id = self.sidecar_id(flags)?;
        Some(lists.get_mut(id).expect("object stream-list sidecar exists"))
    }

    fn tail(&self, flags: Flags, lists: &ObjectStreamListTable) -> StreamId {
        self.sidecar(flags, lists)
            .map_or_else(|| StreamId::new(self.tail_or_sidecar), |list| list.tail)
    }

    fn len(&self, flags: Flags, lists: &ObjectStreamListTable) -> usize {
        match self.sidecar(flags, lists) {
            Some(list) => list.previous.len() + usize::from(!list.tail.is_none()),
            None => usize::from(!StreamId::new(self.tail_or_sidecar).is_none()),
        }
    }

    fn is_empty(&self, flags: Flags, lists: &ObjectStreamListTable) -> bool {
        self.len(flags, lists) == 0
    }

    fn prior_len(&self, flags: Flags, lists: &ObjectStreamListTable) -> usize {
        self.sidecar(flags, lists).map_or(0, |list| list.previous.len())
    }

    fn extent_count_total(
        &self,
        flags: Flags,
        lists: &ObjectStreamListTable,
        _pool: &ReferenceTreePool,
        mut measure_extent_count: impl FnMut(StreamId) -> common::Result<Option<u64>>,
    ) -> common::Result<(u64, u32)> {
        let (mut known, mut unknown) =
            self.sidecar(flags, lists).map_or((0, 0), |list| list.previous.extent_count_total());
        let tail = self.tail(flags, lists);
        if !tail.is_none() {
            match measure_extent_count(tail)? {
                Some(count) => known = known.saturating_add(count),
                None => {
                    unknown = unknown.checked_add(1).ok_or_else(|| {
                        common::Error::new("object stream unknown extent count exceeds u32")
                    })?;
                }
            }
        }
        Ok((known, unknown))
    }

    fn prefix_extent_count(
        &self,
        flags: Flags,
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
        ordinal: usize,
        measure_extent_count: impl FnMut(StreamId) -> common::Result<Option<u64>>,
    ) -> common::Result<Option<(u64, u32)>> {
        let prior_len = self.prior_len(flags, lists);
        if ordinal > prior_len {
            return Ok(None);
        }
        match self.sidecar(flags, lists) {
            Some(list) => list.previous.prefix_extent_count(pool, ordinal, measure_extent_count),
            None => Ok(Some((0, 0))),
        }
    }

    fn index_by_extent_count(
        &self,
        flags: Flags,
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
        target: u64,
        mut measure_extent_count: impl FnMut(StreamId) -> common::Result<Option<u64>>,
    ) -> common::Result<Option<usize>> {
        let prior_len = self.prior_len(flags, lists);
        let mut before = 0u64;
        if let Some(list) = self.sidecar(flags, lists) {
            if let Some(index) =
                list.previous.index_by_extent_count(pool, target, &mut measure_extent_count)?
            {
                return Ok(Some(index));
            }
            let (known, unknown) = list.previous.extent_count_total();
            before = known.saturating_add(u64::from(unknown));
        }
        let tail = self.tail(flags, lists);
        if tail.is_none() {
            return Ok(None);
        }
        let count = measure_extent_count(tail)?.unwrap_or(1);
        Ok((target >= before && target - before < count).then_some(prior_len))
    }

    fn prior_compressed(
        &self,
        flags: Flags,
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
        mut measure: impl FnMut(StreamId) -> common::Result<u64>,
    ) -> common::Result<u64> {
        match self.sidecar(flags, lists) {
            Some(list) => list.previous.compressed(pool, &mut measure),
            None => Ok(0),
        }
    }

    fn cursor_at_last<'a>(
        &'a self,
        flags: Flags,
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
    ) -> Option<ObjectStreamCursor<'a>> {
        if self.is_empty(flags, lists) {
            return None;
        }
        let previous = self.sidecar(flags, lists).map(|list| &list.previous);
        Some(ObjectStreamCursor {
            streams: self,
            lists,
            pool,
            extra: flags.extra(),
            inner: ObjectStreamCursorInner::Inline(self.tail(flags, lists)),
            ordinal: previous.map_or(0, StreamRefs::len),
            records: previous.map_or(0, StreamRefs::records),
            logical: previous.map_or(0, StreamRefs::logical),
        })
    }

    fn cursor_at_ordinal<'a>(
        &'a self,
        flags: Flags,
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
        ordinal: usize,
        mut measure: impl FnMut(StreamId) -> common::Result<(u64, u64)>,
    ) -> common::Result<Option<ObjectStreamCursor<'a>>> {
        if self.is_empty(flags, lists) {
            return Ok(None);
        }
        let prior_len = self.prior_len(flags, lists);
        if ordinal == prior_len {
            return Ok(self.cursor_at_last(flags, lists, pool));
        }
        let Some(previous) = self.sidecar(flags, lists) else { return Ok(None) };
        Ok(previous
            .previous
            .cursor_at_ordinal(pool, ordinal, &mut measure)?
            .map(|cursor| ObjectStreamCursor::from_previous(self, lists, pool, flags, cursor)))
    }

    /// Locate within the sealed prefix, then fall through to the inline tail.
    fn cursor_at_record<'a>(
        &'a self,
        flags: Flags,
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
        record: u64,
        mut measure: impl FnMut(StreamId) -> common::Result<(u64, u64)>,
    ) -> common::Result<Option<ObjectStreamCursor<'a>>> {
        if let Some(previous) = self.sidecar(flags, lists)
            && let Some(cursor) = previous.previous.cursor_at_record(pool, record, &mut measure)?
        {
            return Ok(Some(ObjectStreamCursor::from_previous(self, lists, pool, flags, cursor)));
        }
        Ok(self.cursor_at_last(flags, lists, pool))
    }

    fn cursor_at_logical<'a>(
        &'a self,
        flags: Flags,
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
        logical: u64,
        mut measure: impl FnMut(StreamId) -> common::Result<(u64, u64)>,
    ) -> common::Result<Option<ObjectStreamCursor<'a>>> {
        if let Some(previous) = self.sidecar(flags, lists)
            && let Some(cursor) =
                previous.previous.cursor_at_logical(pool, logical, &mut measure)?
        {
            return Ok(Some(ObjectStreamCursor::from_previous(self, lists, pool, flags, cursor)));
        }
        Ok(self.cursor_at_last(flags, lists, pool))
    }

    fn from_ids(
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
        flags: &mut Flags,
        mut ids: Vec<StreamId>,
        mut measure: impl FnMut(StreamId) -> common::Result<(u64, u64, u64)>,
        mut measure_extent_count: impl FnMut(StreamId) -> common::Result<Option<u64>>,
    ) -> common::Result<Self> {
        if ids.len() > 1 {
            flags.set_extra();
        }
        if !flags.extra() {
            return Ok(Self {
                tail_or_sidecar: ids.first().copied().unwrap_or(StreamId::NONE).get(),
            });
        }
        let tail = ids.pop().unwrap_or(StreamId::NONE);
        let previous = StreamRefs::from_ids_with_extent_count(
            pool,
            ids,
            &mut measure,
            &mut measure_extent_count,
        )?;
        let list = ObjectStreamList { previous, tail, retention: Extra::default() };
        match lists.allocate(list) {
            Ok(id) => Ok(Self { tail_or_sidecar: id.get() }),
            Err((error, mut list)) => {
                list.previous.clear(pool);
                Err(error)
            }
        }
    }

    fn push(
        &mut self,
        lists: &mut ObjectStreamListTable,
        pool: &ReferenceTreePool,
        flags: &mut Flags,
        id: StreamId,
        mut measure: impl FnMut(StreamId) -> common::Result<(u64, u64, u64)>,
        mut measure_extent_count: impl FnMut(StreamId) -> common::Result<Option<u64>>,
    ) -> common::Result<()> {
        if !flags.extra() && StreamId::new(self.tail_or_sidecar).is_none() {
            self.tail_or_sidecar = id.get();
            return Ok(());
        }
        if !flags.extra() {
            let old_tail = StreamId::new(self.tail_or_sidecar);
            let (records, logical, compressed) = measure(old_tail)?;
            let extent_count = measure_extent_count(old_tail)?;
            let mut previous = StreamRefs::new();
            previous.push_with_extent_count(
                pool,
                old_tail,
                records,
                logical,
                compressed,
                extent_count,
                &mut measure,
                &mut measure_extent_count,
            )?;
            let list = ObjectStreamList { previous, tail: id, retention: Extra::default() };
            self.tail_or_sidecar = match lists.allocate(list) {
                Ok(id) => id,
                Err((error, mut list)) => {
                    list.previous.clear(pool);
                    return Err(error);
                }
            }
            .get();
            flags.set_extra();
        } else {
            let list = self.sidecar_mut(*flags, lists).expect("object stream-list sidecar exists");
            let (records, logical, compressed) = measure(list.tail)?;
            let extent_count = measure_extent_count(list.tail)?;
            list.previous.push_with_extent_count(
                pool,
                list.tail,
                records,
                logical,
                compressed,
                extent_count,
                &mut measure,
                &mut measure_extent_count,
            )?;
            list.tail = id;
        }
        Ok(())
    }

    fn ensure_sidecar(
        &mut self,
        flags: &mut Flags,
        lists: &ObjectStreamListTable,
    ) -> common::Result<()> {
        if flags.extra() {
            return Ok(());
        }
        let tail = StreamId::new(self.tail_or_sidecar);
        let list = ObjectStreamList::new(tail);
        let id = lists.allocate(list).map_err(|(error, _list)| error)?;
        self.tail_or_sidecar = id.get();
        flags.set_extra();
        Ok(())
    }

    fn clear(
        &mut self,
        flags: &mut Flags,
        lists: &mut ObjectStreamListTable,
        pool: &ReferenceTreePool,
    ) {
        if flags.extra() {
            let id = ObjectStreamListId::new(self.tail_or_sidecar);
            lists.release(id, pool);
            flags.clear_extra();
        }
        self.tail_or_sidecar = StreamId::NONE.get();
    }
}

#[derive(Clone, Copy)]
enum ObjectStreamCursorInner<'a> {
    Inline(StreamId),
    Previous(StreamRefsCursor<'a>),
}

/// Cursor over the whole object stream list, including its inline current tail.
/// The sealed prefix uses the common cursor; the one-stream and tail forms remain
/// allocation-free and keep their cumulative start positions in these fields.
#[allow(dead_code)] // Full cursor API; current callers use offset lookup and forward iteration.
struct ObjectStreamCursor<'a> {
    streams: &'a ObjectStreams,
    lists: &'a ObjectStreamListTable,
    pool: &'a ReferenceTreePool,
    extra: bool,
    inner: ObjectStreamCursorInner<'a>,
    ordinal: usize,
    records: u64,
    logical: u64,
}

#[allow(dead_code)]
impl<'a> ObjectStreamCursor<'a> {
    fn from_previous(
        streams: &'a ObjectStreams,
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
        flags: Flags,
        cursor: StreamRefsCursor<'a>,
    ) -> Self {
        Self {
            streams,
            lists,
            pool,
            extra: flags.extra(),
            ordinal: cursor.reference_ordinal(),
            records: cursor.record_number(),
            logical: cursor.logical_offset(),
            inner: ObjectStreamCursorInner::Previous(cursor),
        }
    }

    fn current(&self) -> StreamId {
        match &self.inner {
            ObjectStreamCursorInner::Inline(id) => *id,
            ObjectStreamCursorInner::Previous(cursor) => cursor.current(),
        }
    }

    fn reference_ordinal(&self) -> usize {
        self.ordinal
    }

    fn record_number(&self) -> u64 {
        self.records
    }

    fn logical_offset(&self) -> u64 {
        self.logical
    }

    fn set_previous(&mut self, cursor: StreamRefsCursor<'a>) {
        self.ordinal = cursor.reference_ordinal();
        self.records = cursor.record_number();
        self.logical = cursor.logical_offset();
        self.inner = ObjectStreamCursorInner::Previous(cursor);
    }

    fn stream_flags(&self) -> Flags {
        let mut flags = Flags::default();
        if self.extra {
            flags.set_extra();
        }
        flags
    }

    fn next(
        &mut self,
        mut measure: impl FnMut(StreamId) -> common::Result<(u64, u64)>,
    ) -> common::Result<bool> {
        if let ObjectStreamCursorInner::Previous(cursor) = &mut self.inner {
            if cursor.next(|id| measure(id))? {
                self.ordinal = cursor.reference_ordinal();
                self.records = cursor.record_number();
                self.logical = cursor.logical_offset();
                return Ok(true);
            }
        }
        if self.extra && matches!(self.inner, ObjectStreamCursorInner::Previous(_)) {
            let list = self
                .streams
                .sidecar(self.stream_flags(), self.lists)
                .expect("object stream-list sidecar exists");
            if self.ordinal + 1 == list.previous.len() {
                self.ordinal += 1;
                self.records = list.previous.records();
                self.logical = list.previous.logical();
                self.inner = ObjectStreamCursorInner::Inline(list.tail);
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn previous(
        &mut self,
        mut measure: impl FnMut(StreamId) -> common::Result<(u64, u64)>,
    ) -> common::Result<bool> {
        if let ObjectStreamCursorInner::Previous(cursor) = &mut self.inner {
            if cursor.previous(|id| measure(id))? {
                self.ordinal = cursor.reference_ordinal();
                self.records = cursor.record_number();
                self.logical = cursor.logical_offset();
                return Ok(true);
            }
            return Ok(false);
        }
        let Some(previous) = self.streams.sidecar(self.stream_flags(), self.lists) else {
            return Ok(false);
        };
        let Some(ordinal) = previous.previous.len().checked_sub(1) else { return Ok(false) };
        let Some(cursor) = previous.previous.cursor_at_ordinal(self.pool, ordinal, measure)? else {
            return Ok(false);
        };
        self.set_previous(cursor);
        Ok(true)
    }

    fn reposition_by_ordinal(
        &mut self,
        ordinal: usize,
        mut measure: impl FnMut(StreamId) -> common::Result<(u64, u64)>,
    ) -> common::Result<bool> {
        let flags = self.stream_flags();
        if ordinal >= self.streams.len(flags, self.lists) {
            return Ok(false);
        }
        if self.extra {
            let prior_len = self.streams.prior_len(flags, self.lists);
            if ordinal == prior_len {
                self.ordinal = ordinal;
                let previous = &self
                    .streams
                    .sidecar(flags, self.lists)
                    .expect("object stream-list sidecar exists")
                    .previous;
                self.records = previous.records();
                self.logical = previous.logical();
                self.inner = ObjectStreamCursorInner::Inline(self.streams.tail(flags, self.lists));
                return Ok(true);
            }
            if let ObjectStreamCursorInner::Previous(cursor) = &mut self.inner {
                if cursor.reposition_by_ordinal(ordinal, &mut measure)? {
                    self.ordinal = cursor.reference_ordinal();
                    self.records = cursor.record_number();
                    self.logical = cursor.logical_offset();
                    return Ok(true);
                }
            }
        }
        let Some(cursor) =
            self.streams.cursor_at_ordinal(flags, self.lists, self.pool, ordinal, measure)?
        else {
            return Ok(false);
        };
        *self = cursor;
        Ok(true)
    }

    fn reposition_by_record(
        &mut self,
        record: u64,
        mut measure: impl FnMut(StreamId) -> common::Result<(u64, u64)>,
    ) -> common::Result<bool> {
        let flags = self.stream_flags();
        if let ObjectStreamCursorInner::Previous(cursor) = &self.inner {
            let mut cursor = *cursor;
            if cursor.reposition_by_record(record, &mut measure)? {
                self.set_previous(cursor);
                return Ok(true);
            }
        }
        let Some(cursor) =
            self.streams.cursor_at_record(flags, self.lists, self.pool, record, &mut measure)?
        else {
            return Ok(false);
        };
        *self = cursor;
        Ok(true)
    }

    fn reposition_by_logical(
        &mut self,
        logical: u64,
        mut measure: impl FnMut(StreamId) -> common::Result<(u64, u64)>,
    ) -> common::Result<bool> {
        let flags = self.stream_flags();
        if let ObjectStreamCursorInner::Previous(cursor) = &self.inner {
            let mut cursor = *cursor;
            if cursor.reposition_by_logical(logical, &mut measure)? {
                self.set_previous(cursor);
                return Ok(true);
            }
        }
        let Some(cursor) =
            self.streams.cursor_at_logical(flags, self.lists, self.pool, logical, &mut measure)?
        else {
            return Ok(false);
        };
        *self = cursor;
        Ok(true)
    }
}

struct ObjectStreamIter<'a> {
    cursor: Option<ObjectStreamCursor<'a>>,
    table: &'a [Stream],
    framing: Framing,
}

impl<'a> Iterator for ObjectStreamIter<'a> {
    type Item = (ORoff, &'a Stream);

    fn next(&mut self) -> Option<Self::Item> {
        let cursor = self.cursor.as_mut()?;
        let at = ORoff::of_number(cursor.record_number()).unwrap_or(ORoff::MAX);
        let id = cursor.current();
        let stream = self
            .table
            .get(id.get() as usize)
            .filter(|stream| stream.id == id)
            .expect("object reference names a live stream");
        if !cursor
            .next(|id| {
                measure_object_stream(id, self.table, self.framing)
                    .map(|(records, logical, _)| (records, logical))
            })
            .expect("object stream cursor advance is valid")
        {
            self.cursor = None;
        }
        Some((at, stream))
    }
}

#[repr(C)]
struct Object {
    /// Intrusive link used only while this ObjectId waits for delayed reuse.
    retired_next: AtomicU32,
    id: ObjectId,
    /// The current tail stream, inline, plus a sidecar ID for prior sealed streams.
    /// SN commits the first stream before DN publishes its reference. Empty objects
    /// have no stream until their first nonempty append.
    streams: ObjectStreams,
    /// A sealed object stored as a slice inside a shared, still-open stream.
    packed: Option<PackedSlice>,
    created: TimeSec,
    /// Where one record ends and the next begins, declared here and never
    /// changed: everything that reads or writes this object's records needs it.
    framing: Framing,
    /// Deletion bits are defined by `common::deletion::Flags`.
    deletion: Flags,
    /// Permanently skip the soft-delete interval when this object is deleted.
    purge_only: bool,
    /// The object-level seal is independent of its tail stream and remains
    /// meaningful for an empty object with no stream.
    sealed: bool,
    /// Transient flags, separate from persisted flags in deletion. Most objects
    /// only have this zeroed byte. Bit definitions are tagged
    /// `FLAG GROUP: Object.localflags` near the module constants.
    localflags: AtomicU8,
    keyed: bool,
}

const _: () = assert!(std::mem::size_of::<Object>() == 88);

/// One extension's waiters and completion result, independent of the DN state lock.
struct ObjectEvent {
    state: Mutex<ObjectEventState>,
}

struct ObjectEventState {
    answer: Option<Resp>,
    waiters: Vec<(Respond, bool)>,
}

#[derive(Clone, Copy)]
struct CommonStream {
    name: StreamName,
    sn: SnId,
    logical_bytes: u64,
    /// The current extent route, learned from SN. It is process-local and can be
    /// recovered by asking SN again after a restart.
    route: Option<CommonExtentRoute>,
    /// A direct append may discover that the cached extent has sealed. Keep its
    /// final totals so the next append can tell SN which extent to seal.
    sealed: Option<(ExtentId, Filled)>,
}

#[derive(Clone, Copy)]
struct CommonExtentRoute {
    extent: ExtentId,
    created: TimeSec,
    first_record: SRoff,
    records: ERoff,
    primary: (EnId, DiskId),
}

impl CommonExtentRoute {
    fn of_arg(arg: &Arg) -> common::Result<Self> {
        let (mut route, rest) =
            structure(std::slice::from_ref(arg), Op::AppendRouteResp, "a packed append route")?;
        if !rest.is_empty() {
            return Err(common::Error::new("packed append route has trailing arguments"));
        }
        let result = Self {
            extent: route.extent_id()?,
            created: route.time_sec()?,
            first_record: route.sroff()?,
            records: route.eroff()?,
            primary: (route.en_id()?, route.disk_id()?),
        };
        route.done()?;
        Ok(result)
    }

    fn arg(self) -> Arg {
        let mut route = StructWriter::new();
        route.extent_id(self.extent);
        route.time_sec(self.created);
        route.sroff(self.first_record);
        route.eroff(self.records);
        route.en_id(self.primary.0);
        route.disk_id(self.primary.1);
        route.finish(Op::AppendRouteResp)
    }
}

impl ObjectEvent {
    fn new() -> Self {
        Self { state: Mutex::new(ObjectEventState { answer: None, waiters: Vec::new() }) }
    }

    /// Queue while pending, or immediately replay the result if the event already fired.
    fn subscribe(&self, reply: impl Into<Respond>, counted: bool) -> bool {
        let reply = reply.into();
        let answer = {
            let mut state = self.state.lock().expect("object event");
            if let Some(answer) = &state.answer {
                Some(answer.clone())
            } else {
                state.waiters.push((reply, counted));
                return true;
            }
        };
        reply.send(answer.expect("completed object event"));
        false
    }

    /// Fire once, deliver outside the event mutex, and return counted waiters.
    fn fire(&self, answer: Resp) -> usize {
        let (waiters, counted) = {
            let mut state = self.state.lock().expect("object event");
            if state.answer.is_some() {
                return 0;
            }
            state.answer = Some(answer.clone());
            let waiters = std::mem::take(&mut state.waiters);
            let counted = waiters.iter().filter(|(_, counted)| *counted).count();
            (waiters, counted)
        };
        for (reply, _) in waiters {
            reply.send(answer.clone());
        }
        counted
    }
}

type PendingKey = (ObjectId, TimeSec);
const PENDING_SHARDS: usize = 64;

/// Sparse, process-local events for objects being extended. The object carries
/// only an atomic hint; the event and its waiters exist here only while pending.
struct PendingEvents {
    shards: [Mutex<Vec<(PendingKey, Arc<ObjectEvent>)>>; PENDING_SHARDS],
}

impl PendingEvents {
    fn new() -> Self {
        Self { shards: std::array::from_fn(|_| Mutex::new(Vec::new())) }
    }

    fn shard(key: PendingKey) -> usize {
        key.0.get() as usize & (PENDING_SHARDS - 1)
    }

    fn get(&self, key: PendingKey) -> Option<Arc<ObjectEvent>> {
        self.shards[Self::shard(key)]
            .lock()
            .expect("pending events")
            .iter()
            .find(|(at, _)| *at == key)
            .map(|(_, event)| Arc::clone(event))
    }

    /// Mark first, then publish the event. Callers hold the global X lock while
    /// changing object metadata, so readers cannot observe the short setup window.
    fn start(&self, key: PendingKey, localflags: &AtomicU8, bit: u8) -> Arc<ObjectEvent> {
        let mut shard = self.shards[Self::shard(key)].lock().expect("pending events");
        assert_eq!(
            localflags.load(Ordering::Relaxed) & OBJECT_BUSY,
            0,
            "object is already pending"
        );
        assert!(!shard.iter().any(|(at, _)| *at == key), "pending event already exists");
        localflags.fetch_or(bit, Ordering::Release);
        let event = Arc::new(ObjectEvent::new());
        shard.push((key, Arc::clone(&event)));
        event
    }

    /// Remove the event first, then clear the fast-path hint.
    fn finish(&self, key: PendingKey, localflags: &AtomicU8, bit: u8) -> Option<Arc<ObjectEvent>> {
        let mut shard = self.shards[Self::shard(key)].lock().expect("pending events");
        let at = shard.iter().position(|(at, _)| *at == key)?;
        let (_, event) = shard.swap_remove(at);
        localflags.fetch_and(!bit, Ordering::Release);
        Some(event)
    }

    fn clear(&self) {
        for shard in &self.shards {
            shard.lock().expect("pending events").clear();
        }
    }
}

/// What an `extend-object` request turned out to be: the one doing the work, one
/// waiting behind it, or one that can be answered on the spot.
enum Next {
    Ours(ObjectName, TimeSec),
    Wait,
    Say(Resp),
}

/// One of an object's streams, and what it has come to.
///
/// ⚠️ **No first record here**, for the reason `sn::Extent` has none (§17.29.1) one tier up:
/// §11's lumping puts many objects in one stream, so a stream's position *in an object* is the
/// object's property and not the stream's. It is recovered by summing the `records` of the
/// streams before it, and only the last stream of an object can be unsealed — so every term of
/// that sum is known (§17.33.1).
///
/// Stored once per range, rather than once per object reference. The reference count
/// is atomic; ordinary metadata is protected by the Raft global lock.
#[repr(C)]
struct Stream {
    /// ⚠️ **`u32`, and safe for the reason an extent id is** (§17.29.2): a stable reference
    /// to a stream is `(RangeId, StreamId, CreateSec)` (Asserted, Bob, 2026-08-20), so the
    /// id alone was never the name. It has only to be unique among the streams **one range
    /// makes in one second**, which 4.3 × 10^9 is not close to.
    ///
    /// ⚠️ **Scoped to the range, not to the DN.** #75 makes the range the durable key
    /// precisely because a range moves between DNs — so a DN-scoped id would stop meaning
    /// what it meant the first time its range moved. `dn` stands in for `RangeId` until
    /// ranges exist (#109).
    /// This word also carries the free-list link while the slot is not live.
    id: StreamId,
    /// Deletion bits are defined by `common::deletion::Flags`.
    deletion: Flags,
    /// Records in it once sealed, and **`SRoff::NONE` while it is the one being appended to**.
    ///
    /// ⚠️ **This one does not go stale, unlike the sizes below.** §4.5's exact record count
    /// is what addressing runs on, so a stale record count is a *wrong read*, while a stale
    /// byte count is a slightly wrong listing (§17.25.1).
    records: SRoff,
    /// The second this stream was handed out. The DN's own, so always exact — which is what
    /// a directory listing wants, and ⚠️ **which turns out to be part of the stream's name**
    /// rather than decoration: it is the third component of `(RangeId, StreamId, CreateSec)`,
    /// and it is what makes a 32-bit id safe.
    created: TimeSec,
    /// Bytes the writer wrote and bytes stored, summed over the stream's extents.
    ///
    /// Logical bytes are exact after sealing and as-of before it. Compressed bytes
    /// are as-of even after sealing because the stored representation can change.
    logical: SLoff,
    compressed: SCoff,
    sn: SnId,
    /// Extents in it, or `ExtentId::NONE` if unknown (§8.1.6.2).
    extents: ExtentId,
    /// Intrusive link used only while this stream ID waits for delayed reuse.
    retired_next: AtomicU32,
}

/// Metadata copied only while planning a concat, never an owning reference.
#[derive(Clone, Copy)]
struct StreamSnapshot {
    id: StreamId,
    sn: SnId,
    created: TimeSec,
    extents: ExtentId,
    records: SRoff,
    logical: SLoff,
    compressed: SCoff,
}

impl Stream {
    fn blank() -> Self {
        Self {
            id: StreamId::NONE,
            deletion: Flags::vacant(),
            records: SRoff::NONE,
            created: TimeSec::EPOCH,
            logical: SLoff::NONE,
            compressed: SCoff::NONE,
            sn: SnId::NONE,
            extents: ExtentId::NONE,
            retired_next: AtomicU32::new(u32::MAX),
        }
    }

    /// A slot reserved before the create action reaches Raft. Its sentinel SN
    /// and creation second distinguish it from a live stream without a side set.
    fn reserved(id: StreamId) -> Self {
        let mut stream = Self::blank();
        // Keep `id` at NONE so normal scans continue to treat this as vacant;
        // extents carries the reserved index only until the stream is installed.
        stream.extents = ExtentId::new(id.get());
        stream
    }

    fn snapshot(&self) -> StreamSnapshot {
        StreamSnapshot {
            id: self.id,
            sn: self.sn,
            created: self.created,
            extents: self.extents,
            records: self.records,
            logical: self.logical,
            compressed: self.compressed,
        }
    }
    /// A stream just handed out: nothing has come to anything yet.
    fn new(id: StreamId, sn: SnId, created: TimeSec) -> Stream {
        Stream {
            id,
            deletion: Flags::default(),
            records: SRoff::NONE,
            created,
            logical: SLoff::NONE,
            compressed: SCoff::NONE,
            sn,
            extents: ExtentId::NONE,
            retired_next: AtomicU32::new(u32::MAX),
        }
    }

    /// What this stream has come to, in the shape the wire carries.
    fn totals(&self) -> Totals {
        Totals { extents: self.extents, logical: self.logical, compressed: self.compressed }
    }

    fn set_done(&mut self, done: StreamDone) -> common::Result<()> {
        self.check_done(done)?;
        self.records = done.records;
        self.extents = done.totals.extents;
        self.logical = done.totals.logical;
        self.compressed = done.totals.compressed;
        Ok(())
    }

    fn check_done(&self, done: StreamDone) -> common::Result<()> {
        if !self.records.is_none() && self.records != done.records {
            return Err(common::Error::new("sealed stream record count disagrees"));
        }
        if !self.records.is_none() && !self.logical.is_none() && self.logical != done.totals.logical
        {
            return Err(common::Error::new("sealed stream logical length disagrees"));
        }
        Ok(())
    }
}

fn measure_object_stream(
    id: StreamId,
    table: &[Stream],
    framing: Framing,
) -> common::Result<(u64, u64, u64)> {
    let stream = table
        .get(id.get() as usize)
        .filter(|stream| stream.id == id)
        .ok_or_else(|| common::Error::new("object references an unknown stream"))?;
    if stream.records.is_none() {
        return Err(common::Error::new("object reference tree contains an unsealed stream"));
    }
    let logical = visible_totals(framing, stream.totals(), stream.records).logical;
    Ok((
        stream.records.number(),
        if logical.is_none() { u64::MAX } else { logical.number() },
        if stream.compressed.is_none() { 0 } else { stream.compressed.number() },
    ))
}

fn measure_object_stream_extent_count(
    id: StreamId,
    table: &[Stream],
) -> common::Result<Option<u64>> {
    let stream = table
        .get(id.get() as usize)
        .filter(|stream| stream.id == id)
        .ok_or_else(|| common::Error::new("object references an unknown stream"))?;
    Ok(stream.extents.is_some().then(|| stream.extents.number()))
}

// SAFETY: init gives fresh pool storage a fully initialized vacant Stream.
unsafe impl pool::PoolItem for Stream {
    unsafe fn init(slot: *mut Self) {
        // SAFETY: the pool provides aligned, fresh storage for one Stream.
        unsafe { slot.write(Stream::blank()) };
    }
}

impl pool::DelayedItem for Stream {
    fn retired_next(&self) -> &AtomicU32 {
        &self.retired_next
    }
}

fn fresh_ids_only(reuse_after_second: &AtomicU64) -> bool {
    let reuse_after = reuse_after_second.load(Ordering::SeqCst);
    if reuse_after == 0 {
        false
    } else if TimeSec::now().number() <= reuse_after {
        true
    } else {
        let _ =
            reuse_after_second.compare_exchange(reuse_after, 0, Ordering::SeqCst, Ordering::SeqCst);
        false
    }
}

type StreamPool = pool::DelayedPool<Stream, { std::mem::align_of::<Stream>() }>;

/// Per-range stream slots. A StreamId is the slot index on every Raft member;
/// only a vacant or reclaimed slot can be reserved for a create action.
struct StreamTable {
    ids: StreamPool,
    len: AtomicUsize,
    reuse_after_second: AtomicU64,
}

impl StreamTable {
    fn new() -> pool::Result<Self> {
        Ok(Self {
            ids: StreamPool::new(StreamId::NONE.get(), 0)?,
            len: AtomicUsize::new(0),
            reuse_after_second: AtomicU64::new(0),
        })
    }

    fn is_pending(&self, id: StreamId) -> bool {
        let index = id.get() as usize;
        if id.is_none() || index >= self.len() {
            return false;
        }
        let stream = &self[index];
        stream.id.is_none()
            && stream.extents.get() == id.get()
            && stream.sn.is_none()
            && stream.created == TimeSec::EPOCH
            && stream.deletion.retired()
    }

    fn can_reserve(&self, id: StreamId) -> bool {
        if id.is_none() {
            return false;
        }
        if self.is_pending(id) {
            return true;
        }
        let issued = self.ids.issued_blocks();
        id.get() >= issued || self.ids.is_free(id.get()).unwrap_or(false)
    }

    fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    fn reserve(&self, count: usize) -> pool::Result<Vec<StreamId>> {
        let mut ids = Vec::new();
        ids.try_reserve(count).map_err(|error| pool::Error::new(error.to_string()))?;
        let fresh_only = fresh_ids_only(&self.reuse_after_second);
        for _ in 0..count {
            let allocated = if fresh_only {
                self.ids.allocate_fresh_with_len(&self.len)
            } else {
                self.ids.allocate_with_len(&self.len)
            };
            match allocated {
                Ok(index) => {
                    let id = StreamId::new(index);
                    // SAFETY: allocate returned this slot exclusively; it is not
                    // published through an object until the caller receives the ID.
                    unsafe {
                        *self.ids.base_ptr().as_ptr().add(index as usize) = Stream::reserved(id);
                    }
                    // `Pool` starts with one issued slot. Reusing that initial
                    // free slot does not grow the pool, so allocate_with_len
                    // does not publish it into this table's live prefix.
                    self.len.fetch_max(index as usize + 1, Ordering::Release);
                    ids.push(id);
                }
                Err(error) => {
                    for id in &ids {
                        self.cancel_pending(id.get());
                    }
                    return Err(error);
                }
            }
        }
        Ok(ids)
    }

    fn cancel_pending(&self, id: u32) {
        let id = StreamId::new(id);
        if !self.is_pending(id) {
            return;
        }
        // SAFETY: this reservation is still exclusively owned by the caller.
        unsafe {
            *self.ids.base_ptr().as_ptr().add(id.get() as usize) = Stream::blank();
            self.ids.retire_index(id.get());
        }
    }

    fn install(&mut self, stream: Stream) -> pool::Result<()> {
        let id = stream.id;
        if !self.is_pending(id) && !self.ids.claim_index(id.get())? {
            return Err(pool::Error::new(format!("DN stream ID {} is already allocated", id)));
        }
        self.len.fetch_max(id.get() as usize + 1, Ordering::Release);
        // SAFETY: the successful reservation owns this exact slot, and the
        // caller holds DN's exclusive Raft state lock while publishing it.
        unsafe { *self.ids.base_ptr().as_ptr().add(id.get() as usize) = stream };
        Ok(())
    }

    fn retire(&mut self, id: StreamId) {
        let index = id.get() as usize;
        assert!(
            index < self.len.load(Ordering::Acquire),
            "retired DN stream index was never issued"
        );
        assert!(self[index].deletion.retired(), "retired DN stream is still live");
        // SAFETY: the final reference to this stream has been reclaimed, and
        // callers hold the global write lock, so reclamation cannot race this insertion.
        unsafe { self.ids.retire_index(id.get()) };
    }

    fn reclaim(&mut self) {
        self.ids.reclaim_ready().expect("reclaiming delayed DN streams");
    }

    fn advance(&self, now_second: u64) {
        self.ids.advance(now_second);
    }

    fn reclaim_ready(&self) {
        self.ids.reclaim_ready().expect("reclaiming delayed DN streams");
    }

    fn reset(&mut self) {
        *self = Self::new().expect("rebuilding DN stream pool");
    }

    fn finish_restore(&mut self, len: usize) -> common::Result<()> {
        if len > StreamId::NONE.get() as usize || self.len() != len {
            return Err(common::Error::new("invalid restored DN stream table length"));
        }
        for (index, stream) in self.iter().enumerate() {
            let free = self
                .ids
                .is_free(index as u32)
                .map_err(|error| common::Error::new(error.to_string()))?;
            if !free && (stream.id.get() as usize != index || stream.deletion.retired()) {
                return Err(common::Error::new("invalid live stream slot in DN checkpoint"));
            }
        }
        Ok(())
    }

    fn prepare_restore(&mut self, len: usize) -> common::Result<()> {
        let prefix = u32::try_from(len)
            .map_err(|_| common::Error::new("restored DN stream table is too large"))?;
        if len > StreamId::NONE.get() as usize {
            return Err(common::Error::new("invalid restored DN stream table length"));
        }
        self.ids.prepare_restore(prefix).map_err(|error| common::Error::new(error.to_string()))?;
        self.len.store(len, Ordering::Release);
        Ok(())
    }

    unsafe fn restore_slot(&self, stream: Stream) -> common::Result<()> {
        let id = stream.id;
        if id.is_none()
            || !self
                .ids
                .claim_index(id.get())
                .map_err(|error| common::Error::new(error.to_string()))?
        {
            return Err(common::Error::new("duplicate or invalid DN stream index in checkpoint"));
        }
        self.len.fetch_max(id.get() as usize + 1, Ordering::Release);
        // SAFETY: checkpoint chunks own disjoint IDs and no table reader exists during restore.
        unsafe { *self.ids.base_ptr().as_ptr().add(id.get() as usize) = stream };
        Ok(())
    }

    fn restore_ids(&mut self, issued: u32) -> common::Result<()> {
        if issued > StreamId::NONE.get() || self.len.load(Ordering::Acquire) > issued as usize {
            return Err(common::Error::new("invalid restored DN stream ID high-water mark"));
        }
        if self.ids.issued_blocks() > issued.max(1) {
            return Err(common::Error::new("DN stream pool exceeds its restored high-water mark"));
        }
        self.ids.prepare_restore(issued).map_err(|error| common::Error::new(error.to_string()))?;
        self.begin_recovery_window();
        Ok(())
    }

    fn issued_blocks(&self) -> u32 {
        self.ids.issued_blocks()
    }

    fn begin_recovery_window(&self) {
        self.reuse_after_second.store(TimeSec::now().number().saturating_add(1), Ordering::SeqCst);
    }
}

impl Deref for StreamTable {
    type Target = [Stream];

    fn deref(&self) -> &Self::Target {
        // SAFETY: the pool's stable mapping has initialized every slot in this
        // published prefix, and len never exceeds its issued prefix.
        unsafe { std::slice::from_raw_parts(self.ids.base_ptr().as_ptr(), self.len()) }
    }
}

impl DerefMut for StreamTable {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: callers have exclusive access to StreamTable and len covers
        // only initialized slots in the stable pool mapping.
        unsafe { std::slice::from_raw_parts_mut(self.ids.base_ptr().as_ptr(), self.len()) }
    }
}

impl Drop for StreamTable {
    fn drop(&mut self) {
        for index in 0..self.ids.issued_blocks() {
            // PoolItem::init initialized every issued slot, including free ones.
            unsafe { std::ptr::drop_in_place(self.ids.base_ptr().as_ptr().add(index as usize)) };
        }
    }
}

// SAFETY: fresh slots get a complete, droppable placeholder Object.
unsafe impl pool::PoolItem for Object {
    unsafe fn init(slot: *mut Self) {
        // SAFETY: the pool supplies aligned, fresh storage for one Object.
        unsafe { slot.write(Object::blank()) };
    }
}

impl pool::DelayedItem for Object {
    fn retired_next(&self) -> &AtomicU32 {
        &self.retired_next
    }
}

/// The name hash stores only names and ObjectIds. The Object records themselves
/// live in the DelayedPool at their persistent ObjectId indexes.
#[repr(C)]
struct ObjectNameIndex {
    link: u32,
    id: ObjectId,
    name: Box<str>,
}

const _: () = assert!(std::mem::size_of::<ObjectNameIndex>() == 24);

impl ObjectNameIndex {
    fn blank() -> Self {
        Self { link: ObjectId::NONE.get(), name: Box::default(), id: ObjectId::NONE }
    }
}

unsafe impl pool::PoolItem for ObjectNameIndex {
    unsafe fn init(slot: *mut Self) {
        // SAFETY: the hash pool supplies fresh aligned storage.
        unsafe { slot.write(Self::blank()) };
    }
}

unsafe impl pool::LockedItem for ObjectNameIndex {
    const LINK_NONE: u32 = ObjectId::NONE.get();

    unsafe fn on_alloc(slot: *mut Self) {
        // SAFETY: the hash pool returns an initialized, exclusively owned slot.
        unsafe { (*slot).link = Self::LINK_NONE };
    }
}

impl pool::LinearEntry for ObjectNameIndex {
    type Key = str;

    fn key(&self) -> &Self::Key {
        &self.name
    }

    fn hash(key: &Self::Key) -> u64 {
        spookyhash::hash64(key.as_bytes(), 0)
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
        debug_assert_eq!(value.name.as_ref(), key);
        *self = value;
    }

    fn clear(&mut self) {
        *self = Self::blank();
    }

    fn take(&mut self) -> Self {
        std::mem::replace(self, Self::blank())
    }
}

type ObjectHash = pool::LinearHash<
    'static,
    ObjectNameIndex,
    { std::mem::align_of::<ObjectNameIndex>() },
    { std::mem::offset_of!(ObjectNameIndex, link) },
>;

type ObjectPool = pool::DelayedPool<Object, { std::mem::align_of::<Object>() }>;

/// Temporary object-path lookup; a B-tree over directories and objects is planned.
struct ObjectTable {
    hash: ObjectHash,
    ids: ObjectPool,
    reuse_after_second: AtomicU64,
}

impl ObjectTable {
    fn new() -> common::Result<Self> {
        Self::with_buckets(0)
    }

    fn with_buckets(buckets: u32) -> common::Result<Self> {
        let chunks = common::message_pool()?;
        let hash = ObjectHash::with_buckets(chunks, ObjectId::NONE.get(), buckets)
            .map_err(|error| common::Error::new(format!("create DN object hash: {error}")))?;
        Ok(Self {
            hash,
            ids: ObjectPool::new(ObjectId::NONE.get(), 0)
                .map_err(|error| common::Error::new(error.to_string()))?,
            reuse_after_second: AtomicU64::new(0),
        })
    }

    fn bucket_count(&self) -> u64 {
        self.hash.bucket_count()
    }

    fn for_each_bucket(&self, bucket: u64, mut visit: impl FnMut(&str, &Object)) {
        let ids = &self.ids;
        self.hash.for_each_bucket(bucket, |entry| {
            let index = entry.id.get() as usize;
            // SAFETY: a name-index entry is published only with its live object slot.
            let object = unsafe { &*ids.base_ptr().as_ptr().add(index) };
            debug_assert_eq!(object.id, entry.id);
            visit(&entry.name, object);
        });
    }

    fn begin_restore(&mut self, count: usize) -> pool::Result<Vec<u32>> {
        self.hash.begin_restore(count)
    }

    fn prepare_restore(&self, issued: u32) -> pool::Result<()> {
        self.ids.prepare_restore(issued)
    }

    unsafe fn restore_bucket_with(
        &self,
        bucket: u64,
        mut next: impl FnMut() -> pool::Result<Option<(u32, Box<str>, Object)>>,
    ) -> pool::Result<u64> {
        let ids = &self.ids;
        // SAFETY: the caller restores disjoint buckets and slots before publishing the table.
        unsafe {
            self.hash.restore_bucket_with(bucket, || {
                let Some((index, name, object)) = next()? else { return Ok(None) };
                let id = object.id;
                if id.is_none() || !ids.claim_index(id.get())? {
                    return Err(pool::Error::new(
                        "duplicate or invalid DN object ID in checkpoint",
                    ));
                }
                // SAFETY: the successful claim owns this exact object slot.
                *ids.base_ptr().as_ptr().add(id.get() as usize) = object;
                Ok(Some((index, ObjectNameIndex { link: ObjectId::NONE.get(), name, id })))
            })
        }
    }

    fn finish_restore(&mut self, count: u64) -> pool::Result<()> {
        self.hash.finish_restore(count)
    }

    fn object(&self, id: ObjectId) -> Option<&Object> {
        let index = id.get();
        if id.is_none() || index >= self.ids.issued_blocks() {
            return None;
        }
        // SAFETY: every issued slot is initialized and the name index is read under
        // the DN state lock, which prevents concurrent object replacement.
        let object = unsafe { &*self.ids.base_ptr().as_ptr().add(index as usize) };
        (object.id == id && object.localflags.load(Ordering::Acquire) & OBJECT_ID_RESERVED == 0)
            .then_some(object)
    }

    fn object_mut(&mut self, id: ObjectId) -> Option<&mut Object> {
        let index = id.get();
        if id.is_none() || index >= self.ids.issued_blocks() {
            return None;
        }
        // SAFETY: exclusive DN state access prevents aliases while a mutable object is returned.
        let object = unsafe { &mut *self.ids.base_ptr().as_ptr().add(index as usize) };
        (object.id == id && object.localflags.load(Ordering::Acquire) & OBJECT_ID_RESERVED == 0)
            .then_some(object)
    }

    fn get(&self, name: &str) -> Option<&Object> {
        self.object(self.hash.get(name)?.id)
    }

    fn get_mut(&mut self, name: &str) -> Option<&mut Object> {
        let id = self.hash.get(name)?.id;
        self.object_mut(id)
    }

    fn contains_key(&self, name: &str) -> bool {
        self.hash.contains_key(name)
    }

    #[cfg(test)]
    fn index_of(&self, name: &str) -> Option<u32> {
        self.hash.index_of(name)
    }

    fn try_reserve(&mut self, additional: usize) -> pool::Result<()> {
        self.hash.try_reserve(additional)
    }

    fn reserve(&self, count: usize) -> pool::Result<Vec<ObjectId>> {
        let mut ids = Vec::new();
        ids.try_reserve(count).map_err(|error| pool::Error::new(error.to_string()))?;
        let fresh_only = fresh_ids_only(&self.reuse_after_second);
        for _ in 0..count {
            let allocated =
                if fresh_only { self.ids.allocate_fresh() } else { self.ids.allocate() };
            match allocated {
                Ok(index) => {
                    let id = ObjectId::new(index);
                    // SAFETY: allocate returned this slot exclusively. It is reserved
                    // but not visible through the name index until its Raft action applies.
                    unsafe {
                        *self.ids.base_ptr().as_ptr().add(index as usize) = Object::reserved(id)
                    };
                    ids.push(id);
                }
                Err(error) => {
                    for id in &ids {
                        self.cancel_pending(id.get());
                    }
                    return Err(error);
                }
            }
        }
        Ok(ids)
    }

    fn claim_for_apply(&self, id: u32) -> common::Result<()> {
        let id = ObjectId::new(id);
        if id.is_none() {
            return Err(common::Error::new("DN object ID is the sentinel"));
        }
        if id.get() < self.ids.issued_blocks() {
            // SAFETY: issued slots are initialized and reservations own their slot.
            let object = unsafe { &*self.ids.base_ptr().as_ptr().add(id.get() as usize) };
            if object.id == id
                && object.localflags.load(Ordering::Acquire) & OBJECT_ID_RESERVED != 0
            {
                return Ok(());
            }
        }
        if self.ids.claim_index(id.get()).map_err(|error| common::Error::new(error.to_string()))? {
            return Ok(());
        }
        Err(common::Error::new(format!("DN object ID {id} is already allocated")))
    }

    fn cancel_pending(&self, id: u32) {
        let id = ObjectId::new(id);
        if id.is_none() || id.get() >= self.ids.issued_blocks() {
            return;
        }
        // SAFETY: this reserved slot is exclusively owned by its failed request.
        let slot = unsafe { &mut *self.ids.base_ptr().as_ptr().add(id.get() as usize) };
        if slot.id != id || slot.localflags.load(Ordering::Acquire) & OBJECT_ID_RESERVED == 0 {
            return;
        }
        *slot = Object::blank();
        // SAFETY: the reservation was removed from all live structures above.
        unsafe { self.ids.retire_index(id.get()) };
    }

    fn retire_slot(&self, id: ObjectId) -> Object {
        // SAFETY: callers remove the corresponding name entry under the exclusive DN lock.
        let slot = unsafe { &mut *self.ids.base_ptr().as_ptr().add(id.get() as usize) };
        let object = std::mem::replace(slot, Object::blank());
        // SAFETY: the slot is no longer reachable by name and its contents were moved out.
        unsafe { self.ids.retire_index(id.get()) };
        object
    }

    #[cfg(test)]
    fn insert(&mut self, name: Box<str>, mut object: Object) -> Option<Object> {
        if object.id.is_none() {
            object.id = self.reserve(1).expect("reserve test DN object")[0];
        }
        self.insert_value(&name, object).expect("insert test DN object")
    }

    fn insert_value(&mut self, name: &str, object: Object) -> pool::Result<Option<Object>> {
        let id = object.id;
        self.claim_for_apply(id.get()).map_err(|error| pool::Error::new(error.to_string()))?;
        let old_id = if let Some(existing) = self.hash.get_mut(name) {
            let old_id = existing.id;
            if old_id == id {
                return Err(pool::Error::new("DN object ID is already indexed by this name"));
            }
            existing.id = id;
            Some(old_id)
        } else {
            let entry = ObjectNameIndex { link: ObjectId::NONE.get(), name: name.into(), id };
            match self.hash.find_or_create(name, |_| entry) {
                Ok((_, inserted)) => {
                    debug_assert!(inserted, "DN object appeared during exclusive insertion");
                    None
                }
                Err(error) => {
                    self.retire_slot(id);
                    return Err(error);
                }
            }
        };
        object.localflags.fetch_and(!OBJECT_ID_RESERVED, Ordering::Release);
        object.retired_next.store(u32::MAX, Ordering::Release);
        // SAFETY: this ID was reserved or claimed by this operation and the caller
        // holds the DN exclusive state lock while publishing the object.
        unsafe { *self.ids.base_ptr().as_ptr().add(id.get() as usize) = object };
        Ok(old_id.map(|old_id| self.retire_slot(old_id)))
    }

    fn remove(&mut self, name: &str) -> Option<Object> {
        let entry = self.hash.remove_entry(name)?;
        Some(self.retire_slot(entry.id))
    }

    fn reset(&mut self) {
        let buckets = u32::try_from(self.bucket_count()).expect("DN object bucket count fits");
        *self = Self::with_buckets(buckets).expect("rebuilding DN object table");
        self.reuse_after_second.store(TimeSec::now().number().saturating_add(1), Ordering::SeqCst);
    }

    fn clear_stream_references(
        &mut self,
        lists: &mut ObjectStreamListTable,
        pool: &ReferenceTreePool,
    ) {
        for index in 0..self.ids.issued_blocks() as usize {
            // Every issued slot is initialized; inactive slots contain Object::blank().
            let object = unsafe { &mut *self.ids.base_ptr().as_ptr().add(index) };
            object.streams.clear(&mut object.deletion, lists, pool);
        }
    }

    fn reclaim(&mut self) {
        self.hash.reclaim();
        self.ids.reclaim_ready().expect("reclaiming delayed DN objects");
    }

    fn advance(&self, now_second: u64) {
        self.ids.advance(now_second);
    }

    fn reclaim_ready(&self) {
        self.ids.reclaim_ready().expect("reclaiming delayed DN objects");
    }

    fn restore_ids(&self, issued: u32) -> common::Result<()> {
        if issued > ObjectId::NONE.get() || self.ids.issued_blocks() > issued.max(1) {
            return Err(common::Error::new("invalid restored DN object ID high-water mark"));
        }
        self.ids.prepare_restore(issued).map_err(|error| common::Error::new(error.to_string()))?;
        self.reuse_after_second.store(TimeSec::now().number().saturating_add(1), Ordering::SeqCst);
        Ok(())
    }

    fn issued_blocks(&self) -> u32 {
        self.ids.issued_blocks()
    }

    fn len(&self) -> u64 {
        self.hash.len()
    }

    fn for_each(&self, mut visit: impl FnMut(&Object)) {
        let ids = &self.ids;
        self.hash.for_each(|entry| {
            let index = entry.id.get() as usize;
            // SAFETY: each name entry points to a live object slot.
            let object = unsafe { &*ids.base_ptr().as_ptr().add(index) };
            debug_assert_eq!(object.id, entry.id);
            visit(object);
        });
    }
}

impl Drop for ObjectTable {
    fn drop(&mut self) {
        for index in 0..self.ids.issued_blocks() {
            // Every issued slot is initialized, including free and delayed slots.
            unsafe { std::ptr::drop_in_place(self.ids.base_ptr().as_ptr().add(index as usize)) };
        }
    }
}

impl std::ops::Index<&str> for ObjectTable {
    type Output = Object;

    fn index(&self, name: &str) -> &Self::Output {
        self.get(name).expect("no object with that name")
    }
}

impl Object {
    fn blank() -> Self {
        Self {
            retired_next: AtomicU32::new(u32::MAX),
            deletion: Flags::vacant(),
            purge_only: false,
            id: ObjectId::NONE,
            framing: Framing::Bytes,
            streams: ObjectStreams::new(),
            sealed: false,
            packed: None,
            localflags: AtomicU8::new(0),
            keyed: false,
            created: TimeSec::EPOCH,
        }
    }

    /// A pool slot reserved before the create action reaches Raft. This marker
    /// makes the reservation visible in the slot itself instead of a HashSet.
    fn reserved(id: ObjectId) -> Self {
        let mut object = Self::blank();
        object.id = id;
        object.localflags.store(OBJECT_ID_RESERVED, Ordering::Release);
        object
    }

    fn pending_key(&self) -> PendingKey {
        (self.id, self.created)
    }

    fn add_stream(
        &mut self,
        lists: &mut ObjectStreamListTable,
        pool: &ReferenceTreePool,
        table: &[Stream],
        id: StreamId,
    ) -> common::Result<()> {
        let framing = self.framing;
        self.streams.push(
            lists,
            pool,
            &mut self.deletion,
            id,
            |id| measure_object_stream(id, table, framing),
            |id| measure_object_stream_extent_count(id, table),
        )?;
        Ok(())
    }

    fn append_in_progress(&self) -> bool {
        self.localflags.load(Ordering::Acquire) & APPEND_IN_PROGRESS != 0
    }

    fn seal_in_progress(&self) -> bool {
        self.localflags.load(Ordering::Acquire) & SEAL_IN_PROGRESS != 0
    }

    fn append_blocked(&self) -> bool {
        self.localflags.load(Ordering::Acquire) & OBJECT_BUSY != 0
    }

    /// Each stream with the object-local number of its first record — the running total of
    /// the records in the streams before it.
    ///
    /// ⚠️ **Only the last stream of an object can be unsealed**, so every term of the sum
    /// before the last is a known count and the walk never meets an `UNKNOWN` it needs. The
    /// last one's own count is unknown, which is why it is the last (§17.33.1).
    fn stream_ids<'a>(
        &'a self,
        table: &'a [Stream],
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
    ) -> impl Iterator<Item = StreamId> + 'a {
        self.stream_ids_from(table, lists, pool, 0)
    }

    /// Visit every referenced stream while preserving checkpoint-load errors for
    /// invalid IDs instead of relying on the infallible hot-path iterator.
    fn try_for_each_stream(
        &self,
        table: &[Stream],
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
        mut visit: impl FnMut(StreamId, &Stream) -> common::Result<()>,
    ) -> common::Result<()> {
        let mut cursor = self.streams.cursor_at_ordinal(self.deletion, lists, pool, 0, |id| {
            let (records, logical, _) = measure_object_stream(id, table, self.framing)?;
            Ok((records, logical))
        })?;
        while let Some(current) = cursor.as_mut() {
            let id = current.current();
            let stream = table
                .get(id.get() as usize)
                .filter(|stream| stream.id == id)
                .ok_or_else(|| common::Error::new("object references an unknown stream"))?;
            let prior_len = self.streams.prior_len(self.deletion, lists);
            if prior_len != 0 && current.reference_ordinal() == prior_len - 1 {
                // Advancing past the last sealed reference does not measure it,
                // so validate that boundary explicitly. Only the inline tail
                // may still be open.
                measure_object_stream(id, table, self.framing)?;
            }
            visit(id, stream)?;
            if !current.next(|id| {
                let (records, logical, _) = measure_object_stream(id, table, self.framing)?;
                Ok((records, logical))
            })? {
                break;
            }
        }
        Ok(())
    }

    fn stream_ids_from<'a>(
        &'a self,
        table: &'a [Stream],
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
        first: usize,
    ) -> impl Iterator<Item = StreamId> + 'a {
        self.streams_from_at(table, lists, pool, first).map(|(_, stream)| stream.id)
    }

    fn streams_from<'a>(
        &'a self,
        table: &'a [Stream],
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
    ) -> impl Iterator<Item = (ORoff, &'a Stream)> + 'a {
        self.streams_from_at(table, lists, pool, 0)
    }

    fn streams_from_at<'a>(
        &'a self,
        table: &'a [Stream],
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
        first: usize,
    ) -> ObjectStreamIter<'a> {
        let cursor = self
            .streams
            .cursor_at_ordinal(self.deletion, lists, pool, first, |id| {
                let (records, logical, _) = measure_object_stream(id, table, self.framing)?;
                Ok((records, logical))
            })
            .expect("object stream cursor initialization is valid");
        ObjectStreamIter { cursor, table, framing: self.framing }
    }

    fn cursor_at_record<'a>(
        &'a self,
        table: &'a [Stream],
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
        record: u64,
    ) -> common::Result<Option<ObjectStreamCursor<'a>>> {
        self.streams.cursor_at_record(self.deletion, lists, pool, record, |id| {
            let (records, logical, _) = measure_object_stream(id, table, self.framing)?;
            Ok((records, logical))
        })
    }

    fn cursor_at_logical<'a>(
        &'a self,
        table: &'a [Stream],
        lists: &'a ObjectStreamListTable,
        pool: &'a ReferenceTreePool,
        logical: u64,
    ) -> common::Result<Option<ObjectStreamCursor<'a>>> {
        self.streams.cursor_at_logical(self.deletion, lists, pool, logical, |id| {
            let (records, logical, _) = measure_object_stream(id, table, self.framing)?;
            Ok((records, logical))
        })
    }

    fn contains_stream(
        &self,
        table: &[Stream],
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
        wanted: StreamId,
    ) -> bool {
        self.stream_ids(table, lists, pool).any(|id| id == wanted)
    }

    /// What this object is, at one of its streams: the last for an append, or the one
    /// holding a record for a read.
    fn args(
        &self,
        table: &[Stream],
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
        range: RangeId,
        dn: DnId,
        record: Option<ORoff>,
    ) -> Option<Vec<Arg>> {
        if self.streams.is_empty(self.deletion, lists) {
            if record.is_some() {
                return None;
            }
            return Some(
                Described {
                    object: self.named(range),
                    dn,
                    stream: StreamName { range, stream: StreamId::NONE, created: TimeSec::EPOCH },
                    sn: SnId::NONE,
                    keyed: self.keyed,
                    framing: self.framing,
                    first_record: ORoff::ZERO,
                    packed: None,
                }
                .args(),
            );
        }
        // ⚠️ The position comes back *with* the stream, because the stream does not carry
        // it (§17.33.1) — the same shape as `sn::Placed`, and for the same reason.
        let (first, held) = match record {
            None => self.last(table, lists, pool)?,
            Some(record) => self.holding(table, lists, pool, record)?,
        };
        Some(
            Described {
                object: self.named(range),
                dn,
                stream: StreamName { range, stream: held.id, created: held.created },
                sn: held.sn,
                keyed: self.keyed,
                framing: self.framing,
                first_record: first,
                packed: self.packed,
            }
            .args(),
        )
    }

    /// This object's name, which is `(RangeId, ObjectId, CreateSec)` and not its path — a path
    /// points at this and may be repointed (§17.35.2).
    fn named(&self, range: RangeId) -> ObjectName {
        ObjectName { range, object: self.id, created: self.created }
    }

    /// Records the object holds, which is also where its next stream would start.
    ///
    /// ⚠️ **`ORoff::NONE` while the last stream is open**, because how far that one reaches is
    /// not the DN's to say (§6.3).
    fn records(
        &self,
        table: &[Stream],
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
    ) -> ORoff {
        if let Some(packed) = self.packed {
            return ORoff::from_stream(SRoff::from_extent(packed.records));
        }
        let Some(cursor) = self.streams.cursor_at_last(self.deletion, lists, pool) else {
            return ORoff::ZERO;
        };
        let id = cursor.current();
        let last = &table[id.get() as usize];
        if last.records.is_none() {
            return ORoff::NONE;
        }
        ORoff::of_number(cursor.record_number())
            .unwrap_or(ORoff::MAX)
            .plus(ORoff::from_stream(last.records))
            .unwrap_or(ORoff::MAX)
    }

    fn cached_records(
        &self,
        table: &[Stream],
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
    ) -> ORoff {
        let Some(cursor) = self.streams.cursor_at_last(self.deletion, lists, pool) else {
            return ORoff::ZERO;
        };
        let mut total = ORoff::of_number(cursor.record_number()).unwrap_or(ORoff::MAX);
        let records = table[cursor.current().get() as usize].records;
        if records.is_some() && total != ORoff::MAX {
            total = total.plus(ORoff::from_stream(records)).unwrap_or(ORoff::MAX);
        }
        total
    }

    fn cached_extents(
        &self,
        table: &[Stream],
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
    ) -> OEoff {
        if self.packed.is_some() {
            return OEoff::new(1);
        }
        let (known, _) = self
            .streams
            .extent_count_total(self.deletion, lists, pool, |id| {
                measure_object_stream_extent_count(id, table)
            })
            .expect("object stream extent counts refer to live streams");
        OEoff::of_number(known).unwrap_or(OEoff::MAX)
    }

    fn logical(
        &self,
        table: &[Stream],
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
    ) -> OLoff {
        if let Some(packed) = self.packed {
            return OLoff::from_extent(packed.logical_length);
        }
        // Sum in the visible space, before any canonical total can overflow.
        // An unrepresentable byte count does not restrict the object's records.
        let Some(cursor) = self.streams.cursor_at_last(self.deletion, lists, pool) else {
            return OLoff::ZERO;
        };
        let prior = cursor.logical_offset();
        let mut total = if prior >= u64::MAX - 1 { OLoff::MAX } else { OLoff::new(prior) };
        let stream = &table[cursor.current().get() as usize];
        if !stream.logical.is_none() {
            let logical = visible_totals(self.framing, stream.totals(), stream.records).logical;
            if logical.is_none() {
                return OLoff::NONE;
            }
            total = total.plus(OLoff::from_stream(logical)).unwrap_or(OLoff::MAX);
        }
        total
    }

    fn compressed(
        &self,
        table: &[Stream],
        lists: &ObjectStreamListTable,
        pool: &ReferenceTreePool,
    ) -> OCoff {
        if let Some(packed) = self.packed {
            return OCoff::from_extent(packed.compressed_length);
        }
        let prior = self
            .streams
            .prior_compressed(self.deletion, lists, pool, |id| {
                table.get(id.get() as usize).map_or_else(
                    || Err(common::Error::new("object references an unknown stream")),
                    |stream| Ok(stream.compressed.number()),
                )
            })
            .unwrap_or(u64::MAX);
        let mut total = if prior >= u64::MAX - 1 { OCoff::MAX } else { OCoff::new(prior) };
        if let Some(cursor) = self.streams.cursor_at_last(self.deletion, lists, pool) {
            let compressed = table[cursor.current().get() as usize].compressed;
            if !compressed.is_none() && total != OCoff::MAX {
                total = total.plus(OCoff::from_stream(compressed)).unwrap_or(OCoff::MAX);
            }
        }
        total
    }

    /// The stream appends go to, which is the last one, and where it starts.
    fn last<'a>(
        &'a self,
        table: &'a [Stream],
        lists: &'a ObjectStreamListTable,
        pool: &ReferenceTreePool,
    ) -> Option<(ORoff, &'a Stream)> {
        let cursor = self.streams.cursor_at_last(self.deletion, lists, pool)?;
        let id = cursor.current();
        let stream = table.get(id.get() as usize).filter(|stream| stream.id == id)?;
        Some((ORoff::of_number(cursor.record_number()).unwrap_or(ORoff::MAX), stream))
    }

    /// The stream holding an object-local record number: the sealed one whose range
    /// covers it, or the last, whose reach is not known here.
    fn holding<'a>(
        &'a self,
        table: &'a [Stream],
        lists: &'a ObjectStreamListTable,
        pool: &ReferenceTreePool,
        record: ORoff,
    ) -> Option<(ORoff, &'a Stream)> {
        if let Some(packed) = self.packed {
            if record < ORoff::from_stream(SRoff::from_extent(packed.records)) {
                return self.last(table, lists, pool);
            }
            return None;
        }
        let cursor = self.cursor_at_record(table, lists, pool, record.number()).ok()??;
        let id = cursor.current();
        let held = table.get(id.get() as usize).filter(|stream| stream.id == id)?;
        let at = ORoff::of_number(cursor.record_number()).unwrap_or(ORoff::MAX);
        if held.records.is_none()
            || record < at.plus(ORoff::from_stream(held.records)).unwrap_or(ORoff::MAX)
        {
            return Some((at, held));
        }
        None
    }
}

/// One SN's answer has arrived. The one that takes the count to zero assembles and replies.
///
/// ⚠️ **Refusals are kept and the whole answer fails**, rather than being dropped so that the answer
/// silently lacks extents the caller asked for. §17's rule: a well-formed request for something that
/// did not work says so.
fn arrived(gather: &Arc<Mutex<Gather>>, asked: &[ExtentAsk], answer: Resp) {
    let answer = pending_stream_answer(answer, asked);
    let ready = {
        let mut held = gather.lock().expect("gather");
        held.left -= 1;
        if answer.status != Status::Ok {
            held.failed.get_or_insert(answer);
        } else {
            if let Err(e) = receive_extents(&mut held.runs, asked, answer.args()) {
                held.failed.get_or_insert(Resp::error(Status::Internal, e.to_string()));
            }
        }
        held.left == 0
    };
    if !ready {
        return;
    }

    let mut held = gather.lock().expect("gather");
    let Some(reply) = held.reply.take() else { return };
    if let Some(failed) = held.failed.take() {
        return reply.send(failed);
    }
    let runs = std::mem::take(&mut held.runs);
    // SN totals are used to assemble this answer, but ObjectInfo must not mutate DN's
    // cached stream metadata. GC or stream sealing owns those updates.
    let levelled = Levelled {
        shape: held.shape.clone(),
        head: std::mem::take(&mut held.head),
        rows: std::mem::take(&mut held.rows),
        range: held.range,
        hide_rows: held.hide_rows,
        instances: held.instances,
    };
    reply.send(Resp::from_args(Status::Ok, merge_object_info(levelled, &runs, held.limit)).id(0));
}

/// Group by destination only. Keep every occurrence, its start, and its input order.
#[cfg(test)]
fn extent_asks(range: RangeId, rows: &[StreamRow], from: ORoff) -> HashMap<SnId, Vec<ExtentAsk>> {
    let mut groups: HashMap<SnId, Vec<ExtentAsk>> = HashMap::new();
    for (at, row) in rows.iter().enumerate() {
        groups.entry(row.sn).or_default().push(ExtentAsk {
            row: at,
            name: StreamName { range, stream: row.stream, created: row.created },
            range: InfoRange {
                metric: InfoMetric::Records,
                start: row
                    .stream_record_offset
                    .plus(stream_start(from, row.first_record))
                    .expect("stream record offset fits")
                    .number(),
                length: u64::MAX,
            },
        });
    }
    groups
}

/// The first returned stream starts at the selected object position; subsequent
/// streams start at zero. `detailed` already converted the first start to stream
/// coordinates.
fn extent_asks_from(
    range_id: RangeId,
    rows: &[StreamRow],
    packed: Option<PackedSlice>,
    info_range: InfoRange,
) -> HashMap<SnId, Vec<ExtentAsk>> {
    let mut groups: HashMap<SnId, Vec<ExtentAsk>> = HashMap::new();
    for (row_index, row) in rows.iter().enumerate() {
        let Some(stream_range) =
            stream_range_for_object(row, rows.get(row_index + 1), packed, info_range)
        else {
            continue;
        };
        groups.entry(row.sn).or_default().push(ExtentAsk {
            row: row_index,
            name: StreamName { range: range_id, stream: row.stream, created: row.created },
            range: stream_range,
        });
    }
    groups
}

/// Translate an object range into one stream's coordinates. Packed objects share a
/// stream, but always occupy one extent; for logical and extent ranges, ask SN for the
/// packed slice's record interval and compute the user-visible selection from its
/// packed metadata after the reply arrives.
fn stream_range_for_object(
    stream: &StreamRow,
    next: Option<&StreamRow>,
    packed: Option<PackedSlice>,
    range: InfoRange,
) -> Option<InfoRange> {
    if range.length == 0 {
        return None;
    }

    if let Some(slice) = packed {
        let object_length = match range.metric {
            InfoMetric::Records => u64::from(slice.records.get()),
            InfoMetric::Logical => u64::from(slice.logical_length.get()),
            InfoMetric::Extents => 1,
        };
        let start = u128::from(range.start);
        let end = range.end().min(u128::from(object_length));
        if start >= end {
            return None;
        }
        if range.metric == InfoMetric::Records {
            return Some(InfoRange {
                metric: InfoMetric::Records,
                start: slice.stream_record_offset.number().saturating_add(start as u64),
                length: (end - start).min(u128::from(u64::MAX)) as u64,
            });
        }
        return Some(InfoRange {
            metric: InfoMetric::Records,
            start: slice.stream_record_offset.number(),
            length: u64::from(slice.records.get()),
        });
    }

    let (object_base, stream_base, known_length) = match range.metric {
        InfoMetric::Records => (
            stream.first_record.number(),
            stream.stream_record_offset.number(),
            next.map(|next| {
                next.first_record.number().saturating_sub(stream.first_record.number())
            })
            .or_else(|| stream.records.is_some().then_some(stream.records.number())),
        ),
        InfoMetric::Logical => (
            stream.first_logical.number(),
            0,
            next.map(|next| {
                next.first_logical.number().saturating_sub(stream.first_logical.number())
            })
            .or_else(|| stream.totals.logical.is_some().then_some(stream.totals.logical.number())),
        ),
        InfoMetric::Extents => (
            stream.first_extent.number(),
            0,
            next.map(|next| {
                next.first_extent.number().saturating_sub(stream.first_extent.number())
            })
            .or_else(|| stream.totals.extents.is_some().then_some(stream.totals.extents.number())),
        ),
    };
    if object_base == UNKNOWN {
        return None;
    }
    let start = u128::from(range.start).max(u128::from(object_base));
    let mut end = range.end();
    if let Some(length) = known_length {
        end = end.min(u128::from(object_base) + u128::from(length));
    }
    if start >= end {
        return None;
    }
    Some(InfoRange {
        metric: range.metric,
        start: stream_base.saturating_add((start - u128::from(object_base)) as u64),
        length: (end - start).min(u128::from(u64::MAX)) as u64,
    })
}

fn ask_extents(asked: &[ExtentAsk], limit: u64, instances: bool) -> Req {
    let mut payload = StructWriter::new();
    Listing { limit, instances, at: asked.iter().map(|ask| (ask.name, ask.range)).collect() }
        .write_payload(&mut payload);
    Req::new(Op::ListExtents).structure(payload)
}

/// SN replies in request order; restore each reply to its original row slot.
fn receive_extents(
    slots: &mut [Option<ExtentReply>],
    asked: &[ExtentAsk],
    args: &[Arg],
) -> common::Result<()> {
    let replies = ExtentRun::all_of_args(args)?;
    if replies.len() != asked.len() {
        return Err(common::Error::new(
            "SN returned a different number of stream runs than requested",
        ));
    }
    for (ask, (run, _)) in asked.iter().zip(&replies) {
        if run.stream != ask.name.stream || ask.row >= slots.len() {
            return Err(common::Error::new("SN extent response does not match its request"));
        }
    }
    for (ask, reply) in asked.iter().zip(replies) {
        slots[ask.row] = Some(reply);
    }
    Ok(())
}

/// A detailed read consults both DN and SN. If DN names a stream that SN has
/// not created, report the cross-service mismatch as pending; DN-only reads do
/// not pass through this path and continue to return the declared stream.
fn pending_stream_answer(answer: Resp, asked: &[ExtentAsk]) -> Resp {
    if answer.status != Status::NotFound {
        return answer;
    }
    let Some(message) = answer.message() else {
        return answer;
    };
    let Some(missing) = message.strip_prefix("no ") else {
        return answer;
    };
    let Some(ask) = asked.iter().find(|ask| ask.name.to_string() == missing) else {
        return answer;
    };
    Resp::error(
        Status::NotFound,
        format!("pending: DN declares {}, but SN has not created it", ask.name),
    )
}

/// Convert an object position to the stream's space; later streams start at zero.
#[cfg(test)]
fn stream_start(from: ORoff, base: ORoff) -> SRoff {
    SRoff::new(from.since(base).number())
}

/// Translate payload totals to the object framing; caches remain canonical.
fn visible_totals(framing: Framing, mut totals: Totals, records: SRoff) -> Totals {
    if framing.overhead() != 0 {
        totals.logical = if totals.logical.is_none() || records.is_none() {
            SLoff::NONE
        } else {
            framing
                .visible_length(totals.logical.number(), records.number())
                .map(|n| SLoff::new(n.min(SLoff::MAX.number())))
                .unwrap_or(SLoff::MAX)
        };
    }
    totals
}

/// Assemble each reference independently: sharing a stream does not consume its summary.
fn merge_object_info(mut held: Levelled, runs: &[Option<ExtentReply>], limit: u64) -> Vec<Arg> {
    let described = Described::of_args(&held.head).ok().and_then(|(row, _)| row);
    let framing = described.map(|row| row.framing);
    let packed = described.and_then(|row| row.packed);
    let mut body = Vec::new();
    let mut extents = OEoff::ZERO;
    let mut given = 0;
    assert_eq!(held.rows.len(), runs.len());
    for (row, reply) in held.rows.iter_mut().zip(runs) {
        if let Some((run, rows)) = reply {
            let mut rows = rows.clone();
            if let Some(framing) = framing.filter(|framing| framing.overhead() != 0) {
                for extent in &mut rows {
                    if extent.first_logical.is_some() && extent.first_record.is_some() {
                        let visible_start = extent.first_logical.number().saturating_add(
                            extent.first_record.number().saturating_mul(framing.overhead() as u64),
                        );
                        extent.first_logical =
                            SLoff::of_number(visible_start).unwrap_or(SLoff::MAX);
                    }
                    extent.logical = if extent.logical.is_none() || extent.records.is_none() {
                        common::offset::ELoff::NONE
                    } else {
                        framing
                            .visible_length(extent.logical.number(), extent.records.number())
                            .map(|n| common::offset::ELoff::new(n.min(u64::from(u32::MAX)) as u32))
                            .unwrap_or(common::offset::ELoff::MAX)
                    };
                }
            }
            for extent in &mut rows {
                extent.selected = extent.selected_by(row, packed, held.range);
            }
            if let Some(slice) = packed {
                row.totals = Totals {
                    extents: ExtentId::FIRST,
                    logical: SLoff::from_extent(slice.logical_length),
                    compressed: SCoff::from_extent(slice.compressed_length),
                };
            } else {
                row.totals =
                    visible_totals(framing.unwrap_or(Framing::Length), run.totals, row.records);
            }

            row.given = ExtentId::of_number(rows.len() as u64).expect("extent row count fits");
            if run.next.is_some() {
                let stream_record =
                    run.next.number().saturating_sub(row.stream_record_offset.number());
                held.shape.next = held.shape.next.min(
                    row.first_record
                        .plus(ORoff::from_stream(SRoff::new(stream_record)))
                        .expect("object position fits"),
                );
            }
            body.push(row.arg());
            for extent in &rows {
                body.extend(extent.args());
            }
            given += rows.len() as u64;
        } else {
            row.given = ExtentId::FIRST;
            body.push(row.arg());
        }
        // Counts come from the SN when available, never from the bounded row vector.
        extents = if extents.is_none() || row.totals.extents.is_none() {
            OEoff::NONE
        } else {
            extents.plus(OEoff::from_stream(row.totals.extents)).expect("object count fits")
        };
    }
    if !held.rows.is_empty() {
        held.shape.extents = extents;
    }
    held.shape.entries = 1 + held.rows.len() as u64 + given;
    let mut args = held.shape.args();
    args.extend(held.head);
    args.extend(body);
    common::info::limit_object_info(&args, limit).expect("assembled object summary")
}

/// Several asks outstanding at once, answered when the last of them returns.
///
/// ⚠️ **The DN had parking but not gathering.** A create waits for *one* SN; describing an object's
/// extents waits for **one per SN its streams live on**, and the answer is the combination. So this is
/// a count and a place to put pieces, and the last arrival does the work — no thread waits, which is
/// the same discipline §17.10 uses for the single-ask case.
struct Gather {
    /// Answers still to come. The one that takes it to zero assembles and replies.
    left: usize,
    /// One reply slot per original stream row, independent of SN arrival order.
    runs: Vec<Option<ExtentReply>>,
    /// Set when any SN refused, so the whole answer fails rather than silently omitting extents
    /// the caller asked for.
    failed: Option<Resp>,
    reply: Option<Respond>,
    /// What the object looked like when the asks went out, so the answer is built from one
    /// consistent view rather than re-read after the streams may have changed.
    head: Vec<Arg>,
    rows: Vec<StreamRow>,
    shape: Shape,
    hide_rows: bool,
    instances: bool,
    range: InfoRange,
    limit: u64,
}

struct BatchCountGather {
    left: usize,
    reply: Option<Respond>,
    base: Vec<Arg>,
    runs: Vec<Option<ExtentReply>>,
    ranges: Vec<InfoRange>,
    failed: Option<Resp>,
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

impl From<Reply> for Respond {
    fn from(reply: Reply) -> Self {
        Self::new(move |answer| reply.send(answer))
    }
}

struct DNState {
    object_table: ObjectTable,
    stream_table: StreamTable,
    object_stream_lists: ObjectStreamListTable,
    /// Shared nodes for the prior sealed stream references of multi-stream objects.
    reference_tree_pool: ReferenceTreePool,
}

impl DNState {
    fn new() -> common::Result<Self> {
        Ok(Self {
            object_table: ObjectTable::new()?,
            stream_table: StreamTable::new()
                .map_err(|error| common::Error::new(format!("create DN stream pool: {error}")))?,
            object_stream_lists: ObjectStreamListTable::new()?,
            reference_tree_pool: ReferenceTreePool::new(MAX_OBJECT_REFERENCE_NODES).map_err(
                |error| common::Error::new(format!("create DN object reference trees: {error}")),
            )?,
        })
    }

    fn with_object_buckets(buckets: u32) -> common::Result<Self> {
        Ok(Self {
            object_table: ObjectTable::with_buckets(buckets)?,
            stream_table: StreamTable::new()
                .map_err(|error| common::Error::new(format!("create DN stream pool: {error}")))?,
            object_stream_lists: ObjectStreamListTable::new()?,
            reference_tree_pool: ReferenceTreePool::new(MAX_OBJECT_REFERENCE_NODES).map_err(
                |error| common::Error::new(format!("create DN object reference trees: {error}")),
            )?,
        })
    }

    fn restore_id_pools(&mut self, next_object: u64, next_stream: u64) -> common::Result<()> {
        let next_object = u32::try_from(next_object)
            .map_err(|_| common::Error::new("DN object ID high-water mark is out of range"))?;
        let next_stream = u32::try_from(next_stream)
            .map_err(|_| common::Error::new("DN stream ID high-water mark is out of range"))?;
        self.object_table.restore_ids(next_object)?;
        self.stream_table.restore_ids(next_stream)?;
        Ok(())
    }

    fn advance_id_pools(&self, now_second: u64) {
        self.object_table.advance(now_second);
        self.stream_table.advance(now_second);
    }

    fn reclaim_ready_ids(&self) {
        self.object_table.reclaim_ready();
        self.stream_table.reclaim_ready();
    }
}

impl raft::execution::Application for DNState {
    fn reset(&mut self) {
        self.object_table
            .clear_stream_references(&mut self.object_stream_lists, &self.reference_tree_pool);
        self.object_stream_lists.clear(&self.reference_tree_pool);
        self.object_table.reset();
        self.stream_table.reset();
        self.stream_table.begin_recovery_window();
    }

    fn reclaim(&mut self) {
        // Raft calls this immediately before releasing the global X-lock.
        self.object_table.reclaim();
        self.stream_table.reclaim();
        self.advance_id_pools(TimeSec::now().number());
    }
}

struct DN {
    common: raft::runtime::Runtime<DNState>,
    config: DNConfig,
    gc_stop: AtomicBool,
    gc_thread: Mutex<Option<JoinHandle<()>>>,
    deleting: Mutex<()>,
    retired_objects: Mutex<std::collections::HashSet<String>>,
    create_rejects: Mutex<CreateRejects>,
    pending_events: PendingEvents,
    /// The one shared stream currently receiving packed small objects. On restart
    /// this is recovered lazily from the packed objects in the DN table.
    common_stream: Mutex<Option<CommonStream>>,
    /// This DN's own identity.
    dn: DnId,
    /// The RangeId managed by this DN (#109, `routing::range_of_dn`).
    mine: RangeId,
    /// How many requests are waiting for an object to have a stream, for `status`.
    parked: AtomicU64,
    objects: AtomicU64,
    /// Streams handed to objects after their first, which is what a stream sealing
    /// costs.
    streams: AtomicU64,
    /// The current DN serves one range (`mine`). StreamId indexes this range's table.
    // Sparse, range-scoped metadata. Lock owner before extras, never the reverse.
    stream_extras: Mutex<SharedExtras<(StreamId, TimeSec)>>,
    #[cfg(test)]
    _test_dir: Option<tempfile::TempDir>,
}

struct CreateReject {
    status: Status,
    message: String,
}

#[derive(Default)]
struct CreateRejects {
    by_id: HashMap<ObjectId, (u64, CreateReject)>,
    order: VecDeque<(u64, ObjectId)>,
}

impl CreateRejects {
    fn record(&mut self, index: u64, id: ObjectId, reject: Option<CreateReject>) {
        let oldest = index.saturating_sub(CREATE_REJECT_KEEP);
        while self.order.front().is_some_and(|(at, _)| *at < oldest) {
            let (at, id) = self.order.pop_front().unwrap();
            if self.by_id.get(&id).is_some_and(|(stored, _)| *stored == at) {
                self.by_id.remove(&id);
            }
        }
        if let Some(reject) = reject {
            self.by_id.insert(id, (index, reject));
            self.order.push_back((index, id));
        } else {
            self.by_id.remove(&id);
        }
    }

    fn take(&mut self, id: ObjectId) -> Option<Resp> {
        self.by_id.remove(&id).map(|(_, reject)| Resp::error(reject.status, reject.message))
    }
}

impl Deref for DN {
    type Target = raft::runtime::Runtime<DNState>;

    fn deref(&self) -> &Self::Target {
        &self.common
    }
}

impl Service for DN {
    fn start(self: &Arc<Self>) -> common::Result<()> {
        self.start_gc()?;
        if let Err(error) = self.start_raft() {
            let _ = self.stop_gc();
            return Err(error);
        }
        Ok(())
    }

    fn stop(&self, _process: &Process) -> common::Result<()> {
        self.stop_gc()?;
        self.stop_raft()
    }

    fn serves(&self) -> &'static [Op] {
        SERVES
    }

    fn workers(&self) -> usize {
        self.config.knobs.workers
    }

    /// A create is answered once its streams exist, which is another process's
    /// business; a lookup is answered here.
    fn defers(&self, op: Op) -> bool {
        if op == Op::Raft {
            return true;
        }
        // A lookup can park behind a create, so its answer need not come from the
        // thread that read it either.
        matches!(
            op,
            Op::CreateObject
                | Op::BatchCreate
                | Op::ObjectInfo
                | Op::BatchInfo
                | Op::LocateStream
                | Op::ExtendObject
                | Op::ConcatObjects
                | Op::SealObject
        )
    }

    /// A single lookup is a hash and a read, which is not worth a queue hop. Taking
    /// names for a create or looking up a batch of names is, since a batch of a
    /// thousand takes a thousand locks.
    fn inline(&self, op: Op) -> bool {
        matches!(
            op,
            Op::ObjectInfo
                | Op::LocateStream
                | Op::ExtendObject
                | Op::Ping
                | Op::Status
                | Op::Shutdown
                | Op::Sites
        )
    }

    fn handle(self: &Arc<Self>, process: &Arc<Process>, request: Req, reply: Reply) {
        if request.op() == Op::Raft {
            return self
                .raft_rpc_async(Arc::clone(process), request, move |answer| reply.send(answer));
        }
        if request.op() == Op::ForwardRequest {
            return self.receive_forward_async(Arc::clone(process), request, move |answer| {
                reply.send(answer)
            });
        }
        if request.op() == Op::ForceCheckpoint {
            return reply.send(raft::runtime::handle_force_checkpoint(self.as_ref(), &request));
        }
        if SERVES.contains(&request.op()) {
            if self.is_primary() {
                return self.dispatch(process, request, reply.into());
            }
            let dn = Arc::clone(self);
            let onward = Arc::clone(process);
            let local = request.clone();
            return self.forward_async(Arc::clone(process), &request, move |answer| match answer {
                Some(answer) => reply.send(answer),
                None => dn.dispatch(&onward, local, Respond::from(reply)),
            });
        }
        reply.send(server::unbuilt(process, SERVES, &request));
    }

    fn status(&self, _process: &Process) -> Vec<String> {
        vec![
            format!("objects {}", self.objects.load(Ordering::Relaxed)),
            format!("extra_streams {}", self.streams.load(Ordering::Relaxed)),
            format!("waiting_for_a_stream {}", self.parked.load(Ordering::Relaxed)),
            format!("self_hosted {}", self.config.self_hosted),
            self.raft_status(),
        ]
    }
}

impl DN {
    fn service_arc(&self) -> Option<Arc<Self>> {
        self.common.host.get()?.upgrade()?.downcast::<DN>().ok()
    }

    fn state_read(&self) -> parking_lot::RwLockReadGuard<'_, DNState> {
        self.common.global_lock.read()
    }

    fn state_write(&self) -> parking_lot::RwLockWriteGuard<'_, DNState> {
        self.common.global_lock.write()
    }

    /// Return the current shared stream, creating its reserved identity before
    /// sending the first AppendIntent. Concurrent first writers join SN's pending
    /// stream open, so only one DN identity is needed.
    fn common_stream_for_append(
        &self,
        process: &Process,
        append_bytes: u64,
    ) -> common::Result<(CommonStream, bool, bool)> {
        let mut current = self.common_stream.lock().expect("DN common stream");
        if let Some(stream) = *current {
            let state = self.state_read();
            let slot = stream.name.stream.get() as usize;
            let held = state.stream_table.get(slot);
            let unpublished = held.is_none();
            let live = held.is_some_and(|held| {
                held.id == stream.name.stream
                    && held.created == stream.name.created
                    && held.sn == stream.sn
                    && held.records.is_none()
                    && held.deletion.readable(false)
            });
            if live || unpublished {
                drop(state);
                let mut stream = stream;
                stream.logical_bytes = stream.logical_bytes.saturating_add(append_bytes);
                let seal_after = stream.logical_bytes >= self.config.common_object_bytes;
                *current = Some(stream);
                // Until the first append's Raft action applies, the reserved stream
                // is absent from DN's stream table. Concurrent first appends must
                // all be allowed to open it at SN; SN coalesces them behind one open.
                return Ok((stream, unpublished, seal_after));
            }
            *current = None;
        }

        let recovered = {
            let state = self.state_read();
            let mut recovered: Option<CommonStream> = None;
            state.object_table.for_each(|object| {
                if !object.deletion.readable(false) || object.packed.is_none() {
                    return;
                }
                let Some((_, tail)) = object.last(
                    &state.stream_table,
                    &state.object_stream_lists,
                    &state.reference_tree_pool,
                ) else {
                    return;
                };
                let id = tail.id;
                let Some(held) = state.stream_table.get(id.get() as usize) else { return };
                if held.id == id && held.records.is_none() && held.deletion.readable(false) {
                    let stream = recovered.get_or_insert(CommonStream {
                        name: StreamName {
                            range: self.mine,
                            stream: held.id,
                            created: held.created,
                        },
                        sn: held.sn,
                        logical_bytes: 0,
                        route: None,
                        sealed: None,
                    });
                    if stream.name.stream == held.id && stream.name.created == held.created {
                        stream.logical_bytes = stream.logical_bytes.saturating_add(
                            object.packed.expect("checked packed object").logical_length.number(),
                        );
                    }
                }
            });
            recovered
        };
        if let Some(mut stream) = recovered {
            stream.logical_bytes = stream.logical_bytes.saturating_add(append_bytes);
            let seal_after = stream.logical_bytes >= self.config.common_object_bytes;
            *current = Some(stream);
            return Ok((stream, false, seal_after));
        }

        let sn =
            process.pick(ServiceKind::Sn).map_err(|error| common::Error::new(error.to_string()))?;
        let sn_id =
            SnId::new(process.cluster.service(&sn).map(|entry| entry.number()).unwrap_or(0));
        let id = self.reserve_stream()?;
        let stream = CommonStream {
            name: StreamName { range: self.mine, stream: id, created: TimeSec::now() },
            sn: sn_id,
            logical_bytes: append_bytes,
            route: None,
            sealed: None,
        };
        *current = Some(stream);
        Ok((stream, true, stream.logical_bytes >= self.config.common_object_bytes))
    }

    fn clear_common_stream(&self, name: StreamName) {
        let mut current = self.common_stream.lock().expect("DN common stream");
        if current.is_some_and(|stream| stream.name == name) {
            *current = None;
        }
    }

    fn remember_common_route(&self, name: StreamName, route: CommonExtentRoute) {
        let mut current = self.common_stream.lock().expect("DN common stream");
        let Some(stream) = current.as_mut().filter(|stream| stream.name == name) else {
            return;
        };
        // An append accepted just before another request sealed this same extent
        // must not make the cached route look open again.
        if stream.sealed.is_some_and(|(extent, _)| extent == route.extent) {
            return;
        }
        stream.route = Some(route);
        stream.sealed = None;
    }

    fn remember_common_seal(&self, name: StreamName, route: CommonExtentRoute, filled: Filled) {
        let mut current = self.common_stream.lock().expect("DN common stream");
        let Some(stream) = current.as_mut().filter(|stream| stream.name == name) else {
            return;
        };
        if stream.route.is_some_and(|current| current.extent != route.extent) {
            return;
        }
        stream.route = Some(route);
        stream.sealed = Some((route.extent, filled));
    }

    #[cfg(test)]
    fn objects(&self) -> MappedRwLockReadGuard<'_, ObjectTable> {
        RwLockReadGuard::map(self.common.global_lock.read(), |state: &DNState| &state.object_table)
    }

    #[cfg(test)]
    fn objects_mut(&self) -> MappedRwLockWriteGuard<'_, ObjectTable> {
        RwLockWriteGuard::map(self.common.global_lock.write(), |state: &mut DNState| {
            &mut state.object_table
        })
    }

    #[cfg(test)]
    fn streams(&self) -> MappedRwLockReadGuard<'_, StreamTable> {
        RwLockReadGuard::map(self.common.global_lock.read(), |state: &DNState| &state.stream_table)
    }

    #[cfg(test)]
    fn streams_mut(&self) -> MappedRwLockWriteGuard<'_, StreamTable> {
        RwLockWriteGuard::map(self.common.global_lock.write(), |state: &mut DNState| {
            &mut state.stream_table
        })
    }

    fn start_gc(self: &Arc<Self>) -> common::Result<()> {
        let mut slot = self.gc_thread.lock().expect("GC thread");
        if slot.is_some() {
            return Err(common::Error::new("DN GC thread is already running"));
        }
        self.gc_stop.store(false, Ordering::Release);
        let dn = Arc::downgrade(self);
        let worker = thread::Builder::new()
            .name("dn-gc".into())
            .spawn(move || {
                let mut checked_second = 0;
                loop {
                    let Some(dn) = dn.upgrade() else { break };
                    if dn.gc_stop.load(Ordering::Acquire) {
                        break;
                    }
                    {
                        let state = dn.common.global_lock.read();
                        state.reclaim_ready_ids();
                    }
                    let now_second = TimeSec::now().number();
                    if now_second > checked_second {
                        let state = dn.common.global_lock.write();
                        state.advance_id_pools(now_second);
                        checked_second = now_second;
                    }
                    if dn.gc_stop.load(Ordering::Acquire) {
                        break;
                    }
                    thread::sleep(Duration::from_millis(20));
                }
            })
            .map_err(|error| common::Error::new(format!("starting DN GC thread: {error}")))?;
        *slot = Some(worker);
        Ok(())
    }

    fn stop_gc(&self) -> common::Result<()> {
        self.gc_stop.store(true, Ordering::Release);
        let worker = self.gc_thread.lock().expect("GC thread").take();
        if let Some(worker) = worker {
            worker.thread().unpark();
            worker.join().map_err(|_| common::Error::new("DN GC thread panicked"))?;
        }
        Ok(())
    }

    fn delete_object(&self, process: &Process, request: &Req) -> Resp {
        match self.deleting_object(process, request) {
            Ok(()) => Resp::ok(),
            Err(error) => error,
        }
    }

    fn deleting_object(&self, process: &Process, request: &Req) -> Result<(), Resp> {
        let deletion =
            Delete::of_with_limit(request, process.cluster.max_soft_delete_retention_secs)
                .map_err(bad)?;
        let Target::Object(path) = &deletion.target else {
            return Err(bad("expected an object"));
        };
        let _serial = self.deleting.lock().expect("deletion");
        let now = TimeSec::now();
        let maximum = process.cluster.max_soft_delete_retention_secs;
        let (ids, deletion) = {
            let mut state = self.state_write();
            let DNState {
                object_table,
                stream_table,
                object_stream_lists,
                reference_tree_pool,
                ..
            } = &mut *state;
            let Some(object) = object_table.get_mut(path.as_str()) else {
                return if self.retired_objects.lock().unwrap().contains(path) {
                    Ok(())
                } else {
                    Err(Resp::error(Status::NotFound, "no object"))
                };
            };
            if object.append_blocked() {
                return Err(bad("object extension is in progress; retry deletion"));
            }
            // `purge_only` is an object's persistent deletion policy. On its first
            // delete, perform the soft and hard transitions together and ignore the
            // caller's ordinary retention window.
            let deletion = deletion_policy(deletion.clone(), object.purge_only);
            object
                .streams
                .ensure_sidecar(&mut object.deletion, object_stream_lists)
                .map_err(bad)?;
            let sidecar_id = ObjectStreamListId::new(object.streams.tail_or_sidecar);
            let first_hard = deletion.hard && !object.deletion.deleted();
            let (first, interval) = {
                let sidecar = object_stream_lists
                    .get_mut(sidecar_id)
                    .expect("object deletion sidecar exists");
                let first = sidecar
                    .retention
                    .transition(
                        &mut object.deletion,
                        now,
                        deletion.retention,
                        deletion.hard,
                        maximum,
                    )
                    .map_err(bad)?;
                let interval = sidecar.retention.remaining(now).map_err(bad)?;
                (first, interval)
            };
            let mut stream_extras = self.stream_extras.lock().expect("stream extras");
            let mut ids =
                Vec::with_capacity(object.streams.len(object.deletion, object_stream_lists));
            ids.extend(object.stream_ids(stream_table, object_stream_lists, reference_tree_pool));
            for id in &ids {
                let stream = &mut stream_table[id.get() as usize];
                let key = (stream.id, stream.created);
                if first {
                    stream_extras
                        .release_soft(
                            key,
                            &mut stream.deletion,
                            now,
                            deletion.retention.unwrap_or(interval),
                            maximum,
                        )
                        .map_err(bad)?;
                }
                if let Some(interval) = deletion.retention {
                    stream_extras
                        .observe_retention(key, &mut stream.deletion, interval, maximum)
                        .map_err(bad)?;
                }
                if first_hard {
                    stream_extras.release_hard(&key, &mut stream.deletion).map_err(bad)?;
                }
            }
            (ids, deletion)
        };
        // Each occurrence released a reference above; fan out once per distinct child.
        let mut seen = std::collections::HashSet::new();
        for id in ids {
            if !seen.insert(id) {
                continue;
            }
            let child = {
                let mut state = self.state_write();
                let stream = &mut state.stream_table[id.get() as usize];
                if !stream.deletion.soft_deleted() || stream.deletion.retired() {
                    continue;
                }
                let extras = self.stream_extras.lock().expect("stream extras");
                let key = (stream.id, stream.created);
                let hard = deletion.hard && stream.deletion.deleted();
                if hard {
                    extras.delete(&key, &mut stream.deletion, TimeSec::now()).map_err(bad)?;
                }
                (
                    stream.sn,
                    StreamName { range: self.mine, stream: stream.id, created: stream.created },
                    extras.remaining(&key, TimeSec::now()).map_err(bad)?,
                    hard,
                )
            };
            // Replaying soft deletion repairs an interrupted fanout before hard deletion.
            forward(
                process,
                &format!("SN{}", child.0),
                Delete { target: Target::Stream(child.1), retention: Some(child.2), hard: false },
            )?;
            if child.3 {
                forward(
                    process,
                    &format!("SN{}", child.0),
                    Delete { target: Target::Stream(child.1), retention: None, hard: true },
                )?;
                let mut state = self.state_write();
                let reclaimed = {
                    let stream = &mut state.stream_table[id.get() as usize];
                    let key = (stream.id, stream.created);
                    self.stream_extras.lock().unwrap().reclaim(
                        &key,
                        &mut stream.deletion,
                        TimeSec::now(),
                    )
                };
                assert!(reclaimed);
                state.stream_table.retire(id);
            }
        }
        if deletion.hard {
            let mut state = self.state_write();
            let DNState { object_table, object_stream_lists, reference_tree_pool, .. } =
                &mut *state;
            let object = object_table.get_mut(path.as_str()).expect("deleting object");
            let sidecar_id = ObjectStreamListId::new(object.streams.tail_or_sidecar);
            assert!(
                object_stream_lists
                    .get(sidecar_id)
                    .expect("deleted object has a sidecar")
                    .retention
                    .reclaimable(object.deletion, TimeSec::now())
            );
            object.streams.clear(&mut object.deletion, object_stream_lists, reference_tree_pool);
            let removed = object_table.remove(path.as_str()).expect("reclaimed object");
            drop(removed);
            self.retired_objects.lock().unwrap().insert(path.clone());
            self.objects.fetch_sub(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn dispatch(self: &Arc<Self>, process: &Arc<Process>, request: Req, reply: Respond) {
        match request.op() {
            Op::CreateObject | Op::BatchCreate => {
                self.create_request_async(process, &request, reply)
            }
            Op::SoftDeleteObject | Op::DeleteObject => {
                reply.send(self.delete_object(process, &request))
            }
            Op::ObjectInfo => self.info(process, &request, None, reply),
            Op::LocateStream => {
                let (mut payload, rest) =
                    match structure(&request.args(), Op::LocateStream, "a locate-stream request") {
                        Ok(value) => value,
                        Err(e) => {
                            return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                        }
                    };
                let path = match payload.text() {
                    Ok(path) => path,
                    Err(e) => {
                        return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                    }
                };
                let record = match payload.number_u64().and_then(ORoff::of_number) {
                    Ok(record) => record,
                    Err(e) => {
                        return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                    }
                };
                let expect = match Expecting::read(&mut payload) {
                    Ok(expect) => expect,
                    Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
                };
                let include = match read_soft_deleted(&mut payload, rest) {
                    Ok(value) => value,
                    Err(error) => return reply.send(bad(error)),
                };
                let mut payload = StructWriter::new();
                payload.text(&path);
                payload.flag(expect.asked());
                if expect.asked() {
                    Want { expect, ..Want::plain() }.write(&mut payload);
                }
                let request =
                    with_read_soft_deleted(Req::new(Op::ObjectInfo).structure(payload), include);
                self.info(process, &request, Some(record), reply)
            }
            Op::ExtendObject => self.extend(process, &request, reply),
            Op::ConcatObjects => self.concat_objects(process, &request, reply, Vec::new()),
            Op::SealObject => self.seal_object(process, &request, reply),
            Op::BatchInfo => self.begin_info_many(process, &request, reply),
            _ => reply.send(server::unbuilt(process, SERVES, &request)),
        }
    }

    fn seal_object(self: &Arc<Self>, process: &Arc<Process>, request: &Req, reply: Respond) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::SealObject, "a seal-object request") {
                Ok(value) => value,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
        let name = match payload.text() {
            Ok(name) => name,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        if rest.is_empty() && payload.done().is_ok() {
            return self.begin_seal_object(process, name, reply);
        }
        let stream = match payload.stream_id() {
            Ok(stream) => stream,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        if stream.is_none() {
            if !rest.is_empty() || payload.done().is_err() {
                return reply.send(Resp::error(
                    Status::BadRequest,
                    "abort-seal-object has trailing arguments",
                ));
            }
            self.finish_seal_object_gate(
                &name,
                Resp::error(Status::Internal, "object seal was aborted"),
            );
            return reply.send(Resp::ok());
        }
        let done = match StreamDone::read(&mut payload) {
            Ok(done) => done,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        if !rest.is_empty() || payload.done().is_err() {
            return reply
                .send(Resp::error(Status::BadRequest, "seal-object has trailing arguments"));
        }
        let cmd = {
            let state = self.state_read();
            let Some(object) = state.object_table.get(name.as_str()) else {
                return reply.send(Resp::error(Status::NotFound, format!("no object {name}")));
            };
            if !object.deletion.readable(false) {
                return reply.send(bad("object is deleted"));
            }
            let Some((_, last)) = object.last(
                &state.stream_table,
                &state.object_stream_lists,
                &state.reference_tree_pool,
            ) else {
                return reply.send(Resp::error(Status::BadRequest, "object has no stream"));
            };
            if last.id != stream {
                return reply.send(bad("seal-object named a non-tail stream"));
            }
            DnSealCmd {
                name,
                object: object.id,
                object_created: object.created,
                stream,
                stream_created: last.created,
                done,
                next: None,
            }
        };
        let dn = Arc::clone(self);
        let check = cmd.clone();
        self.queue_seal(process, cmd, move |result| {
            let succeeded = result.is_ok();
            let answer = match result {
                Ok(()) => dn.seal_answer(&check),
                Err(error) => Resp::error(Status::Internal, error.to_string()),
            };
            let gate_answer = if succeeded {
                Resp::from_args(Status::Sealed, vec![check.done.arg()]).id(0)
            } else {
                answer.clone()
            };
            dn.finish_seal_object_gate(&check.name, gate_answer);
            reply.send(answer);
        });
    }

    /// Set the primary-local object admission gate before FE begins sealing the
    /// tail stream. If an append is already extending the object, let that extension
    /// finish and retry this gate acquisition from its completion callback.
    fn begin_seal_object(self: &Arc<Self>, process: &Arc<Process>, name: String, reply: Respond) {
        let waiting_for_extension = {
            let state = self.state_read();
            let Some(object) = state.object_table.get(name.as_str()) else {
                reply.send(Resp::error(Status::NotFound, format!("no object {name}")));
                return;
            };
            if !object.deletion.readable(false) {
                reply.send(bad("object is deleted"));
                return;
            }
            if object
                .last(&state.stream_table, &state.object_stream_lists, &state.reference_tree_pool)
                .is_none()
            {
                reply.send(Resp::error(Status::BadRequest, "object has no stream"));
                return;
            }
            if object.seal_in_progress() {
                let answer = object
                    .args(
                        &state.stream_table,
                        &state.object_stream_lists,
                        &state.reference_tree_pool,
                        self.mine,
                        self.dn,
                        None,
                    )
                    .map_or_else(
                        || Resp::error(Status::Internal, "object has no tail description"),
                        |args| Resp::from_args(Status::Ok, args).id(0),
                    );
                reply.send(answer);
                return;
            }
            object
                .append_in_progress()
                .then(|| self.pending_events.get(object.pending_key()).expect("append event"))
        };

        if let Some(event) = waiting_for_extension {
            let dn = Arc::clone(self);
            let process = Arc::clone(process);
            self.park_event(
                event,
                Respond::new(move |_| dn.begin_seal_object(&process, name, reply)),
                false,
            );
            return;
        }

        let result = {
            let mut state = self.state_write();
            let DNState {
                object_table,
                stream_table,
                object_stream_lists,
                reference_tree_pool,
                ..
            } = &mut *state;
            let tail_exists = object_table.get(name.as_str()).is_some_and(|object| {
                object.last(stream_table, object_stream_lists, reference_tree_pool).is_some()
            });
            if !tail_exists {
                reply.send(Resp::error(Status::BadRequest, "object has no valid tail stream"));
                return;
            }
            let Some(object) = object_table.get_mut(name.as_str()) else {
                reply.send(Resp::error(Status::NotFound, format!("no object {name}")));
                return;
            };
            if !object.deletion.readable(false) {
                reply.send(bad("object is deleted"));
                return;
            }
            if object.seal_in_progress() {
                return reply.send(
                    object
                        .args(
                            stream_table,
                            object_stream_lists,
                            reference_tree_pool,
                            self.mine,
                            self.dn,
                            None,
                        )
                        .map_or_else(
                            || Resp::error(Status::Internal, "object has no tail description"),
                            |args| Resp::from_args(Status::Ok, args).id(0),
                        ),
                );
            }
            if object.append_in_progress() {
                None
            } else {
                self.pending_events.start(
                    object.pending_key(),
                    &object.localflags,
                    SEAL_IN_PROGRESS,
                );
                Some(
                    object
                        .args(
                            stream_table,
                            object_stream_lists,
                            reference_tree_pool,
                            self.mine,
                            self.dn,
                            None,
                        )
                        .map_or_else(
                            || Resp::error(Status::Internal, "object has no tail description"),
                            |args| Resp::from_args(Status::Ok, args).id(0),
                        ),
                )
            }
        };
        if let Some(answer) = result {
            reply.send(answer);
        } else {
            // An append entered between the shared and exclusive checks. Retry
            // after its event fires, without holding a worker or the state lock.
            let state = self.state_read();
            let event = state
                .object_table
                .get(name.as_str())
                .and_then(|object| self.pending_events.get(object.pending_key()));
            drop(state);
            if let Some(event) = event {
                let dn = Arc::clone(self);
                let process = Arc::clone(process);
                self.park_event(
                    event,
                    Respond::new(move |_| dn.begin_seal_object(&process, name, reply)),
                    false,
                );
            } else {
                reply.send(Resp::error(Status::Internal, "lost object extension event"));
            }
        }
    }

    fn finish_seal_object_gate(&self, name: &str, answer: Resp) {
        let event = {
            let state = self.state_write();
            state.object_table.get(name).and_then(|object| {
                self.pending_events.finish(
                    object.pending_key(),
                    &object.localflags,
                    SEAL_IN_PROGRESS,
                )
            })
        };
        if let Some(event) = event {
            self.wake(event, answer);
        }
    }
    /// Make a new object from sources with no open streams. Source stream rows
    /// are copied by reference; an append creates a stream later if the object
    /// needs one.
    fn concat_objects(
        self: &Arc<Self>,
        process: &Arc<Process>,
        request: &Req,
        reply: Respond,
        known: ConcatTotals,
    ) {
        let _serial = self.deleting.lock().expect("deletion");
        let retry = request.clone();
        let (mut payload, rest) =
            match structure(&request.args(), Op::ConcatObjects, "a concat-objects request") {
                Ok(value) => value,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
        let destination = match payload.text() {
            Ok(name) => name,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        let count = match payload.number_u64() {
            Ok(count) => count,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        if count < 2 {
            return reply.send(Resp::error(
                Status::BadRequest,
                "concat requires at least two source objects",
            ));
        }
        if count > self.config.max_concat_sources {
            return reply.send(Resp::error(
                Status::BadRequest,
                format!(
                    "concat has {count} sources, above the configured limit of {}",
                    self.config.max_concat_sources
                ),
            ));
        }
        let count = match usize::try_from(count) {
            Ok(count) => count,
            Err(_) => {
                return reply.send(Resp::error(
                    Status::BadRequest,
                    "concat source count does not fit this machine",
                ));
            }
        };
        let mut sources = match payload.checked_vec(count) {
            Ok(sources) => sources,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        for _ in 0..count {
            match payload.text() {
                Ok(name) => sources.push(name),
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            }
        }
        if let Err(e) = payload.done() {
            return reply.send(Resp::error(Status::BadRequest, e.to_string()));
        }
        if !rest.is_empty() {
            return reply.send(Resp::error(
                Status::BadRequest,
                "a concat-objects request has trailing arguments",
            ));
        }

        let mut copied = Vec::new();
        let mut records = ORoff::ZERO;
        let mut framing = None;
        let mut keyed = None;
        let mut single_streams = [None; 2];
        let mut refresh = Vec::new();
        let mut refreshed = Vec::new();
        for (source_number, source) in sources.iter().enumerate() {
            if source == &destination {
                return reply.send(Resp::error(
                    Status::BadRequest,
                    "concat destination must differ from its sources",
                ));
            }
            let state = self.state_read();
            let Some(object) = state.object_table.get(source.as_str()) else {
                return reply.send(Resp::error(Status::NotFound, format!("no object {source}")));
            };
            if !object.deletion.readable(false) {
                return reply.send(bad("object is deleted"));
            }
            let table = &state.stream_table;
            let lists = &state.object_stream_lists;
            let tree_pool = &state.reference_tree_pool;
            if object
                .stream_ids(table, lists, tree_pool)
                .any(|id| table[id.get() as usize].records.is_none())
            {
                return reply.send(Resp::error(
                    Status::BadRequest,
                    format!("cannot concatenate object {source} with an open stream"),
                ));
            }
            if let Some(expected) = framing {
                if expected != object.framing {
                    return reply.send(Resp::error(
                        Status::BadRequest,
                        "concat sources have different framing",
                    ));
                }
            } else {
                framing = Some(object.framing);
            }
            if let Some(expected) = keyed {
                if expected != object.keyed {
                    return reply.send(Resp::error(
                        Status::BadRequest,
                        "concat sources have different flavors",
                    ));
                }
            } else {
                keyed = Some(object.keyed);
            }
            if source_number < single_streams.len()
                && object.streams.len(object.deletion, lists) == 1
            {
                let id =
                    object.last(table, lists, tree_pool).expect("single stream reference").1.id;
                let stream = &table[id.get() as usize];
                let mut snapshot = stream.snapshot();
                if let Some((_, _, totals)) = known.iter().find(|(path, name, _)| {
                    path == source
                        && name.range == self.mine
                        && name.stream == stream.id
                        && name.created == stream.created
                }) {
                    snapshot.extents = totals.extents;
                    snapshot.logical = totals.logical;
                    snapshot.compressed = totals.compressed;
                }
                single_streams[source_number] = Some(snapshot);
            }
            for id in object.stream_ids(table, lists, tree_pool) {
                let stream = &table[id.get() as usize];
                let already_refreshed = known.iter().any(|(path, name, _)| {
                    path == source
                        && name.range == self.mine
                        && name.stream == stream.id
                        && name.created == stream.created
                });
                if stream.records.is_some()
                    && (stream.extents.is_none()
                        || stream.logical.is_none()
                        || stream.compressed.is_none())
                    && !already_refreshed
                    && !refreshed.contains(&(source.clone(), stream.id))
                {
                    refreshed.push((source.clone(), stream.id));
                    refresh.push((
                        source.clone(),
                        stream.sn,
                        StreamName { range: self.mine, stream: stream.id, created: stream.created },
                    ));
                }
            }
            let stream_count = copied.len().checked_add(object.streams.len(object.deletion, lists));
            if stream_count.map_or(true, |count| count as u64 > u32::MAX as u64) {
                return reply.send(Resp::error(
                    Status::BadRequest,
                    "concat would exceed the stream-reference limit",
                ));
            }
            records = match records.plus(object.records(table, lists, tree_pool)) {
                Ok(records) => records,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
            copied.extend(object.stream_ids(table, lists, tree_pool));
            drop(state);
        }
        if !refresh.is_empty() {
            return self.refresh_concat(process, retry, reply, refresh, 0, known);
        }
        if records.number() >= OPEN_STREAM_RECORD_LIMIT {
            return reply.send(Resp::error(
                Status::BadRequest,
                "concat would exceed the object record limit",
            ));
        }

        // Two one-stream objects on one SN can be represented by one new SN stream.
        // This keeps the DN metadata bounded while the SN owns the growing extent list.
        let optimized = if sources.len() == 2 {
            match (single_streams[0], single_streams[1]) {
                (Some(left), Some(right))
                    if left.sn == right.sn
                        && left.extents.is_some()
                        && right.extents.is_some()
                        && left.logical.is_some()
                        && right.logical.is_some()
                        && left.compressed.is_some()
                        && right.compressed.is_some() =>
                {
                    let extents = left.extents.number().checked_add(right.extents.number());
                    let logical = left.logical.plus(right.logical).ok();
                    let compressed = left.compressed.plus(right.compressed).ok();
                    let records = left.records.plus(right.records).ok();
                    match (extents, logical, compressed, records) {
                        (Some(extents), Some(logical), Some(compressed), Some(records))
                            if extents <= process.cluster.extents.per_stream as u64
                                && extents <= ExtentId::MAX.number() =>
                        {
                            Some((
                                left,
                                right,
                                ExtentId::new(extents as u32),
                                records,
                                logical,
                                compressed,
                            ))
                        }
                        _ => None,
                    }
                }
                _ => None,
            }
        } else {
            None
        };

        // An ordinary concat references every source stream. The same-SN
        // optimization replaces them with one new stream.
        let result_streams = if optimized.is_some() { Some(1) } else { Some(copied.len()) };
        if result_streams.map_or(true, |count| {
            count > self.config.max_streams_per_object as usize || count as u64 > u32::MAX as u64
        }) {
            return reply.send(Resp::error(
                Status::BadRequest,
                format!(
                    "concat would exceed the configured stream-reference limit of {}",
                    self.config.max_streams_per_object
                ),
            ));
        }

        if let Some((left, right, extents, records, logical, compressed)) = optimized {
            let sn = format!("SN{}", left.sn);
            let sn_number = left.sn;
            let stream = match self.reserve_stream() {
                Ok(id) => id,
                Err(e) => return reply.send(Resp::error(Status::Internal, e.to_string())),
            };
            let object_id = match self.reserve_object_id() {
                Ok(id) => id,
                Err(e) => {
                    self.cancel_stream_ids(&[stream]);
                    return reply.send(Resp::error(Status::Internal, e.to_string()));
                }
            };
            let created = TimeSec::now();
            let event = {
                let mut state = self.state_write();
                if state.object_table.contains_key(destination.as_str()) {
                    state.object_table.cancel_pending(object_id.get());
                    state.stream_table.cancel_pending(stream.get());
                    return reply.send(Resp::error(
                        Status::BadRequest,
                        format!("{destination} exists already"),
                    ));
                }
                if let Err(error) = state.object_table.try_reserve(1) {
                    state.object_table.cancel_pending(object_id.get());
                    state.stream_table.cancel_pending(stream.get());
                    return reply.send(Resp::error(
                        Status::Internal,
                        format!("reserve DN object slot: {error}"),
                    ));
                }
                let object = Object {
                    retired_next: AtomicU32::new(u32::MAX),
                    deletion: Flags::default(),
                    purge_only: false,
                    id: object_id,
                    framing: framing.expect("at least two sources"),
                    streams: ObjectStreams::new(),
                    sealed: false,
                    packed: None,
                    localflags: AtomicU8::new(0),
                    keyed: keyed.expect("at least two sources"),
                    created,
                };
                let event = self.pending_events.start(
                    object.pending_key(),
                    &object.localflags,
                    APPEND_IN_PROGRESS,
                );
                state
                    .object_table
                    .insert_value(&destination, object)
                    .expect("reserved object slot and hash capacity");
                event
            };
            assert!(event.subscribe(reply, false));

            let destination_stream = StreamName { range: self.mine, stream, created };
            let left_stream =
                StreamName { range: self.mine, stream: left.id, created: left.created };
            let right_stream =
                StreamName { range: self.mine, stream: right.id, created: right.created };
            let mut payload = StructWriter::new();
            for name in [destination_stream, left_stream, right_stream] {
                payload.range_id(name.range);
                payload.stream_id(name.stream);
                payload.time_sec(name.created);
            }
            payload.flag(false);
            payload.flag(false);
            let ask = Req::new(Op::ConcatStreams).structure(payload);
            let dn = Arc::clone(self);
            let destination_name = destination.clone();
            let named = sn.clone();
            let failed_stream = stream;
            if let Err(e) = process.ask(&sn, &ask, move |answer| {
                if answer.status != Status::Ok {
                    return dn.fail_concat(
                        &destination_name,
                        stream,
                        Resp::error(
                            answer.status,
                            format!(
                                "{named} would not concatenate streams: {}",
                                answer.message().unwrap_or_default()
                            ),
                        ),
                    );
                }
                dn.finish_concat_stream(
                    &destination_name,
                    stream,
                    sn_number,
                    extents,
                    records,
                    logical,
                    compressed,
                );
            }) {
                self.fail_concat(
                    &destination,
                    failed_stream,
                    Resp::error(Status::Internal, e.to_string()),
                );
            }
            return;
        }

        let object_id = match self.reserve_object_id() {
            Ok(id) => id,
            Err(e) => return reply.send(Resp::error(Status::Internal, e.to_string())),
        };
        let created = TimeSec::now();
        let answer = {
            let mut state = self.state_write();
            if state.object_table.contains_key(destination.as_str()) {
                state.object_table.cancel_pending(object_id.get());
                return reply.send(Resp::error(
                    Status::BadRequest,
                    format!("{destination} exists already"),
                ));
            }
            if let Err(error) = state.object_table.try_reserve(1) {
                state.object_table.cancel_pending(object_id.get());
                return reply.send(Resp::error(
                    Status::Internal,
                    format!("reserve DN object slot: {error}"),
                ));
            }
            if let Err(error) = self.retain_streams_in(&mut state, &copied) {
                state.object_table.cancel_pending(object_id.get());
                return reply.send(Resp::error(Status::BadRequest, error.to_string()));
            }
            let DNState {
                object_table,
                stream_table,
                object_stream_lists,
                reference_tree_pool,
                ..
            } = &mut *state;
            let object_framing = framing.expect("at least two sources");
            let mut deletion = Flags::default();
            let streams = ObjectStreams::from_ids(
                object_stream_lists,
                reference_tree_pool,
                &mut deletion,
                copied,
                |id| measure_object_stream(id, stream_table, object_framing),
                |id| measure_object_stream_extent_count(id, stream_table),
            )
            .expect("concat sources were checked as sealed DN streams");
            let object = Object {
                retired_next: AtomicU32::new(u32::MAX),
                deletion,
                purge_only: false,
                id: object_id,
                framing: object_framing,
                streams,
                sealed: false,
                packed: None,
                localflags: AtomicU8::new(0),
                keyed: keyed.expect("at least two sources"),
                created,
            };
            object_table
                .insert_value(&destination, object)
                .expect("reserved object slot and hash capacity");
            let object = object_table.get(destination.as_str()).expect("inserted concat object");
            let answer = object
                .args(
                    stream_table,
                    object_stream_lists,
                    reference_tree_pool,
                    self.mine,
                    self.dn,
                    None,
                )
                .map_or_else(
                    || Resp::error(Status::Internal, format!("{destination} has no description")),
                    |args| Resp::from_args(Status::Ok, args).id(0),
                );
            self.objects.fetch_add(1, Ordering::Relaxed);
            answer
        };
        reply.send(answer);
    }

    /// Refresh sealed-stream totals before concat arithmetic. A zero-row SN listing carries
    /// the complete totals without transferring the extent list itself.
    fn refresh_concat(
        self: &Arc<Self>,
        process: &Arc<Process>,
        request: Req,
        reply: Respond,
        refresh: Vec<(String, SnId, StreamName)>,
        at: usize,
        mut known: ConcatTotals,
    ) {
        let Some((object, sn, stream)) = refresh.get(at).cloned() else {
            return self.concat_objects(process, &request, reply, known);
        };
        let mut payload = StructWriter::new();
        common::info::Listing { limit: 0, instances: true, at: vec![(stream, InfoRange::full())] }
            .write_payload(&mut payload);
        let ask = Req::new(Op::ListExtents).structure(payload);
        let dn = Arc::clone(self);
        let identity = format!("SN{sn}");
        let onward = Arc::clone(process);
        let next = Arc::clone(&onward);
        let named = identity.clone();
        let asked = onward.ask(&identity, &ask, move |answer| {
            if answer.status != Status::Ok {
                return reply.send(answer);
            }
            let totals = match ExtentRun::all_of_args(answer.args()) {
                Ok(mut runs) if runs.len() == 1 && runs[0].0.stream == stream.stream => {
                    runs.pop().expect("one run").0.totals
                }
                _ => {
                    return reply.send(Resp::error(
                        Status::Internal,
                        format!("{named} returned no totals for {stream}"),
                    ));
                }
            };
            known.push((object, stream, totals));
            dn.refresh_concat(&next, request, reply, refresh, at + 1, known);
        });
        if let Err(e) = asked {
            logw!("could not reach an SN", "sn {identity},{e}");
        }
    }

    /// Complete an object concat whose two source streams were combined by their SN.
    fn finish_concat_stream(
        &self,
        name: &str,
        stream: StreamId,
        sn: SnId,
        extents: ExtentId,
        records: SRoff,
        logical: SLoff,
        compressed: SCoff,
    ) {
        let (event, answer) = {
            let mut state = self.state_write();
            let DNState {
                object_table,
                stream_table,
                object_stream_lists,
                reference_tree_pool,
                ..
            } = &mut *state;
            let Some(created) = object_table.get(name).map(|object| object.created) else {
                stream_table.cancel_pending(stream.get());
                return;
            };
            stream_table.reclaim();
            stream_table
                .install(Stream {
                    id: stream,
                    deletion: Flags::default(),
                    records,
                    created,
                    logical,
                    compressed,
                    sn,
                    extents,
                    retired_next: AtomicU32::new(u32::MAX),
                })
                .expect("prechecked DN stream slot");
            let object = object_table.get_mut(name).expect("object checked above");
            object
                .add_stream(object_stream_lists, reference_tree_pool, stream_table, stream)
                .expect("concat stream predecessor is sealed");
            let event = self
                .pending_events
                .finish(object.pending_key(), &object.localflags, APPEND_IN_PROGRESS)
                .expect("pending concat event");
            let answer = match object.args(
                stream_table,
                object_stream_lists,
                reference_tree_pool,
                self.mine,
                self.dn,
                None,
            ) {
                Some(args) => Resp::from_args(Status::Ok, args).id(0),
                None => Resp::error(Status::Internal, format!("{name} has no stream")),
            };
            self.objects.fetch_add(1, Ordering::Relaxed);
            (event, answer)
        };
        self.wake(event, answer);
    }

    /// Remove a concat object that could not obtain its final stream and answer all
    /// readers that were parked behind its creation.
    fn fail_concat(&self, name: &str, stream: StreamId, failure: Resp) {
        let event = {
            let mut state = self.state_write();
            state.stream_table.cancel_pending(stream.get());
            match state.object_table.remove(name) {
                Some(mut object) => {
                    let event = self.pending_events.finish(
                        object.pending_key(),
                        &object.localflags,
                        APPEND_IN_PROGRESS,
                    );
                    let mut ids = Vec::with_capacity(
                        object.streams.len(object.deletion, &state.object_stream_lists),
                    );
                    ids.extend(object.stream_ids(
                        &state.stream_table,
                        &state.object_stream_lists,
                        &state.reference_tree_pool,
                    ));
                    self.release_streams_in(&mut state, &ids);
                    let DNState { object_stream_lists, reference_tree_pool, .. } = &mut *state;
                    object.streams.clear(
                        &mut object.deletion,
                        object_stream_lists,
                        reference_tree_pool,
                    );
                    event
                }
                None => None,
            }
        };
        if let Some(event) = event {
            self.wake(event, failure);
        }
    }

    /// `(name, keyed, framing kind, framing width)`, and one stream to go with it.
    fn create_request(&self, process: &Process, request: &Req) -> Resp {
        match request.op() {
            Op::CreateObject => self.create_one(process, request),
            Op::BatchCreate => self.create_many(process, request),
            _ => Resp::error(Status::BadRequest, "not a create request"),
        }
    }

    fn create_request_async(
        self: &Arc<Self>,
        process: &Arc<Process>,
        request: &Req,
        reply: Respond,
    ) {
        match request.op() {
            Op::CreateObject => self.create_one_async(process, request, reply),
            Op::BatchCreate => self.create_many_async(process, request, reply),
            _ => reply.send(Resp::error(Status::BadRequest, "not a create request")),
        }
    }

    fn create_one_async(self: &Arc<Self>, process: &Arc<Process>, request: &Req, reply: Respond) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::CreateObject, "a create-object request") {
                Ok(value) => value,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
        let wanted = match Wanted::read(&mut payload) {
            Ok(wanted) => wanted,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        if let Err(e) = payload.text() {
            return reply.send(Resp::error(Status::BadRequest, e.to_string()));
        }
        let has_expiry = match payload.flag() {
            Ok(value) => value,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        if has_expiry {
            if let Err(e) = payload.number_u64() {
                return reply.send(Resp::error(Status::BadRequest, e.to_string()));
            }
        }
        let flags = match AppendFlags::read(&mut payload) {
            Ok(flags) => flags,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        let append = if payload.remaining() == 0 {
            None
        } else {
            match payload.flag() {
                Ok(true) => match AppendPayloadMetadata::read_from(&mut payload) {
                    Ok(append) => Some(append),
                    Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
                },
                Ok(false) => None,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            }
        };
        let expect = if payload.remaining() == 0 {
            Expecting::whatever()
        } else {
            match payload.flag() {
                Ok(true) => match Expecting::read(&mut payload) {
                    Ok(expect) => expect,
                    Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
                },
                Ok(false) => Expecting::whatever(),
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            }
        };
        if let Err(e) = payload.done() {
            return reply.send(Resp::error(Status::BadRequest, e.to_string()));
        }
        if !rest.is_empty() {
            return reply.send(Resp::error(
                Status::BadRequest,
                "a create-object request has trailing arguments",
            ));
        }
        if let Err(answer) = validate_create_names(std::slice::from_ref(&wanted)) {
            return reply.send(answer);
        }
        if let Some(metadata) = append {
            return self.create_or_append_one(process, wanted, flags, expect, metadata, reply);
        }
        let name = wanted.name.clone();
        self.record_async(
            process,
            vec![wanted],
            flags,
            Box::new(move |dn, _made| match dn.look(&name) {
                Some(args) => Resp::from_args(Status::Ok, args).id(0),
                None => Resp::error(Status::Internal, format!("{name} went missing")),
            }),
            append,
            reply,
        );
    }

    /// An append from FE doubles as name resolution. If the object is present,
    /// append to its current stream; otherwise create the object around this append.
    fn create_or_append_one(
        self: &Arc<Self>,
        process: &Arc<Process>,
        wanted: Wanted,
        flags: AppendFlags,
        expect: Expecting,
        metadata: AppendPayloadMetadata,
        reply: Respond,
    ) {
        if flags.seal() != metadata.seal_after {
            return reply.send(Resp::error(
                Status::BadRequest,
                "create seal flag disagrees with append metadata",
            ));
        }

        enum Target {
            Missing(bool),
            Existing(Described),
            Streamless(Described),
            Wait(Arc<ObjectEvent>),
        }

        let target = {
            let state = self.state_read();
            match state.object_table.get(wanted.name.as_str()) {
                None => Target::Missing(false),
                Some(object)
                    if !object.deletion.readable(false)
                        && flags.overwrite()
                        && object.deletion.soft_deleted() =>
                {
                    if !expect.holds(object.named(self.mine)) {
                        return reply
                            .send(Resp::error(Status::NotFound, "object identity changed"));
                    }
                    Target::Missing(true)
                }
                Some(object) if !object.deletion.readable(false) => {
                    if flags.require_new() {
                        return reply.send(bad(format!("object {} already exists", wanted.name)));
                    }
                    return reply.send(Resp::error(
                        Status::NotFound,
                        format!("object {} is not available for append", wanted.name),
                    ));
                }
                Some(object) if object.append_blocked() => Target::Wait(
                    self.pending_events
                        .get(object.pending_key())
                        .expect("blocked object has a pending event"),
                ),
                Some(object) => {
                    if !expect.holds(object.named(self.mine)) {
                        return reply
                            .send(Resp::error(Status::NotFound, "object identity changed"));
                    }
                    if flags.require_new() {
                        return reply.send(bad(format!("object {} already exists", wanted.name)));
                    }
                    if flags.overwrite() {
                        return reply
                            .send(bad(format!("could not overwrite object {}", wanted.name)));
                    }
                    if object.sealed || object.packed.is_some() {
                        return reply.send(bad("object is sealed"));
                    }
                    if object.framing != wanted.framing {
                        return reply.send(bad(format!(
                            "that object is framed {} because it was made that way, not {}",
                            object.framing, wanted.framing
                        )));
                    }
                    if object.streams.is_empty(object.deletion, &state.object_stream_lists) {
                        Target::Streamless(
                            object
                                .args(
                                    &state.stream_table,
                                    &state.object_stream_lists,
                                    &state.reference_tree_pool,
                                    self.mine,
                                    self.dn,
                                    None,
                                )
                                .and_then(|args| Described::of_args(&args).ok()?.0)
                                .expect("streamless object description"),
                        )
                    } else {
                        let (first_record, stream) = object
                            .streams_from(
                                &state.stream_table,
                                &state.object_stream_lists,
                                &state.reference_tree_pool,
                            )
                            .last()
                            .expect("nonempty streams");
                        Target::Existing(Described {
                            object: object.named(self.mine),
                            dn: self.dn,
                            stream: StreamName {
                                range: self.mine,
                                stream: stream.id,
                                created: stream.created,
                            },
                            sn: stream.sn,
                            keyed: object.keyed,
                            framing: object.framing,
                            first_record,
                            packed: object.packed,
                        })
                    }
                }
            }
        };

        match target {
            Target::Missing(existed) if metadata.payload_len() != 0 => {
                if !existed && (expect.asked() || flags.require_exists()) {
                    return reply.send(Resp::error(
                        Status::NotFound,
                        format!("required object {} does not exist", wanted.name),
                    ));
                }
                self.create_one_after_append(process, wanted, flags, metadata, reply);
            }
            Target::Missing(existed) => {
                if !existed && (expect.asked() || flags.require_exists()) {
                    return reply.send(Resp::error(
                        Status::NotFound,
                        format!("required object {} does not exist", wanted.name),
                    ));
                }
                let name = wanted.name.clone();
                self.record_async(
                    process,
                    vec![wanted],
                    flags,
                    Box::new(move |dn, _made| match dn.look(&name) {
                        Some(args) => Resp::from_args(Status::Ok, args).id(0),
                        None => Resp::error(Status::Internal, format!("{name} went missing")),
                    }),
                    Some(metadata),
                    reply,
                );
            }
            Target::Existing(described) => {
                self.append_existing(process, wanted.name, described, metadata, reply);
            }
            Target::Streamless(described) => {
                self.append_to_streamless(
                    process, wanted, flags, expect, described, metadata, reply,
                );
            }
            Target::Wait(event) => {
                let dn = Arc::clone(self);
                let process = Arc::clone(process);
                self.park_event(
                    event,
                    Respond::new(move |_| {
                        dn.create_or_append_one(&process, wanted, flags, expect, metadata, reply)
                    }),
                    true,
                );
            }
        }
    }

    /// An empty object gets its first stream only when a nonempty append arrives.
    /// The object gate keeps two first appends from publishing competing streams.
    fn append_to_streamless(
        self: &Arc<Self>,
        process: &Arc<Process>,
        wanted: Wanted,
        flags: AppendFlags,
        expect: Expecting,
        described: Described,
        metadata: AppendPayloadMetadata,
        reply: Respond,
    ) {
        if metadata.payload_len() == 0 && !flags.seal() {
            return reply.send(Resp::from_args(Status::Ok, described.args()).id(0));
        }

        enum Gate {
            Started,
            Wait(Arc<ObjectEvent>),
            Retry,
            Error(Resp),
        }
        let gate = {
            let state = self.state_write();
            let Some(object) = state.object_table.get(wanted.name.as_str()) else {
                return reply.send(Resp::error(Status::NotFound, "object disappeared"));
            };
            if object.id != described.object.object || object.created != described.object.created {
                Gate::Retry
            } else if !expect.holds(object.named(self.mine)) {
                Gate::Error(Resp::error(Status::NotFound, "object identity changed"))
            } else if object.sealed {
                Gate::Error(bad("object is sealed"))
            } else if !object.streams.is_empty(object.deletion, &state.object_stream_lists) {
                Gate::Retry
            } else if object.append_blocked() {
                Gate::Wait(
                    self.pending_events
                        .get(object.pending_key())
                        .expect("blocked object has a pending event"),
                )
            } else {
                self.pending_events.start(
                    object.pending_key(),
                    &object.localflags,
                    APPEND_IN_PROGRESS,
                );
                Gate::Started
            }
        };
        match gate {
            Gate::Error(error) => return reply.send(error),
            Gate::Retry => {
                return self.create_or_append_one(process, wanted, flags, expect, metadata, reply);
            }
            Gate::Wait(event) => {
                let dn = Arc::clone(self);
                let process = Arc::clone(process);
                return self.park_event(
                    event,
                    Respond::new(move |_| {
                        dn.create_or_append_one(&process, wanted, flags, expect, metadata, reply)
                    }),
                    true,
                );
            }
            Gate::Started => {}
        }

        let row_base = DnCreateRow {
            name: wanted.name.clone(),
            id: described.object.object,
            keyed: described.keyed,
            framing: described.framing,
            created: described.object.created,
            stream: StreamId::NONE,
            sn: SnId::NONE,
            packed: None,
        };

        if metadata.payload_len() == 0 {
            let action = match dn_action(&DnCreateCmd { rows: vec![row_base], flags, done: None }) {
                Ok(action) => action,
                Err(error) => {
                    let answer = Resp::error(Status::Internal, error.to_string());
                    self.finish_streamless_append(
                        wanted.name.as_str(),
                        described.object,
                        answer.clone(),
                    );
                    return reply.send(answer);
                }
            };
            return self.commit_streamless_append(
                action,
                wanted.name,
                described.object,
                Vec::new(),
                process,
                reply,
            );
        }

        let sn = match process.pick(ServiceKind::Sn) {
            Ok(sn) => sn.to_string(),
            Err(error) => {
                let answer = Resp::error(Status::Internal, error.to_string());
                self.finish_streamless_append(
                    wanted.name.as_str(),
                    described.object,
                    answer.clone(),
                );
                return reply.send(answer);
            }
        };
        let sn_number =
            SnId::new(process.cluster.service(&sn).map(|entry| entry.number()).unwrap_or(0));
        let stream = match self.reserve_stream() {
            Ok(stream) => stream,
            Err(error) => {
                let answer = Resp::error(Status::Internal, error.to_string());
                self.finish_streamless_append(
                    wanted.name.as_str(),
                    described.object,
                    answer.clone(),
                );
                return reply.send(answer);
            }
        };
        let mut row = row_base;
        row.stream = stream;
        row.sn = sn_number;
        let stream_name = StreamName { range: self.mine, stream, created: row.created };
        let intent = AppendIntent {
            stream: stream_name,
            new_stream: true,
            sealed: None,
            framing: metadata.framing,
            pieces: metadata.pieces.clone(),
            seal_after: metadata.seal_after,
            return_metadata: metadata.return_metadata,
            fe: metadata.fe.clone(),
            ticket: metadata.ticket,
        };
        let identity = sn.clone();
        let dn = Arc::clone(self);
        let callback_process = Arc::clone(process);
        let failed_name = wanted.name.clone();
        let failed_reply = reply.clone();
        let finish_append = move |appended: Resp| {
            if appended.status != Status::Ok {
                dn.cancel_stream_ids(&[stream]);
                dn.finish_streamless_append(
                    wanted.name.as_str(),
                    described.object,
                    appended.clone(),
                );
                return reply.send(appended);
            }
            let done = if flags.seal() {
                match appended.args().last().and_then(|arg| {
                    StreamDone::of_args(std::slice::from_ref(arg)).ok().map(|value| value.0)
                }) {
                    Some(done) => Some(done),
                    None => {
                        dn.cancel_stream_ids(&[stream]);
                        let answer = Resp::error(
                            Status::Internal,
                            "self-sealing append returned invalid stream totals",
                        );
                        dn.finish_streamless_append(
                            wanted.name.as_str(),
                            described.object,
                            answer.clone(),
                        );
                        return reply.send(answer);
                    }
                }
            } else {
                None
            };
            let appended_args = appended.into_args();
            let action = match dn_action(&DnCreateCmd { rows: vec![row], flags, done }) {
                Ok(action) => action,
                Err(error) => {
                    dn.cancel_stream_ids(&[stream]);
                    let answer = Resp::error(Status::Internal, error.to_string());
                    dn.finish_streamless_append(
                        wanted.name.as_str(),
                        described.object,
                        answer.clone(),
                    );
                    return reply.send(answer);
                }
            };
            dn.commit_streamless_append(
                action,
                wanted.name,
                described.object,
                appended_args,
                &callback_process,
                reply,
            );
        };
        if self.config.send_append_to_sn {
            if let Err(error) = process.ask(&identity, &intent.request(), finish_append) {
                self.cancel_stream_ids(&[stream]);
                self.finish_streamless_append(
                    failed_name.as_str(),
                    described.object,
                    Resp::error(Status::Internal, error.to_string()),
                );
                failed_reply.send(Resp::error(Status::Internal, error.to_string()));
            }
        } else {
            // Match the existing isolated benchmark path, which only supports a
            // one-record self-sealing append.
            if !flags.seal() || !metadata.seal_after {
                self.cancel_stream_ids(&[stream]);
                let answer = Resp::error(
                    Status::BadRequest,
                    "DN append bypass only supports self-sealing benchmark creates",
                );
                self.finish_streamless_append(
                    failed_name.as_str(),
                    described.object,
                    answer.clone(),
                );
                return failed_reply.send(answer);
            }
            let fixed = StreamDone {
                records: SRoff::new(1),
                totals: Totals {
                    extents: ExtentId::new(1),
                    logical: SLoff::new(1),
                    compressed: SCoff::new(1),
                },
            };
            finish_append(Resp::from_args(Status::Ok, vec![fixed.arg()]).id(0));
        }
    }

    fn commit_streamless_append(
        self: &Arc<Self>,
        action: raft::Action,
        name: String,
        object: ObjectName,
        appended: Vec<Arg>,
        process: &Process,
        reply: Respond,
    ) {
        let workers = process.worker_queue();
        let dn = Arc::clone(self);
        let proposal_dn = Arc::clone(self);
        let error_name = name.clone();
        let queue_dn = Arc::clone(&dn);
        queue_dn.queue_client_async(action, move |proposal| match proposal {
            Ok(index) => {
                let completed_dn = Arc::clone(&proposal_dn);
                proposal_dn.when_applied(index, move |applied| {
                    workers.run(move || {
                        let answer = match applied {
                            Err(error) => Resp::error(Status::Internal, error.to_string()),
                            Ok(()) => {
                                let rejected = completed_dn
                                    .create_rejects
                                    .lock()
                                    .expect("create rejects")
                                    .take(object.object);
                                if let Some(answer) = rejected {
                                    answer
                                } else {
                                    match completed_dn.look(&name) {
                                        Some(mut args) => {
                                            let (described, _) =
                                                Described::of_args(&args).unwrap_or((None, &[]));
                                            if described.is_none_or(|row| row.object != object) {
                                                Resp::error(
                                                    Status::NotFound,
                                                    "object identity changed",
                                                )
                                            } else {
                                                args.extend(appended);
                                                Resp::from_args(Status::Ok, args).id(0)
                                            }
                                        }
                                        None => Resp::error(
                                            Status::Internal,
                                            format!("{error_name} went missing"),
                                        ),
                                    }
                                }
                            }
                        };
                        completed_dn.finish_streamless_append(&name, object, answer.clone());
                        reply.send(answer);
                    });
                });
            }
            Err(error) => {
                let answer = Resp::error(Status::Internal, error.to_string());
                dn.finish_streamless_append(&name, object, answer.clone());
                reply.send(answer);
            }
        });
    }

    fn finish_streamless_append(&self, name: &str, object: ObjectName, answer: Resp) {
        let event = {
            let state = self.state_write();
            state.object_table.get(name).and_then(|held| {
                (held.id == object.object && held.created == object.created).then(|| {
                    self.pending_events.finish(
                        held.pending_key(),
                        &held.localflags,
                        APPEND_IN_PROGRESS,
                    )
                })?
            })
        };
        if let Some(event) = event {
            self.wake(event, answer);
        }
    }

    fn append_existing(
        self: &Arc<Self>,
        process: &Arc<Process>,
        name: String,
        described: Described,
        metadata: AppendPayloadMetadata,
        reply: Respond,
    ) {
        let intent = AppendIntent {
            stream: described.stream,
            new_stream: false,
            sealed: None,
            framing: metadata.framing,
            pieces: metadata.pieces.clone(),
            seal_after: metadata.seal_after,
            return_metadata: metadata.return_metadata,
            fe: metadata.fe.clone(),
            ticket: metadata.ticket,
        };
        let identity = format!("SN{}", described.sn);
        let dn = Arc::clone(self);
        let process = Arc::clone(process);
        let callback_process = Arc::clone(&process);
        let callback_name = name.clone();
        let failed_reply = reply.clone();
        if let Err(error) = process.ask(&identity, &intent.request(), move |appended| {
            if appended.status == Status::Sealed {
                let done = match StreamDone::of_args(appended.args()) {
                    Ok((done, [])) => done,
                    _ => {
                        return reply.send(Resp::error(
                            Status::Internal,
                            "SN sealed a stream without valid totals",
                        ));
                    }
                };
                let mut payload = StructWriter::new();
                payload.text(&name);
                payload.stream_id(described.stream.stream);
                done.write(&mut payload);
                payload.flag(true);
                metadata.write_to(&mut payload);
                let request = Req::new(Op::ExtendObject).structure(payload);
                let dn_for_finish = Arc::clone(&dn);
                let process_for_finish = Arc::clone(&callback_process);
                let finished_metadata = metadata.clone();
                let finished_name = name.clone();
                return dn.extend(
                    &callback_process,
                    &request,
                    Respond::new(move |answer| {
                        dn_for_finish.finish_existing_append(
                            &process_for_finish,
                            answer,
                            finished_name,
                            finished_metadata,
                            reply,
                        )
                    }),
                );
            }
            if appended.status != Status::Ok {
                return reply.send(appended);
            }
            let mut args = described.args();
            args.extend(appended.into_args());
            dn.finish_existing_append(
                &callback_process,
                Resp::from_args(Status::Ok, args).id(0),
                callback_name,
                metadata,
                reply,
            );
        }) {
            logw!("could not reach an SN", "sn {identity},{error}");
            failed_reply.send(Resp::error(Status::Internal, error.to_string()));
        }
    }

    /// Seal metadata is committed only after SN has confirmed the append. A
    /// rollover response already includes the new stream description; a direct
    /// append uses the description captured before it was sent to SN.
    fn finish_existing_append(
        self: &Arc<Self>,
        process: &Arc<Process>,
        answer: Resp,
        name: String,
        metadata: AppendPayloadMetadata,
        reply: Respond,
    ) {
        if answer.status != Status::Ok || !metadata.seal_after {
            return reply.send(answer);
        }
        let (described, rest) = match Described::of_args(answer.args()) {
            Ok((Some(described), rest)) => (described, rest),
            _ => {
                return reply.send(Resp::error(
                    Status::Internal,
                    "a self-sealing append returned no object description",
                ));
            }
        };
        if rest.is_empty() {
            return reply.send(Resp::from_args(Status::Sealed, described.args()).id(0));
        }
        let Some(last) = rest.last() else {
            return reply.send(Resp::error(
                Status::Internal,
                "a self-sealing append returned no stream totals",
            ));
        };
        let done = match StreamDone::of_args(std::slice::from_ref(last)) {
            Ok((done, [])) => done,
            _ => {
                return reply.send(Resp::error(
                    Status::Internal,
                    "a self-sealing append returned invalid stream totals",
                ));
            }
        };
        let cmd = DnSealCmd {
            name,
            object: described.object.object,
            object_created: described.object.created,
            stream: described.stream.stream,
            stream_created: described.stream.created,
            done,
            next: None,
        };
        let checked = cmd.clone();
        let dn = Arc::clone(self);
        let append_args = rest.to_vec();
        self.queue_seal(process, cmd, move |result| {
            if let Err(error) = result {
                return reply.send(Resp::error(Status::Internal, error.to_string()));
            }
            let sealed = dn.seal_answer(&checked);
            if sealed.status != Status::Ok {
                return reply.send(sealed);
            }
            if !metadata.return_metadata {
                return reply.send(Resp::ok());
            }
            let mut args = sealed.into_args();
            args.extend(append_args);
            reply.send(Resp::from_args(Status::Ok, args).id(0));
        });
    }

    /// Reserve the object and stream identities on the way down. SN and EN create
    /// and write the first extent before DN publishes the object through Raft.
    fn create_one_after_append(
        self: &Arc<Self>,
        process: &Arc<Process>,
        wanted: Wanted,
        flags: AppendFlags,
        metadata: AppendPayloadMetadata,
        reply: Respond,
    ) {
        let logical = metadata.logical_len();
        if flags.seal()
            && self.config.common_object_small_append_bytes != 0
            && logical <= u64::from(self.config.common_object_small_append_bytes)
            && metadata.payload_len() <= u64::from(self.config.common_object_small_append_bytes)
        {
            return self.create_packed_object_after_append(process, wanted, flags, metadata, reply);
        }
        if flags.seal() != metadata.seal_after {
            return reply.send(Resp::error(
                Status::BadRequest,
                "create seal flag disagrees with append metadata",
            ));
        }
        let return_metadata = metadata.return_metadata;
        let sn = match process.pick(ServiceKind::Sn) {
            Ok(sn) => sn.to_string(),
            Err(error) => return reply.send(Resp::error(Status::Internal, error.to_string())),
        };
        let sn_number =
            SnId::new(process.cluster.service(&sn).map(|entry| entry.number()).unwrap_or(0));
        let id = match self.reserve_object_id() {
            Ok(id) => id,
            Err(error) => return reply.send(Resp::error(Status::Internal, error.to_string())),
        };
        let stream = match self.reserve_stream() {
            Ok(stream) => stream,
            Err(error) => {
                self.cancel_object_ids(&[id]);
                return reply.send(Resp::error(Status::Internal, error.to_string()));
            }
        };
        let row = DnCreateRow {
            name: wanted.name.clone(),
            id,
            keyed: wanted.keyed,
            framing: wanted.framing,
            created: TimeSec::now(),
            stream,
            sn: sn_number,
            packed: None,
        };
        let stream_name = StreamName { range: self.mine, stream, created: row.created };
        let intent = AppendIntent {
            stream: stream_name,
            new_stream: true,
            sealed: None,
            framing: metadata.framing,
            pieces: metadata.pieces,
            seal_after: metadata.seal_after,
            return_metadata: metadata.return_metadata,
            fe: metadata.fe,
            ticket: metadata.ticket,
        };
        let identity = sn.clone();
        let dn = Arc::clone(self);
        let process = Arc::clone(process);
        let workers = process.worker_queue();
        let failed_reply = reply.clone();
        let reserved = vec![row.clone()];
        let reserved_on_error = reserved.clone();
        let finish_append = move |appended: Resp| {
            if appended.status != Status::Ok {
                dn.cancel_pending_ids(&reserved);
                return reply.send(appended);
            }
            let done = if flags.seal() {
                let Some(last) = appended.args().last() else {
                    dn.cancel_pending_ids(&reserved);
                    return reply.send(Resp::error(
                        Status::Internal,
                        "self-sealing append returned no stream totals",
                    ));
                };
                match StreamDone::of_args(std::slice::from_ref(last)) {
                    Ok((done, [])) => Some(done),
                    _ => {
                        dn.cancel_pending_ids(&reserved);
                        return reply.send(Resp::error(
                            Status::Internal,
                            "self-sealing append returned invalid stream totals",
                        ));
                    }
                }
            } else {
                None
            };
            let action = match dn_action(&DnCreateCmd { rows: reserved.clone(), flags, done }) {
                Ok(action) => action,
                Err(error) => {
                    dn.cancel_pending_ids(&reserved);
                    return reply.send(Resp::error(Status::Internal, error.to_string()));
                }
            };
            let applied_dn = Arc::clone(&dn);
            let appended_args = appended.into_args();
            let name = wanted.name.clone();
            dn.queue_client_async(action, move |proposal| match proposal {
                Ok(index) => {
                    let dn = Arc::clone(&applied_dn);
                    let completed_dn = Arc::clone(&dn);
                    dn.when_applied(index, move |applied| {
                        workers.run(move || match applied {
                            Err(error) => {
                                completed_dn.cancel_pending_ids(&reserved);
                                logw!("DN create action did not finish", "error {error}");
                                reply.send(Resp::error(Status::Internal, error.to_string()));
                            }
                            Ok(()) => {
                                if let Some(answer) = completed_dn
                                    .create_rejects
                                    .lock()
                                    .expect("create rejects")
                                    .take(id)
                                {
                                    completed_dn.cancel_pending_ids(&reserved);
                                    return reply.send(answer);
                                }
                                let made = match completed_dn
                                    .create_targets(std::slice::from_ref(&wanted), &reserved)
                                {
                                    Ok((_, made)) => made,
                                    Err(error) => {
                                        return reply.send(Resp::error(
                                            Status::Internal,
                                            error.to_string(),
                                        ));
                                    }
                                };
                                if made != 1 {
                                    completed_dn.cancel_pending_ids(&reserved);
                                    return reply.send(Resp::error(
                                        Status::BadRequest,
                                        format!("object {name} already exists"),
                                    ));
                                }
                                if flags.seal() && !return_metadata {
                                    return reply.send(Resp::ok());
                                }
                                let Some(mut args) = completed_dn.look(&name) else {
                                    return reply.send(Resp::error(
                                        Status::Internal,
                                        format!("{name} went missing after create"),
                                    ));
                                };
                                args.extend(appended_args);
                                reply.send(Resp::from_args(Status::Ok, args).id(0));
                            }
                        });
                    });
                }
                Err(error) => {
                    applied_dn.cancel_pending_ids(&reserved);
                    workers
                        .run(move || reply.send(Resp::error(Status::Internal, error.to_string())));
                }
            });
        };
        if self.config.send_append_to_sn {
            if let Err(error) = process.ask(&identity, &intent.request(), finish_append) {
                self.cancel_pending_ids(&reserved_on_error);
                failed_reply.send(Resp::error(Status::Internal, error.to_string()));
            }
        } else {
            // Temporary isolation path for the one-append, self-sealing benchmark.
            // It deliberately returns fixed metadata and does not contact SN, so
            // DN still performs its reservation, Raft action, and response work.
            if !flags.seal() || !metadata.seal_after {
                self.cancel_pending_ids(&reserved_on_error);
                return failed_reply.send(Resp::error(
                    Status::BadRequest,
                    "DN append bypass only supports self-sealing benchmark creates",
                ));
            }
            let fixed = StreamDone {
                records: SRoff::new(1),
                totals: Totals {
                    extents: ExtentId::new(1),
                    logical: SLoff::new(1),
                    compressed: SCoff::new(1),
                },
            };
            finish_append(Resp::from_args(Status::Ok, vec![fixed.arg()]).id(0));
        }
    }

    /// Create a sealed object as a slice of the shared open stream. The EN receipt
    /// supplies the exact extent-local logical and record offsets for ObjectInfo and
    /// read routing; the backing stream itself remains open for later small objects.
    fn create_packed_object_after_append(
        self: &Arc<Self>,
        process: &Arc<Process>,
        wanted: Wanted,
        flags: AppendFlags,
        metadata: AppendPayloadMetadata,
        reply: Respond,
    ) {
        let return_metadata = metadata.return_metadata;
        let append_bytes = metadata.logical_len();
        let (common, new_stream, seal_after) =
            match self.common_stream_for_append(process, append_bytes) {
                Ok(common) => common,
                Err(error) => return reply.send(Resp::error(Status::Internal, error.to_string())),
            };
        let id = match self.reserve_object_id() {
            Ok(id) => id,
            Err(error) => {
                if new_stream {
                    self.clear_common_stream(common.name);
                    self.cancel_stream_ids(&[common.name.stream]);
                }
                return reply.send(Resp::error(Status::Internal, error.to_string()));
            }
        };
        let row = DnCreateRow {
            name: wanted.name.clone(),
            id,
            keyed: wanted.keyed,
            framing: wanted.framing,
            created: common.name.created,
            stream: common.name.stream,
            sn: common.sn,
            packed: None,
        };
        let mut intent_metadata = metadata.clone();
        // The caller seals the small object. SN and EN must leave the common
        // backing stream and extent open for the next packed object, unless this
        // append reaches the configured common-object size limit.
        intent_metadata.seal_after = seal_after;
        intent_metadata.return_metadata = true;
        let intent = AppendIntent {
            stream: common.name,
            new_stream,
            sealed: None,
            framing: intent_metadata.framing,
            pieces: intent_metadata.pieces.clone(),
            seal_after,
            return_metadata: true,
            fe: intent_metadata.fe.clone(),
            ticket: intent_metadata.ticket,
        };
        let identity = format!("SN{}", common.sn);
        let dn = Arc::clone(self);
        let callback_process = Arc::clone(process);
        let workers = callback_process.worker_queue();
        let failed_reply = reply.clone();
        let reserved = vec![row.clone()];
        let reserved_on_error = reserved.clone();
        let metadata_for_retry = metadata.clone();
        let wanted_for_retry = wanted.clone();
        let flags_for_retry = flags;
        let retry_reply = reply.clone();
        let finish_append = move |appended: Resp| {
            if appended.status == Status::Sealed {
                let done = match StreamDone::of_args(appended.args()) {
                    Ok((done, [])) => done,
                    _ => {
                        dn.cancel_pending_ids(&reserved);
                        return reply.send(Resp::error(
                            Status::Internal,
                            "SN sealed a packed stream without valid totals",
                        ));
                    }
                };
                let cmd = DnStreamDoneCmd { stream: common.name, sn: common.sn, done };
                let completed_dn = Arc::clone(&dn);
                let retry_process = Arc::clone(&callback_process);
                return dn.queue_stream_done(&callback_process, cmd.clone(), move |result| {
                    if let Err(error) = result.and_then(|()| completed_dn.stream_done_answer(&cmd))
                    {
                        completed_dn.cancel_pending_ids(&reserved);
                        return retry_reply.send(Resp::error(Status::Internal, error.to_string()));
                    }
                    completed_dn.clear_common_stream(common.name);
                    completed_dn.cancel_pending_ids(&reserved);
                    completed_dn.create_packed_object_after_append(
                        &retry_process,
                        wanted_for_retry,
                        flags_for_retry,
                        metadata_for_retry,
                        retry_reply,
                    );
                });
            }
            if appended.status != Status::Ok {
                dn.cancel_pending_ids(&reserved);
                dn.clear_common_stream(common.name);
                if new_stream {
                    dn.cancel_stream_ids(&[common.name.stream]);
                }
                return reply.send(appended);
            }
            let (packed, done) =
                match packed_slice_of_append(appended.args(), &metadata, seal_after) {
                    Ok(packed) => packed,
                    Err(error) => {
                        dn.cancel_pending_ids(&reserved);
                        if new_stream {
                            dn.clear_common_stream(common.name);
                            dn.cancel_stream_ids(&[common.name.stream]);
                        }
                        return reply.send(Resp::error(Status::Internal, error.to_string()));
                    }
                };
            if !seal_after {
                match appended.args().first().and_then(|arg| CommonExtentRoute::of_arg(arg).ok()) {
                    Some(route) => dn.remember_common_route(common.name, route),
                    None => {
                        dn.cancel_pending_ids(&reserved);
                        return reply.send(Resp::error(
                            Status::Internal,
                            "SN append returned an invalid packed-object route",
                        ));
                    }
                }
            }
            let mut row = row;
            row.packed = Some(packed);
            let rows = vec![row];
            let action = match dn_action(&DnCreateCmd { rows: rows.clone(), flags, done }) {
                Ok(action) => action,
                Err(error) => {
                    dn.cancel_pending_ids(&rows);
                    return reply.send(Resp::error(Status::Internal, error.to_string()));
                }
            };
            let applied_dn = Arc::clone(&dn);
            let mut appended_args = appended.into_args();
            if done.is_some() {
                appended_args.pop();
            }
            let name = wanted.name.clone();
            let queued_dn = Arc::clone(&dn);
            queued_dn.queue_client_async(action, move |proposal| match proposal {
                Ok(index) => {
                    let completed_dn = Arc::clone(&applied_dn);
                    dn.when_applied(index, move |applied| {
                        workers.run(move || match applied {
                            Err(error) => {
                                completed_dn.cancel_pending_ids(&rows);
                                logw!(
                                    "DN packed object create action did not finish",
                                    "error {error}"
                                );
                                reply.send(Resp::error(Status::Internal, error.to_string()));
                            }
                            Ok(()) => {
                                if done.is_some() {
                                    completed_dn.clear_common_stream(common.name);
                                }
                                if let Some(answer) = completed_dn
                                    .create_rejects
                                    .lock()
                                    .expect("create rejects")
                                    .take(id)
                                {
                                    completed_dn.cancel_pending_ids(&rows);
                                    return reply.send(answer);
                                }
                                let made = match completed_dn
                                    .create_targets(std::slice::from_ref(&wanted), &rows)
                                {
                                    Ok((_, made)) => made,
                                    Err(error) => {
                                        return reply.send(Resp::error(
                                            Status::Internal,
                                            error.to_string(),
                                        ));
                                    }
                                };
                                if made != 1 {
                                    completed_dn.cancel_pending_ids(&rows);
                                    return reply.send(Resp::error(
                                        Status::BadRequest,
                                        format!("object {name} already exists"),
                                    ));
                                }
                                if !return_metadata {
                                    return reply.send(Resp::ok());
                                }
                                let Some(mut args) = completed_dn.look(&name) else {
                                    return reply.send(Resp::error(
                                        Status::Internal,
                                        format!("{name} went missing after packed create"),
                                    ));
                                };
                                args.extend(appended_args);
                                reply.send(Resp::from_args(Status::Ok, args).id(0));
                            }
                        });
                    });
                }
                Err(error) => {
                    applied_dn.cancel_pending_ids(&rows);
                    workers
                        .run(move || reply.send(Resp::error(Status::Internal, error.to_string())));
                }
            });
        };
        // The first append must establish the extent at SN. Once that response
        // supplies a route, subsequent small objects can send their payload ticket
        // straight to the primary EN. A common-stream seal still goes through SN.
        let direct_route = if seal_after || common.sealed.is_some() { None } else { common.route };
        if let Some(route) = direct_route {
            let request = match packed_append_from_fe(common, route, &intent) {
                Ok(request) => request,
                Err(error) => {
                    self.cancel_pending_ids(&reserved_on_error);
                    return failed_reply.send(Resp::error(Status::BadRequest, error.to_string()));
                }
            };
            let en_identity = format!("EN{}", route.primary.0);
            let dn = Arc::clone(self);
            let onward = Arc::clone(process);
            let direct_intent = intent.clone();
            let seal_error_dn = Arc::clone(self);
            let seal_error_ids = reserved_on_error.clone();
            let seal_error_reply = failed_reply.clone();
            let en_error_ids = reserved_on_error.clone();
            let en_error_reply = failed_reply.clone();
            let asked = process.ask(&en_identity, &request, move |answer| match answer.status {
                Status::Ok => {
                    let mut args = vec![route.arg()];
                    args.extend(answer.into_args());
                    finish_append(Resp::from_args(Status::Ok, args).id(0));
                }
                Status::Sealed => {
                    let filled = match Filled::of_args(answer.args()) {
                        Ok((filled, [])) => filled,
                        _ => {
                            seal_error_dn.cancel_pending_ids(&seal_error_ids);
                            return seal_error_reply.send(Resp::error(
                                Status::Internal,
                                "EN sealed a packed extent without valid totals",
                            ));
                        }
                    };
                    dn.remember_common_seal(common.name, route, filled);
                    let retry =
                        AppendIntent { sealed: Some((route.extent, filled)), ..direct_intent };
                    let sn_identity = format!("SN{}", common.sn);
                    let retry_dn = Arc::clone(&dn);
                    let retry_ids = reserved_on_error.clone();
                    let retry_reply_on_error = failed_reply.clone();
                    if let Err(error) = onward.ask(&sn_identity, &retry.request(), finish_append) {
                        retry_dn.cancel_pending_ids(&retry_ids);
                        retry_reply_on_error.send(Resp::error(Status::Internal, error.to_string()));
                    }
                }
                _ => finish_append(answer),
            });
            if let Err(error) = asked {
                self.cancel_pending_ids(&en_error_ids);
                en_error_reply.send(Resp::error(Status::Internal, error.to_string()));
            }
        } else {
            let mut intent = intent;
            intent.sealed = common.sealed;
            if let Err(error) = process.ask(&identity, &intent.request(), finish_append) {
                self.cancel_pending_ids(&reserved_on_error);
                if new_stream {
                    self.clear_common_stream(common.name);
                    self.cancel_stream_ids(&[common.name.stream]);
                }
                failed_reply.send(Resp::error(Status::Internal, error.to_string()));
            }
        }
    }

    fn create_many_async(self: &Arc<Self>, process: &Arc<Process>, request: &Req, reply: Respond) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::BatchCreate, "a batch-create request") {
                Ok(value) => value,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
        let count = match payload.number_u64() {
            Ok(count) => count as usize,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        let mut wanted = match payload.checked_vec(count) {
            Ok(wanted) => wanted,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        for _ in 0..count {
            match Wanted::read(&mut payload) {
                Ok(one) => wanted.push(one),
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            }
        }
        let flags = match AppendFlags::read(&mut payload) {
            Ok(flags) => flags,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        if let Err(e) = payload.done() {
            return reply.send(Resp::error(Status::BadRequest, e.to_string()));
        }
        if !rest.is_empty() {
            return reply.send(Resp::error(
                Status::BadRequest,
                "a batch-create request has trailing arguments",
            ));
        }
        if let Err(answer) = validate_create_names(&wanted) {
            return reply.send(answer);
        }
        self.record_async(
            process,
            wanted,
            flags,
            Box::new(|_, made| Resp::number(Status::Ok, made)),
            None,
            reply,
        );
    }

    fn record_async(
        self: &Arc<Self>,
        process: &Arc<Process>,
        wanted: Vec<Wanted>,
        flags: AppendFlags,
        say: Box<dyn FnOnce(&DN, u64) -> Resp + Send>,
        append: Option<AppendPayloadMetadata>,
        reply: Respond,
    ) {
        if wanted.is_empty() {
            return reply.send(say(self, 0));
        }
        let created = TimeSec::now();
        let objects = match self.reserve_object_ids(wanted.len()) {
            Ok(ids) => ids,
            Err(error) => return reply.send(Resp::error(Status::Internal, error.to_string())),
        };
        let rows: Vec<_> = wanted
            .iter()
            .zip(objects)
            .map(|(one, id)| DnCreateRow {
                name: one.name.clone(),
                id,
                keyed: one.keyed,
                framing: one.framing,
                created,
                stream: StreamId::NONE,
                sn: SnId::NONE,
                packed: None,
            })
            .collect();
        if append.as_ref().is_some_and(|metadata| metadata.payload_len() != 0) {
            self.cancel_pending_ids(&rows);
            return reply.send(Resp::error(
                Status::BadRequest,
                "nonempty object creates must append before DN creation",
            ));
        }
        if append.as_ref().is_some_and(|metadata| metadata.seal_after != flags.seal()) {
            self.cancel_pending_ids(&rows);
            return reply.send(Resp::error(
                Status::BadRequest,
                "create seal flag disagrees with append metadata",
            ));
        }
        // Empty objects have no stream. The seal bit belongs to the object row.
        let first_object = rows[0].id;
        let reserved_rows = rows.clone();
        let process = Arc::clone(process);
        let workers = process.worker_queue();
        let action =
            match dn_action(&DnCreateCmd { rows: reserved_rows.clone(), flags, done: None }) {
                Ok(action) => action,
                Err(error) => {
                    self.cancel_pending_ids(&reserved_rows);
                    return reply.send(Resp::error(Status::Internal, error.to_string()));
                }
            };
        let queue_dn = Arc::clone(self);
        let proposal_dn = Arc::clone(self);
        queue_dn.queue_client_async(action, move |proposal| match proposal {
            Ok(index) => {
                let applied_dn = Arc::clone(&proposal_dn);
                proposal_dn.when_applied(index, move |applied| {
                    workers.run(move || match applied {
                        Err(error) => {
                            applied_dn.cancel_pending_ids(&reserved_rows);
                            logw!("DN create action did not finish", "error {error}");
                            reply.send(Resp::error(Status::Internal, error.to_string()));
                        }
                        Ok(()) => {
                            if let Some(answer) = applied_dn
                                .create_rejects
                                .lock()
                                .expect("create rejects")
                                .take(first_object)
                            {
                                applied_dn.cancel_pending_ids(&reserved_rows);
                                return reply.send(answer);
                            }
                            let (_, made) = match applied_dn.create_targets(&wanted, &rows) {
                                Ok(targets) => targets,
                                Err(error) => {
                                    return reply
                                        .send(Resp::error(Status::Internal, error.to_string()));
                                }
                            };
                            reply.send(say(&applied_dn, made));
                        }
                    });
                });
            }
            Err(error) => {
                proposal_dn.cancel_pending_ids(&reserved_rows);
                workers.run(move || reply.send(Resp::error(Status::Internal, error.to_string())))
            }
        });
    }

    fn create_one(&self, process: &Process, request: &Req) -> Resp {
        // Only the first few arguments are the object; a create may carry more —
        // media class, an expiry — that nothing here reads yet.
        let (mut payload, rest) =
            match structure(&request.args(), Op::CreateObject, "a create-object request") {
                Ok(value) => value,
                Err(e) => {
                    return Resp::error(Status::BadRequest, e.to_string());
                }
            };
        let wanted = match Wanted::read(&mut payload) {
            Ok(wanted) => wanted,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        // These fields are currently accepted for the CLI's create options but are not
        // interpreted by the DN yet. Keep them inside the command payload so the parser
        // still validates the complete value.
        if let Err(e) = payload.text() {
            return Resp::error(Status::BadRequest, e.to_string());
        }
        let has_expiry = match payload.flag() {
            Ok(has_expiry) => has_expiry,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        if has_expiry {
            if let Err(e) = payload.number_u64() {
                return Resp::error(Status::BadRequest, e.to_string());
            }
        }
        let flags = match AppendFlags::read(&mut payload) {
            Ok(flags) => flags,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        if let Err(e) = payload.done() {
            return Resp::error(Status::BadRequest, e.to_string());
        }
        if !rest.is_empty() {
            return Resp::error(
                Status::BadRequest,
                "a create-object request has trailing arguments",
            );
        }
        if let Err(answer) = validate_create_names(std::slice::from_ref(&wanted)) {
            return answer;
        }
        let name = wanted.name.clone();
        self.record(process, vec![wanted], flags, move |dn, _made| {
            // The object it just made, in the same shape object-info answers, so an
            // append that had to create one needs no second lookup to go on with. An
            // accepted name collision returns the existing row here as well.
            match dn.look(&name) {
                Some(args) => Resp::from_args(Status::Ok, args).id(0),
                None => Resp::error(Status::Internal, format!("{name} went missing")),
            }
        })
    }

    /// A run of `(name, keyed)` pairs, which costs one stream request and one
    /// answer however many objects it holds.
    fn create_many(&self, process: &Process, request: &Req) -> Resp {
        let (mut payload, rest) =
            match structure(&request.args(), Op::BatchCreate, "a batch-create request") {
                Ok(value) => value,
                Err(e) => {
                    return Resp::error(Status::BadRequest, e.to_string());
                }
            };
        let count = match payload.number_u64() {
            Ok(count) => count as usize,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let mut wanted = match payload.checked_vec(count) {
            Ok(wanted) => wanted,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        for _ in 0..count {
            match Wanted::read(&mut payload) {
                Ok(one) => wanted.push(one),
                Err(e) => {
                    return Resp::error(Status::BadRequest, e.to_string());
                }
            }
        }
        let flags = match AppendFlags::read(&mut payload) {
            Ok(flags) => flags,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        if let Err(e) = payload.done() {
            return Resp::error(Status::BadRequest, e.to_string());
        }
        if !rest.is_empty() {
            return Resp::error(
                Status::BadRequest,
                "a batch-create request has trailing arguments",
            );
        }
        if let Err(answer) = validate_create_names(&wanted) {
            return answer;
        }
        self.record(process, wanted, flags, |_, made| Resp::number(Status::Ok, made))
    }

    /// Create empty objects directly in DN metadata without allocating streams.
    fn record(
        &self,
        _process: &Process,
        wanted: Vec<Wanted>,
        flags: AppendFlags,
        say: impl FnOnce(&DN, u64) -> Resp,
    ) -> Resp {
        if wanted.is_empty() {
            return say(self, 0);
        }
        let created = TimeSec::now();
        let objects = match self.reserve_object_ids(wanted.len()) {
            Ok(ids) => ids,
            Err(error) => return Resp::error(Status::Internal, error.to_string()),
        };
        let rows: Vec<_> = wanted
            .iter()
            .zip(objects)
            .map(|(one, id)| DnCreateRow {
                name: one.name.clone(),
                id,
                keyed: one.keyed,
                framing: one.framing,
                created,
                stream: StreamId::NONE,
                sn: SnId::NONE,
                packed: None,
            })
            .collect();
        let first_object = rows[0].id;
        let action = match dn_action(&DnCreateCmd { rows: rows.clone(), flags, done: None }) {
            Ok(action) => action,
            Err(error) => {
                self.cancel_pending_ids(&rows);
                return Resp::error(Status::Internal, error.to_string());
            }
        };
        let ticket = match self.queue_client(action) {
            Ok(ticket) => ticket,
            Err(error) => {
                self.cancel_pending_ids(&rows);
                return Resp::error(Status::Internal, error.to_string());
            }
        };
        let index = match ticket.wait() {
            Ok(index) => index,
            Err(error) => {
                self.cancel_pending_ids(&rows);
                return Resp::error(Status::Internal, error.to_string());
            }
        };
        if let Err(error) = self.wait_applied(index) {
            self.cancel_pending_ids(&rows);
            logw!("DN create action did not finish", "error {error}");
            return Resp::error(Status::Internal, error.to_string());
        }
        if let Some(answer) = self.create_rejects.lock().expect("create rejects").take(first_object)
        {
            self.cancel_pending_ids(&rows);
            return answer;
        }

        // Read the rows actually applied: accepted collisions reuse the existing
        // object's streams, while new names use the rows from this command.
        let (_, made) = match self.create_targets(&wanted, &rows) {
            Ok(targets) => targets,
            Err(error) => return Resp::error(Status::Internal, error.to_string()),
        };
        say(self, made)
    }

    fn create_targets(
        &self,
        wanted: &[Wanted],
        planned: &[DnCreateRow],
    ) -> common::Result<(HashMap<SnId, Vec<StreamName>>, u64)> {
        let state = self.state_read();
        let planned: HashMap<_, _> =
            planned.iter().map(|row| (row.name.as_str(), row.id)).collect();
        let mut by_sn = HashMap::<SnId, Vec<StreamName>>::new();
        let mut made = 0;
        for one in wanted {
            let object = state
                .object_table
                .get(one.name.as_str())
                .ok_or_else(|| common::Error::new(format!("{} vanished after create", one.name)))?;
            if planned.get(one.name.as_str()) == Some(&object.id) {
                made += 1;
            }
            if object.deletion.soft_deleted() || object.deletion.deleted() {
                continue;
            }
            for id in object.stream_ids(
                &state.stream_table,
                &state.object_stream_lists,
                &state.reference_tree_pool,
            ) {
                let stream = state
                    .stream_table
                    .get(id.get() as usize)
                    .filter(|stream| stream.id == id)
                    .ok_or_else(|| common::Error::new(format!("stream {id} is missing in DN")))?;
                by_sn.entry(stream.sn).or_default().push(StreamName {
                    range: self.mine,
                    stream: stream.id,
                    created: stream.created,
                });
            }
        }
        Ok((by_sn, made))
    }

    /// `(name, sealed stream, totals)`: that stream is full, so give the object
    /// another one carrying on from where it stopped.
    ///
    /// **One request does the work.** Several appends find the stream full at once,
    /// so the first to arrive asks an SN and the rest park behind it — and because
    /// asking an SN is a round trip, they park rather than hold a worker.
    fn extend(self: &Arc<Self>, process: &Arc<Process>, request: &Req, reply: Respond) {
        let (name, sealed, done, append) = match extension(request) {
            Ok(extension) => extension,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };

        // A request that finds an extension in flight can subscribe to its object event
        // without the global write lock. Replaying a fired event closes the handoff race.
        let pending = {
            let state = self.state_read();
            match state.object_table.get(name.as_str()) {
                None => Some(Err(Resp::error(Status::NotFound, format!("no object {name}")))),
                Some(object) if !object.deletion.readable(false) => {
                    Some(Err(bad("object is deleted")))
                }
                Some(object) if object.append_blocked() => Some(Ok(self
                    .pending_events
                    .get(object.pending_key())
                    .expect("pending object has an event"))),
                _ => None,
            }
        };
        if let Some(pending) = pending {
            match pending {
                Ok(event) => self.park_event(event, reply, true),
                Err(answer) => reply.send(answer),
            }
            return;
        }

        // Recheck while mutating: a different request may have started an extension
        // after the shared-lock lookup above.
        let mut carry = Some(reply);
        let mut pending_event = None;
        let next = {
            let mut state = self.state_write();
            let DNState {
                object_table,
                stream_table,
                object_stream_lists,
                reference_tree_pool,
                ..
            } = &mut *state;
            match object_table.get_mut(name.as_str()) {
                None => Next::Say(Resp::error(Status::NotFound, format!("no object {name}"))),
                Some(object) if !object.deletion.readable(false) => {
                    Next::Say(bad("object is deleted"))
                }
                Some(object) => {
                    let ours = object
                        .last(stream_table, object_stream_lists, reference_tree_pool)
                        .is_some_and(|(_, last)| last.id == sealed);
                    if object.append_blocked() {
                        pending_event = Some(
                            self.pending_events
                                .get(object.pending_key())
                                .expect("pending object has an event"),
                        );
                        Next::Wait
                    } else if ours
                        && object.streams.len(object.deletion, object_stream_lists)
                            >= self.config.max_streams_per_object as usize
                    {
                        Next::Say(Resp::error(
                            Status::BadRequest,
                            format!(
                                "append would exceed the configured stream-reference limit of {}",
                                self.config.max_streams_per_object
                            ),
                        ))
                    } else if ours {
                        let last = &stream_table[sealed.get() as usize];
                        let at = object
                            .last(stream_table, object_stream_lists, reference_tree_pool)
                            .expect("tail stream")
                            .0;
                        let first_record = at.plus(ORoff::from_stream(done.records));
                        if !first_record
                            .as_ref()
                            .is_ok_and(|first| first.number() < OPEN_STREAM_RECORD_LIMIT)
                        {
                            Next::Say(Resp::error(
                                Status::BadRequest,
                                "append would exceed the object record limit",
                            ))
                        } else {
                            self.pending_events.start(
                                object.pending_key(),
                                &object.localflags,
                                APPEND_IN_PROGRESS,
                            );
                            Next::Ours(object.named(self.mine), last.created)
                        }
                    } else {
                        // Somebody else extended past it already, so whatever is last
                        // now is the answer.
                        match object.args(
                            stream_table,
                            object_stream_lists,
                            reference_tree_pool,
                            self.mine,
                            self.dn,
                            None,
                        ) {
                            Some(args) => Next::Say(Resp::from_args(Status::Ok, args).id(0)),
                            None => Next::Say(Resp::error(
                                Status::Internal,
                                format!("{name} has no stream"),
                            )),
                        }
                    }
                }
            }
        };

        if let Some(event) = pending_event {
            self.park_event(event, carry.take().expect("a reply"), true);
            return;
        }

        match (next, carry) {
            (Next::Wait, _) => unreachable!("pending event was handled above"),
            (Next::Say(answer), Some(reply)) => reply.send(answer),
            (Next::Ours(object, stream_created), Some(reply)) => self.next_stream_for(
                process,
                name,
                object,
                sealed,
                stream_created,
                done,
                append,
                reply,
            ),
            (_, None) => {}
        }
    }

    /// Seal the old stream and declare the new one in Raft, then ask its SN.
    fn next_stream_for(
        self: &Arc<Self>,
        process: &Arc<Process>,
        name: String,
        object: ObjectName,
        sealed: StreamId,
        stream_created: TimeSec,
        done: StreamDone,
        append: Option<AppendPayloadMetadata>,
        reply: Respond,
    ) {
        if append.as_ref().is_some_and(|metadata| metadata.payload_len() != 0) {
            return self.next_stream_after_append(
                process,
                name,
                object,
                sealed,
                stream_created,
                done,
                append.expect("nonempty append metadata"),
                reply,
            );
        }
        let created = TimeSec::now();
        let stream = match self.reserve_stream() {
            Ok(id) => id,
            Err(e) => {
                return reply.send(self.gave_up(&name, object, Status::Internal, e.to_string()));
            }
        };
        let sn = match process.pick(ServiceKind::Sn) {
            Ok(sn) => sn.to_string(),
            Err(e) => {
                self.cancel_stream_ids(&[stream]);
                return reply.send(self.gave_up(&name, object, Status::Internal, e.to_string()));
            }
        };
        let sn_number =
            SnId::new(process.cluster.service(&sn).map(|entry| entry.number()).unwrap_or(0));
        let stream_name = StreamName { range: self.mine, stream, created };
        let cmd = DnSealCmd {
            name: name.clone(),
            object: object.object,
            object_created: object.created,
            stream: sealed,
            stream_created,
            done,
            next: Some(DnNext { stream, sn: sn_number, created }),
        };
        let dn = Arc::clone(self);
        let onward = Arc::clone(process);
        let checked = cmd.clone();
        self.queue_seal(process, cmd, move |result| {
            if let Err(error) = result {
                dn.cancel_stream_ids(&[stream]);
                return reply.send(dn.gave_up(&name, object, Status::Internal, error.to_string()));
            }
            if dn.seal_answer(&checked).status != Status::Ok {
                dn.cancel_stream_ids(&[stream]);
                return reply.send(dn.gave_up(
                    &name,
                    object,
                    Status::BadRequest,
                    "rollover was not applied".into(),
                ));
            }
            let ask = create_streams(std::slice::from_ref(&stream_name));
            let named = sn.clone();
            let request_target = sn.clone();
            let named_for_callback = sn.clone();
            let failed_dn = Arc::clone(&dn);
            let failed_name = name.clone();
            let failed_name_for_error = failed_name.clone();
            let failed_name_for_outer_error = failed_name.clone();
            let failed_reply = reply.clone();
            let request_process = Arc::clone(&onward);
            let callback_process = Arc::clone(&onward);
            let asked = request_process.ask(&request_target, &ask, move |answer| {
                if answer.status != Status::Ok {
                    let why = format!("{named} would not make a stream");
                    let failed = dn.gave_up(&name, object, answer.status, why);
                    return reply.send(failed);
                }
                if let Some(metadata) = append {
                    let intent = AppendIntent {
                        stream: stream_name,
                        new_stream: false,
                        sealed: None,
                        framing: metadata.framing,
                        pieces: metadata.pieces,
                        seal_after: metadata.seal_after,
                        return_metadata: metadata.return_metadata,
                        fe: metadata.fe,
                        ticket: metadata.ticket,
                    };
                    let named_sn = named_for_callback.clone();
                    let append_reply = reply.clone();
                    let append_dn = Arc::clone(&dn);
                    let append_name = name.clone();
                    if let Err(error) = callback_process.ask(
                        &named_for_callback,
                        &intent.request(),
                        move |result| {
                            let (event, object_answer) =
                                append_dn.finish_append_gate(&append_name, object);
                            if let Some(event) = event {
                                append_dn.wake(event, object_answer.clone());
                            }
                            if result.status != Status::Ok {
                                return append_reply.send(result);
                            }
                            let mut args = object_answer.args().to_vec();
                            args.extend(result.args().iter().cloned());
                            append_reply.send(Resp::from_args(Status::Ok, args).id(0));
                        },
                    ) {
                        logw!("could not reach an SN", "sn {named_sn},{error}");
                        let (event, answer) = dn.finish_append_gate(&failed_name, object);
                        if let Some(event) = event {
                            dn.wake(event, answer);
                        }
                        reply.send(dn.gave_up(
                            &failed_name_for_error,
                            object,
                            Status::Internal,
                            error.to_string(),
                        ));
                    }
                } else {
                    let (event, answer) = dn.finish_append_gate(&name, object);
                    if let Some(event) = event {
                        dn.wake(event, answer.clone());
                    }
                    reply.send(answer);
                }
            });
            if let Err(e) = asked {
                logw!("could not reach an SN", "sn {sn},{e}");
                failed_reply.send(failed_dn.gave_up(
                    &failed_name_for_outer_error,
                    object,
                    Status::Internal,
                    e.to_string(),
                ));
            }
        });
    }

    /// Reserve a successor stream, finish its first append through SN/EN, and only
    /// then seal the old DN stream and publish the successor in one Raft action.
    fn next_stream_after_append(
        self: &Arc<Self>,
        process: &Arc<Process>,
        name: String,
        object: ObjectName,
        sealed: StreamId,
        stream_created: TimeSec,
        done: StreamDone,
        metadata: AppendPayloadMetadata,
        reply: Respond,
    ) {
        let stream = match self.reserve_stream() {
            Ok(id) => id,
            Err(error) => {
                return reply.send(self.gave_up(
                    &name,
                    object,
                    Status::Internal,
                    error.to_string(),
                ));
            }
        };
        let sn = match process.pick(ServiceKind::Sn) {
            Ok(sn) => sn.to_string(),
            Err(error) => {
                self.cancel_stream_ids(&[stream]);
                return reply.send(self.gave_up(
                    &name,
                    object,
                    Status::Internal,
                    error.to_string(),
                ));
            }
        };
        let sn_number =
            SnId::new(process.cluster.service(&sn).map(|entry| entry.number()).unwrap_or(0));
        let stream_name = StreamName { range: self.mine, stream, created: TimeSec::now() };
        let intent = AppendIntent {
            stream: stream_name,
            new_stream: true,
            sealed: None,
            framing: metadata.framing,
            pieces: metadata.pieces,
            seal_after: metadata.seal_after,
            return_metadata: metadata.return_metadata,
            fe: metadata.fe,
            ticket: metadata.ticket,
        };
        let cmd = DnSealCmd {
            name: name.clone(),
            object: object.object,
            object_created: object.created,
            stream: sealed,
            stream_created,
            done,
            next: Some(DnNext { stream, sn: sn_number, created: stream_name.created }),
        };
        let identity = sn.clone();
        let dn = Arc::clone(self);
        let process = Arc::clone(process);
        let callback_process = Arc::clone(&process);
        let failed_reply = reply.clone();
        let failed_name = name.clone();
        let failed_stream = stream;
        if let Err(error) = process.ask(&identity, &intent.request(), move |appended| {
            if appended.status != Status::Ok {
                dn.cancel_stream_ids(&[stream]);
                return reply.send(dn.gave_up(
                    &name,
                    object,
                    appended.status,
                    format!("SN {sn} could not append to the reserved stream"),
                ));
            }
            let checked = cmd.clone();
            let append_args = appended.args().to_vec();
            let action_dn = Arc::clone(&dn);
            let completed_dn = Arc::clone(&action_dn);
            action_dn.queue_seal(&callback_process, cmd, move |result| {
                if let Err(error) = result {
                    completed_dn.cancel_stream_ids(&[stream]);
                    return reply.send(completed_dn.gave_up(
                        &name,
                        object,
                        Status::Internal,
                        error.to_string(),
                    ));
                }
                let applied = completed_dn.seal_answer(&checked);
                if applied.status != Status::Ok {
                    completed_dn.cancel_stream_ids(&[stream]);
                    return reply.send(completed_dn.gave_up(
                        &name,
                        object,
                        applied.status,
                        "rollover was not applied".into(),
                    ));
                }
                let (event, object_answer) = completed_dn.finish_append_gate(&name, object);
                if let Some(event) = event {
                    completed_dn.wake(event, object_answer.clone());
                }
                if object_answer.status != Status::Ok {
                    return reply.send(object_answer);
                }
                let mut args = object_answer.args().to_vec();
                args.extend(append_args);
                reply.send(Resp::from_args(Status::Ok, args).id(0));
            });
        }) {
            self.cancel_stream_ids(&[failed_stream]);
            failed_reply.send(self.gave_up(
                &failed_name,
                object,
                Status::Internal,
                error.to_string(),
            ));
        }
    }

    /// Clear an in-flight rollover after its successor stream has been created and,
    /// when one was attached, its first append has completed. Parked append requests
    /// receive only the new object description, never the first append's receipt.
    fn finish_append_gate(
        &self,
        name: &str,
        expected: ObjectName,
    ) -> (Option<Arc<ObjectEvent>>, Resp) {
        let mut state = self.state_write();
        let DNState {
            object_table, stream_table, object_stream_lists, reference_tree_pool, ..
        } = &mut *state;
        if let Some(object) = object_table
            .get_mut(name)
            .filter(|held| held.id == expected.object && held.created == expected.created)
        {
            let event = self.pending_events.finish(
                object.pending_key(),
                &object.localflags,
                APPEND_IN_PROGRESS,
            );
            let answer = match object.args(
                stream_table,
                object_stream_lists,
                reference_tree_pool,
                self.mine,
                self.dn,
                None,
            ) {
                Some(args) => Resp::from_args(Status::Ok, args).id(0),
                None => Resp::error(Status::Internal, format!("{name} has no stream")),
            };
            (event, answer)
        } else {
            (None, Resp::error(Status::Internal, format!("{name} has no stream")))
        }
    }

    /// An extension that could not be made: stop claiming one is in flight, or
    /// everything waiting behind it waits for ever.
    fn gave_up(&self, name: &str, expected: ObjectName, status: Status, why: String) -> Resp {
        let event = {
            let mut state = self.state_write();
            state
                .object_table
                .get_mut(name)
                .filter(|object| object.id == expected.object && object.created == expected.created)
                .and_then(|object| {
                    self.pending_events.finish(
                        object.pending_key(),
                        &object.localflags,
                        APPEND_IN_PROGRESS,
                    )
                })
        };
        let failed = Resp::error(status, why);
        if let Some(event) = event {
            self.wake(event, failed.clone());
        }
        failed
    }

    fn info(
        self: &Arc<Self>,
        process: &Arc<Process>,
        request: &Req,
        record: Option<ORoff>,
        reply: Respond,
    ) {
        let (name, want, include) = if request.args().first().is_some_and(|arg| !arg.is_group()) {
            let (mut payload, rest) =
                match structure(&request.args(), Op::ObjectInfo, "an object-info request") {
                    Ok(value) => value,
                    Err(e) => {
                        return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                    }
                };
            let name = match payload.text() {
                Ok(name) => name,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
            let has_want = match payload.flag() {
                Ok(value) => value,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
            let want = if has_want {
                match Want::read(&mut payload) {
                    Ok(want) => want,
                    Err(e) => {
                        return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                    }
                }
            } else {
                Want::plain()
            };
            let include = match read_soft_deleted(&mut payload, rest) {
                Ok(value) => value,
                Err(error) => return reply.send(bad(error)),
            };
            (name, want, include)
        } else {
            return reply.send(Resp::error(
                Status::BadRequest,
                "object-info requires a structured payload",
            ));
        };
        let name = name.as_str();
        let limit = self.config.info_entries;
        // The object keeps only a transient atomic hint. The global read lock protects
        // the object while its event is found; subscription happens after that lock is
        // dropped, and can replay if completion wins the handoff.
        let describe = |object: &Object,
                        streams: &StreamTable,
                        lists: &ObjectStreamListTable,
                        pool: &ReferenceTreePool|
         -> Option<Result<Answering, Resp>> {
            // ⚠️ **The check goes here and nowhere else**, because the DN owns the path
            // table and is the only tier that can see a path point somewhere new. A read
            // answers with blocks and an append with a receipt; neither says which object
            // it was about, so without this a caller is answered about a different one and
            // cannot tell (§17.36).
            if !want.expect.holds(object.named(self.mine)) {
                return Some(Err(Resp::error(
                    Status::Replaced,
                    format!("{name} is {} and not {}", object.named(self.mine), want.expect.0),
                )));
            }
            if object.deletion.soft_deleted() && !object.deletion.deleted() && !include {
                return Some(Err(bad(
                    "object is soft-deleted; reading requires read-soft-deleted",
                )));
            }
            // Stream deletion is reference-counted: a live object keeps the stream live.
            // Its deleted flag therefore cannot be set while this object refers to it.
            // Walking the reference tree here would make random ObjectInfo O(stream count).
            if object.deletion.deleted() {
                return Some(Err(Resp::error(Status::NotFound, "object is deleted")));
            }
            if want.wants(Detail::Extents)
                && (matches!(want.from, Start::Logical(_))
                    || want.range.metric == InfoMetric::Logical)
                && object.packed.is_none()
                && object.framing.overhead() != 0
            {
                return Some(Err(Resp::error(
                    Status::Unimplemented,
                    "logical-offset extent lookup currently requires zero-overhead framing",
                )));
            }
            match describe_at(
                object, streams, lists, pool, self.mine, self.dn, record, &want, limit,
            ) {
                Some(answering) => Some(Ok(answering)),
                None if object.append_blocked() => None,
                None => Some(Err(Resp::error(Status::NotFound, format!("no object {name}")))),
            }
        };
        let (described, event) = {
            let state = self.state_read();
            match state.object_table.get(name) {
                Some(object) => {
                    match describe(
                        object,
                        &state.stream_table,
                        &state.object_stream_lists,
                        &state.reference_tree_pool,
                    ) {
                        None => {
                            let event = if object.append_blocked() {
                                Some(
                                    self.pending_events
                                        .get(object.pending_key())
                                        .expect("pending object has an event"),
                                )
                            } else {
                                None
                            };
                            (None, event)
                        }
                        answered => (answered, None),
                    }
                }
                None => {
                    (Some(Err(Resp::error(Status::NotFound, format!("no object {name}")))), None)
                }
            }
        };
        if let Some(event) = event {
            self.park_event(event, reply, true);
            return;
        }
        let Some(described) = described else {
            return reply.send(Resp::error(
                Status::Internal,
                format!("{name} is pending without an object event"),
            ));
        };
        match described {
            Err(refused) => reply.send(refused),
            Ok(Answering::Plain(args)) => reply.send(Resp::from_args(Status::Ok, args).id(0)),
            // Extents were asked for, so the SNs holding those streams have to be asked.
            Ok(Answering::Levelled(levelled)) if want.wants(Detail::Extents) => self.spread(
                process,
                levelled,
                limit.min(if want.limit == 0 { limit } else { want.limit }),
                include,
                reply,
            ),
            Ok(Answering::Levelled(levelled)) => {
                reply.send(Resp::from_args(Status::Ok, levelled.args()).id(0))
            }
        }
    }

    /// Ask every SN that holds one of these streams, once each, and answer when the last
    /// one has replied.
    ///
    /// ⚠️ **One ask per SN, not one per stream** (§1.4.0): several of an object's streams may live on
    /// one SN, and a `batch-object-info` over a thousand names could name a thousand streams. Grouping
    /// first is what keeps a fan-out from becoming §1.4.0's unbatched case, where nine tenths of the
    /// cost is messaging.
    fn spread(
        self: &Arc<Self>,
        process: &Arc<Process>,
        levelled: Levelled,
        limit: u64,
        include: bool,
        reply: Respond,
    ) {
        // Group by SN, keeping each stream's local start position.
        // ⚠️ The whole name per stream, not the id: the SN keys streams by
        // `(RangeId, StreamId, CreateSec)` (#109), and the DN is what holds all three.
        // The DN's own range, which it already holds — see `DN::mine`.
        let packed = Described::of_args(&levelled.head)
            .ok()
            .and_then(|(row, _)| row)
            .and_then(|row| row.packed);
        let by_sn = extent_asks_from(self.mine, &levelled.rows, packed, levelled.range);
        if by_sn.is_empty() {
            return reply.send(Resp::from_args(Status::Ok, levelled.args()).id(0));
        }

        // Each SN can use the allowance; final assembly trims the combined rows.
        let room = limit; // Overfetch per SN; trim the combined answer, not stale estimates.
        let gather = Arc::new(Mutex::new(Gather {
            left: by_sn.len(),
            runs: vec![None; levelled.rows.len()],
            failed: None,
            reply: Some(reply),
            head: levelled.head,
            rows: levelled.rows,
            shape: levelled.shape,
            hide_rows: levelled.hide_rows,
            instances: levelled.instances,
            range: levelled.range,
            limit,
        }));

        for (sn, at) in by_sn {
            let identity = format!("SN{sn}");
            let ask = with_read_soft_deleted(ask_extents(&at, room, levelled.instances), include);
            let waiting = Arc::clone(&gather);
            let named = identity.clone();
            if let Err(e) =
                process.ask(&identity, &ask, move |answer| arrived(&waiting, &at, answer))
            {
                logw!("could not reach an SN", "sn {named},{e}");
                arrived(
                    &gather,
                    &[],
                    Resp::error(Status::Internal, format!("could not reach {named}")),
                );
            }
        }
    }

    /// Queue a waiter and keep the status gauge correct if completion races registration.
    fn park_event(&self, event: Arc<ObjectEvent>, reply: impl Into<Respond>, counted: bool) {
        if counted {
            self.parked.fetch_add(1, Ordering::Relaxed);
        }
        if !event.subscribe(reply, counted) && counted {
            self.parked.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Fire an object's completion event without taking the global state lock.
    fn wake(&self, event: Arc<ObjectEvent>, answer: Resp) {
        let counted = event.fire(answer);
        if counted != 0 {
            self.parked.fetch_sub(counted as u64, Ordering::Relaxed);
        }
    }

    /// Parse one batch-info request.
    fn read_batch_info(request: &Req) -> Result<(Vec<String>, Want, Vec<InfoRange>), Resp> {
        let (mut payload, rest) =
            structure(&request.args(), Op::BatchInfo, "a batch-object-info request")
                .map_err(|e| Resp::error(Status::BadRequest, e.to_string()))?;
        let count =
            payload.number_u64().map_err(|e| Resp::error(Status::BadRequest, e.to_string()))?
                as usize;
        let mut names = payload
            .checked_vec(count)
            .map_err(|e| Resp::error(Status::BadRequest, e.to_string()))?;
        for _ in 0..count {
            names.push(payload.text().map_err(|e| Resp::error(Status::BadRequest, e.to_string()))?);
        }
        let has_want =
            payload.flag().map_err(|e| Resp::error(Status::BadRequest, e.to_string()))?;
        let want = if has_want {
            Want::read(&mut payload).map_err(|e| Resp::error(Status::BadRequest, e.to_string()))?
        } else {
            Want::plain()
        };
        let ranges = read_batch_ranges(&mut payload, count, want.range)
            .map_err(|e| Resp::error(Status::BadRequest, e.to_string()))?;
        payload.done().map_err(|e| Resp::error(Status::BadRequest, e.to_string()))?;
        if !rest.is_empty() {
            return Err(Resp::error(
                Status::BadRequest,
                "a batch-object-info request has trailing arguments",
            ));
        }
        Ok((names, want, ranges))
    }

    /// Start a rich batch-info scatter.  The replies are intentionally not interpreted yet.
    fn begin_info_many(self: &Arc<Self>, process: &Arc<Process>, request: &Req, reply: Respond) {
        let (names, want, ranges) = match Self::read_batch_info(request) {
            Ok(value) => value,
            Err(answer) => return reply.send(answer),
        };
        let unsupported =
            want.beyond(BATCH_ANSWERS | Detail::Extents.bit() | Detail::Instances.bit());
        if !unsupported.is_empty() {
            return reply.send(Resp::error(
                Status::Unimplemented,
                format!("object-info cannot yet return {}", unsupported.join(", ")),
            ));
        }
        let beyond = want.beyond(BATCH_ANSWERS);
        if beyond.is_empty() {
            return reply.send(self.info_many(request));
        }
        if matches!(want.from, Start::Logical(_)) {
            return reply.send(Resp::error(
                Status::Unimplemented,
                "batch-object-info logical-offset extent lookup is not supported yet",
            ));
        }

        let limit = if want.limit == 0 {
            self.config.info_entries
        } else {
            want.limit.min(self.config.info_entries)
        };
        let from = want.from.object_record().expect("validated record start");
        let answer_ranges: Vec<_> = ranges
            .iter()
            .map(|range| {
                if range.is_full() {
                    InfoRange {
                        metric: InfoMetric::Records,
                        start: from.number(),
                        length: u64::MAX.saturating_sub(from.number()),
                    }
                } else {
                    *range
                }
            })
            .collect();
        // First construct the object and stream rows. The SN responses will fill in the
        // authoritative extent runs and totals without making this fan-out hold DN locks.
        let mut base_payload = StructWriter::new();
        base_payload.number_u64(names.len() as u64);
        for name in &names {
            base_payload.text(name);
        }
        base_payload.flag(true);
        Want { detail: want.detail & BATCH_ANSWERS, ..want }.write(&mut base_payload);
        write_batch_ranges(&ranges, names.len(), want.range, &mut base_payload);
        let base = self.info_many(&Req::new(Op::BatchInfo).structure(base_payload));
        if base.status != Status::Ok {
            return reply.send(base);
        }
        let (rows, by_sn) = match batch_extent_asks(self.mine, base.args(), &ranges, from) {
            Ok(result) => result,
            Err(e) => return reply.send(Resp::error(Status::Internal, e.to_string())),
        };
        if by_sn.is_empty() {
            return reply.send(base);
        }
        let gather = Arc::new(Mutex::new(BatchCountGather {
            left: by_sn.len(),
            reply: Some(reply),
            base: base.into_args(),
            runs: vec![None; rows.len()],
            ranges: answer_ranges,
            failed: None,
        }));
        for (sn, at) in by_sn {
            let identity = format!("SN{sn}");
            let ask = ask_extents(&at, limit, want.wants(Detail::Instances));
            let waiting = Arc::clone(&gather);
            if let Err(e) = process.ask(&identity, &ask, move |answer| {
                batch_arrived(&waiting, &at, answer, limit);
            }) {
                logw!("could not reach an SN", "sn {identity},{e}");
                batch_arrived(
                    &gather,
                    &[],
                    Resp::error(Status::Internal, format!("could not reach {identity}")),
                    limit,
                );
            }
        }
    }

    /// One answer for many names, in the order asked, up to the entry limit.
    ///
    /// **A name that is not there still occupies a row**, with a zero id, so that the rows a caller
    /// gets line up with the names it asked about — but the answer no longer relies on that alone:
    /// it leads with a `Batch` header saying **how many names it covered** (§9.1.3.7).
    ///
    /// ⚠️ **It stops at a name boundary, always.** §9.1.3.7 permits stopping mid-object only when one
    /// object alone exceeds the limit, and at the levels a batch answers today an object is one entry —
    /// so that case cannot arise and every answer is a **prefix** of the request. Which is what makes
    /// the continuation an index: the caller slices its own list and asks again.
    fn info_many(&self, request: &Req) -> Resp {
        // The names, then one want field for all of them — a batch asks the same question about
        // every name, so carrying it per name would repeat it a thousand times (§9.1.3.11).
        let (names, want, ranges) = match Self::read_batch_info(request) {
            Ok(value) => value,
            Err(answer) => return answer,
        };
        let beyond = want.beyond(BATCH_ANSWERS);
        if !beyond.is_empty() {
            return Resp::error(
                Status::Unimplemented,
                format!("object-info cannot yet return {}", beyond.join(", ")),
            );
        }
        let limit = match want.limit {
            0 => self.config.info_entries,
            asked => asked.min(self.config.info_entries),
        };

        // A rich object normally contributes a shape, an object and one stream.
        // This is only a capacity estimate; multi-stream objects still grow normally.
        let per_name = 1 + usize::from(want.detail != 0) + usize::from(want.wants(Detail::Streams));
        let names_in_limit = names.len().min(usize::try_from(limit).unwrap_or(usize::MAX));
        let mut args = Vec::with_capacity(names_in_limit * per_name);
        let mut spent = 0;
        let mut given = 0;
        // Whether the last name given was described completely. Only the last one can be partial:
        // an earlier one stopping short would have spent the whole limit.
        let mut whole = true;
        let state = self.state_read();
        for (index, name) in names.iter().enumerate() {
            let name = name.as_str();
            // What this name will cost, before committing to it: an object, plus its streams if
            // they were asked for. ⚠️ Measured first so the answer never overruns the limit — the
            // §17.22.2 bug was spending a cap and then spending it again.
            let item_want = Want { range: ranges[index], ..want };
            let piece = self.piece(&state, name, &item_want, limit.saturating_sub(spent));
            let cost = piece.as_ref().map_or(1, |piece| piece.entries);
            if given > 0 && spent + cost > limit {
                break;
            }
            match piece {
                Some(mut piece) => {
                    spent += piece.entries;
                    whole = piece.whole;
                    args.append(&mut piece.args);
                }
                None => {
                    spent += 1;
                    whole = true;
                    // ⚠️ A shape for a name that is not there too, whenever the rest of the answer
                    // has shapes. Without it a levelled batch holding one miss cannot be read at
                    // all: every other name begins with a shape, so a reader counting arguments
                    // walks off by five and attributes rows to the wrong name (§17.24.1).
                    if want.detail != 0 {
                        args.push(Shape::plain().arg());
                    }
                    args.push(Described::missing_arg());
                }
            }
            given += 1;
        }
        drop(state);

        // Where to resume. ⚠️ A name given only in part leaves the answer incomplete even when
        // every name was reached, so the continuation is *that* name rather than the one after it —
        // §17.22.2's bug was a truncated answer claiming nothing followed (§17.23.4).
        let next = match (given as usize == names.len(), whole) {
            (true, true) => UNKNOWN,
            (_, true) => given,
            (_, false) => given - 1,
        };
        let covered = Batch { asked: names.len() as u64, given, entries: spent, next };
        let mut out = covered.args();
        out.append(&mut args);
        Resp::from_args(Status::Ok, out).id(0)
    }

    /// One name's worth of a batch answer, and what it costs in entries.
    ///
    /// Uses the global read guard held across the whole batch.
    fn piece(&self, state: &DNState, name: &str, want: &Want, room: u64) -> Option<Piece> {
        let object = state.object_table.get(name)?;
        if !object.deletion.readable(false) {
            return None;
        }
        if want.detail == 0 {
            return object
                .args(
                    &state.stream_table,
                    &state.object_stream_lists,
                    &state.reference_tree_pool,
                    self.mine,
                    self.dn,
                    None,
                )
                .map(|args| Piece { entries: 1, whole: true, args });
        }
        // Room is what the limit has left, and an object costs at least its own entry, so a name
        // reached with no room to spare still gets its row and no streams.
        let levelled = detailed(
            object,
            &state.stream_table,
            &state.object_stream_lists,
            &state.reference_tree_pool,
            self.mine,
            self.dn,
            want,
            room.max(1),
        )?;
        let (entries, whole) = (levelled.shape.entries, !levelled.shape.more());
        Some(Piece { entries, whole, args: levelled.args() })
    }

    /// What an object is: id, stream, the SN holding it, the second it was made,
    /// its flavour, and its framing as a kind and a width.
    ///
    /// ⚠️ **Takes the global read lock**, so a caller already holding it
    /// deadlocks against itself. Anything working under a write lock builds its answer
    /// from the object it already has.
    fn look(&self, name: &str) -> Option<Vec<Arg>> {
        self.describe(name, None)
    }

    /// ⚠️ **Takes the global read lock** — see `look`.
    fn describe(&self, name: &str, record: Option<ORoff>) -> Option<Vec<Arg>> {
        let state = self.state_read();
        state.object_table.get(name)?.args(
            &state.stream_table,
            &state.object_stream_lists,
            &state.reference_tree_pool,
            self.mine,
            self.dn,
            record,
        )
    }
}

/// Apply an object's persistent deletion policy to a later delete request.
fn deletion_policy(deletion: Delete, purge_only: bool) -> Delete {
    if purge_only {
        Delete {
            target: deletion.target,
            retention: Some(common::time::TimeIntSec64::MIN),
            hard: true,
        }
    } else {
        deletion
    }
}

/// Duplicate names are a malformed command, independent of the current object table.
/// Presence policies are decided by the replicated apply while it holds the state lock.
fn validate_create_names(wanted: &[Wanted]) -> Result<(), Resp> {
    let mut names = std::collections::HashSet::with_capacity(wanted.len());
    for one in wanted {
        if !names.insert(one.name.as_str()) {
            return Err(bad("create request repeats an object name"));
        }
    }
    Ok(())
}

impl DN {
    /// Apply only to the object and stream named when the action was submitted.
    /// Stale requests are no-ops; their callers check the result after application.
    fn apply_seal_state(&self, state: &mut DNState, cmd: &DnSealCmd) -> common::Result<()> {
        let DNState {
            object_table, stream_table, object_stream_lists, reference_tree_pool, ..
        } = state;
        stream_table.reclaim();
        let Some(object) = object_table.get_mut(cmd.name.as_str()) else { return Ok(()) };
        if object.id != cmd.object
            || object.created != cmd.object_created
            || !object.deletion.readable(false)
            || object
                .last(stream_table, object_stream_lists, reference_tree_pool)
                .is_none_or(|(_, last)| last.id != cmd.stream)
        {
            return Ok(());
        }
        let Some(held) = stream_table.get(cmd.stream.get() as usize) else { return Ok(()) };
        if held.id != cmd.stream
            || held.created != cmd.stream_created
            || held.check_done(cmd.done).is_err()
        {
            return Ok(());
        }
        if let Some(next) = cmd.next {
            if object.streams.len(object.deletion, object_stream_lists)
                >= self.config.max_streams_per_object as usize
            {
                return Err(common::Error::new(
                    "DN rollover exceeds the configured stream-reference limit",
                ));
            }
            if next.stream.is_none() || next.sn.is_none() || !stream_table.can_reserve(next.stream)
            {
                return Err(common::Error::new("DN rollover stream slot is unavailable"));
            }
            let first = object
                .last(stream_table, object_stream_lists, reference_tree_pool)
                .map(|(at, _)| at)
                .unwrap_or(ORoff::ZERO);
            let Ok(end) = first.plus(ORoff::from_stream(cmd.done.records)) else {
                return Ok(());
            };
            if end.number() >= OPEN_STREAM_RECORD_LIMIT {
                return Ok(());
            }
            stream_table[cmd.stream.get() as usize].set_done(cmd.done)?;
            stream_table
                .install(Stream::new(next.stream, next.sn, next.created))
                .map_err(|error| common::Error::new(error.to_string()))?;
            object.add_stream(
                object_stream_lists,
                reference_tree_pool,
                stream_table,
                next.stream,
            )?;
            self.streams.fetch_add(1, Ordering::Relaxed);
        } else {
            stream_table[cmd.stream.get() as usize].set_done(cmd.done)?;
            object.sealed = true;
        }
        Ok(())
    }

    /// Persist final totals for a backing stream that SN sealed at its extent
    /// limit. Packed objects share this stream, so no single object owns the seal.
    fn apply_stream_done_state(
        &self,
        state: &mut DNState,
        cmd: &DnStreamDoneCmd,
    ) -> common::Result<()> {
        state.stream_table.reclaim();
        let Some(held) = state.stream_table.get_mut(cmd.stream.stream.get() as usize) else {
            return Ok(());
        };
        if held.id != cmd.stream.stream
            || held.created != cmd.stream.created
            || held.sn != cmd.sn
            || !held.deletion.readable(false)
        {
            return Ok(());
        }
        held.set_done(cmd.done)
    }

    fn queue_stream_done(
        self: &Arc<Self>,
        process: &Process,
        cmd: DnStreamDoneCmd,
        finish: impl FnOnce(common::Result<()>) + Send + 'static,
    ) {
        let fields = match raft::codec::encode(&cmd) {
            Ok(fields) => fields,
            Err(error) => return finish(Err(error)),
        };
        let action = raft::Action::new(Op::DnStreamDone, fields);
        let dn = Arc::clone(self);
        let workers = process.worker_queue();
        self.queue_client_async(action, move |proposal| match proposal {
            Ok(index) => dn.when_applied(index, move |result| workers.run(move || finish(result))),
            Err(error) => workers.run(move || finish(Err(error))),
        });
    }

    fn stream_done_answer(&self, cmd: &DnStreamDoneCmd) -> common::Result<()> {
        let state = self.state_read();
        let Some(held) = state.stream_table.get(cmd.stream.stream.get() as usize) else {
            return Err(common::Error::new("sealed packed stream disappeared"));
        };
        if held.id != cmd.stream.stream
            || held.created != cmd.stream.created
            || held.sn != cmd.sn
            || held.records != cmd.done.records
            || held.logical != cmd.done.totals.logical
            || held.extents != cmd.done.totals.extents
        {
            return Err(common::Error::new("sealed packed stream totals disagree"));
        }
        Ok(())
    }

    fn queue_seal(
        self: &Arc<Self>,
        process: &Arc<Process>,
        cmd: DnSealCmd,
        finish: impl FnOnce(common::Result<()>) + Send + 'static,
    ) {
        let fields = match raft::codec::encode(&cmd) {
            Ok(fields) => fields,
            Err(error) => return finish(Err(error)),
        };
        let action = raft::Action::new(Op::DnSealStream, fields);
        let dn = Arc::clone(self);
        let workers = process.worker_queue();
        self.queue_client_async(action, move |proposal| match proposal {
            Ok(index) => dn.when_applied(index, move |result| workers.run(move || finish(result))),
            Err(error) => workers.run(move || finish(Err(error))),
        });
    }

    /// Verify that this action applied, rather than a concurrent replacement winning.
    fn seal_answer(&self, cmd: &DnSealCmd) -> Resp {
        let state = self.state_read();
        let Some(object) = state.object_table.get(cmd.name.as_str()) else {
            return Resp::error(Status::NotFound, format!("no object {}", cmd.name));
        };
        if object.id != cmd.object
            || object.created != cmd.object_created
            || !object.deletion.readable(false)
            || !object.contains_stream(
                &state.stream_table,
                &state.object_stream_lists,
                &state.reference_tree_pool,
                cmd.stream,
            )
        {
            return bad("object changed while sealing");
        }
        let Some(held) = state.stream_table.get(cmd.stream.get() as usize) else {
            return bad("sealed stream disappeared");
        };
        if held.id != cmd.stream
            || held.created != cmd.stream_created
            || held.records != cmd.done.records
            || held.logical != cmd.done.totals.logical
        {
            return Resp::error(
                Status::BadRequest,
                format!(
                    "sealed stream totals disagree: DN records/logical {}/{}; SN {}/{}",
                    held.records.number(),
                    held.logical.number(),
                    cmd.done.records.number(),
                    cmd.done.totals.logical.number(),
                ),
            );
        }
        if let Some(next) = cmd.next {
            let installed = state.stream_table.get(next.stream.get() as usize);
            if !object.contains_stream(
                &state.stream_table,
                &state.object_stream_lists,
                &state.reference_tree_pool,
                next.stream,
            ) || !installed.is_some_and(|stream| {
                stream.id == next.stream && stream.created == next.created && stream.sn == next.sn
            }) {
                return bad("rollover did not declare the next stream");
            }
        } else if object
            .last(&state.stream_table, &state.object_stream_lists, &state.reference_tree_pool)
            .is_none_or(|(_, last)| last.id != cmd.stream)
        {
            return bad("seal-object named a non-tail stream");
        }
        match object.args(
            &state.stream_table,
            &state.object_stream_lists,
            &state.reference_tree_pool,
            self.mine,
            self.dn,
            None,
        ) {
            Some(args) => Resp::from_args(Status::Ok, args).id(0),
            None => Resp::error(Status::Internal, "sealed object has no description"),
        }
    }

    /// Declare objects and their initial streams together in DN's committed state.
    #[cfg(test)]
    fn apply_create(&self, cmd: DnCreateCmd) -> common::Result<Option<CreateReject>> {
        let mut state = self.state_write();
        self.apply_create_state(&mut state, cmd)
    }

    fn apply_create_state(
        &self,
        state: &mut DNState,
        cmd: DnCreateCmd,
    ) -> common::Result<Option<CreateReject>> {
        let DNState {
            object_table, stream_table, object_stream_lists, reference_tree_pool, ..
        } = state;
        #[derive(Clone, Copy)]
        enum Choice {
            New,
            Same,
            Attach,
            SealEmpty,
            Keep,
        }

        if cmd.rows.is_empty() {
            return Err(common::Error::new("empty DN create action"));
        }
        let packed_create = cmd.rows.len() == 1 && cmd.rows[0].packed.is_some() && cmd.flags.seal();
        let all_streamless = cmd.rows.iter().all(|row| row.stream.is_none());
        if cmd.rows.iter().any(|row| row.stream.is_none()) && !all_streamless {
            return Err(common::Error::new(
                "DN create action mixes objects with and without streams",
            ));
        }
        if all_streamless && cmd.done.is_some() {
            return Err(common::Error::new("streamless DN create action has stream totals"));
        }
        if !all_streamless && cmd.flags.seal() != cmd.done.is_some() && !packed_create {
            return Err(common::Error::new("DN create seal flag and stream totals disagree"));
        }
        if cmd.rows.iter().any(|row| row.packed.is_some()) && !packed_create {
            return Err(common::Error::new("packed DN create must be one sealed object"));
        }
        if cmd.rows.len() > 1 && cmd.done.is_some_and(|done| done != StreamDone::empty()) {
            return Err(common::Error::new("a batch DN create can only seal empty streams"));
        }

        let mut names = std::collections::HashSet::new();
        let mut choices = Vec::with_capacity(cmd.rows.len());
        let mut add_objects = 0usize;
        stream_table.reclaim();
        {
            let objects = &*object_table;
            for row in &cmd.rows {
                if row.id.is_none() || row.stream.is_none() != row.sn.is_none() {
                    return Err(common::Error::new("DN create action has a sentinel id"));
                }
                if !names.insert(row.name.as_str()) {
                    return Err(common::Error::new("DN create action repeats an object name"));
                }
                let choice = match objects.get(row.name.as_str()) {
                    None => {
                        if cmd.flags.require_exists() {
                            return Ok(Some(CreateReject {
                                status: Status::NotFound,
                                message: format!("required object {} does not exist", row.name),
                            }));
                        }
                        add_objects += 1;
                        Choice::New
                    }
                    Some(object)
                        if object.id == row.id
                            && object.created == row.created
                            && object.keyed == row.keyed
                            && object.purge_only == cmd.flags.purge_only()
                            && object.framing == row.framing
                            && if row.stream.is_none() {
                                object.streams.is_empty(object.deletion, object_stream_lists)
                            } else {
                                object.streams.len(object.deletion, object_stream_lists) == 1
                                    && object
                                        .last(
                                            stream_table,
                                            object_stream_lists,
                                            reference_tree_pool,
                                        )
                                        .is_some_and(|(_, last)| last.id == row.stream)
                            }
                            && object.sealed == cmd.flags.seal()
                            && object.packed == row.packed =>
                    {
                        Choice::Same
                    }
                    Some(object)
                        if row.stream.is_none()
                            && object.id == row.id
                            && object.created == row.created
                            && object.keyed == row.keyed
                            && object.purge_only == cmd.flags.purge_only()
                            && object.framing == row.framing
                            && object.streams.is_empty(object.deletion, object_stream_lists)
                            && !object.sealed
                            && cmd.flags.seal()
                            && row.packed.is_none() =>
                    {
                        Choice::SealEmpty
                    }
                    Some(object)
                        if !row.stream.is_none()
                            && object.id == row.id
                            && object.created == row.created
                            && object.keyed == row.keyed
                            && object.purge_only == cmd.flags.purge_only()
                            && object.framing == row.framing
                            && object.streams.is_empty(object.deletion, object_stream_lists)
                            && !object.sealed
                            && row.packed.is_none() =>
                    {
                        Choice::Attach
                    }
                    Some(_object) if cmd.flags.require_new() => {
                        return Ok(Some(CreateReject {
                            status: Status::BadRequest,
                            message: format!("object {} already exists", row.name),
                        }));
                    }
                    Some(object) if cmd.flags.overwrite() && object.deletion.soft_deleted() => {
                        Choice::New
                    }
                    Some(_) if !cmd.flags.overwrite() => Choice::Keep,
                    Some(_) => {
                        return Ok(Some(CreateReject {
                            status: Status::BadRequest,
                            message: format!("could not overwrite object {}", row.name),
                        }));
                    }
                };
                choices.push(choice);
            }
        }
        object_table
            .try_reserve(add_objects)
            .map_err(|error| common::Error::new(format!("reserve DN objects: {error}")))?;
        let table = &*stream_table;
        for (row, choice) in cmd.rows.iter().zip(&choices) {
            if matches!(choice, Choice::Keep) || row.stream.is_none() {
                continue;
            }
            let slot = row.stream.get() as usize;
            if slot < table.len() {
                let held = &table[slot];
                let matches =
                    held.id == row.stream && held.created == row.created && held.sn == row.sn;
                let conflict = if matches!(choice, Choice::Same) {
                    !matches
                } else {
                    !held.id.is_none() && !held.deletion.retired() && !matches
                };
                if conflict {
                    return Err(common::Error::new(format!(
                        "DN create action conflicts with stream {}",
                        row.stream
                    )));
                }
            } else if matches!(choice, Choice::Same) {
                return Err(common::Error::new("completed object has no stream slot"));
            }
            let same_live = slot < table.len()
                && table[slot].id == row.stream
                && table[slot].created == row.created
                && table[slot].sn == row.sn
                && !table[slot].deletion.retired();
            if matches!(choice, Choice::New | Choice::Attach)
                && !same_live
                && !table.can_reserve(row.stream)
            {
                return Err(common::Error::new(format!(
                    "DN create action cannot reserve stream {}",
                    row.stream
                )));
            }
        }

        let packed_retains: Vec<_> = cmd
            .rows
            .iter()
            .zip(&choices)
            .filter_map(|(row, choice)| {
                (row.packed.is_some()
                    && matches!(choice, Choice::New)
                    && table.get(row.stream.get() as usize).is_some_and(|held| {
                        held.id == row.stream && held.created == row.created && held.sn == row.sn
                    }))
                .then_some(row.stream)
            })
            .collect();
        if !packed_retains.is_empty() {
            self.retain_streams_in(state, &packed_retains)?;
        }
        let DNState {
            object_table, stream_table, object_stream_lists, reference_tree_pool, ..
        } = state;

        let mut added = 0u64;
        let mut added_streams = 0u64;
        let table = &mut *stream_table;
        let done = cmd.done;
        for (row, choice) in cmd.rows.into_iter().zip(choices) {
            if matches!(choice, Choice::Keep) {
                object_table.cancel_pending(row.id.get());
                if !row.stream.is_none() {
                    table.cancel_pending(row.stream.get());
                }
                continue;
            }
            if matches!(choice, Choice::Same) {
                if matches!(choice, Choice::Same)
                    && let Some(done) = done
                {
                    table[row.stream.get() as usize].set_done(done)?;
                }
                continue;
            }
            if matches!(choice, Choice::SealEmpty) {
                object_table.get_mut(row.name.as_str()).expect("sealed streamless object").sealed =
                    true;
                continue;
            }
            if !row.stream.is_none() {
                let slot = row.stream.get() as usize;
                let same_live = slot < table.len()
                    && table[slot].id == row.stream
                    && table[slot].created == row.created
                    && table[slot].sn == row.sn
                    && !table[slot].deletion.retired();
                if !same_live {
                    let mut stream = Stream::new(row.stream, row.sn, row.created);
                    stream.deletion = Flags::live();
                    if let Some(done) = done {
                        stream.set_done(done)?;
                    }
                    table.install(stream).expect("prechecked DN stream slot");
                    added_streams += 1;
                } else if let Some(done) = done {
                    table[slot].set_done(done)?;
                }
            }
            if matches!(choice, Choice::Attach) {
                let object = object_table.get_mut(row.name.as_str()).expect("attached object");
                object
                    .add_stream(object_stream_lists, reference_tree_pool, table, row.stream)
                    .expect("attached stream predecessor is sealed");
                object.sealed = cmd.flags.seal();
                continue;
            }
            let replaced = object_table
                .insert_value(
                    &row.name,
                    Object {
                        retired_next: AtomicU32::new(u32::MAX),
                        deletion: Flags::live(),
                        purge_only: cmd.flags.purge_only(),
                        id: row.id,
                        framing: row.framing,
                        streams: if row.stream.is_none() {
                            ObjectStreams::new()
                        } else {
                            ObjectStreams::with_tail(row.stream)
                        },
                        sealed: cmd.flags.seal(),
                        packed: row.packed,
                        localflags: AtomicU8::new(0),
                        keyed: row.keyed,
                        created: row.created,
                    },
                )
                .map_err(|error| {
                    common::Error::new(format!("insert DN object {}: {error}", row.name))
                })?;
            if let Some(mut old) = replaced {
                // Reusing a name retires the old object ID. Its sidecar and tree
                // nodes are process-local too, so detach them before dropping it.
                old.streams.clear(&mut old.deletion, object_stream_lists, reference_tree_pool);
            }
            self.retired_objects.lock().expect("retired objects").remove(row.name.as_str());
            added += 1;
        }
        self.objects.fetch_add(added, Ordering::Relaxed);
        self.streams.fetch_add(added_streams, Ordering::Relaxed);
        Ok(None)
    }

    fn reserve_stream(&self) -> common::Result<StreamId> {
        self.reserve_streams(1)?
            .into_iter()
            .next()
            .ok_or_else(|| common::Error::new("no stream was reserved"))
    }

    fn reserve_streams(&self, count: usize) -> common::Result<Vec<StreamId>> {
        let state = self.state_read();
        state.reclaim_ready_ids();
        state.stream_table.reserve(count).map_err(|error| common::Error::new(error.to_string()))
    }

    fn reserve_object_ids(&self, count: usize) -> common::Result<Vec<ObjectId>> {
        let state = self.state_read();
        state.reclaim_ready_ids();
        state.object_table.reserve(count).map_err(|error| common::Error::new(error.to_string()))
    }

    fn reserve_object_id(&self) -> common::Result<ObjectId> {
        self.reserve_object_ids(1)?
            .into_iter()
            .next()
            .ok_or_else(|| common::Error::new("no object ID was reserved"))
    }

    fn cancel_pending_ids(&self, rows: &[DnCreateRow]) {
        let state = self.state_read();
        for row in rows {
            state.object_table.cancel_pending(row.id.get());
            if !row.stream.is_none() {
                state.stream_table.cancel_pending(row.stream.get());
            }
        }
    }

    fn cancel_object_ids(&self, ids: &[ObjectId]) {
        let state = self.state_read();
        for id in ids {
            state.object_table.cancel_pending(id.get());
        }
    }

    fn cancel_stream_ids(&self, ids: &[StreamId]) {
        let state = self.state_read();
        for id in ids {
            state.stream_table.cancel_pending(id.get());
        }
    }

    fn retain_streams_in(&self, state: &mut DNState, ids: &[StreamId]) -> common::Result<()> {
        let table = &mut state.stream_table;
        let mut extras = self.stream_extras.lock().expect("stream extras");
        for (i, id) in ids.iter().enumerate() {
            let stream = &mut table[id.get() as usize];
            if let Err(error) = extras.retain((stream.id, stream.created), &mut stream.deletion) {
                for prior in &ids[..i] {
                    let stream = &mut table[prior.get() as usize];
                    extras
                        .release(&(stream.id, stream.created), &mut stream.deletion)
                        .expect("retained reference");
                }
                return Err(error);
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn retain_streams(&self, ids: &[StreamId]) -> common::Result<()> {
        let mut state = self.state_write();
        self.retain_streams_in(&mut state, ids)
    }

    #[cfg(test)]
    fn install_stream(&self, stream: Stream) -> StreamId {
        let id = stream.id;
        let mut state = self.state_write();
        assert!(state.stream_table.can_reserve(id), "stream index is not available");
        state.stream_table.install(stream).expect("prechecked DN stream index");
        id
    }

    fn release_streams_in(&self, state: &mut DNState, ids: &[StreamId]) {
        let table = &mut state.stream_table;
        let mut extras = self.stream_extras.lock().expect("stream extras");
        for id in ids {
            let stream = &mut table[id.get() as usize];
            extras
                .release(&(stream.id, stream.created), &mut stream.deletion)
                .expect("owned reference");
        }
    }

    fn with_runtime(
        config: DNConfig,
        dn: DnId,
        mine: RangeId,
        path: &std::path::Path,
        runtime: RaftSettings,
    ) -> common::Result<DN> {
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
        let has_dn_ckpt = snapshot_path.exists() && checkpoint::is_dn_ckpt(&snapshot_path)?;
        let workers = config.raft.checkpoint_workers;
        let restored = match checkpoint::read_state(&snapshot_path, mine, workers) {
            Ok(saved) => Some(saved),
            Err(_) if snapshot_index == 0 && snapshot_sequence == 0 && !has_dn_ckpt => {
                let empty = DNState::new()?;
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
                    mine,
                    snapshot_sequence,
                    workers,
                )?;
                journal.set_boot_ckpt(second, bytes)?;
                Some(checkpoint::read_state(&snapshot_path, mine, workers)?)
            }
            Err(error) => return Err(error),
        };
        let generation = journal.state.generation;
        if restored.as_ref().is_some_and(|saved| saved.index != snapshot_index) {
            return Err(common::Error::new("DN application checkpoint boundary mismatch"));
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
        let (mut state, stream_extras, next_object, next_stream, seed) = match restored {
            Some(saved) => (
                saved.state,
                saved.stream_extras,
                saved.next_object,
                saved.next_stream,
                Some(saved.index),
            ),
            None => (DNState::new()?, SharedExtras::default(), 0, 0, None),
        };
        state.restore_id_pools(next_object, next_stream)?;
        let object_count = state.object_table.len();
        let stream_count = state
            .stream_table
            .iter()
            .enumerate()
            .filter(|(at, stream)| stream.id.get() as usize == *at)
            .count() as u64;
        let dn_node = DN {
            common: raft::runtime::Runtime::with_state(runtime, node, options, state),
            config,
            gc_stop: AtomicBool::new(true),
            gc_thread: Mutex::new(None),
            deleting: Mutex::new(()),
            retired_objects: Mutex::new(std::collections::HashSet::new()),
            create_rejects: Mutex::new(CreateRejects::default()),
            pending_events: PendingEvents::new(),
            common_stream: Mutex::new(None),
            dn,
            mine,
            parked: AtomicU64::new(0),
            objects: AtomicU64::new(object_count),
            streams: AtomicU64::new(stream_count),
            stream_extras: Mutex::new(stream_extras),
            #[cfg(test)]
            _test_dir: None,
        };
        if let Some(index) = seed {
            *dn_node
                .common
                .execution
                .lock()
                .map_err(|_| common::Error::new("DN execution cursor poisoned"))? =
                raft::execution::Cursor::new(generation, index);
            dn_node.common.application_generation.store(generation, Ordering::SeqCst);
            dn_node.common.publish_applied(index);
        }
        dn_node.ready.store(true, Ordering::SeqCst);
        let commit = dn_node.on_raft(|host, node| {
            host.refresh_application(node)?;
            Ok(node.state().commit)
        })?;
        while dn_node.applied() < commit {
            dn_node.execute_pending()?;
        }
        Ok(dn_node)
    }

    #[cfg(test)]
    fn new(config: DNConfig, dn: DnId, mine: RangeId) -> DN {
        let settings = RaftSettings::testing(&config.raft);
        let directory = tempfile::tempdir().expect("create DN test directory");
        raft::journal::provision_test_founder(
            directory.path(),
            &settings.ring,
            &settings.name,
            settings.identities[&0].identity.clone(),
        )
        .expect("provision DN test journal");
        let mut dn = Self::with_runtime(config, dn, mine, directory.path(), settings)
            .expect("construct DN test Raft runtime");
        dn._test_dir = Some(directory);
        dn
    }
}

/// Build one SN ask per destination while keeping a slot for every stream
/// occurrence in the batch response. Ranges stay in caller order and are never
/// coalesced across objects.
fn batch_extent_asks(
    range_id: RangeId,
    args: &[Arg],
    ranges: &[InfoRange],
    from: ORoff,
) -> common::Result<(Vec<StreamRow>, HashMap<SnId, Vec<ExtentAsk>>)> {
    let (batch, rest) = Batch::of_args(args)?;
    let pieces = Batch::pieces(rest, batch.given)?;
    let mut rows = Vec::new();
    let mut groups: HashMap<SnId, Vec<ExtentAsk>> = HashMap::new();
    for (object_at, piece) in pieces.iter().enumerate() {
        let range = *ranges
            .get(object_at)
            .ok_or_else(|| common::Error::new("batch range is missing an object"))?;
        let (shape, rest) = Shape::of_args(piece)?;
        let (described, rest) = Described::of_args(rest)?;
        let (streams, rest) = StreamRow::some_of_args(rest, shape.given.number())?;
        if !rest.is_empty() {
            return Err(common::Error::new("batch base has trailing rows"));
        }
        let query_range = if range.is_full() {
            InfoRange {
                metric: InfoMetric::Records,
                start: from.number(),
                length: u64::MAX.saturating_sub(from.number()),
            }
        } else {
            range
        };
        let packed = described.and_then(|row| row.packed);
        for (stream_at, stream) in streams.iter().enumerate() {
            if let Some(stream_range) =
                stream_range_for_object(stream, streams.get(stream_at + 1), packed, query_range)
            {
                let slot = rows.len();
                groups.entry(stream.sn).or_default().push(ExtentAsk {
                    row: slot,
                    name: StreamName {
                        range: range_id,
                        stream: stream.stream,
                        created: stream.created,
                    },
                    range: stream_range,
                });
            }
            rows.push(*stream);
        }
    }
    Ok((rows, groups))
}

fn batch_arrived(
    gather: &Arc<Mutex<BatchCountGather>>,
    asked: &[ExtentAsk],
    answer: Resp,
    limit: u64,
) {
    let answer = pending_stream_answer(answer, asked);
    let mut held = gather.lock().expect("batch-info gather");
    if answer.status != Status::Ok {
        held.failed.get_or_insert(answer);
    } else if let Err(e) = receive_extents(&mut held.runs, asked, answer.args()) {
        held.failed.get_or_insert(Resp::error(Status::Internal, e.to_string()));
    }
    held.left -= 1;
    if held.left != 0 {
        return;
    }
    let failed = held.failed.take();
    let base = std::mem::take(&mut held.base);
    let runs = std::mem::take(&mut held.runs);
    let ranges = std::mem::take(&mut held.ranges);
    let reply = held.reply.take().expect("the last response owns the reply");
    drop(held);
    reply.send(failed.unwrap_or_else(|| merge_batch_info(base, &runs, &ranges, limit)));
}

/// Merge SN extent runs into the batch body, retaining stream-relative positions.
/// Each parent stream row carries its object-relative base once.
fn merge_batch_info(
    args: Vec<Arg>,
    runs: &[Option<ExtentReply>],
    ranges: &[InfoRange],
    limit: u64,
) -> Resp {
    let merge = || -> common::Result<Vec<Arg>> {
        let (mut batch, rest) = Batch::of_args(&args)?;
        let pieces = Batch::pieces(rest, batch.given)?;
        let mut body = Vec::new();
        let mut entries = 0;
        let mut given = 0;
        let mut at = 0;
        for (i, piece) in pieces.iter().enumerate() {
            if entries == limit {
                batch.next = i as u64;
                break;
            }
            let (shape, rest) = Shape::of_args(piece)?;
            let (described, rest) = Described::of_args(rest)?;
            let (rows, rest) = StreamRow::some_of_args(rest, shape.given.number())?;
            if !rest.is_empty() {
                return Err(common::Error::new("batch base has trailing rows"));
            }
            let end = at + rows.len();
            let replies =
                runs.get(at..end).ok_or_else(|| common::Error::new("missing stream replies"))?;
            at = end;
            let merged = merge_object_info(
                Levelled {
                    shape,
                    head: described.map_or_else(Described::missing, |row| row.args()),
                    rows,
                    range: *ranges
                        .get(i)
                        .ok_or_else(|| common::Error::new("batch range is missing an object"))?,
                    hide_rows: false,
                    instances: false,
                },
                replies,
                limit - entries,
            );
            let (shape, _) = Shape::of_args(&merged)?;
            entries += shape.entries;
            given += 1;
            body.extend(merged);
            if shape.more() {
                batch.next = i as u64;
                break;
            }
        }
        batch.given = given;
        batch.entries = entries;
        let mut out = batch.args();
        out.extend(body);
        Ok(out)
    };
    match merge() {
        Ok(args) => Resp::from_args(Status::Ok, args).id(0),
        Err(e) => Resp::error(Status::Internal, e.to_string()),
    }
}

/// One name's worth of a batch answer: what it cost, whether it is all of that
/// name, and the arguments themselves.
struct Piece {
    entries: u64,
    whole: bool,
    args: Vec<Arg>,
}

/// One object and its initial stream. A batch create carries a vector of these in
/// one Raft action, so stream ids and object rows become visible together.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DnCreateRow {
    name: String,
    id: ObjectId,
    keyed: bool,
    framing: Framing,
    created: TimeSec,
    stream: StreamId,
    sn: SnId,
    /// Present only when this sealed object is a slice of an open shared stream.
    packed: Option<PackedSlice>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DnCreateCmd {
    rows: Vec<DnCreateRow>,
    flags: AppendFlags,
    /// Final stream totals when the object is sealed as part of its creation.
    done: Option<StreamDone>,
}

/// Final totals for a shared packed-object backing stream. Unlike sealing an
/// ordinary object stream, this action has no single owning object to update.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DnStreamDoneCmd {
    stream: StreamName,
    sn: SnId,
    done: StreamDone,
}

impl Wire for DnStreamDoneCmd {
    fn write(&self, w: &mut StructWriter) {
        w.nested(Op::DnStreamDone, |w| {
            w.range_id(self.stream.range);
            w.stream_id(self.stream.stream);
            w.time_sec(self.stream.created);
            w.sn_id(self.sn);
            self.done.write(w);
        });
    }

    fn read(r: &mut common::StructReader<'_>) -> common::Result<Self> {
        r.nested(Op::DnStreamDone, "DN shared stream seal", |r| {
            Ok(Self {
                stream: StreamName {
                    range: r.range_id()?,
                    stream: r.stream_id()?,
                    created: r.time_sec()?,
                },
                sn: r.sn_id()?,
                done: StreamDone::read(r)?,
            })
        })
    }
}

/// Seal a stream and, on rollover, declare its successor in the same action.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DnSealCmd {
    name: String,
    object: ObjectId,
    object_created: TimeSec,
    stream: StreamId,
    stream_created: TimeSec,
    done: StreamDone,
    next: Option<DnNext>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DnNext {
    stream: StreamId,
    sn: SnId,
    created: TimeSec,
}

impl Wire for DnSealCmd {
    fn write(&self, w: &mut StructWriter) {
        w.nested(Op::DnSealStream, |w| {
            w.text(&self.name);
            w.number_u32(self.object.get());
            w.time_sec(self.object_created);
            w.stream_id(self.stream);
            w.time_sec(self.stream_created);
            self.done.write(w);
            w.flag(self.next.is_some());
            if let Some(next) = self.next {
                w.stream_id(next.stream);
                w.sn_id(next.sn);
                w.time_sec(next.created);
            }
        });
    }

    fn read(r: &mut common::StructReader<'_>) -> common::Result<Self> {
        r.nested(Op::DnSealStream, "DN seal action", |r| {
            let name = r.text()?;
            let object = ObjectId::new(r.number_u32()?);
            let object_created = r.time_sec()?;
            let stream = r.stream_id()?;
            let stream_created = r.time_sec()?;
            let done = StreamDone::read(r)?;
            let next = if r.flag()? {
                Some(DnNext { stream: r.stream_id()?, sn: r.sn_id()?, created: r.time_sec()? })
            } else {
                None
            };
            Ok(Self { name, object, object_created, stream, stream_created, done, next })
        })
    }
}

impl Wire for DnCreateCmd {
    fn write(&self, w: &mut StructWriter) {
        w.nested(Op::DnCreate, |w| {
            w.number_u64(self.rows.len() as u64);
            for row in &self.rows {
                w.nested(Op::RaftPair, |w| {
                    w.text(&row.name);
                    w.number_u32(row.id.get());
                    w.flag(row.keyed);
                    let (kind, width) = row.framing.wire();
                    w.number_u8(kind);
                    w.number_u32(width);
                    w.time_sec(row.created);
                    w.stream_id(row.stream);
                    w.sn_id(row.sn);
                    w.flag(row.packed.is_some());
                    if let Some(packed) = row.packed {
                        packed.write(w);
                    }
                });
            }
            w.flag(self.done.is_some());
            if let Some(done) = self.done {
                done.write(w);
            }
            self.flags.write(w);
        });
    }

    fn read(r: &mut common::StructReader<'_>) -> common::Result<Self> {
        r.nested(Op::DnCreate, "DN create action", |r| {
            let count = r.number_u64()?;
            let mut rows = common::checked_vec(count, r.remaining())?;
            for _ in 0..count {
                rows.push(r.nested(Op::RaftPair, "DN object and stream", |r| {
                    Ok(DnCreateRow {
                        name: r.text()?,
                        id: ObjectId::new(r.number_u32()?),
                        keyed: r.flag()?,
                        framing: Framing::of_wire(r.number_u8()?, r.number_u32()?)?,
                        created: r.time_sec()?,
                        stream: r.stream_id()?,
                        sn: r.sn_id()?,
                        packed: if r.flag()? { Some(PackedSlice::read(r)?) } else { None },
                    })
                })?);
            }
            let done = if r.flag()? { Some(StreamDone::read(r)?) } else { None };
            let flags = AppendFlags::read(r)?;
            Ok(DnCreateCmd { rows, flags, done })
        })
    }
}

fn packed_slice_of_append(
    args: &[Arg],
    metadata: &AppendPayloadMetadata,
    stream_sealed: bool,
) -> common::Result<(PackedSlice, Option<StreamDone>)> {
    let (mut route, rest) = structure(args, Op::AppendRouteResp, "a packed-object append route")?;
    let extent = route.extent_id()?;
    let extent_created = route.time_sec()?;
    let stream_first = route.sroff()?;
    let _extent_records = route.eroff()?;
    let _primary = route.en_id()?;
    let _disk = route.disk_id()?;
    route.done()?;
    let receipt_args = rest
        .split_first()
        .ok_or_else(|| common::Error::new("packed-object append returned no EN receipt"))?;
    let receipt = EnReceipt::read(std::slice::from_ref(receipt_args.0))?;
    let done = if stream_sealed {
        let (done, trailing) = StreamDone::of_args(receipt_args.1)?;
        if !trailing.is_empty() {
            return Err(common::Error::new("packed-object seal has trailing response fields"));
        }
        Some(done)
    } else {
        if !receipt_args.1.is_empty() {
            return Err(common::Error::new(
                "open packed-object append has trailing response fields",
            ));
        }
        None
    };
    if receipt.extent != extent || receipt.created != extent_created {
        return Err(common::Error::new("packed-object append receipt disagrees with its route"));
    }
    let stream_record_offset = stream_first
        .plus(SRoff::from_extent(receipt.first_record))
        .map_err(|_| common::Error::new("packed-object stream record offset overflow"))?;
    Ok((
        PackedSlice {
            stream_record_offset,
            records: receipt.records,
            logical_length: ELoff::of_number(metadata.logical_len())?,
            compressed_length: ECoff::of_number(metadata.payload_len())?,
            extent,
            extent_created,
            extent_logical_offset: receipt.logical,
        },
        done,
    ))
}

/// Build the same append block SN sends to a primary EN, with FE's replayable
/// payload ticket in place of the bytes. The EN response remains an `EnReceipt`.
fn packed_append_from_fe(
    common: CommonStream,
    route: CommonExtentRoute,
    intent: &AppendIntent,
) -> common::Result<Req> {
    let first =
        intent.pieces.first().ok_or_else(|| common::Error::new("packed append has no pieces"))?;
    let mut holds = first.holds;
    for piece in &intent.pieces[1..] {
        holds = common::block::Holds {
            compressed: holds.compressed.plus(piece.holds.compressed)?,
            logical: holds.logical.plus(piece.holds.logical)?,
            records: holds.records.plus(piece.holds.records)?,
        };
    }
    let append = AppendBlock {
        sn: common.sn,
        extent: route.extent,
        stage_id: None,
        stage_members: None,
        created: route.created,
        framing: intent.framing.storage(),
        crc: first.crc,
        holds,
        logical_offset: None,
        record_offset: None,
        bytes: Vec::new(),
        pieces: intent.pieces.clone(),
        seal_after: false,
    };
    let source = AppendPayloadSource { fe: intent.fe.clone(), ticket: intent.ticket };
    Ok(append.request_from_fe(route.primary.0, route.primary.1, &source))
}

fn dn_action(cmd: &DnCreateCmd) -> common::Result<raft::Action> {
    Ok(raft::Action::new(Op::DnCreate, raft::codec::encode(cmd)?))
}

/// Decode the rollover request using the same ID and record widths as its writer.
fn create_streams(names: &[StreamName]) -> Req {
    create_streams_with_done(names, None)
}

fn create_streams_with_done(names: &[StreamName], done: Option<StreamDone>) -> Req {
    let mut payload = StructWriter::new();
    payload.number_u64(names.len() as u64);
    for name in names {
        payload.range_id(name.range);
        payload.stream_id(name.stream);
        payload.time_sec(name.created);
    }
    if let Some(done) = done {
        payload.flag(true);
        done.write(&mut payload);
    }
    Req::new(Op::CreateStream).structure(payload)
}

fn extension(
    request: &Req,
) -> common::Result<(String, StreamId, StreamDone, Option<AppendPayloadMetadata>)> {
    let (mut payload, rest) =
        structure(&request.args(), Op::ExtendObject, "an extend-object request")?;
    if !rest.is_empty() {
        return Err(common::Error::new("an extend-object request has trailing arguments"));
    }
    let name = payload.text()?;
    let sealed = payload.stream_id()?;
    let done = StreamDone::read(&mut payload)?;
    let append = if payload.remaining() == 0 {
        None
    } else if payload.flag()? {
        Some(AppendPayloadMetadata::read_from(&mut payload)?)
    } else {
        None
    };
    payload.done()?;
    Ok((name, sealed, done, append))
}

impl Host for DN {
    type Application = DNState;
    type Done = ();

    fn apply_client(
        &self,
        state: &mut DNState,
        context: raft::execution::Context<'_>,
        action: &raft::Action,
        _done: &mut Vec<Self::Done>,
    ) -> common::Result<()> {
        match action.op {
            Op::DnStreamDone => {
                let cmd: DnStreamDoneCmd = raft::codec::decode(&action.fields)?;
                self.apply_stream_done_state(state, &cmd)
            }
            Op::DnSealStream => {
                let cmd: DnSealCmd = raft::codec::decode(&action.fields)?;
                self.apply_seal_state(state, &cmd)
            }
            Op::DnCreate => {
                let cmd: DnCreateCmd = raft::codec::decode(&action.fields)?;
                let id = cmd
                    .rows
                    .first()
                    .ok_or_else(|| common::Error::new("empty DN create action"))?
                    .id;
                let reject = self.apply_create_state(state, cmd)?;
                self.create_rejects
                    .lock()
                    .map_err(|_| common::Error::new("create rejects poisoned"))?
                    .record(context.index, id, reject);
                Ok(())
            }
            _ => Err(common::Error::new(format!("DN does not apply {}", action.op))),
        }
    }

    fn reset_metadata(&self, state: &mut DNState) {
        raft::execution::Application::reset(state);
        self.pending_events.clear();
        *self.stream_extras.lock().expect("stream extras") = SharedExtras::default();
        self.retired_objects.lock().expect("retired objects").clear();
        *self.create_rejects.lock().expect("create rejects") = CreateRejects::default();
        self.objects.store(0, Ordering::Relaxed);
        self.streams.store(0, Ordering::Relaxed);
        self.parked.store(0, Ordering::Relaxed);
    }

    fn prepare_primary(&self, _node: &mut raft::Node) -> common::Result<()> {
        Ok(())
    }

    fn checkpoint_actions(
        &self,
        _state: &raft::State,
        _application: &Self::Application,
    ) -> common::Result<Vec<raft::Entry>> {
        Ok(Vec::new())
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
    ) -> common::Result<Option<raft::journal::CheckpointWriter<'a>>> {
        let status = raft::checkpoint::RaftStatus::capture(state, snapshot)?;
        let stream_guard = self
            .stream_extras
            .lock()
            .map_err(|_| common::Error::new("DN stream extras poisoned"))?;
        let (object_extras, stream_extras) = checkpoint::capture_extras(application, &stream_guard);
        drop(stream_guard);
        let range = self.mine;
        let next_object = application.object_table.issued_blocks() as u64;
        let next_stream = application.stream_table.issued_blocks() as u64;
        let sequence = mark.sequence();
        let workers = self.config.raft.checkpoint_workers;
        Ok(Some(Box::new(move |file| {
            checkpoint::write(
                file,
                &status,
                application,
                range,
                next_object,
                next_stream,
                &object_extras,
                &stream_extras,
                sequence,
                now,
                workers,
            )
        })))
    }

    fn peer_message(&self) -> Option<raft::Action> {
        None
    }

    fn receive_client(&self, _process: &Process, _action: raft::Action) -> common::Result<Resp> {
        Err(common::Error::new("DN has no Raft client actions yet"))
    }

    fn dispatch_forwarded(&self, process: &Process, request: &Req) -> Resp {
        self.create_request(process, request)
    }

    fn dispatch_forwarded_async(
        &self,
        process: Arc<Process>,
        request: Req,
        done: Box<dyn FnOnce(Resp) + Send + 'static>,
    ) {
        let Some(dn) = self.service_arc() else {
            return done(Resp::error(Status::Internal, "DN Raft host stopped"));
        };
        dn.dispatch(&process, request, Respond::new(done));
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
        let config = DNConfig::load(&process.config.service_config)?;
        if u64::from(config.common_object_small_append_bytes)
            > u64::from(process.cluster.extents.seal_bytes)
        {
            return Err(common::Error::new(format!(
                "dn.common_object_small_append_bytes {} exceeds extents.seal_bytes {}",
                config.common_object_small_append_bytes, process.cluster.extents.seal_bytes
            )));
        }
        if config.common_object_bytes == 0
            || u64::from(config.common_object_small_append_bytes) > config.common_object_bytes
        {
            return Err(common::Error::new(
                "dn.common_object_bytes must be positive and at least common_object_small_append_bytes",
            ));
        }
        if config.max_streams_per_object == 0 {
            return Err(common::Error::new("dn.max_streams_per_object must be positive"));
        }
        let runtime = RaftSettings::for_process(process, &config.raft)?;
        let dn = DnId::new(process.entry.number());
        DN::with_runtime(
            config,
            dn,
            routing::range_of_dn(dn),
            &process.config.data_dir.join("raft"),
            runtime,
        )
    });
    if let Err(e) = result {
        eprintln!("dn: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn purge_only_is_applied_when_a_later_delete_arrives() {
        let requested = Delete {
            target: Target::Object("/x".into()),
            retention: Some(common::time::TimeIntSec64::new(30)),
            hard: false,
        };
        assert_eq!(deletion_policy(requested.clone(), false), requested);
        assert_eq!(
            deletion_policy(requested, true),
            Delete {
                target: Target::Object("/x".into()),
                retention: Some(common::time::TimeIntSec64::MIN),
                hard: true,
            }
        );
    }

    #[test]
    fn create_batch_is_one_replayable_action() {
        let cmd = DnCreateCmd {
            rows: vec![
                DnCreateRow {
                    name: "/one".into(),
                    id: ObjectId::new(3),
                    keyed: false,
                    framing: Framing::Bytes,
                    created: TimeSec::new(500),
                    stream: StreamId::NONE,
                    sn: SnId::NONE,
                    packed: None,
                },
                DnCreateRow {
                    name: "/two".into(),
                    id: ObjectId::new(5),
                    keyed: true,
                    framing: Framing::Fixed(12),
                    created: TimeSec::new(500),
                    stream: StreamId::NONE,
                    sn: SnId::NONE,
                    packed: None,
                },
            ],
            flags: AppendFlags::PURGE_ONLY,
            done: None,
        };
        let action = dn_action(&cmd).unwrap();
        assert_eq!(action.op, Op::DnCreate);
        let read: DnCreateCmd = raft::codec::decode(&action.fields).unwrap();
        assert_eq!(read, cmd);

        let dn = DN::new(testing::dn_config(), DnId::FIRST, RangeId::FIRST);
        assert!(dn.apply_create(read.clone()).unwrap().is_none());
        assert!(dn.apply_create(read).unwrap().is_none());
        assert_eq!(dn.objects.load(Ordering::Relaxed), 2);
        assert!(dn.objects()["/one"].purge_only);
        assert!(dn.objects()["/two"].purge_only);
        assert!(dn.streams().is_empty());
        for (name, id) in [("/one", 3), ("/two", 5)] {
            let objects = dn.objects();
            let object = objects.get(name).unwrap();
            assert_eq!(object.id, ObjectId::new(id));
            assert!(object.streams.is_empty(object.deletion, test_object_stream_list_table()));
        }
    }

    #[test]
    fn create_policy_rejection_rolls_back_the_whole_batch() {
        let dn = DN::new(testing::dn_config(), DnId::FIRST, RangeId::FIRST);
        let existing = DnCreateRow {
            name: "/same".into(),
            id: ObjectId::new(0),
            keyed: false,
            framing: Framing::Bytes,
            created: TimeSec::new(500),
            stream: StreamId::new(0),
            sn: SnId::new(1),
            packed: None,
        };
        let initial =
            DnCreateCmd { rows: vec![existing.clone()], flags: AppendFlags::default(), done: None };
        assert!(dn.apply_create(initial).unwrap().is_none());

        let require_new = DnCreateCmd {
            rows: vec![
                DnCreateRow { id: ObjectId::new(1), stream: StreamId::new(1), ..existing.clone() },
                DnCreateRow {
                    name: "/new".into(),
                    id: ObjectId::new(2),
                    keyed: false,
                    framing: Framing::Bytes,
                    created: TimeSec::new(500),
                    stream: StreamId::new(2),
                    sn: SnId::new(1),
                    packed: None,
                },
            ],
            flags: AppendFlags::REQUIRE_NEW,
            done: None,
        };
        let reject = dn.apply_create(require_new).unwrap().unwrap();
        assert_eq!(reject.status, Status::BadRequest);
        assert_eq!(dn.objects.load(Ordering::Relaxed), 1);
        assert!(!dn.objects().contains_key("/new"));
        assert_eq!(dn.streams().len(), 1);

        let require_exists = DnCreateCmd {
            rows: vec![
                DnCreateRow { id: ObjectId::new(3), stream: StreamId::new(3), ..existing },
                DnCreateRow {
                    name: "/missing".into(),
                    id: ObjectId::new(4),
                    keyed: false,
                    framing: Framing::Bytes,
                    created: TimeSec::new(500),
                    stream: StreamId::new(4),
                    sn: SnId::new(1),
                    packed: None,
                },
            ],
            flags: AppendFlags::REQUIRE_EXISTS,
            done: None,
        };
        let reject = dn.apply_create(require_exists).unwrap().unwrap();
        assert_eq!(reject.status, Status::NotFound);
        assert_eq!(dn.objects.load(Ordering::Relaxed), 1);
        assert!(!dn.objects().contains_key("/missing"));
        assert_eq!(dn.streams().len(), 1);
    }

    #[test]
    fn a_rejected_create_action_reports_failure_without_stopping_apply() {
        let dn = DN::new(testing::dn_config(), DnId::FIRST, RangeId::FIRST);
        let existing = DnCreateRow {
            name: "/same".into(),
            id: ObjectId::new(0),
            keyed: false,
            framing: Framing::Bytes,
            created: TimeSec::new(500),
            stream: StreamId::new(0),
            sn: SnId::new(1),
            packed: None,
        };
        assert!(
            dn.apply_create(DnCreateCmd {
                rows: vec![existing.clone()],
                flags: AppendFlags::default(),
                done: None,
            })
            .unwrap()
            .is_none()
        );

        let cmd = DnCreateCmd {
            rows: vec![DnCreateRow { id: ObjectId::new(1), stream: StreamId::new(1), ..existing }],
            flags: AppendFlags::REQUIRE_NEW,
            done: None,
        };
        let id = cmd.rows[0].id;
        let action = dn_action(&cmd).unwrap();
        let mut done = Vec::new();
        {
            let mut state = dn.state_write();
            dn.apply_client(
                &mut state,
                raft::execution::Context {
                    ring: "DN",
                    index: 7,
                    term: 1,
                    now: common::time::TimeSec::EPOCH,
                },
                &action,
                &mut done,
            )
            .unwrap();
        }
        let answer = dn.create_rejects.lock().unwrap().take(id).unwrap();
        assert_eq!(answer.status, Status::BadRequest);
        assert_eq!(dn.objects.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn single_member_raft_applies_batch_create_as_one_action() {
        let dn =
            std::sync::Arc::new(DN::new(common::testing::dn_config(), DnId::FIRST, RangeId::FIRST));
        dn.start_raft().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let mut ready = false;
        while std::time::Instant::now() < deadline {
            let (role, commit) =
                dn.on_raft(|_, node| Ok((node.role, node.state().commit))).unwrap();
            if role == raft::Role::Leader && commit != 0 && dn.applied() >= commit {
                ready = true;
                break;
            }
            thread::sleep(Duration::from_millis(2));
        }
        let action = dn_action(&DnCreateCmd {
            rows: vec![
                DnCreateRow {
                    name: "/raft/one".into(),
                    id: ObjectId::new(0),
                    keyed: false,
                    framing: Framing::Bytes,
                    created: TimeSec::new(800),
                    stream: StreamId::NONE,
                    sn: SnId::NONE,
                    packed: None,
                },
                DnCreateRow {
                    name: "/raft/two".into(),
                    id: ObjectId::new(1),
                    keyed: true,
                    framing: Framing::Lf,
                    created: TimeSec::new(800),
                    stream: StreamId::NONE,
                    sn: SnId::NONE,
                    packed: None,
                },
            ],
            flags: AppendFlags::default(),
            done: None,
        })
        .unwrap();
        let index = dn.queue_client(action).unwrap().wait().unwrap();
        dn.wait_applied(index).unwrap();
        assert_eq!(dn.objects.load(Ordering::Relaxed), 2);
        assert!(dn.streams().is_empty());
        assert!(dn.look("/raft/one").is_some());
        assert!(dn.look("/raft/two").is_some());
        let status = dn.raft_status();
        assert!(dn.is_primary());
        dn.stop_raft().unwrap();
        assert!(!dn.is_primary());
        assert!(ready, "single-member DN Raft did not apply its no-op entry: {status}");
    }

    fn counts(dn: &DN, stream: &Stream) -> (u32, u32) {
        dn.stream_extras.lock().unwrap().counts(&(stream.id, stream.created), stream.deletion)
    }

    #[test]
    fn objects_larger_than_byte_offset_space_still_have_record_access() {
        let mut object = grown();
        object.framing = Framing::Bytes;
        let table: Vec<_> = (0..2)
            .map(|n| Stream { logical: SLoff::new((1u64 << 63) - 4), ..held(n, 0, Some(1)) })
            .collect();
        let streams = test_object_streams(
            vec![StreamId::new(0), StreamId::new(1)],
            &table,
            Framing::Bytes,
            &mut object.deletion,
        );
        object.streams = streams;
        // Payload length fits even though length-prefixed framing would overflow.
        assert_eq!(
            object.logical(&table, test_object_stream_list_table(), test_tree_pool()).number(),
            u64::MAX - 7
        );
        let table: Vec<_> = table
            .into_iter()
            .map(|s| Stream { logical: SLoff::new((1u64 << 63) + 10), ..s })
            .collect();
        let streams = test_object_streams(
            vec![StreamId::new(0), StreamId::new(1)],
            &table,
            Framing::Bytes,
            &mut object.deletion,
        );
        object.streams = streams;
        assert_eq!(
            object.logical(&table, test_object_stream_list_table(), test_tree_pool()),
            OLoff::MAX
        );
        assert_eq!(
            object.records(&table, test_object_stream_list_table(), test_tree_pool()),
            ORoff::new(2)
        );
        assert_eq!(
            object
                .holding(&table, test_object_stream_list_table(), test_tree_pool(), ORoff::new(1))
                .unwrap()
                .1
                .id,
            StreamId::new(1)
        );
    }

    #[test]
    fn framing_overflow_saturates_instead_of_becoming_unknown() {
        let totals =
            Totals { extents: ExtentId::new(1), logical: SLoff::MAX, compressed: SCoff::ZERO };
        for framing in [Framing::Lf, Framing::Length] {
            assert_eq!(visible_totals(framing, totals, SRoff::new(1)).logical, SLoff::MAX);
        }
        assert_eq!(visible_totals(Framing::Bytes, totals, SRoff::NONE).logical, SLoff::MAX);
    }

    #[test]
    fn bytes_summary_counts_empty_records_without_exposing_prefixes() {
        let totals = Totals {
            extents: ExtentId::new(1),
            logical: SLoff::new(3),
            compressed: SCoff::new(99),
        };
        let visible = visible_totals(Framing::Bytes, totals, SRoff::new(4));
        assert_eq!(visible.logical, SLoff::new(3));
        assert_eq!(visible.compressed, totals.compressed);
        assert_eq!(visible_totals(Framing::Bytes, totals, SRoff::NONE).logical, SLoff::new(3));
    }

    #[test]
    fn deletion_retry_releases_each_counter_once_and_keeps_the_name_until_success() {
        use common::time::TimeIntSec64;
        let dn = DN::new(testing::dn_config(), DnId::FIRST, RangeId::FIRST);
        let stream = held(0, 0, Some(1));
        install(&dn, stream);
        dn.retain_streams(&[StreamId::FIRST]).unwrap();
        let mut object = grown();
        let table = dn.streams();
        let streams = test_object_streams(
            vec![StreamId::FIRST, StreamId::FIRST],
            &table,
            object.framing,
            &mut object.deletion,
        );
        object.streams = streams;
        drop(table);
        install_object(&dn, "/retry", object);
        dn.objects.store(1, Ordering::Relaxed);
        let process = testing::process();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        process.assign_peer("SN0".into(), listener.local_addr().unwrap());
        let seen = Arc::new(AtomicU32::new(0));
        let count = Arc::clone(&seen);
        let peer = std::thread::spawn(move || {
            let mut workers = Vec::new();
            for _ in 0..testing::messaging().peer_conns.max(1) {
                let socket = listener.accept().unwrap().0;
                socket.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
                let count = Arc::clone(&count);
                workers.push(std::thread::spawn(move || {
                    let (mut reader, mut writer) =
                        common::accept(socket, &testing::messaging()).unwrap();
                    for _ in 0..2 {
                        let request = reader.request().unwrap();
                        let n = count.fetch_add(1, Ordering::Relaxed);
                        assert_eq!(
                            request.op(),
                            if n == 3 { Op::DeleteStream } else { Op::SoftDeleteStream }
                        );
                        let mut response = if n == 0 {
                            Resp::error(Status::Internal, "injected failure")
                        } else {
                            Resp::ok()
                        };
                        response.id = request.id;
                        let mut bytes = writer.new_buffer();
                        common::put_response(&mut bytes, &response).unwrap();
                        writer.send(&mut bytes).unwrap();
                    }
                }));
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
        let soft = Delete {
            target: Target::Object("/retry".into()),
            retention: Some(TimeIntSec64::MIN),
            hard: false,
        }
        .request()
        .unwrap();
        assert_eq!(dn.delete_object(&process, &soft).status, Status::Internal);
        {
            let table = dn.streams();
            assert_eq!(counts(&dn, &table[0]).0, 0);
            assert_eq!(counts(&dn, &table[0]).1, 2);
        }
        assert!(dn.objects().contains_key("/retry"));
        assert_eq!(dn.delete_object(&process, &soft).status, Status::Ok);
        assert_eq!(counts(&dn, &dn.streams()[0]).1, 2);
        let hard = Delete { target: Target::Object("/retry".into()), retention: None, hard: true }
            .request()
            .unwrap();
        assert_eq!(dn.delete_object(&process, &hard).status, Status::Ok);
        assert_eq!(dn.delete_object(&process, &hard).status, Status::Ok);
        assert!(!dn.objects().contains_key("/retry"));
        let table = dn.streams();
        assert_eq!(counts(&dn, &table[0]).1, 0);
        assert!(table[0].deletion.retired());
        peer.join().unwrap();
        assert_eq!(seen.load(Ordering::Relaxed), 4);
    }

    #[test]
    fn live_and_retained_stream_counters_are_independent() {
        use common::time::TimeIntSec64;
        let mut stream = held(0, 0, Some(1));
        let key = (stream.id, stream.created);
        let mut extras = SharedExtras::default();
        assert_eq!(extras.counts(&key, stream.deletion), (1, 1));
        assert!(!stream.deletion.extra());
        extras.retain(key, &mut stream.deletion).unwrap();
        assert!(stream.deletion.extra());
        assert!(
            !extras
                .release_soft(
                    key,
                    &mut stream.deletion,
                    TimeSec::new(10),
                    TimeIntSec64::MIN,
                    TimeIntSec64::new(30)
                )
                .unwrap()
        );
        assert!(!extras.release_hard(&key, &mut stream.deletion).unwrap());
        assert!(!stream.deletion.extra());
        assert!(extras.get(&key).is_none());
        assert_eq!(extras.counts(&key, stream.deletion), (1, 1));
        assert!(
            extras
                .release_soft(
                    key,
                    &mut stream.deletion,
                    TimeSec::new(10),
                    TimeIntSec64::MIN,
                    TimeIntSec64::new(30)
                )
                .unwrap()
        );
        assert_eq!(extras.counts(&key, stream.deletion), (0, 1));
        assert!(extras.retain(key, &mut stream.deletion).is_err());
        assert!(extras.release_hard(&key, &mut stream.deletion).unwrap());
        assert_eq!(extras.counts(&key, stream.deletion), (0, 0));
    }
    #[test]
    fn shared_stream_metadata_and_reference_rollback() {
        let dn = DN::new(testing::dn_config(), DnId::FIRST, RangeId::FIRST);
        let id = dn.reserve_stream().unwrap();
        dn.install_stream(held(id.get(), 0, Some(12)));
        dn.retain_streams(&[id, id]).unwrap();
        {
            let mut table = dn.streams_mut();
            assert_eq!(table.len(), id.get() as usize + 1);
            assert_eq!(counts(&dn, &table[id.get() as usize]).1, 3);
            table[id.get() as usize].extents = ExtentId::new(2);
            table[id.get() as usize].logical = SLoff::new(100);
            table[id.get() as usize].compressed = SCoff::new(80);
        }
        let table = dn.streams();
        let mut first = grown();
        first.deletion.clear_extra();
        first.streams = ObjectStreams::with_tail(id);
        let mut second = grown();
        let streams =
            test_object_streams(vec![id, id], &table, second.framing, &mut second.deletion);
        second.streams = streams;
        assert_eq!(
            first.logical(&table, test_object_stream_list_table(), test_tree_pool()),
            OLoff::new(112)
        );
        assert_eq!(
            second.logical(&table, test_object_stream_list_table(), test_tree_pool()),
            OLoff::new(224)
        );
        drop(table);
        // A failed concat gives back every repeated reference it acquired.
        install_object(&dn, "/failed", second);
        dn.fail_concat("/failed", id, Resp::error(Status::Internal, "test"));
        assert_eq!(counts(&dn, &dn.streams()[id.get() as usize]).1, 1);
    }

    #[test]
    fn stream_reference_counts_are_atomic_and_checked() {
        let stream = common::deletion::ReferenceCounts::default();
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let stream = &stream;
                scope.spawn(move || {
                    for _ in 0..1000 {
                        stream.retain().unwrap();
                        assert!(!stream.release().unwrap());
                    }
                });
            }
        });
        assert_eq!(stream.hard.load(Ordering::Relaxed), 1);
        assert!(stream.release().unwrap());
        assert!(stream.release().is_err());
        stream.hard.store(u32::MAX, Ordering::Relaxed);
        assert!(stream.retain().is_err());
        assert_eq!(stream.hard.load(Ordering::Relaxed), u32::MAX);

        let dn = DN::new(testing::dn_config(), DnId::FIRST, RangeId::FIRST);
        dn.reserve_streams(2).unwrap();
        dn.install_stream(held(0, 0, None));
        dn.install_stream(held(1, 0, None));
        dn.retain_streams(&[StreamId::new(1)]).unwrap();
        dn.stream_extras
            .lock()
            .unwrap()
            .get(&(StreamId::new(1), TimeSec::new(1_000_000)))
            .unwrap()
            .references
            .hard
            .store(u32::MAX, Ordering::Relaxed);
        assert!(dn.retain_streams(&[StreamId::new(0), StreamId::new(1)]).is_err());
        assert_eq!(counts(&dn, &dn.streams()[0]).1, 1);
    }
    #[test]
    fn object_summaries_sum_streams_in_object_spaces() {
        let table: Vec<Stream> = (0..2)
            .map(|n| Stream {
                extents: ExtentId::MAX,
                logical: SLoff::new((1 << 32) + 17),
                compressed: SCoff::new((1 << 32) + 3),
                ..held(n, 0, Some(1))
            })
            .collect();
        let mut deletion = Flags::default();
        let streams = test_object_streams(
            vec![StreamId::new(0), StreamId::new(1)],
            &table,
            Framing::Lf,
            &mut deletion,
        );
        let object = Object {
            retired_next: AtomicU32::new(u32::MAX),
            deletion,
            purge_only: false,
            id: ObjectId::FIRST,
            framing: Framing::Lf,
            localflags: AtomicU8::new(0),
            keyed: false,
            created: TimeSec::new(100),
            streams,
            sealed: false,
            packed: None,
        };
        let extents: OEoff =
            object.cached_extents(&table, test_object_stream_list_table(), test_tree_pool());
        let logical: OLoff =
            object.logical(&table, test_object_stream_list_table(), test_tree_pool());
        let compressed: OCoff =
            object.compressed(&table, test_object_stream_list_table(), test_tree_pool());
        assert_eq!(extents, OEoff::new(2 * ExtentId::MAX.number()));
        assert_eq!(logical, OLoff::new(2 * ((1 << 32) + 18)));
        assert_eq!(compressed, OCoff::new(2 * ((1 << 32) + 3)));
        let described = test_detailed(
            &object,
            &table,
            RangeId::FIRST,
            DnId::FIRST,
            &Want::plain().with(Detail::Counts),
            100,
        )
        .unwrap();
        let (shape, _) = Shape::of_args(&described.shape.args()).unwrap();
        assert_eq!(shape.streams, StreamId::new(2));
        assert_eq!(
            (shape.extents, shape.logical, shape.compressed),
            (extents, logical, compressed)
        );
    }

    #[test]
    fn rollover_reads_a_32_bit_stream_id_and_a_64_bit_record_count() {
        let stream = StreamId::new(0x1234_5678);
        let records = SRoff::new((1 << 32) + 20);
        let done = StreamDone {
            records,
            totals: Totals {
                extents: ExtentId::new(2),
                logical: SLoff::new(30),
                compressed: SCoff::new(40),
            },
        };
        let mut payload = StructWriter::new();
        payload.text("/x");
        payload.stream_id(stream);
        done.write(&mut payload);
        let request = Req::new(Op::ExtendObject).structure(payload);
        assert_eq!(extension(&request).unwrap(), ("/x".to_string(), stream, done, None));
    }

    #[test]
    fn seal_updates_count_and_lengths_together() {
        let mut stream = Stream::new(StreamId::FIRST, SnId::FIRST, TimeSec::new(1));
        stream.logical = SLoff::new(1); // A stale value while growing is allowed.
        let done = StreamDone {
            records: SRoff::new(4),
            totals: Totals {
                extents: ExtentId::new(2),
                logical: SLoff::new(3),
                compressed: SCoff::new(195),
            },
        };
        stream.set_done(done).unwrap();
        assert_eq!((stream.records, stream.totals()), (done.records, done.totals));
        let mut changed = done;
        changed.totals.compressed = SCoff::new(100);
        stream.set_done(changed).unwrap(); // Compression can change after seal.
        changed.totals.logical = SLoff::new(4);
        assert!(stream.set_done(changed).is_err());
        assert_eq!(stream.logical, SLoff::new(3));
    }

    #[test]
    fn raft_rollover_seals_and_declares_together() {
        let dn = DN::new(testing::dn_config(), DnId::FIRST, RangeId::FIRST);
        let row = DnCreateRow {
            name: "/x".into(),
            id: ObjectId::new(4),
            keyed: false,
            framing: Framing::Bytes,
            created: TimeSec::new(5),
            stream: StreamId::new(7),
            sn: SnId::new(1),
            packed: None,
        };
        dn.apply_create(DnCreateCmd { rows: vec![row], flags: AppendFlags::default(), done: None })
            .unwrap();
        let cmd = DnSealCmd {
            name: "/x".into(),
            object: ObjectId::new(4),
            object_created: TimeSec::new(5),
            stream: StreamId::new(7),
            stream_created: TimeSec::new(5),
            done: StreamDone {
                records: SRoff::new(4),
                totals: Totals {
                    extents: ExtentId::new(1),
                    logical: SLoff::new(3),
                    compressed: SCoff::new(195),
                },
            },
            next: Some(DnNext {
                stream: StreamId::new(8),
                sn: SnId::new(2),
                created: TimeSec::new(6),
            }),
        };
        let fields = raft::codec::encode(&cmd).unwrap();
        let read: DnSealCmd = raft::codec::decode(&fields).unwrap();
        assert_eq!(read, cmd);
        {
            let mut state = dn.state_write();
            let mut stale = read.clone();
            stale.stream_created = TimeSec::new(4);
            dn.apply_seal_state(&mut state, &stale).unwrap();
            let ids: Vec<_> = state
                .object_table
                .get("/x")
                .unwrap()
                .stream_ids(
                    &state.stream_table,
                    &state.object_stream_lists,
                    &state.reference_tree_pool,
                )
                .collect();
            assert_eq!(ids, vec![StreamId::new(7)]);
            assert!(state.stream_table[7].records.is_none());
            dn.apply_seal_state(&mut state, &read).unwrap();
            let ids: Vec<_> = state
                .object_table
                .get("/x")
                .unwrap()
                .stream_ids(
                    &state.stream_table,
                    &state.object_stream_lists,
                    &state.reference_tree_pool,
                )
                .collect();
            assert_eq!(ids, vec![StreamId::new(7), StreamId::new(8)]);
            assert_eq!(
                (state.stream_table[7].records, state.stream_table[7].totals()),
                (cmd.done.records, cmd.done.totals)
            );
            assert!(state.stream_table[8].records.is_none());
            dn.apply_seal_state(&mut state, &read).unwrap();
            let object = state.object_table.get("/x").unwrap();
            assert_eq!(object.streams.len(object.deletion, &state.object_stream_lists), 2);
        }
        assert_eq!(dn.seal_answer(&cmd).status, Status::Ok);
    }

    #[test]
    fn locate_stream_refuses_a_replaced_object() {
        let dn = Arc::new(DN::new(testing::dn_config(), DnId::FIRST, RangeId::FIRST));
        let stream = install(&dn, held(0, 0, None));
        dn.objects_mut().insert(
            Box::from("/x"),
            Object {
                retired_next: AtomicU32::new(u32::MAX),
                deletion: Flags::default(),
                purge_only: false,
                id: ObjectId::new(2),
                framing: Framing::Lf,
                streams: ObjectStreams::with_tail(stream),
                sealed: false,
                packed: None,
                localflags: AtomicU8::new(0),
                keyed: false,
                created: TimeSec::new(100),
            },
        );
        let mut payload = StructWriter::new();
        payload.text("/x");
        payload.oroff(ORoff::ZERO);
        Expecting::of(ObjectName {
            range: RangeId::FIRST,
            object: ObjectId::new(1),
            created: TimeSec::new(100),
        })
        .write(&mut payload);
        let (wire, mut reader) = testing::link();
        dn.handle(
            &testing::process(),
            Req::new(Op::LocateStream).structure(payload),
            Reply::new_test(Arc::new(common::server::Out::direct(wire))),
        );
        assert_eq!(reader.response().unwrap().status, Status::Replaced);
    }

    /// ⚠️ **The property a path cannot supply and a name must** (§17.35.2). A user may replace an
    /// object many times a second, so two incarnations at one path share a creation second — and
    /// they must still be told apart. The id is what does it, minted from a counter rather than
    /// read from a clock.
    #[test]
    fn two_objects_at_one_path_in_one_second_have_different_names() {
        let dn = Arc::new(DN::new(testing::dn_config(), DnId::new(0), RangeId::new(0)));
        let made = TimeSec::new(1_000_000);
        let name_of = |dn: &DN| {
            let objects = dn.objects();
            let object = objects.get("/p").expect("an object");
            ObjectName { range: dn.mine, object: object.id, created: object.created }
        };
        let next_id = AtomicU32::new(0);
        let put = |dn: &DN| {
            dn.objects_mut().insert(
                Box::from("/p"),
                Object {
                    retired_next: AtomicU32::new(u32::MAX),
                    deletion: Flags::default(),
                    purge_only: false,
                    id: ObjectId::new(next_id.fetch_add(1, Ordering::Relaxed)),
                    framing: Framing::Lf,
                    streams: ObjectStreams::new(),
                    sealed: false,
                    packed: None,
                    localflags: AtomicU8::new(0),
                    keyed: false,
                    created: made,
                },
            );
        };

        put(&dn);
        let first = name_of(&dn);
        // The path is repointed — deleted and recreated — inside the same second.
        put(&dn);
        let second = name_of(&dn);

        assert_eq!(first.created, second.created, "the same second, which is the hard case");
        assert_ne!(first.object, second.object, "and still different names");
        assert_ne!(first, second, "so a reference to the first cannot resolve to the second");
    }

    /// A stream in a test object. `records` is `None` for the one still being appended to,
    /// which is what the sentinel means on the real thing.
    ///
    /// ⚠️ **No first record to give it**: where a stream starts in an object is the object's
    /// to work out by summing what came before (§17.33.1), so a test builds the list and the
    /// positions follow.
    fn held(id: u32, sn: u64, records: Option<u64>) -> Stream {
        Stream {
            records: records.map(SRoff::new).unwrap_or(SRoff::NONE),
            ..Stream::new(StreamId::new(id), SnId::new(sn), TimeSec::new(1_000_000))
        }
    }

    fn install(dn: &DN, stream: Stream) -> StreamId {
        dn.install_stream(stream)
    }

    fn install_object(dn: &DN, name: &str, mut object: Object) {
        let mut state = dn.state_write();
        let framing = object.framing;
        let ids = object
            .stream_ids(&state.stream_table, test_object_stream_list_table(), test_tree_pool())
            .collect();
        let streams = ObjectStreams::from_ids(
            &state.object_stream_lists,
            &state.reference_tree_pool,
            &mut object.deletion,
            ids,
            |id| measure_object_stream(id, &state.stream_table, framing),
            |id| measure_object_stream_extent_count(id, &state.stream_table),
        )
        .expect("test object sidecar belongs to the DN");
        object.streams = streams;
        assert!(
            state.object_table.insert(Box::from(name), object).is_none(),
            "test object name is unique"
        );
    }

    fn grown_streams() -> Vec<Stream> {
        vec![held(0, 0, Some(0)), held(1, 0, Some(100)), held(2, 1, Some(50)), held(3, 2, None)]
    }

    use std::mem::size_of;

    #[test]
    fn stream_references_and_counts_are_four_bytes() {
        assert_eq!(size_of::<StreamId>(), 4);
        assert_eq!(size_of::<Stream>(), 56);
        assert_eq!(size_of::<AtomicU32>(), 4);
    }

    #[test]
    fn stream_pool_uses_stream_id_as_slot_and_reclaims_after_gc() {
        let mut table = StreamTable::new().unwrap();
        let id = StreamId::new(5);
        table.install(Stream::new(id, SnId::new(2), TimeSec::new(10))).unwrap();
        assert_eq!(table.len(), 6);
        assert_eq!(table[id.get() as usize].id, id);
        assert!(table[0].deletion.retired(), "skipped IDs start vacant");

        table[id.get() as usize].deletion = Flags::vacant();
        table.retire(id);
        assert!(!table.can_reserve(id), "deleted slots wait for the global GC pass");
        table.advance(10);
        table.advance(11);
        table.reclaim_ready();
        assert!(table.can_reserve(id));
        table.install(Stream::new(id, SnId::new(3), TimeSec::new(11))).unwrap();
        assert_eq!(table[id.get() as usize].sn, SnId::new(3));
        assert_eq!(table[id.get() as usize].created, TimeSec::new(11));
    }

    use super::*;
    use common::info::{Shape, StreamRow, UNKNOWN};

    fn test_tree_pool() -> &'static ReferenceTreePool {
        static POOL: std::sync::OnceLock<ReferenceTreePool> = std::sync::OnceLock::new();
        POOL.get_or_init(|| ReferenceTreePool::new(128).expect("test reference tree pool"))
    }

    fn test_object_stream_list_table() -> &'static ObjectStreamListTable {
        static LISTS: std::sync::OnceLock<ObjectStreamListTable> = std::sync::OnceLock::new();
        LISTS.get_or_init(|| {
            ObjectStreamListTable::new().expect("test object stream-list sidecar table")
        })
    }

    fn test_object_streams(
        ids: Vec<StreamId>,
        table: &[Stream],
        framing: Framing,
        flags: &mut Flags,
    ) -> ObjectStreams {
        ObjectStreams::from_ids(
            test_object_stream_list_table(),
            test_tree_pool(),
            flags,
            ids,
            |id| measure_object_stream(id, table, framing),
            |id| measure_object_stream_extent_count(id, table),
        )
        .expect("test object stream references")
    }

    fn test_detailed(
        object: &Object,
        table: &[Stream],
        range: RangeId,
        dn: DnId,
        want: &Want,
        limit: u64,
    ) -> Option<Levelled> {
        super::detailed(
            object,
            table,
            test_object_stream_list_table(),
            test_tree_pool(),
            range,
            dn,
            want,
            limit,
        )
    }

    fn test_describe_at(
        object: &Object,
        table: &[Stream],
        range: RangeId,
        dn: DnId,
        record: Option<ORoff>,
        want: &Want,
        limit: u64,
    ) -> Option<Answering> {
        super::describe_at(
            object,
            table,
            test_object_stream_list_table(),
            test_tree_pool(),
            range,
            dn,
            record,
            want,
            limit,
        )
    }
    use common::range::Start;
    use common::testing;

    #[test]
    fn pending_event_table_sets_and_clears_object_hint() {
        let events = PendingEvents::new();
        let localflags = AtomicU8::new(0);
        let key = (ObjectId::FIRST, TimeSec::new(10));
        assert!(events.get(key).is_none());

        let started = events.start(key, &localflags, APPEND_IN_PROGRESS);
        assert_ne!(localflags.load(Ordering::Acquire) & APPEND_IN_PROGRESS, 0);
        let found = events.get(key).expect("event is discoverable while pending");
        assert!(Arc::ptr_eq(&started, &found));

        let finished = events
            .finish(key, &localflags, APPEND_IN_PROGRESS)
            .expect("event is removed at completion");
        assert!(Arc::ptr_eq(&started, &finished));
        assert_eq!(localflags.load(Ordering::Acquire) & APPEND_IN_PROGRESS, 0);
        assert!(events.get(key).is_none());
    }

    #[test]
    fn object_event_queues_and_replays_completion() {
        let event = Arc::new(ObjectEvent::new());
        let (first_wire, mut first_reader) = testing::link();
        let first = Reply::new_test(Arc::new(common::server::Out::direct(first_wire)));
        assert!(event.subscribe(first, true));

        let answer = Resp::error(Status::BadRequest, "finished");
        assert_eq!(event.fire(answer.clone()), 1);
        assert_eq!(first_reader.response().unwrap().status, Status::BadRequest);
        assert_eq!(event.fire(answer), 0);

        let (late_wire, mut late_reader) = testing::link();
        let late = Reply::new_test(Arc::new(common::server::Out::direct(late_wire)));
        assert!(!event.subscribe(late, true));
        assert_eq!(late_reader.response().unwrap().status, Status::BadRequest);
    }

    #[test]
    fn object_pool_reclaims_under_raft_x_lock() {
        let dn = DN::new(testing::dn_config(), DnId::FIRST, RangeId::FIRST);
        let (first, second) = {
            let mut objects = dn.objects_mut();
            objects.insert(Box::from("/first"), Object::blank());
            let first = objects.index_of("/first").unwrap();
            drop(objects.remove("/first").unwrap());
            objects.insert(Box::from("/second"), Object::blank());
            let second = objects.index_of("/second").unwrap();
            assert_ne!(first, second, "deleted slots wait for Raft reclamation");
            (first, second)
        };

        let mut state = dn.state_write();
        raft::execution::Application::reclaim(&mut *state);
        drop(state);

        let mut objects = dn.objects_mut();
        objects.insert(Box::from("/third"), Object::blank());
        assert_eq!(objects.index_of("/third"), Some(first));
        assert_ne!(first, second);
    }

    /// A legitimate empty object, which has no stream rows until its first append.
    fn half_made(dn: &DN, name: &str) {
        dn.objects_mut().insert(
            Box::from(name),
            Object {
                retired_next: AtomicU32::new(u32::MAX),
                deletion: Flags::default(),
                purge_only: false,
                id: ObjectId::new(1),
                framing: Framing::Lf,
                streams: ObjectStreams::new(),
                sealed: false,
                packed: None,
                localflags: AtomicU8::new(0),
                keyed: false,
                created: TimeSec::new(1_000_000),
            },
        );
    }

    /// An object without a stream is described with a zero stream count.
    #[test]
    fn object_without_stream_is_described_in_dn_only_reads() {
        let dn = DN::new(testing::dn_config(), DnId::new(0), RangeId::new(0));
        half_made(&dn, "/half");
        let args = dn.look("/half").expect("an empty object is still an object");
        let (described, _) = Described::of_args(&args).expect("a row");
        let described = described.expect("an object");
        assert!(described.stream.stream.is_none());
        assert!(described.sn.is_none());
        let levelled = {
            let state = dn.state_read();
            test_detailed(
                state.object_table.get("/half").unwrap(),
                &state.stream_table,
                dn.mine,
                dn.dn,
                &Want::plain().with(Detail::Counts).with(Detail::Streams),
                100,
            )
            .expect("detailed empty-object answer")
        };
        let (shape, rows) = read_back(&flat(levelled));
        assert_eq!(shape.streams, StreamId::FIRST, "the stream count is zero");
        assert!(rows.is_empty(), "there are no stream rows");

        // Once the stream is named it describes normally.
        let stream = install(&dn, held(7, 0, None));
        dn.objects_mut().get_mut("/half").unwrap().streams = ObjectStreams::with_tail(stream);
        let args = dn.look("/half").expect("an object");
        // ⚠️ Read through the shape rather than by index: the stream is a whole name now
        // (#109), so its id is no longer argument one, and an index would have gone on
        // asserting about whatever moved into that slot.
        let (described, _) = Described::of_args(&args).expect("a row");
        assert_eq!(described.expect("an object").stream.stream, StreamId::new(7), "its stream");
    }

    /// Accepted collisions keep and reuse the already-declared stream identity.
    #[test]
    fn accepted_create_collision_reuses_existing_stream() {
        let dn = DN::new(testing::dn_config(), DnId::new(0), RangeId::new(0));
        let original = DnCreateRow {
            name: "/same".into(),
            id: ObjectId::new(0),
            keyed: false,
            framing: Framing::Lf,
            created: TimeSec::new(500),
            stream: StreamId::new(0),
            sn: SnId::new(1),
            packed: None,
        };
        assert!(
            dn.apply_create(DnCreateCmd {
                rows: vec![original.clone()],
                flags: AppendFlags::default(),
                done: None,
            })
            .unwrap()
            .is_none()
        );

        let candidate = DnCreateRow {
            id: ObjectId::new(1),
            stream: StreamId::new(1),
            created: TimeSec::new(501),
            ..original.clone()
        };
        assert!(
            dn.apply_create(DnCreateCmd {
                rows: vec![candidate.clone()],
                flags: AppendFlags::default(),
                done: None,
            })
            .unwrap()
            .is_none()
        );
        assert_eq!(dn.objects.load(Ordering::Relaxed), 1);
        assert_eq!(dn.streams().len(), 1);
        assert_eq!(dn.objects()["/same"].id, original.id);

        let wanted = [Wanted { name: "/same".into(), keyed: false, framing: Framing::Lf }];
        let (by_sn, made) = dn.create_targets(&wanted, &[candidate]).unwrap();
        assert_eq!(made, 0);
        assert_eq!(
            by_sn[&SnId::new(1)],
            [StreamName { range: dn.mine, stream: original.stream, created: original.created }]
        );
    }

    /// An object grows streams, and the record ranges are what make its numbering
    /// continuous across them. This is the arithmetic the DN answers reads with.
    #[test]
    fn an_objects_streams_carry_on_from_one_another() {
        let table =
            vec![held(0, 0, Some(0)), held(1, 0, Some(10)), held(2, 0, Some(5)), held(3, 0, None)];
        let mut lists = ObjectStreamListTable::new().expect("test object stream-list table");
        let mut object = Object {
            retired_next: AtomicU32::new(u32::MAX),
            deletion: Flags::default(),
            purge_only: false,
            id: ObjectId::new(1),
            framing: Framing::Lf,
            streams: ObjectStreams::new(),
            sealed: false,
            packed: None,
            localflags: AtomicU8::new(0),
            keyed: false,
            created: TimeSec::new(1_000_000),
        };
        // Two sealed streams and one still open.
        object.add_stream(&mut lists, test_tree_pool(), &table, StreamId::new(1)).unwrap();
        object.add_stream(&mut lists, test_tree_pool(), &table, StreamId::new(2)).unwrap();
        object.add_stream(&mut lists, test_tree_pool(), &table, StreamId::new(3)).unwrap();

        assert_eq!(
            object.holding(&table, &lists, test_tree_pool(), ORoff::new(0)).unwrap().1.id,
            StreamId::new(1)
        );
        assert_eq!(
            object.holding(&table, &lists, test_tree_pool(), ORoff::new(9)).unwrap().1.id,
            StreamId::new(1)
        );
        assert_eq!(
            object.holding(&table, &lists, test_tree_pool(), ORoff::new(10)).unwrap().1.id,
            StreamId::new(2)
        );
        assert_eq!(
            object.holding(&table, &lists, test_tree_pool(), ORoff::new(14)).unwrap().1.id,
            StreamId::new(2)
        );
        assert_eq!(
            object.holding(&table, &lists, test_tree_pool(), ORoff::new(15)).unwrap().1.id,
            StreamId::new(3)
        );
        // Past everything sealed goes to the open stream, whose reach is not known
        // here — the SN and EN say whether the record is really there.
        assert_eq!(
            object.holding(&table, &lists, test_tree_pool(), ORoff::new(1000),).unwrap().1.id,
            StreamId::new(3)
        );
        // And an append always goes to the last.
        assert_eq!(object.last(&table, &lists, test_tree_pool()).unwrap().1.id, StreamId::new(3));
        assert!(!object.append_blocked());
    }

    /// An object with three streams, two sealed and one still growing.
    fn grown() -> Object {
        let mut deletion = Flags::default();
        let streams = test_object_streams(
            vec![StreamId::new(1), StreamId::new(2), StreamId::new(3)],
            &grown_streams(),
            Framing::Lf,
            &mut deletion,
        );
        Object {
            retired_next: AtomicU32::new(u32::MAX),
            deletion,
            purge_only: false,
            id: ObjectId::new(1),
            framing: Framing::Lf,
            streams,
            sealed: false,
            packed: None,
            localflags: AtomicU8::new(0),
            keyed: false,
            created: TimeSec::new(1_000_000),
        }
    }

    /// What a caller sees, with no SN asked — so every stream row says `given` zero.
    fn flat(levelled: Levelled) -> Vec<Arg> {
        levelled.args()
    }

    fn read_back(args: &[Arg]) -> (Shape, Vec<StreamRow>) {
        let (shape, rest) = Shape::of_args(args).expect("a shape");
        let (_, rest) = Described::of_args(rest).expect("an object");
        let (rows, rest) = StreamRow::some_of_args(rest, shape.given.number()).expect("streams");
        assert!(rest.is_empty(), "and nothing left over");
        (shape, rows)
    }

    fn scoped_summary(base: ORoff) -> (Levelled, ExtentRun, ExtentRow) {
        let want = Want::plain().with(Detail::Streams).with(Detail::Counts);
        let mut summary =
            test_detailed(&grown(), &grown_streams(), RangeId::new(0), DnId::new(0), &want, 100)
                .unwrap();
        summary.rows.truncate(1);
        summary.rows[0].first_record = base;
        summary.shape.given = StreamId::new(1);
        summary.shape.entries = 2;
        let run = ExtentRun {
            stream: summary.rows[0].stream,
            totals: common::info::Totals {
                extents: ExtentId::new(2),
                logical: SLoff::new(100),
                compressed: SCoff::new(80),
            },
            given: ExtentId::new(1),
            next: SRoff::new((1 << 32) + 20),
        };
        let extent = ExtentRow {
            sn: summary.rows[0].sn,
            id: ExtentId::new(3),
            created: TimeSec::new(100),
            first_record: SRoff::new((1 << 32) + 7),
            first_logical: SLoff::new((1 << 32) + 7),
            ordinal: 0,
            records: common::offset::ERoff::new(13),
            logical: common::offset::ELoff::new(100),
            length: common::offset::ECoff::new(80),
            disks: vec![],
            selected: None,
        };
        (summary, run, extent)
    }

    #[test]
    fn listing_positions_preserve_each_occurrence_and_order() {
        let base = ORoff::new(1 << 40);
        let (summary, _, _) = scoped_summary(base);
        let mut rows = vec![summary.rows[0].clone(); 4];
        rows[1].first_record = base.plus(ORoff::new(43)).unwrap();
        rows[2].sn = SnId::new(99);
        let from = base.plus(ORoff::new(50)).unwrap();
        let groups = extent_asks(RangeId::FIRST, &rows, from);
        let asked = &groups[&rows[0].sn];
        assert_eq!(asked.iter().map(|ask| ask.row).collect::<Vec<_>>(), vec![0, 1, 3]);
        assert_eq!(asked.iter().map(|ask| ask.range.start).collect::<Vec<_>>(), vec![50, 7, 50]);
        assert_eq!(groups[&SnId::new(99)][0].row, 2);
        assert_eq!(stream_start(ORoff::ZERO, base), SRoff::ZERO);
        let request = ask_extents(asked, 3, true);
        let (mut reader, _) = structure(&request.args(), Op::ListExtents, "listing").unwrap();
        let listing = Listing::read_payload(&mut reader).unwrap();
        reader.done().unwrap();
        assert_eq!(listing.limit, 3);
        assert!(listing.instances);
        assert_eq!(listing.at.len(), 3, "identical requests are not combined");
        assert_eq!(listing.at[0], listing.at[2]);
        let mut encoded = common::StructWriter::new();
        listing.write_payload(&mut encoded);
        let args = [encoded.finish(Op::ListExtents)];
        let (mut reader, _) = structure(&args, Op::ListExtents, "listing").unwrap();
        assert_eq!(Listing::read_payload(&mut reader).unwrap(), listing);
        reader.done().unwrap();
    }

    fn summary_contents(args: &[Arg]) -> (Shape, Vec<(StreamRow, Vec<ExtentRow>)>) {
        let (shape, rest) = Shape::of_args(args).unwrap();
        let (_, mut rest) = Described::of_args(rest).unwrap();
        let mut rows = Vec::new();
        for _ in 0..shape.given.number() {
            let (row, after) = StreamRow::of_args(rest).unwrap();
            let (extents, after) = ExtentRow::some_of_args(after, row.given.number()).unwrap();
            rows.push((row, extents));
            rest = after;
        }
        assert!(rest.is_empty());
        (shape, rows)
    }

    #[test]
    fn replies_fill_original_slots_without_unifying_repeated_streams() {
        let base = ORoff::new(1 << 40);
        let (summary, run, extent) = scoped_summary(base);
        let mut rows = vec![summary.rows[0].clone(); 3];
        rows[1].sn = SnId::new(99);
        rows[2].first_record = base.plus(ORoff::new(40)).unwrap();
        let groups = extent_asks(RangeId::FIRST, &rows, base.plus(ORoff::new(50)).unwrap());
        let mut slots = vec![None; 3];
        let answer = |starts: &[u64]| {
            let mut args = Vec::new();
            for &start in starts {
                args.extend(run.args());
                args.extend(ExtentRow { first_record: SRoff::new(start), ..extent.clone() }.args());
            }
            args
        };
        // The second SN finishes first. The first and third requests have the same stream ID.
        receive_extents(&mut slots, &groups[&SnId::new(99)], &answer(&[50])).unwrap();
        assert!(slots[0].is_none() && slots[2].is_none());
        receive_extents(&mut slots, &groups[&rows[0].sn], &answer(&[50, 10])).unwrap();
        let starts: Vec<_> =
            slots.iter().map(|slot| slot.as_ref().unwrap().1[0].first_record).collect();
        assert_eq!(starts, vec![SRoff::new(50), SRoff::new(50), SRoff::new(10)]);
        assert!(
            receive_extents(&mut slots, &groups[&rows[0].sn], &answer(&[50])).is_err(),
            "missing replies must not silently reuse another occurrence"
        );
    }

    #[test]
    fn detailed_reads_report_an_sn_stream_mismatch_as_pending() {
        let name = StreamName {
            range: RangeId::new(4),
            stream: StreamId::new(7),
            created: TimeSec::new(500),
        };
        let asked = [ExtentAsk { row: 0, name, range: InfoRange::full() }];
        let answer =
            pending_stream_answer(Resp::error(Status::NotFound, format!("no {name}")), &asked);
        assert_eq!(answer.status, Status::NotFound);
        let expected = format!("pending: DN declares {name}, but SN has not created it");
        assert_eq!(answer.message(), Some(expected));

        let deleted = Resp::error(Status::NotFound, "stream is deleted");
        assert_eq!(pending_stream_answer(deleted.clone(), &asked), deleted);
    }

    #[test]
    fn combined_sn_responses_are_trimmed_to_one_object_budget() {
        let base = ORoff::new(1 << 40);
        let (mut summary, mut run, extent) = scoped_summary(base);
        run.next = SRoff::NONE;
        let mut second = summary.rows[0].clone();
        second.sn = SnId::new(99);
        second.stream = StreamId::new(99);
        second.first_record = base.plus(ORoff::new(1 << 35)).unwrap();
        let next = second.first_record;
        let other = ExtentRun { stream: second.stream, ..run.clone() };
        summary.rows.push(second);
        summary.shape.given = StreamId::new(2);
        summary.shape.entries = 3;
        let extents = vec![ExtentRow { first_record: SRoff::ZERO, ..extent.clone() }, extent];
        let replies = vec![Some((run, extents.clone())), Some((other, extents))];
        let args = merge_object_info(summary, &replies, 4);
        let (shape, rows) = summary_contents(&args);
        assert_eq!(shape.entries, 4);
        assert_eq!(shape.extents, OEoff::new(4), "retain SN counts, not the two returned rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1.len(), 2);
        assert_eq!(shape.next, next);
    }

    #[test]
    fn shared_streams_are_reported_for_every_reference_and_trimmed_after_collection() {
        let base = ORoff::new(1 << 40);
        let (mut summary, mut run, extent) = scoped_summary(base);
        run.next = SRoff::NONE;
        run.totals.extents = ExtentId::new(1);
        let mut second = summary.rows[0].clone();
        second.first_record = base.plus(ORoff::new(1 << 35)).unwrap();
        summary.rows.push(second);
        summary.shape.given = StreamId::new(2);
        summary.shape.entries = 3;
        let runs = vec![Some((run, vec![extent.clone()]))];
        let runs = vec![runs[0].clone(), runs[0].clone()];
        let full = merge_object_info(summary, &runs, 100);
        let (shape, rows) = summary_contents(&full);
        assert_eq!(shape.extents, OEoff::new(2));
        assert_eq!(shape.entries, 5);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].1, vec![visible_extent(&extent)]);
        assert_eq!(rows[1].1, vec![visible_extent(&extent)]);
        let trimmed = common::info::limit_object_info(&full, 4).unwrap();
        let (shape, rows) = summary_contents(&trimmed);
        assert_eq!(shape.entries, 4);
        assert_eq!(shape.extents, OEoff::new(2), "counts survive trimming");
        assert_eq!(rows[1].1.len(), 0);
        assert_eq!(
            shape.next,
            rows[1].0.first_record.plus(ORoff::from_stream(extent.first_record)).unwrap()
        );
    }

    #[test]
    fn resumed_summary_counts_all_extents_but_reports_only_the_requested_suffix() {
        let base = ORoff::new(1 << 40);
        let (summary, mut run, extent) = scoped_summary(base);
        run.next = SRoff::NONE;
        let from = base.plus(ORoff::from_stream(extent.first_record)).unwrap();
        let groups = extent_asks(RangeId::FIRST, &summary.rows, from);
        assert_eq!(groups[&summary.rows[0].sn][0].range.start, extent.first_record.number());
        let runs = vec![Some((run, vec![extent.clone()]))];
        let args = merge_object_info(summary, &runs, 3);
        let (shape, rows) = summary_contents(&args);
        assert_eq!(shape.extents, OEoff::new(2));
        assert_eq!(shape.entries, 3);
        assert_eq!(rows[0].1, vec![visible_extent(&extent)]);
        assert_eq!(shape.next, ORoff::NONE);
    }

    #[test]
    fn batch_repeats_shared_summaries_and_uses_sn_counts_even_without_room_for_extents() {
        let base = ORoff::new(1 << 40);
        let (summary, mut run, extent) = scoped_summary(base);
        run.next = SRoff::NONE;
        run.totals.extents = ExtentId::new(1);
        let piece = flat(summary);
        let mut args = Batch { asked: 2, given: 2, entries: 4, next: UNKNOWN }.args();
        args.extend(piece.clone());
        args.extend(piece);
        let runs = vec![Some((run, vec![extent.clone()]))];
        let runs = vec![runs[0].clone(), runs[0].clone()];
        let response = merge_batch_info(args.clone(), &runs, &[InfoRange::full(); 2], 6);
        assert_eq!(response.status, Status::Ok);
        let (batch, rest) = Batch::of_args(response.args()).unwrap();
        assert_eq!((batch.given, batch.entries, batch.next), (2, 6, UNKNOWN));
        for piece in Batch::pieces(rest, batch.given).unwrap() {
            let (shape, rows) = summary_contents(piece);
            assert_eq!(shape.extents, OEoff::new(1));
            assert_eq!(rows[0].1, vec![visible_extent(&extent)]);
        }
        let response = merge_batch_info(args, &runs, &[InfoRange::full(); 2], 2);
        let (batch, rest) = Batch::of_args(response.args()).unwrap();
        assert_eq!((batch.given, batch.entries, batch.next), (1, 2, 0));
        let (shape, rows) = summary_contents(rest);
        assert_eq!(shape.extents, OEoff::new(1));
        assert!(rows[0].1.is_empty());
        assert_eq!(shape.next, base.plus(ORoff::from_stream(extent.first_record)).unwrap());
    }

    fn visible_extent(extent: &ExtentRow) -> ExtentRow {
        ExtentRow {
            first_logical: SLoff::of_number(
                extent.first_logical.number() + extent.first_record.number(),
            )
            .unwrap(),
            logical: common::offset::ELoff::of_number(
                extent.logical.number() + extent.records.number(),
            )
            .unwrap(),
            selected: Some(InfoRange {
                metric: InfoMetric::Records,
                start: 0,
                length: extent.records.number(),
            }),
            ..extent.clone()
        }
    }

    fn assert_scoped_summary(args: &[Arg], base: ORoff, expected: &ExtentRow) -> Shape {
        let (shape, rest) = Shape::of_args(args).unwrap();
        let (_, rest) = Described::of_args(rest).unwrap();
        let (stream, rest) = StreamRow::of_args(rest).unwrap();
        let (extent, rest) = ExtentRow::of_args(rest).unwrap();
        assert!(rest.is_empty());
        assert_eq!(stream.first_record, base);
        assert_eq!(
            extent,
            visible_extent(expected),
            "DN preserves extent coordinates and translates the size to LF framing"
        );
        shape
    }

    #[test]
    fn object_summary_keeps_extent_positions_stream_local_but_rebases_continuation() {
        let base = ORoff::new(1 << 40);
        let (summary, run, extent) = scoped_summary(base);
        let next = base.plus(ORoff::from_stream(run.next)).unwrap();
        let runs = vec![Some((run, vec![extent.clone()]))];
        let args = merge_object_info(summary, &runs, 100);
        let shape = assert_scoped_summary(&args, base, &extent);
        assert_eq!(shape.next, next, "object continuation still includes the stream base");
    }

    #[test]
    fn batch_summary_keeps_extent_positions_stream_local_for_each_object() {
        let mut body = Vec::new();
        let mut runs = Vec::new();
        let mut expected = Vec::new();
        for i in 0..2 {
            let base = ORoff::new((1 << 40) + i * 1000);
            let (mut summary, mut run, extent) = scoped_summary(base);
            run.totals.extents = ExtentId::new(1);
            run.next = SRoff::NONE;
            run.stream = StreamId::new(i as u32);
            summary.rows[0].stream = run.stream;
            body.extend(flat(summary));
            runs.push(Some((run, vec![extent.clone()])));
            expected.push((base, extent));
        }
        let mut args = Batch { asked: 2, given: 2, entries: 4, next: UNKNOWN }.args();
        args.extend(body);
        let response = merge_batch_info(args, &runs, &[InfoRange::full(); 2], 100);
        assert_eq!(response.status, Status::Ok);
        let (batch, rest) = Batch::of_args(response.args()).unwrap();
        let pieces = Batch::pieces(rest, batch.given).unwrap();
        assert_eq!(pieces.len(), expected.len());
        for (piece, (base, extent)) in pieces.iter().zip(expected) {
            assert_scoped_summary(piece, base, &extent);
        }
    }

    /// Wanting nothing asks for no levels at all, so the caller gets the row that
    /// predates the field — which is what keeps every existing caller and §17.5g's
    /// baseline.
    #[test]
    fn wanting_nothing_answers_the_bare_row() {
        assert!(
            test_detailed(
                &grown(),
                &grown_streams(),
                RangeId::new(0),
                DnId::new(0),
                &Want::plain(),
                100
            )
            .is_none(),
            "nothing levelled to build"
        );
        let object = grown();
        match test_describe_at(
            &object,
            &grown_streams(),
            RangeId::new(0),
            DnId::new(0),
            None,
            &Want::plain(),
            100,
        )
        .expect("an answer")
        {
            Answering::Plain(args) => {
                assert_eq!(args.len(), Described::ARGS);
                assert!(Described::of_args(&args).expect("a row").0.is_some());
            }
            Answering::Levelled(_) => panic!("no detail was asked for"),
        }
    }

    /// The counts are exact even when the detail is not, which is what lets a caller
    /// compute the requests it has not made yet (§9.1.3.2).
    #[test]
    fn the_counts_are_exact_while_the_detail_is_capped() {
        let want = Want::plain().with(Detail::Streams).with(Detail::Counts);
        // Two entries: one for the object, so room for one stream.
        let args = flat(
            test_detailed(
                &grown(),
                &grown_streams(),
                RangeId::new(0),
                DnId::new(0),
                &Want { limit: 2, ..want },
                100,
            )
            .expect("an answer"),
        );
        let (shape, rows) = read_back(&args);
        assert_eq!(shape.streams, StreamId::new(3), "how many there are");
        assert_eq!((shape.given, rows.len()), (StreamId::new(1), 1), "how many are described");
        assert_eq!(shape.entries, 2, "the object and one stream");
        assert_eq!(shape.next, ORoff::new(100), "and where to carry on");
        assert!(shape.more());
    }

    /// ⚠️ The continuation is a record number, so resuming from it describes the next
    /// stream and not the same one again — §9.1.3's whole scheme in one assertion.
    #[test]
    fn resuming_from_the_continuation_makes_progress() {
        let want = Want::plain().with(Detail::Streams).with(Detail::Counts);
        let object = grown();
        let mut at = ORoff::ZERO;
        let mut seen = Vec::new();
        for _ in 0..8 {
            let args = flat(
                test_detailed(
                    &object,
                    &grown_streams(),
                    RangeId::new(0),
                    DnId::new(0),
                    &Want { limit: 2, from: Start::Record(at), ..want },
                    100,
                )
                .expect("an answer"),
            );
            let (shape, rows) = read_back(&args);
            seen.extend(rows.iter().map(|row| row.stream));
            if !shape.more() {
                break;
            }
            assert!(shape.next > at, "a continuation that does not advance is a livelock");
            at = shape.next;
        }
        assert_eq!(
            seen,
            vec![StreamId::new(1), StreamId::new(2), StreamId::new(3)],
            "every stream, once, in order"
        );
    }

    /// The configured cap and the request's cap are both honoured, whichever is
    /// smaller — a request may ask for less and may not ask for more.
    #[test]
    fn the_smaller_of_the_two_caps_wins() {
        let want = Want::plain().with(Detail::Streams);
        let given = |asked, configured| {
            let args = flat(
                test_detailed(
                    &grown(),
                    &grown_streams(),
                    RangeId::new(0),
                    DnId::new(0),
                    &Want { limit: asked, ..want },
                    configured,
                )
                .expect("an answer"),
            );
            read_back(&args).0.given.number()
        };
        assert_eq!(given(0, 3), 2, "no request cap, so the configured one: object plus two");
        assert_eq!(given(2, 100), 1, "the request asks for less");
        assert_eq!(given(100, 2), 1, "and may not ask for more");
    }

    /// ⚠️ A stream still being appended to reports UNKNOWN rather than zero, because
    /// how far it reaches is not the DN's to say — and a sealed stream holding
    /// nothing would be a real zero (§8.1.6.3, #90).
    #[test]
    fn the_growing_stream_says_unknown_and_not_zero() {
        let want = Want::plain().with(Detail::Streams);
        let args = flat(
            test_detailed(
                &grown(),
                &grown_streams(),
                RangeId::new(0),
                DnId::new(0),
                &Want { limit: 100, ..want },
                100,
            )
            .expect("an answer"),
        );
        let (_, rows) = read_back(&args);
        assert_eq!(rows[0].records, SRoff::new(100));
        assert_eq!(rows[2].records, SRoff::NONE, "the one being appended to");
        assert_ne!(rows[2].records, SRoff::ZERO, "which is not a count of none");
    }

    /// Counts without streams is a legitimate question: how big is this object,
    /// without the rows. ⚠️ And it still says where the rows would start — see §17.24.2
    /// for why saying `nothing more` there was wrong.
    #[test]
    fn counts_alone_bring_no_rows_but_say_where_rows_start() {
        let want = Want::plain().with(Detail::Counts);
        let args = flat(
            test_detailed(&grown(), &grown_streams(), RangeId::new(0), DnId::new(0), &want, 100)
                .expect("an answer"),
        );
        let (shape, rows) = read_back(&args);
        assert_eq!(
            (shape.streams, shape.given, shape.entries),
            (StreamId::new(3), StreamId::FIRST, 1)
        );
        assert!(rows.is_empty());
        assert!(shape.more(), "three streams it did not describe is not nothing more");
        assert_eq!(shape.next, ORoff::ZERO, "and a listing would start at the first of them");
    }

    /// A DN holding `count` objects named `/n0`, `/n1`, and so on.
    fn with_objects(count: u64) -> Arc<DN> {
        let dn = Arc::new(DN::new(testing::dn_config(), DnId::new(0), RangeId::new(0)));
        for n in 0..count {
            let name = format!("/n{n}");
            let stream = install(&dn, held(n as u32 + 1, 0, None));
            dn.objects_mut().insert(
                Box::from(name.as_str()),
                Object {
                    retired_next: AtomicU32::new(u32::MAX),
                    deletion: Flags::default(),
                    purge_only: false,
                    id: ObjectId::new(n as u32 + 1),
                    framing: Framing::Lf,
                    streams: ObjectStreams::with_tail(stream),
                    sealed: false,
                    packed: None,
                    localflags: AtomicU8::new(0),
                    keyed: false,
                    created: TimeSec::new(1_000_000),
                },
            );
        }
        dn
    }

    fn batch_of(dn: &Arc<DN>, names: &[&str], want: Option<Want>) -> Resp {
        let mut payload = StructWriter::new();
        payload.number_u64(names.len() as u64);
        for name in names {
            payload.text(name);
        }
        if let Some(want) = want {
            payload.flag(true);
            want.write(&mut payload);
        } else {
            payload.flag(false);
        }
        let request = Req::new(Op::BatchInfo).structure(payload);
        dn.info_many(&request)
    }

    /// The limit stops a batch at a **name boundary**, and the answer says how many names it
    /// covered rather than leaving a caller to count rows against its question.
    #[test]
    fn a_batch_stops_at_a_name_and_says_where() {
        // The test config allows 8 entries, so 8 of ten names at one entry each.
        let dn = with_objects(10);
        let names: Vec<String> = (0..10).map(|n| format!("/n{n}")).collect();
        let borrowed: Vec<&str> = names.iter().map(String::as_str).collect();
        let answer = batch_of(&dn, &borrowed, None);
        assert_eq!(answer.status, Status::Ok);

        let (covered, rest) = Batch::of_args(answer.args()).expect("a batch header");
        assert_eq!(covered.asked, 10);
        assert_eq!(covered.given, 8, "the configured limit, spent one per object");
        assert_eq!(covered.entries, 8);
        assert_eq!(covered.next, 8, "so the caller asks about its own names from index 8");
        assert!(covered.more());
        let rows = Described::all_of_args(rest).expect("rows");
        assert_eq!(rows.len(), 8, "and the rows match what it said");
        assert!(rows.iter().all(Option::is_some));
    }

    /// A batch that fits says so, and its continuation is UNKNOWN rather than one past the end.
    #[test]
    fn a_batch_that_fits_says_there_is_no_more() {
        let dn = with_objects(3);
        let answer = batch_of(&dn, &["/n0", "/n1", "/n2"], None);
        let (covered, rest) = Batch::of_args(answer.args()).expect("a batch header");
        assert_eq!((covered.asked, covered.given, covered.next), (3, 3, UNKNOWN));
        assert!(!covered.more());
        assert_eq!(Described::all_of_args(rest).expect("rows").len(), 3);
    }

    /// A name nobody took still occupies a row, so rows line up with names — and it costs an
    /// entry, since the answer carried it.
    #[test]
    fn a_missing_name_costs_a_row_and_an_entry() {
        let dn = with_objects(2);
        let answer = batch_of(&dn, &["/n0", "/nothing", "/n1"], None);
        let (covered, rest) = Batch::of_args(answer.args()).expect("a batch header");
        assert_eq!((covered.given, covered.entries), (3, 3));
        let rows = Described::all_of_args(rest).expect("rows");
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1], None, "the gap, in its place");
        assert_eq!(rows.iter().flatten().count(), 2);
    }

    /// Asking for streams makes each name cost more than one entry, so fewer names fit — which
    /// is the limit being one number over the whole answer rather than a count of objects.
    #[test]
    fn detail_makes_a_name_cost_more_so_fewer_fit() {
        let dn = with_objects(10);
        let names: Vec<String> = (0..10).map(|n| format!("/n{n}")).collect();
        let borrowed: Vec<&str> = names.iter().map(String::as_str).collect();
        let want = Want::plain().with(Detail::Streams).with(Detail::Counts);
        let answer = batch_of(&dn, &borrowed, Some(want));
        let (covered, _) = Batch::of_args(answer.args()).expect("a batch header");
        assert_eq!(covered.given, 4, "an object plus its one stream, so two entries each");
        assert_eq!(covered.entries, 8, "and the limit is what bounds it");
        assert!(covered.more());
    }

    /// ⚠️ At least one name is always described, even when it alone exceeds the limit — or a
    /// caller with a small cap makes no progress and retries for ever (§9.1.3.6's rule, on the
    /// other level).
    #[test]
    fn one_name_always_comes_back() {
        let dn = with_objects(3);
        let want = Want { limit: 1, ..Want::plain().with(Detail::Streams) };
        let answer = batch_of(&dn, &["/n0", "/n1", "/n2"], Some(want));
        let (covered, _) = Batch::of_args(answer.args()).expect("a batch header");
        assert_eq!(covered.given, 1, "one name, whatever it cost");
        // ⚠️ Not 1. That name got its object row and none of its streams, so the caller has to come
        // back to *it* — resuming at name 1 would drop the rest of name 0 without saying so.
        assert_eq!(covered.next, 0, "and the caller carries on from the name still owed to it");
    }

    /// ⚠️ A levelled batch holding a name that is not there is still readable: every name begins
    /// with a shape, present or not, so nothing is attributed to the wrong name (§17.24.1).
    #[test]
    fn a_missing_name_in_a_levelled_batch_still_has_a_shape() {
        let dn = with_objects(2);
        let want = Want { limit: 100, ..Want::plain().with(Detail::Streams) };
        let answer = batch_of(&dn, &["/n0", "/gone", "/n1"], Some(want));
        let (covered, rows) = Batch::of_args(answer.args()).expect("a batch header");
        assert_eq!(covered.given, 3, "a miss is answered, not skipped");
        let pieces = Batch::pieces(rows, covered.given).expect("one slice per name");
        assert_eq!(pieces.len(), 3);
        // The middle one is the miss: a shape saying nothing, then a row saying nothing.
        let (shape, rest) = Shape::of_args(pieces[1]).expect("a shape");
        assert_eq!(
            (shape.streams, shape.given, shape.entries),
            (StreamId::FIRST, StreamId::FIRST, 1)
        );
        assert!(Described::of_args(rest).expect("a row").0.is_none(), "the name is not there");
        // And the ones either side are real, which is what proves nothing slid by five.
        for present in [pieces[0], pieces[2]] {
            let (_, rest) = Shape::of_args(present).expect("a shape");
            assert!(Described::of_args(rest).expect("a row").0.is_some());
        }
    }

    /// A batch that reached every name and described each one whole says nothing follows, and that
    /// is the only case that may say so (§17.23.4).
    #[test]
    fn a_finished_batch_is_the_only_one_that_says_nothing_follows() {
        let dn = with_objects(2);
        let want = Want { limit: 100, ..Want::plain().with(Detail::Streams) };
        let answer = batch_of(&dn, &["/n0", "/n1"], Some(want));
        let (covered, _) = Batch::of_args(answer.args()).expect("a batch header");
        assert_eq!((covered.asked, covered.given), (2, 2));
        assert_eq!(covered.next, UNKNOWN, "every name, every stream");
    }

    /// A batch cannot fan out for extents yet, and says which level it cannot give rather than
    /// answering without it.
    #[test]
    fn a_batch_refuses_extents_by_name() {
        let dn = with_objects(1);
        let want = Want::plain().with(Detail::Extents);
        let answer = batch_of(&dn, &["/n0"], Some(want));
        assert_eq!(answer.status, Status::Unimplemented);
        let said = answer.message().unwrap_or_default();
        assert!(said.contains("extents"), "{said}");
        assert!(!said.contains("streams"), "streams it can do: {said}");
    }

    /// A create carries a name, a flavour and a framing, and anything after those is
    /// something this tier does not read yet rather than a malformed request.
    #[test]
    fn a_create_reads_its_first_four_arguments() {
        let (kind, width) = Framing::CrLf.wire();
        let wanted = Wanted { name: "/x".into(), keyed: true, framing: Framing::CrLf };
        let mut payload = StructWriter::new();
        wanted.write(&mut payload);
        let request = Req::new(Op::CreateObject).structure(payload);
        let (mut reader, rest) = structure(&request.args(), Op::CreateObject, "a create").unwrap();
        assert!(rest.is_empty());
        let wanted = Wanted::read(&mut reader).expect("an object");
        assert_eq!((wanted.name.as_str(), wanted.keyed), ("/x", true));
        assert_eq!(wanted.framing, Framing::CrLf);

        let mut bad = StructWriter::new();
        bad.text("/x");
        bad.flag(false);
        bad.number_u8(kind + 100);
        bad.number_u32(width);
        let request = Req::new(Op::CreateObject).structure(bad);
        let (mut reader, rest) = structure(&request.args(), Op::CreateObject, "a create").unwrap();
        assert!(rest.is_empty());
        assert!(Wanted::read(&mut reader).is_err());
    }

    #[test]
    fn stream_create_request_lists_full_nonconsecutive_names() {
        let names = [
            StreamName {
                range: RangeId::new(7),
                stream: StreamId::new(2),
                created: TimeSec::new(11),
            },
            StreamName {
                range: RangeId::new(7),
                stream: StreamId::new(19),
                created: TimeSec::new(11),
            },
        ];
        let request = create_streams(&names);
        let (mut payload, rest) =
            structure(&request.args(), Op::CreateStream, "stream names").unwrap();
        assert!(rest.is_empty());
        assert_eq!(payload.number_u64().unwrap(), 2);
        let got = (0..2)
            .map(|_| StreamName {
                range: payload.range_id().unwrap(),
                stream: payload.stream_id().unwrap(),
                created: payload.time_sec().unwrap(),
            })
            .collect::<Vec<_>>();
        payload.done().unwrap();
        assert_eq!(got, names);
    }
}
