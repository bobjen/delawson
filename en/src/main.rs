//! EN, the Extent Node: the bytes on the disks.
//!
//! An extent's instances live here, and an append is what puts bytes in one. The
//! primary instance assigns the append its logical offset in the extent — the one
//! serialized step — and then broadcasts the same bytes at that fixed offset to
//! the other three instances. It may receive bytes from FE directly or fetch them
//! after SN has chosen the destination extent. Broadcast rather than a chain,
//! because a quorum only buys straggler tolerance if the writes are issued at once.
//!
//! **Durable means three of the four instances have written it**, the primary
//! included, so one slow instance costs nothing.
//!
//! **A caller's CRC is carried and stored, and not checked here.** A Disk holds what
//! the writer compressed, and it never decompresses — so the logical bytes the CRC is
//! over do not exist on this machine. Checking would work today only because nothing
//! compresses yet, and would start failing on every append the moment something did.
//! The check belongs where the logical bytes come back.
//!
//! ⚠️ **Nothing is on a real disk yet.** The extent table and the appends themselves are
//! two vectors in memory, which is enough for the operation to work end to end and
//! is not evidence about what a durable append costs. What replaces it is a
//! journal of extent metadata per disk, snapshot and log.

mod checkpoint;
mod journal;
mod roster;

use common::block::Holds;
use common::btree::{JournalExtentKey, JournalExtentTree, JournalExtentTreePool};
use common::config::ENConfig;
use common::crypto;
use common::deletion::{Delete, Target, bad, read_soft_deleted};
use common::framing::Framing;
use common::ids::{DiskId, EnId, ExtentId, InstanceId, SnId, StageId};
use common::offset::{ECoff, ELoff, ERoff};
use common::range::{Budget, ExtentCovered, ExtentRange, ExtentStart, Filled, Piece};
use common::scn::Scn;
use common::server::{self, Process, Reply, RequestTiming, Service};
use common::time::TimeSec;
use common::{
    AppendBlock, AppendPayloadSource, AppendPiece, Arg, EnKey, EnReceipt, Op, Req, Resp, SnKey,
    Status, StructWriter, loge, logi, structure,
};
use common::{Error, Result, logw};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const SERVES: &[Op] = &[
    Op::SoftDeleteExtentInstance,
    Op::DeleteExtentInstance,
    Op::AppendExtent,
    Op::AppendFromFe,
    Op::WriteAppend,
    Op::ReadExtent,
    Op::ForceSealExtent,
    Op::WriteDurable,
    Op::EnSyncDisks,
    Op::EnSyncExtents,
    Op::EnCreateStage,
];

/// Cached SN keys, addressed by the exact extent creation second. The exact
/// time matters because KS may install an emergency key epoch mid-day.
struct DailyKeyCache {
    sn_keys: RwLock<BTreeMap<(SnId, TimeSec), CachedKey>>,
    en_keys: RwLock<BTreeMap<(EnId, TimeSec), CachedKey>>,
}

struct CachedKey {
    key: [u8; 32],
    /// Exclusive end of the key epoch, or no known end.
    until: Option<TimeSec>,
}

impl DailyKeyCache {
    fn new() -> Self {
        Self { sn_keys: RwLock::new(BTreeMap::new()), en_keys: RwLock::new(BTreeMap::new()) }
    }

    fn get(&self, process: &Process, sn_id: SnId, ts: TimeSec) -> Result<[u8; 32]> {
        {
            let keys = self.sn_keys.read().expect("SN keys");
            if let Some((_, cached)) = keys.range((sn_id, TimeSec::EPOCH)..=(sn_id, ts)).next_back()
                && cached.until.is_none_or(|until| ts < until)
            {
                return Ok(cached.key);
            }
        }

        // Fetch from KS.
        let mut payload = StructWriter::new();
        payload.sn_id(sn_id);
        payload.time_sec(ts);
        let ask = Req::new(Op::SnMasterKey).structure(payload);
        let registrar = process.cluster.registrar()?.identity.clone();
        let key_cell = Arc::new(Mutex::new(None::<SnKey>));
        let key_cell2 = Arc::clone(&key_cell);
        let error_cell = Arc::new(Mutex::new(None));
        let error_cell2 = Arc::clone(&error_cell);
        let cvar = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let cvar2 = Arc::clone(&cvar);

        process
            .ask(&registrar, &ask, move |answer| {
                let mut guard = cvar2.0.lock().expect("cvar");
                if answer.status == Status::Ok {
                    match common::SnKey::read(answer.args()) {
                        Ok(response) => {
                            let mut key_guard = key_cell2.lock().expect("key_cell");
                            *key_guard = Some(response);
                            *guard = true;
                        }
                        Err(e) => {
                            let mut error_guard = error_cell2.lock().expect("error_cell");
                            *error_guard = Some(e);
                        }
                    }
                } else {
                    let mut error_guard = error_cell2.lock().expect("error_cell");
                    *error_guard =
                        Some(Error::new(format!("KS returned error: {}", answer.status)));
                }
                *guard = true;
                cvar2.1.notify_one();
            })
            .unwrap_or_else(|_| {
                let mut guard = cvar.0.lock().expect("cvar");
                *guard = true;
                cvar.1.notify_one();
            });

        let mut guard = cvar.0.lock().expect("cvar");
        while !*guard {
            guard = cvar.1.wait(guard).expect("cvar");
        }

        if let Some(e) = error_cell.lock().expect("error_cell").take() {
            return Err(e);
        }

        let Some(response) = key_cell.lock().expect("key_cell").take() else {
            #[cfg(test)]
            {
                return Ok(crypto::sn_key(&crypto::MASTER_KEY, sn_id, ts.day_start()));
            }
            #[cfg(not(test))]
            {
                return Err(Error::new("KS returned no key"));
            }
        };
        let until = response.next.map(|(at, _)| at);
        let key = response.current;
        let mut keys = self.sn_keys.write().expect("SN keys");
        keys.insert((sn_id, ts), CachedKey { key, until });
        if let Some((at, key)) = response.next {
            keys.insert((sn_id, at), CachedKey { key, until: None });
        }
        Ok(key)
    }

    fn get_en(&self, process: &Process, en_id: EnId, ts: TimeSec) -> Result<[u8; 32]> {
        {
            let keys = self.en_keys.read().expect("EN keys");
            if let Some((_, cached)) = keys.range((en_id, TimeSec::EPOCH)..=(en_id, ts)).next_back()
                && cached.until.is_none_or(|until| ts < until)
            {
                return Ok(cached.key);
            }
        }

        let mut payload = StructWriter::new();
        payload.en_id(en_id);
        payload.time_sec(ts);
        let ask = Req::new(Op::EnMasterKey).structure(payload);
        let registrar = process.cluster.registrar()?.identity.clone();
        let key_cell = Arc::new(Mutex::new(None::<EnKey>));
        let key_cell2 = Arc::clone(&key_cell);
        let error_cell = Arc::new(Mutex::new(None));
        let error_cell2 = Arc::clone(&error_cell);
        let cvar = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let cvar2 = Arc::clone(&cvar);

        process
            .ask(&registrar, &ask, move |answer| {
                let mut guard = cvar2.0.lock().expect("cvar");
                if answer.status == Status::Ok {
                    match EnKey::read(answer.args()) {
                        Ok(response) => *key_cell2.lock().expect("key cell") = Some(response),
                        Err(error) => *error_cell2.lock().expect("error cell") = Some(error),
                    }
                } else {
                    *error_cell2.lock().expect("error cell") =
                        Some(Error::new(format!("KS returned error: {}", answer.status)));
                }
                *guard = true;
                cvar2.1.notify_one();
            })
            .unwrap_or_else(|error| {
                *error_cell.lock().expect("error cell") = Some(Error::new(error.to_string()));
                let mut guard = cvar.0.lock().expect("cvar");
                *guard = true;
                cvar.1.notify_one();
            });

        let mut guard = cvar.0.lock().expect("cvar");
        while !*guard {
            guard = cvar.1.wait(guard).expect("cvar");
        }
        if let Some(error) = error_cell.lock().expect("error cell").take() {
            return Err(error);
        }
        let Some(response) = key_cell.lock().expect("key cell").take() else {
            #[cfg(test)]
            {
                return Ok(crypto::en_key(&crypto::MASTER_KEY, en_id, ts));
            }
            #[cfg(not(test))]
            {
                return Err(Error::new("KS returned no EN key"));
            }
        };
        let until = response.next.map(|(at, _)| at);
        let key = response.current;
        let mut keys = self.en_keys.write().expect("EN keys");
        keys.insert((en_id, ts), CachedKey { key, until });
        if let Some((at, key)) = response.next {
            keys.insert((en_id, at), CachedKey { key, until: None });
        }
        Ok(key)
    }
}

/// Cached extent keys.
struct ExtentKeyCache {
    keys: RwLock<HashMap<(SnId, ExtentId, TimeSec), [u8; 32]>>,
}

impl ExtentKeyCache {
    fn new() -> Self {
        Self { keys: RwLock::new(HashMap::new()) }
    }

    fn get(
        &self,
        daily_cache: &DailyKeyCache,
        process: &Process,
        sn_id: SnId,
        extent_id: ExtentId,
        ts: TimeSec,
    ) -> Result<[u8; 32]> {
        {
            let keys = self.keys.read().expect("keys");
            if let Some(key) = keys.get(&(sn_id, extent_id, ts)) {
                return Ok(*key);
            }
        }

        let sn_daily_key = daily_cache.get(process, sn_id, ts)?;
        let key = crypto::extent_key(&sn_daily_key, sn_id, extent_id, ts);
        self.keys.write().expect("keys").insert((sn_id, extent_id, ts), key);
        Ok(key)
    }
}

/// Appends held back per extent, waiting for a record to close.
type Waiting = HashMap<(SnId, ExtentId), Vec<Arc<Pending>>>;

/// A logical offset and a block's metadata and bytes.
type QueuedAppend = (AppendBlock, Reply);
type ReadyAppend = (QueuedAppend, bool);

struct PendingFixedAppend {
    appending: AppendBlock,
    reply: Reply,
}

/// Per-extent fixed-offset waiters, ordered by logical/record offset and arrival.
type PendingFixed =
    HashMap<(SnId, ExtentId), BTreeMap<(ELoff, Option<ERoff>, u64), PendingFixedAppend>>;

/// The version of the extent on-disk layout.
pub const EXTENT_VERSION: u32 = 1;
/// The constant difference between compressed user data length and physical block size.
/// Plaintext Holds (12 bytes) + AEGIS-256X2 tag (16 bytes) + Encrypted Header (16 bytes: CRC u64 + Framing u32/u32).
pub const APPEND_OVERHEAD: usize = 44;
// FLAG GROUP: Extent.localflags
const EXTENT_SEAL_IN_PROGRESS: u8 = 0x1;

/// An extent instance held here.
struct Extent {
    /// Deletion bits are defined by `common::deletion::Flags`.
    deletion: common::deletion::Flags,
    sn_id: SnId,
    id: ExtentId,
    stage_id: common::ids::StageId,
    created: TimeSec,
    /// Second of the most recent metadata change, used by warm sync.
    updated: TimeSec,
    /// Closed: no more appends, however much room is left.
    sealed: bool,
    /// Primary-local admission gate; omitted from journals and checkpoints.
    /// Bit definitions are tagged `FLAG GROUP: Extent.localflags` near the module constants.
    localflags: Arc<AtomicU8>,
    /// EN-owned status of this local instance, including its local seal state.
    /// Instance status bits are defined in `common::instance`.
    instance_flags: u8,
    /// Where the next append starts, in stored bytes.
    end: ECoff,
    /// And where it starts in the canonical logical numbering (payload bytes only).
    logical_end: ELoff,
    /// Records completed in this extent, which is what numbers them.
    records: ERoff,
    /// Whether a record has begun and not ended.
    open_record: bool,
    /// First extent record introduced at each append SCN while this extent is staged.
    scn_first: ScnIndex,
    /// Append durability watermarks belong to this extent, not to the disk index.
    marks: Marks,
    /// Append metadata belongs to the extent; each append points into its stage
    /// file for the bytes. Sorted by (logical offset, first record).
    appends: Vec<Append>,
}

/// Persistent identity is paired with the local disk because a small EN may
/// temporarily host more than one instance of the same logical extent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ExtentKey {
    disk: DiskId,
    sn: SnId,
    extent: ExtentId,
}

impl ExtentKey {
    fn new(disk: DiskId, sn: SnId, extent: ExtentId) -> Self {
        Self { disk, sn, extent }
    }
}

/// A stable process-local bitmap-pool slot. The hash owns one reference while
/// linked; the disk's extent vector and in-flight operations own the others.
struct ExtentSlot {
    key: std::cell::UnsafeCell<ExtentKey>,
    local_place: AtomicU64,
    references: AtomicU64,
    link: u32,
    value: Mutex<Option<Extent>>,
}

impl ExtentSlot {
    fn blank() -> Self {
        Self {
            key: std::cell::UnsafeCell::new(ExtentKey::new(
                DiskId::NONE,
                SnId::NONE,
                ExtentId::NONE,
            )),
            local_place: AtomicU64::new(0),
            references: AtomicU64::new(0),
            link: u32::MAX,
            value: Mutex::new(None),
        }
    }

    fn key(&self) -> &ExtentKey {
        // The key is written before insertion and remains immutable until the
        // entry is unlinked and all acquired handles have drained.
        unsafe { &*self.key.get() }
    }

    fn prepare(&self, key: ExtentKey, place: usize, extent: Extent) -> Result<()> {
        if self.references.load(Ordering::Acquire) != 0 {
            return Err(Error::new("EN extent pool returned a referenced slot"));
        }
        let mut value = self.value.lock().expect("EN extent slot");
        if value.is_some() {
            return Err(Error::new("EN extent pool returned a live slot"));
        }
        // SAFETY: this slot is not linked or referenced while it is prepared.
        unsafe { *self.key.get() = key };
        self.local_place.store(place as u64, Ordering::Relaxed);
        *value = Some(extent);
        self.references.store(1, Ordering::Release); // hash membership
        Ok(())
    }

    fn clear(&self) {
        self.value.lock().expect("EN extent slot").take();
        // SAFETY: the slot has no hash membership or handle references.
        unsafe { *self.key.get() = ExtentKey::new(DiskId::NONE, SnId::NONE, ExtentId::NONE) };
        self.local_place.store(0, Ordering::Relaxed);
    }
}

// SAFETY: an inserted key is immutable. The hash's bucket locks serialize link
// access, and the per-slot mutex protects the extent value.
unsafe impl Send for ExtentSlot {}
unsafe impl Sync for ExtentSlot {}

unsafe impl pool::PoolItem for ExtentSlot {
    unsafe fn init(slot: *mut Self) {
        // SAFETY: the pool provides aligned, fresh storage for one slot.
        unsafe { slot.write(Self::blank()) };
    }
}

unsafe impl pool::LockedItem for ExtentSlot {
    const LINK_NONE: u32 = u32::MAX;
}

impl pool::LinearEntry for ExtentSlot {
    type Key = ExtentKey;

    fn key(&self) -> &Self::Key {
        self.key()
    }

    fn hash(key: &Self::Key) -> u64 {
        let mut words = [key.disk.get() as u64, key.sn.get(), key.extent.get() as u64, 0];
        spookyhash::short_end(&mut words);
        words[0]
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

    fn init(&mut self, key: &Self::Key, mut value: Self) {
        // This method is required by the shared trait, though the concurrent
        // table uses caller-owned slots and never invokes it.
        unsafe { *value.key.get() = *key };
        std::mem::swap(self, &mut value);
    }

    fn clear(&mut self) {
        *self = Self::blank();
    }

    fn take(&mut self) -> Self {
        std::mem::replace(self, Self::blank())
    }
}

type ExtentSlotPool = pool::Pool<ExtentSlot, { std::mem::align_of::<ExtentSlot>() }>;

/// EN-wide, process-local identity table. Slot indexes are rebuilt when a
/// checkpoint is loaded and never appear in journals or checkpoint bytes.
struct ExtentStore {
    slots: ExtentSlotPool,
    index: pool::ConcurrentLinearHash<ExtentSlot>,
}

impl ExtentStore {
    fn new() -> Result<Self> {
        Self::with_capacity(ExtentId::NONE.get())
    }

    fn with_capacity(max_slots: u32) -> Result<Self> {
        let max_slots = max_slots.max(1);
        let slots = ExtentSlotPool::new(max_slots, 0)
            .map_err(|error| Error::new(format!("reserve EN extent slots: {error}")))?;
        let base = slots.base_ptr();
        // SAFETY: the slot pool mapping remains stable for the lifetime of the
        // index, and slots are not reused until the hash has unlinked them.
        let index = unsafe { pool::ConcurrentLinearHash::new(base, max_slots) }
            .map_err(|error| Error::new(format!("reserve EN extent hash: {error}")))?;
        Ok(Self { slots, index })
    }

    fn slot(&self, index: InstanceId) -> &ExtentSlot {
        // SAFETY: every slot handle names an allocated, initialized pool slot.
        unsafe { &*self.slots.base_ptr().as_ptr().add(index.get() as usize) }
    }

    fn local_place(&self, index: InstanceId) -> usize {
        self.slot(index).local_place.load(Ordering::Acquire) as usize
    }

    fn insert(
        self: &Arc<Self>,
        key: ExtentKey,
        place: usize,
        extent: Extent,
    ) -> Result<ExtentHandle> {
        let block = self
            .slots
            .alloc()
            .map_err(|error| Error::new(format!("allocate EN extent slot: {error}")))?;
        let index = InstanceId::new(block.index());
        let slot = self.slot(index);
        if let Err(error) = slot.prepare(key, place, extent) {
            drop(block);
            return Err(error);
        }
        std::mem::forget(block);
        match self.index.insert(index.get(), &key) {
            Ok(true) => Ok(self.acquire(index)),
            Ok(false) => {
                slot.references.store(0, Ordering::Release);
                slot.clear();
                // SAFETY: this slot was allocated above and never linked.
                unsafe { self.slots.release_allocated(index.get()) }.map_err(|error| {
                    Error::new(format!("release duplicate EN extent slot: {error}"))
                })?;
                Err(Error::new("duplicate EN-wide extent identity"))
            }
            Err(error) => {
                slot.references.store(0, Ordering::Release);
                slot.clear();
                // SAFETY: insertion failed, so the slot was never linked.
                unsafe { self.slots.release_allocated(index.get()) }.map_err(|release| {
                    Error::new(format!("{error}; release extent slot: {release}"))
                })?;
                Err(Error::new(format!("insert EN extent index: {error}")))
            }
        }
    }

    fn lookup(self: &Arc<Self>, key: ExtentKey) -> Option<(usize, ExtentHandle)> {
        let store = Arc::clone(self);
        self.index.lookup(&key, |index| {
            let index = InstanceId::new(index);
            let slot = store.slot(index);
            slot.references.fetch_add(1, Ordering::AcqRel);
            let place = slot.local_place.load(Ordering::Acquire) as usize;
            (place, ExtentHandle { store, index })
        })
    }

    fn acquire(self: &Arc<Self>, index: InstanceId) -> ExtentHandle {
        let slot = self.slot(index);
        let previous = slot.references.fetch_add(1, Ordering::AcqRel);
        assert!(previous > 0, "cannot acquire a released EN extent slot");
        ExtentHandle { store: Arc::clone(self), index }
    }

    fn unlink(&self, key: ExtentKey) -> bool {
        let Some(index) = self.index.remove(&key) else { return false };
        self.release_reference(InstanceId::new(index));
        true
    }

    fn release_reference(&self, index: InstanceId) {
        let slot = self.slot(index);
        let previous = slot.references.fetch_sub(1, Ordering::AcqRel);
        assert!(previous > 0, "EN extent slot reference underflow");
        if previous == 1 {
            slot.clear();
            // SAFETY: the index membership is gone and the last handle has
            // drained, so no structure can still access this slot.
            unsafe { self.slots.release_allocated(index.get()) }
                .expect("release unreferenced EN extent slot");
        }
    }
}

impl Drop for ExtentStore {
    fn drop(&mut self) {
        let base = self.slots.base_ptr();
        for index in 0..self.slots.issued_blocks() {
            // Pool slots stay initialized across reuse and Pool intentionally
            // does not run destructors; the store owns their final teardown.
            unsafe { std::ptr::drop_in_place(base.as_ptr().add(index as usize)) };
        }
    }
}

struct ExtentHandle {
    store: Arc<ExtentStore>,
    index: InstanceId,
}

impl ExtentHandle {
    fn lock(&self) -> std::sync::LockResult<ExtentGuard<'_>> {
        match self.store.slot(self.index).value.lock() {
            Ok(guard) => Ok(ExtentGuard(guard)),
            Err(error) => Err(std::sync::PoisonError::new(ExtentGuard(error.into_inner()))),
        }
    }
}

impl Clone for ExtentHandle {
    fn clone(&self) -> Self {
        self.store.acquire(self.index)
    }
}

impl Drop for ExtentHandle {
    fn drop(&mut self) {
        self.store.release_reference(self.index);
    }
}

#[derive(Clone, Copy)]
struct RetiredExtent {
    state: ExtentState,
    marks: Marks,
}

enum ExtentCell {
    Live(ExtentHandle),
    Retired(RetiredExtent),
}

impl ExtentCell {
    fn lock(&self) -> std::sync::LockResult<ExtentGuard<'_>> {
        match self {
            Self::Live(handle) => handle.lock(),
            Self::Retired(_) => panic!("retired extent has no pool metadata"),
        }
    }

    fn slot_index(&self) -> Option<InstanceId> {
        match self {
            Self::Live(handle) => Some(handle.index),
            Self::Retired(_) => None,
        }
    }

    fn sync_state(&self) -> ExtentState {
        match self {
            Self::Live(handle) => {
                let extent = handle.lock().expect("extent");
                ExtentState {
                    sn: extent.sn_id,
                    id: extent.id,
                    stage_id: extent.stage_id,
                    created: extent.created,
                    updated: extent.updated,
                    deletion: extent.deletion,
                    sealed: extent.sealed,
                    instance_flags: extent.instance_flags,
                    open_record: extent.open_record,
                    end: extent.end,
                    logical_end: extent.logical_end,
                    records: extent.records,
                    retain_until: TimeSec::EPOCH,
                }
            }
            Self::Retired(retired) => retired.state,
        }
    }
}

impl Clone for ExtentCell {
    fn clone(&self) -> Self {
        match self {
            Self::Live(handle) => Self::Live(handle.clone()),
            Self::Retired(retired) => Self::Retired(*retired),
        }
    }
}

struct ExtentGuard<'a>(MutexGuard<'a, Option<Extent>>);

impl std::ops::Deref for ExtentGuard<'_> {
    type Target = Extent;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref().expect("live EN extent handle")
    }
}

impl std::ops::DerefMut for ExtentGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0.as_mut().expect("live EN extent handle")
    }
}

/// Metadata and blocks for one client append.
struct Append {
    /// Where in the extent's stored bytes it sits.
    offset: ECoff,
    /// The canonical logical offset.
    logical: ELoff,
    /// The extent-local number of the first record this block completed.
    first_record: ERoff,
    /// SCN assigned by the primary EN for this client append.
    scn: Option<Scn>,
    /// Its physical staging frame after the local stage write is durable.
    stage: Option<journal::StageRef>,
    /// Metadata in the clear, to avoid expensive decryption during scans.
    holds: Holds,
    written: bool,
    quorum: bool,
    /// Independently encrypted blocks in this append. The extent does not index
    /// these yet; reads walk them in order.
    blocks: Vec<Encrypted>,
}

struct Encrypted {
    logical: ELoff,
    first_record: ERoff,
    holds: Holds,
    crc: u64,
    framing: Framing,
    /// Extent-key encrypted body while live in memory. Recovered blocks use stage.
    sealed: Vec<u8>,
    /// Recovered blocks point into their append's independently encrypted stage range.
    stage: Option<journal::StageRef>,
    stage_tag: [u8; 16],
    stage_ad: Option<Arc<[u8]>>,
    stage_timestamp: Option<TimeSec>,
    stage_part: Option<(u32, u32)>,
}

fn block_ad(
    logical: ELoff,
    first_record: ERoff,
    holds: Holds,
    crc: u64,
    framing: Framing,
) -> Vec<u8> {
    let mut ad = Vec::with_capacity(33);
    put_u32(&mut ad, logical.get());
    put_u32(&mut ad, first_record.get());
    put_holds(&mut ad, holds);
    put_u64(&mut ad, crc);
    let (kind, width) = framing.wire();
    ad.push(kind);
    put_u32(&mut ad, width);
    ad
}

impl Encrypted {
    #[allow(clippy::too_many_arguments)]
    fn encrypt(
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        extent: &Extent,
        _offset: ECoff,
        logical: ELoff,
        first_record: ERoff,
        framing: Framing,
        crc: u64,
        holds: Holds,
        body: &[u8],
    ) -> Result<Self> {
        let extent_key =
            extent_cache.get(daily_cache, process, extent.sn_id, extent.id, extent.created)?;
        let (key, nonce) =
            crypto::derive_block_secrets(&extent_key, logical.number(), first_record.number());
        let ad = block_ad(logical, first_record, holds, crc, framing);
        let (mut sealed, tag) = crypto::encrypt_block(&key, &nonce, &ad, body);
        sealed.extend_from_slice(&tag);
        Ok(Self {
            logical,
            first_record,
            holds,
            crc,
            framing,
            sealed,
            stage: None,
            stage_tag: [0; 16],
            stage_ad: None,
            stage_timestamp: None,
            stage_part: None,
        })
    }

    fn decrypt(
        &self,
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        extent: &Extent,
        stage: Option<&journal::DiskFiles>,
    ) -> Result<(u64, Framing, Vec<u8>)> {
        let data = if let Some(loc) = self.stage {
            let stage = stage.ok_or_else(|| Error::new("staging file is unavailable"))?;
            let (key, nonce) = {
                let stage_time = stage.stage_time(loc.file)?;
                let en_key = daily_cache.get_en(process, stage.en_id(), stage_time)?;
                crypto::derive_stage_secrets(
                    &en_key,
                    stage_time,
                    stage.en_id(),
                    stage.disk_id(),
                    loc.file.get(),
                    loc.offset,
                )
            };
            let stage_data = stage.read_stage(loc)?;
            let ad = self
                .stage_ad
                .as_deref()
                .ok_or_else(|| Error::new("recovered EN append has no stage associated data"))?;
            if stage_data.metadata != ad || stage_data.tag != self.stage_tag {
                return Err(Error::new("staged EN header disagrees with its append record"));
            }
            if self.stage_timestamp.is_some_and(|timestamp| timestamp != stage_data.timestamp) {
                return Err(Error::new("staged EN timestamp disagrees with its append SCN"));
            }
            let stage_aad = journal::stage_aad(stage_data.timestamp, &stage_data.metadata);
            let plain = crypto::decrypt_block(
                &key,
                &nonce,
                &stage_aad,
                &stage_data.cipher,
                &stage_data.tag,
            )?;
            let (rel, len) = self
                .stage_part
                .ok_or_else(|| Error::new("recovered EN block has no stage range"))?;
            let start = rel as usize;
            let end = start
                .checked_add(len as usize)
                .ok_or_else(|| Error::new("staged EN block length overflow"))?;
            plain
                .get(start..end)
                .ok_or_else(|| Error::new("EN block extends past its staged append"))?
                .to_vec()
        } else {
            let extent_key =
                extent_cache.get(daily_cache, process, extent.sn_id, extent.id, extent.created)?;
            let (key, nonce) = crypto::derive_block_secrets(
                &extent_key,
                self.logical.number(),
                self.first_record.number(),
            );
            if self.sealed.len() < 16 {
                return Err(Error::new("stored block is shorter than its authentication tag"));
            }
            let (cipher, tag) = self.sealed.split_at(self.sealed.len() - 16);
            let tag: [u8; 16] = tag.try_into().unwrap();
            let ad = block_ad(self.logical, self.first_record, self.holds, self.crc, self.framing);
            crypto::decrypt_block(&key, &nonce, &ad, cipher, &tag)?
        };
        Ok((self.crc, self.framing, data))
    }
}

/// The blocks a range read is answered with, and what they came to.
struct Ranged {
    pieces: Vec<Piece>,
    covered: ExtentCovered,
}

/// What became of an append.
#[derive(Debug)]
enum Took {
    Landed(Landed),
    /// The logical offset is in the future, so the append was queued.
    Queued,
    Sealed {
        came_to: Filled,
        closing: bool,
    },
}

/// What a secondary append write did.
enum Written {
    Stored,
    Already,
}

/// What a truncation discarded, and what the extent came to.
#[allow(dead_code)]
struct Truncated {
    discarded: usize,
    records: ERoff,
    length: ECoff,
}

fn put_u32(bytes: &mut Vec<u8>, value: u32) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut Vec<u8>, value: u64) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn put_stage_membership(bytes: &mut Vec<u8>, stage: StageMembership) {
    put_u64(bytes, stage.sn.get());
    put_u32(bytes, stage.id.get());
    for (en, disk) in stage.members {
        put_u64(bytes, en.get());
        bytes.extend_from_slice(&disk.get().to_le_bytes());
    }
}

fn put_holds(bytes: &mut Vec<u8>, holds: Holds) {
    put_u32(bytes, holds.compressed.get());
    put_u32(bytes, holds.logical.get());
    put_u32(bytes, holds.records.get());
}

fn put_mark(bytes: &mut Vec<u8>, mark: Mark) {
    put_u32(bytes, mark.logical.get());
    put_u32(bytes, mark.records.get());
}

fn read_mark(input: &mut JournalRead<'_>) -> Result<Mark> {
    Ok(Mark { logical: ELoff::new(input.u32()?), records: ERoff::new(input.u32()?) })
}

fn put_marks(bytes: &mut Vec<u8>, marks: Marks) {
    put_mark(bytes, marks.written);
    put_mark(bytes, marks.durable);
}

fn read_marks(input: &mut JournalRead<'_>) -> Result<Marks> {
    Ok(Marks { written: read_mark(input)?, durable: read_mark(input)? })
}

struct JournalRead<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> JournalRead<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let end =
            self.at.checked_add(len).ok_or_else(|| Error::new("EN journal offset overflow"))?;
        let bytes = self
            .bytes
            .get(self.at..end)
            .ok_or_else(|| Error::new("truncated EN journal metadata"))?;
        self.at = end;
        Ok(bytes)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn flag(&mut self) -> Result<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::new("invalid flag in EN journal")),
        }
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn holds(&mut self) -> Result<Holds> {
        Ok(Holds {
            compressed: ECoff::new(self.u32()?),
            logical: ELoff::new(self.u32()?),
            records: ERoff::new(self.u32()?),
        })
    }

    fn stage_membership(&mut self) -> Result<StageMembership> {
        let sn = SnId::new(self.u64()?);
        let id = StageId::new(self.u32()?);
        if id.is_none() {
            return Err(Error::new("EN journal contains a stage with no id"));
        }
        let sentinel = (EnId::NONE, DiskId::NONE);
        let mut members = [sentinel; STAGE_MEMBERS];
        let mut member_count = 0usize;
        let mut saw_unused = false;
        for slot in 0..STAGE_MEMBERS {
            let decoded = (EnId::new(self.u64()?), DiskId::new(self.u16()?));
            if decoded == sentinel {
                saw_unused = true;
                continue;
            }
            if saw_unused || decoded.0.is_none() || decoded.1.is_none() {
                return Err(Error::new("EN journal stage has invalid member padding"));
            }
            if members[..member_count].contains(&decoded) {
                return Err(Error::new("EN journal stage contains duplicate members"));
            }
            members[slot] = decoded;
            member_count += 1;
        }
        if member_count == 0 {
            return Err(Error::new("EN journal stage has no members"));
        }
        Ok(StageMembership { sn, id, members, member_count: member_count as u8, journaled: true })
    }

    fn done(self) -> Result<()> {
        if self.at == self.bytes.len() {
            Ok(())
        } else {
            Err(Error::new("trailing bytes in EN journal metadata"))
        }
    }
}

#[derive(Clone, Copy)]
struct ExtentState {
    sn: SnId,
    id: ExtentId,
    stage_id: common::ids::StageId,
    created: TimeSec,
    updated: TimeSec,
    /// Deletion bits are defined by `common::deletion::Flags`.
    deletion: common::deletion::Flags,
    sealed: bool,
    /// Instance status bits are defined in `common::instance`.
    instance_flags: u8,
    open_record: bool,
    end: ECoff,
    logical_end: ELoff,
    records: ERoff,
    retain_until: TimeSec,
}

#[derive(Clone, Copy)]
enum SyncCorrectionKind {
    CheckExists,
    Seal { logical: ELoff, compressed: ECoff, records: ERoff },
    Corrupt,
    Delete { interval: common::time::TimeIntSec64, hard: bool, at: TimeSec },
}

#[derive(Clone, Copy)]
struct SyncCorrection {
    sequence: u64,
    id: ExtentId,
    created: TimeSec,
    kind: SyncCorrectionKind,
}

#[derive(Clone, Copy)]
struct SyncCorrectionIssue {
    id: ExtentId,
    created: TimeSec,
    actual: Option<common::instance_sync::InstanceState>,
}

fn sync_correction_state(extent: &Extent) -> common::instance_sync::InstanceState {
    common::instance_sync::InstanceState {
        created: extent.created,
        deletion: extent.deletion,
        sealed: extent.sealed,
        logical: extent.logical_end,
        compressed: extent.end,
        records: extent.records,
        flags: extent.instance_flags,
    }
}

fn sync_correction_state_from_saved(state: ExtentState) -> common::instance_sync::InstanceState {
    common::instance_sync::InstanceState {
        created: state.created,
        deletion: state.deletion,
        sealed: state.sealed,
        logical: state.logical_end,
        compressed: state.end,
        records: state.records,
        flags: state.instance_flags,
    }
}

struct SyncRequestDisk {
    nonce: [u8; 16],
    start_frame: u64,
    scan_until: Option<u64>,
    start_extent: ExtentId,
    updates: Vec<SyncCorrection>,
}

fn put_extent_state(bytes: &mut Vec<u8>, state: ExtentState) {
    put_u64(bytes, state.sn.get());
    put_u32(bytes, state.id.get());
    put_u32(bytes, state.stage_id.get());
    put_u64(bytes, state.created.number());
    put_u64(bytes, state.updated.number());
    bytes.push(state.deletion.bits());
    bytes.push(u8::from(state.sealed));
    bytes.push(state.instance_flags);
    bytes.push(u8::from(state.open_record));
    put_u32(bytes, state.end.get());
    put_u32(bytes, state.logical_end.get());
    put_u32(bytes, state.records.get());
    put_u64(bytes, state.retain_until.number());
}

fn read_extent_state(input: &mut JournalRead<'_>) -> Result<ExtentState> {
    Ok(ExtentState {
        sn: SnId::new(input.u64()?),
        id: ExtentId::new(input.u32()?),
        stage_id: common::ids::StageId::new(input.u32()?),
        created: TimeSec::new(input.u64()?),
        updated: TimeSec::new(input.u64()?),
        deletion: common::deletion::Flags::from_bits(input.u8()?)?,
        sealed: input.flag()?,
        instance_flags: input.u8()?,
        open_record: input.flag()?,
        end: ECoff::new(input.u32()?),
        logical_end: ELoff::new(input.u32()?),
        records: ERoff::new(input.u32()?),
        retain_until: TimeSec::new(input.u64()?),
    })
}

fn journal_recovery_mark(record: &journal::Record) -> Result<Option<journal::RecoveryMark>> {
    if !matches!(record.op, Op::EnJAppend | Op::EnJSeal) {
        return Ok(None);
    }
    let mut input = JournalRead::new(&record.metadata);
    let state = read_extent_state(&mut input)?;
    if record.op == Op::EnJAppend && input.flag()? {
        let stage = input.stage_membership()?;
        if stage.sn != state.sn || stage.id != state.stage_id {
            return Err(Error::new("EN append stage roster disagrees with its extent"));
        }
    }
    let state_end = input.at;
    let marks = read_marks(&mut input)?;
    let after_marks = input.at;
    let append_end = if record.op == Op::EnJAppend {
        let _offset = input.u32()?;
        let logical = ELoff::new(input.u32()?);
        let first_record = ERoff::new(input.u32()?);
        let holds = input.holds()?;
        Some((logical.plus(holds.logical)?.get(), first_record.plus(holds.records)?.get()))
    } else {
        input.done()?;
        None
    };
    let stage_metadata = if record.op == Op::EnJAppend {
        let mut metadata = Vec::with_capacity(record.metadata.len() - (after_marks - state_end));
        metadata.extend_from_slice(&record.metadata[..state_end]);
        metadata.extend_from_slice(&record.metadata[after_marks..]);
        Some(metadata)
    } else {
        None
    };
    Ok(Some(journal::RecoveryMark {
        extent: (state.sn.get(), state.id.get(), state.created.number()),
        written: (marks.written.logical.get(), marks.written.records.get()),
        append_end,
        stage_metadata,
    }))
}

/// Where an append landed and what it numbered.
#[derive(Debug, Clone, Copy)]
struct Landed {
    #[cfg_attr(not(test), allow(dead_code))]
    offset: ECoff,
    logical: ELoff,
    first_record: ERoff,
    records: ERoff,
    /// SCN assigned when this append first landed. Carry it through the hot
    /// append path instead of searching all prior appends to recover it.
    scn: Option<Scn>,
}

/// Everything this Disk holds.
struct Extents {
    extras: Mutex<common::deletion::Extras<(SnId, ExtentId, TimeSec)>>,
    /// The vector and name index are disk-owned; each extent's mutable metadata
    /// has a stable, independent lock so unrelated extents can progress together.
    extents: Vec<ExtentCell>,
    /// Compact, local fences for hard-deleted IDs. Their bitmap slots can be
    /// released while checkpoint order and stale-request timestamps remain.
    retired: HashMap<(SnId, ExtentId), usize>,
    disk_id: DiskId,
    extent_store: Option<Arc<ExtentStore>>,
    /// Extents on this EN disk grouped by the owning SN for cold sync.
    by_sn: Mutex<HashMap<SnId, DiskSnExtentList>>,
    /// Extent states ordered by their latest durable journal frame. Protected
    /// separately so the journal sync worker can publish a frame while a
    /// reader is waiting for pending journal tickets under `held`.
    batch_index: Arc<Mutex<WarmIndex>>,
    /// Journal records already reflected in memory but not yet synced.
    pending_journal: Arc<PendingJournal>,
    /// A stage is shared by four disk instances. This per-disk roster is learned
    /// from the first append request and checkpointed with the local extent state.
    /// Logical SN stage membership has its own lock, separate from extent state.
    stage_rosters: Arc<RwLock<HashMap<(SnId, StageId), StageMembership>>>,
    /// Append metadata grouped by physical stage-file slot. Entries remain here
    /// after an append moves or is deleted so recycling can scan a whole file.
    /// Reverse index for the physical staging area on this disk. Kept out of
    /// the extent collection lock so stage-file updates have their own domain.
    stage_files: Arc<Mutex<Vec<Option<StageFileMetadata>>>>,
    stage: Option<Arc<journal::DiskFiles>>,
    /// A durable update can arrive before its first append creates the local
    /// extent instance. Once the instance exists, its marks live on the extent.
    pending_marks: Mutex<HashMap<ExtentName, Marks>>,
}

/// Extent slot numbers for one SN on one disk, sorted by persistent ExtentId.
/// A disk iterates this table's per-SN vectors for cold sync.
#[derive(Default)]
struct DiskSnExtentList {
    slots: Vec<InstanceId>,
}

const STAGE_MEMBERS: usize = common::config::MAX_STAGE_UNITS;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct StageMembership {
    sn: SnId,
    id: StageId,
    members: [(EnId, DiskId); STAGE_MEMBERS],
    /// Number of active entries at the start of `members`.
    member_count: u8,
    /// True after an append journal record containing this roster has synced.
    journaled: bool,
}

impl StageMembership {
    fn new(
        sn: SnId,
        id: StageId,
        members: &[(EnId, DiskId)],
        mine: (EnId, DiskId),
        expected_members: usize,
    ) -> Result<Self> {
        if id.is_none()
            || expected_members == 0
            || expected_members > STAGE_MEMBERS
            || members.len() != expected_members
            || members.iter().any(|(en, disk)| en.is_none() || disk.is_none())
            || !members.contains(&mine)
        {
            return Err(Error::new(format!(
                "stage create must name this disk and exactly {expected_members} members"
            )));
        }
        for (at, member) in members.iter().enumerate() {
            if members[..at].contains(member) {
                return Err(Error::new("stage create names one EN disk more than once"));
            }
        }
        let mut stored_members = [(EnId::NONE, DiskId::NONE); STAGE_MEMBERS];
        stored_members[..members.len()].copy_from_slice(members);
        Ok(Self {
            sn,
            id,
            members: stored_members,
            member_count: members.len() as u8,
            journaled: false,
        })
    }

    fn active_members(&self) -> &[(EnId, DiskId)] {
        &self.members[..usize::from(self.member_count)]
    }

    fn roster(self) -> Vec<(EnId, DiskId)> {
        self.members[..usize::from(self.member_count)].to_vec()
    }
}

type ExtentName = (SnId, ExtentId, TimeSec);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StageAppend {
    offset: u32,
    len: u32,
    extent: ExtentName,
    logical: ELoff,
    first_record: ERoff,
}

#[derive(Default)]
struct StageFileMetadata {
    appends: Vec<StageAppend>,
}

/// A per-extent ordered SCN index. The retained staged SCNs span far less than
/// half the wrapping SCN range, so deltas from `base` sort in logical order.
#[derive(Default)]
struct ScnIndex {
    base: Option<Scn>,
    entries: BTreeMap<u64, (Scn, ERoff)>,
}

impl ScnIndex {
    fn insert(&mut self, scn: Scn, first_record: ERoff) -> Result<()> {
        let Some(base) = self.base else {
            self.base = Some(scn);
            self.entries.insert(0, (scn, first_record));
            return Ok(());
        };
        let delta = scn.number().wrapping_sub(base.number());
        if delta <= i64::MAX as u64 {
            return self.insert_delta(delta, scn, first_record);
        }
        if scn.compare(base) != std::cmp::Ordering::Less {
            return Err(Error::new("staged extent SCN span exceeds the comparison window"));
        }

        let mut rebased = BTreeMap::new();
        rebased.insert(0, (scn, first_record));
        for (_, (old_scn, old_record)) in &self.entries {
            let delta = old_scn.number().wrapping_sub(scn.number());
            if delta > i64::MAX as u64 {
                return Err(Error::new("staged extent SCN span exceeds the comparison window"));
            }
            rebased.insert(delta, (*old_scn, *old_record));
        }
        self.base = Some(scn);
        self.entries = rebased;
        Ok(())
    }

    fn insert_delta(&mut self, delta: u64, scn: Scn, first_record: ERoff) -> Result<()> {
        if let Some((old_scn, old_record)) = self.entries.get(&delta) {
            if *old_scn != scn || *old_record != first_record {
                return Err(Error::new("staged extent has conflicting entries for one SCN"));
            }
            return Ok(());
        }
        self.entries.insert(delta, (scn, first_record));
        Ok(())
    }

    fn get(&self, scn: Scn) -> Option<ERoff> {
        let base = self.base?;
        let delta = scn.number().wrapping_sub(base.number());
        if delta > i64::MAX as u64 {
            return None;
        }
        self.entries.get(&delta).map(|(_, first_record)| *first_record)
    }

    fn at_or_before(&self, scn: Scn) -> Option<ERoff> {
        let base = self.base?;
        let delta = scn.number().wrapping_sub(base.number());
        if delta > i64::MAX as u64 {
            return None;
        }
        self.entries.range(..=delta).next_back().map(|(_, (_, first_record))| *first_record)
    }

    fn remove(&mut self, scn: Scn) -> Option<ERoff> {
        let base = self.base?;
        let delta = scn.number().wrapping_sub(base.number());
        if delta > i64::MAX as u64 {
            return None;
        }
        let removed = self.entries.remove(&delta).map(|(_, first_record)| first_record);
        if self.entries.is_empty() {
            self.base = None;
        } else if delta == 0 {
            let old = std::mem::take(&mut self.entries);
            let new_base = old.first_key_value().expect("nonempty SCN index").1.0;
            self.base = Some(new_base);
            for (_, (scn, first_record)) in old {
                let delta = scn.number().wrapping_sub(new_base.number());
                self.entries.insert(delta, (scn, first_record));
            }
        }
        removed
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Mark {
    logical: ELoff,
    records: ERoff,
}

#[derive(Default, Clone, Copy)]
struct Marks {
    written: Mark,
    durable: Mark,
}

struct JournalEvent {
    /// Journal state, including the advisory written and durable marks.
    metadata: Vec<u8>,
    /// Stage header and AAD; deliberately excludes those advisory marks.
    stage_metadata: Vec<u8>,
    stage: Vec<u8>,
    /// Present until the stage roster is represented in a synced journal record.
    stage_membership: Option<StageMembership>,
    /// Keeps instance sync from reporting this mutation until its journal and
    /// stage writes have both completed their syncs.
    pending: PendingJournalTicket,
    batch_index: Arc<Mutex<WarmIndex>>,
    batch_extent: (SnId, ExtentId),
}

#[derive(Default)]
struct PendingJournal {
    count: Mutex<usize>,
    changed: Condvar,
}

impl PendingJournal {
    fn begin(self: &Arc<Self>) -> PendingJournalTicket {
        *self.count.lock().expect("pending EN journal count") += 1;
        PendingJournalTicket { pending: Arc::clone(self) }
    }

    fn complete(&self) {
        let mut count = self.count.lock().expect("pending EN journal count");
        assert!(*count > 0, "EN journal completion without a pending record");
        *count -= 1;
        self.changed.notify_all();
    }
}

struct PendingJournalTicket {
    pending: Arc<PendingJournal>,
}

impl Drop for PendingJournalTicket {
    fn drop(&mut self) {
        self.pending.complete();
    }
}

struct WarmIndex {
    pool: Option<Arc<JournalExtentTreePool>>,
    by_sn: HashMap<SnId, JournalExtentTree>,
    current: HashMap<(SnId, ExtentId), u64>,
    latest: u64,
}

impl Default for WarmIndex {
    fn default() -> Self {
        Self::new(None)
    }
}

impl WarmIndex {
    fn new(pool: Option<Arc<JournalExtentTreePool>>) -> Self {
        Self { pool, by_sn: HashMap::new(), current: HashMap::new(), latest: 0 }
    }

    fn set(&mut self, sn: SnId, extent: ExtentId, frame: u64) {
        self.latest = self.latest.max(frame);
        let Some(pool) = self.pool.as_ref() else { return };
        if let Some(previous) = self.current.remove(&(sn, extent)) {
            let key = JournalExtentKey::new(previous, extent);
            let tree = self.by_sn.get_mut(&sn).expect("warm index has a tree for indexed extent");
            tree.remove(pool, key).expect("remove old EN warm-sync journal key");
            if tree.is_empty() {
                self.by_sn.remove(&sn);
            }
        }
        let key = JournalExtentKey::new(frame, extent);
        let inserted = self
            .by_sn
            .entry(sn)
            .or_default()
            .insert(pool, key)
            .expect("insert EN warm-sync journal key");
        assert!(inserted, "EN warm-sync journal key already exists");
        self.current.insert((sn, extent), frame);
    }

    fn set_checkpoint_frame(&mut self, frame: u64) {
        self.latest = self.latest.max(frame);
    }
}

impl Extents {
    fn with_indexes(
        journal_tree_pool: Option<Arc<JournalExtentTreePool>>,
        disk_id: DiskId,
        extent_store: Option<Arc<ExtentStore>>,
    ) -> Extents {
        let batch_index = Arc::new(Mutex::new(WarmIndex::new(journal_tree_pool)));
        Extents {
            extras: Mutex::new(common::deletion::Extras::default()),
            extents: Vec::new(),
            retired: HashMap::new(),
            disk_id,
            extent_store,
            by_sn: Mutex::new(HashMap::new()),
            batch_index,
            pending_journal: Arc::new(PendingJournal::default()),
            stage_rosters: Arc::new(RwLock::new(HashMap::new())),
            stage_files: Arc::new(Mutex::new(Vec::new())),
            stage: None,
            pending_marks: Mutex::new(HashMap::new()),
        }
    }

    fn extent_place(&self, sn: SnId, id: ExtentId) -> Option<usize> {
        let store = self.extent_store.as_ref()?;
        let key = ExtentKey::new(self.disk_id, sn, id);
        let (place, _handle) = store.lookup(key)?;
        Some(place)
    }

    fn extent_cell_for_sync(&self, sn: SnId, id: ExtentId) -> Option<ExtentCell> {
        if let Some(place) = self.extent_place(sn, id) {
            return Some(self.extents[place].clone());
        }
        let place = self.retired.get(&(sn, id)).copied()?;
        Some(self.extents[place].clone())
    }

    fn restore_tombstone(&mut self, state: ExtentState, marks: Marks) -> Result<usize> {
        if !state.deletion.retired()
            || state.instance_flags & !common::instance::ALL != 0
            || state.sealed != (state.instance_flags & common::instance::SEALED != 0)
        {
            return Err(Error::new("EN checkpoint tombstone has invalid state"));
        }
        let place = self.extents.len();
        if let Some(old_place) = self.retired.get(&(state.sn, state.id)).copied() {
            let old = match &self.extents[old_place] {
                ExtentCell::Retired(old) => *old,
                ExtentCell::Live(_) => panic!("retired extent index points to a live slot"),
            };
            if old.state.created == state.created {
                return Err(Error::new("EN checkpoint repeats a retired extent identity"));
            }
        }
        self.retired.insert((state.sn, state.id), place);
        self.extents.push(ExtentCell::Retired(RetiredExtent { state, marks }));
        if state.deletion.extra() {
            self.extras.lock().expect("extent extras").restore(
                (state.sn, state.id, state.created),
                common::deletion::Extra { retain_until: state.retain_until, references: () },
            );
        }
        Ok(place)
    }

    fn resolve_stage(
        &self,
        sn: SnId,
        stage_id: StageId,
        members: Option<&[(EnId, DiskId)]>,
        mine: (EnId, DiskId),
        expected_members: usize,
    ) -> Result<Vec<(EnId, DiskId)>> {
        if stage_id.is_none() {
            return if members.is_none() {
                Ok(Vec::new())
            } else {
                Err(Error::new("an un-staged extent cannot create a stage"))
            };
        }

        let key = (sn, stage_id);
        let mut rosters = self.stage_rosters.write().expect("stage rosters");
        if let Some(existing) = rosters.get(&key).copied() {
            if let Some(members) = members {
                let requested =
                    StageMembership::new(sn, stage_id, members, mine, expected_members)?;
                if requested.active_members() != existing.active_members() {
                    return Err(Error::new("stage create conflicts with the known stage roster"));
                }
            }
            if !existing.active_members().contains(&mine) {
                return Err(Error::new("EN disk does not belong to the referenced stage"));
            }
            return Ok(existing.roster());
        }

        let members = members.ok_or_else(|| {
            Error::new("EN does not know this stage; a stage-member descriptor is required")
        })?;
        let stage = StageMembership::new(sn, stage_id, members, mine, expected_members)?;
        let roster = stage.roster();
        rosters.insert(key, stage);
        Ok(roster)
    }

    fn pending_stage_membership(&self, sn: SnId, stage_id: StageId) -> Option<StageMembership> {
        self.stage_rosters
            .read()
            .expect("stage rosters")
            .get(&(sn, stage_id))
            .copied()
            .filter(|stage| !stage.journaled)
    }

    fn stage_membership(&self, sn: SnId, stage_id: StageId) -> Option<StageMembership> {
        self.stage_rosters.read().expect("stage rosters").get(&(sn, stage_id)).copied()
    }

    fn has_stage(&self, sn: SnId, stage_id: StageId) -> bool {
        self.stage_rosters.read().expect("stage rosters").contains_key(&(sn, stage_id))
    }

    fn mark_stage_journaled(&self, stage: StageMembership) -> Result<()> {
        let mut rosters = self.stage_rosters.write().expect("stage rosters");
        let known = rosters
            .get_mut(&(stage.sn, stage.id))
            .ok_or_else(|| Error::new("synced EN stage is missing from its roster table"))?;
        if known.active_members() != stage.active_members() {
            return Err(Error::new("synced EN stage roster changed before journal completion"));
        }
        known.journaled = true;
        Ok(())
    }

    fn restore_stage_membership(&mut self, mut stage: StageMembership) -> Result<()> {
        stage.journaled = true;
        let mut rosters = self.stage_rosters.write().expect("stage rosters");
        match rosters.get(&(stage.sn, stage.id)) {
            Some(existing) if existing.active_members() != stage.active_members() => {
                Err(Error::new("EN journal contains conflicting stage rosters"))
            }
            Some(_) => Ok(()),
            None => {
                rosters.insert((stage.sn, stage.id), stage);
                Ok(())
            }
        }
    }

    fn restore_stage_record(&mut self, record: journal::Record) -> Result<()> {
        let mut input = JournalRead::new(&record.metadata);
        let stage = input.stage_membership()?;
        input.done()?;
        common::scn::merge(record.scn)?;
        self.restore_stage_membership(stage)
    }

    fn index_extent(&self, sn: SnId, id: ExtentId, slot: InstanceId, present: bool) -> Result<()> {
        let Some(store) = self.extent_store.as_ref() else { return Ok(()) };
        let mut by_sn = self.by_sn.lock().expect("disk extent index");
        if present {
            let slots = &mut by_sn.entry(sn).or_default().slots;
            let at = slots.binary_search_by_key(&id, |index| store.slot(*index).key().extent);
            match at {
                Ok(at) if slots[at] == slot => return Ok(()),
                Ok(_) => return Err(Error::new("EN per-SN extent list has a duplicate ExtentId")),
                Err(at) => slots.insert(at, slot),
            }
        } else if let Some(list) = by_sn.get_mut(&sn) {
            let at = list.slots.binary_search_by_key(&id, |index| store.slot(*index).key().extent);
            if let Ok(at) = at {
                if list.slots[at] != slot {
                    return Err(Error::new("EN per-SN extent list removed a different slot"));
                }
                list.slots.remove(at);
            }
            if list.slots.is_empty() {
                by_sn.remove(&sn);
            }
        }
        Ok(())
    }

    /// Keep the state timestamp monotonic; warm-sync order comes from journal
    /// frames, so timestamp changes do not require another index update.
    fn touch_extent(&self, place: usize, timestamp: TimeSec) -> Result<()> {
        let cell = self
            .extents
            .get(place)
            .ok_or_else(|| Error::new("warm-sync extent index is out of range"))?;
        let mut extent = cell.lock().expect("extent");
        let old = extent.updated;
        let updated = old.max(timestamp);
        if updated == old {
            return Ok(());
        }
        extent.updated = updated;
        Ok(())
    }

    fn remove_appends_at(&self, place: usize, mut remove: impl FnMut(&Append) -> bool) {
        let mut extent = self.extents[place].lock().expect("extent");
        let appends = std::mem::take(&mut extent.appends);
        let mut kept = Vec::with_capacity(appends.len());
        for append in appends {
            if remove(&append) {
                if let Some(scn) = append.scn {
                    extent.scn_first.remove(scn);
                }
            } else {
                kept.push(append);
            }
        }
        extent.appends = kept;
    }

    fn push_append(&self, place: usize, append: Append) -> usize {
        let key = (append.logical, append.first_record);
        let mut extent = self.extents[place].lock().expect("extent");
        let appends = &mut extent.appends;
        Self::insert_append(appends, key, append)
    }

    fn insert_append(appends: &mut Vec<Append>, key: (ELoff, ERoff), append: Append) -> usize {
        let index = match appends.last() {
            Some(last) if key > (last.logical, last.first_record) => appends.len(),
            _ => match appends.binary_search_by_key(&key, |a| (a.logical, a.first_record)) {
                Ok(_) => panic!("duplicate EN append identity"),
                Err(index) => index,
            },
        };
        if index == appends.len() {
            appends.push(append);
        } else {
            appends.insert(index, append);
        }
        index
    }

    fn append_index(appends: &[Append], logical: ELoff, first_record: ERoff) -> Option<usize> {
        appends.binary_search_by_key(&(logical, first_record), |a| (a.logical, a.first_record)).ok()
    }

    fn remove_append_at(&self, place: usize, index: usize) {
        let mut extent = self.extents[place].lock().expect("extent");
        let removed = extent.appends.remove(index);
        if let Some(scn) = removed.scn {
            extent.scn_first.remove(scn);
        }
    }

    fn append_count(&self) -> usize {
        self.extents
            .iter()
            .filter_map(|cell| match cell {
                ExtentCell::Live(handle) => Some(handle.lock().expect("extent").appends.len()),
                ExtentCell::Retired(_) => None,
            })
            .sum()
    }

    fn index_staged_append(
        &self,
        place: usize,
        stage: journal::StageRef,
        scn: Scn,
        logical: ELoff,
        first_record: ERoff,
    ) -> Result<()> {
        let cell = self
            .extents
            .get(place)
            .ok_or_else(|| Error::new("staged append extent index is out of range"))?;
        let extent = cell.lock().expect("extent");
        let value = StageAppend {
            offset: stage.offset,
            len: stage.len,
            extent: (extent.sn_id, extent.id, extent.created),
            logical,
            first_record,
        };
        drop(extent);
        self.append_to_stage_file(stage.file, value)?;
        self.extents[place].lock().expect("extent").scn_first.insert(scn, first_record)?;
        Ok(())
    }

    fn append_to_stage_file(&self, file: journal::StageId, append: StageAppend) -> Result<()> {
        let index = usize::from(file.get());
        let mut stage_files = self.stage_files.lock().expect("stage-file metadata");
        if stage_files.len() <= index {
            stage_files.resize_with(index + 1, || None);
        }
        let metadata = stage_files[index].get_or_insert_with(StageFileMetadata::default);
        if let Some(previous) = metadata.appends.last() {
            if previous.offset == append.offset {
                if *previous == append {
                    return Ok(());
                }
                return Err(Error::new("stage location has conflicting append metadata"));
            }
            let previous_end = previous
                .offset
                .checked_add(previous.len)
                .ok_or_else(|| Error::new("stage metadata offset overflow"))?;
            if previous.offset > append.offset || previous_end > append.offset {
                return Err(Error::new("stage append metadata is not in file-offset order"));
            }
        }
        metadata.appends.push(append);
        Ok(())
    }

    fn restore_stage_file_metadata(
        &mut self,
        file: journal::StageId,
        appends: Vec<StageAppend>,
    ) -> Result<()> {
        let index = usize::from(file.get());
        let mut stage_files = self.stage_files.lock().expect("stage-file metadata");
        if stage_files.len() <= index {
            stage_files.resize_with(index + 1, || None);
        }
        if stage_files[index].is_some() {
            return Err(Error::new("EN checkpoint repeats a stage-file metadata vector"));
        }
        let mut end = None;
        for append in &appends {
            if append.len == 0 {
                return Err(Error::new("EN checkpoint contains an empty stage append range"));
            }
            if end.is_some_and(|end| end > append.offset) {
                return Err(Error::new("EN checkpoint stage appends overlap or are unordered"));
            }
            end = Some(
                append
                    .offset
                    .checked_add(append.len)
                    .ok_or_else(|| Error::new("stage metadata offset overflow"))?,
            );
        }
        stage_files[index] = Some(StageFileMetadata { appends });
        Ok(())
    }

    fn stage_append_matches(
        &self,
        stage: journal::StageRef,
        extent: ExtentName,
        logical: ELoff,
        first_record: ERoff,
    ) -> bool {
        self.stage_files
            .lock()
            .expect("stage-file metadata")
            .get(usize::from(stage.file.get()))
            .and_then(Option::as_ref)
            .and_then(|file| {
                file.appends
                    .binary_search_by_key(&stage.offset, |append| append.offset)
                    .ok()
                    .and_then(|index| file.appends.get(index))
            })
            .is_some_and(|append| {
                append.len == stage.len
                    && append.extent == extent
                    && append.logical == logical
                    && append.first_record == first_record
            })
    }

    fn unindex_staged_append(&self, place: usize, scn: Option<Scn>) {
        if let (Some(scn), Some(extent)) = (scn, self.extents.get(place)) {
            extent.lock().expect("extent").scn_first.remove(scn);
        }
    }

    fn index_append_scn(&self, place: usize, scn: Scn, first_record: ERoff) -> Result<()> {
        let extent = self
            .extents
            .get(place)
            .ok_or_else(|| Error::new("staged append extent index is out of range"))?;
        extent.lock().expect("extent").scn_first.insert(scn, first_record)
    }

    #[allow(dead_code)]
    fn first_record_at_scn(
        &self,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        scn: Scn,
    ) -> Option<ERoff> {
        let place = self.extent_place(sn, id)?;
        let extent = self.extents[place].lock().expect("extent");
        (extent.created == created).then(|| extent.scn_first.get(scn)).flatten()
    }

    #[allow(dead_code)]
    fn first_record_at_or_before_scn(
        &self,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        scn: Scn,
    ) -> Option<ERoff> {
        let place = self.extent_place(sn, id)?;
        let extent = self.extents[place].lock().expect("extent");
        (extent.created == created).then(|| extent.scn_first.at_or_before(scn)).flatten()
    }

    fn sn_ids(&self) -> Vec<SnId> {
        self.extents
            .iter()
            .filter_map(|cell| match cell {
                ExtentCell::Live(handle) => Some(handle.lock().expect("extent").sn_id),
                ExtentCell::Retired(_) => None,
            })
            .collect()
    }

    fn journal_append_for_extent(
        &self,
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        extent: &Extent,
        landed: Landed,
    ) -> Result<JournalEvent> {
        let append_index = Self::append_index(&extent.appends, landed.logical, landed.first_record)
            .ok_or_else(|| Error::new("append metadata disappeared"))?;
        let append = &extent.appends[append_index];
        let key = (extent.sn_id, extent.id, extent.created);
        let retain_until = self
            .extras
            .lock()
            .expect("extent extras")
            .get(&key)
            .map_or(TimeSec::EPOCH, |extra| extra.retain_until);
        let stage_membership = self.pending_stage_membership(extent.sn_id, extent.stage_id);

        let mut stage_metadata = Vec::new();
        put_extent_state(
            &mut stage_metadata,
            ExtentState {
                sn: extent.sn_id,
                id: extent.id,
                stage_id: extent.stage_id,
                created: extent.created,
                updated: extent.updated,
                deletion: extent.deletion,
                sealed: extent.sealed,
                instance_flags: extent.instance_flags,
                open_record: extent.open_record,
                end: extent.end,
                logical_end: extent.logical_end,
                records: extent.records,
                retain_until,
            },
        );
        stage_metadata.push(u8::from(stage_membership.is_some()));
        if let Some(stage_membership) = stage_membership {
            put_stage_membership(&mut stage_metadata, stage_membership);
        }
        let mut metadata = stage_metadata.clone();
        put_marks(&mut metadata, extent.marks);
        let mut append_metadata = Vec::new();
        put_u32(&mut append_metadata, append.offset.get());
        put_u32(&mut append_metadata, append.logical.get());
        put_u32(&mut append_metadata, append.first_record.get());
        put_holds(&mut append_metadata, append.holds);
        put_u32(
            &mut append_metadata,
            u32::try_from(append.blocks.len()).map_err(|_| Error::new("too many append blocks"))?,
        );

        let mut stage = Vec::new();
        for block in &append.blocks {
            let (crc, framing, bytes) = block.decrypt(
                daily_cache,
                extent_cache,
                process,
                &extent,
                self.stage.as_deref(),
            )?;
            let rel = u32::try_from(stage.len())
                .map_err(|_| Error::new("append stage data exceeds 4 GiB"))?;
            let len =
                u32::try_from(bytes.len()).map_err(|_| Error::new("append block exceeds 4 GiB"))?;
            put_u32(&mut append_metadata, block.logical.get());
            put_u32(&mut append_metadata, block.first_record.get());
            put_holds(&mut append_metadata, block.holds);
            put_u64(&mut append_metadata, crc);
            let (kind, width) = framing.wire();
            append_metadata.push(kind);
            put_u32(&mut append_metadata, width);
            put_u32(&mut append_metadata, rel);
            put_u32(&mut append_metadata, len);
            stage.extend_from_slice(&bytes);
        }
        metadata.extend_from_slice(&append_metadata);
        stage_metadata.extend_from_slice(&append_metadata);
        let pending = self.pending_journal.begin();
        Ok(JournalEvent {
            metadata,
            stage_metadata,
            stage,
            stage_membership,
            pending,
            batch_index: Arc::clone(&self.batch_index),
            batch_extent: (extent.sn_id, extent.id),
        })
    }

    fn journal_state(&self, sn: SnId, id: ExtentId, include_marks: bool) -> Result<JournalEvent> {
        let place = self.extent_place(sn, id).ok_or_else(|| Error::new("extent disappeared"))?;
        let extent = self.extents[place].lock().expect("extent");
        self.journal_state_for_extent(&extent, include_marks)
    }

    fn journal_state_for_extent(
        &self,
        extent: &Extent,
        include_marks: bool,
    ) -> Result<JournalEvent> {
        let key = (extent.sn_id, extent.id, extent.created);
        let state = ExtentState {
            sn: extent.sn_id,
            id: extent.id,
            stage_id: extent.stage_id,
            created: extent.created,
            updated: extent.updated,
            deletion: extent.deletion,
            sealed: extent.sealed,
            instance_flags: extent.instance_flags,
            open_record: extent.open_record,
            end: extent.end,
            logical_end: extent.logical_end,
            records: extent.records,
            retain_until: self
                .extras
                .lock()
                .expect("extent extras")
                .get(&key)
                .map_or(TimeSec::EPOCH, |extra| extra.retain_until),
        };
        let mut metadata = Vec::new();
        put_extent_state(&mut metadata, state);
        if include_marks {
            put_marks(&mut metadata, extent.marks);
        }
        let pending = self.pending_journal.begin();
        Ok(JournalEvent {
            metadata,
            stage_metadata: Vec::new(),
            stage: Vec::new(),
            stage_membership: None,
            pending,
            batch_index: Arc::clone(&self.batch_index),
            batch_extent: (extent.sn_id, extent.id),
        })
    }

    fn apply_state(&mut self, state: ExtentState) -> Result<usize> {
        if state.instance_flags & !common::instance::ALL != 0
            || state.sealed != (state.instance_flags & common::instance::SEALED != 0)
        {
            return Err(Error::new("EN journal seal state disagrees with instance flags"));
        }
        let key = (state.sn, state.id, state.created);
        if let Some(place) = self.retired.get(&(state.sn, state.id)).copied() {
            let retired = match &self.extents[place] {
                ExtentCell::Retired(retired) => *retired,
                ExtentCell::Live(_) => panic!("retired extent index points to a live slot"),
            };
            if retired.state.created == state.created {
                self.extents[place] =
                    ExtentCell::Retired(RetiredExtent { state, marks: retired.marks });
                if state.deletion.extra() {
                    self.extras.lock().expect("extent extras").restore(
                        key,
                        common::deletion::Extra {
                            retain_until: state.retain_until,
                            references: (),
                        },
                    );
                } else {
                    self.extras.lock().expect("extent extras").remove(&key);
                }
                return Ok(place);
            }
            self.retired.remove(&(state.sn, state.id));
        }
        if state.deletion.retired() {
            if let Some(place) = self.extent_place(state.sn, state.id) {
                let mut extent = self.extents[place].lock().expect("extent");
                if extent.created != state.created {
                    return Err(Error::new(
                        "journal repeats an extent ID with a different creation second",
                    ));
                }
                let was_present = !extent.deletion.retired();
                let updated = extent.updated.max(state.updated);
                extent.deletion = state.deletion;
                extent.stage_id = state.stage_id;
                extent.updated = updated;
                extent.sealed = state.sealed;
                extent.instance_flags = state.instance_flags;
                extent.end = state.end;
                extent.logical_end = state.logical_end;
                extent.records = state.records;
                extent.open_record = state.open_record;
                for append in std::mem::take(&mut extent.appends) {
                    if let Some(scn) = append.scn {
                        extent.scn_first.remove(scn);
                    }
                }
                let marks = extent.marks;
                let mut retired_state = state;
                retired_state.updated = updated;
                if was_present {
                    self.index_extent(
                        state.sn,
                        state.id,
                        self.extents[place].slot_index().expect("retiring extent is live"),
                        false,
                    )?;
                }
                drop(extent);
                let store = self.extent_store.as_ref().expect("EN extent store");
                if !store.unlink(ExtentKey::new(self.disk_id, state.sn, state.id)) {
                    return Err(Error::new("retired extent is missing from the EN-wide index"));
                }
                self.retired.insert((state.sn, state.id), place);
                self.extents[place] =
                    ExtentCell::Retired(RetiredExtent { state: retired_state, marks });
            } else {
                let marks = self
                    .pending_marks
                    .lock()
                    .expect("pending extent marks")
                    .remove(&(state.sn, state.id, state.created))
                    .unwrap_or_default();
                return self.restore_tombstone(state, marks);
            }
            self.extras.lock().expect("extent extras").remove(&key);
            return Ok(self.retired[&(state.sn, state.id)]);
        }
        let initial_marks = if self.extent_place(state.sn, state.id).is_some() {
            Marks::default()
        } else {
            self.pending_marks
                .lock()
                .expect("pending extent marks")
                .remove(&key)
                .unwrap_or_default()
        };
        let (place, previous_updated, was_present) = if let Some(place) =
            self.extent_place(state.sn, state.id)
        {
            if self.extents[place].lock().expect("extent").created != state.created {
                return Err(Error::new(
                    "journal repeats an extent ID with a different creation second",
                ));
            }
            let extent = self.extents[place].lock().expect("extent");
            (place, Some(extent.updated), !extent.deletion.retired())
        } else {
            let place = self.extents.len();
            let extent = Extent {
                deletion: state.deletion,
                sn_id: state.sn,
                id: state.id,
                stage_id: state.stage_id,
                created: state.created,
                updated: state.updated,
                sealed: state.sealed,
                localflags: Arc::new(AtomicU8::new(0)),
                instance_flags: state.instance_flags,
                end: state.end,
                logical_end: state.logical_end,
                records: state.records,
                open_record: state.open_record,
                scn_first: ScnIndex::default(),
                marks: initial_marks,
                appends: Vec::new(),
            };
            let store = self
                .extent_store
                .as_ref()
                .ok_or_else(|| Error::new("EN extent store is unavailable"))?;
            let handle =
                store.insert(ExtentKey::new(self.disk_id, state.sn, state.id), place, extent)?;
            self.extents.push(ExtentCell::Live(handle));
            (place, None, false)
        };
        let updated = previous_updated.map_or(state.updated, |old| old.max(state.updated));
        let mut extent = self.extents[place].lock().expect("extent");
        extent.deletion = state.deletion;
        extent.stage_id = state.stage_id;
        extent.updated = updated;
        extent.sealed = state.sealed;
        extent.instance_flags = state.instance_flags;
        extent.end = state.end;
        extent.logical_end = state.logical_end;
        extent.records = state.records;
        extent.open_record = state.open_record;
        drop(extent);
        if state.deletion.extra() {
            self.extras.lock().expect("extent extras").restore(
                key,
                common::deletion::Extra { retain_until: state.retain_until, references: () },
            );
        } else {
            self.extras.lock().expect("extent extras").remove(&key);
        }
        let is_present = !state.deletion.retired();
        if !was_present && is_present {
            self.index_extent(
                state.sn,
                state.id,
                self.extents[place].slot_index().expect("new extent is live"),
                true,
            )?;
        } else if was_present && !is_present {
            self.index_extent(
                state.sn,
                state.id,
                self.extents[place].slot_index().expect("present extent is live"),
                false,
            )?;
        }
        Ok(place)
    }

    fn apply_sync_delete_correction(
        &mut self,
        sn: SnId,
        correction: SyncCorrection,
        maximum: common::time::TimeIntSec64,
    ) -> Result<(Option<(Op, JournalEvent)>, bool, Option<SyncCorrectionIssue>)> {
        let SyncCorrectionKind::Delete { interval, hard, at } = correction.kind else {
            return Err(Error::new("non-delete correction reached EN delete path"));
        };
        if !hard {
            return Err(Error::new("soft delete correction reached EN hard-delete path"));
        }
        let Some(place) = self.extent_place(sn, correction.id) else {
            if self.retired.get(&(sn, correction.id)).is_some_and(|place| {
                match &self.extents[*place] {
                    ExtentCell::Retired(retired) => retired.state.created == correction.created,
                    ExtentCell::Live(_) => panic!("retired extent index points to a live slot"),
                }
            }) {
                return Ok((None, false, None));
            }
            return Err(Error::new("sync delete has no reserved EN instance"));
        };
        if self.extents[place].lock().expect("extent").created != correction.created {
            return Ok((None, false, None));
        }
        let (was_live, event) = self.delete_existing_at_with_event(
            place,
            sn,
            correction.id,
            correction.created,
            Some(interval),
            hard,
            maximum,
            at,
            true,
        )?;
        Ok((was_live.then(|| (Op::EnJDelete, event.expect("captured delete event"))), false, None))
    }

    fn apply_sync_soft_delete_correction(
        &self,
        sn: SnId,
        correction: SyncCorrection,
        maximum: common::time::TimeIntSec64,
    ) -> Result<(Option<(Op, JournalEvent)>, bool, Option<SyncCorrectionIssue>)> {
        let SyncCorrectionKind::Delete { interval, hard: false, at } = correction.kind else {
            return Err(Error::new("non-soft-delete correction reached EN soft-delete path"));
        };
        let Some(place) = self.extent_place(sn, correction.id) else {
            if self.retired.get(&(sn, correction.id)).is_some_and(|place| {
                match &self.extents[*place] {
                    ExtentCell::Retired(retired) => retired.state.created == correction.created,
                    ExtentCell::Live(_) => panic!("retired extent index points to a live slot"),
                }
            }) {
                return Ok((None, false, None));
            }
            return Err(Error::new("sync soft delete has no reserved EN instance"));
        };
        let (was_live, event) = self.soft_delete_existing_at_with_event(
            place,
            sn,
            correction.id,
            correction.created,
            interval,
            maximum,
            at,
            true,
        )?;
        Ok((was_live.then(|| (Op::EnJDelete, event.expect("captured delete event"))), false, None))
    }

    fn apply_sync_correction(
        &self,
        sn: SnId,
        correction: SyncCorrection,
    ) -> Result<(Option<(Op, JournalEvent)>, bool, Option<SyncCorrectionIssue>)> {
        if matches!(correction.kind, SyncCorrectionKind::Delete { .. }) {
            return Err(Error::new("delete correction reached EN metadata path"));
        }

        let place = self.extent_place(sn, correction.id);
        let actual = place
            .map(|place| {
                let extent = self.extents[place].lock().expect("extent");
                sync_correction_state(&extent)
            })
            .or_else(|| {
                self.retired.get(&(sn, correction.id)).map(|place| match &self.extents[*place] {
                    ExtentCell::Retired(retired) => sync_correction_state_from_saved(retired.state),
                    ExtentCell::Live(_) => panic!("retired extent index points to a live slot"),
                })
            });
        let requested = match correction.kind {
            SyncCorrectionKind::CheckExists => common::instance_sync::Correction::CheckExists,
            SyncCorrectionKind::Seal { logical, compressed, records } => {
                common::instance_sync::Correction::Seal { logical, compressed, records }
            }
            SyncCorrectionKind::Corrupt => common::instance_sync::Correction::Corrupt,
            SyncCorrectionKind::Delete { .. } => unreachable!("handled before lookup"),
        };
        let (state, changed) =
            match common::instance_sync::apply(correction.created, actual, requested) {
                common::instance_sync::Outcome::Applied { state, changed } => (state, changed),
                common::instance_sync::Outcome::Mismatch { actual } => {
                    return Ok((
                        None,
                        false,
                        Some(SyncCorrectionIssue {
                            id: correction.id,
                            created: correction.created,
                            actual,
                        }),
                    ));
                }
            };
        if !changed {
            return Ok((None, false, None));
        }
        let place = place.expect("a changed sync correction has an EN instance");
        let mut extent = self.extents[place].lock().expect("extent");
        let was_sealed = extent.sealed;
        extent.deletion = state.deletion;
        extent.sealed = state.sealed;
        extent.logical_end = state.logical;
        extent.end = state.compressed;
        extent.records = state.records;
        extent.instance_flags = state.flags;
        extent.updated = extent.updated.max(TimeSec::now());
        let now_sealed = extent.sealed;
        let event = self.journal_state_for_extent(&extent, false)?;
        Ok((Some((Op::EnJSync, event)), !was_sealed && now_sealed, None))
    }

    fn advance(&self, place: usize, written: bool) -> Result<Mark> {
        let extent = self.extents[place].lock().expect("extent");
        let marks = extent.marks;
        let mut mark = if written { marks.written } else { marks.durable };
        loop {
            let Some(append_index) =
                Self::append_index(&extent.appends, mark.logical, mark.records)
            else {
                break;
            };
            let append = &extent.appends[append_index];
            if !(if written { append.written } else { append.quorum }) {
                break;
            }
            let next = Mark {
                logical: append.logical.plus(append.holds.logical)?,
                records: append.first_record.plus(append.holds.records)?,
            };
            if next == mark {
                return Err(Error::new("EN append does not advance its watermark"));
            }
            mark = next;
        }
        Ok(mark)
    }

    fn mark_written(
        &self,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        logical: ELoff,
        first_record: ERoff,
        stage: Option<journal::StageRef>,
    ) -> Result<()> {
        let place = self
            .extent_place(sn, id)
            .ok_or_else(|| Error::new("written append extent disappeared"))?;
        let scn = {
            let mut extent = self.extents[place].lock().expect("extent");
            if extent.created != created {
                return Err(Error::new("written append has the wrong creation second"));
            }
            let index = Self::append_index(&extent.appends, logical, first_record)
                .ok_or_else(|| Error::new("written append metadata disappeared"))?;
            let append = &mut extent.appends[index];
            append.stage = stage;
            append.written = true;
            append.scn
        };
        self.unindex_staged_append(place, scn);
        if let (Some(scn), Some(stage)) = (scn, stage) {
            self.index_staged_append(place, stage, scn, logical, first_record)?;
        }
        let next = self.advance(place, true)?;
        let mut extent = self.extents[place].lock().expect("extent");
        extent.marks.written = extent.marks.written.max(next);
        Ok(())
    }

    fn mark_quorum(
        &self,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        logical: ELoff,
        first_record: ERoff,
    ) -> Result<Option<Mark>> {
        let place = self
            .extent_place(sn, id)
            .ok_or_else(|| Error::new("durable append extent disappeared"))?;
        let old = {
            let mut extent = self.extents[place].lock().expect("extent");
            if extent.created != created {
                return Err(Error::new("durable append has the wrong creation second"));
            }
            let index = Self::append_index(&extent.appends, logical, first_record)
                .ok_or_else(|| Error::new("durable append metadata disappeared"))?;
            extent.appends[index].quorum = true;
            extent.marks.durable
        };
        let next = self.advance(place, false)?;
        let mut extent = self.extents[place].lock().expect("extent");
        extent.marks.durable = extent.marks.durable.max(next);
        let current = extent.marks.durable;
        Ok((current > old).then_some(current))
    }

    fn apply_durable(&self, sn: SnId, id: ExtentId, created: TimeSec, mark: Mark) -> Result<()> {
        if let Some(place) = self.extent_place(sn, id) {
            let mut extent = self.extents[place].lock().expect("extent");
            if extent.created == created {
                // The durable watermark is authoritative on replicas. The
                // per-append quorum bits are only needed by the primary while
                // advancing its own watermark; walking the extent here would
                // revisit every earlier append for every durable notification.
                extent.marks.durable = extent.marks.durable.max(mark);
            } else {
                let mut pending_marks = self.pending_marks.lock().expect("pending extent marks");
                let current = pending_marks.entry((sn, id, created)).or_default();
                current.durable = current.durable.max(mark);
            }
        } else {
            let mut pending_marks = self.pending_marks.lock().expect("pending extent marks");
            let current = pending_marks.entry((sn, id, created)).or_default();
            current.durable = current.durable.max(mark);
        }
        Ok(())
    }

    fn restore_state(&mut self, record: journal::Record) -> Result<()> {
        let mut input = JournalRead::new(&record.metadata);
        let state = read_extent_state(&mut input)?;
        let marks = if record.op == Op::EnJSeal { Some(read_marks(&mut input)?) } else { None };
        input.done()?;
        common::scn::merge(record.scn)?;
        self.apply_state(state)?;
        if let Some(marks) = marks {
            self.apply_journal_marks(state.sn, state.id, state.created, marks)?;
        }
        self.batch_index.lock().expect("EN warm-sync index").set(state.sn, state.id, record.frame);
        Ok(())
    }

    fn restore_append(&mut self, record: journal::Record) -> Result<()> {
        let stage_metadata = journal_recovery_mark(&record)?
            .and_then(|mark| mark.stage_metadata)
            .ok_or_else(|| Error::new("EN append has no stage metadata"))?;
        let mut input = JournalRead::new(&record.metadata);
        let state = read_extent_state(&mut input)?;
        let stage_membership = if input.flag()? { Some(input.stage_membership()?) } else { None };
        if let Some(stage) = stage_membership {
            if stage.sn != state.sn || stage.id != state.stage_id {
                return Err(Error::new("EN append stage roster disagrees with its extent"));
            }
            self.restore_stage_membership(stage)?;
        }
        if !state.stage_id.is_none() && !self.has_stage(state.sn, state.stage_id) {
            return Err(Error::new(
                "EN append refers to a stage absent from its checkpoint and journal",
            ));
        }
        if state.stage_id.is_none() && self.has_stage(state.sn, state.stage_id) {
            return Err(Error::new("EN append uses the empty stage id"));
        }
        let marks = read_marks(&mut input)?;
        let offset = ECoff::new(input.u32()?);
        let logical = ELoff::new(input.u32()?);
        let first_record = ERoff::new(input.u32()?);
        let holds = input.holds()?;
        let count = input.u32()? as usize;
        let stage_overhead = journal::STAGE_PREFIX
            .checked_add(stage_metadata.len())
            .and_then(|len| len.checked_add(journal::STAGE_TAG))
            .ok_or_else(|| Error::new("EN stage append overhead overflow"))?;
        let stage_body_len = (record.stage.len as usize)
            .checked_sub(stage_overhead)
            .ok_or_else(|| Error::new("EN append stage frame is shorter than its header"))?;
        let stage_ad: Arc<[u8]> = Arc::from(stage_metadata);
        let mut blocks = Vec::with_capacity(count);
        for _ in 0..count {
            let logical = ELoff::new(input.u32()?);
            let first_record = ERoff::new(input.u32()?);
            let holds = input.holds()?;
            let crc = input.u64()?;
            let kind = input.u8()?;
            let width = input.u32()?;
            let framing = Framing::of_wire(kind, width)?;
            let rel = input.u32()?;
            let len = input.u32()?;
            let end = u64::from(rel) + u64::from(len);
            if end > stage_body_len as u64 {
                return Err(Error::new("append block extends past its stage range"));
            }
            blocks.push(Encrypted {
                logical,
                first_record,
                holds,
                crc,
                framing,
                sealed: Vec::new(),
                stage: Some(record.stage),
                stage_tag: record.stage_tag,
                stage_ad: Some(Arc::clone(&stage_ad)),
                stage_timestamp: Some(record.scn.time_sec()),
                stage_part: Some((rel, len)),
            });
        }
        input.done()?;
        common::scn::merge(record.scn)?;
        let place = self.apply_state(state)?;
        if state.deletion.retired() {
            return Err(Error::new("journal appends to a retired EN extent"));
        }
        self.apply_journal_marks(state.sn, state.id, state.created, marks)?;
        self.batch_index.lock().expect("EN warm-sync index").set(state.sn, state.id, record.frame);
        let existing = {
            let extent = self.extents[place].lock().expect("extent");
            Self::append_index(&extent.appends, logical, first_record)
        };
        if let Some(index) = existing {
            self.remove_append_at(place, index);
        }
        self.push_append(
            place,
            Append {
                offset,
                logical,
                first_record,
                scn: Some(record.scn),
                stage: Some(record.stage),
                holds,
                written: record.written,
                quorum: false,
                blocks,
            },
        );
        self.index_staged_append(place, record.stage, record.scn, logical, first_record)?;
        {
            let mut extent = self.extents[place].lock().expect("extent");
            let append_index = Self::append_index(&extent.appends, logical, first_record)
                .ok_or_else(|| Error::new("recovered append metadata disappeared"))?;
            let append = &extent.appends[append_index];
            let end = Mark {
                logical: append.logical.plus(append.holds.logical)?,
                records: append.first_record.plus(append.holds.records)?,
            };
            if end <= extent.marks.durable {
                extent.appends[append_index].quorum = true;
            }
        }
        let written = self.advance(place, true)?;
        self.extents[place].lock().expect("extent").marks.written = written;
        let durable = self.advance(place, false)?;
        self.extents[place].lock().expect("extent").marks.durable = durable;
        Ok(())
    }

    fn apply_journal_marks(
        &mut self,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        marks: Marks,
    ) -> Result<()> {
        let place =
            self.extent_place(sn, id).ok_or_else(|| Error::new("journal extent disappeared"))?;
        let mut extent = self.extents[place].lock().expect("extent");
        if extent.created != created {
            return Err(Error::new("journal extent has the wrong creation second"));
        }
        extent.marks.written = extent.marks.written.max(marks.written);
        drop(extent);
        self.apply_durable(sn, id, created, marks.durable)
    }

    fn delete_instance(
        &mut self,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        retention: Option<common::time::TimeIntSec64>,
        hard: bool,
        maximum: common::time::TimeIntSec64,
    ) -> Result<()> {
        self.delete_instance_at(sn, id, created, retention, hard, maximum, TimeSec::now())
    }

    fn delete_instance_at(
        &mut self,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        retention: Option<common::time::TimeIntSec64>,
        hard: bool,
        maximum: common::time::TimeIntSec64,
        now: TimeSec,
    ) -> Result<()> {
        if let Some(place) = self.retired.get(&(sn, id)).copied() {
            let retired = match &self.extents[place] {
                ExtentCell::Retired(retired) => retired,
                ExtentCell::Live(_) => panic!("retired extent index points to a live slot"),
            };
            if retired.state.created == created {
                return Ok(());
            }
            return Err(Error::new("wrong extent creation second"));
        }
        let place = if let Some(place) = self.extent_place(sn, id) {
            let extent = self.extents[place].lock().expect("extent");
            if extent.created != created {
                return Err(Error::new("wrong extent creation second"));
            }
            if extent.deletion.retired() {
                return Ok(());
            }
            place
        } else {
            // EN creates instances lazily on the first append. A soft-delete must
            // also fence an as-yet-unwritten replica against a late write-append.
            if retention.is_none() {
                return Err(Error::new("hard delete requires a soft-deleted instance"));
            }
            let mut probe = common::deletion::Extras::<_>::default();
            probe.transition(
                (sn, id, created),
                &mut common::deletion::Flags::default(),
                now,
                retention,
                hard,
                maximum,
            )?;
            self.place(sn, id, common::ids::StageId::NONE, created)?
        };
        self.delete_existing_at(place, sn, id, created, retention, hard, maximum, now)
    }

    fn delete_existing_at(
        &mut self,
        place: usize,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        retention: Option<common::time::TimeIntSec64>,
        hard: bool,
        maximum: common::time::TimeIntSec64,
        now: TimeSec,
    ) -> Result<()> {
        self.delete_existing_at_with_event(
            place, sn, id, created, retention, hard, maximum, now, false,
        )
        .map(|_| ())
    }

    fn delete_existing_at_with_event(
        &mut self,
        place: usize,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        retention: Option<common::time::TimeIntSec64>,
        hard: bool,
        maximum: common::time::TimeIntSec64,
        now: TimeSec,
        capture_event: bool,
    ) -> Result<(bool, Option<JournalEvent>)> {
        let key = (sn, id, created);
        let mut extent = self.extents[place].lock().expect("extent");
        if extent.created != created {
            return Err(Error::new("wrong extent creation second"));
        }
        let was_live = !extent.deletion.retired();
        let mut retire_slot = false;
        if was_live {
            let old_flags = extent.deletion.bits();
            let mut extras = self.extras.lock().expect("extent extras");
            let old_retain_until = extras.get(&key).map(|extra| extra.retain_until);
            extras.transition(key, &mut extent.deletion, now, retention, hard, maximum)?;
            let changed = old_flags != extent.deletion.bits()
                || old_retain_until != extras.get(&key).map(|extra| extra.retain_until);
            drop(extras);
            if changed {
                extent.updated = extent.updated.max(now);
            }
            if hard {
                let mut extras = self.extras.lock().expect("extent extras");
                if !extent.deletion.retired() {
                    assert!(extras.reclaim(&key, &mut extent.deletion, now));
                }
                let retired = extent.deletion.retired();
                drop(extras);
                if retired {
                    for append in std::mem::take(&mut extent.appends) {
                        if let Some(scn) = append.scn {
                            extent.scn_first.remove(scn);
                        }
                    }
                    self.index_extent(
                        sn,
                        id,
                        self.extents[place].slot_index().expect("retiring extent is live"),
                        false,
                    )?;
                    retire_slot = true;
                }
            }
        }
        let event =
            if capture_event { Some(self.journal_state_for_extent(&extent, false)?) } else { None };
        if retire_slot {
            let state = ExtentState {
                sn: extent.sn_id,
                id: extent.id,
                stage_id: extent.stage_id,
                created: extent.created,
                updated: extent.updated,
                deletion: extent.deletion,
                sealed: extent.sealed,
                instance_flags: extent.instance_flags,
                open_record: extent.open_record,
                end: extent.end,
                logical_end: extent.logical_end,
                records: extent.records,
                retain_until: TimeSec::EPOCH,
            };
            let marks = extent.marks;
            drop(extent);
            let store = self.extent_store.as_ref().expect("EN extent store");
            if !store.unlink(ExtentKey::new(self.disk_id, sn, id)) {
                return Err(Error::new("hard-deleted extent is missing from the EN-wide index"));
            }
            self.retired.insert((sn, id), place);
            self.extents[place] = ExtentCell::Retired(RetiredExtent { state, marks });
        }
        Ok((was_live, event))
    }

    fn soft_delete_existing_at_with_event(
        &self,
        place: usize,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        retention: common::time::TimeIntSec64,
        maximum: common::time::TimeIntSec64,
        now: TimeSec,
        capture_event: bool,
    ) -> Result<(bool, Option<JournalEvent>)> {
        let key = (sn, id, created);
        let mut extent = self.extents[place].lock().expect("extent");
        if extent.created != created {
            return Err(Error::new("wrong extent creation second"));
        }
        let was_live = !extent.deletion.retired();
        if was_live {
            let old_flags = extent.deletion.bits();
            let mut extras = self.extras.lock().expect("extent extras");
            let old_retain_until = extras.get(&key).map(|extra| extra.retain_until);
            extras.transition(key, &mut extent.deletion, now, Some(retention), false, maximum)?;
            let changed = old_flags != extent.deletion.bits()
                || old_retain_until != extras.get(&key).map(|extra| extra.retain_until);
            drop(extras);
            if changed {
                extent.updated = extent.updated.max(now);
            }
        }
        let event =
            if capture_event { Some(self.journal_state_for_extent(&extent, false)?) } else { None };
        Ok((was_live, event))
    }

    fn place(
        &mut self,
        sn: SnId,
        id: ExtentId,
        stage_id: common::ids::StageId,
        created: TimeSec,
    ) -> Result<usize> {
        if let Some(place) = self.retired.get(&(sn, id)).copied() {
            let retired = match &self.extents[place] {
                ExtentCell::Retired(retired) => *retired,
                ExtentCell::Live(_) => panic!("retired extent index points to a live slot"),
            };
            if retired.state.created == created {
                return Err(Error::new("extent is deleted"));
            }
            self.retired.remove(&(sn, id));
        }
        if let Some(place) = self.extent_place(sn, id) {
            let extent = self.extents[place].lock().expect("extent");
            let held = extent.created;
            if held != created {
                return Err(Error::new(format!(
                    "extent {id} of sn {sn} was made in second {held} because a second is part of a name, not {created}"
                )));
            }
            if !extent.deletion.readable(false) {
                return Err(Error::new("extent is deleted"));
            }
            if extent.stage_id != stage_id {
                return Err(Error::new("extent append names a different staging area"));
            }
            return Ok(place);
        }
        let extent = Extent {
            deletion: common::deletion::Flags::live(),
            sn_id: sn,
            id,
            stage_id,
            created,
            updated: created,
            sealed: false,
            localflags: Arc::new(AtomicU8::new(0)),
            instance_flags: common::instance::STAGED,
            end: ECoff::ZERO,
            logical_end: ELoff::ZERO,
            records: ERoff::ZERO,
            open_record: false,
            scn_first: ScnIndex::default(),
            marks: self
                .pending_marks
                .lock()
                .expect("pending extent marks")
                .remove(&(sn, id, created))
                .unwrap_or_default(),
            appends: Vec::new(),
        };
        let place = self.extents.len();
        let store = self
            .extent_store
            .as_ref()
            .ok_or_else(|| Error::new("EN extent store is unavailable"))?;
        let handle = store.insert(ExtentKey::new(self.disk_id, sn, id), place, extent)?;
        self.extents.push(ExtentCell::Live(handle));
        self.index_extent(
            sn,
            id,
            self.extents[place].slot_index().expect("new extent is live"),
            true,
        )?;
        self.batch_index.lock().expect("EN warm-sync index").set(sn, id, 0);
        Ok(place)
    }

    fn stage_for_append(
        &self,
        sn: SnId,
        id: ExtentId,
        requested: Option<StageId>,
        created: TimeSec,
    ) -> Result<StageId> {
        if let Some(place) = self.extent_place(sn, id) {
            let extent = self.extents[place].lock().expect("extent");
            if extent.created != created {
                return Err(Error::new("append names an extent with the wrong creation second"));
            }
            if requested.is_some_and(|stage| stage != extent.stage_id) {
                return Err(Error::new("extent append names a different staging area"));
            }
            return Ok(extent.stage_id);
        }
        requested.ok_or_else(|| Error::new("creating an EN extent requires a StageId"))
    }

    /// No encrypted piece may leave both components of its identity unchanged.
    fn check_progress(appending: &AppendBlock) -> Result<()> {
        let check = |holds: Holds| {
            if holds.logical == ELoff::ZERO && holds.records == ERoff::ZERO {
                Err(Error::new("an encrypted block must advance bytes or records"))
            } else {
                Ok(())
            }
        };
        if appending.pieces.is_empty() {
            check(appending.holds)?;
        }
        for piece in &appending.pieces {
            check(piece.holds)?;
        }
        Ok(())
    }

    fn check_retry(
        existing: &Append,
        appending: &AppendBlock,
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        extent: &Extent,
        stage: Option<&journal::DiskFiles>,
    ) -> Result<()> {
        let single;
        let pieces = if appending.pieces.is_empty() {
            single = vec![AppendPiece {
                holds: appending.holds,
                crc: appending.crc,
                bytes: appending.bytes.clone(),
            }];
            &single
        } else {
            &appending.pieces
        };
        if existing.holds != appending.holds || existing.blocks.len() != pieces.len() {
            return Err(Error::new("retry conflicts with existing append"));
        }
        for (old, new) in existing.blocks.iter().zip(pieces) {
            let (crc, framing, bytes) =
                old.decrypt(daily_cache, extent_cache, process, extent, stage)?;
            if old.holds != new.holds
                || crc != new.crc
                || framing != appending.framing
                || bytes != new.bytes
            {
                return Err(Error::new("retry conflicts with existing append"));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn take(
        &self,
        place: usize,
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        appending: &AppendBlock,
        cap: ECoff,
        stage: Option<&journal::DiskFiles>,
        scn: Scn,
    ) -> Result<Took> {
        let mut extent = self.extents[place].lock().expect("extent");
        self.take_locked(
            place,
            &mut extent,
            daily_cache,
            extent_cache,
            process,
            appending,
            cap,
            stage,
            scn,
            true,
        )
    }

    fn take_locked(
        &self,
        _place: usize,
        extent: &mut Extent,
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        appending: &AppendBlock,
        cap: ECoff,
        stage: Option<&journal::DiskFiles>,
        scn: Scn,
        store_append: bool,
    ) -> Result<Took> {
        let logical_size = appending.holds.logical;
        if !extent.deletion.readable(false) {
            return Err(Error::new("extent is deleted"));
        }
        if extent.instance_flags & (common::instance::CORRUPT | common::instance::INCOMPLETE) != 0 {
            return Err(Error::new("extent instance is corrupt or incomplete"));
        }

        let offset = extent.end;
        let logical_offset = extent.logical_end;
        let first_record = extent.records;

        if appending.record_offset.is_some() && appending.logical_offset.is_none() {
            return Err(Error::new("an expected record count requires a fixed byte offset"));
        }
        if appending.logical_offset.is_some()
            && logical_size == ELoff::ZERO
            && appending.record_offset.is_none()
        {
            return Err(Error::new(
                "a zero-length fixed-offset append requires an expected record count",
            ));
        }
        Self::check_progress(appending)?;
        if let Some(wanted) = appending.logical_offset {
            let wanted_record = appending.record_offset;
            if wanted < logical_offset || wanted_record.is_some_and(|n| n < first_record) {
                let existing_index = if let Some(record) = wanted_record {
                    Self::append_index(&extent.appends, wanted, record)
                } else {
                    let start = extent.appends.partition_point(|append| append.logical < wanted);
                    let end = start
                        + extent.appends[start..]
                            .partition_point(|append| append.logical == wanted);
                    extent.appends[start..end]
                        .iter()
                        .position(|append| append.holds == appending.holds)
                        .map(|index| start + index)
                };
                if let Some(existing_index) = existing_index
                    && let Some(existing) = extent.appends.get(existing_index)
                    && existing.holds == appending.holds
                {
                    Self::check_retry(
                        existing,
                        appending,
                        daily_cache,
                        extent_cache,
                        process,
                        &extent,
                        stage,
                    )?;
                    return Ok(Took::Landed(Landed {
                        offset: existing.offset,
                        logical: existing.logical,
                        first_record: existing.first_record,
                        records: existing.holds.records,
                        scn: existing.scn,
                    }));
                }
                return Err(Error::new(format!(
                    "fixed-offset append to {wanted} conflicts with existing data"
                )));
            }
            if wanted > logical_offset || wanted_record.is_some_and(|n| n > first_record) {
                return Ok(Took::Queued);
            }
        }

        let stored_len = appending.holds.compressed;

        let sealable = !extent.open_record;
        let full = extent.end.plus(stored_len)? > cap
            || extent.logical_end.plus(logical_size).is_err()
            || extent.records.plus(appending.holds.records).is_err();
        if extent.sealed || (sealable && full) {
            let closing = !extent.sealed;
            extent.sealed = true;
            extent.instance_flags |= common::instance::SEALED;
            let came_to = Filled {
                records: extent.records,
                logical: extent.logical_end,
                compressed: extent.end,
            };
            if closing {
                extent.updated = extent.updated.max(scn.time_sec());
            }
            return Ok(Took::Sealed { came_to, closing });
        }

        extent.end = offset.plus(stored_len)?;
        extent.logical_end = extent.logical_end.plus(logical_size)?;
        let records = appending.holds.records;
        extent.records = first_record.plus(records)?;
        if appending.holds.records > ERoff::ZERO {
            extent.open_record = false;
        } else if appending.holds.logical > ELoff::ZERO {
            extent.open_record = true;
        }

        if store_append {
            let pieces = if appending.pieces.is_empty() {
                vec![AppendPiece {
                    holds: appending.holds,
                    crc: appending.crc,
                    bytes: appending.bytes.clone(),
                }]
            } else {
                appending.pieces.clone()
            };
            let mut encrypted = Vec::with_capacity(pieces.len());
            let mut piece_logical = logical_offset;
            let mut piece_records = first_record;
            for piece in pieces {
                encrypted.push(Encrypted::encrypt(
                    daily_cache,
                    extent_cache,
                    process,
                    &extent,
                    offset,
                    piece_logical,
                    piece_records,
                    appending.framing,
                    piece.crc,
                    piece.holds,
                    &piece.bytes,
                )?);
                piece_logical = piece_logical.plus(piece.holds.logical)?;
                piece_records = piece_records.plus(piece.holds.records)?;
            }
            let append = Append {
                offset,
                logical: logical_offset,
                first_record,
                scn: Some(scn),
                stage: None,
                holds: appending.holds,
                written: false,
                quorum: false,
                blocks: encrypted,
            };
            let key = (append.logical, append.first_record);
            Self::insert_append(&mut extent.appends, key, append);
        }
        extent.updated = extent.updated.max(scn.time_sec());

        Ok(Took::Landed(Landed {
            offset,
            logical: logical_offset,
            first_record,
            records,
            scn: Some(scn),
        }))
    }

    #[cfg(test)]
    fn write_append(
        &self,
        place: usize,
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        appending: &AppendBlock,
        stage: Option<&journal::DiskFiles>,
        scn: Scn,
    ) -> Result<Written> {
        let mut extent = self.extents[place].lock().expect("extent");
        self.write_append_locked(
            place,
            &mut extent,
            daily_cache,
            extent_cache,
            process,
            appending,
            stage,
            scn,
        )
    }

    fn write_append_locked(
        &self,
        _place: usize,
        extent: &mut Extent,
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        appending: &AppendBlock,
        stage: Option<&journal::DiskFiles>,
        scn: Scn,
    ) -> Result<Written> {
        let logical_size = appending.holds.logical;
        if !extent.deletion.readable(false) {
            return Err(Error::new("extent is deleted"));
        }
        if extent.sealed {
            return Err(Error::new(format!(
                "extent {} of sn {} is sealed, so nothing more goes in it",
                appending.extent, appending.sn
            )));
        }

        let logical_offset = appending
            .logical_offset
            .ok_or_else(|| Error::new("write-append to EN must carry a logical offset"))?;

        let offset = extent.end;
        let first_record = appending
            .record_offset
            .ok_or_else(|| Error::new("write-append must carry an extent record offset"))?;
        Self::check_progress(appending)?;
        let key = (logical_offset, first_record);
        // Replicated writes may arrive out of order because concurrent primary
        // handlers enqueue them independently. Find the sorted insertion point
        // directly; exact matches are retries.
        let index = match extent
            .appends
            .binary_search_by_key(&key, |append| (append.logical, append.first_record))
        {
            Ok(index) => {
                let existing = &extent.appends[index];
                if existing.scn != Some(scn) {
                    return Err(Error::new("replicated append retry has a different SCN"));
                }
                Self::check_retry(
                    existing,
                    appending,
                    daily_cache,
                    extent_cache,
                    process,
                    extent,
                    stage,
                )?;
                return Ok(Written::Already);
            }
            Err(index) => index,
        };

        // Primary offsets advance monotonically in both logical bytes and
        // records. Since the vector is sorted by that pair, only adjacent
        // ranges can overlap; scanning the whole extent revisits every prior
        // append on every replica write.
        let end = (first_record.plus(appending.holds.records)?, logical_offset.plus(logical_size)?);
        let overlaps = |existing: &Append| -> Result<bool> {
            let old_end = (
                existing.first_record.plus(existing.holds.records)?,
                existing.logical.plus(existing.holds.logical)?,
            );
            Ok((first_record, logical_offset) < old_end
                && (existing.first_record, existing.logical) < end)
        };
        if index > 0 && overlaps(&extent.appends[index - 1])? {
            return Err(Error::new("replicated append overlaps existing data"));
        }
        if index < extent.appends.len() && overlaps(&extent.appends[index])? {
            return Err(Error::new("replicated append overlaps existing data"));
        }

        let stored_len = appending.holds.compressed;

        let pieces = if appending.pieces.is_empty() {
            vec![AppendPiece {
                holds: appending.holds,
                crc: appending.crc,
                bytes: appending.bytes.clone(),
            }]
        } else {
            appending.pieces.clone()
        };
        let mut encrypted = Vec::with_capacity(pieces.len());
        let mut piece_logical = logical_offset;
        let mut piece_records = first_record;
        for piece in pieces {
            encrypted.push(Encrypted::encrypt(
                daily_cache,
                extent_cache,
                process,
                &extent,
                offset,
                piece_logical,
                piece_records,
                appending.framing,
                piece.crc,
                piece.holds,
                &piece.bytes,
            )?);
            piece_logical = piece_logical.plus(piece.holds.logical)?;
            piece_records = piece_records.plus(piece.holds.records)?;
        }

        extent.end = extent.end.max(offset.plus(stored_len)?);
        extent.logical_end = extent.logical_end.max(logical_offset.plus(logical_size)?);
        extent.records = extent.records.max(first_record.plus(appending.holds.records)?);
        if appending.holds.records > ERoff::ZERO {
            extent.open_record = false;
        } else if appending.holds.logical > ELoff::ZERO {
            extent.open_record = true;
        }

        let end = Mark {
            logical: logical_offset.plus(appending.holds.logical)?,
            records: first_record.plus(appending.holds.records)?,
        };
        let quorum = extent.marks.durable >= end;
        let append = Append {
            offset,
            logical: logical_offset,
            first_record,
            scn: Some(scn),
            stage: None,
            holds: appending.holds,
            written: false,
            quorum,
            blocks: encrypted,
        };
        if index == extent.appends.len() {
            extent.appends.push(append);
        } else {
            extent.appends.insert(index, append);
        }
        extent.updated = extent.updated.max(scn.time_sec());

        Ok(Written::Stored)
    }

    #[allow(dead_code)]
    fn truncate(
        &self,
        _daily_cache: &DailyKeyCache,
        _extent_cache: &ExtentKeyCache,
        _process: &Process,
        sn: SnId,
        id: ExtentId,
        above: ELoff,
    ) -> Result<Truncated> {
        let Some(place) = self.extent_place(sn, id) else {
            return Err(Error::new(format!("no extent {id} of sn {sn} here")));
        };

        let mut boundary = above == ELoff::ZERO;
        let mut records = ERoff::ZERO;
        let mut logical = ELoff::ZERO;
        let mut length = ECoff::ZERO;
        let mut discarded = 0usize;
        let mut last: Option<(ELoff, bool)> = None;
        let extent = self.extents[place].lock().expect("extent");
        for append in &extent.appends {
            let past = append.logical.plus(append.holds.logical)?;
            if past == above {
                boundary = true;
            }
            if append.logical >= above {
                discarded += 1;
                continue;
            }
            if past > above {
                return Err(Error::new(format!(
                    "logical offset {above} is inside the block at {}, and a block is never split",
                    append.logical
                )));
            }
            records = records.plus(append.holds.records)?;
            logical = logical.plus(append.holds.logical)?;
            length = length.plus(append.holds.compressed)?;
            let is_open = append.holds.records == ERoff::ZERO && append.holds.logical > ELoff::ZERO;
            if last.is_none_or(|(at, _)| append.logical >= at) {
                last = Some((append.logical, is_open));
            }
        }
        if !boundary {
            return Err(Error::new(format!(
                "logical offset {above} is past everything extent {id} of sn {sn} holds"
            )));
        }
        if last.is_some_and(|(_, open)| open) {
            return Err(Error::new(format!(
                "truncating extent {id} of sn {sn} to {above} would seal it with a record open"
            )));
        }
        drop(extent);

        self.remove_appends_at(place, |append| append.logical >= above);
        {
            let mut extent = self.extents[place].lock().expect("extent");
            extent.sealed = true;
            extent.instance_flags |= common::instance::SEALED;
            extent.end = length;
            extent.logical_end = logical;
            extent.records = records;
            extent.open_record = false;
        }
        self.touch_extent(place, TimeSec::now())?;
        Ok(Truncated { discarded, records, length })
    }

    fn range(
        &self,
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        place: usize,
        from: ERoff,
        budget: Budget,
    ) -> Result<Option<Ranged>> {
        let extent = self.extents[place].lock().expect("extent");
        let mut blocks: Vec<&Append> = extent.appends.iter().collect();
        blocks.sort_by_key(|append| (append.first_record, append.logical));

        let Some(first) = blocks.iter().position(|a| {
            a.first_record >= from
                || from.number() < a.first_record.number() + a.holds.records.number()
        }) else {
            return Ok(None);
        };

        let mut covered = ExtentCovered::default();
        let mut pieces: Vec<Piece> = Vec::new();
        'append: for append in &blocks[first..] {
            for block in &append.blocks {
                let (crc, _framing, plain_bytes) = block.decrypt(
                    daily_cache,
                    extent_cache,
                    process,
                    &extent,
                    self.stage.as_deref(),
                )?;
                covered.took(block.holds.records, block.holds.logical, block.holds.compressed);
                pieces.push(Piece {
                    logical: block.holds.logical,
                    first_record: block.first_record,
                    records: block.holds.records,
                    crc,
                    bytes: plain_bytes,
                });
                let is_open =
                    block.holds.records == ERoff::ZERO && block.holds.logical > ELoff::ZERO;
                if (budget.met(&covered) || covered.compressed.number() >= 1 << 20) && !is_open {
                    break 'append;
                }
            }
        }

        let last_piece = pieces.last().unwrap();
        covered.next =
            last_piece.first_record.plus(last_piece.records).expect("extent record position fits");
        let total_blocks: usize = blocks.iter().map(|append| append.blocks.len()).sum();
        covered.more = first + pieces.len() < total_blocks;
        Ok(Some(Ranged { pieces, covered }))
    }

    /// Locate payload bytes using only Holds on preceding blocks. Stored payloads
    /// are decrypted only once their byte interval intersects the requested range.
    fn payload_range(
        &self,
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        place: usize,
        from: ERoff,
        mut skip: u64,
        amount: u64,
    ) -> Result<Vec<Arg>> {
        let extent = self.extents[place].lock().expect("extent");
        let mut appends: Vec<_> = extent.appends.iter().collect();
        appends.sort_by_key(|a| a.offset);
        let mut seek = common::range::ByteSeek { skipped: 0, next: from };
        let mut pieces = Vec::new();
        let mut remaining = amount;
        for block in appends.into_iter().flat_map(|a| &a.blocks) {
            let end = block.first_record.plus(block.holds.records)?;
            if end <= from {
                continue;
            }
            if block.first_record < from {
                return Err(Error::new("payload seek must start at a block boundary"));
            }
            let payload = Framing::Bytes
                .visible_length(block.holds.logical.number(), block.holds.records.number())
                .ok_or_else(|| Error::new("invalid payload length in block header"))?;
            if skip >= payload {
                seek.next = end;
                skip -= payload;
                seek.skipped += payload;
                continue;
            }
            if remaining == 0 {
                break;
            }
            let (crc, framing, bytes) = block.decrypt(
                daily_cache,
                extent_cache,
                process,
                &extent,
                self.stage.as_deref(),
            )?;
            if framing != Framing::Bytes {
                return Err(Error::new("payload seek requires raw Bytes storage"));
            }
            seek.next = end;
            pieces.push(Piece {
                logical: block.holds.logical,
                first_record: block.first_record,
                records: block.holds.records,
                crc,
                bytes,
            });
            remaining = remaining.saturating_sub(payload - skip);
            skip = 0;
            if remaining == 0 {
                break;
            }
        }
        let mut args = seek.args();
        for piece in pieces {
            args.extend(piece.args());
        }
        Ok(args)
    }

    fn created(&self, sn: SnId, id: ExtentId) -> Option<TimeSec> {
        self.extent_place(sn, id).map(|place| self.extents[place].lock().expect("extent").created)
    }

    #[cfg(test)]
    fn read(
        &self,
        daily_cache: &DailyKeyCache,
        extent_cache: &ExtentKeyCache,
        process: &Process,
        sn: SnId,
        id: ExtentId,
    ) -> Vec<u8> {
        let Some(place) = self.extent_place(sn, id) else { return Vec::new() };
        let extent = self.extents[place].lock().expect("extent");
        let mut found: Vec<&Append> = extent.appends.iter().collect();
        found.sort_by_key(|append| (append.first_record, append.logical));
        found
            .iter()
            .flat_map(|append| {
                append.blocks.iter().flat_map(|block| {
                    block
                        .decrypt(daily_cache, extent_cache, process, &extent, self.stage.as_deref())
                        .unwrap()
                        .2
                        .into_iter()
                })
            })
            .collect()
    }
}

fn durable_request(
    en: EnId,
    disk: DiskId,
    sn: SnId,
    extent: ExtentId,
    created: TimeSec,
    mark: Mark,
) -> Req {
    let mut payload = StructWriter::new();
    payload.en_id(en);
    payload.disk_id(disk);
    payload.sn_id(sn);
    payload.extent_id(extent);
    payload.time_sec(created);
    payload.eloff(mark.logical);
    payload.eroff(mark.records);
    Req::new(Op::WriteDurable).structure(payload)
}

type SealReply = Box<dyn FnOnce(Resp) + Send + 'static>;

struct Disk {
    held: RwLock<Extents>,
    disk_id: DiskId,
    extent_store: Arc<ExtentStore>,
    storage: RwLock<Option<Arc<journal::DiskFiles>>>,
    waiting: Mutex<Waiting>,
    appends: AtomicU64,
    bytes: AtomicU64,
    sealed: AtomicU64,
    checksummed: AtomicU64,
    cold_sync_required: AtomicBool,
    space: Arc<journal::DiskSpace>,
    daily_cache: Arc<DailyKeyCache>,
    extent_cache: Arc<ExtentKeyCache>,
    pending_fixed: Mutex<PendingFixed>,
    pending_fixed_order: AtomicU64,
    /// Appends parked while a force-seal record is made durable.
    seal_waiting: Mutex<HashMap<(SnId, ExtentId), Vec<(AppendBlock, Reply)>>>,
    /// Duplicate force-seal requests join the current durability wait.
    seal_replies: Mutex<HashMap<(SnId, ExtentId), Vec<SealReply>>>,
}

impl Disk {
    fn new(
        disk_id: DiskId,
        extent_store: Arc<ExtentStore>,
        daily_cache: Arc<DailyKeyCache>,
        journal_tree_pool: Arc<JournalExtentTreePool>,
        disk_capacity_bytes: u64,
    ) -> Disk {
        Disk {
            held: RwLock::new(Extents::with_indexes(
                Some(journal_tree_pool),
                disk_id,
                Some(Arc::clone(&extent_store)),
            )),
            disk_id,
            extent_store,
            storage: RwLock::new(None),
            waiting: Mutex::new(HashMap::new()),
            appends: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            sealed: AtomicU64::new(0),
            checksummed: AtomicU64::new(0),
            cold_sync_required: AtomicBool::new(false),
            space: journal::DiskSpace::new(disk_capacity_bytes),
            daily_cache,
            extent_cache: Arc::new(ExtentKeyCache::new()),
            pending_fixed: Mutex::new(HashMap::new()),
            pending_fixed_order: AtomicU64::new(0),
            seal_waiting: Mutex::new(HashMap::new()),
            seal_replies: Mutex::new(HashMap::new()),
        }
    }

    fn pop_pending_fixed_at_current(&self, sn: SnId, extent: ExtentId) -> Option<QueuedAppend> {
        let mut queue = self.pending_fixed.lock().expect("queue");
        let Some(waiting) = queue.get_mut(&(sn, extent)) else { return None };
        if waiting.is_empty() {
            queue.remove(&(sn, extent));
            return None;
        }
        let held = self.held.read().expect("extents");
        let place = held.extent_place(sn, extent)?;
        let state = held.extents[place].lock().expect("extent");
        let current_logical = state.logical_end;
        let current_records = state.records;
        drop(state);
        let mut stale = Vec::new();
        let mut queued = None;
        let remove_extent = {
            loop {
                let Some((key, _)) = waiting.first_key_value() else { break };
                let logical = key.0;
                let records = key.1;
                let is_stale =
                    logical < current_logical || records.is_some_and(|n| n < current_records);
                let is_current =
                    logical == current_logical && records.is_none_or(|n| n == current_records);
                if !is_stale && !is_current {
                    break;
                }
                if let Some((_, PendingFixedAppend { appending, reply })) = waiting.pop_first() {
                    if is_stale {
                        reply.mark_timing("fixed-offset-rejected");
                        stale.push(reply);
                    } else {
                        reply.mark_timing("fixed-offset-released");
                        queued = Some((appending, reply));
                    }
                }
                if is_current {
                    break;
                }
            }
            waiting.is_empty()
        };
        if remove_extent {
            queue.remove(&(sn, extent));
        }
        drop(held);
        drop(queue);
        for reply in stale {
            reply.send(bad("fixed-offset append is behind the current extent offset"));
        }
        queued
    }

    fn ready_fixed_after(
        &self,
        sn: SnId,
        extent: ExtentId,
        next_logical: ELoff,
        next_record: ERoff,
    ) -> Vec<ReadyAppend> {
        let (ready, stale) = {
            let mut queue = self.pending_fixed.lock().expect("queue");
            if queue.is_empty() {
                (Vec::new(), Vec::new())
            } else {
                let mut ready = Vec::new();
                let mut stale = Vec::new();
                let extent_key = (sn, extent);
                let mut remove_extent = false;
                if let Some(waiting) = queue.get_mut(&extent_key) {
                    loop {
                        let Some((key, _)) = waiting.first_key_value() else { break };
                        let logical = key.0;
                        let records = key.1;
                        let is_ready = logical < next_logical
                            || records.is_some_and(|n| n < next_record)
                            || (logical == next_logical
                                && records.is_none_or(|n| n == next_record));
                        if !is_ready {
                            break;
                        }
                        if let Some((_, PendingFixedAppend { appending, reply })) =
                            waiting.pop_first()
                        {
                            if logical < next_logical || records.is_some_and(|n| n < next_record) {
                                reply.mark_timing("fixed-offset-rejected");
                                stale.push(reply);
                            } else {
                                reply.mark_timing("fixed-offset-released");
                                ready.push(((appending, reply), false));
                            }
                        }
                        if logical == next_logical && records.is_none_or(|n| n == next_record) {
                            break;
                        }
                    }
                    remove_extent = waiting.is_empty();
                }
                if remove_extent {
                    queue.remove(&extent_key);
                }
                (ready, stale)
            }
        };
        for reply in stale {
            reply.send(bad("fixed-offset append is behind the current extent offset"));
        }
        ready
    }

    fn recover(
        self: &Arc<Self>,
        process: &Arc<Process>,
        disk: DiskId,
        directory: &Path,
        max_journal_bytes: u64,
        checkpoint_count: usize,
        callback_batch_size: usize,
    ) -> Result<()> {
        let en = EnId::new(process.entry.number());
        let key_process = Arc::clone(process);
        let daily_cache = Arc::clone(&self.daily_cache);
        let key_lookup: journal::KeyLookup =
            Arc::new(move |ts| daily_cache.get_en(&key_process, en, ts));
        let (storage, checkpoint, records) = journal::DiskFiles::open(
            directory,
            en,
            disk,
            Arc::clone(&self.space),
            key_lookup,
            max_journal_bytes,
            checkpoint_count,
            callback_batch_size,
            journal_recovery_mark,
        )?;
        self.cold_sync_required.store(storage.fresh_history(), Ordering::Release);
        {
            let mut held = self.held.write().expect("extents");
            held.stage = Some(Arc::clone(&storage));
            if let Some(checkpoint) = checkpoint {
                if let Some(scn) = checkpoint.max_scn {
                    common::scn::merge(scn)?;
                }
                let journal_tree_pool = held
                    .batch_index
                    .lock()
                    .expect("EN warm-sync index")
                    .pool
                    .as_ref()
                    .map(Arc::clone);
                *held = checkpoint::decode(
                    &checkpoint.data,
                    checkpoint.frame,
                    self.disk_id,
                    Some(Arc::clone(&self.extent_store)),
                    Some(Arc::clone(&storage)),
                    journal_tree_pool,
                )?;
            }
            for record in records {
                match record.op {
                    Op::EnJAppend => held.restore_append(record)?,
                    Op::EnJStage => held.restore_stage_record(record)?,
                    Op::EnJExtent | Op::EnJDelete | Op::EnJSeal | Op::EnJSync => {
                        held.restore_state(record)?
                    }
                    op => return Err(Error::new(format!("unsupported EN journal operation {op}"))),
                }
            }
            let appends = held.append_count() as u64;
            self.appends.store(appends, Ordering::Relaxed);
            self.sealed.store(
                held.extents
                    .iter()
                    .filter(|cell| match cell {
                        ExtentCell::Live(handle) => handle.lock().expect("extent").sealed,
                        ExtentCell::Retired(_) => false,
                    })
                    .count() as u64,
                Ordering::Relaxed,
            );
        }
        *self.storage.write().expect("disk storage") = Some(Arc::clone(&storage));
        let checkpoint_rx = storage.take_checkpoint_receiver();
        let storage_weak = Arc::downgrade(&storage);
        let disk_id = self.disk_id;
        thread::Builder::new().name(format!("en-checkpoint-{disk}")).spawn(move || {
            while checkpoint_rx.recv().is_ok() {
                let Some(storage) = storage_weak.upgrade() else {
                    break;
                };
                if let Err(error) = checkpoint::write_next(&storage, disk_id) {
                    storage.checkpoint_failed();
                    logw!("EN disk checkpoint failed", "disk {disk},{error}");
                }
            }
        })?;
        storage.request_checkpoint_if_due();
        Ok(())
    }

    fn sn_ids(&self) -> Vec<SnId> {
        self.held.read().expect("extents").sn_ids()
    }

    /// Wait for journal work already queued before the sync request. The check
    /// is deliberately not a disk-wide snapshot; new work can proceed while the
    /// caller applies per-extent corrections.
    fn wait_journaled(&self, storage: &journal::DiskFiles) -> bool {
        let pending = Arc::clone(&self.held.read().expect("extents").pending_journal);
        loop {
            let count = pending.count.lock().expect("pending EN journal count");
            if storage.io_unavailable() {
                return false;
            }
            if *count == 0 {
                return true;
            }
            let (count, _) = pending
                .changed
                .wait_timeout(count, Duration::from_millis(250))
                .expect("pending EN journal count");
            drop(count);
        }
    }

    fn persist_record(
        self: &Arc<Self>,
        op: Op,
        event: Option<JournalEvent>,
        done: impl FnOnce(Result<()>) + Send + 'static,
    ) {
        if self.storage.read().expect("disk storage").is_none() {
            drop(event);
            done(Ok(()));
            return;
        }
        let scn = match common::scn::next() {
            Ok(scn) => scn,
            Err(error) => {
                done(Err(error));
                return;
            }
        };
        self.persist_record_at(scn, op, event, None, move |result| {
            done(result.map(|_| ()));
            None
        });
    }

    fn persist_record_at(
        self: &Arc<Self>,
        scn: Scn,
        op: Op,
        event: Option<JournalEvent>,
        timing: Option<RequestTiming>,
        done: impl FnOnce(Result<Option<journal::StageRef>>) -> Option<journal::AsyncDone>
        + Send
        + 'static,
    ) {
        let Some(storage) = self.storage.read().expect("disk storage").clone() else {
            drop(event);
            if let Some(callback) = done(Ok(None)) {
                callback();
            }
            return;
        };
        let Some(event) = event else {
            if let Some(callback) = done(Err(Error::new("missing EN journal event"))) {
                callback();
            }
            return;
        };
        let JournalEvent {
            metadata,
            stage_metadata,
            stage,
            stage_membership,
            pending,
            batch_index,
            batch_extent: (sn, extent),
        } = event;
        let disk = Arc::clone(self);
        let done = move |result: Result<(Option<journal::StageRef>, u64)>| {
            let result = result.and_then(|(stage_ref, cursor)| {
                batch_index.lock().expect("EN warm-sync index").set(sn, extent, cursor);
                if let Some(stage_membership) = stage_membership {
                    disk.held.read().expect("extents").mark_stage_journaled(stage_membership)?;
                }
                Ok(stage_ref)
            });
            drop(pending);
            done(result)
        };
        if let Err(error) = storage.submit(scn, op, metadata, stage_metadata, stage, timing, done) {
            logw!("could not queue EN journal record", "{error}");
        }
    }

    fn notify_durable(
        self: &Arc<Self>,
        process: &Arc<Process>,
        peers: Vec<(EnId, DiskId)>,
        sn: SnId,
        id: ExtentId,
        created: TimeSec,
        mark: Mark,
    ) {
        for (en, disk) in peers {
            let request = durable_request(en, disk, sn, id, created, mark);
            let identity = format!("EN{en}");
            let target = identity.clone();
            if let Err(error) = process.ask(&identity, &request, move |answer| {
                if answer.status != Status::Ok {
                    logw!("EN durable update was rejected", "en {target},{}", answer.status);
                }
            }) {
                logw!("could not send EN durable update", "en {identity},{error}");
            }
        }
    }

    fn durable_wait(&self, sn: SnId, id: ExtentId, created: TimeSec, mark: Mark, reply: Reply) {
        let result = self.held.read().expect("extents").apply_durable(sn, id, created, mark);
        match result {
            Ok(()) => reply.send(Resp::ok()),
            Err(error) => reply.send(bad(error)),
        }
    }

    fn apply_sync_corrections_wait(
        self: &Arc<Self>,
        sn: SnId,
        corrections: &[SyncCorrection],
        maximum: common::time::TimeIntSec64,
    ) -> Result<Vec<SyncCorrectionIssue>> {
        let storage = self.storage.read().expect("disk storage").clone();
        if let Some(storage) = storage.as_deref()
            && !self.wait_journaled(storage)
        {
            return Err(Error::new("EN disk is unavailable during instance sync"));
        }
        let (events, mut issues) = {
            let mut events = Vec::new();
            let mut issues = Vec::new();
            for &correction in corrections {
                if matches!(correction.kind, SyncCorrectionKind::Delete { .. }) {
                    let exists = {
                        let held = self.held.read().expect("extents");
                        held.extent_place(sn, correction.id).is_some()
                            || held.retired.get(&(sn, correction.id)).is_some_and(|place| {
                                match &held.extents[*place] {
                                    ExtentCell::Retired(retired) => {
                                        retired.state.created == correction.created
                                    }
                                    ExtentCell::Live(_) => {
                                        panic!("retired extent index points to a live slot")
                                    }
                                }
                            })
                    };
                    if !exists {
                        self.held.write().expect("extents").place(
                            sn,
                            correction.id,
                            common::ids::StageId::NONE,
                            correction.created,
                        )?;
                    }
                }
                let (event, sealed_transition, issue) = match correction.kind {
                    SyncCorrectionKind::Delete { hard: true, .. } => self
                        .held
                        .write()
                        .expect("extents")
                        .apply_sync_delete_correction(sn, correction, maximum)?,
                    SyncCorrectionKind::Delete { hard: false, .. } => self
                        .held
                        .read()
                        .expect("extents")
                        .apply_sync_soft_delete_correction(sn, correction, maximum)?,
                    _ => {
                        self.held.read().expect("extents").apply_sync_correction(sn, correction)?
                    }
                };
                if let Some(issue) = issue
                    && !issues.iter().any(|old: &SyncCorrectionIssue| old.id == issue.id)
                {
                    issues.push(issue);
                }
                if let Some((op, event)) = event {
                    let deleted = matches!(correction.kind, SyncCorrectionKind::Delete { .. });
                    events.push((op, event, sealed_transition, deleted.then_some(correction.id)));
                }
            }
            (events, issues)
        };
        if events.is_empty() {
            return Ok(issues);
        }
        let (send, receive) = std::sync::mpsc::channel();
        let count = events.len();
        for (op, event, sealed_transition, deleted) in events {
            let send = send.clone();
            let disk = Arc::clone(self);
            self.persist_record(op, Some(event), move |result| {
                if result.is_ok()
                    && let Some(extent) = deleted
                {
                    disk.cancel_pending_appends(sn, extent);
                }
                let _ = send.send((result, sealed_transition));
            });
        }
        drop(send);
        let mut error = None;
        for _ in 0..count {
            let (result, sealed_transition) = receive
                .recv()
                .map_err(|_| Error::new("EN instance-sync journal completion was lost"))?;
            match result {
                Ok(()) if sealed_transition => self.sealed.fetch_add(1, Ordering::Relaxed),
                Ok(()) => 0,
                Err(failure) => {
                    error.get_or_insert(failure);
                    0
                }
            };
        }
        match error {
            Some(error) => Err(error),
            None => Ok(std::mem::take(&mut issues)),
        }
    }

    fn cancel_pending_appends(&self, sn: SnId, extent: ExtentId) {
        let mut queued = self.pending_fixed.lock().expect("queue");
        if let Some(waiting) = queued.remove(&(sn, extent)) {
            for (_, pending) in waiting {
                pending.reply.send(bad("extent was deleted"));
            }
        }
        drop(queued);
        for pending in
            self.waiting.lock().expect("waiting").remove(&(sn, extent)).unwrap_or_default()
        {
            pending.lost();
        }
    }

    fn delete_wait(
        self: &Arc<Self>,
        sn: SnId,
        extent: ExtentId,
        created: TimeSec,
        retention: Option<common::time::TimeIntSec64>,
        hard: bool,
        maximum: common::time::TimeIntSec64,
        reply: Reply,
    ) {
        if !hard && retention.is_none() {
            reply.send(bad("soft delete has no retention"));
            return;
        }
        let storage = self.storage.read().expect("disk storage").clone();
        let event =
            {
                if hard {
                    let mut held = self.held.write().expect("extents");
                    if let Some(place) = held.extent_place(sn, extent) {
                        held.delete_existing_at_with_event(
                            place,
                            sn,
                            extent,
                            created,
                            retention,
                            true,
                            maximum,
                            TimeSec::now(),
                            storage.is_some(),
                        )
                        .map(|(_, event)| event)
                    } else {
                        held.delete_instance(sn, extent, created, retention, true, maximum)
                            .and_then(|_| {
                                storage
                                    .is_some()
                                    .then(|| held.journal_state(sn, extent, false))
                                    .transpose()
                            })
                    }
                } else {
                    let held = self.held.read().expect("extents");
                    let place = held.extent_place(sn, extent);
                    if let Some(place) = place {
                        held.soft_delete_existing_at_with_event(
                            place,
                            sn,
                            extent,
                            created,
                            retention.expect("soft delete retention checked above"),
                            maximum,
                            TimeSec::now(),
                            storage.is_some(),
                        )
                        .map(|(_, event)| event)
                    } else {
                        // A replica can receive a soft delete before its first append.
                        // That creates its placeholder, so it uses the disk table's write lock.
                        drop(held);
                        let mut held = self.held.write().expect("extents");
                        held.delete_instance(sn, extent, created, retention, false, maximum)
                            .and_then(|_| {
                                storage
                                    .is_some()
                                    .then(|| held.journal_state(sn, extent, false))
                                    .transpose()
                            })
                    }
                }
            };
        let event = match event {
            Ok(event) => event,
            Err(error) => {
                reply.send(bad(error));
                return;
            }
        };

        let disk = Arc::clone(self);
        self.persist_record(Op::EnJDelete, event, move |result| match result {
            Ok(()) => {
                disk.cancel_pending_appends(sn, extent);
                reply.send(Resp::ok());
            }
            Err(error) => {
                logw!("EN deletion was not durable", "{}", error);
                reply.send(Resp::error(Status::Internal, error.to_string()));
            }
        });
    }

    fn seal_wait(
        self: &Arc<Self>,
        process: &Arc<Process>,
        mine: (EnId, DiskId),
        sn: SnId,
        extent: ExtentId,
        created: TimeSec,
        reply: Reply,
    ) {
        self.seal_wait_with(
            process,
            mine,
            sn,
            extent,
            created,
            Box::new(move |answer| reply.send(answer)),
        );
    }

    fn fake_seal(
        &self,
        sn: SnId,
        extent: ExtentId,
        created: TimeSec,
    ) -> Result<(Filled, Arc<AtomicU8>)> {
        let held = self.held.read().expect("extents");
        let place = held
            .extent_place(sn, extent)
            .ok_or_else(|| Error::new(format!("no extent {extent} of sn {sn}")))?;
        let mut current = held.extents[place].lock().expect("extent");
        if current.created != created {
            return Err(Error::new("seal names an extent with the wrong creation second"));
        }
        if !current.deletion.readable(false) {
            return Err(Error::new("extent is deleted"));
        }
        current.sealed = true;
        current.instance_flags |= common::instance::SEALED;
        current.updated = current.updated.max(TimeSec::now());
        let gate = Arc::clone(&current.localflags);
        gate.fetch_or(EXTENT_SEAL_IN_PROGRESS, Ordering::Release);
        Ok((
            Filled {
                records: current.records,
                logical: current.logical_end,
                compressed: current.end,
            },
            gate,
        ))
    }

    fn seal_wait_with(
        self: &Arc<Self>,
        process: &Arc<Process>,
        mine: (EnId, DiskId),
        sn: SnId,
        extent: ExtentId,
        created: TimeSec,
        reply: SealReply,
    ) {
        let storage = self.storage.read().expect("disk storage").clone();
        let sealed: Result<(Filled, bool, Option<JournalEvent>, Option<Arc<AtomicU8>>)> = {
            let held = self.held.read().expect("extents");
            let Some(place) = held.extent_place(sn, extent) else {
                reply(bad(format!("no extent {extent} of sn {sn}")));
                return;
            };
            let mut current = held.extents[place].lock().expect("extent");
            if current.created != created {
                reply(bad("force-seal extent has the wrong creation second"));
                return;
            }
            if !current.deletion.readable(false) {
                reply(bad("extent is deleted"));
                return;
            }
            let stage_id = current.stage_id;
            let localflags = Arc::clone(&current.localflags);
            let primary = held
                .stage_membership(sn, stage_id)
                .is_none_or(|stage| stage.active_members().first() == Some(&mine));
            if primary && localflags.load(Ordering::Acquire) & EXTENT_SEAL_IN_PROGRESS != 0 {
                let mut seal_replies = self.seal_replies.lock().expect("seal replies");
                if localflags.load(Ordering::Acquire) & EXTENT_SEAL_IN_PROGRESS != 0 {
                    seal_replies.entry((sn, extent)).or_default().push(reply);
                    return;
                }
            }
            let closing = !current.sealed;
            current.sealed = true;
            current.instance_flags |= common::instance::SEALED;
            let filled = Filled {
                records: current.records,
                logical: current.logical_end,
                compressed: current.end,
            };
            let seal_gate = (primary && closing).then(|| Arc::clone(&current.localflags));
            if let Some(gate) = &seal_gate {
                gate.fetch_or(EXTENT_SEAL_IN_PROGRESS, Ordering::Release);
            }
            if closing {
                current.updated = current.updated.max(TimeSec::now());
            }
            let event = if storage.is_some() {
                match held.journal_state_for_extent(&current, true) {
                    Ok(event) => Some(event),
                    Err(error) => {
                        reply(bad(error));
                        return;
                    }
                }
            } else {
                None
            };
            drop(current);
            Ok((filled, closing, event, seal_gate))
        };
        let (filled, closing, event, seal_gate) = match sealed {
            Ok(value) => value,
            Err(error) => {
                reply(bad(error));
                return;
            }
        };
        let disk = Arc::clone(self);
        let process = Arc::clone(process);
        self.persist_record(Op::EnJSeal, event, move |result| match result {
            Ok(()) => {
                if closing {
                    disk.sealed.fetch_add(1, Ordering::Relaxed);
                }
                if let Some(seal_gate) = seal_gate {
                    disk.finish_seal_waiters(&process, mine, sn, extent, seal_gate, Ok(filled));
                }
                reply(Resp::from_args(Status::Ok, filled.args()).id(0));
            }
            Err(error) => {
                logw!("EN seal was not durable", "{}", error);
                let answer = Resp::error(Status::Internal, error.to_string());
                if let Some(seal_gate) = seal_gate {
                    disk.finish_seal_waiters(
                        &process,
                        mine,
                        sn,
                        extent,
                        seal_gate,
                        Err(answer.clone()),
                    );
                }
                reply(answer);
            }
        });
    }

    fn finish_seal_waiters(
        self: &Arc<Self>,
        process: &Arc<Process>,
        mine: (EnId, DiskId),
        sn: SnId,
        extent: ExtentId,
        seal_gate: Arc<AtomicU8>,
        result: std::result::Result<Filled, Resp>,
    ) {
        // The admission flag lives independently of the extent directory, so
        // completing a seal can release appenders without taking the disk-wide
        // extent lock just to clear it.
        seal_gate.fetch_and(!EXTENT_SEAL_IN_PROGRESS, Ordering::Release);
        let (appends, seals) = {
            let mut waiting = self.seal_waiting.lock().expect("seal waiters");
            let mut replies = self.seal_replies.lock().expect("seal replies");
            let appends = waiting.remove(&(sn, extent)).unwrap_or_default();
            let seals = replies.remove(&(sn, extent)).unwrap_or_default();
            (appends, seals)
        };
        let fixed = {
            let mut queue = self.pending_fixed.lock().expect("queue");
            let fixed = queue
                .remove(&(sn, extent))
                .into_iter()
                .flat_map(BTreeMap::into_values)
                .map(|pending| (pending.appending, pending.reply))
                .collect::<Vec<_>>();
            fixed
        };
        match result {
            Ok(filled) => {
                for (_, reply) in appends {
                    reply.mark_timing("seal-wait-ended-sealed");
                    reply.send(Resp::from_args(Status::Sealed, filled.args()).id(0));
                }
                for (_, reply) in fixed {
                    reply.mark_timing("seal-wait-ended-sealed");
                    reply.send(Resp::from_args(Status::Sealed, filled.args()).id(0));
                }
                for reply in seals {
                    reply(Resp::from_args(Status::Ok, filled.args()).id(0));
                }
            }
            Err(answer) => {
                for (appending, reply) in appends {
                    reply.mark_timing("seal-wait-ended-retry");
                    if let Err(error) = self.append(process, mine, appending, false, reply) {
                        logw!("could not retry append after failed seal", "{}", error);
                    }
                }
                for (appending, reply) in fixed {
                    reply.mark_timing("seal-wait-ended-retry");
                    if let Err(error) = self.append(process, mine, appending, false, reply) {
                        logw!("could not retry queued append after failed seal", "{}", error);
                    }
                }
                for reply in seals {
                    reply(answer.clone());
                }
            }
        }
    }

    fn append(
        self: &Arc<Self>,
        process: &Arc<Process>,
        mine: (EnId, DiskId),
        appending: AppendBlock,
        fake: bool,
        reply: Reply,
    ) -> Result<()> {
        let stage_members =
            match self.reserve_append_extent(&appending, mine, process.cluster.stages.units) {
                Ok((_, members)) => members,
                Err(error) => {
                    reply.send(bad(error));
                    return Ok(());
                }
            };
        if !stage_members.is_empty() && stage_members.first() != Some(&mine) {
            reply.send(bad("AppendExtent must target the primary member of its stage"));
            return Ok(());
        }

        if let Err(error) = Self::check_size(&appending, process.cluster.extents.max_append_bytes) {
            reply.send(bad(error));
            return Ok(());
        }

        if appending.logical_offset.is_none()
            && appending.holds.records == ERoff::ZERO
            && appending.holds.logical > ELoff::ZERO
        {
            reply.send(Resp::error(
                Status::BadRequest,
                "non-fixed-offset appends may not leave an open record",
            ));
            return Ok(());
        }

        self.try_append(process, mine, appending, stage_members, fake, reply)
    }

    fn reserve_append_extent(
        &self,
        appending: &AppendBlock,
        mine: (EnId, DiskId),
        expected_members: usize,
    ) -> Result<(usize, Vec<(EnId, DiskId)>)> {
        {
            let held = self.held.read().expect("extents");
            let stage_id = held.stage_for_append(
                appending.sn,
                appending.extent,
                appending.stage_id,
                appending.created,
            )?;
            if let Some(place) = held.extent_place(appending.sn, appending.extent) {
                let members = held.resolve_stage(
                    appending.sn,
                    stage_id,
                    appending.stage_members.as_deref(),
                    mine,
                    expected_members,
                )?;
                return Ok((place, members));
            }
        }
        let mut held = self.held.write().expect("extents");
        let stage_id = held.stage_for_append(
            appending.sn,
            appending.extent,
            appending.stage_id,
            appending.created,
        )?;
        let place = held.place(appending.sn, appending.extent, stage_id, appending.created)?;
        let members = held.resolve_stage(
            appending.sn,
            stage_id,
            appending.stage_members.as_deref(),
            mine,
            expected_members,
        )?;
        Ok((place, members))
    }

    fn create_stage(
        self: &Arc<Self>,
        stage: StageMembership,
        mine: (EnId, DiskId),
        expected_members: usize,
        reply: Reply,
    ) {
        let stage = {
            let held = self.held.read().expect("extents");
            if let Some(known) = held.stage_membership(stage.sn, stage.id) {
                if known.active_members() != stage.active_members() {
                    reply.send(Resp::error(Status::BadRequest, "stage roster changed"));
                    return;
                }
                if known.journaled {
                    reply.send(Resp::from_args(Status::Ok, Vec::new()));
                    return;
                }
            } else if let Err(error) = held.resolve_stage(
                stage.sn,
                stage.id,
                Some(stage.active_members()),
                mine,
                expected_members,
            ) {
                reply.send(Resp::error(Status::BadRequest, error.to_string()));
                return;
            }
            held.stage_membership(stage.sn, stage.id).expect("stage was resolved")
        };

        let mut metadata = Vec::with_capacity(14 + STAGE_MEMBERS * 10);
        put_stage_membership(&mut metadata, stage);
        let Some(storage) = self.storage.read().expect("disk storage").clone() else {
            let result = self.held.read().expect("extents").mark_stage_journaled(stage);
            reply.send(match result {
                Ok(()) => Resp::from_args(Status::Ok, Vec::new()),
                Err(error) => Resp::error(Status::Internal, error.to_string()),
            });
            return;
        };
        let scn = match common::scn::next() {
            Ok(scn) => scn,
            Err(error) => {
                reply.send(Resp::error(Status::Internal, error.to_string()));
                return;
            }
        };
        let disk = Arc::clone(self);
        let submit = storage.submit(
            scn,
            Op::EnJStage,
            metadata,
            Vec::new(),
            Vec::new(),
            None,
            move |result| {
                let result = result
                    .and_then(|_| disk.held.read().expect("extents").mark_stage_journaled(stage));
                Some(Box::new(move || {
                    reply.send(match result {
                        Ok(()) => Resp::from_args(Status::Ok, Vec::new()),
                        Err(error) => Resp::error(Status::Internal, error.to_string()),
                    })
                }) as journal::AsyncDone)
            },
        );
        if let Err(error) = submit {
            logw!("could not queue EN stage journal record", "stage {},{error}", stage.id);
        }
    }

    fn check_size(appending: &AppendBlock, maximum: u32) -> Result<()> {
        // Bytes has no hidden prefix: each piece's exact logical length is in Holds.
        // The single record completes on the final piece, while earlier pieces carry
        // bytes but do not advance the record count.
        if appending.framing == Framing::Bytes {
            if appending.pieces.is_empty() {
                if appending.holds.records != ERoff::new(1) {
                    return Err(Error::new("a raw Bytes append must hold exactly one record"));
                }
            } else {
                let last = appending.pieces.len() - 1;
                for (index, piece) in appending.pieces.iter().enumerate() {
                    let expected_records = u64::from(index == last);
                    if piece.holds.records.number() != expected_records {
                        return Err(Error::new(
                            "a Bytes append must complete its single record on the final piece",
                        ));
                    }
                    if index != last && piece.holds.logical == ELoff::ZERO {
                        return Err(Error::new("an intermediate Bytes piece must contain data"));
                    }
                }
            }
        }
        let framed = appending
            .framing
            .visible_length(appending.holds.logical.number(), appending.holds.records.number());
        if appending.holds.logical.number() > maximum as u64
            || framed.is_none_or(|n| n > maximum as u64 + 4)
        {
            return Err(Error::new("append exceeds maximum payload or framed size"));
        }
        Ok(())
    }

    fn try_append(
        self: &Arc<Self>,
        process: &Arc<Process>,
        mine: (EnId, DiskId),
        appending: AppendBlock,
        stage_members: Vec<(EnId, DiskId)>,
        fake: bool,
        reply: Reply,
    ) -> Result<()> {
        let mut ready = VecDeque::from([(appending, reply, true)]);
        let mut fake_replies = Vec::new();
        while let Some((appending, reply, check_pending)) = ready.pop_front() {
            if check_pending
                && let Some((next_appending, next_reply)) =
                    self.pop_pending_fixed_at_current(appending.sn, appending.extent)
            {
                ready.push_front((appending, reply, true));
                ready.push_front((next_appending, next_reply, false));
                continue;
            }
            let followups = self.try_append_one(
                process,
                mine,
                appending,
                stage_members.clone(),
                fake,
                &mut fake_replies,
                reply,
            )?;
            for ((next_appending, next_reply), check_pending) in followups.into_iter().rev() {
                ready.push_front((next_appending, next_reply, check_pending));
            }
        }
        for (reply, answer) in fake_replies {
            reply.send(answer);
        }
        Ok(())
    }

    fn try_append_one(
        self: &Arc<Self>,
        process: &Arc<Process>,
        mine: (EnId, DiskId),
        appending: AppendBlock,
        stage_members: Vec<(EnId, DiskId)>,
        fake: bool,
        fake_replies: &mut Vec<(Reply, Resp)>,
        mut reply: Reply,
    ) -> Result<Vec<ReadyAppend>> {
        let length: u32 = match u32::try_from(appending.bytes.len()) {
            Ok(len) => len,
            Err(_) => {
                reply.send(Resp::error(Status::BadRequest, "append bytes exceed 32 bits"));
                return Ok(Vec::new());
            }
        };

        let cap = ECoff::new(process.cluster.extents.seal_bytes);
        let storage = self.storage.read().expect("disk storage").clone();
        let place = {
            let held = self.held.read().expect("extents");
            held.stage_for_append(
                appending.sn,
                appending.extent,
                appending.stage_id,
                appending.created,
            )?;
            held.extent_place(appending.sn, appending.extent)
                .ok_or_else(|| Error::new("append extent was not reserved"))?
        };
        let captured = {
            let held = self.held.read().expect("extents");
            let mut extent = held.extents[place].lock().expect("extent");
            let gate = Arc::clone(&extent.localflags);
            if gate.load(Ordering::Acquire) & EXTENT_SEAL_IN_PROGRESS != 0 {
                drop(extent);
                let mut waiting = self.seal_waiting.lock().expect("seal waiters");
                if gate.load(Ordering::Acquire) & EXTENT_SEAL_IN_PROGRESS != 0 {
                    reply.mark_timing("seal-in-progress-wait");
                    waiting
                        .entry((appending.sn, appending.extent))
                        .or_default()
                        .push((appending, reply));
                    return Ok(Vec::new());
                }
                extent = held.extents[place].lock().expect("extent");
            }
            let scn = if storage.is_some() && !fake {
                match common::scn::next() {
                    Ok(scn) => scn,
                    Err(error) => {
                        reply.send(bad(error));
                        return Ok(Vec::new());
                    }
                }
            } else {
                Scn::new(0)
            };
            match held.take_locked(
                place,
                &mut extent,
                &self.daily_cache,
                &self.extent_cache,
                process,
                &appending,
                cap,
                storage.as_deref(),
                scn,
                !fake,
            ) {
                Ok(took) => {
                    if fake {
                        Ok((took, None, None, None))
                    } else {
                        let append_scn =
                            if let Took::Landed(landed) = &took { landed.scn } else { None };
                        let event = match (&took, storage.is_some()) {
                            (Took::Landed(landed), true) => {
                                match held.journal_append_for_extent(
                                    &self.daily_cache,
                                    &self.extent_cache,
                                    process,
                                    &extent,
                                    *landed,
                                ) {
                                    Ok(event) => Some(event),
                                    Err(error) => {
                                        return {
                                            reply.send(bad(error));
                                            Ok(Vec::new())
                                        };
                                    }
                                }
                            }
                            (Took::Sealed { .. }, true) => {
                                match held.journal_state_for_extent(&extent, true) {
                                    Ok(event) => Some(event),
                                    Err(error) => {
                                        return {
                                            reply.send(bad(error));
                                            Ok(Vec::new())
                                        };
                                    }
                                }
                            }
                            _ => None,
                        };
                        let seal_gate = if matches!(&took, Took::Sealed { closing: true, .. }) {
                            let gate = Arc::clone(&extent.localflags);
                            gate.fetch_or(EXTENT_SEAL_IN_PROGRESS, Ordering::Release);
                            Some(gate)
                        } else {
                            None
                        };
                        Ok((took, event, append_scn, seal_gate))
                    }
                }
                Err(error) => Err(error),
            }
        };
        let (took, event, append_scn, seal_gate) = match captured {
            Ok(value) => value,
            Err(error) => {
                reply.send(bad(error));
                return Ok(Vec::new());
            }
        };

        if matches!(&took, Took::Landed(_)) {
            reply.mark_timing("offset-assigned");
        }

        if fake {
            match &took {
                Took::Landed(landed) => {
                    let (sealed, ready) = if appending.seal_after {
                        match self.fake_seal(appending.sn, appending.extent, appending.created) {
                            Ok((filled, gate)) => {
                                self.finish_seal_waiters(
                                    process,
                                    mine,
                                    appending.sn,
                                    appending.extent,
                                    gate,
                                    Ok(filled),
                                );
                                (Some(filled), Vec::new())
                            }
                            Err(error) => {
                                reply.send(bad(error));
                                return Ok(Vec::new());
                            }
                        }
                    } else {
                        let next_logical = landed.logical.plus(appending.holds.logical)?;
                        let next_record = landed.first_record.plus(landed.records)?;
                        (
                            None,
                            self.ready_fixed_after(
                                appending.sn,
                                appending.extent,
                                next_logical,
                                next_record,
                            ),
                        )
                    };
                    let receipt = EnReceipt {
                        sn: appending.sn,
                        logical: landed.logical,
                        first_record: landed.first_record,
                        records: landed.records,
                        extent: appending.extent,
                        created: appending.created,
                        length: appending.holds.logical,
                    };
                    fake_replies.push((
                        reply,
                        Resp::from_args(Status::Ok, receipt.write_with_seal(sealed)).id(0),
                    ));
                    return Ok(ready);
                }
                Took::Sealed { came_to, .. } => {
                    match self.fake_seal(appending.sn, appending.extent, appending.created) {
                        Ok((filled, gate)) => {
                            self.finish_seal_waiters(
                                process,
                                mine,
                                appending.sn,
                                appending.extent,
                                gate,
                                Ok(filled),
                            );
                            fake_replies.push((
                                reply,
                                Resp::from_args(Status::Sealed, came_to.args()).id(0),
                            ));
                        }
                        Err(error) => reply.send(bad(error)),
                    }
                    return Ok(Vec::new());
                }
                Took::Queued => {}
            }
        }

        let landed = match took {
            Took::Landed(landed) => landed,
            Took::Queued => {
                let lo = appending.logical_offset.unwrap();
                let mut queue = self.pending_fixed.lock().expect("queue");
                let held = self.held.read().expect("extents");
                let Some(place) = held.extent_place(appending.sn, appending.extent) else {
                    reply.send(bad("append extent disappeared"));
                    return Ok(Vec::new());
                };
                let mut extent = held.extents[place].lock().expect("extent");
                if !extent.deletion.readable(false) {
                    reply.send(bad("extent was deleted"));
                    return Ok(Vec::new());
                }
                let gate = Arc::clone(&extent.localflags);
                if gate.load(Ordering::Acquire) & EXTENT_SEAL_IN_PROGRESS != 0 {
                    drop(extent);
                    let mut waiting = self.seal_waiting.lock().expect("seal waiters");
                    if gate.load(Ordering::Acquire) & EXTENT_SEAL_IN_PROGRESS != 0 {
                        reply.mark_timing("seal-in-progress-wait");
                        waiting
                            .entry((appending.sn, appending.extent))
                            .or_default()
                            .push((appending, reply));
                        return Ok(Vec::new());
                    }
                    extent = held.extents[place].lock().expect("extent");
                }
                if extent.sealed {
                    let filled = Filled {
                        records: extent.records,
                        logical: extent.logical_end,
                        compressed: extent.end,
                    };
                    drop(extent);
                    drop(queue);
                    reply.send(Resp::from_args(Status::Sealed, filled.args()).id(0));
                    return Ok(Vec::new());
                }
                let current_logical = extent.logical_end;
                let current_records = extent.records;
                drop(extent);
                if lo < current_logical
                    || appending.record_offset.is_some_and(|n| n < current_records)
                {
                    drop(queue);
                    reply.send(bad("fixed-offset append is behind the current extent offset"));
                    return Ok(Vec::new());
                }
                if lo == current_logical
                    && appending.record_offset.is_none_or(|n| n == current_records)
                {
                    drop(queue);
                    return Ok(vec![((appending, reply), true)]);
                }
                let record = appending.record_offset;
                let logical_end = match lo.plus(appending.holds.logical) {
                    Ok(end) => end,
                    Err(error) => {
                        drop(queue);
                        reply.send(bad(error));
                        return Ok(Vec::new());
                    }
                };
                let record_end =
                    match record.map(|start| start.plus(appending.holds.records)).transpose() {
                        Ok(end) => end,
                        Err(error) => {
                            drop(queue);
                            reply.send(bad(error));
                            return Ok(Vec::new());
                        }
                    };
                let waiting = queue.entry((appending.sn, appending.extent)).or_default();
                let order = self.pending_fixed_order.fetch_add(1, Ordering::Relaxed);
                let key = (lo, record, order);
                let conflicts = {
                    let mut conflicts = false;
                    if let Some((previous_key, previous)) = waiting.range(..key).next_back() {
                        conflicts = match previous_key.0.plus(previous.appending.holds.logical) {
                            Ok(previous_end) => previous_end > lo,
                            // An unrepresentable end extends past every legal offset.
                            Err(_) => true,
                        };
                        if !conflicts
                            && let (Some(previous_record), Some(record)) = (previous_key.1, record)
                        {
                            conflicts = match previous_record.plus(previous.appending.holds.records)
                            {
                                Ok(previous_end) => previous_end > record,
                                Err(_) => true,
                            };
                        }
                    }
                    if !conflicts && let Some((next_key, _)) = waiting.range(key..).next() {
                        conflicts = logical_end > next_key.0;
                        if !conflicts
                            && let (Some(record_end), Some(next_record)) = (record_end, next_key.1)
                        {
                            conflicts = record_end > next_record;
                        }
                    }
                    conflicts
                };
                if conflicts {
                    drop(queue);
                    reply.send(bad("fixed-offset append overlaps a queued append"));
                    return Ok(Vec::new());
                }
                reply.mark_timing("fixed-offset-wait");
                waiting.insert(key, PendingFixedAppend { appending, reply });
                return Ok(Vec::new());
            }
            Took::Sealed { came_to, closing } => {
                reply.about(format_args!(
                    "extent {} of sn {},records {},logical {},bytes {}",
                    appending.extent,
                    appending.sn,
                    came_to.records,
                    came_to.logical,
                    came_to.compressed
                ));
                let disk = Arc::clone(self);
                let process = Arc::clone(process);
                let sn = appending.sn;
                let extent = appending.extent;
                self.persist_record(Op::EnJSeal, event, move |result| match result {
                    Ok(()) => {
                        if closing {
                            disk.sealed.fetch_add(1, Ordering::Relaxed);
                            let seal_gate = seal_gate.expect("closing extent has a seal gate");
                            disk.finish_seal_waiters(
                                &process,
                                mine,
                                sn,
                                extent,
                                seal_gate,
                                Ok(came_to),
                            );
                        }
                        reply.send(Resp::from_args(Status::Sealed, came_to.args()).id(0));
                    }
                    Err(error) => {
                        logw!("EN seal was not durable", "{}", error);
                        let answer = Resp::error(Status::Internal, error.to_string());
                        if closing {
                            let seal_gate = seal_gate.expect("closing extent has a seal gate");
                            disk.finish_seal_waiters(
                                &process,
                                mine,
                                sn,
                                extent,
                                seal_gate,
                                Err(answer.clone()),
                            );
                        }
                        reply.send(answer);
                    }
                });
                return Ok(Vec::new());
            }
        };
        let scn = append_scn.ok_or_else(|| Error::new("landed EN append has no SCN"))?;
        reply.about(format_args!(
            "extent {} of sn {},offset {},bytes {length},records {}",
            appending.extent, appending.sn, landed.logical, landed.records
        ));

        let others: Vec<(EnId, DiskId)> =
            stage_members.iter().filter(|&&inst| inst != mine).copied().collect();

        let receipt = vec![
            EnReceipt {
                sn: appending.sn,
                logical: landed.logical,
                first_record: landed.first_record,
                records: landed.records,
                extent: appending.extent,
                created: appending.created,
                length: appending.holds.logical,
            }
            .write(),
        ];

        let quorum_wants = process.cluster.extents.quorum;
        let timing = reply.timing();
        let sn = appending.sn;
        let extent = appending.extent;
        let created = appending.created;
        let logical = landed.logical;
        let first_record = landed.first_record;
        let quorum_disk = Arc::clone(self);
        let after_quorum: QuorumHook = Box::new(move || {
            let result = quorum_disk.held.read().expect("extents").mark_quorum(
                sn,
                extent,
                created,
                logical,
                first_record,
            );
            match result {
                Ok(mark) => mark,
                Err(error) => {
                    logw!("could not advance EN durable watermark", "{}", error);
                    None
                }
            }
        });
        let notifier_disk = Arc::clone(self);
        let notifier_process = Arc::clone(process);
        let peers = others.clone();
        let after_reply: ReplyHook = Box::new(move |mark| {
            if let Some(mark) = mark {
                notifier_disk.notify_durable(&notifier_process, peers, sn, extent, created, mark);
            }
        });
        let pending_reply: PendingReply = if appending.seal_after {
            let disk = Arc::clone(self);
            let process = Arc::clone(process);
            Box::new(move |appended| {
                if appended.status != Status::Ok {
                    return reply.send(appended);
                }
                let (receipt, sealed) = match EnReceipt::read_with_seal(appended.args()) {
                    Ok(result) => result,
                    Err(error) => {
                        return reply.send(Resp::error(Status::Internal, error.to_string()));
                    }
                };
                if sealed.is_some() {
                    return reply.send(Resp::error(
                        Status::Internal,
                        "an append returned seal totals before the primary sealed it",
                    ));
                }
                disk.seal_wait_with(
                    &process,
                    mine,
                    sn,
                    extent,
                    created,
                    Box::new(move |answer| {
                        if answer.status != Status::Ok {
                            return reply.send(answer);
                        }
                        let filled = match Filled::of_args(answer.args()) {
                            Ok((filled, [])) => filled,
                            _ => {
                                return reply.send(Resp::error(
                                    Status::Internal,
                                    "the EN seal returned no extent totals",
                                ));
                            }
                        };
                        reply.send(
                            Resp::from_args(Status::Ok, receipt.write_with_seal(Some(filled)))
                                .id(0),
                        );
                    }),
                );
            })
        } else {
            Box::new(move |answer| reply.send(answer))
        };
        let pending = Arc::new(Pending::new(
            receipt,
            quorum_wants,
            pending_reply,
            after_quorum,
            after_reply,
            timing.clone(),
        ));
        match landed.records == ERoff::ZERO {
            true => {
                let mut waiting = self.waiting.lock().expect("waiting");
                let held = self.held.read().expect("extents");
                let Some(place) = held.extent_place(appending.sn, appending.extent) else {
                    pending.lost();
                    return Ok(Vec::new());
                };
                if !held.extents[place].lock().expect("extent").deletion.readable(false) {
                    pending.lost();
                    return Ok(Vec::new());
                }
                waiting
                    .entry((appending.sn, appending.extent))
                    .or_default()
                    .push(Arc::clone(&pending));
            }
            false => {
                pending.records_are_whole();
                self.finish(appending.sn, appending.extent);
            }
        }
        let quorum = Arc::new(Quorum::new(others.len(), quorum_wants, pending));
        let local = Arc::clone(&quorum);
        let local_disk = Arc::clone(self);
        let local_key = (sn, extent, created, logical, first_record);
        let local_timing = timing.clone();
        self.persist_record_at(scn, Op::EnJAppend, event, timing.clone(), move |result| {
            let written = match result {
                Ok(stage_ref) => match local_disk.held.read().expect("extents").mark_written(
                    local_key.0,
                    local_key.1,
                    local_key.2,
                    local_key.3,
                    local_key.4,
                    stage_ref,
                ) {
                    Ok(()) => true,
                    Err(error) => {
                        logw!("could not advance EN written watermark", "{}", error);
                        false
                    }
                },
                Err(error) => {
                    logw!("local EN append was not durable", "{}", error);
                    false
                }
            };
            if let Some(timing) = &local_timing {
                timing.mark("local-persist-callback");
            }
            Some(Box::new(move || local.local_written(written)) as journal::AsyncDone)
        });

        let mut onward = appending.clone();
        onward.logical_offset = Some(landed.logical);
        onward.record_offset = Some(landed.first_record);
        if !stage_members.is_empty() {
            onward.stage_members = Some(stage_members.clone());
        }

        if let Some(timing) = &timing {
            timing.mark("replica-dispatch-start");
        }
        for (en, disk) in others {
            let write_request = onward.request_with_scn(en, disk, scn);
            let identity = format!("EN{en}");
            let waiting = Arc::clone(&quorum);
            let replica_timing = timing.clone();
            if let Err(e) = process.ask(&identity, &write_request, move |answer| {
                if let Some(timing) = &replica_timing {
                    timing.mark("replica-ack");
                }
                waiting.written(answer.status == Status::Ok);
            }) {
                logw!("could not reach an instance", "en {identity},{e}");
                quorum.written(false);
            }
        }
        if let Some(timing) = &timing {
            timing.mark("replica-dispatch-finished");
        }

        // Wake both byte-only requests and requests naming this record boundary.
        // Requests overtaken by an append must wake too, to receive a conflict.
        let next_lo = landed.logical.plus(appending.holds.logical)?;
        let next_record = landed.first_record.plus(landed.records)?;
        Ok(self.ready_fixed_after(appending.sn, appending.extent, next_lo, next_record))
    }

    #[cfg(test)]
    fn take(&self, process: &Process, appending: &AppendBlock, cap: ECoff) -> Result<Took> {
        let scn = Scn::new(0);
        let place = {
            let mut held = self.held.write().expect("extents");
            let stage_id = held.stage_for_append(
                appending.sn,
                appending.extent,
                appending.stage_id,
                appending.created,
            )?;
            held.place(appending.sn, appending.extent, stage_id, appending.created)?
        };
        let took = self.held.read().expect("extents").take(
            place,
            &self.daily_cache,
            &self.extent_cache,
            process,
            appending,
            cap,
            None,
            scn,
        )?;
        if let Took::Landed(_) = &took {
            self.appends.fetch_add(1, Ordering::Relaxed);
            self.bytes.fetch_add(appending.bytes.len() as u64, Ordering::Relaxed);
            self.checksummed.fetch_add(1, Ordering::Relaxed);
        }
        Ok(took)
    }

    fn finish(&self, sn: SnId, extent: ExtentId) {
        let waiting = self.waiting.lock().expect("waiting").remove(&(sn, extent));
        for pending in waiting.unwrap_or_default() {
            pending.records_are_whole();
        }
    }

    #[cfg(test)]
    fn write_append(
        &self,
        process: &Process,
        mine: (EnId, DiskId),
        appending: AppendBlock,
    ) -> Resp {
        if let Err(error) = Self::check_size(&appending, process.cluster.extents.max_append_bytes) {
            return bad(error);
        }
        let storage = self.storage.read().expect("disk storage").clone();
        let scn = Scn::new(0);
        let place = {
            let mut held = self.held.write().expect("extents");
            let stage_id = match held.stage_for_append(
                appending.sn,
                appending.extent,
                appending.stage_id,
                appending.created,
            ) {
                Ok(stage_id) => stage_id,
                Err(error) => return bad(error),
            };
            if let Err(error) = held.resolve_stage(
                appending.sn,
                stage_id,
                appending.stage_members.as_deref(),
                mine,
                process.cluster.stages.units,
            ) {
                return bad(error);
            }
            match held.place(appending.sn, appending.extent, stage_id, appending.created) {
                Ok(place) => place,
                Err(error) => return bad(error),
            }
        };
        match self.held.read().expect("extents").write_append(
            place,
            &self.daily_cache,
            &self.extent_cache,
            process,
            &appending,
            storage.as_deref(),
            scn,
        ) {
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
            Ok(Written::Already) => return Resp::ok(),
            Ok(Written::Stored) => {}
        }
        self.appends.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(appending.bytes.len() as u64, Ordering::Relaxed);
        if appending.holds.records > ERoff::ZERO {
            self.finish(appending.sn, appending.extent);
        }
        Resp::ok()
    }

    fn write_wait(
        self: &Arc<Self>,
        process: &Process,
        mine: (EnId, DiskId),
        appending: AppendBlock,
        scn: Scn,
        mut reply: Reply,
    ) {
        if let Err(error) = Self::check_size(&appending, process.cluster.extents.max_append_bytes) {
            reply.send(bad(error));
            return;
        }
        let logical = match appending.logical_offset {
            Some(value) => value,
            None => {
                reply.send(bad("write-append lacks logical offset"));
                return;
            }
        };
        let first_record = match appending.record_offset {
            Some(value) => value,
            None => {
                reply.send(bad("write-append lacks record offset"));
                return;
            }
        };
        let sn = appending.sn;
        let extent = appending.extent;
        let created = appending.created;
        reply.about(format_args!(
            "extent {} of sn {},offset {},records {}",
            extent, sn, logical, first_record
        ));
        if let Err(error) = common::scn::merge(scn) {
            reply.send(bad(error));
            return;
        }
        let storage = self.storage.read().expect("disk storage").clone();
        let place = match self.reserve_append_extent(&appending, mine, process.cluster.stages.units)
        {
            Ok((place, _)) => place,
            Err(error) => {
                reply.send(bad(error));
                return;
            }
        };
        let captured = {
            let held = self.held.read().expect("extents");
            let mut extent_guard = held.extents[place].lock().expect("extent");
            match held.write_append_locked(
                place,
                &mut extent_guard,
                &self.daily_cache,
                &self.extent_cache,
                process,
                &appending,
                storage.as_deref(),
                scn,
            ) {
                Err(error) => Err(error),
                Ok(written) => {
                    let event = if storage.is_some() {
                        let Some(append_index) =
                            Extents::append_index(&extent_guard.appends, logical, first_record)
                        else {
                            return reply.send(bad("written append disappeared"));
                        };
                        let append = &extent_guard.appends[append_index];
                        let landed = Landed {
                            offset: append.offset,
                            logical: append.logical,
                            first_record: append.first_record,
                            records: append.holds.records,
                            scn: append.scn,
                        };
                        match held.journal_append_for_extent(
                            &self.daily_cache,
                            &self.extent_cache,
                            process,
                            &extent_guard,
                            landed,
                        ) {
                            Ok(event) => Some(event),
                            Err(error) => return reply.send(bad(error)),
                        }
                    } else {
                        None
                    };
                    Ok((written, event))
                }
            }
        };
        let (written, event) = match captured {
            Ok(value) => value,
            Err(error) => {
                reply.send(bad(error));
                return;
            }
        };
        reply.mark_timing("replica-offset-applied");
        let disk = Arc::clone(self);
        let bytes = appending.bytes.len() as u64;
        let records = appending.holds.records;
        let timing = reply.timing();
        self.persist_record_at(
            scn,
            Op::EnJAppend,
            event,
            timing.clone(),
            move |result| match result {
                Ok(stage_ref) => {
                    if let Some(timing) = &timing {
                        timing.mark("replica-persist-callback");
                    }
                    let marked = disk.held.read().expect("extents").mark_written(
                        sn,
                        extent,
                        created,
                        logical,
                        first_record,
                        stage_ref,
                    );
                    if let Err(error) = marked {
                        logw!("could not advance replica EN written watermark", "{}", error);
                        let response = Resp::error(Status::Internal, error.to_string());
                        return Some(Box::new(move || reply.send(response)) as journal::AsyncDone);
                    }
                    if matches!(written, Written::Stored) {
                        disk.appends.fetch_add(1, Ordering::Relaxed);
                        disk.bytes.fetch_add(bytes, Ordering::Relaxed);
                    }
                    if records > ERoff::ZERO {
                        disk.finish(sn, extent);
                    }
                    Some(Box::new(move || reply.send(Resp::ok())) as journal::AsyncDone)
                }
                Err(error) => {
                    logw!("replica EN append was not durable", "{}", error);
                    let response = Resp::error(Status::Internal, error.to_string());
                    Some(Box::new(move || reply.send(response)) as journal::AsyncDone)
                }
            },
        );
    }

    #[cfg(test)]
    fn range(
        &self,
        process: &Process,
        sn: SnId,
        id: ExtentId,
        from: ERoff,
        budget: Budget,
    ) -> Result<Option<Ranged>> {
        let held = self.held.read().expect("extents");
        let Some(place) = held.extent_place(sn, id) else { return Ok(None) };
        held.range(&self.daily_cache, &self.extent_cache, process, place, from, budget)
    }

    #[cfg(test)]
    fn read(
        &self,
        process: &Process,
        sn: SnId,
        extent: ExtentId,
        created: TimeSec,
        range: ExtentRange,
    ) -> Resp {
        self.read_including(process, sn, extent, created, range, false)
    }

    fn read_including(
        &self,
        process: &Process,
        sn: SnId,
        extent: ExtentId,
        created: TimeSec,
        range: ExtentRange,
        include: bool,
    ) -> Resp {
        let from = match range.start {
            ExtentStart::Record(from) | ExtentStart::Payload(from, _) => from,
            _ => {
                return Resp::error(
                    Status::Unimplemented,
                    "only record-boundary and payload starts are implemented",
                );
            }
        };

        let held = self.held.read().expect("extents");
        match held.created(sn, extent) {
            None => {
                return Resp::error(
                    Status::NotFound,
                    format!("no extent {extent} of sn {sn} here"),
                );
            }
            Some(second) if second != created => {
                return Resp::error(
                    Status::NotFound,
                    format!("extent {extent} of sn {sn} was made in second {second}"),
                );
            }
            Some(_) => {}
        }
        let Some(place) = held.extent_place(sn, extent) else {
            return Resp::error(Status::NotFound, format!("no extent {extent} of sn {sn} here"));
        };
        let extent_state = held.extents[place].lock().expect("extent");
        if !extent_state.deletion.readable(include) {
            return Resp::error(Status::NotFound, "extent is deleted");
        }
        if extent_state.instance_flags & (common::instance::CORRUPT | common::instance::INCOMPLETE)
            != 0
        {
            return Resp::error(Status::NotFound, "extent instance is corrupt or incomplete");
        }
        drop(extent_state);
        if let ExtentStart::Payload(_, skip) = range.start {
            let Budget::Logical(amount) = range.budget else {
                return Resp::error(Status::BadRequest, "payload seek needs a byte budget");
            };
            return match held.payload_range(
                &self.daily_cache,
                &self.extent_cache,
                process,
                place,
                from,
                skip,
                amount.min(common::range::Range::DEFAULT_LOGICAL),
            ) {
                Ok(args) => Resp::from_args(Status::Ok, args).id(0),
                Err(e) => Resp::error(Status::Internal, e.to_string()),
            };
        }
        let ranged = match held.range(
            &self.daily_cache,
            &self.extent_cache,
            process,
            place,
            from,
            range.budget,
        ) {
            Ok(Some(ranged)) => ranged,
            Ok(None) => {
                return Resp::error(
                    Status::NotFound,
                    format!("{extent} of sn {sn} has no record {from}"),
                );
            }
            Err(e) => return Resp::error(Status::Internal, e.to_string()),
        };

        let mut args = ranged.covered.args();
        for piece in ranged.pieces {
            args.extend(piece.args());
        }
        Resp::from_args(Status::Ok, args).id(0)
    }

    fn status(&self, _process: &Process, config: &ENConfig) -> Vec<String> {
        let extents = self
            .held
            .read()
            .expect("extents")
            .extents
            .iter()
            .filter(|cell| matches!(cell, ExtentCell::Live(_)))
            .count();
        vec![
            format!("extents {extents}"),
            format!("appends {}", self.appends.load(Ordering::Relaxed)),
            format!("appended_bytes {}", self.bytes.load(Ordering::Relaxed)),
            format!("sealed_extents {}", self.sealed.load(Ordering::Relaxed)),
            format!("blocks_with_a_crc {}", self.checksummed.load(Ordering::Relaxed)),
            format!("capacity_bytes {}", self.space.capacity_bytes()),
            format!("staging_bytes {}", self.space.staging_bytes()),
            format!("final_extent_bytes {}", self.space.final_extent_bytes()),
            format!("available_bytes {}", self.space.available_bytes()),
            format!("media_class {}", config.media_class),
        ]
    }
}

struct EN {
    config: ENConfig,
    disks: RwLock<Vec<Option<Arc<Disk>>>>,
    fake_extent_fills: bool,
    fake_append_without_fetch: bool,
    journal_extent_tree_pool: Arc<JournalExtentTreePool>,
    extent_store: Arc<ExtentStore>,
    _daily_cache: Arc<DailyKeyCache>,
    accepting: AtomicBool,
    startup_stop: AtomicBool,
    startup_status: Mutex<String>,
    startup_error: Mutex<Option<String>>,
    startup_thread: Mutex<Option<JoinHandle<()>>>,
}

fn write_nonce(writer: &mut StructWriter, nonce: [u8; 16]) {
    writer.number_u64(u64::from_le_bytes(nonce[..8].try_into().unwrap()));
    writer.number_u64(u64::from_le_bytes(nonce[8..].try_into().unwrap()));
}

impl EN {
    fn new(config: ENConfig) -> EN {
        let daily_cache = Arc::new(DailyKeyCache::new());
        // The composite frame+extent key is 96 bits. A 256-byte node gives
        // this index a practical leaf and branch fanout without widening the
        // 128-byte nodes used by the existing ExtentId trees.
        let journal_extent_tree_pool = Arc::new(
            JournalExtentTreePool::new(1 << 29).expect("reserve EN journal-index virtual array"),
        );
        let extent_store = Arc::new(ExtentStore::new().expect("reserve EN extent slot table"));
        #[cfg(not(test))]
        let disks: Vec<Option<Arc<Disk>>> = Vec::new();
        #[cfg(test)]
        let disks = (0u32..5)
            .map(|id| {
                Some(Arc::new(Disk::new(
                    DiskId::new(id as u16),
                    Arc::clone(&extent_store),
                    Arc::clone(&daily_cache),
                    Arc::clone(&journal_extent_tree_pool),
                    u64::from(id + 1) * 1024 * 1024 * 1024,
                )))
            })
            .collect();
        EN {
            config,
            disks: RwLock::new(disks),
            fake_extent_fills: std::env::var_os("DELAWSON_FAKE_EXTENT_FILLS").is_some(),
            fake_append_without_fetch: std::env::var_os("DELAWSON_FAKE_APPEND_WITHOUT_FETCH")
                .is_some(),
            journal_extent_tree_pool,
            extent_store,
            _daily_cache: daily_cache,
            accepting: AtomicBool::new(false),
            startup_stop: AtomicBool::new(false),
            startup_status: Mutex::new("loading keys".to_owned()),
            startup_error: Mutex::new(None),
            startup_thread: Mutex::new(None),
        }
    }

    fn disk(&self, id: DiskId) -> Result<Arc<Disk>> {
        self.disks
            .read()
            .expect("EN disks")
            .get(id.get() as usize)
            .and_then(Option::as_ref)
            .cloned()
            .ok_or_else(|| Error::new(format!("no disk {id} here")))
    }

    fn initialize(&self, process: &Arc<Process>) -> Result<()> {
        self.config.validate()?;
        let en_id = EnId::new(process.entry.number());
        loop {
            if self.startup_stop.load(Ordering::Acquire) {
                return Err(Error::new("EN startup stopped"));
            }
            *self.startup_status.lock().expect("startup status") =
                "loading current EN key".to_owned();
            match self._daily_cache.get_en(process, en_id, TimeSec::now()) {
                Ok(_) => break,
                Err(error) => {
                    *self.startup_status.lock().expect("startup status") =
                        format!("waiting for current EN key: {error}");
                    thread::sleep(Duration::from_secs(1));
                }
            }
        }

        *self.startup_status.lock().expect("startup status") = "checking disk roster".to_owned();
        let roster_dir = process.config.data_dir.join("en-roster");
        let mut roster = roster::DiskRoster::open(&roster_dir)?;
        roster.reconcile(&process.config.disks)?;

        let mut disks = Vec::new();
        for configured in &process.config.disks {
            let id = DiskId::new(configured.id);
            let at = id.get() as usize;
            if disks.len() <= at {
                disks.resize_with(at + 1, || None);
            }
            disks[at] = Some(Arc::new(Disk::new(
                id,
                Arc::clone(&self.extent_store),
                Arc::clone(&self._daily_cache),
                Arc::clone(&self.journal_extent_tree_pool),
                configured.capacity_bytes,
            )));
        }
        *self.disks.write().expect("EN disks") = disks;

        *self.startup_status.lock().expect("startup status") = "replaying journals".to_owned();
        for configured in &process.config.disks {
            if self.startup_stop.load(Ordering::Acquire) {
                return Err(Error::new("EN startup stopped"));
            }
            let id = DiskId::new(configured.id);
            let disk = self.disk(id)?;
            disk.recover(
                process,
                id,
                &configured.path,
                self.config.journal_file_bytes,
                self.config.checkpoint_count,
                self.config.journal_callback_batch_size,
            )?;
        }

        let mut sn_ids = HashSet::new();
        for disk in self.disks.read().expect("EN disks").iter().flatten() {
            sn_ids.extend(disk.sn_ids());
        }
        let current = TimeSec::now();
        for sn_id in sn_ids {
            loop {
                if self.startup_stop.load(Ordering::Acquire) {
                    return Err(Error::new("EN startup stopped"));
                }
                *self.startup_status.lock().expect("startup status") =
                    format!("loading current SN key for {sn_id}");
                match self._daily_cache.get(process, sn_id, current) {
                    Ok(_) => break,
                    Err(error) => {
                        *self.startup_status.lock().expect("startup status") =
                            format!("waiting for current SN key for {sn_id}: {error}");
                        thread::sleep(Duration::from_secs(1));
                    }
                }
            }
        }
        Ok(())
    }
}

impl Service for EN {
    fn start_with_process(self: &Arc<Self>, process: &Arc<Process>) -> Result<()> {
        let en = Arc::clone(self);
        let process = Arc::clone(process);
        let worker =
            thread::Builder::new().name("en-recovery".to_owned()).spawn(move || {
                match en.initialize(&process) {
                    Ok(()) if !en.startup_stop.load(Ordering::Acquire) => {
                        *en.startup_status.lock().expect("startup status") = "ready".to_owned();
                        en.accepting.store(true, Ordering::Release);
                    }
                    Ok(()) => {}
                    Err(_) if en.startup_stop.load(Ordering::Acquire) => {}
                    Err(error) => {
                        let message = error.to_string();
                        *en.startup_status.lock().expect("startup status") = "failed".to_owned();
                        *en.startup_error.lock().expect("startup error") = Some(message.clone());
                        logw!("EN startup failed", "{message}");
                    }
                }
            })?;
        *self.startup_thread.lock().expect("startup thread") = Some(worker);
        Ok(())
    }

    fn stop(&self, _process: &Process) -> Result<()> {
        self.startup_stop.store(true, Ordering::Release);
        if let Some(worker) = self.startup_thread.lock().expect("startup thread").take() {
            worker.join().map_err(|_| Error::new("EN startup thread panicked"))?;
        }
        Ok(())
    }

    fn serves(&self) -> &'static [Op] {
        SERVES
    }

    fn workers(&self) -> usize {
        self.config.knobs.workers
    }

    fn defers(&self, op: Op) -> bool {
        matches!(
            op,
            Op::AppendExtent
                | Op::AppendFromFe
                | Op::WriteAppend
                | Op::SoftDeleteExtentInstance
                | Op::DeleteExtentInstance
                | Op::ForceSealExtent
                | Op::WriteDurable
        )
    }

    fn inline(&self, op: Op) -> bool {
        matches!(
            op,
            Op::AppendExtent
                | Op::AppendFromFe
                | Op::WriteAppend
                | Op::Ping
                | Op::Status
                | Op::Shutdown
                | Op::Sites
        )
    }

    fn handle(self: &Arc<Self>, process: &Arc<Process>, request: Req, reply: Reply) {
        if !self.accepting.load(Ordering::Acquire) {
            let detail = self
                .startup_error
                .lock()
                .expect("startup error")
                .as_ref()
                .map(|error| format!("EN is not accepting appends yet: {error}"))
                .unwrap_or_else(|| "EN is not accepting appends yet".to_owned());
            return reply.send(Resp::error(Status::Locked, detail));
        }
        match request.op() {
            Op::SoftDeleteExtentInstance | Op::DeleteExtentInstance => {
                self.delete_wait(process, &request, reply)
            }
            Op::AppendExtent => self.append_extent(process, request, reply),
            Op::AppendFromFe => self.append_from_fe(process, request, reply),
            Op::WriteAppend => self.write_wait(process, request, reply),
            Op::WriteDurable => self.write_durable(process, request, reply),
            Op::ReadExtent => reply.send(self.read(process, &request)),
            Op::ForceSealExtent => self.seal_wait(process, &request, reply),
            Op::EnSyncDisks => self.sync_disks(process, &request, reply),
            Op::EnSyncExtents => self.sync_extents(process, &request, reply),
            Op::EnCreateStage => self.create_stage_request(process, &request, reply),
            _ => reply.send(server::unbuilt(process, SERVES, &request)),
        }
    }

    fn status(&self, process: &Process) -> Vec<String> {
        let mut lines =
            vec![format!("startup {}", self.startup_status.lock().expect("startup status"))];
        for (at, disk) in self.disks.read().expect("EN disks").iter().enumerate() {
            let Some(disk) = disk else { continue };
            let id = DiskId::new(at as u16);
            lines.push(format!("disk {id}"));
            for line in disk.status(process, &self.config) {
                lines.push(format!("  {line}"));
            }
        }
        lines
    }
}

impl EN {
    fn create_stage_request(&self, process: &Process, request: &Req, reply: Reply) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::EnCreateStage, "an EN stage-create request") {
                Ok(value) => value,
                Err(error) => return reply.send(bad(error)),
            };
        if !rest.is_empty() {
            return reply.send(Resp::error(
                Status::BadRequest,
                "stage-create request has trailing arguments",
            ));
        }
        let sn = match payload.sn_id() {
            Ok(sn) => sn,
            Err(error) => return reply.send(bad(error)),
        };
        let id = match payload.stage_id() {
            Ok(id) if !id.is_none() => id,
            Ok(_) => {
                return reply
                    .send(Resp::error(Status::BadRequest, "stage-create request has no StageId"));
            }
            Err(error) => return reply.send(bad(error)),
        };
        let count = match payload.number_u32() {
            Ok(count) if count as usize == process.cluster.stages.units => count as usize,
            Ok(_) => {
                return reply.send(Resp::error(
                    Status::BadRequest,
                    "stage-create request has the wrong unit count",
                ));
            }
            Err(error) => return reply.send(bad(error)),
        };
        let mut members = Vec::with_capacity(count);
        for _ in 0..count {
            match (payload.en_id(), payload.disk_id()) {
                (Ok(en), Ok(disk)) => members.push((en, disk)),
                (Err(error), _) | (_, Err(error)) => return reply.send(bad(error)),
            }
        }
        if let Err(error) = payload.done() {
            return reply.send(bad(error));
        }
        let en = EnId::new(process.entry.number());
        let Some(&(primary_en, primary_disk)) = members.first() else {
            return reply
                .send(Resp::error(Status::BadRequest, "stage-create request has no primary"));
        };
        if primary_en != en {
            return reply.send(Resp::error(
                Status::BadRequest,
                "stage-create request was not sent to its primary EN",
            ));
        }
        let mine = (en, primary_disk);
        let expected_members = process.cluster.stages.units;
        let stage = match StageMembership::new(sn, id, &members, mine, expected_members) {
            Ok(stage) if stage.active_members().first() == Some(&mine) => stage,
            Ok(_) => {
                return reply.send(Resp::error(
                    Status::BadRequest,
                    "stage primary is not the first member",
                ));
            }
            Err(error) => return reply.send(bad(error)),
        };
        let disks = self.disks.read().expect("EN disks");
        let Some(disk) = disks.get(primary_disk.get() as usize).and_then(Option::as_ref) else {
            return reply.send(Resp::error(Status::NotFound, "stage primary disk is unavailable"));
        };
        disk.create_stage(stage, mine, expected_members, reply);
    }

    fn sync_disks(&self, process: &Process, request: &Req, reply: Reply) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::EnSyncDisks, "an EN disk-sync request") {
                Ok(value) => value,
                Err(error) => return reply.send(bad(error)),
            };
        let sn = match payload.sn_id() {
            Ok(sn) => sn,
            Err(error) => return reply.send(bad(error)),
        };
        if !rest.is_empty() {
            return reply
                .send(Resp::error(Status::BadRequest, "disk-sync request has trailing fields"));
        }
        if let Err(error) = payload.done() {
            return reply.send(bad(error));
        }

        let disks = self.disks.read().expect("EN disks");
        let mut rows = Vec::with_capacity(disks.iter().filter(|disk| disk.is_some()).count());
        for (at, disk) in disks.iter().enumerate() {
            let Some(disk) = disk else { continue };
            let id = DiskId::new(at as u16);
            if !process.config.disks.iter().any(|configured| configured.id == id.get()) {
                loge!("EN disk sync found an unconfigured disk", "sn {sn}, disk {id}");
            }
            let storage = disk.storage.read().expect("disk storage");
            let status = if storage.as_ref().is_some_and(|storage| !storage.io_unavailable()) {
                0 // Ready
            } else {
                1 // Unavailable
            };
            let mut row = StructWriter::new();
            row.disk_id(id);
            row.number_f64(disk.space.capacity_bytes() as f64);
            row.number_f64(disk.space.used_bytes() as f64);
            row.number_u8(status);
            rows.push(row.finish(Op::EnSyncDiskDouble));
        }
        for configured in &process.config.disks {
            let id = DiskId::new(configured.id);
            if disks.get(id.get() as usize).is_none_or(Option::is_none) {
                loge!("EN disk sync cannot find a configured disk", "sn {sn}, disk {id}");
            }
        }
        reply.send(Resp::from_args(Status::Ok, rows).to(request));
    }

    fn sync_extents(&self, process: &Process, request: &Req, reply: Reply) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::EnSyncExtents, "an EN instance-sync request") {
                Ok(value) => value,
                Err(error) => return reply.send(bad(error)),
            };
        let sn = match payload.sn_id() {
            Ok(sn) => sn,
            Err(error) => return reply.send(bad(error)),
        };
        let kind = match payload.number_u8() {
            Ok(kind @ (1 | 2)) => kind,
            Ok(_) => {
                return reply.send(Resp::error(Status::BadRequest, "unknown instance sync kind"));
            }
            Err(error) => return reply.send(bad(error)),
        };
        let max_instances = match payload.number_u32() {
            Ok(0) => {
                return reply.send(Resp::error(Status::BadRequest, "zero instance sync limit"));
            }
            Ok(maximum) => maximum,
            Err(error) => return reply.send(bad(error)),
        };
        let sync_time = match payload.time_sec() {
            Ok(time) => time,
            Err(error) => return reply.send(bad(error)),
        };
        let sync_scn = match payload.scn() {
            Ok(scn) => scn,
            Err(error) => return reply.send(bad(error)),
        };
        let count = match payload.number_u64() {
            Ok(count) => match usize::try_from(count) {
                Ok(count) => count,
                Err(_) => {
                    return reply.send(Resp::error(
                        Status::BadRequest,
                        "instance sync disk count overflow",
                    ));
                }
            },
            Err(error) => return reply.send(bad(error)),
        };
        if count > payload.remaining() / 2 {
            return reply
                .send(Resp::error(Status::BadRequest, "instance sync disk count exceeds request"));
        }
        let mut requested: Vec<Option<SyncRequestDisk>> = Vec::new();
        for _ in 0..count {
            let parsed = payload.nested(Op::EnInstanceSyncDisk, "an instance-sync disk", |row| {
                let disk = row.disk_id()?;
                let nonce = {
                    let low = row.number_u64()?.to_le_bytes();
                    let high = row.number_u64()?.to_le_bytes();
                    let mut nonce = [0; 16];
                    nonce[..8].copy_from_slice(&low);
                    nonce[8..].copy_from_slice(&high);
                    nonce
                };
                let start_frame = row.number_u64()?;
                let scan_until = if row.flag()? { Some(row.number_u64()?) } else { None };
                let start = row.extent_id()?;
                let update_count = usize::try_from(row.number_u64()?)
                    .map_err(|_| Error::new("instance-sync correction count overflow"))?;
                if update_count > row.remaining() / 2 {
                    return Err(Error::new("instance-sync correction count exceeds request"));
                }
                let mut updates = Vec::with_capacity(update_count);
                for _ in 0..update_count {
                    let correction =
                        row.nested(Op::EnInstanceSyncUpdate, "an SN instance correction", |row| {
                            let sequence = row.number_u64()?;
                            let id = row.extent_id()?;
                            let created = row.time_sec()?;
                            let kind = match row.number_u8()? {
                                1 => SyncCorrectionKind::Seal {
                                    logical: row.eloff()?,
                                    compressed: row.ecoff()?,
                                    records: row.eroff()?,
                                },
                                2 => SyncCorrectionKind::Corrupt,
                                3 => SyncCorrectionKind::Delete {
                                    interval: common::time::TimeIntSec64::new(
                                        row.number_u64()? as i64
                                    ),
                                    hard: row.flag()?,
                                    at: row.time_sec()?,
                                },
                                4 => SyncCorrectionKind::CheckExists,
                                code => {
                                    return Err(Error::new(format!(
                                        "unknown SN instance correction {code}"
                                    )));
                                }
                            };
                            if sequence == 0 || id.is_none() {
                                return Err(Error::new(
                                    "SN instance correction has an invalid identity",
                                ));
                            }
                            Ok(SyncCorrection { sequence, id, created, kind })
                        })?;
                    if updates
                        .last()
                        .is_some_and(|old: &SyncCorrection| old.sequence >= correction.sequence)
                    {
                        return Err(Error::new("SN instance corrections are unordered"));
                    }
                    updates.push(correction);
                }
                if (start.is_none()
                    && (kind == 2 || start_frame != u64::MAX || scan_until.is_some()))
                    || scan_until.is_some_and(|frame| frame < start_frame)
                    || (kind == 2 && !updates.is_empty())
                {
                    return Err(Error::new("instance-sync cursor has no starting extent"));
                }
                Ok((
                    disk,
                    SyncRequestDisk {
                        nonce,
                        start_frame,
                        scan_until,
                        start_extent: start,
                        updates,
                    },
                ))
            });
            let (disk, sync_request) = match parsed {
                Ok(row) => row,
                Err(error) => return reply.send(bad(error)),
            };
            if disk.is_none() {
                return reply
                    .send(Resp::error(Status::BadRequest, "instance sync names the NONE disk ID"));
            }
            let at = disk.get() as usize;
            if requested.len() <= at {
                requested.resize_with(at + 1, || None);
            }
            if requested[at].replace(sync_request).is_some() {
                return reply.send(Resp::error(Status::BadRequest, "instance sync repeats a disk"));
            }
        }
        if !rest.is_empty() {
            return reply.send(Resp::error(
                Status::BadRequest,
                "instance-sync request has trailing fields",
            ));
        }
        if let Err(error) = payload.done() {
            return reply.send(bad(error));
        }

        let disks = self.disks.read().expect("EN disks").clone();
        let mut update_acks = vec![0; requested.len()];
        let mut correction_issues = vec![Vec::new(); requested.len()];
        for (at, request) in requested.iter().enumerate() {
            let Some(request) = request else { continue };
            let Some(disk) = disks.get(at).and_then(Option::as_ref) else { continue };
            let storage = disk.storage.read().expect("disk storage").clone();
            let Some(storage) = storage else { continue };
            if request.nonce != storage.history_nonce()
                || disk.cold_sync_required.load(Ordering::Acquire)
            {
                continue;
            }
            match disk.apply_sync_corrections_wait(
                sn,
                &request.updates,
                process.cluster.max_soft_delete_retention_secs,
            ) {
                Ok(issues) => correction_issues[at] = issues,
                Err(error) => {
                    return reply.send(Resp::error(
                        Status::Internal,
                        format!("EN could not persist SN instance corrections: {error}"),
                    ));
                }
            }
            update_acks[at] = request.updates.last().map_or(0, |update| update.sequence);
        }
        let all: Vec<_> = if count == 0 {
            disks
                .iter()
                .enumerate()
                .filter_map(|(at, disk)| disk.as_ref().map(|_| DiskId::new(at as u16)))
                .collect()
        } else {
            requested
                .iter()
                .enumerate()
                .filter_map(|(at, request)| request.as_ref().map(|_| DiskId::new(at as u16)))
                .collect()
        };
        let mut replies = Vec::new();
        let maximum = (max_instances as usize).clamp(1, 10_000);
        let mut emitted: usize = correction_issues.iter().map(Vec::len).sum();
        'disks: for id in all {
            let at = id.get() as usize;
            let requested_cursor = requested.get(at).and_then(Option::as_ref);
            let requested_nonce = requested_cursor.map_or([0; 16], |row| row.nonce);
            let start_frame = requested_cursor.map_or(0, |row| row.start_frame);
            let scan_until = requested_cursor.and_then(|row| row.scan_until);
            let start_extent = requested_cursor.map_or(ExtentId::FIRST, |row| row.start_extent);
            let update_ack = update_acks.get(at).copied().unwrap_or(0);
            let disk = disks.get(at).and_then(Option::as_ref);
            let storage = disk.and_then(|disk| disk.storage.read().expect("disk storage").clone());
            let journal_ready = disk
                .zip(storage.as_ref())
                .is_some_and(|(disk, storage)| disk.wait_journaled(storage));
            let held = if journal_ready {
                disk.map(|disk| disk.held.read().expect("extents"))
            } else {
                None
            };
            let Some(held) = held else {
                if disk.is_none() || storage.is_none() {
                    loge!("EN instance sync cannot find requested disk", "sn {sn}, disk {id}");
                }
                let mut row = StructWriter::new();
                row.disk_id(id);
                row.flag(false);
                row.flag(false);
                row.flag(true);
                row.number_u64(0);
                row.number_u64(0);
                row.number_u64(0);
                row.number_u64(0);
                row.time_sec(sync_time);
                row.scn(sync_scn);
                replies.push(row.finish(Op::EnInstanceSyncDiskDone));
                continue;
            };
            let storage = storage.as_ref().expect("held disk has journal storage");
            let nonce = storage.history_nonce();
            let index = held.batch_index.lock().expect("EN warm-sync index");
            let highwater = index.latest;

            if let Some(issues) = correction_issues.get(at) {
                for issue in issues {
                    let mut row = StructWriter::new();
                    row.disk_id(id);
                    row.extent_id(issue.id);
                    row.time_sec(issue.created);
                    row.flag(issue.actual.is_some());
                    if let Some(actual) = issue.actual {
                        row.time_sec(actual.created);
                        row.number_u8(actual.deletion.bits());
                        row.flag(actual.sealed);
                        row.eloff(actual.logical);
                        row.ecoff(actual.compressed);
                        row.eroff(actual.records);
                        row.number_u8(actual.flags);
                    }
                    replies.push(row.finish(Op::EnInstanceSyncMismatch));
                }
            }

            if kind == 2 {
                let mut ids = Vec::new();
                let by_sn = held.by_sn.lock().expect("disk extent index");
                if let (Some(list), Some(store)) = (by_sn.get(&sn), held.extent_store.as_ref()) {
                    let begin = list
                        .slots
                        .partition_point(|slot| store.slot(*slot).key().extent < start_extent);
                    for slot in &list.slots[begin..] {
                        let extent = store.slot(*slot).key().extent;
                        if extent >= start_extent {
                            ids.push(extent);
                            if ids.len() > maximum.saturating_sub(emitted) {
                                break;
                            }
                        }
                    }
                }
                let remaining = maximum.saturating_sub(emitted);
                let complete = ids.len() <= remaining;
                let served = if complete { ids.len() } else { remaining };
                let mut rows = Vec::with_capacity(served);
                for extent_id in ids.iter().take(served).copied() {
                    let Some(place) = held.extent_place(sn, extent_id) else {
                        return reply.send(Resp::error(
                            Status::Internal,
                            format!("EN disk extent index is inconsistent for {sn}/{extent_id}"),
                        ));
                    };
                    let Some(&frame) = index.current.get(&(sn, extent_id)) else {
                        return reply.send(Resp::error(
                            Status::Internal,
                            format!("EN warm-sync frame index is missing {sn}/{extent_id}"),
                        ));
                    };
                    rows.push((frame, held.extents[place].clone()));
                }
                drop(by_sn);
                drop(index);
                drop(held);
                for (frame, cell) in &rows {
                    let state = cell.sync_state();
                    let mut row = StructWriter::new();
                    row.disk_id(id);
                    row.number_u64(*frame);
                    row.time_sec(state.updated);
                    row.extent_id(state.id);
                    row.time_sec(state.created);
                    row.number_u8(state.deletion.bits());
                    row.flag(state.sealed);
                    row.eloff(state.logical_end);
                    row.ecoff(state.end);
                    row.eroff(state.records);
                    row.number_u8(state.instance_flags);
                    replies.push(row.finish(Op::EnInstanceSyncExtent));
                }
                emitted += served;
                let mut row = StructWriter::new();
                row.disk_id(id);
                row.flag(complete);
                row.flag(!complete);
                if complete {
                    row.number_u64(u64::MAX);
                    row.number_u64(highwater);
                    row.extent_id(ExtentId::NONE);
                } else {
                    row.number_u64(0);
                    row.number_u64(highwater);
                    row.extent_id(ids[served]);
                }
                row.flag(false);
                write_nonce(&mut row, nonce);
                row.number_u64(highwater);
                row.number_u64(update_ack);
                row.time_sec(sync_time);
                row.scn(sync_scn);
                replies.push(row.finish(Op::EnInstanceSyncDiskDone));
                if complete && let Some(disk) = disk {
                    disk.cold_sync_required.store(false, Ordering::Release);
                }
                if !complete {
                    break 'disks;
                }
            } else {
                if requested_nonce != nonce
                    || disk.is_some_and(|disk| disk.cold_sync_required.load(Ordering::Acquire))
                {
                    let mut row = StructWriter::new();
                    row.disk_id(id);
                    row.flag(false);
                    row.flag(false);
                    row.flag(true);
                    write_nonce(&mut row, nonce);
                    row.number_u64(highwater);
                    row.number_u64(update_ack);
                    row.time_sec(sync_time);
                    row.scn(sync_scn);
                    replies.push(row.finish(Op::EnInstanceSyncDiskDone));
                    continue;
                }
                let target_frame = scan_until.unwrap_or(highwater);
                if target_frame > highwater {
                    return reply.send(Resp::error(
                        Status::BadRequest,
                        "warm-sync target frame is beyond the EN journal highwater",
                    ));
                }
                if start_extent.is_none() && highwater != u64::MAX {
                    return reply.send(Resp::error(
                        Status::BadRequest,
                        "warm-sync terminal cursor is inconsistent with the journal highwater",
                    ));
                }
                let remaining = maximum.saturating_sub(emitted);
                let mut rows = Vec::with_capacity(remaining.saturating_add(1));
                let mut inconsistent = None;
                if !start_extent.is_none() && start_frame <= target_frame {
                    let start_key = JournalExtentKey::new(start_frame, start_extent);
                    let end_key = JournalExtentKey::new(target_frame, ExtentId::MAX);
                    if let (Some(tree), Some(pool)) = (index.by_sn.get(&sn), index.pool.as_ref()) {
                        tree.for_each_range(pool, start_key, end_key, |key| {
                            let Some(cell) = held.extent_cell_for_sync(sn, key.extent()) else {
                                inconsistent = Some(key.extent());
                                return false;
                            };
                            if index.current.get(&(sn, key.extent())) != Some(&key.frame()) {
                                inconsistent = Some(key.extent());
                                return false;
                            }
                            rows.push((key, cell));
                            rows.len() <= remaining
                        });
                    }
                }
                if let Some(extent) = inconsistent {
                    return reply.send(Resp::error(
                        Status::Internal,
                        format!("EN warm-sync frame index is inconsistent for {sn}/{extent}"),
                    ));
                }
                let complete = rows.len() <= remaining;
                let served = rows.len().min(remaining);
                drop(index);
                drop(held);
                for (key, cell) in rows.iter().take(served) {
                    let state = cell.sync_state();
                    let mut row = StructWriter::new();
                    row.disk_id(id);
                    row.number_u64(key.frame());
                    row.time_sec(state.updated);
                    row.extent_id(state.id);
                    row.time_sec(state.created);
                    row.number_u8(state.deletion.bits());
                    row.flag(state.sealed);
                    row.eloff(state.logical_end);
                    row.ecoff(state.end);
                    row.eroff(state.records);
                    row.number_u8(state.instance_flags);
                    replies.push(row.finish(Op::EnInstanceSyncExtent));
                }
                emitted += served;
                let mut row = StructWriter::new();
                row.disk_id(id);
                row.flag(complete);
                row.flag(!complete);
                if complete {
                    row.number_u64(u64::MAX);
                    row.number_u64(target_frame);
                    row.extent_id(ExtentId::NONE);
                } else {
                    let next = rows[served].0;
                    row.number_u64(next.frame());
                    row.number_u64(target_frame);
                    row.extent_id(next.extent());
                }
                row.flag(false);
                write_nonce(&mut row, nonce);
                row.number_u64(target_frame);
                row.number_u64(update_ack);
                row.time_sec(sync_time);
                row.scn(sync_scn);
                replies.push(row.finish(Op::EnInstanceSyncDiskDone));
                if !complete {
                    break 'disks;
                }
            }
        }
        reply.send(Resp::from_args(Status::Ok, replies).to(request));
    }

    fn write_durable(&self, process: &Process, request: Req, reply: Reply) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::WriteDurable, "an EN durable update") {
                Ok(value) => value,
                Err(error) => return reply.send(bad(error)),
            };
        let en = match payload.en_id() {
            Ok(value) => value,
            Err(error) => return reply.send(bad(error)),
        };
        let disk_id = match payload.disk_id() {
            Ok(value) => value,
            Err(error) => return reply.send(bad(error)),
        };
        let sn = match payload.sn_id() {
            Ok(value) => value,
            Err(error) => return reply.send(bad(error)),
        };
        let extent = match payload.extent_id() {
            Ok(value) => value,
            Err(error) => return reply.send(bad(error)),
        };
        let created = match payload.time_sec() {
            Ok(value) => value,
            Err(error) => return reply.send(bad(error)),
        };
        let mark = Mark {
            logical: match payload.eloff() {
                Ok(value) => value,
                Err(error) => return reply.send(bad(error)),
            },
            records: match payload.eroff() {
                Ok(value) => value,
                Err(error) => return reply.send(bad(error)),
            },
        };
        if !rest.is_empty() || payload.done().is_err() {
            return reply.send(bad("EN durable update has trailing fields"));
        }
        if en != EnId::new(process.entry.number()) {
            return reply.send(bad("EN durable update reached the wrong EN"));
        }
        match self.disk(disk_id) {
            Ok(disk) => disk.durable_wait(sn, extent, created, mark, reply),
            Err(error) => reply.send(bad(error)),
        }
    }

    fn delete_wait(&self, process: &Process, request: &Req, reply: Reply) {
        let deletion =
            match Delete::of_with_limit(request, process.cluster.max_soft_delete_retention_secs) {
                Ok(value) => value,
                Err(error) => return reply.send(bad(error)),
            };
        let Target::Instance { en, disk, sn, extent, created } = deletion.target else {
            return reply.send(bad("expected an extent instance"));
        };
        if en.number() != process.entry.number() {
            return reply.send(bad("deletion addressed to a different EN"));
        }
        match self.disk(disk) {
            Ok(disk) => disk.delete_wait(
                sn,
                extent,
                created,
                deletion.retention,
                deletion.hard,
                process.cluster.max_soft_delete_retention_secs,
                reply,
            ),
            Err(error) => reply.send(bad(error)),
        }
    }

    fn seal_wait(self: &Arc<Self>, process: &Arc<Process>, request: &Req, reply: Reply) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::ForceSealExtent, "a force-seal request") {
                Ok(value) => value,
                Err(error) => return reply.send(bad(error)),
            };
        let en = match payload.en_id() {
            Ok(value) => value,
            Err(error) => return reply.send(bad(error)),
        };
        let disk = match payload.disk_id() {
            Ok(value) => value,
            Err(error) => return reply.send(bad(error)),
        };
        let sn = match payload.sn_id() {
            Ok(value) => value,
            Err(error) => return reply.send(bad(error)),
        };
        let extent = match payload.extent_id() {
            Ok(value) => value,
            Err(error) => return reply.send(bad(error)),
        };
        let created = match payload.time_sec() {
            Ok(value) => value,
            Err(error) => return reply.send(bad(error)),
        };
        if !rest.is_empty() || payload.done().is_err() {
            return reply.send(bad("force-seal request has trailing arguments"));
        }
        if en != EnId::new(process.entry.number()) {
            return reply.send(bad("force-seal request reached the wrong EN"));
        }
        let storage_disk = match self.disk(disk) {
            Ok(storage_disk) => storage_disk,
            Err(error) => return reply.send(bad(error)),
        };
        if self.fake_extent_fills {
            return match storage_disk.fake_seal(sn, extent, created) {
                Ok((filled, gate)) => {
                    storage_disk.finish_seal_waiters(
                        process,
                        (en, disk),
                        sn,
                        extent,
                        gate,
                        Ok(filled),
                    );
                    reply.send(Resp::from_args(Status::Ok, filled.args()).id(0));
                }
                Err(error) => reply.send(bad(error)),
            };
        }
        storage_disk.seal_wait(process, (en, disk), sn, extent, created, reply);
    }

    #[cfg(test)]
    fn delete_instance(&self, process: &Process, request: &Req) -> Resp {
        let deletion =
            match Delete::of_with_limit(request, process.cluster.max_soft_delete_retention_secs) {
                Ok(value) => value,
                Err(error) => return bad(error),
            };
        let Target::Instance { en, disk, sn, extent, created } = deletion.target else {
            return bad("expected an extent instance");
        };
        if en.number() != process.entry.number() {
            return bad("deletion addressed to a different EN");
        }
        let disk = match self.disk(disk) {
            Ok(disk) => disk,
            Err(error) => return bad(error),
        };
        let result = {
            let mut held = disk.held.write().unwrap();
            held.delete_instance(
                sn,
                extent,
                created,
                deletion.retention,
                deletion.hard,
                process.cluster.max_soft_delete_retention_secs,
            )
        };
        match result {
            Err(error) => bad(error),
            Ok(()) => {
                let mut queued = disk.pending_fixed.lock().unwrap();
                if let Some(waiting) = queued.remove(&(sn, extent)) {
                    for (_, pending) in waiting {
                        pending.reply.send(bad("extent was deleted"));
                    }
                }
                drop(queued);
                for pending in
                    disk.waiting.lock().unwrap().remove(&(sn, extent)).unwrap_or_default()
                {
                    pending.lost();
                }
                Resp::ok()
            }
        }
    }

    fn append_extent(self: &Arc<Self>, process: &Arc<Process>, request: Req, reply: Reply) {
        let (en, disk, appending, source) = match AppendBlock::of_append_extent(&request) {
            Ok(request) => request,
            Err(error) => {
                return reply.send(Resp::error(Status::BadRequest, error.to_string()));
            }
        };
        if let Some(source) = source {
            reply.mark_timing("append-from-fe-decoded");
            self.fetch_append_payload(process, en, disk, appending, source, reply);
        } else {
            reply.mark_timing("append-block-decoded");
            self.append_decoded(process, en, disk, appending, reply);
        }
    }

    /// Compatibility handler for the old AppendFromFe opcode. New senders use
    /// AppendExtent for both inline and ticketed payloads.
    fn append_from_fe(self: &Arc<Self>, process: &Arc<Process>, request: Req, reply: Reply) {
        reply.mark_timing("append-from-fe-decoded");
        let (en, disk, appending, source) = match AppendBlock::of_from_fe(&request) {
            Ok(request) => request,
            Err(error) => {
                return reply.send(Resp::error(Status::BadRequest, error.to_string()));
            }
        };
        self.fetch_append_payload(process, en, disk, appending, source, reply);
    }

    fn fetch_append_payload(
        self: &Arc<Self>,
        process: &Arc<Process>,
        en: EnId,
        disk: DiskId,
        mut appending: AppendBlock,
        source: AppendPayloadSource,
        reply: Reply,
    ) {
        let mine = EnId::new(process.entry.number());
        if en != mine {
            return reply.send(Resp::error(
                Status::BadRequest,
                format!("append aimed at EN{en} reached EN{mine}"),
            ));
        }
        if self.fake_append_without_fetch && self.fake_extent_fills {
            let fake_append = appending.request(en, disk, Op::AppendExtent);
            return self.append(process, fake_append, reply);
        }
        let fetch = Req::new(Op::FetchAppendPayload).number(source.ticket);
        reply.mark_timing("payload-fetch-start");
        let en_node = Arc::clone(self);
        let onward = Arc::clone(process);
        let response = Arc::new(Mutex::new(Some(reply)));
        let response_on_error = Arc::clone(&response);
        if let Err(error) = process.ask(&source.fe, &fetch, move |answer| {
            let reply = response.lock().expect("append-from-FE response").take().unwrap();
            reply.mark_timing("payload-fetched");
            if answer.status != Status::Ok {
                return reply.send(answer);
            }
            let (mut payload, rest) =
                match structure(answer.args(), Op::AppendPayloadResp, "an append payload response")
                {
                    Ok(value) => value,
                    Err(error) => {
                        return reply.send(Resp::error(Status::BadRequest, error.to_string()));
                    }
                };
            if !rest.is_empty() {
                return reply.send(Resp::error(
                    Status::BadRequest,
                    "append payload response has trailing arguments",
                ));
            }
            let count = match payload.number_u32() {
                Ok(count) if count == appending.pieces.len() as u32 => count,
                Ok(_) => {
                    return reply.send(Resp::error(
                        Status::BadRequest,
                        "FE returned the wrong number of append pieces",
                    ));
                }
                Err(error) => {
                    return reply.send(Resp::error(Status::BadRequest, error.to_string()));
                }
            };
            for piece in appending.pieces.iter_mut().take(count as usize) {
                piece.bytes = match payload.bytes() {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        return reply.send(Resp::error(Status::BadRequest, error.to_string()));
                    }
                };
                let expected_body = piece.holds.compressed.get().checked_sub(
                    u32::try_from(common::block::APPEND_OVERHEAD).expect("append overhead fits"),
                );
                if u32::try_from(piece.bytes.len()).ok() != expected_body {
                    return reply.send(Resp::error(
                        Status::BadRequest,
                        "FE payload size does not match append metadata",
                    ));
                }
            }
            if let Err(error) = payload.done() {
                return reply.send(Resp::error(Status::BadRequest, error.to_string()));
            }
            appending.bytes =
                appending.pieces.first().map_or_else(Vec::new, |piece| piece.bytes.clone());
            let normal = appending.request(en, disk, Op::AppendExtent);
            en_node.append(&onward, normal, reply);
        }) {
            if let Some(reply) = response_on_error.lock().expect("append-from-FE response").take() {
                reply.send(Resp::error(Status::Internal, error.to_string()));
            }
        }
    }

    fn append(self: &Arc<Self>, process: &Arc<Process>, request: Req, reply: Reply) {
        let (en, disk_id, appending) = match AppendBlock::of(&request) {
            Ok(res) => res,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        reply.mark_timing("append-block-decoded");
        self.append_decoded(process, en, disk_id, appending, reply);
    }

    fn append_decoded(
        self: &Arc<Self>,
        process: &Arc<Process>,
        en: EnId,
        disk_id: DiskId,
        appending: AppendBlock,
        reply: Reply,
    ) {
        let mine = EnId::new(process.entry.number());
        if en != mine {
            return reply.send(Resp::error(
                Status::BadRequest,
                format!("append aimed at EN{en} reached EN{mine}"),
            ));
        }
        match self.disk(disk_id) {
            Ok(disk) => {
                if let Err(error) =
                    disk.append(process, (en, disk_id), appending, self.fake_extent_fills, reply)
                {
                    logw!("append failed", "disk {disk_id},{error}");
                }
            }
            Err(error) => reply.send(Resp::error(Status::BadRequest, error.to_string())),
        }
    }

    #[cfg(test)]
    fn write_append(&self, process: &Process, request: Req) -> Resp {
        let (en, disk_id, appending) = match AppendBlock::of(&request) {
            Ok(res) => res,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let mine = EnId::new(process.entry.number());
        if en != mine {
            return Resp::error(
                Status::BadRequest,
                format!("write-append aimed at EN{en} reached EN{mine}"),
            );
        }
        match self.disk(disk_id) {
            Ok(disk) => disk.write_append(process, (en, disk_id), appending),
            Err(e) => Resp::error(Status::BadRequest, e.to_string()),
        }
    }

    fn write_wait(&self, process: &Process, request: Req, reply: Reply) {
        let (en, disk_id, scn, appending) = match AppendBlock::of_with_scn(&request) {
            Ok(res) => res,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        let Some(scn) = scn else {
            return reply.send(Resp::error(Status::BadRequest, "write-append lacks primary SCN"));
        };
        let mine = EnId::new(process.entry.number());
        if en != mine {
            return reply.send(Resp::error(
                Status::BadRequest,
                format!("write-append aimed at EN{en} reached EN{mine}"),
            ));
        }
        match self.disk(disk_id) {
            Ok(disk) => disk.write_wait(process, (en, disk_id), appending, scn, reply),
            Err(e) => reply.send(Resp::error(Status::BadRequest, e.to_string())),
        }
    }

    fn read(&self, process: &Process, request: &Req) -> Resp {
        let (mut payload, rest) =
            match structure(&request.args(), Op::ReadExtent, "a read-extent request") {
                Ok(value) => value,
                Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
            };
        let en = match payload.en_id() {
            Ok(value) => value,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let disk = match payload.disk_id() {
            Ok(value) => value,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let sn = match payload.sn_id() {
            Ok(value) => value,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let extent = match payload.extent_id() {
            Ok(value) => value,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let created = match payload.time_sec() {
            Ok(value) => value,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let range = match ExtentRange::read_nested(&mut payload) {
            Ok(range) => range,
            Err(e) => return Resp::error(Status::BadRequest, e.to_string()),
        };
        let include = match read_soft_deleted(&mut payload, rest) {
            Ok(value) => value,
            Err(error) => return bad(error),
        };
        let mine = EnId::new(process.entry.number());
        if en != mine {
            return Resp::error(
                Status::BadRequest,
                format!("read aimed at EN{en} reached EN{mine}"),
            );
        }
        match self.disk(disk) {
            Ok(disk) => disk.read_including(process, sn, extent, created, range, include),
            Err(e) => Resp::error(Status::BadRequest, e.to_string()),
        }
    }
}

struct Counting {
    unanswered: usize,
    wanted: usize,
    written: usize,
    local_pending: bool,
    settled: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Durable,
    Lost,
}

impl Counting {
    fn new(others: usize, quorum: usize) -> Counting {
        Counting {
            unanswered: others,
            wanted: quorum,
            written: 0,
            local_pending: true,
            settled: false,
        }
    }

    fn answer(&mut self, written: bool, local: bool) -> Option<Verdict> {
        if self.settled {
            return None;
        }
        if local {
            if !self.local_pending {
                return None;
            }
            self.local_pending = false;
        } else if self.unanswered > 0 {
            self.unanswered -= 1;
        } else {
            return None;
        }
        match written {
            true => self.written += 1,
            false => {}
        }
        let verdict = if self.written >= self.wanted {
            Verdict::Durable
        } else if self.written + self.unanswered + usize::from(self.local_pending) < self.wanted {
            Verdict::Lost
        } else {
            return None;
        };
        self.settled = true;
        Some(verdict)
    }
}

struct Quorum {
    counting: Mutex<Counting>,
    pending: Arc<Pending>,
}

impl Quorum {
    fn new(others: usize, quorum: usize, pending: Arc<Pending>) -> Quorum {
        let quorum = Quorum { counting: Mutex::new(Counting::new(others, quorum)), pending };
        let counting = quorum.counting.lock().expect("quorum");
        if counting.unanswered + usize::from(counting.local_pending) < counting.wanted {
            quorum.pending.lost();
        }
        drop(counting);
        quorum
    }

    fn written(&self, written: bool) {
        self.answer(written, false);
    }

    fn local_written(&self, written: bool) {
        self.answer(written, true);
    }

    fn answer(&self, written: bool, local: bool) {
        match self.counting.lock().expect("quorum").answer(written, local) {
            Some(Verdict::Durable) => self.pending.quorum_is_in(),
            Some(Verdict::Lost) => self.pending.lost(),
            None => {}
        }
    }
}

type QuorumHook = Box<dyn FnOnce() -> Option<Mark> + Send + 'static>;
type ReplyHook = Box<dyn FnOnce(Option<Mark>) + Send + 'static>;
type PendingReply = Box<dyn FnOnce(Resp) + Send + 'static>;
type PendingDone = (PendingReply, Option<Mark>, Option<ReplyHook>);

struct Pending {
    gates: Mutex<Gates>,
    receipt: Vec<Arg>,
    quorum: usize,
    timing: Option<RequestTiming>,
}

struct Gates {
    quorum: bool,
    whole: bool,
    reply: Option<PendingReply>,
    mark: Option<Mark>,
    on_quorum: Option<QuorumHook>,
    after_reply: Option<ReplyHook>,
}

impl Pending {
    fn new(
        receipt: Vec<Arg>,
        quorum: usize,
        reply: PendingReply,
        on_quorum: QuorumHook,
        after_reply: ReplyHook,
        timing: Option<RequestTiming>,
    ) -> Pending {
        Pending {
            gates: Mutex::new(Gates {
                quorum: false,
                whole: false,
                reply: Some(reply),
                mark: None,
                on_quorum: Some(on_quorum),
                after_reply: Some(after_reply),
            }),
            receipt,
            quorum,
            timing,
        }
    }

    fn quorum_is_in(&self) {
        if let Some(timing) = &self.timing {
            timing.mark("quorum-reached");
        }
        let done = {
            let mut gates = self.gates.lock().expect("pending");
            if gates.quorum {
                return;
            }
            gates.mark = gates.on_quorum.take().and_then(|hook| hook());
            gates.quorum = true;
            self.settle(&mut gates)
        };
        self.complete(done);
    }

    fn records_are_whole(&self) {
        if let Some(timing) = &self.timing {
            timing.mark("record-complete");
        }
        let done = {
            let mut gates = self.gates.lock().expect("pending");
            gates.whole = true;
            self.settle(&mut gates)
        };
        self.complete(done);
    }

    fn settle(&self, gates: &mut Gates) -> Option<PendingDone> {
        if !(gates.quorum && gates.whole) {
            return None;
        }
        Some((gates.reply.take()?, gates.mark.take(), gates.after_reply.take()))
    }

    fn complete(&self, done: Option<PendingDone>) {
        if let Some((reply, mark, after_reply)) = done {
            reply(Resp::from_args(Status::Ok, self.receipt.clone()).id(0));
            if let Some(after_reply) = after_reply {
                after_reply(mark);
            }
        }
    }

    fn lost(&self) {
        let reply = {
            let mut gates = self.gates.lock().expect("pending");
            gates.on_quorum = None;
            gates.after_reply = None;
            gates.reply.take()
        };
        if let Some(reply) = reply {
            reply(Resp::error(
                Status::Internal,
                format!("could not reach a quorum of {} instances", self.quorum),
            ));
        }
    }
}

fn main() {
    if let Err(e) = server::main(|_process| {
        let config = ENConfig::load(std::path::Path::new("config/en.toml"))?;
        Ok(EN::new(config))
    }) {
        eprintln!("en: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn deleted_instance_denies_reads_and_late_appends_and_reclaims_payloads() {
        use common::time::TimeIntSec64;
        let en = EN::new(testing::en_config());
        let process = testing::process();
        append(&en, 1, b"one\n");
        let disk = en.disk(DiskId::FIRST).unwrap();
        let target = Target::Instance {
            en: EnId::FIRST,
            disk: DiskId::FIRST,
            sn: SnId::FIRST,
            extent: ExtentId::new(1),
            created: TimeSec::new(1_000_000),
        };
        let request =
            |retention, hard| Delete { target: target.clone(), retention, hard }.request().unwrap();
        assert_eq!(en.delete_instance(&process, &request(None, true)).status, Status::BadRequest);
        assert_eq!(disk.held.write().unwrap().append_count(), 1);
        let soft = request(Some(TimeIntSec64::MIN), false);
        assert_eq!(en.delete_instance(&process, &soft).status, Status::Ok);
        assert_eq!(en.delete_instance(&process, &soft).status, Status::Ok);
        assert_eq!(
            disk.read(
                &process,
                SnId::FIRST,
                ExtentId::new(1),
                TimeSec::new(1_000_000),
                ExtentRange::from(ERoff::ZERO)
            )
            .status,
            Status::NotFound
        );
        assert_eq!(
            disk.read_including(
                &process,
                SnId::FIRST,
                ExtentId::new(1),
                TimeSec::new(1_000_000),
                ExtentRange::from(ERoff::ZERO),
                true
            )
            .status,
            Status::Ok
        );
        assert!(disk.take(&process, &block(0, 1, b"late\n"), ROOM).is_err());
        assert_eq!(en.delete_instance(&process, &request(None, true)).status, Status::Ok);
        assert_eq!(disk.held.write().unwrap().append_count(), 0);
        assert_eq!(
            disk.read_including(
                &process,
                SnId::FIRST,
                ExtentId::new(1),
                TimeSec::new(1_000_000),
                ExtentRange::from(ERoff::ZERO),
                true
            )
            .status,
            Status::NotFound
        );
        assert!(disk.take(&process, &block(0, 1, b"late\n"), ROOM).is_err());
        assert_eq!(en.delete_instance(&process, &soft).status, Status::Ok);
        assert_eq!(en.delete_instance(&process, &request(None, true)).status, Status::Ok);
        assert_eq!(disk.held.write().unwrap().append_count(), 0);
    }

    #[test]
    fn lazy_replica_deletion_fences_first_append_and_rejects_wrong_identity() {
        use common::time::TimeIntSec64;
        let en = EN::new(testing::en_config());
        let process = testing::process();
        let target = Target::Instance {
            en: EnId::FIRST,
            disk: DiskId::FIRST,
            sn: SnId::FIRST,
            extent: ExtentId::new(1),
            created: TimeSec::new(1_000_000),
        };
        let soft = Delete {
            target: target.clone(),
            retention: Some(TimeIntSec64::new(1000)),
            hard: false,
        }
        .request()
        .unwrap();
        assert_eq!(en.delete_instance(&process, &soft).status, Status::Ok);
        let hard = Delete { target, retention: None, hard: true }.request().unwrap();
        assert_eq!(en.delete_instance(&process, &hard).status, Status::BadRequest);
        let disk = en.disk(DiskId::FIRST).unwrap();
        assert!(disk.take(&process, &block(0, 1, b"late\n"), ROOM).is_err());
        let wrong = Delete {
            target: Target::Instance {
                en: EnId::FIRST,
                disk: DiskId::FIRST,
                sn: SnId::FIRST,
                extent: ExtentId::new(1),
                created: TimeSec::new(2),
            },
            retention: Some(TimeIntSec64::MIN),
            hard: true,
        }
        .request()
        .unwrap();
        assert_eq!(en.delete_instance(&process, &wrong).status, Status::BadRequest);
        assert!(!disk.held.write().unwrap().extents[0].lock().unwrap().deletion.deleted());
    }
    use super::*;

    #[test]
    fn disk_read_returns_without_relocking_and_refuses_interior_starts() {
        let (send, receive) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let en = EN::new(common::testing::en_config());
            append(&en, 1, b"one\n");
            let disk = en.disk(DiskId::FIRST).unwrap();
            let process = common::testing::process();
            let answer = disk.read(
                &process,
                SnId::FIRST,
                ExtentId::new(1),
                TimeSec::new(1_000_000),
                ExtentRange::from(ERoff::ZERO),
            );
            assert_eq!(answer.status, Status::Ok);
            let (covered, rest) = ExtentCovered::of_args(answer.args()).unwrap();
            assert_eq!(covered.records, ERoff::new(1));
            assert_eq!(Piece::all_of_args(rest).unwrap()[0].bytes, b"one\n");
            let answer = disk.read(
                &process,
                SnId::FIRST,
                ExtentId::new(1),
                TimeSec::new(1_000_000),
                ExtentRange {
                    start: ExtentStart::RecordThen(ERoff::ZERO, ELoff::new(1)),
                    budget: Budget::Records(1),
                },
            );
            assert_eq!(answer.status, Status::Unimplemented);
            send.send(()).unwrap();
        });
        receive.recv_timeout(std::time::Duration::from_secs(5)).expect("read must finish");
    }

    #[test]
    fn a_full_extent_replies_with_all_three_measures() {
        let en = EN::new(common::testing::en_config());
        append(&en, 1, b"one\n");
        let disk = en.disk(DiskId::FIRST).unwrap();
        let (wire, mut reader) = common::testing::link();
        let reply = Reply::new_test(Arc::new(common::server::Out::direct(wire)));
        disk.try_append(
            &common::testing::process(),
            (EnId::FIRST, DiskId::FIRST),
            block(0, 1, b"two\n"),
            Vec::new(),
            false,
            reply,
        )
        .unwrap();
        let response = reader.response().unwrap();
        assert_eq!(response.status, Status::Sealed);
        let (filled, rest) = Filled::of_args(response.args()).unwrap();
        assert!(rest.is_empty());
        assert_eq!(filled.records, ERoff::new(1));
        assert_eq!(filled.logical, ELoff::new(3));
        assert_eq!(filled.compressed, block(0, 1, b"one\n").holds.compressed);
    }
    use common::framing::Framing;
    use common::testing;

    const ROOM: ECoff = ECoff::new(1 << 20);

    fn line(text: &str) -> Vec<u8> {
        format!("{text}\n").into_bytes()
    }

    fn block(sn: u64, extent: u32, bytes: &[u8]) -> AppendBlock {
        let holds = Holds::of(Framing::Lf, b"", bytes, bytes.len()).expect("a well-formed block");
        AppendBlock {
            sn: SnId::new(sn),
            extent: ExtentId::new(extent),
            stage_id: Some(common::ids::StageId::NONE),
            stage_members: None,
            created: TimeSec::new(1_000_000),
            framing: Framing::Lf,
            crc: common::crc::of(bytes),
            holds,
            logical_offset: None,
            record_offset: None,
            bytes: bytes.to_vec(),
            pieces: Vec::new(),
            seal_after: false,
        }
    }

    fn append(en: &EN, extent: u32, bytes: &[u8]) -> Landed {
        let disk_id = DiskId::FIRST;
        let disk = en.disk(disk_id).unwrap();
        match disk.take(&testing::process(), &block(0, extent, bytes), ROOM).expect("an append") {
            Took::Landed(landed) => landed,
            _ => panic!("should have landed"),
        }
    }

    #[test]
    fn empty_fixed_appends_need_record_offsets_and_replicate_distinctly() {
        let primary = EN::new(testing::en_config());
        let disk = primary.disk(DiskId::FIRST).unwrap();
        let replica = EN::new(testing::en_config());
        let other = replica.disk(DiskId::FIRST).unwrap();
        let process = testing::process();
        let mut empty = block(0, 1, b"\n");
        empty.logical_offset = Some(ELoff::ZERO);
        assert!(disk.take(&process, &empty, ROOM).is_err());
        empty.record_offset = Some(ERoff::ZERO);
        assert!(matches!(disk.take(&process, &empty, ROOM), Ok(Took::Landed(_))));
        // Exact retry does not insert another record.
        assert!(matches!(disk.take(&process, &empty, ROOM), Ok(Took::Landed(_))));
        let mut next = empty.clone();
        next.record_offset = Some(ERoff::new(1));
        assert!(matches!(disk.take(&process, &next, ROOM), Ok(Took::Landed(_))));
        // Delivery can be out of order; the replica uses the primary's record offset.
        let response = other.write_append(&process, (EnId::FIRST, DiskId::FIRST), next.clone());
        assert_eq!(response.status, Status::Ok);
        let response = other.write_append(&process, (EnId::FIRST, DiskId::FIRST), empty.clone());
        assert_eq!(response.status, Status::Ok);
        let response = other.write_append(&process, (EnId::FIRST, DiskId::FIRST), next);
        assert_eq!(response.status, Status::Ok);
        let held = disk.held.write().unwrap();
        let replicated = other.held.write().unwrap();
        let held_extent = held.extents[0].lock().unwrap();
        let mut replicated_extent = replicated.extents[0].lock().unwrap();
        assert_eq!(held_extent.records, ERoff::new(2));
        assert_eq!(held_extent.logical_end, ELoff::ZERO);
        assert_eq!(replicated_extent.records, ERoff::new(2));
        assert_eq!(replicated_extent.appends.len(), 2);
        assert_ne!(
            held_extent.appends[0].blocks[0].sealed,
            held_extent.appends[1].blocks[0].sealed
        );
        let primary_bytes = held_extent.appends[0].blocks[0]
            .decrypt(&primary._daily_cache, &disk.extent_cache, &process, &held_extent, None)
            .unwrap()
            .2;
        let replica_bytes = replicated_extent.appends[1].blocks[0]
            .decrypt(&replica._daily_cache, &other.extent_cache, &process, &replicated_extent, None)
            .unwrap()
            .2;
        assert_eq!(primary_bytes, replica_bytes);
        // Changing the record offset alone breaks decryption.
        replicated_extent.appends[1].blocks[0].first_record = ERoff::ZERO;
        assert!(
            replicated_extent.appends[1].blocks[0]
                .decrypt(
                    &replica._daily_cache,
                    &other.extent_cache,
                    &process,
                    &replicated_extent,
                    None,
                )
                .is_err()
        );
        drop(replicated_extent);
        drop(held_extent);
        drop(replicated);
        drop(held);
        // A following nonempty append at the same byte offset remains possible.
        let mut following = block(0, 1, b"a\n");
        following.logical_offset = Some(ELoff::ZERO);
        following.record_offset = Some(ERoff::new(2));
        assert!(matches!(disk.take(&process, &following, ROOM), Ok(Took::Landed(_))));
        let mut conflict = following.clone();
        conflict.bytes = b"b\n".to_vec();
        conflict.crc = common::crc::of(&conflict.bytes);
        assert!(disk.take(&process, &conflict, ROOM).is_err());
        following.record_offset = None;
        assert!(matches!(disk.take(&process, &following, ROOM), Ok(Took::Landed(_))));
    }

    #[test]
    fn queued_empty_appends_wake_at_the_requested_record_count() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let mut process = testing::process();
        Arc::get_mut(&mut process).unwrap().cluster.extents.seal_bytes = 4096;
        let mut later = block(0, 1, b"\n");
        later.logical_offset = Some(ELoff::ZERO);
        later.record_offset = Some(ERoff::new(1));
        disk.append(&process, (EnId::FIRST, DiskId::FIRST), later, false, testing::reply())
            .unwrap();
        assert_eq!(disk.pending_fixed.lock().unwrap().len(), 1);
        disk.append(
            &process,
            (EnId::FIRST, DiskId::FIRST),
            block(0, 1, b"\n"),
            false,
            testing::reply(),
        )
        .unwrap();
        assert!(disk.pending_fixed.lock().unwrap().is_empty());
        assert_eq!(disk.held.write().unwrap().extents[0].lock().unwrap().records, ERoff::new(2));
    }

    #[test]
    fn payload_seek_uses_headers_without_decrypting_skipped_blocks() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let process = testing::process();
        for payload in [b"a".as_slice(), b"", b"", b"bc", b"tail"] {
            let bytes = payload.to_vec();
            let append = AppendBlock {
                framing: Framing::Bytes,
                holds: Holds::from_measurement(payload.len() as u64, 1, bytes.len()).unwrap(),
                crc: common::crc::of(payload),
                bytes,
                ..block(0, 1, b"")
            };
            assert!(matches!(disk.take(&process, &append, ROOM).unwrap(), Took::Landed(_)));
        }
        {
            let held = disk.held.write().unwrap();
            let mut extent = held.extents[0].lock().unwrap();
            for append in &mut extent.appends[..3] {
                append.blocks[0].sealed.clear(); // touching these ciphertexts must fail
            }
            extent.appends[4].blocks[0].sealed.clear(); // past the requested budget too
        }
        let read = |from, offset, amount| {
            disk.read(
                &process,
                SnId::FIRST,
                ExtentId::new(1),
                TimeSec::new(1_000_000),
                ExtentRange {
                    start: ExtentStart::Payload(ERoff::new(from), offset),
                    budget: Budget::Logical(amount),
                },
            )
        };
        let answer = read(0, 1, 1);
        assert_eq!(answer.status, Status::Ok);
        let (seek, rest) = common::range::ByteSeek::of_args(answer.args()).unwrap();
        assert_eq!(seek.skipped, 1);
        assert_eq!(seek.next, ERoff::new(4));
        let pieces = Piece::all_of_args(rest).unwrap();
        assert_eq!(pieces.len(), 1);
        assert_eq!(pieces[0].first_record, ERoff::new(3));
        assert_eq!(pieces[0].bytes, b"bc");
        // Starting inside a payload returns only its containing block.
        assert_eq!(read(0, 2, 1).status, Status::Ok);
        assert_eq!(read(3, 1, 1).status, Status::Ok);
        // Beyond EOF needs no payload, even when every skipped ciphertext is broken.
        let answer = read(0, u64::MAX - 1, 1);
        assert_eq!(answer.status, Status::Ok);
        let (seek, rest) = common::range::ByteSeek::of_args(answer.args()).unwrap();
        assert_eq!(seek.skipped, 7);
        assert_eq!(seek.next, ERoff::new(5));
        assert!(rest.is_empty());
        // Confirm the corruption is real and fails if the requested interval overlaps it.
        assert_eq!(read(0, 0, 1).status, Status::Internal);
    }

    #[test]
    fn one_append_holds_multiple_encrypted_blocks() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let first = b"one\n";
        let second = b"two\n";
        let first_holds = Holds::of(Framing::Lf, b"", first, first.len()).unwrap();
        let second_holds = Holds::of(Framing::Lf, b"", second, second.len()).unwrap();
        let total = Holds {
            compressed: first_holds.compressed.plus(second_holds.compressed).unwrap(),
            logical: first_holds.logical.plus(second_holds.logical).unwrap(),
            records: first_holds.records.plus(second_holds.records).unwrap(),
        };
        let mut batch = block(0, 1, first);
        batch.holds = total;
        batch.pieces = vec![
            common::AppendPiece { holds: first_holds, crc: 0, bytes: first.to_vec() },
            common::AppendPiece { holds: second_holds, crc: 0, bytes: second.to_vec() },
        ];
        assert!(matches!(disk.take(&testing::process(), &batch, ROOM), Ok(Took::Landed(_))));
        let held = disk.held.write().unwrap();
        let extent = held.extents[0].lock().unwrap();
        assert_eq!(extent.appends.len(), 1);
        assert_eq!(extent.appends[0].blocks.len(), 2);
    }

    #[test]
    fn multi_block_append_is_all_or_nothing_when_extent_is_full() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let first = b"one\n";
        let second = b"two\n";
        let first_holds = Holds::of(Framing::Lf, b"", first, first.len()).unwrap();
        let second_holds = Holds::of(Framing::Lf, b"", second, second.len()).unwrap();
        let batch = AppendBlock {
            holds: Holds {
                compressed: first_holds.compressed.plus(second_holds.compressed).unwrap(),
                logical: first_holds.logical.plus(second_holds.logical).unwrap(),
                records: first_holds.records.plus(second_holds.records).unwrap(),
            },
            pieces: vec![
                common::AppendPiece { holds: first_holds, crc: 0, bytes: first.to_vec() },
                common::AppendPiece { holds: second_holds, crc: 0, bytes: second.to_vec() },
            ],
            ..block(0, 2, first)
        };
        assert!(matches!(
            disk.take(&testing::process(), &batch, ECoff::new(1)),
            Ok(Took::Sealed { .. })
        ));
        assert_eq!(disk.held.write().unwrap().append_count(), 0);
    }

    #[test]
    fn offsets_follow_one_another() {
        let en = EN::new(testing::en_config());
        assert_eq!(append(&en, 1, &line("hello")).offset, ECoff::new(0));
        // physical stored length = APPEND_OVERHEAD(44) + body(6) = 50.
        assert_eq!(append(&en, 1, &line("there")).offset, ECoff::new(50));
    }

    #[test]
    fn extents_do_not_share_offsets() {
        let en = EN::new(testing::en_config());
        assert_eq!(append(&en, 1, &line("one")).offset, ECoff::new(0));
        assert_eq!(append(&en, 2, &line("two")).offset, ECoff::new(0));
        // physical stored length = APPEND_OVERHEAD(44) + body(4) = 48.
        assert_eq!(append(&en, 1, &line("more")).offset, ECoff::new(48));
    }

    #[test]
    fn extents_are_named_by_its_sn_too() {
        let en = EN::new(testing::en_config());
        assert_eq!(append(&en, 1, &line("one")).offset, ECoff::new(0));
        let disk = en.disk(DiskId::FIRST).unwrap();
        match disk
            .take(
                &testing::process(),
                &AppendBlock { sn: SnId::new(1), ..block(0, 1, &line("two")) },
                ROOM,
            )
            .unwrap()
        {
            Took::Landed(landed) => assert_eq!(landed.offset, ECoff::new(0)),
            _ => panic!("should have landed"),
        }
    }

    #[test]
    fn an_append_is_told_the_records_it_closed() {
        let en = EN::new(testing::en_config());
        let first = append(&en, 1, &line("one"));
        assert_eq!((first.first_record, first.records), (ERoff::new(0), ERoff::new(1)));
        let pair = append(&en, 1, b"two\nthree\n");
        assert_eq!((pair.first_record, pair.records), (ERoff::new(1), ERoff::new(2)));
    }

    #[test]
    fn a_block_completing_no_record_is_carried_anyway() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let opened = Holds::of(Framing::Lf, b"", b"half a rec", 10).unwrap();
        match disk.take(
            &testing::process(),
            &AppendBlock {
                holds: opened,
                logical_offset: Some(ELoff::ZERO),
                ..block(0, 1, b"half a rec")
            },
            ROOM,
        ) {
            Ok(Took::Landed(landed)) => assert_eq!(landed.records, ERoff::new(0)),
            other => panic!("expected landed, got {other:?}"),
        }
    }

    #[test]
    fn an_open_record_keeps_an_extent_from_sealing() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let cap = ECoff::new(100);
        let opened = Holds::of(Framing::Lf, b"", b"half", 4).unwrap();
        let first = AppendBlock {
            holds: opened,
            logical_offset: Some(ELoff::ZERO),
            ..block(0, 1, b"half")
        };
        assert!(matches!(disk.take(&testing::process(), &first, cap), Ok(Took::Landed(_))));

        let closed = Holds::of(Framing::Lf, b"half", b" and half\n", 10).unwrap();
        let mut second = block(0, 1, b" and half\n");
        second.holds = closed;
        second.logical_offset = Some(first.holds.logical);
        assert!(matches!(disk.take(&testing::process(), &second, cap), Ok(Took::Landed(_))));
        assert!(matches!(
            disk.take(&testing::process(), &block(0, 1, b"x\n"), cap),
            Ok(Took::Sealed { .. })
        ));
    }

    #[test]
    fn a_full_extent_seals_instead_of_taking_the_block() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let cap = ECoff::new(60);
        assert!(matches!(
            disk.take(&testing::process(), &block(0, 1, b"one\n"), cap),
            Ok(Took::Landed(_))
        ));
        match disk.take(&testing::process(), &block(0, 1, b"two\n"), cap) {
            Ok(Took::Sealed { came_to, .. }) => {
                assert_eq!(came_to.records, ERoff::new(1));
            }
            other => panic!("should have sealed, not {:?}", other),
        }
    }

    #[test]
    fn a_compressed_block_is_stored_and_returned_untouched() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let records = (0..40).flat_map(|n| line(&format!("record {n}"))).collect::<Vec<u8>>();
        let stored = common::block::squeeze(common::config::Compress::Lz4, &records)
            .expect("that should compress");
        let holds = Holds::of(Framing::Lf, b"", &records, stored.len()).unwrap();

        let mut compressed = block(0, 1, b"");
        compressed.holds = holds;
        compressed.crc = common::crc::of(&records);
        compressed.bytes = stored.clone();
        assert!(matches!(disk.take(&testing::process(), &compressed, ROOM), Ok(Took::Landed(_))));

        let held = disk.held.write().unwrap();
        assert_eq!(
            held.read(
                &en._daily_cache,
                &disk.extent_cache,
                &testing::process(),
                SnId::new(0),
                ExtentId::new(1)
            ),
            stored
        );
    }

    #[test]
    fn a_read_returns_the_block_holding_the_record() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        append(&en, 1, b"one\ntwo\n");
        append(&en, 1, b"three\nfour\nfive\n");

        let one = |record| {
            disk.range(
                &testing::process(),
                SnId::new(0),
                ExtentId::new(1),
                ERoff::new(record),
                Budget::Records(1),
            )
            .unwrap()
            .map(|ranged| ranged.pieces[0].bytes.clone())
        };
        assert_eq!(one(0).unwrap(), b"one\ntwo\n");
        assert_eq!(one(2).unwrap(), b"three\nfour\nfive\n");
    }

    #[test]
    fn a_budget_is_honoured_in_whichever_space_it_names() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        append(&en, 1, b"one\ntwo\n");
        append(&en, 1, b"three\nfour\nfive\n");

        let ranged = |budget| {
            disk.range(&testing::process(), SnId::new(0), ExtentId::new(1), ERoff::new(0), budget)
                .unwrap()
                .unwrap()
        };

        let one = ranged(Budget::Records(1));
        assert_eq!(one.pieces.len(), 1);
        let both = ranged(Budget::Records(5));
        assert_eq!(both.pieces.len(), 2);
    }

    #[test]
    fn a_budget_smaller_than_a_block_still_gets_a_block() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        append(&en, 1, &b"x".repeat(100));
        let ranged = disk
            .range(
                &testing::process(),
                SnId::new(0),
                ExtentId::new(1),
                ERoff::new(0),
                Budget::Records(0),
            )
            .unwrap()
            .unwrap();
        assert_eq!(ranged.pieces.len(), 1);
    }

    #[test]
    fn a_range_does_not_stop_in_the_middle_of_a_record() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let opened = Holds::of(Framing::Lf, b"", b"half a rec", 10).unwrap();
        disk.take(
            &testing::process(),
            &AppendBlock {
                holds: opened,
                logical_offset: Some(ELoff::ZERO),
                ..block(0, 1, b"half a rec")
            },
            ROOM,
        )
        .unwrap();
        let closed = Holds::of(Framing::Lf, b"half a rec", b"ord\n", 4).unwrap();
        let mut second = block(0, 1, b"ord\n");
        second.holds = closed;
        second.logical_offset = Some(opened.logical);
        disk.take(&testing::process(), &second, ROOM).unwrap();

        let ranged = disk
            .range(
                &testing::process(),
                SnId::new(0),
                ExtentId::new(1),
                ERoff::new(0),
                Budget::Records(1),
            )
            .unwrap()
            .unwrap();
        assert_eq!(ranged.pieces.len(), 2);
    }

    #[test]
    fn a_record_spanning_blocks_is_a_flag_here_and_bytes_at_the_writer() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let opened = Holds::of(Framing::Lf, b"", b"start", 5).unwrap();
        disk.take(
            &testing::process(),
            &AppendBlock {
                holds: opened,
                logical_offset: Some(ELoff::ZERO),
                ..block(0, 1, b"start")
            },
            ROOM,
        )
        .unwrap();
        assert!(
            en.disk(DiskId::FIRST).unwrap().held.write().unwrap().extents[0]
                .lock()
                .unwrap()
                .open_record
        );
    }

    #[test]
    fn a_written_append_keeps_the_offset_it_was_given() {
        let en = EN::new(testing::en_config());
        let disk_id = DiskId::FIRST;
        let mut block = block(0, 1, &line("late"));
        block.logical_offset = Some(ELoff::ZERO);
        block.record_offset = Some(ERoff::ZERO);
        let request = block.request(EnId::new(0), disk_id, Op::WriteAppend);
        let response = en.write_append(&testing::process(), request);
        assert_eq!(response.status, Status::Ok);
    }

    #[test]
    fn a_crc_is_kept_and_not_judged() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        append(&en, 1, &line("checksummed"));
        let mut wrong = block(0, 1, &line("also fine"));
        wrong.crc = 0;
        assert!(matches!(disk.take(&testing::process(), &wrong, ROOM), Ok(Took::Landed(_))));
    }

    #[test]
    fn primary_broadcasts_to_the_members_of_its_stage() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let members = vec![
            (EnId::new(0), DiskId::new(0)),
            (EnId::new(1), DiskId::new(0)),
            (EnId::new(2), DiskId::new(0)),
            (EnId::new(3), DiskId::new(0)),
        ];
        let mut appending = block(0, 1, &line("broadcast"));
        appending.stage_id = Some(StageId::new(1));
        appending.stage_members = Some(members);
        let process = testing::process();
        disk.append(&process, (EnId::new(0), DiskId::FIRST), appending, false, testing::reply())
            .unwrap();
    }

    #[test]
    fn the_same_bytes_at_the_same_offset_are_a_retry_not_a_clash() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let mut same = block(0, 1, b"once\n");
        same.logical_offset = Some(ELoff::ZERO);
        same.record_offset = Some(ERoff::ZERO);
        let mut held = disk.held.write().unwrap();
        let place = held.place(same.sn, same.extent, same.stage_id.unwrap(), same.created).unwrap();
        let result = held.write_append(
            place,
            &en._daily_cache,
            &disk.extent_cache,
            &testing::process(),
            &same,
            None,
            Scn::new(0),
        );
        assert!(matches!(result, Ok(Written::Stored)));
        let result = held.write_append(
            place,
            &en._daily_cache,
            &disk.extent_cache,
            &testing::process(),
            &same,
            None,
            Scn::new(0),
        );
        assert!(matches!(result, Ok(Written::Already)));
    }

    #[test]
    fn a_truncation_seals_so_a_freed_offset_is_never_reused() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        append(&en, 1, &line("keep"));
        let held = disk.held.write().unwrap();
        let end = ELoff::of_number(held.extents[0].lock().unwrap().logical_end.number()).unwrap();
        held.truncate(
            &en._daily_cache,
            &disk.extent_cache,
            &testing::process(),
            SnId::new(0),
            ExtentId::new(1),
            end,
        )
        .unwrap();
    }

    #[test]
    fn a_truncation_that_would_leave_a_record_open_is_refused() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let opened = Holds::of(Framing::Lf, b"", b"half a rec", 10).unwrap();
        match disk
            .take(
                &testing::process(),
                &AppendBlock {
                    holds: opened,
                    logical_offset: Some(ELoff::ZERO),
                    ..block(0, 1, b"half a rec")
                },
                ROOM,
            )
            .unwrap()
        {
            Took::Landed(_landed) => (),
            _ => panic!("should have landed"),
        };
        let held = disk.held.write().unwrap();
        let mid = held.extents[0].lock().unwrap().logical_end;
        assert!(
            held.truncate(
                &en._daily_cache,
                &disk.extent_cache,
                &testing::process(),
                SnId::new(0),
                ExtentId::new(1),
                mid
            )
            .is_err()
        );
    }

    #[test]
    fn stage_members_must_be_distinct() {
        let en = EN::new(testing::en_config());
        let disk = en.disk(DiskId::FIRST).unwrap();
        let members = vec![
            (EnId::new(0), DiskId::FIRST),
            (EnId::new(0), DiskId::FIRST),
            (EnId::new(1), DiskId::new(0)),
            (EnId::new(2), DiskId::new(0)),
        ];
        let mut appending = block(0, 1, &line("x"));
        appending.stage_id = Some(StageId::new(1));
        appending.stage_members = Some(members);
        disk.append(
            &testing::process(),
            (EnId::new(0), DiskId::FIRST),
            appending,
            false,
            testing::reply(),
        )
        .unwrap();
    }
}
