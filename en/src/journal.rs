//! Per-disk staging and metadata journal files.
//!
//! Each file is at most 4 GiB. Journal offsets are reserved before positional
//! writes are issued. Queued records are batched; stage and journal ranges are
//! written concurrently, then staging is synced before the journal.

use common::crypto;
use common::ids::{DiskId, EnId};
use common::scn::Scn;
use common::server::RequestTiming;
use common::time::TimeSec;
use common::{Error, Op, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

const JOURNAL_MAGIC: &[u8; 8] = b"DLAWENJ2";
const STAGE_MAGIC: &[u8; 8] = b"DLAWENS2";
const HEADER_LEN: usize = 56;
const HEADER: u64 = HEADER_LEN as u64;
pub(crate) const STAGE_PREFIX: usize = 20;
pub(crate) const STAGE_TAG: usize = 16;
const FILE_LIMIT: u64 = 1u64 << 32;
const CHECKPOINT_MIN_JOURNAL_BYTES: u64 = 1024 * 1024;
const CHECKPOINT_MAGIC: &[u8; 8] = b"DLAWENK1";
const CHECKPOINT_FIXED: u64 = 20;
const STAGE_SLOTS: usize = 16 * 1024;
const NO_STAGE_FILE: StageId = StageId(u16::MAX);

/// Per-disk capacity accounting. Staging and final extents share the configured
/// budget; journal and checkpoint files are deliberately excluded.
pub(crate) struct DiskSpace {
    capacity_bytes: u64,
    used_bytes: AtomicU64,
    staging_bytes: AtomicU64,
    final_extent_bytes: AtomicU64,
}

impl DiskSpace {
    pub(crate) fn new(capacity_bytes: u64) -> Arc<Self> {
        Arc::new(Self {
            capacity_bytes,
            used_bytes: AtomicU64::new(0),
            staging_bytes: AtomicU64::new(0),
            final_extent_bytes: AtomicU64::new(0),
        })
    }

    fn restore(&self, staging_bytes: u64, final_extent_bytes: u64) -> Result<()> {
        let used = staging_bytes
            .checked_add(final_extent_bytes)
            .ok_or_else(|| Error::new("EN disk usage overflow"))?;
        self.staging_bytes.store(staging_bytes, Ordering::Relaxed);
        self.final_extent_bytes.store(final_extent_bytes, Ordering::Relaxed);
        self.used_bytes.store(used, Ordering::Relaxed);
        Ok(())
    }

    fn reserve(&self, bytes: u64, category: &AtomicU64) -> Result<()> {
        let mut used = self.used_bytes.load(Ordering::Relaxed);
        loop {
            let next =
                used.checked_add(bytes).ok_or_else(|| Error::new("EN disk usage overflow"))?;
            match self.used_bytes.compare_exchange_weak(
                used,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    category.fetch_add(bytes, Ordering::Relaxed);
                    return Ok(());
                }
                Err(current) => used = current,
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn reserve_final_extent(&self, bytes: u64) -> Result<()> {
        self.reserve(bytes, &self.final_extent_bytes)
    }

    #[allow(dead_code)]
    pub(crate) fn release_staging(&self, bytes: u64) {
        let old = self.staging_bytes.fetch_sub(bytes, Ordering::Relaxed);
        assert!(old >= bytes, "released more EN staging bytes than were charged");
        let old = self.used_bytes.fetch_sub(bytes, Ordering::Relaxed);
        assert!(old >= bytes, "released more EN disk bytes than were charged");
    }

    #[allow(dead_code)]
    pub(crate) fn release_final_extent(&self, bytes: u64) {
        let old = self.final_extent_bytes.fetch_sub(bytes, Ordering::Relaxed);
        assert!(old >= bytes, "released more EN final-extent bytes than were charged");
        let old = self.used_bytes.fetch_sub(bytes, Ordering::Relaxed);
        assert!(old >= bytes, "released more EN disk bytes than were charged");
    }

    pub(crate) fn capacity_bytes(&self) -> u64 {
        self.capacity_bytes
    }

    pub(crate) fn used_bytes(&self) -> u64 {
        self.used_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn staging_bytes(&self) -> u64 {
        self.staging_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn final_extent_bytes(&self) -> u64 {
        self.final_extent_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn available_bytes(&self) -> u64 {
        self.capacity_bytes.saturating_sub(self.used_bytes.load(Ordering::Relaxed))
    }
}

pub(crate) type KeyLookup = Arc<dyn Fn(TimeSec) -> Result<[u8; 32]> + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub(crate) struct StageId(u16);

impl StageId {
    const FIRST: Self = Self(0);

    pub(crate) fn from_number(value: u16) -> Result<Self> {
        Self::new(value)
    }

    fn new(value: u16) -> Result<Self> {
        if usize::from(value) >= STAGE_SLOTS {
            return Err(Error::new("EN StageId exceeds the 16K slot table"));
        }
        Ok(Self(value))
    }

    pub(crate) const fn get(self) -> u16 {
        self.0
    }

    fn index(self) -> Result<usize> {
        if usize::from(self.0) >= STAGE_SLOTS {
            return Err(Error::new("invalid EN StageId"));
        }
        Ok(usize::from(self.0))
    }
}

struct PendingStageAppend {
    offset: u32,
    bytes: Vec<u8>,
}

struct StageFile {
    file: Arc<File>,
    created: TimeSec,
    /// Stage appends are queued per physical file, then combined into one
    /// contiguous write when the journal writer flushes its batch.
    pending: Mutex<Vec<PendingStageAppend>>,
}

type StageTable = Box<[Option<Arc<StageFile>>; STAGE_SLOTS]>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StageRef {
    pub file: StageId,
    pub offset: u32,
    pub len: u32,
}

pub(crate) struct StageData {
    pub timestamp: TimeSec,
    pub metadata: Vec<u8>,
    pub cipher: Vec<u8>,
    pub tag: [u8; STAGE_TAG],
}

#[derive(Debug, Clone)]
pub(crate) struct Record {
    pub scn: Scn,
    pub op: Op,
    pub stage: StageRef,
    pub stage_tag: [u8; 16],
    pub metadata: Vec<u8>,
    /// Durable journal frame number; shared by all records in the batch.
    pub frame: u64,
    pub written: bool,
    pub file: u32,
    /// End offset of the containing journal frame.
    pub end: u64,
}

/// Advisory per-extent marks carried by a later append or seal record.
/// `append_end` is present only for append records.
#[derive(Debug, Clone)]
pub(crate) struct RecoveryMark {
    pub extent: (u64, u32, u64),
    pub written: (u32, u32),
    pub append_end: Option<(u32, u32)>,
    pub stage_metadata: Option<Vec<u8>>,
}

pub(crate) type AsyncDone = Box<dyn FnOnce() + Send + 'static>;

type Done = Box<dyn FnOnce(Result<(Option<StageRef>, u64)>) -> Option<AsyncDone> + Send + 'static>;

const DURABLE_CALLBACK_WORKERS_MAX: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct JournalCursor {
    pub file: u32,
    pub end: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct Checkpoint {
    pub generation: u64,
    pub cursor: JournalCursor,
    pub frame: u64,
    pub max_scn: Option<Scn>,
    pub data: Arc<[u8]>,
    pub size: u64,
}

#[derive(Debug, Clone)]
struct CheckpointMeta {
    generation: u64,
    cursor: JournalCursor,
}

impl From<&Checkpoint> for CheckpointMeta {
    fn from(checkpoint: &Checkpoint) -> Self {
        Self { generation: checkpoint.generation, cursor: checkpoint.cursor }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct CheckpointBoundary {
    pub cursor: JournalCursor,
    pub frame: u64,
    bytes_since_previous: u64,
}

enum WriterMessage {
    Job(Request),
    Checkpoint(Sender<Result<CheckpointBoundary>>),
}

struct Request {
    scn: Scn,
    op: Op,
    metadata: Vec<u8>,
    stage_metadata: Vec<u8>,
    stage: Vec<u8>,
    stage_ref: Option<StageRef>,
    journal_frame: Option<u64>,
    timing: Option<RequestTiming>,
    done: Done,
}

impl Request {
    fn mark(&self, event: &'static str) {
        if let Some(timing) = &self.timing {
            timing.mark(event);
        }
    }
}

struct JournalEntry {
    scn: Scn,
    op: Op,
    stage: StageRef,
    stage_tag: [u8; 16],
    metadata: Vec<u8>,
}

struct WriteAt {
    file: Arc<File>,
    offset: u64,
    bytes: Vec<u8>,
}

struct BatchDone {
    seq: u64,
    jobs: Vec<Request>,
    stage_files: BTreeMap<StageId, Arc<File>>,
    journal_files: BTreeMap<u32, Arc<File>>,
    journal_bytes: u64,
    result: std::result::Result<(), String>,
}

/// A numbered collection of files, with the current append position.
struct FileSet {
    dir: PathBuf,
    stem: &'static str,
    suffix: &'static str,
    magic: &'static [u8; 8],
    /// Stage IDs are referenced by journal records; journal IDs come from names.
    id_header: bool,
    /// Stable identity for this disk's journal history, shared by every
    /// segment and retained in the segment headers across process restarts.
    history_nonce: [u8; 16],
    en: u64,
    disk: u16,
    files: Arc<RwLock<BTreeMap<u32, Arc<File>>>>,
    current_len: u64,
    max_len: u64,
}

/// Per-disk stage files occupy a fixed, persistent 16K-slot namespace.
/// StageId is the slot, not a position in a compacted list.
struct StageFiles {
    dir: PathBuf,
    en: u64,
    disk: u16,
    files: Arc<RwLock<StageTable>>,
    space: Arc<DiskSpace>,
    current: StageId,
    current_len: u64,
}

impl StageFiles {
    fn open(dir: &Path, en: u64, disk: u16, space: Arc<DiskSpace>) -> Result<(StageFiles, bool)> {
        let mut files: StageTable = Box::new(std::array::from_fn(|_| None));
        let mut current = None;
        let mut created = false;
        let mut staging_bytes = 0u64;
        for item in fs::read_dir(dir)? {
            let item = item?;
            let name = item.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(number) = name.strip_prefix("stage-").and_then(|n| n.strip_suffix(".bin"))
            else {
                continue;
            };
            let raw = number.parse::<u16>().map_err(|_| Error::new("invalid EN stage id"))?;
            let id = StageId::new(raw)?;
            let (file, stage_time, nonce) =
                open_file(&item.path(), STAGE_MAGIC, en, disk, u32::from(raw), true)?;
            if nonce != [0; 16] {
                return Err(Error::new("EN stage file has a journal history nonce"));
            }
            let len = file.metadata()?.len();
            if len > FILE_LIMIT {
                return Err(Error::new(format!(
                    "EN stage file {} exceeds 4 GiB",
                    item.path().display()
                )));
            }
            staging_bytes = staging_bytes
                .checked_add(len)
                .ok_or_else(|| Error::new("EN stage byte count overflow"))?;
            files[id.index()?] = Some(Arc::new(StageFile {
                file: Arc::new(file),
                created: stage_time,
                pending: Mutex::new(Vec::new()),
            }));
            if current.is_none_or(|old: StageId| id > old) {
                current = Some(id);
            }
        }

        // Final extent files are not implemented yet, so recovery currently
        // reconstructs their usage as zero and counts every stage file by size.
        space.restore(staging_bytes, 0)?;

        if current.is_none() {
            let id = StageId::FIRST;
            let stage_time = TimeSec::now();
            space.reserve(HEADER, &space.staging_bytes)?;
            let (file, new) = create_file(
                dir,
                "stage-",
                ".bin",
                STAGE_MAGIC,
                en,
                disk,
                u32::from(id.get()),
                true,
                stage_time,
                [0; 16],
            )?;
            files[id.index()?] = Some(Arc::new(StageFile {
                file: Arc::new(file),
                created: stage_time,
                pending: Mutex::new(Vec::new()),
            }));
            current = Some(id);
            created = new;
        }

        let current = current.expect("stage file created or found");
        let current_len = files[current.index()?]
            .as_ref()
            .expect("current stage file exists")
            .file
            .metadata()?
            .len();
        Ok((
            StageFiles {
                dir: dir.to_path_buf(),
                en,
                disk,
                files: Arc::new(RwLock::new(files)),
                space,
                current,
                current_len,
            },
            created,
        ))
    }

    fn reserve(
        &mut self,
        len: usize,
        key_lookup: &KeyLookup,
    ) -> Result<(StageId, u32, TimeSec, Arc<File>)> {
        let len = u64::try_from(len).map_err(|_| Error::new("EN stage write length overflow"))?;
        if len > FILE_LIMIT - HEADER {
            return Err(Error::new("one EN stage write exceeds the 4 GiB file limit"));
        }
        if self.current_len.checked_add(len).is_none_or(|end| end > FILE_LIMIT) {
            let stage_time = TimeSec::now();
            key_lookup(stage_time)?;
            self.new_file(stage_time)?;
        }
        self.space.reserve(len, &self.space.staging_bytes)?;
        let stage_file = self.get(self.current)?;
        let offset = u32::try_from(self.current_len)
            .map_err(|_| Error::new("EN stage offset exceeds u32"))?;
        self.current_len += len;
        Ok((self.current, offset, stage_file.created, Arc::clone(&stage_file.file)))
    }

    fn ensure_current_key(&mut self, key_lookup: &KeyLookup) -> Result<bool> {
        let current = self.get(self.current)?;
        if key_lookup(current.created).is_ok() {
            return Ok(false);
        }
        if current.file.metadata()?.len() != HEADER {
            return Err(Error::new(format!(
                "EN stage file {:?} has data but no key for its creation time {}",
                self.current,
                current.created.number()
            )));
        }

        let stage_time = TimeSec::now();
        key_lookup(stage_time)?;
        self.new_file(stage_time)?;
        Ok(true)
    }

    fn new_file(&mut self, stage_time: TimeSec) -> Result<()> {
        let next = usize::from(self.current.get()) + 1;
        if next == STAGE_SLOTS {
            return Err(Error::new("all 16K EN stage file slots are occupied"));
        }
        let id = StageId::new(next as u16)?;
        if self.files.read().expect("stage files")[next].is_some() {
            return Err(Error::new("next EN stage file slot is already occupied"));
        }
        self.space.reserve(HEADER, &self.space.staging_bytes)?;
        let (file, _) = create_file(
            &self.dir,
            "stage-",
            ".bin",
            STAGE_MAGIC,
            self.en,
            self.disk,
            u32::from(id.get()),
            true,
            stage_time,
            [0; 16],
        )?;
        self.files.write().expect("stage files")[id.index()?] = Some(Arc::new(StageFile {
            file: Arc::new(file),
            created: stage_time,
            pending: Mutex::new(Vec::new()),
        }));
        self.current = id;
        self.current_len = HEADER;
        Ok(())
    }

    fn get(&self, id: StageId) -> Result<Arc<StageFile>> {
        self.files
            .read()
            .expect("stage files")
            .get(id.index()?)
            .and_then(Option::as_ref)
            .cloned()
            .ok_or_else(|| Error::new(format!("missing EN stage file {id:?}")))
    }

    fn flush_appends(&self, appends: Vec<(StageId, u32, Vec<u8>)>) -> Result<Vec<WriteAt>> {
        let mut by_file = BTreeMap::<StageId, Vec<PendingStageAppend>>::new();
        for (id, offset, bytes) in appends {
            by_file.entry(id).or_default().push(PendingStageAppend { offset, bytes });
        }
        let mut writes = Vec::new();
        for (id, mut appends) in by_file {
            let file = self.get(id)?;
            let mut pending = file.pending.lock().expect("stage file appends");
            pending.append(&mut appends);
            if pending.is_empty() {
                continue;
            }
            let offset = pending[0].offset;
            let size = pending.iter().try_fold(0usize, |size, append| {
                size.checked_add(append.bytes.len())
                    .ok_or_else(|| Error::new("EN staged batch size overflow"))
            })?;
            let mut bytes = Vec::with_capacity(size);
            let mut next = u64::from(offset);
            for append in pending.drain(..) {
                if u64::from(append.offset) != next {
                    return Err(Error::new("non-contiguous EN stage file append batch"));
                }
                next = next
                    .checked_add(append.bytes.len() as u64)
                    .ok_or_else(|| Error::new("EN stage append offset overflow"))?;
                bytes.extend_from_slice(&append.bytes);
            }
            writes.push(WriteAt { file: Arc::clone(&file.file), offset: u64::from(offset), bytes });
        }
        Ok(writes)
    }

    fn sync(&self, id: StageId) -> Result<()> {
        self.get(id)?.file.sync_all()?;
        Ok(())
    }
}

impl FileSet {
    fn open(
        dir: &Path,
        stem: &'static str,
        suffix: &'static str,
        magic: &'static [u8; 8],
        en: u64,
        disk: u16,
        id_header: bool,
        max_len: u64,
    ) -> Result<(FileSet, bool)> {
        if max_len <= HEADER || max_len > FILE_LIMIT {
            return Err(Error::new("invalid configured EN journal file size"));
        }
        let mut names = Vec::new();
        for item in fs::read_dir(dir)? {
            let item = item?;
            let name = item.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(number) = name.strip_prefix(stem).and_then(|n| n.strip_suffix(suffix)) else {
                continue;
            };
            let id = number.parse::<u32>().map_err(|_| Error::new("invalid EN file number"))?;
            names.push((id, item.path()));
        }
        names.sort_by_key(|(id, _)| *id);
        // Journal files are retired from the oldest end, so their retained IDs
        // must form a contiguous suffix. Stage files can be retired independently:
        // their IDs are stable references from journal records and may have gaps.
        if stem == "journal-" {
            for pair in names.windows(2) {
                if pair[0].0.checked_add(1) != Some(pair[1].0) {
                    return Err(Error::new("gap in retained EN journal files"));
                }
            }
        }

        let mut files = BTreeMap::new();
        let mut created = false;
        let mut history_nonce = if id_header { [0; 16] } else { fresh_history_nonce()? };
        if names.is_empty() {
            let (file, new) = create_file(
                dir,
                stem,
                suffix,
                magic,
                en,
                disk,
                0,
                id_header,
                TimeSec::now(),
                history_nonce,
            )?;
            files.insert(0, Arc::new(file));
            created = new;
        } else {
            for (index, (id, path)) in names.iter().enumerate() {
                let (file, _, nonce) = open_file(path, magic, en, disk, *id, id_header)?;
                if index == 0 {
                    history_nonce = nonce;
                } else if nonce != history_nonce {
                    return Err(Error::new("EN journal segments have different history nonces"));
                }
                if file.metadata()?.len() > FILE_LIMIT {
                    return Err(Error::new(format!("EN {} file exceeds 4 GiB", path.display())));
                }
                files.insert(*id, Arc::new(file));
            }
        }
        let current_len = files.last_key_value().expect("at least one EN file").1.metadata()?.len();
        Ok((
            FileSet {
                dir: dir.to_path_buf(),
                stem,
                suffix,
                magic,
                id_header,
                en,
                disk,
                files: Arc::new(RwLock::new(files)),
                history_nonce,
                current_len,
                max_len,
            },
            created,
        ))
    }

    fn reserve(&mut self, len: usize) -> Result<(u32, u32, Arc<File>)> {
        let len = u64::try_from(len).map_err(|_| Error::new("EN write length overflow"))?;
        if len > self.max_len.saturating_sub(HEADER) {
            return Err(Error::new("one EN journal frame exceeds its configured file limit"));
        }
        if self.current_len.checked_add(len).is_none_or(|end| end > self.max_len) {
            let id = self
                .files
                .read()
                .expect("files")
                .last_key_value()
                .map_or(Some(0), |(&last, _)| last.checked_add(1))
                .ok_or_else(|| Error::new("EN file id overflow"))?;
            let (file, _) = create_file(
                &self.dir,
                self.stem,
                self.suffix,
                self.magic,
                self.en,
                self.disk,
                id,
                self.id_header,
                TimeSec::now(),
                self.history_nonce,
            )?;
            self.current_len = HEADER;
            self.files.write().expect("files").insert(id, Arc::new(file));
        }
        let files = self.files.read().expect("files");
        let (&id, file) = files.last_key_value().expect("at least one EN file");
        let file = Arc::clone(file);
        let offset = u32::try_from(self.current_len)
            .map_err(|_| Error::new("EN file offset exceeds u32"))?;
        self.current_len += len;
        drop(files);
        Ok((id, offset, file))
    }

    fn rotate(&mut self) -> Result<JournalCursor> {
        let files = self.files.read().expect("files");
        let (&old_id, _) =
            files.last_key_value().ok_or_else(|| Error::new("EN journal has no current file"))?;
        let cursor = JournalCursor { file: old_id, end: self.current_len };
        drop(files);
        let id = old_id.checked_add(1).ok_or_else(|| Error::new("EN journal file id overflow"))?;
        let (file, _) = create_file(
            &self.dir,
            self.stem,
            self.suffix,
            self.magic,
            self.en,
            self.disk,
            id,
            self.id_header,
            TimeSec::now(),
            self.history_nonce,
        )?;
        self.files.write().expect("files").insert(id, Arc::new(file));
        self.current_len = HEADER;
        Ok(cursor)
    }

    fn ensure_file_after(&mut self, id: u32) -> Result<()> {
        let last = self
            .files
            .read()
            .expect("files")
            .last_key_value()
            .map(|(&last, _)| last)
            .ok_or_else(|| Error::new("EN journal has no files"))?;
        if last > id {
            return Ok(());
        }
        let next = id.checked_add(1).ok_or_else(|| Error::new("EN journal file id overflow"))?;
        let (file, _) = create_file(
            &self.dir,
            self.stem,
            self.suffix,
            self.magic,
            self.en,
            self.disk,
            next,
            self.id_header,
            TimeSec::now(),
            self.history_nonce,
        )?;
        self.files.write().expect("files").insert(next, Arc::new(file));
        self.current_len = HEADER;
        Ok(())
    }

    fn get(&self, id: u32) -> Result<Arc<File>> {
        self.files
            .read()
            .expect("files")
            .get(&id)
            .cloned()
            .ok_or_else(|| Error::new(format!("missing EN {} file {id}", self.stem)))
    }

    fn len(&self) -> usize {
        self.files.read().expect("files").len()
    }

    fn bytes_after(&self, after_file: Option<u32>) -> Result<u64> {
        self.files
            .read()
            .expect("files")
            .iter()
            .filter(|(id, _)| after_file.is_none_or(|after| **id > after))
            .try_fold(0u64, |sum, (_, file)| {
                let payload = file.metadata()?.len().saturating_sub(HEADER);
                sum.checked_add(payload).ok_or_else(|| Error::new("EN journal byte count overflow"))
            })
    }
}

fn checkpoint_path(dir: &Path, generation: u64) -> PathBuf {
    dir.join(format!("checkpoint-{generation:08}.bin"))
}

fn read_checkpoint(path: &Path) -> Result<Checkpoint> {
    let bytes = fs::read(path)?;
    const PREFIX: usize = 12;
    if bytes.len() < PREFIX + 2 + 47 + CHECKPOINT_FIXED as usize || &bytes[..8] != CHECKPOINT_MAGIC
    {
        return Err(Error::new("truncated EN checkpoint"));
    }
    let op = |at: usize| -> Result<Op> {
        Op::from_code(u16::from_le_bytes(bytes[at..at + 2].try_into().unwrap()))
    };
    if op(8)? != Op::EnCkHeader || u16::from_le_bytes(bytes[10..12].try_into().unwrap()) != 2 {
        return Err(Error::new("unsupported EN checkpoint header"));
    }
    let end_at = bytes.len() - CHECKPOINT_FIXED as usize;
    if op(end_at)? != Op::CheckpointEnd
        || u64::from_le_bytes(bytes[end_at + 2..end_at + 10].try_into().unwrap())
            != bytes.len() as u64
    {
        return Err(Error::new("invalid EN checkpoint fixed footer"));
    }
    let footer_len =
        usize::try_from(u64::from_le_bytes(bytes[end_at + 10..end_at + 18].try_into().unwrap()))
            .map_err(|_| Error::new("EN checkpoint footer is too large"))?;
    if op(end_at + 18)? != Op::EnCkFooter || footer_len != 47 || footer_len > end_at {
        return Err(Error::new("invalid EN checkpoint footer length"));
    }
    let footer_at = end_at - footer_len;
    if op(footer_at)? != Op::EnCkFooter {
        return Err(Error::new("wrong EN checkpoint variable footer"));
    }
    let generation = u64::from_le_bytes(bytes[footer_at + 2..footer_at + 10].try_into().unwrap());
    let frame = u64::from_le_bytes(bytes[footer_at + 10..footer_at + 18].try_into().unwrap());
    let cursor = JournalCursor {
        file: u32::from_le_bytes(bytes[footer_at + 18..footer_at + 22].try_into().unwrap()),
        end: u64::from_le_bytes(bytes[footer_at + 22..footer_at + 30].try_into().unwrap()),
    };
    if cursor.end < HEADER || cursor.end > FILE_LIMIT {
        return Err(Error::new("invalid EN checkpoint journal position"));
    }
    let max_scn = match bytes[footer_at + 30] {
        0 => None,
        1 => Some(Scn::new(u64::from_le_bytes(
            bytes[footer_at + 31..footer_at + 39].try_into().unwrap(),
        ))),
        _ => return Err(Error::new("invalid EN checkpoint SCN flag")),
    };
    let checksum = u64::from_le_bytes(bytes[footer_at + 39..footer_at + 47].try_into().unwrap());
    if op(PREFIX)? != Op::EnCkState || common::crc::of(&bytes[..footer_at + 39]) != checksum {
        return Err(Error::new("invalid EN checkpoint checksum or footer"));
    }
    Ok(Checkpoint {
        generation,
        cursor,
        frame,
        max_scn,
        data: Arc::from(&bytes[PREFIX + 2..footer_at]),
        size: bytes.len() as u64,
    })
}

fn encode_checkpoint(
    generation: u64,
    cursor: JournalCursor,
    frame: u64,
    max_scn: Option<Scn>,
    data: &[u8],
) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(data.len().saturating_add(64));
    bytes.extend_from_slice(CHECKPOINT_MAGIC);
    bytes.extend_from_slice(&Op::EnCkHeader.code().to_le_bytes());
    bytes.extend_from_slice(&2u16.to_le_bytes());
    bytes.extend_from_slice(&Op::EnCkState.code().to_le_bytes());
    bytes.extend_from_slice(data);
    bytes.extend_from_slice(&Op::EnCkFooter.code().to_le_bytes());
    bytes.extend_from_slice(&generation.to_le_bytes());
    bytes.extend_from_slice(&frame.to_le_bytes());
    bytes.extend_from_slice(&cursor.file.to_le_bytes());
    bytes.extend_from_slice(&cursor.end.to_le_bytes());
    if let Some(scn) = max_scn {
        bytes.push(1);
        bytes.extend_from_slice(&scn.number().to_le_bytes());
    } else {
        bytes.push(0);
        bytes.extend_from_slice(&0u64.to_le_bytes());
    }
    let checksum = common::crc::of(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    let total_len = u64::try_from(bytes.len())
        .map_err(|_| Error::new("EN checkpoint length overflow"))?
        .checked_add(CHECKPOINT_FIXED)
        .ok_or_else(|| Error::new("EN checkpoint length overflow"))?;
    bytes.extend_from_slice(&Op::CheckpointEnd.code().to_le_bytes());
    bytes.extend_from_slice(&total_len.to_le_bytes());
    bytes.extend_from_slice(&47u64.to_le_bytes());
    bytes.extend_from_slice(&Op::EnCkFooter.code().to_le_bytes());
    Ok(bytes)
}

fn load_checkpoints(dir: &Path) -> Result<(Option<Checkpoint>, Vec<CheckpointMeta>, u64)> {
    let mut paths = Vec::new();
    for item in fs::read_dir(dir)? {
        let item = item?;
        let name = item.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(generation) =
            name.strip_prefix("checkpoint-").and_then(|value| value.strip_suffix(".bin"))
        else {
            continue;
        };
        let generation = generation
            .parse::<u64>()
            .map_err(|_| Error::new("invalid EN checkpoint generation"))?;
        paths.push((generation, item.path()));
    }
    paths.sort_by_key(|(generation, _)| *generation);
    let mut latest = None;
    let mut valid = Vec::new();
    let mut invalid = Vec::new();
    let mut next_generation = 0;
    for (generation, path) in paths {
        next_generation = next_generation.max(generation.saturating_add(1));
        match read_checkpoint(&path) {
            Ok(checkpoint) if checkpoint.generation == generation => {
                valid.push(CheckpointMeta::from(&checkpoint));
                latest = Some(checkpoint);
            }
            Ok(_) => invalid.push(path),
            Err(_) => invalid.push(path),
        }
    }
    if latest.is_none() && !invalid.is_empty() {
        return Err(Error::new("no valid EN checkpoint remains"));
    }
    Ok((latest, valid, next_generation))
}

/// Open the per-disk files and replay journal metadata. Staged appends past the
/// latest recorded local written mark are authenticated and synced on recovery.
pub(crate) struct DiskFiles {
    stage: Arc<RwLock<StageTable>>,
    journal: Arc<RwLock<BTreeMap<u32, Arc<File>>>>,
    dir: PathBuf,
    en: EnId,
    disk: DiskId,
    history_nonce: [u8; 16],
    fresh_history: bool,
    tx: Sender<WriterMessage>,
    checkpoint_signal: Sender<()>,
    progress: Arc<SyncProgress>,
    checkpoint_rx: Mutex<Option<Receiver<()>>>,
    checkpoint_data: Mutex<CheckpointData>,
    retention: usize,
}

struct CheckpointData {
    latest: Option<Checkpoint>,
    next_generation: u64,
    valid: Vec<CheckpointMeta>,
}

impl DiskFiles {
    pub(crate) fn open(
        dir: &Path,
        en: EnId,
        disk: DiskId,
        space: Arc<DiskSpace>,
        key_lookup: KeyLookup,
        max_journal_bytes: u64,
        retention: usize,
        callback_batch_size: usize,
        recovery_mark: impl Fn(&Record) -> Result<Option<RecoveryMark>>,
    ) -> Result<(Arc<DiskFiles>, Option<Checkpoint>, Vec<Record>)> {
        let en_number = en.get();
        let disk_number = disk.get();
        fs::create_dir_all(dir)?;
        let (mut stage, mut stage_new) = StageFiles::open(dir, en_number, disk_number, space)?;
        stage_new |= stage.ensure_current_key(&key_lookup)?;
        let (latest, valid_checkpoints, next_generation) = load_checkpoints(dir)?;
        let (mut journal, journal_new) = FileSet::open(
            dir,
            "journal-",
            ".log",
            JOURNAL_MAGIC,
            en_number,
            disk_number,
            false,
            max_journal_bytes,
        )?;
        if stage_new || journal_new {
            File::open(dir)?.sync_all()?;
        }

        let mut records = Vec::new();
        let mut expected_frame = latest
            .as_ref()
            .map_or(Some(1), |checkpoint| checkpoint.frame.checked_add(1))
            .ok_or_else(|| Error::new("EN journal frame sequence overflow"))?;
        let journal_count = journal.len();
        let journal_ids = journal.files.read().expect("files").keys().copied().collect::<Vec<_>>();
        if let Some(checkpoint) = &latest {
            if !journal_ids.iter().any(|id| *id > checkpoint.cursor.file) {
                journal.ensure_file_after(checkpoint.cursor.file)?;
            }
        }
        for (index, id) in journal_ids.iter().enumerate() {
            if latest.as_ref().is_some_and(|checkpoint| *id <= checkpoint.cursor.file) {
                continue;
            }
            let file = journal.get(*id)?;
            let is_last = index + 1 == journal_count;
            let (mut found, end) = read_journal(&file, *id, is_last, &mut expected_frame)?;
            if end != file.metadata()?.len() {
                file.set_len(end)?;
                file.sync_all()?;
            }
            records.append(&mut found);
        }
        if let Some((_, last)) = journal.files.read().expect("files").last_key_value() {
            journal.current_len = last.metadata()?.len();
        }
        let mut written_marks = HashMap::new();
        for record in &records {
            if let Some(mark) = recovery_mark(record)? {
                written_marks
                    .entry(mark.extent)
                    .and_modify(|old: &mut (u32, u32)| *old = (*old).max(mark.written))
                    .or_insert(mark.written);
            }
        }
        let mut stage_files_to_sync = BTreeSet::new();
        let mut journal_files_to_sync = BTreeSet::new();
        for record in &mut records {
            let recovery =
                if record.op == Op::EnJAppend {
                    Some(recovery_mark(record)?.ok_or_else(|| {
                        Error::new("EN append journal record has no recovery mark")
                    })?)
                } else {
                    None
                };
            // The last journaled written mark for this extent lets recovery
            // trust its earlier staged appends. Anything beyond that prefix
            // must be read and authenticated from the stage file.
            if let Some(mark) = &recovery {
                let written = written_marks.get(&mark.extent).copied().unwrap_or_default();
                if mark.append_end.is_some_and(|end| end <= written) {
                    record.written = true;
                    continue;
                }
            }
            journal_files_to_sync.insert(record.file);
            if record.stage.len == 0 {
                if record.op == Op::EnJAppend {
                    return Err(Error::new("EN append journal record has no stage range"));
                }
                continue;
            }
            if record.op == Op::EnJAppend && record.stage.len < (STAGE_PREFIX + STAGE_TAG) as u32 {
                return Err(Error::new("EN append stage range lacks its header or tag"));
            }
            if record.stage.file == NO_STAGE_FILE {
                return Err(Error::new("EN journal stage reference has no file"));
            }
            let stage_file = stage.get(record.stage.file)?;
            let end = u64::from(record.stage.offset) + u64::from(record.stage.len);
            if end > stage_file.file.metadata()?.len() {
                return Err(Error::new("EN journal refers past a stage file"));
            }
            stage_files_to_sync.insert(record.stage.file);
            if record.op == Op::EnJAppend {
                let stage_data = read_stage_frame(&stage_file.file, record.stage)?;
                let stage_metadata = recovery
                    .and_then(|mark| mark.stage_metadata)
                    .ok_or_else(|| Error::new("EN append has no stage metadata"))?;
                if stage_data.metadata != stage_metadata
                    || stage_data.tag != record.stage_tag
                    || stage_data.timestamp != record.scn.time_sec()
                {
                    return Err(Error::new("EN stage header disagrees with its journal record"));
                }
                let daily = key_lookup(stage_file.created)?;
                let (key, nonce) = crypto::derive_stage_secrets(
                    &daily,
                    stage_file.created,
                    en,
                    disk,
                    record.stage.file.get(),
                    record.stage.offset,
                );
                let aad = stage_aad(stage_data.timestamp, &stage_data.metadata);
                crypto::decrypt_block(&key, &nonce, &aad, &stage_data.cipher, &stage_data.tag)?;
            }
        }
        if !stage_files_to_sync.is_empty() || !journal_files_to_sync.is_empty() {
            for id in stage_files_to_sync {
                stage.sync(id)?;
            }
            let journal_files = journal.files.read().expect("journal files");
            for id in journal_files_to_sync {
                journal_files.get(&id).expect("journal record file exists").sync_all()?;
            }
            drop(journal_files);
            for record in &mut records {
                record.written = true;
            }
        }

        let stage_files = Arc::clone(&stage.files);
        let bytes_since_checkpoint =
            journal.bytes_after(latest.as_ref().map(|cp| cp.cursor.file))?;
        let previous_checkpoint_size = latest.as_ref().map_or(0, |cp| cp.size);
        let next_frame = expected_frame;
        let progress = Arc::new(SyncProgress::new(
            bytes_since_checkpoint,
            previous_checkpoint_size,
            next_frame,
        ));
        let journal_files = Arc::clone(&journal.files);
        let history_nonce = journal.history_nonce;
        let (tx, checkpoint_signal, checkpoint_rx) = start_writer(
            stage,
            journal,
            Arc::clone(&key_lookup),
            en,
            disk,
            next_frame,
            Arc::clone(&progress),
            callback_batch_size,
        )?;
        let storage = Arc::new(DiskFiles {
            stage: stage_files,
            journal: journal_files,
            dir: dir.to_path_buf(),
            en,
            disk,
            history_nonce,
            fresh_history: journal_new,
            tx,
            checkpoint_signal,
            progress,
            checkpoint_rx: Mutex::new(Some(checkpoint_rx)),
            checkpoint_data: Mutex::new(CheckpointData {
                latest: latest.clone(),
                next_generation,
                valid: valid_checkpoints,
            }),
            retention,
        });
        storage.enforce_retention()?;
        Ok((storage, latest, records))
    }

    pub(crate) fn submit(
        &self,
        scn: Scn,
        op: Op,
        metadata: Vec<u8>,
        stage_metadata: Vec<u8>,
        stage: Vec<u8>,
        timing: Option<RequestTiming>,
        done: impl FnOnce(Result<(Option<StageRef>, u64)>) -> Option<AsyncDone> + Send + 'static,
    ) -> Result<()> {
        let request = Request {
            scn,
            op,
            metadata,
            stage_metadata,
            stage,
            stage_ref: None,
            journal_frame: None,
            timing: timing.clone(),
            done: Box::new(done),
        };
        if let Some(timing) = &timing {
            timing.mark("journal-submit");
        }
        match self.tx.send(WriterMessage::Job(request)) {
            Ok(()) => Ok(()),
            Err(error) => {
                if let WriterMessage::Job(request) = error.0 {
                    if let Some(callback) =
                        (request.done)(Err(Error::new("EN journal writer stopped")))
                    {
                        callback();
                    }
                }
                Err(Error::new("EN journal writer stopped"))
            }
        }
    }

    pub(crate) fn latest_checkpoint(&self) -> Option<Checkpoint> {
        self.checkpoint_data.lock().expect("EN checkpoint data").latest.clone()
    }

    pub(crate) fn take_checkpoint_receiver(&self) -> Receiver<()> {
        self.checkpoint_rx
            .lock()
            .expect("EN checkpoint receiver")
            .take()
            .expect("checkpoint receiver taken once")
    }

    pub(crate) fn request_checkpoint_if_due(&self) {
        if self.progress.mark_checkpoint_due() {
            let _ = self.checkpoint_signal.send(());
        }
    }

    pub(crate) fn io_unavailable(&self) -> bool {
        self.progress.io_unavailable()
    }

    pub(crate) fn checkpoint_failed(&self) {
        self.progress.checkpoint_failed();
    }

    pub(crate) fn rotate_for_checkpoint(&self) -> Result<CheckpointBoundary> {
        let (reply, response) = mpsc::channel();
        self.tx
            .send(WriterMessage::Checkpoint(reply))
            .map_err(|_| Error::new("EN journal writer stopped before checkpoint rotation"))?;
        response
            .recv()
            .map_err(|_| Error::new("EN journal writer stopped during checkpoint rotation"))?
    }

    pub(crate) fn records_since_checkpoint(&self, through: JournalCursor) -> Result<Vec<Record>> {
        let previous = self.latest_checkpoint();
        let after = previous.as_ref().map(|checkpoint| checkpoint.cursor.file);
        let mut expected_frame = previous
            .as_ref()
            .map_or(Some(1), |checkpoint| checkpoint.frame.checked_add(1))
            .ok_or_else(|| Error::new("EN journal frame sequence overflow"))?;
        let ids = self.journal.read().expect("journal files").keys().copied().collect::<Vec<_>>();
        let mut records = Vec::new();
        for id in ids {
            if after.is_some_and(|after| id <= after) || id > through.file {
                continue;
            }
            let file = self
                .journal
                .read()
                .expect("journal files")
                .get(&id)
                .cloned()
                .ok_or_else(|| Error::new("EN journal disappeared during checkpoint"))?;
            let (mut found, _) = read_journal(&file, id, false, &mut expected_frame)?;
            found.retain(|record| {
                record.file < through.file
                    || (record.file == through.file && record.end <= through.end)
            });
            for record in &mut found {
                record.written = true;
            }
            records.append(&mut found);
        }
        Ok(records)
    }

    pub(crate) fn publish_checkpoint(
        &self,
        boundary: CheckpointBoundary,
        max_scn: Option<Scn>,
        data: Vec<u8>,
    ) -> Result<Checkpoint> {
        let mut checkpoints = self.checkpoint_data.lock().expect("EN checkpoint data");
        let generation = checkpoints.next_generation;
        let encoded =
            encode_checkpoint(generation, boundary.cursor, boundary.frame, max_scn, &data)?;
        let size = u64::try_from(encoded.len())
            .map_err(|_| Error::new("EN checkpoint length overflow"))?;
        let path = checkpoint_path(&self.dir, generation);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let temp =
            self.dir.join(format!(".checkpoint-{}-{generation}-{stamp}.tmp", std::process::id()));
        let result = (|| -> Result<()> {
            use std::os::unix::fs::OpenOptionsExt;
            let mut file =
                OpenOptions::new().write(true).create_new(true).mode(0o600).open(&temp)?;
            use std::io::Write;
            file.write_all(&encoded)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temp, &path)?;
            File::open(&self.dir)?.sync_all()?;
            Ok(())
        })();
        match result {
            Ok(()) => {}
            Err(error) => {
                let _ = fs::remove_file(&temp);
                return Err(error);
            }
        }
        let checkpoint = Checkpoint {
            generation,
            cursor: boundary.cursor,
            frame: boundary.frame,
            max_scn,
            data: Arc::from(data),
            size,
        };
        checkpoints.next_generation = generation.saturating_add(1);
        checkpoints.valid.push(CheckpointMeta::from(&checkpoint));
        checkpoints.valid.sort_by_key(|item| item.generation);
        while checkpoints.valid.len() > self.retention {
            let old = checkpoints.valid.remove(0);
            fs::remove_file(checkpoint_path(&self.dir, old.generation))?;
        }
        checkpoints.latest = Some(checkpoint.clone());
        let oldest_journal = checkpoints
            .valid
            .first()
            .map(|item| item.cursor.file)
            .ok_or_else(|| Error::new("EN checkpoint retention removed every checkpoint"))?;
        let mut journal_files = self.journal.write().expect("journal files");
        let expired = journal_files.range(..=oldest_journal).map(|(&id, _)| id).collect::<Vec<_>>();
        for id in expired {
            journal_files.remove(&id);
            fs::remove_file(self.dir.join(segment_name("journal-", id, ".log")))?;
        }
        drop(journal_files);
        File::open(&self.dir)?.sync_all()?;
        if self.progress.checkpoint_finished(boundary.bytes_since_previous, checkpoint.size) {
            let _ = self.checkpoint_signal.send(());
        }
        Ok(checkpoint)
    }

    fn enforce_retention(&self) -> Result<()> {
        let mut checkpoints = self.checkpoint_data.lock().expect("EN checkpoint data");
        while checkpoints.valid.len() > self.retention {
            let old = checkpoints.valid.remove(0);
            fs::remove_file(checkpoint_path(&self.dir, old.generation))?;
        }
        if let Some(oldest) = checkpoints.valid.first() {
            let mut journal_files = self.journal.write().expect("journal files");
            let expired =
                journal_files.range(..=oldest.cursor.file).map(|(&id, _)| id).collect::<Vec<_>>();
            for id in expired {
                journal_files.remove(&id);
                fs::remove_file(self.dir.join(segment_name("journal-", id, ".log")))?;
            }
            drop(journal_files);
            File::open(&self.dir)?.sync_all()?;
        }
        Ok(())
    }

    pub(crate) fn read_stage(&self, loc: StageRef) -> Result<StageData> {
        if loc.file == NO_STAGE_FILE || loc.len == 0 {
            return Err(Error::new("invalid EN stage reference"));
        }
        // Stage IDs index a fixed slot table and never shift when another slot
        // is retired or reused.
        let file = self
            .stage
            .read()
            .expect("stage files")
            .get(loc.file.index()?)
            .and_then(Option::as_ref)
            .map(|stage| Arc::clone(&stage.file))
            .ok_or_else(|| Error::new(format!("missing EN stage file {:?}", loc.file)))?;
        read_stage_frame(&file, loc)
    }

    pub(crate) fn stage_time(&self, id: StageId) -> Result<TimeSec> {
        self.stage
            .read()
            .expect("stage files")
            .get(id.index()?)
            .and_then(Option::as_ref)
            .map(|stage| stage.created)
            .ok_or_else(|| Error::new(format!("missing EN stage file {id:?}")))
    }

    pub(crate) const fn en_id(&self) -> EnId {
        self.en
    }

    pub(crate) const fn disk_id(&self) -> DiskId {
        self.disk
    }

    pub(crate) fn history_nonce(&self) -> [u8; 16] {
        self.history_nonce
    }

    pub(crate) fn fresh_history(&self) -> bool {
        self.fresh_history
    }
}

fn start_writer(
    stage: StageFiles,
    journal: FileSet,
    key_lookup: KeyLookup,
    en: EnId,
    disk: DiskId,
    next_frame: u64,
    progress: Arc<SyncProgress>,
    callback_batch_size: usize,
) -> Result<(Sender<WriterMessage>, Sender<()>, Receiver<()>)> {
    let (tx, rx) = mpsc::channel::<WriterMessage>();
    let (done_tx, done_rx) = mpsc::channel::<BatchDone>();
    let (checkpoint_signal, checkpoint_rx) = mpsc::channel();
    let callback_workers = std::thread::available_parallelism()
        .map_or(1, |count| count.get())
        .min(DURABLE_CALLBACK_WORKERS_MAX);
    let (callback_tx, callback_rx) = mpsc::sync_channel::<Vec<AsyncDone>>(callback_workers * 2);
    let callback_rx = Arc::new(Mutex::new(callback_rx));
    let mut callback_threads = Vec::with_capacity(callback_workers);
    for worker in 0..callback_workers {
        let rx = Arc::clone(&callback_rx);
        callback_threads.push(
            std::thread::Builder::new().name(format!("en-journal-callback-{worker}")).spawn(
                move || loop {
                    let callbacks = {
                        let rx = rx.lock().expect("EN callback worker queue");
                        match rx.recv() {
                            Ok(callbacks) => callbacks,
                            Err(_) => break,
                        }
                    };
                    for callback in callbacks {
                        callback();
                    }
                },
            )?,
        );
    }
    let stage_sync = Arc::clone(&stage.files);
    let journal_sync = Arc::clone(&journal.files);
    let sync_progress = Arc::clone(&progress);
    let sync_checkpoint_signal = checkpoint_signal.clone();
    std::thread::Builder::new().name("en-journal-sync".into()).spawn(move || {
        sync_loop(
            done_rx,
            stage_sync,
            journal_sync,
            next_frame,
            sync_progress,
            sync_checkpoint_signal,
            callback_tx,
            callback_threads,
            callback_batch_size,
        );
    })?;
    std::thread::Builder::new().name("en-journal-write".into()).spawn(move || {
        write_loop(rx, done_tx, stage, journal, key_lookup, en, disk, next_frame, progress);
    })?;
    Ok((tx, checkpoint_signal, checkpoint_rx))
}

/// Tracks the locally synced write prefix for checkpoint scheduling.
struct SyncProgress {
    state: Mutex<ProgressState>,
    changed: Condvar,
}

struct ProgressState {
    completed: u64,
    error: Option<String>,
    bytes_since_checkpoint: u64,
    previous_checkpoint_size: u64,
    checkpoint_active: bool,
    /// Write-dispatch times for batches not yet covered by a successful
    /// sync_all. The first remaining sequence is the earliest unsynced write.
    pending_io: BTreeMap<u64, Instant>,
}

impl SyncProgress {
    fn new(bytes_since_checkpoint: u64, previous_checkpoint_size: u64, next_frame: u64) -> Self {
        Self {
            state: Mutex::new(ProgressState {
                completed: next_frame,
                error: None,
                bytes_since_checkpoint,
                previous_checkpoint_size,
                checkpoint_active: false,
                pending_io: BTreeMap::new(),
            }),
            changed: Condvar::new(),
        }
    }

    fn wait_for(&self, sequence: u64) -> Result<()> {
        let mut state = self.state.lock().expect("journal sync progress");
        while state.completed < sequence && state.error.is_none() {
            state = self.changed.wait(state).expect("journal sync progress");
        }
        if let Some(error) = &state.error {
            return Err(Error::new(error.clone()));
        }
        Ok(())
    }

    fn start_io(&self, sequence: u64) {
        self.state
            .lock()
            .expect("journal sync progress")
            .pending_io
            .insert(sequence, Instant::now());
    }

    fn io_unavailable(&self) -> bool {
        let state = self.state.lock().expect("journal sync progress");
        let timeout = Duration::from_secs(common::EN_JOURNAL_IO_TIMEOUT_SECS);
        state.error.is_some()
            || state.pending_io.values().any(|started| started.elapsed() >= timeout)
    }

    fn complete_through(
        &self,
        sequence: u64,
        error: Option<String>,
        journal_bytes: u64,
    ) -> (bool, usize, usize) {
        let mut state = self.state.lock().expect("journal sync progress");
        let pending_io_count = state.pending_io.len();
        let completed_io: Vec<_> =
            state.pending_io.range(..sequence).map(|(&seq, &started)| (seq, started)).collect();
        let completed_io_count = completed_io.len();
        // Retire only the contiguous prefix whose write_all_at calls had
        // completed before this sync_all began. A write can have been
        // dispatched earlier and still be unfinished at that boundary; those
        // batches remain pending, with the earliest one becoming the next
        // sync's starting boundary.
        for (seq, _) in completed_io {
            state.pending_io.remove(&seq);
        }
        state.completed = sequence;
        if let Some(error) = error {
            if state.error.is_none() {
                state.error = Some(error);
            }
        } else {
            state.bytes_since_checkpoint =
                state.bytes_since_checkpoint.saturating_add(journal_bytes);
        }
        let due = state.error.is_none()
            && !state.checkpoint_active
            && state.bytes_since_checkpoint
                >= CHECKPOINT_MIN_JOURNAL_BYTES.max(state.previous_checkpoint_size);
        if due {
            state.checkpoint_active = true;
        }
        self.changed.notify_all();
        (due, pending_io_count, completed_io_count)
    }

    fn mark_checkpoint_due(&self) -> bool {
        let mut state = self.state.lock().expect("journal sync progress");
        if state.error.is_some()
            || state.checkpoint_active
            || state.bytes_since_checkpoint
                < CHECKPOINT_MIN_JOURNAL_BYTES.max(state.previous_checkpoint_size)
        {
            return false;
        }
        state.checkpoint_active = true;
        true
    }

    fn checkpoint_cut_bytes(&self) -> u64 {
        self.state.lock().expect("journal sync progress").bytes_since_checkpoint
    }

    fn checkpoint_finished(&self, cut_bytes: u64, checkpoint_size: u64) -> bool {
        let mut state = self.state.lock().expect("journal sync progress");
        state.bytes_since_checkpoint = state.bytes_since_checkpoint.saturating_sub(cut_bytes);
        state.previous_checkpoint_size = checkpoint_size;
        let due = state.bytes_since_checkpoint
            >= CHECKPOINT_MIN_JOURNAL_BYTES.max(state.previous_checkpoint_size);
        state.checkpoint_active = due;
        self.changed.notify_all();
        due
    }

    fn checkpoint_failed(&self) {
        self.state.lock().expect("journal sync progress").checkpoint_active = false;
    }
}

fn write_loop(
    rx: Receiver<WriterMessage>,
    done: Sender<BatchDone>,
    mut stage: StageFiles,
    mut journal: FileSet,
    key_lookup: KeyLookup,
    en: EnId,
    disk: DiskId,
    mut seq: u64,
    progress: Arc<SyncProgress>,
) {
    let mut pending = None;
    loop {
        let message = match pending.take() {
            Some(message) => message,
            None => match rx.recv() {
                Ok(message) => message,
                Err(_) => break,
            },
        };
        let first = match message {
            WriterMessage::Job(job) => job,
            WriterMessage::Checkpoint(reply) => {
                let result = progress.wait_for(seq).and_then(|_| {
                    let cursor = journal.rotate()?;
                    Ok(CheckpointBoundary {
                        cursor,
                        frame: seq.saturating_sub(1),
                        bytes_since_previous: progress.checkpoint_cut_bytes(),
                    })
                });
                let _ = reply.send(result);
                continue;
            }
        };
        first.mark("writer-dequeued");
        let mut jobs = vec![first];
        // Let this disk's writer collect arrivals for a millisecond before
        // building both the staging write and its journal frame.
        let batch_deadline = Instant::now() + Duration::from_millis(1);
        loop {
            let remaining = batch_deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match rx.recv_timeout(remaining) {
                Ok(WriterMessage::Job(job)) => {
                    job.mark("writer-dequeued");
                    jobs.push(job);
                }
                Ok(message @ WriterMessage::Checkpoint(_)) => {
                    pending = Some(message);
                    break;
                }
                Err(mpsc::RecvTimeoutError::Timeout | mpsc::RecvTimeoutError::Disconnected) => {
                    break;
                }
            }
        }
        if pending.is_none() {
            while let Ok(message) = rx.try_recv() {
                match message {
                    WriterMessage::Job(job) => {
                        job.mark("writer-dequeued");
                        jobs.push(job);
                    }
                    message @ WriterMessage::Checkpoint(_) => {
                        pending = Some(message);
                        break;
                    }
                }
            }
        }
        for job in &jobs {
            job.mark("batch-ready");
        }
        let mut stage_appends = Vec::<(StageId, u32, Vec<u8>)>::new();
        let mut stage_writes = Vec::<WriteAt>::new();
        let mut journal_writes = BTreeMap::<u32, WriteAt>::new();
        let mut stage_files = BTreeMap::new();
        let mut journal_files = BTreeMap::new();
        let mut journal_bytes = 0;
        let mut entries = Vec::with_capacity(jobs.len());
        let batch_seq = seq;
        let mut build_error = match seq.checked_add(1) {
            Some(next) => {
                seq = next;
                None
            }
            None => Some("EN journal frame sequence overflow".to_owned()),
        };

        for job in &mut jobs {
            if build_error.is_some() {
                break;
            }
            let mut stage_tag = [0; 16];
            let stage_loc = if job.stage.is_empty() && job.op != Op::EnJAppend {
                // Empty metadata-only records do not pin an arbitrary stage file.
                StageRef { file: NO_STAGE_FILE, offset: 0, len: 0 }
            } else {
                let timestamp = job.scn.time_sec();
                let Some(frame_len) = STAGE_PREFIX
                    .checked_add(job.stage_metadata.len())
                    .and_then(|len| len.checked_add(job.stage.len()))
                    .and_then(|len| len.checked_add(STAGE_TAG))
                else {
                    build_error = Some("stage append frame length overflow".into());
                    break;
                };
                let len = match u32::try_from(frame_len) {
                    Ok(len) => len,
                    Err(_) => {
                        build_error = Some("stage append exceeds u32".into());
                        break;
                    }
                };
                match stage.reserve(frame_len, &key_lookup) {
                    Ok((id, offset, stage_time, file)) => {
                        let daily = match key_lookup(stage_time) {
                            Ok(key) => key,
                            Err(error) => {
                                build_error = Some(error.to_string());
                                break;
                            }
                        };
                        let (key, nonce) = crypto::derive_stage_secrets(
                            &daily,
                            stage_time,
                            en,
                            disk,
                            id.get(),
                            offset,
                        );
                        let aad = stage_aad(timestamp, &job.stage_metadata);
                        let (cipher, tag) = crypto::encrypt_block(&key, &nonce, &aad, &job.stage);
                        let frame =
                            match encode_stage_frame(timestamp, &job.stage_metadata, &cipher, &tag)
                            {
                                Ok(frame) => frame,
                                Err(error) => {
                                    build_error = Some(error.to_string());
                                    break;
                                }
                            };
                        stage_appends.push((id, offset, frame));
                        stage_files.insert(id, file);
                        stage_tag = tag;
                        StageRef { file: id, offset, len }
                    }
                    Err(error) => {
                        build_error = Some(error.to_string());
                        break;
                    }
                }
            };
            job.stage_ref = (stage_loc.file != NO_STAGE_FILE).then_some(stage_loc);
            entries.push(JournalEntry {
                scn: job.scn,
                op: job.op,
                stage: stage_loc,
                stage_tag,
                metadata: job.metadata.clone(),
            });
        }

        if build_error.is_none() {
            match encode_frame(batch_seq, &entries) {
                Ok(frame) => match journal.reserve(frame.len()) {
                    Ok((id, offset, file)) => {
                        journal_bytes = frame.len() as u64;
                        if let Err(error) =
                            add_write(&mut journal_writes, id, offset, &file, &frame)
                        {
                            build_error = Some(error.to_string());
                        } else {
                            for job in &mut jobs {
                                job.journal_frame = Some(batch_seq);
                            }
                            journal_files.insert(id, file);
                        }
                    }
                    Err(error) => build_error = Some(error.to_string()),
                },
                Err(error) => build_error = Some(error.to_string()),
            }
        }

        if build_error.is_none() {
            match stage.flush_appends(stage_appends) {
                Ok(writes) => stage_writes = writes,
                Err(error) => build_error = Some(error.to_string()),
            }
        }

        if let Some(error) = build_error {
            if let Some(WriterMessage::Checkpoint(reply)) = pending.take() {
                let _ = reply.send(Err(Error::new(format!("EN journal writer stopped: {error}"))));
            }
            let batch = BatchDone {
                seq: batch_seq,
                jobs,
                stage_files,
                journal_files,
                journal_bytes,
                result: Err(error.clone()),
            };
            if let Err(batch) = done.send(batch) {
                for job in batch.0.jobs {
                    if let Some(callback) =
                        (job.done)(Err(Error::new("EN journal sync worker stopped")))
                    {
                        callback();
                    }
                }
            }
            while let Ok(message) = rx.recv() {
                match message {
                    WriterMessage::Job(job) => {
                        if let Some(callback) = (job.done)(Err(Error::new(format!(
                            "EN journal writer stopped: {error}"
                        )))) {
                            callback();
                        }
                    }
                    WriterMessage::Checkpoint(reply) => {
                        let _ = reply
                            .send(Err(Error::new(format!("EN journal writer stopped: {error}"))));
                    }
                }
            }
            break;
        }
        for job in &jobs {
            job.mark("batch-built");
        }
        let stage_count = stage_writes.len();
        let mut writes = stage_writes;
        writes.extend(journal_writes.into_values());
        let timings = jobs.iter().filter_map(|job| job.timing.clone()).collect::<Vec<_>>();
        progress.start_io(batch_seq);
        let batch_done = done.clone();
        std::thread::spawn(move || {
            let result = std::thread::scope(|scope| {
                for timing in &timings {
                    timing.mark("stage-write-start");
                    timing.mark("journal-write-start");
                }
                let handles = writes
                    .iter()
                    .enumerate()
                    .map(|(index, write)| {
                        scope.spawn(move || {
                            let result =
                                write_all_at(&write.file, &write.bytes, u64::from(write.offset));
                            (index, result, Instant::now())
                        })
                    })
                    .collect::<Vec<_>>();
                let mut stage_finished = None;
                let mut journal_finished = None;
                let mut first_error = None;
                for handle in handles {
                    match handle.join() {
                        Ok((index, result, finished)) => {
                            let latest = if index < stage_count {
                                &mut stage_finished
                            } else {
                                &mut journal_finished
                            };
                            if latest.is_none_or(|at| at < finished) {
                                *latest = Some(finished);
                            }
                            if let Err(error) = result
                                && first_error.is_none()
                            {
                                first_error = Some(error);
                            }
                        }
                        Err(_) if first_error.is_none() => {
                            first_error = Some(io::Error::other("EN file writer panicked"));
                        }
                        Err(_) => {}
                    }
                }
                let now = Instant::now();
                for timing in &timings {
                    timing.mark_at("stage-write-finished", stage_finished.unwrap_or(now));
                    timing.mark_at("journal-write-finished", journal_finished.unwrap_or(now));
                }
                first_error.map_or(Ok(()), Err)
            })
            .map_err(|error| error.to_string());
            let _ = batch_done.send(BatchDone {
                seq: batch_seq,
                jobs,
                stage_files,
                journal_files,
                journal_bytes,
                result,
            });
        });
    }
}

fn add_write<K: Ord>(
    groups: &mut BTreeMap<K, WriteAt>,
    id: K,
    offset: u32,
    file: &Arc<File>,
    bytes: &[u8],
) -> Result<()> {
    if let Some(group) = groups.get_mut(&id) {
        if group.offset as usize + group.bytes.len() != offset as usize {
            return Err(Error::new("non-contiguous EN batch file ranges"));
        }
        group.bytes.extend_from_slice(bytes);
    } else {
        groups.insert(
            id,
            WriteAt { file: Arc::clone(file), offset: u64::from(offset), bytes: bytes.to_vec() },
        );
    }
    Ok(())
}

fn sync_loop(
    rx: Receiver<BatchDone>,
    stage: Arc<RwLock<StageTable>>,
    journal: Arc<RwLock<BTreeMap<u32, Arc<File>>>>,
    mut next: u64,
    progress: Arc<SyncProgress>,
    checkpoint_signal: Sender<()>,
    callback_tx: mpsc::SyncSender<Vec<AsyncDone>>,
    callback_threads: Vec<std::thread::JoinHandle<()>>,
    callback_batch_size: usize,
) {
    let mut ready = BTreeMap::new();
    let mut failed: Option<String> = None;
    while let Ok(batch) = rx.recv() {
        for job in &batch.jobs {
            job.mark("sync-worker-received");
        }
        ready.insert(batch.seq, batch);
        while let Ok(batch) = rx.try_recv() {
            for job in &batch.jobs {
                job.mark("sync-worker-received");
            }
            ready.insert(batch.seq, batch);
        }
        let mut batches = Vec::new();
        while let Some(batch) = ready.remove(&next) {
            batches.push(batch);
            next = next.wrapping_add(1);
        }
        if batches.is_empty() {
            continue;
        }
        let batch_count = batches.len();

        let mut stage_ids = BTreeSet::<StageId>::new();
        let mut journal_ids = BTreeSet::new();
        let mut journal_bytes = 0u64;
        let mut jobs = Vec::new();
        let mut write_error = failed.clone();
        for batch in batches {
            if write_error.is_none() {
                write_error = batch.result.err();
            }
            stage_ids.extend(batch.stage_files.keys().copied());
            journal_ids.extend(batch.journal_files.keys().copied());
            journal_bytes = journal_bytes.saturating_add(batch.journal_bytes);
            jobs.extend(batch.jobs);
        }
        let timings = jobs.iter().filter_map(|job| job.timing.clone()).collect::<Vec<_>>();
        for timing in &timings {
            timing.mark("sync-work-ready");
            timing.mark_value("sync-batches", batch_count);
            timing.mark_value("sync-jobs", jobs.len());
        }
        let result = if let Some(error) = write_error {
            failed = Some(error.clone());
            Err(Error::new(format!("EN journal write failed: {error}")))
        } else {
            let sync = (|| -> io::Result<()> {
                for timing in &timings {
                    timing.mark("sync-start");
                    timing.mark("stage-sync-start");
                }
                let stage_files = stage.read().expect("stage files");
                for id in stage_ids {
                    stage_files
                        .get(id.index().map_err(|error| io::Error::other(error.to_string()))?)
                        .and_then(Option::as_ref)
                        .ok_or_else(|| io::Error::other("missing stage segment"))?
                        .file
                        .sync_all()?;
                }
                for timing in &timings {
                    timing.mark("stage-sync-finished");
                    timing.mark("journal-sync-start");
                }
                let journal_files = journal.read().expect("journal files");
                for id in journal_ids {
                    journal_files
                        .get(&id)
                        .ok_or_else(|| io::Error::other("missing journal segment"))?
                        .sync_all()?;
                }
                for timing in &timings {
                    timing.mark("journal-sync-finished");
                }
                Ok(())
            })();
            match sync {
                Ok(()) => Ok(()),
                Err(error) => {
                    let message = format!("EN durable sync failed: {error}");
                    failed = Some(message.clone());
                    Err(Error::new(message))
                }
            }
        };
        for timing in &timings {
            timing.mark("sync-result-ready");
            timing.mark("sync-progress-start");
        }
        let (checkpoint_due, pending_io_count, completed_io_count) = progress.complete_through(
            next,
            result.as_ref().err().map(|error| error.to_string()),
            journal_bytes,
        );
        for timing in &timings {
            timing.mark_value("sync-pending-io", pending_io_count);
            timing.mark_value("sync-retired-io", completed_io_count);
            timing.mark("sync-progress-finished");
        }
        if checkpoint_due {
            for timing in &timings {
                timing.mark("checkpoint-signal-start");
            }
            let _ = checkpoint_signal.send(());
            for timing in &timings {
                timing.mark("checkpoint-signal-sent");
            }
        }
        for timing in &timings {
            timing.mark("callbacks-ready");
        }
        let mut callbacks = Vec::with_capacity(callback_batch_size);
        for job in jobs {
            let timing = job.timing.clone();
            job.mark("durable-callback");
            let response = result
                .as_ref()
                .map(|_| {
                    (
                        job.stage_ref,
                        job.journal_frame.expect("durable journal job has a frame number"),
                    )
                })
                .map_err(|error| Error::new(error.to_string()));
            if let Some(callback) = (job.done)(response) {
                if let Some(timing) = &timing {
                    timing.mark("callback-dispatched");
                }
                callbacks.push(callback);
                if callbacks.len() == callback_batch_size {
                    send_async_callbacks(
                        &callback_tx,
                        std::mem::replace(&mut callbacks, Vec::with_capacity(callback_batch_size)),
                    );
                }
            }
        }
        send_async_callbacks(&callback_tx, callbacks);
    }
    drop(callback_tx);
    for worker in callback_threads {
        let _ = worker.join();
    }
}

fn send_async_callbacks(tx: &mpsc::SyncSender<Vec<AsyncDone>>, callbacks: Vec<AsyncDone>) {
    if let Err(error) = tx.send(callbacks) {
        for callback in error.0 {
            callback();
        }
    }
}

fn segment_name(stem: &str, id: u32, suffix: &str) -> String {
    format!("{stem}{id:08}{suffix}")
}

fn make_header(
    magic: &[u8; 8],
    en: u64,
    disk: u16,
    id: u32,
    created: TimeSec,
    history_nonce: [u8; 16],
) -> [u8; HEADER_LEN] {
    let mut header = [0; HEADER_LEN];
    header[..8].copy_from_slice(magic);
    header[8..16].copy_from_slice(&en.to_le_bytes());
    header[16..18].copy_from_slice(&disk.to_le_bytes());
    header[18..20].copy_from_slice(&1u16.to_le_bytes());
    header[20..24].copy_from_slice(&id.to_le_bytes());
    header[24..32].copy_from_slice(&created.number().to_le_bytes());
    header[32..48].copy_from_slice(&history_nonce);
    let crc = common::crc::of(&header[..48]);
    header[48..56].copy_from_slice(&crc.to_le_bytes());
    header
}

fn create_file(
    dir: &Path,
    stem: &str,
    suffix: &str,
    magic: &[u8; 8],
    en: u64,
    disk: u16,
    id: u32,
    id_header: bool,
    created: TimeSec,
    history_nonce: [u8; 16],
) -> Result<(File, bool)> {
    use std::os::unix::fs::OpenOptionsExt;
    let path = dir.join(segment_name(stem, id, suffix));
    let file = OpenOptions::new().read(true).write(true).create_new(true).mode(0o600).open(path)?;
    write_all_at(
        &file,
        &make_header(magic, en, disk, if id_header { id } else { 0 }, created, history_nonce),
        0,
    )?;
    file.sync_all()?;
    File::open(dir)?.sync_all()?;
    Ok((file, true))
}

fn open_file(
    path: &Path,
    magic: &[u8; 8],
    en: u64,
    disk: u16,
    id: u32,
    id_header: bool,
) -> Result<(File, TimeSec, [u8; 16])> {
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut header = [0; HEADER_LEN];
    read_exact_at(&file, &mut header, 0)?;
    let expected_id = if id_header { id } else { 0 };
    let created = TimeSec::new(u64::from_le_bytes(header[24..32].try_into().unwrap()));
    if &header[..8] != magic
        || u64::from_le_bytes(header[8..16].try_into().unwrap()) != en
        || u16::from_le_bytes(header[16..18].try_into().unwrap()) != disk
        || u16::from_le_bytes(header[18..20].try_into().unwrap()) != 1
        || u32::from_le_bytes(header[20..24].try_into().unwrap()) != expected_id
        || common::crc::of(&header[..48]) != u64::from_le_bytes(header[48..56].try_into().unwrap())
    {
        return Err(Error::new(format!("EN file identity mismatch: {}", path.display())));
    }
    Ok((file, created, header[32..48].try_into().unwrap()))
}

fn fresh_history_nonce() -> Result<[u8; 16]> {
    let mut nonce = [0; 16];
    loop {
        File::open("/dev/urandom")?.read_exact(&mut nonce)?;
        if nonce != [0; 16] {
            return Ok(nonce);
        }
    }
}

fn encode_frame(frame: u64, entries: &[JournalEntry]) -> Result<Vec<u8>> {
    let count =
        u32::try_from(entries.len()).map_err(|_| Error::new("too many EN journal entries"))?;
    let mut body = Vec::new();
    body.extend_from_slice(&count.to_le_bytes());
    body.extend_from_slice(&frame.to_le_bytes());
    for entry in entries {
        let metadata_len = u32::try_from(entry.metadata.len())
            .map_err(|_| Error::new("EN journal metadata exceeds 4 GiB"))?;
        body.extend_from_slice(&entry.scn.number().to_le_bytes());
        body.extend_from_slice(&entry.op.code().to_le_bytes());
        body.extend_from_slice(&entry.stage.file.get().to_le_bytes());
        body.extend_from_slice(&entry.stage.offset.to_le_bytes());
        body.extend_from_slice(&entry.stage.len.to_le_bytes());
        body.extend_from_slice(&entry.stage_tag);
        body.extend_from_slice(&metadata_len.to_le_bytes());
        body.extend_from_slice(&entry.metadata);
    }
    body.extend_from_slice(&common::crc::of(&body).to_le_bytes());
    let body_len = body.len();
    let length =
        u32::try_from(body_len).map_err(|_| Error::new("EN journal record exceeds 4 GiB"))?;
    let mut frame = Vec::with_capacity(8 + body.len());
    frame.extend_from_slice(&length.to_le_bytes());
    frame.extend_from_slice(&(!length).to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

fn read_journal(
    file: &File,
    id: u32,
    last_file: bool,
    expected_frame: &mut u64,
) -> Result<(Vec<Record>, u64)> {
    let file_len = file.metadata()?.len();
    let mut at = HEADER;
    let mut records = Vec::new();
    while at < file_len {
        let mut prefix = [0; 8];
        if read_exact_at(file, &mut prefix, at).is_err() {
            if last_file {
                break;
            }
            return Err(Error::new("truncated EN journal segment"));
        }
        let len = u32::from_le_bytes(prefix[..4].try_into().unwrap());
        let inverse = u32::from_le_bytes(prefix[4..].try_into().unwrap());
        if inverse != !len {
            if last_file && file_len - at <= 8 {
                break;
            }
            return Err(Error::new("invalid EN journal frame length"));
        }
        let end = at
            .checked_add(8 + u64::from(len))
            .ok_or_else(|| Error::new("EN journal length overflow"))?;
        if len < 60 || end > file_len {
            if last_file {
                break;
            }
            return Err(Error::new("truncated EN journal frame"));
        }
        let mut body = vec![0; len as usize];
        read_exact_at(file, &mut body, at + 8)?;
        let payload_end = body.len() - 8;
        let stored = u64::from_le_bytes(body[payload_end..].try_into().unwrap());
        if common::crc::of(&body[..payload_end]) != stored {
            if last_file && end == file_len {
                break;
            }
            return Err(Error::new("corrupt EN journal checksum"));
        }
        if payload_end < 4 {
            return Err(Error::new("truncated EN journal frame count"));
        }
        let count = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
        if count == 0 {
            return Err(Error::new("empty EN journal frame"));
        }
        let frame = u64::from_le_bytes(body[4..12].try_into().unwrap());
        if frame != *expected_frame {
            return Err(Error::new("EN journal frame sequence is discontinuous"));
        }
        let mut pos = 12usize;
        for _ in 0..count {
            let header_end = pos
                .checked_add(40)
                .ok_or_else(|| Error::new("EN journal record offset overflow"))?;
            if header_end > payload_end {
                return Err(Error::new("truncated EN journal record header"));
            }
            let metadata_len =
                u32::from_le_bytes(body[pos + 36..pos + 40].try_into().unwrap()) as usize;
            let metadata_end = header_end
                .checked_add(metadata_len)
                .ok_or_else(|| Error::new("EN journal metadata length overflow"))?;
            if metadata_end > payload_end {
                return Err(Error::new("truncated EN journal metadata"));
            }
            let stage_raw = u16::from_le_bytes(body[pos + 10..pos + 12].try_into().unwrap());
            let stage_file =
                if stage_raw == u16::MAX { NO_STAGE_FILE } else { StageId::new(stage_raw)? };
            records.push(Record {
                scn: Scn::new(u64::from_le_bytes(body[pos..pos + 8].try_into().unwrap())),
                op: Op::from_code(u16::from_le_bytes(body[pos + 8..pos + 10].try_into().unwrap()))?,
                stage: StageRef {
                    file: stage_file,
                    offset: u32::from_le_bytes(body[pos + 12..pos + 16].try_into().unwrap()),
                    len: u32::from_le_bytes(body[pos + 16..pos + 20].try_into().unwrap()),
                },
                stage_tag: body[pos + 20..pos + 36].try_into().unwrap(),
                metadata: body[header_end..metadata_end].to_vec(),
                frame,
                written: false,
                file: id,
                end,
            });
            pos = metadata_end;
        }
        if pos != payload_end {
            return Err(Error::new("trailing bytes in EN journal frame"));
        }
        *expected_frame = expected_frame
            .checked_add(1)
            .ok_or_else(|| Error::new("EN journal frame sequence overflow"))?;
        at = end;
    }
    Ok((records, at))
}

pub(crate) fn stage_aad(timestamp: TimeSec, metadata: &[u8]) -> Vec<u8> {
    let mut aad = Vec::with_capacity(8 + metadata.len());
    aad.extend_from_slice(&timestamp.number().to_le_bytes());
    aad.extend_from_slice(metadata);
    aad
}

fn encode_stage_frame(
    timestamp: TimeSec,
    metadata: &[u8],
    cipher: &[u8],
    tag: &[u8; STAGE_TAG],
) -> Result<Vec<u8>> {
    let metadata_len =
        u32::try_from(metadata.len()).map_err(|_| Error::new("EN stage metadata exceeds u32"))?;
    let rest_len = 8usize
        .checked_add(4)
        .and_then(|len| len.checked_add(metadata.len()))
        .and_then(|len| len.checked_add(cipher.len()))
        .and_then(|len| len.checked_add(STAGE_TAG))
        .ok_or_else(|| Error::new("EN stage frame length overflow"))?;
    let frame_len =
        u32::try_from(rest_len).map_err(|_| Error::new("EN stage frame exceeds u32"))?;
    let mut frame = Vec::with_capacity(8 + rest_len);
    frame.extend_from_slice(&frame_len.to_le_bytes());
    frame.extend_from_slice(&(!frame_len).to_le_bytes());
    frame.extend_from_slice(&timestamp.number().to_le_bytes());
    frame.extend_from_slice(&metadata_len.to_le_bytes());
    frame.extend_from_slice(metadata);
    frame.extend_from_slice(cipher);
    frame.extend_from_slice(tag);
    Ok(frame)
}

fn read_stage_frame(file: &File, loc: StageRef) -> Result<StageData> {
    if loc.len < (STAGE_PREFIX + STAGE_TAG) as u32 {
        return Err(Error::new("truncated EN stage frame"));
    }
    let mut prefix = [0; STAGE_PREFIX];
    read_exact_at(file, &mut prefix, u64::from(loc.offset))?;
    let frame_len = u32::from_le_bytes(prefix[..4].try_into().unwrap());
    let inverse = u32::from_le_bytes(prefix[4..8].try_into().unwrap());
    if inverse != !frame_len || u64::from(frame_len) + 8 != u64::from(loc.len) {
        return Err(Error::new("invalid EN stage frame length"));
    }
    let timestamp = TimeSec::new(u64::from_le_bytes(prefix[8..16].try_into().unwrap()));
    let metadata_len = u32::from_le_bytes(prefix[16..20].try_into().unwrap()) as usize;
    let metadata_end = STAGE_PREFIX
        .checked_add(metadata_len)
        .ok_or_else(|| Error::new("EN stage metadata length overflow"))?;
    let tag_start = (loc.len as usize)
        .checked_sub(STAGE_TAG)
        .ok_or_else(|| Error::new("truncated EN stage tag"))?;
    if metadata_end > tag_start {
        return Err(Error::new("EN stage metadata extends past its frame"));
    }
    let mut metadata = vec![0; metadata_len];
    read_exact_at(file, &mut metadata, u64::from(loc.offset) + STAGE_PREFIX as u64)?;
    let mut cipher = vec![0; tag_start - metadata_end];
    read_exact_at(file, &mut cipher, u64::from(loc.offset) + metadata_end as u64)?;
    let mut tag = [0; STAGE_TAG];
    read_exact_at(file, &mut tag, u64::from(loc.offset) + tag_start as u64)?;
    Ok(StageData { timestamp, metadata, cipher, tag })
}

fn write_all_at(file: &File, mut bytes: &[u8], mut at: u64) -> io::Result<()> {
    while !bytes.is_empty() {
        let n = file.write_at(bytes, at)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "EN positional write"));
        }
        at += n as u64;
        bytes = &bytes[n..];
    }
    Ok(())
}

fn read_exact_at(file: &File, mut bytes: &mut [u8], mut at: u64) -> io::Result<()> {
    while !bytes.is_empty() {
        let n = file.read_at(bytes, at)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EN positional read"));
        }
        at += n as u64;
        bytes = &mut bytes[n..];
    }
    Ok(())
}
