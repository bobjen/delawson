//! Per-disk EN checkpoint state.
use super::*;

const VERSION: u16 = 7;

pub(super) fn decode(
    data: &[u8],
    frame: u64,
    disk_id: DiskId,
    extent_store: Option<Arc<ExtentStore>>,
    stage: Option<Arc<journal::DiskFiles>>,
    journal_tree_pool: Option<Arc<common::btree::JournalExtentTreePool>>,
) -> Result<Extents> {
    let mut input = ReadCheckpoint { bytes: data, at: 0 };
    if input.u16()? != VERSION {
        return Err(Error::new("unsupported EN checkpoint state version"));
    }
    let extent_count = input.count("EN checkpoint extents")?;
    let mut extents = Extents::with_indexes(journal_tree_pool, disk_id, extent_store);
    extents.stage = stage;
    let mut saved_slots: HashMap<InstanceId, InstanceId> = HashMap::with_capacity(extent_count);
    for _ in 0..extent_count {
        input.op(Op::EnCkExtent)?;
        let saved_slot = InstanceId::new(input.u32()?);
        if DiskId::new(input.u16()?) != disk_id {
            return Err(Error::new("EN checkpoint extent names a different disk"));
        }
        let state = input.extent_state()?;
        let written = input.mark()?;
        let durable = input.mark()?;
        let marks = Marks { written, durable };
        let place = if saved_slot.is_none() {
            extents.restore_tombstone(state, marks)?
        } else {
            let place = extents.apply_state(state)?;
            extents.extents[place].lock().expect("extent").marks = marks;
            place
        };
        if place + 1 != extents.extents.len() {
            return Err(Error::new("duplicate extent in EN checkpoint"));
        }
        match (saved_slot.is_none(), &extents.extents[place]) {
            (true, ExtentCell::Retired(_)) => {}
            (false, ExtentCell::Live(handle)) => {
                let current_slot = handle.index;
                if saved_slots.insert(saved_slot, current_slot).is_some() {
                    return Err(Error::new("duplicate extent slot in EN checkpoint"));
                }
            }
            _ => return Err(Error::new("EN checkpoint slot does not match extent state")),
        }
    }

    let stage_count = input.count("EN checkpoint stages")?;
    for _ in 0..stage_count {
        input.op(Op::EnCkStage)?;
        let stage = input.stage_membership()?;
        extents.restore_stage_membership(stage)?;
    }

    let stage_file_count = input.count("EN checkpoint stage files")?;
    for _ in 0..stage_file_count {
        input.op(Op::EnCkStageFile)?;
        let file = journal::StageId::from_number(input.u16()?)?;
        let append_count = input.count("EN checkpoint stage-file appends")?;
        let mut appends = Vec::with_capacity(append_count);
        for _ in 0..append_count {
            appends.push(StageAppend {
                offset: input.u32()?,
                len: input.u32()?,
                extent: (
                    SnId::new(input.u64()?),
                    ExtentId::new(input.u32()?),
                    TimeSec::new(input.u64()?),
                ),
                logical: ELoff::new(input.u32()?),
                first_record: ERoff::new(input.u32()?),
            });
        }
        extents.restore_stage_file_metadata(file, appends)?;
    }

    let append_count = input.count("EN checkpoint appends")?;
    for _ in 0..append_count {
        input.op(Op::EnCkAppend)?;
        let saved_slot = InstanceId::new(input.u32()?);
        let current_slot = saved_slots
            .get(&saved_slot)
            .copied()
            .ok_or_else(|| Error::new("EN checkpoint append references an unknown extent slot"))?;
        let place = extents
            .extent_store
            .as_ref()
            .ok_or_else(|| Error::new("EN extent store is unavailable"))?
            .local_place(current_slot);
        let offset = ECoff::new(input.u32()?);
        let logical = ELoff::new(input.u32()?);
        let first_record = ERoff::new(input.u32()?);
        let scn = input.option_u64()?.map(Scn::new);
        let stage_ref = input.stage_ref()?;
        let holds = input.holds()?;
        let written = input.flag()?;
        let quorum = input.flag()?;
        let block_count = input.count("EN checkpoint append blocks")?;
        let mut blocks = Vec::with_capacity(block_count);
        for _ in 0..block_count {
            let logical = ELoff::new(input.u32()?);
            let first_record = ERoff::new(input.u32()?);
            let holds = input.holds()?;
            let crc = input.u64()?;
            let framing = Framing::of_wire(input.u8()?, input.u32()?)?;
            let sealed = input.vec()?;
            let block_stage = input.stage_ref()?;
            let stage_tag = input.take(16)?.try_into().unwrap();
            let stage_ad = if input.flag()? { Some(Arc::<[u8]>::from(input.vec()?)) } else { None };
            let stage_timestamp = input.option_u64()?.map(TimeSec::new);
            let stage_part = if input.flag()? { Some((input.u32()?, input.u32()?)) } else { None };
            blocks.push(Encrypted {
                logical,
                first_record,
                holds,
                crc,
                framing,
                sealed,
                stage: block_stage,
                stage_tag,
                stage_ad,
                stage_timestamp,
                stage_part,
            });
        }
        let append = Append {
            offset,
            logical,
            first_record,
            scn,
            stage: stage_ref,
            holds,
            written,
            quorum,
            blocks,
        };
        if let Some(stage_ref) = append.stage {
            let extent_name = {
                let extent = extents.extents[place].lock().expect("extent");
                (extent.sn_id, extent.id, extent.created)
            };
            if !extents.stage_append_matches(stage_ref, extent_name, logical, first_record) {
                return Err(Error::new(
                    "EN checkpoint append is missing from its stage-file metadata",
                ));
            }
            if let Some(scn) = append.scn {
                extents.index_append_scn(place, scn, first_record)?;
            }
        }
        extents.push_append(place, append);
    }
    input.done()?;

    for cell in &extents.extents {
        if let ExtentCell::Live(handle) = cell {
            let extent = handle.lock().expect("extent");
            extents.batch_index.lock().expect("EN warm-sync index").set(
                extent.sn_id,
                extent.id,
                frame,
            );
        }
    }
    extents.batch_index.lock().expect("EN warm-sync index").set_checkpoint_frame(frame);
    Ok(extents)
}

pub(super) fn encode(extents: &Extents) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    put_count(&mut bytes, extents.extents.len(), "EN checkpoint extents")?;
    for cell in &extents.extents {
        bytes.extend_from_slice(&Op::EnCkExtent.code().to_le_bytes());
        let (saved_slot, state, marks) = match cell {
            ExtentCell::Live(handle) => {
                let extent = handle.lock().expect("extent");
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
                    retain_until: extents
                        .extras
                        .lock()
                        .expect("extent extras")
                        .get(&key)
                        .map_or(TimeSec::EPOCH, |extra| extra.retain_until),
                };
                (handle.index, state, extent.marks)
            }
            ExtentCell::Retired(retired) => (InstanceId::NONE, retired.state, retired.marks),
        };
        put_u32(&mut bytes, saved_slot.get());
        bytes.extend_from_slice(&extents.disk_id.get().to_le_bytes());
        put_extent_state(&mut bytes, state);
        put_mark(&mut bytes, marks.written);
        put_mark(&mut bytes, marks.durable);
    }

    let stage_rosters = extents.stage_rosters.read().expect("stage rosters");
    let mut stages: Vec<_> = stage_rosters.values().copied().collect();
    stages.sort_unstable_by_key(|stage| (stage.sn, stage.id));
    put_count(&mut bytes, stages.len(), "EN checkpoint stages")?;
    for stage in stages {
        bytes.extend_from_slice(&Op::EnCkStage.code().to_le_bytes());
        put_stage_membership(&mut bytes, stage);
    }

    let stage_files = extents.stage_files.lock().expect("stage-file metadata");
    let stage_file_count = stage_files.iter().filter(|file| file.is_some()).count();
    put_count(&mut bytes, stage_file_count, "EN checkpoint stage files")?;
    for (index, file) in stage_files.iter().enumerate() {
        let Some(file) = file else { continue };
        bytes.extend_from_slice(&Op::EnCkStageFile.code().to_le_bytes());
        let id = u16::try_from(index).map_err(|_| Error::new("EN stage-file id exceeds u16"))?;
        bytes.extend_from_slice(&id.to_le_bytes());
        put_count(&mut bytes, file.appends.len(), "EN checkpoint stage-file appends")?;
        for append in &file.appends {
            put_u32(&mut bytes, append.offset);
            put_u32(&mut bytes, append.len);
            put_u64(&mut bytes, append.extent.0.get());
            put_u32(&mut bytes, append.extent.1.get());
            put_u64(&mut bytes, append.extent.2.number());
            put_u32(&mut bytes, append.logical.get());
            put_u32(&mut bytes, append.first_record.get());
        }
    }

    let append_count: usize = extents
        .extents
        .iter()
        .filter_map(|cell| match cell {
            ExtentCell::Live(handle) => Some(handle.lock().expect("extent").appends.len()),
            ExtentCell::Retired(_) => None,
        })
        .sum();
    put_count(&mut bytes, append_count, "EN checkpoint appends")?;
    for cell in &extents.extents {
        let ExtentCell::Live(handle) = cell else { continue };
        let extent = handle.lock().expect("extent");
        for append in &extent.appends {
            if !append.written || append.stage.is_none() || append.scn.is_none() {
                return Err(Error::new(
                    "EN checkpoint contains an append without durable stage data",
                ));
            }
            bytes.extend_from_slice(&Op::EnCkAppend.code().to_le_bytes());
            put_u32(&mut bytes, handle.index.get());
            put_u32(&mut bytes, append.offset.get());
            put_u32(&mut bytes, append.logical.get());
            put_u32(&mut bytes, append.first_record.get());
            put_option_u64(&mut bytes, append.scn.map(Scn::number));
            put_stage_ref(&mut bytes, append.stage);
            put_holds(&mut bytes, append.holds);
            bytes.push(u8::from(append.written));
            bytes.push(u8::from(append.quorum));
            put_count(&mut bytes, append.blocks.len(), "EN checkpoint append blocks")?;
            for block in &append.blocks {
                if block.stage.is_none()
                    || block.stage_ad.is_none()
                    || block.stage_timestamp.is_none()
                    || block.stage_part.is_none()
                {
                    return Err(Error::new(
                        "EN checkpoint append block is missing its stage locator",
                    ));
                }
                put_u32(&mut bytes, block.logical.get());
                put_u32(&mut bytes, block.first_record.get());
                put_holds(&mut bytes, block.holds);
                put_u64(&mut bytes, block.crc);
                let (kind, width) = block.framing.wire();
                bytes.push(kind);
                put_u32(&mut bytes, width);
                put_vec(&mut bytes, &block.sealed)?;
                put_stage_ref(&mut bytes, block.stage);
                bytes.extend_from_slice(&block.stage_tag);
                match &block.stage_ad {
                    Some(ad) => {
                        bytes.push(1);
                        put_vec(&mut bytes, ad)?;
                    }
                    None => bytes.push(0),
                }
                put_option_u64(&mut bytes, block.stage_timestamp.map(TimeSec::number));
                match block.stage_part {
                    Some((at, len)) => {
                        bytes.push(1);
                        put_u32(&mut bytes, at);
                        put_u32(&mut bytes, len);
                    }
                    None => bytes.push(0),
                }
            }
        }
    }
    Ok(bytes)
}

pub(super) fn write_next(storage: &Arc<journal::DiskFiles>, disk_id: DiskId) -> Result<()> {
    let boundary = storage.rotate_for_checkpoint()?;
    let previous = storage.latest_checkpoint();
    let mut max_scn = previous.as_ref().and_then(|checkpoint| checkpoint.max_scn);
    let records = storage.records_since_checkpoint(boundary.cursor)?;
    let previous_count = previous.as_ref().map_or(0, |checkpoint| {
        checkpoint
            .data
            .get(2..6)
            .map(|bytes| u32::from_le_bytes(bytes.try_into().expect("four-byte count")) as usize)
            .unwrap_or(0)
    });
    let capacity = previous_count
        .saturating_add(records.len())
        .saturating_add(1)
        .min(ExtentId::NONE.get() as usize) as u32;
    // Replaying a checkpoint must not collide with the live EN's entries for
    // these same persistent identities, so build its temporary slot map apart.
    let extent_store = Arc::new(ExtentStore::with_capacity(capacity)?);
    let mut state = if let Some(previous) = previous {
        decode(
            &previous.data,
            previous.frame,
            disk_id,
            Some(extent_store),
            Some(Arc::clone(storage)),
            None,
        )?
    } else {
        let mut empty = Extents::with_indexes(None, disk_id, Some(Arc::clone(&extent_store)));
        empty.stage = Some(Arc::clone(storage));
        empty
    };
    for record in records {
        if max_scn.is_none_or(|max| record.scn.compare(max).is_gt()) {
            max_scn = Some(record.scn);
        }
        match record.op {
            Op::EnJAppend => state.restore_append(record)?,
            Op::EnJStage => state.restore_stage_record(record)?,
            Op::EnJExtent | Op::EnJDelete | Op::EnJSeal | Op::EnJSync => {
                state.restore_state(record)?
            }
            op => return Err(Error::new(format!("unsupported EN journal operation {op}"))),
        }
    }
    let checkpoint = storage.publish_checkpoint(boundary, max_scn, encode(&state)?)?;
    logi!(
        "EN disk checkpoint written",
        "disk {},generation {},journal {},end {},bytes {}",
        storage.disk_id(),
        checkpoint.generation,
        checkpoint.cursor.file,
        checkpoint.cursor.end,
        checkpoint.size
    );
    Ok(())
}

fn put_stage_ref(bytes: &mut Vec<u8>, stage: Option<journal::StageRef>) {
    match stage {
        Some(stage) => {
            bytes.push(1);
            bytes.extend_from_slice(&stage.file.get().to_le_bytes());
            put_u32(bytes, stage.offset);
            put_u32(bytes, stage.len);
        }
        None => bytes.push(0),
    }
}

fn put_option_u64(bytes: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(value) => {
            bytes.push(1);
            put_u64(bytes, value);
        }
        None => bytes.push(0),
    }
}

fn put_count(bytes: &mut Vec<u8>, value: usize, what: &str) -> Result<()> {
    put_u32(bytes, u32::try_from(value).map_err(|_| Error::new(format!("too many {what}")))?);
    Ok(())
}

fn put_vec(bytes: &mut Vec<u8>, value: &[u8]) -> Result<()> {
    put_count(bytes, value.len(), "checkpoint byte strings")?;
    bytes.extend_from_slice(value);
    Ok(())
}

struct ReadCheckpoint<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> ReadCheckpoint<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let end =
            self.at.checked_add(len).ok_or_else(|| Error::new("EN checkpoint offset overflow"))?;
        let value = self
            .bytes
            .get(self.at..end)
            .ok_or_else(|| Error::new("truncated EN checkpoint state"))?;
        self.at = end;
        Ok(value)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn op(&mut self, expected: Op) -> Result<()> {
        let got = Op::from_code(self.u16()?)?;
        if got == expected {
            Ok(())
        } else {
            Err(Error::new(format!("expected {expected} in EN checkpoint, got {got}")))
        }
    }

    fn count(&mut self, what: &str) -> Result<usize> {
        let count = self.u32()? as usize;
        if count > self.bytes.len() {
            return Err(Error::new(format!("invalid {what} count in EN checkpoint")));
        }
        Ok(count)
    }

    fn flag(&mut self) -> Result<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::new("invalid EN checkpoint flag")),
        }
    }

    fn option_u64(&mut self) -> Result<Option<u64>> {
        if self.flag()? { Ok(Some(self.u64()?)) } else { Ok(None) }
    }

    fn vec(&mut self) -> Result<Vec<u8>> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    fn holds(&mut self) -> Result<Holds> {
        Ok(Holds {
            compressed: common::offset::ECoff::new(self.u32()?),
            logical: ELoff::new(self.u32()?),
            records: ERoff::new(self.u32()?),
        })
    }

    fn stage_membership(&mut self) -> Result<StageMembership> {
        let sn = SnId::new(self.u64()?);
        let id = StageId::new(self.u32()?);
        if id.is_none() {
            return Err(Error::new("EN checkpoint contains a stage with no id"));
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
                return Err(Error::new("EN checkpoint stage has invalid member padding"));
            }
            if members[..member_count].contains(&decoded) {
                return Err(Error::new("EN checkpoint stage contains duplicate members"));
            }
            members[slot] = decoded;
            member_count += 1;
        }
        if member_count == 0 {
            return Err(Error::new("EN checkpoint stage has no members"));
        }
        Ok(StageMembership { sn, id, members, member_count: member_count as u8, journaled: true })
    }

    fn stage_ref(&mut self) -> Result<Option<journal::StageRef>> {
        if !self.flag()? {
            return Ok(None);
        }
        let id = u16::from_le_bytes(self.take(2)?.try_into().unwrap());
        Ok(Some(journal::StageRef {
            file: journal::StageId::from_number(id)?,
            offset: self.u32()?,
            len: self.u32()?,
        }))
    }

    fn mark(&mut self) -> Result<Mark> {
        Ok(Mark { logical: ELoff::new(self.u32()?), records: ERoff::new(self.u32()?) })
    }

    fn extent_state(&mut self) -> Result<ExtentState> {
        let mut row = JournalRead::new(&self.bytes[self.at..]);
        let state = read_extent_state(&mut row)?;
        self.at = self
            .at
            .checked_add(row.at)
            .ok_or_else(|| Error::new("EN checkpoint offset overflow"))?;
        Ok(state)
    }

    fn done(self) -> Result<()> {
        if self.at == self.bytes.len() {
            Ok(())
        } else {
            Err(Error::new("trailing bytes in EN checkpoint"))
        }
    }
}
