//! Inline flags and sparse retention metadata. Lock the owner before its extras.
use crate::ids::{DiskId, EnId, ExtentId, SnId};
use crate::info::StreamName;
use crate::time::{TimeIntSec32, TimeIntSec64, TimeSec};
use crate::wire::{Arg, Op, Req, Resp, Status, StructReader, StructWriter, structure};
use crate::{Error, Result};
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicU32, Ordering};

pub fn read_soft_deleted(payload: &mut StructReader<'_>, rest: &[Arg]) -> Result<bool> {
    if !rest.is_empty() {
        return Err(Error::new("trailing read options"));
    }
    let include = if payload.remaining() == 0 { false } else { payload.flag()? };
    payload.done()?;
    Ok(include)
}

pub fn with_read_soft_deleted(request: Req, include: bool) -> Req {
    if include { request.flag(true) } else { request }
}

pub fn bad(error: impl std::fmt::Display) -> Resp {
    Resp::error(Status::BadRequest, error.to_string())
}

/// No record or side-table lock may be held while calling the next tier.
pub fn forward(
    process: &crate::server::Process,
    identity: &str,
    deletion: Delete,
) -> std::result::Result<(), Resp> {
    let request = deletion.request().map_err(bad)?;
    let answer = process
        .call(identity, &request)
        .map_err(|error| Resp::error(Status::Internal, error.to_string()))?;
    if answer.status != Status::Ok {
        return Err(answer);
    }
    Ok(())
}

/// External names always include the creation second; a vector index is not a name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    Object(String),
    Stream(StreamName),
    Instance { en: EnId, disk: DiskId, sn: SnId, extent: ExtentId, created: TimeSec },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delete {
    pub target: Target,
    /// Some for soft deletion, None for hard deletion.
    pub retention: Option<TimeIntSec64>,
    /// May accompany soft deletion, making both transitions one atomic operation.
    pub hard: bool,
}

impl Delete {
    pub fn request(&self) -> Result<Req> {
        if let Some(retention) = self.retention {
            valid_interval(retention)?;
        }
        if self.retention.is_none() && !self.hard {
            return Err(Error::new("empty deletion request"));
        }
        let mut payload = StructWriter::new();
        let soft = self.retention.is_some();
        let op = match &self.target {
            Target::Object(path) => {
                payload.text(path);
                if soft { Op::SoftDeleteObject } else { Op::DeleteObject }
            }
            Target::Stream(name) => {
                payload.range_id(name.range);
                payload.stream_id(name.stream);
                payload.time_sec(name.created);
                if soft { Op::SoftDeleteStream } else { Op::DeleteStream }
            }
            Target::Instance { en, disk, sn, extent, created } => {
                payload.en_id(*en);
                payload.disk_id(*disk);
                payload.sn_id(*sn);
                payload.extent_id(*extent);
                payload.time_sec(*created);
                if soft { Op::SoftDeleteExtentInstance } else { Op::DeleteExtentInstance }
            }
        };
        if let Some(retention) = self.retention {
            // Signed two's-complement seconds, not a timestamp or unsigned duration.
            payload.number_u64(retention.get() as u64);
            payload.flag(self.hard);
        }
        Ok(Req::new(op).structure(payload))
    }

    pub fn of(request: &Req) -> Result<Self> {
        let (mut payload, rest) = structure(&request.args(), request.op(), "a deletion request")?;
        let (target, soft) = match request.op() {
            Op::SoftDeleteObject | Op::DeleteObject => {
                (Target::Object(payload.text()?), request.op() == Op::SoftDeleteObject)
            }
            Op::SoftDeleteStream | Op::DeleteStream => (
                Target::Stream(StreamName {
                    range: payload.range_id()?,
                    stream: payload.stream_id()?,
                    created: payload.time_sec()?,
                }),
                request.op() == Op::SoftDeleteStream,
            ),
            Op::SoftDeleteExtentInstance | Op::DeleteExtentInstance => (
                Target::Instance {
                    en: payload.en_id()?,
                    disk: payload.disk_id()?,
                    sn: payload.sn_id()?,
                    extent: payload.extent_id()?,
                    created: payload.time_sec()?,
                },
                request.op() == Op::SoftDeleteExtentInstance,
            ),
            _ => return Err(Error::new("not a deletion operation")),
        };
        let retention = if soft {
            let interval = TimeIntSec64::new(payload.number_u64()? as i64);
            valid_interval(interval)?;
            Some(interval)
        } else {
            None
        };
        let hard = if soft { payload.flag()? } else { true };
        payload.done()?;
        if !rest.is_empty() {
            return Err(Error::new("deletion request has trailing arguments"));
        }
        Ok(Self { target, retention, hard })
    }

    pub fn of_with_limit(request: &Req, maximum: TimeIntSec64) -> Result<Self> {
        let deletion = Self::of(request)?;
        if let Some(retention) = deletion.retention {
            check_limit(retention, maximum)?;
        }
        Ok(deletion)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Flags(u8);

impl Flags {
    const EXTRA: u8 = 1;
    const SOFT_DELETED: u8 = 2;
    const DELETED: u8 = 4;
    const VALID: u8 = 8;
    const ALL: u8 = Self::EXTRA | Self::SOFT_DELETED | Self::DELETED | Self::VALID;

    pub fn bits(self) -> u8 {
        self.0
    }
    pub fn from_bits(bits: u8) -> Result<Self> {
        if bits & !Self::ALL != 0 {
            return Err(Error::new("unknown deletion flag bits"));
        }
        Ok(Self(bits))
    }
    pub fn live() -> Self {
        Self(Self::VALID)
    }
    pub fn vacant() -> Self {
        Self(Self::SOFT_DELETED | Self::DELETED)
    }
    pub fn is_valid(self) -> bool {
        self.0 & Self::VALID != 0
    }
    pub fn set_valid(&mut self) {
        self.0 |= Self::VALID;
    }
    pub fn set_soft_deleted(&mut self) {
        self.0 |= Self::SOFT_DELETED;
    }
    pub fn set_deleted(&mut self) {
        self.0 |= Self::DELETED;
    }
    pub fn clear_valid(&mut self) {
        self.0 &= !Self::VALID;
    }
    pub fn extra(self) -> bool {
        self.0 & Self::EXTRA != 0
    }
    pub fn set_extra(&mut self) {
        self.0 |= Self::EXTRA;
    }
    pub fn clear_extra(&mut self) {
        self.0 &= !Self::EXTRA;
    }
    pub fn soft_deleted(self) -> bool {
        self.0 & Self::SOFT_DELETED != 0
    }
    pub fn deleted(self) -> bool {
        self.0 & Self::DELETED != 0
    }
    pub fn readable(self, include_soft_deleted: bool) -> bool {
        !self.deleted() && (!self.soft_deleted() || include_soft_deleted)
    }
    pub fn retired(self) -> bool {
        self.deleted() && !self.extra()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Extra<R = ()> {
    /// Meaningful once soft_deleted is set; EPOCH is an ordinary placeholder while live.
    pub retain_until: TimeSec,
    pub references: R,
}

impl<R: Default> Default for Extra<R> {
    fn default() -> Self {
        Self { retain_until: TimeSec::EPOCH, references: R::default() }
    }
}

impl<R> Extra<R> {
    /// Apply the same owner-local deletion transition used by Extras, without
    /// requiring a hash map when the owner already has a direct sidecar index.
    pub fn transition(
        &mut self,
        flags: &mut Flags,
        now: TimeSec,
        retention: Option<TimeIntSec64>,
        hard: bool,
        maximum: TimeIntSec64,
    ) -> Result<bool> {
        if flags.retired() {
            return Ok(false);
        }
        match (retention, hard) {
            (Some(interval), true) => {
                check_limit(interval, maximum)?;
                let until = deadline(now, interval)?;
                if flags.soft_deleted() {
                    self.delete(flags, now).map(|_| false)
                } else {
                    if until >= now {
                        return Err(Error::new("combined deletion requires expired retention"));
                    }
                    self.retain_until = until;
                    flags.0 |= Flags::EXTRA | Flags::SOFT_DELETED | Flags::DELETED;
                    Ok(true)
                }
            }
            (Some(interval), false) => {
                check_limit(interval, maximum)?;
                let until = deadline(now, interval)?;
                if flags.soft_deleted() {
                    return Ok(false);
                }
                self.retain_until = until;
                flags.0 |= Flags::EXTRA | Flags::SOFT_DELETED;
                Ok(true)
            }
            (None, true) => self.delete(flags, now).map(|_| false),
            (None, false) => Err(Error::new("empty deletion request")),
        }
    }

    pub fn remaining(&self, now: TimeSec) -> Result<TimeIntSec64> {
        let delta = i128::from(self.retain_until.number()) - i128::from(now.number());
        if delta < 0 {
            return Ok(TimeIntSec64::MIN);
        }
        let value = i64::try_from(delta).map_err(|_| Error::new("retention interval overflow"))?;
        let interval = TimeIntSec64::new(value);
        valid_interval(interval)?;
        Ok(interval)
    }

    pub fn reclaimable(&self, flags: Flags, now: TimeSec) -> bool {
        flags.deleted() && flags.extra() && self.retain_until < now
    }

    pub fn delete(&self, flags: &mut Flags, now: TimeSec) -> Result<bool> {
        if !flags.soft_deleted() || !flags.extra() || !(self.retain_until < now) {
            return Err(Error::new("hard delete requires soft deletion with expired retention"));
        }
        let first = !flags.deleted();
        flags.0 |= Flags::DELETED;
        Ok(first)
    }

    pub fn clear_extra(&mut self, flags: &mut Flags) {
        flags.0 &= !Flags::EXTRA;
        self.retain_until = TimeSec::EPOCH;
    }
}

#[derive(Debug)]
pub struct Extras<K, R = ()>(HashMap<K, Extra<R>>);
impl<K, R> Default for Extras<K, R> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}
impl<K: Eq + Hash, R: Default> Extras<K, R> {
    /// A single local transition, returning whether references must be released.
    pub fn transition(
        &mut self,
        key: K,
        flags: &mut Flags,
        now: TimeSec,
        retention: Option<TimeIntSec64>,
        hard: bool,
        maximum: TimeIntSec64,
    ) -> Result<bool> {
        if flags.retired() {
            return Ok(false);
        }
        match (retention, hard) {
            (Some(interval), true) => self
                .soft_delete_and_delete(key, flags, now, interval, maximum)
                .map(|(soft, _)| soft),
            (Some(interval), false) => self.soft_delete(key, flags, now, interval, maximum),
            (None, true) => self.delete(&key, flags, now).map(|_| false),
            (None, false) => Err(Error::new("empty deletion request")),
        }
    }

    /// Retry propagation from the retained deadline, never from a new caller's interval.
    pub fn remaining(&self, key: &K, now: TimeSec) -> Result<TimeIntSec64> {
        let extra = self.get(key).ok_or_else(|| Error::new("missing retention metadata"))?;
        let delta = i128::from(extra.retain_until.number()) - i128::from(now.number());
        if delta < 0 {
            return Ok(TimeIntSec64::MIN);
        }
        let value = i64::try_from(delta).map_err(|_| Error::new("retention interval overflow"))?;
        let interval = TimeIntSec64::new(value);
        valid_interval(interval)?;
        Ok(interval)
    }
    pub fn get(&self, key: &K) -> Option<&Extra<R>> {
        self.0.get(key)
    }
    pub fn get_mut(&mut self, key: &K) -> Option<&mut Extra<R>> {
        self.0.get_mut(key)
    }
    pub fn iter(&self) -> impl Iterator<Item = (&K, &Extra<R>)> {
        self.0.iter()
    }
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&K, &mut Extra<R>)> {
        self.0.iter_mut()
    }
    pub fn restore(&mut self, key: K, extra: Extra<R>) -> Option<Extra<R>> {
        self.0.insert(key, extra)
    }
    /// Remove retained metadata when restoring a later state without EXTRA.
    pub fn remove(&mut self, key: &K) -> Option<Extra<R>> {
        self.0.remove(key)
    }
    /// First soft-delete notification. Retries do not restart retention.
    /// The caller releases child references only when this returns true.
    pub fn soft_delete(
        &mut self,
        key: K,
        flags: &mut Flags,
        now: TimeSec,
        retention: TimeIntSec64,
        maximum: TimeIntSec64,
    ) -> Result<bool> {
        check_limit(retention, maximum)?;
        let until = deadline(now, retention)?;
        if flags.soft_deleted() {
            return Ok(false);
        }
        self.0.entry(key).or_default().retain_until = until;
        flags.0 |= Flags::EXTRA | Flags::SOFT_DELETED;
        Ok(true)
    }
    /// Hard deletion is rejected until the existing soft-delete retention has expired.
    pub fn delete(&self, key: &K, flags: &mut Flags, now: TimeSec) -> Result<bool> {
        if !flags.soft_deleted()
            || !flags.extra()
            || !self.get(key).is_some_and(|extra| extra.retain_until < now)
        {
            return Err(Error::new("hard delete requires soft deletion with expired retention"));
        }
        let first = !flags.deleted();
        flags.0 |= Flags::DELETED;
        Ok(first)
    }

    /// Atomic combined request. A negative interval permits immediate deletion of a
    /// live record. It cannot shorten an already established retention deadline.
    /// Returns (first soft deletion, first hard deletion) for exactly-once reference release.
    pub fn soft_delete_and_delete(
        &mut self,
        key: K,
        flags: &mut Flags,
        now: TimeSec,
        retention: TimeIntSec64,
        maximum: TimeIntSec64,
    ) -> Result<(bool, bool)> {
        check_limit(retention, maximum)?;
        let until = deadline(now, retention)?;
        if flags.soft_deleted() {
            return Ok((false, self.delete(&key, flags, now)?));
        }
        if until >= now {
            return Err(Error::new("combined deletion requires expired retention"));
        }
        self.0.entry(key).or_default().retain_until = until;
        flags.0 |= Flags::EXTRA | Flags::SOFT_DELETED | Flags::DELETED;
        Ok((true, true))
    }

    pub fn reclaimable(&self, key: &K, flags: Flags, now: TimeSec) -> bool {
        flags.deleted()
            && flags.extra()
            && self.get(key).is_some_and(|extra| extra.retain_until < now)
    }
    /// Drop the extra and clear its flag before the owner is removed or recycled.
    /// Caller holds the owner lock throughout this operation.
    pub fn reclaim(&mut self, key: &K, flags: &mut Flags, now: TimeSec) -> bool {
        if !self.reclaimable(key, *flags, now) {
            return false;
        }
        self.drop_extra(key, flags);
        true
    }

    fn drop_extra(&mut self, key: &K, flags: &mut Flags) {
        self.0.remove(key);
        flags.0 &= !Flags::EXTRA;
    }
}

/// Only shared DN streams and SN extents pay for these two four-byte counters.
#[derive(Debug)]
pub struct ReferenceCounts {
    pub soft: AtomicU32,
    pub hard: AtomicU32,
    pub max_retention: TimeIntSec32,
    /// Rare, owner-specific data kept in the same sparse EXTRA sidecar.
    pub auxiliary: Option<Box<Vec<u8>>>,
}

impl Default for ReferenceCounts {
    fn default() -> Self {
        Self {
            soft: AtomicU32::new(1),
            hard: AtomicU32::new(1),
            max_retention: TimeIntSec32::MIN,
            auxiliary: None,
        }
    }
}

impl ReferenceCounts {
    pub fn counts(&self) -> (u32, u32) {
        (self.soft.load(Ordering::Acquire), self.hard.load(Ordering::Acquire))
    }
    pub fn retain(&self) -> Result<()> {
        self.hard
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                if n == 0 { None } else { n.checked_add(1) }
            })
            .map_err(|_| Error::new("retained reference count overflow or retired"))?;
        if self
            .soft
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                if n == 0 { None } else { n.checked_add(1) }
            })
            .is_err()
        {
            self.hard.fetch_sub(1, Ordering::Relaxed);
            return Err(Error::new("live reference count overflow or soft-deleted"));
        }
        Ok(())
    }
    pub fn release_soft(&self) -> Result<bool> {
        self.soft
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .map(|n| n == 1)
            .map_err(|_| Error::new("live reference count underflow"))
    }
    pub fn release_hard(&self) -> Result<bool> {
        self.hard
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .map(|n| n == 1)
            .map_err(|_| Error::new("retained reference count underflow"))
    }
    pub fn release(&self) -> Result<bool> {
        self.release_soft()?;
        self.release_hard()
    }
}

pub type SharedExtras<K> = Extras<K, ReferenceCounts>;

impl Extra<ReferenceCounts> {
    /// Add a live owner reference when the owner keeps this sidecar directly.
    pub fn retain_reference(&mut self, flags: &mut Flags) -> Result<()> {
        if flags.soft_deleted() || flags.deleted() {
            return Err(Error::new("cannot retain a deleted record"));
        }
        self.references.retain()?;
        flags.set_extra();
        Ok(())
    }

    /// Record a retention promise without releasing another reference.
    pub fn observe_retention(
        &mut self,
        flags: &mut Flags,
        retention: TimeIntSec64,
        maximum: TimeIntSec64,
    ) -> Result<()> {
        check_limit(retention, maximum)?;
        if flags.retired() {
            return Ok(());
        }
        let interval = TimeIntSec32::try_from(retention)?;
        if interval == TimeIntSec32::MIN && !flags.extra() {
            return Ok(());
        }
        self.references.max_retention = self.references.max_retention.max(interval);
        flags.set_extra();
        Ok(())
    }

    /// Release one live reference, applying the longest observed retention if it was last.
    pub fn release_soft(
        &mut self,
        flags: &mut Flags,
        now: TimeSec,
        retention: TimeIntSec64,
        maximum: TimeIntSec64,
    ) -> Result<bool> {
        check_limit(retention, maximum)?;
        if flags.soft_deleted() {
            return Err(Error::new("live reference count underflow"));
        }
        let candidate = TimeIntSec32::try_from(retention)?;
        let interval = self.references.max_retention.max(candidate);
        let until = deadline(now, TimeIntSec64::from(interval))?;
        let last = self.references.release_soft()?;
        self.references.max_retention = interval;
        flags.set_extra();
        if last {
            self.retain_until = until;
            flags.0 |= Flags::SOFT_DELETED;
        }
        Ok(last)
    }

    /// Release one retained reference; hard deletion follows the last retained reference.
    pub fn release_hard(&mut self, flags: &mut Flags) -> Result<bool> {
        if flags.deleted() {
            return Err(Error::new("retained reference count underflow"));
        }
        let (soft, hard) = self.references.counts();
        if hard <= soft {
            return Err(Error::new("retained reference is still live"));
        }
        let last = self.references.release_hard()?;
        if last {
            flags.0 |= Flags::DELETED;
        }
        Ok(last)
    }

    /// Roll back a live owning reference without starting a retention window.
    pub fn release_reference(&mut self, flags: &mut Flags) -> Result<bool> {
        if flags.soft_deleted() || flags.deleted() {
            return Err(Error::new("live reference count underflow"));
        }
        let soft_last = self.references.release_soft()?;
        let hard_last = self.references.release_hard()?;
        if soft_last {
            flags.0 |= Flags::SOFT_DELETED;
        }
        if hard_last {
            flags.0 |= Flags::DELETED;
        }
        Ok(hard_last)
    }
}

impl<K: Eq + Hash> SharedExtras<K> {
    /// All current reasons for a live shared record to retain an extra belong here.
    /// Future extra payloads (such as overflow extent instances) must also veto demotion.
    /// Caller holds the owner/table write lock, just as for promotion.
    fn drop_if_unused(&mut self, key: &K, flags: &mut Flags) {
        if flags.extra()
            && !flags.soft_deleted()
            && !flags.deleted()
            && self.get(key).is_some_and(|extra| {
                extra.references.counts() == (1, 1)
                    && extra.references.max_retention == TimeIntSec32::MIN
                    && extra.references.auxiliary.is_none()
            })
        {
            self.drop_extra(key, flags);
        }
    }

    /// Attach sparse owner-specific data to this record's EXTRA sidecar.
    pub fn set_auxiliary(&mut self, key: K, flags: &mut Flags, payload: Vec<u8>) {
        if payload.is_empty() {
            self.clear_auxiliary(&key, flags);
            return;
        }
        self.0.entry(key).or_default().references.auxiliary = Some(Box::new(payload));
        flags.0 |= Flags::EXTRA;
    }

    /// Remove sparse owner-specific data and demote the sidecar if nothing else needs it.
    pub fn clear_auxiliary(&mut self, key: &K, flags: &mut Flags) {
        if let Some(extra) = self.0.get_mut(key) {
            extra.references.auxiliary = None;
        }
        self.drop_if_unused(key, flags);
    }

    pub fn auxiliary(&self, key: &K) -> Option<&[u8]> {
        self.get(key).and_then(|extra| extra.references.auxiliary.as_deref()).map(Vec::as_slice)
    }

    /// No map lookup for the ordinary, implicitly singly referenced record.
    pub fn counts(&self, key: &K, flags: Flags) -> (u32, u32) {
        if !flags.extra() {
            return (u32::from(!flags.soft_deleted()), u32::from(!flags.deleted()));
        }
        self.get(key).expect("extra flag requires extra record").references.counts()
    }

    /// Caller holds the owner/table write lock during promotion and flag publication.
    pub fn retain(&mut self, key: K, flags: &mut Flags) -> Result<()> {
        if flags.soft_deleted() || flags.deleted() {
            return Err(Error::new("cannot retain a deleted record"));
        }
        let extra = self.0.entry(key).or_default();
        extra.references.retain()?;
        flags.0 |= Flags::EXTRA;
        Ok(())
    }

    /// A notification may raise the maximum without releasing another reference.
    pub fn observe_retention(
        &mut self,
        key: K,
        flags: &mut Flags,
        retention: TimeIntSec64,
        maximum: TimeIntSec64,
    ) -> Result<()> {
        check_limit(retention, maximum)?;
        if flags.retired() {
            return Ok(());
        }
        let interval = TimeIntSec32::try_from(retention)?;
        if interval == TimeIntSec32::MIN && !flags.extra() {
            return Ok(());
        }
        let extra = self.0.entry(key).or_default();
        extra.references.max_retention = extra.references.max_retention.max(interval);
        flags.0 |= Flags::EXTRA;
        Ok(())
    }

    /// The last live reference establishes retention and soft_deleted together.
    pub fn release_soft(
        &mut self,
        key: K,
        flags: &mut Flags,
        now: TimeSec,
        retention: TimeIntSec64,
        maximum: TimeIntSec64,
    ) -> Result<bool> {
        check_limit(retention, maximum)?;
        if flags.soft_deleted() {
            return Err(Error::new("live reference count underflow"));
        }
        let candidate = TimeIntSec32::try_from(retention)?;
        let previous =
            self.get(&key).map_or(TimeIntSec32::MIN, |extra| extra.references.max_retention);
        let interval = previous.max(candidate);
        let until = deadline(now, TimeIntSec64::from(interval))?;
        let extra = self.0.entry(key).or_default();
        let last = extra.references.release_soft()?;
        extra.references.max_retention = interval;
        flags.0 |= Flags::EXTRA;
        if last {
            extra.retain_until = until;
            flags.0 |= Flags::SOFT_DELETED;
        }
        Ok(last)
    }

    pub fn release_hard(&mut self, key: &K, flags: &mut Flags) -> Result<bool> {
        if flags.deleted() {
            return Err(Error::new("retained reference count underflow"));
        }
        let (soft, hard) = self.counts(key, *flags);
        if hard <= soft {
            return Err(Error::new("retained reference is still live"));
        }
        let last = if flags.extra() {
            self.get(key).expect("extra record").references.release_hard()?
        } else {
            true
        };
        if last {
            flags.0 |= Flags::DELETED;
        }
        self.drop_if_unused(key, flags);
        Ok(last)
    }

    /// Roll back an uncommitted live owning reference; no retention window is restarted.
    pub fn release(&mut self, key: &K, flags: &mut Flags) -> Result<bool> {
        if flags.soft_deleted() || flags.deleted() {
            return Err(Error::new("live reference count underflow"));
        }
        let (soft_last, hard_last) = if flags.extra() {
            let references = &self.get(key).expect("extra record").references;
            (references.release_soft()?, references.release_hard()?)
        } else {
            (true, true)
        };
        if soft_last {
            flags.0 |= Flags::SOFT_DELETED;
        }
        if hard_last {
            flags.0 |= Flags::DELETED;
            if !self.get(key).is_some_and(|extra| extra.references.auxiliary.is_some()) {
                self.drop_extra(key, flags);
            }
        } else {
            self.drop_if_unused(key, flags);
        }
        Ok(hard_last)
    }
}

fn valid_interval(retention: TimeIntSec64) -> Result<()> {
    if !retention.is_finite() && retention != TimeIntSec64::MIN {
        return Err(Error::new("retention must be finite or MIN"));
    }
    Ok(())
}

fn check_limit(retention: TimeIntSec64, maximum: TimeIntSec64) -> Result<()> {
    maximum.to_duration()?;
    TimeIntSec32::try_from(maximum)?;
    valid_interval(retention)?;
    TimeIntSec32::try_from(retention)?;
    if retention > maximum {
        return Err(Error::new(format!(
            "retention exceeds configured maximum of {} seconds",
            maximum.get()
        )));
    }
    Ok(())
}

fn deadline(now: TimeSec, retention: TimeIntSec64) -> Result<TimeSec> {
    valid_interval(retention)?;
    // MIN means already expired, not a reserved timestamp or arithmetic delta.
    // Store an ordinary representable time immediately before this operation.
    if retention == TimeIntSec64::MIN {
        return now
            .number()
            .checked_sub(1)
            .map(TimeSec::new)
            .ok_or_else(|| Error::new("no timestamp precedes the epoch"));
    }
    now.number()
        .checked_add_signed(retention.get())
        .map(TimeSec::new)
        .ok_or_else(|| Error::new("retention timestamp overflow"))
}

#[cfg(test)]
mod tests {
    use super::*;
    const CAP: TimeIntSec64 = TimeIntSec64::new(1000);

    #[test]
    fn shared_retention_uses_largest_interval_at_last_release() {
        for intervals in [[100, 10], [10, 100]] {
            let mut extras = SharedExtras::default();
            let mut flags = Flags::default();
            assert_eq!(extras.counts(&7, flags), (1, 1));
            assert!(extras.get(&7).is_none());
            extras.retain(7, &mut flags).unwrap();
            assert_eq!(extras.counts(&7, flags), (2, 2));
            assert_eq!(extras.get(&7).unwrap().references.max_retention, TimeIntSec32::MIN);
            assert!(
                !extras
                    .release_soft(
                        7,
                        &mut flags,
                        TimeSec::new(10),
                        TimeIntSec64::new(intervals[0]),
                        CAP
                    )
                    .unwrap()
            );
            assert!(!flags.soft_deleted());
            assert!(
                extras
                    .release_soft(
                        7,
                        &mut flags,
                        TimeSec::new(50),
                        TimeIntSec64::new(intervals[1]),
                        CAP
                    )
                    .unwrap()
            );
            assert_eq!(extras.counts(&7, flags), (0, 2));
            assert_eq!(extras.get(&7).unwrap().retain_until, TimeSec::new(150));
            extras.observe_retention(7, &mut flags, TimeIntSec64::new(200), CAP).unwrap();
            assert_eq!(extras.get(&7).unwrap().references.max_retention, TimeIntSec32::new(200));
            assert_eq!(extras.get(&7).unwrap().retain_until, TimeSec::new(150));
            assert_eq!(extras.counts(&7, flags), (0, 2));
            assert!(!extras.release_hard(&7, &mut flags).unwrap());
            assert!(extras.release_hard(&7, &mut flags).unwrap());
        }
    }

    #[test]
    fn sparse_references_demote_and_reject_invalid_intervals() {
        let mut extras = SharedExtras::default();
        let mut flags = Flags::default();
        assert_eq!(extras.counts(&7, Flags::vacant()), (0, 0));
        assert!(
            extras
                .release_soft(7, &mut flags, TimeSec::new(10), TimeIntSec64::new(1001), CAP)
                .is_err()
        );
        assert_eq!(flags, Flags::default());
        assert!(extras.get(&7).is_none());
        extras.retain(7, &mut flags).unwrap();
        assert!(!extras.release(&7, &mut flags).unwrap());
        assert!(!flags.extra());
        assert!(extras.get(&7).is_none());
        assert_eq!(extras.counts(&7, flags), (1, 1));
        assert!(
            extras.release_soft(7, &mut flags, TimeSec::new(10), TimeIntSec64::MIN, CAP).unwrap()
        );
        assert_eq!(extras.get(&7).unwrap().retain_until, TimeSec::new(9));
        // The pointer requires eight-byte alignment, so 20 bytes of fields
        // occupy 24 bytes. The enclosing Extra is still 32 bytes.
        assert_eq!(std::mem::size_of::<ReferenceCounts>(), 24);
        assert_eq!(std::mem::size_of::<Extra<ReferenceCounts>>(), 32);
    }

    #[test]
    fn hard_reference_release_demotes_only_without_retention_history() {
        for retention in [TimeIntSec64::MIN, TimeIntSec64::new(10)] {
            let mut extras = SharedExtras::default();
            let mut flags = Flags::default();
            extras.retain(7, &mut flags).unwrap();
            assert!(
                !extras.release_soft(7, &mut flags, TimeSec::new(100), retention, CAP).unwrap()
            );
            assert_eq!(extras.counts(&7, flags), (1, 2));
            assert!(flags.extra());
            assert!(!extras.release_hard(&7, &mut flags).unwrap());
            assert_eq!(extras.counts(&7, flags), (1, 1));
            assert_eq!(flags.extra(), retention != TimeIntSec64::MIN);
            assert_eq!(extras.get(&7).is_some(), flags.extra());
            // A retry with MIN must not recreate an unnecessary extra.
            extras.observe_retention(7, &mut flags, TimeIntSec64::MIN, CAP).unwrap();
            assert_eq!(flags.extra(), retention != TimeIntSec64::MIN);
            // Promotion works again after demotion, without losing retained history.
            extras.retain(7, &mut flags).unwrap();
            assert_eq!(extras.counts(&7, flags), (2, 2));
            assert!(!extras.release(&7, &mut flags).unwrap());
            assert_eq!(flags.extra(), retention != TimeIntSec64::MIN);
            assert!(
                extras
                    .release_soft(7, &mut flags, TimeSec::new(200), TimeIntSec64::MIN, CAP)
                    .unwrap()
            );
            assert!(flags.extra());
            let until = if retention == TimeIntSec64::MIN { 199 } else { 210 };
            assert_eq!(extras.get(&7).unwrap().retain_until, TimeSec::new(until));
            assert!(extras.release_hard(&7, &mut flags).unwrap());
            // Zero references do not authorize discarding a deadline or pending fanout.
            assert!(flags.extra());
            assert!(extras.reclaim(&7, &mut flags, TimeSec::new(211)));
            assert!(extras.get(&7).is_none());
            assert!(!flags.extra());
            assert!(flags.retired());
        }
    }

    #[test]
    fn min_means_expired_without_reserving_a_timestamp() {
        for now in [TimeSec::new(1), TimeSec::new(100), TimeSec::new(u64::MAX)] {
            let mut extras = Extras::<_>::default();
            let mut flags = Flags::default();
            assert_eq!(
                extras.soft_delete_and_delete(7, &mut flags, now, TimeIntSec64::MIN, CAP).unwrap(),
                (true, true)
            );
            assert_eq!(extras.get(&7).unwrap().retain_until.number(), now.number() - 1);
            assert!(extras.reclaimable(&7, flags, now));
        }
        assert!(deadline(TimeSec::EPOCH, TimeIntSec64::MIN).is_err());
        // MIN also works without the hard-delete flag.
        let mut extras = Extras::<_>::default();
        let mut flags = Flags::default();
        extras.soft_delete(7, &mut flags, TimeSec::new(10), TimeIntSec64::MIN, CAP).unwrap();
        assert!(!extras.reclaimable(&7, flags, TimeSec::new(10)));
        assert!(extras.delete(&7, &mut flags, TimeSec::new(10)).unwrap());
    }

    #[test]
    fn cap_is_enforced_before_metadata_changes() {
        let over = TimeIntSec64::new(CAP.get() + 1);
        for limit in
            [TimeIntSec64::MIN, TimeIntSec64::MAX, TimeIntSec64::NONE, TimeIntSec64::new(-1), CAP]
        {
            let mut extras = Extras::<_>::default();
            let mut flags = Flags::default();
            assert!(extras.soft_delete(7, &mut flags, TimeSec::new(10), over, limit).is_err());
            assert!(
                extras
                    .soft_delete_and_delete(7, &mut flags, TimeSec::new(10), over, limit)
                    .is_err()
            );
            assert_eq!(flags, Flags::default());
            assert!(extras.get(&7).is_none());
        }
        let mut extras = Extras::<_>::default();
        let mut flags = Flags::default();
        extras.soft_delete(7, &mut flags, TimeSec::new(10), CAP, CAP).unwrap();
        assert_eq!(extras.get(&7).unwrap().retain_until, TimeSec::new(1010));
        assert!(extras.soft_delete(7, &mut flags, TimeSec::new(10), over, CAP).is_err());
        assert_eq!(extras.get(&7).unwrap().retain_until, TimeSec::new(1010));
    }

    #[test]
    fn every_wire_target_checks_the_cap_and_accepts_min() {
        use crate::ids::{RangeId, StreamId};
        let targets = [
            Target::Object("/x".into()),
            Target::Stream(StreamName {
                range: RangeId::FIRST,
                stream: StreamId::FIRST,
                created: TimeSec::new(1),
            }),
            Target::Instance {
                en: EnId::FIRST,
                disk: DiskId::FIRST,
                sn: SnId::FIRST,
                extent: ExtentId::FIRST,
                created: TimeSec::new(1),
            },
        ];
        for target in targets {
            for retention in
                [TimeIntSec64::MIN, TimeIntSec64::ZERO, CAP, TimeIntSec64::new(CAP.get() + 1)]
            {
                let delete =
                    Delete { target: target.clone(), retention: Some(retention), hard: false };
                let request = delete.request().unwrap();
                assert_eq!(Delete::of(&request).unwrap(), delete);
                let expected = retention <= CAP;
                assert_eq!(Delete::of_with_limit(&request, CAP).is_ok(), expected);
            }
        }
    }
    #[test]
    fn combined_deletion_is_atomic_and_negative_retention_is_valid() {
        let mut extras = Extras::<_>::default();
        let mut flags = Flags::default();
        for retention in [TimeIntSec64::ZERO, TimeIntSec64::new(3), TimeIntSec64::NONE] {
            assert!(
                extras
                    .soft_delete_and_delete(7, &mut flags, TimeSec::new(10), retention, CAP)
                    .is_err()
            );
            assert_eq!(flags, Flags::default());
            assert!(extras.get(&7).is_none());
        }
        assert_eq!(
            extras
                .soft_delete_and_delete(7, &mut flags, TimeSec::new(10), TimeIntSec64::new(-1), CAP)
                .unwrap(),
            (true, true)
        );
        assert_eq!(extras.get(&7).unwrap().retain_until, TimeSec::new(9));
        assert!(extras.reclaimable(&7, flags, TimeSec::new(10)));
        assert_eq!(
            extras
                .soft_delete_and_delete(7, &mut flags, TimeSec::new(11), TimeIntSec64::new(-1), CAP)
                .unwrap(),
            (false, false)
        );
        assert_eq!(extras.get(&7).unwrap().retain_until, TimeSec::new(9));
    }

    #[test]
    fn combined_request_cannot_shorten_existing_retention() {
        let mut extras = Extras::<_>::default();
        let mut flags = Flags::default();
        extras.soft_delete(7, &mut flags, TimeSec::new(10), TimeIntSec64::new(100), CAP).unwrap();
        assert!(
            extras
                .soft_delete_and_delete(7, &mut flags, TimeSec::new(20), TimeIntSec64::new(-1), CAP)
                .is_err()
        );
        assert!(!flags.deleted());
        assert_eq!(extras.get(&7).unwrap().retain_until, TimeSec::new(110));
        assert!(
            extras
                .soft_delete_and_delete(
                    7,
                    &mut flags,
                    TimeSec::new(111),
                    TimeIntSec64::new(-1),
                    CAP
                )
                .is_ok()
        );
    }

    #[test]
    fn negative_retention_and_underflow() {
        let mut extras = Extras::<_>::default();
        let mut flags = Flags::default();
        assert!(
            extras.soft_delete(7, &mut flags, TimeSec::EPOCH, TimeIntSec64::new(-1), CAP).is_err()
        );
        assert_eq!(flags, Flags::default());
        assert!(
            extras
                .soft_delete(7, &mut flags, TimeSec::new(10), TimeIntSec64::new(-1), CAP)
                .unwrap()
        );
        assert!(!extras.reclaimable(&7, flags, TimeSec::new(10)));
        assert!(extras.delete(&7, &mut flags, TimeSec::new(10)).unwrap());
    }

    #[test]
    fn deletion_messages_round_trip_and_reject_truncation_and_extra_arguments() {
        use crate::ids::{RangeId, StreamId};
        use crate::wire::Arg;
        let targets = [
            Target::Object("/example".into()),
            Target::Stream(StreamName {
                range: RangeId::new(2),
                stream: StreamId::new(3),
                created: TimeSec::new(4),
            }),
            Target::Instance {
                en: EnId::new(5),
                disk: DiskId::new(1),
                sn: SnId::new(6),
                extent: ExtentId::new(7),
                created: TimeSec::new(8),
            },
        ];
        for target in targets {
            for (retention, hard) in [
                (None, true),
                (Some(TimeIntSec64::new(3)), false),
                (Some(TimeIntSec64::new(-1)), true),
            ] {
                let delete = Delete { target: target.clone(), retention, hard };
                let request = delete.request().unwrap();
                assert_eq!(Delete::of(&request).unwrap(), delete);
                assert!(Delete::of_with_limit(&request, CAP).is_ok());
                let original = delete.request().unwrap();
                let mut args = original.clone().into_args();
                args.push(StructWriter::new().finish(Op::FlagResp));
                let extra = Req::from_args(Op::CompoundReq, args);
                assert!(Delete::of(&extra).is_err());
                let arg = &request.args()[0];
                let (op, bytes, depth) = (arg.op, arg.bytes(), arg.depth);
                for len in 0..bytes.len() {
                    let short = Req {
                        id: 0,
                        payload: Arg::new(op, bytes.to_vec()[..len].to_vec().into(), depth),
                    };
                    assert!(Delete::of(&short).is_err(), "accepted truncation at {len}");
                }
                let mut trailing = delete.request().unwrap();
                let bytes = trailing.payload.bytes_mut();
                let mut writer = crate::wire::MessageBytes::from(std::mem::take(bytes));
                writer.push(0);
                *bytes = writer.into();
                assert!(Delete::of(&trailing).is_err());
            }
        }
    }

    #[test]
    fn malformed_signed_intervals_are_rejected_on_the_wire() {
        for interval in [TimeIntSec64::MAX, TimeIntSec64::NONE] {
            let value = Delete {
                target: Target::Object("/x".into()),
                retention: Some(interval),
                hard: false,
            };
            assert!(value.request().is_err());
            let mut payload = StructWriter::new();
            payload.text("/x");
            payload.number_u64(interval.get() as u64);
            payload.flag(false);
            let request = Req::new(Op::SoftDeleteObject).structure(payload);
            assert!(Delete::of_with_limit(&request, CAP).is_err());
        }
    }

    #[test]
    fn compact_and_sparse() {
        assert_eq!(std::mem::size_of::<Flags>(), 1);
        assert_eq!(std::mem::size_of::<Extra>(), 8);
        assert!(!Flags::default().extra());
        assert!(Flags::default().readable(false));
    }

    #[test]
    fn both_conditions_and_strictly_past_are_required() {
        let mut extras = Extras::<_>::default();
        let mut flags = Flags::default();
        assert!(extras.delete(&7, &mut flags, TimeSec::new(1000)).is_err());
        assert_eq!(flags, Flags::default());
        assert!(
            extras.soft_delete(7, &mut flags, TimeSec::new(10), TimeIntSec64::new(3), CAP).unwrap()
        );
        assert!(flags.extra() && flags.soft_deleted());
        assert!(!flags.readable(false));
        assert!(flags.readable(true));
        assert!(extras.delete(&7, &mut flags, TimeSec::new(12)).is_err());
        assert!(extras.delete(&7, &mut flags, TimeSec::new(13)).is_err());
        assert!(!flags.deleted());
        assert!(!extras.reclaim(&7, &mut flags, TimeSec::new(1000)));
        assert!(extras.delete(&7, &mut flags, TimeSec::new(14)).unwrap());
        assert!(!extras.delete(&7, &mut flags, TimeSec::new(14)).unwrap());
        assert!(!flags.readable(true));
        assert!(extras.reclaim(&7, &mut flags, TimeSec::new(14)));
        assert!(!flags.extra());
        assert!(flags.retired());
        assert!(extras.get(&7).is_none());
    }
    #[test]
    fn retries_do_not_extend_retention() {
        let mut extras = Extras::<_>::default();
        let mut flags = Flags::default();
        assert!(
            extras.soft_delete(7, &mut flags, TimeSec::new(10), TimeIntSec64::ZERO, CAP).unwrap()
        );
        assert!(
            !extras
                .soft_delete(7, &mut flags, TimeSec::new(100), TimeIntSec64::new(99), CAP)
                .unwrap()
        );
        assert_eq!(extras.get(&7).unwrap().retain_until, TimeSec::new(10));
    }
    #[test]
    fn invalid_retention_does_not_change_metadata() {
        for retention in [TimeIntSec64::MAX, TimeIntSec64::NONE, TimeIntSec64::new(2)] {
            let mut extras = Extras::<_>::default();
            let mut flags = Flags::default();
            assert!(
                extras
                    .soft_delete(7, &mut flags, TimeSec::new(u64::MAX - 1), retention, CAP)
                    .is_err()
            );
            assert_eq!(flags, Flags::default());
            assert!(extras.get(&7).is_none());
        }
    }
}
