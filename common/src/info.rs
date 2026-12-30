//! What an object is, as `object-info` and `create` answer it.
//!
//! ⚠️ **This is here because four places were counting the same positions
//! independently, and two of them were wrong** — §17.13.3's mistake, found by
//! §17.5g's benchmark measuring nothing. The DN built the row, the FE read it to
//! find a stream, `laws` read it to print it, and the benchmark chopped the answer
//! into fixed-width pieces to count how many objects were found. That last one
//! assumed **five** fields; the row had grown to **eight** when §17.12 added the
//! stream's first record. So it counted every object twice and nobody noticed,
//! because the number it produced was plausible.
//!
//! One shape, built and read here, makes that a compile error instead.

use crate::framing::Framing;
use crate::ids::{DiskId, DnId, EnId, ExtentId, ObjectId, RangeId, SnId, StreamId};
use crate::offset::{ECoff, ELoff, ERoff, OCoff, OEoff, OLoff, ORoff, SCoff, SLoff, SRoff};
use crate::placement::Expansion;
use crate::time::TimeSec;
use crate::wire::Arg;
use crate::wire::{Op, StructReader, StructWriter, checked_vec, structure};
use crate::{Error, Result};
use std::collections::HashMap;

/// An object as the DN describes it, at one of its streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Described {
    /// The object's own name, `(RangeId, ObjectId, CreateSec)`.
    ///
    /// ⚠️ **The path is not this** (Asserted, Bob, 2026-08-20): a path *points at* a name, and a
    /// user may repoint it as often as they like — so the path recycles freely while every
    /// incarnation it ever pointed at keeps a distinct name of its own (§17.35).
    pub object: ObjectName,
    /// The DN currently managing the range.
    pub dn: DnId,
    /// The stream this answer is about, **by its whole name**: the last one for an append,
    /// or the one holding a record for a read.
    ///
    /// ⚠️ **The name and not the id** (#109), because everything the FE does next — open an
    /// extent, seal one, locate a record — keys a stream at the SN by
    /// `(RangeId, StreamId, CreateSec)`, and the DN is the only tier holding all three.
    pub stream: StreamName,
    pub sn: SnId,
    pub keyed: bool,
    pub framing: Framing,
    /// The object-local number of that stream's first record, which is what makes
    /// an object's numbering continuous across the streams it is made of.
    pub first_record: ORoff,
    /// Present when this object is a sealed slice of a shared common-object stream.
    /// The shared stream and its current extent can still be open.
    pub packed: Option<PackedSlice>,
}

/// One sealed small object inside a shared stream and its physical extent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackedSlice {
    pub stream_record_offset: SRoff,
    pub records: SRoff,
    pub logical_length: SLoff,
    pub compressed_length: SCoff,
    pub extent: ExtentId,
    pub extent_created: TimeSec,
    /// The object's first logical byte within the backing EN extent. This is
    /// what ObjectInfo exposes so callers can distinguish packed object slices.
    pub extent_logical_offset: ELoff,
}

impl PackedSlice {
    pub fn write(self, payload: &mut StructWriter) {
        payload.sroff(self.stream_record_offset);
        payload.sroff(self.records);
        payload.sloff(self.logical_length);
        payload.scoff(self.compressed_length);
        payload.extent_id(self.extent);
        payload.time_sec(self.extent_created);
        payload.eloff(self.extent_logical_offset);
    }

    pub fn read(payload: &mut StructReader<'_>) -> Result<Self> {
        Ok(Self {
            stream_record_offset: payload.sroff()?,
            records: payload.sroff()?,
            logical_length: payload.sloff()?,
            compressed_length: payload.scoff()?,
            extent: payload.extent_id()?,
            extent_created: payload.time_sec()?,
            extent_logical_offset: payload.eloff()?,
        })
    }
}

impl Described {
    /// Fields per row on the wire. Public because a caller sizing a buffer wants it,
    /// and derived from the shape rather than written down twice.
    /// A described row is one self-contained argument on the wire.
    pub const ARGS: usize = 1;
    /// A row meaning "there is no such object", for a batch answer that must line up
    /// with the names it was asked about. A zero id is what marks it.
    ///
    /// ⚠️ §9.1.3.7 will retire this: once an answer may be short, lining up by
    /// position stops working and the answer has to say how many names it covered.
    pub fn missing() -> Vec<Arg> {
        vec![Self::missing_arg()]
    }

    pub fn missing_arg() -> Arg {
        let mut payload = StructWriter::with_capacity(7 * 8 + 3 * 4 + 2);
        payload.number_u64(0);
        payload.number_u32(ObjectId::NONE.get());
        payload.number_u64(0);
        payload.number_u64(0);
        payload.number_u64(0);
        payload.number_u32(0);
        payload.number_u64(0);
        payload.number_u64(0);
        payload.flag(false);
        payload.number_u8(0);
        payload.number_u32(0);
        payload.number_u64(0);
        payload.flag(false);
        payload.finish(Op::DescribedResp)
    }

    pub fn args(&self) -> Vec<Arg> {
        vec![self.arg()]
    }

    pub fn arg(&self) -> Arg {
        let (kind, width) = self.framing.wire();
        let mut payload = StructWriter::with_capacity(7 * 8 + 3 * 4 + 2);
        payload.range_id(self.object.range);
        payload.object_id(self.object.object);
        payload.time_sec(self.object.created);
        payload.dn_id(self.dn);
        payload.range_id(self.stream.range);
        payload.stream_id(self.stream.stream);
        payload.time_sec(self.stream.created);
        payload.sn_id(self.sn);
        payload.flag(self.keyed);
        payload.number_u8(kind);
        payload.number_u32(width);
        payload.oroff(self.first_record);
        payload.flag(self.packed.is_some());
        if let Some(packed) = self.packed {
            packed.write(&mut payload);
        }
        payload.finish(Op::DescribedResp)
    }

    /// And back, returning whatever followed it. `None` for a row marked missing,
    /// since a zero id is not an object.
    pub fn of_args(args: &[Arg]) -> Result<(Option<Described>, &[Arg])> {
        {
            let (mut payload, rest) = structure(args, Op::DescribedResp, "a described row")?;
            let object = ObjectName {
                range: payload.range_id()?,
                object: payload.object_id()?,
                created: payload.time_sec()?,
            };
            let dn = payload.dn_id()?;
            let stream = StreamName {
                range: payload.range_id()?,
                stream: payload.stream_id()?,
                created: payload.time_sec()?,
            };
            let sn = payload.sn_id()?;
            let keyed = payload.flag()?;
            let kind = payload.number_u8()?;
            let width = payload.number_u32()?;
            let first_record = payload.oroff()?;
            let packed =
                if payload.flag()? { Some(PackedSlice::read(&mut payload)?) } else { None };
            payload.done()?;
            if object.object.is_none() {
                return Ok((None, rest));
            }
            return Ok((
                Some(Described {
                    object,
                    dn,
                    stream,
                    sn,
                    keyed,
                    framing: Framing::of_wire(kind, width)?,
                    first_record,
                    packed,
                }),
                rest,
            ));
        }
    }

    /// Every row in an answer, in the order asked about. `None` where the name was
    /// not there.
    pub fn all_of_args(mut args: &[Arg]) -> Result<Vec<Option<Described>>> {
        let mut rows = Vec::with_capacity(args.len() / Described::ARGS);
        while !args.is_empty() {
            let (row, rest) = Described::of_args(args)?;
            rows.push(row);
            args = rest;
        }
        Ok(rows)
    }

    /// The argument slices for a prefix of rows, whether they are old flat rows
    /// or new self-contained values.
    pub fn some_of_args<'a>(mut args: &'a [Arg], count: u64) -> Result<Vec<&'a [Arg]>> {
        let mut rows = checked_vec(count, args.len())?;
        for _ in 0..count {
            let whole = args;
            let (_, rest) = Described::of_args(args)?;
            rows.push(&whole[..whole.len() - rest.len()]);
            args = rest;
        }
        Ok(rows)
    }
}

/// **No value given**, for the counts in an answer that may or may not know them.
///
/// At the top of the range rather than at zero, because zero is a count a stream can
/// legitimately have — §8.1.6.3's rule, and #90 is what putting it at zero costs.
pub const UNKNOWN: u64 = u64::MAX;

/// Sentinel for an absent index in the compact ObjectInfo response tables.
/// Every indexed table is limited to fewer than 2^16 entries, leaving u16::MAX
/// available as a sentinel.
pub const INDEX_NONE: u64 = u16::MAX as u64;

fn compact_index(value: u64, what: &str) -> Result<u16> {
    u16::try_from(value).map_err(|_| Error::new(format!("{what} exceeds the 16-bit index limit")))
}

fn compact_count(value: usize, what: &str) -> Result<u16> {
    u16::try_from(value).map_err(|_| Error::new(format!("{what} has at least 2^16 entries")))
}

fn compact_table_len(value: u64, what: &str) -> Result<usize> {
    if value > u64::from(u16::MAX) {
        return Err(Error::new(format!("{what} has at least 2^16 entries")));
    }
    usize::try_from(value).map_err(|_| Error::new(format!("{what} count does not fit in memory")))
}

/// The coordinate space of an ObjectInfo range. Unlike a read budget, these ranges
/// select metadata by the position of an extent reference in its containing object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InfoMetric {
    Records,
    Logical,
    Extents,
}

/// A half-open ObjectInfo range, `[start, start + length)`, in one coordinate space.
/// Extent ranges count references, so they can select zero-length extents. Record and
/// logical ranges naturally skip references that cover no records or bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InfoRange {
    pub metric: InfoMetric,
    pub start: u64,
    pub length: u64,
}

impl InfoRange {
    pub fn write(self, payload: &mut StructWriter) {
        payload.number_u8(match self.metric {
            InfoMetric::Records => 0,
            InfoMetric::Logical => 1,
            InfoMetric::Extents => 2,
        });
        payload.number_u64(self.start);
        payload.number_u64(self.length);
    }

    pub fn read(payload: &mut StructReader<'_>) -> Result<InfoRange> {
        let metric = match payload.number_u8()? {
            0 => InfoMetric::Records,
            1 => InfoMetric::Logical,
            2 => InfoMetric::Extents,
            other => return Err(Error::new(format!("no object-info metric of kind {other}"))),
        };
        Ok(InfoRange { metric, start: payload.number_u64()?, length: payload.number_u64()? })
    }

    pub fn end(self) -> u128 {
        u128::from(self.start) + u128::from(self.length)
    }

    /// The portion of an extent's span covered by this request, expressed in the
    /// selected coordinate space. A caller can use this to trim data after fetching
    /// complete extents for caching. The returned bounds are half-open and use u128
    /// so a range ending just beyond u64::MAX does not wrap or lose its last byte.
    pub fn clip(
        self,
        ordinal: u64,
        records: (u64, u64),
        logical: (u64, u64),
    ) -> Option<(u128, u128)> {
        if self.length == 0 {
            return None;
        }
        let (span_start, span_length) = match self.metric {
            InfoMetric::Records => records,
            InfoMetric::Logical => logical,
            InfoMetric::Extents => (ordinal, 1),
        };
        if span_length == 0 {
            return None;
        }
        let span_start = u128::from(span_start);
        let span_end = span_start + u128::from(span_length);
        let start = span_start.max(u128::from(self.start));
        let end = span_end.min(self.end());
        (start < end).then_some((start, end))
    }

    /// Whether an extent's span intersects this range. `ordinal` is its position in
    /// the object's extent-reference sequence; the other spans are in the selected
    /// coordinate space.
    pub fn intersects(self, ordinal: usize, records: (u64, u64), logical: (u64, u64)) -> bool {
        self.clip(ordinal as u64, records, logical).is_some()
    }
}

/// Append per-name range overrides to a BatchInfo request. Omitting an all-`None`
/// vector preserves the compact shared-want wire form used by ordinary batches.
pub fn write_batch_ranges(ranges: &[Option<InfoRange>], payload: &mut StructWriter) {
    if !ranges.iter().any(Option::is_some) {
        return;
    }
    payload.number_u64(ranges.len() as u64);
    for range in ranges {
        payload.flag(range.is_some());
        if let Some(range) = range {
            range.write(payload);
        }
    }
}

/// Read optional per-name range overrides; absent means the common Want range for
/// every name. The range count must match the name count to keep prefixes aligned.
pub fn read_batch_ranges(
    payload: &mut StructReader<'_>,
    count: usize,
    fallback: Option<InfoRange>,
) -> Result<Vec<Option<InfoRange>>> {
    if payload.remaining() == 0 {
        return Ok(vec![fallback; count]);
    }
    let encoded = usize::try_from(payload.number_u64()?)
        .map_err(|_| Error::new("batch range count does not fit in memory"))?;
    if encoded != count {
        return Err(Error::new(format!("batch has {count} names but {encoded} per-name ranges")));
    }
    let mut ranges = payload.checked_vec(encoded)?;
    for _ in 0..encoded {
        ranges.push(if payload.flag()? { Some(InfoRange::read(payload)?) } else { None });
    }
    Ok(ranges)
}

/// What an answer covered and what it did not tell you (§9.1.3.2).
///
/// **Complete in counts even when partial in detail**, which is what lets a caller
/// compute every remaining request by arithmetic instead of discovering them one at a
/// time. A count of `UNKNOWN` means *nobody asked* rather than *none*.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    /// Streams the object has, whether or not they are all described here.
    pub streams: StreamId,
    /// Stream rows that follow.
    pub given: StreamId,
    /// Extents across the streams described, or `UNKNOWN` when no SN was asked.
    pub extents: OEoff,
    /// Entries this answer spent, against the limit it was given (§9.1.3.7).
    pub entries: u64,
    /// The object-local record to ask from next, or `UNKNOWN` when nothing follows.
    pub next: ORoff,
    /// Aggregate object record count, when counts were requested.
    pub records: ORoff,
    /// Aggregate logical length, when counts were requested and known.
    pub logical: OLoff,
    /// Aggregate compressed length, when counts were requested and known.
    pub compressed: OCoff,
}

impl Shape {
    /// What an answer carrying no detail says: one object, nothing else asked about.
    pub fn plain() -> Shape {
        Shape {
            streams: StreamId::FIRST,
            given: StreamId::FIRST,
            extents: OEoff::NONE,
            entries: 1,
            next: ORoff::NONE,
            records: ORoff::NONE,
            logical: OLoff::NONE,
            compressed: OCoff::NONE,
        }
    }

    pub fn more(&self) -> bool {
        self.next != ORoff::NONE
    }

    pub fn args(&self) -> Vec<Arg> {
        vec![self.arg()]
    }

    pub fn arg(&self) -> Arg {
        let mut payload = StructWriter::with_capacity(8 * 8);
        // Preserve the existing 64-bit wire fields and UNKNOWN spelling.
        payload.number_u64(if self.streams.is_none() { UNKNOWN } else { self.streams.number() });
        payload.number_u64(self.given.number());
        payload.oeoff(self.extents);
        payload.number_u64(self.entries);
        payload.number_u64(self.next.number());
        payload.number_u64(self.records.number());
        payload.number_u64(self.logical.number());
        payload.number_u64(self.compressed.number());
        payload.finish(Op::ShapeResp)
    }

    pub fn of_args(args: &[Arg]) -> Result<(Shape, &[Arg])> {
        {
            let (mut payload, rest) = structure(args, Op::ShapeResp, "a shape")?;
            let shape = Shape {
                streams: match payload.number_u64()? {
                    UNKNOWN => StreamId::NONE,
                    count => StreamId::of_number(count)?,
                },
                given: StreamId::of_number(payload.number_u64()?)?,
                extents: payload.oeoff()?,
                entries: payload.number_u64()?,
                next: ORoff::of_number(payload.number_u64()?)?,
                records: ORoff::of_number(payload.number_u64()?)?,
                logical: OLoff::of_number(payload.number_u64()?)?,
                compressed: OCoff::of_number(payload.number_u64()?)?,
            };
            payload.done()?;
            return Ok((shape, rest));
        }
    }
}

/// A name that holds for ever: **who mints it, which one, and when**.
///
/// ⚠️ **Three parts, because the id alone was never the name** (Asserted, Bob, 2026-08-20). An id
/// has only to be unique among the things one minter makes in one second, which is what lets it be
/// 32 bits — and what makes recycling one safe, once #110's gate exists
/// (`A-NAME-IS-NEVER-REMINTED-IN-ITS-OWN-SECOND`).
///
/// **Sixteen bytes, like a GUID, and §17.34 measures the difference**: a list of these compresses
/// where a list of GUIDs cannot, and they carry fields a GUID would need stored beside it.
macro_rules! name {
    ($name:ident, $minter:ident, $minted:ty, $what:ident, $what_ty:ty, $mints:literal) => {
        #[doc = concat!("What names one of ", $mints, " for ever.")]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
        pub struct $name {
            pub $minter: $minted,
            pub $what: $what_ty,
            pub created: TimeSec,
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(
                    f,
                    concat!($mints, " {} of ", stringify!($minter), " {} made in second {}"),
                    self.$what, self.$minter, self.created
                )
            }
        }
    };
}

// ⚠️ **Scoped to the range and not to the DN**, both of them, because a range outlives the DN
// serving it. `routing::range_of_dn` stands in until ranges exist. And ⚠️ **`range` is not `sn`**:
// the range is *whose* a thing is, the SN is *where* it lives.
//
// ⚠️ **It is the *minting* range and it is not durable.** #75 makes the range a hint and the key
// the name, because a **split renames a range** — so this component says who handed the id out,
// which is unique for ever, and not where the thing lives now. A name identifies; it does not
// locate (§17.38.1).
name!(ObjectName, range, RangeId, object, ObjectId, "an object");
name!(StreamName, range, RangeId, stream, StreamId, "a stream");

/// What a caller believes it is addressing, when it has an opinion.
///
/// ⚠️ **Only where the answer does not already carry the name.** `object-info` returns an
/// object's name, so a caller can compare for itself and needs nothing here. A **read** answers
/// with blocks and a **append** with a receipt — neither says which object it was about, so a
/// caller holding a reference across a replacement is answered about a different object and
/// cannot tell (§17.36).
///
/// **Fixed width and always present**, three numbers after the path, with a zero object id
/// meaning *no opinion* — which is the sentinel `Described` already uses for a name that is not
/// there, and it avoids an optional group that a parser has to guess the presence of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Expecting(pub ObjectName);

impl Expecting {
    /// No opinion: whatever the path points at now.
    pub fn whatever() -> Expecting {
        Expecting(ObjectName::default())
    }

    pub fn of(name: ObjectName) -> Expecting {
        Expecting(name)
    }

    pub fn asked(&self) -> bool {
        self.0.object.is_some()
    }

    pub fn write(&self, payload: &mut StructWriter) {
        payload.nested(Op::Expecting, |payload| {
            payload.range_id(self.0.range);
            payload.object_id(self.0.object);
            payload.time_sec(self.0.created);
        });
    }

    pub fn read(payload: &mut StructReader<'_>) -> Result<Expecting> {
        payload.nested(Op::Expecting, "an expectation", |payload| {
            Ok(Expecting(ObjectName {
                range: payload.range_id()?,
                object: payload.object_id()?,
                created: payload.time_sec()?,
            }))
        })
    }

    /// Whether `found` is the object the caller meant. ⚠️ **True when nothing was asked**, so
    /// the default stays "whatever the path points at now" — which is what a path means, and
    /// what almost every caller wants.
    pub fn holds(&self, found: ObjectName) -> bool {
        !self.asked() || self.0 == found
    }
}

/// Policies shared by append and create requests.
///
/// A missing trailing byte means no flags, so older requests keep their meaning.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AppendFlags(u8);

impl AppendFlags {
    pub const NONE: Self = Self(0x00);
    pub const REQUIRE_EXISTS: Self = Self(0x01);
    pub const REQUIRE_NEW: Self = Self(0x02);
    pub const OVERWRITE: Self = Self(0x04);
    /// Store this as an object policy: deleting the object purges it immediately.
    pub const PURGE_ONLY: Self = Self(0x08);
    pub const SEAL: Self = Self(0x10);
    /// Return the append receipt and append metadata to the caller.
    /// This is request-local and must not be persisted as an object policy.
    pub const RETURN_METADATA: Self = Self(0x20);
    const ALL: u8 = Self::REQUIRE_EXISTS.0
        | Self::REQUIRE_NEW.0
        | Self::OVERWRITE.0
        | Self::PURGE_ONLY.0
        | Self::SEAL.0
        | Self::RETURN_METADATA.0;

    pub fn from_bits(bits: u8) -> Result<Self> {
        if bits & !Self::ALL != 0 {
            return Err(Error::new("unknown append flag bits"));
        }
        let flags = Self(bits);
        flags.validate()?;
        Ok(flags)
    }

    pub fn bits(self) -> u8 {
        self.0
    }

    pub fn require_exists(self) -> bool {
        self.0 & Self::REQUIRE_EXISTS.0 != 0
    }

    pub fn require_new(self) -> bool {
        self.0 & Self::REQUIRE_NEW.0 != 0
    }

    pub fn overwrite(self) -> bool {
        self.0 & Self::OVERWRITE.0 != 0
    }

    pub fn purge_only(self) -> bool {
        self.0 & Self::PURGE_ONLY.0 != 0
    }

    pub fn seal(self) -> bool {
        self.0 & Self::SEAL.0 != 0
    }

    pub fn return_metadata(self) -> bool {
        self.0 & Self::RETURN_METADATA.0 != 0
    }

    /// Flags that describe persistent object policy, with response preferences removed.
    pub fn object_policy(self) -> Self {
        Self(self.0 & !Self::RETURN_METADATA.0)
    }

    pub fn write(self, payload: &mut StructWriter) {
        if self.0 != 0 {
            payload.number_u8(self.0);
        }
    }

    pub fn read(payload: &mut StructReader<'_>) -> Result<Self> {
        if payload.remaining() == 0 {
            Ok(Self::default())
        } else {
            Self::from_bits(payload.number_u8()?)
        }
    }

    fn validate(self) -> Result<()> {
        if self.require_exists() && self.require_new() {
            return Err(Error::new("require-exists and require-new are mutually exclusive"));
        }
        if self.require_new() && self.overwrite() {
            return Err(Error::new("require-new and overwrite are mutually exclusive"));
        }
        Ok(())
    }
}

impl std::ops::BitOr for AppendFlags {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        Self(self.0 | rhs.0)
    }
}

impl std::ops::BitOrAssign for AppendFlags {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

/// One object a create asks for: a name, a flavour, and a framing.
///
/// ⚠️ **Here rather than in `dn`, on §17.13.3's rule.** A batch create has to be *divided* by
/// the FE before any DN sees it (#98), which means the FE cuts the request into objects — and
/// two processes counting argument positions independently is how §17.19 went wrong. One
/// shape, one `ARGS`, one place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wanted {
    pub name: String,
    pub keyed: bool,
    pub framing: Framing,
}

impl Wanted {
    /// Write one create record into a command-owned payload.
    pub fn write(&self, payload: &mut StructWriter) {
        let (kind, width) = self.framing.wire();
        payload.text(&self.name);
        payload.flag(self.keyed);
        payload.number_u8(kind);
        payload.number_u32(width);
    }

    pub fn read(payload: &mut StructReader<'_>) -> Result<Wanted> {
        Ok(Wanted {
            name: payload.text()?,
            keyed: payload.flag()?,
            framing: Framing::of_wire(payload.number_u8()?, payload.number_u32()?)?,
        })
    }
}

/// What a stream has come to: the sizes a user asks for and none of the addressing.
///
/// ⚠️ **Sums, so `u64` — unlike `Filled`, whose measures are one extent's and fit 32 bits.**
/// A stream is many extents, so its logical total passes 4 GB in the second one.
///
/// Logical bytes are exact for a sealed stream and as-of for a growing one.
/// Compressed bytes are as-of even after sealing because storage can be rewritten.
/// A growing stream is only ever a point in time. `records` is the exception —
/// it stays `UNKNOWN` while a stream grows rather than going stale, because §4.5's exact
/// count is what addressing runs on and a *stale record count is a wrong read*, where a
/// stale byte count is only a slightly wrong listing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Totals {
    pub extents: ExtentId,
    pub logical: SLoff,
    pub compressed: SCoff,
}

impl Totals {
    /// Nothing known yet: a stream nobody has asked an SN about.
    pub fn unknown() -> Totals {
        Totals { extents: ExtentId::NONE, logical: SLoff::NONE, compressed: SCoff::NONE }
    }

    /// Bytes the user is charged for. ⚠️ See `Filled::physical`: `expansion` is the storage
    /// class's ratio, never a count of the copies that happen to exist.
    pub fn physical(&self, expansion: Expansion) -> u64 {
        match self.compressed {
            SCoff::NONE => UNKNOWN,
            compressed => expansion.bytes(compressed.number()),
        }
    }
}

/// Final record count and sizes of a sealed stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamDone {
    pub records: SRoff,
    pub totals: Totals,
}

impl StreamDone {
    /// The known totals for a stream sealed before its first append.
    pub const fn empty() -> Self {
        Self {
            records: SRoff::ZERO,
            totals: Totals {
                extents: ExtentId::FIRST,
                logical: SLoff::ZERO,
                compressed: SCoff::ZERO,
            },
        }
    }

    pub fn write(self, payload: &mut StructWriter) {
        payload.sroff(self.records);
        payload.extent_id(self.totals.extents);
        payload.sloff(self.totals.logical);
        payload.scoff(self.totals.compressed);
    }

    pub fn read(payload: &mut StructReader<'_>) -> Result<Self> {
        let done = Self {
            records: payload.sroff()?,
            totals: Totals {
                extents: payload.extent_id()?,
                logical: payload.sloff()?,
                compressed: payload.scoff()?,
            },
        };
        if done.records.is_none()
            || done.totals.extents.is_none()
            || done.totals.logical.is_none()
            || done.totals.compressed.is_none()
        {
            return Err(Error::new("sealed stream has unknown totals"));
        }
        Ok(done)
    }

    pub fn arg(self) -> Arg {
        let mut payload = StructWriter::new();
        self.write(&mut payload);
        payload.finish(Op::StreamDone)
    }

    pub fn of_args(args: &[Arg]) -> Result<(Self, &[Arg])> {
        let (mut payload, rest) = structure(args, Op::StreamDone, "a sealed stream")?;
        let done = Self::read(&mut payload)?;
        payload.done()?;
        Ok((done, rest))
    }
}

/// One of an object's streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamRow {
    pub stream: StreamId,
    pub sn: SnId,
    /// The object-local number of this stream's first record.
    pub first_record: ORoff,
    /// The object's logical byte offset where this stream begins.
    pub first_logical: OLoff,
    /// The object's extent-reference ordinal where this stream begins.
    pub first_extent: OEoff,
    /// The stream-local record corresponding to `first_record`. Usually zero;
    /// packed objects start at a record offset inside their shared stream.
    pub stream_record_offset: SRoff,
    /// Records in it once sealed, and **`UNKNOWN` while it is the one being appended
    /// to** — how far that one reaches is not the DN's to say (§6.3).
    pub records: SRoff,
    /// The second the stream was made. The DN's own, so always exact.
    pub created: TimeSec,
    /// What it has come to. `extents` is here rather than in the row proper because the
    /// three travel together and mean the same thing about staleness.
    pub totals: Totals,
    /// Extent rows that follow this one. ⚠️ **The answer is interleaved** — a stream then
    /// its extents, repeated — so a reader never attributes extents to a stream by
    /// position, which is §17.19's defect.
    pub given: ExtentId,
}

impl StreamRow {
    /// The extent's object-logical start. For a packed object the only extent is
    /// shared with other objects; its object-relative start is zero, while the
    /// permitted physical offset is `PackedSlice.extent_logical_offset`.
    pub fn object_logical_start(&self, extent: &ExtentRow, packed: Option<PackedSlice>) -> OLoff {
        if packed.is_some() {
            return OLoff::ZERO;
        }
        self.first_logical.plus(OLoff::from_stream(extent.first_logical)).unwrap_or(OLoff::MAX)
    }

    /// The extent's object-wide reference ordinal. A packed small object has one
    /// reference regardless of the shared stream's physical extent ordinal.
    pub fn object_extent_ordinal(&self, extent: &ExtentRow, packed: Option<PackedSlice>) -> u64 {
        if packed.is_some() {
            0
        } else if self.first_extent.is_none() {
            UNKNOWN
        } else {
            self.first_extent.number().saturating_add(extent.ordinal)
        }
    }

    pub fn args(&self) -> Vec<Arg> {
        vec![self.arg()]
    }

    pub fn arg(&self) -> Arg {
        let mut payload = StructWriter::with_capacity(8 * 8 + 3 * 4);
        payload.stream_id(self.stream);
        payload.sn_id(self.sn);
        payload.oroff(self.first_record);
        payload.oloff(self.first_logical);
        payload.oeoff(self.first_extent);
        payload.sroff(self.stream_record_offset);
        payload.sroff(self.records);
        payload.time_sec(self.created);
        payload.extent_id(self.totals.extents);
        payload.sloff(self.totals.logical);
        payload.scoff(self.totals.compressed);
        payload.number_u64(self.given.number());
        payload.finish(Op::StreamRowResp)
    }

    pub fn of_args(args: &[Arg]) -> Result<(StreamRow, &[Arg])> {
        let (mut payload, rest) = structure(args, Op::StreamRowResp, "a stream row")?;
        let row = StreamRow {
            stream: payload.stream_id()?,
            sn: payload.sn_id()?,
            first_record: payload.oroff()?,
            first_logical: payload.oloff()?,
            first_extent: payload.oeoff()?,
            stream_record_offset: payload.sroff()?,
            records: payload.sroff()?,
            created: payload.time_sec()?,
            totals: Totals {
                extents: payload.extent_id()?,
                logical: payload.sloff()?,
                compressed: payload.scoff()?,
            },
            given: ExtentId::of_number(payload.number_u64()?)?,
        };
        payload.done()?;
        Ok((row, rest))
    }

    /// `given` rows, and whatever followed them.
    pub fn some_of_args(args: &[Arg], given: u64) -> Result<(Vec<StreamRow>, &[Arg])> {
        let mut rows = checked_vec(given, args.len())?;
        let mut rest = args;
        for _ in 0..given {
            let (row, after) = StreamRow::of_args(rest)?;
            rows.push(row);
            rest = after;
        }
        Ok((rows, rest))
    }
}

/// One extent of a stream, and everything a caller needs to build a hint from it
/// (§8.1.1a-10, #61).
///
/// ⚠️ **There is no `sealed` flag, deliberately.** Whether an extent is sealed is
/// exactly whether its record count is known — an open extent reaches further with
/// every append, so the SN cannot say — and carrying the same fact twice invites the
/// two copies to disagree. §18.1's rule: do not make a dimension out of something
/// another dimension already determines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtentRow {
    /// The SN that created it, which with the id and the second is its whole name
    /// (§4.6.3) — and the second is what makes a stale hint fail loudly.
    pub sn: SnId,
    pub id: ExtentId,
    pub created: TimeSec,
    /// Its first record within the stream, at every tier. Add the parent
    /// StreamRow.first_record only when an object-relative position is needed.
    pub first_record: SRoff,
    /// Its first logical byte within the stream. ObjectInfo combines this with the
    /// containing StreamRow's `first_logical` to locate it in the object.
    pub first_logical: SLoff,
    /// Its zero-based extent-reference ordinal within the stream.
    pub ordinal: u64,
    /// Records in it, or `UNKNOWN` while it is the one being appended to — which is
    /// also what says it is not sealed.
    pub records: ERoff,
    /// Logical bytes, or `UNKNOWN` while it is open.
    ///
    /// ⚠️ **All three of §9.1.3.6's measures are here on purpose.** A caller budgeting
    /// in logical bytes cannot plan from a compressed length, and one that wants to
    /// bound a range *inside* an extent needs that extent's base in the space it means
    /// to bound (§9.1.3.5.4). Two of three would silently make one of the three
    /// budgets unplannable.
    pub logical: ELoff,
    /// Compressed bytes, or `UNKNOWN` while it is open.
    pub length: ECoff,
    /// The disks holding its instances, primary first, each as `(EnId, DiskId)`.
    pub disks: Vec<(EnId, DiskId)>,
    /// The exact portion of this extent selected by a bounded ObjectInfo request.
    /// Logical and record offsets are extent-local; extent metric selections carry
    /// the object-wide ordinal. This is separate from the full extent metadata so
    /// callers can cache the extent while exposing only the authorized slice.
    pub selected: Option<InfoRange>,
}

impl ExtentRow {
    pub fn sealed(&self) -> bool {
        self.records != ERoff::NONE
    }

    /// The exact bytes of this physical extent that belong to this object and a
    /// logical-byte request. Returned offsets are extent-local, so a caller may
    /// cache a wider block but must only expose this slice to the user. A packed
    /// small object starts at its recorded offset inside the shared extent.
    pub fn clip_logical_read(
        &self,
        stream: &StreamRow,
        packed: Option<PackedSlice>,
        range: InfoRange,
    ) -> Option<(u64, u64)> {
        if range.metric != InfoMetric::Logical {
            return None;
        }
        let object_start = stream.object_logical_start(self, packed).number();
        let object_length = match packed {
            Some(slice) => slice.logical_length.number(),
            None if self.logical.is_some() => u64::from(self.logical.get()),
            None => return None,
        };
        let ordinal = stream.object_extent_ordinal(self, packed);
        let (start, end) = range.clip(ordinal, (0, 0), (object_start, object_length))?;
        let extent_start = packed.map_or(0, |slice| u64::from(slice.extent_logical_offset.get()));
        Some((extent_start + (start - u128::from(object_start)) as u64, (end - start) as u64))
    }

    /// The exact extent-local selection represented by a bounded object range.
    /// An open extent still reports its permitted start, with `UNKNOWN` length until
    /// EN supplies the current block boundary.
    pub fn selected_by(
        &self,
        stream: &StreamRow,
        packed: Option<PackedSlice>,
        range: InfoRange,
    ) -> Option<InfoRange> {
        let ordinal = stream.object_extent_ordinal(self, packed);
        match range.metric {
            InfoMetric::Logical => {
                let (start, length) = if self.logical.is_none() && packed.is_none() {
                    let extent_start = stream.object_logical_start(self, None).number();
                    if range.length == 0 || range.end() <= u128::from(extent_start) {
                        return None;
                    }
                    (range.start.max(extent_start).saturating_sub(extent_start), UNKNOWN)
                } else {
                    self.clip_logical_read(stream, packed, range)?
                };
                Some(InfoRange { metric: InfoMetric::Logical, start, length })
            }
            InfoMetric::Records => {
                let first = if packed.is_some() {
                    0
                } else {
                    stream.first_record.number().saturating_add(
                        self.first_record
                            .number()
                            .saturating_sub(stream.stream_record_offset.number()),
                    )
                };
                let records = match packed {
                    Some(slice) => u64::from(slice.records.get()),
                    None if self.records.is_none() => {
                        if range.length == 0 || range.end() <= u128::from(first) {
                            return None;
                        }
                        return Some(InfoRange {
                            metric: InfoMetric::Records,
                            start: range.start.max(first).saturating_sub(first),
                            length: UNKNOWN,
                        });
                    }
                    None => u64::from(self.records.get()),
                };
                let (start, end) = range.clip(ordinal, (first, records), (0, 0))?;
                Some(InfoRange {
                    metric: InfoMetric::Records,
                    start: (start - u128::from(first)) as u64,
                    length: (end - start) as u64,
                })
            }
            InfoMetric::Extents => {
                if ordinal == UNKNOWN {
                    return None;
                }
                range.clip(ordinal, (0, 0), (0, 0))?;
                Some(InfoRange { metric: InfoMetric::Extents, start: ordinal, length: 1 })
            }
        }
    }

    /// Whether this extent contributes data or a reference to an ObjectInfo range.
    /// Open extents have unknown lengths, so any non-empty range reaching their
    /// starting position includes them; an extent-number range can also select a
    /// sealed zero-length extent.
    pub fn intersects_object_range(
        &self,
        stream: &StreamRow,
        packed: Option<PackedSlice>,
        range: InfoRange,
    ) -> bool {
        let ordinal = stream.object_extent_ordinal(self, packed);
        let record_start = if packed.is_some() {
            0
        } else {
            stream.first_record.number().saturating_add(
                self.first_record.number().saturating_sub(stream.stream_record_offset.number()),
            )
        };
        let logical_start = stream.object_logical_start(self, packed).number();
        match range.metric {
            InfoMetric::Records => match packed {
                Some(slice) => range.intersects(
                    ordinal as usize,
                    (0, slice.records.number()),
                    (logical_start, 0),
                ),
                None if self.records.is_none() => range.end() > u128::from(record_start),
                None => range.intersects(
                    ordinal as usize,
                    (record_start, self.records.number()),
                    (logical_start, 0),
                ),
            },
            InfoMetric::Logical => match packed {
                Some(slice) => range.intersects(
                    ordinal as usize,
                    (0, 0),
                    (logical_start, slice.logical_length.number()),
                ),
                None if self.logical.is_none() => range.end() > u128::from(logical_start),
                None => range.intersects(
                    ordinal as usize,
                    (0, 0),
                    (logical_start, u64::from(self.logical.get())),
                ),
            },
            InfoMetric::Extents => range.intersects(ordinal as usize, (0, 0), (0, 0)),
        }
    }

    pub fn args(&self) -> Vec<Arg> {
        let mut payload = StructWriter::new();
        payload.sn_id(self.sn);
        payload.extent_id(self.id);
        payload.time_sec(self.created);
        payload.sroff(self.first_record);
        payload.sloff(self.first_logical);
        payload.number_u64(self.ordinal);
        payload.eroff(self.records);
        payload.eloff(self.logical);
        payload.ecoff(self.length);
        payload.number_u32(self.disks.len() as u32);
        for (en, disk) in &self.disks {
            payload.en_id(*en);
            payload.disk_id(*disk);
        }
        payload.flag(self.selected.is_some());
        if let Some(selected) = self.selected {
            payload.number_u8(match selected.metric {
                InfoMetric::Records => 0,
                InfoMetric::Logical => 1,
                InfoMetric::Extents => 2,
            });
            payload.number_u64(selected.start);
            payload.number_u64(selected.length);
        }
        vec![payload.finish(Op::ExtentRowResp)]
    }

    pub fn of_args(args: &[Arg]) -> Result<(ExtentRow, &[Arg])> {
        let (mut payload, rest) = structure(args, Op::ExtentRowResp, "an extent row")?;
        let sn = payload.sn_id()?;
        let id = payload.extent_id()?;
        let created = payload.time_sec()?;
        let first_record = payload.sroff()?;
        let first_logical = payload.sloff()?;
        let ordinal = payload.number_u64()?;
        let records = payload.eroff()?;
        let logical = payload.eloff()?;
        let length = payload.ecoff()?;
        let count = payload.number_u32()?;
        let mut disks = payload.checked_vec(count)?;
        for _ in 0..count {
            disks.push((payload.en_id()?, payload.disk_id()?));
        }
        let selected = if payload.flag()? {
            let metric = match payload.number_u8()? {
                0 => InfoMetric::Records,
                1 => InfoMetric::Logical,
                2 => InfoMetric::Extents,
                other => return Err(Error::new(format!("no object-info metric of kind {other}"))),
            };
            Some(InfoRange { metric, start: payload.number_u64()?, length: payload.number_u64()? })
        } else {
            None
        };
        payload.done()?;
        Ok((
            ExtentRow {
                sn,
                id,
                created,
                first_record,
                first_logical,
                ordinal,
                records,
                logical,
                length,
                disks,
                selected,
            },
            rest,
        ))
    }

    pub fn some_of_args(args: &[Arg], given: u64) -> Result<(Vec<ExtentRow>, &[Arg])> {
        let mut rows = checked_vec(given, args.len())?;
        let mut rest = args;
        for _ in 0..given {
            let (row, after) = ExtentRow::of_args(rest)?;
            rows.push(row);
            rest = after;
        }
        Ok((rows, rest))
    }
}

/// Trim a detailed object answer in record order, keeping counts independent of row limits.
/// Both DN and FE use this final boundary check after collecting independently bounded replies.
pub fn limit_object_info(args: &[Arg], limit: u64) -> Result<Vec<Arg>> {
    if limit == 0 {
        return Err(Error::new("an object summary needs at least one entry"));
    }
    let (mut shape, rest) = Shape::of_args(args)?;
    let (described, mut rest) = Described::of_args(rest)?;
    let mut body = Vec::new();
    let mut entries = 1;
    let mut streams = 0;
    let mut stopped = false;
    for _ in 0..shape.given.number() {
        let (mut stream, after) = StreamRow::of_args(rest)?;
        let (extents, after) = ExtentRow::some_of_args(after, stream.given.number())?;
        rest = after;
        if stopped {
            continue;
        }
        if entries == limit {
            shape.next = shape.next.min(stream.first_record);
            stopped = true;
            continue;
        }
        entries += 1;
        streams += 1;
        let take = extents.len().min((limit - entries) as usize);
        if let Some(omitted) = extents.get(take) {
            let next = stream.first_record.plus(ORoff::from_stream(omitted.first_record))?;
            shape.next = shape.next.min(next);
            stopped = true;
        }
        stream.given = ExtentId::of_number(take as u64)?;
        body.push(stream.arg());
        for extent in extents.iter().take(take) {
            body.extend(extent.args());
        }
        entries += take as u64;
    }
    if !rest.is_empty() {
        return Err(Error::new("object summary has trailing arguments"));
    }
    shape.given = StreamId::of_number(streams)?;
    shape.entries = entries;
    let mut out = shape.args();
    out.push(described.map_or_else(Described::missing_arg, |row| row.arg()));
    out.extend(body);
    Ok(out)
}

/// What a batch answer covered, and where to carry on.
///
/// ⚠️ **This replaces lining up by position** (§9.1.3.7). The old answer padded a missing
/// name with a zero-id row so that the *n*th row was the *n*th name; once an answer may
/// stop early, position is not enough, and a caller reading it the old way would
/// silently attribute one object's metadata to a different name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Batch {
    /// Names the request held.
    pub asked: u64,
    /// Names described. **Always a prefix of the request**, so what is missing is a
    /// suffix and the caller need only slice its own list.
    pub given: u64,
    /// Entries the whole answer spent, against the limit (§9.1.3.7).
    pub entries: u64,
    /// Index of the first name not described, or `UNKNOWN` when all were.
    ///
    /// **An index rather than a name**, because the caller already holds the list and an
    /// index is what it needs to slice it — and because a name would have to be repeated
    /// in an answer that is trying to be smaller.
    pub next: u64,
}

impl Batch {
    pub fn args(&self) -> Vec<Arg> {
        let mut payload = StructWriter::with_capacity(4 * 8);
        payload.number_u64(self.asked);
        payload.number_u64(self.given);
        payload.number_u64(self.entries);
        payload.number_u64(self.next);
        vec![payload.finish(Op::BatchResp)]
    }

    pub fn of_args(args: &[Arg]) -> Result<(Batch, &[Arg])> {
        let (mut payload, rest) = structure(args, Op::BatchResp, "a batch")?;
        let batch = Batch {
            asked: payload.number_u64()?,
            given: payload.number_u64()?,
            entries: payload.number_u64()?,
            next: payload.number_u64()?,
        };
        payload.done()?;
        Ok((batch, rest))
    }

    pub fn more(&self) -> bool {
        self.next != UNKNOWN
    }

    /// One name's arguments at a time, from the body of a levelled batch answer.
    ///
    /// ⚠️ **Slices rather than parses.** A batch that came from several DNs has to be put
    /// back together in the caller's order (§9.1.3.12), and re-encoding every row to do that
    /// would mean the merge and the DN could disagree about the wire — §17.19's defect,
    /// which cost an afternoon. Handing back the untouched arguments cannot.
    ///
    /// Each name is a `Shape`, an object row, then the stream rows the shape says, each
    /// with the extents *its* row says. Only for the levelled form: a batch asked for no
    /// detail at all answers with bare object rows and `Described::all_of_args` reads those.
    pub fn pieces(mut args: &[Arg], count: u64) -> Result<Vec<&[Arg]>> {
        let mut out = checked_vec(count, args.len())?;
        for _ in 0..count {
            let whole = args;
            let (shape, mut rest) = Shape::of_args(args)?;
            let (_, after) = Described::of_args(rest)?;
            rest = after;
            for _ in 0..shape.given.number() {
                let (row, after) = StreamRow::of_args(rest)?;
                rest = after;
                for _ in 0..row.given.number() {
                    rest = ExtentRow::of_args(rest)?.1;
                }
            }
            out.push(&whole[..whole.len() - rest.len()]);
            args = rest;
        }
        Ok(out)
    }
}

/// Several streams to describe in one ask, which is what makes `batch-object-info`
/// batch all the way down.
///
/// ⚠️ **One ask per stream would defeat the point.** §1.4.0 measures nine tenths of an
/// unbatched request's cost as messaging, and a batch of a thousand objects can hold a
/// thousand streams — so asking per stream would put the DN's fan-out exactly where
/// §1.4.0 says the cost is. The limit is **shared across the whole ask**, because
/// §9.1.3.7's limit is one number over the answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listing {
    /// Entries the whole answer may carry, over every stream in it.
    pub limit: u64,
    /// Whether extent rows should include their `(EnId, DiskId)` instance lists.
    pub instances: bool,
    /// `(name, stream-local start position to describe from)`, in order.
    ///
    /// ⚠️ **A whole name per stream, not an id against one shared range.** A batch may
    /// name streams of different ranges — and once ranges split and move (#75) it routinely
    /// will — so the range travels with each entry rather than once at the front.
    pub at: Vec<(StreamName, ListingStart)>,
}

/// A start position for listing one stream's extents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ListingStart {
    Record(SRoff),
    Logical(SLoff),
    /// Zero-based extent-reference position. This is useful for extent-number
    /// range queries and skips record/logical search when only references matter.
    Ordinal(u64),
}

impl ListingStart {
    fn write(self, payload: &mut StructWriter) {
        match self {
            ListingStart::Record(record) => {
                payload.number_u8(0);
                payload.sroff(record);
            }
            ListingStart::Logical(offset) => {
                payload.number_u8(1);
                payload.sloff(offset);
            }
            ListingStart::Ordinal(ordinal) => {
                payload.number_u8(2);
                payload.number_u64(ordinal);
            }
        }
    }

    fn read(payload: &mut StructReader<'_>) -> Result<Self> {
        match payload.number_u8()? {
            0 => Ok(ListingStart::Record(payload.sroff()?)),
            1 => Ok(ListingStart::Logical(payload.sloff()?)),
            2 => Ok(ListingStart::Ordinal(payload.number_u64()?)),
            other => Err(Error::new(format!("unknown stream-listing start kind {other}"))),
        }
    }
}

impl Listing {
    pub fn write_payload(&self, payload: &mut StructWriter) {
        payload.number_u64(self.limit);
        payload.flag(self.instances);
        payload.number_u32(self.at.len() as u32);
        for (name, from) in &self.at {
            payload.number_u64(name.range.get());
            payload.number_u32(name.stream.get());
            payload.number_u64(name.created.number());
            from.write(payload);
        }
    }

    pub fn read_payload(payload: &mut StructReader<'_>) -> Result<Listing> {
        let limit = payload.number_u64()?;
        let instances = payload.flag()?;
        let count = payload.number_u32()?;
        let mut at = payload.checked_vec(count)?;
        for _ in 0..count {
            at.push((
                StreamName {
                    range: RangeId::new(payload.number_u64()?),
                    stream: StreamId::new(payload.number_u32()?),
                    created: TimeSec::new(payload.number_u64()?),
                },
                ListingStart::read(payload)?,
            ));
        }
        Ok(Listing { limit, instances, at })
    }
}

/// One stream-local interval requested by a batch range lookup. The optional end is
/// exclusive; `None` means the current end of the stream. Different metrics are
/// resolved to extent ordinals by the SN before any ranges are sorted or merged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentRangeQuery {
    pub id: u64,
    pub name: StreamName,
    pub start: ListingStart,
    pub end: Option<ListingStart>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtentRangeRequest {
    pub limit: u64,
    pub instances: bool,
    pub at: Vec<ExtentRangeQuery>,
}

impl ExtentRangeRequest {
    pub fn write_payload(&self, payload: &mut StructWriter) {
        payload.number_u64(self.limit);
        payload.flag(self.instances);
        payload.number_u32(self.at.len() as u32);
        for query in &self.at {
            payload.number_u64(query.id);
            payload.number_u64(query.name.range.get());
            payload.number_u32(query.name.stream.get());
            payload.number_u64(query.name.created.number());
            query.start.write(payload);
            payload.flag(query.end.is_some());
            if let Some(end) = query.end {
                end.write(payload);
            }
        }
    }

    pub fn read_payload(payload: &mut StructReader<'_>) -> Result<Self> {
        let limit = payload.number_u64()?;
        let instances = payload.flag()?;
        let count = payload.number_u32()?;
        let mut at = payload.checked_vec(count)?;
        for _ in 0..count {
            let id = payload.number_u64()?;
            let name = StreamName {
                range: RangeId::new(payload.number_u64()?),
                stream: StreamId::new(payload.number_u32()?),
                created: TimeSec::new(payload.number_u64()?),
            };
            let start = ListingStart::read(payload)?;
            let end = if payload.flag()? { Some(ListingStart::read(payload)?) } else { None };
            if end.is_some_and(|end| std::mem::discriminant(&end) != std::mem::discriminant(&start))
            {
                return Err(Error::new("extent range endpoints use different metrics"));
            }
            at.push(ExtentRangeQuery { id, name, start, end });
        }
        Ok(Self { limit, instances, at })
    }
}

/// A point in a stream range's extent slice. `extent` is relative to that slice;
/// `offset` is one extent-local record or logical position. For extent-number
/// ranges, it has no offset and `extent` is the boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentPoint {
    /// Index into the range's extent-reference slice. The end point may equal
    /// the reference count to represent the exclusive end of an extent range.
    pub extent: u16,
    pub offset: ExtentOffset,
}

impl Default for ExtentPoint {
    fn default() -> Self {
        Self { extent: 0, offset: ExtentOffset::None }
    }
}

/// One extent-local position, retaining its four-byte coordinate-space type.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ExtentOffset {
    Record(ERoff),
    Logical(ELoff),
    #[default]
    None,
}

impl ExtentOffset {
    fn wire_value(self, metric: InfoMetric) -> Result<u32> {
        match (metric, self) {
            (InfoMetric::Records, Self::Record(offset)) => Ok(offset.get()),
            (InfoMetric::Logical, Self::Logical(offset)) => Ok(offset.get()),
            (_, Self::None) => Ok(0),
            _ => Err(Error::new("extent-local offset type does not match its metric")),
        }
    }

    fn from_wire(metric: InfoMetric, value: u32) -> Self {
        match metric {
            InfoMetric::Records => Self::Record(ERoff::new(value)),
            InfoMetric::Logical => Self::Logical(ELoff::new(value)),
            InfoMetric::Extents => Self::None,
        }
    }

    pub fn is_nonzero(self) -> bool {
        match self {
            Self::Record(offset) => offset.get() != 0,
            Self::Logical(offset) => offset.get() != 0,
            Self::None => false,
        }
    }
}

/// Metadata shared by every reference to one `(StreamId, ExtentId)` in a result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtentInfo {
    pub id: ExtentId,
    pub created: TimeSec,
    pub records: ERoff,
    pub logical: ELoff,
    pub length: ECoff,
    pub disks: Vec<(EnId, DiskId)>,
}

impl ExtentInfo {
    fn arg(&self) -> Arg {
        let mut payload = StructWriter::new();
        payload.extent_id(self.id);
        payload.time_sec(self.created);
        payload.eroff(self.records);
        payload.eloff(self.logical);
        payload.ecoff(self.length);
        payload.number_u32(self.disks.len() as u32);
        for (en, disk) in &self.disks {
            payload.en_id(*en);
            payload.disk_id(*disk);
        }
        payload.finish(Op::ExtentInfoResp)
    }

    fn of_args(args: &[Arg]) -> Result<(Self, &[Arg])> {
        let (mut payload, rest) = structure(args, Op::ExtentInfoResp, "an extent info")?;
        let id = payload.extent_id()?;
        let created = payload.time_sec()?;
        let records = payload.eroff()?;
        let logical = payload.eloff()?;
        let length = payload.ecoff()?;
        let count = payload.number_u32()?;
        let mut disks = payload.checked_vec(count)?;
        for _ in 0..count {
            disks.push((payload.en_id()?, payload.disk_id()?));
        }
        payload.done()?;
        Ok((ExtentInfo { id, created, records, logical, length, disks }, rest))
    }
}

/// One occurrence of an extent info in a stream. Repeated extent IDs use the same
/// ExtentInfo row and distinct reference rows, preserving their stream positions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentReference {
    pub extent_info: u64,
    pub first_record: SRoff,
    pub first_logical: SLoff,
    pub ordinal: u64,
}

impl ExtentReference {
    fn arg(self) -> Result<Arg> {
        let mut payload = StructWriter::new();
        payload.number_u16(compact_index(self.extent_info, "extent-info index")?);
        Ok(payload.finish(Op::ExtentReferenceResp))
    }

    fn of_args(args: &[Arg]) -> Result<(Self, &[Arg])> {
        let (mut payload, rest) = structure(args, Op::ExtentReferenceResp, "an extent reference")?;
        let reference = Self {
            extent_info: u64::from(payload.number_u16()?),
            first_record: SRoff::ZERO,
            first_logical: SLoff::ZERO,
            ordinal: 0,
        };
        payload.done()?;
        Ok((reference, rest))
    }
}

/// A coalesced extent-reference run. Stream and reference indexes are implicit in
/// the ordered stream/range tables. The bases plus extent totals reconstruct each
/// reference's stream-local record and logical position. The wire carries only the
/// bases, ordinal, reference count, and a continuation bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamExtentRange {
    pub stream: u64,
    pub first_ordinal: u64,
    pub first_reference: u64,
    pub references: u64,
    /// The stream-local position of the first reference in each metric.
    pub first_record: SRoff,
    pub first_logical: SLoff,
    /// The next stream-local extent ordinal, or `UNKNOWN` when this range is complete.
    pub next_ordinal: u64,
    /// The stream-local record at `next_ordinal`, or `NONE` when complete.
    pub next_record: SRoff,
}

impl StreamExtentRange {
    fn arg(self) -> Result<Arg> {
        let mut payload = StructWriter::new();
        payload.number_u64(self.first_ordinal);
        payload.number_u16(compact_index(self.references, "reference count")?);
        payload.sroff(self.first_record);
        payload.sloff(self.first_logical);
        payload.flag(self.next_ordinal != UNKNOWN);
        Ok(payload.finish(Op::StreamExtentRangeResp))
    }

    fn of_args(args: &[Arg]) -> Result<(Self, &[Arg])> {
        let (mut payload, rest) =
            structure(args, Op::StreamExtentRangeResp, "a stream extent range")?;
        let first_ordinal = payload.number_u64()?;
        let references = u64::from(payload.number_u16()?);
        let first_record = payload.sroff()?;
        let first_logical = payload.sloff()?;
        let has_more = payload.flag()?;
        let next_ordinal = if has_more {
            first_ordinal
                .checked_add(references)
                .ok_or_else(|| Error::new("extent-range continuation ordinal overflows"))?
        } else {
            UNKNOWN
        };
        let row = Self {
            stream: INDEX_NONE,
            first_ordinal,
            first_reference: 0,
            references,
            first_record,
            first_logical,
            next_ordinal,
            next_record: SRoff::NONE,
        };
        payload.done()?;
        Ok((row, rest))
    }
}

/// Stream metadata shared by all of its coalesced ranges in one response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentRangeStream {
    pub name: StreamName,
    pub sn: SnId,
    pub totals: Totals,
    /// This stream owns the half-open range-index interval `[first_range, end_range)`.
    pub first_range: u64,
    pub end_range: u64,
}

impl ExtentRangeStream {
    fn arg(self) -> Result<Arg> {
        let mut payload = StructWriter::new();
        payload.range_id(self.name.range);
        payload.stream_id(self.name.stream);
        payload.time_sec(self.name.created);
        payload.sn_id(self.sn);
        payload.extent_id(self.totals.extents);
        payload.sloff(self.totals.logical);
        payload.scoff(self.totals.compressed);
        payload.number_u16(compact_index(self.first_range, "first range index")?);
        payload.number_u16(compact_index(self.end_range, "end range index")?);
        Ok(payload.finish(Op::ExtentRangeStreamResp))
    }

    fn of_args(args: &[Arg]) -> Result<(Self, &[Arg])> {
        let (mut payload, rest) =
            structure(args, Op::ExtentRangeStreamResp, "an extent-range stream")?;
        let row = Self {
            name: StreamName {
                range: payload.range_id()?,
                stream: payload.stream_id()?,
                created: payload.time_sec()?,
            },
            sn: payload.sn_id()?,
            totals: Totals {
                extents: payload.extent_id()?,
                logical: payload.sloff()?,
                compressed: payload.scoff()?,
            },
            first_range: u64::from(payload.number_u16()?),
            end_range: u64::from(payload.number_u16()?),
        };
        payload.done()?;
        if row.end_range < row.first_range {
            return Err(Error::new("extent-range stream has reversed range bounds"));
        }
        Ok((row, rest))
    }
}

/// How one original request is clipped inside a coalesced stream extent range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentRangeMatch {
    pub query: u64,
    pub stream_range: u64,
    pub metric: InfoMetric,
    pub start: ExtentPoint,
    pub end: ExtentPoint,
}

impl ExtentRangeMatch {
    fn arg(self) -> Result<Arg> {
        let mut payload = StructWriter::new();
        payload.number_u16(compact_index(self.query, "range-query index")?);
        payload.number_u16(compact_index(self.stream_range, "stream-range index")?);
        payload.number_u8(match self.metric {
            InfoMetric::Records => 0,
            InfoMetric::Logical => 1,
            InfoMetric::Extents => 2,
        });
        payload.number_u16(self.start.extent);
        payload.number_u32(self.start.offset.wire_value(self.metric)?);
        payload.number_u16(self.end.extent);
        payload.number_u32(self.end.offset.wire_value(self.metric)?);
        Ok(payload.finish(Op::ExtentRangeMatchResp))
    }

    fn of_args(args: &[Arg]) -> Result<(Self, &[Arg])> {
        let (mut payload, rest) =
            structure(args, Op::ExtentRangeMatchResp, "an extent range mapping")?;
        let query = u64::from(payload.number_u16()?);
        let stream_range = u64::from(payload.number_u16()?);
        let metric = match payload.number_u8()? {
            0 => InfoMetric::Records,
            1 => InfoMetric::Logical,
            2 => InfoMetric::Extents,
            other => return Err(Error::new(format!("no object-info metric of kind {other}"))),
        };
        let start = ExtentPoint {
            extent: payload.number_u16()?,
            offset: ExtentOffset::from_wire(metric, payload.number_u32()?),
        };
        let end = ExtentPoint {
            extent: payload.number_u16()?,
            offset: ExtentOffset::from_wire(metric, payload.number_u32()?),
        };
        payload.done()?;
        Ok((ExtentRangeMatch { query, stream_range, metric, start, end }, rest))
    }
}

/// A repeated DN/framing pair shared by object rows in one batch response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ObjectRangeContext {
    dn: DnId,
    framing: Framing,
}

impl ObjectRangeContext {
    fn key(self) -> (DnId, u8, u32) {
        let (kind, width) = self.framing.wire();
        (self.dn, kind, width)
    }

    fn arg(self) -> Arg {
        let mut payload = StructWriter::new();
        payload.dn_id(self.dn);
        let (kind, width) = self.framing.wire();
        payload.number_u8(kind);
        payload.number_u32(width);
        payload.finish(Op::ObjectRangeContextResp)
    }

    fn of_args(args: &[Arg]) -> Result<(Self, &[Arg])> {
        let (mut payload, rest) =
            structure(args, Op::ObjectRangeContextResp, "an object-range context")?;
        let dn = payload.dn_id()?;
        let framing = Framing::of_wire(payload.number_u8()?, payload.number_u32()?)?;
        payload.done()?;
        Ok((Self { dn, framing }, rest))
    }
}

/// The per-object fields that are not recoverable from a ranged extent description.
/// Stream identity and object-relative positions are carried by the shared tables
/// and user-range segments instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjectRangeInfo {
    pub object: ObjectName,
    pub dn: DnId,
    /// Whether the object is addressed by keys rather than record numbers.
    pub keyed: bool,
    pub framing: Framing,
}

impl ObjectRangeInfo {
    const PRESENT: u8 = 1 << 0;
    const KEYED: u8 = 1 << 1;
    const INLINE_CONTEXT: u8 = 1 << 2;

    fn arg(self, context_index: Option<u16>) -> Arg {
        let mut payload = StructWriter::new();
        let flags = Self::PRESENT
            | (u8::from(self.keyed) * Self::KEYED)
            | (u8::from(context_index.is_none()) * Self::INLINE_CONTEXT);
        payload.number_u8(flags);
        payload.range_id(self.object.range);
        payload.object_id(self.object.object);
        payload.time_sec(self.object.created);
        if let Some(index) = context_index {
            payload.number_u16(index);
        } else {
            payload.dn_id(self.dn);
            let (kind, width) = self.framing.wire();
            payload.number_u8(kind);
            payload.number_u32(width);
        }
        payload.finish(Op::ObjectRangeInfoResp)
    }

    fn missing_arg() -> Arg {
        let mut payload = StructWriter::new();
        payload.number_u8(0);
        payload.finish(Op::ObjectRangeInfoResp)
    }

    fn of_args<'a>(
        args: &'a [Arg],
        contexts: &[ObjectRangeContext],
    ) -> Result<(Option<Self>, &'a [Arg])> {
        let (mut payload, rest) = structure(args, Op::ObjectRangeInfoResp, "an object range info")?;
        let flags = payload.number_u8()?;
        if flags & !(Self::PRESENT | Self::KEYED | Self::INLINE_CONTEXT) != 0 {
            return Err(Error::new("object range info has unknown flags"));
        }
        let row = if flags & Self::PRESENT != 0 {
            let object = ObjectName {
                range: payload.range_id()?,
                object: payload.object_id()?,
                created: payload.time_sec()?,
            };
            if object.object.is_none() {
                return Err(Error::new("present object range info has no object name"));
            }
            let (dn, framing) = if flags & Self::INLINE_CONTEXT != 0 {
                (payload.dn_id()?, Framing::of_wire(payload.number_u8()?, payload.number_u32()?)?)
            } else {
                let index = usize::from(payload.number_u16()?);
                let context = contexts
                    .get(index)
                    .ok_or_else(|| Error::new("object range info names an unknown context"))?;
                (context.dn, context.framing)
            };
            Some(Self { object, dn, keyed: flags & Self::KEYED != 0, framing })
        } else {
            if flags != 0 {
                return Err(Error::new("missing object range info has flags set"));
            }
            None
        };
        payload.done()?;
        Ok((row, rest))
    }
}

/// The SN's deduplicated answer: coalesced stream slices, one row per extent
/// reference in those slices, and original-query boundaries into each slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtentRangeSet {
    pub streams: Vec<ExtentRangeStream>,
    pub ranges: Vec<StreamExtentRange>,
    pub matches: Vec<ExtentRangeMatch>,
    pub extent_infos: Vec<ExtentInfo>,
    pub references: Vec<ExtentReference>,
}

/// Non-derivable per-object fields plus shared tables and ordered segments for ranged
/// batch info. The batch request order is preserved in `objects` and `user_ranges`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchObjectInfoRanges {
    pub objects: Vec<Option<ObjectRangeInfo>>,
    pub user_ranges: Vec<u64>,
    pub segments: Vec<UserRangeSegment>,
    pub tables: ExtentRangeSet,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserRangeStart {
    pub range: u64,
    /// Reference position within the range's extent-reference slice.
    pub extent: u64,
    /// The metric's extent-local offset, as an `ERoff` or `ELoff`.
    pub offset: ExtentOffset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserRangeEnd {
    /// Reference position within the range's extent-reference slice.
    pub extent: u64,
    pub offset: ExtentOffset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserRangeSegment {
    pub metric: InfoMetric,
    /// The following segment for this request is the next array entry.
    pub has_next: bool,
    pub start: UserRangeStart,
    pub end: UserRangeEnd,
}

impl UserRangeSegment {
    const HAS_NEXT: u8 = 1 << 7;

    fn arg(self) -> Result<Arg> {
        let mut payload = StructWriter::new();
        let metric = match self.metric {
            InfoMetric::Records => 0,
            InfoMetric::Logical => 1,
            InfoMetric::Extents => 2,
        };
        payload.number_u8(metric | (u8::from(self.has_next) * Self::HAS_NEXT));
        payload.number_u16(compact_index(self.start.range, "user-range extent-range index")?);
        payload.number_u16(compact_index(self.start.extent, "user-range start extent index")?);
        payload.number_u32(self.start.offset.wire_value(self.metric)?);
        payload.number_u16(compact_index(self.end.extent, "user-range end extent index")?);
        payload.number_u32(self.end.offset.wire_value(self.metric)?);
        Ok(payload.finish(Op::UserRangeSegmentResp))
    }

    fn of_args(args: &[Arg]) -> Result<(Self, &[Arg])> {
        let (mut payload, rest) =
            structure(args, Op::UserRangeSegmentResp, "a user-range segment")?;
        let flags = payload.number_u8()?;
        if flags & !(Self::HAS_NEXT | 0b11) != 0 {
            return Err(Error::new("user-range segment has unknown flags"));
        }
        let metric = match flags & !Self::HAS_NEXT {
            0 => InfoMetric::Records,
            1 => InfoMetric::Logical,
            2 => InfoMetric::Extents,
            other => return Err(Error::new(format!("no user-range metric of kind {other}"))),
        };
        let segment = Self {
            metric,
            has_next: flags & Self::HAS_NEXT != 0,
            start: UserRangeStart {
                range: u64::from(payload.number_u16()?),
                extent: u64::from(payload.number_u16()?),
                offset: ExtentOffset::from_wire(metric, payload.number_u32()?),
            },
            end: UserRangeEnd {
                extent: u64::from(payload.number_u16()?),
                offset: ExtentOffset::from_wire(metric, payload.number_u32()?),
            },
        };
        payload.done()?;
        Ok((segment, rest))
    }
}

impl BatchObjectInfoRanges {
    fn contexts(&self) -> (Vec<ObjectRangeContext>, HashMap<(DnId, u8, u32), u16>) {
        let mut counts = HashMap::new();
        for row in self.objects.iter().flatten() {
            let key = ObjectRangeContext { dn: row.dn, framing: row.framing }.key();
            *counts.entry(key).or_insert(0usize) += 1;
        }
        let mut contexts = Vec::new();
        let mut indexes = HashMap::new();
        for row in self.objects.iter().flatten() {
            let context = ObjectRangeContext { dn: row.dn, framing: row.framing };
            let key = context.key();
            if counts.get(&key).copied().unwrap_or_default() < 2 || indexes.contains_key(&key) {
                continue;
            }
            // Keep u16::MAX available for the user-range head sentinel.
            if contexts.len() == usize::from(u16::MAX) {
                break;
            }
            let index = contexts.len() as u16;
            contexts.push(context);
            indexes.insert(key, index);
        }
        (contexts, indexes)
    }

    fn validate_segments(&self) -> Result<()> {
        if self.objects.len() != self.user_ranges.len() {
            return Err(Error::new("object rows and user-range heads have different lengths"));
        }
        let mut expected = 0usize;
        for (object, &head) in self.objects.iter().zip(&self.user_ranges) {
            if head == INDEX_NONE {
                continue;
            }
            let head_index = usize::try_from(head)
                .map_err(|_| Error::new("user-range head index does not fit"))?;
            if object.is_none() || head_index != expected || head_index >= self.segments.len() {
                return Err(Error::new("user-range head has no object or segment"));
            }
            let mut at = head_index;
            loop {
                let segment = self
                    .segments
                    .get(at)
                    .ok_or_else(|| Error::new("user-range segment successor is out of bounds"))?;
                if segment.has_next {
                    at += 1;
                } else {
                    expected = at + 1;
                    break;
                }
            }
        }
        if expected != self.segments.len() {
            return Err(Error::new("user-range segment is not linked from a request"));
        }
        Ok(())
    }

    pub fn args(&self) -> Result<Vec<Arg>> {
        if self.segments.len() > usize::from(u16::MAX) {
            return Err(Error::new("user-range segment table has at least 2^16 entries"));
        }
        self.validate_segments()?;
        let (contexts, context_indexes) = self.contexts();
        let context_count = compact_count(contexts.len(), "object-range context table")?;
        let mut header = StructWriter::new();
        header.number_u64(self.objects.len() as u64);
        header.number_u16(compact_count(self.segments.len(), "user-range segment table")?);
        header.number_u16(context_count);
        let mut args = vec![header.finish(Op::BatchObjectInfoRangesResp)];
        args.extend(contexts.iter().copied().map(ObjectRangeContext::arg));
        for object in &self.objects {
            args.push(object.map_or_else(ObjectRangeInfo::missing_arg, |row| {
                let key = ObjectRangeContext { dn: row.dn, framing: row.framing }.key();
                row.arg(context_indexes.get(&key).copied())
            }));
        }
        for first in &self.user_ranges {
            let mut payload = StructWriter::new();
            payload.number_u16(compact_index(*first, "user-range head index")?);
            args.push(payload.finish(Op::UserRangeHeadResp));
        }
        for segment in &self.segments {
            args.push(segment.arg()?);
        }
        args.extend(self.tables.args()?);
        Ok(args)
    }

    pub fn of_args(mut args: &[Arg]) -> Result<(Self, &[Arg])> {
        let (mut header, rest) =
            structure(args, Op::BatchObjectInfoRangesResp, "batch object-info ranges")?;
        args = rest;
        let object_count = header.number_u64()?;
        let segment_count = u64::from(header.number_u16()?);
        let context_count = u64::from(header.number_u16()?);
        header.done()?;

        let mut contexts = checked_vec(context_count, args.len())?;
        for _ in 0..context_count {
            let (context, rest) = ObjectRangeContext::of_args(args)?;
            contexts.push(context);
            args = rest;
        }

        let mut objects = checked_vec(object_count, args.len())?;
        for _ in 0..object_count {
            let (object, rest) = ObjectRangeInfo::of_args(args, &contexts)?;
            objects.push(object);
            args = rest;
        }
        let mut user_ranges = checked_vec(object_count, args.len())?;
        for _ in 0..object_count {
            let (mut payload, rest) = structure(args, Op::UserRangeHeadResp, "a user-range head")?;
            user_ranges.push(u64::from(payload.number_u16()?));
            payload.done()?;
            args = rest;
        }
        let mut segments = checked_vec(segment_count, args.len())?;
        for _ in 0..segment_count {
            let (segment, rest) = UserRangeSegment::of_args(args)?;
            segments.push(segment);
            args = rest;
        }
        let (tables, rest) = ExtentRangeSet::of_args(args)?;
        let result = BatchObjectInfoRanges { objects, user_ranges, segments, tables };
        result.validate_segments()?;
        for segment in &result.segments {
            let range_index = usize::try_from(segment.start.range)
                .map_err(|_| Error::new("user-range range index does not fit"))?;
            let range = result
                .tables
                .ranges
                .get(range_index)
                .ok_or_else(|| Error::new("user range names an unknown range"))?;
            let stream = result
                .tables
                .streams
                .get(range.stream as usize)
                .ok_or_else(|| Error::new("user range names an unknown stream"))?;
            if segment.start.range < stream.first_range
                || segment.start.range >= stream.end_range
                || segment.start.extent >= range.references
                || segment.end.extent > range.references
            {
                return Err(Error::new("user-range segment has invalid bounds"));
            }
        }
        Ok((result, rest))
    }
}

impl ExtentRangeSet {
    pub fn args(&self) -> Result<Vec<Arg>> {
        for (what, len) in [
            ("stream table", self.streams.len()),
            ("extent-range table", self.ranges.len()),
            ("extent-info table", self.extent_infos.len()),
            ("extent-reference table", self.references.len()),
            ("extent-range match table", self.matches.len()),
        ] {
            if len > usize::from(u16::MAX) {
                return Err(Error::new(format!("{what} has at least 2^16 entries")));
            }
        }
        let mut payload = StructWriter::new();
        payload.number_u16(compact_count(self.streams.len(), "stream table")?);
        payload.number_u16(compact_count(self.ranges.len(), "extent-range table")?);
        payload.number_u16(compact_count(self.matches.len(), "extent-range match table")?);
        payload.number_u16(compact_count(self.extent_infos.len(), "extent-info table")?);
        payload.number_u16(compact_count(self.references.len(), "extent-reference table")?);
        let mut args = vec![payload.finish(Op::ExtentRangeSetResp)];
        for stream in &self.streams {
            args.push(stream.arg()?);
        }
        for range in &self.ranges {
            args.push(range.arg()?);
        }
        for matched in &self.matches {
            args.push(matched.arg()?);
        }
        args.extend(self.extent_infos.iter().map(ExtentInfo::arg));
        for reference in &self.references {
            args.push(reference.arg()?);
        }
        Ok(args)
    }

    pub fn of_args(mut args: &[Arg]) -> Result<(Self, &[Arg])> {
        let (mut payload, rest) = structure(args, Op::ExtentRangeSetResp, "an extent range set")?;
        args = rest;
        let streams = u64::from(payload.number_u16()?);
        let ranges = u64::from(payload.number_u16()?);
        let matches = u64::from(payload.number_u16()?);
        let extent_infos = u64::from(payload.number_u16()?);
        let references = u64::from(payload.number_u16()?);
        payload.done()?;
        compact_table_len(streams, "stream table")?;
        compact_table_len(ranges, "extent-range table")?;
        compact_table_len(matches, "extent-range match table")?;
        compact_table_len(extent_infos, "extent-info table")?;
        compact_table_len(references, "extent-reference table")?;
        let (streams, rest) = extent_range_streams(args, streams)?;
        args = rest;
        let (mut ranges, rest) = stream_extent_ranges(args, ranges)?;
        args = rest;
        let (matches, rest) = extent_range_matches(args, matches)?;
        args = rest;
        let (extent_infos, rest) = extent_infos_of_args(args, extent_infos)?;
        args = rest;
        let (mut references, rest) = extent_references_of_args(args, references)?;
        let mut next_range = 0usize;
        let mut next_reference = 0usize;
        for (stream_index, stream) in streams.iter().enumerate() {
            let start = usize::try_from(stream.first_range)
                .map_err(|_| Error::new("extent-range start does not fit in memory"))?;
            let end = usize::try_from(stream.end_range)
                .map_err(|_| Error::new("extent-range end does not fit in memory"))?;
            if start != next_range || start > end || end > ranges.len() {
                return Err(Error::new("extent-range stream slice is out of bounds"));
            }
            for range in &mut ranges[start..end] {
                range.stream = stream_index as u64;
                range.first_reference = next_reference as u64;
                let count = usize::try_from(range.references)
                    .map_err(|_| Error::new("extent-range reference count does not fit"))?;
                if count == 0 {
                    return Err(Error::new("extent range has no extent references"));
                }
                let reference_end = next_reference
                    .checked_add(count)
                    .ok_or_else(|| Error::new("extent-range reference end overflows"))?;
                let slice = references
                    .get_mut(next_reference..reference_end)
                    .ok_or_else(|| Error::new("extent-range reference slice is out of bounds"))?;
                let slice_len = slice.len();
                let mut first_record = range.first_record.number();
                let mut first_logical = range.first_logical.number();
                for (offset, reference) in slice.iter_mut().enumerate() {
                    let info =
                        extent_infos.get(reference.extent_info as usize).ok_or_else(|| {
                            Error::new("extent reference names an unknown extent info")
                        })?;
                    reference.ordinal = range
                        .first_ordinal
                        .checked_add(offset as u64)
                        .ok_or_else(|| Error::new("extent ordinal overflows"))?;
                    reference.first_record = SRoff::of_number(first_record)?;
                    reference.first_logical = SLoff::of_number(first_logical)?;
                    let need_next_position =
                        offset + 1 < slice_len || range.next_ordinal != UNKNOWN;
                    if need_next_position {
                        if info.records.is_none() || info.logical.is_none() {
                            return Err(Error::new(
                                "an extent with unknown totals precedes another range position",
                            ));
                        }
                        first_record = first_record
                            .checked_add(info.records.number())
                            .filter(|value| *value < u64::MAX)
                            .ok_or_else(|| Error::new("extent range record total overflows"))?;
                        first_logical = first_logical
                            .checked_add(info.logical.number())
                            .filter(|value| *value < u64::MAX)
                            .ok_or_else(|| Error::new("extent range logical total overflows"))?;
                    }
                }
                if range.next_ordinal != UNKNOWN {
                    range.next_record = SRoff::of_number(first_record)?;
                }
                next_reference = reference_end;
            }
            next_range = end;
        }
        if next_range != ranges.len() || next_reference != references.len() {
            return Err(Error::new("extent range tables contain unowned rows"));
        }
        for matched in &matches {
            let index = usize::try_from(matched.stream_range)
                .map_err(|_| Error::new("extent-range match index does not fit in memory"))?;
            if index >= ranges.len() {
                return Err(Error::new("extent-range match names an unknown range"));
            }
        }
        Ok((ExtentRangeSet { streams, ranges, matches, extent_infos, references }, rest))
    }
}

fn extent_range_streams(mut args: &[Arg], count: u64) -> Result<(Vec<ExtentRangeStream>, &[Arg])> {
    let mut rows = checked_vec(count, args.len())?;
    for _ in 0..count {
        let (row, rest) = ExtentRangeStream::of_args(args)?;
        rows.push(row);
        args = rest;
    }
    Ok((rows, args))
}

fn extent_infos_of_args(mut args: &[Arg], count: u64) -> Result<(Vec<ExtentInfo>, &[Arg])> {
    let mut rows = checked_vec(count, args.len())?;
    for _ in 0..count {
        let (row, rest) = ExtentInfo::of_args(args)?;
        rows.push(row);
        args = rest;
    }
    Ok((rows, args))
}

fn extent_references_of_args(
    mut args: &[Arg],
    count: u64,
) -> Result<(Vec<ExtentReference>, &[Arg])> {
    let mut rows = checked_vec(count, args.len())?;
    for _ in 0..count {
        let (row, rest) = ExtentReference::of_args(args)?;
        rows.push(row);
        args = rest;
    }
    Ok((rows, args))
}

fn stream_extent_ranges(mut args: &[Arg], count: u64) -> Result<(Vec<StreamExtentRange>, &[Arg])> {
    let mut rows = checked_vec(count, args.len())?;
    for _ in 0..count {
        let (row, rest) = StreamExtentRange::of_args(args)?;
        rows.push(row);
        args = rest;
    }
    Ok((rows, args))
}

fn extent_range_matches(mut args: &[Arg], count: u64) -> Result<(Vec<ExtentRangeMatch>, &[Arg])> {
    let mut rows = checked_vec(count, args.len())?;
    for _ in 0..count {
        let (row, rest) = ExtentRangeMatch::of_args(args)?;
        rows.push(row);
        args = rest;
    }
    Ok((rows, args))
}

/// What an SN says about a run of one stream's extents: complete in counts, partial
/// in detail (§9.1.3.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentRun {
    /// Which stream this run is about. ⚠️ **Named rather than positional**, so a batch
    /// answer says what it is answering instead of relying on the order matching the
    /// question — §17.19's defect was exactly that assumption.
    pub stream: StreamId,
    /// What the stream has come to, which the SN is the authority for and the DN caches
    /// (§17.25.1). Includes the extent count, whether or not the rows are all here.
    pub totals: Totals,
    /// Rows that follow.
    pub given: ExtentId,
    /// The **stream-local** record to ask from next, or `UNKNOWN` when nothing
    /// follows.
    pub next: SRoff,
}

impl ExtentRun {
    pub fn args(&self) -> Vec<Arg> {
        let mut payload = StructWriter::new();
        payload.number_u32(self.stream.get());
        payload.number_u64(self.totals.extents.number());
        payload.number_u64(self.totals.logical.number());
        payload.number_u64(self.totals.compressed.number());
        payload.number_u64(self.given.number());
        payload.number_u64(self.next.number());
        vec![payload.finish(Op::ExtentRunResp)]
    }

    pub fn of_args(args: &[Arg]) -> Result<(ExtentRun, &[Arg])> {
        let (mut payload, rest) = structure(args, Op::ExtentRunResp, "a run of extents")?;
        let stream = payload.number_u32()?;
        let totals = Totals {
            extents: ExtentId::of_number(payload.number_u64()?)?,
            logical: SLoff::of_number(payload.number_u64()?)?,
            compressed: SCoff::of_number(payload.number_u64()?)?,
        };
        let given = ExtentId::of_number(payload.number_u64()?)?;
        let next = SRoff::of_number(payload.number_u64()?)?;
        payload.done()?;
        Ok((ExtentRun { stream: StreamId::new(stream), totals, given, next }, rest))
    }

    /// Every run in a batch answer, each followed by its own rows.
    pub fn all_of_args(mut args: &[Arg]) -> Result<Vec<(ExtentRun, Vec<ExtentRow>)>> {
        let mut runs = Vec::new();
        while !args.is_empty() {
            let (run, rest) = ExtentRun::of_args(args)?;
            let (rows, rest) = ExtentRow::some_of_args(rest, run.given.number())?;
            runs.push((run, rows));
            args = rest;
        }
        Ok(runs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Req;

    fn extent_indexes(range: InfoRange, lengths: &[u64]) -> Vec<usize> {
        let mut records = 0;
        let mut logical = 0;
        let mut found = Vec::new();
        for (ordinal, length) in lengths.iter().copied().enumerate() {
            if range.intersects(ordinal, (records, length), (logical, length)) {
                found.push(ordinal);
            }
            records += length;
            logical += length;
        }
        found
    }

    #[test]
    fn batch_info_ranges_round_trip_and_legacy_batches_use_the_shared_range() {
        let expected = [
            Some(InfoRange { metric: InfoMetric::Logical, start: 11, length: 7 }),
            None,
            Some(InfoRange { metric: InfoMetric::Records, start: 3, length: 2 }),
        ];
        let mut writer = StructWriter::new();
        write_batch_ranges(&expected, &mut writer);
        let arg = writer.finish(Op::BatchInfo);
        let args = [arg];
        let (mut payload, rest) =
            structure(&args, Op::BatchInfo, "batch ranges").expect("a range sidecar");
        assert!(rest.is_empty());
        assert_eq!(read_batch_ranges(&mut payload, expected.len(), None).unwrap(), expected);
        payload.done().unwrap();

        let fallback = InfoRange { metric: InfoMetric::Extents, start: 4, length: 2 };
        let arg = StructWriter::new().finish(Op::BatchInfo);
        let args = [arg];
        let (mut payload, rest) =
            structure(&args, Op::BatchInfo, "old batch").expect("an old compact batch");
        assert!(rest.is_empty());
        assert_eq!(
            read_batch_ranges(&mut payload, 2, Some(fallback)).unwrap(),
            vec![Some(fallback); 2],
            "an omitted sidecar inherits the shared Want range"
        );
        payload.done().unwrap();
    }

    #[test]
    fn object_info_ranges_keep_zero_length_extents_only_by_ordinal() {
        // Four payload extents total sixteen bytes; zero-length extents sit inside the
        // stream at the same logical/record boundaries as their neighbors.
        let lengths = [4, 4, 0, 4, 0, 4];
        assert_eq!(lengths.iter().sum::<u64>(), 16);
        assert_eq!(
            extent_indexes(
                InfoRange { metric: InfoMetric::Logical, start: 4, length: 1 },
                &lengths
            ),
            vec![1],
        );
        assert_eq!(
            extent_indexes(
                InfoRange { metric: InfoMetric::Records, start: 8, length: 1 },
                &lengths
            ),
            vec![3],
        );
        assert_eq!(
            extent_indexes(
                InfoRange { metric: InfoMetric::Extents, start: 2, length: 2 },
                &lengths
            ),
            vec![2, 3],
        );
        assert!(
            extent_indexes(
                InfoRange { metric: InfoMetric::Records, start: 7, length: 0 },
                &lengths
            )
            .is_empty()
        );
        assert_eq!(
            InfoRange { metric: InfoMetric::Logical, start: u64::MAX - 2, length: u64::MAX }.end(),
            u128::from(u64::MAX - 2) + u128::from(u64::MAX),
            "half-open end arithmetic must not wrap or discard the final bytes"
        );
    }

    #[test]
    fn object_info_logical_range_clips_fetched_extent_bytes_exactly() {
        let range = InfoRange { metric: InfoMetric::Logical, start: 5, length: 7 };
        assert_eq!(range.clip(0, (0, 10), (0, 10)), Some((5, 10)));
        assert_eq!(range.clip(1, (10, 10), (10, 10)), Some((10, 12)));
        assert_eq!(range.clip(2, (20, 0), (20, 0)), None);
        assert_eq!(
            InfoRange { metric: InfoMetric::Extents, start: 2, length: 1 }.clip(2, (0, 0), (0, 0)),
            Some((2, 3)),
            "extent-number ranges can select a zero-length extent"
        );
        assert_eq!(
            InfoRange { metric: InfoMetric::Logical, start: u64::MAX - 1, length: 8 }.clip(
                0,
                (0, 1),
                (u64::MAX - 3, 4)
            ),
            Some((u128::from(u64::MAX - 1), u128::from(u64::MAX) + 1)),
            "the last addressable logical byte remains included"
        );
    }

    #[test]
    fn object_extent_rows_preserve_object_and_packed_read_boundaries() {
        let stream = StreamRow {
            first_logical: OLoff::new(1_000),
            first_extent: OEoff::new(5),
            ..stream(1, 0, 100)
        };
        let extent = ExtentRow {
            first_logical: SLoff::new(20),
            ordinal: 3,
            logical: ELoff::new(40),
            ..extent(1, 0, 4)
        };
        assert_eq!(stream.object_logical_start(&extent, None), OLoff::new(1_020));
        assert_eq!(stream.object_extent_ordinal(&extent, None), 8);
        assert_eq!(
            extent.clip_logical_read(
                &stream,
                None,
                InfoRange { metric: InfoMetric::Logical, start: 1_025, length: 10 },
            ),
            Some((5, 10)),
            "the user receives only the requested overlap, in extent-local coordinates"
        );

        let packed = PackedSlice {
            stream_record_offset: SRoff::new(7),
            records: SRoff::new(2),
            logical_length: SLoff::new(12),
            compressed_length: SCoff::new(9),
            extent: ExtentId::new(1),
            extent_created: TimeSec::new(1_000_000),
            extent_logical_offset: ELoff::new(300),
        };
        assert_eq!(stream.object_logical_start(&extent, Some(packed)), OLoff::ZERO);
        assert_eq!(stream.object_extent_ordinal(&extent, Some(packed)), 0);
        assert_eq!(
            extent.clip_logical_read(
                &stream,
                Some(packed),
                InfoRange { metric: InfoMetric::Logical, start: 4, length: 5 },
            ),
            Some((304, 5)),
            "a packed object cannot expose earlier bytes in its shared physical extent"
        );
        assert_eq!(
            extent.selected_by(
                &stream,
                Some(packed),
                InfoRange { metric: InfoMetric::Logical, start: 4, length: 5 },
            ),
            Some(InfoRange { metric: InfoMetric::Logical, start: 304, length: 5 }),
            "the response names the exact permitted extent-local read span"
        );
        let mut selected = extent.clone();
        selected.selected = Some(InfoRange { metric: InfoMetric::Logical, start: 304, length: 5 });
        let encoded = selected.args();
        let (decoded, rest) = ExtentRow::of_args(&encoded).expect("selected extent row");
        assert!(rest.is_empty());
        assert_eq!(decoded, selected, "the allowed read start survives the response wire format");
    }

    #[test]
    fn listing_starts_preserve_record_logical_and_ordinal_positions() {
        let listing = Listing {
            limit: 9,
            instances: true,
            at: vec![
                (
                    StreamName {
                        range: RangeId::new(2),
                        stream: StreamId::new(17),
                        created: TimeSec::new(1_000_000),
                    },
                    ListingStart::Record(SRoff::new(123)),
                ),
                (
                    StreamName {
                        range: RangeId::new(2),
                        stream: StreamId::new(18),
                        created: TimeSec::new(1_000_001),
                    },
                    ListingStart::Logical(SLoff::new(1 << 55)),
                ),
                (
                    StreamName {
                        range: RangeId::new(2),
                        stream: StreamId::new(19),
                        created: TimeSec::new(1_000_002),
                    },
                    ListingStart::Ordinal(1 << 20),
                ),
            ],
        };
        let mut payload = StructWriter::new();
        listing.write_payload(&mut payload);
        let request = Req::new(Op::ListExtents).structure(payload);
        let (mut payload, rest) = structure(&request.args(), Op::ListExtents, "listing").unwrap();
        assert_eq!(Listing::read_payload(&mut payload).unwrap(), listing);
        assert!(rest.is_empty());
        payload.done().unwrap();
    }

    #[test]
    fn append_flags_are_one_shared_set_and_old_payloads_default_to_none() {
        let flags = AppendFlags::REQUIRE_NEW | AppendFlags::PURGE_ONLY | AppendFlags::SEAL;
        assert!(flags.purge_only());
        let mut payload = StructWriter::new();
        flags.write(&mut payload);
        let request = Req::new(Op::ObjectInfo).structure(payload);
        let (mut reader, _) = structure(&request.args(), Op::ObjectInfo, "test flags").unwrap();
        assert_eq!(AppendFlags::read(&mut reader).unwrap(), flags);
        reader.done().unwrap();

        let request = Req::new(Op::ObjectInfo).structure(StructWriter::new());
        let (mut reader, _) = structure(&request.args(), Op::ObjectInfo, "test flags").unwrap();
        assert_eq!(AppendFlags::read(&mut reader).unwrap(), AppendFlags::default());
        reader.done().unwrap();
    }

    #[test]
    fn append_flags_are_a_composable_u8_mask() {
        assert_eq!(AppendFlags::REQUIRE_EXISTS.bits(), 0x01);
        assert_eq!(AppendFlags::REQUIRE_NEW.bits(), 0x02);
        assert_eq!(AppendFlags::OVERWRITE.bits(), 0x04);
        assert_eq!(AppendFlags::PURGE_ONLY.bits(), 0x08);
        assert_eq!(AppendFlags::SEAL.bits(), 0x10);
        let flags = AppendFlags::REQUIRE_NEW | AppendFlags::PURGE_ONLY | AppendFlags::SEAL;
        assert_eq!(flags.bits(), 0x1a);
        assert_eq!(AppendFlags::from_bits(flags.bits()).unwrap(), flags);
    }

    #[test]
    fn append_flags_reject_unknown_bits_and_conflicting_policies() {
        assert!(AppendFlags::from_bits(0x80).is_err());
        assert!(
            AppendFlags::from_bits((AppendFlags::REQUIRE_EXISTS | AppendFlags::REQUIRE_NEW).bits())
                .is_err()
        );
        assert!(
            AppendFlags::from_bits((AppendFlags::REQUIRE_NEW | AppendFlags::OVERWRITE).bits())
                .is_err()
        );
    }

    #[test]
    fn unknown_stream_counts_keep_the_existing_wire_sentinel() {
        let shape = Shape { streams: StreamId::NONE, ..Shape::plain() };
        let args = shape.args();
        let (mut payload, _) = structure(&args, Op::ShapeResp, "shape").unwrap();
        assert_eq!(payload.number_u64().unwrap(), UNKNOWN);
        assert_eq!(Shape::of_args(&args).unwrap().0, shape);
    }

    fn one(id: u32) -> Described {
        let id = ObjectId::new(id);
        Described {
            object: ObjectName {
                range: RangeId::new(2),
                object: id,
                created: TimeSec::new(1_000_000),
            },
            dn: DnId::new(1),
            stream: StreamName {
                range: RangeId::new(2),
                stream: StreamId::new(17),
                created: TimeSec::new(1_000_000),
            },
            sn: SnId::new(3),
            keyed: false,
            framing: Framing::Lf,
            first_record: ORoff::new(400),
            packed: None,
        }
    }

    #[test]
    fn an_object_survives_the_wire() {
        let args = one(9).args();
        assert_eq!(args.len(), Described::ARGS);
        let (back, rest) = Described::of_args(&args).expect("a row");
        assert_eq!(back, Some(one(9)));
        assert!(rest.is_empty());
    }

    /// ⚠️ **The bug this file exists for.** A batch answer holds one row per name,
    /// and counting them by chopping the args into fixed-width pieces of the wrong
    /// width gives a plausible wrong number — 8 fields read 5 at a time is two
    /// chunks per object, so every object was counted twice.
    #[test]
    fn rows_are_counted_by_parsing_not_by_chopping() {
        let mut args = Vec::new();
        for id in [1, 2, 3] {
            args.extend(one(id).args());
        }
        let rows = Described::all_of_args(&args).expect("rows");
        assert_eq!(rows.len(), 3, "three objects, not six");
        assert_eq!(rows.iter().filter(|row| row.is_some()).count(), 3);
        // The old arithmetic was wrong whenever the row changed. The self-contained form
        // makes the logical row width one and leaves its payload to the row parser.
        assert_eq!(args.len(), 3 * Described::ARGS);
        assert_eq!(args.len() / Described::ARGS, 3);
    }

    /// A missing name still occupies a row, so a batch answer lines up with the
    /// question — and it reads back as absent rather than as an object with id 0.
    #[test]
    fn a_missing_name_is_a_row_that_is_not_an_object() {
        let mut args = one(1).args();
        args.extend(Described::missing());
        args.extend(one(2).args());
        let rows = Described::all_of_args(&args).expect("rows");
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1], None, "the gap");
        assert_eq!(rows.iter().flatten().count(), 2, "two objects found of three asked");
    }

    #[test]
    fn a_short_or_ragged_answer_is_refused() {
        let args = one(1).args();
        assert!(Described::of_args(&args[..0]).is_err());
        let mut ragged = args.clone();
        ragged.push(StructWriter::new().finish(Op::NumberResp));
        assert!(Described::all_of_args(&ragged).is_err(), "a row and a fragment");
    }

    /// A framing the DN could not have meant is not an object either.
    #[test]
    fn an_impossible_framing_is_refused() {
        let mut args = one(1).args();
        let payload = args[0].bytes_mut();
        let mut writer = crate::wire::MessageBytes::from(std::mem::take(payload));
        writer.write_at(57, &[99]).unwrap();
        *payload = writer.into();
        assert!(Described::of_args(&args).is_err());
    }

    fn stream(stream: u32, first_record: u64, records: u64) -> StreamRow {
        let stream = StreamId::new(stream);
        StreamRow {
            stream,
            sn: SnId::new(0),
            first_record: ORoff::new(first_record),
            first_logical: OLoff::new(first_record * 100),
            first_extent: OEoff::new(first_record),
            stream_record_offset: SRoff::ZERO,
            records: SRoff::new(records),
            created: TimeSec::new(1_000_000),
            totals: Totals::unknown(),
            given: ExtentId::FIRST,
        }
    }

    /// The header says how many rows follow, so a reader never guesses — and the
    /// rows come back as themselves.
    #[test]
    fn a_shape_and_its_streams_survive_the_wire() {
        let shape = Shape {
            streams: StreamId::new(3),
            given: StreamId::new(2),
            extents: OEoff::new(40),
            entries: 3,
            next: ORoff::new(700),
            records: ORoff::NONE,
            logical: OLoff::NONE,
            compressed: OCoff::NONE,
        };
        let rows = vec![stream(1, 0, 300), stream(2, 300, 400)];
        let mut args = shape.args();
        for row in &rows {
            args.extend(row.args());
        }
        let (back, rest) = Shape::of_args(&args).expect("a shape");
        assert_eq!(back, shape);
        let (given, rest) = StreamRow::some_of_args(rest, back.given.number()).expect("streams");
        assert_eq!(given, rows);
        assert!(rest.is_empty());
    }

    /// ⚠️ `UNKNOWN` is *nobody asked*, not *none*, and it sits at the top of the
    /// range because zero is a count a stream can legitimately have (§8.1.6.3).
    #[test]
    fn unknown_is_not_zero() {
        assert_ne!(UNKNOWN, 0);
        let open = stream(9, 0, UNKNOWN);
        assert_eq!(open.records, SRoff::NONE, "the stream being appended to");
        let empty = stream(9, 0, 0);
        assert_eq!(
            empty.records,
            SRoff::ZERO,
            "and a sealed stream holding nothing is not the same"
        );
        assert_ne!(open, empty);
        // A plain answer knows its own entry count and nothing else.
        let plain = Shape::plain();
        assert_eq!((plain.entries, plain.extents), (1, OEoff::NONE));
        assert!(!plain.more(), "nothing follows a plain answer");
    }

    /// The header's count is what bounds the read, so a truncated answer is refused
    /// rather than read as fewer rows.
    #[test]
    fn a_shape_promising_more_rows_than_it_carries_is_refused() {
        let shape = Shape {
            streams: StreamId::new(9),
            given: StreamId::new(3),
            extents: OEoff::NONE,
            entries: 4,
            next: ORoff::NONE,
            records: ORoff::NONE,
            logical: OLoff::NONE,
            compressed: OCoff::NONE,
        };
        let mut args = shape.args();
        args.extend(stream(1, 0, 10).args());
        let (back, rest) = Shape::of_args(&args).expect("a shape");
        assert!(
            StreamRow::some_of_args(rest, back.given.number()).is_err(),
            "three promised, one given"
        );
    }

    fn extent(id: u64, first_record: u64, records: u64) -> ExtentRow {
        ExtentRow {
            sn: SnId::new(2),
            id: ExtentId::of_number(id).expect("an extent"),
            created: TimeSec::new(1_000_000),
            first_record: SRoff::new(first_record),
            first_logical: SLoff::new(first_record * 100),
            ordinal: first_record,
            records: ERoff::new(records as u32),
            logical: if records == UNKNOWN {
                ELoff::NONE
            } else {
                ELoff::new(records as u32 * 100)
            },
            length: if records == UNKNOWN { ECoff::NONE } else { ECoff::new(records as u32 * 10) },
            disks: vec![
                (EnId::new(3), DiskId::new(0)),
                (EnId::new(1), DiskId::new(0)),
                (EnId::new(0), DiskId::new(0)),
                (EnId::new(2), DiskId::new(0)),
            ],
            selected: None,
        }
    }

    /// A run of extents, with the instance list length-prefixed so a sealed extent
    /// may later carry a different number than an open one.
    #[test]
    fn a_run_of_extents_survives_the_wire() {
        let totals = Totals {
            extents: ExtentId::new(5),
            logical: SLoff::new(900),
            compressed: SCoff::new(300),
        };
        let run = ExtentRun {
            stream: StreamId::new(7),
            totals,
            given: ExtentId::new(2),
            next: SRoff::new(90),
        };
        let rows = vec![extent(1, 0, 40), extent(2, 40, 50)];
        let mut args = run.args();
        for row in &rows {
            args.extend(row.args());
        }
        let (back, rest) = ExtentRun::of_args(&args).expect("a run");
        assert_eq!(back, run);
        let (given, rest) = ExtentRow::some_of_args(rest, back.given.number()).expect("extents");
        assert_eq!(given, rows);
        assert!(rest.is_empty());
        assert_eq!(
            given[0].disks,
            vec![
                (EnId::new(3), DiskId::new(0)),
                (EnId::new(1), DiskId::new(0)),
                (EnId::new(0), DiskId::new(0)),
                (EnId::new(2), DiskId::new(0)),
            ],
            "primary first, in order"
        );
    }

    /// Instance lists of different lengths in one answer, which is what erasure
    /// coding will produce once a sealed extent has fragments instead of copies.
    #[test]
    fn extents_may_carry_different_numbers_of_instances() {
        let mut wide = extent(1, 0, 40);
        wide.disks = (0..9).map(|i| (EnId::new(i), DiskId::new(0))).collect();
        let narrow = ExtentRow { disks: vec![(EnId::new(9), DiskId::new(0))], ..extent(2, 40, 50) };
        let mut args = Vec::new();
        args.extend(wide.args());
        args.extend(narrow.args());
        let (rows, rest) = ExtentRow::some_of_args(&args, 2).expect("extents");
        assert_eq!(rows[0].disks.len(), 9);
        assert_eq!(rows[1].disks.len(), 1);
        assert!(rest.is_empty());
    }

    /// ⚠️ Sealed is not a field: it is whether the record count is known. Carrying it
    /// twice would let the two copies disagree.
    #[test]
    fn sealed_is_whether_the_count_is_known() {
        assert!(extent(1, 0, 40).sealed());
        assert!(!extent(2, 40, UNKNOWN).sealed(), "the one being appended to");
        assert!(extent(3, 90, 0).sealed(), "and a sealed extent holding nothing is sealed");
    }

    /// A row claiming more instances than it carries is refused rather than read
    /// short, which is the length-prefix equivalent of a ragged answer.
    #[test]
    fn an_extent_lying_about_its_instances_is_refused() {
        let mut args = extent(1, 0, 40).args();
        let payload = args[0].bytes_mut();
        let mut writer = crate::wire::MessageBytes::from(std::mem::take(payload));
        writer.write_at(56, &99u32.to_le_bytes()).unwrap();
        *payload = writer.into();
        assert!(ExtentRow::of_args(&args).is_err());
        assert!(ExtentRow::of_args(&args[..0]).is_err(), "and a short row too");
    }

    /// And the counts survive being complete while the detail is partial, which is
    /// the whole point of §9.1.3.2.
    #[test]
    fn an_answer_can_be_complete_in_counts_and_partial_in_detail() {
        let shape = Shape {
            streams: StreamId::new(1000),
            given: StreamId::new(2),
            extents: OEoff::NONE,
            entries: 3,
            next: ORoff::new(512),
            records: ORoff::NONE,
            logical: OLoff::NONE,
            compressed: OCoff::NONE,
        };
        let args = shape.args();
        let (back, _) = Shape::of_args(&args).expect("a shape");
        assert_eq!(back.streams, StreamId::new(1000), "how many there are");
        assert_eq!(back.given, StreamId::new(2), "how many are described");
        assert!(back.more(), "and where to carry on");
        assert_eq!(back.next, ORoff::new(512));
    }

    /// ⚠️ **The rule #111 turns on**, tested where it lives rather than through the tier that
    /// calls it. A caller with no opinion gets whatever the path points at, which is what a
    /// path means; a caller with one gets an error rather than a different object.
    #[test]
    fn an_expectation_holds_only_for_the_object_it_names() {
        let mine = ObjectName {
            range: RangeId::new(2),
            object: ObjectId::new(7),
            created: TimeSec::new(1_000_000),
        };
        assert!(Expecting::whatever().holds(mine), "no opinion, so anything");
        assert!(!Expecting::whatever().asked());
        assert!(Expecting::of(mine).holds(mine));

        // ⚠️ Every component, because any one of them differing is a different object — and
        // the second is the one a replacement inside a second will *not* differ in (§17.35.2).
        for other in [
            ObjectName { range: RangeId::new(3), ..mine },
            ObjectName { object: ObjectId::new(8), ..mine },
            ObjectName { created: TimeSec::new(1_000_001), ..mine },
        ] {
            assert!(!Expecting::of(mine).holds(other), "{other} is not {mine}");
        }
    }

    /// ⚠️ **`NONE` is "no opinion", and zero is a real object** — the sentinel moved to the top
    /// of the range so that slot 0 of an arena is usable (§17.37.2). A test with zero meaning
    /// nothing is exactly what would have gone on passing while an object numbered zero became
    /// unaddressable.
    #[test]
    fn an_unset_object_is_no_opinion_and_zero_is_not() {
        let unset =
            ObjectName { range: RangeId::new(4), object: ObjectId::NONE, created: TimeSec::new(9) };
        assert!(!Expecting::of(unset).asked(), "a range and a second alone name nothing");
        let first =
            ObjectName { range: RangeId::new(0), object: ObjectId::FIRST, created: TimeSec::EPOCH };
        assert!(Expecting::of(unset).holds(first), "no opinion holds of anything");
        assert!(Expecting::of(first).asked(), "and object zero is an object");
        assert!(!Expecting::of(first).holds(unset));
    }
}
