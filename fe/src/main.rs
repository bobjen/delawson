//! FE, the Front End: authorization, and coordinating a client's request across
//! the tiers.
//!
//! Authorization does not exist yet, so what FE does today is forward and
//! coordinate. A create or a lookup goes to a DN, and the DN goes on to an SN. An
//! An append is routed by the DN to a stream, then by the SN to an extent and
//! stage. A cached open extent can take the bytes directly; on rollover, FE sends
//! metadata to SN and the primary EN fetches the retained payload from FE.
//!
//! **A forward holds nothing while it waits.** The request is handed on with the
//! client's `Reply` attached to the answer, and the read loop goes back to reading.
//! What is in flight is a table entry per request, not a thread, which is the
//! difference between a forwarding tier that costs a forward and one that costs a
//! thread.
//!
//! **The extent a stream is appending to is remembered, so the SN is asked once per
//! extent and not once per append.** The SN places stages and then gets out of
//! the write path, which it cannot do if every write consults it. Losing what is
//! remembered costs one ask and nothing else, so an FE holding it is still an FE
//! that holds no state.
//!
//! **One last-object route is a temporary cache while the broader FE design waits.**
//! Once SN has confirmed its stream is open, another append to that path skips DN;
//! an open extent then lets it skip SN too.

use common::Result;
use common::block::{Holds, expand};
use common::config::Compress;
use common::config::{FEConfig, ServiceKind};
use common::deletion::{Delete, Target, read_soft_deleted, with_read_soft_deleted};
use common::framing::Framing;
#[cfg(test)]
use common::ids::StageId;
use common::ids::{DiskId, DnId, EnId, ExtentId, SnId, StreamId};
use common::info::{
    AppendFlags, Batch, BatchObjectInfoRanges, Described, Expecting, ExtentInfo, ExtentOffset,
    ExtentRangeSet, ExtentRangeStream, ExtentReference, ExtentRow, INDEX_NONE, InfoMetric,
    InfoRange, ObjectRangeInfo, Shape, StreamDone, StreamExtentRange, StreamName, StreamRow,
    Totals, UNKNOWN, UserRangeEnd, UserRangeSegment, UserRangeStart, Wanted, read_batch_ranges,
    write_batch_ranges,
};
use common::logw;
use common::offset::{ELoff, ERoff, OCoff, OEoff, OLoff, ORoff, SRoff};
use common::range::{
    Budget, Detail, ExtentCovered, ExtentRange, ExtentStart, Filled, ObjectCovered, ObjectPiece,
    Piece, Range, Start, Want,
};
use common::routing;
use common::server::{self, Process, Reply, Service};
use common::time::TimeSec;
use common::{
    AppendBlock, AppendIntent, AppendPayloadMetadata, AppendPiece, Arg, EnReceipt, Op, Receipt,
    Req, Resp, Status, StructWriter, structure,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const SERVES: &[Op] = &[
    Op::MakeDirectory,
    Op::RemoveDirectory,
    Op::List,
    Op::Stat,
    Op::CreateObject,
    Op::BatchCreate,
    Op::ObjectInfo,
    Op::BatchInfo,
    Op::DeleteObject,
    Op::SoftDeleteObject,
    Op::UndeleteObject,
    Op::SetExpiry,
    Op::CloneObject,
    Op::ConcatObjects,
    Op::SealObject,
    Op::AppendRecord,
    Op::InsertRecord,
    Op::UpdateRecord,
    Op::DeleteRecord,
    Op::ReadRecord,
    Op::Scan,
    Op::Count,
    Op::TimeRange,
    Op::FetchAppendPayload,
];

/// What a DN can answer on its own. The rest of `SERVES` is here so that a client
/// sending it is told it is unbuilt rather than misdirected.
const FORWARDED: &[Op] = &[
    Op::CreateObject,
    Op::BatchCreate,
    Op::ObjectInfo,
    Op::BatchInfo,
    Op::ConcatObjects,
    Op::SoftDeleteObject,
    Op::DeleteObject,
];

/// How many sealed extents an append will step over before giving up. More than one
/// because other writers are filling extents at the same time; bounded because
/// stepping over them for ever would be a livelock rather than progress.
const TRIES: u32 = 8;

/// What FE coordinates rather than forwards.
const COORDINATED: &[Op] = &[Op::AppendRecord, Op::ReadRecord];

/// An extent, as the SN described it.
#[derive(Clone)]
struct Open {
    sn: SnId,
    id: ExtentId,
    /// The primary is the only instance route FE needs to retain for an open extent.
    primary: (EnId, DiskId),
    created: TimeSec,
    /// The stream-local number of this extent's first record, which is what turns an
    /// extent-local number into a durable reference.
    first_record: SRoff,
    /// Records in it, or zero for the extent still being appended to — whose count
    /// changes with every append and is therefore not a thing to remember.
    records: ERoff,
    /// The framing used for records in this extent.
    _framing: Framing,
}

impl Open {
    /// Read the regular extent placement response used by lookups. FE treats the
    /// stage field as opaque and retains only the primary route.
    fn of(sn: SnId, framing: Framing, args: &[Arg]) -> Option<Open> {
        let (mut payload, rest) = structure(args, Op::ExtentResp, "an extent response").ok()?;
        if !rest.is_empty() {
            return None;
        }
        let id = payload.extent_id().ok()?;
        let _ignored_stage = payload.number_u32().ok()?;
        let created = payload.time_sec().ok()?;
        let first_record = payload.sroff().ok()?;
        let records = payload.eroff().ok()?;
        let count = payload.number_u32().ok()?;
        if count == 0 {
            return None;
        }
        let mut primary = None;
        for at in 0..count {
            let member = (payload.en_id().ok()?, payload.disk_id().ok()?);
            if at == 0 {
                primary = Some(member);
            }
        }
        payload.done().ok()?;
        Some(Open { sn, id, primary: primary?, created, first_record, records, _framing: framing })
    }

    /// The append route contains only the fields FE needs after SN has told the
    /// primary EN which stage owns the extent and where to fetch the payload.
    fn of_append_route(sn: SnId, framing: Framing, args: &[Arg]) -> Option<Open> {
        let (mut payload, rest) = structure(args, Op::AppendRouteResp, "an append route").ok()?;
        if !rest.is_empty() {
            return None;
        }
        let id = payload.extent_id().ok()?;
        let created = payload.time_sec().ok()?;
        let first_record = payload.sroff().ok()?;
        let records = payload.eroff().ok()?;
        let primary = (payload.en_id().ok()?, payload.disk_id().ok()?);
        payload.done().ok()?;
        Some(Open { sn, id, primary, created, first_record, records, _framing: framing })
    }

    /// Whether a stream-local record is in this extent. False for an extent whose
    /// count is not known, which is the one still being appended to.
    fn holds(&self, record: SRoff) -> bool {
        self.records > ERoff::ZERO
            && record >= self.first_record
            && record
                < self
                    .first_record
                    .plus(SRoff::from_extent(self.records))
                    .expect("extent record range fits")
    }
}

/// An append waiting for an extent to append to.
struct Wanting {
    path: String,
    located: Located,
    framing: Framing,
    flags: AppendFlags,
    crc: u64,
    body: Vec<u8>,
    payloads_prepared: bool,
    request: Arc<Req>,
    /// What the writer said the block holds: compressed size, logical size, records.
    /// Carried, never invented and never recomputed.
    holds: Holds,
    tail: Vec<AppendPart>,
    tries: u32,
    reply: Respond,
}

/// A one-shot continuation that can be shared between the seal and delete paths.
/// It lets FE continue with deletion after the asynchronous seal completes without
/// holding a worker thread or trying to clone the transport Reply.
#[derive(Clone)]
struct Respond(Arc<Mutex<Option<Box<dyn FnOnce(Resp) + Send + 'static>>>>);

impl Respond {
    fn new(done: impl FnOnce(Resp) + Send + 'static) -> Self {
        Self(Arc::new(Mutex::new(Some(Box::new(done)))))
    }

    fn send(&self, answer: Resp) {
        if let Some(done) = self.0.lock().expect("FE response callback").take() {
            done(answer);
        }
    }
}

impl From<Reply> for Respond {
    fn from(reply: Reply) -> Self {
        Self::new(move |answer| reply.send(answer))
    }
}

#[derive(Clone)]
struct AppendPart {
    holds: Holds,
    crc: u64,
    body: Vec<u8>,
}

/// What the FE remembers about one stream. Nothing here is state in the sense that
/// matters: losing all of it costs asks, not correctness.
#[derive(Default)]
struct Stream {
    /// The extent appends are landing in.
    open: Option<Open>,
    /// Whether the current extent is known to have sealed. `None` means FE has not
    /// learned about a current extent yet; an open extent is never guessed from a
    /// stale route.
    extent_sealed: Option<bool>,
    /// The most recent seal FE learned, including its placement and the totals SN
    /// needs when the next append opens an extent.
    last_sealed: Option<(ExtentId, Filled)>,
    /// The most recent sealed extent FE can use for a read without asking SN.
    /// Older extents are looked up at SN rather than retained in an unbounded list.
    sealed: Option<Open>,
}

/// What an append should do about finding somewhere to put itself.
#[derive(Debug, PartialEq, Eq)]
enum Plan {
    /// Use the extent that is open.
    Use,
    /// Ask the SN for the next one.
    Ask,
}

impl Stream {
    /// Cache the last extent's own count after an explicit seal.
    fn seal_open(&mut self, filled: Filled) {
        if let Some(mut old) = self.open.take() {
            old.records = filled.records;
            self.remember(old.clone());
            self.last_sealed = Some((old.id, filled));
        }
        self.extent_sealed = Some(true);
    }

    /// Decide what an append should do, and record what the decision implies.
    ///
    /// `sealed` is `(extent, records)` when the caller has just been told that extent
    /// filled up. Remembering it here rather than forgetting it is what lets a read of
    /// those records skip the SN afterwards.
    fn plan(&mut self, sealed: Option<(ExtentId, Filled)>) -> Plan {
        let stale = sealed.map(|(id, _)| id);
        if self.extent_sealed == Some(true) && sealed.is_none() {
            return Plan::Ask;
        }
        if self.open.is_some() && self.open.as_ref().map(|open| open.id) != stale {
            // Either nothing has filled, or somebody has already replaced what did.
            self.extent_sealed = Some(false);
            return Plan::Use;
        }
        if let Some((id, filled)) = sealed
            && let Some(mut open) = self.open.take().filter(|open| open.id == id)
        {
            open.records = filled.records;
            self.remember(open.clone());
            self.last_sealed = Some((open.id, filled));
            self.extent_sealed = Some(true);
        }
        Plan::Ask
    }

    /// The sealed extent holding a stream-local record, if this FE knows of it.
    fn holding(&self, record: SRoff) -> Option<Open> {
        self.sealed.as_ref().filter(|extent| extent.holds(record)).cloned()
    }

    /// Remember one sealed extent learned from SN. Older extents can be looked up at
    /// SN, so they do not accumulate in FE memory.
    fn remember(&mut self, extent: Open) {
        if extent.records > ERoff::ZERO {
            self.sealed = Some(extent);
        }
    }
}

struct FE {
    config: FEConfig,
    /// Temporary one-entry path-to-stream cache, not the broader FE cache design.
    /// A known open stream can skip DN; sealed or unknown routes cannot.
    last_object: Mutex<Option<(String, ObjectRoute)>>,
    /// Payloads remain available for an EN retry until the append response returns.
    append_payloads: Mutex<HashMap<u64, Arc<Req>>>,
    next_append_ticket: AtomicU64,
}

struct ObjectRoute {
    located: Located,
    stream_sealed: Option<bool>,
    /// State for this route's one cached stream and its most recent extent.
    stream: Stream,
    /// A new stream's first append must ask SN to create its first extent.
    new_stream_pending: bool,
}

impl Service for FE {
    fn serves(&self) -> &'static [Op] {
        SERVES
    }

    fn workers(&self) -> usize {
        self.config.knobs.workers
    }

    /// Everything FE does is answered by somebody else, so no answer comes from
    /// the thread that read the request.
    fn defers(&self, op: Op) -> bool {
        FORWARDED.contains(&op) || COORDINATED.contains(&op)
    }

    /// Only control operations are answered on the read loop. Everything that
    /// touches another process runs on worker threads so the read loop never stalls.
    fn inline(&self, op: Op) -> bool {
        matches!(op, Op::Ping | Op::Status | Op::Shutdown | Op::Sites)
    }

    fn handle(self: &Arc<Self>, process: &Arc<Process>, request: Req, reply: Reply) {
        if request.op() == Op::FetchAppendPayload {
            return self.fetch_append_payload(&request, reply);
        }
        match request.op() {
            Op::SoftDeleteObject | Op::DeleteObject => {
                return self.delete_after_seal(process, &request, reply);
            }
            Op::AppendRecord => return self.append(process, request, reply),
            Op::ReadRecord => return self.read(process, &request, reply),
            Op::SealObject => return self.seal_object(process, &request, reply),
            _ => {}
        }
        if !FORWARDED.contains(&request.op()) {
            reply.send(server::unbuilt(process, SERVES, &request));
            return;
        }
        match request.op() {
            Op::BatchInfo => self.batch(process, &request, reply),
            Op::BatchCreate => self.create(process, &request, reply),
            _ => self.onward(process, &request, reply),
        }
    }

    fn status(&self, _process: &Process) -> Vec<String> {
        let last = self.last_object.lock().expect("last object route");
        let stream = last.as_ref().map(|(_, route)| &route.stream);
        vec![
            format!("stateless {}", self.config.stateless),
            format!("cached_object {}", usize::from(last.is_some())),
            format!("cached_open_extent {}", usize::from(stream.is_some_and(|s| s.open.is_some()))),
            format!(
                "cached_sealed_extent {}",
                usize::from(stream.is_some_and(|s| s.sealed.is_some()))
            ),
        ]
    }
}

impl FE {
    fn remember_object(&self, path: &str, located: Located, stream_sealed: Option<bool>) {
        let mut last = self.last_object.lock().expect("last object route");
        if let Some((cached_path, route)) = last.as_mut()
            && cached_path == path
            && route.located.stream == located.stream
        {
            route.located = located;
            if stream_sealed.is_some() {
                route.stream_sealed = stream_sealed;
            }
            return;
        }
        *last = Some((
            path.to_owned(),
            ObjectRoute {
                located,
                stream_sealed,
                stream: Stream::default(),
                new_stream_pending: false,
            },
        ));
    }

    fn mark_new_stream(&self, path: &str, located: Located) {
        let mut last = self.last_object.lock().expect("last object route");
        if let Some((cached_path, route)) = last.as_mut()
            && cached_path == path
            && route.located.stream == located.stream
        {
            route.located = located;
            route.stream_sealed = None;
            route.new_stream_pending = true;
            return;
        }
        *last = Some((
            path.to_owned(),
            ObjectRoute {
                located,
                stream_sealed: None,
                stream: Stream::default(),
                new_stream_pending: true,
            },
        ));
    }

    fn note_object_stream(&self, path: &str, stream: StreamName, sealed: bool) {
        let mut last = self.last_object.lock().expect("last object route");
        if let Some((cached_path, route)) = last.as_mut()
            && cached_path == path
            && route.located.stream == stream
        {
            route.stream_sealed = Some(sealed);
        }
    }

    fn note_extent(&self, stream: StreamName, sealed: bool) {
        let mut last = self.last_object.lock().expect("last object route");
        if let Some((_, route)) = last.as_mut()
            && route.located.stream == stream
        {
            route.stream.extent_sealed = Some(sealed);
        }
    }

    fn update_cached_stream(
        &self,
        path: &str,
        stream: StreamName,
        update: impl FnOnce(&mut Stream),
    ) {
        let mut last = self.last_object.lock().expect("last object route");
        if let Some((cached_path, route)) = last.as_mut()
            && cached_path == path
            && route.located.stream == stream
        {
            update(&mut route.stream);
        }
    }

    fn update_cached_stream_by_name(&self, stream: StreamName, update: impl FnOnce(&mut Stream)) {
        let mut last = self.last_object.lock().expect("last object route");
        if let Some((_, route)) = last.as_mut()
            && route.located.stream == stream
        {
            update(&mut route.stream);
        }
    }

    fn forget_object(&self, path: &str) {
        let mut last = self.last_object.lock().expect("last object route");
        if last.as_ref().is_some_and(|(cached_path, _)| cached_path == path) {
            *last = None;
        }
    }

    fn forget_object_stream(&self, path: &str, stream: StreamName) {
        let mut last = self.last_object.lock().expect("last object route");
        if last.as_ref().is_some_and(|(cached_path, route)| {
            cached_path == path && route.located.stream == stream
        }) {
            *last = None;
        }
    }

    /// Force the current tail extent closed, then close its stream and record the
    /// final stream count at the DN. This is deliberately separate from extent
    /// filling: an object may be closed while its last extent is only partly full.
    fn seal_object(self: &Arc<Self>, process: &Arc<Process>, request: &Req, reply: Reply) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::SealObject, "a seal-object request") {
                Ok(value) => value,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
        let path = match payload.text() {
            Ok(path) => path,
            Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
        };
        if !rest.is_empty() || payload.done().is_err() {
            return reply
                .send(Resp::error(Status::BadRequest, "seal-object has trailing arguments"));
        }
        let lookup_path = path.clone();
        self.resolve(
            process,
            &lookup_path,
            Expecting::whatever(),
            None,
            reply,
            move |fe, process, located, reply| {
                fe.begin_object_seal(
                    process,
                    path,
                    located,
                    Respond::new(move |answer| reply.send(answer)),
                );
            },
        );
    }

    fn delete_after_seal(self: &Arc<Self>, process: &Arc<Process>, request: &Req, reply: Reply) {
        let deletion =
            match Delete::of_with_limit(request, process.cluster.max_soft_delete_retention_secs) {
                Ok(deletion) => deletion,
                Err(error) => {
                    return reply.send(Resp::error(Status::BadRequest, error.to_string()));
                }
            };
        let Target::Object(path) = deletion.target else {
            return reply.send(Resp::error(Status::BadRequest, "expected an object"));
        };
        let delete_request = request.clone();
        let lookup_path = path.clone();
        self.resolve(
            process,
            &lookup_path,
            Expecting::whatever(),
            None,
            reply,
            move |fe, process, located, reply| {
                let reply = Respond::new(move |answer| reply.send(answer));
                let process = Arc::clone(process);
                let process_for_delete = Arc::clone(&process);
                let fe_for_done = Arc::clone(fe);
                let path_for_delete = path.clone();
                let done = Respond::new(move |answer| {
                    if answer.status != Status::Ok {
                        return reply.send(answer);
                    }
                    let dn = format!("DN{}", located.dn);
                    let fe_for_delete = Arc::clone(&fe_for_done);
                    let deleted_path = path_for_delete.clone();
                    let reply_on_error = reply.clone();
                    if let Err(error) =
                        process_for_delete.ask(&dn, &delete_request, move |answer| {
                            if answer.status == Status::Ok {
                                fe_for_delete.forget_object(&deleted_path);
                            }
                            reply.send(answer);
                        })
                    {
                        reply_on_error.send(Resp::error(Status::Internal, error.to_string()));
                    }
                });
                fe.begin_object_seal(&process, path, located, done);
            },
        );
    }

    fn begin_object_seal(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: String,
        located: Located,
        reply: Respond,
    ) {
        let mut payload = StructWriter::new();
        payload.text(&path);
        let ask = Req::new(Op::SealObject).structure(payload);
        let dn = format!("DN{}", located.dn);
        let fe = Arc::clone(self);
        let fe_on_error = Arc::clone(self);
        let onward = Arc::clone(process);
        let callback_process = Arc::clone(&onward);
        let process_on_error = Arc::clone(&onward);
        let path_on_error = path.clone();
        let reply_on_error = reply.clone();
        if let Err(error) = process.ask(&dn, &ask, move |answer| {
            if answer.status != Status::Ok {
                fe.abort_dn_gate(&callback_process, located, &path);
                return reply.send(answer);
            }
            let Some(located) = Located::of(answer.args()) else {
                fe.abort_dn_gate(&callback_process, located, &path);
                return reply.send(Resp::error(
                    Status::Internal,
                    "DN object seal gate returned no tail description",
                ));
            };
            let cached = fe
                .last_object
                .lock()
                .expect("last object route")
                .as_ref()
                .and_then(|(_, route)| {
                    (route.located.stream == located.stream).then(|| route.stream.open.clone())
                })
                .flatten();
            if let Some(open) = cached {
                fe.begin_stream_seal(&callback_process, path, located, open, reply);
                return;
            }

            let mut payload = StructWriter::new();
            payload.range_id(located.stream.range);
            payload.stream_id(located.stream.stream);
            payload.time_sec(located.stream.created);
            let open = Req::new(Op::OpenExtent).structure(payload);
            let sn = format!("SN{}", located.sn);
            let fe = Arc::clone(&fe);
            let fe_on_error = Arc::clone(&fe);
            let process = Arc::clone(&callback_process);
            let process_on_error = Arc::clone(&callback_process);
            let path_for_open = path.clone();
            let path_on_error = path.clone();
            let reply_on_open_error = reply.clone();
            if let Err(error) = callback_process.ask(&sn, &open, move |answer| {
                if answer.status == Status::Sealed {
                    let done = match StreamDone::of_args(answer.args()) {
                        Ok((done, [])) => done,
                        _ => {
                            fe.abort_dn_gate(&process, located, &path_for_open);
                            return reply.send(Resp::error(
                                Status::Internal,
                                "sealed stream returned no totals",
                            ));
                        }
                    };
                    return fe.finish_dn_seal(&process, path_for_open, located, done, reply, None);
                }
                let Some(open) = (answer.status == Status::Ok)
                    .then(|| Open::of(located.sn, located.framing, answer.args()))
                    .flatten()
                else {
                    fe.abort_dn_gate(&process, located, &path_for_open);
                    return reply.send(answer);
                };
                fe.begin_stream_seal(&process, path_for_open, located, open, reply);
            }) {
                logw!("could not reach an SN", "sn {sn},{error}");
                fe_on_error.abort_dn_gate(&process_on_error, located, &path_on_error);
                reply_on_open_error.send(Resp::error(Status::Internal, error.to_string()));
            }
        }) {
            logw!("could not reach a DN", "dn {},{error}", located.dn);
            fe_on_error.abort_dn_gate(&process_on_error, located, &path_on_error);
            reply_on_error.send(Resp::error(Status::Internal, error.to_string()));
        }
    }

    fn begin_stream_seal(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: String,
        located: Located,
        open: Open,
        reply: Respond,
    ) {
        let mut payload = StructWriter::new();
        payload.range_id(located.stream.range);
        payload.stream_id(located.stream.stream);
        payload.time_sec(located.stream.created);
        payload.extent_id(open.id);
        let ask = Req::new(Op::SealStream).structure(payload);
        let sn = format!("SN{}", located.sn);
        let fe = Arc::clone(self);
        let process = Arc::clone(process);
        let process_for_callback = Arc::clone(&process);
        let fe_for_error = Arc::clone(self);
        let process_on_error = Arc::clone(&process);
        let path_for_error = path.clone();
        let path_for_callback = path_for_error.clone();
        let reply_on_error = reply.clone();
        if let Err(error) = process.ask(&sn, &ask, move |answer| {
            if answer.status == Status::Sealed {
                let done = match StreamDone::of_args(answer.args()) {
                    Ok((done, [])) => done,
                    _ => {
                        fe.abort_dn_gate(&process_for_callback, located, &path_for_callback);
                        return reply.send(Resp::error(
                            Status::Internal,
                            "sealed stream returned no totals",
                        ));
                    }
                };
                return fe.finish_dn_seal(&process_for_callback, path, located, done, reply, None);
            }
            if answer.status != Status::Ok {
                fe.abort_dn_gate(&process_for_callback, located, &path_for_callback);
                return reply.send(answer);
            }
            fe.force_seal(&process_for_callback, path, located, open, reply, None, true);
        }) {
            logw!("could not reach an SN", "sn {sn},{error}");
            fe_for_error.abort_dn_gate(&process_on_error, located, &path_for_error);
            reply_on_error.send(Resp::error(Status::Internal, error.to_string()));
        }
    }

    fn abort_dn_gate(&self, process: &Process, located: Located, path: &str) {
        let mut payload = StructWriter::new();
        payload.text(path);
        payload.stream_id(StreamId::NONE);
        let ask = Req::new(Op::SealObject).structure(payload);
        let _ = process.ask(&format!("DN{}", located.dn), &ask, |_| {});
    }

    fn abort_sn_gate(&self, process: &Process, located: Located) {
        let mut payload = StructWriter::new();
        payload.range_id(located.stream.range);
        payload.stream_id(located.stream.stream);
        payload.time_sec(located.stream.created);
        payload.extent_id(ExtentId::NONE);
        let ask = Req::new(Op::SealStream).structure(payload);
        let _ = process.ask(&format!("SN{}", located.sn), &ask, |_| {});
    }

    fn finish_dn_seal(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: String,
        located: Located,
        done: StreamDone,
        reply: Respond,
        after: Option<Resp>,
    ) {
        let mut payload = StructWriter::new();
        payload.text(&path);
        payload.stream_id(located.stream.stream);
        done.write(&mut payload);
        let ask = Req::new(Op::SealObject).structure(payload);
        let dn = format!("DN{}", located.dn);
        let process = Arc::clone(process);
        let process_on_error = Arc::clone(&process);
        let path_on_error = path.clone();
        let fe = Arc::clone(self);
        let process_for_callback = Arc::clone(&process);
        let path_for_callback = path.clone();
        let reply_on_error = reply.clone();
        if let Err(error) = process.ask(&dn, &ask, move |answer| {
            if answer.status == Status::Ok {
                if after.is_none() {
                    fe.note_object_stream(&path_for_callback, located.stream, true);
                }
                reply.send(after.unwrap_or(answer));
            } else {
                fe.abort_dn_gate(&process_for_callback, located, &path_for_callback);
                reply.send(answer);
            }
        }) {
            logw!("could not reach a DN", "dn {},{error}", located.dn);
            self.abort_dn_gate(&process_on_error, located, &path_on_error);
            reply_on_error.send(Resp::error(Status::Internal, error.to_string()));
        }
    }

    fn force_seal(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: String,
        located: Located,
        open: Open,
        reply: Respond,
        after: Option<Resp>,
        gated: bool,
    ) {
        let (en, disk) = open.primary;
        let mut payload = StructWriter::new();
        payload.en_id(en);
        payload.disk_id(disk);
        payload.sn_id(open.sn);
        payload.extent_id(open.id);
        payload.time_sec(open.created);
        let ask = Req::new(Op::ForceSealExtent).structure(payload);
        let fe = Arc::clone(self);
        let fe_on_error = Arc::clone(self);
        let onward = Arc::clone(process);
        let callback_process = Arc::clone(&onward);
        let process_on_error = Arc::clone(&onward);
        let path_on_error = path.clone();
        let reply_on_en_error = reply.clone();
        if let Err(e) = onward.ask(&format!("EN{en}"), &ask, move |answer| {
            let empty = answer.status == Status::BadRequest
                && answer.message().is_some_and(|message| message.starts_with("no extent "));
            if answer.status != Status::Ok && !empty {
                if gated {
                    fe.abort_sn_gate(&callback_process, located);
                    fe.abort_dn_gate(&callback_process, located, &path);
                }
                return reply.send(answer);
            }
            let filled = if empty {
                Filled::default()
            } else {
                match Filled::of_args(answer.args()) {
                    Ok((filled, [])) => filled,
                    _ => {
                        if gated {
                            fe.abort_sn_gate(&callback_process, located);
                            fe.abort_dn_gate(&callback_process, located, &path);
                        }
                        return reply
                            .send(Resp::error(Status::Internal, "force-seal returned no totals"));
                    }
                }
            };
            fe.finish_extent_seal(
                &callback_process,
                path,
                located,
                open.id,
                filled,
                reply,
                after,
                gated,
            );
        }) {
            logw!("could not reach an EN", "en {en},{e}");
            if gated {
                fe_on_error.abort_sn_gate(&process_on_error, located);
                fe_on_error.abort_dn_gate(&process_on_error, located, &path_on_error);
            }
            reply_on_en_error.send(Resp::error(Status::Internal, e.to_string()));
        }
    }

    fn finish_extent_seal(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: String,
        located: Located,
        extent: ExtentId,
        filled: Filled,
        reply: Respond,
        after: Option<Resp>,
        gated: bool,
    ) {
        let mut payload = StructWriter::new();
        payload.range_id(located.stream.range);
        payload.stream_id(located.stream.stream);
        payload.time_sec(located.stream.created);
        payload.extent_id(extent);
        payload.eroff(filled.records);
        payload.eloff(filled.logical);
        payload.ecoff(filled.compressed);
        let seal = Req::new(Op::SealStream).structure(payload);
        let stream = located.stream;
        let fe = Arc::clone(self);
        let fe_on_error = Arc::clone(self);
        let onward = Arc::clone(process);
        let callback_process = Arc::clone(&onward);
        let process_on_error = Arc::clone(&onward);
        let path_on_error = path.clone();
        let reply_on_sn_error = reply.clone();
        let sn = format!("SN{}", located.sn);
        if let Err(error) = process.ask(&sn, &seal, move |answer| {
            if answer.status != Status::Ok {
                if gated {
                    fe.abort_sn_gate(&callback_process, located);
                    fe.abort_dn_gate(&callback_process, located, &path);
                }
                return reply.send(answer);
            }
            let done = match StreamDone::of_args(answer.args()) {
                Ok((done, [])) => done,
                _ => {
                    if gated {
                        fe.abort_sn_gate(&callback_process, located);
                        fe.abort_dn_gate(&callback_process, located, &path);
                    }
                    return reply.send(Resp::error(
                        Status::Internal,
                        "sealed-stream returned no record count",
                    ));
                }
            };
            if after.is_none() {
                fe.update_cached_stream(&path, stream, |state| state.seal_open(filled));
                fe.note_object_stream(&path, stream, true);
            }
            fe.finish_dn_seal(&callback_process, path, located, done, reply, after);
        }) {
            logw!("could not reach an SN", "sn {sn},{error}");
            if gated {
                fe_on_error.abort_sn_gate(&process_on_error, located);
                fe_on_error.abort_dn_gate(&process_on_error, located, &path_on_error);
            }
            reply_on_sn_error.send(Resp::error(Status::Internal, error.to_string()));
        }
    }

    /// Complete an append that seals its object. If SN handled the append, its
    /// response includes the sealed stream totals, so FE can finish at DN without
    /// sending a redundant SealStream request. A direct-to-EN append still asks SN
    /// to seal the stream and provide those totals.
    fn finish_self_sealing_append(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: String,
        located: Located,
        en_answer: Option<&Resp>,
        stream_done: Option<StreamDone>,
        receipt_answer: Resp,
        reply: Respond,
    ) {
        if let Some(done) = stream_done {
            self.finish_dn_seal(process, path, located, done, reply, Some(receipt_answer));
        } else {
            let Some(en_answer) = en_answer else {
                return reply.send(Resp::error(
                    Status::Internal,
                    "a self-sealing EN append had neither an EN receipt nor SN stream totals",
                ));
            };
            let (receipt, sealed) = match EnReceipt::read_with_seal(en_answer.args()) {
                Ok(result) => result,
                Err(error) => return reply.send(Resp::error(Status::Internal, error.to_string())),
            };
            let Some(filled) = sealed else {
                return reply.send(Resp::error(
                    Status::Internal,
                    "the EN append did not return the requested seal",
                ));
            };
            self.finish_extent_seal(
                process,
                path,
                located,
                receipt.extent,
                filled,
                reply,
                Some(receipt_answer),
                false,
            );
        }
    }

    fn new(config: FEConfig) -> FE {
        FE {
            config,
            last_object: Mutex::new(None),
            append_payloads: Mutex::new(HashMap::new()),
            next_append_ticket: AtomicU64::new(1),
        }
    }

    fn fetch_append_payload(&self, request: &Req, reply: Reply) {
        let (mut payload, rest) =
            match structure(&request.args(), Op::FetchAppendPayload, "an append payload fetch") {
                Ok(value) => value,
                Err(error) => {
                    return reply.send(Resp::error(Status::BadRequest, error.to_string()));
                }
            };
        let ticket = match payload.number_u64() {
            Ok(ticket) => ticket,
            Err(error) => {
                return reply.send(Resp::error(Status::BadRequest, error.to_string()));
            }
        };
        if !rest.is_empty() || payload.done().is_err() {
            return reply.send(Resp::error(
                Status::BadRequest,
                "an append payload fetch has trailing arguments",
            ));
        }
        let retained =
            self.append_payloads.lock().expect("FE append payloads").get(&ticket).cloned();
        let Some(retained) = retained else {
            return reply.send(Resp::error(Status::NotFound, "append payload ticket expired"));
        };
        let mut response = StructWriter::new();
        if let Err(error) = write_append_payloads(&retained, &mut response) {
            return reply.send(Resp::error(
                Status::Internal,
                format!("could not read retained append request: {error}"),
            ));
        }
        reply.send(Resp::from_args(Status::Ok, vec![response.finish(Op::AppendPayloadResp)]));
    }

    fn retain_append_request(&self, request: Arc<Req>) -> u64 {
        let ticket = self.next_append_ticket.fetch_add(1, Ordering::Relaxed);
        assert_ne!(ticket, 0, "FE append payload ticket wrapped");
        let old = self.append_payloads.lock().expect("FE append payloads").insert(ticket, request);
        assert!(old.is_none(), "FE append payload ticket reused");
        ticket
    }

    fn append_payload_metadata(
        &self,
        process: &Process,
        wanting: &Wanting,
    ) -> (u64, AppendPayloadMetadata) {
        self.append_payload_metadata_for_parts(
            process,
            wanting.framing,
            wanting.flags.seal(),
            wanting.flags.return_metadata(),
            &AppendPart { holds: wanting.holds, crc: wanting.crc, body: Vec::new() },
            &wanting.tail,
            Arc::clone(&wanting.request),
        )
    }

    fn append_payload_metadata_for_parts(
        &self,
        process: &Process,
        framing: Framing,
        seal_after: bool,
        return_metadata: bool,
        first: &AppendPart,
        tail: &[AppendPart],
        request: Arc<Req>,
    ) -> (u64, AppendPayloadMetadata) {
        let ticket = self.retain_append_request(request);
        let pieces = std::iter::once((&first.holds, first.crc))
            .chain(tail.iter().map(|part| (&part.holds, part.crc)))
            .map(|(holds, crc)| AppendPiece { holds: *holds, crc, bytes: Vec::new() })
            .collect();
        (
            ticket,
            AppendPayloadMetadata {
                framing: framing.storage(),
                pieces,
                seal_after,
                return_metadata,
                fe: process.identity().to_owned(),
                ticket,
            },
        )
    }

    fn discard_append_payload(&self, metadata: Option<&AppendPayloadMetadata>) {
        if let Some(metadata) = metadata {
            self.append_payloads.lock().expect("FE append payloads").remove(&metadata.ticket);
        }
    }

    /// What a DN says an object is. Every coordinated operation starts here,
    /// because a path is not something the tiers below the DN know about.
    fn resolve(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: &str,
        expect: Expecting,
        make: Option<Framing>,
        reply: Reply,
        then: impl FnOnce(&Arc<FE>, &Arc<Process>, Located, Reply) + Send + 'static,
    ) {
        self.resolve_flags(process, path, expect, make, AppendFlags::default(), None, reply, then)
    }

    fn resolve_flags(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: &str,
        expect: Expecting,
        make: Option<Framing>,
        flags: AppendFlags,
        initial_append: Option<AppendPayloadMetadata>,
        reply: Reply,
        then: impl FnOnce(&Arc<FE>, &Arc<Process>, Located, Reply) + Send + 'static,
    ) {
        self.resolving(
            process,
            path,
            None,
            expect,
            make,
            flags,
            true,
            false,
            initial_append,
            reply,
            then,
        )
    }

    /// Look up the specific stream holding an object-local record number (`ORoff`),
    /// rather than the stream currently being appended to. Same shape of answer,
    /// different question — an object is several streams and the DN is what knows which.
    fn resolve_record(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: &str,
        record: ORoff,
        expect: Expecting,
        include: bool,
        reply: Reply,
        then: impl FnOnce(&Arc<FE>, &Arc<Process>, Located, Reply) + Send + 'static,
    ) {
        self.resolving(
            process,
            path,
            Some(record),
            expect,
            None,
            AppendFlags::default(),
            false,
            include,
            None,
            reply,
            then,
        )
    }

    /// Resolve an object path at the owning Directory Node (DN).
    ///
    /// Determines which DN owns the path and asks it for object and stream location:
    /// - If `record` is `None` (for appends), asks `Op::ObjectInfo` to locate the object's
    ///   tail stream currently taking appends. If `make` is `Some(framing)` and the object
    ///   does not exist yet, creates it.
    /// - If `record` is `Some(record)` (for reads), asks `Op::LocateStream` for the specific
    ///   stream holding that object-local record number (`ORoff`).
    ///
    /// Once the DN describes the stream (`Located`), invokes `then`. `again` provides a single
    /// retry if an initial create raced with another writer and lost.
    #[allow(clippy::too_many_arguments)]
    fn resolving(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: &str,
        record: Option<ORoff>,
        expect: Expecting,
        make: Option<Framing>,
        flags: AppendFlags,
        again: bool,
        include: bool,
        initial_append: Option<AppendPayloadMetadata>,
        reply: Reply,
        then: impl FnOnce(&Arc<FE>, &Arc<Process>, Located, Reply) + Send + 'static,
    ) {
        // ⚠️ **By name, not in turn** (`A-NAME-HAS-ONE-OWNER`). This was `pick` until #106:
        // every append to one object resolved through a different DN, so each DN made its
        // own object under that name with its own stream, and the SN saw one stream key per
        // DN. Appends reported success and landed in three unrelated streams (§17.30).
        let dn = match process.owner(ServiceKind::Dn, path) {
            Ok(dn) => dn,
            Err(e) => {
                self.discard_append_payload(initial_append.as_ref());
                return reply.send(Resp::error(Status::Internal, e.to_string()));
            }
        };

        let fe = Arc::clone(self);
        let onward = Arc::clone(process);
        let path = path.to_string();
        // ⚠️ The expectation goes to the **DN**, because the DN owns the path table and is the
        // only tier that can see the path point somewhere new (§17.36).
        let ask = with_read_soft_deleted(object_lookup(&path, record, expect), include);
        let named = dn.to_string();
        let ticket_for_error = initial_append.as_ref().map(|metadata| metadata.ticket);
        let fe_for_error = Arc::clone(self);
        let asked = process.ask(&dn, &ask, move |answer| {
            let mut initial_append = initial_append;
            // An append may make the object it is appending to, which is one more
            // hop and only on the first append.
            if let (Status::NotFound, Some(framing)) = (answer.status, make) {
                return make_object(
                    &fe,
                    &onward,
                    &named,
                    &path,
                    framing,
                    flags,
                    expect,
                    again,
                    initial_append.take(),
                    reply,
                    then,
                );
            }
            if answer.status != Status::Ok {
                fe.discard_append_payload(initial_append.as_ref());
                return reply.send(answer);
            }
            let Some(located) = Located::of(answer.args()) else {
                fe.discard_append_payload(initial_append.as_ref());
                return reply
                    .send(Resp::error(Status::Internal, "that answer did not describe an object"));
            };
            // Empty objects have no stream. A later nonempty append goes back to
            // DN with its replayable payload ticket, where DN creates the first one.
            if located.stream.stream.is_none() {
                if let (Some(framing), Some(_)) = (make, initial_append.as_ref()) {
                    return make_object(
                        &fe,
                        &onward,
                        &named,
                        &path,
                        framing,
                        flags,
                        expect,
                        false,
                        initial_append.take(),
                        reply,
                        then,
                    );
                }
                fe.discard_append_payload(initial_append.as_ref());
                return reply.send(Resp::error(
                    Status::Internal,
                    format!("{path} has no stream for this request"),
                ));
            }
            if flags.require_new() || flags.overwrite() {
                let framing = make.unwrap_or(located.framing);
                return make_object(
                    &fe,
                    &onward,
                    &named,
                    &path,
                    framing,
                    flags,
                    Expecting::whatever(),
                    false,
                    initial_append.take(),
                    reply,
                    then,
                );
            }
            fe.discard_append_payload(initial_append.as_ref());
            then(&fe, &onward, located, reply);
        });
        if let Err(e) = asked {
            if let Some(ticket) = ticket_for_error {
                fe_for_error.append_payloads.lock().expect("FE append payloads").remove(&ticket);
            }
            logw!("could not reach a DN", "dn {dn},{e}");
        }
    }

    /// An append: resolve the name — making the object if it is not there — find the
    /// extent, and hand the bytes to its primary.
    fn append(self: &Arc<Self>, process: &Arc<Process>, request: Req, mut reply: Reply) {
        let request = Arc::new(request);
        let ParsedAppend { path, expect, framing, flags, first, tail } =
            match ParsedAppend::of_with_payloads(&request, false).and_then(|append| {
                append.validate_bytes(process.cluster.extents.max_append_bytes)?;
                Ok(append)
            }) {
                Ok(append) => append,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
        reply.about(format_args!("{path},logical {}", first.holds.logical));
        let cached = if !expect.asked()
            && !flags.require_exists()
            && !flags.require_new()
            && !flags.overwrite()
        {
            self.last_object.lock().expect("last object route").as_ref().and_then(
                |(cached_path, route)| {
                    (cached_path == &path && route.stream_sealed == Some(false))
                        .then_some(route.located)
                },
            )
        } else {
            None
        };
        if let Some(located) = cached {
            let AppendPart { holds, crc, body } = first;
            return self.append_to_located(
                process,
                path,
                located,
                framing,
                flags,
                holds,
                crc,
                body,
                tail,
                false,
                Arc::clone(&request),
                reply,
            );
        }
        let named = path.clone();
        let (_, initial_append) = self.append_payload_metadata_for_parts(
            process,
            framing,
            flags.seal(),
            flags.return_metadata(),
            &first,
            &tail,
            Arc::clone(&request),
        );
        let (holds, crc) = (first.holds, first.crc);
        let request_for_continuation = Arc::clone(&request);
        let continuation =
            move |fe: &Arc<FE>, process: &Arc<Process>, located: Located, reply: Reply| {
                fe.remember_object(&named, located, None);
                fe.append_to_located(
                    process,
                    named,
                    located,
                    framing,
                    flags,
                    holds,
                    crc,
                    Vec::new(),
                    tail,
                    false,
                    Arc::clone(&request_for_continuation),
                    reply,
                );
            };
        // An uncached append is also the request that resolves the path. DN
        // appends to an existing tail or creates the object if absent, then
        // returns the route FE can cache.
        let dn = match process.owner(ServiceKind::Dn, &path) {
            Ok(dn) => dn.to_string(),
            Err(error) => {
                self.discard_append_payload(Some(&initial_append));
                return reply.send(Resp::error(Status::Internal, error.to_string()));
            }
        };
        make_object(
            self,
            process,
            &dn,
            &path,
            framing,
            flags,
            expect,
            true,
            Some(initial_append),
            reply,
            continuation,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn append_to_located(
        self: &Arc<Self>,
        process: &Arc<Process>,
        path: String,
        located: Located,
        framing: Framing,
        flags: AppendFlags,
        holds: Holds,
        crc: u64,
        body: Vec<u8>,
        tail: Vec<AppendPart>,
        payloads_prepared: bool,
        request: Arc<Req>,
        reply: impl Into<Respond>,
    ) {
        let reply = reply.into();
        // The object's own framing wins, and a writer that disagrees about it is
        // writing records the object cannot hold.
        if located.framing != framing {
            return reply.send(Resp::error(
                Status::BadRequest,
                format!(
                    "that object is framed {} because it was made that way, not {framing}",
                    located.framing
                ),
            ));
        }
        self.remember_object(&path, located, None);
        let stream_name = located.stream;
        let wanting = Wanting {
            path,
            located,
            framing,
            flags,
            crc,
            body,
            payloads_prepared,
            request,
            holds,
            tail,
            tries: TRIES,
            reply,
        };
        let (created_stream, sealed) = {
            let mut last = self.last_object.lock().expect("last object route");
            if let Some((cached_path, route)) = last.as_mut()
                && cached_path == &wanting.path
                && route.located.stream == stream_name
            {
                let created = std::mem::take(&mut route.new_stream_pending);
                let sealed = if !created && route.stream.extent_sealed == Some(true) {
                    route.stream.last_sealed.as_ref().copied()
                } else {
                    None
                };
                (created, sealed)
            } else {
                (false, None)
            }
        };
        if created_stream || sealed.is_some() {
            self.append_via_sn(process, wanting, sealed);
        } else {
            self.somewhere(process, wanting, None);
        }
    }

    /// Find this append somewhere to go, and go there.
    ///
    /// `sealed` is set by whoever saw the extent fill: it carries what that extent came
    /// to, which the SN needs and which is also what makes the extent rememberable for
    /// reads.
    fn somewhere(
        self: &Arc<Self>,
        process: &Arc<Process>,
        wanting: Wanting,
        sealed: Option<(ExtentId, Filled)>,
    ) {
        let key = wanting.located.stream;
        let (plan, open) = {
            let mut last = self.last_object.lock().expect("last object route");
            if let Some((cached_path, route)) = last.as_mut()
                && cached_path == &wanting.path
                && route.located.stream == key
            {
                let plan = route.stream.plan(sealed);
                (plan, route.stream.open.clone())
            } else {
                (Plan::Ask, None)
            }
        };

        match (plan, open) {
            (Plan::Use, Some(open)) => self.to_primary(process, wanting, open),
            // Nothing to use after all, which only a race can produce; asking is
            // always safe.
            (Plan::Use, None) | (Plan::Ask, _) => self.append_via_sn(process, wanting, sealed),
        }
    }

    /// The bytes go to the primary instance. SN has already associated the extent
    /// with its stage at the EN, so FE needs only the primary route.
    fn to_primary(self: &Arc<Self>, process: &Arc<Process>, mut wanting: Wanting, open: Open) {
        // Ticketed appends retain their original request for EN fetches. Only
        // materialize body vectors when a cached route sends the append directly.
        if !wanting.payloads_prepared {
            match ParsedAppend::of_with_payloads(&wanting.request, true) {
                Ok(append) => {
                    wanting.body = append.first.body;
                    wanting.tail = append.tail;
                    wanting.payloads_prepared = true;
                }
                Err(error) => {
                    return wanting.reply.send(Resp::error(Status::BadRequest, error.to_string()));
                }
            }
        }
        let Wanting {
            path,
            located,
            framing,
            flags,
            crc,
            body,
            payloads_prepared,
            request,
            holds,
            tail,
            tries,
            reply,
        } = wanting;
        let identity = format!("EN{}", open.primary.0);
        let ask = append_request(
            &open,
            framing,
            AppendPart { holds, crc, body: body.clone() },
            &tail,
            flags.seal(),
        );
        let named = identity.clone();
        let fe = Arc::clone(self);
        let onward = Arc::clone(process);
        let asked = process.ask(&identity, &ask, move |answer| {
            if answer.status == Status::Ok {
                if !flags.seal() {
                    fe.note_extent(located.stream, false);
                    // The EN confirms the extent seal, not the SN's stream seal.
                    fe.note_object_stream(&path, located.stream, false);
                }
            }
            if answer.status == Status::Sealed {
                if !flags.seal() {
                    fe.note_extent(located.stream, true);
                    fe.note_object_stream(&path, located.stream, false);
                }
                let wanting = Wanting {
                    path,
                    located,
                    framing,
                    flags,
                    crc,
                    body,
                    payloads_prepared,
                    request,
                    holds,
                    tail,
                    tries,
                    reply,
                };
                return fe.after_seal(&onward, wanting, open, answer);
            }
            if answer.status != Status::Ok && !flags.seal() {
                fe.forget_object_stream(&path, located.stream);
            }
            let _ = (framing, crc, tries);
            if answer.status == Status::Ok && flags.seal() {
                let receipt_answer = if flags.return_metadata() {
                    receipt(&located, &open, answer.clone())
                } else {
                    Resp::ok()
                };
                return fe.finish_self_sealing_append(
                    &onward,
                    path,
                    located,
                    Some(&answer),
                    None,
                    receipt_answer,
                    reply,
                );
            }
            let _ = (path, onward, fe);
            let receipt_answer =
                if flags.return_metadata() { receipt(&located, &open, answer) } else { Resp::ok() };
            reply.send(append_response(receipt_answer, flags.return_metadata()));
        });
        if let Err(e) = asked {
            logw!("could not reach an EN", "en {named},{e}");
        }
    }

    /// The extent filled up. Tell the SN what it came to and take the next one — which
    /// is the same operation as opening the first, so it collapses the same way.
    fn after_seal(
        self: &Arc<Self>,
        process: &Arc<Process>,
        mut wanting: Wanting,
        open: Open,
        answer: Resp,
    ) {
        let Ok((came_to, [])) = Filled::of_args(answer.args()) else {
            return wanting
                .reply
                .send(Resp::error(Status::Internal, "a seal said nothing about the extent"));
        };
        // An extent that sealed with nothing in it is one this block could not fit
        // even empty, which is the block's fault and not worth another extent.
        if came_to.empty() {
            return wanting.reply.send(Resp::error(
                Status::BadRequest,
                format!("{} bytes will not fit an extent of its own", wanting.body.len()),
            ));
        }
        if wanting.tries == 0 {
            return wanting.reply.send(Resp::error(
                Status::Internal,
                "kept finding a sealed extent, which should not go on this long",
            ));
        }
        wanting.tries -= 1;
        self.update_cached_stream(&wanting.path, wanting.located.stream, |state| {
            if state.open.as_ref().is_some_and(|current| current.id == open.id) {
                state.seal_open(came_to);
            }
        });
        self.append_via_sn(process, wanting, Some((open.id, came_to)));
    }

    /// The extent has filled, or the caller has a newly created stream. Send only
    /// append metadata through the SN. Its primary EN fetches the retained pieces
    /// directly from this FE and returns the durable receipt through the SN.
    fn append_via_sn(
        self: &Arc<Self>,
        process: &Arc<Process>,
        wanting: Wanting,
        sealed: Option<(ExtentId, Filled)>,
    ) {
        let (ticket, metadata) = self.append_payload_metadata(process, &wanting);
        let intent = AppendIntent {
            stream: wanting.located.stream,
            new_stream: false,
            sealed,
            framing: metadata.framing,
            pieces: metadata.pieces,
            seal_after: metadata.seal_after,
            return_metadata: metadata.return_metadata,
            fe: metadata.fe,
            ticket: metadata.ticket,
        };
        let identity = format!("SN{}", wanting.located.sn);
        let fe = Arc::clone(self);
        let onward = Arc::clone(process);
        let named = identity.clone();
        let failed_reply = wanting.reply.clone();
        if let Err(error) = process.ask(&identity, &intent.request(), move |answer| {
            fe.append_payloads.lock().expect("FE append payloads").remove(&ticket);
            if answer.status == Status::Sealed {
                return fe.after_stream(&onward, wanting, answer);
            }
            if answer.status != Status::Ok {
                return wanting.reply.send(answer);
            }
            let mut returned = answer.args().to_vec();
            let route_included = !wanting.flags.seal() || wanting.flags.return_metadata();
            let open = if route_included {
                let Some(placement) = returned.first() else {
                    return wanting
                        .reply
                        .send(Resp::error(Status::Internal, "SN append returned no extent"));
                };
                let Some(open) = Open::of_append_route(
                    wanting.located.sn,
                    wanting.framing,
                    std::slice::from_ref(placement),
                ) else {
                    return wanting.reply.send(Resp::error(
                        Status::Internal,
                        "SN append returned an invalid extent route",
                    ));
                };
                returned.remove(0);
                Some(open)
            } else {
                None
            };
            let stream_done = if wanting.flags.seal() {
                match take_stream_done(&mut returned) {
                    Ok(done) => Some(done),
                    Err(error) => {
                        return wanting
                            .reply
                            .send(Resp::error(Status::Internal, error.to_string()));
                    }
                }
            } else {
                None
            };
            let en_answer = Resp::from_args(Status::Ok, returned);
            let receipt_answer = if wanting.flags.return_metadata() {
                let Some(open) = open.as_ref() else {
                    return wanting.reply.send(Resp::error(
                        Status::Internal,
                        "SN omitted the route needed for the requested append metadata",
                    ));
                };
                receipt(&wanting.located, open, en_answer.clone())
            } else {
                Resp::ok()
            };
            if receipt_answer.status != Status::Ok {
                return wanting.reply.send(receipt_answer);
            }
            let client_answer = append_response(receipt_answer, wanting.flags.return_metadata());
            if wanting.flags.seal() {
                return fe.finish_self_sealing_append(
                    &onward,
                    wanting.path,
                    wanting.located,
                    None,
                    stream_done,
                    client_answer,
                    wanting.reply,
                );
            }
            let Some(open) = open else {
                return wanting.reply.send(Resp::error(
                    Status::Internal,
                    "SN omitted the route for an open extent",
                ));
            };
            fe.update_cached_stream(&wanting.path, wanting.located.stream, |stream| {
                stream.open = Some(open.clone());
                stream.extent_sealed = Some(false);
            });
            fe.note_object_stream(&wanting.path, wanting.located.stream, false);
            wanting.reply.send(client_answer);
        }) {
            self.append_payloads.lock().expect("FE append payloads").remove(&ticket);
            logw!("could not reach an SN", "sn {named},{error}");
            failed_reply.send(Resp::error(Status::Internal, error.to_string()));
        }
    }

    /// The stream is full. The DN gives the object another, carrying on from where
    /// this one stopped, and the append starts again there.
    fn after_stream(self: &Arc<Self>, process: &Arc<Process>, wanting: Wanting, answer: Resp) {
        let done = match StreamDone::of_args(answer.args()) {
            Ok((done, [])) => done,
            _ => {
                return wanting.reply.send(Resp::error(
                    Status::Internal,
                    "a full stream said nothing about itself",
                ));
            }
        };
        let (ticket, metadata) = self.append_payload_metadata(process, &wanting);
        let Wanting {
            path,
            located,
            framing,
            flags,
            crc,
            body,
            payloads_prepared,
            request,
            holds,
            tail,
            tries,
            reply,
        } = wanting;
        // A stream that will take no more must not be routed again. A self-sealing
        // append can leave the one-entry cache alone; its next useful route will
        // replace it.
        if !flags.seal() {
            self.forget_object_stream(&path, located.stream);
        }

        let dn = format!("DN{}", located.dn);
        let mut payload = StructWriter::new();
        payload.text(&path);
        payload.stream_id(located.stream.stream);
        done.write(&mut payload);
        payload.flag(true);
        metadata.write_to(&mut payload);
        let ask = Req::new(Op::ExtendObject).structure(payload);
        let fe = Arc::clone(self);
        let onward = Arc::clone(process);
        let named = dn.to_string();
        let failed_reply = reply.clone();
        let asked = process.ask(&dn, &ask, move |answer| {
            fe.append_payloads.lock().expect("FE append payloads").remove(&ticket);
            if answer.status != Status::Ok {
                return reply.send(answer);
            }
            let Some((next, rest)) = Located::of_first(answer.args()) else {
                return reply.send(Resp::error(Status::Internal, "that extension named no stream"));
            };
            if next.stream == located.stream {
                return reply.send(Resp::error(
                    Status::Internal,
                    format!("{path} was extended and is still on stream {}", next.stream),
                ));
            }
            let mut appended = rest.to_vec();
            let route_included = !flags.seal() || flags.return_metadata();
            let open = if route_included {
                let Some(placement) = appended.first() else {
                    // Another append extended the object while this request was
                    // parked on DN's append gate. DN's wakeup describes the new
                    // stream, but only the request that opened it carries an EN
                    // route. Retry this payload against the now-current stream.
                    return fe.append_to_located(
                        &onward,
                        path,
                        next,
                        framing,
                        flags,
                        holds,
                        crc,
                        body,
                        tail,
                        payloads_prepared,
                        request,
                        reply,
                    );
                };
                let Some(open) =
                    Open::of_append_route(next.sn, next.framing, std::slice::from_ref(placement))
                else {
                    return reply.send(Resp::error(
                        Status::Internal,
                        "the extended append returned an invalid extent route",
                    ));
                };
                appended.remove(0);
                Some(open)
            } else {
                None
            };
            let stream_done = if flags.seal() {
                match take_stream_done(&mut appended) {
                    Ok(done) => Some(done),
                    Err(error) => {
                        return reply.send(Resp::error(Status::Internal, error.to_string()));
                    }
                }
            } else {
                None
            };
            let en_answer = Resp::from_args(Status::Ok, appended);
            let receipt_answer = if flags.return_metadata() {
                let Some(open) = open.as_ref() else {
                    return reply.send(Resp::error(
                        Status::Internal,
                        "SN omitted the route needed for the requested append metadata",
                    ));
                };
                receipt(&next, open, en_answer.clone())
            } else {
                Resp::ok()
            };
            if receipt_answer.status != Status::Ok {
                return reply.send(receipt_answer);
            }
            let client_answer = append_response(receipt_answer, flags.return_metadata());
            if flags.seal() {
                return fe.finish_self_sealing_append(
                    &onward,
                    path,
                    next,
                    None,
                    stream_done,
                    client_answer,
                    reply,
                );
            }
            let Some(open) = open else {
                return reply.send(Resp::error(
                    Status::Internal,
                    "SN omitted the route for an open extent",
                ));
            };
            fe.remember_object(&path, next, Some(false));
            fe.update_cached_stream(&path, next.stream, |stream| {
                stream.open = Some(open.clone());
                stream.extent_sealed = Some(false);
            });
            fe.note_object_stream(&path, next.stream, false);
            let _ = (framing, crc, body, holds, tail, tries);
            reply.send(client_answer);
        });
        if let Err(e) = asked {
            logw!("could not reach a DN", "dn {named},{e}");
            self.append_payloads.lock().expect("FE append payloads").remove(&ticket);
            failed_reply.send(Resp::error(Status::Internal, e.to_string()));
        }
    }

    /// A read: resolve the name, find the extent holding the record, read it from an
    /// instance.
    ///
    /// ⚠️ **Three numbering spaces meet on this path.** A caller counts records from
    /// the start of the object, a stream counts from its own first, and an extent
    /// counts from its own. The FE is the only party that knows all three, so every
    /// conversion happens here — a bug in one of them shows up as a read that works
    /// until the first seal and then does not.
    fn read(self: &Arc<Self>, process: &Arc<Process>, request: &Req, mut reply: Reply) {
        let (path, expect, range, include) = {
            let (mut payload, rest) =
                match structure(&request.args(), Op::ReadRecord, "a read request") {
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
            let expect = match Expecting::read(&mut payload) {
                Ok(expect) => expect,
                Err(e) => {
                    return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                }
            };
            let selector = match payload.number_u64() {
                Ok(selector) => selector,
                Err(e) => {
                    return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                }
            };
            if selector == 1 {
                return reply
                    .send(Resp::error(Status::Unimplemented, "reading by key is not built yet"));
            }
            if selector != 0 {
                return reply.send(Resp::error(
                    Status::BadRequest,
                    format!("unknown read selector {selector}"),
                ));
            }
            let range = match Range::read_nested(&mut payload) {
                Ok(range) => range,
                Err(e) => {
                    return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                }
            };
            let include = match read_soft_deleted(&mut payload, rest) {
                Ok(value) => value,
                Err(error) => {
                    return reply.send(Resp::error(Status::BadRequest, error.to_string()));
                }
            };
            (path, expect, range, include)
        };
        // Bytes objects support exact logical starts by walking their stored records.
        // RecordThen still needs the general framing-aware range implementation.
        if let Start::Logical(offset) = range.start {
            return reply.send(
                match read_bytes(process, &path, expect, offset.number(), range.budget, include) {
                    Ok(answer) => answer,
                    Err(error) => Resp::error(Status::Internal, error.to_string()),
                },
            );
        }
        let Start::Record(record) = range.start else {
            return reply.send(Resp::error(
                Status::Unimplemented,
                "only record-boundary starts are implemented",
            ));
        };
        reply.about(format_args!("{path},record {record},{:?}", range.budget));
        self.resolve_record(
            process,
            &path,
            record,
            expect,
            include,
            reply,
            move |fe, process, located, reply| {
                // The DN answered with the stream holding it, so the number the stream
                // knows it by is what is left after that stream's first.
                let at = located_stream_record(&located, record);
                fe.locate(process, located, at, range.budget, include, reply);
            },
        );
    }

    /// Which extent holds a record.
    ///
    /// **A sealed extent's record range never changes**, so one this FE has seen seal
    /// is one it never has to ask about again — which is what keeps a read rate from
    /// becoming an SN request rate. Anything else is the SN's to answer: the extent
    /// still being appended to reaches further with every append, and how far is not
    /// something to remember.
    fn locate(
        self: &Arc<Self>,
        process: &Arc<Process>,
        located: Located,
        record: SRoff,
        budget: Budget,
        include: bool,
        reply: Reply,
    ) {
        let known =
            self.last_object.lock().expect("last object route").as_ref().and_then(|(_, route)| {
                (route.located.stream == located.stream)
                    .then(|| route.stream.holding(record))
                    .flatten()
            });
        if let Some(open) = known {
            return from_instance(process, &located, &open, record, budget, include, reply);
        }

        let identity = format!("SN{}", located.sn);
        let mut payload = StructWriter::new();
        payload.range_id(located.stream.range);
        payload.stream_id(located.stream.stream);
        payload.time_sec(located.stream.created);
        payload.sroff(record);
        let ask = with_read_soft_deleted(Req::new(Op::LocateRecord).structure(payload), include);
        let fe = Arc::clone(self);
        let onward = Arc::clone(process);
        let named = identity.clone();
        let asked = process.ask(&identity, &ask, move |answer| {
            if answer.status != Status::Ok {
                return reply.send(answer);
            }
            let Some(open) = Open::of(located.sn, located.framing, answer.args()) else {
                return reply.send(Resp::error(Status::Internal, "that answer named no extent"));
            };
            // Update only the one cached route. A cache miss remains a cache miss;
            // it is not an excuse to build another per-stream table.
            fe.update_cached_stream_by_name(located.stream, |stream| stream.remember(open.clone()));
            from_instance(&onward, &located, &open, record, budget, include, reply);
        });
        if let Err(e) = asked {
            logw!("could not reach an SN", "sn {named},{e}");
        }
    }
}

/// Byte-view reads walk extent locators and ask EN to skip preceding block
/// headers. Only blocks overlapping the byte range bring payloads back to FE.
fn read_bytes(
    process: &Arc<Process>,
    path: &str,
    expect: Expecting,
    offset: u64,
    budget: Budget,
    include: bool,
) -> Result<Resp> {
    let Budget::Logical(amount) = budget else {
        return Ok(Resp::error(Status::BadRequest, "byte-offset reads need a logical-byte budget"));
    };
    if offset == OLoff::NONE.number() {
        return Ok(Resp::error(Status::BadRequest, "byte offset is the no-value sentinel"));
    }
    let amount = amount.min(Range::DEFAULT_LOGICAL) as usize;
    let dn = process.owner(ServiceKind::Dn, path)?.to_string();
    let initial =
        process.call(&dn, &with_read_soft_deleted(object_lookup(path, None, expect), include))?;
    if initial.status != Status::Ok {
        return Ok(initial);
    }
    let (described, _) = Described::of_args(initial.args())?;
    let Some(described) = described else {
        return Ok(Resp::error(Status::NotFound, "no object"));
    };
    if described.framing != Framing::Bytes {
        return Ok(Resp::error(
            Status::BadRequest,
            "byte-offset reads currently require bytes framing",
        ));
    }
    let pinned = Expecting::of(described.object);
    let mut wanted = ORoff::ZERO;
    let mut skip = offset;
    let mut output = Vec::with_capacity(amount);
    while output.len() < amount {
        let answer = process.call(
            &dn,
            &with_read_soft_deleted(object_lookup(path, Some(wanted), pinned), include),
        )?;
        if answer.status == Status::NotFound {
            let check = process
                .call(&dn, &with_read_soft_deleted(object_lookup(path, None, pinned), include))?;
            if check.status != Status::Ok {
                return Ok(check);
            }
            break;
        }
        if answer.status != Status::Ok {
            return Ok(answer);
        }
        let located = Located::of(answer.args())
            .ok_or_else(|| common::Error::new("byte lookup returned no stream"))?;
        let at = located_stream_record(&located, wanted);
        let mut payload = StructWriter::new();
        payload.range_id(located.stream.range);
        payload.stream_id(located.stream.stream);
        payload.time_sec(located.stream.created);
        payload.sroff(at);
        let answer = process.call(
            &format!("SN{}", located.sn),
            &with_read_soft_deleted(Req::new(Op::LocateRecord).structure(payload), include),
        )?;
        if answer.status == Status::NotFound {
            break;
        }
        if answer.status != Status::Ok {
            return Ok(answer);
        }
        let open = Open::of(located.sn, located.framing, answer.args())
            .ok_or_else(|| common::Error::new("byte lookup returned no extent"))?;
        let mut payload = StructWriter::new();
        payload.en_id(open.primary.0);
        payload.disk_id(open.primary.1);
        payload.sn_id(open.sn);
        payload.extent_id(open.id);
        payload.time_sec(open.created);
        ExtentRange {
            start: ExtentStart::Payload(in_extent(at, open.first_record), skip),
            budget: Budget::Logical((amount - output.len()) as u64),
        }
        .write_nested(&mut payload);
        let answer = process.call(
            &format!("EN{}", open.primary.0),
            &with_read_soft_deleted(Req::new(Op::ReadExtent).structure(payload), include),
        )?;
        if answer.status == Status::NotFound {
            break;
        }
        if answer.status != Status::Ok {
            return Ok(answer);
        }
        let (seek, rest) = common::range::ByteSeek::of_args(answer.args())?;
        skip = skip
            .checked_sub(seek.skipped)
            .ok_or_else(|| common::Error::new("byte seek skipped beyond requested offset"))?;
        let pieces = Piece::all_of_args(rest)?;
        let base = origin(located.first_record, open.first_record);
        let before = wanted;
        for piece in pieces {
            if piece.logical.get() > process.cluster.extents.max_append_bytes {
                return Err(common::Error::new("oversized byte-read block"));
            }
            let expected = Framing::Bytes
                .visible_length(piece.logical.number(), piece.records.number())
                .ok_or_else(|| common::Error::new("byte-read size overflow"))?;
            if expected > process.cluster.extents.max_append_bytes as u64 {
                return Err(common::Error::new("oversized byte-read block"));
            }
            let block = expand(
                Compress::Lz4,
                &piece.bytes,
                usize::try_from(expected)
                    .map_err(|_| common::Error::new("byte-read size overflow"))?,
            )?;
            // A Bytes record may span pieces. Holds carries each piece's logical
            // length, and only the final piece completes the record.
            if piece.records.number() > 1 {
                return Err(common::Error::new("byte-read piece completes multiple records"));
            }
            let block_crc = common::crc::of(&block);
            if block_crc != piece.crc {
                return Err(common::Error::new("byte-read CRC mismatch"));
            }
            for bytes in Framing::Bytes.records(&block) {
                if skip >= bytes.len() as u64 {
                    skip -= bytes.len() as u64;
                } else {
                    let bytes = &bytes[skip as usize..];
                    skip = 0;
                    output.extend_from_slice(&bytes[..bytes.len().min(amount - output.len())]);
                }
                if output.len() == amount {
                    return Ok(Resp::bytes(output));
                }
            }
        }
        wanted = base.plus(ORoff::new(seek.next.number()))?;
        if wanted <= before {
            // The current open extent has no further records: EOF at this view.
            break;
        }
    }
    Ok(Resp::bytes(output))
}

/// The fields owned by an append request, before routing adds an extent.
struct ParsedAppend {
    path: String,
    expect: Expecting,
    framing: Framing,
    flags: AppendFlags,
    first: AppendPart,
    tail: Vec<AppendPart>,
}

impl ParsedAppend {
    fn validate_bytes(&self, maximum: u32) -> Result<()> {
        if self.framing != Framing::Bytes {
            return Ok(());
        }
        let parts: Vec<&AppendPart> = std::iter::once(&self.first).chain(&self.tail).collect();
        let mut total = 0u64;
        for (index, part) in parts.iter().enumerate() {
            let completes_record = index + 1 == parts.len();
            let expected_records = if completes_record { 1 } else { 0 };
            if part.holds.records.number() != expected_records {
                return Err(common::Error::new(
                    "a Bytes append must complete its single record on the final piece",
                ));
            }
            if !completes_record && part.holds.logical == common::offset::ELoff::ZERO {
                return Err(common::Error::new("an intermediate Bytes piece must contain data"));
            }
            total += part.holds.logical.number();
            if total > maximum as u64 {
                return Err(common::Error::new("bytes append exceeds maximum logical append size"));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn of(request: &Req) -> common::Result<Self> {
        Self::of_with_payloads(request, true)
    }

    fn of_with_payloads(request: &Req, prepare_payloads: bool) -> common::Result<Self> {
        let (mut payload, rest) =
            structure(&request.args(), Op::AppendRecord, "an append request")?;
        let path = payload.text()?;
        let expect = Expecting::read(&mut payload)?;
        let kind = payload.number_u8()?;
        let width = payload.number_u32()?;
        let framing = Framing::of_wire(kind, width)?;
        let count = payload.number_u32()?;
        if count == 0 {
            return Err(common::Error::new("an append has no blocks"));
        }
        let mut parts = Vec::new();
        for _ in 0..count {
            let holds = Holds::read(&mut payload)?;
            let crc = payload.number_u64()?;
            let body = if prepare_payloads {
                payload.bytes()?
            } else {
                payload.skip_bytes()?;
                Vec::new()
            };
            parts.push(AppendPart { holds, crc, body });
        }
        let flags = AppendFlags::read(&mut payload)?;
        payload.done()?;
        if !rest.is_empty() {
            return Err(common::Error::new("an append request has trailing arguments"));
        }
        let first = parts.remove(0);
        Ok(Self { path, expect, framing, flags, first, tail: parts })
    }
}

/// Return the opaque payload fields from a retained append request without
/// materializing a temporary Vec for each body.
fn write_append_payloads(request: &Req, response: &mut StructWriter) -> common::Result<()> {
    let (mut payload, rest) =
        structure(&request.args(), Op::AppendRecord, "a retained append request")?;
    let _path = payload.text()?;
    let _expect = Expecting::read(&mut payload)?;
    let kind = payload.number_u8()?;
    let width = payload.number_u32()?;
    Framing::of_wire(kind, width)?;
    let count = payload.number_u32()?;
    if count == 0 {
        return Err(common::Error::new("a retained append has no blocks"));
    }
    response.number_u32(count);
    for _ in 0..count {
        let _holds = Holds::read(&mut payload)?;
        let _crc = payload.number_u64()?;
        payload.copy_bytes_to(response)?;
    }
    let _flags = AppendFlags::read(&mut payload)?;
    payload.done()?;
    if !rest.is_empty() {
        return Err(common::Error::new("a retained append has trailing arguments"));
    }
    Ok(())
}

/// Both lookup forms preserve the caller's object identity expectation.
fn object_lookup(path: &str, record: Option<ORoff>, expect: Expecting) -> Req {
    let mut payload = StructWriter::new();
    payload.text(path);
    match record {
        None => {
            payload.flag(expect.asked());
            if expect.asked() {
                Want { expect, ..Want::plain() }.write(&mut payload);
            }
            Req::new(Op::ObjectInfo).structure(payload)
        }
        Some(record) => {
            payload.oroff(record);
            expect.write(&mut payload);
            Req::new(Op::LocateStream).structure(payload)
        }
    }
}

/// Add routing to opaque append pieces without changing their bytes or checksums.
fn append_request(
    open: &Open,
    framing: Framing,
    first: AppendPart,
    tail: &[AppendPart],
    seal_after: bool,
) -> Req {
    let pieces = std::iter::once(&first)
        .chain(tail)
        .map(|part| AppendPiece { holds: part.holds, crc: part.crc, bytes: part.body.clone() })
        .collect();
    AppendBlock {
        sn: open.sn,
        extent: open.id,
        // SN establishes the stage and extent association before first use.
        stage_id: None,
        stage_members: None,
        created: open.created,
        framing: framing.storage(),
        crc: first.crc,
        holds: first.holds,
        logical_offset: None,
        record_offset: None,
        bytes: first.body,
        pieces,
        seal_after,
    }
    .request(open.primary.0, open.primary.1, Op::AppendExtent)
}

#[allow(clippy::too_many_arguments)]
fn make_object(
    fe: &Arc<FE>,
    process: &Arc<Process>,
    dn: &str,
    path: &str,
    framing: Framing,
    flags: AppendFlags,
    expect: Expecting,
    again: bool,
    initial_append: Option<AppendPayloadMetadata>,
    reply: Reply,
    then: impl FnOnce(&Arc<FE>, &Arc<Process>, Located, Reply) + Send + 'static,
) {
    let (kind, width) = framing.wire();
    // Unkeyed: a record number is what an append gets back, and a keyed object is
    // addressed by key instead.
    let mut payload = StructWriter::new();
    payload.text(path);
    payload.flag(false);
    payload.number_u8(kind);
    payload.number_u32(width);
    payload.text("");
    payload.flag(false);
    let object_policy = flags.object_policy();
    object_policy.write(&mut payload);
    // AppendFlags normally omits its zero byte. This request appends an optional
    // payload-metadata field, so make the flag boundary explicit before it.
    if object_policy.bits() == 0 {
        payload.number_u8(0);
    }
    payload.flag(initial_append.is_some());
    if let Some(metadata) = &initial_append {
        metadata.write_to(&mut payload);
    }
    payload.flag(expect.asked());
    if expect.asked() {
        expect.write(&mut payload);
    }
    let ask = Req::new(Op::CreateObject).structure(payload);
    let fe = Arc::clone(fe);
    let onward = Arc::clone(process);
    let named = dn.to_string();
    let path = path.to_string();
    let ticket_for_error = initial_append.as_ref().map(|metadata| metadata.ticket);
    let fe_for_error = Arc::clone(&fe);
    let asked = process.ask(dn, &ask, move |answer| {
        let mut initial_append = initial_append;
        // Somebody else made it first. For a create that is the answer; for an
        // append it is only a reason to look again.
        if answer.status == Status::BadRequest && again && !flags.require_new() {
            // ⚠️ No expectation on the retry: this is the losing side of a create race looking
            // the object up again, and what it wants is whatever won, not what it guessed.
            return fe.resolving(
                &onward,
                &path,
                None,
                Expecting::whatever(),
                Some(framing),
                flags,
                false,
                false,
                initial_append.take(),
                reply,
                then,
            );
        }
        if answer.status == Status::Sealed && initial_append.is_some() {
            let Some((located, _)) = Located::of_first(answer.args()) else {
                fe.discard_append_payload(initial_append.as_ref());
                return reply.send(Resp::error(
                    Status::Internal,
                    "a sealed append route returned no object description",
                ));
            };
            fe.discard_append_payload(initial_append.as_ref());
            return then(&fe, &onward, located, reply);
        }
        if answer.status != Status::Ok {
            fe.discard_append_payload(initial_append.as_ref());
            return reply.send(answer);
        }
        if initial_append
            .as_ref()
            .is_some_and(|metadata| metadata.seal_after && !metadata.return_metadata)
        {
            fe.discard_append_payload(initial_append.as_ref());
            return reply.send(Resp::ok());
        }
        let (located, rest) = if initial_append.is_some() {
            match Located::of_first(answer.args()) {
                Some(result) => result,
                None => {
                    fe.discard_append_payload(initial_append.as_ref());
                    return reply.send(Resp::error(Status::Internal, "that create made no object"));
                }
            }
        } else {
            match Located::of(answer.args()) {
                Some(located) => (located, &[][..]),
                None => {
                    return reply.send(Resp::error(Status::Internal, "that create made no object"));
                }
            }
        };
        if located.stream.stream.is_none() {
            if initial_append.as_ref().is_some_and(|metadata| metadata.payload_len() == 0) {
                fe.discard_append_payload(initial_append.as_ref());
                return reply.send(append_response(answer, flags.return_metadata()));
            }
            fe.discard_append_payload(initial_append.as_ref());
            return reply.send(Resp::error(Status::Internal, "that object has no stream"));
        }
        if let Some(metadata) = initial_append.take() {
            fe.discard_append_payload(Some(&metadata));
            if located.packed.is_some() {
                let Some(route) = rest.first() else {
                    return reply.send(Resp::error(
                        Status::Internal,
                        "packed create returned no extent route",
                    ));
                };
                let Some(open) =
                    Open::of_append_route(located.sn, framing, std::slice::from_ref(route))
                else {
                    return reply.send(Resp::error(
                        Status::Internal,
                        "packed create returned an invalid extent route",
                    ));
                };
                let receipt_answer = if flags.return_metadata() {
                    receipt(&located, &open, Resp::from_args(Status::Ok, rest[1..].to_vec()))
                } else {
                    Resp::ok()
                };
                return reply.send(append_response(receipt_answer, flags.return_metadata()));
            }
            if metadata.payload_len() == 0 && rest.is_empty() {
                if flags.seal() {
                    // DN and SN stored the empty sealed stream in their create actions.
                    // No follow-up seal round trips are needed.
                    return reply.send(append_response(answer, flags.return_metadata()));
                }
                fe.remember_object(&path, located, Some(false));
                fe.note_object_stream(&path, located.stream, false);
                return reply.send(append_response(answer, flags.return_metadata()));
            }
            if rest.is_empty() {
                // Another request may have rolled the stream after DN selected it.
                // DN returns the current description without an append route in
                // that case; use the normal append path against that new tail.
                return then(&fe, &onward, located, reply);
            }
            let Some(placement) = rest.first() else {
                return reply.send(Resp::error(
                    Status::Internal,
                    "the created append returned no extent placement",
                ));
            };
            let Some(open) =
                Open::of_append_route(located.sn, framing, std::slice::from_ref(placement))
            else {
                return reply.send(Resp::error(
                    Status::Internal,
                    "the created append returned an invalid extent placement",
                ));
            };
            let mut en_args = rest[1..].to_vec();
            let stream_done = if flags.seal() {
                match take_stream_done(&mut en_args) {
                    Ok(done) => Some(done),
                    Err(error) => {
                        return reply.send(Resp::error(Status::Internal, error.to_string()));
                    }
                }
            } else {
                None
            };
            let en_answer = Resp::from_args(Status::Ok, en_args);
            let receipt_answer = if flags.return_metadata() {
                receipt(&located, &open, en_answer.clone())
            } else {
                Resp::ok()
            };
            if receipt_answer.status != Status::Ok {
                return reply.send(append_response(receipt_answer, flags.return_metadata()));
            }
            if flags.seal() {
                if stream_done.is_none()
                    || !matches!(EnReceipt::read_with_seal(en_answer.args()), Ok((_, Some(_))))
                {
                    return reply.send(Resp::error(
                        Status::Internal,
                        "self-sealing create did not return sealed totals",
                    ));
                }
                // The SN sealed the stream before replying, and DN included those
                // totals in the object create action before replying to FE.
                return reply.send(append_response(receipt_answer, flags.return_metadata()));
            }
            fe.remember_object(&path, located, Some(false));
            fe.update_cached_stream(&path, located.stream, |stream| {
                stream.open = Some(open.clone());
                stream.extent_sealed = Some(false);
            });
            fe.note_object_stream(&path, located.stream, false);
            return reply.send(append_response(receipt_answer, flags.return_metadata()));
        }
        if !flags.seal() {
            fe.mark_new_stream(&path, located);
        }
        then(&fe, &onward, located, reply);
    });
    if let Err(e) = asked {
        if let Some(ticket) = ticket_for_error {
            fe_for_error.append_payloads.lock().expect("FE append payloads").remove(&ticket);
        }
        logw!("could not reach a DN", "dn {named},{e}");
    }
}

/// Read a record from an instance of the extent holding it.
///
/// ⚠️ **The primary, not any instance.** A sealed extent is identical everywhere and
/// could be read from whichever instance is nearest or least busy. An unsealed one
/// differs, but not in its bytes: below the durable length every instance has
/// everything, and holes exist only above it — on the primary too. What a secondary
/// may have is a **stale durable length**, so it would answer against the wrong
/// watermark and refuse something that is durable. The primary is the one that knows
/// what the watermark is. Until sealing exists, every extent is unsealed.
fn from_instance(
    process: &Arc<Process>,
    located: &Located,
    open: &Open,
    in_stream: SRoff,
    budget: Budget,
    include: bool,
    reply: Reply,
) {
    let identity = format!("EN{}", open.primary.0);
    // The record number the extent knows is its own, counted from its first — and no
    // framing goes with it, because the EN will not be looking inside.
    let at = in_extent(in_stream, open.first_record);
    // ⚠️ And the answer comes back in the extent's numbering, which is not the
    // caller's. Three numbering spaces meet here — object, stream, extent — and the
    // FE is the only party that knows all three, so it is the one that converts.
    let base = origin(located.first_record, open.first_record);
    // A sealed extent has something after it; the one still open is the object's
    // tail, so what the EN says about its own blocks is the whole answer.
    let sealed = open.records > ERoff::ZERO;
    let mut payload = StructWriter::new();
    payload.en_id(open.primary.0);
    payload.disk_id(open.primary.1);
    payload.sn_id(open.sn);
    payload.extent_id(open.id);
    payload.time_sec(open.created);
    ExtentRange { start: ExtentStart::Record(at), budget }.write_nested(&mut payload);
    let ask = with_read_soft_deleted(Req::new(Op::ReadExtent).structure(payload), include);
    let named = identity.clone();
    // The blocks come back whole and are passed on whole: the reader decompresses
    // them, checks the CRC against what it wrote, and takes the records it wanted.
    // Doing that here would mean holding plaintext and spending CPU for no reason.
    let packed = located.packed;
    let extent_first = open.first_record;
    let asked = process.ask(&identity, &ask, move |answer| {
        let answer = if let Some(slice) = packed {
            in_packed_callers_numbering(answer, slice, extent_first)
        } else {
            in_the_callers_numbering(answer, base, sealed)
        };
        reply.send(answer);
    });
    if let Err(e) = asked {
        logw!("could not reach an EN", "en {named},{e}");
    }
}

/// A record number one space inward: an object's into its stream's, or a stream's into
/// its extent's. Both are the same subtraction, of that container's first record.
/// A caller's object-local record number in the numbering its stream knows it by.
fn in_stream(record: ORoff, stream_first: ORoff) -> SRoff {
    SRoff::new(record.since(stream_first).number())
}

fn located_stream_record(located: &Located, record: ORoff) -> SRoff {
    let relative = in_stream(record, located.first_record);
    located.packed.map_or(relative, |slice| {
        slice.stream_record_offset.plus(relative).expect("packed stream record offset fits")
    })
}

/// And a stream-local record number in the extent's own numbering.
///
/// ⚠️ **Two functions, because these are two conversions.** One `within` served both until
/// the record spaces became types (§17.32.1) — object-to-stream at one call site and
/// stream-to-extent at the other, told apart only by which caller you were reading. That is
/// §17.16.2's bug written as a helper: the arithmetic is identical, the meaning is not, and
/// nothing but the types objects to using the wrong one.
///
/// The narrowing is the space change made visible: a stream's record space is 64-bit and an
/// extent's is 32-bit, so a difference that does not fit is a record that is not in this
/// extent. Clamped rather than refused, because the caller is about to ask the EN and the EN
/// is the one that can say it is not there.
fn in_extent(record: SRoff, extent_first: SRoff) -> ERoff {
    ERoff::of_number(record.since(extent_first).number()).unwrap_or(ERoff::MAX)
}

/// And what puts an extent's answer back into the caller's numbering — the two origins
/// crossed on the way in, added together.
///
/// ⚠️ **`within` twice and `origin` are only correct as a set.** Both first-records are
/// zero until an object outgrows its first extent, so a version that drops either one
/// passes everything that never leaves that extent and then fails most reads.
fn origin(stream_first: ORoff, extent_first: SRoff) -> ORoff {
    // ⚠️ **Two different spaces added, which is exactly why they are two types.** The first
    // is where this stream starts in the object; the second is where this extent starts in
    // the stream. Their sum is object-local, and neither addend is.
    ORoff::new(stream_first.number() + extent_first.number())
}

/// Put every record number in an answer into the numbering the caller asked in. An
/// EN counts from the start of its extent; a caller counts from the start of the
/// object.
///
/// ⚠️ **This parses and rebuilds rather than patching a position.** An earlier
/// version added `base` to argument index 1, which was the block's first record — and
/// when the answer grew a header saying what it covered, index 1 became a byte count
/// and the patch silently corrupted it instead. A shape read through `common` cannot
/// go wrong that way, which is §17.13.3 again.
///
/// `sealed` says whether the extent this came from has anything after it, which the
/// EN cannot know: it sets `more` from its own blocks, and only the FE knows there are
/// further extents. Overstating it costs one round trip that answers "no such
/// record"; understating it would lose data.
fn in_the_callers_numbering(answer: Resp, base: ORoff, sealed: bool) -> Resp {
    if answer.status != Status::Ok {
        return answer;
    }
    let Ok((extent, rest)) = ExtentCovered::of_args(answer.args()) else {
        return Resp::error(Status::Internal, "that answer did not say what it covered");
    };
    let Ok(pieces) = Piece::all_of_args(rest) else {
        return Resp::error(Status::Internal, "that answer's blocks are not blocks");
    };
    let mut covered = ObjectCovered {
        records: ORoff::from_stream(SRoff::from_extent(extent.records)),
        logical: OLoff::from_extent(extent.logical),
        compressed: OCoff::from_extent(extent.compressed),
        next: ORoff::NONE,
        more: extent.more || sealed,
    };
    if extent.next != ERoff::NONE {
        covered.next = ORoff::from_stream(SRoff::from_extent(extent.next))
            .plus(base)
            .expect("object record position fits");
    }
    let mut args = covered.args();
    for piece in pieces {
        let first_record = ORoff::from_stream(SRoff::from_extent(piece.first_record))
            .plus(base)
            .expect("object record position fits");
        args.extend(
            ObjectPiece {
                first_record,
                logical: piece.logical,
                records: piece.records,
                crc: piece.crc,
                bytes: piece.bytes,
            }
            .args(),
        );
    }
    Resp::from_args(Status::Ok, args).id(0)
}

fn in_packed_callers_numbering(
    answer: Resp,
    slice: common::info::PackedSlice,
    extent_first: SRoff,
) -> Resp {
    if answer.status != Status::Ok {
        return answer;
    }
    let Ok((_, rest)) = ExtentCovered::of_args(answer.args()) else {
        return Resp::error(
            Status::Internal,
            "that packed-object read did not say what it covered",
        );
    };
    let Ok(pieces) = Piece::all_of_args(rest) else {
        return Resp::error(Status::Internal, "that packed-object read returned invalid blocks");
    };
    let first = slice.stream_record_offset.since(extent_first).number();
    let end = first.saturating_add(slice.records.number());
    let mut args = ObjectCovered {
        records: ORoff::from_stream(slice.records),
        logical: OLoff::from_stream(slice.logical_length),
        compressed: OCoff::from_stream(slice.compressed_length),
        next: ORoff::NONE,
        more: false,
    }
    .args();
    for piece in pieces {
        let record = piece.first_record.number();
        if record < first || record >= end {
            continue;
        }
        args.extend(
            ObjectPiece {
                first_record: ORoff::new(record - first),
                logical: piece.logical,
                records: piece.records,
                crc: piece.crc,
                bytes: piece.bytes,
            }
            .args(),
        );
    }
    Resp::from_args(Status::Ok, args).id(0)
}

/// What an append tells the writer. The durable reference comes first — a stream
/// and a record number, which are good for ever — and then the extent and offset,
/// which are a hint: they are correct until something rewrites that extent, and a
/// rewritten extent has a different name, so a stale hint fails loudly.
fn receipt(located: &Located, open: &Open, answer: Resp) -> Resp {
    if answer.status != Status::Ok {
        return answer;
    }
    let receipt = match EnReceipt::read_with_seal(answer.args()) {
        Ok((receipt, _)) => receipt,
        Err(_) => return Resp::error(Status::Internal, "that append answered with no receipt"),
    };
    receipt_from_en(located, open, receipt)
}

/// Append callers that did not request details still receive the success status,
/// while FE retains the richer response long enough to update its route cache.
fn append_response(answer: Resp, return_metadata: bool) -> Resp {
    if answer.status == Status::Ok && !return_metadata {
        Resp::from_args(Status::Ok, Vec::new()).id(0)
    } else {
        answer
    }
}

fn take_stream_done(args: &mut Vec<Arg>) -> Result<StreamDone> {
    let done = args
        .pop()
        .ok_or_else(|| common::Error::new("sealed append response has no stream totals"))?;
    let (done, rest) = StreamDone::of_args(std::slice::from_ref(&done))?;
    if !rest.is_empty() {
        return Err(common::Error::new("sealed append response has trailing stream totals"));
    }
    Ok(done)
}

fn receipt_from_en(located: &Located, open: &Open, receipt: EnReceipt) -> Resp {
    // The stream-local record number, and then the object-local one, which is the
    // address a reader gives back.
    let in_stream = SRoff::new(open.first_record.number() + receipt.first_record.number());
    let object_record = if let Some(slice) = located.packed {
        ORoff::new(in_stream.since(slice.stream_record_offset).number())
    } else {
        ORoff::new(located.first_record.number() + in_stream.number())
    };
    Resp::from_args(
        Status::Ok,
        vec![
            Receipt {
                stream: located.stream.stream,
                record: in_stream,
                object_record,
                records: receipt.records,
                extent: receipt.extent,
                created: receipt.created,
                offset: receipt.logical,
                length: receipt.length,
            }
            .write(),
        ],
    )
    .id(0)
}

/// What a DN says an object is: which stream holds it, which SN holds that, and how
/// its records are framed.
#[derive(Clone, Copy)]
struct Located {
    dn: DnId,
    /// The stream's whole name, which is what the SN keys by (#109).
    stream: StreamName,
    sn: SnId,
    framing: Framing,
    /// The object-local number of this stream's first record, which is what turns a
    /// record number the user gave into one the stream knows.
    first_record: ORoff,
    packed: Option<common::info::PackedSlice>,
}

impl Located {
    fn of(args: &[Arg]) -> Option<Located> {
        let (located, rest) = Self::of_first(args)?;
        rest.is_empty().then_some(located)
    }

    fn of_first(args: &[Arg]) -> Option<(Located, &[Arg])> {
        let (described, rest) = Described::of_args(args).ok()?;
        let described = described?;
        Some((
            Located {
                dn: described.dn,
                stream: described.stream,
                sn: described.sn,
                framing: described.framing,
                first_record: described.first_record,
                packed: described.packed,
            },
            rest,
        ))
    }
}

/// One name's place in a batch answer being put back together (§9.1.3.12).
#[derive(Clone)]
struct Slot {
    /// The arguments the owning DN produced for this name, untouched. Copied rather than
    /// re-encoded: a merge that re-encodes can disagree with the DN about the wire, which
    /// is §17.19's defect.
    args: Vec<Arg>,
    /// Whether the name was described to the detail asked for. A summary is a *valid*
    /// answer for one name — its shape says no streams follow and where to resume — but it
    /// is not a finished one, and the continuation points at the first unfinished name.
    whole: bool,
    /// What describing this name in full would cost in entries: one for the object and one
    /// per stream. **Exact**, because the stream count is the DN's own and it reports it
    /// whether or not it described the streams (§9.1.3.2).
    full: u64,
    /// What it cost as answered.
    spent: u64,
}

/// One request to one DN, and which of the caller's names it is about.
struct Ask {
    dn: String,
    /// Indices into the caller's list, in the order they go on the wire — so the Nth name
    /// of the answer is `at[N]`, and nothing has to match names up by string.
    at: Vec<usize>,
    want: Want,
}

/// A batch being assembled from several DNs.
///
/// ⚠️ **Every estimate here is allowed to be wrong.** The DN's limit is the authority, a
/// DN may answer shorter than asked, and #75 will make ownership move. What keeps that from
/// being a correctness problem is that assembly walks the caller's order and **stops at the
/// first name it does not have**, so a bad estimate costs a round trip and never an answer
/// attributed to the wrong name (`A-BATCH-ANSWER-IS-A-PREFIX`).
struct Spread {
    /// Answers still to come in this round. The one that takes it to zero moves on.
    left: usize,
    asked: usize,
    want: Want,
    /// Per-name ranges; kept in caller order while names are routed to DNs.
    ranges: Vec<Option<InfoRange>>,
    limit: u64,
    got: Vec<Option<Slot>>,
    /// Set when a DN refused, so the whole batch fails rather than silently dropping the
    /// names that DN owned — which would look like those objects not existing.
    failed: Option<Resp>,
    reply: Option<Reply>,
    /// Set once the second round has gone out, so it goes out once.
    filled: bool,
    /// Which DN owns each name, and their names, so a second round can be addressed
    /// without recomputing the routing the first round already did.
    owners: Vec<usize>,
    dns: Vec<String>,
    names: Vec<String>,
}

/// Convert the legacy per-object rows assembled from DNs into shared stream,
/// range, extent-info, and occurrence tables. User ranges become linked segments
/// so a range crossing streams does not repeat the shared metadata.
fn range_indexed_batch_answer(args: &[Arg], ranges: &[Option<InfoRange>]) -> Result<Vec<Arg>> {
    #[derive(Clone, Copy)]
    struct PendingSegment {
        stream: usize,
        first: u64,
        last: u64,
        metric: InfoMetric,
        start_offset: ExtentOffset,
        end_offset: ExtentOffset,
    }

    #[derive(Clone, Copy)]
    struct SelectedExtent {
        ordinal: u64,
        selection: InfoRange,
    }

    #[derive(Clone, Copy)]
    struct SelectedGroup {
        first: SelectedExtent,
        last: SelectedExtent,
    }

    struct StreamBuild {
        info: ExtentRangeStream,
        references: std::collections::BTreeMap<u64, ExtentReference>,
    }

    fn selected_end(selection: InfoRange) -> u64 {
        if selection.length == UNKNOWN {
            UNKNOWN
        } else {
            selection.start.saturating_add(selection.length)
        }
    }

    fn record_offset(value: u64) -> Result<ERoff> {
        if value == UNKNOWN {
            return Ok(ERoff::NONE);
        }
        let offset = ERoff::of_number(value)?;
        if offset.is_none() {
            return Err(common::Error::new("extent-local record offset uses the NONE sentinel"));
        }
        Ok(offset)
    }

    fn logical_offset(value: u64) -> Result<ELoff> {
        if value == UNKNOWN {
            return Ok(ELoff::NONE);
        }
        let offset = ELoff::of_number(value)?;
        if offset.is_none() {
            return Err(common::Error::new("extent-local logical offset uses the NONE sentinel"));
        }
        Ok(offset)
    }

    fn pending_segment(stream: usize, group: SelectedGroup) -> Result<PendingSegment> {
        let first = group.first;
        let last = group.last;
        let (start_offset, end_offset) = match first.selection.metric {
            InfoMetric::Records => (
                ExtentOffset::Record(record_offset(first.selection.start)?),
                ExtentOffset::Record(record_offset(selected_end(last.selection))?),
            ),
            InfoMetric::Logical => (
                ExtentOffset::Logical(logical_offset(first.selection.start)?),
                ExtentOffset::Logical(logical_offset(selected_end(last.selection))?),
            ),
            InfoMetric::Extents => (ExtentOffset::None, ExtentOffset::None),
        };
        Ok(PendingSegment {
            stream,
            first: first.ordinal,
            last: last.ordinal,
            metric: first.selection.metric,
            start_offset,
            end_offset,
        })
    }

    let (batch, body) = Batch::of_args(args)?;
    let pieces = Batch::pieces(body, batch.given)?;
    let mut objects = Vec::with_capacity(pieces.len());
    let mut pending = Vec::with_capacity(pieces.len());
    let mut streams: Vec<StreamBuild> = Vec::new();
    let mut stream_indexes = HashMap::new();
    let mut extent_infos: Vec<ExtentInfo> = Vec::new();
    let mut extent_indexes = HashMap::new();

    for (object_index, piece) in pieces.iter().enumerate() {
        let (shape, rest) = Shape::of_args(piece)?;
        let (described, rest) = Described::of_args(rest)?;
        let requested = ranges.get(object_index).copied().flatten();
        let mut object_segments = Vec::new();

        let mut rest = rest;
        for _ in 0..shape.given.number() {
            let (stream_row, after_stream) = StreamRow::of_args(rest)?;
            rest = after_stream;
            let (extent_rows, after_extents) =
                ExtentRow::some_of_args(rest, stream_row.given.number())?;
            rest = after_extents;

            let object = described.ok_or_else(|| {
                common::Error::new("an object with stream rows has no object name")
            })?;
            let name = StreamName {
                range: object.object.range,
                stream: stream_row.stream,
                created: stream_row.created,
            };
            let stream_key = (stream_row.sn, name);
            let stream_index = if let Some(index) = stream_indexes.get(&stream_key).copied() {
                index
            } else {
                if streams.len() >= usize::from(u16::MAX) {
                    return Err(common::Error::new("stream table has at least 2^16 entries"));
                }
                let index = streams.len();
                let totals = if described.is_some_and(|row| row.packed.is_some()) {
                    Totals::unknown()
                } else {
                    stream_row.totals
                };
                streams.push(StreamBuild {
                    info: ExtentRangeStream {
                        name,
                        sn: stream_row.sn,
                        totals,
                        first_range: 0,
                        end_range: 0,
                    },
                    references: std::collections::BTreeMap::new(),
                });
                stream_indexes.insert(stream_key, index);
                index
            };

            let mut group: Option<SelectedGroup> = None;
            for extent in extent_rows {
                let selected = match (requested, extent.selected) {
                    (Some(_), Some(selected)) => Some(selected),
                    (Some(_), None) => None,
                    (None, _) => Some(InfoRange {
                        metric: InfoMetric::Extents,
                        start: stream_row.object_extent_ordinal(&extent, object.packed),
                        length: 1,
                    }),
                };
                let Some(selected) = selected else { continue };
                let key = (stream_index, extent.id, extent.created);
                if !extent_indexes.contains_key(&key) {
                    if extent_infos.len() >= usize::from(u16::MAX) {
                        return Err(common::Error::new(
                            "extent-info table has at least 2^16 entries",
                        ));
                    }
                    let index = extent_infos.len() as u64;
                    extent_infos.push(ExtentInfo {
                        id: extent.id,
                        created: extent.created,
                        records: extent.records,
                        logical: extent.logical,
                        length: extent.length,
                        disks: extent.disks.clone(),
                    });
                    extent_indexes.insert(key, index);
                }
                let info_index = extent_indexes[&key];
                let reference = ExtentReference {
                    extent_info: info_index,
                    first_record: extent.first_record,
                    first_logical: extent.first_logical,
                    ordinal: extent.ordinal,
                };
                if let Some(previous) =
                    streams[stream_index].references.insert(extent.ordinal, reference)
                    && previous != reference
                {
                    return Err(common::Error::new(
                        "one stream position has inconsistent extent metadata",
                    ));
                }

                let current = SelectedExtent { ordinal: extent.ordinal, selection: selected };
                if let Some(previous) = group.as_mut()
                    && previous.last.ordinal.saturating_add(1) == current.ordinal
                    && previous.first.selection.metric == current.selection.metric
                {
                    previous.last = current;
                } else {
                    if let Some(previous) = group.take() {
                        object_segments.push(pending_segment(stream_index, previous)?);
                    }
                    group = Some(SelectedGroup { first: current, last: current });
                }
            }
            if let Some(group) = group.take() {
                object_segments.push(pending_segment(stream_index, group)?);
            }
        }
        if !rest.is_empty() {
            return Err(common::Error::new("batch object-info row has trailing arguments"));
        }
        objects.push(described.map(|row| ObjectRangeInfo {
            object: row.object,
            dn: row.dn,
            keyed: row.keyed,
            framing: row.framing,
        }));
        pending.push(object_segments);
    }

    let mut tables = ExtentRangeSet {
        streams: streams.iter().map(|stream| stream.info).collect(),
        ranges: Vec::new(),
        matches: Vec::new(),
        extent_infos,
        references: Vec::new(),
    };
    let mut positions = HashMap::new();
    for (stream_index, stream) in streams.iter().enumerate() {
        let first_range = tables.ranges.len() as u64;
        let mut iter = stream.references.iter().peekable();
        while let Some((&first_ordinal, first)) = iter.peek().copied() {
            if tables.ranges.len() >= usize::from(u16::MAX) {
                return Err(common::Error::new("extent-range table has at least 2^16 entries"));
            }
            let first_reference = tables.references.len() as u64;
            let mut end_ordinal = first_ordinal;
            while let Some((&ordinal, reference)) = iter.peek().copied() {
                if ordinal != end_ordinal && ordinal != end_ordinal.saturating_add(1) {
                    break;
                }
                end_ordinal = ordinal;
                if tables.references.len() >= usize::from(u16::MAX) {
                    return Err(common::Error::new(
                        "extent-reference table has at least 2^16 entries",
                    ));
                }
                tables.references.push(*reference);
                positions.insert(
                    (stream_index, ordinal),
                    (tables.ranges.len() as u64, ordinal - first_ordinal),
                );
                iter.next();
            }
            tables.ranges.push(StreamExtentRange {
                stream: stream_index as u64,
                first_ordinal,
                first_reference,
                references: end_ordinal - first_ordinal + 1,
                first_record: first.first_record,
                first_logical: first.first_logical,
                next_ordinal: UNKNOWN,
                next_record: SRoff::NONE,
            });
        }
        tables.streams[stream_index].first_range = first_range;
        tables.streams[stream_index].end_range = tables.ranges.len() as u64;
    }

    let mut heads = Vec::with_capacity(pending.len());
    let mut segments = Vec::new();
    for object_segments in pending {
        if object_segments.is_empty() {
            heads.push(INDEX_NONE);
            continue;
        }
        let first_segment = segments.len() as u64;
        if first_segment >= INDEX_NONE {
            return Err(common::Error::new("user-range segment table has at least 2^16 entries"));
        }
        heads.push(first_segment);
        for (index, pending) in object_segments.iter().enumerate() {
            let (range, start_extent) = positions
                .get(&(pending.stream, pending.first))
                .copied()
                .ok_or_else(|| common::Error::new("user range start has no extent reference"))?;
            let (end_range, end_extent) =
                positions
                    .get(&(pending.stream, pending.last))
                    .copied()
                    .ok_or_else(|| common::Error::new("user range end has no extent reference"))?;
            if range != end_range {
                return Err(common::Error::new("one user-range segment crosses extent ranges"));
            }
            let end_extent = if pending.metric == InfoMetric::Extents {
                end_extent.saturating_add(1)
            } else {
                end_extent
            };
            if segments.len() >= usize::from(u16::MAX) {
                return Err(common::Error::new(
                    "user-range segment table has at least 2^16 entries",
                ));
            }
            let has_next = index + 1 != object_segments.len();
            segments.push(UserRangeSegment {
                metric: pending.metric,
                has_next,
                start: UserRangeStart { range, extent: start_extent, offset: pending.start_offset },
                end: UserRangeEnd { extent: end_extent, offset: pending.end_offset },
            });
        }
    }
    BatchObjectInfoRanges { objects, user_ranges: heads, segments, tables }.args()
}

impl Spread {
    /// Entries the answer as it stands would spend.
    fn spent(&self) -> u64 {
        self.got.iter().flatten().map(|slot| slot.spent).sum()
    }

    /// The first name not described in full: where the caller has to come back to. Names
    /// after it are still worth sending — their counts are what let the caller size its own
    /// next requests (§9.1.3.12) — but they are not what it asked for.
    fn unfinished(&self) -> Option<usize> {
        (0..self.got.len()).find(|i| self.got[*i].as_ref().is_none_or(|slot| !slot.whole))
    }

    /// What one DN said about the names it was asked about, filed under the caller's
    /// indices. A name already described in full is not overwritten by a lesser answer.
    fn take(&mut self, ask: &Ask, answer: Resp) {
        if answer.status != Status::Ok {
            // ⚠️ Not "those names do not exist". A DN that refused is a DN whose names are
            // unknown, and answering as though they were absent is a wrong answer rather
            // than a partial one.
            if self.failed.is_none() {
                self.failed = Some(answer);
            }
            return;
        }
        let (covered, rows) = match Batch::of_args(answer.args()) {
            Ok(read) => read,
            Err(e) => return self.give_up(e.to_string()),
        };
        let pieces = match self.want.detail {
            0 => match Described::some_of_args(rows, covered.given) {
                Ok(pieces) => pieces,
                Err(e) => return self.give_up(e.to_string()),
            },
            _ => match Batch::pieces(rows, covered.given) {
                Ok(pieces) => pieces,
                Err(e) => return self.give_up(e.to_string()),
            },
        };
        // Parsing borrows the response; retain only the piece lengths so ownership
        // of its arguments can then move into the caller-ordered slots.
        let header = answer.args().len() - rows.len();
        let lengths: Vec<usize> = pieces.into_iter().map(<[Arg]>::len).collect();
        let mut arguments = answer.into_args().into_iter().skip(header);
        for (n, length) in lengths.into_iter().enumerate() {
            let Some(at) = ask.at.get(n) else {
                return self.give_up("a DN described more names than it was asked about".into());
            };
            let slot = match self.slot_of(arguments.by_ref().take(length).collect(), ask) {
                Ok(slot) => slot,
                Err(e) => return self.give_up(e.to_string()),
            };
            let better = match &self.got[*at] {
                None => true,
                Some(old) => !old.whole && (slot.whole || slot.spent > old.spent),
            };
            if better {
                self.got[*at] = Some(slot);
            }
        }
    }

    fn give_up(&mut self, why: String) {
        if self.failed.is_none() {
            self.failed = Some(Resp::error(Status::Internal, why));
        }
    }

    /// One name's arguments, read only as far as is needed to know what it cost and
    /// whether it is finished. The rest is carried through untouched.
    fn slot_of(&self, args: Vec<Arg>, ask: &Ask) -> Result<Slot> {
        if self.want.detail == 0 {
            return Ok(Slot { args, whole: true, full: 1, spent: 1 });
        }
        let (shape, _) = Shape::of_args(&args)?;
        // Whether this ask covered everything the caller wanted. A summary did not — but a
        // summary of an object with no streams is still all there is to say about it, which
        // is why this is not simply `shape.more()`.
        let covered = ask.want.detail & self.want.detail == self.want.detail;
        let whole = if covered { !shape.more() } else { shape.streams == StreamId::FIRST };
        let full = if !self.want.wants(Detail::Streams) {
            1
        } else {
            match shape.streams {
                StreamId::NONE => shape.entries,
                streams => {
                    let extents =
                        if self.want.wants(Detail::Extents) && shape.extents != OEoff::NONE {
                            shape.extents.number()
                        } else {
                            0
                        };
                    1u64.saturating_add(streams.number()).saturating_add(extents)
                }
            }
        };
        Ok(Slot { args, whole, full, spent: shape.entries })
    }

    /// The second round: spend whatever the first round left over on the names that are
    /// still summaries, in the caller's order (§9.1.3.12).
    ///
    /// ⚠️ **A contiguous run from the first unfinished name, not the cheapest names going.**
    /// The continuation points at the first unfinished name, so a caller that has to come
    /// back for name 5 will ask again from 5 — and detail fetched for name 9 in the meantime
    /// is work nobody will read.
    fn refill(&mut self) -> Option<Vec<Ask>> {
        if self.filled || self.failed.is_some() {
            return None;
        }
        self.filled = true;
        let start = self.unfinished()?;
        // A name no DN produced is a DN that truncated, and there is no more room to be had.
        self.got[start].as_ref()?;
        let slack = self.limit.saturating_sub(self.spent());
        let (mut extra, mut upgrade) = (0u64, Vec::new());
        for at in start..self.got.len() {
            let Some(slot) = &self.got[at] else { break };
            if slot.whole {
                continue;
            }
            let add = slot.full.saturating_sub(slot.spent);
            if extra + add > slack {
                break;
            }
            extra += add;
            upgrade.push(at);
        }
        if upgrade.is_empty() {
            return None;
        }
        let mut asks: Vec<Ask> = Vec::new();
        for at in upgrade {
            let dn = self.dns[self.owners[at]].clone();
            let cost = self.got[at].as_ref().map_or(1, |slot| slot.full);
            match asks.iter_mut().find(|ask| ask.dn == dn) {
                Some(ask) => {
                    ask.at.push(at);
                    ask.want.limit += cost;
                }
                None => {
                    asks.push(Ask { dn, at: vec![at], want: Want { limit: cost, ..self.want } })
                }
            }
        }
        self.left = asks.len();
        Some(asks)
    }

    /// The header and body of the answer, in the caller's order, stopping at the first name
    /// no DN produced.
    fn answer(&mut self) -> Resp {
        if let Some(failed) = self.failed.take() {
            return failed;
        }
        let mut args = Vec::new();
        let mut given = 0;
        let mut entries = 0;
        let mut next = UNKNOWN;
        for slot in &mut self.got {
            let Some(slot) = slot else { break };
            if entries == self.limit {
                break;
            }
            let (piece, spent, whole) = if self.want.detail == 0 {
                (std::mem::take(&mut slot.args), 1, slot.whole)
            } else {
                let piece = match common::info::limit_object_info(&slot.args, self.limit - entries)
                {
                    Ok(piece) => piece,
                    Err(e) => return Resp::error(Status::Internal, e.to_string()),
                };
                let (shape, _) = Shape::of_args(&piece).expect("validated summary");
                (piece, shape.entries, slot.whole && !shape.more())
            };
            if !whole && next == UNKNOWN {
                next = given;
            }
            args.extend(piece);
            entries += spent;
            given += 1;
        }
        if next == UNKNOWN && given < self.asked as u64 {
            next = given;
        }
        let covered = Batch { asked: self.asked as u64, given, entries, next };
        let mut out = covered.args();
        out.append(&mut args);
        if self.want.detail & Detail::Extents.bit() != 0 {
            let count = usize::try_from(given).expect("returned batch count fits usize");
            let normalized = match range_indexed_batch_answer(&out, &self.ranges[..count]) {
                Ok(args) => args,
                Err(error) => return Resp::error(Status::Internal, error.to_string()),
            };
            let mut indexed = covered.args();
            indexed.extend(normalized);
            return Resp::from_args(Status::Ok, indexed).id(0);
        }
        Resp::from_args(Status::Ok, out).id(0)
    }
}

impl FE {
    /// A batch of lookups whose names may belong to different DNs (§9.1.3.12).
    ///
    /// **Round one is one round trip**: the DN owning the earliest names is asked for
    /// everything, and every other DN for a per-object summary — one entry per name, no
    /// stream rows, no SN hop. What the summaries will spend is therefore known *before*
    /// any of them is asked, because a name costs at least its own row
    /// (`A-NAME-COSTS-AT-LEAST-ONE-ENTRY`), so the detailed ask can be given the limit
    /// minus that count with no measuring round trip at all.
    ///
    /// **Round two spends the slack**, if the first DN left any, on the summaries nearest
    /// the front — sized from the exact stream counts the summaries reported.
    fn batch(self: &Arc<Self>, process: &Arc<Process>, request: &Req, mut reply: Reply) {
        let (names, want, ranges) = {
            let (mut payload, rest) =
                match structure(&request.args(), Op::BatchInfo, "a batch-object-info request") {
                    Ok(value) => value,
                    Err(e) => {
                        return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                    }
                };
            let count = match payload.number_u64() {
                Ok(count) => count as usize,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
            let mut names = match payload.checked_vec(count) {
                Ok(names) => names,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
            for _ in 0..count {
                match payload.text() {
                    Ok(name) => names.push(name),
                    Err(e) => {
                        return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                    }
                }
            }
            let has_want = match payload.flag() {
                Ok(value) => value,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
            let mut want = if has_want {
                match Want::read(&mut payload) {
                    Ok(want) => want,
                    Err(e) => {
                        return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                    }
                }
            } else {
                Want::plain()
            };
            let ranges = match read_batch_ranges(&mut payload, count, want.range) {
                Ok(ranges) => ranges,
                Err(e) => return reply.send(Resp::error(Status::BadRequest, e.to_string())),
            };
            if ranges.iter().any(Option::is_some) {
                want = want.with(Detail::Extents);
            }
            if let Err(e) = payload.done() {
                return reply.send(Resp::error(Status::BadRequest, e.to_string()));
            }
            if !rest.is_empty() {
                return reply.send(Resp::error(
                    Status::BadRequest,
                    "a batch-object-info request has trailing arguments",
                ));
            }
            (names, want, ranges)
        };
        let dns: Vec<String> =
            process.all_of(ServiceKind::Dn).iter().map(|dn| dn.to_string()).collect();
        // Rich extent answers pass through Spread even with one DN or one name so the FE
        // can return the shared tables and user-range links as the client-facing format.
        let indexed = want.detail & Detail::Extents.bit() != 0;
        if dns.is_empty() || names.is_empty() || (!indexed && (dns.len() < 2 || names.len() < 2)) {
            return self.onward(process, request, reply);
        }

        let limit = match want.limit {
            0 => self.config.info_entries,
            asked => asked.min(self.config.info_entries),
        };
        // ⚠️ Names past the limit are not asked about at all. Each one would cost an entry
        // there is not, so asking would be work whose answer must be thrown away — and the
        // header still reports the whole count asked for, so the caller learns to come back.
        let keep = (limit as usize).min(names.len());
        let owners: Vec<usize> =
            names[..keep].iter().map(|name| routing::owner_of(name, dns.len())).collect();
        let asks = plan(&dns, &owners, want, limit);

        reply.about(format_args!("{},dns {}", first(request), asks.len()));
        let spread = Arc::new(Mutex::new(Spread {
            left: asks.len(),
            asked: names.len(),
            want,
            ranges,
            limit,
            got: vec![None; keep],
            failed: None,
            reply: Some(reply),
            filled: want.detail == 0,
            owners,
            dns,
            names,
        }));
        send(self, process, &spread, asks);
    }

    /// A batch create whose names may belong to different DNs (#98).
    ///
    /// **Simpler than the lookup fan-out**, and worth saying why: a create has no entry limit
    /// to divide, no detail levels, and its answer is a **count** rather than a row per name
    /// — so there is nothing to budget, nothing to size, and nothing to put back in order.
    /// The counts add.
    ///
    /// ⚠️ **The answer being a count is also its weakness.** A caller learns how many objects
    /// were newly made and not *which*, so a partial failure names nothing. That was already
    /// true of one DN; spreading over several makes it worse, which is why a DN that refuses
    /// fails the whole batch rather than being quietly subtracted (§17.31.1).
    fn create(self: &Arc<Self>, process: &Arc<Process>, request: &Req, mut reply: Reply) {
        let (wanted, flags) = {
            let (mut payload, rest) =
                match structure(&request.args(), Op::BatchCreate, "a batch-create request") {
                    Ok(value) => value,
                    Err(e) => {
                        return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                    }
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
                    Err(e) => {
                        return reply.send(Resp::error(Status::BadRequest, e.to_string()));
                    }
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
            (wanted, flags)
        };
        let dns: Vec<String> =
            process.all_of(ServiceKind::Dn).iter().map(|dn| dn.to_string()).collect();
        if dns.len() < 2 || wanted.len() < 2 {
            return self.onward(process, request, reply);
        }

        let owners: Vec<usize> =
            wanted.iter().map(|one| routing::owner_of(&one.name, dns.len())).collect();
        let groups = by_owner(&owners);
        reply.about(format_args!("{},dns {}", first(request), groups.len()));
        let making = Arc::new(Mutex::new(Making {
            left: groups.len(),
            made: 0,
            failed: None,
            reply: Some(reply),
        }));

        for (dn, at) in groups {
            let mut payload = StructWriter::new();
            payload.number_u64(at.len() as u64);
            for one in at.iter().map(|at| &wanted[*at]) {
                one.write(&mut payload);
            }
            flags.write(&mut payload);
            let ask = Req::new(Op::BatchCreate).structure(payload);
            let identity = dns[dn].clone();
            let waiting = Arc::clone(&making);
            let named = identity.clone();
            if let Err(e) = process.ask(&identity, &ask, move |answer| made(&waiting, answer)) {
                logw!("could not reach a DN", "dn {named},{e}");
                made(&making, Resp::error(Status::Internal, format!("could not reach {named}")));
            }
        }
    }

    /// Forward a request whole to the DN that should answer it.
    fn onward(&self, process: &Arc<Process>, request: &Req, mut reply: Reply) {
        let dn = match self.destination(process, request) {
            Ok(dn) => dn,
            Err(e) => return reply.send(Resp::error(Status::Internal, e.to_string())),
        };
        // Which DN it went to belongs on the line, since that is the hop a live-site
        // argument is about.
        reply.about(format_args!("{},dn {dn}", first(request)));
        if let Err(e) = process.ask(&dn, request, move |answer| reply.send(answer)) {
            // The reply went into the closure, so this needs its own.
            logw!("could not reach a DN", "dn {dn},{e}");
        }
    }

    /// Which DN answers for a request.
    ///
    /// ⚠️ **By name, not in turn.** A name has an owner, and taking DNs in turn means a
    /// create lands on one machine and the lookup that follows it asks another — which with
    /// one DN is invisible and with two loses half the objects.
    fn destination(&self, process: &Process, request: &Req) -> Result<String> {
        match request.op() {
            Op::SoftDeleteObject
            | Op::DeleteObject
            | Op::CreateObject
            | Op::ObjectInfo
            | Op::BatchInfo
            | Op::ConcatObjects => {
                process.owner(ServiceKind::Dn, &first(request)).map(str::to_string)
            }
            // A batch create reaching here is one DN's worth: `FE::create` has already
            // grouped by owner, or there was nothing to group (#98). Either way the name to
            // route by is the first one.
            Op::BatchCreate => process.owner(ServiceKind::Dn, &first(request)).map(str::to_string),
            _ => process.pick(ServiceKind::Dn),
        }
    }
}

/// A batch create being counted up from several DNs.
struct Making {
    left: usize,
    made: u64,
    /// ⚠️ Set when any DN refused, so the whole batch fails. A short count with no way to
    /// say which names it is short of is not a partial answer, it is an unusable one.
    failed: Option<Resp>,
    reply: Option<Reply>,
}

/// One DN's count. The last one in answers.
fn made(making: &Arc<Mutex<Making>>, answer: Resp) {
    let mut held = making.lock().expect("making");
    let number = structure(answer.args(), Op::NumberResp, "a number response").and_then(
        |(mut payload, rest)| {
            if !rest.is_empty() {
                return Err(common::Error::new("a number response has trailing arguments"));
            }
            let number = payload.number_u64()?;
            payload.done()?;
            Ok(number)
        },
    );
    match (answer.status, number) {
        (Status::Ok, Ok(made)) => held.made += made,
        (Status::Ok, _) => {
            held.failed.get_or_insert(Resp::error(
                Status::Internal,
                "a batch create answered without saying how many it made",
            ));
        }
        _ => {
            held.failed.get_or_insert(answer);
        }
    }
    held.left -= 1;
    if held.left > 0 {
        return;
    }
    let Some(reply) = held.reply.take() else { return };
    match held.failed.take() {
        Some(failed) => reply.send(failed),
        None => reply.send(Resp::number(Status::Ok, held.made)),
    }
}

/// Group name indices by the DN that owns them, in the order the DNs first appear — so the
/// DN owning the earliest name comes first, which is the one that gets the detailed ask
/// (§9.1.3.12).
fn by_owner(owners: &[usize]) -> Vec<(usize, Vec<usize>)> {
    let mut out: Vec<(usize, Vec<usize>)> = Vec::new();
    for (at, dn) in owners.iter().enumerate() {
        match out.iter_mut().find(|(owner, _)| owner == dn) {
            Some((_, at_dn)) => at_dn.push(at),
            None => out.push((*dn, vec![at])),
        }
    }
    out
}

/// Round one: who is asked what (§9.1.3.12).
///
/// The DN owning the earliest name is asked for everything the caller wanted, and every
/// other DN for a per-object summary. **What the summaries will spend is known before any
/// of them is asked** — a name costs at least its own row and a summary costs exactly that
/// (`A-NAME-COSTS-AT-LEAST-ONE-ENTRY`) — so the detailed ask gets the limit minus that
/// count without a measuring round trip.
fn plan(dns: &[String], owners: &[usize], want: Want, limit: u64) -> Vec<Ask> {
    let groups = by_owner(owners);
    let lead = groups[0].0;
    let elsewhere = owners.iter().filter(|dn| **dn != lead).count() as u64;
    groups
        .iter()
        .map(|(dn, at)| {
            let want = if want.detail == 0 {
                // No detail wanted, so every name costs exactly one entry and there is
                // nothing to estimate: each DN is asked for its own share, and they add up
                // to a count that already fits.
                Want { limit: at.len() as u64, ..want }
            } else if *dn == lead {
                // At least one name, however little room the others left it
                // (`ONE-BLOCK-ALWAYS-RETURNS`, one tier up).
                Want { limit: limit.saturating_sub(elsewhere).max(1), ..want }
            } else {
                // Counts, and not streams: the object row and the exact number of streams
                // it has. One entry, and no SN hop.
                Want {
                    detail: Detail::Counts.bit(),
                    limit: at.len() as u64,
                    from: want.from,
                    expect: want.expect,
                    range: want.range,
                }
            };
            Ask { dn: dns[*dn].clone(), at: at.clone(), want }
        })
        .collect()
}

/// Send a round of asks, and answer when the last one is back.
fn send(fe: &Arc<FE>, process: &Arc<Process>, spread: &Arc<Mutex<Spread>>, asks: Vec<Ask>) {
    let (names, ranges): (Vec<String>, Vec<Option<InfoRange>>) = {
        let held = spread.lock().expect("spread");
        (held.names.clone(), held.ranges.clone())
    };
    for ask in asks {
        let mut payload = StructWriter::new();
        payload.number_u64(ask.at.len() as u64);
        for at in &ask.at {
            payload.text(&names[*at]);
        }
        payload.flag(true);
        ask.want.write(&mut payload);
        let asked_ranges: Vec<_> = ask.at.iter().map(|at| ranges[*at]).collect();
        write_batch_ranges(&asked_ranges, &mut payload);
        let request = Req::new(Op::BatchInfo).structure(payload);
        let ask = Arc::new(ask);
        let (mine, onward, waiting) = (Arc::clone(fe), Arc::clone(process), Arc::clone(spread));
        let named = ask.dn.clone();
        let carried = Arc::clone(&ask);
        let sent = process.ask(&ask.dn, &request, move |answer| {
            arrived(&mine, &onward, &waiting, &carried, answer)
        });
        if let Err(e) = sent {
            logw!("could not reach a DN", "dn {named},{e}");
            let refused = Resp::error(Status::Internal, format!("could not reach {named}"));
            arrived(fe, process, spread, &ask, refused);
        }
    }
}

/// One DN's answer. The last one in either starts the second round or replies.
fn arrived(
    fe: &Arc<FE>,
    process: &Arc<Process>,
    spread: &Arc<Mutex<Spread>>,
    ask: &Ask,
    answer: Resp,
) {
    let next = {
        let mut held = spread.lock().expect("spread");
        held.take(ask, answer);
        held.left -= 1;
        if held.left > 0 {
            return;
        }
        // ⚠️ Both decided under the one lock, because `refill` sets `left` for the round it
        // is asking for. Deciding to send and then sending must not be two steps here for
        // the same reason waiting must not be at the DN: in between, everything can finish.
        match held.refill() {
            Some(asks) => Some(asks),
            None => {
                let answer = held.answer();
                if let Some(reply) = held.reply.take() {
                    reply.send(answer);
                }
                None
            }
        }
    };
    if let Some(asks) = next {
        send(fe, process, spread, asks);
    }
}

/// The request's first argument, which for anything about an object is the name.
fn first(request: &Req) -> String {
    match request.op() {
        Op::SoftDeleteObject | Op::DeleteObject => {
            match common::deletion::Delete::of(request).map(|value| value.target) {
                Ok(common::deletion::Target::Object(path)) => path,
                _ => String::new(),
            }
        }
        op => structure(request.args(), op, "a request")
            .and_then(|(mut payload, _)| {
                if matches!(op, Op::BatchInfo | Op::BatchCreate) {
                    payload.number_u64()?;
                }
                payload.text()
            })
            .unwrap_or_default(),
    }
}

fn main() {
    let result =
        server::main(|process| Ok(FE::new(FEConfig::load(&process.config.service_config)?)));
    if let Err(e) = result {
        eprintln!("fe: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytes_append_metadata_is_validated_without_rewriting_the_body() {
        for plain in [b"".as_slice(), b"a\0\n\xff", &[42; 4096]] {
            let stored =
                common::block::squeeze(Compress::Lz4, plain).unwrap_or_else(|| plain.to_vec());
            let append = ParsedAppend {
                path: "/bytes".into(),
                expect: Expecting::whatever(),
                framing: Framing::Bytes,
                flags: AppendFlags::default(),
                first: AppendPart {
                    holds: Holds::of(Framing::Bytes, b"", plain, stored.len()).unwrap(),
                    crc: common::crc::of(plain),
                    body: stored,
                },
                tail: vec![],
            };
            let before = append.first.clone();
            if plain.len() > 3 {
                assert!(append.validate_bytes(3).is_err());
            }
            append.validate_bytes(8192).unwrap();
            assert_eq!(append.first.holds, before.holds);
            assert_eq!(append.first.crc, before.crc);
            assert_eq!(append.first.body, before.body);
        }
    }

    #[test]
    fn deletion_requests_are_forwarded_by_object_path() {
        for retention in [None, Some(common::time::TimeIntSec64::new(-1))] {
            let request = common::deletion::Delete {
                target: common::deletion::Target::Object("/not-the-empty-path".into()),
                retention,
                hard: true,
            }
            .request()
            .unwrap();
            assert!(FORWARDED.contains(&request.op()));
            assert_eq!(first(&request), "/not-the-empty-path");
        }
    }

    #[test]
    fn explicit_sealing_caches_only_the_last_extents_record_count() {
        for first in [100, (1 << 32) + 100] {
            let mut stream = Stream { open: Some(extent(2, first)), ..Stream::default() };
            stream.seal_open(Filled { records: ERoff::new(20), ..Filled::default() });
            assert!(stream.open.is_none());
            assert_eq!(stream.sealed.as_ref().unwrap().records, ERoff::new(20));
            assert!(stream.holding(SRoff::new(first)).is_some());
            assert!(stream.holding(SRoff::new(first + 19)).is_some());
            assert!(stream.holding(SRoff::new(first + 20)).is_none());
        }
    }

    #[test]
    fn read_lookup_preserves_the_object_expectation() {
        for expected in [
            Expecting::whatever(),
            Expecting::of(ObjectName {
                range: RangeId::FIRST,
                object: ObjectId::new(17),
                created: TimeSec::new(100),
            }),
        ] {
            let request = object_lookup("/x", Some(ORoff::new(7)), expected);
            let (mut payload, rest) =
                structure(&request.args(), Op::LocateStream, "locate").unwrap();
            assert!(rest.is_empty());
            assert_eq!(payload.text().unwrap(), "/x");
            assert_eq!(payload.oroff().unwrap(), ORoff::new(7));
            assert_eq!(Expecting::read(&mut payload).unwrap(), expected);
            payload.done().unwrap();
        }
    }

    #[test]
    fn append_parsing_and_forwarding_preserve_piece_checksums() {
        let plain = format!("{}\n", "compress me ".repeat(1000)).into_bytes();
        let stored = common::block::squeeze(common::config::Compress::Lz4, &plain).unwrap();
        let crc = common::crc::of(&plain);
        assert_ne!(crc, common::crc::of(&stored));
        let holds = Holds::of(Framing::Lf, b"", &plain, stored.len()).unwrap();
        // Different checksums on adjacent pieces detect dropping, swapping, and
        // recomputation. Zero also stays zero (checksum disabled).
        for checksums in [[crc, 0], [0, crc]] {
            let flags = AppendFlags::PURGE_ONLY | AppendFlags::SEAL;
            let mut payload = StructWriter::new();
            payload.text("/x");
            Expecting::whatever().write(&mut payload);
            let (kind, width) = Framing::Lf.wire();
            payload.number_u8(kind);
            payload.number_u32(width);
            payload.number_u32(2);
            for checksum in checksums {
                holds.write(&mut payload);
                payload.number_u64(checksum);
                payload.bytes(&stored);
            }
            flags.write(&mut payload);
            let parsed = ParsedAppend::of(&Req::new(Op::AppendRecord).structure(payload)).unwrap();
            assert_eq!(parsed.flags, flags);
            assert_eq!(parsed.first.crc, checksums[0]);
            assert_eq!(parsed.tail[0].crc, checksums[1]);
            let request = append_request(
                &extent(1, 0),
                parsed.framing,
                parsed.first,
                &parsed.tail,
                parsed.flags.seal(),
            );
            let (_, _, forwarded) = AppendBlock::of(&request).unwrap();
            assert_eq!(forwarded.pieces.len(), 2);
            assert!(forwarded.seal_after);
            for (piece, checksum) in forwarded.pieces.iter().zip(checksums) {
                assert_eq!(piece.crc, checksum);
                assert_eq!(piece.bytes, stored);
                assert_eq!(piece.holds, holds);
            }
        }
    }

    #[test]
    fn object_block_numbers_do_not_narrow_at_32_bits() {
        let piece = Piece {
            logical: ELoff::new(5),
            first_record: ERoff::new(7),
            records: ERoff::new(1),
            crc: 123,
            bytes: b"x\n".to_vec(),
        };
        let covered = ExtentCovered { next: ERoff::new(8), ..ExtentCovered::default() };
        let mut args = covered.args();
        args.extend(piece.args());
        let response = in_the_callers_numbering(
            Resp::from_args(Status::Ok, args).id(0),
            ORoff::new(1 << 32),
            false,
        );
        let (covered, rest) = ObjectCovered::of_args(response.args()).unwrap();
        let pieces = ObjectPiece::all_of_args(rest).unwrap();
        assert_eq!(pieces[0].first_record, ORoff::new((1 << 32) + 7));
        assert_eq!(covered.next, ORoff::new((1 << 32) + 8));
        assert_eq!(pieces[0].crc, 123);
        assert!(Piece::all_of_args(rest).is_err(), "object and extent shapes differ");
    }

    #[test]
    fn unsupported_start_budget_pairs_are_refused_before_lookup() {
        let fe = Arc::new(FE::new(common::testing::fe_config()));
        for start in
            [Start::RecordThen(ORoff::new(7), OLoff::new(1)), Start::Logical(OLoff::new(1))]
        {
            let request =
                Range { start, budget: Budget::Records(1) }.request("/x", Expecting::whatever());
            let (wire, mut reader) = common::testing::link();
            let reply = Reply::new_test(Arc::new(common::server::Out::direct(wire)));
            fe.read(&common::testing::process(), &request, reply);
            assert_eq!(
                reader.response().unwrap().status,
                match start {
                    Start::Logical(_) => Status::BadRequest,
                    _ => Status::Unimplemented,
                }
            );
        }
    }
    use common::ids::{ObjectId, RangeId, StreamId};
    use common::info::{ObjectName, StreamRow, Totals};

    fn dns(count: usize) -> Vec<String> {
        (0..count).map(|n| format!("DN{n}")).collect()
    }

    /// The DN owning the earliest name comes first, because it is the one that gets the
    /// detailed ask — a prefix in the caller's order is not a prefix in any DN's order.
    #[test]
    fn the_dn_owning_the_first_name_leads() {
        let groups = by_owner(&[2, 0, 2, 1, 0]);
        assert_eq!(groups[0], (2, vec![0, 2]), "DN2 owns name 0, so DN2 leads");
        assert_eq!(groups[1], (0, vec![1, 4]));
        assert_eq!(groups[2], (1, vec![3]));
    }

    /// Round one, on the numbers §9.1.3.12 argues: the lead is given the limit less one
    /// entry for every name held elsewhere, and everyone else is asked for counts only.
    #[test]
    fn the_lead_is_given_the_limit_less_what_the_others_will_spend() {
        let want = Want::plain().with(Detail::Streams);
        // Six names: three on the lead, three elsewhere. Limit 12.
        let asks = plan(&dns(3), &[0, 1, 2, 0, 1, 0], want, 12);
        assert_eq!(asks.len(), 3);
        assert_eq!(asks[0].dn, "DN0");
        assert_eq!(asks[0].want.limit, 9, "12 less one apiece for the three elsewhere");
        assert_eq!(asks[0].want.detail, want.detail, "and everything that was asked for");
        for other in &asks[1..] {
            assert_eq!(other.want.detail, Detail::Counts.bit(), "counts, and no rows");
            assert!(!other.want.wants(Detail::Streams), "so no SN is asked anything");
            assert_eq!(other.want.limit, other.at.len() as u64, "one entry per name");
        }
    }

    /// ⚠️ The lead always gets room for one name, however many the others reserved. A
    /// limit that can answer nothing cannot make progress (`ONE-BLOCK-ALWAYS-RETURNS`).
    #[test]
    fn the_lead_always_gets_room_for_one() {
        let want = Want::plain().with(Detail::Streams);
        let asks = plan(&dns(2), &[0, 1, 1, 1, 1], want, 3);
        assert_eq!(asks[0].want.limit, 1);
    }

    /// With no detail wanted every name costs exactly one entry, so there is nothing to
    /// estimate and nobody is singled out.
    #[test]
    fn no_detail_needs_no_reservation() {
        let asks = plan(&dns(2), &[0, 1, 0, 1], Want::plain(), 10);
        for ask in &asks {
            assert_eq!(ask.want.detail, 0);
            assert_eq!(ask.want.limit, 2);
        }
    }

    /// A `Spread` holding `n` names, none answered yet.
    fn spreading(n: usize, owners: Vec<usize>, want: Want, limit: u64) -> Spread {
        Spread {
            left: 1,
            asked: n,
            want,
            ranges: vec![want.range; n],
            limit,
            got: vec![None; n],
            failed: None,
            reply: None,
            filled: false,
            owners,
            dns: dns(2),
            names: (0..n).map(|i| format!("/n{i}")).collect(),
        }
    }

    /// One name's worth of a levelled answer, as a DN would send it.
    fn described(streams: u64, given: u64, next: u64) -> Vec<Arg> {
        let shape = Shape {
            streams: StreamId::of_number(streams).unwrap(),
            given: StreamId::of_number(given).unwrap(),
            extents: OEoff::NONE,
            entries: 1 + given,
            next: ORoff::new(next),
            records: ORoff::NONE,
            logical: common::offset::OLoff::NONE,
            compressed: common::offset::OCoff::NONE,
        };
        let mut args = shape.args();
        args.extend(
            Described {
                object: ObjectName {
                    range: RangeId::new(0),
                    object: ObjectId::new(1),
                    created: TimeSec::EPOCH,
                },
                dn: DnId::new(0),
                stream: StreamName {
                    range: RangeId::new(0),
                    stream: StreamId::new(1),
                    created: TimeSec::new(1_000_000),
                },
                sn: SnId::new(0),
                keyed: false,
                framing: Framing::Lf,
                first_record: ORoff::ZERO,
                packed: None,
            }
            .args(),
        );
        for _ in 0..given {
            args.extend(
                StreamRow {
                    stream: StreamId::new(1),
                    sn: SnId::new(0),
                    first_record: ORoff::ZERO,
                    first_logical: OLoff::ZERO,
                    first_extent: OEoff::ZERO,
                    stream_record_offset: SRoff::ZERO,
                    records: SRoff::new(3),
                    created: TimeSec::new(1_000_000),
                    totals: Totals::unknown(),
                    given: ExtentId::FIRST,
                }
                .args(),
            );
        }
        args
    }

    fn answer_of(pieces: &[Vec<Arg>], entries: u64) -> Resp {
        let covered = Batch {
            asked: pieces.len() as u64,
            given: pieces.len() as u64,
            entries,
            next: UNKNOWN,
        };
        let mut args = covered.args();
        for piece in pieces {
            args.extend(piece.iter().cloned());
        }
        Resp::from_args(Status::Ok, args).id(0)
    }

    #[test]
    fn final_batch_trims_detail_when_independent_dn_answers_exceed_the_limit() {
        let want = Want::plain().with(Detail::Streams);
        let mut spread = spreading(2, vec![0, 1], want, 4);
        for i in 0..2 {
            let ask = Ask { dn: format!("DN{i}"), at: vec![i], want };
            spread.take(&ask, answer_of(&[described(2, 2, UNKNOWN)], 3));
        }
        let response = spread.answer();
        let (batch, rest) = Batch::of_args(response.args()).unwrap();
        assert_eq!((batch.given, batch.entries, batch.next), (2, 4, 1));
        let pieces = Batch::pieces(rest, batch.given).unwrap();
        let (second, _) = Shape::of_args(pieces[1]).unwrap();
        assert_eq!(second.given, StreamId::FIRST);
        assert!(second.more());
    }

    /// A summary is a valid answer for a name and not a finished one, so the continuation
    /// points at it — even though every name asked about came back (§17.23.4).
    #[test]
    fn a_summary_is_not_a_finished_name() {
        let want = Want::plain().with(Detail::Streams);
        let mut spread = spreading(2, vec![0, 1], want, 10);
        let lead = Ask { dn: "DN0".into(), at: vec![0], want };
        spread.take(&lead, answer_of(&[described(1, 1, UNKNOWN)], 2));
        let other = Ask {
            dn: "DN1".into(),
            at: vec![1],
            want: Want { detail: Detail::Counts.bit(), ..want },
        };
        spread.take(&other, answer_of(&[described(1, 0, 0)], 1));
        assert_eq!(spread.unfinished(), Some(1));
        let answer = spread.answer();
        let (covered, _) = Batch::of_args(answer.args()).expect("a header");
        assert_eq!((covered.given, covered.entries), (2, 3));
        assert_eq!(covered.next, 1, "come back for the one described only in counts");
    }

    /// Round two upgrades a contiguous run from the first unfinished name, and stops when
    /// the slack runs out rather than skipping ahead to a cheaper name further on.
    #[test]
    fn round_two_fills_from_the_front_and_stops() {
        let want = Want::plain().with(Detail::Streams);
        let mut spread = spreading(4, vec![0, 1, 1, 1], want, 8);
        let lead = Ask { dn: "DN0".into(), at: vec![0], want };
        spread.take(&lead, answer_of(&[described(1, 1, UNKNOWN)], 2));
        // Three summaries, each of an object with three streams: full cost 4 apiece.
        let summary = Ask {
            dn: "DN1".into(),
            at: vec![1, 2, 3],
            want: Want { detail: Detail::Counts.bit(), ..want },
        };
        let one = described(3, 0, 0);
        spread.take(&summary, answer_of(&[one.clone(), one.clone(), one], 3));
        // Spent 5 of 8, so 3 to spend and an upgrade costs 3: exactly one of them.
        let asks = spread.refill().expect("a second round");
        assert_eq!(asks.len(), 1);
        assert_eq!(asks[0].at, vec![1], "the first unfinished name, and no further");
        assert_eq!(asks[0].want.limit, 4, "sized from the count the summary reported");
        assert_eq!(asks[0].want.detail, want.detail, "and this time in full");
    }

    /// ⚠️ The one property that makes every estimate here safe: assembly walks the caller's
    /// order and stops at the first name nobody produced, so a short answer is a prefix and
    /// never a hole (`A-BATCH-ANSWER-IS-A-PREFIX`).
    #[test]
    fn a_hole_ends_the_answer() {
        let want = Want::plain().with(Detail::Streams);
        let mut spread = spreading(3, vec![0, 1, 0], want, 10);
        // The lead answers about names 0 and 2; nobody answers about name 1.
        let lead = Ask { dn: "DN0".into(), at: vec![0, 2], want };
        spread.take(&lead, answer_of(&[described(1, 1, UNKNOWN), described(1, 1, UNKNOWN)], 4));
        let answer = spread.answer();
        let (covered, _) = Batch::of_args(answer.args()).expect("a header");
        assert_eq!(covered.given, 1, "name 2 is held back rather than passed off as name 1");
        assert_eq!(covered.next, 1);
    }

    /// A DN that refused is not a DN whose objects are absent.
    #[test]
    fn a_refusal_is_not_an_absence() {
        let want = Want::plain().with(Detail::Streams);
        let mut spread = spreading(2, vec![0, 1], want, 10);
        let lead = Ask { dn: "DN0".into(), at: vec![0], want };
        spread.take(&lead, answer_of(&[described(1, 1, UNKNOWN)], 2));
        let other = Ask { dn: "DN1".into(), at: vec![1], want };
        spread.take(&other, Resp::error(Status::Internal, "DN1 is down"));
        assert_eq!(spread.answer().status, Status::Internal);
    }

    /// A caller's record number goes in through two origins and an answer comes back
    /// out through their sum, so the two directions have to agree.
    ///
    /// ⚠️ This is the bug that survived until the first seal: both origins are zero
    /// while an object fits one extent, so dropping either one is invisible until it
    /// does not.
    #[test]
    fn a_record_number_survives_the_trip_through_three_spaces() {
        use super::{in_extent, in_stream, in_the_callers_numbering, origin};
        use common::{Resp, Status};

        // ⚠️ Each step names the space it lands in, which is what stops the two
        // conversions being the same helper called twice (§17.32.1).
        let stream_first = ORoff::new(700);
        let extent_first = SRoff::new(40);
        for asked in [740, 741, 800, 12_345] {
            let at_stream: SRoff = in_stream(ORoff::new(asked), stream_first);
            let at_extent: ERoff = in_extent(at_stream, extent_first);
            let back: ORoff = origin(stream_first, extent_first);
            assert_eq!(at_extent.number() + back.number(), asked, "record {asked}");
        }

        // And **every** record number in the answer is rewritten, while the three
        // byte-and-count measures are left alone.
        //
        // ⚠️ An earlier version of this test asserted that argument index 1 was
        // patched, which is what the code did. When the answer grew a header saying
        // what it covered, index 1 became a byte count — so the test would have gone
        // on passing while the code corrupted a measure and reported record numbers
        // unconverted. Reading the shape is what makes the test about the meaning.
        let covered = ExtentCovered {
            records: ERoff::new(3),
            logical: ELoff::new(9),
            compressed: common::offset::ECoff::new(9),
            next: ERoff::new(3),
            more: false,
        };
        let piece = |first_record: ERoff| Piece {
            logical: ELoff::new(3),
            first_record,
            records: ERoff::new(1),
            crc: 0,
            bytes: b"a\n".to_vec(),
        };
        let mut args = covered.args();
        for first_record in [0, 1, 2] {
            args.extend(piece(ERoff::new(first_record)).args());
        }
        let told = in_the_callers_numbering(
            Resp::from_args(Status::Ok, args).id(0),
            origin(stream_first, extent_first),
            true,
        );

        let (back, rest) = ObjectCovered::of_args(told.args()).expect("what it covered");
        assert_eq!(back.next, ORoff::new(743), "the continuation, made the caller's");
        assert_eq!(
            (back.records, back.logical, back.compressed),
            (ORoff::new(3), OLoff::new(9), OCoff::new(9)),
            "measures untouched"
        );
        assert!(back.more, "and a sealed extent has something after it");
        let pieces = ObjectPiece::all_of_args(rest).expect("blocks");
        let numbers: Vec<u64> = pieces.iter().map(|piece| piece.first_record.number()).collect();
        assert_eq!(numbers, [740, 741, 742], "every block, not just the first");
        assert!(pieces.iter().all(|piece| piece.logical == ELoff::new(3)), "and not their sizes");
    }

    /// A read of the extent still open is the object's tail, so what the EN says
    /// about its own blocks is the whole answer. A sealed extent has something after
    /// it, which only the FE knows.
    #[test]
    fn only_the_fe_can_say_whether_the_object_has_more() {
        let covered = ExtentCovered {
            records: ERoff::new(1),
            logical: ELoff::new(2),
            compressed: common::offset::ECoff::new(2),
            next: ERoff::new(1),
            more: false,
        };
        let answer = || Resp::from_args(Status::Ok, covered.args()).id(0);

        let tail = in_the_callers_numbering(answer(), ORoff::new(0), false);
        assert!(
            !ObjectCovered::of_args(tail.args()).unwrap().0.more,
            "the open extent ends the object"
        );
        let sealed = in_the_callers_numbering(answer(), ORoff::new(0), true);
        assert!(ObjectCovered::of_args(sealed.args()).unwrap().0.more, "a sealed one does not");
    }

    /// A refusal is passed through untouched: there are no record numbers in it to
    /// convert, and dressing it up as an answer would be worse than useless.
    #[test]
    fn a_refusal_is_not_converted() {
        let refused = Resp::error(Status::NotFound, "no such record");
        assert_eq!(in_the_callers_numbering(refused.clone(), ORoff::new(700), true), refused);
    }

    use common::testing;

    /// The SN answers with the id, stage, second, first record, record count, then
    /// the stage's four members in primary-first order.
    #[test]
    fn an_open_extent_is_read_out_of_the_sns_answer() {
        let mut payload = StructWriter::new();
        payload.extent_id(ExtentId::new(7));
        payload.stage_id(StageId::new(8));
        payload.time_sec(TimeSec::new(1_000_000));
        payload.sroff(SRoff::new(40));
        payload.eroff(ERoff::new(90));
        payload.number_u32(4);
        for (en, disk) in [(2, 0), (3, 0), (0, 0), (1, 0)] {
            payload.en_id(EnId::new(en));
            payload.disk_id(DiskId::new(disk));
        }
        let response = Resp::new(Status::Ok, payload.finish(Op::ExtentResp));
        let open = Open::of(SnId::new(0), Framing::Lf, response.args()).expect("an extent");
        assert_eq!(
            (open.sn, open.id, open.created, open.first_record),
            (SnId::new(0), ExtentId::new(7), TimeSec::new(1_000_000), SRoff::new(40))
        );
        assert_eq!(open.records, ERoff::new(90), "sealed, so its range is known");
        assert_eq!(open.primary, (EnId::new(2), DiskId::new(0)));
    }

    /// An extent with nowhere to put it is not an extent.
    #[test]
    fn an_extent_with_no_instances_is_refused() {
        assert!(
            Open::of(
                SnId::new(0),
                Framing::Lf,
                &[
                    Arg::new(Op::NumberResp, 7u64.to_le_bytes().to_vec().into(), 1),
                    Arg::new(Op::NumberResp, 1_000_000u64.to_le_bytes().to_vec().into(), 1),
                    Arg::new(Op::NumberResp, 0u64.to_le_bytes().to_vec().into(), 1),
                    Arg::new(Op::NumberResp, 0u64.to_le_bytes().to_vec().into(), 1)
                ]
            )
            .is_none()
        );
        assert!(
            Open::of(
                SnId::new(0),
                Framing::Lf,
                &[
                    Arg::new(Op::NumberResp, 7u64.to_le_bytes().to_vec().into(), 1),
                    Arg::new(Op::NumberResp, 1_000_000u64.to_le_bytes().to_vec().into(), 1)
                ]
            )
            .is_none()
        );
        assert!(Open::of(SnId::new(0), Framing::Lf, &[]).is_none());
    }

    /// The DN's answer says which stream, which SN, and how the records are framed.
    #[test]
    fn an_object_is_read_out_of_the_dns_answer() {
        // ⚠️ Built through the shape rather than as a list of numbers, so that a field
        // growing — as the stream id did into a whole name, #109 — is a compile error here
        // instead of a row that parses into the wrong things.
        let args = Described {
            object: ObjectName {
                range: RangeId::new(3),
                object: ObjectId::new(9),
                created: TimeSec::new(1_000_000),
            },
            dn: DnId::new(3),
            stream: StreamName {
                range: RangeId::new(3),
                stream: StreamId::new(17),
                created: TimeSec::new(1_000_000),
            },
            sn: SnId::new(0),
            keyed: false,
            framing: Framing::CrLf,
            first_record: ORoff::new(400),
            packed: None,
        }
        .args();
        let located = Located::of(&args).expect("an object");
        assert_eq!(
            (located.dn, located.stream.stream, located.sn),
            (DnId::new(3), StreamId::new(17), SnId::new(0))
        );
        assert_eq!(located.framing, Framing::CrLf);
        assert_eq!(located.first_record, ORoff::new(400), "where this stream's records start");
        // A framing the DN could not have meant is not an object either.
        assert!(Located::of(&args[..0]).is_none());
    }

    /// The receipt leads with the durable reference and follows with the hint, and
    /// the record number it reports is stream-local rather than extent-local.
    #[test]
    fn a_receipt_leads_with_the_durable_reference() {
        let located = Located {
            dn: DnId::new(0),
            stream: StreamName {
                range: RangeId::new(0),
                stream: StreamId::new(17),
                created: TimeSec::new(1_000_000),
            },
            sn: SnId::new(0),
            framing: Framing::Lf,
            first_record: ORoff::ZERO,
            packed: None,
        };
        let open = Open {
            sn: SnId::new(0),
            id: ExtentId::new(7),
            primary: (EnId::new(2), DiskId::new(0)),
            created: TimeSec::new(1_000_000),
            first_record: SRoff::new(40),
            records: ERoff::ZERO,
            _framing: Framing::Lf,
        };
        let from_en = Resp::from_args(
            Status::Ok,
            vec![
                EnReceipt {
                    sn: SnId::new(0),
                    logical: common::offset::ELoff::new(512),
                    first_record: ERoff::new(2),
                    records: ERoff::new(1),
                    extent: ExtentId::new(7),
                    created: TimeSec::new(1_000_000),
                    length: common::offset::ELoff::new(30),
                }
                .write(),
            ],
        )
        .id(0);
        let receipt = receipt(&located, &open, from_en);
        assert_eq!(receipt.status, Status::Ok);
        assert_eq!(
            Receipt::read(receipt.args()).unwrap(),
            Receipt {
                stream: StreamId::new(17),
                record: SRoff::new(42),
                object_record: ORoff::new(42),
                records: ERoff::new(1),
                extent: ExtentId::new(7),
                created: TimeSec::new(1_000_000),
                offset: common::offset::ELoff::new(512),
                length: common::offset::ELoff::new(30),
            }
        );
    }

    /// A refusal from the EN is passed through as it stands: FE has nothing to add
    /// to it and must not turn it into a receipt.
    #[test]
    fn a_failed_append_is_not_dressed_up_as_a_receipt() {
        let located = Located {
            dn: DnId::new(0),
            stream: StreamName {
                range: RangeId::new(0),
                stream: StreamId::new(17),
                created: TimeSec::new(1_000_000),
            },
            sn: SnId::new(0),
            framing: Framing::Lf,
            first_record: ORoff::ZERO,
            packed: None,
        };
        let open = Open {
            sn: SnId::new(0),
            id: ExtentId::new(7),
            primary: (EnId::new(2), DiskId::new(0)),
            created: TimeSec::new(1_000_000),
            first_record: SRoff::ZERO,
            records: ERoff::ZERO,
            _framing: Framing::Lf,
        };
        let refused = Resp::error(Status::Internal, "two instances would not write it");
        assert_eq!(receipt(&located, &open, refused.clone()), refused);
    }

    fn extent(id: u32, first_record: u64) -> Open {
        Open {
            sn: SnId::new(0),
            id: ExtentId::new(id),
            primary: (EnId::new(2), DiskId::new(0)),
            created: TimeSec::new(1_000_000),
            first_record: SRoff::new(first_record),
            records: ERoff::ZERO,
            _framing: Framing::Lf,
        }
    }

    /// A route cache miss asks the SN; after the answer is cached, later appends can
    /// use the open extent directly.
    #[test]
    fn an_open_extent_is_used_after_the_cache_miss() {
        let mut stream = Stream::default();
        assert_eq!(stream.plan(None), Plan::Ask);
        stream.open = Some(extent(1, 0));
        assert_eq!(stream.plan(None), Plan::Use);
    }

    /// A newly sealed extent is remembered so the next append can tell SN its totals.
    #[test]
    fn a_sealed_extent_is_kept_for_the_next_append() {
        let mut stream = Stream { open: Some(extent(1, 0)), ..Stream::default() };
        assert_eq!(
            stream.plan(Some((
                ExtentId::new(1),
                Filled { records: ERoff::new(90), ..Filled::default() }
            ))),
            Plan::Ask,
        );
        assert_eq!(
            stream.plan(Some((
                ExtentId::new(1),
                Filled { records: ERoff::new(90), ..Filled::default() }
            ))),
            Plan::Ask,
            "another request can independently ask SN"
        );
        assert_eq!(stream.sealed.as_ref().unwrap().records, ERoff::new(90));
        assert_eq!(stream.last_sealed.as_ref().unwrap().1.records, ERoff::new(90));
    }

    /// An append that hears about an extent already replaced uses the replacement
    /// rather than asking for a third one.
    #[test]
    fn an_append_late_to_a_seal_uses_what_replaced_it() {
        let mut stream = Stream { open: Some(extent(2, 90)), ..Stream::default() };
        assert_eq!(
            stream.plan(Some((
                ExtentId::new(1),
                Filled { records: ERoff::new(90), ..Filled::default() }
            ))),
            Plan::Use
        );
        assert!(stream.sealed.is_none(), "extent 1 was not this FE's to remember");
    }

    /// Only the most recently sealed extent is cached for reads. Older extents and
    /// the extent still open are resolved through SN.
    #[test]
    fn a_read_finds_a_record_in_the_most_recently_sealed_extent() {
        let mut stream = Stream { open: Some(extent(1, 0)), ..Stream::default() };
        stream.plan(Some((
            ExtentId::new(1),
            Filled { records: ERoff::new(90), ..Filled::default() },
        )));
        stream.open = Some(extent(2, 90));
        stream.extent_sealed = Some(false);
        stream.plan(Some((
            ExtentId::new(2),
            Filled { records: ERoff::new(80), ..Filled::default() },
        )));
        stream.open = Some(extent(3, 170));

        assert_eq!(stream.holding(SRoff::new(90)).unwrap().id, ExtentId::new(2));
        assert_eq!(stream.holding(SRoff::new(169)).unwrap().id, ExtentId::new(2));
        assert!(stream.holding(SRoff::new(0)).is_none());
        assert!(stream.holding(SRoff::new(89)).is_none());
        // In the extent still open, so the SN has to be asked.
        assert!(stream.holding(SRoff::new(170)).is_none());
        assert!(stream.holding(SRoff::new(5000)).is_none());
    }

    /// An FE that never wrote an extent can still learn where its records are, because
    /// an SN naming a sealed extent says how much it holds. Otherwise a read-only front
    /// end asks about every read for ever.
    #[test]
    fn a_read_teaches_an_fe_that_never_wrote() {
        let mut stream = Stream::default();
        assert!(stream.holding(SRoff::new(5)).is_none(), "nothing known yet");

        // What a locate answers for a sealed extent: 90 records from 0.
        let mut sealed = extent(1, 0);
        sealed.records = ERoff::new(90);
        stream.remember(sealed);
        assert_eq!(stream.holding(SRoff::new(5)).unwrap().id, ExtentId::new(1));
        assert_eq!(stream.holding(SRoff::new(89)).unwrap().id, ExtentId::new(1));
        assert!(stream.holding(SRoff::new(90)).is_none());

        // Learning it twice keeps one copy, since appends and reads both teach it.
        stream.remember(stream.holding(SRoff::new(5)).unwrap());
        assert_eq!(stream.sealed.as_ref().unwrap().id, ExtentId::new(1));

        // And the extent still open says zero records, which is not rememberable.
        stream.remember(extent(2, 90));
        assert_eq!(stream.sealed.as_ref().unwrap().id, ExtentId::new(1));
    }

    /// Both are answered by somebody else, so neither may be answered on the read
    /// loop that read it.
    #[test]
    fn everything_fe_does_waits_on_another_process() {
        let fe = FE::new(testing::fe_config());
        assert!(fe.defers(Op::AppendRecord));
        assert!(fe.defers(Op::ReadRecord));
        assert!(fe.defers(Op::CreateObject));
        assert!(fe.defers(Op::BatchInfo));
        assert!(fe.defers(Op::BatchCreate));
        assert!(fe.defers(Op::ConcatObjects));
        assert!(!fe.defers(Op::Ping));
        // Only control operations are inline; everything that talks to another process goes to workers.
        assert!(fe.inline(Op::Ping));
        assert!(fe.inline(Op::Status));
        assert!(!fe.inline(Op::AppendRecord));
        assert!(!fe.inline(Op::ReadRecord));
        assert!(!fe.inline(Op::ObjectInfo));
        assert!(!fe.inline(Op::CreateObject));
        assert!(!fe.inline(Op::BatchInfo));
        assert!(!fe.inline(Op::BatchCreate));
        assert!(!fe.inline(Op::ConcatObjects));
    }

    /// An unbuilt operation is still one FE is the right place to send.
    #[test]
    fn the_unbuilt_record_operations_are_still_ours() {
        assert!(SERVES.contains(&Op::Scan));
        assert!(!COORDINATED.contains(&Op::Scan));
        assert!(!FORWARDED.contains(&Op::Scan));
    }
}
