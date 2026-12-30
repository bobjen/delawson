use common::config::{ClusterConfig, ServiceKind};
use common::ids::ExtentId;
use common::info::{
    Described, ExtentRow, ExtentRun, InfoMetric, InfoRange, Listing, Shape, StreamName, StreamRow,
};
use common::offset::{ELoff, ERoff, OLoff, ORoff, SLoff, SRoff};
use common::peer::Peer;
use common::range::{Detail, Start, Want};
use common::{Op, Req, Status, StructWriter};
use random::Rng;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const EXTENTS: u64 = 1 << 25;
const STREAM_REFERENCES: u64 = 1 << 25;
const RECORDS_PER_EXTENT: u64 = 1 << 13;
const LOGICAL_PER_EXTENT: u64 = 1 << 31;
const RECORDS: u64 = EXTENTS * RECORDS_PER_EXTENT;
const LOGICAL: u64 = EXTENTS * LOGICAL_PER_EXTENT;
const FULL_OBJECT_RECORDS: u64 = STREAM_REFERENCES * RECORDS;
const DEFAULT_LOOKUPS: usize = 10_000;
const DEFAULT_PIPELINE: usize = 256;

#[test]
#[ignore = "requires the detached yottabyte-stream end-to-end runner"]
fn time_random_object_info_lookups_by_logical_and_record() {
    let config_path = std::env::var("YOTTA_CONFIG").expect("YOTTA_CONFIG is required");
    let object_path = std::env::var("YOTTA_OBJECT").expect("YOTTA_OBJECT is required");
    let expected_extent = ExtentId::new(
        std::env::var("YOTTA_EXTENT_ID")
            .expect("YOTTA_EXTENT_ID is required")
            .parse()
            .expect("YOTTA_EXTENT_ID must fit u32"),
    );

    let cluster = ClusterConfig::load(Path::new(&config_path)).expect("load cluster config");
    let timeout = cluster.timeouts.request_ms.to_duration().expect("request timeout");
    let full_object = std::env::var_os("YOTTA_FULL_OBJECT").is_some();
    let lookups = std::env::var("YOTTA_LOOKUPS")
        .map(|value| value.parse().expect("YOTTA_LOOKUPS must be an integer"))
        .unwrap_or(DEFAULT_LOOKUPS);
    let pipeline = std::env::var("YOTTA_PIPELINE")
        .map(|value| value.parse().expect("YOTTA_PIPELINE must be an integer"))
        .unwrap_or(DEFAULT_PIPELINE);
    assert!(lookups > 0, "YOTTA_LOOKUPS must be positive");
    assert!(pipeline > 0, "YOTTA_PIPELINE must be positive");
    let fe = cluster
        .services_of_kind(ServiceKind::Fe)
        .next()
        .expect("cluster config has an FE")
        .identity
        .clone();
    let peer = connect_peer(&cluster, &fe, timeout);

    let mut rng = Rng::from_seed(0x796f_7474_6162_7974);
    let logical_limit = if full_object { u64::MAX } else { LOGICAL };
    let record_limit = if full_object { FULL_OBJECT_RECORDS } else { RECORDS };
    let logical: Vec<_> = (0..lookups).map(|_| rng.next_u64() % logical_limit).collect();
    let records: Vec<_> = (0..lookups).map(|_| rng.next_u64() % record_limit).collect();
    let sn_logical: Vec<_> = logical.iter().map(|offset| *offset % LOGICAL).collect();
    let sn_records: Vec<_> = records.iter().map(|record| *record % RECORDS).collect();
    let logical_requests: Vec<_> = logical
        .iter()
        .map(|offset| object_info_request(&object_path, Start::Logical(OLoff::new(*offset)), true))
        .collect();
    let record_requests: Vec<_> = records
        .iter()
        .map(|record| object_info_request(&object_path, Start::Record(ORoff::new(*record)), true))
        .collect();

    // Resolve the stream once outside the timed windows so direct DN and SN
    // measurements can isolate their portions of the same lookup path.
    let preflight = peer.call(&logical_requests[0]).expect("preflight ObjectInfo");
    assert_eq!(preflight.status, Status::Ok, "preflight ObjectInfo: {:?}", preflight.message());
    let (_, rest) = Shape::of_args(preflight.args()).expect("decode preflight shape");
    let (described, rest) = Described::of_args(rest).expect("decode preflight object");
    let described = described.expect("preflight object exists");
    let (stream, _) = StreamRow::of_args(rest).expect("decode preflight stream");
    let dn_identity = cluster
        .services_of_kind(ServiceKind::Dn)
        .find(|service| service.number() == described.dn.get() as u64)
        .expect("cluster has the object's DN")
        .identity
        .clone();
    let sn_identity = cluster
        .services_of_kind(ServiceKind::Sn)
        .find(|service| service.number() == stream.sn.get() as u64)
        .expect("cluster has the stream's SN")
        .identity
        .clone();
    let dn = connect_peer(&cluster, &dn_identity, timeout);
    let sn = connect_peer(&cluster, &sn_identity, timeout);

    let dn_logical_requests: Vec<_> = logical
        .iter()
        .map(|offset| object_info_request(&object_path, Start::Logical(OLoff::new(*offset)), false))
        .collect();
    let dn_record_requests: Vec<_> = records
        .iter()
        .map(|record| object_info_request(&object_path, Start::Record(ORoff::new(*record)), false))
        .collect();
    let sn_logical_requests: Vec<_> = logical
        .iter()
        .map(|offset| {
            list_extents_request(
                described.stream,
                InfoRange { metric: InfoMetric::Logical, start: *offset % LOGICAL, length: 1 },
            )
        })
        .collect();
    let sn_record_requests: Vec<_> = records
        .iter()
        .map(|record| {
            list_extents_request(
                described.stream,
                InfoRange { metric: InfoMetric::Records, start: *record % RECORDS, length: 1 },
            )
        })
        .collect();

    time_and_verify_dn(&dn, "DN only, logical offset", &dn_logical_requests, timeout, pipeline);
    time_and_verify_dn(&dn, "DN only, record number", &dn_record_requests, timeout, pipeline);
    time_and_verify_sn(
        &sn,
        "SN only, logical offset",
        &sn_logical,
        &sn_logical_requests,
        true,
        expected_extent,
        timeout,
        pipeline,
    );
    time_and_verify_sn(
        &sn,
        "SN only, record number",
        &sn_records,
        &sn_record_requests,
        false,
        expected_extent,
        timeout,
        pipeline,
    );

    time_and_verify(
        &peer,
        "logical offset",
        &logical,
        &logical_requests,
        true,
        expected_extent,
        timeout,
        lookups,
        pipeline,
    );
    time_and_verify(
        &peer,
        "record number",
        &records,
        &record_requests,
        false,
        expected_extent,
        timeout,
        lookups,
        pipeline,
    );
}

fn connect_peer(
    cluster: &ClusterConfig,
    identity: &str,
    timeout: Duration,
) -> std::sync::Arc<Peer> {
    let address = match cluster.fixed_address(identity) {
        Some(address) => address,
        None => lookup_address(cluster, identity, timeout),
    };
    let mut messaging = cluster.messaging.clone();
    messaging.expected_peer = Some(identity.to_owned());
    Peer::connect(address, &messaging, timeout, false).expect("connect to service")
}

fn lookup_address(cluster: &ClusterConfig, identity: &str, timeout: Duration) -> SocketAddr {
    let registrar = cluster.registrar().expect("registrar");
    let mut messaging = cluster.messaging.clone();
    messaging.expected_peer = Some(registrar.identity.clone());
    let ks = Peer::connect(cluster.ks.address, &messaging, timeout, false).expect("connect to KS");
    let mut payload = StructWriter::new();
    payload.text(identity);
    let response = ks.call(&Req::new(Op::Lookup).structure(payload)).expect("look up FE address");
    assert_eq!(response.status, Status::Ok, "KS lookup for {identity}: {:?}", response.message());
    response
        .message()
        .expect("KS returned an address")
        .parse::<SocketAddr>()
        .expect("KS returned a socket address")
}

fn object_info_request(path: &str, from: Start, extents: bool) -> Req {
    let mut want = Want { detail: 0, limit: if extents { 3 } else { 2 }, from, ..Want::plain() }
        .with(Detail::Streams);
    if extents {
        want = want.with(Detail::Extents);
    }
    let mut payload = StructWriter::new();
    payload.text(path);
    payload.flag(true);
    want.write(&mut payload);
    Req::new(Op::ObjectInfo).structure(payload)
}

fn list_extents_request(stream: StreamName, range: InfoRange) -> Req {
    let mut payload = StructWriter::new();
    Listing { limit: 3, instances: false, at: vec![(stream, range)] }.write_payload(&mut payload);
    Req::new(Op::ListExtents).structure(payload)
}

fn time_and_verify(
    peer: &Peer,
    label: &str,
    positions: &[u64],
    requests: &[Req],
    by_logical: bool,
    expected_extent: ExtentId,
    timeout: Duration,
    lookups: usize,
    pipeline: usize,
) {
    assert_eq!(positions.len(), lookups);
    assert_eq!(requests.len(), lookups);
    let (elapsed, responses) = send_and_collect(peer, requests, timeout, pipeline);
    let seconds = elapsed.as_secs_f64();
    println!(
        "FE full ObjectInfo, {label}: {lookups} random lookups in {seconds:.3}s, {:.0} lookups/s, {:.1} us/lookup (pipeline {pipeline})",
        lookups as f64 / seconds,
        seconds * 1_000_000.0 / lookups as f64,
    );
    for (index, response) in responses.into_iter().enumerate() {
        assert_eq!(response.status, Status::Ok, "{label} lookup {index}: {:?}", response.message());
        let position = positions[index];
        let expected_first_record = if by_logical {
            position / LOGICAL_PER_EXTENT * RECORDS_PER_EXTENT
        } else {
            position / RECORDS_PER_EXTENT * RECORDS_PER_EXTENT
        };
        verify_response(response.args(), expected_extent, expected_first_record);
    }
    println!("FE full ObjectInfo, {label}: every response verified");
}

fn time_and_verify_dn(
    peer: &Peer,
    label: &str,
    requests: &[Req],
    timeout: Duration,
    pipeline: usize,
) {
    let (elapsed, responses) = send_and_collect(peer, requests, timeout, pipeline);
    let seconds = elapsed.as_secs_f64();
    println!(
        "{label}: {} lookups in {seconds:.3}s, {:.0} lookups/s, {:.1} us/lookup (pipeline {pipeline})",
        requests.len(),
        requests.len() as f64 / seconds,
        seconds * 1_000_000.0 / requests.len() as f64,
    );
    for response in responses {
        assert_eq!(response.status, Status::Ok, "{label}: {:?}", response.message());
        let (shape, rest) = Shape::of_args(response.args()).expect("decode DN-only shape");
        assert_eq!(shape.given.get(), 1, "DN stream rows returned");
        let (_, rest) = Described::of_args(rest).expect("decode DN-only object");
        let (_, rest) = StreamRow::of_args(rest).expect("decode DN-only stream");
        assert!(rest.is_empty(), "DN-only response has no extent rows");
    }
    println!("{label}: every response verified");
}

fn time_and_verify_sn(
    peer: &Peer,
    label: &str,
    positions: &[u64],
    requests: &[Req],
    by_logical: bool,
    expected_extent: ExtentId,
    timeout: Duration,
    pipeline: usize,
) {
    let (elapsed, responses) = send_and_collect(peer, requests, timeout, pipeline);
    let seconds = elapsed.as_secs_f64();
    println!(
        "{label}: {} lookups in {seconds:.3}s, {:.0} lookups/s, {:.1} us/lookup (pipeline {pipeline})",
        requests.len(),
        requests.len() as f64 / seconds,
        seconds * 1_000_000.0 / requests.len() as f64,
    );
    for (index, response) in responses.into_iter().enumerate() {
        assert_eq!(response.status, Status::Ok, "{label} lookup {index}: {:?}", response.message());
        let runs = ExtentRun::all_of_args(response.args()).expect("decode SN extent run");
        assert_eq!(runs.len(), 1, "one stream run returned");
        let (run, rows) = &runs[0];
        assert_eq!(run.totals.extents.get(), EXTENTS as u32, "SN extent total");
        assert_eq!(run.totals.logical, SLoff::new(LOGICAL), "SN logical total");
        assert!(!rows.is_empty(), "SN returned the selected extent");
        let position = positions[index];
        let expected_first_record = if by_logical {
            position / LOGICAL_PER_EXTENT * RECORDS_PER_EXTENT
        } else {
            position / RECORDS_PER_EXTENT * RECORDS_PER_EXTENT
        };
        assert_eq!(rows[0].id, expected_extent, "SN selected extent ID");
        assert_eq!(
            rows[0].first_record,
            SRoff::new(expected_first_record),
            "SN selected record offset"
        );
    }
    println!("{label}: every response verified");
}

fn send_and_collect(
    peer: &Peer,
    requests: &[Req],
    timeout: Duration,
    pipeline: usize,
) -> (Duration, Vec<common::Resp>) {
    let count = requests.len();
    let (tx, rx) = mpsc::channel();
    let mut responses: Vec<Option<common::Resp>> = (0..count).map(|_| None).collect();
    let started = Instant::now();
    for batch_start in (0..count).step_by(pipeline) {
        let batch_end = (batch_start + pipeline).min(count);
        for index in batch_start..batch_end {
            let tx = tx.clone();
            peer.ask(&requests[index], move |response| {
                let _ = tx.send((index, response));
            })
            .expect("send lookup request");
        }
        for _ in batch_start..batch_end {
            let (index, response) = rx.recv_timeout(timeout).expect("receive lookup response");
            responses[index] = Some(response);
        }
    }
    drop(tx);
    let elapsed = started.elapsed();
    (
        elapsed,
        responses.into_iter().map(|response| response.expect("every request replied")).collect(),
    )
}

fn verify_response(args: &[common::Arg], expected_extent: ExtentId, expected_first_record: u64) {
    let (shape, rest) = Shape::of_args(args).expect("decode ObjectInfo shape");
    assert_eq!(shape.given.get(), 1, "stream rows returned");
    assert_eq!(shape.entries, 3, "object, stream, and selected extent rows");

    let (object, rest) = Described::of_args(rest).expect("decode described object");
    let object = object.expect("object exists");
    assert!(object.packed.is_none(), "large object is not a packed slice");
    let (stream, rest) = StreamRow::of_args(rest).expect("decode stream row");
    let expected_stream_first_record = expected_first_record / RECORDS * RECORDS;
    assert_eq!(
        stream.first_record,
        ORoff::new(expected_stream_first_record),
        "selected stream starts at the expected object record"
    );
    assert_eq!(stream.records, SRoff::new(RECORDS), "stream record count");
    assert_eq!(stream.totals.extents.get(), EXTENTS as u32, "stream extent count");
    assert_eq!(stream.totals.logical, SLoff::new(LOGICAL), "stream logical length");
    assert_eq!(stream.given.get(), 1, "one extent row returned");

    let (extents, rest) =
        ExtentRow::some_of_args(rest, stream.given.number()).expect("decode selected extent row");
    assert!(rest.is_empty(), "no trailing ObjectInfo rows");
    assert_eq!(extents.len(), 1, "exactly one selected extent");
    let extent = &extents[0];
    assert_eq!(extent.id, expected_extent, "all references select the same extent ID");
    assert_eq!(extent.sn, stream.sn, "extent belongs to the described stream's SN");
    assert_eq!(
        extent.first_record,
        SRoff::new(expected_first_record - expected_stream_first_record),
        "selected extent record position"
    );
    assert_eq!(extent.records, ERoff::new(RECORDS_PER_EXTENT as u32), "records per extent");
    assert_eq!(extent.logical, ELoff::new(LOGICAL_PER_EXTENT as u32), "logical bytes per extent");
}
