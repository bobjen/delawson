//! Configurations built in code, for tests.
//!
//! A unit test may not read a configuration from disk — not because a file is
//! slow, but because it makes the test depend on a deployment instead of on the
//! code it is testing. So there is one routine per configuration here, giving the
//! defaults a test would otherwise write out again, and a test that cares about a
//! knob sets that field afterwards.
//!
//! Everything here is behind the `testing` feature, so it is compiled for tests
//! and for nothing else.
//!
//! **A parameter protecting a new feature is on here and off in the checked-in
//! cluster file.** The two are deliberately opposite: the fleet turns a feature on
//! once it is deployed everywhere, and the tests exercise what the code is going to
//! do. A test wanting the old path turns it off itself.

use crate::config::{
    ClusterConfig, Compress, DNConfig, ENConfig, Extents, FEConfig, FailureDomains, Knobs,
    KsBootstrap, Logging, MediaClass, Messaging, Rings, SCHEMA_VERSION, SNConfig, SendMode,
    ServiceEntry, ServiceKind, Timeouts,
};
use crate::server::Process;
use std::sync::Arc;

/// One of everything, four ENs because that is an extent's instance count, all in
/// one failure domain. The single-box shape, which is what a test wants too.
pub fn cluster() -> ClusterConfig {
    let mut services = vec![
        entry("KS0", ServiceKind::Ks, None),
        entry("DN0", ServiceKind::Dn, None),
        entry("SN0", ServiceKind::Sn, None),
    ];
    for n in 0..extents().instances {
        services.push(entry(&format!("EN{n}"), ServiceKind::En, Some("hdd")));
    }
    services.push(entry("FE0", ServiceKind::Fe, None));

    ClusterConfig {
        schema_version: SCHEMA_VERSION,
        scn: crate::scn::Config::default(),
        cluster_name: "test".to_string(),
        ring_identities: Default::default(),
        max_soft_delete_retention_secs: crate::config::default_max_soft_delete_retention_secs(),
        ks: KsBootstrap { address: "127.0.0.1:9601".parse().expect("address"), port_base: 9602 },
        failure_domains: FailureDomains {
            levels: ["region", "datacenter", "rack", "machine", "disk"]
                .map(str::to_string)
                .to_vec(),
        },
        extents: extents(),
        stages: Default::default(),
        rings: Rings { members: 1 },
        messaging: messaging(),
        logging: logging(),
        timeouts: Timeouts {
            request_ms: crate::time::TimeIntMilli64::new(1000),
            shutdown_grace_ms: crate::time::TimeIntMilli64::new(1000),
        },
        services,
        media_classes: vec![hdd(), ssd()],
    }
}

/// Four instances and a quorum of three, which is the shipped shape.
pub fn extents() -> Extents {
    // Small enough that a test can seal an extent with a few short records.
    Extents {
        instances: 4,
        quorum: 3,
        seal_bytes: 64,
        per_stream: 3,
        max_append_bytes: 32 * 1024 * 1024,
        expansion: None,
    }
}

/// A roster entry in the one domain a single box has.
pub fn entry(identity: &str, kind: ServiceKind, media_class: Option<&str>) -> ServiceEntry {
    ServiceEntry {
        identity: identity.to_string(),
        kind,
        domain: ["region0", "dc0", "rack0", "box0", "disk0"].map(str::to_string).to_vec(),
        media_class: media_class.map(str::to_string),
    }
}

/// Plain: nothing sealed and nothing compressed, so a test that is not about
/// either does not measure either.
pub fn messaging() -> Messaging {
    Messaging {
        authentication: None,
        expected_peer: None,
        ring_identities: Default::default(),
        local_ring: None,
        ignore_ring_identity: false,
        send: SendMode::Direct,
        encrypt: false,
        compress: Compress::None,
        compress_min: 256,
        buffer_pool: Default::default(),
        compress_sample: 4096,
        peer_conns: 2,
        key: "0f1e2d3c4b5a69788796a5b4c3d2e1f000112233445566778899aabbccddeeff".to_string(),
    }
}

/// Small files, so a test that wants to see rotation does not have to write
/// megabytes to get there.
pub fn logging() -> Logging {
    Logging {
        level: "info".to_string(),
        compress: false,
        disk: "hdd".to_string(),
        compress_ratio: 7,
        size: 4096,
        full_files: 2,
        info_files: 2,
        info_share: 0.1,
        recount: 64,
    }
}

pub fn hdd() -> MediaClass {
    MediaClass {
        name: "hdd".to_string(),
        index_interval: 1 << 20,
        min_read_bytes: 1 << 20,
        min_write_bytes: 2 << 20,
        compress_block: 256 << 10,
        staging_bypass: 4 << 20,
        compress_read_win: true,
        repair_bytes_sec: 20_000_000,
    }
}

pub fn ssd() -> MediaClass {
    MediaClass {
        name: "ssd".to_string(),
        index_interval: 20 << 10,
        min_read_bytes: 20 << 10,
        min_write_bytes: 40 << 10,
        compress_block: 64 << 10,
        staging_bypass: 1 << 20,
        compress_read_win: false,
        repair_bytes_sec: 400_000_000,
    }
}

/// One worker, because a unit test is single-threaded and a pool of them would
/// only add a scheduler to whatever is being measured.
pub fn knobs() -> Knobs {
    Knobs { workers: 1, allow_stale_reads: false }
}

pub fn en_config() -> ENConfig {
    ENConfig {
        knobs: knobs(),
        media_class: "hdd".to_string(),
        journal_file_bytes: 100 * 1024 * 1024,
        checkpoint_count: 2,
        journal_callback_batch_size: 8,
    }
}

pub fn fe_config() -> FEConfig {
    FEConfig { knobs: knobs(), stateless: true, info_entries: 10_000 }
}

pub fn dn_config() -> DNConfig {
    // Small on purpose, so §15.3.2's default exercises paging rather than the one
    // answer that fits everything.
    DNConfig {
        raft: Default::default(),
        knobs: knobs(),
        self_hosted: false,
        info_entries: 8,
        max_concat_sources: 1024,
        max_streams_per_object: u32::MAX,
        send_append_to_sn: true,
        common_object_small_append_bytes: 2 * 1024 * 1024,
        common_object_bytes: 256 * 1024 * 1024,
    }
}

pub fn sn_config() -> SNConfig {
    SNConfig {
        raft: Default::default(),
        knobs: knobs(),
        max_extents: 1024,
        stream_share: 0.333,
        repair_checkpoint_indexes: false,
        queue_warm_sync_updates: true,
        queue_new_extent_instance_updates: true,
        send_en_instance_sync: true,
        bypass_extent_creation: false,
        sync_loop_interval_sec: 1,
        extent_rate_decay_interval_sec: 60,
        en_disk_sync_interval_sec: 30,
        en_warm_sync_interval_sec: 120,
        en_cold_sync_interval_sec: 7 * 24 * 60 * 60,
        en_extent_sync_max_instances: 10_000,
        capped_free_space: 1.0,
        subtract_fraction_average_free: 0.05,
        placement_retries: 10,
        placement_slack: 1.333,
        max_stage_extents_per_second: 1.0,
        min_stage_extents_per_second: 0.01,
        max_outstanding_stage_creates: 16,
        stage_deletion_delay: 24 * 60 * 60,
    }
}

/// A connected pair of wires, for testing the wire protocol without a network.
pub fn link() -> (crate::wire::Wire, crate::wire::Reader) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = std::net::TcpStream::connect(addr).unwrap();
    let server = listener.incoming().next().unwrap().unwrap();
    let worker =
        std::thread::spawn(move || crate::wire::connect(client, &messaging()).unwrap().wire);
    let reader = crate::wire::accept(server, &messaging()).unwrap().0;
    (worker.join().unwrap(), reader)
}

/// A reply that sends to a dummy wire.
pub fn reply() -> crate::server::Reply {
    crate::server::Reply::new_test(Arc::new(crate::server::Out::direct(link().0)))
}

/// A process, with the test cluster's configuration and the first EN's identity.
pub fn process() -> Arc<Process> {
    Arc::new(Process {
        config: crate::config::ProcessConfig {
            ignore_ring_identity: false,
            machine_identity: None,
            identity: "EN0".to_string(),
            kind: ServiceKind::En,
            listen: "127.0.0.1:0".parse().unwrap(),
            cluster_config: "cluster.toml".into(),
            service_config: "en.toml".into(),
            data_dir: "data".into(),
            disks: vec![crate::config::ProcessDiskConfig {
                id: 0,
                device_identity: "test-en0-disk0".to_owned(),
                path: "data/disk-0".into(),
                capacity_bytes: 1024 * 1024 * 1024,
            }],
        },
        cluster: cluster(),
        entry: entry("EN0", ServiceKind::En, Some("hdd")),
        run_dir: ".".into(),
        started: std::time::Instant::now(),
        peers: crate::peer::Peers::new(messaging(), std::time::Duration::from_secs(1)),
        assigned: std::sync::RwLock::new(std::collections::HashMap::new()),
        turn: std::sync::atomic::AtomicU64::new(0),
        stopping: std::sync::atomic::AtomicBool::new(false),
        answered: std::sync::atomic::AtomicU64::new(0),
        senders: std::sync::atomic::AtomicU64::new(0),
        workers: std::sync::OnceLock::new(),
    })
}
