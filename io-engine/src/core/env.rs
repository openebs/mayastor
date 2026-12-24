use std::{
    env,
    ffi::CString,
    os::raw::{c_char, c_int, c_void},
    pin::Pin,
    str::FromStr,
    sync::{
        atomic::{AtomicI32, Ordering::SeqCst},
        Arc, Mutex,
    },
    time::Duration,
};

use byte_unit::{Byte, Unit};
use clap::Parser;
use events_api::event::EventAction;
use futures::{channel::oneshot, future, TryFutureExt};
use http::Uri;
use once_cell::sync::{Lazy, OnceCell};
use snafu::Snafu;
use tokio::runtime::Builder;
use version_info::{package_description, version_info_string};

use spdk_rs::{
    libspdk::{
        spdk_app_shutdown_cb, spdk_env_dpdk_post_init, spdk_env_dpdk_rte_eal_init, spdk_env_fini,
        spdk_log_close, spdk_log_level, spdk_log_open, spdk_log_set_flag, spdk_log_set_level,
        spdk_log_set_print_level, spdk_nvme_transport_available_by_name, spdk_pci_addr,
        spdk_rpc_finish, spdk_rpc_initialize, spdk_rpc_set_state, spdk_subsystem_fini,
        spdk_subsystem_init, spdk_thread_lib_fini, spdk_thread_send_critical_msg,
        spdk_trace_cleanup, spdk_trace_create_tpoint_group_mask, spdk_trace_init,
        spdk_trace_set_tpoints, SPDK_LOG_DEBUG, SPDK_LOG_INFO, SPDK_RPC_RUNTIME,
    },
    spdk_rs_log,
};

use crate::{
    bdev::{bdev_io_ctx_pool_init, nexus, nvme_io_ctx_pool_init},
    constants::NVME_NQN_PREFIX,
    core::{
        cpuset, nic,
        nic::SIpAddr,
        reactor::{Reactor, ReactorState, Reactors},
        Cores, MayastorFeatures, Mthread, NvmfTargetInfo, TransportCaps,
    },
    eventing::{io_engine_events::io_engine_stop_event_meta, Event, EventWithMeta},
    grpc,
    grpc::MayastorGrpcServer,
    logger,
    logger::FmtSpan,
    persistent_store::PersistentStoreBuilder,
    subsys::{
        self, config::opts::TARGET_CRDT_LEN, nvmf::transport::RDMA_TRANSPORT,
        registration::registration_grpc::ApiVersion, Config, PoolConfig, Registration,
    },
};

fn parse_mb(src: &str) -> Result<i32, String> {
    // For compatibility, we check to see if there are no alphabetic characters
    // passed in, if, so we interpret the value to be in MiB which is what the
    // EAL expects it to be in.

    let has_unit = src.trim_end().chars().any(|c| c.is_alphabetic());

    if let Ok(val) = Byte::parse_str(src, true) {
        let value = if has_unit {
            val.get_adjusted_unit(Unit::MiB).get_value() as i32
        } else {
            val.as_u64() as i32
        };
        Ok(value)
    } else {
        Err(format!("Invalid argument {src}"))
    }
}

/// Parses a persistent store timeout.
fn parse_ps_timeout(src: &str) -> Result<Duration, String> {
    humantime::parse_duration(src)
        .map_err(|e| format!("Invalid argument {src}: {e}"))
        .map(|d| d.clamp(Duration::from_secs(1), Duration::from_secs(60)))
}

/// Parses Command Retry Delay(s): either a single integer or a comma-separated
/// list of three integers.
fn parse_crdt(src: &str) -> Result<[u16; TARGET_CRDT_LEN], String> {
    fn parse_val(s: &str) -> Result<u16, String> {
        let u = u16::from_str(s).map_err(|e| e.to_string())?;
        if u > 100 {
            Err("Command Retry Delay value is too big".to_string())
        } else {
            Ok(u)
        }
    }

    let items = src.split(',').collect::<Vec<&str>>();
    match items.as_slice() {
        [one] => Ok([parse_val(one)?, 0, 0]),
        [one, two, three] => Ok([parse_val(one)?, parse_val(two)?, parse_val(three)?]),
        _ => Err("Command Retry Delay argument must be an integer or \
                  a comma-separated list of three intergers"
            .to_string()),
    }
}

/// Parses a grpc ip as a socket address.
/// The port is ignored but we use the socket to keep the scope ip, which can be specified
/// like so: `fe80::779c:c5ea:e9c5:2cc4%2`.
/// # Warning
/// Scope Ids are disabled for now as spdk posix sock seems to not format the traddr correctly
/// when the endpoint has a scope id.
fn parse_grpc_ip(src: &str) -> Result<SIpAddr, String> {
    let (ip, scope_ip) = match src.split_once('%') {
        Some(p) => p,
        None => (src, ""),
    };

    match ip.parse::<std::net::IpAddr>() {
        Ok(ip) => match ip {
            std::net::IpAddr::V4(ip) => Ok(SIpAddr::from(ip)),
            std::net::IpAddr::V6(ip) if scope_ip.is_empty() => Ok(SIpAddr::from(ip)),
            std::net::IpAddr::V6(_) => Err(format!(
                "Ip '{src}' has a scope_id '{scope_ip}' which is not currently supported"
            )),
        },
        Err(error) => Err(format!("Invalid ip '{src}': {error}")),
    }
}

#[derive(Debug, Clone, Parser)]
#[clap(
    name = package_description!(),
    about = "Containerized Attached Storage (CAS) for k8s",
    version = version_info_string!(),
)]
pub struct MayastorCliArgs {
    #[clap(short = 'g', long = "grpc-endpoint")]
    #[deprecated = "Use grpc_ip and grpc_port instead"]
    /// IP address and port (optional) for the gRPC server to listen on.
    pub deprecated_grpc_endpoint: Option<String>,
    #[clap(long, value_parser = parse_grpc_ip, default_value_t = std::net::Ipv6Addr::UNSPECIFIED.into())]
    /// IP address for the gRPC server to listen on.
    pub grpc_ip: SIpAddr,
    #[clap(long, default_value_t = 10124)]
    /// Port for the gRPC server to listen on.
    pub grpc_port: u16,
    #[clap(short = 'R')]
    /// Registration grpc endpoint
    pub registration_endpoint: Option<Uri>,
    /// Registration heartbeat interval (how often the register message is sent). {n}
    /// Accepts a humantime duration, e.g. "5s", "500ms", "1s 500ms". {n}
    /// Takes precedence over the legacy MAYASTOR_HB_INTERVAL_SEC (whole seconds).
    #[clap(long = "hb-interval", env = "MAYASTOR_HB_INTERVAL")]
    pub hb_interval: Option<humantime::Duration>,
    /// Registration heartbeat timeout (how long to wait to send a register {n}
    /// message before timing out). Accepts a humantime duration, e.g. "5s". {n}
    /// Takes precedence over the legacy MAYASTOR_HB_TIMEOUT_SEC (whole seconds).
    #[clap(long = "hb-timeout", env = "MAYASTOR_HB_TIMEOUT")]
    pub hb_timeout: Option<humantime::Duration>,
    /// Registration heartbeat initial connect interval. {n}
    /// Accepts a humantime duration, e.g. "5s", "500ms", "1s 500ms".
    #[clap(long = "hb-initial-interval", env = "MAYASTOR_HB_INITIAL_INTERVAL")]
    pub hb_initial_interval: Option<humantime::Duration>,
    /// Path to the TLS server certificate chain for the gRPC server. {n}
    /// Must be provided together with the private key.
    #[clap(
        long = "grpc-tls-cert-file",
        env = "GRPC_TLS_CERT_FILE",
        requires = "grpc_tls_key_file"
    )]
    pub grpc_tls_cert_file: Option<std::path::PathBuf>,
    /// Path to the TLS server private key for the gRPC server. {n}
    /// Must be provided together with the certificate.
    #[clap(
        long = "grpc-tls-key-file",
        env = "GRPC_TLS_KEY_FILE",
        requires = "grpc_tls_cert_file"
    )]
    pub grpc_tls_key_file: Option<std::path::PathBuf>,
    /// Path to the CA bundle used to authenticate gRPC clients (mutual TLS).
    #[clap(long = "grpc-tls-ca-file", env = "GRPC_TLS_CA_FILE")]
    pub grpc_tls_ca_file: Option<std::path::PathBuf>,
    /// Serve the gRPC server over TLS, defaulting to an ephemeral self-signed {n}
    /// certificate (auto-TLS). Supplying the certificate files below overrides
    /// this with file-backed TLS.
    #[clap(long = "grpc-tls", env = "GRPC_TLS", value_parser = delay_compat)]
    pub grpc_tls: bool,
    /// Serve the gRPC server with an ephemeral self-signed TLS certificate. {n}
    /// The server then serves TLS exclusively; the control-plane learns the
    /// transport from the registration and dials it accordingly.
    #[clap(
        long = "grpc-auto-tls",
        env = "GRPC_AUTO_TLS",
        conflicts_with_all = ["grpc_tls_cert_file", "grpc_tls_key_file", "grpc_tls_ca_file"],
        value_parser = delay_compat
    )]
    pub grpc_auto_tls: bool,
    #[clap(long, short = 'L')]
    /// Enable logging for SPDK sub-components.
    pub log_components: Vec<String>,
    #[clap(long, short = 'F', default_value = "default")]
    /// The logging format. {n}
    /// Possible values: [ default compact, json, color, nocolor, date, nodate, host, nohost ]. {n}
    /// You can combine multiple values with commas, e.g. "-F=compact,nocolor,date".
    pub log_format: Option<logger::LogFormat>,
    #[clap(long, default_value = "none")]
    pub log_span_events: FmtSpan,
    #[clap(short = 'm', default_value = "0x1")]
    /// The reactor mask to be used for starting up the instance
    pub reactor_mask: String,
    #[clap(short = 'N')]
    /// Name of the node where mayastor is running (ID used by control plane)
    pub node_name: Option<String>,
    /// The maximum amount of hugepage memory we are allowed to allocate in
    /// MiB. {n}
    /// A value of 0 means no limit.
    #[clap(short = 's', value_parser = parse_mb, default_value = "0")]
    pub mem_size: i32,
    #[clap(short = 'u')]
    /// Disable the use of PCIe devices.
    pub no_pci: bool,
    #[clap(short = 'r', default_value = "/var/tmp/mayastor.sock")]
    /// Path to create the rpc socket.
    pub rpc_address: String,
    #[clap(short = 'y')]
    /// Path to mayastor config YAML file.
    pub mayastor_config: Option<String>,
    #[clap(long)]
    /// Path to persistence through power loss nvme reservation base directory.
    pub ptpl_dir: Option<String>,
    #[clap(short = 'P')]
    /// Path to pool config file.
    pub pool_config: Option<String>,
    #[clap(long = "huge-dir")]
    /// Path to hugedir.
    pub hugedir: Option<String>,
    #[clap(long = "env-context")]
    /// Pass additional arguments to the EAL environment.
    pub env_context: Option<String>,
    #[clap(short = 'l')]
    /// List of cores to run on instead of using the core mask. {n}
    /// When specified it supersedes the core mask (-m) argument.
    pub core_list: Option<String>,
    #[clap(
        long = "cores-from-cpuset",
        conflicts_with_all = ["core_list", "reactor_mask"]
    )]
    /// Derive the reactor cores from the CPU set granted to this process
    /// (the kubelet CPU manager's allocation) instead of using -l/-m. {n}
    /// Every core of the set is used, so the pod must hold exclusive cores
    /// (QoS class Guaranteed with an integer CPU request). Conflicts with
    /// -l and -m, and with eal_opts.core_list in the mayastor config.
    pub cores_from_cpuset: bool,
    #[clap(long = "cpu-request-millis", env = "IO_ENGINE_CPU_REQUEST_MILLIS")]
    /// CPU request of this container in millicores, from the downward API. {n}
    /// With --cores-from-cpuset the cpuset must match it.
    pub cpu_request_millis: Option<u64>,
    #[clap(long = "cpu-limit-millis", env = "IO_ENGINE_CPU_LIMIT_MILLIS")]
    /// CPU limit of this container in millicores, from the downward API. {n}
    /// With --cores-from-cpuset it must equal the request.
    pub cpu_limit_millis: Option<u64>,
    #[clap(long = "allow-shared-cpuset")]
    /// Do not check that the cpuset matches the CPU request, so that
    /// --cores-from-cpuset can be used without exclusive cores (dev/testing).
    pub allow_shared_cpuset: bool,
    #[clap(short = 'p')]
    /// Endpoint of the persistent store.
    pub ps_endpoint: Option<String>,
    #[clap(
        long = "ps-timeout",
        default_value = "10s",
        value_parser = parse_ps_timeout,
    )]
    /// Persistent store timeout.
    pub ps_timeout: Duration,
    #[clap(long = "ps-retries", default_value = "30")]
    /// Persistent store operation retries.
    pub ps_retries: u16,
    #[clap(long = "bdev-pool-size", default_value = "65535")]
    /// Number of entries in memory pool for bdev I/O contexts
    pub bdev_io_ctx_pool_size: u64,
    #[clap(long = "nvme-ctl-pool-size", default_value = "65535")]
    /// Number of entries in memory pool for NVMe controller I/O contexts.
    pub nvme_ctl_io_ctx_pool_size: u64,
    #[clap(short = 'T', long = "tgt-iface", env = "NVMF_TGT_IFACE")]
    /// NVMF target interface (ip, mac, name or subnet).
    pub nvmf_tgt_interface: Option<String>,
    /// NVMF target Command Retry Delay in x100 ms (single integer or three comma-separated integers): {n}
    /// - first value is used for errors on nexus target except reservation conflict and no space {n}
    /// - second value is used for reservation conflict and no space on nexus target {n}
    /// - third value is used for all errors on replica target
    #[clap(
        long = "tgt-crdt",
        env = "NVMF_TGT_CRDT",
        default_value = "0",
        value_parser = parse_crdt,
    )]
    pub nvmf_tgt_crdt: [u16; TARGET_CRDT_LEN],
    /// The gRPC api version.
    #[clap(
        long,
        value_delimiter = ',',
        default_value = "V0,V1",
        env = "API_VERSIONS"
    )]
    pub api_versions: Vec<ApiVersion>,
    /// Dump stack trace for all threads inside I/O agent process with target PID.
    #[clap(short = 'd', long = "diagnose-stack", env = "DIAGNOSE_STACK")]
    pub diagnose_stack: Option<u32>,
    /// Enable reactor freeze detection.
    #[clap(long)]
    pub reactor_freeze_detection: bool,
    /// Timeout (in seconds) for reactor freeze detection.
    #[clap(long = "reactor-freeze-timeout", env = "REACTOR_FREEZE_TIMEOUT")]
    pub reactor_freeze_timeout: Option<u64>,
    /// Skip install of the signal handler which will trigger process graceful termination.
    #[clap(long, hide = true)]
    pub skip_sig_handler: bool,
    /// Whether the nexus channel should have readers/writers configured. {n}
    /// This must be set true ONLY from tests. This option can be removed once
    /// dynamic reconfiguration of nexus channels can handle async-qpair
    /// connect. {n}
    /// Details in [`NexusChannel::new`].
    #[clap(long = "enable-io-all-thrd-nexus-channels", hide = true)]
    pub enable_io_all_thrd_nexus_channels: bool,
    /// Events message-bus endpoint url.
    #[clap(long)]
    pub events_url: Option<url::Url>,
    /// Replication factor for the events jetstream.
    #[clap(long)]
    pub events_replicas: Option<usize>,
    /// Enables additional nexus I/O channel debugging.
    #[clap(
        long = "enable-channel-dbg",
        env = "ENABLE_NEXUS_CHANNEL_DEBUG",
        hide = true
    )]
    pub enable_nexus_channel_debug: bool,
    /// Enables experimental LVM backend support. {n}
    /// LVM pools can then be created by specifying the LVM pool type. {n}
    /// If LVM is enabled and LVM_SUPPRESS_FD_WARNINGS is not set then it will
    /// be set to 1.
    #[clap(long = "enable-lvm", env = "ENABLE_LVM", value_parser = delay_compat)]
    pub lvm: bool,
    /// Enables experimental Snapshot Rebuild support.
    #[clap(long = "enable-snapshot-rebuild", env = "ENABLE_SNAPSHOT_REBUILD", value_parser = delay_compat)]
    pub snap_rebuild: bool,
    /// Reactors sleep 1ms before each poll.
    /// # Warning: Don't use this in production.
    #[clap(long, env = "MAYASTOR_DELAY", hide = true, value_parser = delay_compat)]
    pub developer_delay: bool,
    /// Enable interrupt mode: reactors use epoll-based waiting instead of
    /// busy-polling when idle, dramatically reducing CPU usage. {n}
    /// Warning: Experimental. NVMe-oF TCP targets only.
    #[clap(long = "enable-interrupt-mode", env = "ENABLE_INTERRUPT_MODE", value_parser = delay_compat)]
    pub interrupt_mode: bool,
    /// Enables RDMA between initiator and Mayastor Nvmf target.
    #[clap(long = "enable-rdma", env = "ENABLE_RDMA", value_parser = delay_compat)]
    pub rdma: bool,
    /// Enable falling back to nvmf connect over tcp if this node is not rdma capable, {n}
    /// even though the target is rdma capable. {n}
    /// Otherwise, the connection fails.
    #[clap(long, env = "NVME_CONNECT_FALLBACK", value_parser = delay_compat)]
    pub nvme_connect_fallback: bool,
    /// Enables globally blob store cluster release on unmap.
    #[clap(long, env = "ENABLE_BS_CLUSTER_UNMAP", hide = true)]
    pub bs_cluster_unmap: bool,
    /// Enable core dump by setting ulimit -c. {n}
    /// You may specify a limit value or otherwise DEFAULT_CORE_LIMIT=5GiB is used. {n}
    /// Enabled by default on debug builds.
    #[clap(long, env = "ENABLE_COREDUMP", num_args(0..=1))]
    pub enable_coredump: Option<Option<u64>>,
    /// Policy governing how a nexus selects which child to read from. {n}
    /// `round-robin` (default) rotates reads across all healthy children,
    /// local or remote alike. {n}
    /// `local-preferred` prefers a healthy local (same-node) replica for
    /// reads, keeping read I/O off the network, and falls back to
    /// round-robin over remote readers only when no local reader is
    /// healthy.
    #[clap(
        long,
        env = "NEXUS_READ_POLICY",
        default_value_t = nexus::NexusReadPolicy::RoundRobin
    )]
    pub nexus_read_policy: nexus::NexusReadPolicy,

    /// Run in FIPS mode. {n}
    /// The SPDK crypto module which backs diskpool encryption is not FIPS
    /// validated, so encryption is not supported in this mode: encrypted
    /// pools can neither be created nor imported, and the diskpool
    /// encryption capability is reported as unavailable to the
    /// control-plane. {n}
    /// Our TLS by default builds a FIPS validated crypto module. {n}
    /// At runtime we assert this to be true or otherwise refuse to continue and
    /// startup fails with an error.
    #[clap(long = "enable-fips", env = "ENABLE_FIPS", value_parser = delay_compat)]
    pub fips: bool,

    /// [`PoolCliArgs`].
    #[clap(flatten)]
    pub pool: PoolCliArgs,

    /// [`SpdkTracingArgs`].
    #[clap(flatten)]
    pub traces: SpdkTracingArgs,

    /// [`NvmeCliArgs`].
    #[clap(flatten)]
    pub nvme: NvmeCliArgs,
}

/// SPDK tracing related arguments.
#[derive(Debug, clap::Parser, Clone)]
pub struct SpdkTracingArgs {
    /// Number of trace entries per lcore.
    #[clap(
        long = "spdk-tracing-entries",
        env = "SPDK_TRACING_ENTRIES",
        default_value_t = 0
    )]
    pub entries: u64,
    /// Number of user created threads.
    #[clap(
        long = "spdk-tracing-threads",
        env = "SPDK_TRACING_THREADS",
        default_value_t = 1
    )]
    pub threads: u32,
}
impl Default for SpdkTracingArgs {
    fn default() -> Self {
        Self::parse_from(Vec::<String>::new())
    }
}

/// DiskPool related arguments.
#[derive(Debug, clap::Parser, Clone)]
pub struct PoolCliArgs {
    /// I/O error count threshold. {n}
    /// After this many errors a pool alert is raised as Warning.
    #[clap(
        long = "pool-io-error-threshold",
        env = "POOL_IO_ERROR_THRESHOLD",
        default_value_t = 8
    )]
    pub io_error_threshold: u64,

    /// I/O stall deadline. {n}
    /// If an I/O is stuck longer than this period, then the pool is considered stalled and a
    /// Critical alert is raised. {n}
    /// The pool disk will also be reset and the stall will be cleared once complete and
    /// I/O flows again.
    #[clap(
        long = "pool-io-stall-deadline",
        env = "POOL_IO_STALL_DEADLINE",
        default_value = "30s"
    )]
    pub io_stall_deadline: humantime::Duration,

    /// I/O stall transitions threshold. {n}
    /// After this many transitions within the window, a pool alert is raised as Warning.
    #[clap(
        long = "pool-io-stall-transition-threshold",
        env = "POOL_IO_STALL_TRANSITION_THRESHOLD",
        default_value_t = 3
    )]
    pub io_stall_transition_threshold: u64,

    /// I/O stall transitions window. {n}
    /// Time window during which stall ↔ resume state transitions are tracked
    /// for flakiness detection.
    #[clap(
        long = "pool-io-stall-transition-window",
        env = "POOL_IO_STALL_TRANSITION_WINDOW",
        default_value = "3h"
    )]
    pub io_stall_transition_window: humantime::Duration,

    /// Rescan period for detecting removed devices.
    ///
    /// # Note
    ///
    /// This is only applicable to AIO/URING devices as PCIe devices handle hot-removal automatically.
    ///
    /// AIO/URING devices need IO to be submitted to detect hot-removal, so if the device is not being
    /// used, it will not be detected as removed.
    /// In this case we can scan the file handles and trigger a hot-removal event if the file handle
    /// is no longer valid.
    #[clap(long = "pool-handle-rescan-period", env = "POOL_HANDLE_RESCAN_PERIOD")]
    pub handle_rescan_period: Option<humantime::Duration>,
}
impl Default for PoolCliArgs {
    fn default() -> Self {
        Self::parse_from(Vec::<String>::new())
    }
}

/// NVMe related arguments.
#[derive(Debug, clap::Parser, Clone)]
pub struct NvmeCliArgs {
    /// Maximum number of NVMe namespaces we can expose. {n}
    /// As of today, there's a 1-1 mapping of namespaces to nvmf targets.
    #[clap(
        long = "nvme-max-namespaces",
        env = "NVME_MAX_NAMESPACES",
        default_value_t = 4096
    )]
    pub max_namespaces: u32,
}
impl Default for NvmeCliArgs {
    fn default() -> Self {
        Self::parse_from(Vec::<String>::new())
    }
}

fn delay_compat(s: &str) -> Result<bool, String> {
    match s {
        "1" | "true" => Ok(true),
        "" | "0" | "false" => Ok(false),
        _else => Err("Must be one of: 1,true,0,false".to_string()),
    }
}

/// The RDMA state of an io-engine which has been asked for RDMA.
#[derive(Debug, Default, Clone, Copy)]
pub struct RdmaState {
    /// Our nvmf target is listening over rdma, which means spdk found usable
    /// rdma devices and managed to bind them.
    target: bool,
    /// Fall back to tcp when connecting to an rdma capable target from here,
    /// rather than failing the connection, if we can't do rdma after all.
    fallback: bool,
}

impl RdmaState {
    /// Get the RDMA state of an io-engine which has yet to bring up its
    /// target, with the given connect fallback.
    fn new(fallback: bool) -> Self {
        Self {
            target: false,
            fallback,
        }
    }

    /// Check if our nvmf target is listening over rdma.
    pub fn target(&self) -> bool {
        self.target
    }

    /// Check if we may fall back to tcp when connecting to an rdma capable
    /// target and we can't do rdma, rather than failing the connection.
    pub fn fallback(&self) -> bool {
        self.fallback
    }
}

/// Mayastor features.
impl MayastorFeatures {
    fn init_features() -> MayastorFeatures {
        let ana = env::var("NEXUS_NVMF_ANA_ENABLE").as_deref() == Ok("1");
        let lvm = env::var("ENABLE_LVM").as_deref() == Ok("true");
        let snapshot_rebuild = env::var("ENABLE_SNAPSHOT_REBUILD").as_deref() == Ok("true");
        let rdma_capable_io_engine = env::var("ENABLE_RDMA").as_deref() == Ok("true");
        let fips = env::var("ENABLE_FIPS").as_deref() == Ok("true");
        // The crypto module which backs diskpool encryption is not FIPS
        // validated, so encryption must not be offered in FIPS mode.
        let diskpool_encryption =
            !fips && env::var("ENABLE_DISKPOOL_ENCRYPTION").as_deref() == Ok("true");
        let grpc_tls = env::var("GRPC_SERVER_TLS").as_deref() == Ok("true");
        MayastorFeatures {
            asymmetric_namespace_access: ana,
            logical_volume_manager: lvm,
            snapshot_rebuild,
            rdma_capable_io_engine,
            fips,
            diskpool_encryption,
            nexus_label_version: io_engine_api::v1::nexus::NexusLabelVersion::LabelV2 as u32,
            grpc_tls,
        }
    }
    /// Get all the supported and enabled features.
    pub fn get() -> Self {
        MAYASTOR_FEATURES.get_or_init(Self::init_features).clone()
    }

    /// Configures the feature switches which are derived from the cli args.
    /// This must run before any feature is queried and before the environment
    /// is initialized, as that is where pools from the pool config file are
    /// imported from.
    fn configure(args: &MayastorCliArgs) {
        if args.grpc_tls_enabled() {
            env::set_var("GRPC_SERVER_TLS", "true");
        }
        if args.fips {
            env::set_var("ENABLE_FIPS", "true");
            warn!(
                "FIPS mode is enabled, diskpool encryption is not supported \
                because the crypto module in use is not FIPS validated"
            );
            return;
        }

        // Use as-is basis for diskpool encryption since the spdk build is
        // enabled --with-crypto.
        // TODO: Once dpdk crypto modules are supported, we'll provide a switch
        // later on to control the behaviour of choosing to use accel_sw based
        // encryption if dpdk module(fips) isn't usable on platform.
        env::set_var("ENABLE_DISKPOOL_ENCRYPTION", "true");
    }
}

/// Defaults are redefined here in case of using it during tests
impl Default for MayastorCliArgs {
    fn default() -> Self {
        MayastorCliArgs::parse_from(Vec::<String>::new())
    }
}

impl MayastorCliArgs {
    /// Create the hostnqn for this io-engine instance.
    pub fn make_hostnqn(&self) -> Option<String> {
        make_hostnqn(self.node_name.as_ref())
    }

    pub fn grpc_endpoint(&self) -> std::net::SocketAddr {
        #[allow(deprecated)]
        if let Some(deprecated_endpoint) = &self.deprecated_grpc_endpoint {
            grpc::endpoint_from_str(deprecated_endpoint, self.grpc_port)
        } else {
            // todo: scope ids are not properly supported on SPDK
            std::net::SocketAddr::new(self.grpc_ip.ip(), self.grpc_port)
        }
    }

    /// Whether the gRPC server should serve TLS connections.
    pub fn grpc_tls_enabled(&self) -> bool {
        self.grpc_auto_tls || self.grpc_tls || self.grpc_tls_cert_file.is_some()
    }

    /// The TLS configuration for the gRPC server, if any.
    ///
    /// Returns [`GrpcServerTls::Auto`] for an ephemeral self-signed
    /// certificate, or [`GrpcServerTls::Files`] for file-backed certificates.
    pub fn grpc_tls(&self) -> Result<Option<grpc::tls::GrpcServerTls>, String> {
        if self.grpc_auto_tls {
            return Ok(Some(grpc::tls::GrpcServerTls::Auto));
        }
        let tls = grpc::tls::TlsConfig::new(
            self.grpc_tls_ca_file.clone(),
            self.grpc_tls_cert_file.clone(),
            self.grpc_tls_key_file.clone(),
        )
        .map_err(|error| error.to_string())?;
        if tls.enabled() {
            return Ok(Some(grpc::tls::GrpcServerTls::Files(tls)));
        }
        // `--grpc-tls` enables TLS without any certificate files, defaulting to
        // an ephemeral self-signed certificate (auto-TLS).
        if self.grpc_tls {
            return Ok(Some(grpc::tls::GrpcServerTls::Auto));
        }
        Ok(None)
    }
}

/// Global exit code of the program, initially set to -1 to capture double
/// shutdown during test cases
pub static GLOBAL_RC: Lazy<Arc<Mutex<i32>>> = Lazy::new(|| Arc::new(Mutex::new(-1)));

/// keep track if we have received a signal already
pub static SIG_RECEIVED: Lazy<AtomicI32> = Lazy::new(|| AtomicI32::new(0));

#[derive(Debug, Snafu)]
pub enum EnvError {
    #[snafu(display("Failed to install signal handler"))]
    SetSigHdl { source: nix::Error },
    #[snafu(display("Failed to initialize logging subsystem"))]
    InitLog,
    #[snafu(display("Failed to initialize {} target", target))]
    InitTarget { target: String },
}

type Result<T, E = EnvError> = std::result::Result<T, E>;

/// Mayastor argument
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct MayastorEnvironment {
    pub node_name: String,
    pub node_nqn: Option<String>,
    pub grpc_endpoint: Option<std::net::SocketAddr>,
    /// TLS configuration for the gRPC server, if any.
    grpc_tls: Option<grpc::tls::GrpcServerTls>,
    pub registration_endpoint: Option<Uri>,
    ps_endpoint: Option<String>,
    ps_timeout: Duration,
    ps_retries: u16,
    mayastor_config: Option<String>,
    ptpl_dir: Option<String>,
    pool_config: Option<String>,
    delay_subsystem_init: bool,
    enable_coredump: bool,
    env_context: Option<String>,
    hugedir: Option<String>,
    hugepage_single_segments: bool,
    json_config_file: Option<String>,
    master_core: i32,
    mem_channel: i32,
    pub mem_size: i32,
    pub name: String,
    no_pci: bool,
    traces: SpdkTracingArgs,
    num_pci_addr: usize,
    pci_blocklist: Vec<spdk_pci_addr>,
    pci_allowlist: Vec<spdk_pci_addr>,
    print_level: spdk_log_level,
    debug_level: spdk_log_level,
    reactor_mask: String,
    pub rpc_addr: String,
    shm_id: i32,
    shutdown_cb: spdk_app_shutdown_cb,
    tpoint_group_mask: String,
    unlink_hugepage: bool,
    log_component: Vec<String>,
    core_list: Option<String>,
    cores_from_cpuset: bool,
    bdev_io_ctx_pool_size: u64,
    nvme_ctl_io_ctx_pool_size: u64,
    nvmf_tgt_interface: Option<String>,
    /// NVMF target Command Retry Delay in x100 ms.
    pub nvmf_tgt_crdt: [u16; TARGET_CRDT_LEN],
    pub api_versions: Vec<ApiVersion>,
    skip_sig_handler: bool,
    enable_io_all_thrd_nexus_channels: bool,
    pub nexus_read_policy: nexus::NexusReadPolicy,
    developer_delay: bool,
    interrupt_mode: bool,
    /// The RDMA state, set only if RDMA has been requested.
    rdma: Option<RdmaState>,
    /// Our nvmf target is listening over tcp.
    tcp_target: bool,
    /// The transport capabilities of the node we run on.
    transport_caps: TransportCaps,
    bs_cluster_unmap: bool,
    pub pool_args: PoolCliArgs,
    pub nvme: NvmeCliArgs,
}

impl Default for MayastorEnvironment {
    fn default() -> Self {
        Self {
            node_name: "mayastor-node".into(),
            node_nqn: None,
            grpc_endpoint: None,
            grpc_tls: None,
            registration_endpoint: None,
            ps_endpoint: None,
            ps_timeout: Duration::from_secs(10),
            ps_retries: 30,
            mayastor_config: None,
            ptpl_dir: None,
            pool_config: None,
            delay_subsystem_init: false,
            enable_coredump: true,
            env_context: None,
            hugedir: None,
            hugepage_single_segments: false,
            json_config_file: None,
            master_core: -1,
            mem_channel: -1,
            mem_size: -1,
            name: "mayastor".into(),
            no_pci: false,
            num_pci_addr: 0,
            pci_blocklist: vec![],
            pci_allowlist: vec![],
            print_level: SPDK_LOG_INFO,
            debug_level: SPDK_LOG_INFO,
            reactor_mask: "0x1".into(),
            rpc_addr: "/var/tmp/mayastor.sock".into(),
            shm_id: -1,
            shutdown_cb: None,
            tpoint_group_mask: String::new(),
            unlink_hugepage: true,
            log_component: vec![],
            core_list: None,
            cores_from_cpuset: false,
            bdev_io_ctx_pool_size: 65535,
            nvme_ctl_io_ctx_pool_size: 65535,
            nvmf_tgt_interface: None,
            nvmf_tgt_crdt: [0; TARGET_CRDT_LEN],
            api_versions: vec![ApiVersion::V0, ApiVersion::V1],
            skip_sig_handler: false,
            enable_io_all_thrd_nexus_channels: false,
            nexus_read_policy: nexus::NexusReadPolicy::default(),
            developer_delay: false,
            interrupt_mode: false,
            rdma: None,
            tcp_target: false,
            transport_caps: TransportCaps::default(),
            bs_cluster_unmap: false,
            pool_args: PoolCliArgs::default(),
            traces: SpdkTracingArgs::default(),
            nvme: NvmeCliArgs::default(),
        }
    }
}

/// The actual routine which does the mayastor shutdown.
/// Must be called on the same thread which did the init.
async fn do_shutdown(arg: *mut c_void) {
    Event::event(
        &MayastorEnvironment::global_or_default(),
        EventAction::Shutdown,
    )
    .generate();

    let start_time = std::time::Instant::now();

    // we must enter the init thread explicitly here as this, typically, gets
    // called by the signal handler
    // callback for when the subsystems have shutdown
    extern "C" fn reactors_stop(arg: *mut c_void) {
        Reactors::iter().for_each(|r| r.shutdown());
        *GLOBAL_RC.lock().unwrap() = arg as i32;
    }

    let rc = arg as i32;

    if rc != 0 {
        warn!("Mayastor stopped non-zero: {}", rc);
    }

    // Shutdown GRPC Server and Registration Client first, to not accept any
    // more requests once we start shutting down, otherwise the control
    // plane might schedule workloads on this instance while it's shutting
    // down.
    MayastorGrpcServer::get_or_init().fini();
    if let Some(reg) = Registration::get() {
        reg.fini();
    }
    nexus::shutdown_nexuses().await;
    crate::rebuild::shutdown_snapshot_rebuilds().await;
    crate::lvs::Lvs::export_all().await;
    if MayastorFeatures::get().lvm() {
        crate::lvm::VolumeGroup::export_all().await;
    }

    unsafe {
        spdk_rpc_finish();
        spdk_subsystem_fini(Some(reactors_stop), arg);
    }

    EventWithMeta::event(
        &MayastorEnvironment::global_or_default(),
        EventAction::Stop,
        io_engine_stop_event_meta(start_time.elapsed()),
    )
    .generate();
}

/// main shutdown routine for mayastor
pub fn mayastor_env_stop(rc: i32) {
    let r = Reactors::master();

    match r.get_state() {
        ReactorState::Running
        | ReactorState::Delayed
        | ReactorState::Init
        | ReactorState::Interrupt => {
            r.send_future(async move {
                do_shutdown(rc as *const i32 as *mut c_void).await;
            });
        }
        ReactorState::Shutdown => {
            panic!("invalid reactor state during shutdown");
        }
    }
}

#[inline(always)]
unsafe extern "C" fn signal_trampoline(_: *mut c_void) {
    mayastor_env_stop(0);
}

/// called on SIGINT and SIGTERM
extern "C" fn mayastor_signal_handler(signo: i32) {
    if SIG_RECEIVED.load(SeqCst) > 0 {
        return;
    }

    warn!("Received SIGNO: {signo}");
    SIG_RECEIVED.store(signo, SeqCst);
    unsafe {
        if let Some(mth) = Mthread::primary_safe() {
            spdk_thread_send_critical_msg(mth.as_ptr(), Some(signal_trampoline));
        }
    };
}

#[derive(Debug)]
struct SubsystemCtx {
    rpc: CString,
    sender: futures::channel::oneshot::Sender<bool>,
}

// libibverbs, which spdk itself uses to enumerate the rdma devices, and which
// `ibv_devinfo` reports from. It's already linked in for spdk's sake.
extern "C" {
    fn ibv_get_device_list(num_devices: *mut c_int) -> *mut *mut c_void;
    fn ibv_free_device_list(list: *mut *mut c_void);
}

static MAYASTOR_FEATURES: OnceCell<MayastorFeatures> = OnceCell::new();

static MAYASTOR_DEFAULT_ENV: OnceCell<parking_lot::Mutex<MayastorEnvironment>> = OnceCell::new();

impl MayastorEnvironment {
    pub fn new(args: MayastorCliArgs) -> Self {
        MayastorFeatures::configure(&args);

        let grpc_tls = args.grpc_tls().expect("invalid gRPC TLS configuration");

        Self {
            grpc_endpoint: Some(args.grpc_endpoint()),
            grpc_tls,
            registration_endpoint: args.registration_endpoint,
            ps_endpoint: args.ps_endpoint,
            ps_timeout: args.ps_timeout,
            ps_retries: args.ps_retries,
            node_name: args
                .node_name
                .clone()
                .unwrap_or_else(|| env::var("HOSTNAME").unwrap_or_else(|_| "mayastor-node".into())),
            node_nqn: make_hostnqn(
                args.node_name
                    .or_else(|| env::var("HOSTNAME").ok())
                    .as_ref(),
            ),
            mayastor_config: args.mayastor_config,
            ptpl_dir: args.ptpl_dir,
            pool_config: args.pool_config,
            log_component: args.log_components,
            mem_size: args.mem_size,
            no_pci: args.no_pci,
            reactor_mask: args.reactor_mask,
            rpc_addr: args.rpc_address,
            hugedir: args.hugedir,
            env_context: args.env_context,
            core_list: if args.cores_from_cpuset {
                let spec = if args.allow_shared_cpuset {
                    None
                } else {
                    Some(cpuset::CpuSpec {
                        request_millis: args.cpu_request_millis,
                        limit_millis: args.cpu_limit_millis,
                    })
                };
                match cpuset::core_list(spec) {
                    Ok(list) => {
                        info!("Deriving reactor cores from the container cpuset: {}", list);
                        Some(list)
                    }
                    Err(error) => panic!(
                        "--cores-from-cpuset was set but the reactor cores \
                         could not be derived from the container cpuset: {}",
                        error
                    ),
                }
            } else {
                args.core_list
            },
            cores_from_cpuset: args.cores_from_cpuset,
            bdev_io_ctx_pool_size: args.bdev_io_ctx_pool_size,
            nvme_ctl_io_ctx_pool_size: args.nvme_ctl_io_ctx_pool_size,
            nvmf_tgt_interface: args.nvmf_tgt_interface,
            nvmf_tgt_crdt: args.nvmf_tgt_crdt,
            api_versions: args.api_versions,
            skip_sig_handler: args.skip_sig_handler,
            developer_delay: args.developer_delay,
            interrupt_mode: args.interrupt_mode,
            rdma: args
                .rdma
                .then_some(RdmaState::new(args.nvme_connect_fallback)),
            bs_cluster_unmap: args.bs_cluster_unmap,
            enable_io_all_thrd_nexus_channels: args.enable_io_all_thrd_nexus_channels,
            nexus_read_policy: args.nexus_read_policy,
            pool_args: args.pool,
            traces: args.traces,
            nvme: args.nvme,
            ..Default::default()
        }
        .setup_static()
    }

    /// Get the persistence through power loss directory.
    pub fn ptpl_dir(&self) -> Option<String> {
        self.ptpl_dir.clone()
    }

    fn setup_static(self) -> Self {
        match MAYASTOR_DEFAULT_ENV.get() {
            None => {
                MAYASTOR_DEFAULT_ENV.get_or_init(|| parking_lot::Mutex::new(self.clone()));
            }
            Some(some) => {
                *some.lock() = self.clone();
            }
        }
        self
    }

    /// Get the global environment (first created on new)
    /// or otherwise the default one (used by the tests)
    pub fn global_or_default() -> Self {
        match MAYASTOR_DEFAULT_ENV.get() {
            Some(env) => env.lock().clone(),
            None => MayastorEnvironment::default(),
        }
    }

    /// Get the global environment (first created on new)
    /// or otherwise the default one (used by the tests)
    /// # Warning
    /// Panics if used before the environment is set.
    pub fn global() -> parking_lot::MutexGuard<'static, Self> {
        match MAYASTOR_DEFAULT_ENV.get() {
            Some(env) => env.lock(),
            None => panic!("Environment not setup"),
        }
    }

    /// configure signal handling
    fn install_signal_handlers(&self) {
        for signal in [
            signal_hook::consts::SIGTERM,
            signal_hook::consts::SIGINT,
            signal_hook::consts::SIGUSR1,
        ] {
            unsafe {
                signal_hook::low_level::register(signal, move || mayastor_signal_handler(signal))
            }
            .expect("Failed to install handler for signal {signal}");
        }
    }

    /// construct an array of options to be passed to EAL and start it
    fn initialize_eal(&self) {
        let mut args = vec![CString::new(self.name.clone()).unwrap()];

        if self.mem_channel > 0 {
            args.push(CString::new(format!("-n {}", self.mem_channel)).unwrap());
        }

        if self.shm_id < 0 {
            args.push(CString::new("--no-shconf").unwrap());
        }

        if self.mem_size >= 0 {
            args.push(CString::new(format!("-m {}", self.mem_size)).unwrap());
        }

        if self.master_core > 0 {
            args.push(CString::new(format!("--master-lcore={}", self.master_core)).unwrap());
        }

        if self.no_pci {
            args.push(CString::new("--no-pci").unwrap());
        }

        if self.hugepage_single_segments {
            args.push(CString::new("--single-file-segments").unwrap());
        }

        if let Some(hugedir) = &self.hugedir {
            args.push(CString::new(format!("--huge-dir={hugedir}")).unwrap())
        }

        if cfg!(target_os = "linux") {
            // Ref: https://github.com/google/sanitizers/wiki/AddressSanitizerAlgorithm
            args.push(CString::new("--base-virtaddr=0x200000000000").unwrap());
        }

        if self.shm_id < 0 {
            args.push(
                CString::new(format!("--file-prefix=mayastor_pid{}", unsafe {
                    libc::getpid()
                }))
                .unwrap(),
            );
        } else {
            args.push(CString::new(format!("--file-prefix=mayastor_pid{}", self.shm_id)).unwrap());
            args.push(CString::new("--proc-type=auto").unwrap());
        }

        if self.unlink_hugepage {
            args.push(CString::new("--huge-unlink".to_string()).unwrap());
        }

        // set the log levels of the DPDK libs, this can be overridden by
        // setting env_context
        args.push(CString::new("--log-level=lib.eal:6").unwrap());
        args.push(CString::new("--log-level=lib.cryptodev:5").unwrap());
        args.push(CString::new("--log-level=user1:6").unwrap());
        args.push(CString::new("--match-allocations").unwrap());

        // any additional parameters we want to pass down to the eal. These
        // arguments are not checked or validated.
        if let Some(env_contex) = &self.env_context {
            args.extend(
                env_contex
                    .split_ascii_whitespace()
                    .map(|s| CString::new(s.to_string()).unwrap())
                    .collect::<Vec<_>>(),
            );
        }

        // when -l is specified it overrules the core mask. The core mask still
        // carries our default of 0x1 such that existing testing code
        // does not require any changes.
        if let Some(list) = &self.core_list {
            args.push(CString::new(format!("-l {list}")).unwrap());
        } else {
            args.push(CString::new(format!("-c {}", self.reactor_mask)).unwrap())
        }

        let mut cargs = args
            .iter()
            .map(|arg| arg.as_ptr())
            .collect::<Vec<*const c_char>>();

        cargs.push(std::ptr::null());
        debug!("EAL arguments {:?}", args);

        if unsafe {
            spdk_env_dpdk_rte_eal_init(
                (cargs.len() as libc::c_int) - 1,
                cargs.as_ptr() as *mut *mut c_char,
            )
        } < 0
        {
            panic!("Failed to init EAL");
        }
        if unsafe { spdk_env_dpdk_post_init(false) } != 0 {
            panic!("Failed execute post setup");
        }
    }

    /// initialize the logging subsystem
    fn init_logger(&mut self) {
        // if log flags are specified increase the loglevel and print level.
        if !self.log_component.is_empty() {
            warn!("Increasing debug and print level ...");
            self.debug_level = SPDK_LOG_DEBUG;
            self.print_level = SPDK_LOG_DEBUG;
        }

        unsafe {
            for flag in &self.log_component {
                let cflag = CString::new(flag.as_str()).unwrap();
                if spdk_log_set_flag(cflag.as_ptr()) != 0 {
                    error!("Failed to set SPDK log flag: {:?}", cflag);
                }
            }

            spdk_log_set_level(self.debug_level);
            spdk_log_set_print_level(self.print_level);
            // open our log implementation which is implemented in the wrapper
            spdk_log_open(Some(spdk_rs_log));
            // our callback called defined in rust called by our wrapper
            spdk_rs::logfn = Some(logger::log_impl);
        }
    }

    /// Returns NVMF target's IP address.
    pub(crate) fn get_nvmf_tgt_ip() -> Result<SIpAddr, String> {
        static TGT_IP: OnceCell<SIpAddr> = OnceCell::new();
        TGT_IP
            .get_or_try_init(|| match Self::global_or_default().nvmf_tgt_interface {
                Some(ref iface) => Self::detect_nvmf_tgt_iface_ip(iface),
                None => Self::detect_pod_ip(),
            })
            .cloned()
    }

    /// Get the RDMA state of the Mayastor nvmf target, set only if RDMA has
    /// been requested for it, which says nothing about it being possible, see
    /// [`Self::rdma_enabled`].
    pub fn rdma(&self) -> Option<RdmaState> {
        self.rdma
    }

    /// Check if RDMA needs to be enabled for Mayastor nvmf target: it has been
    /// requested and spdk has been built with rdma support.
    /// Whether this host can actually do rdma is only known once we've tried, see [`Self::rdma_target`].
    pub fn rdma_enabled(&self) -> bool {
        self.rdma.is_some() && Self::rdma_transport_registered()
    }

    /// Check if our nvmf target is listening over rdma, which means spdk found
    /// usable rdma devices and managed to bind them.
    /// We also take this as proof that we can connect to remote targets over rdma.
    /// # NOTE
    /// This isn't strictly true as we may still be able to connect to remote targets even if
    /// the nvmf target isn't listening over rdma, but it's a good enough proxy for now.
    pub fn rdma_target(&self) -> bool {
        self.rdma.is_some_and(|rdma| rdma.target())
    }

    /// Get the state of our nvmf target, to report to the control-plane.
    pub fn nvmf_target_info() -> NvmfTargetInfo {
        let env = Self::global_or_default();
        NvmfTargetInfo {
            interface: env.nvmf_tgt_interface.clone(),
            // The listeners all share the target's address, they only differ
            // in transport and port.
            address: Self::get_nvmf_tgt_ip()
                .map(|ip| ip.to_string())
                .unwrap_or_default(),
            // Tcp is always asked for, rdma only through --enable-rdma, and
            // either is true only once the target has bound it.
            tcp: Some(env.tcp_target),
            rdma: env.rdma.map(|rdma| rdma.target()),
        }
    }

    /// Record which transports our nvmf target is listening over.
    pub(crate) fn set_nvmf_target(&mut self, tcp: bool, rdma: bool) {
        self.tcp_target = tcp;
        if let Some(state) = self.rdma.as_mut() {
            state.target = rdma;
        }
    }

    /// Get the transport capabilities of the node we run on, as detected
    /// during start-up.
    pub fn transport_caps() -> TransportCaps {
        Self::global_or_default().transport_caps.clone()
    }

    /// Detects the node's transport capabilities, the same way the csi node
    /// does so that both report the same thing.
    fn detect_transport_caps() -> TransportCaps {
        let caps = TransportCaps {
            rdma_hca_present: Self::rdma_hca_present(),
            nvme_rdma_module_loaded: std::fs::metadata("/sys/module/nvme_rdma").is_ok(),
        };
        if caps.rdma_hca_present && !caps.nvme_rdma_module_loaded {
            warn!(
                "This node has rdma hardware but the nvme_rdma kernel module is not loaded, \
                so its initiator can't connect over rdma"
            );
        }
        debug!("Node transport capabilities: {caps:?}");
        caps
    }

    /// Checks if rdma hca hardware is present on this node, which is the same
    /// thing `ibv_devinfo -l` reports, only asked straight to libibverbs.
    fn rdma_hca_present() -> bool {
        let mut devices: c_int = 0;
        // Only enumerates the devices, it doesn't open them, so it can't
        // upset the rdma_cm devices spdk opens later on.
        let list = unsafe { ibv_get_device_list(&mut devices) };
        if list.is_null() {
            // Errno says why, but either way we have no hardware to use.
            debug!("Failed to enumerate the rdma devices");
            return false;
        }
        unsafe { ibv_free_device_list(list) };
        devices > 0
    }

    /// Checks with spdk if the nvme(host side) rdma transport is registered,
    /// which is only the case if spdk has been built with rdma support. The
    /// nvme and nvmf rdma transports are built together, so this tells us
    /// about both. The transports register themselves before main() runs, so
    /// this can be called at any point during start-up.
    fn rdma_transport_registered() -> bool {
        unsafe { spdk_nvme_transport_available_by_name(RDMA_TRANSPORT.as_ptr()) }
    }

    /// Detects IP address for NVMF target by the interface specified in CLI
    /// arguments.
    fn detect_nvmf_tgt_iface_ip(iface: &str) -> Result<SIpAddr, String> {
        // In case of matching by name, mac or subnet, the adapter may have multiple ips, and
        // in this case how to prioritize them?
        // For now, we can at least match ipv4 or ipv6 to match the grpc.
        let env = MayastorEnvironment::global_or_default();
        let prefer_ipv4 = Self::prefer_ipv4(env.grpc_endpoint.expect("Should always be set"));
        info!("Detecting IP address (prefer ipv4: {prefer_ipv4}) for NVMF target network interface specified as '{iface}' ...");

        let (cls, name) = match iface.split_once(':') {
            Some(p) => p,
            None => ("name", iface),
        };

        let map_ok = |filter: bool, n: nic::Interface| -> Option<nic::Interface> {
            if filter {
                Some(n)
            } else {
                None
            }
        };

        let pred: Box<dyn FnMut(nic::Interface) -> Option<nic::Interface>> = match cls {
            "name" => Box::new(|n| map_ok(n.name == name, n)),
            "mac" => {
                let mac = Some(name.parse::<nic::MacAddr>()?);
                Box::new(move |n| map_ok(n.mac == mac, n))
            }
            "ip" => {
                let addr = nic::parse_ip(name)?;
                Box::new(move |n| n.matched_ip_kind(addr))
            }
            "subnet" => {
                let (subnet, mask) = nic::parse_ip_subnet(name)?;
                Box::new(move |n| n.matched_subnet_kind(subnet, mask))
            }
            _ => {
                return Err(format!("Invalid NVMF target interface: '{iface}'"));
            }
        };

        let mut nics: Vec<_> = nic::find_all_nics().into_iter().filter_map(pred).collect();
        nics.sort_by(|a, b| a.sort(b, prefer_ipv4));

        let res: nic::Interface = match nics.pop() {
            None => Err(format!("Network interface matching '{iface}' not found")),
            Some(nic) => Ok(nic),
        }?;

        info!("NVMF target network interface '{iface}' matches to {res}");

        match res.ip(prefer_ipv4) {
            Some(ip) => Ok(ip),
            None => Err(format!(
                "Network interface '{}' has no IP address configured",
                res.name
            )),
        }
    }

    fn prefer_ipv4(grpc: std::net::SocketAddr) -> bool {
        match grpc {
            std::net::SocketAddr::V4(_) => true,
            std::net::SocketAddr::V6(socket) if socket.ip().is_unspecified() => true,
            std::net::SocketAddr::V6(_) => false,
        }
    }

    /// Detects pod IP address.
    fn detect_pod_ip() -> Result<SIpAddr, String> {
        match env::var("MY_POD_IP") {
            Ok(val) => {
                info!(
                    "Using 'MY_POD_IP' environment variable for IP address \
                        for NVMF target network interface"
                );
                Ok(parse_grpc_ip(&val)?)
            }
            Err(_) => {
                if Self::prefer_ipv4(Self::global_or_default().grpc_endpoint.unwrap()) {
                    Ok(std::net::Ipv4Addr::LOCALHOST.into())
                } else {
                    Ok(std::net::Ipv6Addr::LOCALHOST.into())
                }
            }
        }
    }

    /// Starts the JSON rpc server which listens only to a local path.
    extern "C" fn start_rpc(rc: i32, arg: *mut c_void) {
        let ctx = unsafe { Box::from_raw(arg as *mut SubsystemCtx) };

        if rc != 0 {
            ctx.sender.send(false).unwrap();
        } else {
            info!("RPC server listening at: {}", ctx.rpc.to_str().unwrap());
            unsafe {
                spdk_rpc_initialize(ctx.rpc.as_ptr() as *mut c_char, std::ptr::null_mut());
                spdk_rpc_set_state(SPDK_RPC_RUNTIME);
            };

            let success = true;

            ctx.sender.send(success).unwrap();
        }
    }

    /// Load the config and apply it before any subsystems have started.
    /// there is currently no run time check that enforces this.
    fn load_yaml_config(&mut self) {
        let cfg = if let Some(yaml) = &self.mayastor_config {
            info!("loading mayastor config YAML file {}", yaml);
            Config::get_or_init(|| {
                if let Ok(cfg) = Config::read(yaml) {
                    cfg
                } else {
                    // if the configuration is invalid exit early
                    panic!("Failed to load the mayastor configuration")
                }
            })
        } else {
            Config::get_or_init(Config::default)
        };
        cfg.apply();
        if let Some(mask) = cfg.eal_opts.reactor_mask.as_ref() {
            self.reactor_mask = mask.clone();
        }
        if cfg.eal_opts.core_list.is_some() {
            if self.cores_from_cpuset {
                panic!(
                    "eal_opts.core_list in the mayastor config conflicts with \
                     --cores-from-cpuset; remove one of them"
                );
            }
            self.core_list = cfg.eal_opts.core_list.clone();
        }
        if let Some(delay) = cfg.eal_opts.developer_delay {
            self.developer_delay = delay;
        }
        if let Some(interface) = &cfg.nvmf_tgt_conf.interface {
            self.nvmf_tgt_interface = Some(interface.clone());
        }
        self.clone().setup_static();
    }

    /// load the pool config file.
    fn load_pool_config(&self) -> Option<PoolConfig> {
        if let Some(file) = &self.pool_config {
            info!("loading pool config file {}", file);
            match PoolConfig::load(file) {
                Ok(config) => {
                    return Some(config);
                }
                Err(error) => {
                    warn!("failed to load pool configuration: {}", error);
                }
            }
        }
        None
    }

    /// You can capture snapshot of the traces using the spdk utils and backtrace config, exampl:
    /// sudo -E ./scripts/bpftrace.sh $(pidof io-engine) scripts/bpf/nvmf.bt
    /// # NOTE
    /// You may have to remove the top trace on scripts/bpf/nvmf.bt : nvmf_tgt_state
    fn init_spdk_tracing(&self) {
        if self.traces.entries == 0 {
            return;
        }

        tracing::info!(traces=?self.traces, "Enabling SPDK Tracing");
        let cshm_name = if self.shm_id >= 0 {
            CString::new(format!("/{}_trace.{}", self.name, self.shm_id).as_str()).unwrap()
        } else {
            CString::new(format!("/{}_trace.pid{}", self.name, std::process::id()).as_str())
                .unwrap()
        };
        unsafe {
            if spdk_trace_init(cshm_name.as_ptr(), self.traces.entries, self.traces.threads) != 0 {
                error!("SPDK tracing init error");
            }
        }
        let tpoint_group_name = CString::new("all").unwrap();
        let tpoint_group_mask =
            unsafe { spdk_trace_create_tpoint_group_mask(tpoint_group_name.as_ptr()) };

        for group_id in 0..spdk_rs::libspdk::SPDK_TRACE_MAX_GROUP_ID {
            if (tpoint_group_mask & (1 << group_id) as u64) > 0 {
                unsafe {
                    spdk_trace_set_tpoints(group_id, u64::MAX);
                }
            }
        }
    }

    /// initialize the core, call this before all else
    pub fn init(mut self) -> Self {
        // setup the logger as soon as possible
        self.init_logger();

        // rdma can't be used at all if spdk hasn't been built with it, no
        // matter what has been requested.
        if self.rdma.is_some() && !Self::rdma_transport_registered() {
            warn!("RDMA was requested but spdk has not been built with rdma support");
        }

        // Detect what the node can do before the eal takes over its memory,
        // as this shells out to ibv_devinfo.
        self.transport_caps = Self::detect_transport_caps();
        self = self.setup_static();

        // Snapshot the process's baseline CPU affinity (the container cgroup
        // cpuset) before any reactor pins itself to a single core. This is the
        // seed used to place off-reactor worker threads; capturing it here,
        // on the still-unpinned main thread, is what keeps those workers off
        // the reactor cores. See spdk_rs::Thread::capture_base_cpuset.
        Mthread::capture_base_cpuset();

        if option_env!("ASAN_ENABLE").unwrap_or_default() == "1" {
            print_asan_env();
        }

        self.load_yaml_config();

        if let Some(ptpl) = &self.ptpl_dir {
            if let Err(error) = std::fs::create_dir_all(ptpl) {
                tracing::error!(%error, "Failed to create ptpl base path directories");
            }
        }

        let pool_config = self.load_pool_config();

        // bootstrap DPDK and its magic
        self.initialize_eal();

        // initialize memory pool for allocating bdev I/O contexts
        bdev_io_ctx_pool_init(self.bdev_io_ctx_pool_size);

        // initialize memory pool for allocating NVMe controller I/O contexts
        nvme_io_ctx_pool_init(self.nvme_ctl_io_ctx_pool_size);

        info!(
            "Total number of cores available: {}",
            Cores::count().into_iter().count()
        );

        // setup our signal handlers
        if !self.skip_sig_handler {
            self.install_signal_handlers();
        }

        if self.enable_io_all_thrd_nexus_channels {
            nexus::ENABLE_IO_ALL_THRD_NX_CHAN.store(true, SeqCst);
        }

        // allocate a Reactor per core
        Reactors::init(self.developer_delay, self.interrupt_mode);

        // launch the remote cores if any. note that during init these have to
        // be running as during setup cross call will take place.
        Cores::count()
            .into_iter()
            .for_each(|c| Reactors::launch_remote(c).unwrap());

        let rpc = CString::new(self.rpc_addr.as_str()).unwrap();

        // wait for all cores to be online, not sure if this is the right way
        // but when using more then 16 cores, I saw some "weirdness"
        // which could be related purely to logging.

        while Reactors::iter()
            .any(|r| r.get_state() == ReactorState::Init && r.core() != Cores::current())
        {
            std::thread::sleep(Duration::from_millis(1));
        }

        info!("All cores locked and loaded!");

        // ensure we are within the context of a spdk thread from here
        Mthread::primary().set_current();

        // To enable SPDK tracing set self.traces.entries (eg. to 32768).
        self.init_spdk_tracing();

        Reactor::block_on(async {
            let (sender, receiver) = oneshot::channel::<bool>();

            unsafe {
                spdk_subsystem_init(
                    Some(Self::start_rpc),
                    Box::into_raw(Box::new(SubsystemCtx { rpc, sender })) as *mut _,
                );
            }

            assert!(receiver.await.unwrap());
        });

        // Tokio's worker threads are started before the reactors exist, so the
        // `unaffinitize()` in their `on_thread_start` hook ran with an empty
        // `Cores` list and an uncaptured base cpuset: it cleared nothing and
        // left them free to run on the reactor cores. Only now, with the
        // reactors pinned and the base cpuset captured, can the off-reactor
        // mask be computed, so apply it once here.
        //
        // This must not be left to the cpuset monitor below: that only runs
        // inside Kubernetes, and only reacts to cpuset *changes*, which on many
        // clusters never happen.
        crate::core::runtime::reapply_workers_unaffinity();

        crate::core::start_affinity_monitor();

        // load any pools that need to be created
        if let Some(config) = pool_config {
            config.import_pools();
        }

        self
    }

    // finalize our environment
    pub fn fini(&self) {
        unsafe {
            spdk_trace_cleanup();
            spdk_thread_lib_fini();
            spdk_env_fini();
            spdk_log_close();
        }
    }

    /// start mayastor and call f when all is setup.
    pub fn start<F>(self, f: F) -> Result<i32>
    where
        F: FnOnce() + 'static,
    {
        type FutureResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;
        let node_name = self.node_name.clone();
        let node_nqn = self.node_nqn.clone();

        let ps_endpoint = self.ps_endpoint.clone();
        let ps_timeout = self.ps_timeout;
        let ps_retries = self.ps_retries;
        let grpc_endpoint = self.grpc_endpoint;
        let grpc_tls = self.grpc_tls.clone();
        let rpc_addr = self.rpc_addr.clone();
        let api_versions = self.api_versions.clone();
        let ms = self.init();

        let rt = Builder::new_current_thread().enable_all().build().unwrap();

        rt.block_on(async {
            // If a persistent store endpoint is given, configure and enable it.
            if let Some(ps_endpoint) = ps_endpoint {
                PersistentStoreBuilder::new()
                    .with_endpoint(&ps_endpoint)
                    .with_timeout(ps_timeout)
                    .with_retries(ps_retries)
                    .connect()
                    .await;
            }

            let master = Reactors::current();
            // Put the master core into interrupt mode too if the
            // feature was enabled. The slave reactors transition via
            // poll_reactor(); master is driven by tokio through the
            // Future impl below, so we have to call it explicitly.
            // No-op if interrupt mode isn't enabled on master.
            // Threads added later are handled via add_incoming.
            master.enter_interrupt_mode();
            master.send_future(async { f() });
            let mut futures: Vec<Pin<Box<dyn future::Future<Output = FutureResult>>>> = Vec::new();
            if let Some(grpc_endpoint) = grpc_endpoint {
                futures.push(Box::pin(grpc::MayastorGrpcServer::run(
                    &node_name,
                    &node_nqn,
                    grpc_endpoint,
                    rpc_addr,
                    api_versions,
                    grpc_tls,
                )));
            }
            futures.push(Box::pin(subsys::Registration::run()));
            futures.push(Box::pin(
                master.map_err(|_| std::io::Error::other("").into()),
            ));
            let _out = future::try_join_all(futures).await;
            info!("reactors stopped");
            ms.fini();
        });

        Ok(*GLOBAL_RC.lock().unwrap())
    }

    /// Create the hostnqn for this io-engine instance.
    pub fn make_hostnqn(&self) -> Option<String> {
        self.node_nqn.clone()
    }

    /// Check if we had to internally aborted.
    pub fn internal_aborted() -> bool {
        SIG_RECEIVED.load(SeqCst) == signal_hook::consts::SIGUSR1
    }
}

fn make_hostnqn(node_name: Option<&String>) -> Option<String> {
    std::env::var("HOSTNQN")
        .ok()
        .or_else(|| node_name.map(|n| format!("{NVME_NQN_PREFIX}:node-name:{n}")))
}

fn print_asan_env() {
    macro_rules! print_compile_var {
        ($name:literal) => {
            let value = option_env!($name).unwrap_or_default();
            info!("    {:25} = {value}", $name);
        };
    }
    fn print_run_var(name: &str) {
        let value = std::env::var(name).unwrap_or_default();
        info!("    {name:25} = {value}");
    }

    warn!("Compiled with Address Sanitizer enabled");
    print_run_var("ASAN_OPTIONS");
    print_compile_var!("ASAN_BUILD_ENV");
    print_compile_var!("RUSTFLAGS");
    print_compile_var!("CARGO_BUILD_RUSTFLAGS");
    print_compile_var!("CARGO_BUILD_TARGET");
    print_compile_var!("CARGO_PROFILE_DEV_PANIC");
    print_run_var("RUST_BACKTRACE");
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The rdma transports must be registered with spdk, otherwise rdma can
    /// never be used, no matter the platform.
    #[test]
    fn rdma_transport_registered() {
        let tcp = CString::new("TCP").unwrap();
        let bogus = CString::new("NOT_A_TRANSPORT").unwrap();

        // sanity check the transport lookup itself.
        assert!(unsafe { spdk_nvme_transport_available_by_name(tcp.as_ptr()) });
        assert!(!unsafe { spdk_nvme_transport_available_by_name(bogus.as_ptr()) });

        assert!(MayastorEnvironment::rdma_transport_registered());
    }
}
