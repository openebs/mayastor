#[macro_use]
extern crate tracing;

use std::{env, path::Path, sync::atomic::Ordering};

use events_api::event::EventAction;

use futures::future::FutureExt;

use io_engine::{
    bdev::{
        nexus::{ENABLE_NEXUS_CHANNEL_DEBUG, ENABLE_NEXUS_RESET, ENABLE_PARTIAL_REBUILD},
        util::uring,
    },
    core::{
        device_monitor_loop,
        diagnostics::process_diagnostics_cli,
        lock::{ProtectedSubsystems, ResourceLockManager, ResourceLockManagerConfig},
        reactor_monitor_loop, runtime, MayastorCliArgs, MayastorEnvironment, Mthread, Reactors,
    },
    eventing::Event,
    grpc, logger,
    persistent_store::PersistentStoreBuilder,
    pool_backend,
    prctl::Prctl,
    subsys::Registration,
};
use version_info::fmt_package_info;

const PAGES_NEEDED: u32 = 1024;

macro_rules! print_feature {
    ($txt:literal, $feat:tt) => {{
        info!(
            "{txt} feature ('{feat}') is {s}",
            txt = $txt,
            feat = $feat,
            s = if cfg!(feature = $feat) {
                "enabled"
            } else {
                "disabled"
            }
        );
    }};
}

io_engine::CPS_INIT!();
fn start_tokio_runtime(args: &MayastorCliArgs) -> Result<(), Box<dyn std::error::Error>> {
    let grpc_socket_addr = args.grpc_endpoint();
    let registration_addr = args.registration_endpoint.clone();
    let rpc_address = args.rpc_address.clone();
    let api_versions = args.api_versions.clone();
    let node_name = grpc::node_name(&args.node_name);
    let node_nqn = args.make_hostnqn();
    let grpc_tls = args.grpc_tls()?;
    let hb_interval = args.hb_interval.map(Into::into);
    let hb_initial_interval = args.hb_initial_interval.map(Into::into);
    let hb_timeout = args.hb_timeout.map(Into::into);

    let ps_endpoint = args.ps_endpoint.clone();
    let ps_timeout = args.ps_timeout;
    let ps_retries = args.ps_retries;

    let reactor_freeze_detection = args.reactor_freeze_detection;
    let reactor_freeze_timeout = args.reactor_freeze_timeout;
    let handle_rescan_period = args.pool.handle_rescan_period;

    // Enable partial rebuild.
    if let Ok(v) = std::env::var("NEXUS_PARTIAL_REBUILD") {
        ENABLE_PARTIAL_REBUILD.store(v == "1", Ordering::SeqCst);
    }

    if !ENABLE_PARTIAL_REBUILD.load(Ordering::SeqCst) {
        warn!("Partial rebuild is disabled");
    }

    // Enable nexus reset.
    if let Ok(v) = std::env::var("NEXUS_RESET") {
        ENABLE_NEXUS_RESET.store(v == "1", Ordering::SeqCst);
    }

    if !ENABLE_NEXUS_RESET.load(Ordering::SeqCst) {
        warn!("Nexus reset is disabled");
    }
    if args.lvm {
        env::set_var("ENABLE_LVM", "true");
        if env::var("LVM_SUPPRESS_FD_WARNINGS").is_err() {
            env::set_var("LVM_SUPPRESS_FD_WARNINGS", "1");
        }
        warn!("Experimental LVM pool backend is enabled");
    }
    if args.snap_rebuild {
        env::set_var("ENABLE_SNAPSHOT_REBUILD", "true");
        warn!("Experimental Snapshot Rebuild is enabled");
    }

    if args.enable_nexus_channel_debug {
        ENABLE_NEXUS_CHANNEL_DEBUG.store(true, Ordering::SeqCst);
        warn!("Nexus channel debug is enabled");
    }

    if args.rdma {
        env::set_var("ENABLE_RDMA", "true");
        // The nvmf target has been brought up by now, so rather than the
        // request we can report what came of it.
        let rdma_target = MayastorEnvironment::global().rdma_target();
        if rdma_target {
            warn!("RDMA is enabled for the Mayastor NVMEoF target");
        } else {
            warn!(
                "RDMA was requested but is not available, \
                the Mayastor NVMEoF target will only use tcp"
            );
        }
    }

    unsafe {
        spdk_rs::libspdk::spdk_blob_enable_cluster_unmap(args.bs_cluster_unmap);
    }

    if args.bs_cluster_unmap {
        warn!("Blob store cluster release on UNMAP is enabled");
    } else {
        debug!("Blob store cluster release on UNMAP is disabled");
    }

    print_feature!("Async QPair connection", "spdk-async-qpair-connect");
    print_feature!("Fault injection", "fault-injection");

    // Initialize Lock manager.
    let cfg = ResourceLockManagerConfig::default()
        .with_subsystem(ProtectedSubsystems::POOL, 32)
        .with_subsystem(ProtectedSubsystems::NEXUS, 512)
        .with_subsystem(ProtectedSubsystems::REPLICA, 1024);
    ResourceLockManager::initialize(cfg);

    Mthread::spawn_unaffinitized(move || {
        runtime::block_on(async move {
            let mut futures = Vec::new();

            if let Some(endpoint) = &ps_endpoint {
                PersistentStoreBuilder::new()
                    .with_endpoint(endpoint)
                    .with_timeout(ps_timeout)
                    .with_retries(ps_retries)
                    .connect()
                    .await;
            }

            runtime::spawn(device_monitor_loop());

            // Launch reactor health monitor if diagnostics is enabled.
            if reactor_freeze_detection {
                runtime::spawn(reactor_monitor_loop(reactor_freeze_timeout));
            }

            match handle_rescan_period {
                Some(period) => runtime::spawn(pool_backend::pool_rescanner(period)),
                None => tracing::warn!("Pool handle rescanner is disabled"),
            }

            futures.push(
                grpc::MayastorGrpcServer::run(
                    &node_name,
                    &node_nqn,
                    grpc_socket_addr,
                    rpc_address,
                    api_versions.clone(),
                    grpc_tls.clone(),
                )
                .boxed(),
            );

            if let Some(registration_addr) = registration_addr {
                if let Err(error) = Registration::init(
                    &node_name,
                    &node_nqn,
                    // todo: handle scope ids?
                    &grpc_socket_addr.to_string(),
                    registration_addr,
                    api_versions,
                    grpc_tls,
                    hb_interval,
                    hb_initial_interval,
                    hb_timeout,
                ) {
                    error!("Failed to initialise the registration client: {error}");
                    signal_hook::low_level::raise(signal_hook::consts::SIGUSR1)
                        .expect("failed to raise internal error");
                    return;
                }
                futures.push(Registration::run().boxed());
            }

            if let Err(error) = futures::future::try_join_all(futures).await {
                error!(error, "tokio runtime exited unexpectedly");
                // todo: force process abort?
                signal_hook::low_level::raise(signal_hook::consts::SIGUSR1)
                    .expect("failed to raise internal error");
            };
        });
    });

    Ok(())
}

fn hugepage_get_nr(hugepage_path: &Path) -> (u32, u32) {
    let nr_pages = match sysfs::parse_value(hugepage_path, "nr_hugepages") {
        Ok(nr_pages) => nr_pages,
        Err(error) => {
            warn!(
                %error,
                "Failed to read the number of pages at {}",
                hugepage_path.display()
            );
            // NOTE: We check for 1g pages but the directory for 1g pages won't
            // exist if they are not enabled. Effectively this means
            // that zero 1g hugepages are available, so it
            // seems sensible to fall back to 0 if reads fail. See discussion
            // here: https://github.com/openebs/mayastor/issues/1273.
            0
        }
    };

    let free_pages = match sysfs::parse_value(hugepage_path, "free_hugepages") {
        Ok(free_pages) => free_pages,
        Err(error) => {
            warn!(
                %error,
                "Failed to read the number of free pages at {}",
                hugepage_path.display()
            );
            0
        }
    };

    (nr_pages, free_pages)
}

fn hugepage_check() {
    let (nr_pages, free_pages) =
        hugepage_get_nr(Path::new("/sys/kernel/mm/hugepages/hugepages-2048kB"));
    let (nr_1g_pages, free_1g_pages) =
        hugepage_get_nr(Path::new("/sys/kernel/mm/hugepages/hugepages-1048576kB"));

    if nr_pages + nr_1g_pages * 512 < PAGES_NEEDED {
        error!(
            ?PAGES_NEEDED,
            ?nr_pages,
            ?nr_1g_pages,
            "insufficient pages available"
        );
        if !cfg!(debug_assertions) {
            std::process::exit(1)
        }
    }

    if free_pages + free_1g_pages * 512 < PAGES_NEEDED {
        error!(
            ?PAGES_NEEDED,
            ?free_pages,
            ?free_1g_pages,
            "insufficient free pages available"
        );
        if !cfg!(debug_assertions) {
            std::process::exit(1)
        }
    }

    info!("free_pages 2MB: {} nr_pages 2MB: {}", free_pages, nr_pages);
    info!(
        "free_pages 1GB: {} nr_pages 1GB: {}",
        free_1g_pages, nr_1g_pages
    );
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: MayastorCliArgs = clap::Parser::parse();

    // Our TLS stacks must be on the FIPS validated crypto before anything
    // gets a chance to build a config, which includes the logger below once
    // it starts publishing events.
    fips::init_if(args.fips)?;

    let log_format = args.log_format.unwrap_or_default();

    // setup our logger first if -L is passed, raise the log level
    // automatically. trace maps to debug at FFI level. If RUST_LOG is
    // passed, we will use it regardless.
    if !args.log_components.is_empty() {
        logger::init_ex(
            "TRACE",
            log_format,
            args.events_url.clone(),
            args.events_replicas,
            args.log_span_events,
        );
    } else {
        logger::init_ex(
            "INFO",
            log_format,
            args.events_url.clone(),
            args.events_replicas,
            args.log_span_events,
        );
    }

    info!("{}", fmt_package_info!());

    let fips_schemes = fips::supported_signature_schemes();
    if fips::enabled() {
        info!(
            schemes = ?fips_schemes,
            "FIPS mode is enabled: the linked crypto module is FIPS validated"
        );
    } else {
        info!(
            schemes = ?fips_schemes,
            "FIPS mode is disabled: the linked crypto module is not FIPS validated"
        );
    }

    if let Err(error) = Prctl::set_io_flusher() {
        error!(%error, "Failed to set PR_SET_IO_FLUSHER (CAP_SYS_RESOURCE is required)");
    } else {
        info!("PR_SET_IO_FLUSHER is configured");
    }

    #[cfg(debug_assertions)]
    let enable_coredump = Some(args.enable_coredump.unwrap_or(None));
    #[cfg(not(debug_assertions))]
    let enable_coredump = args.enable_coredump;
    if let Some(limit) = enable_coredump {
        let limit = limit.unwrap_or(io_engine::coredump::DEFAULT_CORE_LIMIT);
        if let Err(error) = io_engine::coredump::enable(limit) {
            error!(limit, ?error, "Failed to set coredump");
        } else {
            info!(limit, "Configured coredump");
        }
    }

    // Handle diagnostics-related commands before initializing the agent.
    // Once diagnostics command is executed (regardless of status), exit the
    // agent.
    if let Some(res) = process_diagnostics_cli(&args) {
        return res;
    }

    hugepage_check();

    let nvme_core_path = Path::new("/sys/module/nvme_core/parameters");
    let nvme_mp: String = match sysfs::parse_value::<String>(nvme_core_path, "multipath") {
        Ok(s) => match s.as_str() {
            "Y" => "yes".to_string(),
            "N" => "disabled".to_string(),
            u => format!("unknown value {u}"),
        },
        Err(e) => {
            if e.kind() == std::io::ErrorKind::NotFound {
                if nvme_core_path.exists() {
                    "not built".to_string()
                } else {
                    "nvme not loaded".to_string()
                }
            } else {
                format!("unknown error: {e}")
            }
        }
    };

    info!(
        "kernel io_uring support: {}",
        if uring::kernel_support() { "yes" } else { "no" }
    );
    info!("kernel nvme initiator multipath support: {}", nvme_mp);

    let ms = MayastorEnvironment::new(args.clone()).init();
    start_tokio_runtime(&args)?;

    Reactors::current().init_running();
    Reactors::current().poll_reactor();

    ms.fini();
    ms.event(EventAction::Start).generate();

    if MayastorEnvironment::internal_aborted() {
        tracing::error!("Exitting with error due to an internal abort request");
        std::process::exit(1);
    }

    Ok(())
}
