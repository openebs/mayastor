//!
//! core contains the primary abstractions around the SPDK primitives.
use std::{
    fmt::{Debug, Formatter},
    sync::atomic::AtomicUsize,
};

use nix::errno::Errno;
use snafu::Snafu;

pub use bdev::{is_shared, Bdev, BdevErrorStats, BdevIter, BdevStater, BdevStats, UntypedBdev};
pub use block_device::{
    BlockDevice, BlockDeviceDescriptor, BlockDeviceHandle, BlockDeviceIoStats, DeviceIoController,
    DeviceTimeoutAction, IoCompletionCallback, IoCompletionCallbackArg, LbaRangeController,
    OpCompletionCallback, OpCompletionCallbackArg, ReadOptions,
};
pub use cpu_cores::{Core, Cores};
pub use descriptor::{DescriptorGuard, UntypedDescriptorGuard};
pub use device_events::{
    DeviceEventDispatcher, DeviceEventListener, DeviceEventSink, DeviceEventType,
};
pub use device_monitor::{device_cmd_queue, device_monitor_loop, DeviceCommand};
pub use env::{
    mayastor_env_stop, MayastorCliArgs, MayastorEnvironment, NvmeCliArgs, PoolCliArgs, RdmaState,
    GLOBAL_RC, SIG_RECEIVED,
};
pub use handle::{BdevHandle, UntypedBdevHandle};
pub use io_device::IoDevice;
pub use logical_volume::LogicalVolume;
pub use nic::SIpAddr;
pub use reactor::{reactor_monitor_loop, Reactor, ReactorState, Reactors, REACTOR_LIST};
pub use smart::{
    AtaSmart, DeviceIdentity, NvmeErrorLogEntry, NvmeSmart, SmartAttribute, SmartData,
    SmartProtocol,
};

pub use lock::{
    ProtectedSubsystems, ResourceLockGuard, ResourceLockManager, ResourceLockManagerConfig,
    ResourceSubsystem,
};

pub use runtime::spawn;
pub(crate) use segment_map::SegmentMap;
pub use share::{
    NvmfShareProps, Protocol, PtplProps, Share, ShareProps, UnshareProps, UpdateProps,
};
pub use spdk_rs::{cpu_cores, IoStatus, IoType, NvmeStatus};
pub use thread::Mthread;

use crate::subsys::NvmfError;
pub use snapshot::{
    CloneParams, CloneXattrs, ISnapshotDescriptor, LvolSnapshotOps, PropXattrs, SnapshotDescriptor,
    SnapshotParams, SnapshotXattrs,
};

use spdk_rs::libspdk::SPDK_NVME_SC_CAPACITY_EXCEEDED;

mod affinity;
mod bdev;
mod block_device;
mod descriptor;
mod device_events;
mod device_monitor;
pub mod diagnostics;
mod env;
pub mod fault_injection;
pub mod gpt;
mod handle;
mod io_device;
pub mod io_driver;
pub mod lock;
pub mod logical_volume;
pub mod mempool;
mod nic;
mod reactor;
pub mod runtime;
pub mod segment_map;
mod share;
pub(crate) mod smart;
pub mod snapshot;
pub(crate) mod thread;
pub(crate) mod wiper;
mod work_queue;

pub use affinity::start_monitor as start_affinity_monitor;

/// Obtain the full error chain
pub trait VerboseError {
    fn verbose(&self) -> String;
}

impl<T> VerboseError for T
where
    T: std::error::Error,
{
    /// loops through the error chain and formats into a single string
    /// containing all the lower level errors
    fn verbose(&self) -> String {
        let mut msg = format!("{self}");
        let mut opt_source = self.source();
        while let Some(source) = opt_source {
            msg = format!("{msg}: {source}");
            opt_source = source.source();
        }
        msg
    }
}

#[derive(Debug, Snafu, Clone)]
#[snafu(visibility(pub(crate)), context(suffix(false)))]
pub enum CoreError {
    #[snafu(display("bdev {name} not found"))]
    BdevNotFound { name: String },
    #[snafu(display("failed to open bdev: {source}"))]
    OpenBdev { source: Errno },
    #[snafu(display("bdev {name} not found"))]
    InvalidDescriptor { name: String },
    #[snafu(display("failed to get IO channel for {name}"))]
    GetIoChannel { name: String },
    #[snafu(display("invalid offset {offset}"))]
    InvalidOffset { offset: u64 },
    #[snafu(display("Failed to dispatch write at offset {offset} length {len}: {source}"))]
    WriteDispatch {
        source: Errno,
        offset: u64,
        len: u64,
    },
    #[snafu(display("Failed to dispatch compare at offset {offset} length {len}: {source}"))]
    CompareDispatch {
        source: Errno,
        offset: u64,
        len: u64,
    },
    #[snafu(display("Failed to dispatch read at offset {offset} length {len}: {source}"))]
    ReadDispatch {
        source: Errno,
        offset: u64,
        len: u64,
    },
    #[snafu(display("Failed to dispatch reset: {source}"))]
    ResetDispatch { source: Errno },
    #[snafu(display("Failed to dispatch flush: {source}"))]
    FlushDispatch { source: Errno },
    #[snafu(display("Failed to dispatch NVMe Admin command {opcode:x}h: {source}"))]
    NvmeAdminDispatch { source: Errno, opcode: u16 },
    #[snafu(display("Failed to dispatch unmap at offset {offset} length {len}"))]
    UnmapDispatch {
        source: Errno,
        offset: u64,
        len: u64,
    },
    #[snafu(display("Failed to dispatch write-zeroes at offset {offset} length {len}"))]
    WriteZeroesDispatch {
        source: Errno,
        offset: u64,
        len: u64,
    },
    #[snafu(display("Failed to dispatch NVMe IO passthru command {opcode:x}h: {source}"))]
    NvmeIoPassthruDispatch { source: Errno, opcode: u16 },
    #[snafu(display("Write failed at offset {offset} length {len} with status {status:?}",))]
    WriteFailed {
        status: IoCompletionStatus,
        offset: u64,
        len: u64,
    },
    #[snafu(display("Read failed at offset {offset} length {len} with status {status:?}",))]
    ReadFailed {
        status: IoCompletionStatus,
        offset: u64,
        len: u64,
    },
    #[snafu(display("Compare failed at offset {offset} length {len} with status {status:?}",))]
    CompareFailed {
        status: IoCompletionStatus,
        offset: u64,
        len: u64,
    },
    #[snafu(display("attempt to read unallocated block failed at offset {offset} length {len}",))]
    ReadingUnallocatedBlock { offset: u64, len: u64 },
    #[snafu(display("reset failed"))]
    ResetFailed {},
    #[snafu(display("write zeroes failed at offset {offset} length {len}"))]
    WriteZeroesFailed { offset: u64, len: u64 },
    #[snafu(display("NVMe Admin command {opcode:x}h failed: {source}"))]
    NvmeAdminFailed { source: Errno, opcode: u16 },
    #[snafu(display("NVMe IO Passthru command {opcode:x}h failed"))]
    NvmeIoPassthruFailed { opcode: u16 },
    #[snafu(display("failed to share: {source}"))]
    ShareNvmf { source: NvmfError },
    #[snafu(display("failed to unshare: {source}"))]
    UnshareNvmf { source: NvmfError },
    #[snafu(display("the operation is invalid for this bdev: {source}"))]
    NotSupported { source: Errno },
    #[snafu(display("failed to read device health via smartctl: {reason}"))]
    SmartctlFailed { reason: String, source: Errno },
    #[snafu(display("device '{path}' not found, it may have been removed"))]
    SmartDeviceNotFound { path: String },
    #[snafu(display("SMART is not supported for this device type ({device})"))]
    SmartNotSupported { device: String },
    #[snafu(display("failed to configure reactor: {source}"))]
    ReactorConfigureFailed { source: Errno },
    #[snafu(display("Failed to allocate DMA buffer of {size} bytes"))]
    DmaAllocationFailed { size: u64 },
    #[snafu(display("failed to get I/O satistics for device: {source}"))]
    DeviceStatisticsFailed { source: Errno },
    #[snafu(display("no devices available for I/O"))]
    NoDevicesAvailable {},
    #[snafu(display("invalid NVMe device hanele: {msg}"))]
    InvalidNvmeDeviceHandle { msg: String },
    #[snafu(display("failed to flush {name}: {source}"))]
    DeviceFlush { source: Errno, name: String },
    #[snafu(display("NVMe persistence through power-loss failure: {reason}"))]
    Ptpl { reason: String },
    #[snafu(display("failed to create device snapshot: {reason}"))]
    SnapshotCreate { reason: String, source: Errno },
    #[snafu(display("failed to wipe the device: {source}"))]
    WipeFailed { source: wiper::Error },
    #[snafu(display("failed to init crypto module: {reason}"))]
    InitCryptoModule { reason: String },
}

/// Represent error as Errno value.
pub trait ToErrno {
    fn to_errno(&self) -> Errno;
}

/// Map CoreError to errno code.
impl ToErrno for CoreError {
    fn to_errno(&self) -> Errno {
        match self {
            Self::BdevNotFound { .. } => Errno::ENODEV,
            Self::OpenBdev { source } => *source,
            Self::InvalidDescriptor { .. } => Errno::ENODEV,
            Self::GetIoChannel { .. } => Errno::ENXIO,
            Self::InvalidOffset { .. } => Errno::EINVAL,
            Self::WriteDispatch { source, .. } => *source,
            Self::ReadDispatch { source, .. } => *source,
            Self::CompareDispatch { source, .. } => *source,
            Self::ResetDispatch { source, .. } => *source,
            Self::FlushDispatch { source, .. } => *source,
            Self::NvmeAdminDispatch { source, .. } => *source,
            Self::UnmapDispatch { source, .. } => *source,
            Self::WriteZeroesDispatch { source, .. } => *source,
            Self::NvmeIoPassthruDispatch { source, .. } => *source,
            Self::WriteFailed { .. }
            | Self::ReadFailed { .. }
            | Self::CompareFailed { .. }
            | Self::ReadingUnallocatedBlock { .. }
            | Self::ResetFailed { .. }
            | Self::WriteZeroesFailed { .. }
            | Self::NvmeIoPassthruFailed { .. }
            | Self::UnshareNvmf { .. } => Errno::EIO,
            Self::ShareNvmf { source } => source.to_errno(),
            Self::NvmeAdminFailed { source, .. } => *source,
            Self::NotSupported { source, .. } => *source,
            Self::SmartctlFailed { source, .. } => *source,
            Self::SmartDeviceNotFound { .. } => Errno::ENODEV,
            Self::SmartNotSupported { .. } => Errno::ENOTSUP,
            Self::ReactorConfigureFailed { source, .. } => *source,
            Self::DmaAllocationFailed { .. } => Errno::ENOMEM,
            Self::DeviceStatisticsFailed { source, .. } => *source,
            Self::NoDevicesAvailable { .. } => Errno::ENODEV,
            Self::InvalidNvmeDeviceHandle { .. } => Errno::EINVAL,
            Self::DeviceFlush { source, .. } => *source,
            Self::Ptpl { .. } => Errno::EIO,
            Self::SnapshotCreate { source, .. } => *source,
            Self::WipeFailed { .. } => Errno::EIO,
            Self::InitCryptoModule { .. } => Errno::EINVAL,
        }
    }
}

/// Logical volume layer failure.
#[derive(Debug, Copy, Clone, Eq, PartialOrd, PartialEq)]
#[repr(C)]
pub enum LvolFailure {
    NoSpace,
}

/// I/O submission failure.
#[derive(Debug, Copy, Clone, Eq, PartialOrd, PartialEq)]
pub enum IoSubmissionFailure {
    Read,
    Write,
}

// Generic I/O completion status for block devices, which supports per-protocol
// error domains.
#[derive(Copy, Clone, Eq, PartialOrd, PartialEq)]
#[repr(C)]
pub enum IoCompletionStatus {
    Success,
    NvmeError(NvmeStatus),
    LvolError(LvolFailure),
    IoSubmissionError(IoSubmissionFailure),
    AdminCommandError,
}

impl Debug for IoCompletionStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            IoCompletionStatus::Success => write!(f, "Success"),
            IoCompletionStatus::NvmeError(s) => write!(f, "NvmeError/{s:?}"),
            IoCompletionStatus::LvolError(s) => write!(f, "LvolError/{s:?}"),
            IoCompletionStatus::IoSubmissionError(s) => {
                write!(f, "IoSubmissionError/{s:?}")
            }
            IoCompletionStatus::AdminCommandError => {
                write!(f, "AdminCommandError")
            }
        }
    }
}

impl From<NvmeStatus> for IoCompletionStatus {
    fn from(s: NvmeStatus) -> Self {
        match s {
            NvmeStatus::NO_SPACE | NvmeStatus::Generic(SPDK_NVME_SC_CAPACITY_EXCEEDED) => {
                Self::LvolError(LvolFailure::NoSpace)
            }
            _ => Self::NvmeError(s),
        }
    }
}

// TODO move this elsewhere ASAP
pub static PAUSING: AtomicUsize = AtomicUsize::new(0);
pub static PAUSED: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Clone)]
pub struct MayastorFeatures {
    /// When set to true, support for ANA is enabled.
    pub asymmetric_namespace_access: bool,
    /// When set to true, support for lvm pools and volumes is enabled.
    pub logical_volume_manager: bool,
    /// When set to true, support for snapshot rebuild is enabled.
    pub snapshot_rebuild: bool,
    /// When set to true, this io-engine can use the RDMA transport, which
    /// says nothing about rdma being usable on this host, see
    /// [`NvmfTargetInfo`].
    pub rdma_capable_io_engine: bool,
    /// When set to true, this io-engine runs in FIPS mode.
    pub fips: bool,
    /// Diskpool encryption capability. Never set when running in FIPS mode,
    /// as the crypto module we use is not FIPS validated.
    pub diskpool_encryption: bool,
    /// Nexus label versioning capability.
    pub nexus_label_version: u32,
    /// When set to true, the gRPC server serves TLS connections and the
    /// control-plane should connect to it over TLS.
    pub grpc_tls: bool,
}

impl MayastorFeatures {
    /// Check if LVM feature is enabled.
    pub fn lvm(&self) -> bool {
        self.logical_volume_manager
    }

    /// Get this io-engine's rdma capability.
    pub fn rdma_capable_io_engine(&self) -> bool {
        self.rdma_capable_io_engine
    }

    /// Check if this io-engine runs in FIPS mode.
    pub fn fips(&self) -> bool {
        self.fips
    }

    /// Check if diskpool encryption is supported.
    pub fn diskpool_encryption(&self) -> bool {
        self.diskpool_encryption
    }

    /// Get nexus label versioning feature state.
    pub fn nexus_label_version(&self) -> u32 {
        self.nexus_label_version
    }

    /// Check if the gRPC server serves TLS connections.
    pub fn grpc_tls(&self) -> bool {
        self.grpc_tls
    }
}

/// The transport capabilities of the node we run on, to expose to the
/// control-plane. Computed the same way as the csi node does, so that both
/// report the same thing.
#[derive(Debug, Default, Clone)]
pub struct TransportCaps {
    /// RDMA HCA hardware is present on this node.
    pub rdma_hca_present: bool,
    /// The nvme_rdma kernel module is loaded on this node. We don't use it
    /// ourselves, as we do rdma from userspace, but the node's initiator
    /// needs it to connect over rdma.
    pub nvme_rdma_module_loaded: bool,
}

/// The state of our nvmf target, to expose to the control-plane. Unlike the
/// features, this is not what we're capable of but what we ended up with.
#[derive(Debug, Default, Clone)]
pub struct NvmfTargetInfo {
    /// The network interface the target listens on, if one was specified.
    pub interface: Option<String>,
    /// The address the target listens on.
    pub address: String,
    /// Whether the target is listening over tcp, unset if it wasn't asked to.
    pub tcp: Option<bool>,
    /// Whether the target is listening over rdma, which is what makes rdma
    /// usable, unset if it wasn't asked to.
    pub rdma: Option<bool>,
}

/// Bugfix information to expose to the control-plane.
#[derive(Debug, Clone)]
pub(crate) struct MayastorBugFixes {
    /// Nexus Rebuild rebuilds all the clusters allocated to the replica and
    /// its ancestors.
    pub nexus_rebuild_replica_ancestry: bool,
}
impl MayastorBugFixes {
    /// Get all the bug fixes.
    pub fn get() -> Self {
        Self {
            nexus_rebuild_replica_ancestry: true,
        }
    }
}
