//! The facts of the host that the placement uses. On Linux, [`linux`] reads them. macOS gives no
//! CPU set, no topology of its CPUs, and no CPU binding, and on Windows the runtime reads none of
//! them. So there each fact other than the online CPUs stays unknown, and each placement that binds
//! falls back.
//!
//! A fact that the host does not give stays unknown, and the report says so: an unknown fact is
//! not the same as no limit.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::AllocError;

use super::placement::CpuSet;
#[cfg(any(target_os = "macos", target_os = "windows"))]
use super::placement::{MAX_CPUS, Placement};
use crate::memory::push;

#[cfg(linux_kernel)]
mod linux;

#[cfg(linux_kernel)]
pub(super) use linux::{discover, limits};

/// The CPU limit of the cgroup of the process (`cpu.max` of cgroup v2), the smallest on its path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Quota {
    /// No level of the path limits the CPU time.
    None,
    /// The process can use this many thousandths of a CPU in each period.
    Millis(u64),
    /// The host gave no cgroup v2 limit to read.
    Unknown,
}

/// What this process can use. macOS and Windows give none of it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Limits {
    /// The physical memory, in bytes.
    pub(super) machine: Option<u64>,
    /// The smallest memory limit of the control groups of the process, below the physical memory.
    pub(super) group: Option<u64>,
    pub(super) quota: Quota,
}

/// The facts of a host, from [`Host::read`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Host {
    pub(super) online: Option<CpuSet>,
    pub(super) allowed: Option<CpuSet>,
    pub(super) isolated: Option<CpuSet>,
    /// For each CPU index: the first CPU of its physical core.
    pub(super) core: Box<[Option<u32>]>,
    /// For each CPU index: the first CPU of the CPUs that share its last-level cache.
    pub(super) domain: Box<[Option<u32>]>,
    /// For each CPU index: its NUMA node.
    pub(super) node: Box<[Option<u32>]>,
    pub(super) quota: Quota,
    pub(super) network_interrupts: Option<CpuSet>,
}

impl Host {
    /// Reads each fact of this host, for example to select a [`Placement`](super::Placement). A start
    /// reads only the facts that its placement uses.
    ///
    /// # Errors
    ///
    /// `AllocError` when the allocator refuses the memory of the facts.
    pub fn read() -> Result<Self, AllocError> {
        Ok(Self {
            quota: limits(1)?.quota,
            ..discover(None)?
        })
    }

    /// The CPUs that are online, or `None` if the host did not say.
    #[must_use]
    pub const fn online(&self) -> Option<&CpuSet> {
        self.online.as_ref()
    }

    /// The CPU set of the process, which each worker starts with, or `None` if the system did not
    /// give it.
    #[must_use]
    pub const fn allowed(&self) -> Option<&CpuSet> {
        self.allowed.as_ref()
    }

    /// The CPUs that the kernel isolates from its scheduler (`isolcpus`), or `None` if the host did
    /// not say.
    #[must_use]
    pub const fn isolated(&self) -> Option<&CpuSet> {
        self.isolated.as_ref()
    }

    /// The physical cores of the CPU set of the process, or `None` if a CPU has no core fact. More
    /// CPUs than cores means SMT.
    #[must_use]
    pub fn cores(&self) -> Option<u32> {
        let allowed = self.allowed.as_ref()?;
        distinct(allowed, &self.core)
    }

    /// The last-level cache domains of the CPU set of the process, or `None` if a CPU has no cache
    /// fact.
    #[must_use]
    pub fn domains(&self) -> Option<u32> {
        let allowed = self.allowed.as_ref()?;
        distinct(allowed, &self.domain)
    }

    /// The NUMA nodes of the CPU set of the process, or `None` if a CPU has no node fact.
    #[must_use]
    pub fn nodes(&self) -> Option<u32> {
        let allowed = self.allowed.as_ref()?;
        distinct(allowed, &self.node)
    }

    /// The CPU limit of the cgroup of the process.
    #[must_use]
    pub const fn quota(&self) -> Quota {
        self.quota
    }

    /// The CPUs where an interrupt of a network device fires: the effective affinity
    /// (`/proc/irq/<n>/effective_affinity_list`) of each interrupt of the PCI device of each network
    /// interface, its MSI and MSI-X interrupts, or with none, its line interrupt.
    /// [`Placement::Dedicated`] takes these CPUs last. `None` if the host showed no such interrupt,
    /// for example in a container with its own network namespace.
    ///
    /// [`Placement::Dedicated`]: super::Placement::Dedicated
    #[must_use]
    pub const fn network_interrupts(&self) -> Option<&CpuSet> {
        self.network_interrupts.as_ref()
    }

    /// Whether the facts show a CPU set that the process owns: the operator gave the process fewer
    /// CPUs than are online, and no cgroup limits its CPU time. A Kubernetes pod with exclusive
    /// CPUs, or a service under `taskset`, shows this. [`Placement::Dedicated`] then pins one
    /// worker to each CPU of the set. Several processes that share one restricted set also show
    /// it, and only the operator can tell them apart.
    ///
    /// [`Placement::Dedicated`]: super::Placement::Dedicated
    #[must_use]
    pub fn shows_dedication(&self) -> bool {
        matches!((&self.allowed, &self.online), (Some(allowed), Some(online)) if allowed != online)
            && self.quota == Quota::None
    }

    /// The CPUs of the physical core of `cpu`, if the host gave its core.
    pub(super) fn core_of(&self, cpu: u32) -> Option<CpuSet> {
        let label = self.core.get(cpu as usize).copied().flatten()?;
        Some(labelled(&self.core, label))
    }

    /// The cache domains of the CPUs of `allowed`, each with its label and its CPUs of `allowed`.
    /// With no cache fact for a CPU, the NUMA nodes are the domains. With no node fact either, it
    /// is empty.
    pub(super) fn domains_of(&self, allowed: &CpuSet) -> Result<Vec<(u32, CpuSet)>, AllocError> {
        let labels = if covers(allowed, &self.domain) {
            &self.domain
        } else if covers(allowed, &self.node) {
            &self.node
        } else {
            return Ok(Vec::new());
        };
        let mut domains: Vec<(u32, CpuSet)> = Vec::new();
        for cpu in allowed.iter() {
            let Some(label) = labels.get(cpu as usize).copied().flatten() else {
                continue;
            };
            match domains.iter_mut().find(|(id, _)| *id == label) {
                Some((_, set)) => {
                    set.insert(cpu);
                }
                None => {
                    let mut set = CpuSet::new();
                    set.insert(cpu);
                    push(&mut domains, (label, set))?;
                }
            }
        }
        Ok(domains)
    }

    /// The physical cores of the CPUs of `set`. A CPU with no core fact counts as one core.
    pub(super) fn cores_in(&self, set: &CpuSet) -> u32 {
        let mut cores = CpuSet::new();
        for cpu in set.iter() {
            // A labelled core has its first CPU as its label, so no other CPU has that number.
            cores.insert(self.core.get(cpu as usize).copied().flatten().unwrap_or(cpu));
        }
        cores.len()
    }

    /// The NUMA node of each CPU of `set`, if they share one.
    pub(super) fn node_of(&self, set: &CpuSet) -> Option<u32> {
        let mut nodes = set.iter().map(|cpu| self.node.get(cpu as usize).copied().flatten());
        let first = nodes.next()??;
        nodes.all(|node| node == Some(first)).then_some(first)
    }
}

/// The distinct labels of the CPUs of `set`, or `None` if a CPU has no label.
fn distinct(set: &CpuSet, labels: &[Option<u32>]) -> Option<u32> {
    let mut seen = CpuSet::new();
    for cpu in set.iter() {
        seen.insert(labels.get(cpu as usize).copied().flatten()?);
    }
    Some(seen.len())
}

/// Whether each CPU of `set` has a label.
fn covers(set: &CpuSet, labels: &[Option<u32>]) -> bool {
    set.iter()
        .all(|cpu| labels.get(cpu as usize).copied().flatten().is_some())
}

/// The CPUs with `label`.
fn labelled(labels: &[Option<u32>], label: u32) -> CpuSet {
    let mut set = CpuSet::new();
    for cpu in (0..)
        .zip(labels)
        .filter_map(|(cpu, each)| (*each == Some(label)).then_some(cpu))
    {
        set.insert(cpu);
    }
    set
}

/// The runtime reads no limit of the process.
#[cfg(any(target_os = "macos", target_os = "windows"))]
#[expect(clippy::unnecessary_wraps, reason = "the reader of Linux allocates")]
pub(super) const fn limits(_threads: u32) -> Result<Limits, AllocError> {
    Ok(Limits {
        machine: None,
        group: None,
        quota: Quota::Unknown,
    })
}

/// Reads the facts of this host: the online CPUs, which `std` counts (`sysctl` on macOS, and the
/// active processors of each group on Windows). Each other fact stays unknown.
#[cfg(any(target_os = "macos", target_os = "windows"))]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the discovery of Linux allocates its facts, and the start refuses at its `AllocError`"
)]
pub(super) fn discover(_placement: Option<&Placement>) -> Result<Host, AllocError> {
    let online = std::thread::available_parallelism().ok().map(|count| {
        let mut set = CpuSet::new();
        for cpu in 0..u32::try_from(count.get()).unwrap_or(MAX_CPUS).min(MAX_CPUS) {
            set.insert(cpu);
        }
        set
    });
    Ok(Host {
        online,
        allowed: None,
        isolated: None,
        core: Box::default(),
        domain: Box::default(),
        node: Box::default(),
        quota: Quota::Unknown,
        network_interrupts: None,
    })
}
