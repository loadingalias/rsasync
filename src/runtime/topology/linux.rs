//! The facts of a Linux host: the CPU set of the process (`sched_getaffinity`),
//! `/sys/devices/system`, the CPU and memory limits of the cgroup, and the interrupts of the network
//! devices (`/sys/class/net` and `/proc/irq`).
//!
//! Each read is one small file, and the discovery reads the file of a core, a cache domain, or a
//! node one time, not one time for each of its CPUs.

use alloc::string::String;
use alloc::vec::Vec;
use core::alloc::AllocError;
use core::ffi::CStr;
use core::fmt;
use std::io::{self, Read as _, Write as _};

use super::super::placement::{CpuSet, MAX_CPUS, Placement};
use super::super::sys;
use super::{Host, Limits, Quota, distinct};
use crate::memory::items;

/// The most bytes of one file of `/sys` or `/proc` that the discovery reads. A list of 4096 CPUs
/// in its longest form is about 20 KiB.
const READ_LIMIT: u64 = 64 << 10;

/// The most bytes that one read of such a file gives: the smallest page of Linux.
const PAGE: usize = 4096;

/// The most cache indexes of one CPU that the discovery reads.
const CACHE_INDEXES: u32 = 16;

/// The most levels of the cgroup tree that the discovery reads for a limit.
const CGROUP_DEPTH: usize = 64;

/// The most bytes of a path of `/sys` that the discovery makes, with its 0 byte. The longest, the
/// shared CPU list of a cache index, has about 64.
const PATH_BYTES: usize = 96;

/// The most network interfaces that the discovery reads.
const INTERFACES: u32 = 4096;

/// The most interrupts of one network device that the discovery reads: the most MSI-X vectors of
/// one PCI function.
const VECTORS: u32 = 2048;

/// Reads the facts of this host that a plan with `placement` uses, or each fact with no placement, but not the
/// quota, which [`limits`] gives. Gives `AllocError` when the allocator refuses their memory.
pub(in crate::runtime) fn discover(placement: Option<&Placement>) -> Result<Host, AllocError> {
    let mut buffer = Vec::new();
    let allowed = sys::affinity().ok();
    let cpus = allowed.clone().unwrap_or_default();
    let size = cpus.iter().last().map_or(0, |last| last + 1);
    let unknown = || items(size, |_| None);
    let (mut core, mut domain, mut node) = (unknown()?, unknown()?, unknown()?);
    if !matches!(placement, Some(Placement::Unpinned)) {
        for cpu in cpus.iter() {
            if domain[cpu as usize].is_none() {
                label(&mut domain, last_level_cache(&mut buffer, cpu)?);
            }
        }
        // `Domain` binds nothing on a host with one domain.
        if !matches!(placement, Some(Placement::Domain)) || distinct(&cpus, &domain) != Some(1) {
            for cpu in cpus.iter() {
                if core[cpu as usize].is_none() {
                    let path = format_args!("/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list");
                    label(&mut core, read_at(&mut buffer, path)?.and_then(cpu_list));
                }
            }
            let nodes = read(&mut buffer, "/sys/devices/system/node/online")?.and_then(cpu_list);
            for id in nodes.unwrap_or_default().iter() {
                let path = format_args!("/sys/devices/system/node/node{id}/cpulist");
                let cpus = read_at(&mut buffer, path)?.and_then(cpu_list);
                for cpu in cpus.unwrap_or_default().iter() {
                    if let Some(entry) = node.get_mut(cpu as usize) {
                        *entry = Some(id);
                    }
                }
            }
        }
    }
    let mut host = Host {
        online: None,
        allowed,
        isolated: None,
        core,
        domain,
        node,
        quota: Quota::Unknown,
        network_interrupts: None,
    };
    if matches!(placement, None | Some(Placement::Dedicated)) {
        host.network_interrupts = network_interrupts(&mut buffer)?;
    }
    if placement.is_none() {
        host.online = read(&mut buffer, "/sys/devices/system/cpu/online")?.and_then(cpu_list);
        host.isolated = read(&mut buffer, "/sys/devices/system/cpu/isolated")?.and_then(cpu_list);
    }
    Ok(host)
}

/// Gives each CPU of `set` the first CPU of `set` as its label.
fn label(labels: &mut [Option<u32>], set: Option<CpuSet>) {
    let Some(set) = set else {
        return;
    };
    let Some(first) = set.iter().next() else {
        return;
    };
    for cpu in set.iter() {
        if let Some(entry) = labels.get_mut(cpu as usize) {
            *entry = Some(first);
        }
    }
}

/// The CPUs that share the last cache of `cpu`: the kernel gives the caches from the first level to the last.
fn last_level_cache(buffer: &mut Vec<u8>, cpu: u32) -> Result<Option<CpuSet>, AllocError> {
    // Most CPUs have the indexes 0 to 3, so the search starts at the last of them.
    const USUAL: u32 = 3;
    let mut read = |index: u32| {
        let path = format_args!("/sys/devices/system/cpu/cpu{cpu}/cache/index{index}/shared_cpu_list");
        Ok(read_at(buffer, path)?.map(cpu_list))
    };
    let mut last = read(USUAL)?;
    let mut index = if last.is_some() { USUAL + 1 } else { 0 };
    while index < CACHE_INDEXES
        && let next @ Some(_) = read(index)?
    {
        (index, last) = (index + 1, next);
    }
    Ok(last.flatten())
}

/// The CPUs of each interrupt of a network device, or `None` if no interrupt gave its CPUs, or a list
/// of a directory failed or passed its limit. The interrupts of a PCI device are its MSI and MSI-X
/// interrupts (`msi_irqs`), or with none, its line interrupt (`irq`, 0 for none). A virtio device
/// has neither, and the PCI device that carries it is its parent.
fn network_interrupts(buffer: &mut Vec<u8>) -> Result<Option<CpuSet>, AllocError> {
    let mut cpus: Option<CpuSet> = None;
    let mut complete = true;
    let listed = list(format_args!("/sys/class/net"), INTERFACES, |interface| {
        let virtio = read_at(buffer, format_args!("/sys/class/net/{interface}/device/modalias"))?
            .is_some_and(|alias| alias.starts_with("virtio:"));
        let parent = if virtio { "/.." } else { "" };
        let path = format_args!("/sys/class/net/{interface}/device{parent}/msi_irqs");
        let listed = list(path, VECTORS, |irq| match irq.parse() {
            Ok(irq) => fires(buffer, irq, &mut cpus),
            Err(_) => Ok(()),
        })?;
        if listed == Listed::Missing
            && let Some(irq) = read_at(buffer, format_args!("/sys/class/net/{interface}/device{parent}/irq"))?
                .and_then(|irq| irq.parse().ok())
                .filter(|irq| *irq != 0)
        {
            fires(buffer, irq, &mut cpus)?;
        }
        // An interface with no device, such as the loopback, has no list.
        complete &= listed != Listed::Failed;
        Ok(())
    })?;
    Ok(cpus.filter(|_| complete && listed == Listed::Complete))
}

/// Adds the CPUs where interrupt `irq` fires to `cpus`, if the host gives them.
fn fires(buffer: &mut Vec<u8>, irq: u32, cpus: &mut Option<CpuSet>) -> Result<(), AllocError> {
    let path = format_args!("/proc/irq/{irq}/effective_affinity_list");
    if let Some(fires) = read_at(buffer, path)?.and_then(cpu_list) {
        let cpus = cpus.get_or_insert_default();
        for cpu in fires.iter() {
            cpus.insert(cpu);
        }
    }
    Ok(())
}

/// The physical memory, the smallest `memory.max` or `memory.high`, and for a plan of one or more `threads`,
/// the smallest `cpu.max` on the cgroup v2 path of the process.
pub(in crate::runtime) fn limits(threads: u32) -> Result<Limits, AllocError> {
    const ROOT: &str = "/sys/fs/cgroup";
    const FILES: [&str; 3] = ["/memory.max", "/memory.high", "/cpu.max"];
    let files = if threads == 0 { &FILES[..2] } else { &FILES };
    let mut buffer = Vec::new();
    let machine = sys::memory();
    let mut limits = Limits {
        machine,
        group: None,
        quota: Quota::Unknown,
    };
    let groups = read(&mut buffer, "/proc/self/cgroup")?;
    let Some(group) = groups.and_then(|groups| groups.lines().find_map(|line| line.strip_prefix("0::"))) else {
        return Ok(limits);
    };
    // The directory only gets shorter, so the room for its longest path holds each path.
    let mut directory = String::new();
    directory
        .try_reserve_exact(ROOT.len() + group.len() + FILES[1].len())
        .map_err(|_| AllocError)?;
    directory.push_str(ROOT);
    directory.push_str(group.trim_end_matches('/'));
    for _ in 0..CGROUP_DEPTH {
        let len = directory.len();
        for file in files {
            directory.push_str(file);
            let text = read(&mut buffer, &directory)?;
            directory.truncate(len);
            // A level with no limit has the text `max`. The period of a CPU limit comes after it.
            match text.map(|text| text.split_once(' ').ok_or(text)) {
                None => {}
                Some(Err(limit)) => limits.group = limits.group.into_iter().chain(limit.parse().ok()).min(),
                Some(Ok((limit, period))) => {
                    let [limit, period] = [limit, period].map(|field| field.parse::<u64>().ok());
                    let millis = limit.and_then(|limit| limit.checked_mul(1000)?.checked_div(period?));
                    limits.quota = match (limits.quota, millis) {
                        (Quota::Millis(smallest), Some(millis)) => Quota::Millis(smallest.min(millis)),
                        (_, Some(millis)) => Quota::Millis(millis),
                        (Quota::Unknown, None) => Quota::None,
                        (quota, None) => quota,
                    };
                }
            }
        }
        if directory == ROOT {
            break;
        }
        match directory.rsplit_once('/') {
            Some((parent, _)) => directory.truncate(parent.len()),
            None => break,
        }
    }
    limits.group = (limits.group).filter(|group| machine.is_none_or(|machine| *group < machine));
    Ok(limits)
}

/// The trimmed text of the file at `path`, or `None` if it is missing, larger than `READ_LIMIT`,
/// or not text. The buffer grows with `try_reserve`, and a refusal gives `AllocError`. The
/// discovery does not use `read_to_end`: its probe of a short file grows the buffer with an
/// allocation that aborts when the allocator refuses.
fn read<'a>(buffer: &'a mut Vec<u8>, path: &str) -> Result<Option<&'a str>, AllocError> {
    buffer.clear();
    let Ok(mut file) = std::fs::File::open(path) else {
        return Ok(None);
    };
    let mut len = 0;
    // The kernel gives the text of such a file in full pages, so a shorter read is the last one. `READ_LIMIT` bounds
    // the bytes.
    while len == buffer.len() {
        if len as u64 > READ_LIMIT {
            return Ok(None);
        }
        buffer.try_reserve(PAGE).map_err(|_| AllocError)?;
        buffer.resize(len + PAGE, 0);
        match file.read(&mut buffer[len..]) {
            Ok(read) => len += read,
            Err(_) => return Ok(None),
        }
    }
    buffer.truncate(len);
    if len as u64 > READ_LIMIT {
        return Ok(None);
    }
    Ok(core::str::from_utf8(buffer).ok().map(str::trim))
}

/// [`read`] of the path that `path` writes. A path longer than `PATH_BYTES` gives `None`.
fn read_at<'a>(buffer: &'a mut Vec<u8>, path: fmt::Arguments<'_>) -> Result<Option<&'a str>, AllocError> {
    at(path, |path| path.to_str().map_or(Ok(None), |path| read(buffer, path))).unwrap_or(Ok(None))
}

/// `with` of the path that `path` writes, which the discovery writes on the stack with its 0 byte,
/// or `None` if it is longer than `PATH_BYTES`.
fn at<T>(path: fmt::Arguments<'_>, with: impl FnOnce(&CStr) -> T) -> Option<T> {
    let mut bytes = [0; PATH_BYTES];
    // The last byte stays 0, so the path ends at its first 0 byte.
    io::Cursor::new(&mut bytes[..PATH_BYTES - 1]).write_fmt(path).ok()?;
    CStr::from_bytes_until_nul(&bytes).ok().map(with)
}

/// What [`list`] read of a directory.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Listed {
    /// The path is missing, or it is not a directory.
    Missing,
    /// The open or a read failed for another cause, or the directory had more entries than its
    /// limit.
    Failed,
    /// Each entry.
    Complete,
}

/// Gives `each` the name of each entry of the directory at `path`, other than `.` and `..`, up to
/// `limit` entries. A name that is not text counts toward the limit, and `each` does not get it.
fn list(
    path: fmt::Arguments<'_>,
    limit: u32,
    mut each: impl FnMut(&str) -> Result<(), AllocError>,
) -> Result<Listed, AllocError> {
    let mut directory = match at(path, sys::Directory::open) {
        Some(Ok(directory)) => directory,
        Some(Err(error)) if !matches!(error.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory) => {
            return Ok(Listed::Failed);
        }
        _ => return Ok(Listed::Missing),
    };
    let mut entries = 0;
    // Each pass reads one entry. `limit` bounds the entries other than `.` and `..`, which come one
    // time each.
    loop {
        let name = match directory.next() {
            Ok(Some(name)) => name,
            Ok(None) => return Ok(Listed::Complete),
            Err(_) => return Ok(Listed::Failed),
        };
        if name == c"." || name == c".." {
            continue;
        }
        if entries == limit {
            return Ok(Listed::Failed);
        }
        entries += 1;
        if let Ok(name) = name.to_str() {
            each(name)?;
        }
    }
}

/// A CPU list of Linux, such as `0-3,8`, or `None` if it is malformed or names a CPU that is not
/// below `MAX_CPUS`.
fn cpu_list(text: &str) -> Option<CpuSet> {
    let mut set = CpuSet::new();
    for part in text.split(',').map(str::trim).filter(|part| !part.is_empty()) {
        let (first, last) = match part.split_once('-') {
            Some((first, last)) => (first.parse::<u32>().ok()?, last.parse::<u32>().ok()?),
            None => {
                let cpu = part.parse::<u32>().ok()?;
                (cpu, cpu)
            }
        };
        if first > last || last >= MAX_CPUS {
            return None;
        }
        for cpu in first..=last {
            set.insert(cpu);
        }
    }
    Some(set)
}
