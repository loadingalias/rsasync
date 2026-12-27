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

use super::super::placement::{CpuSet, MAX_CPUS};
use super::super::sys;
use super::{Host, Memory, Quota};
use crate::memory::items;

/// The most bytes of one file of `/sys` or `/proc` that the discovery reads. A list of 4096 CPUs
/// in its longest form is about 20 KiB.
const READ_LIMIT: u64 = 64 << 10;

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

/// Reads the facts of this host, or `AllocError` when the allocator refuses their memory.
pub(in crate::runtime) fn discover() -> Result<Host, AllocError> {
    let mut buffer = Vec::new();
    let allowed = sys::affinity().ok();
    let online = read(&mut buffer, "/sys/devices/system/cpu/online")?.and_then(cpu_list);
    let isolated = read(&mut buffer, "/sys/devices/system/cpu/isolated")?.and_then(cpu_list);
    let size = allowed
        .as_ref()
        .and_then(|allowed| allowed.iter().last())
        .map_or(0, |last| last + 1);
    let mut core = items(size, |_| None)?;
    let mut domain = items(size, |_| None)?;
    let mut node = items(size, |_| None)?;
    if let Some(allowed) = &allowed {
        for cpu in allowed.iter() {
            if core[cpu as usize].is_none() {
                let path = format_args!("/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list");
                label(&mut core, read_at(&mut buffer, path)?.and_then(cpu_list));
            }
            if domain[cpu as usize].is_none() {
                label(&mut domain, last_level_cache(&mut buffer, cpu)?);
            }
        }
        if let Some(nodes) = read(&mut buffer, "/sys/devices/system/node/online")?.and_then(cpu_list) {
            for id in nodes.iter() {
                let path = format_args!("/sys/devices/system/node/node{id}/cpulist");
                if let Some(cpus) = read_at(&mut buffer, path)?.and_then(cpu_list) {
                    for cpu in cpus.iter() {
                        if let Some(entry) = node.get_mut(cpu as usize) {
                            *entry = Some(id);
                        }
                    }
                }
            }
        }
    }
    Ok(Host {
        online,
        allowed,
        isolated,
        core,
        domain,
        node,
        quota: quota(&mut buffer)?,
        network_interrupts: network_interrupts(&mut buffer)?,
    })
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

/// The CPUs that share the cache of the highest level of `cpu`, other than an instruction cache.
fn last_level_cache(buffer: &mut Vec<u8>, cpu: u32) -> Result<Option<CpuSet>, AllocError> {
    let mut highest: Option<(u32, u32)> = None;
    for index in 0..CACHE_INDEXES {
        let path = format_args!("/sys/devices/system/cpu/cpu{cpu}/cache/index{index}/level");
        let Some(level) = read_at(buffer, path)?.and_then(|text| text.parse::<u32>().ok()) else {
            break;
        };
        let path = format_args!("/sys/devices/system/cpu/cpu{cpu}/cache/index{index}/type");
        if read_at(buffer, path)?.is_some_and(|kind| kind == "Instruction") {
            continue;
        }
        if highest.is_none_or(|(top, _)| level > top) {
            highest = Some((level, index));
        }
    }
    let Some((_, index)) = highest else {
        return Ok(None);
    };
    let path = format_args!("/sys/devices/system/cpu/cpu{cpu}/cache/index{index}/shared_cpu_list");
    Ok(read_at(buffer, path)?.and_then(cpu_list))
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

/// The smallest CPU limit on the cgroup v2 path of the process.
fn quota(buffer: &mut Vec<u8>) -> Result<Quota, AllocError> {
    let mut quota = Quota::Unknown;
    limits(buffer, &["/cpu.max"], |limit| {
        let mut fields = limit.split_whitespace().map(str::parse::<u64>);
        let millis = match (fields.next(), fields.next()) {
            (Some(Ok(max)), Some(Ok(period))) => max.checked_mul(1000).and_then(|max| max.checked_div(period)),
            _ => None,
        };
        quota = match (quota, millis) {
            (Quota::Millis(smallest), Some(millis)) => Quota::Millis(smallest.min(millis)),
            (_, Some(millis)) => Quota::Millis(millis),
            (Quota::Unknown, None) => Quota::None,
            (quota, None) => quota,
        };
    })?;
    Ok(quota)
}

/// The physical memory, and the smallest `memory.max` or `memory.high` on the cgroup v2 path of the
/// process, when it is below the physical memory.
pub(in crate::runtime) fn memory() -> Result<Memory, AllocError> {
    let mut buffer = Vec::new();
    // The first line is `MemTotal:`, in KiB.
    let machine = read(&mut buffer, "/proc/meminfo")?
        .and_then(|text| text.split_whitespace().nth(1)?.parse::<u64>().ok()?.checked_mul(1024));
    let mut group: Option<u64> = None;
    // A level with no limit has the text `max`.
    limits(&mut buffer, &["/memory.max", "/memory.high"], |limit| {
        group = group.into_iter().chain(limit.parse().ok()).min();
    })?;
    Ok(Memory {
        machine,
        group: group.filter(|group| machine.is_none_or(|machine| *group < machine)),
    })
}

/// Gives `each` the text of each of `files` at each level of the cgroup v2 path of the process that
/// has it.
fn limits(buffer: &mut Vec<u8>, files: &[&str], mut each: impl FnMut(&str)) -> Result<(), AllocError> {
    const ROOT: &str = "/sys/fs/cgroup";
    let Some(group) =
        read(buffer, "/proc/self/cgroup")?.and_then(|groups| groups.lines().find_map(|line| line.strip_prefix("0::")))
    else {
        return Ok(());
    };
    let group = group.trim_end_matches('/');
    // The directory only gets shorter, so the room for its longest path holds each path.
    let mut directory = String::new();
    directory
        .try_reserve_exact(ROOT.len() + group.len() + files.iter().map(|file| file.len()).sum::<usize>())
        .map_err(|_| AllocError)?;
    directory.push_str(ROOT);
    directory.push_str(group);
    for _ in 0..CGROUP_DEPTH {
        let len = directory.len();
        for file in files {
            directory.push_str(file);
            if let Some(limit) = read(buffer, &directory)? {
                each(limit);
            }
            directory.truncate(len);
        }
        if directory == ROOT {
            break;
        }
        match directory.rsplit_once('/') {
            Some((parent, _)) => directory.truncate(parent.len()),
            None => break,
        }
    }
    Ok(())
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
    // Each pass reads at least one byte or ends, and `READ_LIMIT` bounds the bytes.
    loop {
        if len == buffer.len() {
            if len as u64 > READ_LIMIT {
                return Ok(None);
            }
            buffer.try_reserve(len.max(256)).map_err(|_| AllocError)?;
            buffer.resize(buffer.capacity(), 0);
        }
        match file.read(&mut buffer[len..]) {
            Ok(0) => break,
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
