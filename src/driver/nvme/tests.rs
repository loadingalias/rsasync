//! The commands on a device. Run them as root, one at a time. `RSASYNC_NVME` names a namespace that they
//! overwrite, such as `ng1n1`.

use alloc::format;
use alloc::string::{String, ToString as _};
use alloc::vec::Vec;
use core::alloc::Layout;
use core::mem;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::{FileExt as _, OpenOptionsExt as _};

use super::super::tests::{Log, drive, driver, hold, note, numbered, posted, recorded, taken};
use super::super::{Config, Delivery, Driver, Feature, FileWait, Reason, WriteMode, sys};
use super::{Namespace, Status};
use crate::buffer::{Backing, Buffer as _, Lease};
use crate::capacity::Budget;

/// The blocks of the tests, which start away from both ends of the namespace.
const FIRST: u64 = 1000;
const COUNT: usize = 8;

/// Memory for direct I/O on the block device. The page cache can hold bytes from before a command.
#[repr(align(4096))]
struct Direct([u8; COUNT * 4096]);

/// The namespace, and the name of its block device.
fn namespace() -> (Namespace, String) {
    let name = std::env::var("RSASYNC_NVME").expect("RSASYNC_NVME names the namespace");
    let device = File::options()
        .read(true)
        .write(true)
        .open(format!("/dev/{name}"))
        .unwrap();
    (Namespace::new(device).unwrap(), name.replacen("ng", "nvme", 1))
}

/// The ways in which a command ends: with an interrupt, or with a poll when the device has a poll queue.
const MODES: [FileWait; 3] = [
    FileWait::Bounded,
    FileWait::Polled,
    FileWait::PolledOn {
        cpu: 0,
        idle: Duration::from_millis(1),
    },
];

fn commands(mode: FileWait) -> Config {
    Config::new().require(Feature::NvmeCommands).file_wait(mode)
}

fn write(driver: &mut Driver, namespace: &Namespace, bytes: Vec<u8>, placement: Option<u16>) {
    let write = driver
        .nvme_write(namespace, Lease::from(bytes), FIRST, WriteMode::DataSync, placement)
        .unwrap();
    drive(driver, write).unwrap().0.unwrap();
}

/// The block device shows the bytes of a write at the blocks that the write named, and a read gives the
/// bytes that the block device wrote there. A transfer that is no 1 to 65,536 whole blocks never reaches
/// the device, which can trust its length.
#[test]
#[ignore = "overwrites an NVMe namespace, which only root can do"]
fn a_command_moves_exactly_the_blocks_that_it_names() {
    let (namespace, name) = namespace();
    let block = namespace.block_bytes();
    let (len, offset) = (COUNT * block, FIRST * block as u64);
    let blocks = File::options()
        .read(true)
        .write(true)
        .custom_flags(sys::O_DIRECT)
        .open(format!("/dev/{name}"))
        .unwrap();
    let mut memory = Direct([0; _]);
    let seen = &mut memory.0[..len];
    let polls = fs::read_to_string(format!("/sys/class/block/{name}/queue/io_poll")).unwrap();
    assert_eq!(namespace.poll_queue(), polls == "1\n");
    for mode in MODES {
        let mut driver = driver(commands(mode));
        write(&mut driver, &namespace, numbered(1, len), None);
        let flush = driver.nvme_flush(&namespace).unwrap();
        drive(&mut driver, flush).unwrap().unwrap();
        blocks.read_exact_at(seen, offset).unwrap();
        assert!(*seen == numbered(1, len), "the device has other bytes");

        seen.copy_from_slice(&numbered(2, len));
        blocks.write_all_at(seen, offset).unwrap();
        let mut buffer = Vec::with_capacity(4 + len);
        buffer.extend(b"kept");
        let slot = Layout::from_size_align(len, 4096).unwrap();
        let mut pool = driver
            .file_pool(&Budget::new(NonZeroU64::MAX), NonZeroU32::MIN, slot)
            .unwrap();
        assert!(driver.report().pinned_bytes() >= len);
        for buffer in [Backing::from(buffer), pool.acquire().unwrap()] {
            let kept = buffer.initialized();
            let read = driver.nvme_read(&namespace, buffer, FIRST).unwrap();
            let (result, buffer) = drive(&mut driver, read).unwrap();
            result.unwrap();
            assert_eq!(&buffer.bytes()[..kept], &b"kept"[..kept]);
            assert!(buffer.bytes()[kept..] == numbered(2, len), "the read gave other bytes");
        }

        for len in [0, block - 1, block + 1, (1 << 16) * block + block] {
            let read = driver.nvme_read(&namespace, Backing::from(Vec::with_capacity(len)), FIRST);
            assert_eq!(read.unwrap_err().reason(), Reason::Alignment, "{len} bytes");
        }
        let read = driver
            .nvme_read(&namespace, Backing::from(Vec::with_capacity(block)), namespace.blocks())
            .unwrap();
        let outside = drive(&mut driver, read).unwrap().0.unwrap_err();
        // The status "LBA out of range".
        assert_eq!(outside.downcast::<Status>().unwrap().0 & 0x7FF, 0x80);
    }
    let mut other = super::super::tests::driver(Config::new());
    assert_eq!(other.nvme_flush(&namespace).unwrap_err().reason(), Reason::Unsupported);
}

/// The buffer of a dropped or forgotten read returns after its completion. Before it, the device can
/// still write to the memory.
#[test]
#[ignore = "needs an NVMe namespace, which only root can open"]
#[expect(clippy::mem_forget, reason = "the test forgets a future")]
fn an_abandoned_read_keeps_its_buffer_until_its_completion() {
    let (namespace, _) = namespace();
    for (mode, forgotten) in MODES.into_iter().flat_map(|mode| [(mode, false), (mode, true)]) {
        let log = Log::default();
        let mut driver = driver(commands(mode).delivery(Delivery::Controlled));
        let buffer = recorded(&log, COUNT * namespace.block_bytes());
        let read = driver.nvme_read(&namespace, buffer, FIRST).unwrap();
        let id = hold(&mut driver, &read);
        if forgotten {
            mem::forget(read);
        } else {
            drop(read);
        }
        posted(&mut driver, id).unwrap();
        note(&log, "completed");
        if forgotten {
            driver.teardown().unwrap();
        } else {
            while driver.turn().unwrap().more() {}
        }
        assert_eq!(taken(&log), ["completed", "released"]);
    }
}

/// The facts agree with those that the kernel took from the device, and a log page that the device does
/// not have is an error, not a page of zeros.
#[test]
#[ignore = "needs an NVMe namespace, which only root can open"]
fn the_facts_of_a_device_agree_with_the_kernel() {
    let (namespace, name) = namespace();
    let kernel = |file: &str| {
        let value = fs::read_to_string(format!("/sys/class/block/{name}/{file}")).unwrap();
        String::from(value.trim())
    };
    let controller = namespace.controller().unwrap();
    let mut extended = [0; 512];
    let present = namespace.log_page(0xC0, &mut extended);
    let health = namespace.health();
    std::println!("{controller:?}\n{health:?}\n{:?}", namespace.placement());
    std::println!("page 0xC0: {present:?}, GUID {:x?}", &extended[496..]);
    assert_eq!(controller.serial, kernel("device/serial"));
    assert_eq!(controller.model, kernel("device/model"));
    assert_eq!(controller.firmware, kernel("device/firmware_rev"));
    assert_eq!(controller.volatile_cache, kernel("queue/write_cache") == "write back");
    assert_eq!(namespace.block_bytes().to_string(), kernel("queue/logical_block_size"));
    let sectors = namespace.blocks() * (namespace.block_bytes() / 512) as u64;
    assert_eq!(sectors.to_string(), kernel("size"));

    // An EBS volume gives a health page of zeros.
    match health {
        Ok(health) => assert!(health.temperature_kelvin > 0, "{health:?}"),
        Err(error) => assert_eq!(error.kind(), io::ErrorKind::Unsupported, "{error}"),
    }
    let missing = namespace.log_page(0x6F, &mut [0; 512]).unwrap_err();
    assert_eq!(missing.kind(), io::ErrorKind::Unsupported, "{missing}");
}

/// A write with a placement identifier fills the reclaim unit of that identifier, and of no other one.
#[test]
#[ignore = "overwrites an NVMe namespace with Flexible Data Placement, which only root can do"]
fn a_write_fills_the_reclaim_unit_of_its_placement_identifier() {
    let (namespace, _) = namespace();
    let mut driver = driver(commands(FileWait::Bounded));
    let len = COUNT * namespace.block_bytes();
    let before = namespace.placement().unwrap().unwrap();
    std::println!("{before:?}");
    for (chosen, handle) in before.handles.iter().enumerate() {
        let before = namespace.placement().unwrap().unwrap();
        write(&mut driver, &namespace, numbered(3, len), Some(handle.id));
        let after = namespace.placement().unwrap().unwrap();
        for (index, (before, after)) in before.handles.iter().zip(&after.handles).enumerate() {
            let filled = if index == chosen { COUNT as u64 } else { 0 };
            assert_eq!(before.blocks_left - after.blocks_left, filled, "handle {index}");
        }
        assert_eq!(after.host_written_bytes - before.host_written_bytes, len as u128);
    }
}
