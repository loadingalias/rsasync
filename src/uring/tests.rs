use core::assert_matches;
use core::sync::atomic::Ordering;
use std::thread;
use std::vec::Vec;

use super::{Entries, Ring, SetupError, Sqe, enter, sys};
use crate::memory::Space;

const ENTRIES: u32 = 8;

/// `EEXIST` and `EINVAL` (`include/uapi/asm-generic/errno-base.h`).
const EEXIST: i32 = 17;
const EINVAL: i32 = 22;

fn ring() -> Ring {
    Ring::new(
        ENTRIES,
        2 * ENTRIES,
        crate::driver::Issuers::Owner,
        Entries::Narrow,
        &mut Space::new().unwrap(),
    )
    .unwrap()
}

/// Sets the flag of deferred work, as the kernel does after it added work. The owner of the ring can
/// have run that work before.
#[cfg(feature = "driver")]
pub(crate) fn flag_deferred_work(ring: &Ring) {
    ring.word(ring.sq_flags)
        .fetch_or(sys::IORING_SQ_TASKRUN, Ordering::Relaxed);
}

/// Single issuer and deferred task running are in effect: after the first wait of a thread, the kernel
/// refuses a wait from another one.
#[test]
fn only_the_first_thread_that_waits_on_a_ring_can_wait_on_it() {
    let mut ring = ring();
    assert_eq!(ring.submit(0).unwrap(), 0);
    let fd = ring.fd();
    let other = thread::scope(|scope| {
        scope
            .spawn(|| enter(fd, 0, 0, sys::IORING_ENTER_GETEVENTS))
            .join()
            .unwrap()
    });
    assert_eq!(other.unwrap_err().raw_os_error(), Some(EEXIST));
    assert_eq!(ring.submit(0).unwrap(), 0);
}

/// The probe reads the opcode table of the kernel, and it leaves the ring as it found it: a second
/// probe gives the same features, and no completion remains.
#[test]
fn the_probe_reads_the_opcode_table_and_leaves_the_ring_empty() {
    let mut ring = ring();
    let opcodes = ring.opcodes().unwrap();
    // Linux 6.1 has both opcodes, and no kernel has an opcode at 255.
    assert!(opcodes.supports(sys::IORING_OP_NOP));
    assert!(opcodes.supports(sys::IORING_OP_READ));
    assert!(!opcodes.supports(u8::MAX));

    let features = ring.probe().unwrap();
    std::println!("{features:?}");
    assert_eq!(ring.probe().unwrap(), features);
    ring.submit(0).unwrap();
    assert_eq!(ring.completions().count(), 0);
}

/// The probe asks only for the opcode, so each kernel that has it must also take the flag of the copy report.
#[test]
#[expect(unsafe_code, reason = "the sender and the static bytes outlive both completions")]
fn each_zero_copy_send_reports_a_copy_on_its_release_notice() {
    use std::net::UdpSocket;
    use std::os::fd::AsRawFd as _;

    let tx = UdpSocket::bind("127.0.0.1:0").unwrap();
    let rx = UdpSocket::bind("127.0.0.1:0").unwrap();
    tx.connect(rx.local_addr().unwrap()).unwrap();
    let mut ring = ring();
    assert!(ring.probe().unwrap().zero_copy_send);
    let entry = Sqe::send_zc(tx.as_raw_fd(), b"test".as_ptr(), 4);
    // SAFETY: the kernel can read the static bytes until release. Both sockets stay open.
    unsafe { ring.push(entry) }.unwrap();
    ring.submit(1).unwrap();
    let result = ring.completions().next().unwrap();
    assert_eq!(result.res, 4);
    assert!(result.event().more);
    let mut bytes = [0; 5];
    assert_eq!(rx.recv(&mut bytes).unwrap(), 4);
    assert_eq!(&bytes[..4], b"test");
    ring.submit(1).unwrap();
    let notice = ring.completions().next().unwrap();
    assert_eq!(notice.copied(), Some(true), "loopback copied the datagram");
}

/// A failure that is not a refusal stays a failure, so that it does not select epoll: the kernel
/// refuses a ring with no entries with `EINVAL`.
#[test]
fn an_invalid_ring_is_a_failure_and_not_a_refusal() {
    let result = Ring::new(
        0,
        0,
        crate::driver::Issuers::Owner,
        Entries::Narrow,
        &mut Space::new().unwrap(),
    );
    assert_matches!(&result, Err(SetupError::Failed(error)) if error.raw_os_error() == Some(EINVAL));
}

/// With `kernel.io_uring_disabled` set to 2 (Linux 6.6), creation is the typed refusal that
/// selects epoll.
#[test]
#[ignore = "needs kernel.io_uring_disabled=2, which only root can set"]
fn a_disabled_kernel_refuses_creation() {
    let setting = std::fs::read_to_string("/proc/sys/kernel/io_uring_disabled").unwrap();
    assert_eq!(setting.trim(), "2", "run this test with kernel.io_uring_disabled=2");
    let result = Ring::new(
        ENTRIES,
        2 * ENTRIES,
        crate::driver::Issuers::Owner,
        Entries::Narrow,
        &mut Space::new().unwrap(),
    );
    assert_matches!(&result, Err(SetupError::Refused(error)) if error.raw_os_error() == Some(sys::EPERM));
}

/// A ring for NVMe commands also carries each other operation: it gives each completion in the order of
/// its entries, also after both queues wrapped.
#[test]
#[expect(unsafe_code, reason = "a no-op names no memory")]
fn a_ring_with_wide_entries_keeps_the_order_of_its_operations() {
    let mut ring = Ring::new(
        ENTRIES,
        2 * ENTRIES,
        crate::driver::Issuers::Owner,
        Entries::Wide,
        &mut Space::new().unwrap(),
    )
    .unwrap();
    for round in 0..5 {
        let pushed: Vec<u64> = (7 * round..7 * round + 7).collect();
        for &user_data in &pushed {
            // SAFETY: a no-op names no memory.
            unsafe { ring.push(Sqe::nop().with_user_data(user_data)) }.unwrap();
        }
        ring.submit(7).unwrap();
        let completed: Vec<u64> = ring.completions().map(|cqe| cqe.user_data).collect();
        assert_eq!(completed, pushed);
    }
}
