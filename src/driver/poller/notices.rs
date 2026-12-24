//! Linux counts positive MSG_ZEROCOPY calls per socket. Keep the send entries in submission
//! order until the error queue reports their IDs. The usual notice removes a prefix.

use std::io;

use rssocket::Control;

use super::{Cqe, MSG_DONTWAIT, MsgHdr, Poller, RawFd, Slot, Step, Token, call, ring, sys};

// Linux 6.1, include/linux/socket.h.
const MSG_ZEROCOPY: u32 = 0x0400_0000;
const MSG_ERRQUEUE: i32 = 0x2000;

/// Each link uses the poller slot that already owns the send. No send allocates a list entry.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Notices {
    next: u32,
    head: Option<u32>,
    tail: Option<u32>,
}

impl Notices {
    /// A very late notice must arrive before its ID can go around the counter again.
    fn full(&self, slots: &[Option<Slot>]) -> bool {
        self.head
            .is_some_and(|head| slots[head as usize].is_some_and(|slot| slot.counter == self.next))
    }

    fn append(&mut self, slots: &mut [Option<Slot>], index: u32) {
        let slot = slots[index as usize].as_mut().expect("the send owns its slot");
        slot.counter = self.next;
        slot.next = None;
        self.next = self.next.wrapping_add(1);
        if let Some(last) = self.tail.replace(index) {
            slots[last as usize]
                .as_mut()
                .expect("the last send waits for a notice")
                .next = Some(index);
        } else {
            self.head = Some(index);
        }
    }

    /// Visit only this socket's live entries. Both ends belong to the range, also across zero.
    fn release(&mut self, slots: &mut [Option<Slot>], first: u32, last: u32, mut notify: impl FnMut(u32, u64)) {
        let mut before: Option<u32> = None;
        let mut current = self.head;
        while let Some(index) = current {
            let slot = slots[index as usize].expect("a pending notice holds its send slot");
            current = slot.next;
            if slot.counter.wrapping_sub(first) > last.wrapping_sub(first) {
                before = Some(index);
                continue;
            }
            if let Some(previous) = before {
                slots[previous as usize]
                    .as_mut()
                    .expect("the previous send still waits")
                    .next = current;
            } else {
                self.head = current;
            }
            if current.is_none() {
                self.tail = before;
            }
            slots[index as usize] = None;
            notify(index, slot.sqe.user_data);
            if slot.counter == last {
                break;
            }
        }
    }
}

impl Poller {
    /// The driver enables SO_ZEROCOPY before it submits either opcode. A failed call or a
    /// call that sends no data consumes no counter value and has no second completion.
    pub(super) fn send_zero_copy(&mut self, index: u32, slot: Slot) -> Step {
        let token = slot.token.expect("a zero-copy send belongs to a registered socket");
        let notices = &mut self.readiness[token.index as usize].notices;
        if notices.full(&self.slots) {
            return Step::Done(-sys::ENOBUFS, 0);
        }
        let mut entry = slot.sqe;
        entry.opcode = if entry.opcode == ring::IORING_OP_SEND_ZC {
            ring::IORING_OP_SEND
        } else {
            ring::IORING_OP_SENDMSG
        };
        entry.rw_flags |= MSG_ZEROCOPY;
        let result = match call(&entry, None) {
            Err(sys::EAGAIN) => return Step::Wait(index),
            Err(errno) => return Step::Done(-errno, 0),
            Ok(0) => return Step::Done(0, 0),
            Ok(count) => count,
        };
        notices.append(&mut self.slots, index);
        self.queues.completions.push_back(Cqe {
            user_data: entry.user_data,
            res: result,
            flags: ring::IORING_CQE_F_MORE,
        });
        Step::Posted
    }

    /// Drain the edge even after a reset. An unrelated error cannot release a loan.
    pub(super) fn receive_notices(&mut self, token: Token) -> io::Result<()> {
        let Some(state) = self
            .readiness
            .get_mut(token.index as usize)
            .filter(|state| state.generation == token.generation)
        else {
            return Ok(());
        };
        let notices = &mut state.notices;
        let Some(head) = notices.head else {
            return Ok(());
        };
        let fd = self.slots[head as usize]
            .expect("a pending notice holds the descriptor")
            .sqe
            .fd;
        // Each notice releases at least one slot. Interruptions and other messages also count
        // against this bound. Rearm the edge if they prevent a complete drain.
        for _ in 0..self.slots.len() {
            let (first, last, copied) = match receive(fd) {
                Ok(Some(range)) => range,
                Ok(None) => continue,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) => return Err(error),
            };
            let res = if copied {
                ring::IORING_NOTIF_USAGE_ZC_COPIED.cast_signed()
            } else {
                0
            };
            notices.release(&mut self.slots, first, last, |index, user_data| {
                self.queues.free.push(index);
                self.queues.completions.push_back(Cqe {
                    user_data,
                    res,
                    flags: ring::IORING_CQE_F_NOTIF,
                });
            });
            if notices.head.is_none() {
                return Ok(());
            }
        }
        self.selector.refresh(fd, token.data())
    }
}

/// One MSG_ERRQUEUE read. A notice carries control data even when the call returns zero.
#[expect(unsafe_code, reason = "recvmsg writes only the header and its control storage")]
fn receive(fd: RawFd) -> io::Result<Option<(u32, u32, bool)>> {
    let mut control = Control::new();
    let mut header = MsgHdr {
        msg_control: control.as_mut_ptr().cast(),
        msg_controllen: Control::LEN,
        ..crate::driver::udp::EMPTY_HEADER
    };
    // SAFETY: Both objects stay writable for the call. The message names no payload.
    if unsafe { rssocket::sys::recvmsg(fd, &raw mut header, MSG_ERRQUEUE | MSG_DONTWAIT) } < 0 {
        return Err(io::Error::last_os_error());
    }
    if header.msg_flags & rssocket::sys::MSG_CTRUNC != 0 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(control.zero_copy_notice(header.msg_controllen))
}

/// The middle four calls share a notice across zero. The oldest call finishes last, after
/// another send reuses a slot from the middle of the list.
#[test]
fn a_wrapping_notice_releases_only_its_sends_and_preserves_an_older_notice() {
    use alloc::vec::Vec;

    let send = |id| {
        Some(Slot {
            sqe: super::Sqe::nop().with_user_data(id),
            token: None,
            link: None,
            next: None,
            counter: 0,
            connecting: false,
        })
    };
    let mut slots = [10, 11, 12, 13, 14, 15].map(send);
    let mut notices = Notices {
        next: u32::MAX - 2,
        ..Notices::default()
    };
    for index in 0..6 {
        notices.append(&mut slots, index);
    }
    let mut released = Vec::new();
    notices.release(&mut slots, u32::MAX - 1, 1, |_, id| released.push(id));
    assert_eq!(released, [11, 12, 13, 14]);
    slots[2] = send(16);
    notices.append(&mut slots, 2);
    for counter in [3, 2] {
        notices.release(&mut slots, counter, counter, |_, id| released.push(id));
    }
    // Advance past sends that completed while the oldest call still held its ID.
    notices.next = u32::MAX - 2;
    assert!(notices.full(&slots), "another call could reuse a live ID");
    notices.release(&mut slots, u32::MAX - 2, u32::MAX - 2, |_, id| released.push(id));
    assert!(!notices.full(&slots));
    assert_eq!(released, [11, 12, 13, 14, 16, 15, 10]);
}
