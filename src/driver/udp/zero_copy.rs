//! The send result frees the direction. The release gives the payload back, after a promised notice.

use alloc::vec::Vec;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::io;

use super::{Datagram, Message, send_held, sent_datagram};
use crate::buffer::{Buffer as _, Lease};
use crate::driver::{
    Completion, Driver, Ended, Feature, Held, Kind, Medium, Operation, Payload, Reason, Refused, Resource, Resources,
    Shared, Tag, WriteHalf, tcp,
};
use crate::sync::Arc;
use crate::table::{Event, OpId, Outcome, Shape, Table};
use crate::uring::{Ring, Sqe};
use rssocket::SockAddrInet;

/// Only the scalar opcode accepts a fixed buffer on all supported kernels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Form {
    Plain,
    Registered,
    Message,
}

impl Form {
    fn select(datagram: &Datagram, ring: Option<&Ring>) -> Self {
        if datagram.ecn.is_some() || datagram.segment_size.is_some() || datagram.source.is_some() {
            Self::Message
        } else if ring.is_some_and(|ring| ring.registered(datagram.contents.bytes())) {
            Self::Registered
        } else {
            Self::Plain
        }
    }

    pub(in crate::driver) fn entry(self, fd: i32, message: &mut Message, datagram: &Datagram) -> Sqe {
        if self == Self::Message {
            return Sqe::send_message_zc(fd, message.send(datagram));
        }
        let bytes = datagram.contents.bytes();
        let mut entry = Sqe::send_zc(fd, bytes.as_ptr(), u32::try_from(bytes.len()).unwrap_or(u32::MAX));
        if let Some(destination) = datagram.destination {
            let (name, len) = SockAddrInet::new(destination);
            message.name = name;
            entry = entry.destination((&raw const message.name).cast(), len);
        }
        if self == Self::Registered {
            entry.fixed_send()
        } else {
            entry
        }
    }
}

/// How the kernel used a send buffer. Only a release notice reports the copy flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendUsage {
    /// The kernel reported no copy.
    ZeroCopy,
    /// The kernel copied some or all of the payload.
    Copied,
    /// The send ended without a notice, so the kernel kept no reference.
    NoNotice,
}

/// The release of a zero-copy send: the copy report and the lease, when the kernel no longer uses
/// it. This future borrows no socket. Drop it to discard both. The driver then drops the lease, and
/// it still waits for the kernel first.
#[derive(Debug)]
#[must_use = "await the release for the lease, or drop it to discard the lease and the copy report"]
pub struct Release(Completion);

impl Future for Release {
    type Output = Result<(SendUsage, Lease), Ended>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0
            .poll_with(cx, |_, held, _| match core::mem::take(&mut held.payload) {
                Payload::Released(usage, lease) => Some((usage, lease)),
                _ => None,
            })
            .map(|released| released.ok().flatten().ok_or(Ended))
    }
}

impl Driver {
    /// Request a zero-copy send of `datagram`. The first future gives the datagram count or a send error.
    /// Start the next send after that result. The second future gives the copy report and the lease
    /// when the buffer is free, also after a failed or cancelled send. Close waits for each release.
    ///
    /// # Errors
    ///
    /// Returns the datagram on refusal. This call needs two free operation slots and one submission.
    /// On [`Reason::Unsupported`], use [`Driver::send_to`] on a UDP socket.
    pub fn send_to_zero_copy<'a, W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &'a mut W,
        datagram: Datagram,
    ) -> Result<(Operation<'a, io::Result<usize>>, Release), Refused<Datagram>> {
        let resource = writer.as_mut().resource;
        let Some(owned) = self.resources.get(resource) else {
            return Err(Refused {
                reason: Reason::Resource,
                value: datagram,
            });
        };
        if owned.medium != Medium::Udp || !self.report.probed().contains(Feature::ZeroCopySend) {
            return Err(Refused {
                reason: Reason::Unsupported,
                value: datagram,
            });
        }
        let tag = Tag::new(Some(resource), Kind::Other);
        let Some(loan) = self.reserve_operation(tag, Shape::Notice) else {
            return Err(Refused {
                reason: Reason::Operations,
                value: datagram,
            });
        };
        self.shared.entries[loan.index() as usize].start(loan, Held::default(), |_| ());
        let form = Form::select(&datagram, self.queue.as_ring());
        let send = match self.begin(resource, Kind::SendToZeroCopy(loan, form), datagram, send_held) {
            Ok(send) => send,
            Err(refused) => {
                self.table.withdraw(loan);
                self.shared.entries[loan.index() as usize].reclaim(loan);
                return Err(refused);
            }
        };
        let sent = Operation::new(send, |_, held| match core::mem::take(&mut held.payload) {
            Payload::SentTo(result) => Some(result),
            _ => None,
        });
        Ok((sent, Release(Completion::new(Arc::clone(&self.shared), loan, false))))
    }
}

/// Move the lease before publishing the send result. Only the MORE bit says that a notice follows.
pub(in crate::driver) fn sent_zero_copy(
    shared: &Shared,
    table: &mut Table<Tag>,
    resources: &mut Resources,
    send: OpId,
    loan: OpId,
    event: Event,
) {
    shared.entries[send.index() as usize].update(send, |held| {
        let held = held.as_mut().expect("a send owns its datagram until the send result");
        let (result, datagram) = sent_datagram(event.result, held).expect("a datagram send has a message");
        held.payload = Payload::SentTo(result);
        shared.entries[loan.index() as usize].update(loan, |slot| {
            slot.as_mut().expect("the send reserved the release slot").payload = Payload::Lease(datagram.contents);
        });
    });
    if event.more {
        table.arm_notice(send, loan);
        // Each notice has a slot, so the operation limit bounds this count.
        let resource = table
            .resources(loan)
            .and_then(|tag| tag.resource)
            .expect("the release names its socket");
        resources.get(resource).expect("close waits for the send").running += 1;
    } else {
        release(shared, table, loan, SendUsage::NoNotice);
    }
}

pub(in crate::driver) fn notified(
    shared: &Shared,
    table: &mut Table<Tag>,
    resources: &mut Resources,
    pending: &mut Vec<Resource>,
    loan: OpId,
    copied: bool,
) {
    let tag = *table.resources(loan).expect("the send reserved the release slot");
    let socket = tag
        .resource
        .and_then(|resource| resources.get(resource))
        .expect("close waits for each notice");
    socket.running -= 1;
    release(
        shared,
        table,
        loan,
        if copied { SendUsage::Copied } else { SendUsage::ZeroCopy },
    );
    tcp::after(resources, pending, tag);
}

fn release(shared: &Shared, table: &mut Table<Tag>, loan: OpId, usage: SendUsage) {
    let slot = &shared.entries[loan.index() as usize];
    slot.update(loan, |held| {
        let held = held.as_mut().expect("a release owns its slot");
        if let Payload::Lease(lease) = core::mem::take(&mut held.payload) {
            held.payload = Payload::Released(usage, lease);
        }
    });
    match table.complete(loan.user_data(), Event { result: 0, more: false }) {
        Outcome::Ready => slot.publish(loan, 0),
        // No caller waits for the lease, so its charge returns here.
        Outcome::Abandoned(_) => drop(slot.reclaim(loan)),
        _ => {}
    }
}
