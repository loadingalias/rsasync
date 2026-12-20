//! Zero-copy sends on io_uring, for a stream and for a UDP socket. The send result frees the
//! direction. The release gives the payload back, after a promised notice.

use alloc::vec::Vec;
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::io;

use super::tcp::{self, Regions};
use super::udp::{Datagram, send_held, sent_datagram};
use super::{
    Completion, Driver, Ended, Feature, Held, Kind, Medium, Operation, Payload, Reason, Refused, Resource, Resources,
    Shared, Tag, WriteHalf,
};
use crate::buffer::{Buffer as _, Lease};
use crate::sync::Arc;
use crate::table::{Event, OpId, Outcome, Shape, Table};
use crate::uring::{Ring, Sqe};

/// Only the scalar opcode accepts a fixed buffer on all supported kernels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Form {
    Plain,
    Registered,
    Message,
}

impl Form {
    fn scalar(bytes: &[u8], ring: Option<&Ring>) -> Self {
        if ring.is_some_and(|ring| ring.registered(bytes)) {
            Self::Registered
        } else {
            Self::Plain
        }
    }

    fn datagram(datagram: &Datagram, ring: Option<&Ring>) -> Self {
        if datagram.ecn.is_some() || datagram.segment_size.is_some() || datagram.source.is_some() {
            Self::Message
        } else {
            Self::scalar(datagram.contents.bytes(), ring)
        }
    }

    /// The entry of the send of `payload` on `fd`.
    pub(in crate::driver) fn entry(self, fd: i32, payload: &mut Payload) -> Sqe {
        let scalar = |bytes: &[u8]| Sqe::send_zc(fd, bytes.as_ptr(), u32::try_from(bytes.len()).unwrap_or(u32::MAX));
        let entry = match payload {
            Payload::Regions(regions) => return Sqe::send_message_zc(fd, regions.message()),
            Payload::SendTo { message, datagram } if self == Self::Message => {
                return Sqe::send_message_zc(fd, message.send(datagram));
            }
            Payload::SendTo { message, datagram } => {
                let entry = scalar(datagram.contents.bytes());
                match datagram.destination {
                    Some(destination) => {
                        let (name, len) = message.name(destination);
                        entry.destination(name, len)
                    }
                    None => entry,
                }
            }
            Payload::Lease(lease) => scalar(lease.bytes()),
            _ => return Sqe::nop(),
        };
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

impl SendUsage {
    /// The result of a release slot carries its usage.
    const fn code(self) -> i32 {
        match self {
            Self::ZeroCopy => 0,
            Self::Copied => 1,
            Self::NoNotice => 2,
        }
    }

    const fn of(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::ZeroCopy),
            1 => Some(Self::Copied),
            2 => Some(Self::NoNotice),
            _ => None,
        }
    }
}

/// The release of a zero-copy send: the copy report and the payload, when the kernel no longer uses
/// it. The payload is the [`Lease`] of a send or a datagram, or the [`Regions`] of a vectored send.
/// This future borrows no socket. Drop it to discard both. The driver then drops the payload, and
/// it still waits for the kernel first.
#[derive(Debug)]
#[must_use = "await the release for the payload, or drop it to discard the payload and the copy report"]
pub struct Release<T = Lease>(Completion, PhantomData<fn() -> T>);

/// The futures of a zero-copy send: its progress, and its release with the payload.
pub type ZeroCopy<'a, T = Lease> = (Operation<'a, io::Result<usize>>, Release<T>);

impl<T> Release<T> {
    fn poll_payload(
        &mut self,
        cx: &mut Context<'_>,
        take: impl FnOnce(&mut Payload) -> Option<T>,
    ) -> Poll<Result<(SendUsage, T), Ended>> {
        self.0
            .poll_with(cx, |result, held, _| SendUsage::of(result).zip(take(&mut held.payload)))
            .map(|released| released.ok().flatten().ok_or(Ended))
    }
}

impl Future for Release {
    type Output = Result<(SendUsage, Lease), Ended>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.poll_payload(cx, Payload::take_lease)
    }
}

impl Future for Release<Regions> {
    type Output = Result<(SendUsage, Regions), Ended>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.poll_payload(cx, |payload| match core::mem::take(payload) {
            Payload::Regions(regions) => Some(regions),
            _ => None,
        })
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
    ) -> Result<ZeroCopy<'a>, Refused<Datagram>> {
        let form = Form::datagram(&datagram, self.queue.as_ring());
        let tag = Tag::new(Some(writer.as_mut().resource), Kind::SendTo);
        let (send, release) = self.zero_copy(tag, Medium::Udp, form, datagram, send_held)?;
        let sent = Operation::new(send, |_, held| match core::mem::take(&mut held.payload) {
            Payload::SentTo(result) => Some(result),
            _ => None,
        });
        Ok((sent, release))
    }

    /// Request a zero-copy send of the bytes of `lease` on a stream, as [`Driver::send`] sends them.
    /// The first future gives the count of the bytes that went, or the failure of the write
    /// direction. Start the next send after that result: the bytes keep the order of the sends.
    /// The second future gives the copy report and the lease when the kernel no longer uses the
    /// buffer, which for TCP is after the peer acknowledged the bytes. A failed, cancelled, or
    /// dropped send has its release too. Close waits for each release.
    ///
    /// # Errors
    ///
    /// Returns the lease on refusal. This call needs two free operation slots and one submission.
    /// On [`Reason::Unsupported`], use [`Driver::send`].
    pub fn send_zero_copy<'a, W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &'a mut W,
        lease: Lease,
    ) -> Result<ZeroCopy<'a>, Refused<Lease>> {
        let form = Form::scalar(lease.bytes(), self.queue.as_ring());
        let tag = Tag::new(Some(writer.as_mut().resource), Kind::Send);
        let held = |lease| Held::with_payload(Payload::Lease(lease));
        let (send, release) = self.zero_copy(tag, Medium::Stream, form, lease, held)?;
        Ok((
            Operation::new(send, |result, held| Some(progress(result, held))),
            release,
        ))
    }

    /// Request a zero-copy send of the bytes of `regions` in order, in one operation, as
    /// [`Driver::send_vectored`] sends them. The futures are those of [`Driver::send_zero_copy`],
    /// and the release gives the regions.
    ///
    /// # Errors
    ///
    /// As for [`Driver::send_zero_copy`], with the regions. On [`Reason::Unsupported`], use
    /// [`Driver::send_vectored`].
    pub fn send_vectored_zero_copy<'a, W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &'a mut W,
        regions: Regions,
    ) -> Result<ZeroCopy<'a, Regions>, Refused<Regions>> {
        let tag = Tag::new(Some(writer.as_mut().resource), Kind::Vectored);
        let held = |regions| Held::with_payload(Payload::Regions(regions));
        let (send, release) = self.zero_copy(tag, Medium::Stream, Form::Message, regions, held)?;
        Ok((
            Operation::new(send, |result, held| Some(progress(result, held))),
            release,
        ))
    }

    /// Reserves the release slot, then starts the send of `tag` on a resource of `medium`. A refusal
    /// changes nothing.
    fn zero_copy<P, T>(
        &mut self,
        tag: Tag,
        medium: Medium,
        form: Form,
        value: P,
        held: impl FnOnce(P) -> Held,
    ) -> Result<(Completion, Release<T>), Refused<P>> {
        let reason = match tag.resource.and_then(|resource| self.resources.get(resource)) {
            None => Some(Reason::Resource),
            Some(owned) if owned.medium != medium => Some(Reason::Unsupported),
            Some(_) if !self.report.probed().contains(Feature::ZeroCopySend) => Some(Reason::Unsupported),
            Some(_) => None,
        };
        if let Some(reason) = reason {
            return Err(Refused { reason, value });
        }
        let release = Tag::new(tag.resource, Kind::Other);
        let Some(loan) = self.reserve_operation(release, Shape::Notice) else {
            return Err(Refused {
                reason: Reason::Operations,
                value,
            });
        };
        self.shared.entries[loan.index() as usize].start(loan, Held::default(), |_| ());
        match self.begin_tagged(tag.zero_copy(loan, form), 1, value, held) {
            Ok(send) => {
                let release = Completion::new(Arc::clone(&self.shared), loan, false);
                Ok((send, Release(release, PhantomData)))
            }
            Err(refused) => {
                self.table.withdraw(loan);
                self.shared.entries[loan.index() as usize].reclaim(loan);
                Err(refused)
            }
        }
    }
}

/// The count of the bytes that a zero-copy send on a stream sent, or the failure of the write
/// direction.
fn progress(result: i32, held: &Held) -> io::Result<usize> {
    held.failed
        .map_or_else(|| tcp::count(result), |failed| Err(io::Error::other(failed)))
}

/// Move the payload to the release slot before publishing the send result. Only the MORE bit says
/// that a notice follows.
pub(in crate::driver) fn completed(
    shared: &Shared,
    table: &mut Table<Tag>,
    resources: &mut Resources,
    send: OpId,
    release: u32,
    event: Event,
) {
    let loan = table.release(release).expect("the send reserved the release slot");
    shared.entries[send.index() as usize].update(send, |held| {
        let held = held.as_mut().expect("a send owns its payload until the send result");
        let payload = if matches!(held.payload, Payload::SendTo { .. }) {
            let (result, datagram) = sent_datagram(event.result, held).expect("a datagram send has a message");
            held.payload = Payload::SentTo(result);
            Payload::Lease(datagram.contents)
        } else {
            // The abandoned rule of a stream still needs the length of the payload.
            let len = held.payload.sent_len();
            core::mem::replace(&mut held.payload, Payload::Sent(len))
        };
        shared.entries[loan.index() as usize].update(loan, |slot| {
            slot.as_mut().expect("the send reserved the release slot").payload = payload;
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
        released(shared, table, loan, SendUsage::NoNotice);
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
    released(
        shared,
        table,
        loan,
        if copied { SendUsage::Copied } else { SendUsage::ZeroCopy },
    );
    tcp::after(resources, pending, tag);
}

fn released(shared: &Shared, table: &mut Table<Tag>, loan: OpId, usage: SendUsage) {
    let slot = &shared.entries[loan.index() as usize];
    let result = usage.code();
    match table.complete(loan.user_data(), Event { result, more: false }) {
        Outcome::Ready => slot.publish(loan, result),
        // No caller waits for the payload, so its charge returns here.
        Outcome::Abandoned(_) => drop(slot.reclaim(loan)),
        _ => {}
    }
}
