//! Zero-copy sends on io_uring and epoll for streams and UDP sockets. The send result frees the
//! direction. The release gives the payload back, after a promised notice. A stream that closes
//! with pending notices detaches: its close returns, and a reset ends its wait at the drain limit.

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::io;

#[cfg(movable_io)]
use super::plain::Lent;
use super::tcp::{self, Regions};
use super::udp::{Datagram, fill_send, sent_datagram};
use super::{
    Completion, Consumer, Driver, Ended, Feature, Held, Kind, Medium, Operation, Payload, Reason, Refused, Resource,
    Resources, Shared, Tag, WriteHalf, sys,
};
use crate::buffer::{Buffer as _, Lease};
use crate::clock::NativeClock;
use crate::sync::Arc;
use crate::table::{Event, OpId, Outcome, Shape, Table};
use crate::time::{Deadline, Suspend};
use crate::uring::{Ring, Sqe};

/// Linux 6.1, include/uapi/asm-generic/socket.h.
const SO_ZEROCOPY: i32 = 60;
/// Linux 6.1, include/uapi/asm-generic/errno-base.h and errno.h.
const ENOMEM: i32 = 12;
const EOPNOTSUPP: i32 = 95;

/// Only a socket with a known counter can use the error queue for buffer release.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) enum Socket {
    #[default]
    Fresh,
    Enabled,
    Unavailable,
}

impl Socket {
    pub(super) fn enable(&mut self, fd: super::Borrowed<'_>) -> bool {
        if *self == Self::Fresh {
            // A socket in the memory of a replay has no error queue.
            *self = if !crate::sync::replaying()
                && rssocket::option::set(fd, rssocket::sys::SOL_SOCKET, SO_ZEROCOPY, &1).is_ok()
            {
                Self::Enabled
            } else {
                Self::Unavailable
            };
        }
        *self == Self::Enabled
    }
}

/// Probe both transports. Each real socket must also accept the option before its first send.
pub(super) fn epoll_features() -> super::Features {
    for kind in [rssocket::sys::SOCK_STREAM, rssocket::sys::SOCK_DGRAM] {
        if !tcp::new_socket(rssocket::AF_INET, kind).is_ok_and(|fd| Socket::Fresh.enable(super::borrow(&fd))) {
            return super::Features::NONE;
        }
    }
    super::Features::NONE.with(Feature::ZeroCopySend)
}

/// Only the scalar opcode accepts a fixed buffer on all supported kernels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Form {
    Plain,
    Registered,
    Message,
    EmptyDatagram,
}

impl Form {
    pub(super) fn scalar(bytes: &[u8], ring: Option<&Ring>) -> Self {
        if ring.is_some_and(|ring| ring.registered(bytes.as_ptr().addr() as u64, bytes.len() as u64)) {
            Self::Registered
        } else {
            Self::Plain
        }
    }

    fn datagram(datagram: &Datagram, ring: Option<&Ring>) -> Self {
        if ring.is_none() && datagram.contents.bytes().is_empty() {
            // Send the UDP header without MSG_ZEROCOPY. An empty payload owes no notice.
            Self::EmptyDatagram
        } else if ring.is_none()
            || datagram.ecn.is_some()
            || datagram.segment_size.is_some()
            || datagram.source.is_some()
        {
            Self::Message
        } else {
            Self::scalar(datagram.contents.bytes(), ring)
        }
    }

    /// The entry of the send of `payload` on `fd`.
    pub(in crate::driver) fn entry(self, fd: i32, payload: &mut Payload) -> Sqe {
        match payload {
            Payload::Regions(regions) => self.regions(fd, regions),
            Payload::SendTo { message, datagram } if self == Self::EmptyDatagram => {
                Sqe::send_message(fd, message.send(datagram))
            }
            Payload::SendTo { message, datagram } if self == Self::Message => {
                Sqe::send_message_zc(fd, message.send(datagram))
            }
            Payload::SendTo { message, datagram } => {
                let entry = self.bytes(fd, datagram.contents.bytes());
                match datagram.destination {
                    Some(destination) => {
                        let (name, len) = message.name(destination);
                        entry.destination(name, len)
                    }
                    None => entry,
                }
            }
            Payload::Lease(lease) => self.bytes(fd, lease.bytes()),
            _ => Sqe::nop(),
        }
    }

    /// The entry of the send of `regions` on `fd`: of the first one only, unless the form is a
    /// message.
    pub(super) fn regions(self, fd: i32, regions: &mut Regions) -> Sqe {
        if self == Self::Message {
            Sqe::send_message_zc(fd, regions.message())
        } else {
            self.bytes(fd, regions.leases()[0].bytes())
        }
    }

    fn bytes(self, fd: i32, bytes: &[u8]) -> Sqe {
        let entry = Sqe::send_zc(fd, bytes.as_ptr(), u32::try_from(bytes.len()).unwrap_or(u32::MAX));
        if self == Self::Registered {
            entry.fixed_send()
        } else {
            entry
        }
    }
}

/// Whether the kernel refused a zero-copy send with `result` and took no byte: the pinned pages or
/// the notices of the process are at a limit (`RLIMIT_MEMLOCK`, `optmem_max`), or the socket has
/// kernel TLS. A send queue copies from then on.
pub(super) const fn refused(result: i32) -> bool {
    matches!(result.saturating_neg(), ENOMEM | tcp::ENOBUFS | EOPNOTSUPP)
}

/// How the kernel used a send buffer. Only a release notice reports the copy flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendUsage {
    /// The kernel reported no copy.
    ZeroCopy,
    /// The notice had the copy flag of the kernel. For a datagram, the kernel copied some or all
    /// of the payload. On a stream, Linux also sets the flag for a send whose bytes joined the
    /// packet buffer of an earlier zero-copy send, so the flag there does not prove a copy.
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
            .poll_with(Consumer::Any, cx, |result, held, _| {
                SendUsage::of(result).zip(take(&mut held.payload))
            })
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
    /// when the buffer is free, also after a failed or cancelled send. [`Driver::close_udp`] waits
    /// up to one drain limit for the notices.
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
        let tag = self.tag(Some(writer.as_mut().resource), Kind::SendTo);
        self.zero_copy(
            tag,
            Medium::Udp,
            form,
            datagram,
            fill_send,
            |_, held| match core::mem::take(&mut held.payload) {
                Payload::SentTo(result) => Some(result),
                _ => None,
            },
        )
    }

    /// Request a zero-copy send of the bytes of `lease` on a stream, as [`Driver::send`] sends them.
    /// The first future gives the count of the bytes that went, or the failure of the write
    /// direction. Start the next send after that result: the bytes keep the order of the sends.
    /// The second future gives the copy report and the lease when the kernel no longer uses the
    /// buffer, which for TCP is after the peer acknowledged the bytes. A failed, cancelled, or
    /// dropped send has its release too. [`Driver::close`] does not wait for a release: it
    /// returns, and a reset ends the wait at the drain limit
    /// ([`Config::drain_limit`](super::Config::drain_limit)).
    ///
    /// # Errors
    ///
    /// Returns the lease on refusal. This call needs two free operation slots and one submission.
    /// On [`Reason::Unsupported`], use [`Driver::send`]. On epoll, this includes an adopted
    /// descriptor or a socket that refuses `SO_ZEROCOPY`.
    pub fn send_zero_copy<'a, W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &'a mut W,
        lease: Lease,
    ) -> Result<ZeroCopy<'a>, Refused<Lease>> {
        let form = Form::scalar(lease.bytes(), self.queue.as_ring());
        let tag = self.tag(Some(writer.as_mut().resource), Kind::Send);
        let fill = |lease, held: &mut Held| held.payload = Payload::Lease(lease);
        self.zero_copy(tag, Medium::Stream, form, lease, fill, progress)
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
        let tag = self.tag(Some(writer.as_mut().resource), Kind::Vectored);
        let fill = |regions, held: &mut Held| held.payload = Payload::Regions(regions);
        self.zero_copy(tag, Medium::Stream, Form::Message, regions, fill, progress)
    }

    /// Reserves the release slot, then starts the send of `tag` on a resource of `medium`. A refusal
    /// changes nothing.
    fn zero_copy<'a, P, T, U>(
        &mut self,
        tag: Tag,
        medium: Medium,
        form: Form,
        value: P,
        fill: impl FnOnce(P, &mut Held),
        output: fn(i32, &mut Held) -> Option<U>,
    ) -> Result<(Operation<'a, U>, Release<T>), Refused<P>> {
        let reason = match tag.resource.and_then(|resource| self.resources.get(resource)) {
            None => Some(Reason::Resource),
            Some(owned) if owned.medium != medium => Some(Reason::Unsupported),
            Some(_) if !self.report.probed().contains(Feature::ZeroCopySend) => Some(Reason::Unsupported),
            Some(owned) => {
                if self.queue.as_ring().is_none()
                    && !owned
                        .fd
                        .as_ref()
                        .is_some_and(|fd| owned.zero_copy.enable(super::borrow(fd)))
                {
                    Some(Reason::Unsupported)
                } else {
                    None
                }
            }
        };
        if let Some(reason) = reason {
            return Refused::err(reason, value);
        }
        let release = Tag::new(tag.resource, Kind::Other);
        let Some(loan) = self.reserve_operation(release, Shape::Notice) else {
            return Refused::err(Reason::Operations, value);
        };
        self.shared.entries[loan.index() as usize].start(loan).fill();
        match self.begin_tagged(tag.zero_copy(loan, form), 1, value, fill, output) {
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
fn progress(result: i32, held: &mut Held) -> Option<io::Result<usize>> {
    Some(match held.failed {
        None => tcp::count(result),
        Some(failed) => Err(failed.into()),
    })
}

/// Move the payload to the release slot before publishing the send result. Only the MORE bit says
/// that a notice follows.
pub(in crate::driver) fn completed(
    shared: &Shared,
    table: &mut Table<Tag>,
    resources: &mut Resources,
    send: OpId,
    tag: Tag,
    event: Event,
) {
    let loan = table.release(tag.release).expect("the send reserved the release slot");
    shared.entries[send.index() as usize].update(send, |held| {
        let held = held.as_mut().expect("a send owns its payload until the send result");
        shared.entries[loan.index() as usize].update(loan, |slot| {
            let slot = slot.as_mut().expect("the send reserved the release slot");
            let release = &mut slot.payload;
            if let Payload::Regions(regions) = &mut held.payload
                && tag.kind == Kind::Queued
            {
                // Keep the two queue arrays in rotation. A failed result with MORE still needs
                // its backing. A partial result leaves the unsent suffix first in the queue.
                held.copied = usize::try_from(event.result).unwrap_or_else(|_| regions.total());
                slot.copied = held.copied;
                regions.take_prefix(held.copied, |lease| match release {
                    Payload::Gather { leases, .. } => leases.push(lease),
                    _ => *release = Payload::Lease(lease),
                });
            } else if matches!(held.payload, Payload::SendTo { .. }) {
                let (result, datagram) = sent_datagram(event.result, held).expect("a datagram send has a message");
                held.payload = Payload::SentTo(result);
                *release = Payload::Lease(datagram.contents);
            } else {
                let len = held.payload.sent_len();
                *release = core::mem::replace(&mut held.payload, Payload::Sent(len));
            }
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
    let usage = if copied { SendUsage::Copied } else { SendUsage::ZeroCopy };
    #[cfg(movable_io)]
    if tag.lent() {
        shared.entries[loan.index() as usize].update(loan, |slot| {
            if let Some(Held {
                copied: bytes,
                payload: Payload::Lent(lent),
                ..
            }) = slot
            {
                lent.notified(*bytes, copied);
            }
        });
        return released(shared, table, loan, usage);
    }
    let socket = tag
        .resource
        .and_then(|resource| resources.get(resource))
        .expect("the descriptor lives through the last notice");
    socket.running -= 1;
    let mut bytes = 0;
    shared.entries[loan.index() as usize].update(loan, |slot| {
        bytes = slot.as_ref().map_or(0, |slot| slot.copied);
    });
    socket.directions.released(bytes, copied);
    released(shared, table, loan, usage);
    tcp::after(resources, pending, tag.resource);
}

/// Ends the release slot `loan` of a send with `usage`.
pub(super) fn released(shared: &Shared, table: &mut Table<Tag>, loan: OpId, usage: SendUsage) {
    let slot = &shared.entries[loan.index() as usize];
    let result = usage.code();
    match table.complete(loan.user_data(), Event { result, more: false }) {
        Outcome::Ready => slot.publish(loan, result),
        // No caller waits for the payload, so its charge returns here.
        Outcome::Abandoned(_) => drop(slot.reclaim(loan)),
        _ => {}
    }
}

/// A socket that waits for its last notice with no owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Orphan {
    /// A socket of the driver.
    Driver(Resource),
    /// A movable stream, by the last release slot of its send queue. The peer acknowledges its bytes
    /// last, so no earlier slot waits for the peer when this one ended.
    #[cfg(movable_io)]
    Movable(OpId),
}

/// How a closed stream waits for its peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Detachment {
    Waits,
    /// A notice came since the last drain limit.
    Released,
    /// A reset ended the wait.
    Reset,
}

impl Detachment {
    /// A notice came: the stream gets a new drain limit.
    pub(super) const fn released(&mut self) {
        if matches!(self, Self::Waits) {
            *self = Self::Released;
        }
    }

    /// Whether a notice came since the last call.
    pub(super) const fn take_released(&mut self) -> bool {
        let released = matches!(self, Self::Released);
        if released {
            *self = Self::Waits;
        }
        released
    }

    /// Marks the reset. Gives `false` after the first one.
    pub(super) const fn reset(&mut self) -> bool {
        !matches!(core::mem::replace(self, Self::Reset), Self::Reset)
    }
}

/// TCP and UDP drain deadlines. Each socket keeps its descriptor until its last notice.
#[derive(Debug)]
pub(super) struct Detached {
    limit: Duration,
    suspend: Suspend,
    /// The clock starts at the first close with a pending notice.
    clock: Option<NativeClock>,
    /// Each entry keeps its close order across renewals. Only the deadline moves.
    /// A deadline beyond the last instant of the clock is None.
    waiting: VecDeque<(Orphan, Option<Deadline>, u64)>,
    order: u64,
    /// The closes that detached a stream.
    pub(super) drains: u32,
    /// The resets that ended the wait of a detached stream for its peer.
    pub(super) resets: u32,
}

impl Detached {
    pub(super) const fn new((limit, suspend): (Duration, Suspend)) -> Self {
        Self {
            limit,
            suspend,
            clock: None,
            waiting: VecDeque::new(),
            order: 0,
            drains: 0,
            resets: 0,
        }
    }

    /// Counts a close that detached a stream.
    pub(super) const fn count(&mut self) {
        self.drains = self.drains.saturating_add(1);
    }
}

impl Driver {
    /// The close of the stream `orphan` returns while its release notices wait. Half-close it on
    /// `fd`, so that the peer reads each byte and then the end of the stream, and give it its
    /// drain limit. With no clock or no memory for its entry, reset it now.
    pub(super) fn detach(&mut self, orphan: Orphan, fd: i32) {
        half_close(fd);
        self.detached.count();
        if !self.schedule_drain(orphan) {
            self.reset(orphan);
        }
    }

    /// Detaches the closed movable stream whose send queue has the last release slot `loan`.
    #[cfg(movable_io)]
    pub(super) fn detach_lent(&mut self, loan: OpId) {
        if let Some((fd, true)) = self.leave(loan) {
            self.detach(Orphan::Movable(loan), fd);
        }
    }

    /// Marks the movable stream whose send queue has the release slot `loan` as closed. Gives its
    /// socket, and whether this is the first mark.
    #[cfg(movable_io)]
    fn leave(&self, loan: OpId) -> Option<(i32, bool)> {
        self.lent_queue(loan, |lent| {
            lent.detachment(|fd, detachment| {
                let open = detachment.is_none();
                detachment.get_or_insert(Detachment::Waits);
                (fd, open)
            })
        })
    }

    /// What `look` gives for the release slot `loan` of a movable send queue, while its notice
    /// waits.
    #[cfg(movable_io)]
    fn lent_queue<T>(&self, loan: OpId, look: impl FnOnce(&Lent) -> Option<T>) -> Option<T> {
        let mut found = None;
        if self.table.releases_at(loan) {
            self.hold(loan, |held| {
                if let Payload::Lent(lent) = &held.payload {
                    found = look(lent);
                }
            });
        }
        found
    }

    /// Applies `change` to the state of the closed movable stream with the release slot `loan`.
    #[cfg(movable_io)]
    fn detachment(&self, loan: OpId, change: impl FnOnce(&mut Detachment) -> bool) -> bool {
        self.lent_queue(loan, |lent| {
            lent.detachment(|_, detachment| detachment.as_mut().map(change))?
        })
        .unwrap_or(false)
    }

    /// Whether `orphan` waits for its peer. A socket that ended or that a reset ended does not.
    fn draining(&self, orphan: Orphan) -> bool {
        match orphan {
            Orphan::Driver(resource) => self.resources.draining(resource),
            #[cfg(movable_io)]
            Orphan::Movable(loan) => self.detachment(loan, |detachment| *detachment != Detachment::Reset),
        }
    }

    /// Whether a release notice of `orphan` came since the last call.
    fn take_released(&mut self, orphan: Orphan) -> bool {
        match orphan {
            Orphan::Driver(resource) => self
                .resources
                .get(resource)
                .is_some_and(|owned| owned.directions.take_released()),
            #[cfg(movable_io)]
            Orphan::Movable(loan) => self.detachment(loan, Detachment::take_released),
        }
    }

    /// The UDP socket that `orphan` is. Its close waits for the notices.
    fn udp(&self, orphan: Orphan) -> Option<Resource> {
        match orphan {
            Orphan::Driver(resource) => self
                .resources
                .slot(resource)
                .is_some_and(|owned| owned.medium == Medium::Udp)
                .then_some(resource),
            #[cfg(movable_io)]
            Orphan::Movable(_) => None,
        }
    }

    /// A single deadline per socket. Failure applies the limit immediately.
    pub(super) fn schedule_drain(&mut self, orphan: Orphan) -> bool {
        // A full list first drops the streams that ended, so it has at most one entry for each
        // resource slot.
        if self.detached.waiting.len() == self.detached.waiting.capacity() {
            let mut waiting = core::mem::take(&mut self.detached.waiting);
            waiting.retain(|&(orphan, ..)| self.draining(orphan));
            self.detached.waiting = waiting;
        }
        let detached = &mut self.detached;
        if detached.clock.is_none() {
            detached.clock = NativeClock::new(detached.suspend).ok();
        }
        let Some(clock) = detached.clock else {
            return false;
        };
        // A limit after the last instant of the clock never comes: only budget pressure and
        // teardown reset then.
        let limit = clock.now().checked_add(detached.limit).ok().map(Deadline::at);
        if detached.waiting.try_reserve(1).is_err() {
            return false;
        }
        let Some(order) = detached.order.checked_add(1) else {
            return false;
        };
        detached.order = order;
        detached.waiting.push_back((orphan, limit, order));
        true
    }

    /// Budget pressure: an admission of this driver lacked `amount` units of its budget. Resets
    /// detached streams, oldest first, until the payloads of their pending notices hold `amount`
    /// bytes. A reset releases no charge, so the admission still refuses. Each notice that
    /// follows gives its payload back.
    pub(crate) fn relieve(&mut self, amount: u64) {
        let mut room = 0_u64;
        for _ in 0..self.detached.waiting.len() {
            if room >= amount {
                break;
            }
            // Drain deadlines can renew. Only a budget refusal needs the original close order.
            let oldest = self
                .detached
                .waiting
                .iter()
                .filter(|&&(orphan, ..)| self.udp(orphan).is_none() && self.draining(orphan))
                .min_by_key(|&&(_, _, order)| order);
            let Some(&(orphan, ..)) = oldest else {
                break;
            };
            room = room.saturating_add(self.pending_bytes(orphan));
            self.reset(orphan);
        }
    }

    /// The bytes of the payloads of `orphan` that wait for a release notice. It reads each
    /// operation slot, on the refusal path only.
    fn pending_bytes(&self, orphan: Orphan) -> u64 {
        #[cfg(movable_io)]
        let queue = match orphan {
            Orphan::Driver(_) => None,
            Orphan::Movable(loan) => self.lent_queue(loan, |lent| Some(Arc::clone(lent.queue()))),
        };
        let mut bytes = 0_u64;
        for (loan, tag) in self.table.releases() {
            self.hold(loan, |held| {
                let waits = match (orphan, &held.payload) {
                    #[cfg(movable_io)]
                    (Orphan::Movable(_), Payload::Lent(lent)) => {
                        queue.as_ref().is_some_and(|queue| Arc::ptr_eq(queue, lent.queue()))
                    }
                    (Orphan::Driver(resource), _) => tag.resource == Some(resource),
                    #[cfg(movable_io)]
                    _ => false,
                };
                if waits {
                    bytes = bytes.saturating_add(held.payload.sent_len() as u64);
                }
            });
        }
        bytes
    }

    /// Wake the owner at the next TCP or UDP drain deadline.
    pub(crate) fn drain_until(&self) -> Option<crate::clock::Until> {
        let &(_, deadline, _) = self.detached.waiting.front()?;
        crate::clock::Until::checked(deadline?.instant(), self.detached.clock?)
    }

    /// End the UDP close wait at its deadline. Reset a detached stream only after a full
    /// period without a release. Return the earliest remaining deadline.
    #[inline(always)]
    pub(super) fn drain_detached(&mut self) -> Option<Deadline> {
        if self.detached.waiting.is_empty() {
            return None;
        }
        self.drain_each_detached()
    }

    /// The work of [`drain_detached`](Self::drain_detached) for a list with a stream.
    #[inline(never)]
    fn drain_each_detached(&mut self) -> Option<Deadline> {
        let now = self.detached.clock?.now();
        while let Some(&(orphan, deadline, order)) = self.detached.waiting.front() {
            let waits = self.draining(orphan);
            // An instant of the clock of the limit always compares.
            if waits && !deadline.is_some_and(|deadline| deadline.is_reached(now).unwrap_or(true)) {
                return deadline;
            }
            self.detached.waiting.pop_front();
            if !waits {
                continue;
            }
            if let Some(resource) = self.udp(orphan) {
                self.end_udp_wait(resource);
            } else if self.take_released(orphan) {
                // The new limit is the latest one, and the place of the old entry holds it.
                let limit = now.checked_add(self.detached.limit).ok().map(Deadline::at);
                self.detached.waiting.push_back((orphan, limit, order));
            } else {
                self.reset(orphan);
            }
        }
        None
    }

    /// Teardown waits for no peer: it closes each stream that still waits for a release notice,
    /// and resets it. A stream whose close still waits for an operation detaches at its end.
    pub(super) fn reset_waiting(&mut self) {
        for index in 0..self.resources.slots.len() {
            let Some((resource, owned)) = self.resources.at(index) else {
                continue;
            };
            if owned.medium != Medium::Stream || owned.running == 0 || !owned.used() {
                continue;
            }
            if owned.directions.detach() {
                self.detached.count();
            }
            self.reset(Orphan::Driver(resource));
        }
        #[cfg(movable_io)]
        for index in 0..self.shared.entries.len() {
            let loan = u32::try_from(index).ok().and_then(|index| self.table.release(index));
            if let Some(loan) = loan
                && let Some((_, open)) = self.leave(loan)
            {
                if open {
                    self.detached.count();
                }
                self.reset(Orphan::Movable(loan));
            }
        }
    }

    /// Ends the wait of the detached stream `orphan` for its peer, one time. `connect` with
    /// `AF_UNSPEC` purges its send queue, and its release notices then come with no peer. A reset
    /// is not a release: each notice is still the terminal event of its buffer.
    pub(super) fn reset(&mut self, orphan: Orphan) {
        let socket = match orphan {
            Orphan::Driver(resource) => self
                .resources
                .get(resource)
                .and_then(|owned| owned.number().filter(|_| owned.directions.reset())),
            #[cfg(movable_io)]
            Orphan::Movable(loan) => self.lent_queue(loan, |lent| {
                lent.detachment(|fd, detachment| detachment.as_mut()?.reset().then_some(fd))?
            }),
        };
        if let Some(fd) = socket {
            disconnect(fd);
            self.detached.resets = self.detached.resets.saturating_add(1);
        }
    }
}

/// Ends the write side of the stream socket `fd`, after the bytes that it holds.
#[expect(unsafe_code, reason = "the call takes only a descriptor")]
fn half_close(fd: i32) {
    // SAFETY: the call reads no memory. A stream that its peer reset has no write side to end.
    let _ended = unsafe { sys::shutdown(fd, rssocket::sys::SHUT_WR) };
}

/// Ends the connection of the stream socket `fd`, and keeps the descriptor.
#[expect(unsafe_code, reason = "the call reads the address, which lives during it")]
fn disconnect(fd: i32) {
    // An address whose family is `AF_UNSPEC`, which is 0.
    let unspecified = [0_u8; 16];
    // SAFETY: `unspecified` holds 16 bytes during the call. A socket with no connection stays so.
    let _ended = unsafe { sys::connect(fd, unspecified.as_ptr().cast(), 16) };
}
