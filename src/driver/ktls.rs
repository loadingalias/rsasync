//! Kernel TLS on a stream: the install of the keys of a direction, the send of a record with its
//! content type, and the receive of a record. The kernel calls are those of [`crate::ktls`]. None of
//! them waits, and each one runs on the thread of its caller.
//!
//! Each other operation of a stream carries application data. A record goes alone in the send queue
//! ([`super::range`]). A receive that meets a record of another type gives `EIO` and leaves the
//! record in the socket, and a second call takes it with its type ([`record`]).

#[cfg(movable_io)]
use core::sync::atomic::Ordering;
use std::io;
#[cfg(movable_io)]
use std::os::fd::AsFd as _;
use std::os::fd::BorrowedFd;

use rssocket::option;
use rssocket::sys::{IPPROTO_TCP, TCP_ULP};

#[cfg(movable_io)]
use super::plain::{self, PlainFd, QueueHandle};
use super::range::Part;
use super::tcp::{self, ReadHalf, WriteHalf};
use super::{Driver, Reason, Refused, Resource, borrow};
use crate::buffer::{Backing, Buffer as _, Lease, WriteLoan};
use crate::ktls::{self, ContentType, Direction, Keys};

/// The most bytes of the content of one record (RFC 8446, section 5.1).
const RECORD_BYTES_MAX: usize = 1 << 14;

/// `EIO`, of a plain receive that met a record that is not application data.
const EIO: i32 = 5;

/// The output of a receive of a record: the bytes with their content type, or `None` at the end of
/// the stream.
pub(crate) type ReceivedRecord = io::Result<Option<(Backing, ContentType)>>;

impl Driver {
    /// Installs `keys` in the kernel for each record that `writer` sends from now on, as
    /// [`ktls::install`] does. `sequence` is the sequence number of the first one. The kernel then
    /// seals the bytes of each send, of the send queue, and of a file range as application data.
    ///
    /// Each earlier byte must go first: take the result of each send, and wait for the send queue
    /// with [`Driver::poll_settled`]. For a key update, send the KeyUpdate with
    /// [`Driver::admit_record`], wait for it in the same way, and install the next keys.
    ///
    /// The kernel makes no zero-copy send on a stream with kernel TLS. The send queue then copies,
    /// and [`Driver::send_zero_copy`] gives `EOPNOTSUPP`.
    ///
    /// # Errors
    ///
    /// `ResourceBusy` while a send runs, while the send queue holds bytes, or while a zero-copy send
    /// waits for its release. `NotFound` for a stream of another driver. Else each error of
    /// [`ktls::install`], and the direction stays as it was.
    pub fn install_send_keys<W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &mut W,
        keys: &Keys,
        sequence: u64,
    ) -> io::Result<()> {
        self.install(writer.as_mut().resource, Direction::Send, keys, sequence)
    }

    /// Installs `keys` in the kernel for each record that `reader` receives from now on, as
    /// [`ktls::install`] does. `sequence` is the sequence number of the first one. The kernel then
    /// opens each record, and [`Driver::received_record`] gives its content type.
    ///
    /// The kernel cannot open a record whose bytes the driver holds. So before the install, receive
    /// each record with [`Driver::recv`] in its exact size, the header of 5 bytes and then the body,
    /// and open it with your own record layer. The driver then holds no byte after a record, and the
    /// install takes the sequence number of the next one.
    ///
    /// A selected receive can take bytes after the record, and on io_uring the stream then receives
    /// ahead. The install gives `ResourceBusy`. Receive and open the next record in its exact size,
    /// which takes the bytes of the driver first, and install after it. This receive can wait for the
    /// peer, so first send what the peer waits for.
    ///
    /// # Errors
    ///
    /// `ResourceBusy` while the driver holds bytes of the stream or receives ahead, while a receive
    /// runs or waits, or while a zero-copy send runs or waits for its release. `NotFound` for a stream
    /// of another driver. Else each error of [`ktls::install`], and the direction stays as it was.
    pub fn install_receive_keys<R: AsMut<ReadHalf> + ?Sized>(
        &mut self,
        reader: &mut R,
        keys: &Keys,
        sequence: u64,
    ) -> io::Result<()> {
        self.install(reader.as_mut().resource, Direction::Receive, keys, sequence)
    }

    fn install(&mut self, resource: Resource, direction: Direction, keys: &Keys, sequence: u64) -> io::Result<()> {
        let owned = self.resources.get(resource).ok_or(io::ErrorKind::NotFound)?;
        let fd = owned.fd.as_ref().ok_or(io::ErrorKind::NotFound)?;
        // With keys, the socket gives a release notice in another form.
        if owned.running > 0 || !owned.directions.take_keys(direction, &self.table) {
            return Err(io::ErrorKind::ResourceBusy.into());
        }
        ktls::install(borrow(fd), direction, keys, sequence)
    }

    /// Admits the bytes of `lease` to the send queue of `writer` as records of `content_type`, such
    /// as an alert, after each byte that the queue admitted before them. [`Driver::admit`] gives the
    /// rules of the queue. A record counts as one region. Gives the offset after its last byte. A
    /// lease with no byte sends no record.
    ///
    /// # Errors
    ///
    /// A refusal returns the lease, with the reasons of [`Driver::admit`].
    /// [`Reason::Unsupported`] also means that the send direction has no keys in the kernel, which
    /// would send the bytes as they are. The first record or file range of a queue also gives
    /// [`Reason::Budget`] or [`Reason::Allocation`] when the memory of their list is refused.
    pub fn admit_record<W: AsMut<WriteHalf> + ?Sized>(
        &mut self,
        writer: &mut W,
        content_type: ContentType,
        lease: Lease,
    ) -> Result<u64, Refused<Lease>> {
        let resource = writer.as_mut().resource;
        let reason = match self.resources.borrow(resource) {
            None => Reason::Resource,
            Some(socket) if !seals(socket) => Reason::Unsupported,
            Some(_) => {
                return self
                    .admit_part(resource, Part::Record(content_type, lease))
                    .map_err(refused_record);
            }
        };
        Refused::err(reason, lease)
    }

    /// The bytes and the content type of the record that `received` gives: the output of
    /// [`Driver::recv_selected`] on `reader`, whose receive direction has its keys in the kernel.
    /// Gives `None` at the end of the stream.
    ///
    /// The bytes are of one record, or of several records of one type. A selected receive takes
    /// application data, and fails at each other record. This call then takes that record, with no
    /// wait, into a new buffer of 16 KiB. After a KeyUpdate, install the next keys with
    /// [`Driver::install_receive_keys`]. An end of the stream with no `close_notify` alert before it
    /// can be the work of an attacker, who cut the stream.
    ///
    /// # Errors
    ///
    /// `InvalidData` when the receive direction has no keys in the kernel: nothing opened the bytes,
    /// so the call drops them. [`ktls::Refused::KeyExpired`] while the direction waits for its next
    /// keys ([`ktls::Refused::of`]). Else the error of the receive, such as `EBADMSG` for a record
    /// that does not open.
    pub fn received_record<R: AsMut<ReadHalf> + ?Sized>(
        &mut self,
        reader: &mut R,
        received: io::Result<Backing>,
    ) -> ReceivedRecord {
        let owned = self.resources.get(reader.as_mut().resource);
        let owned = owned.ok_or(io::ErrorKind::NotFound)?;
        let fd = owned.fd.as_ref().ok_or(io::ErrorKind::NotFound)?;
        record(borrow(fd), &mut owned.opens, received)
    }
}

/// Whether `socket` has the protocol `tls`, with or without keys. The kernel makes no zero-copy
/// send on such a socket.
pub(super) fn attached(socket: BorrowedFd<'_>) -> bool {
    // The option is the name of the protocol, or no byte.
    option::get::<u8>(socket, IPPROTO_TCP, TCP_ULP).is_ok_and(|first| first != 0)
}

/// Whether the kernel seals the records that `socket` sends.
fn seals(socket: BorrowedFd<'_>) -> bool {
    matches!(ktls::installed(socket, Direction::Send), Ok(true))
}

/// The refusal of the lease of a record.
fn refused_record(refused: Refused<Part>) -> Refused<Lease> {
    refused.map(|part| part.into_lease().expect("a refusal gives the part back"))
}

/// Sends the next bytes of a record of `content_type` on `socket`, with no wait. Gives their count,
/// which is 0 when the socket has no room, or the negated `errno`.
pub(super) fn send(socket: BorrowedFd<'_>, content_type: ContentType, lease: &Lease) -> i32 {
    // At most `i32::MAX` bytes, so that the count fits the result of an operation.
    let bytes = lease.bytes();
    let bytes = &bytes[..bytes.len().min(i32::MAX.cast_unsigned() as usize)];
    match ktls::send(socket, content_type, bytes) {
        Ok(sent) => i32::try_from(sent).expect("the kernel took at most `i32::MAX` bytes"),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => 0,
        Err(error) => tcp::errno(&error),
    }
}

/// [`Driver::received_record`] for `socket`. `opens` tells that the kernel opens the records that
/// the stream receives. The first bytes ask the kernel for it, one time.
fn record(socket: BorrowedFd<'_>, opens: &mut bool, received: io::Result<Backing>) -> ReceivedRecord {
    let empty = match received {
        Ok(buffer) if buffer.initialized() > 0 => {
            *opens = *opens || ktls::installed(socket, Direction::Receive)?;
            return if *opens {
                Ok(Some((buffer, ContentType::APPLICATION_DATA)))
            } else {
                Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "the receive direction has no kernel TLS",
                ))
            };
        }
        // The end of the stream, or an empty record that a record of another type follows.
        Ok(empty) => Ok(empty),
        Err(error) if error.raw_os_error() == Some(EIO) => Err(error),
        Err(error) => return Err(error),
    };
    let buffer = crate::memory::room(RECORD_BYTES_MAX).map_err(|_| io::ErrorKind::OutOfMemory)?;
    let mut loan = WriteLoan::new(Backing::from(buffer));
    let mut taken = Ok(None);
    let _count = loan.fill_with(|spare| match ktls::recv(socket, spare) {
        Ok(Some((bytes, content_type))) => {
            taken = Ok(Some(content_type));
            bytes
        }
        Ok(None) => &mut [],
        Err(error) => {
            taken = Err(error);
            &mut []
        }
    });
    match taken {
        // No record of another type is there, so the first receive told all.
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
            empty.map(|empty| Some((empty, ContentType::APPLICATION_DATA)))
        }
        taken => Ok(taken?.map(|content_type| (loan.into_inner(), content_type))),
    }
}

// The calls of a movable stream, whose descriptor and directions no driver owns.

/// Installs `keys` for `direction` of the movable stream `socket`, as [`Driver::install_send_keys`]
/// and [`Driver::install_receive_keys`] do. `free` tells that the direction holds nothing.
#[cfg(movable_io)]
pub(crate) fn install_plain(
    socket: &PlainFd,
    direction: Direction,
    free: bool,
    keys: &Keys,
    sequence: u64,
) -> io::Result<()> {
    if free {
        ktls::install(socket.as_fd(), direction, keys, sequence)
    } else {
        Err(io::ErrorKind::ResourceBusy.into())
    }
}

#[cfg(movable_io)]
impl QueueHandle {
    /// Admits a record, as [`Driver::admit_record`] does.
    pub(crate) fn admit_record(
        &self,
        driver: &mut Driver,
        socket: &PlainFd,
        write: &plain::Direction,
        (content_type, lease): (ContentType, Lease),
    ) -> Result<u64, Refused<Lease>> {
        if !seals(socket.as_fd()) {
            return Refused::err(Reason::Unsupported, lease);
        }
        self.admit_part(driver, socket, write, Part::Record(content_type, lease))
            .map_err(refused_record)
    }
}

/// The record that `received` gives on the movable stream `socket`, as [`Driver::received_record`]
/// gives it.
#[cfg(movable_io)]
pub(crate) fn plain_record(socket: &PlainFd, received: io::Result<Backing>) -> ReceivedRecord {
    // Ordering: `Relaxed`: the receives of a stream follow one another, and a fact that was found
    // stays true.
    let mut opens = socket.opens.load(Ordering::Relaxed);
    let record = record(socket.as_fd(), &mut opens, received);
    socket.opens.store(opens, Ordering::Relaxed);
    record
}
