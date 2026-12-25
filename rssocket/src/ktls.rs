//! Kernel TLS (kTLS) on a TCP socket that the caller owns, on Linux.
//!
//! After its own TLS 1.3 handshake, the caller installs the record layer of each direction in the
//! kernel with [`install`]: the key, the IV, and the sequence number of the next record. The
//! kernel, or a network card with TLS offload, then seals and opens each record. The crate does no
//! handshake and no key schedule.
//!
//! - [`install`] also installs the next keys of a key update, where the kernel takes them.
//!   [`installed`] tells whether a direction has keys.
//! - [`send`] and [`recv`] carry the content type of each record, so an alert or a KeyUpdate is a
//!   record of its own. Each one is one system call with no wait. A plain write sends application
//!   data.
//! - [`probe`] gives what the kernel takes: each suite and direction, and the key update of each
//!   direction. Install kTLS on a direction only where the kernel takes its suite and its key
//!   update. Else a key update of the peer ends the connection. A refused direction stays plain, and
//!   the caller keeps its own record layer for it.
//! - [`sessions`] gives the kTLS sessions of the network namespace that run now, in software and in
//!   a device.
//!
//! A process with no privilege cannot load the `tls` module of the kernel. Load it at boot, for
//! example with a file in `/etc/modules-load.d/` that names `tls`.
//!
//! The kernel seals the records, an exception of the dependency contract of the family. So the
//! module needs the `ktls` feature, which is off by default.
//!
//! Two connected sockets of one process, each with the keys of the other, exchange records:
//!
//! ```
//! # fn main() -> std::io::Result<()> {
//! use std::io::Write as _;
//! use std::mem::MaybeUninit;
//! use std::net::{TcpListener, TcpStream};
//! use std::os::fd::AsFd;
//!
//! use rssocket::ktls::{ContentType, Direction, Keys, install, probe, recv};
//!
//! let support = probe()?;
//! let listener = TcpListener::bind("127.0.0.1:0")?;
//! let mut client = TcpStream::connect(listener.local_addr()?)?;
//! let (server, _) = listener.accept()?;
//!
//! // The keys and the IV of the client's traffic, from the key schedule of the handshake, and the
//! // sequence number of the first record that the kernel seals.
//! let keys = Keys::Aes128Gcm { key: [0x11; 16], iv: [0x22; 12] };
//! if !support.suite(keys.suite()).send || !support.suite(keys.suite()).receive {
//!     return Ok(()); // This kernel keeps the suite with the caller's own record layer.
//! }
//! install(client.as_fd(), Direction::Send, &keys, 0)?;
//! install(server.as_fd(), Direction::Receive, &keys, 0)?;
//!
//! // A plain write sends application data. A peek waits until the kernel opens the record.
//! client.write_all(b"hello")?;
//! server.peek(&mut [0])?;
//! let mut buffer = [MaybeUninit::uninit(); 64];
//! let (bytes, content_type) = recv(server.as_fd(), &mut buffer)?.expect("the stream is open");
//! assert_eq!((&*bytes, content_type), (&b"hello"[..], ContentType::APPLICATION_DATA));
//! # Ok(())
//! # }
//! ```

use core::ffi::c_int;
use core::mem::MaybeUninit;
use core::net::Ipv4Addr;
use core::ptr;
use core::sync::atomic::{Ordering, compiler_fence};
use core::time::Duration;
use std::fs;
use std::io;
use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd};

use crate::sys::{
    self, EBUSY, EEXIST, EINTR, EINVAL, EKEYEXPIRED, ENOENT, ENOPROTOOPT, EOPNOTSUPP, IPPROTO_TCP, IoVec, MSG_DONTWAIT,
    MSG_NOSIGNAL, MsgHdr, TCP_ULP, TLS_1_3_VERSION, TLS_CIPHER_AES_GCM_128, TLS_CIPHER_AES_GCM_256,
    TLS_CIPHER_CHACHA20_POLY1305, TLS_RX, TLS_TX, TlsCryptoInfo, TlsCryptoInfoAesGcm128, TlsCryptoInfoAesGcm256,
    TlsCryptoInfoChaCha20Poly1305,
};
use crate::{Control, option};

#[cfg(test)]
mod tests;

/// A TLS 1.3 cipher suite that rustls negotiates. The kernel can also take a CCM suite, which no
/// binding of the family uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Suite {
    /// `TLS_AES_128_GCM_SHA256`.
    Aes128Gcm,
    /// `TLS_AES_256_GCM_SHA384`.
    Aes256Gcm,
    /// `TLS_CHACHA20_POLY1305_SHA256`.
    ChaCha20Poly1305,
}

impl Suite {
    /// Each suite, in the order of [`Support::suites`].
    pub const ALL: [Self; 3] = [Self::Aes128Gcm, Self::Aes256Gcm, Self::ChaCha20Poly1305];
}

/// The traffic key and IV of one direction ([RFC 8446, section 7.3](https://www.rfc-editor.org/rfc/rfc8446.html#section-7.3)).
/// The caller owns them and their lifetime. The crate copies them only during an [`install`].
pub enum Keys {
    /// The key and the IV of `TLS_AES_128_GCM_SHA256`.
    Aes128Gcm {
        /// The traffic key.
        key: [u8; 16],
        /// The traffic IV.
        iv: [u8; 12],
    },
    /// The key and the IV of `TLS_AES_256_GCM_SHA384`.
    Aes256Gcm {
        /// The traffic key.
        key: [u8; 32],
        /// The traffic IV.
        iv: [u8; 12],
    },
    /// The key and the IV of `TLS_CHACHA20_POLY1305_SHA256`.
    ChaCha20Poly1305 {
        /// The traffic key.
        key: [u8; 32],
        /// The traffic IV.
        iv: [u8; 12],
    },
}

impl Keys {
    /// The suite of the keys.
    #[must_use]
    pub const fn suite(&self) -> Suite {
        match self {
            Self::Aes128Gcm { .. } => Suite::Aes128Gcm,
            Self::Aes256Gcm { .. } => Suite::Aes256Gcm,
            Self::ChaCha20Poly1305 { .. } => Suite::ChaCha20Poly1305,
        }
    }
}

impl core::fmt::Debug for Keys {
    /// Names the suite and never the key or the IV.
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Keys")
            .field("suite", &self.suite())
            .finish_non_exhaustive()
    }
}

/// A direction of a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Direction {
    /// The records that the socket sends.
    Send,
    /// The records that the socket receives.
    Receive,
}

impl Direction {
    /// The option of the crypto state of the direction.
    const fn option(self) -> c_int {
        match self {
            Self::Send => TLS_TX,
            Self::Receive => TLS_RX,
        }
    }
}

/// The content type of a TLS record ([RFC 8446, section 5.1](https://www.rfc-editor.org/rfc/rfc8446.html#section-5.1)).
/// On the wire each kTLS record has the outer type application data, and this type is in the
/// sealed bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ContentType(pub u8);

impl ContentType {
    /// `alert` (21).
    pub const ALERT: Self = Self(21);
    /// `handshake` (22), for example a KeyUpdate.
    pub const HANDSHAKE: Self = Self(22);
    /// `application_data` (23).
    pub const APPLICATION_DATA: Self = Self(23);
}

/// Why the kernel refused a kTLS call, as the payload of its `io::Error`. A refused install leaves
/// the direction as it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// The kernel has no `tls` module (`ENOENT` at the install of the upper-layer protocol). A
    /// process with no privilege cannot load it. Load it at boot, for example with a file in
    /// `/etc/modules-load.d/` that names `tls`. The socket stays plain.
    NoModule,
    /// The kernel does not take this suite on this direction (`EINVAL`, `ENOENT`, or `EOPNOTSUPP` at
    /// the install of the keys). The direction stays plain: keep it with your own record layer.
    Suite,
    /// The direction has keys, and the kernel takes no next keys (`EBUSY`): it has no key update
    /// on this direction. [`probe`] reports this before a connection starts.
    NoKeyUpdate,
    /// The peer sent a KeyUpdate, and the receive direction waits for its next keys
    /// (`EKEYEXPIRED`). Install them with [`install`] and a sequence number of 0, then receive again.
    KeyExpired,
}

impl Refused {
    /// The refusal that `error` carries, or `None` for each other error. The raw error
    /// `EKEYEXPIRED` of a plain read is [`Refused::KeyExpired`] too.
    #[must_use]
    pub fn of(error: &io::Error) -> Option<Self> {
        if error.raw_os_error() == Some(EKEYEXPIRED) {
            return Some(Self::KeyExpired);
        }
        error.get_ref()?.downcast_ref().copied()
    }

    /// The error of this refusal.
    fn error(self) -> io::Error {
        let kind = match self {
            Self::NoModule | Self::Suite | Self::NoKeyUpdate => io::ErrorKind::Unsupported,
            Self::KeyExpired => io::ErrorKind::Other,
        };
        io::Error::new(kind, self)
    }
}

impl core::fmt::Display for Refused {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(match self {
            Self::NoModule => "the kernel has no tls module; load it at boot",
            Self::Suite => "the kernel does not take this suite on this direction",
            Self::NoKeyUpdate => "the kernel takes no key update on this direction",
            Self::KeyExpired => "the peer sent a KeyUpdate; install the next receive keys",
        })
    }
}

impl core::error::Error for Refused {}

/// Installs the record layer of `direction` of the connected TCP `socket` in the kernel, with
/// `keys` and `sequence`, the sequence number of the next record of the direction. The first
/// install on a socket also installs the `tls` upper-layer protocol. An install on a direction
/// that has keys gives the next keys of a key update, with a sequence number of 0.
///
/// Install the send direction before the first record that the kernel seals. Install the receive
/// direction at a record boundary: after the last record that you opened yourself, before the
/// kernel reads the next one. The call clears its own copy of the keys before it returns, and
/// `keys` stays with the caller.
///
/// # Errors
///
/// [`Refused::NoModule`], [`Refused::Suite`], or [`Refused::NoKeyUpdate`] as the payload, or
/// another error of `setsockopt`, for example `NotConnected`.
pub fn install(socket: BorrowedFd<'_>, direction: Direction, keys: &Keys, sequence: u64) -> io::Result<()> {
    upper_layer(socket)?;
    let name = direction.option();
    let rec_seq = sequence.to_be_bytes();
    let info = |cipher_type| TlsCryptoInfo {
        version: TLS_1_3_VERSION,
        cipher_type,
    };
    // The kernel forms the nonce of an AES-GCM record from `salt`, the first 4 bytes of the IV, and
    // `iv`, the last 8.
    match keys {
        Keys::Aes128Gcm { key, iv } => put(
            socket,
            name,
            &mut TlsCryptoInfoAesGcm128 {
                info: info(TLS_CIPHER_AES_GCM_128),
                iv: split(*iv).1,
                key: *key,
                salt: split(*iv).0,
                rec_seq,
            },
        ),
        Keys::Aes256Gcm { key, iv } => put(
            socket,
            name,
            &mut TlsCryptoInfoAesGcm256 {
                info: info(TLS_CIPHER_AES_GCM_256),
                iv: split(*iv).1,
                key: *key,
                salt: split(*iv).0,
                rec_seq,
            },
        ),
        Keys::ChaCha20Poly1305 { key, iv } => put(
            socket,
            name,
            &mut TlsCryptoInfoChaCha20Poly1305 {
                info: info(TLS_CIPHER_CHACHA20_POLY1305),
                iv: *iv,
                key: *key,
                rec_seq,
            },
        ),
    }
}

/// Whether `direction` of `socket` has the keys of an [`install`].
///
/// # Errors
///
/// An error of `getsockopt`.
pub fn installed(socket: BorrowedFd<'_>, direction: Direction) -> io::Result<bool> {
    // This first part of the crypto state holds no key.
    match option::get::<TlsCryptoInfo>(socket, sys::SOL_TLS, direction.option()) {
        Ok(_) => Ok(true),
        // The direction has no keys, or an IPv6 or IPv4 socket has no `tls` protocol.
        Err(error) if matches!(error.raw_os_error(), Some(EBUSY | ENOPROTOOPT | EOPNOTSUPP)) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Installs the `tls` upper-layer protocol on `socket`, unless it has an upper-layer protocol.
fn upper_layer(socket: BorrowedFd<'_>) -> io::Result<()> {
    option::set(socket, IPPROTO_TCP, TCP_ULP, b"tls\0").or_else(|error| match error.raw_os_error() {
        // An earlier install gave the socket its protocol. Another protocol makes the install of
        // the keys fail.
        Some(EEXIST) => Ok(()),
        Some(ENOENT) => Err(Refused::NoModule.error()),
        _ => Err(error),
    })
}

/// Gives the crypto state `state` to the direction `name` of `socket`, and clears `state`, also
/// after a failure.
#[expect(unsafe_code, reason = "a volatile write clears the state")]
fn put<T: Default + option::Value>(socket: BorrowedFd<'_>, name: c_int, state: &mut T) -> io::Result<()> {
    let installed = option::set(socket, sys::SOL_TLS, name, state);
    // SAFETY: the pointer comes from a mutable reference, so it is valid and aligned for a write of
    // `T`. The volatile write and the fence keep the compiler from removing the clear.
    unsafe { ptr::write_volatile(state, T::default()) };
    compiler_fence(Ordering::SeqCst);
    installed.map_err(|error| match error.raw_os_error() {
        Some(EBUSY) => Refused::NoKeyUpdate.error(),
        Some(EINVAL | ENOENT | EOPNOTSUPP) => Refused::Suite.error(),
        _ => error,
    })
}

/// Sends `bytes` as records of `content_type`, with no wait, and gives the number of bytes that the
/// kernel took. Send the rest again with the same type. The kernel seals the bytes in records of at
/// most 16 KiB.
///
/// First send each earlier byte whole: a write with `MSG_MORE`, or a `sendfile` that ended short,
/// leaves a record open. When the socket has no room, a Linux without the correction of 6.18 then adds
/// `bytes` to that record, as application data.
///
/// # Errors
///
/// `WouldBlock` when the socket has no room, or another error of `sendmsg`. A closed peer raises no
/// `SIGPIPE`.
#[expect(unsafe_code, reason = "the message header names memory that lives during the call")]
pub fn send(socket: BorrowedFd<'_>, content_type: ContentType, bytes: &[u8]) -> io::Result<usize> {
    let mut region = IoVec {
        iov_base: bytes.as_ptr().cast_mut().cast(),
        iov_len: bytes.len(),
    };
    let mut control = Control::new();
    let control_len = control.encode_record_type(content_type.0);
    let header = header(&mut region, &mut control, control_len);
    loop {
        // SAFETY: the header names `bytes` and the control message, which live during the call, and
        // the kernel only reads them.
        let sent = unsafe { sys::sendmsg(socket.as_raw_fd(), &raw const header, MSG_DONTWAIT | MSG_NOSIGNAL) };
        if let Ok(sent) = usize::try_from(sent) {
            return Ok(sent);
        }
        match io::Error::last_os_error() {
            error if error.raw_os_error() == Some(EINTR) => {}
            error => return Err(error),
        }
    }
}

/// Receives the bytes of one record, or of several records of one type, into `buffer`, with no wait,
/// and gives them with their content type. A receive never gives bytes of two types. Gives `None`
/// at the end of the stream. An empty record of application data gives no byte, and does not end
/// the stream. `buffer` needs no initialized byte.
///
/// A plain read cannot tell an empty record from the end of the stream: when a record of another
/// type follows the empty one, the read gives 0 for both.
///
/// # Errors
///
/// `WouldBlock` when no record is ready, [`Refused::KeyExpired`] as the payload after a KeyUpdate
/// of the peer, `InvalidData` when the receive direction has no kTLS, or another error of `recvmsg`,
/// for example `EBADMSG` for a record that does not open.
pub fn recv<'a>(
    socket: BorrowedFd<'_>,
    buffer: &'a mut [MaybeUninit<u8>],
) -> io::Result<Option<(&'a mut [u8], ContentType)>> {
    receive(socket, buffer, MSG_DONTWAIT)
}

/// [`recv`] with the flags `flags`.
#[expect(unsafe_code, reason = "the message header names memory that lives during the call")]
fn receive<'a>(
    socket: BorrowedFd<'_>,
    buffer: &'a mut [MaybeUninit<u8>],
    flags: c_int,
) -> io::Result<Option<(&'a mut [u8], ContentType)>> {
    let mut region = IoVec {
        iov_base: buffer.as_mut_ptr().cast(),
        iov_len: buffer.len(),
    };
    let mut control = Control::new();
    let mut header = header(&mut region, &mut control, Control::LEN);
    loop {
        // SAFETY: the header names `buffer` and the control storage, which live during the call. The
        // kernel writes at most their lengths.
        let len = unsafe { sys::recvmsg(socket.as_raw_fd(), &raw mut header, flags) };
        if let Ok(len) = usize::try_from(len) {
            // The type comes with each record, also with an empty one, and not with the end of the
            // stream.
            let Some(content_type) = control.decode_record_type(header.msg_controllen) else {
                return if len == 0 {
                    Ok(None)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "the receive direction has no kernel TLS",
                    ))
                };
            };
            let len = len.min(buffer.len());
            // SAFETY: the kernel wrote the first `len` bytes of `buffer`.
            return Ok(Some((
                unsafe { buffer[..len].assume_init_mut() },
                ContentType(content_type),
            )));
        }
        match io::Error::last_os_error() {
            error if error.raw_os_error() == Some(EINTR) => {}
            error if error.raw_os_error() == Some(EKEYEXPIRED) => return Err(Refused::KeyExpired.error()),
            error => return Err(error),
        }
    }
}

/// A header with no address, one region, and `control_len` bytes of control messages.
fn header(region: &mut IoVec, control: &mut Control, control_len: usize) -> MsgHdr {
    MsgHdr {
        msg_name: ptr::null_mut(),
        msg_namelen: 0,
        msg_iov: region,
        msg_iovlen: 1,
        msg_control: control.as_mut_ptr().cast(),
        msg_controllen: control_len,
        msg_flags: 0,
    }
}

/// Whether the kernel takes something on each direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Directions {
    /// On the send direction.
    pub send: bool,
    /// On the receive direction.
    pub receive: bool,
}

/// What the kernel takes, from installs on loopback connections of this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Support {
    /// For each suite of [`Suite::ALL`], in its order, the directions that the kernel takes.
    pub suites: [Directions; 3],
    /// The directions whose next keys of a key update the kernel takes.
    pub key_update: Directions,
}

impl Support {
    /// The directions that the kernel takes for `suite`.
    #[must_use]
    pub const fn suite(&self, suite: Suite) -> Directions {
        self.suites[suite as usize]
    }
}

/// The longest time that [`probe`] waits for a record on a loopback connection.
const PROBE_WAIT: Duration = Duration::from_secs(1);

/// Gives what the kernel takes: each suite and direction, and the key update of each direction.
/// It installs kTLS on new loopback TCP connections of this process, and closes them. The key
/// update probe uses the first suite that the kernel takes on both directions.
///
/// # Errors
///
/// [`Refused::NoModule`] as the payload, or an error of a loopback connection.
pub fn probe() -> io::Result<Support> {
    let mut suites = [Directions::default(); 3];
    for (directions, suite) in suites.iter_mut().zip(Suite::ALL) {
        let (client, server) = loopback()?;
        let keys = probe_keys(suite);
        directions.send = taken(install(client.as_fd(), Direction::Send, &keys, 0), Refused::Suite)?;
        directions.receive = taken(install(server.as_fd(), Direction::Receive, &keys, 0), Refused::Suite)?;
    }
    let both = Suite::ALL
        .into_iter()
        .zip(suites)
        .find(|(_, directions)| directions.send && directions.receive);
    let key_update = match both {
        Some((suite, _)) => key_update(suite)?,
        None => Directions::default(),
    };
    Ok(Support { suites, key_update })
}

/// The key update of each direction with `suite`: the client sends a KeyUpdate and installs its
/// next send keys, and the server receives that record and installs its next receive keys.
fn key_update(suite: Suite) -> io::Result<Directions> {
    let (client, server) = loopback()?;
    let keys = probe_keys(suite);
    install(client.as_fd(), Direction::Send, &keys, 0)?;
    install(server.as_fd(), Direction::Receive, &keys, 0)?;
    // A KeyUpdate handshake message with `update_not_requested` (RFC 8446, section 4.6.3).
    let update = [24, 0, 0, 1, 0];
    if send(client.as_fd(), ContentType::HANDSHAKE, &update)? != update.len() {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "the KeyUpdate of the probe did not go whole",
        ));
    }
    let send = taken(install(client.as_fd(), Direction::Send, &keys, 0), Refused::NoKeyUpdate)?;
    server.set_read_timeout(Some(PROBE_WAIT))?;
    let mut buffer = [MaybeUninit::uninit(); 8];
    match receive(server.as_fd(), &mut buffer, 0)? {
        Some((_, ContentType::HANDSHAKE)) => {}
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the probe received no KeyUpdate",
            ));
        }
    }
    let receive = taken(
        install(server.as_fd(), Direction::Receive, &keys, 0),
        Refused::NoKeyUpdate,
    )?;
    Ok(Directions { send, receive })
}

/// A connected loopback TCP pair of this process: the client, then the server.
fn loopback() -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let client = TcpStream::connect(listener.local_addr()?)?;
    let (server, _) = listener.accept()?;
    Ok((client, server))
}

/// Keys of `suite` for a probe, which seal nothing that leaves the process.
const fn probe_keys(suite: Suite) -> Keys {
    match suite {
        Suite::Aes128Gcm => Keys::Aes128Gcm {
            key: [0; 16],
            iv: [0; 12],
        },
        Suite::Aes256Gcm => Keys::Aes256Gcm {
            key: [0; 32],
            iv: [0; 12],
        },
        Suite::ChaCha20Poly1305 => Keys::ChaCha20Poly1305 {
            key: [0; 32],
            iv: [0; 12],
        },
    }
}

/// Whether the kernel took an install: `false` for `refusal`, and the error of each other failure.
fn taken(result: io::Result<()>, refusal: Refused) -> io::Result<bool> {
    match result {
        Ok(()) => Ok(true),
        Err(error) if Refused::of(&error) == Some(refusal) => Ok(false),
        Err(error) => Err(error),
    }
}

/// The kTLS sessions of the network namespace of the process that run now, by where they seal or
/// open records. No count names the device of one connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Sessions {
    /// Send directions that the kernel seals in software (`TlsCurrTxSw`).
    pub send_software: u64,
    /// Receive directions that the kernel opens in software (`TlsCurrRxSw`).
    pub receive_software: u64,
    /// Send directions that a device seals (`TlsCurrTxDevice`).
    pub send_device: u64,
    /// Receive directions that a device opens (`TlsCurrRxDevice`).
    pub receive_device: u64,
}

/// Gives the kTLS sessions of the network namespace that run now, from `/proc/net/tls_stat`.
///
/// # Errors
///
/// [`Refused::NoModule`] as the payload when the kernel has no `tls` module, `InvalidData` when a
/// count is missing, or another error of the read.
pub fn sessions() -> io::Result<Sessions> {
    let text = match fs::read_to_string("/proc/net/tls_stat") {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Err(Refused::NoModule.error()),
        Err(error) => return Err(error),
    };
    let count = |name: &str| {
        text.lines()
            .find_map(|line| line.split_once(char::is_whitespace).filter(|(key, _)| *key == name))
            .and_then(|(_, value)| value.trim().parse().ok())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "tls_stat has no count of current sessions"))
    };
    Ok(Sessions {
        send_software: count("TlsCurrTxSw")?,
        receive_software: count("TlsCurrRxSw")?,
        send_device: count("TlsCurrTxDevice")?,
        receive_device: count("TlsCurrRxDevice")?,
    })
}

/// The first 4 bytes of `iv`, and its last 8.
const fn split(iv: [u8; 12]) -> ([u8; 4], [u8; 8]) {
    let [a, b, c, d, tail @ ..] = iv;
    ([a, b, c, d], tail)
}
