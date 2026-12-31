use alloc::vec::Vec;
use core::ffi::c_int;
use core::{mem, ptr};
use std::ffi::OsStr;
use std::fs;
use std::io::{self, Read as _, Write as _};
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};

use super::super::suite::{self, Backend};
#[cfg(linux_kernel)]
use super::super::tests::receive_before_and_after;
use super::super::tests::{drive, hold, numbered, posted};
use super::super::{Config, Delivery, Driver, Regions};
use super::{IpcListener, IpcStream, Stale};
use crate::buffer::{Backing, Buffer as _, Lease};

/// The user and the group `nobody`, the second OS user of the tests that run as root: 65534 on
/// Debian and Ubuntu, and -2 on macOS.
#[cfg(linux_kernel)]
const NOBODY: u32 = 65_534;
#[cfg(target_vendor = "apple")]
const NOBODY: u32 = 4_294_967_294;

/// A directory for socket files in the temporary directory, which each user can enter. Its path
/// is short, because a socket path has at most 107 bytes.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(alloc::format!("rsasync-local-{name}-{}", std::process::id()));
        fs::create_dir(&path).expect("the test makes a new directory");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("the test sets the mode");
        Self(path)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.0));
    }
}

/// Binds an IPC listener at `path` with `stale`, and gives the result of the bind.
fn bind(driver: &mut Driver, path: &Path, stale: Stale) -> io::Result<IpcListener> {
    let bind = driver.bind_ipc(path, stale).expect("the test driver has room");
    drive(driver, bind).expect("the driver runs")
}

/// Receives on `stream` into buffers of `capacity` bytes until the end of the stream.
fn receive_all(driver: &mut Driver, stream: &mut IpcStream, capacity: usize) -> Vec<u8> {
    let mut received = Vec::new();
    loop {
        let receive = driver
            .recv(stream, Backing::from(Vec::with_capacity(capacity)))
            .expect("the test driver has room");
        let (count, buffer) = drive(driver, receive).expect("the driver runs");
        if count.expect("the receive works") == 0 {
            return received;
        }
        received.extend_from_slice(buffer.bytes());
    }
}

/// A numbered byte stream crosses an IPC stream in each direction with no gap and no repeat,
/// through the abandoned operations of the stream rules: a dropped accept leaves its connection to
/// the next accept, a dropped send that sends all its bytes reports nothing, and a dropped or a
/// forgotten receive leaves its bytes to the next receive. A half-close ends the receive of the
/// peer at the sent count.
#[expect(clippy::mem_forget, reason = "the test forgets a future, as a caller can")]
pub(in crate::driver) fn a_numbered_stream_crosses_an_ipc_stream_with_no_gap_through_the_abandoned_operations(
    backend: Backend,
) {
    let scratch = Scratch::new("stream");
    let path = scratch.join("socket");
    let mut driver = suite::driver(Config::new().delivery(Delivery::Controlled), backend);
    let mut listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
    let accept = driver.accept_ipc(&mut listener).unwrap();
    let id = hold(&mut driver, &accept);
    let mut peer = UnixStream::connect(&path).unwrap();
    posted(&mut driver, id).unwrap();
    drop(accept);
    driver.turn().unwrap();
    let next = driver.accept_ipc(&mut listener).unwrap();
    assert_eq!(driver.queue.unsubmitted(), 0, "the accept submitted");
    let mut stream = drive(&mut driver, next).unwrap().unwrap();

    drop(driver.send(&mut stream, Lease::from(numbered(0, 1000))).unwrap());
    let mut regions = Regions::with_capacity(2);
    regions.push(Lease::from(numbered(1000, 300)));
    regions.push(Lease::from(numbered(1300, 700)));
    let vectored = driver.send_vectored(&mut stream, regions).unwrap();
    assert_eq!(drive(&mut driver, vectored).unwrap().0.unwrap(), 1000);
    let shutdown = driver.shutdown_write(&mut stream).unwrap();
    drive(&mut driver, shutdown).unwrap().unwrap();
    let mut received = Vec::new();
    peer.read_to_end(&mut received).unwrap();
    assert_eq!(received, numbered(0, 2000));

    // A write to an IPC stream is in the receive queue of the peer when it returns, so the first
    // receive takes 600 bytes, and 400 bytes wait for the forgotten receive.
    peer.write_all(&numbered(0, 1000)).unwrap();
    let dropped = driver
        .recv(&mut stream, Backing::from(Vec::with_capacity(600)))
        .unwrap();
    let id = hold(&mut driver, &dropped);
    posted(&mut driver, id).unwrap();
    drop(dropped);
    let next = driver
        .recv(&mut stream, Backing::from(Vec::with_capacity(4096)))
        .unwrap();
    assert_eq!(drive(&mut driver, next).unwrap().1.bytes(), numbered(0, 600));
    let forgotten = driver
        .recv(&mut stream, Backing::from(Vec::with_capacity(4096)))
        .unwrap();
    let id = hold(&mut driver, &forgotten);
    posted(&mut driver, id).unwrap();
    driver.turn().unwrap();
    mem::forget(forgotten);
    peer.write_all(&numbered(1000, 500)).unwrap();
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    let mut received = numbered(0, 600);
    received.extend(receive_all(&mut driver, &mut stream, 300));
    assert_eq!(received, numbered(0, 1500));
}

/// Sends `before` with a descriptor, and then `after`.
#[cfg(linux_kernel)]
pub(crate) fn send_around_descriptor(peer: &mut UnixStream) {
    /// A `struct cmsghdr` with one descriptor.
    #[repr(C, align(8))]
    struct Control {
        len: usize,
        level: c_int,
        kind: c_int,
        fd: c_int,
    }
    const SOL_SOCKET: c_int = 1;
    const SCM_RIGHTS: c_int = 1;
    let mut control = Control {
        len: mem::offset_of!(Control, fd) + size_of::<c_int>(),
        level: SOL_SOCKET,
        kind: SCM_RIGHTS,
        fd: peer.as_raw_fd(),
    };
    let mut region = rssocket::sys::IoVec {
        iov_base: b"before".as_ptr().cast_mut().cast(),
        iov_len: b"before".len(),
    };
    let message = rssocket::sys::MsgHdr {
        msg_name: ptr::null_mut(),
        msg_namelen: 0,
        msg_iov: &raw mut region,
        msg_iovlen: 1,
        msg_control: (&raw mut control).cast(),
        msg_controllen: size_of::<Control>(),
        msg_flags: 0,
    };
    let send = crate::uring::Sqe::send_message(peer.as_raw_fd(), &raw const message);
    assert_eq!(super::super::poller::call(&send, None), Ok(6));
    peer.write_all(b"after").unwrap();
}

/// On Linux, a receive of a Unix-domain stream stops after each message with descriptors, and no event tells of the
/// bytes after it. So the next receive looks into the socket, and does not wait for an event.
#[cfg(linux_kernel)]
pub(in crate::driver) fn the_bytes_after_a_passed_descriptor_come_with_no_later_event(backend: Backend) {
    let scratch = Scratch::new("descriptor");
    let path = scratch.join("socket");
    let mut driver = suite::driver(Config::new(), backend);
    let mut listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
    let mut peer = UnixStream::connect(&path).unwrap();
    let accept = driver.accept_ipc(&mut listener).unwrap();
    let mut stream = drive(&mut driver, accept).unwrap().unwrap();
    send_around_descriptor(&mut peer);
    receive_before_and_after(&mut driver, &mut stream);
}

/// The socket file of an IPC listener has mode 0600 when the bind ends, before any connect, also
/// with the usual umask of 022, which leaves the group and others the read and execute bits.
pub(in crate::driver) fn the_socket_file_of_an_ipc_listener_has_mode_0600_when_its_bind_ends(backend: Backend) {
    let scratch = Scratch::new("mode");
    let path = scratch.join("socket");
    let mut driver = suite::driver(Config::new(), backend);
    let _listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
    let metadata = fs::symlink_metadata(&path).unwrap();
    assert_eq!(metadata.mode() & 0o7777, 0o600);
}

/// A bind on the path of a live listener gives `AddrInUse`, also with `Stale::Replace`, and the
/// live listener keeps its socket file. After the close of the listener, the socket file stays: a
/// bind with `Stale::Refuse` gives `AddrInUse`, and a bind with `Stale::Replace` replaces it. A
/// bind with `Stale::Replace` on a file that is not a socket gives `AddrInUse` and keeps the file.
pub(in crate::driver) fn a_bind_refuses_a_live_listener_path_and_replaces_only_a_stale_socket_file(backend: Backend) {
    let scratch = Scratch::new("stale");
    let path = scratch.join("socket");
    let mut driver = suite::driver(Config::new(), backend);
    let listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
    for stale in [Stale::Refuse, Stale::Replace] {
        let error = bind(&mut driver, &path, stale).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse, "{stale:?}");
    }
    let live = UnixStream::connect(&path).expect("the live listener keeps its socket file");
    let close = driver.close_ipc_listener(listener).unwrap();
    drive(&mut driver, close).unwrap();
    drop(live);

    assert!(fs::symlink_metadata(&path).unwrap().file_type().is_socket());
    let error = bind(&mut driver, &path, Stale::Refuse).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    let mut listener = bind(&mut driver, &path, Stale::Replace).unwrap();
    let mut peer = UnixStream::connect(&path).unwrap();
    let accept = driver.accept_ipc(&mut listener).unwrap();
    let mut stream = drive(&mut driver, accept).unwrap().unwrap();
    peer.write_all(b"new").unwrap();
    let receive = driver.recv(&mut stream, Backing::from(Vec::with_capacity(8))).unwrap();
    assert_eq!(drive(&mut driver, receive).unwrap().1.bytes(), b"new");

    let file = scratch.join("file");
    fs::write(&file, b"data").unwrap();
    let error = bind(&mut driver, &file, Stale::Replace).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert_eq!(fs::read(&file).unwrap(), b"data");
}

/// A bind of the path of a live listener gives `AddrInUse` while the listener holds the lock of
/// the path, also with `Stale::Replace` after its socket file is gone. The lock file has mode
/// 0600, and the close of the listener keeps it, as it keeps the socket file. A bind then takes
/// the lock.
pub(in crate::driver) fn a_bind_refuses_while_a_listener_holds_the_lock_of_its_path(backend: Backend) {
    let scratch = Scratch::new("lock");
    let path = scratch.join("socket");
    let lock = scratch.join("socket.lock");
    let mut driver = suite::driver(Config::new(), backend);
    let listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
    assert_eq!(fs::symlink_metadata(&lock).unwrap().mode() & 0o7777, 0o600);
    fs::remove_file(&path).unwrap();
    for stale in [Stale::Refuse, Stale::Replace] {
        let error = bind(&mut driver, &path, stale).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse, "{stale:?}");
    }
    let close = driver.close_ipc_listener(listener).unwrap();
    drive(&mut driver, close).unwrap();
    assert!(fs::symlink_metadata(&lock).unwrap().file_type().is_file());
    let _listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
}

/// A bind with `Stale::Replace` on the socket file of a live listener of another program, which
/// holds no lock of the path, gives `AddrInUse` and keeps the file.
pub(in crate::driver) fn a_bind_does_not_replace_the_socket_file_of_a_live_listener_with_no_lock(backend: Backend) {
    let scratch = Scratch::new("other");
    let path = scratch.join("socket");
    let other = UnixListener::bind(&path).unwrap();
    let mut driver = suite::driver(Config::new(), backend);
    let error = bind(&mut driver, &path, Stale::Replace).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    let _peer = UnixStream::connect(&path).unwrap();
    other.accept().unwrap();
}

/// A listener of the test at `path` whose queue holds one connection that waits for an accept: a
/// socket, a bind, and a listen with the backlog 1.
#[expect(unsafe_code, reason = "the calls read the address, which lives during them")]
fn small_listener(path: &Path) -> OwnedFd {
    let (address, len) = super::unix_address(path).unwrap();
    // SAFETY: the call takes no pointer.
    let fd = unsafe { rssocket::sys::socket(c_int::from(super::sys::AF_UNIX), rssocket::sys::SOCK_STREAM, 0) };
    assert!(fd >= 0);
    // SAFETY: the C library gave a new descriptor that nothing else owns.
    let socket = unsafe { OwnedFd::from_raw_fd(fd) };
    // SAFETY: `address` holds an address of `len` bytes during the call.
    let bound = unsafe { rssocket::sys::bind(fd, ptr::from_ref(&address).cast(), len) };
    assert_eq!(bound, 0);
    // SAFETY: the call takes no pointer.
    assert_eq!(unsafe { rssocket::sys::listen(fd, 1) }, 0);
    socket
}

/// Takes the lock of the listener at `path` in its lock file, the path with `.lock` after it, as a
/// live listener of the driver holds it.
#[expect(unsafe_code, reason = "the call takes no pointer")]
fn hold_lock(path: &Path) -> fs::File {
    let mut lock = std::ffi::OsString::from(path.as_os_str());
    lock.push(".lock");
    let file = fs::File::create(lock).unwrap();
    // SAFETY: the call takes no pointer.
    let locked = unsafe { super::sys::flock(file.as_raw_fd(), super::sys::LOCK_EX | super::sys::LOCK_NB) };
    assert_eq!(locked, 0);
    file
}

/// Connects to the listener at `path` until a connect fails, and gives the streams and the error.
fn fill(driver: &mut Driver, path: &Path) -> (Vec<IpcStream>, io::Error) {
    /// More connects than a queue of one connection takes: two on Linux, and one on macOS.
    const CONNECTS_MAX: usize = 8;
    let mut streams = Vec::new();
    loop {
        assert!(
            streams.len() < CONNECTS_MAX,
            "the queue took {CONNECTS_MAX} connections"
        );
        let connect = driver.connect_ipc(path).unwrap();
        match drive(driver, connect).unwrap() {
            Ok(stream) => streams.push(stream),
            Err(error) => return (streams, error),
        }
    }
}

/// A connect to a live listener whose queue of connections that wait for an accept is full gives
/// `ResourceBusy`. After the listener closes and its lock ends, a connect gives
/// `ConnectionRefused`. macOS refuses both connects with one error, and the lock of the listener
/// tells them apart.
pub(in crate::driver) fn a_connect_to_a_full_listener_is_busy_and_to_a_closed_one_is_refused(backend: Backend) {
    let scratch = Scratch::new("busy");
    let path = scratch.join("socket");
    let mut driver = suite::driver(Config::new(), backend);
    let listener = small_listener(&path);
    let lock = hold_lock(&path);
    let (streams, busy) = fill(&mut driver, &path);
    assert_eq!(busy.kind(), io::ErrorKind::ResourceBusy);
    assert!(
        !streams.is_empty(),
        "the listener took a connection before its queue was full"
    );
    drop((listener, lock));
    let connect = driver.connect_ipc(&path).unwrap();
    let error = drive(&mut driver, connect).unwrap().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
}

/// A bind with `Stale::Replace` on the path of a live listener that holds the lock gives
/// `AddrInUse` when the queue of the listener is full, and the socket file stays. On macOS, a full
/// queue refuses a connect, as a socket file with no listener does, so only the lock keeps the
/// file.
pub(in crate::driver) fn a_bind_does_not_replace_the_socket_file_of_a_busy_listener_that_holds_the_lock(
    backend: Backend,
) {
    let scratch = Scratch::new("busy-replace");
    let path = scratch.join("socket");
    let mut driver = suite::driver(Config::new(), backend);
    let _listener = small_listener(&path);
    let _lock = hold_lock(&path);
    let _streams = fill(&mut driver, &path);
    let error = bind(&mut driver, &path, Stale::Replace).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert!(fs::symlink_metadata(&path).unwrap().file_type().is_socket());
}

/// A path that the kernel would change makes no socket. An empty path, which would bind an
/// abstract name with no file and no permission on Linux, and a path with a NUL byte give
/// `InvalidInput`. A path that fills the path array of `struct sockaddr_un`, which then has no
/// room for the NUL byte, gives `InvalidFilename`, the kind of a name above its limit. A path one
/// byte shorter binds.
pub(in crate::driver) fn a_path_with_no_room_in_a_socket_address_gives_invalid_filename(backend: Backend) {
    /// The size of `sun_path`: `include/uapi/linux/un.h` of Linux, and `sys/un.h` of macOS.
    #[cfg(linux_kernel)]
    const SUN_PATH: usize = 108;
    #[cfg(target_vendor = "apple")]
    const SUN_PATH: usize = 104;
    let scratch = Scratch::new("path");
    let mut driver = suite::driver(Config::new(), backend);
    let base = scratch.join("").into_os_string().into_vec();
    let long = |len: usize| {
        let mut path = base.clone();
        path.resize(len, b'p');
        PathBuf::from(OsStr::from_bytes(&path))
    };
    for (path, kind) in [
        (PathBuf::new(), io::ErrorKind::InvalidInput),
        (
            PathBuf::from(OsStr::from_bytes(b"/tmp/a\0b")),
            io::ErrorKind::InvalidInput,
        ),
        (long(SUN_PATH), io::ErrorKind::InvalidFilename),
    ] {
        let error = bind(&mut driver, &path, Stale::Refuse).unwrap_err();
        assert_eq!(error.kind(), kind, "{path:?}");
        let connect = driver.connect_ipc(&path).unwrap();
        let error = drive(&mut driver, connect).unwrap().unwrap_err();
        assert_eq!(error.kind(), kind, "{path:?}");
    }
    let path = long(SUN_PATH - 1);
    let _listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
    UnixStream::connect(&path).unwrap();
}

/// A socket file can inherit its directory's group. Read the effective IDs from the process.
#[expect(
    unsafe_code,
    reason = "the calls take no arguments and return the IDs of this process"
)]
fn effective_ids() -> (u32, u32) {
    unsafe extern "C" {
        fn getegid() -> u32;
    }
    // SAFETY: neither call takes a pointer or has a precondition.
    unsafe { (super::sys::geteuid(), getegid()) }
}

/// An accepted stream reports the effective IDs and process ID of the connecting process.
pub(in crate::driver) fn an_accepted_stream_reports_the_user_group_and_process_of_this_process(backend: Backend) {
    let scratch = Scratch::new("own");
    let path = scratch.join("socket");
    let mut driver = suite::driver(Config::new(), backend);
    let mut listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
    let _peer = UnixStream::connect(&path).unwrap();
    let accept = driver.accept_ipc(&mut listener).unwrap();
    let stream = drive(&mut driver, accept).unwrap().unwrap();
    let peer = driver.ipc_peer(&stream).unwrap();
    assert_eq!((peer.user(), peer.group()), effective_ids());
    assert_eq!(peer.process(), Some(std::process::id()));
}

/// A process of the user and the group `nobody` that holds a socket connected to a listener. Its
/// drop ends the process.
#[derive(Debug)]
struct Connected(Child);

impl Drop for Connected {
    fn drop(&mut self) {
        drop(self.0.kill());
        drop(self.0.wait());
    }
}

/// An accepted stream whose peer closed its socket before the accept still reports the user and
/// the group of the peer. Linux also reports its process, and macOS reports none, because macOS
/// has no process for a peer that closed its socket.
pub(in crate::driver) fn an_accepted_stream_of_a_closed_peer_reports_its_user_and_group(backend: Backend) {
    let scratch = Scratch::new("closed");
    let path = scratch.join("socket");
    let mut driver = suite::driver(Config::new(), backend);
    let mut listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
    drop(UnixStream::connect(&path).unwrap());
    let accept = driver.accept_ipc(&mut listener).unwrap();
    let stream = drive(&mut driver, accept).unwrap().unwrap();
    let peer = driver.ipc_peer(&stream).unwrap();
    assert_eq!((peer.user(), peer.group()), effective_ids());
    #[cfg(linux_kernel)]
    assert_eq!(peer.process(), Some(std::process::id()));
    #[cfg(target_vendor = "apple")]
    assert_eq!(peer.process(), None);
}

/// Starts a process as the user and the group `nobody` that connects a socket to `path`, and then
/// waits in `/bin/sleep` with the connection open: macOS reports the process of a live peer only.
/// The connect runs in the new process before the exec, so a failure of the connect is the error
/// of the start.
#[expect(unsafe_code, reason = "the hook of the new process makes only system calls")]
fn connect_as_nobody(path: &Path) -> io::Result<Connected> {
    unsafe extern "C" {
        #[cfg(linux_kernel)]
        fn setgroups(count: usize, groups: *const u32) -> c_int;
        #[cfg(target_vendor = "apple")]
        fn setgroups(count: c_int, groups: *const u32) -> c_int;
        fn setgid(group: u32) -> c_int;
        fn setuid(user: u32) -> c_int;
    }
    assert_eq!(effective_ids().0, 0, "only root can start the second user");
    let (address, len) = super::unix_address(path).map_err(io::Error::from_raw_os_error)?;
    let mut command = Command::new("/bin/sleep");
    command.arg("60");
    // SAFETY: the hook allocates nothing and takes no lock: it changes the user, makes a socket and
    // connects it with system calls, in the new process. The address is a copy that the hook owns. The
    // socket has no close-on-exec flag, so `sleep` keeps the connection.
    unsafe {
        command.pre_exec(move || {
            // Not `Command::uid`: it clears the groups, and macOS then takes 0 as the effective group.
            if setgroups(1, &NOBODY) < 0 || setgid(NOBODY) < 0 || setuid(NOBODY) < 0 {
                return Err(io::Error::last_os_error());
            }
            let fd = rssocket::sys::socket(c_int::from(super::sys::AF_UNIX), rssocket::sys::SOCK_STREAM, 0);
            if fd < 0 || super::sys::connect(fd, core::ptr::from_ref(&address).cast(), len) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    command.spawn().map(Connected)
}

/// A connect of a second OS user to the socket file of a listener gives `PermissionDenied`: the
/// mode 0600 refuses it, in a directory that each user can enter.
pub(in crate::driver) fn a_connect_of_a_second_os_user_is_refused(backend: Backend) {
    let scratch = Scratch::new("second-user");
    let path = scratch.join("socket");
    let mut driver = suite::driver(Config::new(), backend);
    let _listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
    let error = connect_as_nobody(&path).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
}

/// An accepted stream reports the user, the group, and the process ID of the process that
/// connected, not those of the listener, which runs as root here.
pub(in crate::driver) fn an_accepted_stream_reports_the_user_group_and_process_of_its_peer(backend: Backend) {
    let scratch = Scratch::new("peer");
    let path = scratch.join("socket");
    let mut driver = suite::driver(Config::new(), backend);
    let mut listener = bind(&mut driver, &path, Stale::Refuse).unwrap();
    // Only the test opens the socket file to the second user.
    fs::set_permissions(&path, fs::Permissions::from_mode(0o666)).unwrap();
    let connected = connect_as_nobody(&path).unwrap();
    let accept = driver.accept_ipc(&mut listener).unwrap();
    let stream = drive(&mut driver, accept).unwrap().unwrap();
    let peer = driver.ipc_peer(&stream).unwrap();
    assert_eq!(
        (peer.user(), peer.group(), peer.process()),
        (NOBODY, NOBODY, Some(connected.0.id()))
    );
}

/// A bind with `Stale::Replace` on a stale socket file of another user gives `PermissionDenied`
/// and keeps the file.
pub(in crate::driver) fn a_bind_does_not_replace_a_stale_socket_file_of_another_user(backend: Backend) {
    let scratch = Scratch::new("foreign");
    let path = scratch.join("socket");
    drop(UnixListener::bind(&path).unwrap());
    std::os::unix::fs::chown(&path, Some(NOBODY), Some(NOBODY)).unwrap();
    let mut driver = suite::driver(Config::new(), backend);
    let error = bind(&mut driver, &path, Stale::Replace).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(fs::symlink_metadata(&path).unwrap().uid(), NOBODY);
}
