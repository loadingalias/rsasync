//! The kTLS calls on a socket that `std` owns and on one that Tokio owns. The peer is a plain socket,
//! whose records the test opens and seals itself ([`records`]).

use core::mem::MaybeUninit;
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use core::time::Duration;
use std::io::{self, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsFd as _, BorrowedFd};
use std::thread;
use std::time::Instant;
use std::vec::Vec;

use tokio::io::Interest;

use self::records::{FIRST, RECORDS, Traffic, keys, record};
use super::{ContentType, Direction, Keys, Refused, Suite, Support, install, installed, probe, recv, send, sessions};

mod records;

/// The longest wait of a test for a record.
const WAIT: Duration = Duration::from_secs(10);

/// The socket under test, which waits for its readiness.
trait Socket {
    /// The descriptor of the socket.
    fn fd(&self) -> BorrowedFd<'_>;

    /// Runs `call` until it gives no `WouldBlock`.
    fn io<T>(&self, interest: Interest, call: impl FnMut() -> io::Result<T>) -> io::Result<T>;
}

impl Socket for TcpStream {
    fn fd(&self) -> BorrowedFd<'_> {
        self.as_fd()
    }

    /// Calls again after a pause of 1 ms, for at most [`WAIT`].
    fn io<T>(&self, _: Interest, mut call: impl FnMut() -> io::Result<T>) -> io::Result<T> {
        let start = Instant::now();
        loop {
            match call() {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock && start.elapsed() < WAIT => {
                    thread::sleep(Duration::from_millis(1));
                }
                result => return result,
            }
        }
    }
}

/// A socket that Tokio owns, with its runtime.
struct Tokio {
    runtime: tokio::runtime::Runtime,
    stream: tokio::net::TcpStream,
}

impl Socket for Tokio {
    fn fd(&self) -> BorrowedFd<'_> {
        self.stream.as_fd()
    }

    /// Waits for the readiness of `interest`, and calls in `try_io`, which clears the readiness
    /// when the call gives `WouldBlock`.
    fn io<T>(&self, interest: Interest, mut call: impl FnMut() -> io::Result<T>) -> io::Result<T> {
        self.runtime.block_on(async {
            loop {
                self.stream.ready(interest).await?;
                match self.stream.try_io(interest, &mut call) {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                    result => return result,
                }
            }
        })
    }
}

/// A connected loopback pair: the socket under test, then its plain peer.
fn pair() -> (TcpStream, TcpStream) {
    pair_at(Ipv4Addr::LOCALHOST.into())
}

/// [`pair`] at the loopback address `address`.
fn pair_at(address: IpAddr) -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind((address, 0)).expect("the loopback address binds");
    let socket = TcpStream::connect(listener.local_addr().expect("the listener has an address"))
        .expect("the loopback connection opens");
    let (peer, _) = listener.accept().expect("the listener accepts");
    peer.set_read_timeout(Some(WAIT))
        .expect("the peer takes a read timeout");
    (socket, peer)
}

/// Receives one record on `socket`, and gives its content and its type.
fn received(socket: &impl Socket) -> io::Result<(Vec<u8>, ContentType)> {
    let mut buffer = [MaybeUninit::uninit(); 64];
    socket.io(Interest::READABLE, || {
        recv(socket.fd(), &mut buffer)?
            .map(|(bytes, content_type)| (bytes.to_vec(), content_type))
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))
    })
}

/// Installs `suite` on each direction of `socket`, from [`FIRST`], and exchanges a record of each
/// content type in each direction with `peer`, which seals and opens with rscrypto. Then a key
/// update in each direction gives the result that `support` reports.
fn exchange(socket: &impl Socket, mut peer: TcpStream, suite: Suite, support: Support) {
    let fd = socket.fd();
    let (send_keys, receive_keys) = (keys(suite, 0x11), keys(suite, 0x12));
    install(fd, Direction::Send, &send_keys, FIRST).expect("the kernel takes the send keys");
    install(fd, Direction::Receive, &receive_keys, FIRST).expect("the kernel takes the receive keys");
    let (mut sent, mut sealed) = (Traffic::new(&send_keys, FIRST), Traffic::new(&receive_keys, FIRST));
    let current = sessions().expect("the kernel counts its sessions");
    assert!(
        current.send_software >= 1 && current.receive_software >= 1,
        "{current:?}"
    );

    for (content_type, content) in RECORDS {
        let went = socket.io(Interest::WRITABLE, || send(fd, content_type, content));
        assert_eq!(went.expect("the send works"), content.len());
        assert_eq!(sent.open(&record(&mut peer)), (content_type, content.to_vec()));
    }
    let next = keys(suite, 0x13);
    match install(fd, Direction::Send, &next, 0) {
        Ok(()) => {
            assert!(support.key_update.send, "the probe reported no send key update");
            sent = Traffic::new(&next, 0);
            let went = socket.io(Interest::WRITABLE, || send(fd, ContentType::APPLICATION_DATA, b"next"));
            assert_eq!(went.expect("the send works"), 4);
            assert_eq!(
                sent.open(&record(&mut peer)),
                (ContentType::APPLICATION_DATA, b"next".to_vec())
            );
        }
        Err(error) => {
            assert_eq!(Refused::of(&error), Some(Refused::NoKeyUpdate), "{error}");
            assert!(!support.key_update.send, "the probe reported a send key update");
        }
    }

    for (content_type, content) in RECORDS {
        peer.write_all(&sealed.seal(content_type, content))
            .expect("the peer sends");
        let (bytes, got) = received(socket).expect("the receive works");
        assert_eq!((got, &*bytes), (content_type, content));
    }
    let next = keys(suite, 0x14);
    if support.key_update.receive {
        // After the KeyUpdate of the peer, the receive waits for its next keys.
        let expired = received(socket).expect_err("the receive waits for its next keys");
        assert_eq!(Refused::of(&expired), Some(Refused::KeyExpired), "{expired}");
        install(fd, Direction::Receive, &next, 0).expect("the kernel takes the next receive keys");
        sealed = Traffic::new(&next, 0);
        peer.write_all(&sealed.seal(ContentType::APPLICATION_DATA, b"next"))
            .expect("the peer sends");
        let (bytes, got) = received(socket).expect("the receive works");
        assert_eq!((got, &*bytes), (ContentType::APPLICATION_DATA, &b"next"[..]));
    } else {
        let error = install(fd, Direction::Receive, &next, 0).expect_err("the kernel takes no receive key update");
        assert_eq!(Refused::of(&error), Some(Refused::NoKeyUpdate), "{error}");
    }
}

/// Runs `exchange` for each suite that the kernel takes on both directions, on the socket that
/// `own` makes from a std socket.
fn each_suite<S: Socket>(own: impl Fn(TcpStream) -> S) {
    let support = probe().expect("the kernel has the tls module");
    let mut ran = 0;
    for suite in Suite::ALL {
        let directions = support.suite(suite);
        if directions.send && directions.receive {
            let (socket, peer) = pair();
            exchange(&own(socket), peer, suite, support);
            ran += 1;
        }
    }
    assert!(ran > 0, "the kernel takes no suite on both directions: {support:?}");
}

#[test]
fn records_of_each_type_and_a_key_update_cross_a_std_socket_in_each_suite() {
    each_suite(|socket| socket);
}

#[test]
fn records_of_each_type_and_a_key_update_cross_a_tokio_socket_in_each_suite() {
    each_suite(|socket| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .expect("the runtime starts");
        socket
            .set_nonblocking(true)
            .expect("the socket takes the nonblocking mode");
        let stream = {
            let _entered = runtime.enter();
            tokio::net::TcpStream::from_std(socket).expect("Tokio takes the socket")
        };
        Tokio { runtime, stream }
    });
}

/// A plain socket of each address family gives its own error for the crypto state.
#[test]
fn a_direction_has_keys_after_its_own_install_on_each_address_family() {
    for address in [Ipv4Addr::LOCALHOST.into(), Ipv6Addr::LOCALHOST.into()] {
        let (socket, _peer) = pair_at(address);
        let fd = socket.as_fd();
        let both = || [Direction::Send, Direction::Receive].map(|direction| installed(fd, direction).ok());
        assert_eq!(both(), [Some(false); 2], "{address}");
        install(fd, Direction::Receive, &keys(Suite::Aes128Gcm, 0x12), FIRST).expect("the kernel takes the keys");
        assert_eq!(both(), [Some(false), Some(true)], "{address}");
        install(fd, Direction::Send, &keys(Suite::Aes128Gcm, 0x11), FIRST).expect("the kernel takes the keys");
        assert_eq!(both(), [Some(true); 2], "{address}");
    }
}

/// The kernel gives a count of 0 for an empty record that a record of another type follows, as it does
/// at the end of the stream. A caller that ends there loses the alert, and reads a clean close as a
/// cut.
#[test]
fn an_empty_record_before_an_alert_does_not_end_the_stream() {
    let (socket, mut peer) = pair();
    let receive_keys = keys(Suite::Aes128Gcm, 0x12);
    install(socket.as_fd(), Direction::Receive, &receive_keys, FIRST).expect("the kernel takes the keys");
    let mut sealed = Traffic::new(&receive_keys, FIRST);
    let empty = sealed.seal(ContentType::APPLICATION_DATA, b"");
    let alert = sealed.seal(ContentType::ALERT, &[1, 0]);
    peer.write_all(&[empty, alert].concat()).expect("the peer sends");
    drop(peer);

    let next = || {
        let mut buffer = [MaybeUninit::uninit(); 64];
        let received = Socket::io(&socket, Interest::READABLE, || {
            Ok(recv(socket.as_fd(), &mut buffer)?.map(|(bytes, content_type)| (bytes.to_vec(), content_type)))
        });
        received.expect("the receive works")
    };
    assert_eq!(next(), Some((Vec::new(), ContentType::APPLICATION_DATA)));
    assert_eq!(next(), Some((std::vec![1, 0], ContentType::ALERT)));
    assert_eq!(next(), None);
}

/// Run it with `--run-ignored only` on a host where `lsmod` shows no `tls` module.
#[test]
#[ignore = "needs a host with no tls module"]
fn with_no_tls_module_each_call_refuses_and_the_socket_stays_plain() {
    let no_module = |result: io::Result<()>| Refused::of(&result.expect_err("the call refuses"));
    assert_eq!(no_module(probe().map(drop)), Some(Refused::NoModule));
    assert_eq!(no_module(sessions().map(drop)), Some(Refused::NoModule));
    let (mut socket, mut peer) = pair();
    let install = install(socket.as_fd(), Direction::Send, &keys(Suite::Aes128Gcm, 0x11), FIRST);
    assert_eq!(no_module(install), Some(Refused::NoModule));

    socket.write_all(b"plain").expect("the socket sends");
    let mut bytes = [0; 5];
    peer.read_exact(&mut bytes).expect("the peer receives");
    assert_eq!(&bytes, b"plain");
    peer.write_all(b"reply").expect("the peer sends");
    socket.read_exact(&mut bytes).expect("the socket receives");
    assert_eq!(&bytes, b"reply");
}
