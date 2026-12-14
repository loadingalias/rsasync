//! The kTLS calls on a socket that `std` owns and on one that Tokio owns. The test opens each record
//! that the socket sends with the AEAD of rscrypto, and it seals each record that the socket
//! receives in the same way, by the nonce and the additional data of RFC 8446, section 5.

use core::mem::MaybeUninit;
use core::net::Ipv4Addr;
use core::time::Duration;
use std::io::{self, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsFd as _, BorrowedFd};
use std::thread;
use std::time::Instant;
use std::vec::Vec;

use rscrypto::aead::Nonce96;
use rscrypto::aead::expert::AeadWithNonce as _;
use rscrypto::{Aead as _, Aes128Gcm, Aes128GcmKey, Aes256Gcm, Aes256GcmKey, ChaCha20Poly1305, ChaCha20Poly1305Key};
use tokio::io::Interest;

use super::{ContentType, Direction, Keys, Refused, Suite, Support, install, probe, recv, send, sessions};

/// The sequence number of the first record of each direction. It is not 0, so an install that gives
/// the kernel another sequence number fails the first record.
const FIRST: u64 = 7;

/// The longest wait of a test for a record.
const WAIT: Duration = Duration::from_secs(10);

/// A KeyUpdate handshake message with `update_not_requested` (RFC 8446, section 4.6.3).
const KEY_UPDATE: [u8; 5] = [24, 0, 0, 1, 0];

/// The records of each content type that a test sends in each direction.
const RECORDS: [(ContentType, &[u8]); 3] = [
    (ContentType::APPLICATION_DATA, b"hello"),
    (ContentType::ALERT, &[1, 0]),
    (ContentType::HANDSHAKE, &KEY_UPDATE),
];

/// The keys of `suite` whose key bytes are `byte`, with an IV of other bytes.
const fn keys(suite: Suite, byte: u8) -> Keys {
    let iv = [byte ^ 0x30; 12];
    match suite {
        Suite::Aes128Gcm => Keys::Aes128Gcm { key: [byte; 16], iv },
        Suite::Aes256Gcm => Keys::Aes256Gcm { key: [byte; 32], iv },
        Suite::ChaCha20Poly1305 => Keys::ChaCha20Poly1305 { key: [byte; 32], iv },
    }
}

/// The AEAD of one suite, from rscrypto.
enum Cipher {
    Aes128Gcm(Aes128Gcm),
    Aes256Gcm(Aes256Gcm),
    ChaCha20Poly1305(ChaCha20Poly1305),
}

/// The records of one direction, which the test seals or opens with rscrypto.
struct Traffic {
    cipher: Cipher,
    iv: [u8; 12],
    sequence: u64,
}

impl Traffic {
    /// The records with `keys` from the sequence number `sequence`.
    fn new(keys: &Keys, sequence: u64) -> Self {
        let (cipher, iv) = match keys {
            Keys::Aes128Gcm { key, iv } => (Cipher::Aes128Gcm(Aes128Gcm::new(&Aes128GcmKey::from_bytes(*key))), *iv),
            Keys::Aes256Gcm { key, iv } => (Cipher::Aes256Gcm(Aes256Gcm::new(&Aes256GcmKey::from_bytes(*key))), *iv),
            Keys::ChaCha20Poly1305 { key, iv } => (
                Cipher::ChaCha20Poly1305(ChaCha20Poly1305::new(&ChaCha20Poly1305Key::from_bytes(*key))),
                *iv,
            ),
        };
        Self { cipher, iv, sequence }
    }

    /// The nonce of the next record: the IV, with the sequence number in network byte order
    /// combined into its last 8 bytes (RFC 8446, section 5.3). The sequence number then advances.
    fn nonce(&mut self) -> Nonce96 {
        let mut nonce = self.iv;
        for (byte, sequence) in nonce[4..].iter_mut().zip(self.sequence.to_be_bytes()) {
            *byte ^= sequence;
        }
        self.sequence += 1;
        Nonce96::from_bytes(nonce)
    }

    /// One record of `content` and `content_type`, with no padding: the header, then the sealed
    /// content, its type, and the tag (RFC 8446, section 5.2).
    fn seal(&mut self, content_type: ContentType, content: &[u8]) -> Vec<u8> {
        let inner = [content, &[content_type.0]].concat();
        let header = header(inner.len() + 16);
        let nonce = self.nonce();
        let body = match &self.cipher {
            Cipher::Aes128Gcm(cipher) => cipher.encrypt_to_vec(&nonce, &header, &inner),
            Cipher::Aes256Gcm(cipher) => cipher.encrypt_to_vec(&nonce, &header, &inner),
            Cipher::ChaCha20Poly1305(cipher) => cipher.encrypt_to_vec(&nonce, &header, &inner),
        }
        .expect("the record has a valid length");
        [&header[..], &body].concat()
    }

    /// The content type and the content of `record`, a header and its body. A record that does
    /// not open fails the test.
    fn open(&mut self, record: &[u8]) -> (ContentType, Vec<u8>) {
        let (header, body) = record.split_at(5);
        assert_eq!(
            &header[..3],
            &[23, 3, 3],
            "the record has another outer type or version"
        );
        let nonce = self.nonce();
        let mut inner = match &self.cipher {
            Cipher::Aes128Gcm(cipher) => cipher.decrypt_to_vec(&nonce, header, body),
            Cipher::Aes256Gcm(cipher) => cipher.decrypt_to_vec(&nonce, header, body),
            Cipher::ChaCha20Poly1305(cipher) => cipher.decrypt_to_vec(&nonce, header, body),
        }
        .expect("the record opens with its keys and its sequence number");
        // The content type is the last byte that is not padding.
        let end = inner
            .iter()
            .rposition(|&byte| byte != 0)
            .expect("the record has a content type");
        let content_type = ContentType(inner[end]);
        inner.truncate(end);
        (content_type, inner)
    }
}

/// The header of a record whose body has `len` bytes: the outer type application data and the
/// legacy version 1.2. It is the additional data of the AEAD.
fn header(len: usize) -> [u8; 5] {
    let [high, low] = u16::try_from(len).expect("a test record is short").to_be_bytes();
    [23, 3, 3, high, low]
}

/// Reads one record from `peer`.
fn record(peer: &mut TcpStream) -> Vec<u8> {
    let mut header = [0; 5];
    peer.read_exact(&mut header).expect("the peer reads a record header");
    let mut body = std::vec![0; usize::from(u16::from_be_bytes([header[3], header[4]]))];
    peer.read_exact(&mut body).expect("the peer reads a record body");
    [&header[..], &body].concat()
}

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
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("the loopback address binds");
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
