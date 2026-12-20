//! Compare one registered operation with its overlapped form at depth one. A blocking
//! peer echoes each request. Both paths use the same pool, packet sizes and wait loop.

use core::net::SocketAddr;
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::io::{self, Read as _, Write as _};
use std::net::{TcpListener, UdpSocket};
use std::thread;
use std::time::Instant;

use rsasync::buffer::{Buffer as _, BufferMut as _, Lease, WriteLoan};
use rsasync::capacity::Budget;
use rsasync::clock::NativeClock;
use rsasync::driver::{Backend, Config, Datagram, Driver, Registered, TcpOptions, TcpStream, UdpOptions};
use rsasync::time::{Deadline, Suspend};

type Result<T> = core::result::Result<T, Box<dyn core::error::Error>>;

const WARM: u32 = 256;
const SAMPLES: u32 = 4096;
const BYTES: usize = 1024;
const TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug)]
enum Mode {
    Iocp,
    Rio,
}

enum Path<T> {
    Iocp(T),
    Rio(Registered<T>),
}

enum Endpoint {
    Stream(Path<TcpStream>),
    Datagram(Path<rsasync::driver::UdpSocket>),
}

enum Peer {
    Tcp(TcpListener),
    Udp(UdpSocket),
}

impl Peer {
    fn echo(self) -> io::Result<()> {
        let mut packet = [0; BYTES];
        match self {
            Self::Tcp(listener) => {
                let (mut socket, _) = listener.accept()?;
                socket.set_nodelay(true)?;
                socket.set_read_timeout(Some(TIMEOUT))?;
                socket.set_write_timeout(Some(TIMEOUT))?;
                for sequence in 0..WARM + SAMPLES {
                    socket.read_exact(&mut packet)?;
                    packet[..4].copy_from_slice(&sequence.to_le_bytes());
                    socket.write_all(&packet)?;
                }
            }
            Self::Udp(socket) => {
                socket.set_read_timeout(Some(TIMEOUT))?;
                for sequence in 0..WARM + SAMPLES {
                    let (count, address) = socket.recv_from(&mut packet)?;
                    packet[..4].copy_from_slice(&sequence.to_le_bytes());
                    if count != BYTES || socket.send_to(&packet, address)? != BYTES {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                }
            }
        }
        Ok(())
    }
}

fn drive<F: Future>(driver: &mut Driver, future: F) -> Result<F::Output> {
    let clock = NativeClock::new(Suspend::Pauses)?;
    let deadline = Deadline::at(clock.now().checked_add(TIMEOUT)?);
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        let turn = driver.turn()?;
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return Ok(output);
        }
        if deadline.is_reached(clock.now())? {
            return Err(io::Error::from(io::ErrorKind::TimedOut).into());
        }
        if !turn.more() {
            driver.wait_until(deadline, clock)?;
        }
    }
}

fn exchange<R: Future, S: Future>(
    driver: &mut Driver,
    start: Instant,
    receive: R,
    send: impl FnOnce(&mut Driver) -> Result<S>,
) -> Result<(S::Output, R::Output, Duration, Duration)> {
    // Registered UDP can lose the echo if the peer sends before a receive is posted.
    driver.turn()?;
    let posted = start.elapsed();
    let start = Instant::now();
    let write = send(driver)?;
    let sent = drive(driver, write)?;
    let sending = start.elapsed();
    let start = Instant::now();
    let received = drive(driver, receive)?;
    Ok((sent, received, sending, posted + start.elapsed()))
}

fn batch(mode: Mode, peer: Peer) -> Result<()> {
    let mut driver = Driver::new(Config::new().backend(Backend::Iocp))?;
    let budget = Budget::new(NonZeroU64::try_from(1 << 20_u32)?);
    driver.register_socket_pool(&budget, NonZeroU32::try_from(2)?, NonZeroU32::try_from(4096)?)?;
    let local = SocketAddr::from(([127, 0, 0, 1], 0));
    let options = TcpOptions {
        no_delay: Some(true),
        ..TcpOptions::default()
    };
    let (protocol, destination, mut endpoint) = match &peer {
        Peer::Tcp(listener) => {
            let address = listener.local_addr()?;
            let socket = match mode {
                Mode::Iocp => {
                    let connect = driver.connect(address, options)?;
                    Path::Iocp(drive(&mut driver, connect)???)
                }
                Mode::Rio => {
                    let connect = driver.connect_registered(address, options)?;
                    Path::Rio(drive(&mut driver, connect)???)
                }
            };
            ("tcp", address, Endpoint::Stream(socket))
        }
        Peer::Udp(socket) => {
            let endpoint = match mode {
                Mode::Iocp => {
                    let bind = driver.bind_udp(local, UdpOptions::default())?;
                    Path::Iocp(drive(&mut driver, bind)???)
                }
                Mode::Rio => {
                    let bind = driver.bind_registered_udp(local, UdpOptions::default())?;
                    Path::Rio(drive(&mut driver, bind)???)
                }
            };
            ("udp", socket.local_addr()?, Endpoint::Datagram(endpoint))
        }
    };
    let mut payload: [u8; BYTES] = core::array::from_fn(|i| i.to_le_bytes()[0]);
    let mut packet = WriteLoan::new(driver.socket_buffer().ok_or("no send slot")?);
    packet.fill_from(&payload);
    let mut send = Lease::from(packet.into_inner());
    let mut receive = driver.socket_buffer().ok_or("no receive slot")?;
    let echo = thread::spawn(move || peer.echo());
    let (mut sends, mut receives) = (Duration::ZERO, Duration::ZERO);
    for sample in 0..WARM + SAMPLES {
        let start = Instant::now();
        let (sent, received);
        (send, receive, sent, received) = match &mut endpoint {
            Endpoint::Stream(path) => {
                let (write, read, tx, rx) = match path {
                    Path::Iocp(socket) => {
                        let (r, w) = socket.split();
                        let read = driver.recv(r, receive)?;
                        exchange(&mut driver, start, read, |d| Ok(d.send(w, send)?))?
                    }
                    Path::Rio(socket) => {
                        let (mut r, mut w) = socket.split();
                        let read = r.recv(&mut driver, receive)?;
                        exchange(&mut driver, start, read, |d| Ok(w.send(d, send)?))?
                    }
                };
                let (count, lease) = write?;
                let (n, buffer) = read?;
                if count? != BYTES || n? != BYTES {
                    return Err("short stream transfer".into());
                }
                (lease, buffer, tx, rx)
            }
            Endpoint::Datagram(path) => {
                let packet = Datagram::new(send, destination);
                let (write, read, tx, rx) = match path {
                    Path::Iocp(socket) => {
                        let (r, w) = socket.split();
                        let read = driver.recv_from(r, receive)?;
                        exchange(&mut driver, start, read, |d| Ok(d.send_to(w, packet)?))?
                    }
                    Path::Rio(socket) => {
                        let (mut r, mut w) = socket.split();
                        let read = r.recv_from(&mut driver, receive)?;
                        exchange(&mut driver, start, read, |d| Ok(w.send_to(d, packet)?))?
                    }
                };
                let (count, packet) = write?;
                let (message, buffer) = read?;
                let datagram = message?;
                if count? != 1 || datagram.source != destination || datagram.truncated {
                    return Err("wrong datagram".into());
                }
                (packet.contents, buffer, tx, rx)
            }
        };
        payload[..4].copy_from_slice(&sample.to_le_bytes());
        if receive.bytes() != payload {
            return Err("incorrect echo".into());
        }
        receive.truncate(0);
        if sample >= WARM {
            sends += sent;
            receives += received;
        }
    }
    echo.join().map_err(|_| "the peer stopped")??;
    drop((receive, send));
    driver.teardown()?;
    if budget.available() != budget.bound() {
        return Err("the pool charge remains".into());
    }
    writeln!(
        io::stdout(),
        "protocol={protocol} mode={mode:?} samples={SAMPLES} send_ns={} receive_ns={}",
        (sends / SAMPLES).as_nanos(),
        (receives / SAMPLES).as_nanos()
    )?;
    Ok(())
}

pub(super) fn run() -> Result<()> {
    for _ in 0..2 {
        for mode in [Mode::Iocp, Mode::Rio, Mode::Rio, Mode::Iocp] {
            batch(mode, Peer::Tcp(TcpListener::bind("127.0.0.1:0")?))?;
            batch(mode, Peer::Udp(UdpSocket::bind("127.0.0.1:0")?))?;
        }
    }
    Ok(())
}
