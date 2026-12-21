//! The steps of the example. Each step writes one line for each outcome.

use core::error::Error;
use core::future::Future;
use core::net::SocketAddr;
use core::num::NonZeroU64;
use core::pin::pin;
use core::sync::atomic::{AtomicU32, Ordering};
use core::task::{Context, Poll, Waker};
use std::io::{self, Write};
use std::sync::Arc;
use std::task::Wake;

use rsasync::blocking::{self, Service};
use rsasync::buffer::{Backing, Buffer as _, BufferMut as _, Lease};
use rsasync::capacity::Budget;
use rsasync::driver::{
    Call, Config, Datagram, Driver, Incomplete, OpenOptions, SendCount, SyncMode, TcpOptions, UdpOptions, WriteMode,
};

/// The error number of an operation that a cancel ended, on Linux.
#[cfg(target_os = "linux")]
const ECANCELED: i32 = 125;
/// `ECANCELED` in the Apple SDK (`sys/errno.h`).
#[cfg(target_vendor = "apple")]
const ECANCELED: i32 = 89;

/// The drain limit of the example, so that the step of the zero-copy close takes little time.
#[cfg(target_os = "linux")]
const DRAIN_LIMIT: core::time::Duration = core::time::Duration::from_millis(200);

/// Selects the backend and sets a short drain limit on Linux.
pub(crate) fn driver() -> Result<Driver, rsasync::driver::Error> {
    let config = Config::new();
    #[cfg(target_vendor = "apple")]
    let config = config.backend(rsasync::driver::Backend::Kqueue);
    #[cfg(target_os = "linux")]
    let config = config.drain_limit(DRAIN_LIMIT, rsasync::time::Suspend::Pauses);
    Driver::new(config)
}

/// Runs each step on one driver, then ends the driver and the blocking service.
pub(crate) fn run(mut driver: Driver, out: &mut impl Write) -> Result<(), Box<dyn Error>> {
    let report = driver.report();
    writeln!(
        out,
        "report: {} helper threads; set_file_len route: {:?}",
        report.helper_threads(),
        report.route(Call::SetFileLen)
    )?;
    // The driver gives the service only the calls whose route is `Route::BlockingService`.
    let budget = Budget::new(NonZeroU64::try_from(1_u64 << 20)?);
    let service = Service::new(&budget, blocking::Config::new().threads(1).jobs(4).stack(256 << 10))?;
    driver.use_blocking(service.submitter());

    file(&mut driver, out)?;
    tcp(&mut driver, out)?;
    #[cfg(target_os = "linux")]
    zero_copy_close(&mut driver, out)?;
    udp(&mut driver, out)?;

    // Each close ended each operation of its resource, so teardown has nothing to cancel.
    let teardown = driver.teardown()?;
    writeln!(
        out,
        "driver: teardown cancelled {} operations and kept {} children",
        teardown.cancelled(),
        teardown.kept()
    )?;
    #[cfg(target_os = "linux")]
    writeln!(
        out,
        "driver: teardown counted {} close with a pending release and {} reset",
        teardown.detached(),
        teardown.resets()
    )?;
    let teardown = service.teardown();
    writeln!(
        out,
        "blocking service: teardown found {} running jobs and dropped {} jobs",
        teardown.running(),
        teardown.dropped()
    )?;
    Ok(())
}

/// A file: a write, a sync, an exact read that ends early, a change of the length, and a read
/// into the same buffer.
fn file(driver: &mut Driver, out: &mut impl Write) -> Result<(), Box<dyn Error>> {
    let waiter = Arc::default();
    let path = std::env::temp_dir().join(format!("rsasync-driver-only-{}", std::process::id()));
    let options = OpenOptions::new().read(true).write(true).create(true).truncate(true);
    let open = driver.open_file(&path, options)?;
    let file = drive(driver, &waiter, open)???;

    let write = driver.write_at(&file, Lease::from(b"hello world".to_vec()), 0, WriteMode::Plain)?;
    let (written, _lease) = drive(driver, &waiter, write)??;
    let sync = driver.sync(&file, SyncMode::Data)?;
    drive(driver, &waiter, sync)???;
    writeln!(out, "file: wrote {} bytes and made them durable", written?)?;

    // An exact read of more bytes than the file has fails, and its buffer holds the bytes that
    // the read put in.
    let read = driver.read_exact_at(&file, Backing::from(Vec::with_capacity(16)), 0)?;
    let (read, mut buffer) = drive(driver, &waiter, read)??;
    let error = read.err().ok_or("the exact read of 16 bytes did not fail")?;
    let incomplete = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<Incomplete>().copied());
    let count = incomplete.ok_or(error)?.read();
    writeln!(
        out,
        "file: an exact read of 16 bytes stopped at the end of the file after {count} bytes: {:?}",
        text(&buffer)
    )?;

    // On a kernel with no ring operation for it, the change of the length runs on the service.
    let set = driver.set_file_len(&file, 5)?;
    drive(driver, &waiter, set)???;
    let len = driver.file_len(&file)?;
    let len = drive(driver, &waiter, len)???;
    writeln!(out, "file: set the length to 5, and the length is {len}")?;

    buffer.truncate(0);
    let read = driver.read_at(&file, buffer, 0)?;
    let (read, buffer) = drive(driver, &waiter, read)??;
    writeln!(
        out,
        "file: the same buffer then read {} bytes: {:?}",
        read?,
        text(&buffer)
    )?;

    let close = driver.close_file(file)?;
    drive(driver, &waiter, close)??;
    let unlink = driver.unlink(&path)?;
    drive(driver, &waiter, unlink)???;
    writeln!(out, "file: closed and removed the file")?;
    Ok(())
}

/// A TCP connection: a receive that wakes its current waiter, partial progress, a cancel, a
/// dropped receive, a dropped accept, and close.
fn tcp(driver: &mut Driver, out: &mut impl Write) -> Result<(), Box<dyn Error>> {
    let waiter = Arc::default();
    let bind = driver.bind(loopback(), TcpOptions::default())?;
    let mut listener = drive(driver, &waiter, bind)???;
    let connect = driver.connect(listener.local_addr(), TcpOptions::default())?;
    let mut client = drive(driver, &waiter, connect)???;
    let accept = driver.accept(&mut listener)?;
    let (mut server, _peer) = drive(driver, &waiter, accept)???;

    // The receive gives its completion through the waker of its latest poll.
    let (earlier, current) = (Arc::new(Count::default()), Arc::new(Count::default()));
    let receive = driver.recv(&mut server, Backing::from(Vec::with_capacity(8)))?;
    let mut receive = pin!(receive);
    for count in [&earlier, &current] {
        let waker = Waker::from(Arc::clone(count));
        if receive.as_mut().poll(&mut Context::from_waker(&waker)).is_ready() {
            return Err("the receive was ready before the send".into());
        }
    }
    let send = driver.send(&mut client, Lease::from(b"hello world".to_vec()))?;
    let (sent, _lease) = drive(driver, &waiter, send)??;
    let sent = sent?;
    let (received, mut buffer) = drive(driver, &current, receive)??;
    writeln!(
        out,
        "tcp: the receive woke its current waiter {} time and its earlier waiter {} times",
        current.wakes(),
        earlier.wakes()
    )?;
    writeln!(
        out,
        "tcp: the receive gave {} of the {sent} sent bytes: {:?}",
        received?,
        text(&buffer)
    )?;

    buffer.truncate(0);
    let receive = driver.recv(&mut server, buffer)?;
    let (received, mut buffer) = drive(driver, &waiter, receive)??;
    received?;
    writeln!(out, "tcp: the same buffer then received the rest: {:?}", text(&buffer))?;

    // A cancel keeps the interest: the future gives the result and the buffer.
    buffer.truncate(0);
    let receive = driver.recv(&mut server, buffer)?;
    receive.cancel();
    let (received, buffer) = drive(driver, &waiter, receive)??;
    let outcome = match received {
        Err(error) if error.raw_os_error() == Some(ECANCELED) => "ECANCELED".to_owned(),
        Err(error) => error.to_string(),
        Ok(count) => format!("{count} bytes"),
    };
    writeln!(out, "tcp: the cancelled receive gave {outcome} and its buffer back")?;
    let send = driver.send(&mut client, Lease::from(b"again".to_vec()))?;
    drive(driver, &waiter, send)??.0?;
    let receive = driver.recv(&mut server, buffer)?;
    let (received, buffer) = drive(driver, &waiter, receive)??;
    received?;
    writeln!(out, "tcp: the same buffer then received {:?}", text(&buffer))?;

    // A drop ends the interest, not the operation: the driver keeps the buffer until the kernel
    // ends the receive, and the bytes stay with the stream.
    drop(driver.recv(&mut server, Backing::from(Vec::with_capacity(8)))?);
    let send = driver.send(&mut client, Lease::from(b"late".to_vec()))?;
    drive(driver, &waiter, send)??.0?;
    let receive = driver.recv(&mut server, Backing::from(Vec::with_capacity(8)))?;
    let (received, buffer) = drive(driver, &waiter, receive)??;
    received?;
    writeln!(
        out,
        "tcp: after a dropped receive, the next receive gave {:?}",
        text(&buffer)
    )?;

    drop(driver.accept(&mut listener)?);
    let close = driver.close_listener(listener)?;
    drive(driver, &waiter, close)??;
    writeln!(out, "tcp: closed the listener after a dropped accept")?;
    // No dropped send owes a count of sent bytes.
    let mut sent = [SendCount::Settled; 2];
    for (stream, sent) in [server, client].into_iter().zip(&mut sent) {
        let close = driver.close(stream)?;
        *sent = drive(driver, &waiter, close)??.sent();
    }
    writeln!(out, "tcp: closed both streams; Closed::sent() gives {sent:?}")?;
    Ok(())
}

/// A zero-copy send whose release waits for the peer, and a close that does not wait for it. The
/// driver resets the connection at its drain limit, and the release then gives the payload back.
#[cfg(target_os = "linux")]
fn zero_copy_close(driver: &mut Driver, out: &mut impl Write) -> Result<(), Box<dyn Error>> {
    if !driver
        .report()
        .probed()
        .contains(rsasync::driver::Feature::ZeroCopySend)
    {
        writeln!(out, "tcp: this kernel has no zero-copy send")?;
        return Ok(());
    }
    let waiter = Arc::default();
    // The peer reads no byte and has the smallest receive buffer, and a copy send fills the send
    // queue. So the kernel keeps the bytes of the zero-copy send, and its release waits.
    let small = TcpOptions {
        receive_buffer: Some(1),
        ..TcpOptions::default()
    };
    let large = TcpOptions {
        send_buffer: Some(256 << 10),
        ..TcpOptions::default()
    };
    let bind = driver.bind(loopback(), small)?;
    let mut listener = drive(driver, &waiter, bind)???;
    let connect = driver.connect(listener.local_addr(), large)?;
    let mut stream = drive(driver, &waiter, connect)???;
    let accept = driver.accept(&mut listener)?;
    let (peer, _address) = drive(driver, &waiter, accept)???;
    let fill = driver.send(&mut stream, Lease::from(vec![0; 128 << 10]))?;
    drive(driver, &waiter, fill)??.0?;
    let (send, release) = driver.send_zero_copy(&mut stream, Lease::from(vec![1; 4096]))?;
    let sent = drive(driver, &waiter, send)???;

    // The close does not wait for the release. The driver keeps the payload and the descriptor,
    // and the next turn reports the drain limit of the stream.
    let close = driver.close(stream)?;
    drive(driver, &waiter, close)??;
    writeln!(
        out,
        "tcp: a zero-copy send sent {sent} bytes, and the close returned before its release; a drain limit waits: {}",
        driver.turn()?.deadline().is_some()
    )?;
    // The loop waits at most until the drain limit. The turn after it resets the connection, and
    // the release then comes with no peer.
    let (_usage, lease) = drive(driver, &waiter, release)??;
    writeln!(
        out,
        "tcp: after the drain limit, the release gave the {} bytes back",
        lease.bytes().len()
    )?;
    let close = driver.close_listener(listener)?;
    drive(driver, &waiter, close)??;
    let close = driver.close(peer)?;
    drive(driver, &waiter, close)??;
    Ok(())
}

/// UDP datagrams: a truncated receive, the same buffer for the next datagram, a dropped receive,
/// and close.
fn udp(driver: &mut Driver, out: &mut impl Write) -> Result<(), Box<dyn Error>> {
    let waiter = Arc::default();
    let bind = driver.bind_udp(loopback(), UdpOptions::default())?;
    let mut receiver = drive(driver, &waiter, bind)???;
    let bind = driver.bind_udp(loopback(), UdpOptions::default())?;
    let mut sender = drive(driver, &waiter, bind)???;
    let to = receiver.local_addr();

    let send = driver.send_to(&mut sender, Datagram::new(Lease::from(b"ping!".to_vec()), to))?;
    drive(driver, &waiter, send)??.0?;
    let receive = driver.recv_from(&mut receiver, Backing::from(Vec::with_capacity(4)))?;
    let (received, mut buffer) = drive(driver, &waiter, receive)??;
    writeln!(
        out,
        "udp: a receive into 4 bytes gave {:?}, truncated: {}",
        text(&buffer),
        received?.truncated
    )?;

    let send = driver.send_to(&mut sender, Datagram::new(Lease::from(b"pong".to_vec()), to))?;
    drive(driver, &waiter, send)??.0?;
    buffer.truncate(0);
    let receive = driver.recv_from(&mut receiver, buffer)?;
    let (received, buffer) = drive(driver, &waiter, receive)??;
    writeln!(
        out,
        "udp: the same buffer then received {:?}, truncated: {}",
        text(&buffer),
        received?.truncated
    )?;

    // A drop ends the interest: a datagram that the dropped receive took stays with the socket.
    drop(driver.recv_from(&mut receiver, Backing::from(Vec::with_capacity(8)))?);
    let send = driver.send_to(&mut sender, Datagram::new(Lease::from(b"late".to_vec()), to))?;
    drive(driver, &waiter, send)??.0?;
    let receive = driver.recv_from(&mut receiver, Backing::from(Vec::with_capacity(8)))?;
    let (received, buffer) = drive(driver, &waiter, receive)??;
    received?;
    writeln!(
        out,
        "udp: after a dropped receive, the next receive gave {:?}",
        text(&buffer)
    )?;

    for socket in [receiver, sender] {
        let close = driver.close_udp(socket)?;
        drive(driver, &waiter, close)??;
    }
    writeln!(out, "udp: closed both sockets")?;
    Ok(())
}

/// Drives `driver` until `future` is ready: the loop of the caller. The loop polls the future
/// again only after the future woke `waiter`, because the driver gives each completion through
/// the waker of the latest poll. On Linux, a stream that closed with a pending zero-copy release
/// has a drain limit, and the turn at that instant resets its connection. So the loop waits at
/// most until the deadline of the turn.
fn drive<F: Future>(driver: &mut Driver, waiter: &Arc<Count>, future: F) -> io::Result<F::Output> {
    let waker = Waker::from(Arc::clone(waiter));
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        let seen = waiter.wakes();
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return Ok(output);
        }
        while waiter.wakes() == seen {
            let turn = driver.turn()?;
            if turn.more() || waiter.wakes() != seen {
                continue;
            }
            #[cfg(target_os = "linux")]
            if let Some(limit) = turn.deadline() {
                let clock =
                    rsasync::clock::NativeClock::new(rsasync::time::Suspend::Pauses).map_err(io::Error::other)?;
                driver.wait_until(limit, clock)?;
                continue;
            }
            driver.wait()?;
        }
    }
}

/// A waker that counts its wakes.
#[derive(Debug, Default)]
struct Count(AtomicU32);

impl Count {
    fn wakes(&self) -> u32 {
        self.0.load(Ordering::Relaxed)
    }
}

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// An address on the loopback interface, with a port that the system selects.
fn loopback() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

/// The bytes of `buffer`, as text.
fn text(buffer: &Backing) -> String {
    String::from_utf8_lossy(buffer.bytes()).into_owned()
}
