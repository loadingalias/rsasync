//! `probe facade`: the cost of the safe API against direct use of the driver. It runs one operation
//! of an example through a driver that its own loop drives, through the root of `block_on`, or
//! through a task of one movable worker. Each path uses the same buffers and the same checks.
//!
//! It prints one JSON line with the time of one round. `probe/facade.py` compares the paths. It also
//! counts the system calls of a round, and its user instructions at two sizes: a path that copies the
//! bytes executes more of them for the larger size.

use core::future::Future;
use core::net::{Ipv4Addr, SocketAddr};
use core::pin::pin;
use core::sync::atomic::{AtomicU32, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::io::{self, Write as _};
use std::sync::Arc;
use std::task::Wake;
use std::time::Instant;

use rsasync::buffer::{Backing, Buffer as _, BufferMut as _, Lease};
use rsasync::driver::{Config, Datagram, Driver, OpenOptions, TcpOptions, UdpOptions, WriteMode};
use rsasync::runtime::Runtime;
use rsasync::task::Outcome;

use crate::value;

type Error = Box<dyn core::error::Error + Send + Sync>;

/// The operation of each round.
#[derive(Clone, Copy)]
enum Kind {
    /// A send, and the receive of its bytes.
    Tcp,
    /// A datagram, and its receive.
    Udp,
    /// A read at offset 0 of a file in the page cache.
    File,
}

/// The work of one run.
#[derive(Clone, Copy)]
struct Plan {
    kind: Kind,
    /// The payload of each round.
    bytes: usize,
    /// The rounds that the time counts, after a warm-up of the tenth part.
    count: u32,
}

/// Runs `--path direct|local|movable --op tcp|udp|file --bytes N --count N`.
pub(crate) fn run(arguments: &[String]) -> Result<(), Error> {
    let path: String = value(arguments, "path")?;
    let op: String = value(arguments, "op")?;
    let kind = match op.as_str() {
        "tcp" => Kind::Tcp,
        "udp" => Kind::Udp,
        "file" => Kind::File,
        other => return Err(format!("--op: {other:?} is not tcp, udp, or file").into()),
    };
    let plan = Plan {
        kind,
        bytes: value(arguments, "bytes")?,
        count: value(arguments, "count")?,
    };
    let time = match path.as_str() {
        "direct" => direct(plan)?,
        "local" => {
            let runtime = Runtime::builder().build()?;
            runtime
                .block_on(local::rounds(plan))
                .map_err(|error| error.to_string())??
        }
        "movable" => {
            let runtime = Runtime::builder().movable_workers(1).build()?;
            match runtime.handle()?.spawn_movable(movable::rounds(plan))?.join_blocking() {
                Outcome::Completed(time) => time?,
                other => return Err(format!("the task ended with {other:?}").into()),
            }
        }
        other => return Err(format!("--path: {other:?} is not direct, local, or movable").into()),
    };
    let ns = time.as_secs_f64() * 1e9 / f64::from(plan.count);
    writeln!(io::stdout(), r#"{{"path":"{path}","op":"{op}","ns":{ns:.1}}}"#)?;
    Ok(())
}

impl Plan {
    /// The bytes that each round sends, and the buffer that it receives them in.
    fn buffers(&self) -> (Lease, Backing) {
        (
            Lease::from(vec![7; self.bytes]),
            Backing::from(Vec::with_capacity(self.bytes)),
        )
    }

    /// Checks that a transfer took all its bytes.
    fn whole(&self, count: io::Result<usize>) -> Result<(), Error> {
        let count = count?;
        if count == self.bytes {
            Ok(())
        } else {
            Err(format!("a transfer took {count} of {} bytes", self.bytes).into())
        }
    }
}

/// Counts the rounds of a plan, and starts the time after the warm-up.
struct Rounds {
    left: u32,
    count: u32,
    start: Instant,
}

impl Rounds {
    fn new(count: u32) -> Self {
        Self {
            left: count.saturating_add(count / 10),
            count,
            start: Instant::now(),
        }
    }

    fn next(&mut self) -> bool {
        if self.left == self.count {
            self.start = Instant::now();
        }
        let more = self.left > 0;
        self.left = self.left.saturating_sub(1);
        more
    }
}

fn loopback() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

fn options() -> OpenOptions {
    OpenOptions::new().read(true).write(true).create(true).truncate(true)
}

fn direct(plan: Plan) -> Result<Duration, Error> {
    let mut driver = Driver::new(Config::new())?;
    let driver = &mut driver;
    let waiter = Arc::default();
    let (mut lease, mut buffer) = plan.buffers();
    let mut done;
    let mut rounds;
    match plan.kind {
        Kind::Tcp => {
            let bind = driver.bind(loopback(), TcpOptions::default())?;
            let mut listener = drive(driver, &waiter, bind)???;
            let connect = driver.connect(listener.local_addr(), TcpOptions::default())?;
            let mut client = drive(driver, &waiter, connect)???;
            let accept = driver.accept(&mut listener)?;
            let (mut server, _) = drive(driver, &waiter, accept)???;
            rounds = Rounds::new(plan.count);
            while rounds.next() {
                let send = driver.send(&mut client, lease)?;
                (done, lease) = drive(driver, &waiter, send)??;
                plan.whole(done)?;
                let receive = driver.recv(&mut server, buffer)?;
                (done, buffer) = drive(driver, &waiter, receive)??;
                plan.whole(done)?;
                buffer.truncate(0);
            }
        }
        Kind::Udp => {
            let bind = driver.bind_udp(loopback(), UdpOptions::default())?;
            let mut server = drive(driver, &waiter, bind)???;
            let bind = driver.bind_udp(loopback(), UdpOptions::default())?;
            let mut client = drive(driver, &waiter, bind)???;
            let mut datagram = Datagram::new(lease, server.local_addr());
            rounds = Rounds::new(plan.count);
            while rounds.next() {
                let send = driver.send_to(&mut client, datagram)?;
                (done, datagram) = drive(driver, &waiter, send)??;
                done?;
                let receive = driver.recv_from(&mut server, buffer)?;
                let received;
                (received, buffer) = drive(driver, &waiter, receive)??;
                received?;
                plan.whole(Ok(buffer.initialized()))?;
                buffer.truncate(0);
            }
        }
        Kind::File => {
            let path = std::env::temp_dir().join(format!("rsasync-facade-{}", std::process::id()));
            let open = driver.open_file(&path, options())?;
            let file = drive(driver, &waiter, open)???;
            std::fs::remove_file(&path)?;
            let write = driver.write_at(&file, lease, 0, WriteMode::Plain)?;
            plan.whole(drive(driver, &waiter, write)??.0)?;
            rounds = Rounds::new(plan.count);
            while rounds.next() {
                let read = driver.read_at(&file, buffer, 0)?;
                (done, buffer) = drive(driver, &waiter, read)??;
                plan.whole(done)?;
                buffer.truncate(0);
            }
        }
    }
    Ok(rounds.start.elapsed())
}

/// The rounds with the types of one module of the safe API.
macro_rules! safe {
    ($module:ident) => {
        mod $module {
            use super::*;
            use rsasync::$module::{File, TcpListener, TcpStream, UdpSocket};

            pub(super) async fn rounds(plan: Plan) -> Result<Duration, Error> {
                let (mut lease, mut buffer) = plan.buffers();
                let mut done;
                let mut rounds;
                match plan.kind {
                    Kind::Tcp => {
                        let mut listener = TcpListener::bind(loopback(), TcpOptions::default())?.await??;
                        let connect = TcpStream::connect(listener.local_addr(), TcpOptions::default())?;
                        let (mut server, _) = listener.accept()?.await??;
                        let mut client = connect.await??;
                        rounds = Rounds::new(plan.count);
                        while rounds.next() {
                            (done, lease) = client.send(lease)?.await?;
                            plan.whole(done)?;
                            (done, buffer) = server.recv(buffer)?.await?;
                            plan.whole(done)?;
                            buffer.truncate(0);
                        }
                    }
                    Kind::Udp => {
                        let mut server = UdpSocket::bind(loopback(), UdpOptions::default())?.await??;
                        let mut client = UdpSocket::bind(loopback(), UdpOptions::default())?.await??;
                        let mut datagram = Datagram::new(lease, server.local_addr());
                        rounds = Rounds::new(plan.count);
                        while rounds.next() {
                            (done, datagram) = client.send_to(datagram)?.await?;
                            done?;
                            let received;
                            (received, buffer) = server.recv_from(buffer)?.await?;
                            received?;
                            plan.whole(Ok(buffer.initialized()))?;
                            buffer.truncate(0);
                        }
                    }
                    Kind::File => {
                        let path = std::env::temp_dir().join(format!("rsasync-facade-{}", std::process::id()));
                        let file = File::open(&path, options())?.await??;
                        std::fs::remove_file(&path)?;
                        plan.whole(file.write_at(lease, 0, WriteMode::Plain)?.await?.0)?;
                        rounds = Rounds::new(plan.count);
                        while rounds.next() {
                            (done, buffer) = file.read_at(buffer, 0)?.await?;
                            plan.whole(done)?;
                            buffer.truncate(0);
                        }
                    }
                }
                Ok(rounds.start.elapsed())
            }
        }
    };
}

safe!(local);
safe!(movable);

/// Drives `driver` until `future` is ready. The wait submits too, so an operation that waits enters
/// the kernel one time, as in the loop of a local owner.
fn drive<F: Future>(driver: &mut Driver, waiter: &Arc<Count>, future: F) -> io::Result<F::Output> {
    let waker = Waker::from(Arc::clone(waiter));
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        let seen = waiter.0.load(Ordering::Relaxed);
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return Ok(output);
        }
        while waiter.0.load(Ordering::Relaxed) == seen {
            if driver.turn_before_wait()?.more() {
                driver.turn()?;
            } else if waiter.0.load(Ordering::Relaxed) == seen {
                driver.wait()?;
            }
        }
    }
}

/// A waker that counts its wakes.
#[derive(Default)]
struct Count(AtomicU32);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
