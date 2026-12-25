//! `probe facade`: the cost of the safe API against direct use of the driver. It runs one operation
//! of an example through a driver that its own loop drives, through the root of `block_on`, or
//! through a task of one movable worker. Each path uses the same buffers and the same checks.
//!
//! It prints one JSON line with the time of one round. `probe/facade.py` compares the paths. It also
//! counts the system calls of a round, and its user instructions at two sizes: a path that copies the
//! bytes executes more of them for the larger size.

use core::net::{Ipv4Addr, SocketAddr};
use core::time::Duration;
use std::io::{self, Write as _};
use std::time::Instant;

use rsasync::buffer::{Backing, Buffer as _, BufferMut as _, Lease};
use rsasync::driver::{Config, Datagram, Driver, OpenOptions, TcpOptions, UdpOptions, WriteMode};
use rsasync::runtime::Runtime;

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
            runtime.block_on(local::rounds(plan))??
        }
        "movable" => {
            let runtime = Runtime::builder().movable_workers(1).build()?;
            runtime
                .handle()?
                .spawn_movable(movable::rounds(plan))?
                .join_blocking()??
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
    let (mut lease, mut buffer) = plan.buffers();
    let mut done;
    let mut rounds;
    match plan.kind {
        Kind::Tcp => {
            let bind = driver.bind(loopback(), TcpOptions::default())?;
            let mut listener = driver.block_on(bind)???;
            let connect = driver.connect(listener.local_addr(), TcpOptions::default())?;
            let mut client = driver.block_on(connect)???;
            let accept = driver.accept(&mut listener)?;
            let (mut server, _) = driver.block_on(accept)???;
            rounds = Rounds::new(plan.count);
            while rounds.next() {
                let send = driver.send(&mut client, lease)?;
                (done, lease) = driver.block_on(send)??;
                plan.whole(done)?;
                let receive = driver.recv(&mut server, buffer)?;
                (done, buffer) = driver.block_on(receive)??;
                plan.whole(done)?;
                buffer.truncate(0);
            }
        }
        Kind::Udp => {
            let bind = driver.bind_udp(loopback(), UdpOptions::default())?;
            let mut server = driver.block_on(bind)???;
            let bind = driver.bind_udp(loopback(), UdpOptions::default())?;
            let mut client = driver.block_on(bind)???;
            let mut datagram = Datagram::new(lease, server.local_addr());
            rounds = Rounds::new(plan.count);
            while rounds.next() {
                let send = driver.send_to(&mut client, datagram)?;
                (done, datagram) = driver.block_on(send)??;
                done?;
                let receive = driver.recv_from(&mut server, buffer)?;
                let received;
                (received, buffer) = driver.block_on(receive)??;
                received?;
                plan.whole(Ok(buffer.initialized()))?;
                buffer.truncate(0);
            }
        }
        Kind::File => {
            let path = std::env::temp_dir().join(format!("rsasync-facade-{}", std::process::id()));
            let open = driver.open_file(&path, options())?;
            let file = driver.block_on(open)???;
            std::fs::remove_file(&path)?;
            let write = driver.write_at(&file, lease, 0, WriteMode::Plain)?;
            plan.whole(driver.block_on(write)??.0)?;
            rounds = Rounds::new(plan.count);
            while rounds.next() {
                let read = driver.read_at(&file, buffer, 0)?;
                (done, buffer) = driver.block_on(read)??;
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
