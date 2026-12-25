//! The replay of `rsasync::replay` as a test of an application uses it.
#![cfg(any(target_os = "linux", target_os = "macos"))]

use core::fmt::Write as _;
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use core::num::NonZeroU64;
use core::pin::pin;
use core::sync::atomic::{AtomicU32, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::fs::File;
use std::io::{ErrorKind, Write as _};
use std::sync::{Arc, Mutex};

use futures_util::future::join;
use rsasync::blocking::{self, Service};
use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::capacity::Budget;
use rsasync::channel::oneshot;
use rsasync::clock::NativeClock;
use rsasync::driver::{
    Close, Config, Datagram, Datagrams, Delivery, Driver, FileRange, SendLimits, TcpOptions, UdpOptions,
};
use rsasync::hook::{self, Event, Hook};
use rsasync::movable::{TcpListener, TcpStream, UdpSocket};
use rsasync::runtime::Runtime;
use rsasync::time::{Deadline, Suspend};
use rsasync::{replay, task};

type Fault = Box<dyn core::error::Error + Send + Sync>;

/// The network as the tasks of each mode see it, in facts that do not depend on the time.
macro_rules! network {
    ($($mode:ident)+) => {$(
        mod $mode {
            use rsasync::$mode::{TcpListener, TcpStream, UdpSocket};

            use super::*;

            /// Reads `stream` to its end. Gives the bytes, and the kind of the error that ended it.
            async fn read(stream: &mut TcpStream) -> Result<(Vec<u8>, Option<ErrorKind>), Fault> {
                let mut bytes = Vec::new();
                loop {
                    let (count, buffer) = stream.recv(Backing::from(Vec::with_capacity(5000)))?.await?;
                    match count {
                        Ok(0) => return Ok((bytes, None)),
                        Ok(_) => bytes.extend_from_slice(buffer.bytes()),
                        Err(error) => return Ok((bytes, Some(error.kind()))),
                    }
                }
            }

            /// The two ends of a new connection to `listener`.
            async fn connect(listener: &mut TcpListener) -> Result<(TcpStream, TcpStream), Fault> {
                let client = TcpStream::connect(listener.local_addr(), TcpOptions::default())?.await??;
                let (server, peer) = listener.accept()?.await??;
                assert_eq!((client.local_addr()?, client.peer_addr()?), (peer, listener.local_addr()));
                assert_eq!((server.peer_addr()?, server.local_addr()?), (peer, listener.local_addr()));
                Ok((client, server))
            }

            async fn send(stream: &mut TcpStream, bytes: &[u8]) -> Result<(), Fault> {
                stream.send_all(Lease::from(bytes.to_vec()))?.await?.0?;
                Ok(())
            }

            pub(super) async fn tcp(ip: IpAddr) -> Result<Vec<String>, Fault> {
                let mut facts = Vec::new();
                let mut listener = TcpListener::bind(SocketAddr::new(ip, 0), TcpOptions::default())?.await??;
                let address = listener.local_addr();
                let second = TcpListener::bind(address, TcpOptions::default())?.await?;
                facts.push(format!("a second listener: {:?}", second.map(drop).map_err(|error| error.kind())));

                // More bytes than a socket takes, and then the end of one direction.
                let bytes: Vec<u8> = (0..400_000_u32).map(|at| (at % 251) as u8).collect();
                let (mut client, mut server) = connect(&mut listener).await?;
                let sent = async {
                    send(&mut client, &bytes).await?;
                    Ok::<_, Fault>(client.shutdown_write()?.await??)
                };
                let (sent, got) = join(sent, read(&mut server)).await;
                sent?;
                assert_eq!(got?, (bytes.clone(), None));

                // The other direction still goes, also with the bytes of a file.
                let mut file = tempfile()?;
                file.write_all(&bytes)?;
                server.set_send_limits(SendLimits::default())?;
                server.admit(Lease::from(b"the file: ".to_vec()))?;
                let end = server.admit_file(FileRange::new(Arc::new(file), 0..400_000))?;
                let answer = async {
                    server.settled(end).await?;
                    Ok::<_, Fault>(server.close()?.await?)
                };
                let (answer, got) = join(answer, read(&mut client)).await;
                answer?;
                let got = got?;
                assert_eq!(got.0.strip_prefix(b"the file: "), Some(&bytes[..]));
                facts.push(format!("after the close of the server: {:?}", got.1));

                let (client, mut server) = connect(&mut listener).await?;
                client.set_options(TcpOptions { close: Some(Close::Reset), ..TcpOptions::default() })?;
                client.close()?.await?;
                facts.push(format!("after a reset: {:?}", read(&mut server).await?));

                // Linux gives an accepted stream the options of its listener. macOS gives no reset.
                let reset = TcpOptions { close: Some(Close::Reset), ..TcpOptions::default() };
                let mut resets = TcpListener::bind(SocketAddr::new(ip, 0), reset)?.await??;
                let (mut client, server) = connect(&mut resets).await?;
                server.close()?.await?;
                facts.push(format!("after a reset of the server: {:?}", read(&mut client).await?));

                let (mut client, server) = connect(&mut listener).await?;
                send(&mut client, b"unread").await?;
                task::sleep(Duration::from_millis(20))?.await?;
                server.close()?.await?;
                facts.push(format!("after a close with unread bytes: {:?}", read(&mut client).await?));

                listener.close()?.await?;
                let refused = TcpStream::connect(address, TcpOptions::default())?.await?;
                facts.push(format!("with no listener: {:?}", refused.map(drop).map_err(|error| error.kind())));
                Ok(facts)
            }

            pub(super) async fn udp(ip: IpAddr) -> Result<Vec<String>, Fault> {
                let any = SocketAddr::new(ip, 0);
                let mut left = UdpSocket::bind(any, UdpOptions::default())?.await??;
                let mut right = UdpSocket::bind(any, UdpOptions::default())?.await??;
                let to = right.local_addr();
                let datagram = |bytes: &[u8]| Datagram::new(Lease::from(bytes.to_vec()), to);
                let mut facts = Vec::new();
                for (arrive, batch) in [
                    (3, vec![datagram(b"one"), datagram(b""), datagram(b"longer than the buffer")]),
                    (2, vec![Datagram { segment_size: Some(4), ..datagram(b"in parts") }]),
                    // The systems take datagrams of different sizes.
                    (1, vec![datagram(&[0; 9_217])]),
                    (1, vec![datagram(&[0; 65_508])]),
                    (1, vec![datagram(&[0; 65_528])]),
                ] {
                    let mut datagrams = Datagrams::with_capacity(batch.len());
                    batch.into_iter().for_each(|one| datagrams.push(one));
                    let sent = left.send_batch(datagrams)?.await?.0.map_err(|error| error.kind());
                    let mut came = Vec::new();
                    for _ in 0..if sent.is_ok() { arrive } else { 0 } {
                        let (received, buffer) = right.recv_from(Backing::from(Vec::with_capacity(8)))?.await?;
                        let received = received?;
                        assert_eq!(received.source, left.local_addr());
                        came.push(format!("{} {:?} {}", received.len, buffer.bytes(), received.truncated));
                    }
                    // The network can change the order.
                    came.sort();
                    facts.push(format!("{sent:?}: {came:?}"));
                }
                Ok(facts)
            }
        }
    )+};
}
network!(local movable);

/// A new file with no name.
fn tempfile() -> std::io::Result<File> {
    static FILES: AtomicU32 = AtomicU32::new(0);
    let name = format!(
        "rsasync-replay-{}-{}",
        std::process::id(),
        FILES.fetch_add(1, Ordering::Relaxed)
    );
    let path = std::env::temp_dir().join(name);
    let file = File::create_new(&path)?;
    std::fs::remove_file(path)?;
    Ok(file)
}

/// A driver with no runtime, whose control fails the receive of a datagram.
fn driven() -> Result<String, Fault> {
    fn drive<F: Future>(driver: &mut Driver, future: F) -> F::Output {
        let mut future = pin!(future);
        loop {
            let more = driver.turn().unwrap().more();
            if let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
                return output;
            }
            if !more {
                driver.wait().unwrap();
            }
        }
    }
    let mut driver = Driver::new(Config::new().delivery(Delivery::Controlled))?;
    let bind = driver.bind_udp(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), UdpOptions::default())?;
    let mut socket = drive(&mut driver, bind)??;
    let datagram = Datagram::new(Lease::from(b"mine".to_vec()), socket.local_addr());
    let send = driver.send_to(&mut socket, datagram)?;
    drive(&mut driver, send)?.0?;
    let receive = driver.recv_from(&mut socket, Backing::from(Vec::with_capacity(8)))?;
    let mut control = driver.control().ok_or("native delivery")?;
    control.fail(receive.id(), &std::io::Error::from_raw_os_error(5))?;
    let failed = drive(&mut driver, receive)?.0;
    driver.teardown()?;
    Ok(format!(
        "a failed receive: {:?}",
        failed.map_err(|error| error.raw_os_error())
    ))
}

/// Uses each part of a runtime, and a driver with no runtime. Gives what the program sees.
fn program() -> Vec<String> {
    let runtime = Runtime::builder().movable_workers(2).build().unwrap();
    let handle = runtime.handle().unwrap();
    let mut facts = Vec::new();
    for ip in [IpAddr::V4(Ipv4Addr::LOCALHOST), IpAddr::V6(Ipv6Addr::LOCALHOST)] {
        let tcp = handle.spawn_movable(movable::tcp(ip)).unwrap();
        let udp = handle.spawn_movable(movable::udp(ip)).unwrap();
        facts.extend(runtime.block_on(local::tcp(ip)).unwrap().unwrap());
        facts.extend(runtime.block_on(local::udp(ip)).unwrap().unwrap());
        facts.extend(tcp.join_blocking().unwrap().unwrap());
        facts.extend(udp.join_blocking().unwrap().unwrap());
    }
    // A wait on this thread ends before its job, and a later wait takes the result.
    let budget = Budget::new(NonZeroU64::MAX);
    let service = Service::new(&budget, blocking::Config::new()).unwrap();
    let (release, mut released) = oneshot::channel(&budget).unwrap();
    let mut job = service.submitter().submit(move || released.recv_blocking()).unwrap();
    let clock = NativeClock::new(Suspend::Pauses).unwrap();
    let after = |millis| Deadline::at(clock.now().checked_add(Duration::from_millis(millis)).unwrap());
    let early = job.wait_blocking_until(after(20), clock);
    release.send("the result").unwrap();
    facts.push(format!(
        "{early:?}, and then {:?}",
        job.wait_blocking_until(after(9000), clock)
    ));
    service.teardown();
    facts.push(driven().unwrap());
    facts
}

/// The text of the panic of `f`, or `None`.
fn failure(f: impl FnOnce()) -> Option<String> {
    let payload = std::panic::catch_unwind(core::panic::AssertUnwindSafe(f)).err()?;
    Some(*payload.downcast().unwrap())
}

/// The kernel is the reference: a program sees the same network in a replay.
#[test]
fn a_program_sees_the_network_of_the_system() {
    let system = program();
    for seed in 0..8 {
        assert_eq!(replay::run(seed, program), system, "seed {seed}");
    }
}

/// The events of the process.
static EVENTS: Mutex<String> = Mutex::new(String::new());

struct Recorder;

impl Hook for Recorder {
    fn event(&self, event: Event) {
        writeln!(EVENTS.lock().unwrap(), "{event:?}").unwrap();
    }
}

/// The events of `program` in the replay of `seed`. The process counts its owners and drivers on from run
/// to run, so each one gets the number of its first event here.
fn events(seed: u64) -> String {
    replay::run(seed, program);
    let mut events = core::mem::take(&mut *EVENTS.lock().unwrap());
    for key in ["home: ", "DriverId("] {
        let mut seen = Vec::new();
        let mut parts = events.split(key);
        let mut text = parts.next().unwrap().to_owned();
        for part in parts {
            let (number, rest) = part.split_at(part.find(|c: char| !c.is_ascii_digit()).unwrap());
            let index = seen.iter().position(|one| *one == number).unwrap_or(seen.len());
            if index == seen.len() {
                seen.push(number);
            }
            write!(text, "{key}{index}{rest}").unwrap();
        }
        events = text;
    }
    events
}

#[test]
fn one_seed_gives_one_sequence_of_events() {
    hook::install(&Recorder).unwrap();
    let first = events(1);
    let second = events(1);
    let differs = first
        .lines()
        .zip(second.lines())
        .find(|(first, second)| first != second);
    assert_eq!((differs, first.len()), (None, second.len()));
    assert!(first != events(2), "the events do not show the order of the seed");
}

/// This program is wrong: it trusts the order of two datagrams, which each real loopback keeps.
fn newest() {
    let runtime = Runtime::builder().build().unwrap();
    let newest = runtime.block_on(async {
        let any = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let mut sender = UdpSocket::bind(any, UdpOptions::default())?.await??;
        let mut receiver = UdpSocket::bind(any, UdpOptions::default())?.await??;
        for value in [1, 2] {
            let datagram = Datagram::new(Lease::from(vec![value]), receiver.local_addr());
            sender.send_to(datagram)?.await?.0?;
        }
        let mut newest = 0;
        for _ in 0..2 {
            newest = receiver
                .recv_from(Backing::from(Vec::with_capacity(8)))?
                .await?
                .1
                .bytes()[0];
        }
        Ok::<_, Fault>(newest)
    });
    assert_eq!(newest.unwrap().unwrap(), 2, "an old value");
}

#[test]
fn a_rare_failure_comes_back_from_its_seed() {
    newest();
    let failures: Vec<_> = (0..40).map(|seed| failure(|| replay::run(seed, newest))).collect();
    assert!(failures.iter().any(Option::is_none), "each order fails");
    let seed = failures
        .iter()
        .position(Option::is_some)
        .expect("a seed changes the order");
    let text = failure(|| replay::run(seed as u64, newest)).unwrap();
    assert!(
        text.contains(&format!("seed {seed} ")) && text.contains("an old value"),
        "{text}"
    );
}

/// The bytes come when the cut ends, at the next try after 200 ms, 600 ms, 1.4 s, 3 s, and 6.2 s. The tenth
/// loss ends the stream, 204.6 s after the first send.
#[test]
fn a_cut_between_two_hosts_delays_a_stream_and_then_ends_it() {
    let [client, server] = [1, 2].map(|last| IpAddr::V4(Ipv4Addr::new(10, 0, 0, last)));
    let cut = |time: Duration| {
        let node = |ip| replay::host(ip, || Runtime::builder().movable_workers(1).build().unwrap());
        let nodes = (node(client), node(server));
        let clock = NativeClock::new(Suspend::Pauses).unwrap();
        let address = SocketAddr::new(server, 7000);
        let arrival = nodes.1.handle().unwrap().spawn_movable(async move {
            let any = SocketAddr::from((Ipv4Addr::UNSPECIFIED, address.port()));
            let mut listener = TcpListener::bind(any, TcpOptions::default())?.await??;
            assert_eq!(listener.local_addr(), address);
            let (mut stream, peer) = listener.accept()?.await??;
            assert_eq!(peer.ip(), client);
            stream.recv(Backing::from(Vec::with_capacity(8)))?.await?.0?;
            Ok::<_, Fault>(clock.now())
        });
        let sent = nodes.0.handle().unwrap().spawn_movable(async move {
            task::sleep(Duration::from_millis(5))?.await?;
            let mut stream = TcpStream::connect(address, TcpOptions::default())?.await??;
            task::sleep(Duration::from_millis(5))?.await?;
            let start = clock.now();
            replay::link(move |packet| (clock.now().duration_since(start).unwrap() >= time).then_some(packet.delay));
            stream.send_all(Lease::from(b"late".to_vec()))?.await?.0?;
            let end = stream.recv(Backing::from(Vec::with_capacity(8)))?.await?.0;
            Ok::<_, Fault>((start, end.map_err(|error| error.kind()), clock.now()))
        });
        let (start, end, ended) = sent.unwrap().join_blocking().unwrap().unwrap();
        let arrived = (time < Duration::from_secs(200)).then(|| arrival.unwrap().join_blocking().unwrap().unwrap());
        (end, arrived.unwrap_or(ended).duration_since(start).unwrap())
    };
    for seed in 0..4 {
        let (_, late) = replay::run(seed, || cut(Duration::from_millis(3100)));
        assert!((6200..=6201).contains(&late.as_millis()), "{late:?}");
        let (end, late) = replay::run(seed, || cut(Duration::MAX));
        assert_eq!((end, late.as_millis()), (Err(ErrorKind::TimedOut), 204_600));
    }
}

/// The monitor looks at each millisecond, and a task behind a long poll waits for two looks at most.
#[test]
fn a_task_behind_a_long_poll_goes_to_another_worker() {
    let behind = |poll: Duration| {
        let runtime = Runtime::builder().movable_workers(2).build().unwrap();
        let clock = NativeClock::new(Suspend::Pauses).unwrap();
        let worker = || std::thread::current().name().unwrap().to_owned();
        let task = runtime.handle().unwrap().spawn_movable(async move {
            // The other worker parks.
            task::sleep(Duration::from_millis(10)).unwrap().await.unwrap();
            let start = clock.now();
            let behind = task::spawn_movable(async move { (worker(), clock.now()) }).unwrap();
            let own = worker();
            replay::work(poll);
            let (other, at) = behind.await.unwrap();
            (other != own, at.duration_since(start).unwrap())
        });
        task.unwrap().join_blocking().unwrap()
    };
    let mut moves = 0;
    for seed in 0..40 {
        let (moved, waited) = replay::run(seed, || behind(Duration::from_millis(5)));
        assert!(moved && waited < Duration::from_micros(2100), "{moved} {waited:?}");
        let (moved, waited) = replay::run(seed, || behind(Duration::from_micros(900)));
        assert!(!moved && waited < Duration::from_millis(1), "{moved} {waited:?}");
        // The look comes before the end of this poll, or after it.
        moves += u32::from(replay::run(seed, || behind(Duration::from_millis(1))).0);
    }
    assert!((1..40).contains(&moves), "{moves}");
}

#[test]
fn a_wait_that_nothing_ends_names_its_threads() {
    let waits = || {
        Runtime::builder()
            .movable_workers(1)
            .build()
            .unwrap()
            .block_on(core::future::pending::<()>())
            .unwrap()
    };
    let text = failure(|| replay::run(3, waits)).unwrap();
    assert!(text.contains("seed 3 ") && text.contains("rsasync-movable-0"), "{text}");
    // The next replay runs.
    replay::run(3, program);
}
