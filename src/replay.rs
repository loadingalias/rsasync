//! Runs a test again from its seed: the seed selects the order of the threads, the time, the random
//! values, and what the network does. A failure of one run in a thousand then comes back each time.
//!
//! ```
//! // The same text as `docs/content/testing.md`, Test an application. Edit both.
//! use std::time::Duration;
//!
//! use rsasync::clock::NativeClock;
//! use rsasync::runtime::Runtime;
//! use rsasync::time::Suspend;
//! use rsasync::{replay, task};
//!
//! for seed in 0..20 {
//!     replay::run(seed, || {
//!         let clock = NativeClock::new(Suspend::Pauses).unwrap();
//!         let start = clock.now();
//!         let runtime = Runtime::builder().movable_workers(2).build().unwrap();
//!         let job = runtime.handle().unwrap().spawn_movable(async {
//!             // Your code. This wait takes no real time.
//!             task::sleep(Duration::from_secs(3600)).unwrap().await.unwrap();
//!             "done"
//!         });
//!         assert_eq!(job.unwrap().join_blocking().unwrap(), "done");
//!         assert!(clock.now().duration_since(start).unwrap() >= Duration::from_secs(3600));
//!     });
//! }
//! ```
//!
//! The runtimes of [`run`] are the production code. One thread at a time runs, and it gives its turn to
//! another one only where it waits and before each poll of a task. The TCP and UDP sockets that the
//! runtime makes are in memory: [`link`] gives the rule of their packets, and [`host`] an address for
//! each runtime of a cluster. The time moves only between two turns, and it jumps over a wait of all
//! threads. Outside a replay, the functions of this module other than [`run`] do nothing, so a test can
//! run its body on the real system too.
//!
//! These things are not a part of a replay: a thread of `std::thread::spawn` and its wakes,
//! `std::time` and `std::thread::sleep`, a socket that the runtime did not make, a child process, a
//! signal, and kernel TLS. The files are real. A replay runs the readiness backend of the driver, so it
//! refuses a driver that must have io_uring.

mod network;

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::mem::DropGuard;
use core::net::IpAddr;
use core::time::Duration;
use std::io;
use std::os::fd::{AsRawFd as _, BorrowedFd, RawFd};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::{Builder, JoinHandle, Thread};

use rscrypto::ChaCha20Rng;

pub use network::Packet;
pub(crate) use network::{call, local_address, open, peer_address, set_reset, unwatch, watch};

use crate::driver::poller::{POLLIN, POLLNVAL, look};
use network::{Event, Flight, Link, Socket};

/// The time at the start of a replay, in nanoseconds: one day, so that a test can subtract from it.
const START_NS: u64 = 86_400_000_000_000;

/// The most time that passes between two turns with no wait, in nanoseconds.
const TURN_NS_MAX: u64 = 2_000;

/// One replay at a time runs in a process: it finds a closed socket by its number, which a socket of
/// another replay could take.
static ONE: Mutex<()> = Mutex::new(());

std::thread_local! {
    /// The time of the replay of this thread in nanoseconds, or 0 with no replay.
    static NOW: Cell<u64> = const { Cell::new(0) };
    /// The replay of this thread, and its seat there.
    static SEAT: RefCell<Option<(Arc<Stage>, usize)>> = const { RefCell::new(None) };
}

/// Runs `test` on this thread, with each choice from `seed`. The same seed gives the same run for one
/// build on one host.
///
/// It returns when each thread that a runtime of `test` started ended, so drop the runtimes in `test`.
///
/// # Panics
///
/// With the seed, when `test` panics, when each thread waits and nothing can wake one, or when this
/// thread is in a replay already.
#[track_caller]
#[expect(clippy::panic, reason = "a test fails with a panic")]
pub fn run<R>(seed: u64, test: impl FnOnce() -> R) -> R {
    assert!(now().is_none(), "a replay cannot start in a replay");
    let _one = ONE.lock().unwrap_or_else(PoisonError::into_inner);
    let mut key = [0; 32];
    key[..8].copy_from_slice(&seed.to_le_bytes());
    let mut state = State {
        seats: Vec::new(),
        turn: 0,
        changes: 0,
        stuck: false,
        now: START_NS,
        random: ChaCha20Rng::from_seed(key),
        link: None,
        sockets: BTreeMap::new(),
        flights: BTreeMap::new(),
        events: Vec::new(),
        sequence: 0,
    };
    state.seats.push(Seat::new(Some(std::thread::current()), None));
    NOW.set(START_NS);
    SEAT.set(Some((Arc::new(Stage(Mutex::new(state))), 0)));
    let result = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        let result = test();
        until(|| with(|state, _| state.seats[1..].iter().all(|seat| seat.thread.is_none())) != Some(false));
        result
    }));
    NOW.set(0);
    SEAT.set(None);
    match result {
        Ok(result) => result,
        Err(payload) => {
            let text = payload.downcast_ref::<String>().map(String::as_str);
            let text = text.or_else(|| payload.downcast_ref::<&str>().copied());
            panic!("the replay of seed {seed} failed: {}", text.unwrap_or("a panic"))
        }
    }
}

/// Sets the rule of the network of this replay: `rule` gives the time that a packet takes, or `None`
/// to lose it. [`Packet::delay`] is the time that the seed selects with no rule.
///
/// A lost datagram is gone. A lost packet of a TCP stream goes again after 200 ms, and then after twice
/// the time before, and each time `rule` gives its answer again. The stream fails with `TimedOut` after
/// 10 losses of one packet. `rule` can read a clock of the runtime, for example to end a partition. It
/// must not call another function of the runtime.
///
/// ```
/// // The same text as `docs/content/testing.md`, Test a network. Edit both.
/// use std::error::Error;
/// use std::net::{IpAddr, SocketAddr};
/// use std::time::Duration;
///
/// use rsasync::buffer::{Backing, Buffer as _, Lease};
/// use rsasync::clock::NativeClock;
/// use rsasync::driver::TcpOptions;
/// use rsasync::movable::{TcpListener, TcpStream};
/// use rsasync::replay;
/// use rsasync::runtime::Runtime;
/// use rsasync::time::Suspend;
///
/// let [client, server] = [[10, 0, 0, 1], [10, 0, 0, 2]].map(IpAddr::from);
/// let address = SocketAddr::new(server, 7000);
/// let node = |ip| replay::host(ip, || Runtime::builder().movable_workers(1).build().unwrap());
///
/// for seed in 0..20 {
///     replay::run(seed, || {
///         let clock = NativeClock::new(Suspend::Pauses).unwrap();
///         let start = clock.now();
///         // The network between the hosts loses each packet of the first 3 seconds.
///         replay::link(move |packet| {
///             let time = clock.now().duration_since(start).unwrap();
///             (time >= Duration::from_secs(3)).then_some(packet.delay)
///         });
///         let (client, server) = (node(client), node(server));
///         let served = server.handle().unwrap().spawn_movable(async move {
///             let mut listener = TcpListener::bind(address, TcpOptions::default())?.await??;
///             let (mut stream, _) = listener.accept()?.await??;
///             let (received, buffer) = stream.recv(Backing::from(Vec::with_capacity(16)))?.await?;
///             received?;
///             Ok::<_, Box<dyn Error + Send + Sync>>(buffer.bytes().to_vec())
///         });
///         let sent = client.handle().unwrap().spawn_movable(async move {
///             let mut stream = TcpStream::connect(address, TcpOptions::default())?.await??;
///             stream.send_all(Lease::from(&b"hello"[..]))?.await?.0?;
///             Ok::<_, Box<dyn Error + Send + Sync>>(())
///         });
///         sent.unwrap().join_blocking().unwrap().unwrap();
///         // A short read is correct for a stream, so a real server reads until its message is complete.
///         assert!(b"hello".starts_with(&served.unwrap().join_blocking().unwrap().unwrap()));
///         assert!(clock.now().duration_since(start).unwrap() >= Duration::from_secs(3));
///     });
/// }
/// ```
pub fn link(rule: impl FnMut(&Packet) -> Option<Duration> + Send + 'static) {
    with(|state, _| state.link = Some(Box::new(rule)));
}

/// Runs `body` on the host `address` of the simulated network: this thread, and each thread that a
/// runtime starts there. An unspecified or a loopback address of a socket then names this host.
///
/// Make one runtime in the `host` call of each node of a cluster. The nodes can then listen on one port,
/// and a rule of [`link`] can tell them apart.
pub fn host<R>(address: impl Into<IpAddr>, body: impl FnOnce() -> R) -> R {
    let mut host = Some(address.into());
    let mut swap = move || with(|state, me| core::mem::swap(&mut state.seats[me].host, &mut host));
    swap();
    let _restore = DropGuard::new(swap, |mut swap| {
        swap();
    });
    body()
}

/// Lets `time` pass on this thread, as a computation of that length does: the thread runs nothing else
/// meanwhile, and the other threads go on.
pub fn work(time: Duration) {
    pass(Wait::Time, Some(time));
}

/// The time of the replay of this thread in nanoseconds, or `None` with no replay.
#[inline]
pub(crate) fn now() -> Option<u64> {
    let now = NOW.get();
    (now != 0).then_some(now)
}

/// The generator of a runtime with no seed, or `None` with no replay.
pub(crate) fn generator() -> Option<ChaCha20Rng> {
    with(|state, _| {
        state.sequence += 1;
        state.random.child(b"runtime\0", state.sequence)
    })
}

/// Lets another thread run, if the seed selects one.
#[inline]
pub(crate) fn step() {
    work(Duration::ZERO);
}

/// Parks this thread until its [`unpark`], or for `timeout` at most. Gives `false`, and does nothing,
/// with no replay.
pub(crate) fn park(timeout: Option<Duration>) -> bool {
    pass(Wait::Park, timeout)
}

/// Unparks `thread`. Gives `false`, and does nothing, for a thread of no replay.
pub(crate) fn unpark(thread: &Thread) -> bool {
    with(|state, _| state.seat(thread).map(|seat| seat.woken = true))
        .flatten()
        .is_some()
}

/// Waits until `done`, which another thread of the replay changes. It does nothing with no replay.
pub(crate) fn until(mut done: impl FnMut() -> bool) {
    with(|state, _| state.changes += 1);
    while !done() && pass(Wait::Change, None) {}
}

/// Waits until `thread` ends its work, so that its join waits for no turn of it.
pub(crate) fn ended(thread: &Thread) {
    until(|| with(|state, _| state.seat(thread).is_none()) != Some(false));
}

/// Starts a thread, which takes a seat in the replay of this thread.
pub(crate) fn spawn<T: Send + 'static>(
    builder: Builder,
    body: impl FnOnce() -> T + Send + 'static,
) -> io::Result<JoinHandle<T>> {
    let seat = SEAT.with_borrow(|seat| {
        let (stage, me) = seat.as_ref()?;
        let mut state = stage.lock();
        let host = state.seats[*me].host;
        state.seats.push(Seat::new(None, host));
        Some((Arc::clone(stage), state.seats.len() - 1))
    });
    let Some((stage, me)) = seat else {
        return builder.spawn(body);
    };
    let own = Arc::clone(&stage);
    let thread = builder.spawn(move || {
        own.turn(me);
        SEAT.set(Some((Arc::clone(&own), me)));
        let _end = DropGuard::new(own, |own| {
            let mut state = own.lock();
            state.seats[me] = Seat::new(None, None);
            state.changes += 1;
            state.choose();
            NOW.set(0);
        });
        body()
    })?;
    // This thread has the turn, so the new one did not run yet.
    let seat = &mut stage.lock().seats[me];
    (seat.thread, seat.until) = (Some(thread.thread().clone()), 0);
    Ok(thread)
}

/// Waits at most for `timeout` for an event of the driver whose selector is `selector`, and gives the
/// data and the bits of each event of its sockets in memory. Gives `None` with no replay.
pub(crate) fn poll(selector: BorrowedFd<'_>, timeout: Option<Duration>) -> Option<Vec<(u64, u32)>> {
    let selector = selector.as_raw_fd();
    // A look with no wait keeps the turn: the number of the looks of a spin depends on the real time.
    if timeout != Some(Duration::ZERO) {
        pass(Wait::Events(selector), timeout);
    }
    with(|state, _| {
        let events = state.events.extract_if(.., |event| event.selector == selector);
        events.map(|event| (event.data, event.bits)).collect()
    })
}

/// Gives `f` the state of the replay of this thread, and the seat of the thread.
fn with<R>(f: impl FnOnce(&mut State, usize) -> R) -> Option<R> {
    now()?;
    SEAT.with_borrow(|seat| seat.as_ref().map(|(stage, me)| f(&mut stage.lock(), *me)))
}

/// Gives the turn away until `wait` ends, or for `timeout` at most. Gives `false`, and does nothing,
/// with no replay.
fn pass(wait: Wait, timeout: Option<Duration>) -> bool {
    let passed = with(|state, me| {
        // This thread did something since its last turn, unless it only looked.
        state.changes += u64::from(!matches!(wait, Wait::Change));
        let until = timeout.map_or(u64::MAX, |timeout| state.after(timeout));
        let seat = &mut state.seats[me];
        (seat.wait, seat.until, seat.seen) = (wait, until, state.changes);
        state.choose();
    });
    if passed.is_some() {
        SEAT.with_borrow(|seat| seat.as_ref().map(|(stage, me)| stage.turn(*me)));
    }
    passed.is_some()
}

/// One replay. Only the thread that has the turn runs.
struct Stage(Mutex<State>);

impl Stage {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits until the thread of the seat `me` has the turn.
    #[expect(clippy::panic, reason = "a test that can never end fails with a panic")]
    fn turn(&self, me: usize) {
        loop {
            let mut state = self.lock();
            if state.turn == me {
                NOW.set(state.now);
                if let Wait::Park = state.seats[me].wait {
                    state.seats[me].woken = false;
                }
                if !core::mem::take(&mut state.stuck) {
                    return;
                }
                let waits: Vec<_> = state.seats.iter().filter_map(Seat::name).collect();
                drop(state);
                panic!("each thread waits, and nothing can wake one: {waits:?}");
            }
            drop(state);
            std::thread::park();
        }
    }
}

/// A thread of a replay.
struct Seat {
    /// The thread, or `None` before its start and after its end.
    thread: Option<Thread>,
    /// The host of the thread ([`host`]).
    host: Option<IpAddr>,
    wait: Wait,
    /// The end of the wait at the latest.
    until: u64,
    /// An unpark came, which the next park takes.
    woken: bool,
    /// The count of the changes when the thread gave its turn away.
    seen: u64,
}

/// What ends the wait of a thread, other than its time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
    Time,
    /// An unpark.
    Park,
    /// An event of the selector with this descriptor.
    Events(RawFd),
    /// A turn of another thread that did something.
    Change,
}

impl Seat {
    /// A seat that does not run.
    const fn new(thread: Option<Thread>, host: Option<IpAddr>) -> Self {
        Self {
            thread,
            host,
            wait: Wait::Time,
            until: u64::MAX,
            woken: false,
            seen: 0,
        }
    }

    /// The name of the thread and its wait, for the text of a panic.
    fn name(&self) -> Option<(String, Wait)> {
        let thread = self.thread.as_ref()?;
        Some((thread.name().unwrap_or("a thread").into(), self.wait))
    }
}

/// The state of a replay.
struct State {
    /// The threads. The first one is the thread of [`run`].
    seats: Vec<Seat>,
    /// The seat that has the turn.
    turn: usize,
    /// The turns that did something.
    changes: u64,
    /// No thread can run, and the first one tells it.
    stuck: bool,
    /// The time in nanoseconds.
    now: u64,
    random: ChaCha20Rng,
    link: Option<Link>,
    /// The sockets by identifier, so that their order does not depend on their descriptors.
    sockets: BTreeMap<u64, Socket>,
    /// The packets on their way, by the time of their arrival and their sequence number.
    flights: BTreeMap<(u64, u64), Flight>,
    /// The events of the sockets that no driver took.
    events: Vec<Event>,
    /// The last identifier.
    sequence: u64,
}

impl State {
    /// The time after `duration`.
    fn after(&self, duration: Duration) -> u64 {
        self.now
            .saturating_add(u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX))
    }

    /// A random number below `bound`, or 0 for a bound of 0.
    fn below(&mut self, bound: u64) -> u64 {
        self.random.next_u64().checked_rem(bound).unwrap_or(0)
    }

    /// The seat of `thread`.
    fn seat(&mut self, thread: &Thread) -> Option<&mut Seat> {
        self.seats
            .iter_mut()
            .find(|seat| seat.thread.as_ref().is_some_and(|own| own.id() == thread.id()))
    }

    /// Gives the turn to one of the threads that can run now. With none, the time jumps to the next one
    /// that can.
    fn choose(&mut self) {
        self.look();
        let mut next = self.now + 1 + self.below(TURN_NS_MAX);
        loop {
            self.now = next;
            // The rule of the network can read the clock.
            NOW.set(next);
            self.land();
            let mut ready = 0;
            for index in 0..self.seats.len() {
                let seat = &self.seats[index];
                let runs = seat.until <= self.now
                    || match seat.wait {
                        Wait::Time => false,
                        Wait::Park => seat.woken,
                        Wait::Events(selector) => self.events.iter().any(|event| event.selector == selector),
                        Wait::Change => self.changes > seat.seen,
                    };
                if runs {
                    ready += 1;
                    // Each ready thread has the same chance, with no list of them.
                    if self.below(ready) == 0 {
                        self.turn = index;
                    }
                }
            }
            if ready > 0 {
                break;
            }
            let arrival = self.flights.first_key_value().map(|((at, _), _)| *at);
            next = self
                .seats
                .iter()
                .map(|seat| seat.until)
                .chain(arrival)
                .min()
                .unwrap_or(u64::MAX);
            if next == u64::MAX {
                (self.turn, self.stuck) = (0, true);
                break;
            }
        }
        if let Some(thread) = &self.seats[self.turn].thread {
            thread.unpark();
        }
    }

    /// Asks the system which selectors have an event of a wake, a pipe, or a child, and which sockets
    /// closed: no code of the driver tells of a close.
    fn look(&mut self) {
        let selectors = self.seats.iter().filter_map(|seat| match seat.wait {
            Wait::Events(selector) => Some(selector),
            _ => None,
        });
        let looked = look(selectors.chain(self.sockets.values().map(Socket::fd)));
        let mut looked = looked.into_iter();
        for seat in &mut self.seats {
            if let Wait::Events(_) = seat.wait
                && looked.next().is_some_and(|bits| bits & POLLIN != 0)
            {
                seat.until = 0;
            }
        }
        let closed: Vec<u64> = (self.sockets.keys().zip(looked))
            .filter_map(|(id, bits)| (bits & POLLNVAL != 0).then_some(*id))
            .collect();
        for id in closed {
            self.close(id);
        }
    }
}
