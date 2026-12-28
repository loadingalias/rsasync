# Test your application

`rsasync::replay` runs a test again from its seed. The seed selects the order of the threads, the time, the random
values, and what the network does. A failure of one run in a thousand then comes back each time.

The runtimes of a replay are the production code: the workers, the tasks, the timers, the driver, and each operation.
Only the kernel is different. The TCP and UDP sockets are in memory, and the clock is that of the replay.

## Set up

[Add the crate](../../README.md#add-it-to-your-project) to your project. Then select the feature `replay` for your
tests only, on Linux or macOS:

```sh
cargo add rsasync --dev --features replay
```

Keep the feature out of a release build: with it, each read of a clock and each call of a socket looks for a replay.
Outside [`replay::run`](#control-a-replay), a build with the feature runs on the real system.

## Test an application

Start your runtime in `replay::run`, and check what your program did. Run the test for many seeds:

```rust
use std::time::Duration;

use rsasync::clock::NativeClock;
use rsasync::runtime::Runtime;
use rsasync::time::Suspend;
use rsasync::{replay, task};

fn main() {
    for seed in 0..20 {
        replay::run(seed, || {
            let clock = NativeClock::new(Suspend::Pauses).unwrap();
            let start = clock.now();
            let runtime = Runtime::builder().movable_workers(2).build().unwrap();
            let job = runtime.handle().unwrap().spawn_movable(async {
                // Your code. This wait takes no real time.
                task::sleep(Duration::from_secs(3600)).unwrap().await.unwrap();
                "done"
            });
            assert_eq!(job.unwrap().join_blocking().unwrap(), "done");
            assert!(clock.now().duration_since(start).unwrap() >= Duration::from_secs(3600));
        });
    }
}
```

The time of a replay moves only between two turns of its threads. When each thread waits, it jumps to the end of the
first wait. So a test of a timeout, a retry, or an expiration takes no real time.

## Reproduce a failure

1. Read the seed in the panic text: `the replay of seed 7 failed: an old value`.
2. Run the test with that seed alone: `replay::run(7, test)`. Each run now takes the same path, also with your log lines.
3. Correct the program, and keep the seed as a test.

A test can also stop because no thread can continue, for example after a lost wake. The replay then names each thread
and its wait: `each thread waits, and nothing can wake one: [("my_test", Park), ("rsasync-movable-0", Events(5))]`.

A seed gives the same run for one build on one host. A change of the program, of the number of workers, or of the
operating system can change the run of a seed. To see the path of a run, install a [hook](hook.md). To select the result
or the moment of one completion, use [controlled delivery](controlled-delivery.md) in the replay.

## Test a network

Give each node of a cluster its address with `replay::host`, and give each packet its fate with `replay::link`. In this
test, the network between two hosts loses each packet for 3 seconds:

```rust
use std::error::Error;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use rsasync::buffer::{Backing, Buffer as _, Lease};
use rsasync::clock::NativeClock;
use rsasync::driver::TcpOptions;
use rsasync::movable::{TcpListener, TcpStream};
use rsasync::replay;
use rsasync::runtime::Runtime;
use rsasync::time::Suspend;

fn main() {
    let [client, server] = [[10, 0, 0, 1], [10, 0, 0, 2]].map(IpAddr::from);
    let address = SocketAddr::new(server, 7000);
    let node = |ip| replay::host(ip, || Runtime::builder().movable_workers(1).build().unwrap());

    for seed in 0..20 {
        replay::run(seed, || {
            let clock = NativeClock::new(Suspend::Pauses).unwrap();
            let start = clock.now();
            // The network between the hosts loses each packet of the first 3 seconds.
            replay::link(move |packet| {
                let time = clock.now().duration_since(start).unwrap();
                (time >= Duration::from_secs(3)).then_some(packet.delay)
            });
            let (client, server) = (node(client), node(server));
            let served = server.handle().unwrap().spawn_movable(async move {
                let mut listener = TcpListener::bind(address, TcpOptions::default())?.await??;
                let (mut stream, _) = listener.accept()?.await??;
                let (received, buffer) = stream.recv(Backing::from(Vec::with_capacity(16)))?.await?;
                received?;
                Ok::<_, Box<dyn Error + Send + Sync>>(buffer.bytes().to_vec())
            });
            let sent = client.handle().unwrap().spawn_movable(async move {
                let mut stream = TcpStream::connect(address, TcpOptions::default())?.await??;
                stream.send_all(Lease::from(&b"hello"[..]))?.await?.0?;
                Ok::<_, Box<dyn Error + Send + Sync>>(())
            });
            sent.unwrap().join_blocking().unwrap().unwrap();
            // A short read is correct for a stream, so a real server reads until its message is complete.
            assert!(b"hello".starts_with(&served.unwrap().join_blocking().unwrap().unwrap()));
            assert!(clock.now().duration_since(start).unwrap() >= Duration::from_secs(3));
        });
    }
}
```

The network finds a program that trusts more than TCP and UDP promise:

- A send of a stream arrives in one part or in two, and a receive gives the bytes of one part at most.
- Datagrams change their order, and a socket keeps at most 256 of them.
- A lost packet of a stream goes again after 200 ms, and then after twice the time before. After 10 losses, about
  205 seconds after the first send, the stream fails with `TimedOut`.

## Control a replay

| Call | What it does |
| --- | --- |
| `replay::run(seed, test)` | Runs `test` with each choice from the seed, and gives its result. It returns when each thread of the runtimes ended |
| `replay::host(address, body)` | Gives the threads that a runtime starts in `body` the host `address`. A loopback or an unspecified address of a socket then names that host. Nodes on different hosts can use one port |
| `replay::link(rule)` | Asks `rule` for each packet: the time that it takes, or `None` to lose it. `Packet` has the addresses, the length, and the time that the seed selected, from 10 µs to 1 ms |
| `replay::work(time)` | Lets time pass on this thread, as a computation of that length does. The other threads go on |

The seed gives each thread its turn where a thread waits and before each poll of a task. Up to 2 µs pass between two
turns. The order of the tasks of one worker stays [the order of their wakes](scheduling.md), as in production.

## Limits

- Only the threads that rsasync starts are a part of the replay. The wake of a `std::thread::spawn` thread is lost.
- `std::time` and `std::thread::sleep` use the real time. Read a [`NativeClock`](clocks.md), and wait with `task::sleep`.
- A `HashMap` of `std` has random keys, so its order can change the run. Use a `BTreeMap`, or a hasher with a fixed seed.
- The files are real. Pipes, IPC streams, children, signals, and the descriptor of a `driver::Readiness` are too, and
  the kernel selects when they are ready.
- `TcpStream::into_fd` gives a descriptor with no connection. Use `detach` and `attach` between two workers. The replay has no kernel TLS and no packet steering, and a
  zero-copy send copies.
- A replay runs the [epoll](epoll.md) or the [kqueue](kqueue.md) backend, so `Config::backend(Backend::IoUring)` is
  refused. The native tests of your program still cover io_uring, and Windows.
- An IPv6 socket takes no IPv4 peer. A datagram to a port with no socket is lost with no error.
- A loop that turns [your own driver](driver-only.md) and never waits must call `replay::work`, or the time stops.
- One thread runs at a time, so a replay does not find a data race or a wrong memory order. Use
  [Loom](concurrency-exploration.md) for that.
