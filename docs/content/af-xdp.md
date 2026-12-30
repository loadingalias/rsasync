# Packets past the network stack (AF_XDP)

An `AF_XDP` socket gives your process the packets of one receive queue of a Linux network interface
before the network stack sees them. It also sends packets. The packets stay in frames that your process
and the kernel share. Your process then does the work of the stack: it reads and writes each header,
finds the address of the next host, and checks each checksum.

Use it for a datagram protocol only where you measure that it is faster than a [UDP socket](udp.md)
with segmentation offload. The `xdp` feature of `rsasync` or of `rssocket` is **opt-in, no default**.
It adds no crate from another project, no C library, and no compiler.

You need:

- Linux on [a supported processor](platform-support.md#native-operations).
- The capabilities `CAP_NET_RAW`, `CAP_BPF`, and `CAP_NET_ADMIN`. Without `CAP_IPC_LOCK`, the frames
  also count against the limit of locked memory (`ulimit -l`).

## Answer the datagrams of a port

The program of this section sends each UDP datagram for one port back, from the frame that it came in.
Use a test host, because step 2 changes its network interface.

1. [Add the crate](../../README.md#add-it-to-your-project) to your project, and select the feature:
   `cargo add rsasync --features xdp`.
2. Give the interface one queue: `sudo ethtool -L <interface> combined 1`. Else the network card spreads
   the traffic over [more queues](#use-one-socket-for-each-queue), and this program has only the first one.
3. Build the program, and run it with `sudo target/release/<name> <interface> 7001`. It prints `mode: Copy`.
4. From another host, run `echo hello | nc -u -w 1 <address> 7001`. It prints `hello`. A datagram from the
   same host does not go through the interface.

```rust,no_run
use std::error::Error;
use std::num::{NonZeroU32, NonZeroU64};
use std::os::fd::AsFd;
use std::time::Duration;

use rsasync::bpf::{Program, SocketMap, Sockets, Xdp};
use rsasync::buffer::{BufferMut, Lease};
use rsasync::capacity::Budget;
use rsasync::driver::Readiness;
use rsasync::runtime::Runtime;
use rsasync::task::{select, sleep};
use rsasync::xdp::{Options, Socket};

fn main() -> Result<(), Box<dyn Error>> {
    let mut arguments = std::env::args().skip(1);
    let interface = arguments.next().ok_or("give the interface")?;
    let port = arguments.next().ok_or("give the port")?.parse()?;
    let index = std::fs::read_to_string(format!("/sys/class/net/{interface}/ifindex"))?;
    let index: NonZeroU32 = index.trim().parse()?;

    // The default options take 8 MiB of frames and their tables.
    let budget = Budget::new(NonZeroU64::new(16 << 20).ok_or("no budget")?);
    let mut socket = Socket::bind(&budget, index, 0, Options::default())?;
    println!("mode: {:?}", socket.mode());

    // The program gives the packets of queue 0 to the socket at index 0.
    let table = SocketMap::new(Sockets::Xsk, NonZeroU32::MIN)?;
    table.set(0, socket.as_fd())?;
    let program = Program { instructions: &table.redirect_udp(port), license: c"" };
    let _link = program.xdp(index, Xdp::Generic, &mut [0; 16384])?;

    Runtime::builder().build()?.block_on(async {
        let mut readiness = Readiness::new(&socket)?;
        loop {
            // The limit keeps the delay of the first answer short.
            for _ in 0..64 {
                let Some(mut packet) = socket.recv() else { break };
                answer(packet.bytes_mut());
                // With no room for another send, the answer is lost, as in a full network.
                drop(socket.send(Lease::from(packet)));
            }
            // No event tells that a send ended, so the next flush comes after a short pause.
            let pause = if socket.flush()? > 0 { 1 } else { 1000 };
            select(readiness.readable()?, sleep(Duration::from_millis(pause))?).await;
        }
    })?
}

/// Exchanges the Ethernet addresses, the IP addresses, and the ports. The checksums stay correct,
/// because they do not depend on this order.
fn answer(packet: &mut [u8]) {
    let (ip, address, ports) = if packet[12] == 0x08 { (26, 4, 34) } else { (22, 16, 54) };
    for (start, len) in [(0, 6), (ip, address), (ports, 2)] {
        let (from, to) = packet[start..start + 2 * len].split_at_mut(len);
        from.swap_with_slice(to);
    }
}
```

The program exchanges the headers at fixed places, because `redirect_udp` gives it only packets of that
form: with no VLAN tag, no fragment, no option of IPv4, and no extension of IPv6. All other packets go
to the network stack, so the host stays reachable. For another rule, write your own
[program](packet-steering.md#attach-to-an-interface).

## Use one socket for each queue

A socket gets only the packets of its own queue. The network card selects the queue of a packet by its
addresses and ports, so all packets of one peer port arrive on one queue. An interface has one directory
`rx-<queue>` for each queue in `/sys/class/net/<interface>/queues/`.

1. Bind one socket to each queue, and put each one into the same table at the index of its queue.
2. Attach the program one time.
3. [Move each socket to its own local worker](runtime.md#spawn-on-a-worker), and run its loop there.

## Calls

| Call | What it does |
| --- | --- |
| `Socket::bind(&budget, interface, queue, options)` | Charges its frames to the budget, gives `options.receives` of them to the kernel, and binds the queue |
| `socket.mode()` | The [mode](#read-the-mode) that the kernel selected |
| `socket.recv()` | The next packet as a `Backing` of its frame, or `None` when each one was taken |
| `socket.frame()` | An empty frame for a packet that you write, or `None` when each frame is in use |
| `socket.send(lease)` | Adds a packet in a frame of this socket to the next flush. A [refusal](errors.md#rules-for-each-error) gives it back: `Reason::Full` at `options.sends`, or `Reason::Packet` for other memory |
| `socket.flush()` | Gives the added packets to the kernel, and takes back the frames of the sends that ended. Gives the number of sends that did not end |
| `socket.dropped()` | The packets that the socket lost: they found no free frame, or they were too large |

No call waits. When `recv` gives `None`, wait for the descriptor of the socket: with
[`driver::Readiness`](io-traits.md#wait-for-a-descriptor-of-another-crate) in a task of rsasync, or with
the reactor of another runtime. Give a wait a time limit, because it does not end when the interface goes away.

## Keep a packet

- A frame is free again after the drop of each `Backing` and `Lease` of it, and after the end of its
  last send. So no later packet changes bytes that you hold, or bytes that the kernel did not send yet.
- `options.frames` is the sum of the frames that wait for packets, those in a send, and those that you hold.
  When you hold too many, the socket drops new packets and counts them. After you drop one, it
  receives again.
- A received packet has at most `options.frame_bytes` less 256 bytes: 1,792 bytes by default. For the
  larger packets of an interface, set 4,096 bytes. The kernel drops a packet that is larger still.
- The kernel checks no checksum. Check the UDP checksum before you use a payload that has no check of its own.

## Close a socket

1. Drop the link of the program. New packets then go to the network stack.
2. Call `flush` until it gives 0, with a pause after each call. The kernel has then sent each packet.
3. Drop the socket and each duplicate of its descriptor, such as a `Readiness`. Until then, the queue stays
   in use, and a new `bind` gives `ResourceBusy`.

The packets that you hold stay valid after the drop.

## Read the mode

| Mode | Meaning |
| --- | --- |
| `Mode::Copy` | The kernel copies each packet between its own memory and your frame. This works on each interface, and it is the default |
| `Mode::ZeroCopy` | The device reads and writes your frames itself. This needs a driver with this support, and `Xdp::Driver` for the program |

With `options.mode` at `None`, the kernel selects zero-copy where the driver has it. The tests of
rsasync ran in the copy mode only, on `veth` and on the ENA interface of AWS. No zero-copy run exists.

## Find the cause of an error

| Error of `bind` | Cause |
| --- | --- |
| `PermissionDenied` | The process has no `CAP_NET_RAW` |
| `ResourceBusy` | The queue has a socket |
| `InvalidInput` | The interface has no such queue, or a limit is not valid |
| `Unsupported` | The options need zero-copy, and the driver does not have it |
| `OutOfMemory` with a `PoolError` | The budget does not hold the frames |
| `ENOBUFS` | The frames exceed the limit of locked memory. Raise it, or add `CAP_IPC_LOCK` |

For an error of the program, see [Diagnose a refusal](packet-steering.md#diagnose-a-refusal). When no
packet arrives, compare the queue of the socket with the queue of the traffic (`ethtool -S <interface>`).
