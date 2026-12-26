# Route packets on Linux

Use `rssocket::bpf` to attach a trusted eBPF program to a reuse-port group or a network interface.
The program runs in the kernel. Your application supplies the instructions and owns the routing rules.
The `bpf` feature is **opt-in, no default**. It needs no runtime, libbpf or C compiler.
With the `xdp` feature, rsasync gives this module as `rsasync::bpf`.

Before loading a network program, check the host policy and the `CAP_BPF` and `CAP_NET_ADMIN` capabilities.
An AF_XDP socket also needs `CAP_NET_RAW`.
Use an isolated network namespace to test a new program. It can affect all traffic at the attachment point.

## Attach to a reuse-port group

1. Set `SO_REUSEPORT` on each socket before binding it to the shared address.
2. Make a `SocketMap` with `Sockets::ReusePort`. Use `set(worker, socket.as_fd())` for each worker.
3. Make a bounded lookup table with `Map::<K, V>::hash(entries)`. The constants give key and value sizes in bytes.
4. Insert each map's two `load(register)` instructions in the program. Keep the maps open until attachment completes.
5. Call `program.reuse_port(socket.as_fd(), &mut log)` on one member. Keep the guard while the group serves traffic.

Linux replaces any program on the group. Give the group one owner. A guard that drops detaches the current program.
Keep the sockets open. You can use sockets from `std::net` or another runtime.

Use `set` to insert a key or replace its route. A full table accepts replacements.
A new key at capacity returns `Error::Full`. Use `delete` to retire a route before inserting another one.
The next packet uses the new route. Packets already in a receive queue stay there.

## Attach to an interface

This program lets packets continue through the network stack. Supply the index of your test interface.
The returned descriptor owns the link. Close the last copy to detach.

```rust
use std::num::NonZeroU32;
use std::os::fd::OwnedFd;
use rssocket::bpf::{Error, Instruction, Program, Xdp};

pub fn attach(index: NonZeroU32, log: &mut [u8]) -> Result<OwnedFd, Error> {
    let instructions = [
        Instruction::new(0xb7, 0, 0, 2), // r0 = XDP_PASS
        Instruction::new(0x95, 0, 0, 0), // exit
    ];
    Program { instructions: &instructions, license: c"GPL" }.xdp(index, Xdp::Generic, log)
}
```

`Xdp::Generic` runs in the network stack. `Xdp::Driver` requests native driver support and returns an error if unavailable.
A redirect program gives packets to [AF_XDP sockets](af-xdp.md). Use `Sockets::Xsk` for their table.
`SocketMap::redirect_udp(port)` gives the instructions for the datagrams of one port.

## Diagnose a refusal

- `Error::Privilege` means the host refused permission. Check capabilities and host policy.
- `Error::Verifier` includes the system error. Read the supplied log up to the first zero byte.
  Start with 16 KiB. The kernel writes only within that buffer.
- `Error::Size` indicates an invalid length. Use nonempty instructions, keys and values.
  The log must hold at least 128 bytes and at most `u32::MAX >> 2` bytes.
- `Error::System` preserves the kernel error. A busy XDP link needs its owner's attention.
