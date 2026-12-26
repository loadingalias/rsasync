# rssocket

**DO NOT USE IN PRODUCTION.**

rssocket makes kernel calls on a socket that the caller owns, with no runtime. Its `udp` module
sends and receives datagrams with segmentation offload, ECN, packet information, and truncation,
on a socket of any runtime. Its `option` module reads and sets a socket option by the type of its
value. The crate also holds the socket declarations that the runtime family shares.

Three optional features add calls on Linux. `bpf` attaches a packet program to a reuse-port group or to an XDP interface. `xdp`
sends and receives whole packets of an interface in frames that the process and the kernel share (`AF_XDP`). `ktls` moves the
TLS records of a TCP socket into the kernel.

rssocket is in development. Each release can change the API.

rssocket is a crate of [rsasync](https://github.com/loadingalias/rsasync).

License: Apache-2.0.
