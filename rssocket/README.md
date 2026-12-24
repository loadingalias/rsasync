# rssocket

**DO NOT USE IN PRODUCTION.**

rssocket makes kernel calls on a socket that the caller owns, with no runtime. Its `udp` module
sends and receives datagrams with segmentation offload, ECN, packet information, and truncation,
on a socket of any runtime. Its `option` module reads and sets a socket option by the type of its
value. The crate also holds the socket declarations that the runtime family shares. On Linux, the optional `bpf` feature attaches a packet program to a reuse-port group or an XDP interface.

rssocket is in development. Each release can change the API.

rssocket is a crate of [rsasync](https://github.com/loadingalias/rsasync).

License: Apache-2.0.
