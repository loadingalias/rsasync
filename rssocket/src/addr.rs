//! The socket addresses of each target, as the kernel reads and writes them.

use core::mem::{offset_of, size_of};
use core::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

/// `sa_family_t`, or `ADDRESS_FAMILY` of Windows: the type of an address family.
#[cfg(any(linux_kernel, target_os = "windows"))]
pub type SaFamily = u16;
/// `sa_family_t`: the type of an address family.
#[cfg(target_vendor = "apple")]
pub type SaFamily = u8;

/// The address family of IPv4 (`AF_INET`).
pub const AF_INET: SaFamily = 2;
/// The address family of IPv6 (`AF_INET6`).
#[cfg(linux_kernel)]
pub const AF_INET6: SaFamily = 10;
/// The address family of IPv6 (`AF_INET6`).
#[cfg(target_vendor = "apple")]
pub const AF_INET6: SaFamily = 30;
/// The address family of IPv6 (`AF_INET6`).
#[cfg(target_os = "windows")]
pub const AF_INET6: SaFamily = 23;

/// `struct sockaddr_in`: an IPv4 address and port, both in network byte order. The layout agrees with
/// `netinet/in.h` of Linux 6.1 and of the macOS 27.2 SDK, and with `ws2def.h` of the Windows 11 SDK.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SockAddrIn {
    /// The length of the address, 16.
    #[cfg(target_vendor = "apple")]
    pub sin_len: u8,
    /// [`AF_INET`].
    pub sin_family: SaFamily,
    /// The port, in network byte order.
    pub sin_port: u16,
    /// The address, in network byte order.
    pub sin_addr: [u8; 4],
    /// Padding to the size of `struct sockaddr`.
    pub sin_zero: [u8; 8],
}

/// `struct sockaddr_in6`: an IPv6 address, port, flow label, and scope. The layout agrees with `linux/in6.h` of
/// Linux 6.1, `netinet6/in6.h` of the macOS 27.2 SDK, and `ws2ipdef.h` of the Windows 11 SDK.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SockAddrIn6 {
    /// The length of the address, 28.
    #[cfg(target_vendor = "apple")]
    pub sin6_len: u8,
    /// [`AF_INET6`].
    pub sin6_family: SaFamily,
    /// The port, in network byte order.
    pub sin6_port: u16,
    /// The flow information, in network byte order.
    pub sin6_flowinfo: u32,
    /// The address, in network byte order.
    pub sin6_addr: [u8; 16],
    /// The scope identifier, in host byte order.
    pub sin6_scope_id: u32,
}

/// `struct __kernel_sockaddr_storage` of Linux 6.1, `struct sockaddr_storage` of the macOS 27.2 SDK, or
/// `SOCKADDR_STORAGE` of `ws2def.h` in the Windows 11 SDK: room for each socket address, with the alignment of a
/// pointer. The kernel writes an address into it, for example at an
/// accept.
#[repr(C, align(8))]
#[derive(Debug, Clone, Copy)]
pub struct SockAddrStorage {
    /// The length of the address.
    #[cfg(target_vendor = "apple")]
    pub ss_len: u8,
    /// The address family, which tells the layout of the bytes.
    pub ss_family: SaFamily,
    data: [u8; 126],
}

impl SockAddrStorage {
    /// Storage with no address.
    pub const EMPTY: Self = Self {
        #[cfg(target_vendor = "apple")]
        ss_len: 0,
        ss_family: 0,
        data: [0; 126],
    };

    /// The size of the storage, as the kernel takes it in a `socklen_t`.
    pub const LEN: u32 = 128;

    /// Storage that holds `address`, and the length of that address, as a call takes them.
    #[must_use]
    pub fn new(address: SocketAddr) -> (Self, u32) {
        store(address)
    }

    /// The address that the kernel wrote, with the length that it gave. `None` for another
    /// family, or for a length that is too short for its family.
    #[must_use]
    pub fn to_socket_addr(&self, len: u32) -> Option<SocketAddr> {
        load(self, len)
    }
}

impl Default for SockAddrStorage {
    fn default() -> Self {
        Self::EMPTY
    }
}

/// `SOCKADDR_INET` of `ws2ipdef.h` in the Windows 11 SDK, and the same 28 bytes on Linux and macOS:
/// room for an IPv4 or an IPv6 socket address. The peer of a datagram is an IP address, so a
/// datagram message names it here, in less memory than a [`SockAddrStorage`].
#[repr(C, align(4))]
#[derive(Debug, Clone, Copy)]
pub struct SockAddrInet {
    /// The length of the address.
    #[cfg(target_vendor = "apple")]
    pub si_len: u8,
    /// The address family, which tells the layout of the bytes.
    pub si_family: SaFamily,
    data: [u8; 26],
}

impl SockAddrInet {
    /// Storage with no address.
    pub const EMPTY: Self = Self {
        #[cfg(target_vendor = "apple")]
        si_len: 0,
        si_family: 0,
        data: [0; 26],
    };

    /// The size of the storage, as the kernel takes it in a `socklen_t`.
    pub const LEN: u32 = 28;

    /// Storage that holds `address`, and the length of that address, as a call takes them.
    #[must_use]
    pub fn new(address: SocketAddr) -> (Self, u32) {
        store(address)
    }

    /// The address that the kernel wrote, with the length that it gave. `None` for another
    /// family, or for a length that is too short for its family.
    #[must_use]
    pub fn to_socket_addr(&self, len: u32) -> Option<SocketAddr> {
        load(self, len)
    }
}

impl Default for SockAddrInet {
    fn default() -> Self {
        Self::EMPTY
    }
}

/// A storage of socket addresses: a family at the start, as in each socket address, and no padding,
/// so each of its bytes is initialized.
trait Storage: Sized {
    /// Storage with no address.
    const EMPTY: Self;

    /// The address family of the bytes.
    fn family(&self) -> SaFamily;
}

impl Storage for SockAddrStorage {
    const EMPTY: Self = Self::EMPTY;

    fn family(&self) -> SaFamily {
        self.ss_family
    }
}

impl Storage for SockAddrInet {
    const EMPTY: Self = Self::EMPTY;

    fn family(&self) -> SaFamily {
        self.si_family
    }
}

/// A socket address type that a [`Storage`] can hold.
trait Address {}
impl Address for SockAddrIn {}
impl Address for SockAddrIn6 {}

/// Storage that holds `address`, and the length of that address.
fn store<S: Storage>(address: SocketAddr) -> (S, u32) {
    let mut storage = S::EMPTY;
    match address {
        SocketAddr::V4(address) => {
            write(
                &mut storage,
                SockAddrIn {
                    #[cfg(target_vendor = "apple")]
                    sin_len: 16,
                    sin_family: AF_INET,
                    sin_port: address.port().to_be(),
                    sin_addr: address.ip().octets(),
                    sin_zero: [0; 8],
                },
            );
            (storage, 16)
        }
        SocketAddr::V6(address) => {
            write(
                &mut storage,
                SockAddrIn6 {
                    #[cfg(target_vendor = "apple")]
                    sin6_len: 28,
                    sin6_family: AF_INET6,
                    sin6_port: address.port().to_be(),
                    sin6_flowinfo: address.flowinfo().to_be(),
                    sin6_addr: address.ip().octets(),
                    sin6_scope_id: address.scope_id(),
                },
            );
            (storage, 28)
        }
    }
}

/// The address of `len` bytes in `storage`, or `None` for another family or a short length.
fn load<S: Storage>(storage: &S, len: u32) -> Option<SocketAddr> {
    let len = usize::try_from(len).ok()?;
    match storage.family() {
        AF_INET if len >= size_of::<SockAddrIn>() => {
            let raw = read::<S, SockAddrIn>(storage);
            Some(SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::from(raw.sin_addr),
                u16::from_be(raw.sin_port),
            )))
        }
        AF_INET6 if len >= size_of::<SockAddrIn6>() => {
            let raw = read::<S, SockAddrIn6>(storage);
            Some(SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::from(raw.sin6_addr),
                u16::from_be(raw.sin6_port),
                u32::from_be(raw.sin6_flowinfo),
                raw.sin6_scope_id,
            )))
        }
        _ => None,
    }
}

/// Writes `address` at the start of `storage`.
#[expect(unsafe_code, reason = "a storage holds the bytes of each socket address")]
fn write<S: Storage, A: Address>(storage: &mut S, address: A) {
    const { assert!(size_of::<A>() <= size_of::<S>() && align_of::<A>() <= align_of::<S>()) };
    // SAFETY: the assertion: `A` fits in `S` and needs no more alignment.
    unsafe { core::ptr::from_mut(storage).cast::<A>().write(address) };
}

/// The bytes at the start of `storage` as the address type `A`.
#[expect(unsafe_code, reason = "a storage holds the bytes of each socket address")]
fn read<S: Storage, A: Address>(storage: &S) -> A {
    const { assert!(size_of::<A>() <= size_of::<S>() && align_of::<A>() <= align_of::<S>()) };
    // SAFETY: the assertion: `A` fits in `S` and needs no more alignment. Each byte of a storage is
    // initialized, because a storage has no padding, and each bit pattern of `A` is valid: it has
    // only integers and byte arrays.
    unsafe { core::ptr::from_ref(storage).cast::<A>().read() }
}

const _: () = {
    assert!(size_of::<SockAddrIn>() == 16);
    assert!(offset_of!(SockAddrIn, sin_port) == 2);
    assert!(offset_of!(SockAddrIn, sin_addr) == 4);
    assert!(size_of::<SockAddrIn6>() == 28);
    assert!(offset_of!(SockAddrIn6, sin6_flowinfo) == 4);
    assert!(offset_of!(SockAddrIn6, sin6_addr) == 8);
    assert!(offset_of!(SockAddrIn6, sin6_scope_id) == 24);
    assert!(size_of::<SockAddrStorage>() == 128);
    assert!(align_of::<SockAddrStorage>() == 8);
    // `SOCKADDR_INET` and `sockaddr_in6` have 28 bytes, and the alignment of their `u32` fields.
    assert!(size_of::<SockAddrInet>() == 28);
    assert!(align_of::<SockAddrInet>() == 4);
    #[cfg(target_vendor = "apple")]
    assert!(
        offset_of!(SockAddrIn, sin_family) == 1
            && offset_of!(SockAddrIn6, sin6_family) == 1
            && offset_of!(SockAddrStorage, ss_family) == 1
            && offset_of!(SockAddrInet, si_family) == 1
    );
};

#[cfg(test)]
mod tests {
    use super::{AF_INET, AF_INET6, SockAddrIn, SockAddrIn6, SockAddrStorage};
    use core::net::SocketAddr;

    /// Storage that holds `address` as the kernel writes it.
    #[expect(unsafe_code, reason = "the test writes an address as the kernel does")]
    fn storage<A>(address: A) -> SockAddrStorage {
        let mut storage = SockAddrStorage::EMPTY;
        // SAFETY: the address is smaller than the storage and needs no more alignment.
        unsafe { core::ptr::from_mut(&mut storage).cast::<A>().write(address) };
        storage
    }

    /// The decode reads the bytes in network order, as the kernel writes them, for each family;
    /// a short length or another family gives no address.
    #[test]
    fn an_address_in_network_order_decodes_to_its_socket_address() {
        let v4 = storage(SockAddrIn {
            #[cfg(target_vendor = "apple")]
            sin_len: 16,
            sin_family: AF_INET,
            sin_port: 8080_u16.to_be(),
            sin_addr: [127, 0, 0, 1],
            sin_zero: [0; 8],
        });
        assert_eq!(
            v4.to_socket_addr(16),
            Some("127.0.0.1:8080".parse::<SocketAddr>().unwrap())
        );
        assert_eq!(v4.to_socket_addr(15), None);

        let mut addr = [0; 16];
        addr[15] = 1;
        let v6 = storage(SockAddrIn6 {
            #[cfg(target_vendor = "apple")]
            sin6_len: 28,
            sin6_family: AF_INET6,
            sin6_port: 443_u16.to_be(),
            sin6_flowinfo: 0,
            sin6_addr: addr,
            sin6_scope_id: 0,
        });
        assert_eq!(v6.to_socket_addr(28), Some("[::1]:443".parse::<SocketAddr>().unwrap()));
        assert_eq!(SockAddrStorage::EMPTY.to_socket_addr(128), None);
    }
}
