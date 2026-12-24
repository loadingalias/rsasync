//! Winsock Registered I/O. Each pool slot has a registration of its own. Winsock reserves
//! the whole registration for a send, even when the send uses only a view.
//! The declarations follow mswsock.h and mswsockdef.h of the Windows SDK.

use alloc::boxed::Box;
use core::alloc::Layout;
use core::cell::{Cell, UnsafeCell};
use core::num::{NonZeroU32, NonZeroUsize};
use core::ptr;
use std::io;
use std::os::windows::io::{AsRawSocket as _, RawSocket};

use rssocket::{AF_INET, SockAddrInet};

use super::{Overlapped, Port, idle, last_error, pointer, ring, sys, u32_len};
use crate::buffer::{Backing, Buffer as _, Lease, Pool, PoolRefused};
use crate::capacity::{Budget, Permit};
use crate::driver::out_of_memory;
use crate::memory::items;
use crate::uring::Sqe;

const INVALID: usize = 0xffff_ffff;
const MULTIPLE: u32 = 0xc800_0024;
const RIO: sys::Guid = sys::Guid {
    data1: 0x8509_e081,
    data2: 0x96dd,
    data3: 0x4005,
    data4: [0xb1, 0x65, 0x9e, 0x2e, 0xe8, 0xc7, 0x9e, 0x3f],
};

#[derive(Clone, Copy)]
#[repr(C)]
struct Buffer {
    id: usize,
    offset: u32,
    len: u32,
}

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct ResultEntry {
    status: i32,
    bytes: u32,
    socket: u64,
    context: u64,
}

#[repr(C)]
struct Notification {
    kind: u32,
    port: sys::Handle,
    key: usize,
    overlapped: *mut Overlapped,
}

type Submit = unsafe extern "system" fn(usize, *const Buffer, u32, u32, usize) -> i32;
type Message = unsafe extern "system" fn(
    usize,
    *const Buffer,
    u32,
    *const Buffer,
    *const Buffer,
    *const Buffer,
    *const Buffer,
    u32,
    usize,
) -> i32;
type Create = unsafe extern "system" fn(RawSocket, u32, u32, u32, u32, usize, usize, usize) -> usize;

#[repr(C)]
#[derive(Default)]
struct Functions {
    size: u32,
    receive: Option<Submit>,
    receive_ex: Option<Message>,
    send: Option<Submit>,
    send_ex: Option<Message>,
    close: Option<unsafe extern "system" fn(usize)>,
    completion: Option<unsafe extern "system" fn(u32, *const Notification) -> usize>,
    request: Option<Create>,
    dequeue: Option<unsafe extern "system" fn(usize, *mut ResultEntry, u32) -> u32>,
    deregister: Option<unsafe extern "system" fn(usize)>,
    notify: Option<unsafe extern "system" fn(usize) -> i32>,
    register: Option<unsafe extern "system" fn(*mut u8, u32) -> usize>,
    resize: [usize; 2],
}

const _: () = {
    assert!(size_of::<Functions>() == 112);
    assert!(size_of::<Notification>() == 32);
    assert!(size_of::<ResultEntry>() == 24);
    assert!(size_of::<Buffer>() == 16);
};

impl Functions {
    #[expect(unsafe_code, reason = "Winsock fills its extension table during the call")]
    fn probe() -> io::Result<Self> {
        let socket = super::registered_socket(AF_INET, sys::SOCK_DGRAM)?;
        let size = u32_len(size_of::<Self>());
        let mut table = Self {
            size,
            ..Self::default()
        };
        let mut returned = 0;
        // SAFETY: the GUID and the table have the SDK layouts and live through the call.
        let result = unsafe {
            sys::WSAIoctl(
                socket.as_raw_socket(),
                MULTIPLE,
                ptr::from_ref(&RIO).cast(),
                u32_len(size_of::<sys::Guid>()),
                (&raw mut table).cast(),
                size,
                &raw mut returned,
                ptr::null_mut(),
                ptr::null_mut(),
            )
        };
        if result == sys::SOCKET_ERROR {
            return Err(io::Error::last_os_error());
        }
        if table.receive.is_none()
            || table.send.is_none()
            || table.receive_ex.is_none()
            || table.send_ex.is_none()
            || table.close.is_none()
            || table.completion.is_none()
            || table.request.is_none()
            || table.dequeue.is_none()
            || table.deregister.is_none()
            || table.notify.is_none()
            || table.register.is_none()
        {
            return Err(io::ErrorKind::Unsupported.into());
        }
        Ok(table)
    }
}

/// The descriptors and address of a request stay fixed until its completion entry.
struct Frame {
    data: Cell<Buffer>,
    remote: Buffer,
    address: UnsafeCell<SockAddrInet>,
    busy: Cell<bool>,
}

pub(super) struct State {
    functions: Functions,
    queue: usize,
    overlapped: Box<UnsafeCell<Overlapped>>,
    pool: Pool,
    base: usize,
    stride: usize,
    bytes: u32,
    frames: Box<[Frame]>,
    pending: u32,
    armed: bool,
    _charge: Permit,
}

impl State {
    #[expect(
        unsafe_code,
        reason = "the state holds the pool, the frames and the notification in place"
    )]
    pub(super) fn new(
        port: sys::Handle,
        budget: &Budget,
        slots: NonZeroU32,
        bytes: NonZeroU32,
    ) -> io::Result<Box<Self>> {
        let count = slots.get();
        let functions = Functions::probe()?;
        let invalid = || io::Error::from(io::ErrorKind::InvalidInput);
        let layout = Layout::from_size_align(bytes.get() as usize, 4096).map_err(|_| invalid())?;
        let frames = Layout::array::<Frame>(count as usize).map_err(|_| invalid())?;
        let charge = budget
            .reserve((size_of::<Self>() + size_of::<Overlapped>() + frames.size()) as u64)
            .map_err(|_| io::ErrorKind::QuotaExceeded)?;
        let mut pool = Pool::new(budget, slots, layout).map_err(|error| match error {
            PoolRefused::Layout => io::ErrorKind::InvalidInput,
            PoolRefused::Budget(_) => io::ErrorKind::QuotaExceeded,
            PoolRefused::Allocation => io::ErrorKind::OutOfMemory,
        })?;
        let base = pool.acquire().expect("a new pool has a slot").as_ptr().cast_mut();
        let stride = layout.pad_to_align().size();
        let empty = Buffer {
            id: INVALID,
            offset: 0,
            len: 0,
        };
        let mut state = Box::try_new(Self {
            functions,
            queue: 0,
            overlapped: Box::try_new(UnsafeCell::new(idle())).map_err(out_of_memory)?,
            pool,
            base: base.addr(),
            stride,
            bytes: bytes.get(),
            frames: items(count, |_| Frame {
                data: Cell::new(empty),
                remote: Buffer {
                    len: SockAddrInet::LEN,
                    ..empty
                },
                address: UnsafeCell::new(SockAddrInet::EMPTY),
                busy: Cell::new(false),
            })
            .map_err(out_of_memory)?,
            pending: 0,
            armed: false,
            _charge: charge,
        })
        .map_err(out_of_memory)?;
        let notification = Notification {
            kind: 2,
            port,
            key: super::REGISTERED,
            overlapped: state.overlapped.get(),
        };
        // SAFETY: the port lives through the queue. Winsock copies the notification and retains
        // the fixed OVERLAPPED inside the box. Each socket reserves one entry per direction.
        state.queue = unsafe {
            state.functions.completion.expect("probed")(
                count.checked_mul(2).ok_or_else(invalid)?,
                &raw const notification,
            )
        };
        if state.queue == 0 {
            return Err(io::Error::last_os_error());
        }
        let register = state.functions.register.expect("probed");
        for (index, frame) in state.frames.iter_mut().enumerate() {
            // SAFETY: Pool lays out its slots in order from the first acquired slot. The pool
            // keeps the arena through deregistration. Each frame owns a separate fixed address.
            frame.data.get_mut().id = unsafe { register(base.add(index * stride), bytes.get()) };
            if frame.data.get().id == INVALID {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: the address in the boxed slice lives through deregistration.
            frame.remote.id = unsafe { register(frame.address.get().cast(), SockAddrInet::LEN) };
            if frame.remote.id == INVALID {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(state)
    }

    #[expect(unsafe_code, reason = "the socket and the completion queue are open")]
    pub(super) fn request(&self, socket: RawSocket) -> io::Result<NonZeroUsize> {
        // SAFETY: this worker alone uses the queues. The socket owns its request queue.
        let queue = unsafe { self.functions.request.expect("probed")(socket, 1, 1, 1, 1, self.queue, self.queue, 0) };
        NonZeroUsize::new(queue).ok_or_else(io::Error::last_os_error)
    }

    fn region(&self, address: usize, len: u32) -> Option<(usize, &Frame)> {
        let relative = address.checked_sub(self.base)?;
        let index = relative / self.stride;
        let offset = u32::try_from(relative % self.stride).ok()?;
        if len == 0 || offset.checked_add(len)? > self.bytes {
            return None;
        }
        let frame = self.frames.get(index)?;
        if frame.busy.get() {
            return None;
        }
        frame.data.set(Buffer {
            offset,
            len,
            ..frame.data.get()
        });
        Some((index, frame))
    }

    /// The port has the sole submission rights. The ordinary operation table keeps the
    /// backing and message alive until this request's entry returns.
    #[expect(unsafe_code, reason = "the port owns the live entry and its fixed descriptors")]
    fn submit(&mut self, queue: usize, index: u32, sqe: Sqe) -> Result<(), i32> {
        let (call, message) = match sqe.opcode {
            ring::IORING_OP_RECV => (self.functions.receive, None),
            ring::IORING_OP_SEND => (self.functions.send, None),
            ring::IORING_OP_RECVMSG => (None, self.functions.receive_ex),
            ring::IORING_OP_SENDMSG => (None, self.functions.send_ex),
            _ => return Err(sys::WSAEINVAL),
        };
        let (address, length, peer) = if message.is_some() {
            // SAFETY: send_to and recv_from give one WSABUF and a SOCKADDR_INET.
            let header = unsafe { &*pointer::<rssocket::sys::WsaMsg>(sqe.addr) };
            // SAFETY: the message owns this single descriptor until completion.
            let data = unsafe { &*header.buffers };
            (data.buf.addr(), data.len, header.name)
        } else {
            (pointer::<u8>(sqe.addr).addr(), sqe.len, ptr::null_mut())
        };
        let (slot, frame) = self.region(address, length).ok_or(sys::WSAEINVAL)?;
        let context = (slot << 32) | index as usize;
        let result = if let Some(submit) = call {
            // SAFETY: the region is within the registration and has no other request.
            unsafe { submit(queue, frame.data.as_ptr(), 1, 0, context) }
        } else {
            if sqe.opcode == ring::IORING_OP_SENDMSG {
                // SAFETY: the driver built the complete destination in its message.
                unsafe { frame.address.get().write(peer.cast::<SockAddrInet>().read()) };
            }
            // SAFETY: both descriptors and their registrations live through the entry.
            unsafe {
                message.expect("probed")(
                    queue,
                    frame.data.as_ptr(),
                    1,
                    ptr::null(),
                    &raw const frame.remote,
                    ptr::null(),
                    ptr::null(),
                    0,
                    context,
                )
            }
        };
        if result == 0 {
            return Err(last_error().saturating_neg());
        }
        frame.busy.set(true);
        self.pending += 1;
        Ok(())
    }

    #[expect(unsafe_code, reason = "the completion entry ends each access by Winsock")]
    fn finish(&mut self, sqe: Sqe, entry: ResultEntry) -> Result<u32, i32> {
        let frame = &self.frames[(entry.context >> 32) as usize];
        assert!(frame.busy.replace(false));
        self.pending -= 1;
        let truncated = sqe.opcode == ring::IORING_OP_RECVMSG && entry.status == sys::WSAEMSGSIZE;
        if entry.status != 0 && !truncated {
            return Port::socket_error(sqe.opcode, entry.bytes, entry.status);
        }
        if sqe.opcode == ring::IORING_OP_RECVMSG {
            // SAFETY: the kernel returned the remote address. The message has room for
            // SOCKADDR_INET and the driver reads it only after the port posts the result.
            unsafe {
                let header = &mut *pointer::<rssocket::sys::WsaMsg>(sqe.addr);
                header.name.cast::<SockAddrInet>().write(frame.address.get().read());
                header.control.len = 0;
                if truncated {
                    header.flags |= rssocket::sys::MSG_TRUNC;
                }
            }
        }
        Ok(entry.bytes.min(frame.data.get().len))
    }
}

impl Drop for State {
    #[expect(unsafe_code, reason = "drop follows the last entry or an incomplete registration")]
    fn drop(&mut self) {
        for frame in &self.frames {
            for id in [frame.data.get().id, frame.remote.id] {
                if id != INVALID {
                    // SAFETY: each successful registration ends once, before its memory drops.
                    unsafe { self.functions.deregister.expect("probed")(id) };
                }
            }
        }
        if self.queue != 0 {
            // SAFETY: this is the only owner and no request remains.
            unsafe { self.functions.close.expect("probed")(self.queue) };
        }
    }
}

impl Port {
    pub(in crate::driver) fn register_pool(
        &mut self,
        budget: &Budget,
        slots: NonZeroU32,
        bytes: NonZeroU32,
    ) -> io::Result<()> {
        if self.rio.is_some() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        self.rio = Some(State::new(self.shared.handle(), budget, slots, bytes)?);
        Ok(())
    }

    pub(in crate::driver) fn exclusive(&self, lease: &mut Lease) -> bool {
        self.rio
            .as_ref()
            .is_some_and(|state| state.pool.owns_exclusively(lease))
    }

    pub(in crate::driver) fn acquire(&mut self) -> Option<Backing> {
        self.rio.as_mut()?.pool.acquire().ok()
    }

    pub(in crate::driver) fn request(&self, socket: RawSocket) -> io::Result<NonZeroUsize> {
        self.rio.as_ref().ok_or(io::ErrorKind::Unsupported)?.request(socket)
    }

    /// A close destroys the request queue. Its unsubmitted entries cannot use it later.
    pub(in crate::driver) fn close_rio(&mut self, request: NonZeroUsize) {
        for (sqe, token) in &mut self.queues.pushed {
            if token.is_some_and(|token| token.rio == Some(request)) {
                sqe.fd = -1;
            }
        }
    }

    pub(super) fn start_rio(&mut self, index: u32, queue: NonZeroUsize) {
        let slot = self.slots[index as usize].as_mut().expect("the port took the entry");
        let result = if slot.sqe.fd == -1 {
            Err(super::super::ECANCELED)
        } else {
            self.rio
                .as_mut()
                .expect("the socket has a queue")
                .submit(queue.get(), index, slot.sqe)
        };
        match result {
            Ok(()) => slot.queued = true,
            Err(error) => self.ended(index, Err(error)),
        }
    }

    /// Poll ready entries directly. Once armed, only the packet may end the notification.
    #[expect(unsafe_code, reason = "only the home arms the live completion queue")]
    pub(super) fn poll_rio(&mut self, timeout: u32) -> io::Result<()> {
        let state = self.rio.as_mut().expect("the port has a registered pool");
        if state.pending == 0 || state.armed {
            return Ok(());
        }
        if timeout == 0 {
            return self.drain_rio();
        }
        // SAFETY: one notification at a time, with the same fixed OVERLAPPED.
        let result = unsafe { state.functions.notify.expect("probed")(state.queue) };
        if result != 0 {
            return Err(io::Error::from_raw_os_error(result));
        }
        state.armed = true;
        Ok(())
    }

    #[expect(unsafe_code, reason = "only the port dequeues from its own completion queue")]
    pub(super) fn drain_rio(&mut self) -> io::Result<()> {
        const BATCH: usize = 32;
        let mut entries = [ResultEntry::default(); BATCH];
        loop {
            let state = self.rio.as_mut().expect("the port has a registered pool");
            state.armed = false;
            // SAFETY: the array has room for the count given. No other thread takes entries.
            let count =
                unsafe { state.functions.dequeue.expect("probed")(state.queue, entries.as_mut_ptr(), u32_len(BATCH)) };
            let batch = entries.get(..count as usize).ok_or(io::ErrorKind::InvalidData)?;
            for &entry in batch {
                let index = u32::try_from(entry.context & u64::from(u32::MAX)).expect("the low word fits");
                let sqe = self.slots[index as usize].as_ref().expect("a registered call runs").sqe;
                let result = self.rio.as_mut().expect("registered pool").finish(sqe, entry);
                self.ended(index, result);
            }
            // No new registered call starts in a drain. Each full batch removes BATCH entries.
            if batch.len() < BATCH {
                return Ok(());
            }
        }
    }

    pub(super) fn end_rio(&mut self) {
        if let Some(state) = self.rio.take()
            && (state.pending > 0 || state.armed)
        {
            // A drop without teardown cannot free the notification or the registered pages.
            Box::leak(state);
        }
    }
}
