//! Sockets over libc, without `std::net`.
//!
//! # Why this exists
//!
//! `std::net` is not slow. Measured against raw `send`/`recv` on this machine
//! the difference was inside the noise, and `TcpStream::read` really is a
//! `recv` and an error map with nothing between them. Speed is not the reason
//! this module is here.
//!
//! The reasons are the interface and the dependency.
//!
//! **The interface is the wrong shape for a reactor.** Non-blocking is a
//! hidden mode rather than a type: `set_nonblocking(true)` flips a flag and
//! leaves a `TcpStream` that looks exactly like a blocking one, so nothing
//! stops a blocking read on the reactor thread, which would stall every
//! connection sharing it. `WouldBlock` arrives as an `io::Error`, when "not
//! ready" is the ordinary state of a reactive socket and the signal the whole
//! design turns on. And `io::Read::read` demands initialised memory, so
//! filling a buffer means zeroing bytes the kernel is about to overwrite.
//!
//! **The dependency is the other half.** Everything else in this crate builds
//! without Rust's standard library; the socket layer was the last thing
//! reaching for it. Wrapping libc keeps that reachable, because a crate
//! wrapping libc is still a crate that links no `std` of its own: the platform
//! already provides libc, and on macOS `std` itself goes through libSystem.
//!
//! # What it is not
//!
//! Not a general sockets library. There is no dual-stack fallback. Name
//! resolution is [`resolve`](super::resolve); an address arrives at this
//! module already resolved. What the fleet does not use is not here.

// Calling the kernel is this module's entire purpose.
#![allow(unsafe_code)]

use core::mem;

use super::error::{Errno, Result};

#[cfg(not(any(target_os = "none", target_os = "windows")))]
mod libc {
    pub use core::ffi::{c_int, c_void};
    pub use eko::libc_lite::{
        AF_INET, AF_INET6, AF_UNIX, EAFNOSUPPORT, EINPROGRESS, EINVAL, EMSGSIZE, ENAMETOOLONG,
        IPPROTO_IPV6, IPPROTO_TCP, IPPROTO_UDP, IPV6_V6ONLY, SO_ERROR, SO_RCVBUF, SO_REUSEADDR,
        SO_REUSEPORT, SO_SNDBUF, SOCK_DGRAM, SOCK_STREAM, SOL_SOCKET, TCP_NODELAY, bind, close,
        connect, getpeername, getsockname, getsockopt, listen, recv, sa_family_t, sendto,
        setsockopt, sockaddr, sockaddr_in, sockaddr_in6, sockaddr_storage, sockaddr_un, socket,
        socklen_t,
    };
    #[cfg(not(target_os = "linux"))]
    pub use eko::libc_lite::{FD_CLOEXEC, F_GETFD, F_GETFL, F_SETFD, F_SETFL, O_NONBLOCK};
    #[cfg(target_os = "linux")]
    pub use eko::libc_lite::{MSG_NOSIGNAL, SOCK_CLOEXEC, SOCK_NONBLOCK, accept4};
    #[cfg(target_os = "macos")]
    pub use eko::libc_lite::SO_NOSIGPIPE;

    #[cfg(target_os = "linux")]
    pub const FIONREAD: core::ffi::c_ulong = 0x541B;
    #[cfg(target_os = "macos")]
    pub const FIONREAD: core::ffi::c_ulong = 0x4004_667f;

    #[cfg(target_os = "linux")]
    pub const MSG_TRUNC: c_int = 0x20;
    pub const SO_EXCLUSIVEADDRUSE: c_int = !SO_REUSEADDR;
    #[cfg(target_os = "macos")]
    pub const MSG_TRUNC: c_int = 0x10;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct iovec {
        pub iov_base: *mut c_void,
        pub iov_len: usize,
    }

    #[cfg(target_os = "macos")]
    pub type MsgIovLen = c_int;
    #[cfg(not(target_os = "macos"))]
    pub type MsgIovLen = usize;

    #[cfg(target_os = "macos")]
    pub type MsgControlLen = socklen_t;
    #[cfg(not(target_os = "macos"))]
    pub type MsgControlLen = usize;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct msghdr {
        pub msg_name: *mut c_void,
        pub msg_namelen: socklen_t,
        pub msg_iov: *mut iovec,
        pub msg_iovlen: MsgIovLen,
        pub msg_control: *mut c_void,
        pub msg_controllen: MsgControlLen,
        pub msg_flags: c_int,
    }

    #[cfg(not(target_os = "linux"))]
    #[inline]
    pub unsafe fn fcntl(fd: c_int, cmd: c_int, arg: c_int) -> c_int {
        unsafe { eko::libc_lite::fcntl3(fd, cmd, arg) }
    }

    #[cfg(not(target_os = "linux"))]
    #[inline]
    pub unsafe fn fcntl_get(fd: c_int, cmd: c_int) -> c_int {
        unsafe { eko::libc_lite::fcntl2(fd, cmd) }
    }

    unsafe extern "C" {
        #[cfg(not(target_os = "linux"))]
        pub fn accept(socket: c_int, address: *mut sockaddr, address_len: *mut socklen_t) -> c_int;
        pub fn sendmsg(fd: c_int, msg: *const msghdr, flags: c_int) -> isize;
        pub fn recvmsg(fd: c_int, msg: *mut msghdr, flags: c_int) -> isize;
        pub fn ioctl(fd: c_int, request: core::ffi::c_ulong, ...) -> c_int;
    }
}

#[cfg(target_os = "windows")]
mod libc {
    pub use core::ffi::{c_int, c_void};
    pub use eko::libc_lite::{
        AF_INET, AF_INET6, AF_UNIX, EAFNOSUPPORT, EINPROGRESS, EINVAL, EMSGSIZE, ENAMETOOLONG,
        FIONBIO, FIONREAD, IPPROTO_IPV6, IPPROTO_TCP, IPPROTO_UDP, IPV6_V6ONLY, SO_ERROR,
        SO_RCVBUF, SO_REUSEADDR, SO_SNDBUF, SOCK_DGRAM, SOCK_STREAM, SOL_SOCKET, TCP_NODELAY,
        ensure_winsock, sa_family_t, set_errno, sockaddr, sockaddr_in, sockaddr_in6,
        sockaddr_storage, socklen_t, win32, wsa_err_to_errno,
    };

    pub const MSG_TRUNC: c_int = 0x20;
    pub const SO_EXCLUSIVEADDRUSE: c_int = !SO_REUSEADDR;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct sockaddr_un {
        pub sun_family: sa_family_t,
        pub sun_path: [u8; 108],
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct iovec {
        pub iov_base: *mut c_void,
        pub iov_len: usize,
    }

    pub type MsgIovLen = usize;
    pub type MsgControlLen = usize;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct msghdr {
        pub msg_name: *mut c_void,
        pub msg_namelen: socklen_t,
        pub msg_iov: *mut iovec,
        pub msg_iovlen: MsgIovLen,
        pub msg_control: *mut c_void,
        pub msg_controllen: MsgControlLen,
        pub msg_flags: c_int,
    }

    #[inline]
    fn to_sock(fd: c_int) -> win32::SOCKET {
        (fd as u32) as win32::SOCKET
    }

    #[inline]
    fn record_wsa() {
        let wsa = unsafe { win32::WSAGetLastError() };
        set_errno(wsa_err_to_errno(wsa));
    }

    pub unsafe fn set_nonblocking(fd: c_int) -> c_int {
        let mut one: u32 = 1;
        let rc = unsafe { win32::ioctlsocket(to_sock(fd), FIONBIO, &mut one) };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            0
        }
    }

    fn take_socket(socket: win32::SOCKET) -> c_int {
        if socket == win32::INVALID_SOCKET {
            record_wsa();
            return -1;
        }
        // The shared reactor uses nonnegative i32 keys. Never alias a live
        // handle by narrowing it. Ownership transfers only on success.
        match c_int::try_from(socket) {
            Ok(fd) => fd,
            Err(_) => {
                unsafe { win32::closesocket(socket) };
                set_errno(eko::libc_lite::EMFILE);
                -1
            }
        }
    }

    pub unsafe fn socket(domain: c_int, ty: c_int, protocol: c_int) -> c_int {
        ensure_winsock();
        let s = unsafe { win32::socket(domain, ty, protocol) };
        take_socket(s)
    }

    pub unsafe fn close(fd: c_int) -> c_int {
        let rc = unsafe { win32::closesocket(to_sock(fd)) };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            0
        }
    }

    pub unsafe fn bind(fd: c_int, addr: *const sockaddr, len: socklen_t) -> c_int {
        let rc = unsafe { win32::bind(to_sock(fd), addr.cast(), len) };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            0
        }
    }

    pub unsafe fn listen(fd: c_int, backlog: c_int) -> c_int {
        let rc = unsafe { win32::listen(to_sock(fd), backlog) };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            0
        }
    }

    pub unsafe fn accept(fd: c_int, addr: *mut sockaddr, len: *mut socklen_t) -> c_int {
        let s = unsafe { win32::accept(to_sock(fd), addr.cast(), len) };
        take_socket(s)
    }

    pub unsafe fn connect(fd: c_int, addr: *const sockaddr, len: socklen_t) -> c_int {
        let rc = unsafe { win32::connect(to_sock(fd), addr.cast(), len) };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            0
        }
    }

    pub unsafe fn getsockname(fd: c_int, addr: *mut sockaddr, len: *mut socklen_t) -> c_int {
        let rc = unsafe { win32::getsockname(to_sock(fd), addr.cast(), len) };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            0
        }
    }

    pub unsafe fn getpeername(fd: c_int, addr: *mut sockaddr, len: *mut socklen_t) -> c_int {
        let rc = unsafe { win32::getpeername(to_sock(fd), addr.cast(), len) };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            0
        }
    }

    pub unsafe fn getsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *mut c_void,
        optlen: *mut socklen_t,
    ) -> c_int {
        let rc = unsafe { win32::getsockopt(to_sock(fd), level, optname, optval, optlen) };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            0
        }
    }

    pub unsafe fn setsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *const c_void,
        optlen: socklen_t,
    ) -> c_int {
        let rc = unsafe { win32::setsockopt(to_sock(fd), level, optname, optval, optlen) };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            0
        }
    }

    pub unsafe fn recv(fd: c_int, buf: *mut c_void, len: usize, flags: c_int) -> isize {
        let capped = len.min(i32::MAX as usize) as i32;
        let rc = unsafe { win32::recv(to_sock(fd), buf, capped, flags) };
        if rc == win32::SOCKET_ERROR {
            record_wsa();
            -1
        } else {
            rc as isize
        }
    }

    pub unsafe fn sendto(
        fd: c_int,
        buf: *const c_void,
        len: usize,
        flags: c_int,
        addr: *const sockaddr,
        addrlen: socklen_t,
    ) -> isize {
        let capped = len.min(i32::MAX as usize) as i32;
        let rc = unsafe { win32::sendto(to_sock(fd), buf, capped, flags, addr.cast(), addrlen) };
        if rc == win32::SOCKET_ERROR {
            record_wsa();
            -1
        } else {
            rc as isize
        }
    }

    pub unsafe fn sendmsg(fd: c_int, msg: *const msghdr, _flags: c_int) -> isize {
        if msg.is_null() {
            set_errno(EINVAL);
            return -1;
        }
        let hdr = unsafe { &*msg };
        if hdr.msg_iov.is_null() || hdr.msg_iovlen == 0 {
            let mut sent: u32 = 0;
            let rc = unsafe {
                win32::WSASend(
                    to_sock(fd),
                    core::ptr::null(),
                    0,
                    &mut sent,
                    0,
                    core::ptr::null_mut(),
                    core::ptr::null(),
                )
            };
            if rc != 0 {
                record_wsa();
                return -1;
            }
            return sent as isize;
        }
        let iovs = unsafe { core::slice::from_raw_parts(hdr.msg_iov, hdr.msg_iovlen) };
        let mut wsabufs = [win32::WSABUF {
            len: 0,
            buf: core::ptr::null_mut(),
        }; 2];
        let count = iovs.len().min(2);
        for i in 0..count {
            wsabufs[i] = win32::WSABUF {
                len: iovs[i].iov_len.min(u32::MAX as usize) as u32,
                buf: iovs[i].iov_base.cast(),
            };
        }
        let mut sent: u32 = 0;
        let rc = unsafe {
            win32::WSASend(
                to_sock(fd),
                wsabufs.as_ptr(),
                count as u32,
                &mut sent,
                0,
                core::ptr::null_mut(),
                core::ptr::null(),
            )
        };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            sent as isize
        }
    }

    pub unsafe fn recvmsg(fd: c_int, msg: *mut msghdr, flags: c_int) -> isize {
        if msg.is_null() {
            set_errno(EINVAL);
            return -1;
        }
        let hdr = unsafe { &mut *msg };
        hdr.msg_flags = 0;
        let (ptr, len) = if hdr.msg_iov.is_null() || hdr.msg_iovlen == 0 {
            (core::ptr::null_mut(), 0usize)
        } else {
            let iov = unsafe { &*hdr.msg_iov };
            (iov.iov_base, iov.iov_len)
        };
        let capped = len.min(i32::MAX as usize) as i32;
        let rc = unsafe {
            win32::recvfrom(
                to_sock(fd),
                ptr,
                capped,
                flags,
                hdr.msg_name,
                core::ptr::addr_of_mut!(hdr.msg_namelen),
            )
        };
        if rc == win32::SOCKET_ERROR {
            let wsa = unsafe { win32::WSAGetLastError() };
            if wsa == 10040 && len > 0 {
                hdr.msg_flags |= MSG_TRUNC;
                return capped as isize;
            }
            set_errno(wsa_err_to_errno(wsa));
            -1
        } else {
            rc as isize
        }
    }

    pub unsafe fn ioctl(fd: c_int, request: c_int, out: *mut c_int) -> c_int {
        let mut val: u32 = 0;
        let rc = unsafe { win32::ioctlsocket(to_sock(fd), request, &mut val) };
        if rc != 0 {
            record_wsa();
            -1
        } else {
            if !out.is_null() {
                unsafe { *out = val.min(i32::MAX as u32) as c_int };
            }
            0
        }
    }
}

#[cfg(target_os = "none")]
mod libc {
    pub use core::ffi::{c_int, c_void};
    pub use eko::libc_lite::{
        AF_INET, AF_INET6, AF_UNIX, EAFNOSUPPORT, EINPROGRESS, EINVAL, EMSGSIZE, ENAMETOOLONG,
        IPPROTO_IPV6, IPPROTO_TCP, IPPROTO_UDP, IPV6_V6ONLY, MSG_NOSIGNAL, SO_ERROR, SO_RCVBUF,
        SO_REUSEADDR, SO_REUSEPORT, SO_SNDBUF, SOCK_CLOEXEC, SOCK_DGRAM, SOCK_NONBLOCK,
        SOCK_STREAM, SOL_SOCKET, TCP_NODELAY, accept4, bind, close, connect, getpeername,
        getsockname, getsockopt, listen, recv, sa_family_t, setsockopt, sockaddr, sockaddr_in,
        sockaddr_in6, sockaddr_storage, sockaddr_un, socket, socklen_t,
    };

    pub const FIONREAD: u64 = 0x541B;
    pub const MSG_TRUNC: c_int = 0x20;
    pub const SO_EXCLUSIVEADDRUSE: c_int = !SO_REUSEADDR;
    pub const SO_NOSIGPIPE: c_int = 0x1022;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct iovec {
        pub iov_base: *mut c_void,
        pub iov_len: usize,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct msghdr {
        pub msg_name: *mut c_void,
        pub msg_namelen: socklen_t,
        pub msg_iov: *mut iovec,
        pub msg_iovlen: usize,
        pub msg_control: *mut c_void,
        pub msg_controllen: usize,
        pub msg_flags: c_int,
    }

    #[inline]
    pub unsafe fn fcntl(fd: c_int, cmd: c_int, arg: c_int) -> c_int {
        unsafe { eko::libc_lite::fcntl3(fd, cmd, arg) }
    }

    #[inline]
    pub unsafe fn ioctl(fd: c_int, request: u64, arg: *mut c_int) -> c_int {
        match eko::file::ioctl_ptr(fd, request, arg as usize) {
            Ok(v) => v as c_int,
            Err(_) => -1,
        }
    }

    #[inline]
    pub unsafe fn sendto(
        socket: c_int,
        buf: *const c_void,
        len: usize,
        flags: c_int,
        addr: *const sockaddr,
        addrlen: socklen_t,
    ) -> isize {
        if addr.is_null() || addrlen == 0 {
            return unsafe { eko::libc_lite::send(socket, buf, len, flags) };
        }
        let family = unsafe { (*addr).sa_family } as c_int;
        if family == AF_UNIX {
            let mut sun = sockaddr_un {
                sun_family: AF_UNIX as u16,
                sun_path: [0; 108],
            };
            let copy_len = (addrlen as usize).min(core::mem::size_of::<sockaddr_un>());
            unsafe {
                core::ptr::copy_nonoverlapping(
                    addr.cast::<u8>(),
                    core::ptr::from_mut(&mut sun).cast::<u8>(),
                    copy_len,
                );
            }
            let path_bytes: &[u8] = unsafe {
                core::slice::from_raw_parts(
                    sun.sun_path.as_ptr().cast::<u8>(),
                    copy_len.saturating_sub(2),
                )
            };
            let end = path_bytes
                .iter()
                .position(|&b| b == 0)
                .unwrap_or(path_bytes.len());
            if unsafe { eko::libc_lite::connect(socket, addr, addrlen) } < 0 && end == 0 {
                return -1;
            }
            return unsafe { eko::libc_lite::send(socket, buf, len, flags) };
        }
        unsafe { eko::libc_lite::sendto(socket, buf, len, flags, addr, addrlen) }
    }

    #[inline]
    pub unsafe fn sendmsg(fd: c_int, msg: *const msghdr, flags: c_int) -> isize {
        if msg.is_null() {
            return -1;
        }
        let hdr = unsafe { &*msg };
        if hdr.msg_iov.is_null() || hdr.msg_iovlen == 0 {
            return unsafe { eko::libc_lite::send(fd, core::ptr::null(), 0, flags) };
        }
        if hdr.msg_iovlen == 1 {
            let iov = unsafe { &*hdr.msg_iov };
            return unsafe { eko::libc_lite::send(fd, iov.iov_base, iov.iov_len, flags) };
        }
        let iov0 = unsafe { &*hdr.msg_iov };
        let iov1 = unsafe { &*hdr.msg_iov.add(1) };
        if iov0.iov_len == 0 {
            return unsafe { eko::libc_lite::send(fd, iov1.iov_base, iov1.iov_len, flags) };
        }
        if iov1.iov_len == 0 {
            return unsafe { eko::libc_lite::send(fd, iov0.iov_base, iov0.iov_len, flags) };
        }
        let total = iov0.iov_len.saturating_add(iov1.iov_len);
        if total <= 2048 {
            let mut stack_buf = [0u8; 2048];
            unsafe {
                core::ptr::copy_nonoverlapping(
                    iov0.iov_base.cast::<u8>(),
                    stack_buf.as_mut_ptr(),
                    iov0.iov_len,
                );
                core::ptr::copy_nonoverlapping(
                    iov1.iov_base.cast::<u8>(),
                    stack_buf.as_mut_ptr().add(iov0.iov_len),
                    iov1.iov_len,
                );
                eko::libc_lite::send(fd, stack_buf.as_ptr().cast(), total, flags)
            }
        } else {
            let mut vec_buf = alloc::vec::Vec::with_capacity(total);
            unsafe {
                vec_buf.extend_from_slice(core::slice::from_raw_parts(
                    iov0.iov_base.cast::<u8>(),
                    iov0.iov_len,
                ));
                vec_buf.extend_from_slice(core::slice::from_raw_parts(
                    iov1.iov_base.cast::<u8>(),
                    iov1.iov_len,
                ));
                eko::libc_lite::send(fd, vec_buf.as_ptr().cast(), total, flags)
            }
        }
    }

    #[inline]
    pub unsafe fn recvmsg(fd: c_int, msg: *mut msghdr, flags: c_int) -> isize {
        if msg.is_null() {
            return -1;
        }
        let hdr = unsafe { &mut *msg };
        hdr.msg_flags = 0;
        let (ptr, len) = if hdr.msg_iov.is_null() || hdr.msg_iovlen == 0 {
            (core::ptr::null_mut(), 0)
        } else {
            let iov = unsafe { &*hdr.msg_iov };
            (iov.iov_base, iov.iov_len)
        };
        unsafe {
            eko::libc_lite::recvfrom(
                fd,
                ptr,
                len,
                flags,
                hdr.msg_name.cast::<sockaddr>(),
                core::ptr::addr_of_mut!(hdr.msg_namelen),
            )
        }
    }
}

/// An owned file descriptor.
///
/// Closes on drop. The whole reason to have this rather than a bare `i32` is
/// that a descriptor is a resource, and a leaked one is a connection the peer
/// thinks is open forever.
#[derive(Debug)]
pub struct Fd(i32);

impl Fd {
    /// Take ownership of a raw descriptor.
    ///
    /// # Safety
    ///
    /// `fd` must be an open descriptor that nothing else will close.
    pub unsafe fn from_raw(fd: i32) -> Self {
        Self(fd)
    }

    /// The underlying descriptor, still owned by this value.
    #[inline]
    pub fn raw(&self) -> i32 {
        self.0
    }

    /// Give up ownership without closing.
    pub fn into_raw(self) -> i32 {
        let raw = self.0;
        mem::forget(self);
        raw
    }
}

impl Drop for Fd {
    fn drop(&mut self) {
        // A failing close is not actionable: the descriptor is gone either
        // way, and on every platform this targets a retry on EINTR would risk
        // closing a descriptor another thread has already been handed.
        unsafe { libc::close(self.0) };
    }
}

/// Where `sun_path` starts inside a `sockaddr_un`.
///
/// Two on both targets, for different reasons: Linux has a single `u16`
/// `sun_family`, the BSDs have a `u8` `sun_len` and a `u8` `sun_family`. Asked
/// of the real layout rather than written down, because the one number that
/// matters here is the one the running kernel agrees with.
const SUN_PATH_OFFSET: usize = mem::offset_of!(libc::sockaddr_un, sun_path);

/// How many bytes of `sun_path` there are: 104 on macOS, 108 on Linux.
///
/// Public because it is the limit a caller has to respect, and a caller that
/// cannot name the limit finds out by having [`UnixPath::new`] refuse.
pub const UNIX_PATH_CAPACITY: usize = mem::size_of::<libc::sockaddr_un>() - SUN_PATH_OFFSET;

/// The name of a Unix-domain socket, or the absence of one.
///
/// Three things live in here, because `sun_path` is one field that means three
/// things and splitting them into three `Addr` variants would put the weight of
/// that on every match over an address that is usually TCP:
///
/// - **A filesystem path**, the ordinary case, stored without its terminator.
/// - **Unnamed**, a length of zero. Not an edge case: a client that never
///   called `bind` has no address at all, which is every ordinary Unix client,
///   so this is what almost every [`accept`](TcpListener::accept) reports.
/// - **A Linux abstract name**, a leading NUL and then bytes that are not a
///   filesystem path and may contain NULs of their own.
///
/// The bytes are inline rather than behind a pointer so that [`Addr`] stays
/// `Copy` and this module keeps allocating nothing at all.
#[derive(Clone, Copy)]
pub struct UnixPath {
    /// The `sun_path` bytes exactly as the kernel wants them, zero padded.
    bytes: [u8; UNIX_PATH_CAPACITY],
    /// How many of them are meaningful. A `u8` holds 108 comfortably.
    len: u8,
}

impl UnixPath {
    /// A socket with no name, which is what an unbound peer has.
    #[must_use]
    pub const fn unnamed() -> Self {
        Self {
            bytes: [0; UNIX_PATH_CAPACITY],
            len: 0,
        }
    }

    /// A filesystem path.
    ///
    /// Refused rather than truncated when it does not fit: a truncated path
    /// binds a socket somewhere nobody is looking, and the failure surfaces
    /// much later as a connect that finds nothing. An interior NUL is refused
    /// for the same reason, since the kernel would stop at it.
    ///
    /// With `std`, the bytes of a `Path` come from
    /// `std::os::unix::ffi::OsStrExt::as_bytes`.
    ///
    /// # Errors
    ///
    /// `EINVAL` for an empty path or one containing a NUL, `ENAMETOOLONG` for
    /// one that does not fit in `sun_path` alongside its terminator.
    pub fn new(path: &[u8]) -> Result<Self> {
        if path.is_empty() || path.contains(&0) {
            return Err(Errno(libc::EINVAL));
        }
        // One byte is kept back for the NUL the kernel reads the path up to.
        if path.len() > UNIX_PATH_CAPACITY - 1 {
            return Err(Errno(libc::ENAMETOOLONG));
        }
        let mut bytes = [0; UNIX_PATH_CAPACITY];
        bytes[..path.len()].copy_from_slice(path);
        Ok(Self {
            bytes,
            len: path.len() as u8,
        })
    }

    /// A Linux abstract socket name, which lives in no filesystem.
    ///
    /// Linux only, and deliberately not offered elsewhere: no other target has
    /// abstract sockets, so a portable-looking constructor would compile
    /// everywhere and fail to bind on macOS. The name is not NUL terminated
    /// and may contain NULs.
    ///
    /// # Errors
    ///
    /// `EINVAL` for an empty name, `ENAMETOOLONG` for one that does not fit
    /// after the leading NUL that marks it as abstract.
    #[cfg(any(target_os = "linux", target_os = "none"))]
    pub fn abstract_name(name: &[u8]) -> Result<Self> {
        if name.is_empty() {
            return Err(Errno(libc::EINVAL));
        }
        if name.len() > UNIX_PATH_CAPACITY - 1 {
            return Err(Errno(libc::ENAMETOOLONG));
        }
        let mut bytes = [0; UNIX_PATH_CAPACITY];
        bytes[1..=name.len()].copy_from_slice(name);
        Ok(Self {
            bytes,
            len: (name.len() + 1) as u8,
        })
    }

    /// Whether this is the absence of a name.
    #[must_use]
    pub const fn is_unnamed(&self) -> bool {
        self.len == 0
    }

    /// Whether this is a Linux abstract name rather than a filesystem path.
    #[must_use]
    pub const fn is_abstract(&self) -> bool {
        self.len > 0 && self.bytes[0] == 0
    }

    /// The filesystem path, if that is what this is.
    ///
    /// `None` for an unnamed socket and for an abstract one, because neither
    /// names anything on disk and handing back bytes that look like a path
    /// would have a caller unlink a file that was never created.
    #[must_use]
    pub fn as_path_bytes(&self) -> Option<&[u8]> {
        if self.is_unnamed() || self.is_abstract() {
            None
        } else {
            Some(&self.bytes[..self.len as usize])
        }
    }

    /// The abstract name without its leading NUL, if that is what this is.
    #[must_use]
    pub fn as_abstract_name(&self) -> Option<&[u8]> {
        if self.is_abstract() {
            Some(&self.bytes[1..self.len as usize])
        } else {
            None
        }
    }

    /// The `sun_path` bytes as the kernel wants them, terminator excluded.
    #[must_use]
    pub fn encoded(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }

    /// The length to hand `bind` and `connect`.
    ///
    /// Not `size_of::<sockaddr_un>()`. Linux accepts the whole-struct size and
    /// macOS rejects it, so the wrong one passes its own tests on the wrong
    /// machine. A filesystem path counts its terminator, an abstract name has
    /// none to count, and an unnamed socket is the family and nothing after it.
    const fn sockaddr_len(&self) -> libc::socklen_t {
        let len = self.len as usize;
        let total = if len == 0 {
            SUN_PATH_OFFSET
        } else if self.bytes[0] == 0 {
            SUN_PATH_OFFSET + len
        } else {
            SUN_PATH_OFFSET + len + 1
        };
        total as libc::socklen_t
    }
}

impl PartialEq for UnixPath {
    /// Compares the meaningful bytes only.
    ///
    /// The padding past `len` is always zero, so a derive would agree today.
    /// Written out because it would stop agreeing the first time anything
    /// built one of these without clearing the tail.
    fn eq(&self, other: &Self) -> bool {
        self.encoded() == other.encoded()
    }
}

impl Eq for UnixPath {}

impl core::fmt::Debug for UnixPath {
    /// Says which of the three things it is, rather than printing 104 bytes.
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        if self.is_unnamed() {
            formatter.write_str("UnixPath(unnamed)")
        } else if let Some(name) = self.as_abstract_name() {
            write!(formatter, "UnixPath(abstract {:?})", Bytes(name))
        } else {
            write!(formatter, "UnixPath({:?})", Bytes(self.encoded()))
        }
    }
}

/// Bytes printed as text where they are text, so a path reads as a path.
struct Bytes<'a>(&'a [u8]);

impl core::fmt::Debug for Bytes<'_> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match core::str::from_utf8(self.0) {
            Ok(text) => write!(formatter, "{text:?}"),
            Err(_) => write!(formatter, "{:?}", self.0),
        }
    }
}

/// A socket address: IPv4, IPv6, or a Unix-domain path.
///
/// Deliberately not `std::net::SocketAddr`. Carrying that type would mean
/// converting at this boundary in both directions for a value that is a port
/// and some bytes, and it has nowhere to put the Unix case at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Addr {
    /// An IPv4 address and port.
    V4([u8; 4], u16),
    /// An IPv6 address and port.
    V6([u8; 16], u16),
    /// An IPv6 address, port and interface scope ID.
    ///
    /// Use this for addresses such as link-local IPv6 addresses that require
    /// an interface. A scope ID of zero is reported back as [`Self::V6`].
    V6Scoped([u8; 16], u16, u32),
    /// A Unix-domain socket's name, or its lack of one.
    Path(UnixPath),
}

impl Addr {
    /// The loopback address on `port`.
    pub const fn localhost(port: u16) -> Self {
        Self::V4([127, 0, 0, 1], port)
    }

    /// A Unix-domain address for a filesystem path.
    ///
    /// # Errors
    ///
    /// As [`UnixPath::new`].
    pub fn path(path: &[u8]) -> Result<Self> {
        Ok(Self::Path(UnixPath::new(path)?))
    }

    /// The port this address names, and zero for a Unix socket.
    ///
    /// A Unix socket has no port and never will; zero is the answer rather
    /// than an `Option` because every caller of this is about to format a
    /// number and none of them want a second code path for the case where the
    /// transport is a file.
    pub const fn port(&self) -> u16 {
        match self {
            Self::V4(_, port) | Self::V6(_, port) | Self::V6Scoped(_, port, _) => *port,
            Self::Path(_) => 0,
        }
    }

    /// The address family constant for this address.
    const fn family(&self) -> libc::c_int {
        match self {
            Self::V4(..) => libc::AF_INET,
            Self::V6(..) | Self::V6Scoped(..) => libc::AF_INET6,
            Self::Path(_) => libc::AF_UNIX,
        }
    }

    /// Write this address into a `sockaddr_storage`, returning its length.
    fn write_to(&self, storage: &mut libc::sockaddr_storage) -> libc::socklen_t {
        match self {
            Self::V4(octets, port) => {
                let addr = storage as *mut libc::sockaddr_storage as *mut libc::sockaddr_in;
                // SAFETY: `sockaddr_in` is smaller than `sockaddr_storage`,
                // which exists precisely to be written through as any family.
                unsafe {
                    (*addr).sin_family = libc::AF_INET as libc::sa_family_t;
                    (*addr).sin_port = port.to_be();
                    (*addr).sin_addr.s_addr = u32::from_ne_bytes(*octets);
                }
                mem::size_of::<libc::sockaddr_in>() as libc::socklen_t
            }
            Self::V6(octets, port) | Self::V6Scoped(octets, port, _) => {
                let addr = storage as *mut libc::sockaddr_storage as *mut libc::sockaddr_in6;
                // SAFETY: as above, for the v6 layout.
                unsafe {
                    (*addr).sin6_family = libc::AF_INET6 as libc::sa_family_t;
                    (*addr).sin6_port = port.to_be();
                    (*addr).sin6_addr.s6_addr = *octets;
                    (*addr).sin6_scope_id = match self {
                        Self::V6Scoped(_, _, scope) => *scope,
                        _ => 0,
                    };
                }
                mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t
            }
            Self::Path(path) => {
                let addr = storage as *mut libc::sockaddr_storage as *mut libc::sockaddr_un;
                let encoded = path.encoded();
                // SAFETY: `sockaddr_un` is smaller than `sockaddr_storage`, and
                // `encoded` is at most `UNIX_PATH_CAPACITY` bytes, which is the
                // length of `sun_path`. `sun_len` on the BSDs is left at zero
                // like every other caller leaves it: the kernel reads the
                // length from the `socklen_t` argument, not from the struct.
                unsafe {
                    (*addr).sun_family = libc::AF_UNIX as libc::sa_family_t;
                    core::ptr::copy_nonoverlapping(
                        encoded.as_ptr(),
                        core::ptr::addr_of_mut!((*addr).sun_path).cast::<u8>(),
                        encoded.len(),
                    );
                }
                path.sockaddr_len()
            }
        }
    }

    /// Read an address back out of a `sockaddr_storage` the kernel filled.
    ///
    /// `len` is what the kernel reported writing, and it is not optional for
    /// `AF_UNIX`: an unnamed peer and an abstract name both start with a NUL
    /// byte, and only the length tells them apart.
    fn read_from(storage: &libc::sockaddr_storage, len: libc::socklen_t) -> Option<Self> {
        match libc::c_int::from(storage.ss_family) {
            libc::AF_INET => {
                let addr = storage as *const libc::sockaddr_storage as *const libc::sockaddr_in;
                // SAFETY: the family field says this is a `sockaddr_in`.
                unsafe {
                    Some(Self::V4(
                        (*addr).sin_addr.s_addr.to_ne_bytes(),
                        u16::from_be((*addr).sin_port),
                    ))
                }
            }
            libc::AF_INET6 => {
                let addr = storage as *const libc::sockaddr_storage as *const libc::sockaddr_in6;
                // SAFETY: the family field says this is a `sockaddr_in6`.
                unsafe {
                    let octets = (*addr).sin6_addr.s6_addr;
                    let port = u16::from_be((*addr).sin6_port);
                    let scope = (*addr).sin6_scope_id;
                    Some(if scope == 0 {
                        Self::V6(octets, port)
                    } else {
                        Self::V6Scoped(octets, port, scope)
                    })
                }
            }
            libc::AF_UNIX => {
                // Only what the kernel says it wrote, clamped because a
                // reported length may include padding past `sun_path` on some
                // kernels and this is about to index with it.
                let reported = (len as usize)
                    .saturating_sub(SUN_PATH_OFFSET)
                    .min(UNIX_PATH_CAPACITY);
                let addr = storage as *const libc::sockaddr_storage as *const libc::sockaddr_un;
                let mut bytes = [0u8; UNIX_PATH_CAPACITY];
                // SAFETY: the family field says this is a `sockaddr_un`, and
                // `reported` is clamped to the length of its `sun_path`.
                unsafe {
                    core::ptr::copy_nonoverlapping(
                        core::ptr::addr_of!((*addr).sun_path).cast::<u8>(),
                        bytes.as_mut_ptr(),
                        reported,
                    );
                }

                let len = if reported == 0 {
                    // The family and nothing after it: an unbound peer, which
                    // is the ordinary case rather than a failure to decode.
                    0
                } else if bytes[0] == 0 {
                    // A leading NUL is a Linux abstract name, taken exactly as
                    // reported since it has no terminator and may contain NULs.
                    // Nowhere else has abstract sockets, so there the same
                    // bytes are a kernel reporting slack after an unnamed peer,
                    // and reading them as a name would invent one.
                    if cfg!(any(target_os = "linux", target_os = "none")) {
                        reported
                    } else {
                        0
                    }
                } else {
                    // A filesystem path is NUL terminated inside `sun_path`,
                    // and the reported length may or may not count that byte.
                    bytes[..reported]
                        .iter()
                        .position(|byte| *byte == 0)
                        .unwrap_or(reported)
                };

                // Whatever was not kept is not part of the name, and leaving it
                // behind would make two equal addresses compare unequal.
                bytes[len..].fill(0);
                Some(Self::Path(UnixPath {
                    bytes,
                    len: len as u8,
                }))
            }
            // A family this crate does not speak. Reported as absent rather
            // than guessed at.
            _ => None,
        }
    }
}

/// Turn a negative return into an error, the way every one of these calls
/// reports failure.
#[inline]
fn check(value: libc::c_int) -> Result<libc::c_int> {
    if value < 0 {
        Err(crate::reactor::error::last())
    } else {
        Ok(value)
    }
}

/// Protects a new stream descriptor until it is close-on-exec or closed.
pub(crate) struct StreamSetup {
    #[cfg(all(feature = "process", unix, not(target_os = "linux")))]
    _guard: crate::process::CloexecReadGuard,
}

impl StreamSetup {
    pub(crate) fn lock() -> Self {
        Self {
            #[cfg(all(feature = "process", unix, not(target_os = "linux")))]
            _guard: crate::process::CloexecReadGuard::lock(),
        }
    }

    #[cfg(all(feature = "process", unix, not(target_os = "linux")))]
    pub(crate) fn poll(
        waiter: &crate::process::CloexecWaiter,
        handle: &crate::reactor::driver::Handle,
        waker: &core::task::Waker,
    ) -> core::task::Poll<Self> {
        waiter
            .poll(handle, waker)
            .map(|guard| Self { _guard: guard })
    }

    fn finish(self) {}
}

#[cfg(not(any(target_os = "linux", target_os = "none")))]
fn set_stream_flags(fd: Fd) -> Result<Fd> {
    #[cfg(target_os = "windows")]
    {
        check(unsafe { libc::set_nonblocking(fd.raw()) })?;
        Ok(fd)
    }
    #[cfg(not(target_os = "windows"))]
    {
        // SAFETY: `fd` owns the fresh descriptor, including on error.
        unsafe {
            let flags = check(libc::fcntl_get(fd.raw(), libc::F_GETFL))?;
            check(libc::fcntl(
                fd.raw(),
                libc::F_SETFL,
                flags | libc::O_NONBLOCK,
            ))?;
            let flags = check(libc::fcntl_get(fd.raw(), libc::F_GETFD))?;
            check(libc::fcntl(
                fd.raw(),
                libc::F_SETFD,
                flags | libc::FD_CLOEXEC,
            ))?;
        }
        // Linux uses MSG_NOSIGNAL when sending; other targets set this option.
        let _ = set_flag(fd.raw(), libc::SOL_SOCKET, libc::SO_NOSIGPIPE, true);
        Ok(fd)
    }
}

/// Create a non-blocking stream socket for `addr`'s family.
///
/// Linux sets non-blocking and close-on-exec atomically. Other targets set
/// both before returning the socket and coordinate creation with process spawning.
///
/// Named for the family it is given rather than for TCP, because nothing in it
/// is TCP-specific: `AF_UNIX` wants the same `SOCK_STREAM`, the same
/// non-blocking setup, and `SO_NOSIGPIPE` for the same reason, since
/// writing to a Unix socket whose peer has gone raises `SIGPIPE` exactly as a
/// TCP one does.
fn stream_socket(addr: &Addr, setup: StreamSetup) -> Result<Fd> {
    // Linux sets both flags in `socket`. Elsewhere, `setup` protects the
    // descriptor until both flag-setting calls have succeeded.
    #[cfg(any(target_os = "linux", target_os = "none"))]
    let raw = check(unsafe {
        libc::socket(
            addr.family(),
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            0,
        )
    })?;
    #[cfg(not(any(target_os = "linux", target_os = "none")))]
    let raw = check(unsafe { libc::socket(addr.family(), libc::SOCK_STREAM, 0) })?;

    // SAFETY: `raw` is a fresh descriptor owned exclusively here.
    let fd = unsafe { Fd::from_raw(raw) };
    #[cfg(not(any(target_os = "linux", target_os = "none")))]
    let fd = set_stream_flags(fd)?;
    setup.finish();
    Ok(fd)
}

/// Create a UDP descriptor without exposing a blocking socket.
fn datagram_socket(addr: &Addr) -> Result<Fd> {
    let protocol = if addr.family() == libc::AF_UNIX {
        0
    } else {
        libc::IPPROTO_UDP
    };

    #[cfg(any(target_os = "linux", target_os = "none"))]
    let fd = {
        let raw = check(unsafe {
            libc::socket(
                addr.family(),
                libc::SOCK_DGRAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                protocol,
            )
        })?;
        // SAFETY: this is a fresh descriptor owned exclusively here.
        unsafe { Fd::from_raw(raw) }
    };

    #[cfg(not(any(target_os = "linux", target_os = "none")))]
    let fd = {
        #[cfg(all(feature = "process", unix))]
        let _cloexec_guard = crate::process::CloexecReadGuard::lock();

        let raw = check(unsafe { libc::socket(addr.family(), libc::SOCK_DGRAM, protocol) })?;
        // Take ownership before setting flags so every failure closes it.
        // SAFETY: this is a fresh descriptor owned exclusively here.
        let fd = unsafe { Fd::from_raw(raw) };
        set_stream_flags(fd)?
    };

    // An explicit IPv6 socket stays IPv6. Callers that need both families
    // own one socket for each rather than depending on platform defaults.
    if addr.family() == libc::AF_INET6 {
        set_flag(fd.raw(), libc::IPPROTO_IPV6, libc::IPV6_V6ONLY, true)?;
    }
    Ok(fd)
}

/// Set a boolean socket option.
fn set_flag(fd: i32, level: libc::c_int, name: libc::c_int, on: bool) -> Result<()> {
    let value: libc::c_int = i32::from(on);
    // SAFETY: every option used here takes an int.
    check(unsafe {
        libc::setsockopt(
            fd,
            level,
            name,
            core::ptr::addr_of!(value).cast(),
            mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    })?;
    Ok(())
}

/// Set an integer socket option, used for send and receive buffer sizes.
fn set_socket_int(fd: i32, name: libc::c_int, value: usize) -> Result<()> {
    let value = libc::c_int::try_from(value).map_err(|_| Errno(libc::EINVAL))?;
    // SAFETY: SO_RCVBUF and SO_SNDBUF take an int, which is what is passed.
    check(unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            name,
            core::ptr::addr_of!(value).cast(),
            mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    })?;
    Ok(())
}

/// Ask the kernel for one of a socket's own addresses.
fn addr_of(fd: i32, peer: bool) -> Result<Addr> {
    // SAFETY: an all-zero `sockaddr_storage` is valid; the kernel fills it.
    let mut storage: libc::sockaddr_storage = unsafe { mem::zeroed() };
    let mut len = mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
    let call = if peer {
        libc::getpeername
    } else {
        libc::getsockname
    };
    // SAFETY: `storage` and `len` are live locals of the right types.
    check(unsafe {
        call(
            fd,
            core::ptr::addr_of_mut!(storage).cast(),
            core::ptr::addr_of_mut!(len),
        )
    })?;
    Addr::read_from(&storage, len).ok_or(Errno(libc::EAFNOSUPPORT))
}

/// A connected stream socket: TCP, or Unix-domain.
///
/// Still named for TCP because that is what almost every one of these is, and
/// because renaming it would churn every caller in the fleet for a type whose
/// only family-dependent method is [`set_nodelay`](Self::set_nodelay).
#[derive(Debug)]
pub struct TcpSocket(Fd);

impl TcpSocket {
    /// Start connecting to `addr`.
    ///
    /// The socket is non-blocking, so this returns as soon as the handshake is
    /// under way rather than when it completes: `connect` reports `EINPROGRESS`
    /// and the socket becomes *writable* once it finishes. The caller waits for
    /// that edge and then checks [`Self::connect_error`].
    ///
    /// A Unix-domain connect does not go in flight at all: it succeeds
    /// outright, or fails immediately with `ENOENT` for a path with no socket
    /// file or `ECONNREFUSED` for one with nothing listening. Both fall out of
    /// the same code; a caller written to TCP's shape should not read an
    /// instant answer as a bug.
    pub fn connect(addr: Addr) -> Result<Self> {
        Self::connect_with_setup(addr, StreamSetup::lock())
    }

    pub(crate) fn connect_with_setup(addr: Addr, setup: StreamSetup) -> Result<Self> {
        let fd = stream_socket(&addr, setup)?;
        let socket = Self(fd);
        // Set TCP_NODELAY before starting a non-blocking connect (Winsock can
        // reject TCP_NODELAY with WSAEINVAL while a connect is still in flight).
        if addr.family() != libc::AF_UNIX {
            socket.set_nodelay(true)?;
        }
        // SAFETY: zeroed storage, then written by `write_to` for this family.
        let mut storage: libc::sockaddr_storage = unsafe { mem::zeroed() };
        let len = addr.write_to(&mut storage);

        // SAFETY: `storage` holds a valid address of `len` bytes.
        let result =
            unsafe { libc::connect(socket.raw(), core::ptr::addr_of!(storage).cast(), len) };
        if result < 0 {
            let error = crate::reactor::error::last();
            // Expected: the handshake is in flight.
            if error.0 != libc::EINPROGRESS
                && !(cfg!(target_os = "windows") && error.would_block())
            {
                return Err(error);
            }
        }
        Ok(socket)
    }

    /// Whether an in-flight connect has failed, once the socket is writable.
    ///
    /// A failed non-blocking connect does not report through `connect`; it
    /// leaves the reason in `SO_ERROR` and makes the socket writable, which is
    /// indistinguishable from success without this check.
    pub fn connect_error(&self) -> Result<()> {
        let mut value: libc::c_int = 0;
        let mut len = mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: SO_ERROR writes an int, and that is what is passed.
        check(unsafe {
            libc::getsockopt(
                self.raw(),
                libc::SOL_SOCKET,
                libc::SO_ERROR,
                core::ptr::addr_of_mut!(value).cast(),
                core::ptr::addr_of_mut!(len),
            )
        })?;
        if value == 0 {
            Ok(())
        } else {
            #[cfg(target_os = "windows")]
            let value = libc::wsa_err_to_errno(value);
            Err(Errno(value))
        }
    }

    /// Adopt an existing descriptor, which must already be non-blocking.
    ///
    /// # Safety
    ///
    /// `fd` must be an open, non-blocking, connected TCP socket that nothing
    /// else will close.
    pub unsafe fn from_raw(fd: i32) -> Self {
        // SAFETY: the caller guarantees the descriptor is open and uniquely owned.
        Self(unsafe { Fd::from_raw(fd) })
    }

    /// The descriptor, for registering with the poller.
    #[inline]
    pub fn raw(&self) -> i32 {
        self.0.raw()
    }

    /// Turn Nagle's algorithm off.
    ///
    /// A framed protocol and Nagle interact badly: a small frame written on its
    /// own waits for an acknowledgement that is itself waiting for more data.
    ///
    /// TCP only. On a Unix-domain socket this fails `ENOPROTOOPT`, which is the
    /// honest answer: there is no Nagle to turn off.
    pub fn set_nodelay(&self, on: bool) -> Result<()> {
        set_flag(self.raw(), libc::IPPROTO_TCP, libc::TCP_NODELAY, on)
    }

    /// This socket's own address.
    pub fn local_addr(&self) -> Result<Addr> {
        addr_of(self.raw(), false)
    }

    /// The address of the peer.
    pub fn peer_addr(&self) -> Result<Addr> {
        addr_of(self.raw(), true)
    }

    /// How many bytes are waiting to be read, if the kernel will say.
    ///
    /// `None` means it would not, and the caller should assume there may be
    /// more rather than fewer. That bias is the whole safety property here: a
    /// wrong "nothing left" loses a wakeup and hangs a connection, while a
    /// wrong "something left" costs one `recv` that returns `EWOULDBLOCK`,
    /// which is exactly what this call exists to avoid and no worse than not
    /// having made it.
    ///
    /// `FIONREAD` is on both targets and is measurably cheaper than the `recv`
    /// it replaces, 123ns against 176ns on this machine.
    pub fn pending(&self) -> Option<usize> {
        let mut waiting: libc::c_int = 0;
        // SAFETY: FIONREAD writes one `c_int`, which is what is passed.
        let result =
            unsafe { libc::ioctl(self.raw(), libc::FIONREAD, core::ptr::addr_of_mut!(waiting)) };
        if result < 0 || waiting < 0 {
            None
        } else {
            Some(waiting as usize)
        }
    }

    /// The configured send buffer size, as the kernel reports it.
    ///
    /// Read once when a stream is registered and then kept. Asking per write
    /// would cost exactly the syscall this is meant to save, and the answer
    /// does not change underneath a connection.
    ///
    /// The write side has no equivalent of [`Self::pending`] to lean on:
    /// `FIONWRITE` is a TCP facility and returns nothing for a Unix socket,
    /// which is measured, not assumed. The capacity alone is still enough for
    /// the case that matters, because a write of at least this many bytes that
    /// the kernel took whole has necessarily filled the buffer.
    pub fn send_buffer(&self) -> Option<usize> {
        let mut size: libc::c_int = 0;
        let mut len = core::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: `size` and `len` are live, and `len` describes `size`.
        let result = unsafe {
            libc::getsockopt(
                self.raw(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                core::ptr::addr_of_mut!(size).cast(),
                core::ptr::addr_of_mut!(len),
            )
        };
        if result < 0 || size < 0 {
            None
        } else {
            Some(size as usize)
        }
    }

    /// Receive into `buffer`, which need not be initialised.
    ///
    /// This is the call `std::io::Read` cannot express. It takes a pointer and
    /// a length rather than an initialised slice, so a growable buffer is
    /// filled without first writing zeros the kernel immediately overwrites.
    ///
    /// # Safety
    ///
    /// `pointer` must be valid for writes of `len` bytes.
    pub unsafe fn recv(&self, pointer: *mut u8, len: usize) -> Result<usize> {
        #[cfg(feature = "syscall-counters")]
        crate::reactor::counters::RECV.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        // SAFETY: the caller guarantees a writable buffer of `len` bytes, and
        // this socket owns a live descriptor.
        let read = unsafe { libc::recv(self.raw(), pointer.cast(), len, 0) };
        if read < 0 {
            let error = crate::reactor::error::last();
            #[cfg(feature = "syscall-counters")]
            if error.would_block() {
                crate::reactor::counters::RECV_WOULD_BLOCK
                    .fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            }
            Err(error)
        } else {
            Ok(read as usize)
        }
    }

    /// Send two buffers as one segment, without joining them.
    ///
    /// A frame is a short header and a payload the caller already owns.
    /// Concatenating them to get one `send` copies the payload for the sake of
    /// at most fourteen leading bytes; this hands the kernel both addresses.
    pub fn send_vectored(&self, first: &[u8], second: &[u8]) -> Result<usize> {
        #[cfg(feature = "syscall-counters")]
        crate::reactor::counters::SEND.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        let iovecs = [
            libc::iovec {
                iov_base: first.as_ptr() as *mut libc::c_void,
                iov_len: first.len(),
            },
            libc::iovec {
                iov_base: second.as_ptr() as *mut libc::c_void,
                iov_len: second.len(),
            },
        ];

        // An empty leading slice would have the kernel walk a zero length
        // entry for nothing; skipping it is one fewer iovec to process on the
        // common path where the header is already out.
        let (start, count) = if first.is_empty() { (1, 1) } else { (0, 2) };

        // SAFETY: `msghdr` is a plain C struct; zero is a valid starting value
        // and every field used is set below. The pointer offset is in bounds:
        // `start` is 0 or 1 and `iovecs` has two entries.
        let mut message: libc::msghdr = unsafe { mem::zeroed() };
        message.msg_iov = unsafe { iovecs.as_ptr().add(start) as *mut libc::iovec };
        message.msg_iovlen = count as _;

        // MSG_NOSIGNAL is how Linux asks for EPIPE instead of SIGPIPE. The
        // BSDs have no such flag and use SO_NOSIGPIPE, set when the socket was
        // created.
        #[cfg(any(target_os = "linux", target_os = "none"))]
        let flags = libc::MSG_NOSIGNAL;
        #[cfg(not(any(target_os = "linux", target_os = "none")))]
        let flags = 0;

        // SAFETY: `message` points at `iovecs`, a live local, and describes
        // `count` entries starting at `start`, all within it.
        let sent = unsafe { libc::sendmsg(self.raw(), core::ptr::addr_of!(message), flags) };
        if sent < 0 {
            let error = crate::reactor::error::last();
            #[cfg(feature = "syscall-counters")]
            if error.would_block() {
                crate::reactor::counters::SEND_WOULD_BLOCK
                    .fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            }
            Err(error)
        } else {
            Ok(sent as usize)
        }
    }
}

/// The result of consuming one UDP datagram.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Datagram {
    /// Bytes copied into the supplied buffer.
    ///
    /// This can be zero for an empty datagram or an empty receive buffer.
    /// Zero does not indicate end of stream.
    pub len: usize,
    /// The sender's address, including an IPv6 scope ID when present.
    pub source: Addr,
    /// Whether the buffer was too small for the datagram.
    ///
    /// The kernel discards the remainder of that datagram. The next receive
    /// starts with the next datagram. The original length is not reported
    /// because platforms differ in whether they make it available.
    pub truncated: bool,
}

/// A non-blocking datagram socket.
#[derive(Debug)]
pub struct UdpSocket {
    fd: Fd,
    family: Option<libc::c_int>,
}

impl UdpSocket {
    /// Bind a datagram socket to `addr`.
    pub fn bind(addr: Addr) -> Result<Self> {
        Self::bind_with_reuse(addr, false)
    }

    /// Bind with `SO_REUSEADDR` enabled for IP addresses before they are
    /// claimed.
    pub fn bind_reuse_addr(addr: Addr) -> Result<Self> {
        Self::bind_with_reuse(addr, true)
    }

    /// Bind with an explicit reuse-address setting.
    pub fn bind_with_reuse(addr: Addr, reuse_addr: bool) -> Result<Self> {
        let fd = datagram_socket(&addr)?;
        if reuse_addr && addr.family() != libc::AF_UNIX {
            set_flag(fd.raw(), libc::SOL_SOCKET, libc::SO_REUSEADDR, true)?;
        }

        // SAFETY: zeroed storage, then written by `write_to` for this family.
        let mut storage: libc::sockaddr_storage = unsafe { mem::zeroed() };
        let len = addr.write_to(&mut storage);
        // SAFETY: `storage` holds a valid address of `len` bytes.
        check(unsafe { libc::bind(fd.raw(), core::ptr::addr_of!(storage).cast(), len) })?;
        Ok(Self {
            fd,
            family: Some(addr.family()),
        })
    }

    /// Adopt an existing non-blocking datagram descriptor.
    ///
    /// # Safety
    ///
    /// `fd` must be an open, non-blocking datagram socket that nothing else
    /// will close.
    pub unsafe fn from_raw(fd: i32) -> Self {
        // SAFETY: the caller guarantees the descriptor is open and uniquely owned.
        Self {
            fd: unsafe { Fd::from_raw(fd) },
            family: addr_of(fd, false).ok().map(|addr| addr.family()),
        }
    }

    /// The descriptor, for registering with the poller.
    #[inline]
    pub fn raw(&self) -> i32 {
        self.fd.raw()
    }

    /// This socket's own address.
    pub fn local_addr(&self) -> Result<Addr> {
        addr_of(self.raw(), false)
    }

    /// The configured peer, or `ENOTCONN` for an unconnected socket.
    pub fn peer_addr(&self) -> Result<Addr> {
        addr_of(self.raw(), true)
    }

    /// Select a peer and let the kernel filter incoming datagrams by it.
    ///
    /// UDP has no handshake. A platform that returns `EINPROGRESS` requires
    /// writable readiness and [`Self::connect_error`] before use.
    pub fn connect(&self, addr: Addr) -> Result<()> {
        if self.family.is_some_and(|family| addr.family() != family) {
            return Err(Errno(libc::EAFNOSUPPORT));
        }
        // SAFETY: zeroed storage is filled for the selected address family.
        let mut storage: libc::sockaddr_storage = unsafe { mem::zeroed() };
        let len = addr.write_to(&mut storage);
        // SAFETY: storage holds a valid address of len bytes.
        check(unsafe { libc::connect(self.raw(), core::ptr::addr_of!(storage).cast(), len) })?;
        Ok(())
    }

    /// Check the result of an in-flight connect.
    pub fn connect_error(&self) -> Result<()> {
        let mut value: libc::c_int = 0;
        let mut len = mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: SO_ERROR writes one int into the live value.
        check(unsafe {
            libc::getsockopt(
                self.raw(),
                libc::SOL_SOCKET,
                libc::SO_ERROR,
                core::ptr::addr_of_mut!(value).cast(),
                core::ptr::addr_of_mut!(len),
            )
        })?;
        if value == 0 {
            Ok(())
        } else {
            #[cfg(target_os = "windows")]
            let value = libc::wsa_err_to_errno(value);
            Err(Errno(value))
        }
    }

    /// Set the kernel receive-buffer capacity in bytes.
    pub fn set_recv_buffer(&self, size: usize) -> Result<()> {
        set_socket_int(self.raw(), libc::SO_RCVBUF, size)
    }

    /// Set the kernel send-buffer capacity in bytes.
    pub fn set_send_buffer(&self, size: usize) -> Result<()> {
        set_socket_int(self.raw(), libc::SO_SNDBUF, size)
    }

    /// Receive one datagram, returning its copied length and source.
    ///
    /// Use [`Self::recv_datagram`] when truncation metadata is needed.
    ///
    /// # Safety
    ///
    /// `pointer` must be valid for writes of `len` bytes.
    pub unsafe fn recv_from(&self, pointer: *mut u8, len: usize) -> Result<(usize, Addr)> {
        // SAFETY: the caller guarantees the same buffer requirements.
        unsafe { self.recv_datagram(pointer, len) }.map(|packet| (packet.len, packet.source))
    }

    /// Receive exactly one datagram into potentially uninitialised memory.
    ///
    /// Empty datagrams and empty receive buffers are valid. `MSG_TRUNC`
    /// reports discarded bytes without consuming any following datagram.
    ///
    /// # Safety
    ///
    /// `pointer` must be valid for writes of `len` bytes.
    pub unsafe fn recv_datagram(&self, pointer: *mut u8, len: usize) -> Result<Datagram> {
        // SAFETY: zeroed storage is valid for the kernel to fill.
        let mut storage: libc::sockaddr_storage = unsafe { mem::zeroed() };
        let mut iovec = libc::iovec {
            iov_base: pointer.cast(),
            iov_len: len,
        };
        // SAFETY: zeroed msghdr starts with no ancillary buffers or flags.
        let mut message: libc::msghdr = unsafe { mem::zeroed() };
        message.msg_name = core::ptr::addr_of_mut!(storage).cast();
        message.msg_namelen = mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
        message.msg_iov = core::ptr::addr_of_mut!(iovec);
        message.msg_iovlen = 1;

        #[cfg(feature = "syscall-counters")]
        crate::reactor::counters::RECV.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        // Do not pass MSG_TRUNC as an input flag: Linux would then return the
        // original length instead of the number of initialised bytes.
        // SAFETY: the caller guarantees the receive buffer; the message and
        // address storage remain live throughout the syscall.
        let received = unsafe { libc::recvmsg(self.raw(), core::ptr::addr_of_mut!(message), 0) };
        if received < 0 {
            let error = crate::reactor::error::last();
            #[cfg(feature = "syscall-counters")]
            if error.would_block() {
                crate::reactor::counters::RECV_WOULD_BLOCK
                    .fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            }
            return Err(error);
        }
        let source =
            Addr::read_from(&storage, message.msg_namelen).ok_or(Errno(libc::EAFNOSUPPORT))?;
        Ok(Datagram {
            len: (received as usize).min(len),
            source,
            truncated: message.msg_flags & libc::MSG_TRUNC != 0 || received as usize > len,
        })
    }

    /// Send one complete datagram to an explicit destination.
    pub fn send_to(&self, buffer: &[u8], destination: Addr) -> Result<usize> {
        self.send_datagram(buffer, Some(destination))
    }

    /// Send one complete datagram to the configured peer.
    pub fn send(&self, buffer: &[u8]) -> Result<usize> {
        self.send_datagram(buffer, None)
    }

    fn send_datagram(&self, buffer: &[u8], destination: Option<Addr>) -> Result<usize> {
        // SAFETY: zeroed storage is filled before its address is used.
        let mut storage: libc::sockaddr_storage = unsafe { mem::zeroed() };
        let (address, len) = if let Some(destination) = destination {
            if self
                .family
                .is_some_and(|family| destination.family() != family)
            {
                return Err(Errno(libc::EAFNOSUPPORT));
            }
            let len = destination.write_to(&mut storage);
            (core::ptr::addr_of!(storage).cast::<libc::sockaddr>(), len)
        } else {
            (core::ptr::null(), 0)
        };
        #[cfg(any(target_os = "linux", target_os = "none"))]
        let flags = libc::MSG_NOSIGNAL;
        #[cfg(not(any(target_os = "linux", target_os = "none")))]
        let flags = 0;

        #[cfg(feature = "syscall-counters")]
        crate::reactor::counters::SEND.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        // SAFETY: buffer and the optional address remain live for the call.
        let sent = unsafe {
            libc::sendto(
                self.raw(),
                buffer.as_ptr().cast(),
                buffer.len(),
                flags,
                address,
                len,
            )
        };
        if sent < 0 {
            let error = crate::reactor::error::last();
            #[cfg(feature = "syscall-counters")]
            if error.would_block() {
                crate::reactor::counters::SEND_WOULD_BLOCK
                    .fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            }
            Err(error)
        } else if sent as usize != buffer.len() {
            // UDP writes are atomic. Never turn a short result into another
            // datagram by retrying a suffix.
            Err(Errno(libc::EMSGSIZE))
        } else {
            Ok(sent as usize)
        }
    }
}

/// A listening stream socket: TCP, or Unix-domain.
#[derive(Debug)]
pub struct TcpListener {
    fd: Fd,
    /// The family bound, kept because `accept` has to behave differently for
    /// `AF_UNIX` and asking the kernel would be a `getsockname` per connection.
    family: libc::c_int,
}

impl TcpListener {
    /// Bind to `addr` and start listening.
    ///
    /// A Unix-domain bind creates the socket file and fails `EADDRINUSE` if one
    /// is already there, including one left behind by a process that died. The
    /// caller unlinks the path first and on clean shutdown; nothing here does
    /// it, because a bind that quietly removes whatever it finds would remove a
    /// live server's socket.
    pub fn bind(addr: Addr, backlog: i32) -> Result<Self> {
        Self::bind_with(addr, backlog, false)
    }

    /// Bind with `SO_REUSEPORT`, so several listeners can share one port.
    ///
    /// This is how one server listens on many reactors: each binds its own
    /// socket to the same address, and the kernel hands every connection to
    /// exactly one of them. An accepted socket is then registered with the
    /// reactor that accepted it and never has to cross a thread. Every socket
    /// on the port must ask for this, the first included.
    ///
    /// Linux balances connections across the sockets. macOS and the BSDs
    /// accept the binds but do not balance, so there it is correct but not
    /// faster. Not meaningful for Unix-domain sockets, and refused for them.
    pub fn bind_shared(addr: Addr, backlog: i32) -> Result<Self> {
        if addr.family() == libc::AF_UNIX {
            return Err(Errno(libc::EINVAL));
        }
        Self::bind_with(addr, backlog, true)
    }

    fn bind_with(addr: Addr, backlog: i32, reuse_port: bool) -> Result<Self> {
        let family = addr.family();
        let fd = stream_socket(&addr, StreamSetup::lock())?;
        // Without this, a restart fails to bind while the previous socket's
        // connections drain through TIME_WAIT. There is no TIME_WAIT on a Unix
        // socket and no option to ask about, so it is not asked for.
        if family != libc::AF_UNIX {
            #[cfg(target_os = "windows")]
            if reuse_port {
                set_flag(fd.raw(), libc::SOL_SOCKET, libc::SO_REUSEADDR, true)?;
            } else {
                set_flag(fd.raw(), libc::SOL_SOCKET, libc::SO_EXCLUSIVEADDRUSE, true)?;
            }
            #[cfg(not(target_os = "windows"))]
            {
                set_flag(fd.raw(), libc::SOL_SOCKET, libc::SO_REUSEADDR, true)?;
                if reuse_port {
                    set_flag(fd.raw(), libc::SOL_SOCKET, libc::SO_REUSEPORT, true)?;
                }
            }
        }

        // SAFETY: zeroed storage, then written by `write_to`.
        let mut storage: libc::sockaddr_storage = unsafe { mem::zeroed() };
        let len = addr.write_to(&mut storage);
        // SAFETY: `storage` holds a valid address of `len` bytes.
        check(unsafe { libc::bind(fd.raw(), core::ptr::addr_of!(storage).cast(), len) })?;
        check(unsafe { libc::listen(fd.raw(), backlog) })?;

        Ok(Self { fd, family })
    }

    /// The descriptor, for registering with the poller.
    #[inline]
    pub fn raw(&self) -> i32 {
        self.fd.raw()
    }

    /// The address this listener is bound to.
    ///
    /// Worth asking for even when the bind address was chosen by the caller: a
    /// port of zero means "any", and this is how to learn which one arrived.
    pub fn local_addr(&self) -> Result<Addr> {
        addr_of(self.raw(), false)
    }

    /// Accept one connection.
    ///
    /// The accepted socket is non-blocking, like everything else here.
    pub fn accept(&self) -> Result<(TcpSocket, Addr)> {
        self.accept_with_setup(StreamSetup::lock())
    }

    pub(crate) fn accept_with_setup(&self, setup: StreamSetup) -> Result<(TcpSocket, Addr)> {
        // SAFETY: zeroed storage the kernel fills with the peer address.
        let mut storage: libc::sockaddr_storage = unsafe { mem::zeroed() };
        let mut len = mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;

        // Linux sets both flags atomically with `accept4`. Elsewhere, keep
        // coordinated process spawning out until the accepted descriptor is
        // close-on-exec or closed on failure.
        #[cfg(any(target_os = "linux", target_os = "none"))]
        let raw = check(unsafe {
            libc::accept4(
                self.raw(),
                core::ptr::addr_of_mut!(storage).cast(),
                core::ptr::addr_of_mut!(len),
                libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            )
        })?;

        #[cfg(not(any(target_os = "linux", target_os = "none")))]
        let raw = check(unsafe {
            libc::accept(
                self.raw(),
                core::ptr::addr_of_mut!(storage).cast(),
                core::ptr::addr_of_mut!(len),
            )
        })?;

        // SAFETY: `raw` is the descriptor just accepted and uniquely owned.
        let fd = unsafe { Fd::from_raw(raw) };
        #[cfg(not(any(target_os = "linux", target_os = "none")))]
        let fd = set_stream_flags(fd)?;
        setup.finish();

        let addr = match Addr::read_from(&storage, len) {
            Some(addr) => addr,
            // A Unix client that never called `bind` has no address, and that
            // is every ordinary Unix client rather than an edge case. Some
            // kernels do not even set the family on the way out, so failing
            // here would fail every accept with an errno about address
            // families, which names nothing that went wrong.
            None if self.family == libc::AF_UNIX => Addr::Path(UnixPath::unnamed()),
            None => return Err(Errno(libc::EAFNOSUPPORT)),
        };
        let socket = TcpSocket(fd);
        // As in `connect`: TCP's option, and fatal on a Unix socket.
        if self.family != libc::AF_UNIX {
            socket.set_nodelay(true)?;
        }
        Ok((socket, addr))
    }
}
