//! Socket helpers shared by the reactor's integration tests.
//!
//! These live in one place rather than in each test module because they are the
//! only `unsafe` the tests need, and duplicating raw `socketpair` plumbing per
//! module is how one copy quietly drifts from the others.

// Test scaffolding that has to call the kernel to make a real socket. The
// crate-wide deny is lifted here for the same reason as in `poller`.
#![allow(unsafe_code, dead_code)]

#[cfg(unix)]
mod imp {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    /// A connected pair of non-blocking Unix sockets.
    pub fn socket_pair() -> (OwnedFd, OwnedFd) {
        let mut fds = [0i32; 2];
        // SAFETY: `fds` is a live array of two ints, which is what socketpair fills.
        let result =
            unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, fds.as_mut_ptr()) };
        assert_eq!(result, 0, "socketpair failed");
        for fd in fds {
            // SAFETY: `fd` is a descriptor socketpair just returned.
            unsafe {
                let flags = libc::fcntl(fd, libc::F_GETFL);
                libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
            }
        }
        // SAFETY: both descriptors are fresh and owned exclusively here.
        unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) }
    }

    /// Write a single byte, to make the other end readable.
    pub fn write_byte(fd: &OwnedFd) {
        let byte = b"x";
        // SAFETY: writing one byte from a live buffer to a valid descriptor.
        let written =
            unsafe { libc::write(fd.as_raw_fd(), byte.as_ptr().cast::<libc::c_void>(), 1) };
        assert_eq!(written, 1, "write failed");
    }

    pub fn drain_nonblocking(fd: &OwnedFd) {
        let mut drain = [0u8; 8];
        unsafe {
            libc::read(fd.as_raw_fd(), drain.as_mut_ptr().cast::<libc::c_void>(), 8);
        }
    }
}

#[cfg(windows)]
mod imp {
    use std::io::Write as _;
    use std::net::{TcpListener, TcpStream};
    use std::os::windows::io::AsRawSocket;

    pub struct TestSocket(TcpStream);

    impl TestSocket {
        pub fn as_raw_fd(&self) -> i32 {
            self.0.as_raw_socket() as i32
        }
    }

    pub fn socket_pair() -> (TestSocket, TestSocket) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local_addr");
        let a = TcpStream::connect(addr).expect("connect loopback");
        let (b, _) = listener.accept().expect("accept loopback");
        a.set_nonblocking(true).expect("nonblocking a");
        b.set_nonblocking(true).expect("nonblocking b");
        (TestSocket(a), TestSocket(b))
    }

    pub fn write_byte(fd: &TestSocket) {
        let mut s = &fd.0;
        let written = s.write(b"x").expect("write");
        assert_eq!(written, 1, "write failed");
    }

    pub fn drain_nonblocking(fd: &TestSocket) {
        use std::io::Read as _;
        let mut drain = [0u8; 8];
        let mut s = &fd.0;
        let _ = s.read(&mut drain);
    }
}

pub use imp::{drain_nonblocking, socket_pair, write_byte};
