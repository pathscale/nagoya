//! The readiness poller: kqueue on the BSDs, epoll on Linux.
//!
//! # What this is
//!
//! One object that answers a single question: which of these file descriptors
//! can be read or written right now, and wake me when that changes. It knows
//! nothing about WebSockets, futures or tasks.
//!
//! # Why the two platforms share one type rather than one trait
//!
//! The interfaces differ in shape (kqueue takes a batch of changes and returns
//! a batch of events, epoll takes one change per call) but the *use* is
//! identical, and a trait here would buy an abstraction with exactly one
//! implementation live per target. The `cfg` is at the bottom, in the two
//! private modules, and the surface above it is identical on both.
//!
//! # Edge triggered
//!
//! Both backends are set up edge triggered, which is what a future-driven
//! reactor wants: a level triggered readiness would re-fire continuously for a
//! descriptor nobody is currently reading, and the loop would spin. Edge
//! triggering means a wakeup arrives when readiness *changes*, so the
//! obligation on the caller is to read or write until `EWOULDBLOCK` before
//! waiting again. Every I/O path in this crate does that.

// Calling the kernel is this module's entire purpose, so the crate-wide `deny`
// is lifted here and nowhere else. Every block below names the invariant it is
// relying on.
#![allow(unsafe_code)]

use alloc::vec::Vec;

use super::error::Result;

/// What a caller is waiting for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Interest {
    /// Wake when the descriptor becomes readable.
    pub readable: bool,
    /// Wake when the descriptor becomes writable.
    pub writable: bool,
}

impl Interest {
    /// Readable only.
    pub const READABLE: Self = Self {
        readable: true,
        writable: false,
    };
    /// Writable only.
    pub const WRITABLE: Self = Self {
        readable: false,
        writable: true,
    };
    /// Both directions.
    pub const BOTH: Self = Self {
        readable: true,
        writable: true,
    };
}

/// A readiness notification for one descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Event {
    /// The token registered alongside the descriptor.
    pub token: u64,
    /// The descriptor may be readable. Treat as a hint: read until it blocks.
    pub readable: bool,
    /// The descriptor may be writable. Treat as a hint: write until it blocks.
    pub writable: bool,
    /// The peer hung up, or the descriptor failed.
    ///
    /// Reported beside `readable` rather than folded into it, because the two
    /// have different lifetimes. Readability is consumed by a read; a hang-up
    /// is permanent. Both pollers can deliver a hang-up on the *same* edge as
    /// the last of the data, so a reader that takes a short read and consumes
    /// the readable bit swallows the hang-up with it, then parks for an edge
    /// that has already happened: a task that never finishes and a connection
    /// that is never closed.
    pub hangup: bool,
}

/// A readiness poller over a set of file descriptors.
#[derive(Debug)]
pub struct Poller(sys::Poller);

impl Poller {
    /// Create a poller.
    pub fn new() -> Result<Self> {
        sys::Poller::new().map(Self)
    }

    /// Start watching `fd`, reporting `token` on every event for it.
    ///
    /// # Safety of the token
    ///
    /// The token is an opaque `u64` chosen by the caller, not a pointer. A
    /// stale event for a closed descriptor therefore resolves to a token that
    /// is simply absent from the caller's table, rather than to a dangling
    /// reference.
    pub fn add(&self, fd: i32, token: u64, interest: Interest) -> Result<()> {
        self.0.add(fd, token, interest)
    }

    /// Change what `fd` is being watched for.
    pub fn modify(&self, fd: i32, token: u64, interest: Interest) -> Result<()> {
        self.0.modify(fd, token, interest)
    }

    /// Stop watching `fd`.
    ///
    /// Closing a descriptor also removes it from the kernel's set, so this is
    /// only needed when the descriptor outlives its registration.
    pub fn remove(&self, fd: i32) -> Result<()> {
        self.0.remove(fd)
    }

    /// Wait for readiness, appending events to `out`.
    ///
    /// `timeout_ns` of `None` blocks indefinitely. A return of zero events is
    /// normal: it means the timeout expired, or the wait was interrupted by a
    /// signal, or the poller was woken by [`Self::wake`].
    pub fn wait(&self, out: &mut Vec<Event>, timeout_ns: Option<u64>) -> Result<()> {
        #[cfg(feature = "syscall-counters")]
        crate::reactor::counters::WAIT.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        self.0.wait(out, timeout_ns)
    }

    /// Wake a thread blocked in [`Self::wait`].
    ///
    /// This is what lets a newly registered timer or a freshly spawned
    /// connection interrupt a wait that was about to sleep for a long time.
    /// Safe to call from any thread.
    pub fn wake(&self) -> Result<()> {
        self.0.wake()
    }

    #[inline]
    pub(crate) fn rearm_readable(&self, _fd: i32) {
        #[cfg(target_os = "windows")]
        self.0.rearm(_fd, true, false);
    }

    #[inline]
    pub(crate) fn rearm_writable(&self, _fd: i32) {
        #[cfg(target_os = "windows")]
        self.0.rearm(_fd, false, true);
    }
}

// --- eko ------------------------------------------------------------------

#[cfg(target_os = "none")]
mod sys {
    use alloc::vec::Vec;

    use super::super::error::{Errno, Result};
    use super::{Event, Interest};
    use eko::epoll::{EPOLLERR, EPOLLHUP, EPOLLIN, EPOLLOUT, EPOLLRDHUP};
    use eko::reactive::{ReactiveRing, UkReactiveEvent};

    pub(super) struct Poller {
        ring: ReactiveRing,
    }

    impl core::fmt::Debug for Poller {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            f.debug_struct("Poller")
                .field("capacity", &self.ring.capacity())
                .finish()
        }
    }

    impl Poller {
        pub(super) fn new() -> Result<Self> {
            let ring = ReactiveRing::create(0).map_err(|e| Errno(e.0))?;
            Ok(Self { ring })
        }

        fn mask(interest: Interest) -> u32 {
            let mut mask = 0u32;
            if interest.readable {
                mask |= EPOLLIN | EPOLLRDHUP;
            }
            if interest.writable {
                mask |= EPOLLOUT;
            }
            mask
        }

        pub(super) fn add(&self, fd: i32, token: u64, interest: Interest) -> Result<()> {
            self.ring
                .add(fd, token, Self::mask(interest))
                .map_err(|e| Errno(e.0))
        }

        pub(super) fn modify(&self, fd: i32, token: u64, interest: Interest) -> Result<()> {
            self.ring
                .modify(fd, token, Self::mask(interest))
                .map_err(|e| Errno(e.0))
        }

        pub(super) fn remove(&self, fd: i32) -> Result<()> {
            self.ring.remove(fd).map_err(|e| Errno(e.0))
        }

        pub(super) fn wait(&self, out: &mut Vec<Event>, timeout_ns: Option<u64>) -> Result<()> {
            const CAPACITY: usize = 256;
            let mut events = [UkReactiveEvent::default(); CAPACITY];

            let (count, _user_wake, _overflow) = match self.ring.wait_timeout_ns(&mut events, timeout_ns) {
                Ok(res) => res,
                Err(error) => {
                    let errno = Errno(error.0);
                    if errno.interrupted() {
                        return Ok(());
                    }
                    return Err(errno);
                }
            };

            for event in &events[..count] {
                let flags = event.flags;
                let failed = (flags & (EPOLLHUP | EPOLLERR)) != 0;
                out.push(Event {
                    token: event.token,
                    readable: failed || (flags & EPOLLIN) != 0,
                    writable: failed || (flags & EPOLLOUT) != 0,
                    hangup: failed || (flags & EPOLLRDHUP) != 0,
                });
            }

            Ok(())
        }

        pub(super) fn wake(&self) -> Result<()> {
            self.ring.wake().map_err(|e| Errno(e.0))
        }
    }
}

#[cfg(not(any(target_os = "none", target_os = "windows")))]
mod sys {
    use alloc::vec::Vec;

    use super::super::error::{Errno, Result};
    use super::{Event, Interest};
    use eko::epoll::{
        EPOLLERR, EPOLLET, EPOLLHUP, EPOLLIN, EPOLLOUT, EPOLLRDHUP, Epoll, EpollEvent, WakerFd,
    };

    const WAKE_TOKEN: u64 = u64::MAX;

    #[derive(Debug)]
    pub(super) struct Poller {
        epoll: Epoll,
        wake: WakerFd,
    }

    impl Poller {
        pub(super) fn new() -> Result<Self> {
            let epoll = Epoll::new().map_err(|e| Errno(e.0))?;
            let wake = WakerFd::new().map_err(|e| Errno(e.0))?;
            epoll
                .add(wake.as_raw_fd(), WAKE_TOKEN, EPOLLIN)
                .map_err(|e| Errno(e.0))?;
            Ok(Self { epoll, wake })
        }

        fn mask(interest: Interest) -> u32 {
            let mut mask = EPOLLET;
            if interest.readable {
                mask |= EPOLLIN | EPOLLRDHUP;
            }
            if interest.writable {
                mask |= EPOLLOUT;
            }
            mask
        }

        pub(super) fn add(&self, fd: i32, token: u64, interest: Interest) -> Result<()> {
            self.epoll
                .add(fd, token, Self::mask(interest))
                .map_err(|e| Errno(e.0))
        }

        pub(super) fn modify(&self, fd: i32, token: u64, interest: Interest) -> Result<()> {
            self.epoll
                .modify(fd, token, Self::mask(interest))
                .map_err(|e| Errno(e.0))
        }

        pub(super) fn remove(&self, fd: i32) -> Result<()> {
            self.epoll.delete(fd).map_err(|e| Errno(e.0))
        }

        pub(super) fn wait(&self, out: &mut Vec<Event>, timeout_ns: Option<u64>) -> Result<()> {
            const CAPACITY: usize = 256;
            let mut events = [EpollEvent::default(); CAPACITY];

            let timeout_ms = match timeout_ns {
                None => -1,
                Some(0) => 0,
                Some(ns) => {
                    let ms = ns.div_ceil(1_000_000);
                    ms.min(i32::MAX as u64) as i32
                }
            };

            let count = match self.epoll.wait(&mut events, timeout_ms) {
                Ok(n) => n,
                Err(error) => {
                    let errno = Errno(error.0);
                    if errno.interrupted() {
                        return Ok(());
                    }
                    return Err(errno);
                }
            };

            for event in &events[..count] {
                if event.token == WAKE_TOKEN {
                    let _ = self.wake.drain();
                    continue;
                }
                let flags = event.events;
                let failed = (flags & (EPOLLHUP | EPOLLERR)) != 0;
                out.push(Event {
                    token: event.token,
                    readable: failed || (flags & EPOLLIN) != 0,
                    writable: failed || (flags & EPOLLOUT) != 0,
                    hangup: failed || (flags & EPOLLRDHUP) != 0,
                });
            }
            Ok(())
        }

        pub(super) fn wake(&self) -> Result<()> {
            self.wake.wake().map_err(|e| Errno(e.0))
        }
    }
}

#[cfg(target_os = "windows")]
mod sys {
    use alloc::vec::Vec;
    use core::mem;
    use core::sync::atomic::{AtomicBool, Ordering};

    use eko::libc_lite as libc;
    use eko::libc_lite::win32::{
        INVALID_SOCKET, SOCKET, SOCKET_ERROR, WSAGetLastError, WSAPOLLFD, WSAPoll, bind,
        closesocket, connect, getsockname, ioctlsocket, recv, send, socket,
    };

    use super::super::error::{Errno, Result};
    use super::{Event, Interest};

    #[derive(Debug, Clone, Copy)]
    struct Entry {
        fd: i32,
        token: u64,
        interest: Interest,
        armed_read: bool,
        armed_write: bool,
    }

    #[derive(Debug)]
    struct WakeSocket {
        tx: SOCKET,
        rx: SOCKET,
    }

    impl WakeSocket {
        fn new() -> Result<Self> {
            libc::ensure_winsock();
            let last_wsa = || Errno(libc::wsa_err_to_errno(unsafe { WSAGetLastError() }));

            let rx = unsafe { socket(libc::AF_INET, libc::SOCK_DGRAM, libc::IPPROTO_UDP) };
            if rx == INVALID_SOCKET {
                return Err(last_wsa());
            }
            let tx = unsafe { socket(libc::AF_INET, libc::SOCK_DGRAM, libc::IPPROTO_UDP) };
            if tx == INVALID_SOCKET {
                let err = last_wsa();
                unsafe { closesocket(rx) };
                return Err(err);
            }

            let set_nonblock = |s: SOCKET| -> Result<()> {
                let mut one: u32 = 1;
                if unsafe { ioctlsocket(s, libc::FIONBIO, &mut one) } != 0 {
                    Err(last_wsa())
                } else {
                    Ok(())
                }
            };
            if let Err(err) = set_nonblock(rx).and_then(|()| set_nonblock(tx)) {
                unsafe {
                    closesocket(tx);
                    closesocket(rx);
                }
                return Err(err);
            }

            let mut addr: libc::sockaddr_in = unsafe { mem::zeroed() };
            addr.sin_family = libc::AF_INET as libc::sa_family_t;
            addr.sin_port = 0;
            addr.sin_addr.s_addr = u32::from_ne_bytes([127, 0, 0, 1]);
            let addr_len = mem::size_of::<libc::sockaddr_in>() as i32;
            if unsafe { bind(rx, core::ptr::addr_of!(addr).cast(), addr_len) } != 0 {
                let err = last_wsa();
                unsafe {
                    closesocket(tx);
                    closesocket(rx);
                }
                return Err(err);
            }

            let mut bound: libc::sockaddr_in = unsafe { mem::zeroed() };
            let mut bound_len = addr_len;
            if unsafe { getsockname(rx, core::ptr::addr_of_mut!(bound).cast(), &mut bound_len) } != 0
            {
                let err = last_wsa();
                unsafe {
                    closesocket(tx);
                    closesocket(rx);
                }
                return Err(err);
            }
            if unsafe { connect(tx, core::ptr::addr_of!(bound).cast(), bound_len) } != 0 {
                let err = last_wsa();
                unsafe {
                    closesocket(tx);
                    closesocket(rx);
                }
                return Err(err);
            }

            Ok(Self { tx, rx })
        }

        fn wake(&self) -> Result<()> {
            let byte = [1u8; 1];
            let sent = unsafe { send(self.tx, byte.as_ptr().cast(), 1, 0) };
            if sent == SOCKET_ERROR {
                let wsa = unsafe { WSAGetLastError() };
                let errno = libc::wsa_err_to_errno(wsa);
                if errno != libc::EWOULDBLOCK {
                    return Err(Errno(errno));
                }
            }
            Ok(())
        }

        fn drain(&self) {
            let mut buf = [0u8; 64];
            loop {
                let n = unsafe { recv(self.rx, buf.as_mut_ptr().cast(), buf.len() as i32, 0) };
                if n <= 0 {
                    break;
                }
            }
        }
    }

    impl Drop for WakeSocket {
        fn drop(&mut self) {
            unsafe {
                let _ = closesocket(self.tx);
                let _ = closesocket(self.rx);
            }
        }
    }

    #[derive(Debug)]
    pub(super) struct Poller {
        entries: eko::thread::Mutex<Vec<Entry>>,
        wake: WakeSocket,
        waiting: AtomicBool,
    }

    impl Poller {
        pub(super) fn new() -> Result<Self> {
            Ok(Self {
                entries: eko::thread::Mutex::new(Vec::new()),
                wake: WakeSocket::new()?,
                waiting: AtomicBool::new(false),
            })
        }

        pub(super) fn add(&self, fd: i32, token: u64, interest: Interest) -> Result<()> {
            let mut entries = self.entries.lock();
            if entries.iter().any(|e| e.fd == fd) {
                return Err(Errno(libc::EINVAL));
            }
            entries.push(Entry {
                fd,
                token,
                interest,
                armed_read: interest.readable,
                armed_write: interest.writable,
            });
            drop(entries);
            if self.waiting.load(Ordering::Acquire) {
                let _ = self.wake.wake();
            }
            Ok(())
        }

        pub(super) fn modify(&self, fd: i32, token: u64, interest: Interest) -> Result<()> {
            let mut entries = self.entries.lock();
            let Some(entry) = entries.iter_mut().find(|e| e.fd == fd) else {
                return Err(Errno(libc::EBADF));
            };
            entry.token = token;
            entry.interest = interest;
            entry.armed_read = interest.readable;
            entry.armed_write = interest.writable;
            drop(entries);
            if self.waiting.load(Ordering::Acquire) {
                let _ = self.wake.wake();
            }
            Ok(())
        }

        pub(super) fn remove(&self, fd: i32) -> Result<()> {
            let mut entries = self.entries.lock();
            if let Some(pos) = entries.iter().position(|e| e.fd == fd) {
                entries.swap_remove(pos);
            }
            Ok(())
        }

        pub(super) fn rearm(&self, fd: i32, read: bool, write: bool) {
            let mut changed = false;
            {
                let mut entries = self.entries.lock();
                if let Some(entry) = entries.iter_mut().find(|e| e.fd == fd) {
                    if read && entry.interest.readable && !entry.armed_read {
                        entry.armed_read = true;
                        changed = true;
                    }
                    if write && entry.interest.writable && !entry.armed_write {
                        entry.armed_write = true;
                        changed = true;
                    }
                }
            }
            if changed && self.waiting.load(Ordering::Acquire) {
                let _ = self.wake.wake();
            }
        }

        pub(super) fn wait(&self, out: &mut Vec<Event>, timeout_ns: Option<u64>) -> Result<()> {
            let timeout_ms = match timeout_ns {
                None => -1,
                Some(0) => 0,
                Some(ns) => {
                    let ms = ns.div_ceil(1_000_000);
                    ms.min(i32::MAX as u64) as i32
                }
            };

            let mut wsa_fds: Vec<WSAPOLLFD> = Vec::new();
            let mut tokens: Vec<(i32, u64)> = Vec::new();
            wsa_fds.push(WSAPOLLFD {
                fd: self.wake.rx,
                events: libc::POLLIN,
                revents: 0,
            });
            struct WaitGuard<'a>(&'a AtomicBool);
            impl Drop for WaitGuard<'_> {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }

            self.waiting.store(true, Ordering::SeqCst);
            let _guard = WaitGuard(&self.waiting);

            {
                let entries = self.entries.lock();
                for entry in entries.iter() {
                    let mut mask = 0i16;
                    if entry.armed_read && entry.interest.readable {
                        mask |= libc::POLLIN;
                    }
                    if entry.armed_write && entry.interest.writable {
                        mask |= libc::POLLOUT;
                    }
                    if mask != 0 {
                        wsa_fds.push(WSAPOLLFD {
                            fd: (entry.fd as u32) as SOCKET,
                            events: mask,
                            revents: 0,
                        });
                        tokens.push((entry.fd, entry.token));
                    }
                }
            }

            let rc = unsafe { WSAPoll(wsa_fds.as_mut_ptr(), wsa_fds.len() as u32, timeout_ms) };
            drop(_guard);

            if rc == SOCKET_ERROR {
                let errno = libc::wsa_err_to_errno(unsafe { WSAGetLastError() });
                let err = Errno(errno);
                if err.interrupted() {
                    return Ok(());
                }
                return Err(err);
            }

            if (wsa_fds[0].revents & (libc::POLLIN | libc::POLLERR | libc::POLLHUP)) != 0 {
                self.wake.drain();
            }

            if rc > 0 {
                self.apply_revents(
                    wsa_fds[1..]
                        .iter()
                        .zip(tokens.iter())
                        .map(|(pfd, &(fd, token))| (fd, token, pfd.revents)),
                    out,
                );
            }
            Ok(())
        }

        fn apply_revents<I>(&self, revents: I, out: &mut Vec<Event>)
        where
            I: IntoIterator<Item = (i32, u64, libc::c_short)>,
        {
            let mut entries = self.entries.lock();
            for (fd, token, flags) in revents {
                if flags == 0 {
                    continue;
                }
                let invalid = (flags & libc::POLLNVAL) != 0;
                let failed = invalid || (flags & (libc::POLLHUP | libc::POLLERR)) != 0;
                let readable = failed || (flags & libc::POLLIN) != 0;
                let writable = failed || (flags & libc::POLLOUT) != 0;
                let Some(entry) = entries.iter_mut().find(|e| e.fd == fd && e.token == token) else {
                    continue;
                };
                {
                    if readable {
                        entry.armed_read = false;
                    }
                    if writable {
                        entry.armed_write = false;
                    }
                    if invalid {
                        entry.interest = Interest {
                            readable: false,
                            writable: false,
                        };
                    }
                }
                out.push(Event {
                    token,
                    readable,
                    writable,
                    hangup: failed,
                });
            }
        }

        #[cfg(test)]
        pub(super) fn inject_pollnval_for_test(&self, fd: i32, token: u64, out: &mut Vec<Event>) {
            self.apply_revents(core::iter::once((fd, token, libc::POLLNVAL)), out);
        }

        pub(super) fn wake(&self) -> Result<()> {
            self.wake.wake()
        }
    }
}

#[cfg(all(test, feature = "std"))]
mod tests {
    use super::*;
    use crate::reactor::testing::{socket_pair, write_byte};
    #[cfg(unix)]
    use std::os::fd::AsRawFd;
    use std::time::{Duration, Instant};

    #[test]
    fn reports_readability_only_after_data_arrives() {
        let poller = Poller::new().expect("poller");
        let (a, b) = socket_pair();
        poller
            .add(a.as_raw_fd(), 42, Interest::READABLE)
            .expect("add");

        // Nothing written yet: the wait must time out rather than report.
        let mut events = Vec::new();
        poller.wait(&mut events, Some(50_000_000)).expect("wait");
        assert!(events.is_empty(), "readable with no data pending");

        write_byte(&b);
        poller.wait(&mut events, Some(500_000_000)).expect("wait");
        assert_eq!(events.len(), 1, "no event after write");
        assert_eq!(events[0].token, 42);
        assert!(events[0].readable);
    }

    #[test]
    fn wake_interrupts_a_blocking_wait() {
        use std::sync::Arc;

        let poller = Arc::new(Poller::new().expect("poller"));
        let waker = Arc::clone(&poller);

        // Wake from another thread while this one is blocked indefinitely. If
        // `wake` did not work this test would hang rather than fail, so the
        // elapsed assertion below bounds it.
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            waker.wake().expect("wake");
        });

        let start = Instant::now();
        let mut events = Vec::new();
        poller.wait(&mut events, None).expect("wait");
        let elapsed = start.elapsed();

        assert!(events.is_empty(), "wake produced a spurious event");
        assert!(
            elapsed < Duration::from_secs(5),
            "wait was not interrupted: {elapsed:?}"
        );
    }

    #[test]
    fn a_wake_before_the_wait_is_not_lost() {
        // The race that matters: something registers work and wakes the reactor
        // in the window before it blocks. That wake must still be delivered, or
        // the reactor sleeps on a queue that already has work in it.
        let poller = Poller::new().expect("poller");
        poller.wake().expect("wake");

        let start = Instant::now();
        let mut events = Vec::new();
        poller.wait(&mut events, None).expect("wait");

        assert!(
            start.elapsed() < Duration::from_secs(5),
            "an earlier wake was swallowed"
        );
    }

    #[test]
    fn modify_can_narrow_an_interest() {
        let poller = Poller::new().expect("poller");
        let (a, b) = socket_pair();

        // A fresh socket is writable, so registering both directions reports it.
        poller.add(a.as_raw_fd(), 7, Interest::BOTH).expect("add");
        let mut events = Vec::new();
        poller.wait(&mut events, Some(200_000_000)).expect("wait");
        assert!(
            events.iter().any(|event| event.writable),
            "expected writability on a fresh socket"
        );

        // Narrowing to readable must drop the write filter, not leave it live.
        poller
            .modify(a.as_raw_fd(), 7, Interest::READABLE)
            .expect("modify");
        events.clear();
        poller.wait(&mut events, Some(50_000_000)).expect("wait");
        assert!(
            !events.iter().any(|event| event.writable),
            "write interest survived being narrowed"
        );

        // Reads still arrive.
        write_byte(&b);
        events.clear();
        poller.wait(&mut events, Some(500_000_000)).expect("wait");
        assert!(
            events.iter().any(|event| event.readable),
            "lost readability"
        );
    }

    #[test]
    fn remove_stops_delivery() {
        let poller = Poller::new().expect("poller");
        let (a, b) = socket_pair();
        poller
            .add(a.as_raw_fd(), 1, Interest::READABLE)
            .expect("add");
        poller.remove(a.as_raw_fd()).expect("remove");

        write_byte(&b);
        let mut events = Vec::new();
        poller.wait(&mut events, Some(100_000_000)).expect("wait");
        assert!(events.is_empty(), "event delivered after remove");
    }

    #[test]
    fn a_timeout_of_zero_returns_immediately() {
        let poller = Poller::new().expect("poller");
        let start = Instant::now();
        let mut events = Vec::new();
        poller.wait(&mut events, Some(0)).expect("wait");
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "zero timeout blocked"
        );
    }

    #[test]
    fn concurrent_wake_and_wait_never_loses_a_wake() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let poller = Arc::new(Poller::new().expect("poller"));
        let done = Arc::new(AtomicBool::new(false));
        let waker = Arc::clone(&poller);
        let flag = Arc::clone(&done);

        let t = std::thread::spawn(move || {
            while !flag.load(Ordering::Acquire) {
                let _ = waker.wake();
                std::thread::yield_now();
            }
        });

        let mut events = Vec::new();
        let start = Instant::now();
        for _ in 0..200 {
            events.clear();
            poller.wait(&mut events, Some(2_000_000_000)).expect("wait");
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "concurrent wake/wait stalled"
            );
        }
        done.store(true, Ordering::Release);
        t.join().expect("join waker");

        // Final standalone wake after concurrent stress must still arrive.
        poller.wake().expect("final wake");
        events.clear();
        let final_start = Instant::now();
        poller.wait(&mut events, None).expect("final wait");
        assert!(
            final_start.elapsed() < Duration::from_secs(2),
            "final wake after drain was lost"
        );
    }

    #[cfg(windows)]
    #[test]
    fn closed_descriptor_reports_failure_and_does_not_spin() {
        use std::net::TcpListener;
        use std::os::windows::io::IntoRawSocket;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let raw_fd = i32::try_from(listener.into_raw_socket()).expect("socket fits reactor key");
        let poller = Poller::new().expect("poller");
        poller
            .add(
                raw_fd,
                99,
                Interest {
                    readable: true,
                    writable: true,
                },
            )
            .expect("add closed target");

        let close_rc = unsafe {
            eko::libc_lite::win32::closesocket((raw_fd as u32) as eko::libc_lite::win32::SOCKET)
        };
        assert_eq!(close_rc, 0, "closesocket failed");

        // Live WSAPoll on Windows 11 must not error or spin on a closed socket.
        let mut events = Vec::new();
        let start = Instant::now();
        poller.wait(&mut events, Some(50_000_000)).expect("wait");
        if !events.is_empty() {
            assert_eq!(events[0].token, 99);
            assert!(events[0].hangup, "expected failure event on closed handle");
        } else {
            assert!(start.elapsed() >= Duration::from_millis(20));
        }

        // Verify POLLNVAL (`0x0004`) marks failure, disarms both directions,
        // clears interest so `rearm` cannot resurrect it, and never spins.
        events.clear();
        poller.0.inject_pollnval_for_test(raw_fd, 99, &mut events);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].token, 99);
        assert!(events[0].hangup && events[0].readable && events[0].writable);

        events.clear();
        poller.0.rearm(raw_fd, true, true);
        let start = Instant::now();
        poller.wait(&mut events, Some(50_000_000)).expect("second wait");
        assert!(events.is_empty(), "POLLNVAL handle re-triggered or spun");
        assert!(start.elapsed() >= Duration::from_millis(20));
    }
}
