//! Sockets over the reactor, through the public API.
//!
//! These live here rather than inside `src/reactor/net.rs` because they need
//! nothing the crate does not already export: a listener, a stream or
//! datagram socket, a reactor and `block_on`. A test that only uses the public
//! surface is an integration test, and keeping it beside the implementation
//! only makes the implementation longer to read.

use nagoya::reactor::{Addr, Reactor, TcpListener, TcpStream, UdpSocket};

/// A socket is usable through the trait, not just beside it.
///
/// This is written as a generic function on purpose: it compiles only if
/// `TcpStream` really satisfies `io::Stream`, and it runs only if the
/// forwarding is right. An inherent method with the same name would
/// satisfy neither.
#[test]
fn a_socket_reads_and_writes_through_the_stream_trait() {
    async fn echo_once<S: nagoya::io::Stream>(stream: &mut S) -> usize {
        let mut buffer = [0u8; 8];
        let read = stream.read(&mut buffer).await.expect("read");
        stream.write_all(&buffer[..read]).await.expect("write");
        read
    }

    let reactor = Reactor::start().expect("reactor");
    let handle = reactor.handle();
    let listener = TcpListener::bind(Addr::localhost(0), &handle).expect("bind");
    let addr = listener.local_addr().expect("addr");

    let client_handle = handle.clone();
    let client = std::thread::spawn(move || {
        nagoya::block_on(async move {
            let mut stream = TcpStream::connect(addr, &client_handle)
                .await
                .expect("connect");
            // Named through the trait on this side, so both directions
            // are the trait's methods rather than the inherent ones that
            // happen to share their names.
            nagoya::io::Stream::write_all(&mut stream, b"trait")
                .await
                .expect("write");
            let mut buffer = [0u8; 8];
            let read = nagoya::io::Stream::read(&mut stream, &mut buffer)
                .await
                .expect("read");
            buffer[..read].to_vec()
        })
    });

    let served = nagoya::block_on(async {
        let (mut stream, _) = listener.accept().await.expect("accept");
        echo_once(&mut stream).await
    });

    assert_eq!(served, 5);
    assert_eq!(client.join().expect("client"), b"trait");
}
/// Port zero: the kernel picks a free one, which `local_addr` reports.
fn local() -> Addr {
    Addr::localhost(0)
}

#[test]
fn udp_round_trips_to_an_explicit_addr() {
    let reactor = Reactor::local().expect("reactor");
    let handle = reactor.handle();
    let receiver = UdpSocket::bind(local(), &handle).expect("receiver bind");
    let sender = UdpSocket::bind(local(), &handle).expect("sender bind");
    let destination = receiver.local_addr().expect("receiver addr");
    let source = sender.local_addr().expect("sender addr");

    let (sent, received, from, payload) = nagoya::reactor::block_on_with(&reactor, async {
        let sent = sender.send_to(b"ping", destination).await.expect("send");
        let mut buffer = [0u8; 8];
        let (received, from) = receiver.recv_from(&mut buffer).await.expect("receive");
        (sent, received, from, buffer[..received].to_vec())
    });

    assert_eq!(sent, 4);
    assert_eq!(received, 4);
    assert_eq!(payload, b"ping");
    assert_eq!(from, source);
}

#[test]
fn udp_receives_many_queued_datagrams_without_loss() {
    const COUNT: u32 = 64;

    let reactor = Reactor::local().expect("reactor");
    let handle = reactor.handle();
    let receiver = UdpSocket::bind(local(), &handle).expect("receiver bind");
    let sender = UdpSocket::bind(local(), &handle).expect("sender bind");
    let destination = receiver.local_addr().expect("receiver addr");
    let source = sender.local_addr().expect("sender addr");

    let received = nagoya::reactor::block_on_with(&reactor, async {
        let first = 0u32.to_be_bytes();
        sender.send_to(&first, destination).await.expect("send");
        sender.send_to(&[], destination).await.expect("empty send");
        for sequence in 1..COUNT {
            let bytes = sequence.to_be_bytes();
            sender.send_to(&bytes, destination).await.expect("send");
        }

        let mut buffer = [0u8; 4];
        let mut seen = Vec::with_capacity(COUNT as usize);
        let (length, from) = receiver.recv_from(&mut buffer).await.expect("receive");
        assert_eq!(length, buffer.len());
        assert_eq!(from, source);
        seen.push(u32::from_be_bytes(buffer));

        let (length, from) = receiver
            .recv_from(&mut buffer)
            .await
            .expect("empty receive");
        assert_eq!(length, 0);
        assert_eq!(from, source);
        // Sequence zero and the empty datagram were read above.
        for _ in 1..COUNT {
            let (length, from) = receiver.recv_from(&mut buffer).await.expect("receive");
            assert_eq!(length, buffer.len());
            assert_eq!(from, source);
            seen.push(u32::from_be_bytes(buffer));
        }
        seen
    });

    assert_eq!(received, (0..COUNT).collect::<Vec<_>>());
}

#[test]
fn udp_receive_parks_and_wakes_for_the_next_datagram() {
    use core::task::Poll;

    let reactor = Reactor::local().expect("reactor");
    let handle = reactor.handle();
    let receiver = UdpSocket::bind(local(), &handle).expect("receiver bind");
    let destination = receiver.local_addr().expect("receiver addr");
    let (pending_tx, pending_rx) = std::sync::mpsc::channel();

    // Send only after the receive poll has returned Pending, so this exercises
    // the parked waker rather than a datagram that arrived before first poll.
    let sender = std::thread::spawn(move || {
        pending_rx.recv().expect("receive poll");
        let sender = std::net::UdpSocket::bind(("127.0.0.1", 0)).expect("peer bind");
        sender
            .send_to(
                b"wake",
                std::net::SocketAddr::from(([127, 0, 0, 1], destination.port())),
            )
            .expect("peer send");
    });

    let mut buffer = [0u8; 8];
    let mut announced_pending = false;
    let (length, from) = nagoya::reactor::block_on_with(
        &reactor,
        std::future::poll_fn(|cx| match receiver.poll_recv_from(cx, &mut buffer) {
            Poll::Pending => {
                if !announced_pending {
                    pending_tx.send(()).expect("announce pending receive");
                    announced_pending = true;
                }
                Poll::Pending
            }
            ready => ready,
        }),
    )
    .expect("receive");

    sender.join().expect("peer");
    assert_eq!(length, 4);
    assert_eq!(&buffer[..length], b"wake");
    assert!(matches!(from, Addr::V4([127, 0, 0, 1], port) if port != 0));
}

#[test]
fn a_connection_round_trips_through_the_reactor() {
    let reactor = Reactor::start().expect("reactor");
    let handle = reactor.handle();

    let listener = TcpListener::bind(local(), &handle).expect("bind");
    let addr = listener.local_addr().expect("addr");

    // The client runs on another thread so the accept below has something
    // to accept. Both sides go through the reactor.
    let client_handle = handle.clone();
    let client = std::thread::spawn(move || {
        nagoya::block_on(async move {
            let mut stream = TcpStream::connect(addr, &client_handle)
                .await
                .expect("connect");
            stream.write_all(b"ping").await.expect("write");
            let mut buffer = [0u8; 4];
            stream.read(&mut buffer).await.expect("read");
            buffer
        })
    });

    let echoed = nagoya::block_on(async {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buffer = [0u8; 4];
        let read = stream.read(&mut buffer).await.expect("read");
        assert_eq!(read, 4, "short read");
        assert_eq!(&buffer, b"ping");
        stream.write_all(b"pong").await.expect("write");
        buffer
    });
    assert_eq!(&echoed, b"ping");

    let received = client.join().expect("client thread");
    assert_eq!(&received, b"pong", "client did not receive the reply");
}

#[test]
fn a_large_write_completes_across_multiple_wakeups() {
    // Bigger than any socket send buffer, so the write necessarily blocks
    // partway and has to be resumed by a writability wakeup. This is the
    // path a naive write_all gets wrong.
    const SIZE: usize = 4 * 1024 * 1024;

    let reactor = Reactor::start().expect("reactor");
    let handle = reactor.handle();
    let listener = TcpListener::bind(local(), &handle).expect("bind");
    let addr = listener.local_addr().expect("addr");

    let client_handle = handle.clone();
    let client = std::thread::spawn(move || {
        nagoya::block_on(async move {
            let mut stream = TcpStream::connect(addr, &client_handle)
                .await
                .expect("connect");
            let payload = vec![0xABu8; SIZE];
            stream.write_all(&payload).await.expect("write");
        })
    });

    let total = nagoya::block_on(async {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buffer = vec![0u8; 64 * 1024];
        let mut total = 0usize;
        while total < SIZE {
            let read = stream.read(&mut buffer).await.expect("read");
            if read == 0 {
                break;
            }
            assert!(
                buffer[..read].iter().all(|byte| *byte == 0xAB),
                "payload corrupted in transit"
            );
            total += read;
        }
        total
    });

    client.join().expect("client thread");
    assert_eq!(total, SIZE, "did not receive the whole payload");
}

#[test]
fn a_closed_peer_reads_zero() {
    let reactor = Reactor::start().expect("reactor");
    let handle = reactor.handle();
    let listener = TcpListener::bind(local(), &handle).expect("bind");
    let addr = listener.local_addr().expect("addr");

    let client_handle = handle.clone();
    let client = std::thread::spawn(move || {
        nagoya::block_on(async move {
            // Connect properly, then hang up. Dropping a socket whose
            // handshake is still in flight would be a different test, and
            // a racy one: the server might never see a connection at all.
            let stream = TcpStream::connect(addr, &client_handle)
                .await
                .expect("connect");
            drop(stream);
        });
    });

    // On its own thread with a bound, because the failure this can hit is
    // a wake that never arrives: the peer's FIN can land before the server
    // registers interest, and edge triggered readiness that has already
    // passed is not redelivered. A test that waits forever for it does not
    // fail, it holds the runner until the job is killed, which is what it
    // did on CI. Bounded, the same bug is a failure in under a second.
    let server = std::thread::spawn(move || {
        nagoya::block_on(async {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buffer = [0u8; 16];
            stream.read(&mut buffer).await.expect("read")
        })
    });

    // Poll the handle rather than joining it: join would wait forever for
    // the wake that may never arrive, which is the failure being guarded
    // against. The thread is left running on timeout and dies with the
    // process, which is the right trade in a test that has already failed.
    let deadline = std::time::Instant::now() + core::time::Duration::from_secs(5);
    while !server.is_finished() {
        assert!(
            std::time::Instant::now() < deadline,
            "a hung up peer should wake the read, not hang it"
        );
        std::thread::yield_now();
    }
    let read = server.join().expect("server thread");

    client.join().expect("client thread");
    assert_eq!(read, 0, "a hung up peer should read zero");
}

/// A peer that writes a last short frame and closes is seen to close.
///
/// The TCP half of the hang-up latch. The Unix-domain version of this in
/// `reactor_unix.rs` is the one that caught the bug, because there the data and
/// the close reliably coalesce into one edge; over TCP the FIN usually arrives
/// as its own packet and so as its own edge. Usually is not always, and the
/// readiness bookkeeping is shared, so the case is pinned on both families
/// rather than on the one that happened to expose it.
#[test]
fn tcp_sees_eof_after_a_short_read() {
    use std::io::Write as _;
    let reactor = Reactor::local().expect("reactor");
    let handle = reactor.handle();
    let listener = TcpListener::bind(Addr::localhost(0), &handle).expect("bind");
    let addr = listener.local_addr().expect("addr");

    let peer = std::thread::spawn(move || {
        let mut stream =
            std::net::TcpStream::connect(std::net::SocketAddr::from(([127, 0, 0, 1], addr.port())))
                .expect("connect");
        stream.write_all(b"abcdef").expect("write");
        stream.flush().expect("flush");
        // Closes here, so the data and the FIN are one edge.
    });

    let outcome = nagoya::reactor::block_on_with(&reactor, async {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut seen = Vec::new();
        loop {
            let mut buffer = [0u8; 64];
            let read = stream.read(&mut buffer).await.expect("read");
            if read == 0 {
                return seen;
            }
            seen.extend_from_slice(&buffer[..read]);
        }
    });

    peer.join().expect("peer");
    assert_eq!(outcome, b"abcdef");
}

/// A write of exactly `SO_SNDBUF` really does fill the send buffer.
///
/// The write path skips re-arming readiness when a write the kernel took whole
/// was at least as large as the reported capacity, on the grounds that such a
/// write must have filled the buffer. If that is ever false the consequence is
/// not a wasted syscall, it is a hang: the next write parks for an edge, and
/// no edge is coming, because nothing was ever refused and the poller is edge
/// triggered.
///
/// The assumption holds on macOS, measured. Linux is reported to return twice
/// the value that was set from `getsockopt(SO_SNDBUF)` and to charge socket
/// overhead against it, which would make the reported capacity larger than the
/// usable one and the assumption wrong in the dangerous direction. CI is Linux,
/// so this is where that gets answered rather than reasoned about.
#[cfg(unix)]
#[test]
fn a_write_of_the_whole_send_buffer_fills_it() {
    use nagoya::reactor::Addr;
    use nagoya::reactor::socket::TcpSocket;
    use std::os::unix::ffi::OsStrExt as _;

    let path = std::env::temp_dir().join(format!("nagoya-fill-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let listener = std::os::unix::net::UnixListener::bind(&path).expect("bind");
    let addr = Addr::path(path.as_os_str().as_bytes()).expect("path fits");
    let socket = TcpSocket::connect(addr).expect("connect");
    let (_peer, _) = listener.accept().expect("accept");

    let Some(capacity) = socket.send_buffer() else {
        let _ = std::fs::remove_file(&path);
        return;
    };

    let payload = vec![0xABu8; capacity];
    let written = socket.send_vectored(&[], &payload).expect("write");
    if written < capacity {
        // A short write proves the buffer full on its own, which is the case
        // the fix already handles. Nothing to check.
        let _ = std::fs::remove_file(&path);
        return;
    }

    // Taken whole. The fix concludes from that alone that there is no room
    // left, so a further byte must be refused. If it is accepted, the
    // conclusion is wrong on this platform and a writer would park forever.
    let follow_up = socket.send_vectored(&[], &[0u8; 1]);
    let _ = std::fs::remove_file(&path);

    match follow_up {
        Err(error) if error.would_block() => {}
        Ok(n) => panic!(
            "a write of the full {capacity} byte buffer was taken whole and \
             {n} more bytes were still accepted, so the send buffer was not \
             full; poll_write_vectored would skip re-arming and the next write \
             would park for an edge that never comes"
        ),
        Err(_) => panic!("follow-up write failed for an unrelated reason"),
    }
}

#[test]
fn shared_listeners_on_two_reactors_hold_one_port() {
    let first_reactor = Reactor::local().expect("reactor");
    let first =
        TcpListener::bind_shared(Addr::localhost(0), &first_reactor.handle()).expect("bind");
    let addr = first.local_addr().expect("addr");

    // A second reactor, as a second shard would have, binds the same port.
    let second_reactor = Reactor::local().expect("reactor");
    let second = TcpListener::bind_shared(addr, &second_reactor.handle())
        .expect("second bind on the same port");
    assert_eq!(second.local_addr().expect("addr"), addr);

    // A plain bind does not share: the port is taken.
    let third_reactor = Reactor::local().expect("reactor");
    assert!(TcpListener::bind(addr, &third_reactor.handle()).is_err());
}
