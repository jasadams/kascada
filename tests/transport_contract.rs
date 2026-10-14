//! Real TCP framing/drain checks; these are not Kafka handler compatibility tests.
use kascada::{
    config::BrokerConfig,
    replies::{ConnectionLedger, ReplyMode},
    resources::{Count, Pool},
    runtime::{Foundation, ShardContext, WorkerError},
    transport::{Session, SocketPermit, TransportError},
    worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
};
use std::{
    future::{Future, poll_fn},
    io::{Read, Write},
    sync::{Mutex, mpsc},
    task::Poll,
    time::{Duration, Instant},
};
const TIME: Duration = Duration::from_secs(5);
fn fixture<F, U, C>(server: F, client: C)
where
    F: FnOnce(
            ShardContext,
            compio::net::TcpStream,
            SocketPermit,
            kascada::config::ValidatedConfig,
        ) -> U
        + Send
        + 'static,
    U: Future<Output = ()> + 'static,
    C: FnOnce(std::net::TcpStream) + Send + 'static,
{
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = BrokerConfig::default().validate().unwrap();
    let workers = WorkerOptions {
        driver: match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
            Ok("native") => DriverMode::Native,
            Ok("polling") | Err(_) => DriverMode::Polling,
            _ => panic!("KASCADA_TEST_DRIVER must be native or polling"),
        },
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&cfg, CpuEnvironment::discover().unwrap())
    .unwrap();
    let parts = Mutex::new(Some((listener, server, cfg)));
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (listener, server, cfg) = parts.lock().unwrap().take().unwrap();
        let tx = tx.clone();
        async move {
            let listener = compio::net::TcpListener::from_std(listener)
                .map_err(|e| WorkerError(e.to_string()))?;
            let socket =
                SocketPermit::try_reserve(ctx.counts()).map_err(|e| WorkerError(e.to_string()))?;
            let (stream, _) = listener
                .accept()
                .await
                .map_err(|e| WorkerError(e.to_string()))?;
            server(ctx.clone(), stream, socket, cfg).await;
            tx.try_send(()).unwrap();
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let expected = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
        DriverMode::Native
    } else {
        DriverMode::Polling
    };
    assert!(
        foundation
            .reports()
            .iter()
            .all(|owner| owner.driver == expected)
    );
    let client = std::thread::spawn(move || {
        let stream = std::net::TcpStream::connect(addr).unwrap();
        stream.set_read_timeout(Some(TIME)).unwrap();
        stream.set_write_timeout(Some(TIME)).unwrap();
        client(stream);
    });
    rx.recv_timeout(TIME).unwrap();
    let report = foundation.drain(TIME).unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    client.join().unwrap();
    assert_eq!(foundation.memory().pool(Pool::Ingress).used().bytes, 0);
    assert_eq!(foundation.memory().pool(Pool::Response).used().bytes, 0);
    for count in [Count::Requests, Count::Connections, Count::FileDescriptors] {
        assert_eq!(
            foundation.counts().budget(count).used().items,
            0,
            "{count:?}"
        );
    }
}
fn wire(body: &[u8]) -> Vec<u8> {
    let mut out = (body.len() as i32).to_be_bytes().to_vec();
    out.extend(body);
    out
}

#[test]
fn fragmented_prefix_body_and_pipelined_frames_preserve_exact_bytes() {
    fixture(
        |ctx, stream, socket, cfg| async move {
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), &cfg).unwrap();
            let mut session = Session::new(stream, socket, &ctx, &cfg).unwrap();
            for body in [b"abcdefgh".as_slice(), b"123456789012".as_slice()] {
                let (got, pending) = session
                    .read_frame(ledger.reserve_pending().unwrap(), Instant::now() + TIME)
                    .await
                    .unwrap();
                assert_eq!(got.as_slice(), body);
                drop(got);
                let ticket = pending.prepare_reply(ReplyMode::NoResponse, 7).unwrap();
                ticket.begin_dispatch().unwrap().finish().unwrap();
                ticket.finish(true, 0).unwrap();
                assert!(ledger.take_ready().unwrap().is_none());
            }
            session.abort().await.unwrap();
            drop(session);
            drop(ledger);
        },
        |mut stream| {
            let mut bytes = wire(b"abcdefgh");
            bytes.extend(wire(b"123456789012"));
            for fragment in bytes.chunks(3) {
                stream.write_all(fragment).unwrap();
                std::thread::sleep(Duration::from_millis(1));
            }
        },
    );
}

#[test]
fn eof_classes_and_oversize_do_not_allocate_a_body() {
    for (bytes, class) in [
        (vec![], 0),
        (vec![0, 0], 1),
        (wire(b"abcdefgh")[..7].to_vec(), 2),
        (i32::MAX.to_be_bytes().to_vec(), 3),
        ((-1i32).to_be_bytes().to_vec(), 3),
    ] {
        fixture(
            move |ctx, stream, socket, cfg| async move {
                let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), &cfg).unwrap();
                let mut session = Session::new(stream, socket, &ctx, &cfg).unwrap();
                let before = ctx.memory().pool(Pool::Ingress).used();
                let result = session
                    .read_frame(ledger.reserve_pending().unwrap(), Instant::now() + TIME)
                    .await;
                assert!(matches!(
                    (class, result),
                    (0, Err(TransportError::CleanEof))
                        | (1, Err(TransportError::TruncatedHeader))
                        | (2, Err(TransportError::TruncatedBody))
                        | (3, Err(TransportError::InvalidLength))
                ));
                // No body or operation allocation remains, even on invalid length.
                assert_eq!(ctx.memory().pool(Pool::Ingress).used(), before);
                session.abort().await.unwrap();
                drop(session);
                drop(ledger);
            },
            move |mut stream| {
                stream.write_all(&bytes).unwrap();
                stream.shutdown(std::net::Shutdown::Write).unwrap();
            },
        );
    }
}

#[test]
fn partial_read_deadline_shuts_socket_and_reconciles_actual_completion() {
    fixture(
        |ctx, stream, socket, cfg| async move {
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), &cfg).unwrap();
            let mut session = Session::new(stream, socket, &ctx, &cfg).unwrap();
            assert!(matches!(
                session
                    .read_frame(
                        ledger.reserve_pending().unwrap(),
                        Instant::now() + Duration::from_millis(40)
                    )
                    .await,
                Err(TransportError::Deadline)
            ));
            session.abort().await.unwrap();
            drop(session);
            drop(ledger);
        },
        |mut stream| {
            stream.write_all(&[0, 0]).unwrap();
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).unwrap(), 0);
        },
    );
}

#[test]
fn cancel_caller_then_drop_session_uses_precharged_tracked_drain() {
    fixture(
        |ctx, stream, socket, cfg| async move {
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), &cfg).unwrap();
            let mut session = Session::new(stream, socket, &ctx, &cfg).unwrap();
            {
                let mut reading = std::pin::pin!(
                    session.read_frame(ledger.reserve_pending().unwrap(), Instant::now() + TIME)
                );
                poll_fn(|cx| {
                    assert!(reading.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            }
            assert_eq!(ctx.counts().budget(Count::Requests).used().items, 1);
            drop(session);
            drop(ledger);
        },
        |mut stream| {
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).unwrap(), 0);
        },
    );
}

#[test]
fn incorrect_response_header_is_rejected_before_any_wire_bytes() {
    fixture(
        |ctx, stream, socket, cfg| async move {
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), &cfg).unwrap();
            let mut session = Session::new(stream, socket, &ctx, &cfg).unwrap();
            let ticket = ledger
                .reserve_pending()
                .unwrap()
                .prepare_reply(ReplyMode::Response { capacity: 8 }, 19)
                .unwrap();
            ticket.begin_dispatch().unwrap().finish().unwrap();
            ticket
                .with_response(|buf| {
                    buf[..4].copy_from_slice(&4i32.to_be_bytes());
                    buf[4..8].copy_from_slice(&20i32.to_be_bytes());
                    Ok(8)
                })
                .unwrap();
            ticket.finish(true, 8).unwrap();
            assert!(matches!(
                session
                    .write_reply(ledger.take_ready().unwrap().unwrap(), Instant::now() + TIME)
                    .await,
                Err(TransportError::InvalidReply)
            ));
            session.abort().await.unwrap();
            drop(session);
            drop(ledger);
        },
        |mut stream| {
            let mut bytes = [0; 8];
            assert_eq!(stream.read(&mut bytes).unwrap(), 0);
        },
    );
}

fn small_socket_buffer(fd: std::os::fd::RawFd, option: i32) {
    let value = 4096i32;
    // SAFETY: live borrowed socket FD, correctly sized int argument; no FD
    // ownership transfer. This fixture-only setting forces actual send pressure.
    assert_eq!(
        unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                option,
                (&value as *const i32).cast(),
                std::mem::size_of_val(&value) as libc::socklen_t,
            )
        },
        0
    );
}

#[test]
fn nonreading_peer_forces_real_partial_write_and_deadline_drain() {
    fixture(
        |ctx, stream, socket, cfg| async move {
            use std::os::fd::AsRawFd;
            small_socket_buffer(stream.as_raw_fd(), libc::SO_SNDBUF);
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), &cfg).unwrap();
            let mut session = Session::new(stream, socket, &ctx, &cfg).unwrap();
            let length = 1024 * 1024usize;
            let ticket = ledger
                .reserve_pending()
                .unwrap()
                .prepare_reply(ReplyMode::Response { capacity: length }, 31)
                .unwrap();
            ticket.begin_dispatch().unwrap().finish().unwrap();
            ticket
                .with_response(|buf| {
                    buf[..length].fill(0x65);
                    buf[..4].copy_from_slice(&((length - 4) as i32).to_be_bytes());
                    buf[4..8].copy_from_slice(&31i32.to_be_bytes());
                    Ok(length)
                })
                .unwrap();
            ticket.finish(true, length).unwrap();
            let result = session
                .write_reply(
                    ledger.take_ready().unwrap().unwrap(),
                    Instant::now() + Duration::from_millis(70),
                )
                .await;
            assert!(
                matches!(result, Err(TransportError::Deadline)),
                "{result:?}"
            );
            assert_eq!(ctx.counts().budget(Count::Requests).used().items, 1);
            drop(ticket); // shared accepted identity credit remains until last terminal reference
            assert_eq!(ctx.counts().budget(Count::Requests).used().items, 0);
            session.abort().await.unwrap();
            drop(session);
            drop(ledger);
        },
        |mut stream| {
            use std::os::fd::AsRawFd;
            small_socket_buffer(stream.as_raw_fd(), libc::SO_RCVBUF);
            std::thread::sleep(Duration::from_millis(160));
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).unwrap();
            assert!(!bytes.is_empty());
            assert!(
                bytes.len() < 1024 * 1024,
                "write must have been genuinely blocked before the deadline"
            );
            assert_eq!(&bytes[..4], &(1024i32 * 1024 - 4).to_be_bytes());
            assert_eq!(&bytes[4..8], &31i32.to_be_bytes());
        },
    );
}

#[test]
fn cancel_abort_caller_then_drop_keeps_shutdown_and_read_completion_owned() {
    fixture(
        |ctx, stream, socket, cfg| async move {
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), &cfg).unwrap();
            let mut session = Session::new(stream, socket, &ctx, &cfg).unwrap();
            {
                let mut reading = std::pin::pin!(
                    session.read_frame(ledger.reserve_pending().unwrap(), Instant::now() + TIME)
                );
                poll_fn(|cx| {
                    assert!(reading.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            }
            {
                let mut closing = std::pin::pin!(session.abort());
                // A single poll may finish on a fast driver; either way dropping this
                // caller must not discard any still-pending cleanup operation.
                poll_fn(|cx| {
                    let _ = closing.as_mut().poll(cx);
                    Poll::Ready(())
                })
                .await;
            }
            drop(session);
            drop(ledger);
        },
        |mut stream| {
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).unwrap(), 0);
        },
    );
}

#[test]
fn valid_replies_reach_peer_and_release_the_ordered_slot_only_after_write() {
    fixture(
        |ctx, stream, socket, cfg| async move {
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), &cfg).unwrap();
            let mut session = Session::new(stream, socket, &ctx, &cfg).unwrap();
            for correlation in [45i32, 46] {
                let (frame, pending) = session
                    .read_frame(ledger.reserve_pending().unwrap(), Instant::now() + TIME)
                    .await
                    .unwrap();
                assert_eq!(frame.as_slice(), b"abcdefgh");
                drop(frame);
                let ticket = pending
                    .prepare_reply(ReplyMode::Response { capacity: 12 }, correlation)
                    .unwrap();
                ticket.begin_dispatch().unwrap().finish().unwrap();
                ticket
                    .with_response(|buf| {
                        buf[..4].copy_from_slice(&8i32.to_be_bytes());
                        buf[4..8].copy_from_slice(&correlation.to_be_bytes());
                        buf[8..12].copy_from_slice(b"done");
                        Ok(12)
                    })
                    .unwrap();
                ticket.finish(true, 12).unwrap();
                session
                    .write_reply(ledger.take_ready().unwrap().unwrap(), Instant::now() + TIME)
                    .await
                    .unwrap();
                assert!(ledger.take_ready().unwrap().is_none());
            }
            session.abort().await.unwrap();
            drop(session);
            drop(ledger);
        },
        |mut stream| {
            let mut input = wire(b"abcdefgh");
            input.extend(wire(b"abcdefgh"));
            stream.write_all(&input).unwrap();
            let mut actual = [0u8; 24];
            stream.read_exact(&mut actual).unwrap();
            for (bytes, correlation) in actual.chunks(12).zip([45i32, 46]) {
                assert_eq!(&bytes[..4], &8i32.to_be_bytes());
                assert_eq!(&bytes[4..8], &correlation.to_be_bytes());
                assert_eq!(&bytes[8..12], b"done");
            }
        },
    );
}

#[test]
fn saturated_helpers_cannot_prevent_socket_deadline_shutdown_and_close() {
    fixture(
        |ctx, stream, socket, cfg| async move {
            use std::sync::{
                Arc,
                atomic::{AtomicBool, Ordering},
            };
            let running = Arc::new(AtomicBool::new(false));
            let entered = running.clone();
            let (release_tx, release_rx) = mpsc::sync_channel(1);
            let mut first = std::pin::pin!(compio::runtime::submit(
                compio::driver::op::Asyncify::new(move || {
                    entered.store(true, Ordering::Release);
                    release_rx.recv_timeout(TIME).unwrap();
                    compio::BufResult(Ok(0), ())
                })
            ));
            poll_fn(|cx| {
                assert!(first.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let deadline = Instant::now() + TIME;
            while !running.load(Ordering::Acquire) {
                assert!(Instant::now() < deadline);
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            let mut queued = std::pin::pin!(compio::runtime::submit(
                compio::driver::op::Asyncify::new(|| compio::BufResult(Ok(0), ()))
            ));
            poll_fn(|cx| {
                assert!(queued.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), &cfg).unwrap();
            let mut session = Session::new(stream, socket, &ctx, &cfg).unwrap();
            assert!(matches!(
                session
                    .read_frame(
                        ledger.reserve_pending().unwrap(),
                        Instant::now() + Duration::from_millis(40)
                    )
                    .await,
                Err(TransportError::Deadline)
            ));
            session.abort().await.unwrap();
            drop(session);
            drop(ledger);
            // Helpers still held through shutdown/close, so neither operation could
            // have depended on waiting for their file-helper queue to become free.
            release_tx.try_send(()).unwrap();
            first.await.0.unwrap();
            queued.await.0.unwrap();
        },
        |mut stream| {
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).unwrap(), 0);
        },
    );
}

#[test]
fn cancel_genuinely_blocked_write_retains_reply_and_order_gate_through_drop_drain() {
    fixture(
        |ctx, stream, socket, cfg| async move {
            use std::os::fd::AsRawFd;
            small_socket_buffer(stream.as_raw_fd(), libc::SO_SNDBUF);
            let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), &cfg).unwrap();
            let mut session = Session::new(stream, socket, &ctx, &cfg).unwrap();
            let length = 1024 * 1024usize;
            let first = ledger
                .reserve_pending()
                .unwrap()
                .prepare_reply(ReplyMode::Response { capacity: length }, 81)
                .unwrap();
            first.begin_dispatch().unwrap().finish().unwrap();
            first
                .with_response(|buf| {
                    buf[..length].fill(0x77);
                    buf[..4].copy_from_slice(&((length - 4) as i32).to_be_bytes());
                    buf[4..8].copy_from_slice(&81i32.to_be_bytes());
                    Ok(length)
                })
                .unwrap();
            first.finish(true, length).unwrap();
            let second = ledger
                .reserve_pending()
                .unwrap()
                .prepare_reply(ReplyMode::Response { capacity: 8 }, 82)
                .unwrap();
            second.begin_dispatch().unwrap().finish().unwrap();
            second
                .with_response(|buf| {
                    buf[..4].copy_from_slice(&4i32.to_be_bytes());
                    buf[4..8].copy_from_slice(&82i32.to_be_bytes());
                    Ok(8)
                })
                .unwrap();
            second.finish(true, 8).unwrap();
            let ready = ledger.take_ready().unwrap().unwrap();
            {
                let mut writing = std::pin::pin!(session.write_reply(ready, Instant::now() + TIME));
                let mut delay = std::pin::pin!(compio::time::sleep(Duration::from_millis(30)));
                poll_fn(|cx| {
                    assert!(
                        writing.as_mut().poll(cx).is_pending(),
                        "1MiB response must remain blocked against nonreader"
                    );
                    if delay.as_mut().poll(cx).is_ready() {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
            } // cancel only the caller; the underlying operation stays in Session
            assert!(ctx.memory().pool(Pool::Response).used().bytes >= length as u64);
            assert_eq!(ctx.counts().budget(Count::Requests).used().items, 2);
            assert!(
                ledger.take_ready().unwrap().is_none(),
                "next ordinal cannot overtake pending write"
            );
            drop(session);
            drop(first);
            drop(second);
            drop(ledger);
            assert_eq!(ctx.counts().budget(Count::Requests).used().items, 1);
            assert!(ctx.memory().pool(Pool::Response).used().bytes >= length as u64);
        },
        |mut stream| {
            use std::os::fd::AsRawFd;
            small_socket_buffer(stream.as_raw_fd(), libc::SO_RCVBUF);
            std::thread::sleep(Duration::from_millis(160));
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).unwrap();
            assert!(bytes.len() >= 8 && bytes.len() < 1024 * 1024);
            assert_eq!(&bytes[..4], &(1024i32 * 1024 - 4).to_be_bytes());
            assert_eq!(&bytes[4..8], &81i32.to_be_bytes());
            assert!(bytes[8..].iter().all(|byte| *byte == 0x77));
        },
    );
}

#[test]
fn accepted_socket_attaches_after_closing_with_preclaimed_cleanup_and_exact_refunds() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct Gate {
        released: AtomicBool,
        waker: futures_util::task::AtomicWaker,
    }
    let gate = Arc::new(Gate {
        released: AtomicBool::new(false),
        waker: futures_util::task::AtomicWaker::new(),
    });
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = BrokerConfig::default().validate().unwrap();
    let workers = WorkerOptions {
        driver: if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
            DriverMode::Native
        } else {
            DriverMode::Polling
        },
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(&cfg, CpuEnvironment::discover().unwrap())
    .unwrap();
    let inputs = Mutex::new(Some((listener, cfg)));
    let (accepted_tx, accepted_rx) = mpsc::sync_channel(1);
    let worker_gate = gate.clone();
    let mut foundation = Foundation::start(workers, move |ctx| {
        let (listener, cfg) = inputs.lock().unwrap().take().unwrap();
        let accepted_tx = accepted_tx.clone();
        let gate = worker_gate.clone();
        async move {
            let before = (
                ctx.memory().pool(Pool::Native).used(),
                ctx.memory().pool(Pool::Ingress).used(),
                ctx.counts().budget(Count::Operations).used(),
                ctx.snapshot().quota.current,
            );
            let unused = Session::prepare(&ctx, &cfg).unwrap();
            drop(unused);
            assert_eq!(
                (
                    ctx.memory().pool(Pool::Native).used(),
                    ctx.memory().pool(Pool::Ingress).used(),
                    ctx.counts().budget(Count::Operations).used(),
                    ctx.snapshot().quota.current
                ),
                before
            );
            let ingress = ctx.memory().pool(Pool::Ingress);
            let occupied = ingress
                .try_reserve(kascada::resources::Capacity::new(
                    ingress.limit().bytes - ingress.used().bytes,
                    0,
                ))
                .unwrap();
            assert!(matches!(
                Session::prepare(&ctx, &cfg),
                Err(TransportError::Admission(
                    kascada::resources::ReserveError::Exhausted
                ))
            ));
            assert_eq!(
                (
                    ctx.memory().pool(Pool::Native).used(),
                    ctx.counts().budget(Count::Operations).used(),
                    ctx.snapshot().quota.current
                ),
                (before.0, before.2, before.3)
            );
            drop(occupied);
            let session = Session::prepare(&ctx, &cfg).unwrap();
            let fd = SocketPermit::try_reserve(ctx.counts()).unwrap();
            let listener = compio::net::TcpListener::from_std(listener).unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            accepted_tx.try_send(()).unwrap();
            // Register before checking: no sleep, poll loop or lost wake. The host
            // closes admission only after this exact real accept, before attach.
            poll_fn(|cx| {
                gate.waker.register(cx.waker());
                if gate.released.load(Ordering::Acquire) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            assert!(ctx.is_closing());
            assert!(ctx.validate(&ctx.token()).is_err());
            assert!(matches!(
                ctx.reserve_task(1),
                Err(kascada::resources::ReserveError::Exhausted)
            ));
            let funded = (
                ctx.memory().pool(Pool::Native).used(),
                ctx.memory().pool(Pool::Ingress).used(),
                ctx.counts().budget(Count::Operations).used(),
                ctx.snapshot().quota.current,
            );
            // A wrong-runtime refusal must return all original socket/cleanup
            // custody. Retry attachment only after restoring the owning runtime.
            let foreign = compio::runtime::Runtime::new().unwrap();
            let failure = foreign.enter(|| session.attach(stream, fd).err().unwrap());
            assert!(matches!(failure.error, TransportError::WrongRuntime));
            let (stream, fd, session, _) = failure.into_parts();
            drop(foreign);
            let session = session.unwrap().attach(stream, fd).unwrap();
            assert_eq!(
                (
                    ctx.memory().pool(Pool::Native).used(),
                    ctx.memory().pool(Pool::Ingress).used(),
                    ctx.counts().budget(Count::Operations).used(),
                    ctx.snapshot().quota.current
                ),
                funded
            );
            let tasks = ctx.snapshot().tasks;
            drop(session);
            assert_eq!(ctx.snapshot().tasks, tasks + 1);
            listener.close().await.unwrap();
            Ok(())
        }
    })
    .unwrap();
    struct Release(Arc<Gate>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.released.store(true, Ordering::Release);
            self.0.waker.wake();
        }
    }
    let _release = Release(gate.clone());
    let mut peer = std::net::TcpStream::connect(addr).unwrap();
    peer.set_read_timeout(Some(TIME)).unwrap();
    peer.write_all(&[0, 0]).unwrap();
    accepted_rx.recv_timeout(TIME).unwrap();
    foundation.close();
    gate.released.store(true, Ordering::Release);
    gate.waker.wake();
    let report = foundation.drain(TIME).unwrap();
    assert!(report.failure.is_none(), "{:?}", report.failure);
    let terminal = peer.read(&mut [0; 1]);
    assert!(
        matches!(terminal, Ok(0))
            || terminal.is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionReset)
    );
    for pool in Pool::ALL {
        assert_eq!(
            foundation.memory().pool(pool).used(),
            kascada::resources::Capacity::ZERO,
            "{pool:?}"
        );
    }
    for count in Count::ALL {
        assert_eq!(
            foundation.counts().budget(count).used(),
            kascada::resources::Capacity::ZERO,
            "{count:?}"
        );
    }
}
