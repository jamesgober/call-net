//! Calls over real connections, and everything that can go wrong with them.

#![allow(
    clippy::arithmetic_side_effects,
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used
)]

use std::{
    io::{ErrorKind, Read, Write},
    net::{SocketAddr, TcpStream},
    sync::{
        Arc, Barrier,
        atomic::{AtomicU32, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use call_net::{Client, ClientConfig, Error, Server, ServerConfig, Service};

/// The first byte says what to do, the rest comes back reversed.
#[derive(Clone, Default)]
struct Echo {
    ran: Arc<AtomicU32>,
}
const SLOW: u8 = b's';
const PANIC: u8 = b'p';
const HUGE: u8 = b'h';

impl Service for Echo {
    type Caller = u8;
    fn login(&self, login: &[u8], _: SocketAddr) -> Option<u8> {
        login
            .strip_prefix(b"user ")
            .and_then(|who| who.first().copied())
    }
    fn answer(&self, who: &u8, mut request: Vec<u8>) -> Vec<u8> {
        let _ = self.ran.fetch_add(1, Ordering::SeqCst);
        match request.first() {
            Some(&SLOW) => thread::sleep(Duration::from_millis(300)),
            Some(&PANIC) => panic!("on purpose"),
            Some(&HUGE) => return vec![7; 2_000_000],
            _ => {}
        }
        request.reverse();
        request.push(*who);
        request
    }
}

fn limits() -> ServerConfig {
    let mut config = ServerConfig::default();
    config.workers = 8;
    config.max_message = 1_000_000;
    config.login_time = Duration::from_millis(300);
    config.write_time = Duration::from_millis(500);
    config
}

fn start(config: ServerConfig) -> (Server, Echo) {
    let echo = Echo::default();
    (
        Server::start("127.0.0.1:0", echo.clone(), config).unwrap(),
        echo,
    )
}

fn client_with(server: &Server, change: impl FnOnce(&mut ClientConfig)) -> Client {
    let mut config = ClientConfig::default();
    change(&mut config);
    Client::new(server.address().to_string(), b"user A", config)
}

fn client(server: &Server) -> Client {
    client_with(server, |_| {})
}

#[test]
fn test_call_many_threads_each_get_their_own_answer() {
    let (server, echo) = start(limits());
    let client = client(&server);
    thread::scope(|scope| {
        for thread in 0..24_u32 {
            let client = &client;
            let _ = scope.spawn(move || {
                for n in 0..200_u32 {
                    // Sizes from 9 bytes to about 130 KB, so small and large ones mix.
                    let size = if n % 50 == 0 {
                        130_000
                    } else {
                        (n as usize * 7) % 300
                    };
                    let mut request = vec![b'x'; size + 1];
                    request.extend(thread.to_be_bytes());
                    request.extend(n.to_be_bytes());
                    let mut expected = request.clone();
                    expected.reverse();
                    expected.push(b'A');
                    assert_eq!(client.call(&request).unwrap(), expected);
                }
            });
        }
    });
    assert_eq!(echo.ran.load(Ordering::SeqCst), 24 * 200);
    assert_eq!(client.call(b"").unwrap(), b"A");
}

#[test]
fn test_call_slow_one_does_not_hold_up_others() {
    let (server, _) = start(limits());
    let client = client(&server);
    thread::scope(|scope| {
        let slow = scope.spawn(|| client.call(b"slow").unwrap());
        thread::sleep(Duration::from_millis(50));
        let begin = Instant::now();
        assert_eq!(client.call(b"ab").unwrap(), b"baA");
        assert!(begin.elapsed() < Duration::from_millis(200));
        assert!(!slow.is_finished());
        assert_eq!(slow.join().unwrap(), b"wolsA");
    });
}

#[test]
fn test_call_timeout_loses_only_that_call() {
    let (server, _) = start(limits());
    let client = client_with(&server, |c| c.answer_time = Duration::from_millis(100));
    let error = client.call(b"slow").unwrap_err();
    assert!(matches!(error, Error::TimedOut) && error.may_have_run());
    // The late answer arrives meanwhile, and must not be taken for another call's.
    for _ in 0..40 {
        assert_eq!(client.call(b"ab").unwrap(), b"baA");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn test_call_wrong_login_or_too_large_is_never_sent() {
    let (server, echo) = start(limits());
    let stranger = Client::new(
        server.address().to_string(),
        b"who",
        ClientConfig::default(),
    );
    for _ in 0..3 {
        assert!(matches!(stranger.call(b"x"), Err(Error::Refused)));
    }
    let client = client_with(&server, |c| c.max_message = 10);
    assert!(matches!(client.call(&[0; 11]), Err(Error::TooLarge)));
    assert_eq!(echo.ran.load(Ordering::SeqCst), 0);
    assert_eq!(client.call(&[b'z'; 9]).unwrap().len(), 10);
}

#[test]
fn test_call_server_gone_then_back() {
    let (server, _) = start(limits());
    let address = server.address();
    let client = client_with(&server, |c| c.connect_time = Duration::from_millis(500));
    assert_eq!(client.call(b"a").unwrap(), b"aA");
    server.stop();
    for _ in 0..3 {
        let error = client.call(b"a").unwrap_err();
        // The very first may have gone out before the client saw the line close.
        assert!(
            matches!(error, Error::NotSent(_) | Error::Lost),
            "{error:?}"
        );
        thread::sleep(Duration::from_millis(60));
    }
    assert!(!client.call(b"a").unwrap_err().may_have_run());
    let again = Server::start(address, Echo::default(), limits()).unwrap();
    thread::sleep(Duration::from_millis(60));
    assert_eq!(client.call(b"b").unwrap(), b"bA");
    again.stop();
}

#[test]
fn test_stop_answers_what_it_has_taken() {
    let (server, echo) = start(limits());
    let client = client(&server);
    thread::scope(|scope| {
        let calls: Vec<_> = (0..16)
            .map(|_| scope.spawn(|| client.call(b"slow")))
            .collect();
        while echo.ran.load(Ordering::SeqCst) < 8 {
            thread::yield_now(); // eight are being worked on, and eight wait
        }
        thread::sleep(Duration::from_millis(50));
        let begin = Instant::now();
        server.stop();
        assert!(
            begin.elapsed() < Duration::from_secs(3),
            "{:?}",
            begin.elapsed()
        );
        for call in calls {
            assert_eq!(call.join().unwrap().unwrap(), b"wolsA");
        }
    });
    assert_eq!(echo.ran.load(Ordering::SeqCst), 16);
}

#[test]
fn test_answer_panic_or_too_long_closes_only_that_line() {
    let (server, _) = start(limits());
    let (client, other) = (client(&server), client(&server));
    assert_eq!(other.call(b"a").unwrap(), b"aA");
    for request in [b"panic", b"huge!"] {
        for _ in 0..12 {
            // More often than there are workers: none of them may be lost.
            let error = client.call(request).unwrap_err();
            assert!(matches!(error, Error::Lost), "{error:?}");
        }
    }
    assert_eq!(client.call(b"b").unwrap(), b"bA");
    assert_eq!(other.call(b"a").unwrap(), b"aA");
}

#[test]
fn test_connections_above_the_limit_are_told_and_places_come_back() {
    let mut config = limits();
    config.max_connections = 2;
    let (server, _) = start(config);
    let (one, two, three) = (client(&server), client(&server), client(&server));
    assert!(one.call(b"a").is_ok() && two.call(b"a").is_ok());
    assert!(matches!(three.call(b"a"), Err(Error::Full)));
    drop(one);
    thread::sleep(Duration::from_millis(150));
    assert_eq!(three.call(b"a").unwrap(), b"aA");
}

/// Sends bytes as they are, and says how long the server kept the line open.
fn raw(server: &Server, bytes: &[u8]) -> (Vec<u8>, Duration) {
    let mut stream = TcpStream::connect(server.address()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let begin = Instant::now();
    let _ = stream.write_all(bytes);
    let (mut got, mut part) = (Vec::new(), [0; 256]);
    loop {
        match stream.read(&mut part) {
            Ok(0) => break,
            Ok(n) => got.extend_from_slice(part.get(..n).unwrap()),
            Err(err) if err.kind() == ErrorKind::ConnectionReset => break,
            Err(err) if err.kind() == ErrorKind::ConnectionAborted => break,
            Err(err) => panic!("still open after {:?}: {err}", begin.elapsed()),
        }
    }
    (got, begin.elapsed())
}

#[test]
fn test_server_hostile_bytes_close_only_that_line() {
    let (server, echo) = start(limits());
    let hello = b"callnet1";
    let login = [&hello[..], &[0, 0, 0, 6, 0, 0, 0, 0], b"user B"].concat();
    let long = [&login[..], &[0xFF; 8]].concat();
    let half = [&hello[..], &[0, 0]].concat();
    for bytes in [
        &b"GET / HTTP/1.1\r\n\r\n"[..],
        &[0xFF; 64],
        b"",
        &half,
        &long,
    ] {
        let (_, time) = raw(&server, bytes);
        assert!(time < Duration::from_secs(1), "{time:?} for {bytes:?}");
    }
    let (refused, _) = raw(
        &server,
        &[&hello[..], &[0, 0, 0, 1, 0, 0, 0, 0], b"?"].concat(),
    );
    assert_eq!(refused, [0, 0, 0, 1, 0, 0, 0, 0, 1]);
    assert_eq!(echo.ran.load(Ordering::SeqCst), 0);
    assert_eq!(client(&server).call(b"a").unwrap(), b"aA");
}

#[test]
fn test_server_login_one_byte_at_a_time_is_cut_off_in_time() {
    let (server, _) = start(limits());
    let mut stream = TcpStream::connect(server.address()).unwrap();
    let begin = Instant::now();
    for byte in b"callnet1".iter().chain([&0; 100]) {
        if stream.write_all(&[*byte]).is_err() {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        begin.elapsed() < Duration::from_secs(1),
        "{:?}",
        begin.elapsed()
    );
}

/// Someone asks for a lot and reads nothing. Others must not notice, and the line must end.
#[test]
fn test_server_caller_that_never_reads_holds_up_nobody() {
    let (server, echo) = start(limits());
    let mut stream = TcpStream::connect(server.address()).unwrap();
    stream
        .write_all(&[&b"callnet1"[..], &[0, 0, 0, 6, 0, 0, 0, 0], b"user B"].concat())
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let body = vec![b'x'; 900_000];
    let header = [&900_000_u32.to_be_bytes()[..], &[0, 0, 0, 1]].concat();
    let greedy = thread::spawn(move || {
        let mut sent = 0;
        while stream
            .write_all(&header)
            .and_then(|()| stream.write_all(&body))
            .is_ok()
        {
            sent += 1;
            assert!(sent < 2000, "the server takes requests without end");
        }
        sent
    });
    let client = client(&server);
    let begin = Instant::now();
    while !greedy.is_finished() {
        let one = Instant::now();
        assert_eq!(client.call(b"a").unwrap(), b"aA");
        assert!(
            one.elapsed() < Duration::from_secs(1),
            "{:?}",
            one.elapsed()
        );
        assert!(
            begin.elapsed() < Duration::from_secs(20),
            "the line never ended"
        );
    }
    assert!(greedy.join().unwrap() > 0 && echo.ran.load(Ordering::SeqCst) > 0);
}

#[test]
fn test_server_silent_line_is_closed_but_not_while_it_works() {
    let mut config = limits();
    config.idle_time = Duration::from_millis(100);
    let (server, _) = start(config);
    let client = client(&server);
    assert_eq!(client.call(b"slow").unwrap(), b"wolsA"); // 300 ms of work, 100 ms allowed silence
    thread::sleep(Duration::from_millis(250));
    assert_eq!(client.call(b"a").unwrap(), b"aA"); // on a new line
}

/// The server goes away again and again while calls are made. No request runs twice, and an
/// answer always means that it ran.
#[test]
fn test_call_runs_at_most_once_while_servers_come_and_go() {
    struct Count(Arc<Vec<AtomicU32>>);
    impl Service for Count {
        type Caller = ();
        fn login(&self, _: &[u8], _: SocketAddr) -> Option<()> {
            Some(())
        }
        fn answer(&self, _: &(), request: Vec<u8>) -> Vec<u8> {
            let n = u32::from_be_bytes(request.try_into().unwrap()) as usize;
            let _ = self.0.get(n).unwrap().fetch_add(1, Ordering::SeqCst);
            vec![1]
        }
    }
    const EACH: usize = 4000;
    let counts: Arc<Vec<AtomicU32>> = Arc::new((0..8 * EACH).map(|_| AtomicU32::new(0)).collect());
    let first = Server::start("127.0.0.1:0", Count(counts.clone()), limits()).unwrap();
    let address = first.address();
    let client = client(&first);
    let (finished, start) = (AtomicUsize::new(0), Barrier::new(9));
    let (mut lost, mut server) = (0, Some(first));
    thread::scope(|scope| {
        let callers: Vec<_> = (0..8)
            .map(|thread| {
                let (client, counts, finished, start) = (&client, &counts, &finished, &start);
                scope.spawn(move || {
                    let _ = start.wait();
                    let mut lost = 0;
                    for n in thread * EACH..(thread + 1) * EACH {
                        let result = client.call(&u32::try_from(n).unwrap().to_be_bytes());
                        let ran = counts.get(n).unwrap().load(Ordering::SeqCst);
                        match result {
                            Ok(_) => assert_eq!(ran, 1),
                            Err(error) if error.may_have_run() => lost += 1,
                            Err(_) => {
                                assert_eq!(ran, 0);
                                thread::sleep(Duration::from_millis(1));
                            }
                        }
                    }
                    let _ = finished.fetch_add(1, Ordering::SeqCst);
                    lost
                })
            })
            .collect();
        let _ = start.wait();
        while finished.load(Ordering::SeqCst) < 8 {
            thread::sleep(Duration::from_millis(15));
            drop(server.take());
            server = Some(Server::start(address, Count(counts.clone()), limits()).unwrap());
        }
        lost = callers.into_iter().map(|c| c.join().unwrap()).sum();
    });
    assert!(counts.iter().all(|n| n.load(Ordering::SeqCst) <= 1));
    let ran = counts
        .iter()
        .filter(|n| n.load(Ordering::SeqCst) == 1)
        .count();
    assert!(ran > EACH, "{ran} ran, {lost} lost");
}
