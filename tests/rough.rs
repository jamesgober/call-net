//! Callers that behave badly, and moments that are hard to get right. Each of these once failed.

#![allow(
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

use std::{
    env,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use call_net::{Client, ClientConfig, Error, Server, ServerConfig, Service};

const BIG: usize = 4_000_000;
/// How many requests that begin with `c` were answered.
static COUNTED: AtomicUsize = AtomicUsize::new(0);

/// `s` takes half a second, `B` has a big answer, and the rest comes back at once.
struct Desk;
impl Service for Desk {
    type Caller = ();
    fn login(&self, _: &[u8], _: SocketAddr) -> Option<()> {
        Some(())
    }
    fn answer(&self, (): &(), request: Vec<u8>) -> Vec<u8> {
        match request.first() {
            Some(b'c') => {
                let _before = COUNTED.fetch_add(1, Ordering::SeqCst);
                vec![1; 1_000_000]
            }
            Some(b's') => {
                thread::sleep(ms(500));
                request
            }
            Some(b'B') => vec![1; BIG],
            _ => request,
        }
    }
}

const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn server(change: impl FnOnce(&mut ServerConfig)) -> Server {
    let mut config = ServerConfig::default();
    change(&mut config);
    Server::start("127.0.0.1:0", Desk, config).unwrap()
}

fn client(address: SocketAddr, change: impl FnOnce(&mut ClientConfig)) -> Client {
    let mut config = ClientConfig::default();
    change(&mut config);
    Client::new(address.to_string(), b"x", config)
}

fn frame(call: u32, body: &[u8]) -> Vec<u8> {
    let length = u32::try_from(body.len()).unwrap().to_be_bytes();
    [&length[..], &call.to_be_bytes(), body].concat()
}

const WELCOME: [u8; 9] = [0, 0, 0, 1, 0, 0, 0, 0, 0];

/// Logs in without the client of this crate.
fn by_hand(address: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .write_all(&[&b"callnet1"[..], &frame(0, b"x")].concat())
        .unwrap();
    let mut answer = [0; 9];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(answer, WELCOME);
    stream
}

/// Runs `work` in a thread, and says whether it was done in time.
fn in_time(time: Duration, work: impl FnOnce() + Send + 'static) -> bool {
    let (done, wait) = mpsc::channel();
    let _thread = thread::spawn(move || {
        work();
        done.send(())
    });
    wait.recv_timeout(time).is_ok()
}

#[test]
fn test_stop_while_others_keep_calling_still_answers_what_it_took() {
    for _ in 0..3 {
        let server = server(|_| {});
        let client = client(server.address(), |_| {});
        let _first = client.call(b"a").unwrap();
        let go = AtomicBool::new(true);
        thread::scope(|scope| {
            let slow = scope.spawn(|| client.call(b"slow"));
            for _ in 0..4 {
                let _busy = scope.spawn(|| {
                    while go.load(Ordering::SeqCst) && client.call(b"a").is_ok() {
                        thread::sleep(ms(10));
                    }
                });
            }
            thread::sleep(ms(100));
            server.stop();
            let answer = slow.join().unwrap();
            go.store(false, Ordering::SeqCst);
            assert_eq!(answer.unwrap(), b"slow");
        });
    }
}

#[test]
fn test_stop_caller_that_sends_on_still_gets_its_answer() {
    let server = server(|_| {});
    let mut caller = by_hand(server.address());
    caller.write_all(&frame(1, b"slow")).unwrap();
    thread::sleep(ms(100));
    let stop = thread::spawn(move || server.stop());
    for call in 2..8 {
        thread::sleep(ms(60));
        // It fails when the server is gone already.
        drop(caller.write_all(&frame(call, b"late")));
    }
    let mut answer = [0; 12];
    caller.read_exact(&mut answer).unwrap();
    assert_eq!(answer[8..], *b"slow");
    drop(caller);
    stop.join().unwrap();
}

#[test]
fn test_stop_slow_reader_is_cut_off_after_the_stop_time() {
    let server = server(|config| config.stop_time = ms(700));
    let mut caller = by_hand(server.address());
    for call in 1..9 {
        caller.write_all(&frame(call, b"B")).unwrap();
    }
    thread::sleep(ms(200));
    let _reader = thread::spawn(move || {
        let mut some = vec![0; 16 * 1024];
        while caller.read(&mut some).is_ok_and(|n| n > 0) {
            thread::sleep(ms(50));
        }
    });
    assert!(in_time(ms(5000), move || server.stop()));
}

/// Only the test below starts this, with a setting that lets no thread start.
#[test]
#[ignore = "only another test starts this"]
fn helper_start_without_threads() {
    let config = ServerConfig::default();
    assert!(Server::start("127.0.0.1:0", Desk, config).is_err());
}

#[test]
fn test_start_without_threads_fails_instead_of_hanging() {
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["helper_start_without_threads", "--exact", "--ignored"])
        .arg("--test-threads=1")
        .env("RUST_MIN_STACK", (1_u64 << 46).to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    for _ in 0..200 {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success());
            return;
        }
        thread::sleep(ms(50));
    }
    child.kill().unwrap();
    panic!("it hangs");
}

#[test]
fn test_answer_busy_connection_leaves_room_for_others() {
    let server = server(|_| {});
    let mut busy = by_hand(server.address());
    for call in 1..257 {
        busy.write_all(&frame(call, b"slow")).unwrap();
    }
    thread::sleep(ms(50));
    let other = client(server.address(), |_| {});
    let begin = Instant::now();
    let _answer = other.call(b"a").unwrap();
    assert!(begin.elapsed() < ms(300), "{:?}", begin.elapsed());
}

#[test]
fn test_answer_small_memory_limit_still_answers_everything() {
    let server = server(|config| config.max_waiting_bytes = 100);
    let client = client(server.address(), |_| {});
    thread::scope(|scope| {
        for _ in 0..16 {
            let _caller = scope.spawn(|| {
                for size in [1, 90, 5000] {
                    assert_eq!(client.call(&vec![b'x'; size]).unwrap().len(), size);
                }
                assert_eq!(client.call(b"B").unwrap().len(), BIG);
            });
        }
    });
}

#[test]
fn test_answer_steady_reader_is_not_cut_off() {
    let server = server(|config| config.write_time = ms(500));
    let mut caller = by_hand(server.address());
    for call in 1..4 {
        caller.write_all(&frame(call, b"B")).unwrap();
    }
    let (mut some, mut got) = (vec![0; 64 * 1024], 0);
    while got < 3 * (BIG + 8) {
        thread::sleep(ms(10));
        let n = caller.read(&mut some).unwrap();
        assert!(n > 0, "cut off after {got}");
        got += n;
    }
}

#[test]
fn test_connect_strangers_turned_away_slowly_hold_up_nobody() {
    let server = server(|config| config.max_connections = 1);
    let address = server.address();
    let first = by_hand(address);
    for _ in 0..10 {
        let mut stranger = TcpStream::connect(address).unwrap();
        let _drip = thread::spawn(move || {
            while stranger.write_all(b"z").is_ok() {
                thread::sleep(ms(40));
            }
        });
    }
    thread::sleep(ms(50));
    drop(first);
    thread::sleep(ms(50));
    let begin = Instant::now();
    let _answer = client(address, |_| {}).call(b"a").unwrap();
    assert!(begin.elapsed() < ms(500), "{:?}", begin.elapsed());
}

#[test]
fn test_config_longest_times_mean_no_limit() {
    let server = server(|config| {
        config.login_time = Duration::MAX;
        config.idle_time = Duration::MAX;
        config.write_time = Duration::MAX;
        config.stop_time = Duration::MAX;
    });
    let client = client(server.address(), |config| {
        config.connect_time = Duration::MAX;
        config.answer_time = Duration::MAX;
        config.fresh_time = Duration::MAX;
    });
    assert_eq!(client.call(b"a").unwrap(), b"a");
}

#[test]
fn test_client_debug_leaves_out_the_login() {
    let client = Client::new("127.0.0.1:1", b"hunter2", ClientConfig::default());
    let text = format!("{client:?}");
    assert!(text.contains("127.0.0.1:1") && !text.contains("104, 117") && !text.contains("hunter"));
}

/// Passes everything on, and swallows the first connection once `dead` is set.
fn proxy(to: SocketAddr, dead: &Arc<AtomicBool>, made: &Arc<AtomicUsize>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (dead, made) = (Arc::clone(dead), Arc::clone(made));
    let _proxy = thread::spawn(move || {
        for from in listener.incoming() {
            let first = made.fetch_add(1, Ordering::SeqCst) == 0;
            let (from, to) = (from.unwrap(), TcpStream::connect(to).unwrap());
            let back = (to.try_clone().unwrap(), from.try_clone().unwrap());
            for (mut from, mut to) in [(from, to), back] {
                let dead = Arc::clone(&dead);
                let _pipe = thread::spawn(move || {
                    let mut some = [0; 4096];
                    while let Ok(n) = from.read(&mut some) {
                        if n == 0 {
                            break;
                        }
                        if first && dead.load(Ordering::SeqCst) {
                            continue;
                        }
                        if to.write_all(&some[..n]).is_err() {
                            break;
                        }
                    }
                });
            }
        }
    });
    address
}

#[test]
fn test_client_silent_connection_is_replaced() {
    let server = server(|_| {});
    let (dead, made) = (Arc::default(), Arc::default());
    let client = client(proxy(server.address(), &dead, &made), |config| {
        config.answer_time = ms(300);
    });
    assert_eq!(client.call(b"a").unwrap(), b"a");
    dead.store(true, Ordering::SeqCst);
    assert!(matches!(client.call(b"a"), Err(Error::TimedOut)));
    assert_eq!(client.call(b"a").unwrap(), b"a");
    assert_eq!(made.load(Ordering::SeqCst), 2);
}

/// The other side keeps the connection open, and the client still lets go of it: it is closed
/// for both when the thread that reads from it ends.
#[test]
fn test_client_dropped_ends_its_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let other = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut hello = [0; 17];
        stream.read_exact(&mut hello).unwrap();
        stream.write_all(&WELCOME).unwrap();
        let mut rest = Vec::new();
        stream.set_read_timeout(Some(ms(5000))).unwrap();
        // Ends well or with a reset, but not with silence.
        let end = stream.read_to_end(&mut rest);
        assert!(!end.is_err_and(|e| e.kind() == std::io::ErrorKind::TimedOut));
    });
    let client = client(address, |config| config.answer_time = ms(50));
    assert!(matches!(client.call(b"a"), Err(Error::TimedOut)));
    drop(client);
    other.join().unwrap();
}

#[test]
fn test_answer_unread_answers_stop_the_work_at_the_memory_limit() {
    let server = server(|config| config.max_waiting_bytes = 2_000_000);
    let mut caller = by_hand(server.address());
    for call in 1..101 {
        caller.write_all(&frame(call, b"c")).unwrap();
    }
    thread::sleep(ms(600));
    // What the system itself buffers, and the work that was running, come on top.
    let made = COUNTED.load(Ordering::SeqCst);
    assert!((1..60).contains(&made), "{made} answers of 1 MB");
    let (mut some, mut got) = (vec![0; 64 * 1024], 0);
    while got < 100 * 1_000_008 {
        let n = caller.read(&mut some).unwrap();
        assert!(n > 0, "ended after {got}");
        got += n;
    }
}

#[test]
fn test_answer_few_workers_still_leave_one_for_others() {
    let server = server(|config| {
        config.workers = 4;
        config.max_waiting = usize::MAX;
    });
    let mut busy = by_hand(server.address());
    for call in 1..20 {
        busy.write_all(&frame(call, b"slow")).unwrap();
    }
    thread::sleep(ms(50));
    let other = client(server.address(), |_| {});
    let begin = Instant::now();
    assert_eq!(other.call(b"a").unwrap(), b"a");
    assert!(begin.elapsed() < ms(300), "{:?}", begin.elapsed());
}

#[test]
fn test_stop_stranger_that_never_logs_in_is_not_waited_for() {
    let server = server(|config| {
        config.login_time = Duration::MAX;
        config.stop_time = Duration::MAX;
    });
    let stranger = TcpStream::connect(server.address()).unwrap();
    thread::sleep(ms(50));
    assert!(in_time(ms(2000), move || server.stop()));
    drop(stranger);
}

#[test]
fn test_call_number_of_the_login_is_refused_later() {
    let server = server(|_| {});
    let mut caller = by_hand(server.address());
    caller.write_all(&frame(0, b"a")).unwrap();
    let end = caller.read(&mut [0; 1]);
    assert!(matches!(end, Ok(0) | Err(_)));
}
