use std::{
    collections::HashMap,
    fmt,
    io::{self, BufReader, ErrorKind, Read},
    net::{Shutdown, TcpStream, ToSocketAddrs},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        mpsc::{RecvTimeoutError, SyncSender, sync_channel},
    },
    thread,
    time::{Duration, Instant},
};

use crate::{
    Error,
    frame::{self, FULL, HELLO, LOOK_UP, PIECE, UNKNOWN_LOGIN, Until, WELCOME, later},
};

/// The limits of a client.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ClientConfig {
    /// The time one connection attempt may take, the login included. Looking up a name comes on
    /// top, and takes as long as the system needs. Default: 5 seconds.
    pub connect_time: Duration,
    /// The time from when a request is sent to its answer. Sending a large one comes on top.
    /// Default: 30 seconds.
    pub answer_time: Duration,
    /// The longest request and answer in bytes. Default: 8 MiB.
    pub max_message: usize,
    /// After this long without a call, the next one uses a new connection. Keep it well below
    /// the server's idle time, or a call can meet the server just as it hangs up. Default: 4
    /// minutes.
    pub fresh_time: Duration,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            connect_time: Duration::from_secs(5),
            answer_time: Duration::from_secs(30),
            max_message: 8 * 1024 * 1024,
            fresh_time: Duration::from_secs(240),
        }
    }
}

/// Calls made while an attempt to connect was failing get its result, instead of each waiting
/// for an attempt of their own.
const SAME_FAILURE: Duration = Duration::from_millis(50);

/// Calls a server from any number of threads, over one connection.
///
/// The connection is made by the first call, and made again by the first call after it broke. It
/// counts as broken too when a call waited its whole [`ClientConfig::answer_time`] and nothing at
/// all came in meanwhile. Other calls on it then end with [`Error::Lost`].
pub struct Client {
    address: String,
    login: Vec<u8>,
    config: ClientConfig,
    current: Mutex<Current>,
}

/// Leaves out the login, which may be a secret.
impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("address", &self.address)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct Current {
    line: Option<Arc<Line>>,
    used: Option<Instant>,
    failed: Option<(Instant, Error)>,
}

struct Line {
    stream: TcpStream,
    /// When something last came in.
    heard: Mutex<Instant>,
    writing: Mutex<()>,
    calls: Mutex<Calls>,
}

#[derive(Default)]
struct Calls {
    next: u32,
    closed: bool,
    waiting: HashMap<u32, SyncSender<Vec<u8>>>,
}

/// A panic cannot leave any of this half changed, because each change is one step.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Client {
    /// A client for the server at `address`, such as `"127.0.0.1:7000"`. It does not connect
    /// yet. `login` may be at most 4,096 bytes.
    #[must_use]
    pub fn new(address: impl Into<String>, login: &[u8], config: ClientConfig) -> Self {
        Self {
            address: address.into(),
            login: login.to_vec(),
            config,
            current: Mutex::default(),
        }
    }

    /// Sends one request and waits for its answer. Calls from other threads go on meanwhile.
    ///
    /// # Errors
    /// Any [`Error`]. Ask [`Error::may_have_run`] before sending the same request again.
    pub fn call(&self, request: &[u8]) -> Result<Vec<u8>, Error> {
        if request.len() > self.config.max_message {
            return Err(Error::TooLarge);
        }
        let line = self.line()?;
        let (slot, answer) = sync_channel(1);
        let call = line.enter(slot)?;
        let sent = Instant::now();
        if line.send(call, request).is_err() {
            line.close();
            return Err(Error::Lost);
        }
        let result = answer.recv_timeout(self.config.answer_time);
        // After an answer it is gone already. After a timeout a late answer is thrown away.
        drop(lock(&line.calls).waiting.remove(&call));
        if result == Err(RecvTimeoutError::Timeout) && *lock(&line.heard) < sent {
            // Silent all this time: the other side may be gone without a word.
            line.close();
        }
        result.map_err(|err| match err {
            RecvTimeoutError::Timeout => Error::TimedOut,
            RecvTimeoutError::Disconnected => Error::Lost,
        })
    }

    fn line(&self) -> Result<Arc<Line>, Error> {
        let mut current = lock(&self.current);
        let now = Instant::now();
        let fresh = current
            .used
            .is_some_and(|used| now.saturating_duration_since(used) < self.config.fresh_time);
        if let Some(line) = &current.line {
            let calls = lock(&line.calls);
            let usable = !calls.closed && (fresh || !calls.waiting.is_empty());
            drop(calls);
            if usable {
                let line = Arc::clone(line);
                current.used = Some(now);
                return Ok(line);
            }
        }
        if let Some((when, error)) = &current.failed {
            if now.saturating_duration_since(*when) < SAME_FAILURE {
                return Err(error.clone());
            }
        }
        if let Some(old) = current.line.take() {
            old.close();
        }
        match self.connect() {
            Ok(line) => {
                current.line = Some(Arc::clone(&line));
                current.used = Some(Instant::now());
                current.failed = None;
                Ok(line)
            }
            Err(error) => {
                current.failed = Some((Instant::now(), error.clone()));
                Err(error)
            }
        }
    }

    fn connect(&self) -> Result<Arc<Line>, Error> {
        let not_sent = |err: io::Error| Error::NotSent(Arc::new(err));
        let end = later(self.config.connect_time);
        let mut result = Err(io::Error::new(
            ErrorKind::NotFound,
            "the name has no address",
        ));
        for address in self.address.to_socket_addrs().map_err(not_sent)? {
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            result = TcpStream::connect_timeout(&address, left);
            if result.is_ok() {
                break;
            }
        }
        let stream = result.map_err(not_sent)?;
        let (line, mut from) = self.log_in(stream, end)?;
        let reader = Arc::clone(&line);
        let most = self.config.max_message;
        let thread = thread::Builder::new().name("call-net answers".into());
        drop(
            thread
                .spawn(move || {
                    while let Ok(Some(frame)) = frame::read(&mut from, most) {
                        let slot = lock(&reader.calls).waiting.remove(&frame.call);
                        if let Some(slot) = slot {
                            // It has room for the one answer. Fails when the caller gave up.
                            drop(slot.send(frame.body));
                        }
                    }
                    reader.close();
                })
                .map_err(not_sent)?,
        );
        Ok(line)
    }

    fn log_in(
        &self,
        stream: TcpStream,
        end: Instant,
    ) -> Result<(Arc<Line>, BufReader<Patient>), Error> {
        let try_it = || {
            stream.set_nodelay(true)?;
            stream.set_write_timeout(Some(self.config.answer_time))?;
            let header = frame::header(0, &self.login).unwrap_or_default();
            frame::send(&stream, &[&HELLO[..], &header, &self.login].concat())?;
            let answer = frame::read(
                &mut Until {
                    stream: &stream,
                    end,
                    stop: None,
                },
                1,
            )?;
            stream.set_read_timeout(Some(LOOK_UP))?;
            Ok(answer.and_then(|frame| frame.body.first().copied()))
        };
        let status = try_it().map_err(|err: io::Error| Error::NotSent(Arc::new(err)))?;
        match status {
            Some(WELCOME) => {}
            Some(UNKNOWN_LOGIN) => return Err(Error::Refused),
            Some(FULL) => return Err(Error::Full),
            _ => {
                let err = io::Error::new(ErrorKind::InvalidData, "this is not a call-net server");
                return Err(Error::NotSent(Arc::new(err)));
            }
        }
        let line = Arc::new(Line {
            stream,
            heard: Mutex::new(Instant::now()),
            writing: Mutex::new(()),
            calls: Mutex::default(),
        });
        let from = Patient(Arc::clone(&line));
        Ok((line, BufReader::with_capacity(PIECE, from)))
    }
}

/// Reads from a line until somebody closes it.
struct Patient(Arc<Line>);

impl Read for Patient {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        loop {
            match (&self.0.stream).read(out) {
                Err(err) if frame::is_silence(&err) => {
                    if lock(&self.0.calls).closed {
                        return Ok(0);
                    }
                }
                other => {
                    *lock(&self.0.heard) = Instant::now();
                    return other;
                }
            }
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        if let Some(line) = lock(&self.current).line.take() {
            line.close();
        }
    }
}

impl Line {
    /// Gives the call a number.
    fn enter(&self, slot: SyncSender<Vec<u8>>) -> Result<u32, Error> {
        let mut calls = lock(&self.calls);
        if calls.closed {
            // It broke after `Client::line` looked. Nothing was sent.
            return Err(Error::NotSent(Arc::new(ErrorKind::NotConnected.into())));
        }
        loop {
            calls.next = calls.next.wrapping_add(1);
            let number = calls.next;
            // 0 is the login. A number still waiting after four thousand million others is rare,
            // and is skipped.
            if number != 0 && !calls.waiting.contains_key(&number) {
                drop(calls.waiting.insert(number, slot));
                return Ok(number);
            }
        }
    }

    fn send(&self, call: u32, request: &[u8]) -> io::Result<()> {
        let header = frame::header(call, request).ok_or(ErrorKind::InvalidInput)?;
        let _alone = lock(&self.writing);
        if request.len() <= PIECE {
            return frame::send(&self.stream, &[&header, request].concat());
        }
        frame::send(&self.stream, &header)?;
        frame::send(&self.stream, request)
    }

    /// Ends the line. Every call still waiting learns that its answer will not come.
    fn close(&self) {
        let mut calls = lock(&self.calls);
        calls.closed = true;
        calls.waiting.clear();
        drop(calls);
        // Fails when it is closed already.
        drop(self.stream.shutdown(Shutdown::Both));
    }
}
