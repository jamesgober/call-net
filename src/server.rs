use std::{
    collections::{HashMap, VecDeque},
    io::{self, BufReader, Read},
    net::{Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, Sender, channel, sync_channel},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use crate::frame::{
    self, FULL, HELLO, LOOK_UP, MAX_LOGIN, PIECE, UNKNOWN_LOGIN, Until, WELCOME, later,
};

/// How long a caller may take to hang up after the server said its last word.
const GOODBYE: Duration = Duration::from_secs(1);
/// How long a stopping server tries to wake the thread that waits for connections.
const KNOCKING: Duration = Duration::from_secs(5);
/// How long a connection that is turned away may take to read why.
const TURN_AWAY: Duration = Duration::from_millis(200);

/// What a server does with its requests. It is called from many threads at once.
pub trait Service: Send + Sync + 'static {
    /// What is known about a connection after its login, for example whose it is.
    type Caller: Send + Sync + 'static;

    /// Checks a login from this address. `None` refuses the connection. Compare secrets in
    /// constant time.
    fn login(&self, login: &[u8], from: SocketAddr) -> Option<Self::Caller>;

    /// Answers one request. When it panics, the connection is closed without an answer, and the
    /// server goes on. An answer longer than [`ServerConfig::max_message`] also closes it.
    fn answer(&self, caller: &Self::Caller, request: Vec<u8>) -> Vec<u8>;
}

/// The limits of a server.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ServerConfig {
    /// Threads that answer requests. This many can be answered at the same moment. Default: 64.
    pub workers: usize,
    /// Of those, how many may work for one connection. A busy connection always leaves at least
    /// one for the others, if there is more than one. Default: 48.
    pub max_running: usize,
    /// Connections at once, those still logging in included. Each has two threads. Default: 256.
    pub max_connections: usize,
    /// Requests of one connection that are not answered yet. After that the server stops reading
    /// from it until some are. Default: 256.
    pub max_waiting: usize,
    /// Memory for the requests and answers of one connection. Past it the server stops reading
    /// from that connection and starts no more work for it. What is running already can go past
    /// it. Default: 64 MiB.
    pub max_waiting_bytes: usize,
    /// The longest request and answer in bytes. Default: 8 MiB.
    pub max_message: usize,
    /// The time a new connection has to log in. Default: 5 seconds.
    pub login_time: Duration,
    /// A connection that sends nothing for this long is closed, unless a request of it is being
    /// answered. Default: 10 minutes.
    pub idle_time: Duration,
    /// A caller that takes no byte of its answers for this long is cut off. Default: 30 seconds.
    pub write_time: Duration,
    /// When the server stops, callers that are still reading their answers after this long are
    /// cut off. Default: 30 seconds.
    pub stop_time: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            workers: 64,
            max_running: 48,
            max_connections: 256,
            max_waiting: 256,
            max_waiting_bytes: 64 * 1024 * 1024,
            max_message: 8 * 1024 * 1024,
            login_time: Duration::from_secs(5),
            idle_time: Duration::from_secs(600),
            write_time: Duration::from_secs(30),
            stop_time: Duration::from_secs(30),
        }
    }
}

/// A running server. Dropping it stops it.
#[derive(Debug)]
pub struct Server {
    address: SocketAddr,
    stop: Arc<dyn Stop>,
    accept: Option<JoinHandle<()>>,
    workers: Vec<JoinHandle<()>>,
}

impl Server {
    /// Listens on `address` and starts answering. Port 0 picks a free one, see
    /// [`Server::address`].
    ///
    /// # Errors
    /// When the address is taken or not allowed, or the system gives no threads.
    pub fn start<S: Service>(
        address: impl ToSocketAddrs,
        service: S,
        mut config: ServerConfig,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(address)?;
        let address = listener.local_addr()?;
        let workers = config.workers.max(1);
        let most = workers.saturating_sub(1).max(1);
        config.max_running = config.max_running.clamp(1, most);
        let shared = Arc::new(Shared {
            service,
            config,
            jobs: Mutex::default(),
            job_came: Condvar::new(),
            stopping: AtomicBool::new(false),
            deaf: AtomicBool::new(false),
            lines: Mutex::default(),
            line_closed: Condvar::new(),
        });
        let mut server = Self {
            address,
            stop: shared.clone(),
            accept: None,
            workers: Vec::new(),
        };
        // When a thread cannot start, dropping `server` stops those that did.
        for _ in 0..workers {
            let shared = Arc::clone(&shared);
            let worker = thread::Builder::new().name("call-net work".into());
            server.workers.push(worker.spawn(move || shared.work())?);
        }
        let accept = thread::Builder::new().name("call-net accept".into());
        server.accept = Some(accept.spawn(move || Shared::accept(&shared, &listener))?);
        Ok(server)
    }

    /// Where it listens.
    #[must_use]
    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    /// Takes no more requests, answers those it has, and returns when all of that is done.
    /// Dropping the server does the same. It waits for [`Service`] however long that takes, and for slow callers up to [`ServerConfig::stop_time`].
    pub fn stop(self) {
        drop(self);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.begin();
        if let Some(accept) = self.accept.take() {
            let mut knock = self.address;
            match knock {
                SocketAddr::V4(a) if a.ip().is_unspecified() => {
                    knock.set_ip(Ipv4Addr::LOCALHOST.into());
                }
                SocketAddr::V6(a) if a.ip().is_unspecified() => {
                    knock.set_ip(Ipv6Addr::LOCALHOST.into());
                }
                _ => {}
            }
            // Wakes the thread that waits for connections. One knock can fail, for example when
            // the system has no sockets left.
            let end = later(KNOCKING);
            while !self.stop.deaf() && Instant::now() < end {
                drop(TcpStream::connect_timeout(
                    &knock,
                    Duration::from_millis(500),
                ));
                thread::sleep(Duration::from_millis(5));
            }
            // When the address itself is gone, no knock arrives. Then that thread is left behind.
            // It takes no connection any more.
            if self.stop.deaf() {
                drop(accept.join());
            }
        }
        self.stop.lines_done();
        self.stop.finish();
        for worker in self.workers.drain(..) {
            drop(worker.join());
        }
    }
}

trait Stop: Send + Sync + core::fmt::Debug {
    fn begin(&self);
    fn deaf(&self) -> bool;
    /// Waits for the connections, and cuts them off after the stop time.
    fn lines_done(&self);
    fn finish(&self);
}

struct Shared<S: Service> {
    service: S,
    config: ServerConfig,
    jobs: Mutex<Jobs<S::Caller>>,
    job_came: Condvar,
    stopping: AtomicBool,
    /// No connection is taken any more.
    deaf: AtomicBool,
    lines: Mutex<Lines>,
    line_closed: Condvar,
}

/// The work of all connections. They take turns, so that one with many requests does not hold up
/// the others.
struct Jobs<C> {
    lines: HashMap<u64, Queue<C>>,
    /// The connections with work that may start now, each once.
    turns: VecDeque<u64>,
    finished: bool,
}

/// What one connection has asked for.
struct Queue<C> {
    waiting: VecDeque<Job<C>>,
    running: usize,
    /// Requests whose answer has not been handed to the system yet.
    open: usize,
    /// Bytes of those requests and their answers.
    bytes: usize,
    in_turns: bool,
}

struct Job<C> {
    call: u32,
    request: Vec<u8>,
    line: Arc<Line<C>>,
    answers: Sender<Done>,
}

/// An answer on its way out.
struct Done {
    call: u32,
    answer: Vec<u8>,
    bytes: usize,
}

/// One connection.
struct Line<C> {
    number: u64,
    caller: C,
    stream: TcpStream,
    /// Goes with the lock on `Jobs`.
    room: Condvar,
}

impl<C> Line<C> {
    fn close(&self) {
        // Fails when it is closed already.
        drop(self.stream.shutdown(Shutdown::Both));
    }
}

impl<C> Default for Jobs<C> {
    fn default() -> Self {
        Self {
            lines: HashMap::new(),
            turns: VecDeque::new(),
            finished: false,
        }
    }
}

impl<C> Default for Queue<C> {
    fn default() -> Self {
        Self {
            waiting: VecDeque::new(),
            running: 0,
            open: 0,
            bytes: 0,
            in_turns: false,
        }
    }
}

impl<C> Jobs<C> {
    /// Gives this connection a turn if it has work and may run more. `true` when a worker has to
    /// be woken.
    fn offer(&mut self, number: u64, config: &ServerConfig) -> bool {
        let Some(queue) = self.lines.get_mut(&number) else {
            return false;
        };
        // When nothing but its own waiting requests takes the memory, one has to run, or it would
        // wait for ever.
        let only_waiting = queue.open == queue.waiting.len();
        let room = queue.bytes <= config.max_waiting_bytes || only_waiting;
        let may = queue.running < config.max_running && room;
        if queue.in_turns || queue.waiting.is_empty() || !may {
            return false;
        }
        queue.in_turns = true;
        self.turns.push_back(number);
        true
    }

    fn take(&mut self, config: &ServerConfig) -> Option<Job<C>> {
        let number = self.turns.pop_front()?;
        let queue = self.lines.get_mut(&number)?;
        queue.in_turns = false;
        let job = queue.waiting.pop_front()?;
        queue.running = queue.running.saturating_add(1);
        let _more: bool = self.offer(number, config);
        Some(job)
    }
}

#[derive(Default)]
struct Lines {
    next: u64,
    open: HashMap<u64, TcpStream>,
}

/// A panic cannot leave any of this half changed, because each change is one step.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn wait<'a, T>(signal: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    signal.wait(guard).unwrap_or_else(PoisonError::into_inner)
}

impl<S: Service> core::fmt::Debug for Shared<S> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Shared")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<S: Service> Stop for Shared<S> {
    fn begin(&self) {
        // Each connection looks at this several times a second. What was read already is still
        // answered.
        self.stopping.store(true, Ordering::SeqCst);
    }

    fn deaf(&self) -> bool {
        self.deaf.load(Ordering::SeqCst)
    }

    fn lines_done(&self) {
        let end = later(self.config.stop_time);
        let mut lines = lock(&self.lines);
        while !lines.open.is_empty() {
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                for stream in lines.open.values() {
                    drop(stream.shutdown(Shutdown::Both));
                }
                lines = wait(&self.line_closed, lines);
            } else {
                let waited = self.line_closed.wait_timeout(lines, left);
                lines = waited.unwrap_or_else(PoisonError::into_inner).0;
            }
        }
    }

    fn finish(&self) {
        lock(&self.jobs).finished = true;
        self.job_came.notify_all();
    }
}

impl<S: Service> Shared<S> {
    fn accept(shared: &Arc<Self>, listener: &TcpListener) {
        // Turning a connection away takes a moment, and must not hold up the next one.
        let (away, turned) = sync_channel::<TcpStream>(16);
        let refuser = thread::Builder::new().name("call-net refuse".into());
        // Without this thread they are closed without a word.
        drop(refuser.spawn(move || {
            for stream in turned {
                // Who does not want to know is not told.
                drop(refuse(&stream, FULL));
            }
        }));
        loop {
            let accepted = listener.accept();
            if shared.stopping.load(Ordering::SeqCst) {
                break;
            }
            let Ok((stream, from)) = accepted else {
                // Out of sockets, or the caller left already. Waiting a little keeps this from
                // spinning while the system has none to give.
                thread::sleep(Duration::from_millis(5));
                continue;
            };
            let Some(number) = shared.enter(&stream) else {
                drop(away.try_send(stream));
                continue;
            };
            let shared = Arc::clone(shared);
            let line = thread::Builder::new().name("call-net read".into());
            let leave = Leave { shared, number };
            // When no thread starts, the closure is dropped, and `leave` with it.
            drop(line.spawn(move || {
                // Whatever went wrong, the connection is over, and the caller sees that.
                drop(leave.shared.serve(stream, number, from));
                drop(leave);
            }));
        }
        shared.deaf.store(true, Ordering::SeqCst);
    }

    /// Counts a connection. `None` when there are too many.
    fn enter(&self, stream: &TcpStream) -> Option<u64> {
        let copy = stream.try_clone().ok()?;
        let mut lines = lock(&self.lines);
        if lines.open.len() >= self.config.max_connections {
            return None;
        }
        let number = lines.next;
        lines.next = number.wrapping_add(1);
        drop(lines.open.insert(number, copy));
        Some(number)
    }

    fn serve(&self, stream: TcpStream, number: u64, from: SocketAddr) -> io::Result<()> {
        stream.set_nodelay(true)?;
        stream.set_write_timeout(Some(self.config.write_time))?;
        let mut first = Until {
            stream: &stream,
            end: later(self.config.login_time),
            stop: Some(&self.stopping),
        };
        let mut hello = [0; 8];
        first.read_exact(&mut hello)?;
        if hello != HELLO {
            return Ok(());
        }
        let Some(login) = frame::read(&mut first, MAX_LOGIN)? else {
            return Ok(());
        };
        let known = catch_unwind(AssertUnwindSafe(|| self.service.login(&login.body, from)));
        let Ok(Some(caller)) = known else {
            return refuse(&stream, UNKNOWN_LOGIN);
        };
        send_status(&stream, WELCOME)?;
        stream.set_read_timeout(Some(LOOK_UP))?;
        let line = Arc::new(Line {
            number,
            caller,
            stream: stream.try_clone()?,
            room: Condvar::new(),
        });
        // No worker ever waits for a slow caller. How much can be in here is limited by how much
        // is read from that caller.
        let (answers, ready) = channel();
        let result = thread::scope(|scope| {
            let writer = thread::Builder::new().name("call-net write".into());
            let writer = writer.spawn_scoped(scope, || {
                if self.write(&line, &ready).is_err() {
                    line.close();
                    // Keep counting, so that the reading thread does not wait for ever.
                    for done in ready {
                        self.done(&line, done.bytes);
                    }
                }
            });
            let result = writer.and_then(|_| self.read(&line, &stream, answers));
            // While stopping, a request cut in half is dropped, and the answers still go out.
            if result.is_err() && !self.stopping.load(Ordering::SeqCst) {
                line.close();
            }
            result
        });
        if self.stopping.load(Ordering::SeqCst) {
            // Closing with unread bytes would throw away answers that are still on their way.
            stream.shutdown(Shutdown::Write)?;
            drain(&stream, GOODBYE)?;
        }
        result
    }

    /// Hands out requests until the caller closes the line or breaks a rule.
    fn read(
        &self,
        line: &Arc<Line<S::Caller>>,
        stream: &TcpStream,
        answers: Sender<Done>,
    ) -> io::Result<()> {
        let from = Patient {
            stream,
            shared: self,
            number: line.number,
            heard: Instant::now(),
        };
        let mut from = BufReader::with_capacity(PIECE, from);
        while let Some(frame) = frame::read(&mut from, self.config.max_message)? {
            if frame.call == 0 {
                // Kept free for a later version.
                return Err(io::ErrorKind::InvalidData.into());
            }
            let bytes = frame.body.len();
            let mut jobs = lock(&self.jobs);
            loop {
                let queue = jobs.lines.entry(line.number).or_default();
                let total = queue.bytes.saturating_add(bytes);
                let fits = total <= self.config.max_waiting_bytes || queue.open == 0;
                if queue.open < self.config.max_waiting.max(1) && fits {
                    queue.open = queue.open.saturating_add(1);
                    queue.bytes = total;
                    queue.waiting.push_back(Job {
                        call: frame.call,
                        request: frame.body,
                        line: Arc::clone(line),
                        answers: answers.clone(),
                    });
                    break;
                }
                jobs = wait(&line.room, jobs);
            }
            if jobs.offer(line.number, &self.config) {
                drop(jobs);
                self.job_came.notify_one();
            }
        }
        Ok(())
    }

    /// An answer is out, or never will be.
    fn done(&self, line: &Line<S::Caller>, bytes: usize) {
        let mut jobs = lock(&self.jobs);
        if let Some(queue) = jobs.lines.get_mut(&line.number) {
            queue.open = queue.open.saturating_sub(1);
            queue.bytes = queue.bytes.saturating_sub(bytes);
        }
        let wake = jobs.offer(line.number, &self.config);
        drop(jobs);
        line.room.notify_one();
        if wake {
            self.job_came.notify_one();
        }
    }

    fn work(&self) {
        loop {
            let mut jobs = lock(&self.jobs);
            let job = loop {
                if let Some(job) = jobs.take(&self.config) {
                    // There may be work for another one as well.
                    if !jobs.turns.is_empty() {
                        self.job_came.notify_one();
                    }
                    break job;
                }
                if jobs.finished {
                    return;
                }
                jobs = wait(&self.job_came, jobs);
            };
            drop(jobs);
            let Job {
                call,
                request,
                line,
                answers,
            } = job;
            let asked = request.len();
            let answer = catch_unwind(AssertUnwindSafe(|| {
                self.service.answer(&line.caller, request)
            }));
            let mut jobs = lock(&self.jobs);
            if let Some(queue) = jobs.lines.get_mut(&line.number) {
                queue.running = queue.running.saturating_sub(1);
                queue.bytes = queue
                    .bytes
                    .saturating_add(answer.as_ref().map_or(0, Vec::len));
            }
            let wake = jobs.offer(line.number, &self.config);
            drop(jobs);
            if wake {
                self.job_came.notify_one();
            }
            if let Ok(answer) = answer {
                let bytes = asked.saturating_add(answer.len());
                // The other end is there for as long as this one is.
                drop(answers.send(Done {
                    call,
                    answer,
                    bytes,
                }));
            } else {
                line.close();
                self.done(&line, asked);
            }
        }
    }

    fn write(&self, line: &Line<S::Caller>, ready: &Receiver<Done>) -> io::Result<()> {
        let mut out = Vec::with_capacity(PIECE);
        while let Ok(first) = ready.recv() {
            let mut next = Some(first);
            // Everything that is ready goes out together.
            while let Some(done) = next {
                let result = self.write_one(line, &done, &mut out);
                self.done(line, done.bytes);
                result?;
                next = ready.try_recv().ok();
            }
            frame::send(&line.stream, &out)?;
            out.clear();
        }
        Ok(())
    }

    /// Adds a small answer to `out`. A long one is sent, with everything before it.
    fn write_one(&self, line: &Line<S::Caller>, done: &Done, out: &mut Vec<u8>) -> io::Result<()> {
        let header = frame::header(done.call, &done.answer)
            .filter(|_| done.answer.len() <= self.config.max_message)
            .ok_or_else(|| io::Error::other("an answer is too long"))?;
        out.extend_from_slice(&header);
        if out.len().saturating_add(done.answer.len()) <= PIECE {
            out.extend_from_slice(&done.answer);
            return Ok(());
        }
        frame::send(&line.stream, out)?;
        out.clear();
        frame::send(&line.stream, &done.answer)
    }
}

/// Takes a connection off the list when its thread ends, however that happens.
struct Leave<S: Service> {
    shared: Arc<Shared<S>>,
    number: u64,
}

impl<S: Service> Drop for Leave<S> {
    fn drop(&mut self) {
        drop(lock(&self.shared.jobs).lines.remove(&self.number));
        drop(lock(&self.shared.lines).open.remove(&self.number));
        self.shared.line_closed.notify_all();
    }
}

/// Reads from a connection, and looks up several times a second to see whether the server is
/// stopping. Silence is only an end when no answer is being worked on.
struct Patient<'a, S: Service> {
    stream: &'a TcpStream,
    shared: &'a Shared<S>,
    number: u64,
    heard: Instant,
}

impl<S: Service> Patient<'_, S> {
    fn is_owed(&self) -> bool {
        let jobs = lock(&self.shared.jobs);
        jobs.lines.get(&self.number).is_some_and(|q| q.open > 0)
    }
}

impl<S: Service> Read for Patient<'_, S> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        loop {
            let result = self.stream.read(out);
            if self.shared.stopping.load(Ordering::SeqCst) {
                // What came before still counts. A caller that goes on sending is not heard.
                return Ok(0);
            }
            match result {
                Err(err) if frame::is_silence(&err) => {
                    if self.is_owed() {
                        self.heard = Instant::now();
                    } else if self.heard.elapsed() >= self.shared.config.idle_time {
                        return Err(err);
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                other => {
                    self.heard = Instant::now();
                    return other;
                }
            }
        }
    }
}

fn send_status(stream: &TcpStream, status: u8) -> io::Result<()> {
    frame::send(stream, &[0, 0, 0, 1, 0, 0, 0, 0, status])
}

/// Reads what is left and throws it away, until the other side hangs up or the time is over.
fn drain(stream: &TcpStream, time: Duration) -> io::Result<()> {
    let mut rest = [0; 4096];
    let mut from = Until {
        stream,
        end: later(time),
        stop: None,
    };
    while from.read(&mut rest)? > 0 {}
    Ok(())
}

/// Says no, and closes the line. The short wait lets the other side read the answer: closing
/// with unread bytes would throw it away.
fn refuse(stream: &TcpStream, status: u8) -> io::Result<()> {
    stream.set_write_timeout(Some(TURN_AWAY))?;
    send_status(stream, status)?;
    stream.shutdown(Shutdown::Write)?;
    drain(stream, TURN_AWAY)
}
