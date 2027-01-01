//! The bytes on the line.
//!
//! The client begins with [`HELLO`]. After that both sides send frames: the length of the body
//! in 4 bytes, the number of the call in 4 bytes, both highest byte first, and then the body.
//! Call 0 is the login, and its answer is one byte.

use std::{
    io::{self, ErrorKind, Read, Write},
    net::TcpStream,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

pub(crate) const HELLO: [u8; 8] = *b"callnet1";
pub(crate) const WELCOME: u8 = 0;
pub(crate) const UNKNOWN_LOGIN: u8 = 1;
pub(crate) const FULL: u8 = 2;
pub(crate) const MAX_LOGIN: usize = 4096;
/// The most that is handed to the system at once. The time limit for writing counts for each
/// piece, so a slow reader is not taken for one that stopped.
pub(crate) const PIECE: usize = 64 * 1024;
/// Closing a connection does not wake a thread that reads from it on every system. So reads end
/// this often, to see whether it is over.
pub(crate) const LOOK_UP: Duration = Duration::from_millis(200);

/// The moment this far ahead. A time that is too long to count ends in a year.
pub(crate) fn later(time: Duration) -> Instant {
    let (now, year) = (Instant::now(), Duration::from_secs(31_536_000));
    now.checked_add(time.min(year)).unwrap_or(now)
}

/// Whether a read ended only because its time was over.
pub(crate) fn is_silence(err: &io::Error) -> bool {
    matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

/// Sends all of these bytes.
pub(crate) fn send(mut stream: &TcpStream, bytes: &[u8]) -> io::Result<()> {
    bytes
        .chunks(PIECE)
        .try_for_each(|piece| stream.write_all(piece))
}

pub(crate) struct Frame {
    pub(crate) call: u32,
    pub(crate) body: Vec<u8>,
}

/// The header. `None` when the body is longer than a frame can say.
pub(crate) fn header(call: u32, body: &[u8]) -> Option<[u8; 8]> {
    let [a, b, c, d] = u32::try_from(body.len()).ok()?.to_be_bytes();
    let [e, f, g, h] = call.to_be_bytes();
    Some([a, b, c, d, e, f, g, h])
}

/// Reads one frame. `None` when the other side closed the line between two frames.
pub(crate) fn read(from: &mut impl Read, most: usize) -> io::Result<Option<Frame>> {
    let mut header = [0; 8];
    let mut got = 0;
    while let Some(rest) = header.get_mut(got..).filter(|rest| !rest.is_empty()) {
        match from.read(rest) {
            Ok(0) if got == 0 => return Ok(None),
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(n) => got = got.saturating_add(n),
            Err(err) if err.kind() == ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    let [a, b, c, d, e, f, g, h] = header;
    let length = usize::try_from(u32::from_be_bytes([a, b, c, d]))
        .ok()
        .filter(|length| *length <= most)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "a frame is too long"))?;
    // Grows with what arrives, so a promised length alone takes no memory.
    let mut body = Vec::with_capacity(length.min(64 * 1024));
    let wanted = u64::try_from(length).unwrap_or(u64::MAX);
    if from.by_ref().take(wanted).read_to_end(&mut body)? < length {
        return Err(ErrorKind::UnexpectedEof.into());
    }
    Ok(Some(Frame {
        call: u32::from_be_bytes([e, f, g, h]),
        body,
    }))
}

/// Reads from a stream until a fixed time, however slowly the bytes come, or until `stop` is set.
pub(crate) struct Until<'a> {
    pub(crate) stream: &'a TcpStream,
    pub(crate) end: Instant,
    pub(crate) stop: Option<&'a AtomicBool>,
}

impl Read for Until<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        loop {
            let left = self.end.saturating_duration_since(Instant::now());
            let stopped = self.stop.is_some_and(|stop| stop.load(Ordering::SeqCst));
            if left.is_zero() || stopped {
                return Err(ErrorKind::TimedOut.into());
            }
            // Zero would mean "wait for ever".
            let time = left.clamp(Duration::from_millis(1), LOOK_UP);
            self.stream.set_read_timeout(Some(time))?;
            match self.stream.read(out) {
                Err(err) if is_silence(&err) => {}
                other => return other,
            }
        }
    }
}
