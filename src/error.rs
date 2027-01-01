use core::fmt;
use std::{io, sync::Arc};

/// Why a call has no answer.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Error {
    /// There is no connection. The request was not sent.
    NotSent(Arc<io::Error>),
    /// The server does not know this login. The request was not sent.
    Refused,
    /// The server has as many connections as it takes. The request was not sent.
    Full,
    /// The request is larger than the limit. It was not sent.
    TooLarge,
    /// The connection broke before the answer came.
    Lost,
    /// No answer came in time.
    TimedOut,
}

impl Error {
    /// Whether the server may have done the work. When `false`, it never saw the request.
    #[must_use]
    pub const fn may_have_run(&self) -> bool {
        matches!(self, Self::Lost | Self::TimedOut)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotSent(err) => write!(f, "no connection: {err}"),
            Self::Refused => f.write_str("the server refused the login"),
            Self::Full => f.write_str("the server takes no more connections"),
            Self::TooLarge => f.write_str("the request is too large"),
            Self::Lost => f.write_str("the connection broke before the answer came"),
            Self::TimedOut => f.write_str("no answer came in time"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::NotSent(err) => Some(err.as_ref()),
            _ => None,
        }
    }
}
