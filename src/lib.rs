//! Many requests at once over one TCP connection, answered in any order.
//!
//! A program starts a [`Server`] with a [`Service`], which turns request bytes into answer bytes.
//! A [`Client`] sends requests from any number of threads over one connection. What the bytes
//! mean is up to you. There is no async runtime, and there are no dependencies.
//!
//! ```
//! use std::net::SocketAddr;
//! use call_net::{Client, ClientConfig, Server, ServerConfig, Service};
//!
//! struct Shout;
//! impl Service for Shout {
//!     type Caller = ();
//!     fn login(&self, login: &[u8], _: SocketAddr) -> Option<()> {
//!         (login == b"secret").then_some(())
//!     }
//!     fn answer(&self, _: &(), request: Vec<u8>) -> Vec<u8> {
//!         request.to_ascii_uppercase()
//!     }
//! }
//!
//! let server = Server::start("127.0.0.1:0", Shout, ServerConfig::default())?;
//! let client = Client::new(server.address().to_string(), b"secret", ClientConfig::default());
//! assert_eq!(client.call(b"hello")?, b"HELLO");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # What the client promises
//!
//! It sends each request **once**, and never again by itself. When something goes wrong,
//! [`Error::may_have_run`] says whether the server may have done the work. Only the caller can
//! know whether doing it twice is harmless.
//!
//! # What it does not do
//!
//! **Nothing is encrypted, the login included.** Use it between programs on one machine, or
//! inside a tunnel or a private network that is encrypted itself.

mod client;
mod error;
mod frame;
mod server;

pub use client::{Client, ClientConfig};
pub use error::Error;
pub use server::{Server, ServerConfig, Service};
