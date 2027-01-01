<h1 align="center">
    <img width="99" alt="Rust logo" src="https://raw.githubusercontent.com/jamesgober/rust-collection/72baabd71f00e14aa9184efcb16fa3deddda3a0a/assets/rust-logo.svg">
    <br>
    <b>call-net</b>
    <br>
    <sub><sup>MANY CALLS, ONE CONNECTION</sup></sub>
</h1>

<div align="center">
    <a href="https://github.com/jamesgober/call-net/actions"><img alt="CI" src="https://github.com/jamesgober/call-net/actions/workflows/ci.yml/badge.svg"></a>
    <a href="https://github.com/rust-lang/rfcs/blob/master/text/2495-min-rust-version.md"><img alt="MSRV" src="https://img.shields.io/badge/MSRV-1.85%2B-blue"></a>
</div>

<br>

**call-net** carries many requests at once over one TCP connection, and the answers come back in any order. A slow request holds up no other, as long as its answer comes within the time you allow. You give it bytes and get bytes back; what they mean is yours.

It uses plain threads, so there is no async runtime to choose.

**Status: 0.1, before 1.0.** The API may still change. No unsafe code, and no dependencies.

## Installation

```toml
[dependencies]
call-net = { git = "https://github.com/jamesgober/call-net", tag = "v0.1.0" }
```

## A server and a client

```rust
use std::net::SocketAddr;
use call_net::{Client, ClientConfig, Server, ServerConfig, Service};

struct Shout;
impl Service for Shout {
    type Caller = ();
    fn login(&self, login: &[u8], _: SocketAddr) -> Option<()> {
        (login == b"secret").then_some(())
    }
    fn answer(&self, _: &(), request: Vec<u8>) -> Vec<u8> {
        request.to_ascii_uppercase()
    }
}

let server = Server::start("127.0.0.1:0", Shout, ServerConfig::default())?;
let client = Client::new(server.address().to_string(), b"secret", ClientConfig::default());
assert_eq!(client.call(b"hello")?, b"HELLO");
```

One `Client` is for all threads of a program. It connects at the first call, and again after the connection broke.

## A request is sent once

The client never sends a request again by itself. When a call fails, `Error::may_have_run` says whether the server may have done the work. Only you know whether doing it twice is harmless.

## Limits

Every limit has a default and can be changed: worker threads, connections, waiting requests and their memory, message size, and the time for logging in, for silence, for reading answers and for stopping. A caller that is too slow, too silent or sends too much at once loses its own connection. One with too many requests waiting is read from again once some are answered.

Connections take turns, and with more than one worker, a single connection never gets all of them. So a busy caller slows others down, and does not shut them out. Several busy ones together can still fill every worker.

`Server::stop` takes nothing new and answers what it has. It waits for your own code for as long as that takes.

A client gives up a connection that stayed silent for a whole `answer_time`, and the next call makes a new one. Calls that were still waiting on it end with `Error::Lost`.

**Nothing is encrypted, the login included.** Use it between programs on one machine, or inside a tunnel or network that is encrypted itself.

## On the line

The client begins with `callnet1`. After that both sides send frames: body length (4 bytes), call number (4 bytes), body. Numbers are stored highest byte first. Call 0 is the login, and its answer is one byte: 0 welcome, 1 unknown login, 2 full. After that, call 0 is kept free for later versions.

## How it is tested

Over real connections: 24 threads on one line, slow and lost answers, wrong logins, hostile bytes, a login sent one byte at a time, a caller that never reads, a handler that panics, a connection that dies without a word, and a server that goes away every few milliseconds while every request is checked to run at most once. Not tested: long runs, and slow or lossy networks.

## Contributing

Before a pull request, `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings` and `cargo test` have to be clean. [REPS.md](./REPS.md) has the standard this project aims for.

## License

Licensed under either of the [Apache License, Version 2.0](./LICENSE-APACHE) or the [MIT License](./LICENSE-MIT), at your option.

<div align="center"><sup>COPYRIGHT <small>&copy;</small> 2027 <strong>James Gober.</strong></sup></div>
