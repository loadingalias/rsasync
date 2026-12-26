//! The Tokio port of rsasync: the server of [mini-redis](https://github.com/tokio-rs/mini-redis), a
//! small Tokio application, on the native API. `docs/content/tokio-port.md` gives the native
//! replacement of each Tokio construct. `LICENSE-mini-redis` holds the license of mini-redis.
//!
//! The root is a local task of the main thread: it accepts the connections, removes the expired keys,
//! and waits for Ctrl-C. Each connection is a movable task, and two workers run these tasks.
//!
//! Run it on Linux, macOS, or Windows with `cargo run -p tokio_port -- [port]`. It serves
//! `127.0.0.1` until Ctrl-C. The default port is 6379.

#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod server;

/// Serves the port of the first argument until Ctrl-C.
#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn main() -> Result<(), server::Error> {
    use core::net::{Ipv4Addr, SocketAddr};
    use core::time::Duration;

    use rsasync::driver::{Escalation, Signal, TcpOptions};
    use rsasync::movable::{TcpListener, signal};
    use rsasync::runtime::Runtime;

    let port = std::env::args().nth(1).map_or(Ok(6379), |port| port.parse())?;
    let runtime = Runtime::builder().movable_workers(2).build()?;
    let served = runtime.block_on(async move {
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        let listener = TcpListener::bind(address, TcpOptions::default())?.await??;
        let mut interrupt = signal(Signal::INTERRUPT, Escalation::Never)?;
        server::run(listener, async { Ok(interrupt.recv().await?) }, Duration::from_secs(10)).await
    });
    // The error of `block_on` can hold the root future, which is not `Send`. Its text is.
    served.map_err(|error| error.to_string())?
}

/// The workers need Linux, macOS, or Windows on x86_64 or aarch64.
#[cfg(not(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn main() -> Result<(), Box<dyn core::error::Error>> {
    Err("the port needs Linux, macOS, or Windows on x86_64 or aarch64".into())
}
