//! The early probe of rsasync: TCP request/response on local workers against a baseline server,
//! and file operations on a driver that its own loop drives: reads at a queue depth, and durable
//! writes at queue depth 1.
//!
//! `probe server` runs an echo server on local workers, one reuse-port listener on each worker.
//! With movable workers, it gives them bursts of CPU work, of loopback TCP work, or of both, for
//! the mixed-mode probe (`probe/run-mixed.sh`).
//! `probe client` offers an open-loop load to a server and prints one JSON line: the offered and
//! the achieved rate, and the latency and the send lag at the 50th, 99th, and 99.9th percentiles.
//! The same client measures each server, so a ratio of two servers comes from one method.
//!
//! ```sh
//! probe server --workers 4 --port 7000 --completions 64 --accepts multi
//! probe client --target 10.0.0.2:7000 --connections 1024 --rate 1000 --workers 8 \
//!     --warmup 5 --window 30 --seed 1 --connect-burst 32
//! probe server --workers 1 --port 7000 --completions 64 --movable 8 --bursts both
//! probe client --target 10.0.0.2:7000 --connections 1000 --rate 200000 --workers 15 \
//!     --warmup 10 --window 60 --seed 1 --slice 20
//! probe file --path /mnt/probe/data --op read --block 4096 --size 4294967296 --count 40000 \
//!     --seed 1 --drive turn --depth 32
//! ```
//!
//! `probe file` prints one JSON line: the latency at the 50th, 99th, and 99.9th percentiles, the
//! turns, waits, and voluntary context switches of all of the operations, and the CPU time of the
//! process. `probe/run-file.sh` compares it with fio at queue depth 1 on one host, and
//! `probe/run-roofline.sh` compares its reads with fio and `t/io_uring` at each queue depth.
//!
//! `--fixed` registers both the file and the buffer pool for random reads or writes.
//! With `--pool plain|registered`, supply a file of 4096-byte blocks. Each block repeats its
//! starting byte offset as a little-endian u64. The probe checks every word, including 512
//! warmup reads on a separate pool. `--files` selects the descriptor table independently.
//! A refused registration fails the run. `probe/file.py` runs both settings at each depth.
//!
//! `probe time` checks measured physical time against a PTP hardware clock (`probe/run-time.sh`).
//! `probe build` measures one build root and the children that it supervises.
//! `probe udp` sends scheduled loopback bursts or verifies each received segment (`probe/udp.py`).
//! `probe send` sends one payload size to a `probe sink` on another host with a copy send or a
//! zero-copy send, and prints the bytes and the busy time of its host (`probe/run-send.sh`).
//! `probe close` measures the memory that short TCP connections keep until their release notices.
//! `probe facade` compares the safe API with direct use of the driver, for one operation of an example
//! (`probe/facade.py`).
//! `probe rio` compares TCP and UDP sends and receives on IOCP and Registered I/O on Windows.

// `core::future::join!` sends and receives on one connection at one time.
#![cfg_attr(
    all(
        any(target_os = "linux", target_os = "macos", target_os = "windows"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ),
    feature(future_join)
)]

#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod build;

#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod client;
#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
mod close;
#[cfg(all(
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod facade;
#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
mod file;
#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod histogram;
#[cfg(all(target_os = "windows", any(target_arch = "x86_64", target_arch = "aarch64")))]
mod rio;
#[cfg(all(
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod send;
#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod server;
#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
mod time;
#[cfg(all(
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod udp;
#[cfg(all(
    feature = "waits",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod waits;

/// Runs one probe on a supported target.
#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn main() -> Result<(), String> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    match arguments.split_first() {
        Some((command, rest)) if command == "build" => build::run(rest).map_err(|error| error.to_string()),
        Some((command, rest)) if command == "server" => server::run(&server::Plan::parse(rest)?),
        Some((command, rest)) if command == "client" => client::run(client::Plan::parse(rest)?),
        #[cfg(unix)]
        Some((command, rest)) if command == "udp" => udp::run(rest).map_err(|error| error.to_string()),
        #[cfg(unix)]
        Some((command, rest)) if command == "send" => send::run(rest).map_err(|error| error.to_string()),
        #[cfg(unix)]
        Some((command, rest)) if command == "sink" => send::sink(rest).map_err(|error| error.to_string()),
        #[cfg(target_os = "linux")]
        Some((command, [])) if command == "close" => close::run().map_err(|error| error.to_string()),
        #[cfg(target_os = "windows")]
        Some((command, [])) if command == "rio" => rio::run().map_err(|error| error.to_string()),
        #[cfg(unix)]
        Some((command, rest)) if command == "facade" => facade::run(rest).map_err(|error| error.to_string()),
        #[cfg(target_os = "linux")]
        Some((command, rest)) if command == "file" => file::run(&file::Plan::parse(rest)?),
        #[cfg(target_os = "linux")]
        Some((command, rest)) if command == "time" => time::run(rest),
        _ => Err(
            "usage: probe build | probe server --workers N --port P --completions N [--accepts single|multi] \
                  [--receives pool|single|multi|regions] [--record --stream-slots N [--retain 64|4096] [--audit]] [--movable N --bursts \
                  none|cpu|io|both] | probe client --target ADDRESS --connections N --rate PER_SECOND|saturate \
                  --workers N --warmup SECONDS --window SECONDS --seed N [--slice MILLISECONDS] [--bytes 16..4096] [--per-stream N|--connect-burst N] | \
                  probe file --path FILE --op read|write --block BYTES --size BYTES \
                  --count N --seed N --drive turn|spin [--depth N] [--host-idle] [--fixed | --pool plain|registered] \
                  [--files plain|registered] | probe time publish|read|check | probe udp send|receive | \
                  probe send --target ADDRESS [--backend io_uring|epoll] --protocol tcp|udp --mode copy|plain|registered --bytes N \
                  [--segment BYTES] --warmup SECONDS --window SECONDS | probe sink --port P | \
                  probe facade --path direct|local|movable --op tcp|udp|file --bytes N --count N | probe close | probe rio"
                .to_owned(),
        ),
    }
}

/// No native driver of the probe runs here.
#[cfg(not(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn main() -> Result<(), String> {
    Err("the probe needs Linux, macOS or Windows on x86_64 or aarch64".to_owned())
}

/// The requested Linux backend. Each probe chooses its own default.
#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn linux_backend(arguments: &[String]) -> Result<Option<rsasync::driver::Backend>, String> {
    use rsasync::driver::Backend;

    if !arguments.iter().any(|arg| arg == "--backend") {
        return Ok(None);
    }
    match value::<String>(arguments, "backend")?.as_str() {
        "io_uring" => Ok(Some(Backend::IoUring)),
        "epoll" => Ok(Some(Backend::Epoll)),
        other => Err(format!("--backend: {other:?} is not io_uring or epoll")),
    }
}

/// The value after `--name` in `arguments`, parsed.
#[cfg(all(
    any(target_os = "linux", target_os = "macos", target_os = "windows"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn value<T: core::str::FromStr>(arguments: &[String], name: &str) -> Result<T, String> {
    let flag = format!("--{name}");
    let text = arguments
        .iter()
        .position(|argument| *argument == flag)
        .and_then(|index| arguments.get(index.checked_add(1)?))
        .ok_or_else(|| format!("{flag} needs a value"))?;
    text.parse()
        .map_err(|_| format!("{flag}: {text:?} is not a valid value"))
}
