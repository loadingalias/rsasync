# Port a Tokio application

A port replaces the runtime, the I/O calls, the channels, and the timers. Your protocol code and your state stay.
`examples/tokio_port` is a complete port: the server of [mini-redis](https://github.com/tokio-rs/mini-redis), a teaching application of Tokio.
It passes the server tests of mini-redis with the same bytes. It has no Tokio package and no Tokio thread.

Port only the code that needs a runtime:

- A crate that needs only `AsyncRead` and `AsyncWrite` runs with no change. Give it an [adapter](io-traits.md).
- A crate that calls `tokio::spawn`, `tokio::time`, or `tokio::net` needs the runtime of Tokio. rsasync does not emulate it.
  Replace the crate, or keep it in a separate process.

## Run the example

```sh
cargo run --locked -p tokio_port -- 6379
```

The server listens on `127.0.0.1` until Ctrl-C. In a second terminal, send it a `PING`. The server answers `+PONG`:

```sh
printf '*1\r\n$4\r\nPING\r\n' | nc 127.0.0.1 6379
```

It knows `GET`, `SET` with `EX` or `PX`, `PUBLISH`, `SUBSCRIBE`, `UNSUBSCRIBE`, and `PING`.

| File | What it shows |
| --- | --- |
| [`main.rs`](../../examples/tokio_port/src/main.rs) | The start of the runtime, and Ctrl-C |
| [`server.rs`](../../examples/tokio_port/src/server.rs) | The accept loop, the limit of connections, and the stop |
| [`connection.rs`](../../examples/tokio_port/src/server/connection.rs) | Receives and sends with owned buffers |
| [`command.rs`](../../examples/tokio_port/src/server/command.rs) | A task that waits for messages, requests, and the stop |
| [`db.rs`](../../examples/tokio_port/src/server/db.rs) | Shared state, expirations, and publish and subscribe |

## Port in this order

1. Replace `#[tokio::main]` with a [runtime](#start-the-runtime).
2. Replace the sockets and the files. Read [the three results of a call](#read-the-three-results-of-a-call) first.
3. Replace each `tokio::spawn`, and decide what a refused spawn does.
4. Replace the channels, the semaphores, and the timers. [Give each one a limit](#give-each-resource-a-limit).
5. Replace each `select!`, and check [what a dropped future does](#wait-for-the-first-of-two-futures).
6. Remove Tokio from `Cargo.toml`, and [check the port](#check-the-port).

## Replace each construct

Use `rsasync::movable` for the I/O of a movable task, and `rsasync::local` for the I/O of a local task.

| Tokio | rsasync | Difference |
| --- | --- | --- |
| `#[tokio::main]`, `Runtime::block_on` | `Runtime::builder().movable_workers(n).build()?`, `runtime.block_on(root)` | The root is a [local task](tasks.md#where-a-task-runs) of the calling thread, so it need not be `Send` |
| `tokio::spawn(f)` | `task::spawn_movable(f)?`, and `task::spawn_movable_spread(f)?` in an accept loop | [A spawn can refuse](tasks.md#a-spawn-that-has-no-capacity), and it gives the future back |
| `LocalSet`, `spawn_local(f)` | `task::spawn_local(f)?`, `handle.spawn_on(worker, factory)?` | Each worker and each `block_on` runs local tasks, with no set |
| `handle.await`, `handle.abort()` | `handle.await`, `handle.cancel()` | [`JoinError`](tasks.md#join-and-cancel) is an enum: `Cancelled`, `Panicked`, or `OwnerFailed` |
| `spawn_blocking(job)` | `Submitter::submit(job)?` of the [blocking service](blocking-service.md) | The service has a limit of jobs |
| `sleep`, `sleep_until`, `timeout` | [`task::sleep(time)?`, `task::timer(deadline)?`](timers.md#timers-of-a-task) | A deadline is an instant of a [`NativeClock`](clocks.md). A wait after the [range](timers.md#resolution-coarsening-and-range) of the timers, 795 days by default, refuses. For a `timeout`, [select](#wait-for-the-first-of-two-futures) the work and a sleep |
| `Semaphore` | [`Budget`](capacity.md): `acquire(n).await?`, or `reserve(n)?` with no wait | The permit owns its units, as an `OwnedSemaphorePermit` |
| `mpsc::channel(n)` | [`mpmc::channel(&budget, n)?` or `spsc::channel(&budget, n)?`](channels.md) | The channel charges its memory to a budget |
| `oneshot::channel()` | [`oneshot::channel(&budget)?`](channels.md#one-shot) | `receiver.recv().await` gives the value |
| `Notify` | [`Event`](channels.md#events): `wait`, `notify_one`, `notify_all` | The same rules: `notify_one` keeps one permit, and `notify_all` keeps none |
| `select!` | [`task::select(left, right)`](#wait-for-the-first-of-two-futures) | It always polls the left future first |
| `yield_now` | `task::yield_now` | Long CPU work that cannot yield goes to the [compute service](blocking-service.md#the-compute-service) |
| `sync::OnceCell` | [`once::OnceCell`](channels.md#once-cells) | `get`, `get_or_init`, and `get_or_try_init` have the same names |
| `sync::Mutex`, `RwLock` | `std::sync::Mutex`, `RwLock` | Hold no guard across an `.await`. For state that needs one, send requests to the task that owns the state |
| `TcpListener`, `TcpStream`, `UdpSocket` | [`TcpListener`, `TcpStream`](tcp.md#use-tcp-from-a-movable-task), [`UdpSocket`](udp.md) | A call owns its buffer until it ends. A new stream needs no `set_nodelay(true)` |
| `UnixListener`, `UnixStream` | [`IpcListener`, `IpcStream`](ipc-streams.md) | They also work on Windows |
| `tokio::fs::File` | [`File`](files.md) | Each read and write gives its offset |
| `AsyncFd` | [`driver::Readiness`](io-traits.md#wait-for-a-descriptor-of-another-crate) | It owns a duplicate of the descriptor, so its constructor is safe |
| `read_buf(&mut bytes)` | `stream.recv_selected()?.await??` | The driver gives a buffer when data comes, so an idle connection holds none |
| `into_split()` | `stream.split()` | The halves borrow the stream, so one task runs both directions |
| `write_all(&bytes)` | `stream.send_all(lease)?.await?.0?` | The driver sends the rest of a partial send itself. `stream.send(lease)` is one `write` |
| `BufWriter`, `flush` | A `Vec` with the whole reply, and one send | A send needs no flush |
| `Bytes`, `BytesMut` | [`Lease`](buffer-ownership.md#share-bytes-with-leases-and-views), `Vec<u8>` | A clone of a `Lease` copies no byte |
| `signal::ctrl_c()` | [`signal(Signal::INTERRUPT, Escalation::Never)?`](signals.md#use-signals-from-a-task) | The stream gives each later signal too |
| `process::Command` | [`Child::spawn(command, options)?`](processes.md) | It takes a `std::process::Command` |

## Start the runtime

<!-- The same text as `main` of `examples/tokio_port/src/main.rs`. Edit both. -->
```rust,ignore
let runtime = Runtime::builder().movable_workers(2).build()?;
let served = runtime.block_on(async move {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let listener = TcpListener::bind(address, TcpOptions::default())?.await??;
    let mut interrupt = signal(Signal::INTERRUPT, Escalation::Never)?;
    server::run(listener, async { Ok(interrupt.recv().await?) }, Duration::from_secs(10)).await
});
// The error of `block_on` can hold the root future, which is not `Send`. Its text is.
served.map_err(|error| error.to_string())?
```

`Runtime::builder()` starts no movable worker by default. `#[tokio::main]` starts one for each CPU.

## Read the three results of a call

A call can fail at three points, so `listener.accept()?.await??` has three `?`:

| Position | Error | Meaning |
| --- | --- | --- |
| After the call | `Refused` | The driver did not start the operation, for example at a limit. The error gives back what you gave |
| After `.await` | `Ended` | The worker that ran the operation ended first |
| Last | `io::Error` | The system failed the operation, as in Tokio |

A send gives `(io::Result<usize>, Lease)` after `.await?`, so you get the buffer back also after a failure.

## Wait for the first of two futures

`task::select` is a function. This one gives `work` a time limit:

```rust,ignore
let First::Left(reply) = select(work, task::sleep(limit)?).await else {
    return Err("the work took too long".into());
};
```

- `tokio::select!` starts with a random branch. This function always starts with the left future, as `biased;` does.
  So put the stop on the left, and the source that can always be ready on the right.
- To wait for three futures, put a `select` in a `select`.
- To use a future again after the wait, pin it with `pin!`, and give its `as_mut()`.

`select` drops the future that did not complete. Check that this loses nothing:

| Dropped future | Result |
| --- | --- |
| `recv_selected()` | The next receive gives the bytes |
| `recv(buffer)` | The next receive gives the new bytes. The buffer does not come back, so the bytes that it held before are lost |
| `accept()` | The next accept gives the connection |
| `send_all(lease)` | [The send runs on](tcp.md#send-each-byte) until each byte went |
| `send(lease)` | [The send runs on](tcp.md#dropped-forgotten-and-cancelled-operations). A send of only a part of the bytes fails the write direction |
| `Receiver::recv`, `Event::wait`, `Budget::acquire`, `task::timer` | The wait ends. No value, notification, or permit is lost |
| `Sender::send(value)` | The value drops. `SendFuture::cancel` gives it back |

## Give each resource a limit

A Tokio application can grow until the process has no memory. A native call refuses at its limit, and nothing starts.
For each limit, decide between a wait and a refusal. An accept waits while the runtime has
[its most connections](runtime.md#limit-the-connections), for example 1,228 in a container of 1 GiB. Set the number with
`Builder::connections`.

| In the example | At the limit |
| --- | --- |
| `CONNECTIONS_MAX`, as in mini-redis | `connections.acquire(1).await` waits, and the next connections stay in the queue of the listener |
| The task slots of the runtime | The spawn refuses, and the drop of the future closes that connection. The server goes on |
| `BYTES_MAX` for keys, values, and messages that wait | `bytes.reserve(n)?` refuses the `SET` or the `PUBLISH`, and its connection ends |
| `REQUEST_BYTES_MAX` and `PARTS_MAX` | The request is an error, and its connection ends. mini-redis has no such limit |
| `MESSAGES_MAX` for each subscriber | `try_send` refuses the message for that subscriber only |

## Stop the server

mini-redis stops with a `broadcast` channel for the signal and an `mpsc` channel for the last handler.
The port uses the channel close and the permits that it already has:

<!-- The same text as `run` of `examples/tokio_port/src/server.rs`. Edit both. -->
```rust,ignore
// No task sends on this channel. The drop of `running` ends the wait of each receiver.
let (running, stopped) = mpmc::channel(&bytes, 1)?;

let work = select(db.purge(), accept_all(listener, &db, &connections, &stopped));
let ended = match select(shutdown, work).await {
    First::Left(ended) => ended,
    First::Right(First::Left(Err(error)) | First::Right(Err(error))) => Err(error),
};
drop(running);
// Each connection holds one permit, so all permits are free when the last one ended.
select(connections.acquire(CONNECTIONS_MAX.get()), task::sleep(grace)?).await;
ended
```

- Each connection waits on a clone of `stopped`. The close stays, so a connection that is busy finds it later.
- The purge of expired keys is a future of the root and not a task. It ends with its `select`, so it needs no flag for its end.
- mini-redis waits for its handlers with no limit, so one client that does not read its replies blocks Ctrl-C.
  Here the grace period ends the wait, and the [drop of the runtime](runtime.md#stop-a-runtime) cancels the rest.

## Constructs with no direct replacement

| Tokio | Use this |
| --- | --- |
| `broadcast` | One bounded `mpmc` channel for each subscriber, as in `db.rs`. A full channel refuses the newest message. `broadcast` drops the oldest one |
| `watch` | The value in a `Mutex`, and an [`Event`](channels.md#events) that tells of each change |
| `mpsc::unbounded_channel` | A bounded channel. Choose what a full one does: wait with `send`, or refuse with `try_send` |
| `JoinSet` | The permits of a `Budget`, as in the stop above, or a list of `JoinHandle`s |
| `interval` | `task::timer` in a loop. Add the period to the last deadline, not to the current time |
| `join!` | `task::join(left, right)`. For three futures, put a `join` in a `join` |
| `block_in_place` | The [blocking service](blocking-service.md) |
| `time::pause`, `time::advance` | [`replay::run(seed, test)`](testing.md) on Linux and macOS: its time jumps over each wait. The example waits for the real expiration in one test |

## Check the port

1. Search the dependencies for Tokio. Cargo must find no package:

   ```sh
   cargo tree -p tokio_port -e all -i tokio
   ```

2. Run the tests of the application with their old inputs and results:

   ```sh
   cargo test --locked -p tokio_port
   ```

3. List the threads of the process. The example has its main thread, `rsasync-monitor`, and one `rsasync-movable-<n>` for each movable worker.

After the port, a server with short requests can keep each connection on one worker.
[Bind one socket on each worker](runtime.md#bind-one-socket-on-each-worker) gives each local worker its own listener.
