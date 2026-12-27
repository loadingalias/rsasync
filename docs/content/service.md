# Write a TCP service

This echo service runs each connection as a [movable task](tasks.md). A silent client reaches a time limit,
and Ctrl-C stops the service with a report. First [add rsasync to your project](../../README.md#add-it-to-your-project).
Then use this `src/main.rs`:

```rust,no_run
use std::time::Duration;

use rsasync::buffer::{Buffer as _, Lease};
use rsasync::driver::{Escalation, Signal, TcpOptions};
use rsasync::movable::{TcpListener, TcpStream, signal};
use rsasync::runtime::Runtime;
use rsasync::task::{First, select, sleep, spawn_movable};

type Error = Box<dyn std::error::Error + Send + Sync>;

/// Sends the bytes of a client back to it, until it closes or sends nothing for 10 seconds.
async fn echo(mut stream: TcpStream) -> Result<(), Error> {
    loop {
        let receive = stream.recv_selected()?;
        let First::Left(received) = select(receive, sleep(Duration::from_secs(10))?).await else {
            return Err("the client sent nothing for 10 seconds".into());
        };
        let data = received??;
        if data.bytes().is_empty() {
            return Ok(());
        }
        stream.send_all(Lease::from(data))?.await?.0?;
    }
}

fn main() -> Result<(), Error> {
    let runtime = Runtime::builder().movable_workers(2).build()?;
    runtime.block_on(async {
        let mut listener = TcpListener::bind("127.0.0.1:4000".parse()?, TcpOptions::default())?.await??;
        // The first Ctrl-C stops the service. A second one ends the process at once.
        let mut stop = signal(Signal::INTERRUPT, Escalation::After(1))?;
        println!("listening on {}", listener.local_addr());
        while let First::Right(accepted) = select(stop.recv(), listener.accept()?).await {
            let (stream, peer) = accepted??;
            let served = spawn_movable(async move {
                if let Err(error) = echo(stream).await {
                    eprintln!("{peer}: {error}");
                }
            });
            // At the limit of its tasks, the service closes the new connection and goes on.
            if let Err(refused) = served {
                eprintln!("{peer}: {refused}");
            }
        }
        Ok::<(), Error>(())
    })??;
    println!("{:?}", runtime.shutdown());
    Ok(())
}
```

## Run it

1. Run `cargo run`. It prints `listening on 127.0.0.1:4000`.
2. In a second terminal, run `printf 'hello\n' | nc 127.0.0.1 4000`. It prints `hello`.
3. Run `nc 127.0.0.1 4000`, and type nothing. After 10 seconds, the service prints
   `the client sent nothing for 10 seconds` and closes this connection. The other connections go on.
4. Press Ctrl-C in the first terminal. The service prints its `Shutdown` report. `movable_cancelled` counts the
   connections that were open. Each worker shows `outcome: Joined` and `debt: 0`, so the kernel holds no operation of it.

## Why it is written this way

| In the program | Reason |
| --- | --- |
| `recv_selected` | A connection holds no buffer while it waits. The kernel takes a [buffer of the worker](driver-only.md#receive-with-no-buffer-while-you-wait) when the bytes come |
| `Lease::from(data)` | The send uses the received bytes [with no copy](buffer-ownership.md) |
| `select(stop.recv(), listener.accept()?)` | `select` polls its left future first, so many new connections cannot hide the stop |
| `if let Err(refused) = served` | Each table of the runtime has [a limit](tasks.md#a-spawn-that-has-no-capacity). A refused spawn gives the future back, and its drop closes the stream |
| `runtime.shutdown()` | It cancels the tasks that still run, ends their I/O, and [joins each worker](runtime.md#stop-a-runtime) |

The service needs no limit of its own. The runtime [limits the connections](runtime.md#limit-the-connections), and at
that limit the accept waits. An accept that fails ends this program. The server of
[Port a Tokio application](tokio-port.md) accepts again, and it lets its connections finish before the stop.

Next, [test your service](testing.md) with simulated time and a simulated network.
