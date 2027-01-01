# Channels

`rsasync::channel` moves values between tasks and threads through a bounded channel. A channel
needs no scheduler, driver, or runtime, so it works also with another executor or with plain
threads. Select the topology from the transfer that you have:

| Transfer | Module | Constructor |
| --- | --- | --- |
| Many senders, many receivers, or both (see [Many senders and receivers](#many-senders-and-receivers)) | `rsasync::channel::mpmc` | `mpmc::channel(&budget, capacity)` |
| One sender and one receiver | `rsasync::channel::spsc` | `spsc::channel(&budget, capacity)` |
| One value, such as a reply (see [One-shot](#one-shot)) | `rsasync::channel::oneshot` | `oneshot::channel(&budget)` |

Start with MPMC. Its endpoints are `Clone`, so one channel serves many senders to one owner, one
sender to many workers, or both. Use SPSC when one sender gives batches to one receiver: one
publication sends the whole batch. For single values, MPMC is at least as fast between two threads, and
also between two tasks with fewer than 8 slots.

To wake waiting tasks with no value, use an event (see [Events](#events)). To make a value one time for
each task that needs it, use a once-cell (see [Once-cells](#once-cells)).

## Make a channel

The MPMC and SPSC constructors give a `Sender` and a `Receiver`, or a `channel::Error`:

- The channel charges its slots and the whole allocation of its shared state to the `Budget` (see
  [Capacity](capacity.md)) before it allocates. The charge ends when each endpoint has dropped.
- The capacity is the number of slots, from 1. The largest one of SPSC is 2^27. A capacity of zero is
  a refusal, `Error::Zero`. It does not make a rendezvous channel or an unbounded channel.
- Other refusals are `Error::TooLarge`, `Error::Budget` with the `Exhausted` value of the
  budget, and `Error::Allocation` when the allocator gives no memory for one of the allocations
  of the channel. A refusal keeps no charge and no memory.

The channel does not examine its values. If a value holds memory, such as a `Vec`, put a `Permit`
for that memory in the value, so that the charge moves with the value.

## Send and receive

An operation of SPSC borrows its endpoint mutably, so each endpoint has at most one operation at a
time. An operation of MPMC borrows its endpoint, so many tasks can share one endpoint. The values of
each sender are taken in the order in which it sent them.

Each operation has a nonblocking form, which never waits, an asynchronous form, which gives a
future, and a blocking form, which needs the `std` feature (on by default). The three forms obey
the same ownership and close rules.

| Operation | Nonblocking | Asynchronous | Blocking |
| --- | --- | --- | --- |
| Send one value | `Sender::try_send` | `Sender::send` gives a `SendFuture` | `Sender::send_blocking` |
| Send a batch | `Sender::try_reserve` gives a `Reservation` | None | None |
| Receive one value | `Receiver::try_recv` | `Receiver::recv` gives a `RecvFuture` | `Receiver::recv_blocking` |

A `Reservation` holds free slots for the sender:

- In SPSC, `Reservation::push` writes the next slot. `Reservation::publish` gives the receiver only
  the slots that are written, in order, and frees the other slots. Thus one publication sends a
  batch of values.
- In MPMC, `Reservation::send` puts its value in the channel at once. The drop frees the slots that
  are left.

A reservation larger than the capacity fails with `ReserveError::TooLarge`. A reservation that does
not fit now fails with `ReserveError::Full`.

This example sends one value and a batch from a thread. The receiver takes each value until the
sender drops:

```rust
use core::num::NonZeroU64;
use std::thread;

use rsasync::capacity::Budget;
use rsasync::channel::spsc;

type Error = Box<dyn core::error::Error + Send + Sync>;

fn main() -> Result<(), Error> {
    let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
    let (mut sender, mut receiver) = spsc::channel::<u32>(&budget, 8)?;

    let producer = thread::spawn(move || {
        // One value: wait for a free slot, then send.
        sender.send_blocking(1)?;
        // A batch: reserve 4 slots, write 2, and publish only the 2 written values.
        let mut batch = sender.try_reserve(4)?;
        for value in [2, 3] {
            batch.push(value).expect("the reservation has 4 slots");
        }
        batch.publish()?;
        // The sender drops here, which closes the channel.
        Ok::<(), Error>(())
    });

    // Each receive waits for the next value. After the last value, it gives `Closed`.
    let mut values = Vec::new();
    while let Ok(value) = receiver.recv_blocking() {
        values.push(value);
    }
    assert_eq!(values, [1, 2, 3]);
    producer.join().expect("the producer does not panic")?;
    Ok(())
}
```

## Many senders and receivers

Each value of an MPMC channel goes to exactly one receiver. To give each consumer its own stream of
values, give each consumer its own channel.

- A clone of a `Sender` or of a `Receiver` is one more endpoint. It allocates nothing and adds no
  slot, so the bound holds with any number of endpoints.
- Order: the receivers take the values in the order in which the channel accepted them. Each receiver
  works on its own, so the channel states no order in which the receivers handle the values.
- Fairness of the sends: the waiting sends are served first in, first out, and no later send passes a
  waiting one. A receive that frees a slot moves the value of the first waiting send into the channel.
  So that send is complete before its task runs.
- Fairness of the receives: a value wakes the receiver that waits the longest. A receiver that does
  not wait can take the value first. The woken receiver then waits again. Among movable tasks that work for
  less than 0.5 µs with a value, one wake is for up to 4 values.
- A value for a receiver that waits needs no free slot. Up to 4 such values can be in the channel above
  its capacity, and its charge pays for them. Thus a channel of one slot does not wait for each side in
  turn for each value.

This example gives the jobs of 2 threads to 3 workers:

```rust
use core::num::NonZeroU64;
use std::thread;

use rsasync::capacity::Budget;
use rsasync::channel::mpmc;

type Error = Box<dyn core::error::Error + Send + Sync>;

fn main() -> Result<(), Error> {
    let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
    let (jobs, receiver) = mpmc::channel::<u32>(&budget, 8)?;

    let workers: Vec<_> = (0..3)
        .map(|_| {
            let receiver = receiver.clone();
            thread::spawn(move || {
                // Each worker takes the next job, until the channel is closed and empty.
                let mut total = 0;
                while let Ok(job) = receiver.recv_blocking() {
                    total += job;
                }
                total
            })
        })
        .collect();

    let producers: Vec<_> = [1..=50, 51..=100]
        .into_iter()
        .map(|range| {
            let jobs = jobs.clone();
            thread::spawn(move || {
                for job in range {
                    // Wait for a free slot, then send.
                    jobs.send_blocking(job)?;
                }
                Ok::<(), Error>(())
            })
        })
        .collect();
    // The channel closes when the last sender drops. The workers take the rest, and then end.
    drop(jobs);

    for producer in producers {
        producer.join().expect("a producer does not panic")?;
    }
    let total: u32 = workers
        .into_iter()
        .map(|worker| worker.join().expect("a worker does not panic"))
        .sum();
    // Each job went to exactly one worker.
    assert_eq!(total, (1..=100).sum());
    Ok(())
}
```

## Who owns the value

Each send that fails gives the value back to the caller, or this table names the party that drops
it.

| Outcome | Owner of the value |
| --- | --- |
| A send succeeds | The channel, until the receiver takes it or the receiver drops |
| `try_send` finds the channel full or closed | The caller: `TrySendError::Full` or `TrySendError::Closed` gives it back |
| A waiting send finds the channel closed | The caller: `SendError` gives it back |
| A pending `SendFuture` drops | The future drops it. It was never sent |
| `SendFuture::cancel` | The caller: it gives `Some(value)` if the send did not move the value into the channel, and `None` if it did |
| `Reservation::push` writes a value (SPSC) | The reservation, until `Reservation::publish` |
| A reservation drops with no publication (SPSC) | The reservation drops its values. They were never sent |
| The receiver drops (for MPMC, the last receiver) | The receiver drops each value that is still in the channel |
| `Reservation::publish` comes after the abort (SPSC) | The channel drops the written values, and gives `Aborted` |
| `Reservation::send` comes after the abort (MPMC) | The caller: `TrySendError::Closed` gives it back |

A success means that the channel accepted the value. It does not mean that the receiver took the
value. A reservation larger than the capacity is a refusal, `ReserveError::TooLarge`, and moves no
value.

Use `SendFuture::cancel` to stop a waiting send and keep the value, for example when a timeout
comes first. The `SendFuture` of SPSC is `Unpin`, so poll it through `&mut`, and call `cancel` after
that. Pin the futures of MPMC first, for example with `pin!`, and call `send.as_mut().cancel()`. A
poll of a `SendFuture` after its result gives `Pending`.

## Close the channel

The channel has two close paths: the drain, which delivers each accepted value, and the abort,
which drops them.

| Event | Later sends and reservations | Values in the channel | A pending send |
| --- | --- | --- | --- |
| The last sender drops | None can start | The receiver gets them, then `Closed` | None can exist |
| `Receiver::close` (the drain), from any receiver | Fail. A send gives its value back | The receivers get them, then `Closed` | Ends with `SendError` and its value |
| The last receiver drops (the abort) | Fail. A send gives its value back | The receiver drops them | Ends with `SendError` and its value |

A `Reservation` that the channel accepted before `Receiver::close` can still send its values.
The receiver gets `TryRecvError::Empty`, not `TryRecvError::Closed`, while that reservation can
still send. `Closed` from a receive is terminal: no value is left, and no value can still come.
After the abort, a reservation can send no value.

## Waits

A waiting send waits for a free slot or a close. A waiting receive waits for a value, a close, or
the end of an accepted reservation. The channel keeps the waker of the latest poll of a wait, and
the send, receive, or close that ends the wait wakes that waker. A dropped `SendFuture` or
`RecvFuture` ends its interest.

A blocking form looks again and again for about 5 microseconds, and then parks its thread. So a short
wait, such as the wait for the reply of another thread, makes no call of the system. The park and the
wake of a thread cost about the same time as this spin.

On an MPMC channel, a send that sees a close stops looking for room. A receive checks for values and
reservations before it reports `Closed`. Once the drain ends, the receive skips the spin. A task that
has poll budget left can get `Closed` without a wake.

With no waiting endpoint, an SPSC transfer costs one write of a slot and one atomic
read-modify-write on each side, and it wakes nothing. The read-modify-write also carries the close
flags and the waiting bit, so a close and a send have one order. [rtrb](https://docs.rs/rtrb/0.4.1/rtrb/)
publishes each position with a plain store, but it has no close and no wait. A wait needs a
store-load order on the publication path: the publisher stores the position and then loads the
waiting bit. One read-modify-write takes the place of the store, a fence, and the load.

While no endpoint waits, an MPMC send or receive takes its position with one atomic exchange. A wait, a
reservation, and a close take one short lock. Then each operation takes that lock too, until several in a
row do not need it. The place of a wait is in its future, so a wait allocates nothing, and any number of
tasks can wait. No waker runs under the lock, and no value drops under it. When the system stops a thread
that holds the lock or moves a value, the other endpoints wait until that thread runs again.

Endpoints on different cores take turns at the same memory. With four senders and four receivers that work
for 0.2 µs on each value, one channel with 64 slots moved about 5 million values in a second on Graviton 4
and on Granite Rapids. With one slot it moved 3 to 4 million. When the work for one value takes less than
about 1 µs, send several of them as one value, for example in a `Vec`, or give each worker its own channel.

Give a job queue at least as many slots as it has receivers. The pool spreads jobs of
[0.5 µs or more](scheduling.md#the-turn-of-a-movable-worker) to its workers. With jobs of 1 µs from one sender to
four receivers on four workers, each job took 0.33 µs with 4 slots and 0.29 µs with 64 on Graviton 4. On Granite
Rapids it took 0.42 and 0.32 µs.

## One-shot

`rsasync::channel::oneshot` moves one value from one sender to one receiver, such as a reply, a
join result, or a startup outcome. `oneshot::channel(&budget)` gives a `Sender` and a `Receiver`.
It charges its shared state to the budget before it allocates. A refusal is `Error::Budget`.
The charge ends when both endpoints have dropped.

`Sender::send(value)` takes the sender, so it sends at most one value. It never waits: the channel
has room for the one value. The receiver has the three forms of a receive: `try_recv`, the future
of `recv`, and `recv_blocking`, which needs the `std` feature.

A client that sends one request after the other keeps one receiver (see
[One reply after the other](#one-reply-after-the-other)).

| Outcome | Owner of the value |
| --- | --- |
| `send` succeeds | The channel, until the receiver takes it or the receiver drops |
| `send` finds the receiver gone | The caller: `SendError` gives the value back |
| The receiver drops, or makes its next sender, before it takes a sent value | The receiver drops the value |
| A `RecvFuture` drops | The channel keeps the value: a later receive takes it |

A drop of the sender with no send closes the channel: a receive gives `Closed`, and
`try_recv` gives `TryRecvError::Closed`. After the receiver took the value, each later receive
gives `Closed` too. A send and a drop of the receiver change one atomic word, so the first of them
decides the owner: the value never has two owners and is never lost.

```rust
use core::num::NonZeroU64;
use std::thread;

use rsasync::capacity::Budget;
use rsasync::channel::{Closed, oneshot};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let budget = Budget::new(NonZeroU64::new(4096).unwrap());
    let (sender, mut receiver) = oneshot::channel::<u32>(&budget)?;

    let worker = thread::spawn(move || sender.send(7));
    assert_eq!(receiver.recv_blocking(), Ok(7));
    assert!(worker.join().expect("the worker does not panic").is_ok());
    // The one value is taken, and no other can come.
    assert_eq!(receiver.recv_blocking(), Err(Closed));
    Ok(())
}
```

### One reply after the other

`Receiver::new(&budget)` makes a receiver with no sender. `Receiver::sender` then makes the sender of
the next reply, in the memory of the last one. So the client allocates and charges one time, and no
later request can fail for memory:

```rust
use core::num::NonZeroU64;
use std::thread;

use rsasync::capacity::Budget;
use rsasync::channel::{mpmc, oneshot};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let budget = Budget::new(NonZeroU64::new(4096).unwrap());
    let (requests, inbox) = mpmc::channel::<(u32, oneshot::Sender<u32>)>(&budget, 4)?;
    let server = thread::spawn(move || {
        while let Ok((value, reply)) = inbox.recv_blocking() {
            let _sent = reply.send(value * 2);
        }
    });

    let mut answer = oneshot::Receiver::new(&budget)?;
    for value in 1..=3 {
        let reply = answer.sender().expect("the last sender ended with its answer");
        requests.send_blocking((value, reply))?;
        assert_eq!(answer.recv_blocking(), Ok(value * 2));
    }
    drop(requests);
    server.join().expect("the server does not panic");
    Ok(())
}
```

`Receiver::sender` gives `None` while the last sender lives, for example while the server still works
on a request that the client gave up. Make a new channel then.

The examples are the examples of the `rsasync::channel::oneshot` documentation, which `cargo xtask
test` runs.

## Events

`rsasync::event::Event` wakes waiting tasks with no value. `Event::new()` makes an event. It
allocates nothing and needs no budget. Share the event with a reference or an `Arc`.

- `event.wait()` gives a `Wait` future, which gives `()` when a notification ends the wait. Pin
  the future before you poll it, for example with `.await` or `pin!`.
- `event.notify_one()` wakes the first waiter. With no waiter, it keeps one permit, which the next
  wait takes at its first poll. A second `notify_one` with no waiter keeps no second permit.
- `event.notify_all()` wakes each waiter that waits at its call, and keeps no permit.

A wait counts from the call of `wait`, not from the first poll of its future. Thus a `notify_all`
after that call ends the future, also before its first poll. To wait for a condition that another
task changes and then notifies:

1. Call `event.wait()`.
2. Check the condition. If it holds, drop the future and continue.
3. Await the future, and then check the condition again.

A notification that comes between step 2 and step 3 then ends the wait.

Order and cancellation:

- The waiters are in the order of their first polls. `notify_one` wakes the first waiter.
- A drop of the future stops its wait. When `notify_one` chose the future, and the future did not
  give `()`, the drop gives the notification to the next waiter. With no waiter, the drop keeps the
  notification as the permit.
- A forgotten future keeps its place. A `notify_one` can choose it, and that notification is then
  lost. Drop each future that you do not poll again.

The waiter of a wait lives in its future, so any number of tasks can wait, and the event has no
error. `notify_all` frees the lock of the event after each two waiters. No waker runs under that lock,
so a waker can call the event again.

```rust
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use rsasync::event::Event;

fn main() {
    let event = Event::new();
    let mut cx = Context::from_waker(Waker::noop());

    // A notification of one with no waiter keeps one permit, and the next wait takes it.
    event.notify_one();
    assert_eq!(pin!(event.wait()).poll(&mut cx), Poll::Ready(()));

    // A notification of all ends each wait that started before it.
    let mut first = pin!(event.wait());
    let second = pin!(event.wait());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    event.notify_all();
    assert_eq!(first.poll(&mut cx), Poll::Ready(()));
    assert_eq!(second.poll(&mut cx), Poll::Ready(()));
}
```

## Once-cells

`rsasync::once::OnceCell` holds a value that one caller makes while each other caller waits for it, for
example a configuration or a connection that many tasks need. It needs the feature `std`, which is on by
default, and no runtime. `OnceCell::new()` is `const`, so a `static` can hold a cell.

- `cell.get_or_init(init)` gives the value. When the cell is empty, one caller runs its `init`, and the
  others wait. They all wake when the value comes.
- `cell.get_or_try_init(init)` is the form for an `init` that can fail. Its caller gets the error, and the
  cell stays empty. The next caller then runs its own `init`.
- `cell.get()` gives the value, or `None`. It never waits.

A call that drops or panics in its `init` also gives its turn to the next caller. An `init` that waits for
its own cell waits for ever.

```rust
use core::num::ParseIntError;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use rsasync::once::OnceCell;

static LIMIT: OnceCell<u32> = OnceCell::new();

async fn limit(setting: &str) -> Result<&'static u32, ParseIntError> {
    LIMIT.get_or_try_init(async || setting.parse()).await
}

fn main() {
    let mut cx = Context::from_waker(Waker::noop());
    let mut read = |setting| pin!(limit(setting)).poll(&mut cx);
    // An error leaves the cell empty, so the next call tries again.
    assert!(matches!(read("many"), Poll::Ready(Err(_))));
    assert_eq!(read("64"), Poll::Ready(Ok(&64)));
    // The cell has its value, so the initializer does not run.
    assert_eq!(read("0"), Poll::Ready(Ok(&64)));
}
```
