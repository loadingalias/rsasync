# Capacity

`rsasync::capacity` counts the units that the runtime, the libraries, and the application reserve, for example bytes of memory.
The application makes one `Budget` and gives a clone to each of them, so all charges come from one total.
In a container, [size it from the memory limit](runtime.md#stay-below-the-memory-limit).

## Reserve units

- `Budget::new(bound)` makes a budget with a fixed bound. Each clone shares its units.
- `Budget::reserve(amount)` gives a `Permit`, or refuses with `Exhausted` and changes nothing.
  The refusal has the requested units and the free units.
- A permit releases its units one time: when it drops, or at `Permit::release`. It can move to another owner or thread.
- `Permit::split(amount)` moves units into a new permit. Each part releases only its own units, so it can outlive the other part.
- `Budget::available` is a snapshot, because other owners can change it at any time. Only a permit makes units yours.

This example gives one budget to two libraries and to the application:

```rust
use core::num::NonZeroU64;

use rsasync::capacity::{Budget, Exhausted, Permit};

/// A library that charges the memory of each connection that it accepts.
struct Server {
    budget: Budget,
}

impl Server {
    fn accept(&self) -> Result<Permit, Exhausted> {
        self.budget.reserve(16 * 1024)
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The application makes the one budget, and gives a clone to each library.
    let budget = Budget::new(NonZeroU64::new(64 * 1024).unwrap());
    let server = Server { budget: budget.clone() };
    let cache = budget.clone(); // a second library

    let connection = server.accept()?;
    let entry = cache.reserve(40 * 1024)?;
    assert_eq!(budget.available(), 8 * 1024);

    // The next connection does not fit. The refusal tells what is free, and nothing changes.
    let refused = server.accept().unwrap_err();
    assert_eq!((refused.requested, refused.available), (16 * 1024, 8 * 1024));

    // A release makes the units free again, one time.
    drop(entry);
    connection.release();
    assert_eq!(budget.available(), 64 * 1024);
    Ok(())
}
```

A `buffer::Pool` charges its slots, their entries, and its shared state when it is made,
and each further buffer when it gives it (see [Receive into pool slots](buffer-ownership.md#receive-into-pool-slots)).

A budget is one allocation of `Budget::ALLOCATION_BYTES` bytes. `Budget::new` aborts when the allocator refuses it, as `std` does.
`Budget::try_new` gives `AllocError` instead.

## Wait for free units

`Budget::acquire(amount)` is a future that waits for its units and then gives their permit:

```rust
use rsasync::capacity::{AboveBound, Budget};

/// Does the work of one connection when the budget has a unit for it.
async fn serve(connections: &Budget) -> Result<(), AboveBound> {
    let permit = connections.acquire(1).await?;
    // The work of the connection. The drop of the permit then gives the unit to the next waiter.
    drop(permit);
    Ok(())
}
```

- Any executor can poll it. It allocates nothing, so any number of tasks can wait.
- It refuses with `AboveBound` when the amount is above the bound, because no release could end the wait.
- A state machine that polls by hand keeps an `Acquirer` from `Budget::acquirer`.
  Each `Acquirer::poll_acquire` can ask for another amount, and the wait keeps its place. `Acquirer::stop` ends the wait.

### Order

1. Waiters get their units first in, first out. A wait starts at its first poll.
2. A release gives its units to the first waiters for which enough are free, and wakes only them. No other request can take these units.
3. A new wait goes behind each waiter, also when its units are free. Thus small waits do not pass a large one.
4. A reservation that does not wait, such as `Budget::reserve` or `Credit::charge`, takes free units at once, also when tasks wait.
   A stream of them can delay a large waiter for as long as it continues.

A release never waits for another thread. While a task waits, a reservation and `Budget::available` can wait for a thread
that changes this order. That takes some tens of nanoseconds, or longer when the system stopped that thread.
They can also wake a waiter whose units a release gave at that moment.

### Cancellation

A drop of the future or of the acquirer stops the wait. Units that it already got go to the next waiter.
A forgotten waiter (`mem::forget`) keeps its place, and the waiters behind it wait too.

## Charge small amounts from a credit

Each reservation and each release changes a word that all owners of the budget share.
A worker or a session that makes many small charges uses a `Credit` from `Budget::credit(idle_bound)` instead:

- `Credit::charge(amount)` takes idle units of the credit, with no change of the budget. When too few are idle, it takes one batch
  from the budget: what the charge needs, and up to `idle_bound` more. It refuses with `Exhausted` and changes nothing.
- `Credit::refund(amount)` makes charged units idle again, and gives the idle units above `idle_bound` back to the budget.
  It refuses with `NotCharged` when fewer units are charged.
- `Credit::split(amount)` charges units into a separate permit, which can outlive the credit.
- `Credit::join(permit)` takes the units of a permit of the same budget as idle units, also above `idle_bound`. A session that
  [waited](#wait-for-free-units) for units then charges them. If it releases the permit first, the next waiter gets them.
- Idle units stay reserved in the budget. The drop of the credit releases its charged and its idle units.

```rust
use core::num::NonZeroU64;

use rsasync::capacity::Budget;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let budget = Budget::new(NonZeroU64::new(1024 * 1024).unwrap());

    // A session charges each frame to its credit, and keeps at most 64 KiB idle.
    let mut session = budget.credit(64 * 1024);
    for _ in 0..100 {
        session.charge(512)?; // only the first charge takes units from the budget
    }
    assert_eq!(session.charged(), 100 * 512);

    // The refund keeps 64 KiB idle, and they stay reserved in the budget.
    session.refund(100 * 512)?;
    assert_eq!(session.idle(), 64 * 1024);
    assert_eq!(budget.available(), 1024 * 1024 - 64 * 1024);

    drop(session);
    assert_eq!(budget.available(), 1024 * 1024);
    Ok(())
}
```

## Zero and large totals

- A request for zero units always succeeds at once, also when no unit is free or when tasks wait.
- The bound is a `NonZeroU64`. A bound above 2^61 - 1 counts as 2^61 - 1.
- Units are `u64` on every target, also on 32-bit targets such as `wasm32`.

## Check the concurrent code

`cargo xtask explore -p rstypes` runs the races of releases, waits, and cancels (see [Explore concurrent code](concurrency-exploration.md)).
