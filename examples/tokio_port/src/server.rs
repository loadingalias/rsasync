//! The server: it accepts the connections, gives a task to each one, and ends them.

mod command;
mod connection;
mod db;
mod frame;
#[cfg(test)]
mod tests;

use core::fmt::Display;
use core::future::poll_fn;
use core::num::NonZeroU64;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::io::Write as _;
use std::sync::Arc;

use rsasync::capacity::Budget;
use rsasync::channel::mpmc::{self, Receiver};
use rsasync::clock::NativeClock;
use rsasync::movable::{TcpListener, TcpStream};
use rsasync::task;
use rsasync::time::{Deadline, Suspend};

use connection::Connection;
use db::Db;

pub(crate) type Error = Box<dyn core::error::Error + Send + Sync>;

/// The most connections at one time. The next ones wait in the queue of the listener.
const CONNECTIONS_MAX: NonZeroU64 = NonZeroU64::new(250).expect("the limit is above zero");
/// The most bytes of the keys, the values, the channels, and the messages that wait.
const BYTES_MAX: NonZeroU64 = NonZeroU64::new(256 << 20).expect("the limit is above zero");
/// The longest wait after an accept that failed.
const ACCEPT_WAIT_MAX: Duration = Duration::from_secs(64);

/// Serves the connections of `listener` until `shutdown` completes. Then each connection completes
/// its command and ends, for `grace` at most. The drop of the runtime cancels the rest, such as a
/// reply to a client that does not read.
pub(crate) async fn run<T>(
    listener: TcpListener,
    shutdown: impl Future<Output = Result<T, Error>>,
    grace: Duration,
) -> Result<T, Error> {
    let bytes = Budget::try_new(BYTES_MAX)?;
    let clock = NativeClock::new(Suspend::Pauses)?;
    let db = Arc::new(Db::new(bytes.clone(), clock));
    let connections = Budget::try_new(CONNECTIONS_MAX)?;
    // No task sends on this channel. The drop of `running` ends the wait of each receiver.
    let (running, stopped) = mpmc::channel(&bytes, 1)?;

    let work = select(db.purge(), accept_all(listener, &db, clock, &connections, &stopped));
    let ended = match select(shutdown, work).await {
        First::Left(ended) => ended,
        First::Right(First::Left(Err(error)) | First::Right(Err(error))) => Err(error),
    };
    drop(running);
    // Each connection holds one permit, so all permits are free when the last one ended.
    let grace = task::timer(Deadline::at(clock.now().checked_add(grace)?))?;
    select(connections.acquire(CONNECTIONS_MAX.get()), grace).await;
    ended
}

/// Gives a movable task to each connection.
async fn accept_all(
    mut listener: TcpListener,
    db: &Arc<Db>,
    clock: NativeClock,
    connections: &Budget,
    stopped: &Receiver<()>,
) -> Result<!, Error> {
    loop {
        let permit = connections.acquire(1).await?;
        let stream = accept(&mut listener, clock).await?;
        let (db, stopped) = (Arc::clone(db), stopped.clone());
        let task = task::spawn_movable_spread(async move {
            if let Err(error) = serve(stream, &db, &stopped).await {
                report(&error);
            }
            drop(permit);
        });
        // A refusal gives the future back, and its drop closes the connection. The server goes on.
        if let Err(refused) = task {
            report(&refused);
        }
    }
}

/// Reports why a connection ended. The server goes on when the report fails.
fn report(error: &dyn Display) {
    drop(writeln!(std::io::stderr(), "a connection ended: {error}"));
}

/// The next connection. After an accept that failed, it waits 1 second, and then twice as long after
/// each further one.
async fn accept(listener: &mut TcpListener, clock: NativeClock) -> Result<TcpStream, Error> {
    let mut wait = Duration::from_secs(1);
    loop {
        match listener.accept()?.await? {
            Ok((stream, _)) => return Ok(stream),
            Err(error) if wait > ACCEPT_WAIT_MAX => return Err(error.into()),
            Err(_) => task::timer(Deadline::at(clock.now().checked_add(wait)?))?.await?,
        }
        wait *= 2;
    }
}

/// Does the commands of one connection until the client or the server ends it.
async fn serve(stream: TcpStream, db: &Db, stopped: &Receiver<()>) -> Result<(), Error> {
    let mut connection = Connection::new(stream);
    loop {
        // The stop comes first, so a client that always has a request cannot delay it.
        let First::Right(request) = select(stopped.recv(), connection.read()).await else {
            return Ok(());
        };
        let Some(request) = request? else {
            return Ok(());
        };
        command::run(&request, db, &mut connection, stopped).await?;
    }
}

/// The future that completed first.
enum First<A, B> {
    Left(A),
    Right(B),
}

/// Waits for the first of two futures, and drops the other one. It polls `left` first.
async fn select<A: Future, B: Future>(left: A, right: B) -> First<A::Output, B::Output> {
    let (mut left, mut right) = (pin!(left), pin!(right));
    poll_fn(|cx| {
        if let Poll::Ready(output) = left.as_mut().poll(cx) {
            return Poll::Ready(First::Left(output));
        }
        right.as_mut().poll(cx).map(First::Right)
    })
    .await
}
