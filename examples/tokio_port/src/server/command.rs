//! The commands: `GET`, `SET`, `PUBLISH`, `SUBSCRIBE`, `UNSUBSCRIBE`, and `PING`.

use core::time::Duration;

use rsasync::buffer::Buffer as _;
use rsasync::channel::mpmc::Receiver;
use rsasync::task::{First, select};

use super::Error;
use super::connection::Connection;
use super::db::Db;
use super::frame::Reply;

const ARGUMENTS_WRONG: &str = "protocol error; the number of arguments is wrong";

/// Does the command of `request`, and sends its reply. An error ends the connection.
pub(super) async fn run(
    request: &[Vec<u8>],
    db: &Db,
    connection: &mut Connection,
    stopped: &Receiver<()>,
) -> Result<(), Error> {
    let value;
    let (name, arguments) = parse(request)?;
    let reply = match (name.as_str(), arguments) {
        ("get", [key]) => {
            value = db.get(str::from_utf8(key)?);
            value.as_ref().map_or(Reply::Null, |value| Reply::Bulk(value.bytes()))
        }
        ("set", [key, value, expiration @ ..]) => {
            db.set(str::from_utf8(key)?, value, expire(expiration)?)?;
            Reply::Simple("OK")
        }
        ("publish", [channel, message]) => Reply::Integer(db.publish(str::from_utf8(channel)?, message)?),
        ("ping", []) => Reply::Simple("PONG"),
        ("ping", [message]) => Reply::Bulk(message),
        ("subscribe", [_, ..]) => return subscribe(names(arguments)?, db, connection, stopped).await,
        ("get" | "set" | "publish" | "ping" | "subscribe", _) => return Err(ARGUMENTS_WRONG.into()),
        (name, _) => Reply::Unknown(name),
    };
    connection.write(&reply).await
}

/// The name of a command in lowercase, and its arguments.
fn parse(request: &[Vec<u8>]) -> Result<(String, &[Vec<u8>]), Error> {
    let (name, arguments) = request
        .split_first()
        .ok_or("protocol error; a request has no command")?;
    Ok((str::from_utf8(name)?.to_lowercase(), arguments))
}

/// The time until the expiration of a `SET`.
fn expire(arguments: &[Vec<u8>]) -> Result<Option<Duration>, Error> {
    let (unit, count) = match arguments {
        [] => return Ok(None),
        [unit, count] => (unit.to_ascii_lowercase(), str::from_utf8(count)?.parse()?),
        _ => return Err(ARGUMENTS_WRONG.into()),
    };
    match unit.as_slice() {
        b"ex" => Ok(Some(Duration::from_secs(count))),
        b"px" => Ok(Some(Duration::from_millis(count))),
        _ => Err("`SET` takes only `EX` or `PX` after the value".into()),
    }
}

/// The names of channels.
fn names(arguments: &[Vec<u8>]) -> Result<Vec<String>, Error> {
    arguments
        .iter()
        .map(|name| Ok(str::from_utf8(name)?.to_owned()))
        .collect()
}

/// Subscribes to `channels`, and sends their messages until the client or the server ends. The client
/// can add and remove channels, and it can do no other command.
async fn subscribe(
    mut channels: Vec<String>,
    db: &Db,
    connection: &mut Connection,
    stopped: &Receiver<()>,
) -> Result<(), Error> {
    let mut subscriber = db.subscriber()?;
    loop {
        for channel in channels.drain(..) {
            subscriber.subscribe(&channel)?;
            confirm("subscribe", &channel, subscriber.channels.len(), connection).await?;
        }
        // The order is the priority. A flood of messages delays neither the stop nor a request.
        let request = match select(stopped.recv(), select(connection.read(), subscriber.messages.recv())).await {
            First::Left(_) => return Ok(()),
            First::Right(First::Left(request)) => request?,
            First::Right(First::Right(message)) => {
                let message = message?;
                let parts = [b"message", message.channel.as_bytes(), &message.bytes].map(Reply::Bulk);
                connection.write(&Reply::Array(&parts)).await?;
                continue;
            }
        };
        let Some(request) = request else {
            return Ok(());
        };
        let (name, arguments) = parse(&request)?;
        match (name.as_str(), arguments) {
            ("subscribe", []) => return Err(ARGUMENTS_WRONG.into()),
            ("subscribe", _) => channels = names(arguments)?,
            ("unsubscribe", _) => {
                let mut channels = names(arguments)?;
                if channels.is_empty() {
                    channels.extend(subscriber.channels.iter().cloned());
                }
                for channel in channels {
                    subscriber.unsubscribe(&channel);
                    confirm("unsubscribe", &channel, subscriber.channels.len(), connection).await?;
                }
            }
            (name, _) => connection.write(&Reply::Unknown(name)).await?,
        }
    }
}

/// Tells the client that it subscribed to `channel` or left it, and the number of its channels.
async fn confirm(change: &str, channel: &str, count: usize, connection: &mut Connection) -> Result<(), Error> {
    let parts = [
        Reply::Bulk(change.as_bytes()),
        Reply::Bulk(channel.as_bytes()),
        Reply::Integer(count),
    ];
    connection.write(&Reply::Array(&parts)).await
}
