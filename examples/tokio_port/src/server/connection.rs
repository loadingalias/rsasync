//! One connection: it gives the requests of its stream, and it sends the replies.

use rsasync::buffer::{Buffer as _, Lease};
use rsasync::movable::TcpStream;

use super::Error;
use super::frame::{self, Reply, Request};

pub(super) struct Connection {
    stream: TcpStream,
    /// The received bytes that no request took.
    received: Vec<u8>,
}

impl Connection {
    pub(super) const fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            received: Vec::new(),
        }
    }

    /// The next request, or `None` when the client closed the stream after a complete one.
    ///
    /// A `select` can drop this future, and no byte gets lost: a receive that waits holds no buffer,
    /// and the next receive gives the bytes that a dropped one did not give.
    pub(super) async fn read(&mut self) -> Result<Option<Request>, Error> {
        loop {
            if let Some((request, length)) = frame::request(&self.received)? {
                self.received.drain(..length);
                return Ok(Some(request));
            }
            let received = self.stream.recv_selected()?.await??;
            if received.initialized() == 0 {
                return if self.received.is_empty() {
                    Ok(None)
                } else {
                    Err("the client closed the stream in a request".into())
                };
            }
            self.received.extend_from_slice(received.bytes());
        }
    }

    /// Sends `reply`. One send can take only the first part of the bytes, so the rest follows it.
    pub(super) async fn write(&mut self, reply: &Reply<'_>) -> Result<(), Error> {
        let mut bytes = Vec::new();
        reply.write(&mut bytes)?;
        let mut rest = Lease::from(bytes);
        while rest.initialized() > 0 {
            let sent;
            (sent, rest) = self.stream.send(rest)?.await?;
            rest.narrow(sent?..).ok_or("a send took more than its lease")?;
        }
        Ok(())
    }
}
