//! The protocol of Redis: the parts of a request, and the bytes of a reply. This code needs no
//! runtime.

use std::io::Write as _;

use super::Error;

/// The most bytes of the parts of one request.
const REQUEST_BYTES_MAX: usize = 1 << 20;
/// The most parts of one request.
const PARTS_MAX: usize = 1024;
/// The most bytes of a line: a count, a length, or a part that has no length.
const LINE_BYTES_MAX: usize = 1024;

/// The parts of a request: the name of a command, and its arguments.
pub(super) type Request = Vec<Vec<u8>>;

/// The request at the start of `bytes`, and its length. It is `None` when the end of the request did
/// not arrive.
pub(super) fn request(bytes: &[u8]) -> Result<Option<(Request, usize)>, Error> {
    let Some(Line { kind, text, mut rest }) = line(bytes)? else {
        return Ok(None);
    };
    if kind != b'*' {
        return Err("protocol error; a request is not an array".into());
    }
    let mut parts = Vec::new();
    let mut room = REQUEST_BYTES_MAX;
    for _ in 0..number(text, PARTS_MAX)? {
        let Some(part) = line(rest)? else {
            return Ok(None);
        };
        let (part, after) = match part.kind {
            b'+' | b':' => (part.text, part.rest),
            b'$' => match part.rest.split_at_checked(number(part.text, room)?) {
                Some((bytes, [b'\r', b'\n', after @ ..])) => (bytes, after),
                None | Some((_, [] | [b'\r'])) => return Ok(None),
                Some(_) => return Err("protocol error; a part is longer than its length".into()),
            },
            _ => return Err("protocol error; a part is not a string or an integer".into()),
        };
        room = room
            .checked_sub(part.len())
            .ok_or("protocol error; the request is too long")?;
        parts.push(part);
        rest = after;
    }
    let request = parts.into_iter().map(<[u8]>::to_vec).collect();
    Ok(Some((request, bytes.len() - rest.len())))
}

struct Line<'a> {
    kind: u8,
    text: &'a [u8],
    /// The bytes after the line.
    rest: &'a [u8],
}

/// The line at the start of `bytes`, or `None` when its end did not arrive.
fn line(bytes: &[u8]) -> Result<Option<Line<'_>>, Error> {
    let near = &bytes[..bytes.len().min(LINE_BYTES_MAX)];
    let Some(end) = near.array_windows().position(|pair| pair == b"\r\n") else {
        return if near.len() < LINE_BYTES_MAX {
            Ok(None)
        } else {
            Err("protocol error; a line is too long".into())
        };
    };
    let (&kind, text) = bytes[..end].split_first().ok_or("protocol error; a line is empty")?;
    let rest = &bytes[end + 2..];
    Ok(Some(Line { kind, text, rest }))
}

/// The number that `text` gives, up to `max`.
fn number(text: &[u8], max: usize) -> Result<usize, Error> {
    let number = str::from_utf8(text)?.parse()?;
    if number > max {
        return Err(format!("protocol error; {number} is more than {max}").into());
    }
    Ok(number)
}

/// A reply of the server.
pub(super) enum Reply<'a> {
    Simple(&'a str),
    /// The error for a command that the server does not know, or does not take now.
    Unknown(&'a str),
    Integer(usize),
    Bulk(&'a [u8]),
    Null,
    Array(&'a [Self]),
}

impl Reply<'_> {
    pub(super) fn write(&self, out: &mut Vec<u8>) -> std::io::Result<()> {
        match self {
            Self::Simple(text) => write!(out, "+{text}\r\n"),
            Self::Unknown(name) => write!(out, "-ERR unknown command '{}'\r\n", name.escape_default()),
            Self::Integer(number) => write!(out, ":{number}\r\n"),
            Self::Bulk(bytes) => {
                write!(out, "${}\r\n", bytes.len())?;
                out.extend_from_slice(bytes);
                out.write_all(b"\r\n")
            }
            Self::Null => out.write_all(b"$-1\r\n"),
            Self::Array(replies) => {
                write!(out, "*{}\r\n", replies.len())?;
                replies.iter().try_for_each(|reply| reply.write(out))
            }
        }
    }
}
