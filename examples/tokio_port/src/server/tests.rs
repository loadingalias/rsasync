//! The server tests of mini-redis with the same bytes, and the contracts that they leave open. The
//! client is a blocking socket of the standard library, so it shares no code with the server.

use core::net::{Ipv4Addr, SocketAddr};
use core::time::Duration;
use std::io::{ErrorKind, Read as _, Write as _};
use std::net::{Shutdown, TcpStream};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Instant;

use rsasync::driver::TcpOptions;
use rsasync::event::Event;
use rsasync::movable::TcpListener;
use rsasync::runtime::Runtime;

use super::Error;
use super::frame;

/// Gives `journey` the address of a server, and stops the server after it. It returns when the
/// server ended.
fn serve<T>(journey: impl FnOnce(SocketAddr) -> T) -> T {
    let stop = Arc::new(Event::new());
    let (sender, address) = mpsc::channel();
    let server = thread::spawn({
        let stop = Arc::clone(&stop);
        move || {
            let runtime = Runtime::builder().movable_workers(2).build()?;
            let served = runtime.block_on(async move {
                let any = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
                let listener = TcpListener::bind(any, TcpOptions::default())?.await??;
                sender.send(listener.local_addr())?;
                let stop = async {
                    let _: () = stop.wait().await;
                    Ok::<_, Error>(())
                };
                super::run(listener, stop, Duration::from_millis(200)).await
            });
            served.map_err(|error| error.to_string())?
        }
    });
    let outcome = journey(address.recv().unwrap());
    stop.notify_one();
    server.join().unwrap().unwrap();
    outcome
}

/// A connection to the server. A reply that does not come fails its test after 10 seconds.
fn connect(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    stream
}

/// Expects exactly the bytes of `reply` next.
#[track_caller]
fn expect(stream: &mut TcpStream, reply: &[u8]) {
    let mut bytes = vec![0; reply.len()];
    stream.read_exact(&mut bytes).unwrap();
    assert_eq!(bytes.escape_ascii().to_string(), reply.escape_ascii().to_string());
}

/// Expects no byte for 100 ms.
#[track_caller]
fn expect_nothing(stream: &mut TcpStream) {
    let limit = stream.read_timeout().unwrap();
    stream.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
    let error = stream.read(&mut [0]).unwrap_err();
    assert!(
        matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
        "{error}"
    );
    stream.set_read_timeout(limit).unwrap();
}

/// Sends the bytes of `request`, and expects exactly the bytes of `reply`.
#[track_caller]
fn call(stream: &mut TcpStream, request: &[u8], reply: &[u8]) {
    stream.write_all(request).unwrap();
    expect(stream, reply);
}

/// Expects the end of the stream next.
#[track_caller]
fn expect_end(stream: &mut TcpStream) {
    assert_eq!(stream.read(&mut [0]).unwrap(), 0);
}

#[test]
fn key_value_get_set() {
    serve(|address| {
        let mut stream = connect(address);
        call(&mut stream, b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n", b"$-1\r\n");
        call(
            &mut stream,
            b"*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n",
            b"+OK\r\n",
        );
        // The client ends its direction right after the request, and still gets the reply.
        stream.write_all(b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n").unwrap();
        stream.shutdown(Shutdown::Write).unwrap();
        expect(&mut stream, b"$5\r\nworld\r\n");
        expect_end(&mut stream);
    });
}

/// The test of mini-redis pauses its clock. This one waits for the real expiration.
#[test]
fn key_value_timeout() {
    serve(|address| {
        let mut stream = connect(address);
        // This expiration, in 10 years, is after the range of a timer. It must not stop the others.
        let far = b"*5\r\n$3\r\nSET\r\n$3\r\nfar\r\n$3\r\nkey\r\n+EX\r\n:315360000\r\n";
        call(&mut stream, far, b"+OK\r\n");
        let start = Instant::now();
        let set = b"*5\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n+EX\r\n:1\r\n";
        call(&mut stream, set, b"+OK\r\n");
        let get = b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n";
        call(&mut stream, get, b"$5\r\nworld\r\n");
        // The key goes at its expiration or later, and never before it.
        loop {
            stream.write_all(get).unwrap();
            let mut reply = [0; 5];
            stream.read_exact(&mut reply).unwrap();
            if reply == *b"$-1\r\n" {
                break;
            }
            expect(&mut stream, b"orld\r\n");
            assert!(start.elapsed() < Duration::from_secs(10), "the key did not expire");
            thread::sleep(Duration::from_millis(20));
        }
        assert!(start.elapsed() >= Duration::from_secs(1));
    });
}

#[test]
fn pub_sub() {
    serve(|address| {
        let mut publisher = connect(address);
        let world = b"*3\r\n$7\r\nPUBLISH\r\n$5\r\nhello\r\n$5\r\nworld\r\n";
        call(&mut publisher, world, b":0\r\n");

        let mut one = connect(address);
        let subscribed = b"*3\r\n$9\r\nsubscribe\r\n$5\r\nhello\r\n:1\r\n";
        call(&mut one, b"*2\r\n$9\r\nSUBSCRIBE\r\n$5\r\nhello\r\n", subscribed);
        call(&mut publisher, world, b":1\r\n");
        expect(&mut one, b"*3\r\n$7\r\nmessage\r\n$5\r\nhello\r\n$5\r\nworld\r\n");

        let mut two = connect(address);
        call(
            &mut two,
            b"*3\r\n$9\r\nSUBSCRIBE\r\n$5\r\nhello\r\n$3\r\nfoo\r\n",
            subscribed,
        );
        expect(&mut two, b"*3\r\n$9\r\nsubscribe\r\n$3\r\nfoo\r\n:2\r\n");
        call(
            &mut publisher,
            b"*3\r\n$7\r\nPUBLISH\r\n$5\r\nhello\r\n$5\r\njazzy\r\n",
            b":2\r\n",
        );
        call(
            &mut publisher,
            b"*3\r\n$7\r\nPUBLISH\r\n$3\r\nfoo\r\n$3\r\nbar\r\n",
            b":1\r\n",
        );
        expect(&mut one, b"*3\r\n$7\r\nmessage\r\n$5\r\nhello\r\n$5\r\njazzy\r\n");
        expect(&mut two, b"*3\r\n$7\r\nmessage\r\n$5\r\nhello\r\n$5\r\njazzy\r\n");
        expect_nothing(&mut one);
        expect(&mut two, b"*3\r\n$7\r\nmessage\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
    });
}

#[test]
fn manage_subscription() {
    serve(|address| {
        let mut publisher = connect(address);
        let mut subscriber = connect(address);
        call(
            &mut subscriber,
            b"*2\r\n$9\r\nSUBSCRIBE\r\n$5\r\nhello\r\n",
            b"*3\r\n$9\r\nsubscribe\r\n$5\r\nhello\r\n:1\r\n",
        );
        call(
            &mut subscriber,
            b"*2\r\n$9\r\nSUBSCRIBE\r\n$3\r\nfoo\r\n",
            b"*3\r\n$9\r\nsubscribe\r\n$3\r\nfoo\r\n:2\r\n",
        );
        call(
            &mut subscriber,
            b"*2\r\n$11\r\nUNSUBSCRIBE\r\n$5\r\nhello\r\n",
            b"*3\r\n$11\r\nunsubscribe\r\n$5\r\nhello\r\n:1\r\n",
        );
        call(
            &mut publisher,
            b"*3\r\n$7\r\nPUBLISH\r\n$5\r\nhello\r\n$5\r\nworld\r\n",
            b":0\r\n",
        );
        call(
            &mut publisher,
            b"*3\r\n$7\r\nPUBLISH\r\n$3\r\nfoo\r\n$3\r\nbar\r\n",
            b":1\r\n",
        );
        expect(&mut subscriber, b"*3\r\n$7\r\nmessage\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
        expect_nothing(&mut subscriber);
        let unsubscribed = b"*3\r\n$11\r\nunsubscribe\r\n$3\r\nfoo\r\n:0\r\n";
        call(&mut subscriber, b"*1\r\n$11\r\nunsubscribe\r\n", unsubscribed);
    });
}

#[test]
fn send_error_unknown_command() {
    serve(|address| {
        let mut stream = connect(address);
        call(
            &mut stream,
            b"*2\r\n$3\r\nFOO\r\n$5\r\nhello\r\n",
            b"-ERR unknown command 'foo'\r\n",
        );
    });
}

/// The two upstream tests `send_error_get_set_after_subscribe` and
/// `send_error_publish_after_subscribe`.
#[test]
fn send_error_after_subscribe() {
    serve(|address| {
        let mut stream = connect(address);
        call(
            &mut stream,
            b"*2\r\n$9\r\nsubscribe\r\n$5\r\nhello\r\n",
            b"*3\r\n$9\r\nsubscribe\r\n$5\r\nhello\r\n:1\r\n",
        );
        let set = b"*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n";
        call(&mut stream, set, b"-ERR unknown command 'set'\r\n");
        call(
            &mut stream,
            b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n",
            b"-ERR unknown command 'get'\r\n",
        );
        let publish = b"*3\r\n$7\r\nPUBLISH\r\n$5\r\nhello\r\n$5\r\nworld\r\n";
        call(&mut stream, publish, b"-ERR unknown command 'publish'\r\n");
    });
}

/// The tests `ping_pong_without_message` and `ping_pong_with_message_param` of the client of
/// mini-redis.
#[test]
fn ping_pong() {
    serve(|address| {
        let mut stream = connect(address);
        call(&mut stream, b"*1\r\n$4\r\nPING\r\n", b"+PONG\r\n");
        let message = "$12\r\n你好世界\r\n".as_bytes();
        call(&mut stream, &[b"*2\r\n$4\r\nPING\r\n", message].concat(), message);
    });
}

/// A request can arrive in any number of parts, and many requests can arrive at once.
#[test]
fn a_request_waits_for_all_its_bytes() {
    let ping = b"*2\r\n$4\r\nPING\r\n+a\r\n";
    for end in 0..ping.len() {
        assert!(matches!(frame::request(&ping[..end]), Ok(None)), "{end} bytes");
    }
    let (request, length) = frame::request(&[ping, &ping[..9]].concat()).unwrap().unwrap();
    assert_eq!(request, [b"PING".to_vec(), b"a".to_vec()]);
    assert_eq!(length, ping.len());
    serve(|address| call(&mut connect(address), &ping.repeat(3), &b"$1\r\na\r\n".repeat(3)));
}

/// A request that breaks the protocol or a limit ends its connection, and no other one.
#[test]
fn a_bad_request_ends_only_its_connection() {
    // One part takes all bytes of a request, so the next one has no room.
    let full = [b"*3\r\n$1048576\r\n".as_slice(), &[b'a'; 1 << 20], b"\r\n+a\r\n"].concat();
    let endless = [b"*1\r\n+".as_slice(), &[b'a'; 1023]].concat();
    let requests: [&[u8]; 10] = [
        b"$-2\r\n",
        b"\r\n",
        b"*-1\r\n",
        b"*0\r\n",
        b"*1025\r\n",
        b"*1\r\n$1048577\r\n",
        b"*1\r\n$1\r\nab\r\n",
        b"*5\r\n+SET\r\n+a\r\n+b\r\n+EX\r\n:18446744073709551615\r\n",
        &full,
        &endless,
    ];
    serve(|address| {
        let mut other = connect(address);
        for request in requests {
            let mut stream = connect(address);
            stream.write_all(request).unwrap();
            expect_end(&mut stream);
            call(&mut other, b"*1\r\n$4\r\nPING\r\n", b"+PONG\r\n");
        }
    });
}

/// The stop of the server ends a connection that waits, and the grace period ends one whose client
/// does not read its replies.
#[test]
fn the_stop_ends_each_connection() {
    let (mut idle, mut subscriber, _full) = serve(|address| {
        let mut idle = connect(address);
        call(&mut idle, b"*1\r\n$4\r\nPING\r\n", b"+PONG\r\n");
        let mut subscriber = connect(address);
        call(
            &mut subscriber,
            b"*2\r\n$9\r\nSUBSCRIBE\r\n$1\r\na\r\n",
            b"*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n",
        );
        let mut full = connect(address);
        let value = vec![b'a'; 1_000_000];
        let set = [
            b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1000000\r\n".as_slice(),
            &value,
            b"\r\n",
        ]
        .concat();
        call(&mut full, &set, b"+OK\r\n");
        // The replies take 64 MB, and no socket buffer holds them.
        full.write_all(&b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n".repeat(64)).unwrap();
        (idle, subscriber, full)
    });
    expect_end(&mut idle);
    expect_end(&mut subscriber);
}
