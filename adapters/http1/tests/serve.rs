use futures::channel::oneshot;
use http1::{Body, Request, Response};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

fn connect(address: SocketAddr) -> BufReader<TcpStream> {
    let stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    BufReader::new(stream)
}

fn read_reply(stream: &mut BufReader<TcpStream>, status: u16, body: &[u8]) {
    let mut line = String::new();
    stream.read_line(&mut line).unwrap();
    assert!(line.starts_with(&format!("HTTP/1.1 {status} ")), "{line}");
    loop {
        line.clear();
        assert!(stream.read_line(&mut line).unwrap() > 0);
        if line == "\r\n" {
            break;
        }
    }
    let mut data = vec![0; body.len()];
    stream.read_exact(&mut data).unwrap();
    assert_eq!(data, body);
}

#[test]
fn keep_alive_head_panic_and_idle_shutdown() {
    let runtime = runtime_async::runtime();
    let listener = runtime
        .block_on(runtime.bind("127.0.0.1:0".parse().unwrap()))
        .unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = runtime.spawn(http1::serve(
        runtime.clone(),
        listener,
        |request: Request| {
            Box::pin(async move {
                assert!(request.extensions().get::<SocketAddr>().is_some());
                assert_ne!(request.uri().path(), "/panic");
                Response::new(Body::from_static(b"data"))
            })
        },
        async move {
            let _ = stopped.await;
        },
    ));
    let mut first = connect(address);
    let mut second = connect(address);
    let mut broken = connect(address);
    broken
        .get_mut()
        .write_all(b"GET /panic HTTP/1.1\r\nHost: local\r\n\r\n")
        .unwrap();
    assert_eq!(broken.read(&mut [0; 1]).unwrap(), 0);
    first
        .get_mut()
        .write_all(b"HEAD / HTTP/1.1\r\nHost: local\r\n\r\nGET / HTTP/1.1\r\nHost: local\r\n\r\n")
        .unwrap();
    second
        .get_mut()
        .write_all(b"GET / HTTP/1.1\r\nHost: local\r\n\r\n")
        .unwrap();
    read_reply(&mut first, 200, b"");
    read_reply(&mut second, 200, b"data");
    read_reply(&mut first, 200, b"data");
    stop.send(()).unwrap();
    runtime.block_on(server).unwrap().unwrap();
    assert_eq!(first.read(&mut [0; 1]).unwrap(), 0);
    assert_eq!(second.read(&mut [0; 1]).unwrap(), 0);
    std::net::TcpListener::bind(address).unwrap();
}

#[test]
fn chunked_requests_and_body_limits() {
    let runtime = runtime_async::runtime();
    let listener = runtime
        .block_on(runtime.bind("127.0.0.1:0".parse().unwrap()))
        .unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = runtime.spawn(http1::serve(
        runtime.clone(),
        listener,
        |request: Request| Box::pin(async move { Response::new(request.into_body()) }),
        async move {
            let _ = stopped.await;
        },
    ));
    let mut client = connect(address);
    client.get_mut().write_all(b"POST / HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n").unwrap();
    read_reply(&mut client, 200, b"abc");
    client
        .get_mut()
        .write_all(b"POST / HTTP/1.1\r\nHost: local\r\nContent-Length: 100000\r\n\r\n")
        .unwrap();
    read_reply(&mut client, 413, b"");
    stop.send(()).unwrap();
    runtime.block_on(server).unwrap().unwrap();
}
