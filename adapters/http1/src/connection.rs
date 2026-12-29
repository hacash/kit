use super::{Body, Handler, Request, Response, StatusCode, Stop, header};
use bytes::{Buf, BytesMut};
use futures::future::{Either, FutureExt, select};
use futures::io::{AsyncReadExt, AsyncWriteExt};
use runtime::{Runtime, TcpStream};
use std::{io, net::SocketAddr, time::Duration};
use ureq_proto::server::{RecvRequestResult, Reply, SendResponseResult, state::ProvideResponse};

const MAX_HEAD: usize = 32 * 1024;
const MAX_BODY: usize = 64 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(15);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

pub async fn run(
    runtime: Runtime,
    stream: TcpStream,
    peer: SocketAddr,
    handler: Handler,
    stop: Stop,
) {
    let mut connection = Connection {
        stream,
        input: BytesMut::new(),
    };
    loop {
        runtime.yield_now().await;
        let result = {
            let read = runtime.timeout(IO_TIMEOUT, connection.read());
            match select(stop.clone(), std::pin::pin!(read)).await {
                Either::Left(_) => break,
                Either::Right((result, _)) => result,
            }
        };
        let (request, reply) = match result {
            Ok(Ok(Some(request))) => request,
            Ok(Ok(None)) | Err(_) => break,
            Ok(Err(status)) => {
                let _ = runtime.timeout(IO_TIMEOUT, connection.reject(status)).await;
                break;
            }
        };
        let mut request = request;
        request.extensions_mut().insert(peer);
        let mut response = runtime
            .timeout(REQUEST_TIMEOUT, handler(request))
            .await
            .unwrap_or_else(|_| {
                http::Response::builder()
                    .status(StatusCode::GATEWAY_TIMEOUT)
                    .body(Body::new())
                    .unwrap()
            });
        let stopping = stop.clone().now_or_never().is_some();
        if stopping {
            response
                .headers_mut()
                .insert(header::CONNECTION, http::HeaderValue::from_static("close"));
        }
        let write = connection.write(reply, response);
        if !matches!(runtime.timeout(IO_TIMEOUT, write).await, Ok(Ok(true))) || stopping {
            break;
        }
    }
}

struct Connection {
    stream: TcpStream,
    input: BytesMut,
}

impl Connection {
    async fn fill(&mut self) -> io::Result<usize> {
        let mut buffer = [0; 8192];
        let count = self.stream.read(&mut buffer).await?;
        self.input.extend_from_slice(&buffer[..count]);
        Ok(count)
    }

    async fn read(&mut self) -> Result<Option<(Request, Reply<ProvideResponse>)>, StatusCode> {
        let bad = StatusCode::BAD_REQUEST;
        let mut reply = Reply::new().map_err(|_| bad)?;
        let request = loop {
            let (used, request) = reply.try_request(&self.input).map_err(|_| bad)?;
            if used > MAX_HEAD || (request.is_none() && self.input.len() >= MAX_HEAD) {
                return Err(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE);
            }
            if let Some(request) = request {
                self.input.advance(used);
                break request;
            }
            if self.fill().await.map_err(|_| bad)? == 0 {
                return Ok(None);
            }
        };
        let headers = request.headers();
        if request.version() == http::Version::HTTP_11
            && headers.get_all(header::HOST).iter().count() != 1
        {
            return Err(bad);
        }
        if headers.contains_key(header::EXPECT)
            && !headers[header::EXPECT]
                .as_bytes()
                .eq_ignore_ascii_case(b"100-continue")
        {
            return Err(StatusCode::EXPECTATION_FAILED);
        }
        if headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .is_some_and(|v| v > MAX_BODY as u64)
        {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        let mut body = match reply.proceed().ok_or(bad)? {
            RecvRequestResult::ProvideResponse(reply) => {
                return Ok(Some((request.map(|_| Body::new()), reply)));
            }
            RecvRequestResult::RecvBody(reply) => reply,
            RecvRequestResult::Send100(reply) => {
                let mut buffer = [0; 64];
                let (used, reply) = reply.accept(&mut buffer).map_err(|_| bad)?;
                self.stream
                    .write_all(&buffer[..used])
                    .await
                    .map_err(|_| bad)?;
                reply
            }
        };
        let mut decoded = BytesMut::new();
        let mut buffer = [0; 8192];
        while !body.is_ended() {
            let (used, count) = body.read(&self.input, &mut buffer).map_err(|_| bad)?;
            if decoded.len() + count > MAX_BODY {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            decoded.extend_from_slice(&buffer[..count]);
            self.input.advance(used);
            if used == 0 && !body.is_ended() {
                if self.input.len() >= MAX_HEAD || self.fill().await.map_err(|_| bad)? == 0 {
                    return Err(bad);
                }
            }
        }
        Ok(Some((
            request.map(|_| decoded.freeze()),
            body.proceed().map_err(|_| bad)?,
        )))
    }

    async fn reject(&mut self, status: StatusCode) -> io::Result<()> {
        let response =
            format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        self.stream.write_all(response.as_bytes()).await
    }

    async fn write(
        &mut self,
        reply: Reply<ProvideResponse>,
        mut response: Response,
    ) -> io::Result<bool> {
        let length = response.body().len();
        response.headers_mut().remove(header::TRANSFER_ENCODING);
        if response.status() == StatusCode::NO_CONTENT || response.status().is_informational() {
            response.headers_mut().remove(header::CONTENT_LENGTH);
        } else if !response.headers().contains_key(header::CONTENT_LENGTH) {
            response
                .headers_mut()
                .insert(header::CONTENT_LENGTH, length.into());
        }
        let (head, body) = response.into_parts();
        let mut reply = reply
            .provide(http::Response::from_parts(head, ()))
            .map_err(io::Error::other)?;
        let mut buffer = [0; 8192];
        while !reply.is_finished() {
            let written = reply.write(&mut buffer).map_err(io::Error::other)?;
            self.stream.write_all(&buffer[..written]).await?;
        }
        let cleanup = match reply.proceed() {
            SendResponseResult::Cleanup(reply) => reply,
            SendResponseResult::SendBody(mut reply) => {
                reply
                    .consume_direct_write(body.len())
                    .map_err(io::Error::other)?;
                self.stream.write_all(&body).await?;
                reply.proceed()
            }
        };
        self.stream.flush().await?;
        Ok(!cleanup.must_close_connection())
    }
}
