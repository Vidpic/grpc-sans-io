//! The test service on tonic, for the grpc-sans-io client.

use crate::pb;
use crate::pb::test_server::{Test, TestServer};
use std::net::SocketAddr;
use std::pin::Pin;
use std::time::Duration;
use tokio_stream::Stream;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::codec::CompressionEncoding;
use tonic::metadata::{AsciiMetadataKey, BinaryMetadataKey, KeyAndValueRef, MetadataMap};
use tonic::{Code, Request, Response, Status, Streaming};

pub const MAX_MESSAGE: usize = 16 << 20;

pub async fn spawn() -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let svc = TestServer::new(TonicTest)
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE)
        .accept_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Gzip);
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    addr
}

/// Copies the `x-*` entries of `from` to `to`, keys prefixed.
fn echo_x(from: &MetadataMap, to: &mut MetadataMap, prefix: &str) {
    for entry in from.iter() {
        match entry {
            KeyAndValueRef::Ascii(k, v) if k.as_str().starts_with("x-") => {
                let key = AsciiMetadataKey::from_bytes(format!("{prefix}{k}").as_bytes()).unwrap();
                to.append(key, v.clone());
            }
            KeyAndValueRef::Binary(k, v) if k.as_str().starts_with("x-") => {
                let key = BinaryMetadataKey::from_bytes(format!("{prefix}{k}").as_bytes()).unwrap();
                to.append_bin(key, v.clone());
            }
            _ => {}
        }
    }
}

/// A `grpc-timeout` value.
fn parse_timeout(v: &str) -> Option<Duration> {
    let (n, unit) = v.split_at(v.len().checked_sub(1)?);
    let n: u64 = n.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(n * 3600),
        "M" => Duration::from_secs(n * 60),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        _ => return None,
    })
}

struct TonicTest;

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

#[tonic::async_trait]
impl Test for TonicTest {
    async fn echo(
        &self,
        req: Request<pb::EchoRequest>,
    ) -> Result<Response<pb::EchoResponse>, Status> {
        let encoding = req
            .metadata()
            .get("grpc-encoding")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let r = req.into_inner();
        Ok(Response::new(pb::EchoResponse {
            text: r.text,
            payload: r.payload,
            wire_bytes: 0,
            encoding,
        }))
    }

    type CountStream = BoxStream<pb::CountResponse>;

    async fn count(
        &self,
        req: Request<pb::CountRequest>,
    ) -> Result<Response<Self::CountStream>, Status> {
        let r = req.into_inner();
        let it = (0..r.n).map(move |index| {
            Ok(pb::CountResponse {
                index,
                payload: vec![index as u8; r.size as usize],
            })
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(it))))
    }

    async fn sum(
        &self,
        req: Request<Streaming<pb::SumRequest>>,
    ) -> Result<Response<pb::SumResponse>, Status> {
        let mut inbound = req.into_inner();
        let (mut sum, mut count) = (0, 0);
        while let Some(m) = inbound.message().await? {
            if m.value < 0 {
                return Err(Status::invalid_argument("negative value"));
            }
            sum += m.value;
            count += 1;
        }
        Ok(Response::new(pb::SumResponse { sum, count }))
    }

    type ChatStream = BoxStream<pb::EchoResponse>;

    async fn chat(
        &self,
        req: Request<Streaming<pb::EchoRequest>>,
    ) -> Result<Response<Self::ChatStream>, Status> {
        let mut inbound = req.into_inner();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            loop {
                let reply = match inbound.message().await {
                    Ok(Some(m)) => Ok(pb::EchoResponse {
                        text: m.text,
                        payload: m.payload,
                        ..Default::default()
                    }),
                    Ok(None) => return,
                    Err(e) => Err(e),
                };
                let stop = reply.is_err();
                if tx.send(reply).await.is_err() || stop {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn fail(&self, req: Request<pb::FailRequest>) -> Result<Response<()>, Status> {
        let mut trailers = MetadataMap::new();
        echo_x(req.metadata(), &mut trailers, "t-");
        let r = req.into_inner();
        Err(Status::with_metadata(
            Code::from_i32(r.code),
            r.message,
            trailers,
        ))
    }

    async fn echo_metadata(&self, req: Request<()>) -> Result<Response<()>, Status> {
        // tonic has no trailers for successful unary calls: headers only.
        let mut resp = Response::new(());
        echo_x(req.metadata(), resp.metadata_mut(), "");
        Ok(resp)
    }

    async fn slow(
        &self,
        req: Request<pb::SlowRequest>,
    ) -> Result<Response<pb::SlowResponse>, Status> {
        let timeout = req
            .metadata()
            .get("grpc-timeout")
            .and_then(|v| v.to_str().ok())
            .and_then(parse_timeout);
        tokio::time::sleep(Duration::from_millis(req.get_ref().sleep_ms.into())).await;
        Ok(Response::new(pb::SlowResponse {
            has_timeout: timeout.is_some(),
            timeout_ms: timeout.map_or(0, |t| t.as_millis() as u64),
        }))
    }
}
