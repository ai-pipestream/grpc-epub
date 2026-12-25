// SPDX-License-Identifier: Apache-2.0

//! The two standard services the fleet contract requires, asserted over a live
//! socket rather than by reading `main.rs`.
//!
//! Health and reflection are the kind of wiring that is easy to add, easy to
//! drop in a refactor, and invisible until an orchestrator marks the pod
//! unready or `grpcurl` cannot describe the contract.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use grpc_epub::proto::v1::epub_parse_service_client::EpubParseServiceClient;
use grpc_epub::proto::v1::epub_parse_service_server::EpubParseServiceServer;
use grpc_epub::service::EpubGrpc;
use grpc_epub::{Limits, proto, proto::v1 as pb};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint};

/// Start a server carrying the same service set as the binary.
async fn start_full_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local address");

    let (health, health_service) = tonic_health::server::health_reporter();
    health
        .set_serving::<EpubParseServiceServer<EpubGrpc>>()
        .await;
    let reflection = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(proto::FILE_DESCRIPTOR_SET)
        .register_encoded_file_descriptor_set(tonic_health::pb::FILE_DESCRIPTOR_SET)
        .build_v1()
        .expect("reflection");

    tokio::spawn(async move {
        grpc_epub::service::server(1 << 20)
            .add_service(health_service)
            .add_service(reflection)
            .add_service(EpubGrpc::new(Limits::default()).into_service())
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("server failed");
    });
    addr
}

/// Connect a channel to the test server.
async fn channel(addr: SocketAddr) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect")
}

#[tokio::test]
async fn health_reports_the_parse_service_as_serving() {
    let addr = start_full_server().await;
    let mut client = tonic_health::pb::health_client::HealthClient::new(channel(addr).await);

    let response = client
        .check(tonic_health::pb::HealthCheckRequest {
            service: "ai.pipestream.epub.v1.EpubParseService".to_owned(),
        })
        .await
        .expect("health check")
        .into_inner();
    assert_eq!(
        response.status,
        tonic_health::pb::health_check_response::ServingStatus::Serving as i32
    );
}

#[tokio::test]
async fn reflection_lists_the_parse_service() {
    use tonic_reflection::pb::v1::server_reflection_client::ServerReflectionClient;
    use tonic_reflection::pb::v1::{
        ServerReflectionRequest, server_reflection_request::MessageRequest,
        server_reflection_response::MessageResponse,
    };

    let addr = start_full_server().await;
    let mut client = ServerReflectionClient::new(channel(addr).await);

    let mut stream = client
        .server_reflection_info(tokio_stream::iter(vec![ServerReflectionRequest {
            host: String::new(),
            message_request: Some(MessageRequest::ListServices(String::new())),
        }]))
        .await
        .expect("reflection call")
        .into_inner();

    let response = stream
        .message()
        .await
        .expect("no error")
        .expect("one response");
    let Some(MessageResponse::ListServicesResponse(services)) = response.message_response else {
        panic!("expected a service listing, got {response:?}");
    };
    let names: Vec<&str> = services
        .service
        .iter()
        .map(|service| service.name.as_str())
        .collect();
    assert!(
        names.contains(&"ai.pipestream.epub.v1.EpubParseService"),
        "reflection did not advertise the parse service: {names:?}"
    );
    // Registering the health service is not the same as advertising it.
    // `grpcurl` resolves a method through reflection, so without the health
    // descriptor a probe fails with "no such service" against a server that
    // implements it. This is the assertion that keeps the probe usable.
    assert!(
        names.contains(&"grpc.health.v1.Health"),
        "reflection did not advertise the health service: {names:?}"
    );
}

/// The shipped binary with its counters on a port of their own.
struct Binary {
    child: Child,
    metrics: SocketAddr,
    grpc: SocketAddr,
}

impl Drop for Binary {
    fn drop(&mut self) {
        self.child.kill().expect("stop the server");
        self.child.wait().expect("the server ends");
    }
}

fn binary(metrics_addr: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_grpc-epub"));
    command
        .env("GRPC_EPUB_ADDR", "127.0.0.1:0")
        .env("GRPC_EPUB_METRICS_ADDR", metrics_addr)
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    command
}

fn start_binary() -> Binary {
    let mut child = binary("127.0.0.1:0").spawn().expect("start the server");
    let stderr = child.stderr.take().expect("stderr");
    let mut lines = BufReader::new(stderr).lines();
    let metrics = loop {
        let line = lines.next().expect("the address is said").expect("a line");
        if let Some(rest) = line.strip_prefix("grpc-epub metrics at http://") {
            let addr = rest.strip_suffix("/metrics").expect("the path");
            break addr.parse().expect("an address");
        }
    };
    let grpc = loop {
        let line = lines.next().expect("the address is said").expect("a line");
        if let Some(rest) = line.strip_prefix("grpc-epub listening on ") {
            let addr = rest.split(' ').next().expect("the address");
            break addr.parse().expect("an address");
        }
    };
    // Whatever else it says is read, so that it never waits for a reader.
    std::thread::spawn(move || lines.for_each(drop));
    Binary {
        child,
        metrics,
        grpc,
    }
}

/// Send `request` in the pieces given, and return the whole answer.
fn http(addr: SocketAddr, request: &[&[u8]]) -> String {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .expect("a timeout");
    for piece in request {
        stream.write_all(piece).expect("send");
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("an answer");
    answer
}

#[test]
fn every_counter_is_served_once() {
    let server = start_binary();
    // The blank line that ends the head comes in two pieces.
    let answer = http(
        server.metrics,
        &[b"GET /metrics HTTP/1.1\r\nHost: x\r\n", b"\r\n"],
    );
    let (head, body) = answer.split_once("\r\n\r\n").expect("a body");
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");

    let samples: Vec<&str> = body.lines().filter(|line| !line.starts_with('#')).collect();
    let counters = grpc_epub::metrics::Snapshot::default().counters();
    let expected: Vec<String> = counters
        .iter()
        .map(|counter| {
            let name = counter.name.trim_end_matches("_total");
            format!("grpc_epub_{name}_total 0")
        })
        .collect();
    assert_eq!(samples, expected);
    for sample in samples {
        let name = sample.split(' ').next().expect("a name");
        assert_eq!(body.matches(&format!("# HELP {name} ")).count(), 1);
        assert_eq!(body.matches(&format!("# TYPE {name} counter\n")).count(), 1);
    }
}

/// The address said is the one bound, so a client can use it at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_scrape_carries_what_the_calls_counted() {
    let server = tokio::task::block_in_place(start_binary);
    let mut client = EpubParseServiceClient::new(channel(server.grpc).await);
    let upload = b"no archive".to_vec();
    for calls in 1..=2 {
        let frames = [
            pb::parse_epub_request::Frame::Options(pb::ParseOptions::default()),
            pb::parse_epub_request::Frame::Chunk(upload.clone()),
        ]
        .map(|frame| pb::ParseEpubRequest { frame: Some(frame) });
        let refused = match client.parse_epub(tokio_stream::iter(frames)).await {
            Ok(answer) => answer.into_inner().message().await.map(|_| ()),
            Err(status) => Err(status),
        };
        refused.expect_err("this is no book");

        let answer = tokio::task::block_in_place(|| {
            http(server.metrics, &[b"GET /metrics HTTP/1.1\r\n\r\n"])
        });
        let bytes = calls * upload.len();
        for sample in [
            format!("\ngrpc_epub_parses_started_total {calls}\n"),
            format!("\ngrpc_epub_parses_failed_total {calls}\n"),
            format!("\ngrpc_epub_bytes_uploaded_total {bytes}\n"),
            "\ngrpc_epub_parses_succeeded_total 0\n".to_owned(),
        ] {
            assert!(answer.contains(&sample), "{sample:?} in {answer}");
        }
    }
}

#[test]
fn a_connection_that_asks_nothing_does_not_keep_the_counters_from_others() {
    let server = start_binary();
    // More than are served at once. Each is cut off after five seconds.
    let silent: Vec<TcpStream> = (0..20)
        .map(|_| TcpStream::connect(server.metrics).expect("connect"))
        .collect();
    let answer = http(server.metrics, &[b"GET /metrics HTTP/1.1\r\n\r\n"]);
    assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
    drop(silent);

    // A head without an end is read up to a bound.
    let answer = http(server.metrics, &[&[b'a'; 8 * 1024]]);
    assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
}

#[test]
fn a_metrics_address_that_cannot_be_used_stops_the_server() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let in_use = taken.local_addr().expect("an address").to_string();
    for addr in ["9090", &in_use] {
        let mut child = binary(addr).spawn().expect("run the server");
        // A server that starts after all would run for ever.
        let end = Instant::now() + Duration::from_secs(20);
        let status = loop {
            if let Some(status) = child.try_wait().expect("the server's state") {
                break status;
            }
            if Instant::now() > end {
                child.kill().expect("stop the server");
                child.wait().expect("the server ends");
                panic!("the server runs with its metrics at {addr}");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(!status.success(), "{addr}");
        let mut said = String::new();
        child
            .stderr
            .take()
            .expect("stderr")
            .read_to_string(&mut said)
            .expect("what it said");
        assert!(said.contains("GRPC_EPUB_METRICS_ADDR"), "{addr}: {said}");
    }
}
